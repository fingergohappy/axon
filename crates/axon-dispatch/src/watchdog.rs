//! Durable supervision of delivered v2 requests. Observations, RPCs and PTY
//! writes belong to the caller. Alerts never enter the dispatch queue.
use std::collections::HashMap;

use axon_proto::{
    address::{InstanceId, PaneKey},
    v2::{
        DispatchRequest, GateState, PeerHealth, WatchdogAlert, WatchdogAlertKind as Kind,
        WatchdogPushEvent,
    },
};
use chrono::DateTime;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Error, Result, Store, dispatch, emit};
mod redaction;
pub use redaction::{redact, redact_line};

mod delivery;
pub use delivery::{AlertDelivery, InboxClaim, QuarantinedAlert};
pub(crate) use delivery::{recover_in_flight, retire_exited_sender_alerts};

#[cfg(test)]
mod tests;

pub(crate) const SCHEMA: &str = "
CREATE TABLE watchdog_state (
    dispatch_id TEXT PRIMARY KEY NOT NULL REFERENCES dispatches(dispatch_id),
    state_json TEXT NOT NULL
) STRICT;
CREATE TABLE watchdog_dedup (
    dispatch_id TEXT NOT NULL REFERENCES dispatches(dispatch_id),
    alert_kind TEXT NOT NULL,
    alert_json TEXT NOT NULL,
    delivery_status TEXT NOT NULL DEFAULT 'pending_inbox'
        CHECK(delivery_status IN ('pending_inbox','delivered','acked')),
    attempts INTEGER NOT NULL DEFAULT 0,
    in_flight INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    acked_at INTEGER,
    push_seq INTEGER,
    PRIMARY KEY(dispatch_id, alert_kind)
) STRICT;
CREATE INDEX watchdog_pending ON watchdog_dedup(delivery_status, created_at);
CREATE TABLE watchdog_sequence (
    node_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY(node_id, instance_id)
) STRICT;
";

// Existing pending attempts and per-instance outbound sequence numbers
// survive the upgrade. The partial index contains only ongoing supervision.
pub(crate) const PUSH_LIFECYCLE: &str = "
ALTER TABLE watchdog_dedup RENAME TO watchdog_dedup_v1;
CREATE TABLE watchdog_dedup (
    dispatch_id TEXT NOT NULL REFERENCES dispatches(dispatch_id),
    alert_kind TEXT NOT NULL,
    alert_json TEXT NOT NULL,
    delivery_status TEXT NOT NULL DEFAULT 'pending_inbox'
        CHECK(delivery_status IN ('pending_inbox','delivered','acked','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    in_flight INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    acked_at INTEGER,
    push_seq INTEGER,
    PRIMARY KEY(dispatch_id, alert_kind)
) STRICT;
INSERT INTO watchdog_dedup(rowid, dispatch_id,alert_kind,alert_json,delivery_status,
    attempts,in_flight,created_at,acked_at,push_seq)
    SELECT rowid,* FROM watchdog_dedup_v1;
DROP TABLE watchdog_dedup_v1;
CREATE INDEX watchdog_pending ON watchdog_dedup(delivery_status, created_at);
CREATE INDEX watchdog_writers ON watchdog_dedup(dispatch_id) WHERE in_flight=1;
ALTER TABLE dispatches ADD COLUMN watch_closed INTEGER NOT NULL DEFAULT 0;
UPDATE dispatches SET watch_closed=1 WHERE dispatch_id IN (
    SELECT dispatch_id FROM watchdog_state WHERE json_extract(state_json,'$.exited')
        OR (json_extract(state_json,'$.report_stored') AND json_extract(state_json,'$.notification_delivered'))
    UNION SELECT dispatch_id FROM watchdog_dedup WHERE alert_kind='processExited'
);
CREATE INDEX active_dispatches ON dispatches(delivered_at,dispatch_id)
    WHERE status='delivered' AND watch_closed=0;
";

const WAITING_TIMEOUT_SEC: u64 = 180;
const SHELL_CONFIRM_SEC: u64 = 5;
/// A build that waits for its turn can take most of this. A server that an agent
/// has left running takes longer.
const BACKGROUND_TIMEOUT_SEC: u64 = 3600;
/// An agent that is idle without a report may wait for agents of its own. After
/// this time, whatever it does is taken for something else.
const RESUMES_WITHIN_SEC: i64 = 3600;
/// Without any sign of its end, a task counts as the present work for so long.
const PRESENT_WORK_SEC: i64 = 24 * 3600;
/// Agents show signs of life all the time. The time of the last one is written
/// only once in a while.
const UNSAVED_ACTIVITY_SEC: u64 = 60;

#[derive(Clone)]
pub struct WatchdogService {
    store: Store,
}

/// A bare shell is provisional. Exited denotes a verified process exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetState {
    Gate(GateState),
    /// The turn is over, but a command or an agent that it has started goes on.
    /// The end of that begins the next turn.
    Background,
    Shell,
    Exited,
}

pub struct TargetObservation<'a> {
    pub instance_id: &'a InstanceId,
    pub round: Option<u32>,
    pub observed_at: i64,
    pub state: TargetState,
    /// True only on new PTY bytes or transcript writes for this task.
    pub activity: bool,
    /// Supply an empty slice unless capture is authorized.
    pub tail_lines: &'a [String],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyConfirmation {
    ReportStored,
    NotificationDelivered,
}

/// Only a complete, authoritative reconciliation can confirm absence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerReconciliation {
    Pending,
    InstanceLive,
    InstanceMissing,
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
struct State {
    last_observed: Option<i64>,
    waiting_since: Option<i64>,
    idle_since: Option<i64>,
    shell_since: Option<i64>,
    ran: bool,
    #[serde(default)]
    background_since: Option<i64>,
    exited: bool,
    report_stored: bool,
    notification_delivered: bool,
    peer_observed: Option<i64>,
    peer_unreachable: bool,
    boot_id: Option<String>,
    sender_instance: Option<InstanceId>,
    /// Axon has seen that this launch has sent the task. Otherwise somebody
    /// has only said so.
    #[serde(default)]
    sender_is_proven: bool,
}

impl State {
    fn decode(json: Option<String>) -> Result<Self> {
        Ok(json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?
            .unwrap_or_default())
    }

    fn completed(&self) -> bool {
        self.report_stored && self.notification_delivered
    }

    fn external_fields(&self) -> (bool, bool, bool) {
        (
            self.peer_unreachable,
            self.report_stored,
            self.notification_delivered,
        )
    }

    fn save(&self, tx: &Transaction<'_>, id: &str) -> Result<()> {
        let previous: Option<String> = tx
            .query_row(
                "SELECT state_json FROM watchdog_state WHERE dispatch_id=?",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let old_external = Self::decode(previous)?.external_fields();
        let changed = tx.execute(
            "INSERT INTO watchdog_state(dispatch_id, state_json) VALUES(?1, ?2)
             ON CONFLICT(dispatch_id) DO UPDATE SET state_json=excluded.state_json
             WHERE state_json<>excluded.state_json",
            params![id, serde_json::to_string(self)?],
        )?;
        if changed > 0 {
            let mut closed_now = false;
            if self.completed() || self.exited {
                closed_now = tx.execute(
                    "UPDATE dispatches SET watch_closed=1, updated_at=max(updated_at, unixepoch()) WHERE dispatch_id=? AND watch_closed=0",
                    [id],
                )? > 0;
            }
            if self.external_fields() != old_external {
                emit(
                    tx,
                    "watchdog.state",
                    json!({
                        "dispatchId": id, "peerUnreachable": self.peer_unreachable,
                        "reportStored": self.report_stored, "notificationDelivered": self.notification_delivered
                    }),
                )?;
            }
            if closed_now {
                dispatch::emit_dispatch_status(tx, id)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum News {
    /// Only the times are others, which alone are not worth a write.
    Nothing,
    Change,
    /// Nothing new either, but a shell that may be there for a moment only.
    Unconfirmed,
    /// Somebody would be told something for the first time.
    Alert,
}

/// What was seen of a task and is not all written down.
#[derive(Clone, Copy)]
pub(crate) struct Look {
    at: i64,
    last_activity: i64,
    unknown: i64,
}

struct Task {
    request: DispatchRequest,
    instance: InstanceId,
    delivered_at: i64,
    last_activity: i64,
    saved_activity: i64,
    /// For so long after `last_activity` there may have been another one that
    /// was not written before the daemon was started again.
    unknown: i64,
    state: State,
}

impl Task {
    fn load(tx: &Transaction<'_>, id: &str) -> Result<Self> {
        Ok(Self::load_task(tx, id, false)?.0)
    }

    // Only an authenticated target push may prove delivery ahead of the
    // receipt. Do not persist the transition until all identities match.
    fn load_task(tx: &Transaction<'_>, id: &str, allow_queued: bool) -> Result<(Self, bool)> {
        let mut stmt = tx.prepare_cached(
            "SELECT request_json, target_instance_id, coalesce(delivered_at,unixepoch()),
                    last_activity_at, state_json, status='queued'
             FROM dispatches LEFT JOIN watchdog_state USING(dispatch_id)
             WHERE dispatch_id=? AND ((status='delivered' AND delivered_at IS NOT NULL)
                                      OR (? AND status='queued'))",
        )?;
        let mut rows = stmt.query(params![id, allow_queued])?;
        let row = rows.next()?.ok_or(Error::NotFound)?;
        let delivered_at = row.get(2)?;
        let last_activity = row.get::<_, Option<i64>>(3)?.unwrap_or(delivered_at);
        Ok((
            Self {
                request: serde_json::from_str(&row.get::<_, String>(0)?)?,
                instance: InstanceId::new(row.get::<_, String>(1)?)?,
                delivered_at,
                last_activity,
                saved_activity: last_activity,
                unknown: 0,
                state: State::decode(row.get(4)?)?,
            },
            row.get(5)?,
        ))
    }

    /// How old the saved time may become.
    fn unsaved_limit(&self) -> i64 {
        (self.request.stall_timeout_sec / 10).clamp(1, UNSAVED_ACTIVITY_SEC) as i64
    }

    fn is_active_at(&mut self, now: i64) {
        self.last_activity = now;
        self.unknown = 0;
    }

    fn look(&self, at: i64) -> Look {
        Look {
            at,
            last_activity: self.last_activity,
            unknown: self.unknown,
        }
    }

    fn check(&self, instance: &InstanceId, round: Option<u32>) -> Result<()> {
        if instance != &self.instance || round != self.request.round {
            return Err(Error::Conflict("wrong watchdog instance or round"));
        }
        Ok(())
    }

    fn observe(&mut self, observation: &TargetObservation<'_>) -> Vec<Kind> {
        let now = observation.observed_at;
        if observation.activity {
            self.is_active_at(now);
        }
        if observation.state != TargetState::Background
            && self.state.background_since.take().is_some()
        {
            // It was silent for a reason until now.
            self.is_active_at(now);
        }
        let state = &mut self.state;
        state.last_observed = Some(now);
        let elapsed = |since: i64, timeout| now >= since && now.abs_diff(since) >= timeout;
        let mut alerts = Vec::new();
        let gate = observation.state;
        if gate != TargetState::Shell {
            state.shell_since = None;
        }
        if gate != TargetState::Gate(GateState::Waiting) {
            state.waiting_since = None;
        }
        if !matches!(gate, TargetState::Gate(GateState::Idle | GateState::Done))
            || state.report_stored
        {
            state.idle_since = None;
        }
        match gate {
            TargetState::Exited => {
                state.exited = true;
                return vec![Kind::ProcessExited];
            }
            _ if state.report_stored => {
                // Report is already persisted; suppress Stalled, IdleWithoutReport,
                // WaitingTimeout, BackToShell, and MaxTimeout while awaiting notification ACK.
                return Vec::new();
            }
            TargetState::Background => {
                state.ran = true;
                let since = *state.background_since.get_or_insert(now);
                // Each kind is told once. That it is idle can still come later.
                if elapsed(since, BACKGROUND_TIMEOUT_SEC) {
                    alerts.push(Kind::Stalled);
                }
            }
            TargetState::Shell => {
                if elapsed(*state.shell_since.get_or_insert(now), SHELL_CONFIRM_SEC) {
                    alerts.push(Kind::BackToShell);
                }
            }
            TargetState::Gate(GateState::Waiting) => {
                if elapsed(*state.waiting_since.get_or_insert(now), WAITING_TIMEOUT_SEC) {
                    alerts.push(Kind::WaitingTimeout);
                }
            }
            TargetState::Gate(GateState::Idle | GateState::Done)
                if state.ran && !state.report_stored =>
            {
                if elapsed(
                    *state.idle_since.get_or_insert(now),
                    self.request.idle_grace_sec,
                ) {
                    alerts.push(Kind::IdleWithoutReport);
                }
            }
            _ => {
                state.ran |= gate == TargetState::Gate(GateState::Running);
                let silent_since = self.last_activity + self.unknown;
                if elapsed(silent_since, self.request.stall_timeout_sec) {
                    alerts.push(Kind::Stalled);
                }
            }
        }
        if self
            .request
            .max_timeout_sec
            .is_some_and(|max| elapsed(self.delivered_at, max))
        {
            alerts.push(Kind::MaxTimeout);
        }
        alerts
    }

    fn alert(&self, kind: Kind, now: i64, tail: &[String]) -> Result<WatchdogAlert> {
        Ok(WatchdogAlert {
            dispatch_id: self.request.dispatch_id.clone(),
            pane_key: self.request.target.clone(),
            kind,
            tail_lines: redact(tail),
            timestamp: DateTime::from_timestamp(now, 0).ok_or(Error::Invalid("watchdog time"))?,
        })
    }

    /// The report is on its way to the sender. An alert that has not been sent
    /// yet would only say that there is none.
    fn settle_progress(&self, tx: &Transaction<'_>) -> Result<()> {
        for kind in PROGRESS {
            tx.execute(
                "UPDATE watchdog_dedup SET delivery_status='acked',acked_at=unixepoch()
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox'
                   AND in_flight=0",
                params![self.request.dispatch_id, kind_key(kind)?],
            )?;
        }
        Ok(())
    }

    // Allocate wire sequences per target instance. Inbound watermarks are per dispatch.
    fn sequence(&self, tx: &Transaction<'_>) -> Result<u64> {
        Ok(tx
            .query_row(
                "SELECT seq FROM watchdog_sequence WHERE node_id=? AND instance_id=?",
                params![self.request.target.node_id(), self.instance.as_str()],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or_default())
    }

    fn insert(
        &self,
        tx: &Transaction<'_>,
        alert: &WatchdogAlert,
        seq: Option<u64>,
    ) -> Result<bool> {
        let changed = tx.execute(
            "INSERT INTO watchdog_dedup(dispatch_id,alert_kind,alert_json,created_at,push_seq)
             VALUES(?,?,?,?,?) ON CONFLICT(dispatch_id,alert_kind) DO NOTHING",
            params![
                alert.dispatch_id,
                kind_key(alert.kind)?,
                serde_json::to_string(alert)?,
                alert.timestamp.timestamp(),
                seq
            ],
        )?;
        if changed == 0 {
            return Ok(false);
        }
        // A generic event consumer has no permission to see captured terminal data.
        emit(
            tx,
            "watchdog.alert",
            json!({
                "dispatchId": alert.dispatch_id, "kind": alert.kind, "paneKey": alert.pane_key
            }),
        )?;
        Ok(true)
    }
}

impl WatchdogService {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    /// Watchdog workers only need delivered tasks without a confirmed exit
    /// or both reply confirmations. Pending alerts have a separate lifecycle.
    pub fn active_dispatches(&self) -> Result<Vec<(DispatchRequest, InstanceId)>> {
        self.store.read(|tx| {
            let tasks = dispatch::list_delivered(tx, true)?;
            self.last_looks()?
                .retain(|id, _| tasks.iter().any(|(task, _)| task.dispatch_id == *id));
            Ok(tasks)
        })
    }

    /// What this launch works on now, as far as that can be told. Some tasks stay
    /// open for ever: their report named another one, or never came. The watchdog
    /// goes on with them, for their senders may never have heard of the end.
    pub fn present_work(
        &self,
        target: &PaneKey,
        instance: &InstanceId,
        now: i64,
    ) -> Result<Vec<DispatchRequest>> {
        self.store.read(|tx| {
            // The reports are large, so what is over anyway goes first. One that
            // names no task does not tell which pane it is from.
            let mut query = tx.prepare_cached(
                "SELECT request_json FROM dispatches AS task
                 WHERE status = 'delivered' AND target_pane_key = ?1
                   AND target_instance_id = ?2 AND watch_closed = 0 AND delivered_at > ?3
                   AND NOT EXISTS(
                       SELECT 1 FROM watchdog_dedup
                       WHERE dispatch_id = task.dispatch_id AND alert_kind IN (?4, ?5)
                         AND created_at <= ?6)
                   AND NOT EXISTS(
                       SELECT 1 FROM dispatches AS named JOIN reply_outbox AS reply
                         ON json_extract(reply.report_json,'$.dispatchId') = named.dispatch_id
                        AND reply.status IN ('pending_owner','acked')
                       WHERE named.target_pane_key = ?1 AND named.channel_id = task.channel_id
                         AND reply.channel_id = task.channel_id
                         AND reply.created_at > task.delivered_at
                         AND json_extract(reply.report_json,'$.kind') = 'report')
                 ORDER BY delivered_at, dispatch_id",
            )?;
            let work = query.query(params![
                target.to_string(),
                instance.as_str(),
                now - PRESENT_WORK_SEC,
                kind_key(Kind::IdleWithoutReport)?,
                kind_key(Kind::BackToShell)?,
                now - RESUMES_WITHIN_SEC,
            ])?;
            work.and_then(|row| Ok(serde_json::from_str(&row.get::<_, String>(0)?)?))
                .collect()
        })
    }

    fn last_looks(&self) -> Result<std::sync::MutexGuard<'_, HashMap<String, Look>>> {
        self.store.last_looks.lock().map_err(|_| Error::Poisoned)
    }

    /// Returns newly persisted alerts only. Drain pending work after a restart.
    pub fn observe_target(
        &self,
        id: &str,
        observation: &TargetObservation<'_>,
    ) -> Result<Vec<WatchdogAlert>> {
        // This comes several times a second for every open task, and most of the
        // time it says what the last one did.
        let is_news = self.store.read(|tx| {
            let news = self.news(tx, id, observation)?;
            if let Some((News::Nothing | News::Unconfirmed, look)) = news {
                self.looked(id, look)?;
            }
            Ok(matches!(news, Some((News::Change | News::Alert, _))))
        })?;
        match is_news {
            true => self.record(id, observation),
            false => Ok(Vec::new()),
        }
    }

    /// Like `observe_target`, but for what an earlier look has found and what
    /// is only assumed to hold still. That is never enough to alert somebody:
    /// returns false, with nothing recorded, if it takes a new look first.
    pub fn assume_target(&self, id: &str, observation: &TargetObservation<'_>) -> Result<bool> {
        let news = self.store.read(|tx| {
            let news = self.news(tx, id, observation)?;
            if let Some((News::Nothing, look)) = news {
                self.looked(id, look)?;
            }
            Ok(news.map(|(news, _)| news))
        })?;
        if news == Some(News::Change) {
            self.record(id, observation)?;
        }
        Ok(!matches!(news, Some(News::Unconfirmed | News::Alert)))
    }

    /// Notes the time of an observation that is not worth a write.
    fn looked(&self, id: &str, look: Look) -> Result<()> {
        let mut looks = self.last_looks()?;
        if looks.get(id).is_none_or(|last| last.at <= look.at) {
            looks.insert(id.to_owned(), look);
        }
        Ok(())
    }

    fn record(&self, id: &str, observation: &TargetObservation<'_>) -> Result<Vec<WatchdogAlert>> {
        let (alerts, look) = self.store.write(|tx| {
            let Some(mut task) = self.observed_task(tx, id, observation)? else {
                return Ok((Vec::new(), None));
            };
            let now = observation.observed_at;
            let causes = causes(tx, &mut task, observation)?;
            task.state.save(tx, id)?;
            if task.saved_activity != task.last_activity {
                tx.execute(
                    "UPDATE dispatches SET last_activity_at=?1, updated_at=max(updated_at,?1)
                     WHERE dispatch_id=?2",
                    params![task.last_activity, id],
                )?;
            }
            let look = task.look(now);
            let mut alerts = Vec::new();
            for kind in causes {
                let alert = task.alert(kind, now, observation.tail_lines)?;
                let seq = if task.request.sender_node_id != self.store.owner() {
                    Some(task.sequence(tx)? + 1)
                } else {
                    None
                };
                if (seq.is_some() || !is_known_end(tx, id, kind)?)
                    && task.insert(tx, &alert, seq)?
                {
                    if let Some(seq) = seq {
                        tx.execute(
                            "INSERT INTO watchdog_sequence(node_id,instance_id,seq) VALUES(?,?,?)
                             ON CONFLICT(node_id,instance_id) DO UPDATE SET seq=excluded.seq",
                            params![task.request.target.node_id(), task.instance.as_str(), seq],
                        )?;
                    }
                    alerts.push(alert);
                }
            }
            Ok((alerts, Some(look)))
        })?;
        // Not before it is written, which can fail.
        if let Some(look) = look {
            self.looked(id, look)?;
        }
        Ok(alerts)
    }

    /// The task that this observation is for. None if it needs no supervision
    /// any more, or if the observation is late.
    fn observed_task(
        &self,
        tx: &Transaction<'_>,
        id: &str,
        observation: &TargetObservation<'_>,
    ) -> Result<Option<Task>> {
        let mut task = Task::load(tx, id)?;
        task.check(observation.instance_id, observation.round)?;
        if task.request.target.node_id() != self.store.owner() {
            return Err(Error::Forbidden);
        }
        let now = observation.observed_at;
        let look = self.last_looks()?.get(id).copied();
        if task.state.completed()
            || task.state.exited
            || now < task.delivered_at
            || task.state.last_observed.is_some_and(|last| last > now)
            || look.is_some_and(|last| last.at > now)
        {
            return Ok(None);
        }
        if let Some(look) = look {
            task.last_activity = task.last_activity.max(look.last_activity);
            task.unknown = look.unknown;
        } else if task.state.last_observed.is_some() {
            // By an earlier daemon.
            task.unknown = task.unsaved_limit() - 1;
        }
        // The report exists, although its channel does not have it yet.
        if matches!(
            observation.state,
            TargetState::Exited
                | TargetState::Shell
                | TargetState::Gate(GateState::Idle | GateState::Done)
        ) {
            let reply_in_flight: bool = tx
                .prepare_cached(
                    "SELECT EXISTS(
                        SELECT 1 FROM reply_outbox
                        WHERE status IN ('pending_owner', 'acked')
                          AND json_extract(report_json, '$.dispatchId') = ?1
                    )",
                )?
                .query_row([id], |row| row.get(0))?;
            if reply_in_flight {
                return Ok(None);
            }
        }
        Ok(Some(task))
    }

    /// What there is to record. None if the observation does not count.
    fn news(
        &self,
        tx: &Transaction<'_>,
        id: &str,
        observation: &TargetObservation<'_>,
    ) -> Result<Option<(News, Look)>> {
        let Some(mut task) = self.observed_task(tx, id, observation)? else {
            return Ok(None);
        };
        let mut before = task.state.clone();
        let causes = causes(tx, &mut task, observation)?;
        let look = task.look(observation.observed_at);
        for kind in causes {
            if !is_known(tx, id, kind)? {
                return Ok(Some((News::Alert, look)));
            }
        }
        // The first one says that the task is being watched.
        let is_first = before.last_observed.is_none();
        before.last_observed = task.state.last_observed;
        let unsaved = task.last_activity - task.saved_activity;
        if is_first || before != task.state || unsaved >= task.unsaved_limit() {
            return Ok(Some((News::Change, look)));
        }
        if observation.state == TargetState::Shell
            && !task.state.report_stored
            && !is_known(tx, id, Kind::BackToShell)?
        {
            return Ok(Some((News::Unconfirmed, look)));
        }
        Ok(Some((News::Nothing, look)))
    }

    /// Both confirmations are sticky and scoped to this exact round.
    pub fn confirm_reply(
        &self,
        id: &str,
        instance: &InstanceId,
        round: Option<u32>,
        confirmation: ReplyConfirmation,
    ) -> Result<()> {
        self.store.write(|tx| {
            let mut task = Task::load(tx, id)?;
            task.check(instance, round)?;
            match confirmation {
                ReplyConfirmation::ReportStored => task.state.report_stored = true,
                ReplyConfirmation::NotificationDelivered => {
                    task.state.notification_delivered = true
                }
            }
            task.state.save(tx, id)?;
            // The report answers what was asked before in the same channel, too.
            let mut answered = vec![task];
            for id in earlier_rounds(tx, id)? {
                let mut task = Task::load(tx, &id)?;
                task.state.report_stored |= confirmation == ReplyConfirmation::ReportStored;
                task.state.notification_delivered |=
                    confirmation == ReplyConfirmation::NotificationDelivered;
                task.state.save(tx, &id)?;
                answered.push(task);
            }
            for task in answered {
                if task.state.report_stored && task.request.sender_node_id == self.store.owner() {
                    task.settle_progress(tx)?;
                }
            }
            Ok(())
        })
    }

    /// A later dispatch can arrive first on the same instance. Only compare
    /// inbound sequence numbers within the authenticated dispatch.
    pub fn receive_push(&self, peer: &str, push: &WatchdogPushEvent) -> Result<bool> {
        self.store.write(|tx| {
            let alert = &push.alert;
            let id = &alert.dispatch_id;
            let (mut task, queued) = Task::load_task(tx, id, true)?;
            if task.request.sender_node_id != self.store.owner()
                || peer == self.store.owner()
                || peer != task.request.target.node_id()
                || alert.pane_key != task.request.target
                || matches!(alert.kind, Kind::PeerOffline | Kind::BootIdChanged)
            {
                return Err(Error::Forbidden);
            }
            task.check(&push.instance_id, push.round)?;
            let last: u64 = tx.query_row(
                "SELECT coalesce(max(push_seq),0) FROM watchdog_dedup WHERE dispatch_id=?",
                [id],
                |row| row.get(0),
            )?;
            if task.state.completed() || task.state.exited || push.seq <= last {
                return Ok(false);
            }
            if queued {
                let mut receipt = dispatch::cached(tx, id, None)?.ok_or(Error::NotFound)?;
                receipt.status = axon_proto::v2::DispatchStatus::Delivered;
                dispatch::save_receipt(tx, &receipt, task.delivered_at)?;
            }
            if alert.kind == Kind::ProcessExited {
                task.state.exited = true;
                task.state.save(tx, id)?;
            }
            if task.state.report_stored && is_progress(alert.kind) {
                return Ok(false);
            }
            let clean = WatchdogAlert {
                dispatch_id: alert.dispatch_id.clone(),
                pane_key: alert.pane_key.clone(),
                kind: alert.kind,
                timestamp: alert.timestamp,
                tail_lines: redact(&alert.tail_lines),
            };
            Ok(!is_known_end(tx, id, clean.kind)? && task.insert(tx, &clean, Some(push.seq))?)
        })
    }

    pub fn peer_unreachable(&self, id: &str) -> Result<bool> {
        self.store
            .read(|tx| Ok(Task::load(tx, id)?.state.peer_unreachable))
    }

    /// Feed the initial health at dispatch time to establish the boot ID.
    /// observed_at is the sender's local Unix time in seconds, independent
    /// of the peer's wall clock. Offline or incomplete data cannot prove loss.
    pub fn observe_peer(
        &self,
        id: &str,
        peer: &PeerHealth,
        reconciliation: PeerReconciliation,
        observed_at: i64,
    ) -> Result<Option<WatchdogAlert>> {
        self.store.write(|tx| {
            let mut task = Task::load(tx, id)?;
            if task.request.sender_node_id != self.store.owner()
                || peer.node_id != task.request.target.node_id()
                || peer.node_id == self.store.owner()
            {
                return Err(Error::Forbidden);
            }
            let state = &mut task.state;
            let now = observed_at;
            if state.completed()
                || state.exited
                || now < task.delivered_at
                || state.peer_observed.is_some_and(|last| last > now)
            {
                return Ok(None);
            }
            state.peer_observed = Some(now);
            let boot = (!peer.boot_id.trim().is_empty()).then_some(&peer.boot_id);
            let changed = state
                .boot_id
                .as_ref()
                .zip(boot)
                .is_some_and(|(old, new)| old != new);
            let mut cause = None;
            if !peer.online {
                state.peer_unreachable = true;
            } else if reconciliation == PeerReconciliation::Pending {
                state.peer_unreachable |= changed;
                if !state.peer_unreachable && state.boot_id.is_none() {
                    state.boot_id = boot.cloned();
                }
            } else {
                if changed {
                    cause = Some(Kind::BootIdChanged);
                } else if state.peer_unreachable
                    && reconciliation == PeerReconciliation::InstanceMissing
                {
                    cause = Some(Kind::PeerOffline);
                }
                state.peer_unreachable = false;
                if let Some(boot) = boot {
                    state.boot_id = Some(boot.clone());
                }
            }
            state.save(tx, id)?;
            if let Some(kind) = cause {
                let alert = task.alert(kind, now, &[])?;
                if !is_known_end(tx, id, kind)? && task.insert(tx, &alert, None)? {
                    return Ok(Some(alert));
                }
            }
            Ok(None)
        })
    }
}

/// What the sender is to be told. Several open tasks can be waiting for the same
/// agent, and what it does is news only once.
fn causes(
    tx: &Transaction<'_>,
    task: &mut Task,
    observation: &TargetObservation<'_>,
) -> Result<Vec<Kind>> {
    let mut causes = task.observe(observation);
    // A deadline belongs to its task, and an end closes each of them.
    let is_shared = |kind: &Kind| is_progress(*kind) && *kind != Kind::MaxTimeout;
    if causes.iter().any(is_shared) && !is_latest(tx, &task.request.dispatch_id)? {
        causes.retain(|kind| !is_shared(kind));
    }
    Ok(causes)
}

/// Whether the sender has given the agent nothing else since that still lacks its
/// report.
fn is_latest(tx: &Transaction<'_>, id: &str) -> Result<bool> {
    Ok(tx
        .prepare_cached(
            "SELECT NOT EXISTS(
                SELECT 1 FROM dispatches AS task JOIN dispatches AS later
                    ON later.target_instance_id = task.target_instance_id
                   AND later.sender_node_id = task.sender_node_id
                   AND later.sender_pane_key IS task.sender_pane_key
                LEFT JOIN watchdog_state AS state ON state.dispatch_id = later.dispatch_id
                WHERE task.dispatch_id = ? AND later.status = 'delivered' AND later.watch_closed = 0
                  AND NOT coalesce(json_extract(state.state_json, '$.report_stored'), 0)
                  AND (later.delivered_at, later.rowid) > (task.delivered_at, task.rowid))",
        )?
        .query_row([id], |row| row.get(0))?)
}

/// Whether the sender has heard of the end of this process because of another
/// task. The target still pushes the end for each of them, which closes it.
fn is_known_end(tx: &Transaction<'_>, id: &str, kind: Kind) -> Result<bool> {
    if !matches!(kind, Kind::ProcessExited | Kind::BootIdChanged) {
        return Ok(false);
    }
    Ok(tx
        .prepare_cached(
            "SELECT EXISTS(
                SELECT 1 FROM dispatches AS task JOIN dispatches AS other
                    ON other.target_instance_id = task.target_instance_id
                   AND other.sender_node_id = task.sender_node_id
                   AND other.sender_pane_key IS task.sender_pane_key
                   AND other.dispatch_id <> task.dispatch_id
                JOIN watchdog_dedup ON watchdog_dedup.dispatch_id = other.dispatch_id
                WHERE task.dispatch_id = ? AND alert_kind = ?)",
        )?
        .query_row(params![id, kind_key(kind)?], |row| row.get(0))?)
}

/// Open tasks of the same sender for the same agent and channel, delivered before.
fn earlier_rounds(tx: &Transaction<'_>, id: &str) -> Result<Vec<String>> {
    let mut stmt = tx.prepare_cached(
        "SELECT earlier.dispatch_id FROM dispatches AS task JOIN dispatches AS earlier
             ON earlier.target_instance_id = task.target_instance_id
            AND earlier.channel_id = task.channel_id
            AND earlier.sender_node_id = task.sender_node_id
            AND earlier.sender_pane_key IS task.sender_pane_key
         WHERE task.dispatch_id = ? AND earlier.status = 'delivered' AND earlier.watch_closed = 0
           AND earlier.delivered_at IS NOT NULL
           AND (earlier.delivered_at, earlier.rowid) < (task.delivered_at, task.rowid)",
    )?;
    let ids = stmt.query_map([id], |row| row.get(0))?;
    Ok(ids.collect::<std::result::Result<_, _>>()?)
}

/// Closes the tasks that `earlier_rounds` would have closed, had it been there
/// when their report came.
pub(crate) fn close_answered(tx: &Transaction<'_>, owner: &str) -> Result<usize> {
    let ids = tx
        .prepare(
            "SELECT DISTINCT later.dispatch_id FROM dispatches AS later
             JOIN watchdog_state AS state ON state.dispatch_id = later.dispatch_id
             WHERE later.status = 'delivered' AND later.watch_closed = 1
               AND json_extract(state.state_json, '$.report_stored')
               AND json_extract(state.state_json, '$.notification_delivered')
               AND EXISTS(
                   SELECT 1 FROM dispatches AS task INDEXED BY active_dispatches
                   WHERE task.status = 'delivered' AND task.watch_closed = 0
                     AND task.target_instance_id = later.target_instance_id
                     AND task.channel_id = later.channel_id)",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut closed = 0;
    for later in ids {
        for id in earlier_rounds(tx, &later)? {
            let mut task = Task::load(tx, &id)?;
            task.state.report_stored = true;
            task.state.notification_delivered = true;
            task.state.save(tx, &id)?;
            if task.request.sender_node_id == owner {
                task.settle_progress(tx)?;
            }
            closed += 1;
        }
    }
    Ok(closed)
}

fn is_known(tx: &Transaction<'_>, id: &str, kind: Kind) -> Result<bool> {
    Ok(tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=?)",
        )?
        .query_row(params![id, kind_key(kind)?], |row| row.get(0))?)
}

/// What an agent does before it has reported.
const PROGRESS: [Kind; 5] = [
    Kind::IdleWithoutReport,
    Kind::Stalled,
    Kind::WaitingTimeout,
    Kind::BackToShell,
    Kind::MaxTimeout,
];

fn is_progress(kind: Kind) -> bool {
    PROGRESS.contains(&kind)
}

fn kind_key(kind: Kind) -> Result<String> {
    serde_json::to_value(kind)?
        .as_str()
        .map(str::to_owned)
        .ok_or(Error::Invalid("watchdog kind"))
}
