use axon_proto::{
    address::{InstanceId, PaneKey},
    v2::{GateObservation, GateState, WatchdogAlert, WatchdogAlertKind as Kind, WatchdogPushEvent},
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;

use super::{State, Task, WatchdogService, kind_key};
use crate::{
    Error, Result,
    dispatch::{WriteOutcome, effective_gate},
    emit,
};

#[derive(Debug, Clone)]
pub struct AlertDelivery {
    pub alert: WatchdogAlert,
    pub sender_node_id: String,
    pub sender_pane_key: Option<PaneKey>,
    /// The launch that has sent the task. No other one gets the alert, and
    /// nobody does while it is not known.
    pub sender_instance: Option<InstanceId>,
    pub attempts: u64,
    /// An uncertain local PTY write must be reconciled before retrying.
    pub in_flight: bool,
}

#[derive(Debug, Clone)]
pub struct QuarantinedAlert {
    pub alert: WatchdogAlert,
    pub sender_pane_key: PaneKey,
    pub sender_instance: Option<InstanceId>,
    pub attempts: u64,
}

#[derive(Debug)]
pub struct InboxClaim {
    pub pane_key: PaneKey,
    pub instance_id: InstanceId,
    pub attempt: u64,
    /// Never inject the tail, the original request or a remote headline.
    pub pointer: String,
}

impl WatchdogService {
    /// Bind the sender launch seen at dispatch time. A later replacement pane
    /// must not inherit a pending notification intended for an old launch.
    pub fn watch_sender(&self, id: &str, instance: &InstanceId) -> Result<()> {
        self.store.write(|tx| {
            let json = tx
                .query_row(
                    "SELECT state_json FROM dispatches LEFT JOIN watchdog_state USING(dispatch_id)
                 WHERE dispatch_id=? AND sender_node_id=? AND sender_pane_key IS NOT NULL
                   AND status IN ('queued','applying','delivered')",
                    params![id, self.store.owner()],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(Error::Forbidden)?;
            let mut state = State::decode(json)?;
            if state
                .sender_instance
                .as_ref()
                .is_some_and(|pinned| pinned != instance)
            {
                return Err(Error::Conflict("sender launch already bound"));
            }
            state.sender_instance = Some(instance.clone());
            state.save(tx, id)
        })
    }

    /// The task has come from a process in the pane of its sender.
    pub fn prove_sender(&self, id: &str) -> Result<()> {
        self.store.write(|tx| {
            let json = tx
                .query_row(
                    "SELECT state_json FROM watchdog_state WHERE dispatch_id=?",
                    [id],
                    |row| row.get(0),
                )
                .optional()?;
            let mut state = State::decode(json)?;
            if state.sender_instance.is_none() {
                return Err(Error::Conflict("sender launch not bound"));
            }
            state.sender_is_proven = true;
            state.save(tx, id)
        })
    }

    /// The launch that has sent this task. None if that is not certain, or
    /// the task is over.
    pub fn lead_of(&self, id: &str) -> Result<Option<InstanceId>> {
        self.store.read(|tx| {
            let json = tx
                .query_row(
                    "SELECT state_json FROM watchdog_state JOIN dispatches USING(dispatch_id)
                     WHERE dispatch_id=? AND watch_closed=0",
                    [id],
                    |row| row.get(0),
                )
                .optional()?;
            let state = State::decode(json)?;
            Ok(state.sender_instance.filter(|_| state.sender_is_proven))
        })
    }

    /// Remote destinations use begin_push. Local destinations use claim_inbox.
    /// A sender outside a managed pane can inspect its inbox without injection.
    pub fn pending(&self) -> Result<Vec<AlertDelivery>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare_cached(
                "SELECT alert_json,sender_node_id,sender_pane_key,attempts,in_flight,
                        state_json ->> 'sender_instance'
                 FROM watchdog_dedup w JOIN dispatches USING(dispatch_id)
                 LEFT JOIN watchdog_state USING(dispatch_id)
                 WHERE delivery_status='pending_inbox' ORDER BY w.rowid",
            )?;
            let mut rows = stmt.query([])?;
            let mut items = Vec::new();
            while let Some(row) = rows.next()? {
                items.push(AlertDelivery {
                    alert: serde_json::from_str(&row.get::<_, String>(0)?)?,
                    sender_node_id: row.get(1)?,
                    sender_pane_key: row
                        .get::<_, Option<String>>(2)?
                        .map(|v| v.parse())
                        .transpose()?,
                    attempts: row.get(3)?,
                    in_flight: row.get(4)?,
                    sender_instance: row
                        .get::<_, Option<String>>(5)?
                        .map(|v| v.parse())
                        .transpose()?,
                });
            }
            Ok(items)
        })
    }

    /// Include pending, delivered, acknowledged and abandoned alerts.
    pub fn alerts(&self, id: &str) -> Result<Vec<WatchdogAlert>> {
        axon_proto::address::validate_id(id)?;
        self.store.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT alert_json FROM watchdog_dedup WHERE dispatch_id=? ORDER BY rowid",
            )?;
            stmt.query([id])?
                .and_then(|row| -> Result<_> {
                    Ok(serde_json::from_str(&row.get::<_, String>(0)?)?)
                })
                .collect()
        })
    }

    /// RPC retries reuse the original sequence, even after a crash. A stuck
    /// push only blocks later alerts for this particular dispatch.
    pub fn begin_push(&self, id: &str, kind: Kind) -> Result<Option<WatchdogPushEvent>> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.target.node_id() != self.store.owner()
                || task.request.sender_node_id == self.store.owner()
            {
                return Err(Error::Forbidden);
            }
            let mut stmt = tx.prepare(
                "UPDATE watchdog_dedup SET attempts=attempts+1
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox'
                   AND NOT EXISTS (
                      SELECT 1 FROM watchdog_dedup older
                      WHERE older.dispatch_id=watchdog_dedup.dispatch_id
                        AND older.push_seq<watchdog_dedup.push_seq
                        AND older.delivery_status NOT IN ('acked','failed')
                   )
                 RETURNING alert_json,push_seq",
            )?;
            let mut rows = stmt.query(params![id, kind_key(kind)?])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let push = WatchdogPushEvent {
                alert: serde_json::from_str(&row.get::<_, String>(0)?)?,
                instance_id: task.instance,
                round: task.request.round,
                seq: row.get(1)?,
            };
            delivery_event(tx, id, kind, "push")?;
            Ok(Some(push))
        })
    }

    /// Permanently abandon an orphaned remote push. A transient network
    /// error must instead leave the alert pending for begin_push to retry.
    pub fn mark_push_failed(&self, id: &str, kind: Kind) -> Result<()> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.target.node_id() != self.store.owner() || task.request.sender_node_id == self.store.owner() {
                return Err(Error::Forbidden);
            }
            let key = kind_key(kind)?;
            let changed = tx.execute(
                "UPDATE watchdog_dedup SET delivery_status='failed'
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox'",
                params![id, key],
            )?;
            if changed != 0 {
                delivery_event(tx, id, kind, "failed")?;
            } else if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=? AND delivery_status='failed')",
                params![id, key],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(Error::Conflict("no pending remote push"));
            }
            Ok(())
        })
    }

    /// None means the sender is offline or has no trusted gate. The physical
    /// layer must still recheck both gate and instance at the point of write.
    pub fn claim_inbox(
        &self,
        id: &str,
        kind: Kind,
        gate: Option<&GateObservation>,
        now: i64,
    ) -> Result<Option<InboxClaim>> {
        self.claim_inbox_if(id, kind, gate, now, false)
    }

    /// Like `claim_inbox`. `takes_input`: the sender keeps messages that arrive
    /// during a turn, so the alert need not wait for its end.
    pub fn claim_inbox_if(
        &self,
        id: &str,
        kind: Kind,
        gate: Option<&GateObservation>,
        now: i64,
        takes_input: bool,
    ) -> Result<Option<InboxClaim>> {
        self.claim_inbox_with(
            id,
            kind,
            gate,
            now,
            takes_input,
            crate::dispatch::write_blocked,
        )
    }

    /// For a sender that gets the alert past its input box.
    pub fn claim_inbox_direct(
        &self,
        id: &str,
        kind: Kind,
        gate: &GateObservation,
        now: i64,
    ) -> Result<Option<InboxClaim>> {
        self.claim_inbox_with(
            id,
            kind,
            Some(gate),
            now,
            true,
            crate::dispatch::direct_blocked,
        )
    }

    fn claim_inbox_with(
        &self,
        id: &str,
        kind: Kind,
        gate: Option<&GateObservation>,
        now: i64,
        takes_input: bool,
        is_blocked: impl Fn(
            &rusqlite::Transaction<'_>,
            &axon_proto::address::PaneKey,
            &axon_proto::address::InstanceId,
        ) -> Result<bool>,
    ) -> Result<Option<InboxClaim>> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.sender_node_id != self.store.owner() {
                return Err(Error::Forbidden);
            }
            let (Some(pane_key), Some(instance), Some(gate)) = (task.request.sender_pane_key, task.state.sender_instance, gate) else {
                return Ok(None);
            };
            let ready = match effective_gate(gate, now) {
                GateState::Idle | GateState::Done => true,
                GateState::Running => takes_input,
                _ => false,
            };
            if instance != gate.instance_id || !ready {
                return Ok(None);
            }
            if is_blocked(tx, &pane_key, &instance)? || !crate::tree::allows_delivery(tx, &pane_key, &instance)? {
                return Ok(None);
            }
            let key = kind_key(kind)?;
            let claimed = tx.execute(
                "UPDATE watchdog_dedup SET in_flight=1,attempts=attempts+1
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox' AND in_flight=0",
                params![id, key],
            )?;
            if claimed == 0 {
                return Ok(None);
            }
            let attempt = tx.query_row("SELECT attempts FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=?", params![id, key], |row| {
                row.get(0)
            })?;
            delivery_event(tx, id, kind, "claimed")?;
            Ok(Some(InboxClaim {
                pane_key,
                instance_id: instance,
                attempt,
                pointer: format!("BLOCKED: [watchdog] {key} dispatch={id}"),
            }))
        })
    }

    /// Reconcile an interrupted attempt explicitly using its persisted number.
    /// UnknownPartialWrite leaves it quarantined, including across restarts.
    pub fn finish_inbox(
        &self,
        id: &str,
        kind: Kind,
        attempt: u64,
        outcome: WriteOutcome,
    ) -> Result<()> {
        self.store.write(|tx| {
            let (status, in_flight) = match outcome {
                WriteOutcome::ZeroWritten | WriteOutcome::BlockedWaiting => {
                    ("pending_inbox", false)
                }
                WriteOutcome::Delivered => ("delivered", false),
                WriteOutcome::UnknownPartialWrite => ("pending_inbox", true),
            };
            if tx.execute(
                "UPDATE watchdog_dedup SET delivery_status=?,in_flight=?
                 WHERE dispatch_id=? AND alert_kind=? AND attempts=?
                   AND in_flight=1 AND delivery_status='pending_inbox'",
                params![status, in_flight, id, kind_key(kind)?, attempt],
            )? == 0
            {
                return Err(Error::Conflict("no matching watchdog claim"));
            }
            delivery_event(tx, id, kind, if in_flight { "unknown" } else { status })
        })
    }

    /// The remote target ACKs durable inbox acceptance. The initiating node
    /// separately ACKs actual delivery (or explicit consumption outside a pane).
    pub fn mark_acked(&self, id: &str, kind: Kind, now: i64) -> Result<()> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            let remote = task.request.sender_node_id != self.store.owner();
            let external = !remote && task.request.sender_pane_key.is_none();
            let key = kind_key(kind)?;
            let changed = tx.execute(
                "UPDATE watchdog_dedup SET delivery_status='acked',acked_at=?
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status NOT IN ('acked','failed')
                 AND (delivery_status='delivered' OR (? AND attempts>0) OR ?)",
                params![now, id, key, remote, external],
            )?;
            if changed > 0 {
                delivery_event(tx, id, kind, "acked")?;
            } else if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=? AND delivery_status='acked')",
                params![id, key],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(Error::Conflict("watchdog alert not delivered"));
            }
            Ok(())
        })
    }

    /// List quarantined (`in_flight=1`) watchdog alerts blocking a sender pane.
    pub fn quarantined_for_pane(&self, target: &PaneKey) -> Result<Vec<QuarantinedAlert>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT w.alert_json, d.sender_pane_key,
                        json_extract(s.state_json, '$.sender_instance'), w.attempts
                 FROM watchdog_dedup w
                 JOIN dispatches d USING(dispatch_id)
                 LEFT JOIN watchdog_state s USING(dispatch_id)
                 WHERE w.delivery_status='pending_inbox' AND w.in_flight=1
                   AND d.sender_pane_key=?1
                 ORDER BY w.rowid",
            )?;
            let mut rows = stmt.query([target.to_string()])?;
            let mut items = Vec::new();
            while let Some(row) = rows.next()? {
                items.push(QuarantinedAlert {
                    alert: serde_json::from_str(&row.get::<_, String>(0)?)?,
                    sender_pane_key: row.get::<_, String>(1)?.parse()?,
                    sender_instance: row
                        .get::<_, Option<String>>(2)?
                        .map(InstanceId::new)
                        .transpose()?,
                    attempts: row.get(3)?,
                });
            }
            Ok(items)
        })
    }

    /// Explicitly resolve a quarantined (`in_flight=1`) watchdog alert as
    /// delivered (`acked`) or discarded (`failed`), clearing `in_flight` so
    /// the sender pane's delivery queue can drain again.
    pub fn resolve_in_flight(&self, id: &str, kind: Kind, delivered: bool, now: i64) -> Result<()> {
        let key = kind_key(kind)?;
        self.store.write(|tx| {
            let changed = if delivered {
                tx.execute(
                    "UPDATE watchdog_dedup
                     SET delivery_status='acked', in_flight=0, acked_at=?1
                     WHERE dispatch_id=?2 AND alert_kind=?3
                       AND delivery_status='pending_inbox' AND in_flight=1",
                    params![now, id, key],
                )?
            } else {
                tx.execute(
                    "UPDATE watchdog_dedup
                     SET delivery_status='failed', in_flight=0
                     WHERE dispatch_id=?1 AND alert_kind=?2
                       AND delivery_status='pending_inbox' AND in_flight=1",
                    params![id, key],
                )?
            };
            if changed == 0 {
                return Err(Error::NotFound);
            }
            if delivered {
                delivery_event(tx, id, kind, "delivered")?;
                delivery_event(tx, id, kind, "acked")?;
            } else {
                delivery_event(tx, id, kind, "failed")?;
            }
            Ok(())
        })
    }
}

/// Fail pending inbox alerts (including quarantined `in_flight=1` rows) whose
/// bound sender pane instance has exited.
pub(crate) fn retire_exited_sender_alerts(
    tx: &Transaction<'_>,
    pane: &str,
    instance: &str,
) -> Result<usize> {
    let rows: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT w.dispatch_id, w.alert_kind
             FROM watchdog_dedup w
             JOIN dispatches d USING(dispatch_id)
             JOIN watchdog_state s USING(dispatch_id)
             WHERE w.delivery_status='pending_inbox'
               AND d.sender_pane_key=?1
               AND json_extract(s.state_json, '$.sender_instance')=?2
             ORDER BY w.rowid",
        )?;
        stmt.query_map([pane, instance], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut retired = 0;
    for (id, kind_raw) in rows {
        let changed = tx.execute(
            "UPDATE watchdog_dedup SET delivery_status='failed', in_flight=0
             WHERE dispatch_id=?1 AND alert_kind=?2 AND delivery_status='pending_inbox'",
            params![&id, &kind_raw],
        )?;
        if changed > 0 {
            if let Ok(kind) = serde_json::from_value::<Kind>(serde_json::Value::String(kind_raw)) {
                delivery_event(tx, &id, kind, "failed")?;
            }
            retired += 1;
        }
    }
    Ok(retired)
}

/// Handle leftover `watchdog_dedup.in_flight=1` rows on daemon startup:
/// - If the bound sender instance is already `exited`, fail and clear `in_flight`.
/// - Otherwise keep quarantined (`in_flight=1`, never auto-redeliver) and emit
///   `watchdog.delivery` `"unknown"` so operators know it requires resolution.
pub(crate) fn recover_in_flight(tx: &Transaction<'_>) -> Result<usize> {
    let exited_senders: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT d.sender_pane_key, json_extract(s.state_json, '$.sender_instance')
             FROM watchdog_dedup w
             JOIN dispatches d USING(dispatch_id)
             JOIN watchdog_state s USING(dispatch_id)
             JOIN pane_instances p
               ON p.pane_key = d.sender_pane_key
              AND p.instance_id = json_extract(s.state_json, '$.sender_instance')
             WHERE w.delivery_status='pending_inbox' AND w.in_flight=1
               AND p.lifecycle_state='exited'",
        )?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (pane, instance) in exited_senders {
        retire_exited_sender_alerts(tx, &pane, &instance)?;
    }

    let remaining: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT dispatch_id, alert_kind FROM watchdog_dedup
             WHERE delivery_status='pending_inbox' AND in_flight=1
             ORDER BY rowid",
        )?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (id, kind_raw) in &remaining {
        if let Ok(kind) =
            serde_json::from_value::<Kind>(serde_json::Value::String(kind_raw.clone()))
        {
            delivery_event(tx, id, kind, "unknown")?;
        }
    }
    Ok(remaining.len())
}

fn delivery_event(tx: &Transaction<'_>, id: &str, kind: Kind, action: &str) -> Result<()> {
    emit(
        tx,
        "watchdog.delivery",
        json!({"dispatchId":id, "kind":kind,"action":action}),
    )
}
