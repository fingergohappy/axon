//! Durable queues own the work. Dropping these loops on shutdown cannot leave
//! detached PTY writers behind. M3 fences interrupted attempts on restart.
#[path = "gate.rs"]
pub(crate) mod gate;
pub use gate::Observer;
use gate::Sender;

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result};
use axon_dispatch::{
    DispatchService, SessionMark, SessionService, WatchdogService, WorkspaceTreeService,
    dispatch::{Delivery, Direct, WriteOutcome},
    watchdog::{AlertDelivery, TargetObservation, TargetState},
};
use axon_mux::Mux;
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    v1::{PromptDeliveryMode, WaitsFor},
    v2::{DispatchDeliveryMode, DispatchRequest, GateState, PaneLifecycleState},
};
use chrono::Utc;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::{
    Mesh,
    courier::Route,
    mailbox::Kind,
    way_out::{Allowed, EscKey, Need, Purpose, Text},
};

#[derive(Clone, PartialEq, Eq, Hash)]
enum Destination {
    Pane(PaneKey),
    // Push sequence numbers are ordered within a dispatch at the receiver.
    Push(String),
}

/// Why a pass over the queue of a pane has sent nothing.
#[derive(Default)]
struct Held {
    /// None if that is for the next pass to tell, which follows at once.
    reason: Option<WaitsFor>,
    /// Why nothing went past the input box, for the log.
    direct: &'static str,
    instance: Option<InstanceId>,
    sets_up: Option<gate::Start>,
}

/// A message of the user that is still in the queue.
pub(crate) struct Waiting {
    pane: PaneKey,
    pub(crate) written: chrono::DateTime<Utc>,
    /// The last reason in the log.
    pub(crate) logged: Option<WaitsFor>,
}

/// Below that it is nothing to wonder about.
const LONG_WAIT: chrono::Duration = chrono::Duration::seconds(5);

/// Without a key for so long, nobody types any more.
const PAUSE: Duration = Duration::from_secs(5);

/// The exit of a pane is recorded a moment after the pane has gone.
const CLEAN_AFTER: Duration = Duration::from_secs(5);

impl Mesh {
    pub(crate) async fn workers(&self) {
        tokio::join!(
            self.drain(),
            self.supervise(),
            self.headless(),
            self.tend_sleepers()
        );
    }

    fn pending_work(&self) -> Result<HashMap<Destination, Vec<AlertDelivery>>> {
        let mut work = HashMap::new();
        for alert in WatchdogService::new(self.store.clone()).pending()? {
            if alert.in_flight {
                // `give_up_lost` has to see it from time to time.
                if alert.sender_node_id == self.store.owner()
                    && let Some(key) = alert.sender_pane_key
                {
                    work.entry(Destination::Pane(key)).or_default();
                }
                continue;
            }
            let dest = if alert.sender_node_id != self.store.owner() {
                Destination::Push(alert.alert.dispatch_id.clone())
            } else if let Some(key) = alert.sender_pane_key.clone() {
                if alert.sender_instance.is_none() {
                    // It can never be claimed, and each try looks at the pane.
                    continue;
                }
                Destination::Pane(key)
            } else {
                // External senders have no PTY. Keep the inbox durable.
                continue;
            };
            work.entry(dest).or_insert_with(Vec::new).push(alert);
        }
        for key in DispatchService::new(self.store.clone()).pending_panes()? {
            work.entry(Destination::Pane(key)).or_default();
        }
        Ok(work)
    }

    async fn drain(&self) {
        let mut tick = interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // A pending job can be first in line for the database permit.
        // Keep polling it independently when the next scan queues behind it.
        // On shutdown, stop accepting new work and let in-flight deliveries
        // finish (bounded) instead of aborting them into `unknown`.
        let mut jobs = JoinSet::new();
        let mut busy = HashMap::new();
        let mut retry = HashMap::new();
        let mut stop = self.stop.clone();
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => break,
                _ = tick.tick() => {}
                _ = self.notify.notified() => {}
                Some(joined) = jobs.join_next() => {
                    match joined {
                        Ok((dest, result, backoff)) => {
                            busy.remove(&dest);
                            match result {
                                Ok(true) => self.notify.notify_one(),
                                Ok(false) => {},
                                Err(error) => {
                                    warn!(%error, "delivery worker failed");
                                    retry.insert(dest, Instant::now() + backoff);
                                }
                            }
                        }
                        Err(error) => {
                            busy.retain(|_, id| *id != error.id());
                            warn!(%error, "delivery task stopped");
                        }
                    }
                    continue;
                }
            }
            let work = match self.db(Mesh::pending_work).await {
                Ok(work) => work,
                Err(error) => {
                    warn!(%error, "cannot scan delivery queues");
                    continue;
                }
            };
            let active_panes: std::collections::HashSet<PaneKey> = work
                .keys()
                .filter_map(|dest| match dest {
                    Destination::Pane(key) => Some(key.clone()),
                    Destination::Push(_) => None,
                })
                .collect();
            self.prune_defer_tracking_to_panes(&active_panes);
            retry.retain(|_, until| *until > Instant::now());
            for (dest, alerts) in work {
                if !retry.contains_key(&dest) && !busy.contains_key(&dest) {
                    let mesh = self.clone();
                    let key = dest.clone();
                    let job = jobs.spawn(async move { mesh.deliver(dest, alerts).await });
                    busy.insert(key, job.id());
                }
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(joined) = jobs.join_next().await {
                if let Err(error) = joined {
                    warn!(%error, "delivery task stopped during shutdown");
                }
            }
        })
        .await;
    }

    async fn deliver(
        &self,
        dest: Destination,
        alerts: Vec<AlertDelivery>,
    ) -> (Destination, Result<bool>, Duration) {
        let mut backoff = Duration::from_secs(1);
        let result = match &dest {
            Destination::Pane(key) => self.deliver_pane(key, &alerts).await,
            Destination::Push(_) => {
                for alert in &alerts {
                    if let Err(error) = self.push_alert(alert).await {
                        backoff = Duration::from_secs(1 << alert.attempts.min(5));
                        return (dest, Err(error), backoff);
                    }
                }
                Ok(false)
            }
        };
        (dest, result, backoff)
    }

    async fn push_alert(&self, alert: &AlertDelivery) -> Result<()> {
        let id = alert.alert.dispatch_id.clone();
        let kind = alert.alert.kind;
        let Some(push) = self
            .db(move |m| Ok(WatchdogService::new(m.store.clone()).begin_push(&id, kind)?))
            .await?
        else {
            return Ok(());
        };
        let response = self
            .post::<serde_json::Value>(&alert.sender_node_id, "/peer/v1/watchdog/alert", &push)
            .await;
        let failed = match response {
            Ok(ack) => {
                anyhow::ensure!(ack["ok"] == true, "missing watchdog ACK");
                false
            }
            Err(error)
                if crate::auth::peer_http_status(&error)
                    .is_some_and(|s| permanent_push(s.as_u16(), alert.attempts)) =>
            {
                warn!(%error, dispatch = %push.alert.dispatch_id, "watchdog push rejected");
                true
            }
            Err(error) => return Err(error),
        };
        self.db(move |m| {
            let watchdog = WatchdogService::new(m.store.clone());
            let id = &push.alert.dispatch_id;
            if failed {
                watchdog.mark_push_failed(id, kind)?;
            } else {
                watchdog.mark_acked(id, kind, Utc::now().timestamp())?;
            }
            let _ = m.prune_dispatches_in_db();
            Ok(())
        })
        .await?;
        Ok(())
    }

    fn clear_defer_timers_for_pane(&self, key: &PaneKey) {
        self.defer_blocked_since
            .lock()
            .unwrap()
            .retain(|_, (pane, _, _)| pane != key);
    }

    fn clear_defer_tracking_for_pane(&self, key: &PaneKey) {
        self.clear_defer_timers_for_pane(key);
        self.defer_notified
            .lock()
            .unwrap()
            .retain(|_, pane| pane != key);
    }

    fn prune_defer_tracking_to_panes(&self, active_panes: &std::collections::HashSet<PaneKey>) {
        self.defer_blocked_since
            .lock()
            .unwrap()
            .retain(|_, (pane, _, _)| active_panes.contains(pane));
        self.defer_notified
            .lock()
            .unwrap()
            .retain(|_, pane| active_panes.contains(pane));
        let mut waiting = self.waiting.lock().unwrap();
        waiting.retain(|_, entry| active_panes.contains(&entry.pane));
    }

    async fn track_quiet_running_deferrals(
        &self,
        key: &PaneKey,
        last_output_changed: std::time::Instant,
    ) -> Result<()> {
        let pane = key.clone();
        let queued = self
            .db(move |m| Ok(DispatchService::new(m.store.clone()).pending(&pane)?))
            .await?;
        let queued_ids: std::collections::HashSet<String> = queued
            .iter()
            .filter_map(|item| match &item.delivery {
                Delivery::Dispatch(req)
                    if !axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
                        && matches!(
                            req.delivery_mode,
                            DispatchDeliveryMode::Safe
                                | DispatchDeliveryMode::Auto
                                | DispatchDeliveryMode::Queue
                        ) =>
                {
                    Some(req.dispatch_id.clone())
                }
                _ => None,
            })
            .collect();
        let now = std::time::Instant::now();
        // If output just advanced on this sample, the agent is actively producing output,
        // not quiet-running; clear any stale defer timers and wait for actual silence.
        if now.saturating_duration_since(last_output_changed) < Duration::from_millis(50) {
            self.clear_defer_timers_for_pane(key);
            return Ok(());
        }
        let threshold = Duration::from_secs(
            self.running_quiet_notify_secs
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        let kind = gate::DeferBlockKind::RunningQuiet;
        let mut to_notify = Vec::new();
        {
            let mut since = self.defer_blocked_since.lock().unwrap();
            let mut notified = self.defer_notified.lock().unwrap();
            since.retain(|id, (pane, _, _)| pane != key || queued_ids.contains(id));
            notified.retain(|(id, _), pane| pane != key || queued_ids.contains(id));
            for item in queued {
                let Delivery::Dispatch(req) = item.delivery else {
                    continue;
                };
                if !queued_ids.contains(&req.dispatch_id) {
                    continue;
                }
                let first = match since.get_mut(&req.dispatch_id) {
                    Some((_, prev_kind, ts)) if *prev_kind == kind => *ts,
                    _ => {
                        since.insert(req.dispatch_id.clone(), (key.clone(), kind, now));
                        now
                    }
                };
                let effective_start = first.max(last_output_changed);
                if now.saturating_duration_since(effective_start) >= threshold
                    && notified
                        .insert((req.dispatch_id.clone(), kind), key.clone())
                        .is_none()
                {
                    to_notify.push(*req);
                }
            }
        }
        for req in to_notify {
            self.notify_draft_deferred_sender(&req, kind).await;
        }
        Ok(())
    }

    /// Does not let a message of unknown fate block the pane for good. An agent
    /// that has come to rest has no message left that it still has to handle.
    /// So one that it never reported is gone if other words have left the box
    /// since. An alert says nothing that is worth more than all that follows.
    /// Without other words that takes longer. Neither is sent again: it may have
    /// arrived after all. Returns the tasks among them, for their senders.
    fn give_up_lost(&self, pane: &PaneKey, instance: &InstanceId) -> Result<Vec<DispatchRequest>> {
        const REST: Duration = Duration::from_secs(5);
        const SILENCE: Duration = Duration::from_secs(30);
        // It may work, and only have said nothing since the daemon started.
        const UNSURE: Duration = Duration::from_secs(120);
        let record = SessionService::new(self.store.clone())
            .by_instance(instance.as_str())?
            .filter(|r| r.active && r.session.status == axon_proto::v1::SessionStatus::Idle);
        let at_rest = record.is_some();
        let silence = match record.is_some_and(|r| r.state_known) {
            true => SILENCE,
            false => UNSURE,
        };
        let dispatches = DispatchService::new(self.store.clone());
        let watchdog = WatchdogService::new(self.store.clone());
        let lost = watchdog.quarantined_for_pane(pane)?;
        if !at_rest {
            let mut vanished = self.vanished.lock().unwrap();
            let mut unsettled = self.unsettled.lock().unwrap();
            for claim in dispatches.unknown(pane)? {
                vanished.entry(claim.item().id).and_modify(|t| *t = None);
                unsettled.remove(&claim.item().id);
            }
            let mut seen = self.lost_alerts.lock().unwrap();
            for lost in lost {
                seen.remove(&(lost.alert.dispatch_id, lost.alert.kind));
            }
            return Ok(Vec::new());
        }
        let mut given_up = Vec::new();
        let now = Utc::now().timestamp();
        for claim in dispatches.unknown(pane)? {
            let item = claim.item();
            let id = item.id;
            if item.instance_id != *instance {
                continue;
            }
            let start = std::time::Instant::now;
            let removed = {
                let mut vanished = self.vanished.lock().unwrap();
                let since = vanished.get_mut(&id).map(|t| *t.get_or_insert_with(start));
                since.is_some_and(|t| t.elapsed() >= REST)
            };
            let quiet = {
                let mut unsettled = self.unsettled.lock().unwrap();
                unsettled.entry(id).or_insert_with(start).elapsed() >= silence
            };
            if removed || quiet {
                warn!(%pane, item = id, removed, "gave up a message whose delivery remained unknown");
                dispatches.discard_unknown(&claim, now)?;
                self.vanished.lock().unwrap().remove(&id);
                self.unsettled.lock().unwrap().remove(&id);
                if let Delivery::Dispatch(request) = &item.delivery {
                    given_up.push((**request).clone());
                }
            }
        }
        for lost in lost {
            if lost.sender_instance.as_ref() != Some(instance) {
                continue;
            }
            let key = (lost.alert.dispatch_id.clone(), lost.alert.kind);
            let mut seen = self.lost_alerts.lock().unwrap();
            if seen
                .entry(key.clone())
                .or_insert_with(std::time::Instant::now)
                .elapsed()
                >= silence
            {
                warn!(%pane, dispatch = key.0, "gave up an alert whose delivery remained unknown");
                watchdog.resolve_in_flight(&key.0, key.1, false, now)?;
                seen.remove(&key);
            }
        }
        Ok(given_up)
    }

    /// Hands the next message to the agent past its input box, if there is a way.
    /// True if one was taken.
    async fn deliver_direct(
        &self,
        key: &PaneKey,
        physical: &axon_proto::v2::GateObservation,
        alerts: &[AlertDelivery],
        why_not: &mut &'static str,
    ) -> Result<bool> {
        use axon_proto::v1::{ProviderId, SessionStatus};
        let instance = physical.instance_id.clone();
        if self.has_dialog(&instance) {
            *why_not = "a request is open";
            return Ok(false);
        }
        let mailbox = self.mailboxes.takes_prompts(&instance).await;
        // What Claude hears from a hook, it does not take for the word of its
        // user. So a new task still goes through the prompt then. News about the
        // tasks it has given to others may come that way, once its turn is over.
        let hook_only = move |provider| provider == ProviderId::Claude && !mailbox;
        let way = move |provider, idle| Direct {
            idle,
            // The others may pass over a task that comes while they work for the
            // user.
            tasks: !hook_only(provider) && (idle || provider == ProviderId::Claude),
            prompts: mailbox || matches!(provider, ProviderId::Agy | ProviderId::Codex),
            joins: mailbox && provider == ProviderId::Claude,
        };
        let (launch, pane) = (instance.clone(), key.clone());
        let has_alert = !alerts.is_empty();
        let found = self
            .db(move |m| {
                let sessions = SessionService::new(m.store.clone());
                let Some(record) = sessions
                    .by_instance(launch.as_str())?
                    .filter(|r| r.active && r.state_known)
                else {
                    return Ok(Err("the agent has not reported its state"));
                };
                let idle = record.session.status == SessionStatus::Idle;
                let way = way(record.session.provider, idle);
                // To find a way is more work than this.
                let waits = has_alert
                    || DispatchService::new(m.store.clone()).has_direct(&pane, &launch, way)?;
                let provider = record.session.provider;
                let later = Direct {
                    idle: true,
                    tasks: false,
                    ..way
                };
                let service = DispatchService::new(m.store.clone());
                Ok(match () {
                    _ if waits => Ok(record),
                    _ if !idle && way.prompts && service.has_direct(&pane, &launch, later)? => {
                        Err(crate::courier::AFTER_TURN)
                    }
                    _ if !way.prompts => Err(match provider {
                        ProviderId::Claude | ProviderId::Pi => "its plugin is not connected",
                        _ => "there is no such way to this agent",
                    }),
                    _ => Err("a command, or the queue is held"),
                })
            })
            .await?;
        let record = match found {
            Ok(record) => record,
            Err(why) => {
                *why_not = why;
                return Ok(false);
            }
        };
        let provider = record.session.provider;
        let idle = match record.session.status {
            SessionStatus::Idle => true,
            SessionStatus::Running if !hook_only(provider) => false,
            _ => {
                *why_not = "the agent is not idle";
                return Ok(false);
            }
        };
        let route = self.route_or_why(&record, key.pane_id(), &instance, idle, mailbox);
        let route = match route.await {
            Ok(route) => route,
            Err(why) => {
                *why_not = why;
                return Ok(false);
            }
        };
        *why_not = "there was a way, but it did not take the message";
        let gate = axon_proto::v2::GateObservation {
            state: GateState::Running,
            source: "inbox".into(),
            observed_at: Utc::now(),
            ..physical.clone()
        };
        for alert in alerts {
            let id = alert.alert.dispatch_id.clone();
            let kind = alert.alert.kind;
            let observed = gate.clone();
            let (pane, noted) = (key.clone(), alert.alert.clone());
            let Some(claim) = self
                .db(move |m| {
                    let watchdog = WatchdogService::new(m.store.clone());
                    let now = Utc::now().timestamp();
                    let claim = watchdog.claim_inbox_direct(&id, kind, &observed, now)?;
                    if let Some(claim) = &claim {
                        m.note_alert(&pane, &noted, &claim.pointer);
                    }
                    Ok(claim)
                })
                .await?
            else {
                continue;
            };
            let outcome = self
                .put(&instance, &route, &claim.pointer, idle, Kind::News)
                .await;
            self.finish_alert(alert, claim.attempt, outcome).await?;
            return Ok(outcome == WriteOutcome::Delivered);
        }
        let pane = key.clone();
        let launch = instance.clone();
        let Some(claim) = self
            .db(move |m| {
                let service = DispatchService::new(m.store.clone());
                let claim = service.claim_direct(&pane, &launch, way(provider, idle))?;
                if let Some(claim) = &claim {
                    m.note_delivery(&claim.item().delivery);
                }
                Ok(claim)
            })
            .await?
        else {
            return Ok(false);
        };
        let item = claim.item().id;
        let (req, text) = match &claim.item().delivery {
            Delivery::Dispatch(req) => (Some(req.clone()), dispatch_pointer(req)),
            Delivery::Prompt(prompt) => (None, Ok(prompt.text.clone())),
        };
        let outcome = match (&text, &claim.item().delivery) {
            (Ok(text), Delivery::Prompt(prompt)) => {
                let interrupt = prompt.delivery_mode == PromptDeliveryMode::Interrupt;
                self.put_prompt(&record, &route, text, idle, interrupt, None)
                    .await
            }
            (Ok(text), _) => self.put(&instance, &route, text, idle, Kind::News).await,
            (Err(_), _) => WriteOutcome::ZeroWritten,
        };
        let done = req.as_ref().map(|req| req.dispatch_id.clone());
        let confirmed = self
            .db(move |m| {
                let service = DispatchService::new(m.store.clone());
                service.finish(&claim, outcome, Utc::now().timestamp())?;
                m.forget_status(&instance);
                if let Some(id) = done
                    && axon_dispatch::dispatch::is_notice_dispatch_id(&id)
                {
                    let _ = service.close_watch(&id);
                }
                // The report can arrive before the command has ended.
                Ok(outcome == WriteOutcome::UnknownPartialWrite
                    && m.confirm_late(&claim.item().target, &instance)?
                        .contains(&claim.item().id))
            })
            .await?;
        text?;
        let outcome = match (outcome, confirmed) {
            (WriteOutcome::UnknownPartialWrite, true) => WriteOutcome::Delivered,
            (WriteOutcome::UnknownPartialWrite, false) => {
                if let Some(req) = &req {
                    self.notify_unknown_sender(req).await;
                }
                outcome
            }
            _ => outcome,
        };
        if outcome == WriteOutcome::Delivered {
            self.note_sent(item);
        }
        if outcome == WriteOutcome::Delivered
            && let Some(req) = req
        {
            let id = req.dispatch_id;
            self.defer_blocked_since.lock().unwrap().remove(&id);
            self.defer_notified
                .lock()
                .unwrap()
                .retain(|(other, _), _| *other != id);
        }
        Ok(outcome == WriteOutcome::Delivered)
    }

    /// An idle agent starts a turn with the message, but reports that a moment
    /// later. A task that is to wait for its turn must not slip in before.
    pub(crate) fn is_starting(&self, instance: &InstanceId) -> bool {
        const START: Duration = Duration::from_secs(15);
        let mut starting = self.starting.lock().unwrap();
        starting.retain(|_, since| since.elapsed() < START);
        starting.contains_key(instance)
    }

    /// Returns what was noted before.
    fn note_passed(
        &self,
        instance: &InstanceId,
        value: impl FnOnce(&crate::DraftState) -> Option<u32>,
    ) -> Option<u32> {
        let mut drafts = self.drafts.lock().unwrap();
        let draft = drafts.get_mut(instance)?;
        let value = value(draft);
        std::mem::replace(&mut draft.passed, value)
    }

    /// The way for what the user has written elsewhere, and what the agent does.
    /// An agent whose state is not known takes it as well: at worst it joins a
    /// turn. None if it has to go into the input box.
    pub(crate) async fn way_for_prompt(
        &self,
        record: &axon_dispatch::SessionRecord,
        text: &str,
        interrupt: bool,
    ) -> Result<Option<(Route, axon_proto::v2::GateObservation)>> {
        use axon_proto::v1::{ProviderId, SessionStatus};
        let status = match record.session.status {
            SessionStatus::Idle => GateState::Idle,
            SessionStatus::Running if !record.state_known && !interrupt => GateState::Idle,
            SessionStatus::Running => GateState::Running,
            _ => return Ok(None),
        };
        let instance = record.instance_id.parse()?;
        if axon_dispatch::dispatch::is_command(text) || self.has_dialog(&instance) {
            return Ok(None);
        }
        // After Esc, both take a message from the input box only. Claude can end
        // its turn without that, but then a command goes on in the background.
        if interrupt && status == GateState::Running {
            let draft = self.input_draft(&instance).await?;
            let provider = self.providers.registry.get(record.session.provider);
            let has_draft = draft.has_text
                || draft.interrupted && crate::input_box::gives_back(provider.as_deref());
            match record.session.provider {
                ProviderId::Codex => return Ok(None),
                ProviderId::Claude if !has_draft => return Ok(None),
                _ => {}
            }
        }
        let key: PaneKey = record.pane_key.parse()?;
        let Ok(physical) = self.mux.observe_gate(key.pane_id()).await else {
            return Ok(None);
        };
        if physical.instance_id != instance {
            return Ok(None);
        }
        // Codex keeps it until its turn is over.
        let route = self.route(record, key.pane_id(), &instance, true, true);
        let gate = axon_proto::v2::GateObservation {
            state: status,
            source: "inbox".into(),
            observed_at: Utc::now(),
            ..physical
        };
        Ok(route.await.map(|route| (route, gate)))
    }

    /// `interrupt`: the turn is to end first. Claude does that itself. For others
    /// it takes Esc, which only the user can press.
    pub(crate) async fn put_prompt(
        &self,
        record: &axon_dispatch::SessionRecord,
        route: &Route,
        text: &str,
        is_idle: bool,
        interrupt: bool,
        esc: Option<&EscKey>,
    ) -> WriteOutcome {
        let Ok(instance) = record.instance_id.parse() else {
            return WriteOutcome::ZeroWritten;
        };
        let is_claude = record.session.provider == axon_proto::v1::ProviderId::Claude;
        let (is_idle, kind) = match esc {
            _ if !interrupt || is_idle => (is_idle, Kind::Prompt),
            _ if is_claude => (false, Kind::Interrupt),
            None => (false, Kind::Prompt),
            Some(esc) => match self.stop_turn(esc, &instance).await {
                Some(is_over) => (is_over, Kind::Prompt),
                None => return WriteOutcome::ZeroWritten,
            },
        };
        self.put(&instance, route, text, is_idle, kind).await
    }

    /// Presses Esc. None if it must not. Else whether the agent said that its
    /// turn is over: not all do.
    async fn stop_turn(&self, esc: &EscKey, instance: &InstanceId) -> Option<bool> {
        // What is open has to be settled, and `free_box` does that.
        let allowed = Allowed::Turn;
        match self
            .press_esc(esc, Purpose::Interrupt, allowed, Text::MayGo)
            .await
        {
            Ok(Ok((Need::Nothing, _))) => return Some(true),
            Ok(Ok(_)) => {}
            Ok(Err(_)) => return None,
            Err(error) => {
                warn!(%instance, %error, "cannot stop the turn");
                return None;
            }
        }
        #[cfg(test)]
        self.pause("after Esc").await;
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let id = instance.clone();
            let record = self
                .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?));
            if let Ok(Some(record)) = record.await
                && record.session.status == axon_proto::v1::SessionStatus::Idle
            {
                return Some(true);
            }
        }
        Some(false)
    }

    pub(crate) async fn put(
        &self,
        instance: &InstanceId,
        route: &Route,
        text: &str,
        is_idle: bool,
        kind: Kind,
    ) -> WriteOutcome {
        // One that sleeps would lose it, and what the user has typed for one that
        // wakes up goes first.
        let Ok((_hand, None)) = self.hand(instance).await else {
            return WriteOutcome::ZeroWritten;
        };
        #[cfg(test)]
        self.pause("a message in the hand").await;
        // It would take the message for an answer, or refuse it. Looked at last, as a
        // dialog can come while this waits.
        if self.has_dialog(instance) {
            return WriteOutcome::ZeroWritten;
        }
        let now = std::time::Instant::now();
        let handed_at = Utc::now();
        let handed_before = {
            let mut handed = self.sleep.handed.lock().unwrap();
            handed.insert(instance.clone(), handed_at)
        };
        if is_idle {
            // Before it has the message: its report may be very quick.
            self.starting.lock().unwrap().insert(instance.clone(), now);
        }
        self.courier.note(instance, text);
        let begins = Utc::now();
        let outcome = match route {
            Route::Mailbox if self.mailboxes.put(instance, text, kind).await => {
                WriteOutcome::Delivered
            }
            Route::Mailbox => WriteOutcome::ZeroWritten,
            route => {
                // Before it has the message: its report may be very quick.
                let before = self.note_passed(instance, |d| Some(d.tracker.submits()));
                let outcome = self.courier.send(instance, route, text, kind).await;
                if outcome == WriteOutcome::ZeroWritten {
                    self.note_passed(instance, |_| before);
                }
                outcome
            }
        };
        if outcome == WriteOutcome::ZeroWritten {
            self.courier.unnote(instance, text);
            let mut handed = self.sleep.handed.lock().unwrap();
            if handed.get(instance) == Some(&handed_at) {
                match handed_before {
                    Some(before) => handed.insert(instance.clone(), before),
                    None => handed.remove(instance),
                };
            }
            drop(handed);
            // Another message may have begun a turn since.
            let mut starting = self.starting.lock().unwrap();
            if starting.get(instance) == Some(&now) {
                starting.remove(instance);
            }
        } else {
            self.sent_after_esc(instance, begins);
            let mut last = self.last_sent.lock().unwrap();
            last.insert(instance.clone(), Utc::now());
        }
        outcome
    }

    async fn finish_alert(
        &self,
        alert: &AlertDelivery,
        attempt: u64,
        outcome: WriteOutcome,
    ) -> Result<()> {
        let id = alert.alert.dispatch_id.clone();
        let kind = alert.alert.kind;
        let remote_target = alert.alert.pane_key.node_id() != self.store.owner();
        self.db(move |m| {
            let watchdog = WatchdogService::new(m.store.clone());
            watchdog.finish_inbox(&id, kind, attempt, outcome)?;
            if outcome == WriteOutcome::Delivered {
                watchdog.mark_acked(&id, kind, Utc::now().timestamp())?;
                let _ = m.prune_dispatches_in_db();
                if remote_target {
                    m.heartbeat_wake.notify_one();
                }
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn deliver_pane(
        &self,
        key: &PaneKey,
        alerts: &[AlertDelivery],
    ) -> Result<bool> {
        let mut held = Held::default();
        let sent = self.try_deliver(key, alerts, &mut held).await?;
        let sets_up = held.sets_up;
        if !sent && let Some(reason) = held.reason {
            self.note_wait(key, reason, held).await?;
        }
        let Some(start) = sets_up else {
            return Ok(sent);
        };
        // Nothing else goes to this pane until then, and the next pass follows at once.
        Ok(self.until_set_up(start).await)
    }

    /// Tells clients why the first message of the user waits, if that is new.
    async fn note_wait(&self, key: &PaneKey, reason: WaitsFor, held: Held) -> Result<()> {
        let item = self.note_first(key, reason, held.instance).await?;
        let mut waiting = self.waiting.lock().unwrap();
        // The user may have taken one back.
        waiting.retain(|id, w| w.pane != *key || item.is_some_and(|(item, ..)| item == *id));
        let Some((item, written, reason)) = item else {
            return Ok(());
        };
        let entry = waiting.entry(item).or_insert_with(|| Waiting {
            pane: key.clone(),
            written: chrono::DateTime::from_timestamp(written, 0).unwrap_or_else(Utc::now),
            logged: None,
        });
        let waited = Utc::now() - entry.written;
        // Every key would change one into the other.
        let kind = match reason {
            WaitsFor::Typing => WaitsFor::Draft,
            reason => reason,
        };
        if waited >= LONG_WAIT && entry.logged != Some(kind) {
            entry.logged = Some(kind);
            let waited = waited.num_seconds();
            info!(pane = %key, item, ?reason, no_direct_way = held.direct, waited, "a message of the user waits");
        }
        Ok(())
    }

    /// Whether the text in the box is still being written.
    fn is_typing(&self, instance: &InstanceId) -> bool {
        let last = self.last_key(instance);
        last.is_some_and(|at| Utc::now() - at < chrono::Duration::from_std(PAUSE).unwrap())
    }

    /// `item` has left the queue.
    pub(crate) fn note_sent(&self, item: i64) {
        if let Some(entry) = self.waiting.lock().unwrap().remove(&item)
            && entry.logged.is_some()
        {
            let waited = (Utc::now() - entry.written).num_seconds();
            info!(pane = %entry.pane, item, waited, "a message of the user was sent after a wait");
        }
    }

    async fn try_deliver(
        &self,
        key: &PaneKey,
        alerts: &[AlertDelivery],
        held: &mut Held,
    ) -> Result<bool> {
        if key.backend() != PaneBackend::Native || key.node_id() != self.store.owner() {
            return Ok(false);
        }
        let Ok(physical) = self.mux.observe_gate(key.pane_id()).await else {
            self.clear_defer_tracking_for_pane(key);
            held.reason = Some(WaitsFor::Other);
            return Ok(false);
        };
        held.instance = Some(physical.instance_id.clone());
        if self.wakes_up(&physical.instance_id) {
            held.reason = Some(WaitsFor::Starting);
            return Ok(false);
        }
        if self.is_starting(&physical.instance_id) {
            // It has just been given another one.
            held.reason = Some(WaitsFor::Turn);
            held.direct = "it begins with the message before";
            return Ok(false);
        }
        let direct = self.deliver_direct(key, &physical, alerts, &mut held.direct);
        if direct.await? {
            return Ok(true);
        }
        let pane = key.clone();
        let instance = physical.instance_id.clone();
        // pending_panes also lists quarantined writes. Do not poll the
        // physical process or try to drain them until they are settled.
        let (quarantined, given_up, has_prompt) = self
            .db(move |m| {
                let given_up = m.give_up_lost(&pane, &instance)?;
                let queued = DispatchService::new(m.store.clone()).pending(&pane)?;
                let has_prompt = queued.iter().any(|item| {
                    item.instance_id == instance && matches!(item.delivery, Delivery::Prompt(_))
                });
                let has_unknown_item = DispatchService::new(m.store.clone())
                    .unknown(&pane)?
                    .iter()
                    .any(|claim| claim.item().instance_id == instance);
                if has_unknown_item {
                    return Ok((true, given_up, has_prompt));
                }
                let has_unknown_alert = WatchdogService::new(m.store.clone())
                    .quarantined_for_pane(&pane)?
                    .iter()
                    .any(|a| a.sender_instance.as_ref() == Some(&instance));
                Ok((has_unknown_alert, given_up, has_prompt))
            })
            .await?;
        for request in given_up {
            self.notify_unknown_sender(&request).await;
        }
        if quarantined {
            held.reason = Some(WaitsFor::Other);
            return Ok(false);
        }
        let sender = if has_prompt {
            Sender::User
        } else {
            Sender::Agent
        };
        let gate::GateSample {
            gate,
            block_kind,
            takes_input,
            last_output_changed,
            only_for_user,
            refusal,
            sets_up,
        } = self
            .gate_with_meta(key, &physical.instance_id, sender)
            .await;
        held.sets_up = sets_up;
        held.reason = refusal.map(|refusal| match refusal {
            // That way does not need the box, whatever is in it or over it.
            gate::Refusal::Draft | gate::Refusal::MaybeMenu
                if held.direct == crate::courier::AFTER_TURN =>
            {
                WaitsFor::Turn
            }
            gate::Refusal::Draft if self.is_typing(&physical.instance_id) => WaitsFor::Typing,
            refusal => refusal.waits_for(),
        });
        if let Some(kind @ (gate::DeferBlockKind::Draft | gate::DeferBlockKind::StateUnknown)) =
            block_kind
        {
            let pane = key.clone();
            let queued = self
                .db(move |m| Ok(DispatchService::new(m.store.clone()).pending(&pane)?))
                .await?;
            let queued_ids: std::collections::HashSet<String> = queued
                .iter()
                .filter_map(|item| match &item.delivery {
                    Delivery::Dispatch(req)
                        if !axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) =>
                    {
                        Some(req.dispatch_id.clone())
                    }
                    _ => None,
                })
                .collect();
            let now = std::time::Instant::now();
            let threshold = Duration::from_secs(
                self.draft_defer_notify_secs
                    .load(std::sync::atomic::Ordering::Relaxed),
            );
            let mut to_notify = Vec::new();
            {
                let mut since = self.defer_blocked_since.lock().unwrap();
                let mut notified = self.defer_notified.lock().unwrap();
                since.retain(|id, (pane, _, _)| pane != key || queued_ids.contains(id));
                notified.retain(|(id, _), pane| pane != key || queued_ids.contains(id));
                for item in queued {
                    let Delivery::Dispatch(req) = item.delivery else {
                        continue;
                    };
                    if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) {
                        continue;
                    }
                    let first = match since.get_mut(&req.dispatch_id) {
                        Some((_, prev_kind, ts)) if *prev_kind == kind => *ts,
                        _ => {
                            since.insert(req.dispatch_id.clone(), (key.clone(), kind, now));
                            now
                        }
                    };
                    if now.saturating_duration_since(first) >= threshold
                        && notified
                            .insert((req.dispatch_id.clone(), kind), key.clone())
                            .is_none()
                    {
                        to_notify.push(*req);
                    }
                }
            }
            for req in to_notify {
                self.notify_draft_deferred_sender(&req, kind).await;
            }
            return Ok(false);
        }
        // Clear Draft/StateUnknown timers immediately once cleared (#67).
        if block_kind != Some(gate::DeferBlockKind::RunningQuiet) {
            self.clear_defer_timers_for_pane(key);
        }
        if matches!(gate.state, GateState::Unknown | GateState::Waiting) {
            if block_kind == Some(gate::DeferBlockKind::RunningQuiet)
                && let Some(last_changed) = last_output_changed
            {
                self.track_quiet_running_deferrals(key, last_changed)
                    .await?;
            }
            return Ok(false);
        }
        // A stale sender launch must not block the current launch.
        for alert in alerts.iter().filter(|_| !only_for_user) {
            let id = alert.alert.dispatch_id.clone();
            let kind = alert.alert.kind;
            let observed = gate.clone();
            let (pane, noted) = (key.clone(), alert.alert.clone());
            if let Some(claim) = self
                .db(move |m| {
                    let claim = WatchdogService::new(m.store.clone()).claim_inbox_if(
                        &id,
                        kind,
                        Some(&observed),
                        Utc::now().timestamp(),
                        takes_input,
                    )?;
                    if let Some(claim) = &claim {
                        m.note_alert(&pane, &noted, &claim.pointer);
                    }
                    Ok(claim)
                })
                .await?
            {
                let mode = if takes_input {
                    DispatchDeliveryMode::CutIn
                } else {
                    DispatchDeliveryMode::Safe
                };
                let outcome = self
                    .inject_unconfirmed(key, &gate, &claim.pointer, mode)
                    .await;
                self.finish_alert(alert, claim.attempt, outcome).await?;
                return Ok(outcome == WriteOutcome::Delivered);
            }
        }
        let pane = key.clone();
        let observed = gate.clone();
        if let Some(claim) = self
            .db(move |m| {
                let service = DispatchService::new(m.store.clone());
                let claim = if only_for_user {
                    service.claim_from_user(&pane, &observed)?
                } else if takes_input {
                    service.claim_during_turn(&pane, &observed)?
                } else {
                    service.claim(&pane, &observed)?
                };
                if let Some(claim) = &claim {
                    m.note_delivery(&claim.item().delivery);
                }
                Ok(claim)
            })
            .await?
        {
            let item = claim.item().id;
            let mut pointer = pointer(&claim.item().delivery);
            if let Ok((_, mode @ (DispatchDeliveryMode::Safe | DispatchDeliveryMode::Auto))) =
                &mut pointer
                && takes_input
            {
                // It may also begin a turn between the text and Enter.
                *mode = DispatchDeliveryMode::CutIn;
            }
            let is_prompt = matches!(claim.item().delivery, Delivery::Prompt(_));
            let outcome = match &pointer {
                Ok((text, mode)) if is_prompt => {
                    self.inject_prompt(key, &gate, text, *mode, Sender::User)
                        .await
                }
                Ok((text, mode)) => self.inject(key, &gate, text, *mode, Sender::Agent).await,
                Err(_) => WriteOutcome::ZeroWritten,
            };
            let dispatch = match &claim.item().delivery {
                Delivery::Dispatch(req) => Some((**req).clone()),
                Delivery::Prompt(_) => None,
            };
            let close_notice = match &claim.item().delivery {
                Delivery::Dispatch(req)
                    if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) =>
                {
                    Some(req.dispatch_id.clone())
                }
                _ => None,
            };
            let instance = gate.instance_id.clone();
            let confirmed = self
                .db(move |m| {
                    let service = DispatchService::new(m.store.clone());
                    service.finish(&claim, outcome, Utc::now().timestamp())?;
                    // A delivered prompt changes the stored status.
                    m.forget_status(&instance);
                    if let Some(id) = close_notice {
                        let _ = service.close_watch(&id);
                    }
                    // The report can arrive just after the time was up.
                    let id = claim.item().id;
                    Ok(outcome == WriteOutcome::UnknownPartialWrite
                        && m.confirm_late(&claim.item().target, &instance)?
                            .contains(&id))
                })
                .await?;
            let outcome = if confirmed {
                WriteOutcome::Delivered
            } else {
                outcome
            };
            if let Some(req) = dispatch {
                if outcome == WriteOutcome::Delivered {
                    let id = req.dispatch_id;
                    self.defer_blocked_since.lock().unwrap().remove(&id);
                    self.defer_notified
                        .lock()
                        .unwrap()
                        .retain(|(did, _), _| did != &id);
                } else if outcome == WriteOutcome::UnknownPartialWrite {
                    self.notify_unknown_sender(&req).await;
                }
            }
            pointer?;
            if outcome == WriteOutcome::Delivered {
                self.note_sent(item);
            }
            return Ok(outcome == WriteOutcome::Delivered);
        }
        // Nothing is in the way, but the first message does not want to go yet.
        held.reason = Some(match gate.state {
            GateState::Running => WaitsFor::Turn,
            _ => WaitsFor::Other,
        });
        if block_kind == Some(gate::DeferBlockKind::RunningQuiet)
            && let Some(last_changed) = last_output_changed
        {
            self.track_quiet_running_deferrals(key, last_changed)
                .await?;
        }
        Ok(false)
    }

    /// Delete what was sent to panes that are gone.
    pub(crate) fn clean_files(&self) {
        let mesh = self.clone();
        tokio::spawn(async move {
            if let Err(error) = crate::files::clean(&mesh).await {
                warn!(%error, "cannot delete the files of closed panes");
            }
        });
    }

    async fn supervise(&self) {
        let mut tick = interval(Duration::from_millis(300));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut looks = HashMap::new();
        let mut stop = self.stop.clone();
        let mut panes = HashSet::new();
        let mut clean_at = Some(Instant::now() + CLEAN_AFTER);
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = tick.tick() => {}
            }
            if clean_at.is_some_and(|at| at <= Instant::now()) {
                clean_at = None;
                self.clean_files();
            }
            let watermarks = match self.reconcile_runtime().await {
                Ok(live) => {
                    if panes.iter().any(|id| !live.contains_key(id)) {
                        // Always wait anew: a run that was already due could come
                        // before this exit is recorded, and would miss the pane.
                        clean_at = Some(Instant::now() + CLEAN_AFTER);
                    }
                    panes = live.keys().cloned().collect();
                    live
                }
                Err(error) => {
                    warn!(%error, "cannot refresh shim watermarks");
                    HashMap::new()
                }
            };
            if let Err(error) = self.observe_targets(&watermarks, &mut looks).await {
                warn!(%error, "watchdog scan failed");
            }
        }
    }

    // Startup recovery would invalidate active claims. During normal operation
    // accept only individual matching records, never infer death from absence.
    async fn reconcile_runtime(&self) -> Result<HashMap<InstanceId, u64>> {
        let _guard = self.lifecycle.lock().await;
        // The amount of output only tells the watchdog, which counts in seconds,
        // that there was some.
        let report = self
            .mux
            .reconcile_shims_within(Duration::from_secs(1))
            .await?;
        let (live, exits) = self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                let mut live = HashMap::new();
                let mut counts = HashMap::new();
                for id in report
                    .live
                    .iter()
                    .map(|h| &h.instance_id)
                    .chain(report.exits.iter().map(|e| &e.instance_id))
                {
                    *counts.entry(id).or_insert(0) += 1;
                }
                let mut hellos: Vec<_> = report.live.iter().collect();
                hellos.retain(|h| counts[&h.instance_id] == 1);
                for (hello, is_live) in hellos.iter().zip(tree.mark_all_live(&hellos)?) {
                    if is_live {
                        live.insert(hello.instance_id.clone(), hello.output_offset);
                    }
                }
                let mut exits = vec![];
                for exit in &report.exits {
                    if counts[&exit.instance_id] != 1 {
                        continue;
                    }
                    let persist = axon_dispatch::PersistService::new(m.store.clone());
                    let outcome = match persist.record_exit(exit) {
                        Ok(outcome) => outcome,
                        // It is of no pane that is known here.
                        Err(axon_dispatch::Error::Conflict(_)) => continue,
                        // The shim keeps it until it is acknowledged.
                        Err(error) => {
                            warn!(%error, pane_id = %exit.pane_id, "cannot store a shim exit yet");
                            continue;
                        }
                    };
                    if outcome == axon_dispatch::persist::ExitPersistOutcome::PreservedFailedRestore
                    {
                        warn!(
                            pane_id = %exit.pane_id,
                            instance_id = %exit.instance_id,
                            exit_code = ?exit.exit_code,
                            "restored persisted agent exited quickly with error; preserving persistence record without auto-retry"
                        );
                    }
                    exits.push(exit.clone());
                }
                if !exits.is_empty() {
                    let _ = m.prune_dispatches_in_db();
                }
                Ok((live, exits))
            })
            .await?;
        for exit in exits {
            if let Err(error) = self
                .mux
                .ack_exit_record(&exit.pane_id, &exit.instance_id)
                .await
            {
                warn!(%error, "cannot acknowledge shim exit");
            }
        }
        self.prune_pane_output_activity(&live);
        self.forget_exited(&live).await?;
        // Under self.lifecycle, no spawn_with_pane_id is in progress. Retire
        // stale `creating` panes (spawn timeout > 15s) or already-`closing`
        // panes whose shim is confirmed absent so they never pin snapshot_complete=false.
        let now = Utc::now().timestamp();
        let candidates = self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                let mut list = tree.stale_creating(now - 15)?;
                list.extend(tree.closing_instances()?);
                let before = tree.stale_creating(m.started.timestamp())?;
                let before: HashSet<_> = before.into_iter().map(|p| p.instance_id).collect();
                Ok((list, before))
            })
            .await?;
        let (candidates, before) = candidates;
        let current_boot = axon_mux::boot_id();
        let mut absent_exits = Vec::new();
        for pane in candidates {
            if live.contains_key(&pane.instance_id) {
                continue;
            }
            if !self
                .mux
                .probe_shim_absent(pane.pane_key.pane_id(), &pane.instance_id)
                .await
                .unwrap_or(false)
            {
                continue;
            }
            if pane.lifecycle_state == PaneLifecycleState::Closing
                && pane.boot_id.as_deref() == Some(current_boot.as_str())
                && let (Some(pid), Some(start)) = (pane.child_pid, pane.child_start_time)
                && axon_mux::read_start_time(pid) == Some(start)
            {
                continue;
            }
            let reason = if pane.lifecycle_state == PaneLifecycleState::Creating {
                "spawn_timeout"
            } else {
                "shim_lost"
            };
            absent_exits.push(axon_proto::v2::ShimExitRecord {
                pane_id: pane.pane_key.pane_id().to_owned(),
                instance_id: pane.instance_id,
                exit_code: None,
                exit_reason: reason.into(),
                exited_at: Utc::now(),
                final_offset: 0,
            });
        }
        if !absent_exits.is_empty() {
            self.db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                for exit in &absent_exits {
                    if before.contains(&exit.instance_id) {
                        let sleep = axon_dispatch::SleepService::new(m.store.clone());
                        let _ = sleep.rest(&exit.instance_id);
                    }
                    let _ = tree.record_exit(exit);
                }
                let _ = m.prune_dispatches_in_db();
                Ok(())
            })
            .await?;
        }
        Ok(live)
    }

    async fn observe_targets(
        &self,
        live: &HashMap<InstanceId, u64>,
        looks: &mut HashMap<InstanceId, Look>,
    ) -> Result<()> {
        let (targets, exited, marks) = self
            .db(|m| {
                let mut targets: HashMap<InstanceId, Vec<_>> = HashMap::new();
                for (req, instance) in WatchdogService::new(m.store.clone()).active_dispatches()? {
                    if req.target.node_id() == m.store.owner()
                        && !axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
                    {
                        targets.entry(instance).or_default().push(req);
                    }
                }
                let tree = WorkspaceTreeService::new(m.store.clone());
                // Those that the tree does not know are left alone.
                let mut exited = HashMap::new();
                for id in targets.keys() {
                    if let Ok(pane) = tree.instance(id) {
                        exited.insert(
                            id.clone(),
                            pane.lifecycle_state == PaneLifecycleState::Exited,
                        );
                    }
                }
                let marks = match targets.is_empty() {
                    true => HashMap::new(),
                    false => SessionService::new(m.store.clone()).marks()?,
                };
                Ok((targets, exited, marks))
            })
            .await?;
        looks.retain(|id, _| targets.contains_key(id));
        let mut samples = Vec::new();
        for (id, tasks) in targets {
            let Some(&has_exited) = exited.get(&id) else {
                continue;
            };
            let is_connected = live.contains_key(&id);
            let last = looks.get(&id);
            let before = last.and_then(|look| look.offset);
            // A look can know of more output than the shim has told since.
            // Without a shim the last amount stays, to notice what comes after it.
            let offset = live.get(&id).copied().max(before);
            let activity = is_connected && before.is_some_and(|old| Some(old) < offset);
            let seen = SeenTarget {
                mark: marks.get(id.as_str()).cloned(),
                connected: is_connected,
            };
            let certain = match (has_exited, is_connected) {
                (true, _) => Some(TargetState::Exited),
                (false, false) => Some(TargetState::Gate(GateState::Unknown)),
                (false, true) => None,
            };
            let state = certain.or_else(|| last?.still_holds(&seen, offset));
            let mut look = Look {
                at: Instant::now(),
                sampled_offset: offset,
                offset,
                seen,
                state,
                told: None,
            };
            if let (Some(_), Some(last)) = (state, last) {
                look.told = last.told.clone();
                if last.state == state && last.seen == look.seen {
                    look.at = last.at;
                    look.sampled_offset = last.sampled_offset;
                }
            }
            looks.insert(id.clone(), look);
            samples.push(Sample {
                id,
                state,
                is_assumed: certain.is_none(),
                activity,
                tasks,
            });
        }
        let (known, mut unknown): (Vec<_>, Vec<_>) =
            samples.into_iter().partition(|s| s.state.is_some());
        unknown.extend(self.tell_watchdog(known, looks).await?);
        let mut fresh = JoinSet::new();
        for sample in unknown {
            let mesh = self.clone();
            fresh.spawn(async move { mesh.look_at_target(sample).await });
        }
        while let Some(sample) = fresh.join_next().await {
            let (mut sample, output) = sample?;
            if let Some(look) = looks.get_mut(&sample.id) {
                sample.activity |= look.offset.is_some() && look.offset < output;
                look.at = Instant::now();
                look.offset = look.offset.max(output);
                look.sampled_offset = look.offset;
                look.state = sample.state;
                look.told = None;
            }
            self.tell_watchdog(vec![sample], looks).await?;
        }
        Ok(())
    }

    /// Also returns the amount of output by now, which may be more than what
    /// the shim said last.
    async fn look_at_target(&self, mut sample: Sample) -> (Sample, Option<u64>) {
        let gate = self
            .gate(&sample.tasks[0].target, &sample.id, Sender::Agent)
            .await;
        let output = {
            let activity = self.pane_output_activity.lock().unwrap();
            activity.get(&sample.id).map(|output| output.last_offset)
        };
        sample.state = Some(match gate.source.eq_ignore_ascii_case("shell") {
            true => TargetState::Shell,
            false
                if matches!(gate.state, GateState::Idle | GateState::Done)
                    && self.has_background_work(&sample.id).await =>
            {
                TargetState::Background
            }
            false => TargetState::Gate(gate.state),
        });
        sample.is_assumed = false;
        (sample, output)
    }

    async fn has_background_work(&self, id: &InstanceId) -> bool {
        let id = id.to_string();
        let session = self.db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(&id)?));
        session.await.ok().flatten().is_some_and(|record| {
            let mut tasks = record.session.background_tasks.iter();
            tasks.any(|task| task.status == axon_proto::v1::BackgroundTaskStatus::Running)
        })
    }

    /// Returns the targets that have to be looked at before anything is said.
    async fn tell_watchdog(
        &self,
        mut samples: Vec<Sample>,
        looks: &mut HashMap<InstanceId, Look>,
    ) -> Result<Vec<Sample>> {
        // The watchdog counts in seconds. The same once more tells it nothing.
        let now = Utc::now().timestamp();
        samples.retain(|sample| {
            let (Some(look), Some(state)) = (looks.get_mut(&sample.id), sample.state) else {
                return true;
            };
            let tasks = sample.tasks.iter().map(|r| r.dispatch_id.clone()).collect();
            let told = Some((now, state, tasks));
            let is_new = sample.activity || look.told != told;
            look.told = told;
            is_new
        });
        if samples.is_empty() {
            return Ok(samples);
        }
        self.db(move |m| {
            let watchdog = WatchdogService::new(m.store.clone());
            let mut unsure = Vec::new();
            for sample in samples {
                let Some(state) = sample.state else {
                    continue;
                };
                let mut is_enough = true;
                for task in &sample.tasks {
                    let observation = TargetObservation {
                        instance_id: &sample.id,
                        round: task.round,
                        observed_at: Utc::now().timestamp(),
                        state,
                        activity: sample.activity,
                        // No permission to export terminal history in Phase 1.
                        tail_lines: &[],
                    };
                    let id = &task.dispatch_id;
                    let result = match sample.is_assumed {
                        true => watchdog.assume_target(id, &observation).map(|enough| {
                            is_enough &= enough;
                        }),
                        false => watchdog.observe_target(id, &observation).map(|alerts| {
                            if !alerts.is_empty() {
                                m.notify.notify_one();
                            }
                        }),
                    };
                    if let Err(error) = result {
                        warn!(%error, "cannot persist watchdog observation");
                    }
                }
                if state == TargetState::Exited {
                    let _ = m.prune_dispatches_in_db();
                }
                if !is_enough {
                    unsure.push(sample);
                }
            }
            Ok(unsure)
        })
        .await
    }
}

/// What the watchdog hears about the target of some tasks.
struct Sample {
    id: InstanceId,
    /// None until somebody has looked.
    state: Option<TargetState>,
    /// From an earlier look, so nobody may be alerted because of it.
    is_assumed: bool,
    activity: bool,
    tasks: Vec<DispatchRequest>,
}

/// What tells without a look at the processes that a target may have changed.
#[derive(Clone, PartialEq)]
struct SeenTarget {
    mark: Option<SessionMark>,
    connected: bool,
}

/// How the watchdog found the target of a task.
///
/// To look at the processes of a pane costs a `ps`, which reads those of the
/// whole system. So that is done at once when the agent reports something else,
/// and otherwise only from time to time.
struct Look {
    at: Instant,
    /// The amount of output at that time, and now.
    sampled_offset: Option<u64>,
    offset: Option<u64>,
    seen: SeenTarget,
    state: Option<TargetState>,
    /// When the watchdog heard it, for which tasks.
    told: Option<(i64, TargetState, Vec<String>)>,
}

impl Look {
    /// The agent may have ended, which its shell shows with a prompt.
    const WITH_OUTPUT: Duration = Duration::from_secs(1);
    const QUIET: Duration = Duration::from_secs(5);

    fn still_holds(&self, now: &SeenTarget, offset: Option<u64>) -> Option<TargetState> {
        let time = match self.sampled_offset == offset {
            true => Self::QUIET,
            false => Self::WITH_OUTPUT,
        };
        self.state
            .filter(|_| self.seen == *now && self.at.elapsed() < time)
    }
}

fn pointer(delivery: &Delivery) -> Result<(String, DispatchDeliveryMode)> {
    use DispatchDeliveryMode::*;
    match delivery {
        Delivery::Prompt(prompt) => {
            let mode = match prompt.delivery_mode {
                PromptDeliveryMode::Auto => Auto,
                PromptDeliveryMode::Queue => Queue,
                PromptDeliveryMode::CutIn => CutIn,
                PromptDeliveryMode::Interrupt => Interrupt,
            };
            Ok((prompt.text.clone(), mode))
        }
        Delivery::Dispatch(req) => Ok((
            dispatch_pointer(req)?,
            axon_dispatch::dispatch::delivery_mode(req),
        )),
    }
}

pub(crate) fn dispatch_pointer(req: &DispatchRequest) -> Result<String> {
    if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) {
        return Ok(req.headline.clone());
    }
    let channel = req.channel_id.as_ref().context("missing channel")?;
    let sender = req
        .sender_pane_key
        .as_ref()
        .map_or_else(|| req.sender_node_id.clone(), |key| key.to_string());
    let mut text = format!(
        "[axon] dispatch={} from={sender} | axon channel read {channel}",
        req.dispatch_id
    );
    let destination = if req.sender_pane_key.is_some() {
        sender.as_str()
    } else {
        "-"
    };
    text.push_str(&format!(
        r#" | axon reply {destination} {channel} "DONE: ..." --dispatch-id {}"#,
        req.dispatch_id
    ));
    text.push_str(" | ");
    text.push_str(&req.headline);
    Ok(text)
}

// A fast alert can beat the initial sender-side receipt. The first three
// backoffs total at least seven seconds, beyond the three-second RPC timeout.
fn permanent_push(code: u16, attempts: u64) -> bool {
    matches!(code, 400 | 403 | 409 | 422) || (code == 404 && attempts >= 3)
}

#[test]
fn push_rejections_allow_receipt_race() {
    for code in [400, 403, 409, 422] {
        assert!(permanent_push(code, 0));
    }
    assert!(!permanent_push(404, 2));
    assert!(permanent_push(404, 3));
    assert!(!permanent_push(503, 10));
}

#[test]
fn notice_dispatch_prefixes_deliver_verbatim_without_task_wrapper() {
    for prefix in ["reply-abc", "chconf-abc", "notice-abc"] {
        let req = DispatchRequest {
            dispatch_id: prefix.into(),
            target: "a:p1".parse().unwrap(),
            round: None,
            channel_id: Some("a/ch1".parse().unwrap()),
            doc_path: None,
            headline: "BLOCKED: [channel] external edit conflict channel=a/ch1 | review disk changes then run: axon channel accept a/ch1".into(),
            delivery_mode: DispatchDeliveryMode::Queue,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: "b".into(),
            sender_pane_key: None,
        };
        let rendered = dispatch_pointer(&req).unwrap();
        assert_eq!(rendered, req.headline, "prefix={prefix}");
        assert!(!rendered.contains("[axon] dispatch="));
        assert!(!rendered.contains("axon reply"));
    }
}

#[tokio::test]
async fn held_back_dispatch_says_why_and_arrives_by_itself() -> Result<()> {
    use axon_proto::{v1::SessionStatus, v2::DispatchStatus};
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key) = (&f.mesh, &f.pane.pane_key);
    mesh.draft_defer_notify_secs
        .store(600, std::sync::atomic::Ordering::Relaxed);
    let dispatches = DispatchService::new(mesh.store.clone());
    let notice = |kind: &str| -> Option<String> {
        let digest = axon_proto::auth::sha256_hex(format!("{kind}:d-1"));
        let id = format!("reply-{}", &digest[..48]);
        dispatches.lookup(&id).ok().map(|(req, _)| req.headline)
    };
    // As if so many seconds had passed, whatever the speed of this machine.
    let pass = |seconds| {
        for (_, _, since) in mesh.defer_blocked_since.lock().unwrap().values_mut() {
            *since = since.checked_sub(Duration::from_secs(seconds)).unwrap();
        }
    };

    // 1. The agent has not reported anything yet.
    let req = f.dispatch("d-1", DispatchDeliveryMode::Queue)?;
    assert_eq!(mesh.submit(&req).await?.status, DispatchStatus::Queued);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(notice("state-unknown"), None);
    pass(600);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(
        notice("state-unknown")
            .unwrap()
            .contains(axon_proto::words::WAITS_FOR_STATE.get())
    );

    // 2. It is idle, but the user is typing.
    f.report(SessionStatus::Idle)?;
    f.keys("first").await?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    pass(400);
    // Sending it starts a turn and resets the clock.
    f.keys("\r").await?;
    f.report(SessionStatus::Running)?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    f.report(SessionStatus::Idle)?;
    f.keys("second").await?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    pass(300);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(notice("draft-deferred"), None);
    pass(300);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(
        notice("draft-deferred")
            .unwrap()
            .contains(axon_proto::words::WAITS_FOR_DRAFT.get())
    );
    assert_eq!(f.received().await?, "");

    mesh.prune_defer_tracking_to_panes(&std::collections::HashSet::new());
    assert!(mesh.defer_blocked_since.lock().unwrap().is_empty());
    assert!(mesh.defer_notified.lock().unwrap().is_empty());

    // 3. The user clears the box.
    f.keys("\x03").await?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert_eq!(dispatches.receipt("d-1")?.status, DispatchStatus::Delivered);
    assert!(f.received().await?.ends_with("\x1b[201~\r"));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_alert_without_a_known_sender_does_not_keep_its_pane_busy() -> Result<()> {
    use crate::way_out_tests::alert_for;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    assert!(alert_for(&f, None)?[0].sender_instance.is_none());
    assert!(f.mesh.pending_work()?.is_empty());
    // It is not lost: whoever looks at the inbox still finds it.
    let watchdog = WatchdogService::new(f.mesh.store.clone());
    assert_eq!(watchdog.pending()?.len(), 1);

    let f = crate::agent_fixture::AgentFixture::new().await?;
    alert_for(&f, Some(f.pane.instance_id.clone()))?;
    let work = f.mesh.pending_work()?;
    let alerts = &work[&Destination::Pane(f.pane.pane_key.clone())];
    assert_eq!(
        alerts[0].sender_instance.as_ref(),
        Some(&f.pane.instance_id)
    );
    Ok(())
}

#[tokio::test]
async fn a_running_agent_gets_a_dispatch_at_once_if_its_box_is_empty() -> Result<()> {
    use axon_proto::{
        v1::SessionStatus::*,
        v2::DispatchStatus::{BlockedWaiting, Delivered, Queued},
    };
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let mesh = &f.mesh;
    let dispatches = DispatchService::new(mesh.store.clone());
    let submit = |id: &'static str, mode| {
        let req = f.dispatch(id, mode);
        async move { Ok::<_, anyhow::Error>(mesh.submit(&req?).await?.status) }
    };
    let status = |id: &str| dispatches.receipt(id).map(|r| r.status);
    // Without hooks nobody knows whether a dialog is open, so it waits.
    f.report(Running)?;
    submit("now", DispatchDeliveryMode::Safe).await?;
    assert!(!f.deliver().await?);

    f.hook(serde_json::json!({"hook_event_name": "SessionStart"}))?;
    f.report(Running)?;
    // The default does not wait for the end of the turn, and presses Enter.
    assert!(f.deliver().await?);
    assert_eq!(status("now")?, Delivered);
    let first = f.received().await?;
    assert!(first.contains("dispatch=now"), "{first:?}");
    assert!(first.ends_with("\x1b[201~\r"), "{first:?}");

    // Unsent text holds it back.
    f.keys("half a sen").await?;
    submit("draft", DispatchDeliveryMode::Safe).await?;
    assert!(!f.deliver().await?);
    assert_eq!(status("draft")?, Queued);
    assert_eq!(f.received().await?, first);

    // So does a menu, where Enter would choose for the user.
    f.keys("\x03").await?;
    f.report(Waiting)?;
    assert!(!f.deliver().await?);
    assert_eq!(
        submit("menu", DispatchDeliveryMode::Safe).await?,
        BlockedWaiting
    );
    assert_eq!(f.received().await?, first);

    // An agent that has not reported anything is left alone.
    f.report(Running)?;
    let sessions = axon_dispatch::SessionService::new(mesh.store.clone());
    let mut record = sessions
        .by_instance(f.pane.instance_id.as_str())?
        .expect("a session");
    record.state_known = false;
    sessions.upsert(&record)?;
    assert!(!f.deliver().await?);
    assert_eq!(f.received().await?, first);

    f.report(Running)?;
    assert!(f.deliver().await?);
    assert_eq!(status("draft")?, Delivered);

    // Queue mode still waits for the end of the turn.
    submit("later", DispatchDeliveryMode::Queue).await?;
    assert!(!f.deliver().await?);
    f.report(Idle)?;
    assert!(f.deliver().await?);
    assert_eq!(status("later")?, Delivered);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn quiet_running_agent_is_reported_to_the_sender_once() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key) = (&f.mesh, &f.pane.pane_key);
    mesh.running_quiet_notify_secs
        .store(1, std::sync::atomic::Ordering::Relaxed);
    f.report(SessionStatus::Running)?;
    let req = f.dispatch("d-quiet", DispatchDeliveryMode::Queue)?;
    mesh.submit(&req).await?;
    let notices = || -> Result<Vec<String>> {
        Ok(DispatchService::new(mesh.store.clone())
            .pending(&f.sender)?
            .into_iter()
            .filter_map(|i| match i.delivery {
                Delivery::Dispatch(r) => Some(r.headline),
                _ => None,
            })
            .collect())
    };
    // Output keeps coming for longer than the limit.
    for tick in 0..5 {
        f.draw(&format!("tick {tick}\n")).await?;
        assert!(!mesh.deliver_pane(key, &[]).await?);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(notices()?.is_empty());

    tokio::time::sleep(Duration::from_millis(1100)).await;
    for _ in 0..2 {
        assert!(!mesh.deliver_pane(key, &[]).await?);
        let notices = notices()?;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].contains("running_quiet"), "{notices:?}");
    }
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn status_of_an_agent_without_hooks_comes_from_its_session_file() -> Result<()> {
    use axon_dispatch::SessionService;
    use axon_proto::v1::SessionStatus::{self, *};
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let sessions = SessionService::new(f.mesh.store.clone());
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("session.jsonl");
    let user = r#"{"type":"user","message":{"role":"user","content":"go"}}"#;
    let done = r#"{"type":"assistant","message":{"id":"m","role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}}"#;
    let stop = r#"{"type":"user","interruptedMessageId":"m","message":{"role":"user","content":"[Request interrupted by user]"}}"#;
    let hour_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
    f.report(Idle)?;
    let shell =
        r#"{"type":"user","message":{"role":"user","content":"<bash-input>ls</bash-input>"}}"#;
    let cases: [(&str, &[&str], bool, Option<SessionStatus>); 6] = [
        ("a shell command", &[user, done, shell], false, Some(Idle)),
        ("busy", &[user], false, Some(Running)),
        ("done", &[user, done], false, Some(Idle)),
        ("stopped", &[user, stop], false, Some(Idle)),
        ("left by an earlier process", &[user], true, Some(Idle)),
        ("empty", &[], false, None),
    ];
    for (name, lines, old, expected) in cases {
        std::fs::write(
            &file,
            lines.iter().map(|l| format!("{l}\n")).collect::<String>(),
        )?;
        if old {
            std::fs::File::options()
                .write(true)
                .open(&file)?
                .set_modified(hour_ago)?;
        }
        let mut record = sessions
            .by_instance(f.pane.instance_id.as_str())?
            .expect("a session");
        record.transcript_path = file.to_string_lossy().into_owned();
        record.state_known = false;
        sessions.upsert(&record)?;
        f.mesh.sample_screen(f.pane.clone()).await?;
        let record = sessions
            .by_instance(f.pane.instance_id.as_str())?
            .expect("a session");
        let status = record.state_known.then_some(record.session.status);
        assert_eq!(status, expected, "{name}");
    }
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_agent_that_was_just_started_gets_its_first_message() -> Result<()> {
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    let try_for = async |time: Duration| -> Result<bool> {
        let start = Instant::now();
        while start.elapsed() < time {
            if f.mesh.deliver_pane(&f.pane.pane_key, &[]).await? {
                return Ok(true);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(false)
    };
    let quiet = crate::runtime::screen::STOPPED_QUIET;
    let submit = async |name: &str| -> Result<()> {
        let request = f.dispatch(name, DispatchDeliveryMode::Safe)?;
        f.mesh.submit(&request).await?;
        Ok(())
    };
    submit("first").await?;
    // The terminal shows its cursor until the agent hides it.
    let second = Duration::from_secs(1);
    assert!(!try_for(quiet + second).await?);
    // It asks whether to trust the folder.
    f.draw("\x1b[?2004h\x1b[?25l\nYes\nNo\n").await?;
    assert!(!try_for(quiet + second).await?);
    f.keys("\x1b[B").await?;
    f.keys("\r").await?;
    f.draw("\x1b[?25h\nready\n").await?;
    assert!(!try_for(second).await?, "it may still draw");
    assert_eq!(f.received().await?, "");
    assert!(try_for(Duration::from_secs(10)).await?);
    let first = f.received().await?;
    assert!(first.contains("first"));
    // From then on, it has to say when it is done.
    submit("second").await?;
    assert!(!try_for(quiet + second).await?);
    assert_eq!(f.received().await?, first);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_agent_that_the_user_has_used_is_not_taken_for_a_new_one() -> Result<()> {
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    f.draw("\x1b[?2004h\x1b[?25h\nready\n").await?;
    let id = &f.pane.instance_id;
    let used = || f.mesh.last_sent.lock().unwrap().remove(id).is_some();
    // Nobody has noticed the agent yet.
    f.keys("go").await?;
    f.keys("\r").await?;
    assert!(used());
    f.mesh.sample_screen(f.pane.clone()).await?;
    f.mesh.forget_status(id);
    for (keys, sends) in [
        (&["\r"][..], false),
        (&["\x1b[B", "\x1b[13u"], false),
        (&["\x1b[27;1;13~"], false),
        (&["go", "\x1b[27;1;13~"], true),
        (&["go", "\r"], true),
        (&["go\r"], true),
        (&["go", "\x1b[13u"], true),
        (&["go", "\x1b[57414u"], true),
        // Text and Enter in one piece, however Enter is encoded.
        (&["go\x1b[13u"], true),
        (&["go\x1b[27;1;13~"], true),
    ] {
        for key in keys {
            f.keys(key).await?;
        }
        assert_eq!(used(), sends, "{keys:?}");
    }
    tokio::time::sleep(crate::runtime::screen::STOPPED_QUIET).await;
    let gate = async || f.mesh.gate(&f.pane.pane_key, id, Sender::User).await.state;
    gate().await;
    assert_eq!(gate().await, axon_proto::v2::GateState::Idle);
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    for (file, state) in [
        ("/s/1.jsonl", axon_proto::v2::GateState::Unknown),
        ("", axon_proto::v2::GateState::Idle),
    ] {
        let mut record = sessions.by_instance(id.as_str())?.expect("a session");
        record.native_session_id = "1".into();
        record.transcript_path = file.into();
        sessions.upsert(&record)?;
        assert_eq!(gate().await, state, "{file:?}");
    }
    f.keys("go\r").await?;
    assert_eq!(gate().await, axon_proto::v2::GateState::Unknown);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_new_conversation_is_ready_like_a_new_agent() -> Result<()> {
    use axon_proto::v2::GateState;
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let id = &f.pane.instance_id;
    f.draw("\x1b[?2004h\x1b[?25h\nready\n").await?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let mut record = sessions.by_instance(id.as_str())?.expect("a session");
    record.native_session_id = "2".into();
    record.state_known = false;
    sessions.upsert(&record)?;
    f.mesh.note_status(&record)?;
    let kind = axon_providers::NormalizedHookEventType::UserPrompt;
    let provider = axon_proto::v1::ProviderId::Agy;
    f.mesh
        .note_prompt_report(id, provider, kind, &serde_json::json!({}))?;
    let quiet = crate::runtime::screen::STOPPED_QUIET;
    tokio::time::sleep(quiet + Duration::from_millis(200)).await;
    let gate = async || f.mesh.gate(&f.pane.pane_key, id, Sender::User).await.state;
    let covered = async || Ok::<_, anyhow::Error>(f.mesh.input_draft(id).await?.has_text);
    let began = |id: &str, at| {
        f.mesh
            .conversation_began(&f.pane.instance_id, id.into(), at)
    };
    let second = chrono::Duration::seconds(1);

    let before = Utc::now() - second;
    f.keys("/clear\r").await?;
    assert!(covered().await?);
    gate().await;
    assert_eq!(gate().await, GateState::Unknown);
    began("2", before)?;
    assert!(covered().await?, "the command came later");
    assert_eq!(gate().await, GateState::Unknown);
    began("1", Utc::now())?;
    assert!(!covered().await?);
    assert_eq!(gate().await, GateState::Unknown, "that is another one");
    let at = Utc::now();
    began("2", at)?;
    assert_eq!(gate().await, GateState::Idle);

    // Whatever comes later has nothing to do with it.
    f.keys("\x1b").await?;
    f.keys("\x1b").await?;
    began("2", at)?;
    assert!(covered().await?, "the list of prompts is open");
    f.keys("\x1b").await?;
    assert!(!covered().await?);
    f.keys("/config\r").await?;
    f.keys("\x1b[B").await?;
    began("2", at + second)?;
    assert!(covered().await?, "it was typed ahead, and its menu is open");
    assert_eq!(gate().await, GateState::Unknown);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_menu_choice_is_not_unsent_text() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let has_text = || async {
        let draft = f.mesh.input_draft(&f.pane.instance_id).await?;
        Ok::<_, anyhow::Error>(draft.has_text)
    };
    f.report(SessionStatus::Waiting)?;
    for key in ["\x1b[B", "\x1bOA", "\t", "2"] {
        f.keys(key).await?;
        assert!(!has_text().await?, "{key:?}");
    }
    // Typed ahead, while the allowed command still runs.
    f.keys("t").await?;
    f.keys("2").await?;
    assert!(has_text().await?);
    f.keys("\r").await?;
    f.report(SessionStatus::Idle)?;
    f.keys("2").await?;
    assert!(has_text().await?);
    f.close().await;
    Ok(())
}

/// What agy gets before it has set up its model is answered by another one.
#[tokio::test]
async fn a_new_agy_gets_its_first_message_once_it_has_set_itself_up() -> Result<()> {
    use axon_proto::{v1::SessionStatus, v2::DispatchStatus};
    let f = crate::agent_fixture::AgentFixture::that_obeys("agy").await?;
    f.report(SessionStatus::Idle)?;
    f.draw("\x1b[?2004h\nthe box").await?;
    let (mesh, key) = (&f.mesh, &f.pane.pane_key);
    let for_ms = |ms| {
        let limit = &mesh.sets_up_ms;
        limit.store(ms, std::sync::atomic::Ordering::Relaxed);
    };
    let dispatches = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_instance(f.pane.instance_id.as_str())?;
    let mut record = record.context("no session")?;
    record.session.provider = axon_proto::v1::ProviderId::Agy;
    record.native_session_id = "talk".into();
    sessions.upsert(&record)?;
    let pid = f.pane.child_pid.context("no process")?;
    let start = axon_mux::proc::started_at(pid).context("no start")?;
    let start = chrono::DateTime::<chrono::Local>::from(start);
    let logs = f.dir().join("antigravity-cli/log");
    std::fs::create_dir_all(&logs)?;
    let log = logs.join(start.format("cli-%Y%m%d_%H%M%S.log").to_string());
    let time = start.format("%m%d %H:%M:%S%.6f");
    let header = format!(
        "I{time}      82 server.go:4870] Starting language server process with pid {pid}\n"
    );
    let chosen = format!(
        "I{time}     323 model_config_manager.go:568] Propagating selected model override to backend: label=\"Orchestrator (Neon)\"\n"
    );
    std::fs::write(&log, &header)?;
    std::fs::write(
        f.dir().join("orders"),
        format!("exec 7>> '{}'\n", log.display()),
    )?;
    // However slow this machine is, it counts as new.
    for_ms(3_600_000);
    for (id, mode) in [
        ("first", DispatchDeliveryMode::Safe),
        ("second", DispatchDeliveryMode::CutIn),
    ] {
        mesh.submit(&f.dispatch(id, mode)?).await?;
        assert_eq!(dispatches.receipt(id)?.status, DispatchStatus::Queued);
    }
    let id = &f.pane.instance_id;
    let gates = async || {
        use gate::Sender::{Agent, User, UserNow};
        let mut all = vec![];
        for sender in [Agent, User, UserNow] {
            all.push(mesh.gate(key, id, sender).await.state);
        }
        all
    };
    assert_eq!(gates().await, [GateState::Unknown; 3]);
    let text = std::fs::read_to_string(&log)? + &chosen.repeat(3);
    let work = mesh.deliver_pane(key, &[]);
    let (_, done) = tokio::join!(
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(
                dispatches.receipt("first").unwrap().status,
                DispatchStatus::Queued
            );
            std::fs::write(&log, text).unwrap();
        },
        tokio::time::timeout(Duration::from_secs(30), work)
    );
    // The next pass follows at once.
    assert!(done??);
    assert_eq!(gates().await, [GateState::Idle; 3]);
    // Without a word of its hooks, it is ready after a second without drawing.
    record.state_known = false;
    sessions.upsert(&record)?;
    f.draw("\x1b[?2004h\nthe same box").await?;
    assert_eq!(gates().await[..2], [GateState::Unknown; 2]);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(gates().await, [GateState::Idle; 3]);
    record.state_known = true;
    sessions.upsert(&record)?;
    assert!(f.deliver().await?);
    // The one that may cut in goes first.
    let second = dispatches.receipt("second")?.status;
    assert_eq!(second, DispatchStatus::Delivered);

    // The way past its input box is no better.
    std::fs::write(&log, &header)?;
    mesh.courier.connect(id, pid, "localhost:1", "token");
    *mesh.courier.programs.lock().unwrap() = Some((f.dir().into(), "talk".into()));
    let way = async || {
        let way = mesh.route_or_why(&record, key.pane_id(), id, true, false);
        way.await.err()
    };
    assert_eq!(way().await, Some("it is still setting itself up"));
    // Nobody looks at that later on.
    for_ms(0);
    assert_eq!(way().await, None);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_message_counts_as_delivered_only_if_the_agent_reports_it() -> Result<()> {
    use axon_proto::{v1::SessionStatus::*, v2::DispatchStatus};
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key) = (&f.mesh, &f.pane.pane_key);
    let limit = |ms| {
        mesh.prompt_report_ms
            .store(ms, std::sync::atomic::Ordering::Relaxed)
    };
    let dispatches = DispatchService::new(mesh.store.clone());
    let submit = async |id: &str| -> Result<()> {
        mesh.submit(&f.dispatch(id, DispatchDeliveryMode::Safe)?)
            .await?;
        Ok(())
    };
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    submit("seen").await?;
    limit(20_000);
    let agent = async {
        let pointer = loop {
            let text = f.received().await?;
            if let Some(text) = text.strip_suffix("\x1b[201~\r") {
                break text.trim_start_matches("\x1b[200~").to_owned();
            }
        };
        // Another prompt is no evidence.
        f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "hello"}))?;
        assert_ne!(
            dispatches.receipt("seen")?.status,
            DispatchStatus::Delivered
        );
        f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": pointer}))
    };
    // A busy system may put the first attempt off.
    let deliver = async {
        while !mesh.deliver_pane(key, &[]).await? {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let both = async { tokio::join!(deliver, agent) };
    let (delivered, reported) = tokio::time::timeout(Duration::from_secs(30), both).await?;
    reported?;
    delivered?;
    assert_eq!(
        dispatches.receipt("seen")?.status,
        DispatchStatus::Delivered
    );

    f.report(Idle)?;
    submit("lost").await?;
    limit(300);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(dispatches.receipt("lost")?.status, DispatchStatus::Unknown);

    // A late report settles it, so that nobody has to look.
    let pointer = dispatch_pointer(&f.dispatch("lost", DispatchDeliveryMode::Safe)?)?;
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": pointer}))?;
    assert_eq!(
        dispatches.receipt("lost")?.status,
        DispatchStatus::Delivered
    );
    assert!(dispatches.unknown(key)?.is_empty());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_report_reaches_a_running_agent_at_once() -> Result<()> {
    use axon_proto::{
        v1::SessionStatus::*,
        v2::DispatchStatus::{Delivered, Queued},
    };
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let mesh = &f.mesh;
    let dispatches = DispatchService::new(mesh.store.clone());
    let status = |id: &str| dispatches.receipt(id).map(|r| r.status);
    f.hook(serde_json::json!({"hook_event_name": "SessionStart"}))?;
    f.report(Running)?;

    // A task that waits for the end of the turn does not hold the report up.
    mesh.submit(&f.dispatch("task", DispatchDeliveryMode::Queue)?)
        .await?;
    let mut reply = f.dispatch("reply-1", DispatchDeliveryMode::Queue)?;
    reply.headline = "DONE: finished".into();
    mesh.submit(&reply).await?;

    // An agent that would drop it gets it later, in the old order.
    let gate = axon_proto::v2::GateObservation {
        instance_id: f.pane.instance_id.clone(),
        run_id: None,
        state: axon_proto::v2::GateState::Running,
        source: "hook".into(),
        observed_at: Utc::now(),
    };
    assert!(dispatches.claim(&f.pane.pane_key, &gate)?.is_none());

    // The user is typing.
    f.keys("half a sen").await?;
    assert!(!f.deliver().await?);
    assert_eq!(status("reply-1")?, Queued);
    f.keys("\x03").await?;
    assert!(f.deliver().await?);
    assert_eq!(status("reply-1")?, Delivered);
    assert!(f.received().await?.ends_with("DONE: finished\x1b[201~\r"));

    assert!(!f.deliver().await?);
    assert_eq!(status("task")?, Queued);
    f.report(Idle)?;
    assert!(f.deliver().await?);
    assert_eq!(status("task")?, Delivered);
    // The files of the agent do not tell who has sent it. This does.
    let key = f.pane.pane_key.to_string();
    let sent = axon_dispatch::AgentMessageService::new(mesh.store.clone()).sent_to(&key)?;
    let find = |id: &str| sent.iter().find(|m| m.message.dispatch_id == id).unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(find("reply-1").text, "DONE: finished");
    assert!(f.received().await?.contains(&find("task").text));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_open_dialog_never_gets_a_message() -> Result<()> {
    use axon_proto::{v1::SessionStatus::*, v2::DispatchStatus};
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let dispatches = DispatchService::new(f.mesh.store.clone());
    let hook = |event: &str, tool: &str, agent: &str| {
        f.hook(json!({
            "hook_event_name": event,
            "tool_name": tool,
            "tool_input": {"command": "a"},
            "agent_id": agent,
        }))
    };
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    let request = f.dispatch("d", DispatchDeliveryMode::Safe)?;
    f.mesh.submit(&request).await?;

    // The dialog of a subagent outlives the turn, and its other tools.
    hook("PermissionRequest", "Bash", "sub")?;
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert_eq!(f.status()?, Waiting);
    assert!(!f.deliver().await?);
    hook("PostToolUse", "Read", "sub")?;
    assert_eq!(f.status()?, Waiting);
    assert!(!f.deliver().await?);

    // The user allows it. Messages wait until the agent goes on.
    f.keys("1").await?;
    assert_eq!(f.status()?, Running);
    assert!(!f.deliver().await?);
    assert_eq!(f.received().await?, "");
    hook("PostToolUse", "Bash", "sub")?;
    assert_eq!(f.status()?, Idle);
    assert!(f.deliver().await?);
    assert_eq!(dispatches.receipt("d")?.status, DispatchStatus::Delivered);

    // One that is gone with its subagent no longer blocks anything.
    hook("PermissionRequest", "Bash", "sub")?;
    assert_eq!(f.status()?, Waiting);
    f.hook(json!({"hook_event_name": "SubagentStop", "agent_id": "sub"}))?;
    assert_ne!(f.status()?, Waiting);

    // It has been idle for a while. That is no dialog.
    f.hook(json!({"hook_event_name": "Stop"}))?;
    let idle = json!({"hook_event_name": "Notification", "notification_type": "idle_prompt"});
    assert!(f.hook(idle).is_err());
    assert_eq!(f.status()?, Idle);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_dialog_that_was_answered_during_a_restart_ends_with_the_turn() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    f.report(Waiting)?;
    let record = axon_dispatch::SessionService::new(f.mesh.store.clone())
        .by_instance(f.pane.instance_id.as_str())?
        .expect("a session");
    let entry = |role: &str, last: bool| axon_providers::ChatEntry {
        role: role.into(),
        text: "x".into(),
        is_final: last.then_some(true),
        ..Default::default()
    };
    f.mesh
        .ingest_for_test(&record, entry("tool_result", false))?;
    assert_eq!(f.status()?, Running);
    f.mesh.ingest_for_test(&record, entry("assistant", true))?;
    assert_eq!(f.status()?, Idle);
    // An agent without hooks asks something.
    f.mesh.ingest_for_test(&record, entry("question", false))?;
    assert_eq!(f.status()?, Waiting);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn reports_correct_what_the_keys_suggest() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let blocked = async || -> Result<bool> {
        let draft = f.mesh.input_draft(&f.pane.instance_id).await?;
        Ok(draft.has_text || draft.interrupted)
    };
    let prompt =
        |text: &str| f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": text}));

    // A command may open a menu until the agent starts a turn on its own words.
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.keys("/cost").await?;
    f.keys("\r").await?;
    prompt("<task-notification>done</task-notification>")?;
    assert!(blocked().await?);
    prompt("run it")?;
    assert!(!blocked().await?);

    // Esc may bring the prompt back, unless the agent had begun to answer.
    f.report(Running)?;
    f.keys("\x1b").await?;
    assert!(blocked().await?);
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let record = sessions
        .by_instance(f.pane.instance_id.as_str())?
        .expect("a session");
    f.mesh.ingest_for_test(
        &record,
        axon_providers::ChatEntry {
            role: axon_providers::INTERRUPT.into(),
            ..Default::default()
        },
    )?;
    assert!(!blocked().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn another_agent_in_the_shell_inherits_nothing() -> Result<()> {
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash"}))?;
    assert!(f.mesh.expect_prompt_report(id));
    assert!(f.mesh.dialogs.lock().unwrap().is_open(id));
    f.hook(json!({"hook_event_name": "SessionEnd"}))?;
    assert!(!f.mesh.has_reported(id));
    assert!(!f.mesh.expect_prompt_report(id));
    assert!(!f.mesh.dialogs.lock().unwrap().is_open(id));

    // Only Claude was seen to report every prompt.
    use axon_providers::{NormalizedHookEventType::UserPrompt, ProviderId};
    let prompt = json!({"prompt": "go"});
    f.mesh
        .note_prompt_report(id, ProviderId::Codex, UserPrompt, &prompt)?;
    assert!(f.mesh.has_reported(id));
    assert!(!f.mesh.expect_prompt_report(id));
    for _ in 0..40 {
        f.mesh
            .note_prompt_report(id, ProviderId::Codex, UserPrompt, &prompt)?;
    }
    assert_eq!(f.mesh.hook_reports.lock().unwrap()[id].prompts.len(), 32);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn text_typed_into_a_dialog_is_neither_a_choice_nor_lost() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    let has_text = async || Ok::<_, anyhow::Error>(f.mesh.input_draft(id).await?.has_text);
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash"}))?;
    assert_eq!(f.status()?, Waiting);
    f.keys("t").await?;
    f.keys("2").await?;
    assert!(f.mesh.dialogs.lock().unwrap().is_open(id));
    f.keys("\x7f").await?;
    assert!(has_text().await?, "one letter is left");
    f.keys("\x7f").await?;
    assert!(!has_text().await?);
    // The parts of an arrow key are no choice either.
    f.keys("\x1b[").await?;
    f.keys("1").await?;
    assert!(f.mesh.dialogs.lock().unwrap().is_open(id));

    // The text goes away with the dialog, however it was closed.
    f.keys("no, use git").await?;
    assert!(has_text().await?);
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert!(!has_text().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_answer_does_not_hide_the_next_dialog() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    let ask = |command: &str| {
        f.hook(
            json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash",
            "tool_input": {"command": command}}),
        )
    };
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    ask("one")?;
    // Hold the database, so that the next dialog comes before the answer is stored.
    let permit = f.mesh.database.hold().await?;
    let keys = f.mesh.agent_status(id).await?;
    assert_eq!(keys, Some(Waiting));
    f.mesh.note_choice(id);
    ask("two")?;
    drop(permit);
    f.mesh.db(|_| Ok(())).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(f.status()?, Waiting);
    // Another tool does not prove that the first dialog has gone.
    assert!(f.mesh.dialogs.lock().unwrap().is_closing(id));
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert!(!f.mesh.dialogs.lock().unwrap().is_closing(id));
    assert_eq!(f.status()?, Idle);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_subagent_that_ends_leaves_an_idle_agent_idle() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "agent_id": "a"}))?;
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert_eq!(f.status()?, Waiting);
    f.hook(json!({"hook_event_name": "SubagentStop", "agent_id": "a"}))?;
    assert_eq!(f.status()?, Idle);

    // The same if the user allows its command.
    let sub = |event: &str| json!({"hook_event_name": event, "tool_name": "Bash", "agent_id": "a"});
    f.hook(sub("PermissionRequest"))?;
    f.hook(json!({"hook_event_name": "Stop"}))?;
    f.keys("1").await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    f.hook(json!({"hook_event_name": "PostToolUse", "tool_name": "Read", "agent_id": "a"}))?;
    assert_eq!(f.status()?, Running, "the dialog may still be there");
    f.hook(sub("PostToolUse"))?;
    assert_eq!(f.status()?, Idle);
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "go"}))?;
    f.hook(sub("PostToolUse"))?;
    assert_eq!(f.status()?, Running);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn nothing_is_written_while_an_answered_dialog_may_be_open() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "agent_id": "a"}))?;
    f.keys("1").await?;
    // The agent itself ends its turn before the command of its subagent.
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert_eq!(f.status()?, Idle);
    for (name, mode) in [
        ("safe", DispatchDeliveryMode::Safe),
        ("cut", DispatchDeliveryMode::CutIn),
    ] {
        f.mesh.submit(&f.dispatch(name, mode)?).await?;
        assert!(!f.deliver().await?, "{name}");
    }
    assert_eq!(f.received().await?, "");
    f.hook(json!({"hook_event_name": "SubagentStop", "agent_id": "a"}))?;
    assert!(!f.mesh.dialogs.lock().unwrap().is_closing(id));
    assert!(f.deliver().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_dialog_outlives_a_moment_without_its_shim() -> Result<()> {
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    let open = || f.mesh.dialogs.lock().unwrap().is_open(id);
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash"}))?;
    f.mesh.forget_exited(&HashMap::new()).await?;
    assert!(open() && f.mesh.has_reported(id));
    WorkspaceTreeService::new(f.mesh.store.clone()).record_exit(
        &axon_proto::v2::ShimExitRecord {
            pane_id: f.pane.pane_key.pane_id().to_owned(),
            instance_id: id.clone(),
            exit_code: None,
            exit_reason: "exited".into(),
            final_offset: 0,
            exited_at: Utc::now(),
        },
    )?;
    f.mesh.forget_exited(&HashMap::new()).await?;
    assert!(!open() && !f.mesh.has_reported(id));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_interrupt_waits_for_a_dialog_that_nobody_reports_closed() -> Result<()> {
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "agent_id": "a"}))?;
    f.keys("1").await?;
    f.hook(json!({"hook_event_name": "Stop"}))?;
    f.mesh
        .submit(&f.dispatch("stop", DispatchDeliveryMode::Interrupt)?)
        .await?;
    assert!(!f.deliver().await?);
    assert_eq!(f.received().await?, "", "not even Esc");
    f.hook(json!({"hook_event_name": "SubagentStop", "agent_id": "a"}))?;
    assert!(f.deliver().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn text_typed_right_after_an_answer_is_in_the_box() -> Result<()> {
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let has_text = async || {
        let draft = f.mesh.input_draft(&f.pane.instance_id).await?;
        Ok::<_, anyhow::Error>(draft.has_text)
    };
    let question = |event: &str| {
        let questions = json!([{"question": "Which?", "header": "h", "multiSelect": false,
            "options": [{"label": "a", "description": ""}, {"label": "b", "description": ""}]}]);
        f.hook(
            json!({"hook_event_name": event, "tool_name": "AskUserQuestion",
            "tool_input": {"questions": questions}}),
        )
    };
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    question("PreToolUse")?;
    f.keys("\r").await?;
    f.keys("and then").await?;
    question("PostToolUse")?;
    assert!(has_text().await?);
    f.keys("\x03").await?;
    assert!(!has_text().await?);

    // A dialog that ends with its subagent takes the text with it.
    f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "agent_id": "a"}))?;
    f.keys("no").await?;
    assert!(has_text().await?);
    f.hook(json!({"hook_event_name": "SubagentStop", "agent_id": "a"}))?;
    assert!(!has_text().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_new_prompt_or_agent_starts_with_a_free_box() -> Result<()> {
    use axon_proto::v1::SessionStatus::*;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let blocked = async || {
        let draft = f.mesh.input_draft(&f.pane.instance_id).await?;
        Ok::<_, anyhow::Error>(draft.has_text || draft.interrupted)
    };
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.keys("\x0f").await?;
    assert!(blocked().await?, "the transcript covers the box");
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "go"}))?;
    assert!(!blocked().await?);

    f.report(Running)?;
    f.keys("\x1b").await?;
    assert!(blocked().await?);
    f.hook(json!({"hook_event_name": "SessionEnd"}))?;
    assert!(!blocked().await?);

    // The others have no such hook. Their session file tells.
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    let mut record = sessions
        .by_instance(f.pane.instance_id.as_str())?
        .expect("a session");
    record.session.provider = axon_providers::ProviderId::Codex;
    record.session.status = Running;
    sessions.upsert(&record)?;
    f.mesh.note_status(&record)?;
    f.keys("\x1b").await?;
    assert!(blocked().await?);
    let entry = |role: &str, at: chrono::DateTime<Utc>| axon_providers::ChatEntry {
        role: role.into(),
        text: "go".into(),
        ts: at.to_rfc3339(),
        ..Default::default()
    };
    f.mesh
        .ingest_for_test(&record, entry(axon_providers::INTERRUPT, Utc::now()))?;
    assert!(!blocked().await?);
    assert_eq!(f.status()?, Idle);

    f.keys("\x0f").await?;
    let old = Utc::now() - chrono::Duration::hours(1);
    f.mesh.ingest_for_test(&record, entry("user", old))?;
    assert!(blocked().await?, "it was sent before the key was pressed");
    f.mesh.ingest_for_test(&record, entry("user", Utc::now()))?;
    assert!(!blocked().await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_prompt_that_was_not_confirmed_is_settled_when_the_agent_got_it() -> Result<()> {
    use axon_dispatch::dispatch::Prompt;
    use axon_proto::{
        v1::PromptDeliveryMode,
        v2::{GateObservation, GateState},
    };
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let service = DispatchService::new(f.mesh.store.clone());
    let key = &f.pane.pane_key;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    let gate = GateObservation {
        instance_id: f.pane.instance_id.clone(),
        run_id: None,
        state: GateState::Idle,
        source: "hook".into(),
        observed_at: Utc::now(),
    };
    let stuck = |text: &str| -> Result<()> {
        let prompt = Prompt {
            text: text.into(),
            delivery_mode: PromptDeliveryMode::Auto,
        };
        service.submit_session_prompt(key, &prompt, &gate, None)?;
        let claim = service.claim(key, &gate)?.expect("a prompt");
        service.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
        assert_eq!(service.unknown(key)?.len(), 1);
        Ok(())
    };
    // A short one may be a part of anything.
    stuck("ok")?;
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "looks ok"}))?;
    assert_eq!(service.unknown(key)?.len(), 1);
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "ok"}))?;
    assert!(service.unknown(key)?.is_empty());

    // Without a hook, the session file tells.
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let mut record = sessions
        .by_instance(f.pane.instance_id.as_str())?
        .expect("a session");
    record.session.provider = axon_providers::ProviderId::Codex;
    sessions.upsert(&record)?;
    let entry = |text: &str, at: chrono::DateTime<Utc>| axon_providers::ChatEntry {
        role: "user".into(),
        text: text.into(),
        ts: at.to_rfc3339(),
        ..Default::default()
    };
    let hour = chrono::Duration::hours(1);

    stuck("make the input box higher")?;
    for other in [
        entry("something else", Utc::now()),
        entry("make the input box higher", Utc::now() - hour),
    ] {
        f.mesh.ingest_for_test(&record, other)?;
        assert_eq!(service.unknown(key)?.len(), 1);
    }
    // The user has added a line and sent both.
    let sent = entry("make the input box higher\nand wider", Utc::now());
    f.mesh.ingest_for_test(&record, sent)?;
    assert!(service.unknown(key)?.is_empty());

    // Other words have left the box since. Until the agent has come to rest, it
    // may still have the message in a queue of its own.
    let later = Utc::now() + chrono::Duration::minutes(1);
    let settle = |text: &str| f.mesh.ingest_for_test(&record, entry(text, later));
    let age = || {
        let mut vanished = f.mesh.vanished.lock().unwrap();
        for since in vanished.values_mut().flatten() {
            *since -= Duration::from_secs(6);
        }
        !vanished.is_empty()
    };
    let give_up = |status| -> Result<usize> {
        f.report(status)?;
        f.mesh.give_up_lost(key, &f.pane.instance_id)?;
        Ok(service.unknown(key)?.len())
    };
    use axon_proto::v1::SessionStatus::{Idle, Running};
    stuck("make the input box lower")?;
    for other in ["/model", "<task-notification>", ""] {
        settle(other)?;
        assert!(!age(), "{other}");
    }
    settle("queued before it")?;
    assert!(age());
    assert_eq!(give_up(Idle)?, 1, "it has only just come to rest");
    assert!(age());
    assert_eq!(give_up(Running)?, 1);
    assert!(age());
    assert_eq!(give_up(Idle)?, 1, "the time of the turn does not count");
    settle("make the input box lower")?;
    assert!(
        service.unknown(key)?.is_empty() && !age(),
        "it came after all"
    );

    // The user has removed it. It is not sent again, and holds up nothing.
    stuck("make the input box lower")?;
    settle("something else")?;
    assert_eq!(give_up(Idle)?, 1);
    assert!(age());
    assert_eq!(give_up(Idle)?, 0);
    assert!(service.pending(key)?.is_empty());

    // The user has gone on writing after a short one.
    stuck("go on")?;
    settle("go on, and run the tests")?;
    assert!(!age());
    settle("go on")?;
    assert!(service.unknown(key)?.is_empty());

    // Of the same second: only a long one is surely the same.
    let second = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let since = second + chrono::Duration::milliseconds(800);
    assert!(crate::sent_since(second, since, true) && !crate::sent_since(second, since, false));
    let before = second + chrono::Duration::milliseconds(100);
    assert!(!crate::sent_since(before, since, true) && crate::sent_since(since, since, false));

    // A report settles in the same way.
    let mut reply = f.dispatch("reply-1", DispatchDeliveryMode::Safe)?;
    reply.headline = "DONE: the box is lower now".into();
    let gate = GateObservation {
        observed_at: Utc::now(),
        ..gate.clone()
    };
    service.submit(&reply, Some(&gate))?;
    let claim = service.claim(key, &gate)?.expect("a report");
    service.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    f.mesh
        .ingest_for_test(&record, entry(&reply.headline, Utc::now()))?;
    assert_eq!(
        service.receipt("reply-1")?.status,
        axon_proto::v2::DispatchStatus::Delivered
    );
    f.close().await;
    Ok(())
}

/// An idle agy that got a message says only a moment later that it works. The
/// next one must not remain in the box without Enter if that comes in between.
#[tokio::test]
async fn a_turn_that_begins_during_a_delivery_leaves_nothing_behind() -> Result<()> {
    use axon_proto::{
        v1::{ProviderId, SessionStatus},
        v2::DispatchStatus,
    };
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let (mesh, key) = (&f.mesh, &f.pane.pane_key);
    let service = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = mesh.providers.new_session(&f.pane, ProviderId::Agy)?;
    let mut status = |status| -> Result<()> {
        record.session.status = status;
        record.state_known = true;
        sessions.upsert(&record)?;
        Ok(())
    };
    let is = |d: &str| Ok::<_, anyhow::Error>(service.receipt(d)?.status);
    let submit = async |d: &str| {
        mesh.submit(&f.dispatch(d, DispatchDeliveryMode::Safe)?)
            .await
    };
    status(SessionStatus::Idle)?;
    submit("d-1").await?;
    submit("d-2").await?;
    let begin = async {
        while !f.received_now()?.ends_with("\x1b[201~") {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        status(SessionStatus::Running)
    };
    let (done, begun) = tokio::join!(mesh.deliver_pane(key, &[]), begin);
    begun?;
    assert!(done?);
    assert_eq!(is("d-1")?, DispatchStatus::Delivered);
    assert!(f.received().await?.ends_with("\x1b[201~\r"));
    assert!(!mesh.deliver_pane(key, &[]).await?, "it works");

    status(SessionStatus::Idle)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert_eq!(is("d-2")?, DispatchStatus::Delivered);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_message_of_unknown_fate_holds_up_the_others_only_for_a_while() -> Result<()> {
    use axon_proto::{
        v1::{PromptDeliveryMode, SessionStatus},
        v2::DispatchStatus,
    };
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    f.report(SessionStatus::Idle)?;
    let gate = mesh.gate_settled(key, id, Sender::User).await;
    let lose = async |d: &str| -> Result<()> {
        mesh.submit(&f.dispatch(d, DispatchDeliveryMode::Safe)?)
            .await?;
        let gate = mesh.gate_settled(key, id, Sender::User).await;
        let claim = service.claim(key, &gate)?.expect("a task");
        service.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
        Ok(())
    };
    let age = |secs| {
        for since in mesh.unsettled.lock().unwrap().values_mut() {
            *since -= Duration::from_secs(secs);
        }
    };
    let give_up = || Ok::<_, anyhow::Error>(mesh.give_up_lost(key, id)?.len());
    lose("d-1").await?;

    // What the user sends now does not wait for it, all else does.
    let prompt = axon_dispatch::dispatch::Prompt {
        text: "now".into(),
        delivery_mode: PromptDeliveryMode::Queue,
    };
    let (_, prompt) = service.submit_session_prompt(key, &prompt, &gate, None)?;
    let prompt = prompt.expect("it is in the queue");
    let gate = mesh.gate_settled(key, id, Sender::User).await;
    assert!(service.claim(key, &gate)?.is_none());
    assert!(service.claim_prompt(key, &gate, prompt, false)?.is_none());
    let claim = service.claim_prompt(key, &gate, prompt, true)?;
    service.finish(&claim.expect("sent now"), WriteOutcome::Delivered, 1)?;

    // The agent may have it in a queue of its own while it works.
    assert_eq!(give_up()?, 0);
    age(29);
    f.report(SessionStatus::Running)?;
    assert_eq!(give_up()?, 0);
    f.report(SessionStatus::Idle)?;
    assert_eq!(give_up()?, 0);
    age(29);
    assert_eq!(give_up()?, 0);
    age(2);
    assert_eq!(give_up()?, 1);
    assert!(service.unknown(key)?.is_empty());
    assert_eq!(service.receipt("d-1")?.status, DispatchStatus::Unknown);

    // An answer shows that it had arrived.
    lose("d-2").await?;
    let uncertain = service.uncertain()?;
    assert_eq!(uncertain.len(), 2);
    for d in ["d-1", "d-2"] {
        service.confirm_answered(d, 2)?;
        assert_eq!(service.receipt(d)?.status, DispatchStatus::Delivered);
    }
    assert!(service.unknown(key)?.is_empty() && service.uncertain()?.is_empty());

    // It says nothing at all since the daemon was started.
    lose("d-3").await?;
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = sessions.by_instance(id.as_str())?.expect("a session");
    record.state_known = false;
    sessions.upsert(&record)?;
    assert_eq!(give_up()?, 0);
    age(60);
    assert_eq!(give_up()?, 0);
    age(61);
    assert_eq!(give_up()?, 1);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn silence_after_esc_ends_a_turn_that_nothing_reported() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    f.report(SessionStatus::Running)?;
    f.draw("❯ \n────\nready\n").await?;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    sample().await?;
    tokio::time::sleep(Duration::from_millis(3200)).await;
    sample().await?;
    assert_eq!(f.status()?, SessionStatus::Running, "silence alone");

    f.keys("\x1b").await?;
    f.draw("still drawing\n").await?;
    sample().await?;
    assert_eq!(f.status()?, SessionStatus::Running, "still active");
    tokio::time::sleep(Duration::from_millis(3200)).await;
    sample().await?;
    assert_eq!(f.status()?, SessionStatus::Idle);
    f.close().await;
    Ok(())
}

/// Who stops a turn often goes on typing at once.
#[tokio::test]
async fn text_in_the_box_does_not_hide_that_a_turn_was_stopped() -> Result<()> {
    use axon_proto::v1::SessionStatus::{Idle, Running};
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    let quiet = crate::runtime::screen::STOPPED_QUIET + Duration::from_millis(200);
    for (keys, stopped) in [
        (&["\x1b", "next, "][..], Idle),
        (&["half a thought", "\x1b"], Idle),
        // The box was sent after Esc, so this silence is that of a new turn.
        (&["\x1b", "go on", "\r"], Running),
    ] {
        f.report(Running)?;
        f.draw("working\n").await?;
        sample().await?;
        for key in keys {
            f.keys(key).await?;
        }
        sample().await?;
        tokio::time::sleep(quiet).await;
        sample().await?;
        assert_eq!(f.status()?, stopped, "{keys:?}");
        // The next turn is not stopped.
        f.report(Idle)?;
        sample().await?;
        f.report(Running)?;
        tokio::time::sleep(quiet).await;
        sample().await?;
        assert_eq!(f.status()?, Running, "{keys:?}");
        f.keys("\x15").await?;
    }
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_waiting_process_gets_messages_whatever_the_input_box_holds() -> Result<()> {
    use axon_proto::{
        v1::{ProviderId, SessionStatus},
        v2::DispatchStatus,
    };
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    let status = |d: &str| Ok::<_, anyhow::Error>(service.receipt(d)?.status);
    f.report(SessionStatus::Running)?;
    f.keys("my unsent text").await?;
    let submit = async |id: &str| -> Result<()> {
        mesh.submit(&f.dispatch(id, DispatchDeliveryMode::Queue)?)
            .await?;
        Ok(())
    };
    submit("d-1").await?;
    submit("reply-1").await?;
    // Nobody waits, and the box is in use.
    assert!(!mesh.deliver_pane(key, &[]).await?);

    // Not in the middle of a turn, nor while the agent asks something.
    let message = mesh.mailboxes.reader(id);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    f.report(SessionStatus::Waiting)?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    f.report(SessionStatus::Idle)?;
    // What the database still says after a restart may be out of date.
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = sessions.by_instance(id.as_str())?.expect("a session");
    record.state_known = false;
    sessions.upsert(&record)?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(!message.is_finished());
    f.report(SessionStatus::Idle)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert!(message.await?.is_some());
    assert_eq!(status("reply-1")?, DispatchStatus::Delivered);

    // It begins a turn now, even if it has not said so yet.
    let message = mesh.mailboxes.reader(id);
    submit("reply-3").await?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(!message.is_finished());
    f.report(SessionStatus::Running)?;
    f.report(SessionStatus::Idle)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert!(message.await?.is_some());
    // Or it never will.
    let long_ago = std::time::Instant::now() - Duration::from_secs(16);
    mesh.starting.lock().unwrap().insert(id.clone(), long_ago);

    // A new task for Claude needs the prompt, and that is in use.
    let message = mesh.mailboxes.reader(id);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(!message.is_finished());
    assert_eq!(status("d-1")?, DispatchStatus::Queued);

    // Another agent takes it, but not while it asks something.
    let mut record = sessions.by_instance(id.as_str())?.expect("a session");
    record.session.provider = ProviderId::Pi;
    record.session.status = SessionStatus::Waiting;
    sessions.upsert(&record)?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    // During a turn there are only reports.
    record.session.status = SessionStatus::Running;
    sessions.upsert(&record)?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    submit("reply-4").await?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert!(message.await?.is_some());
    assert_eq!(status("reply-4")?, DispatchStatus::Delivered);
    assert_eq!(status("d-1")?, DispatchStatus::Queued);
    let message = mesh.mailboxes.reader(id);
    record.session.status = SessionStatus::Idle;
    sessions.upsert(&record)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    let got = message.await?.unwrap();
    assert!(got.contains("dispatch=d-1"));
    let sent = axon_dispatch::AgentMessageService::new(mesh.store.clone());
    let sent = sent.sent_to(&key.to_string())?;
    assert_eq!(sent.len(), 4, "three reports and the task");
    assert!(sent.iter().any(|m| got.contains(&m.text)));

    // It has not confirmed the message, which stays in the queue.
    let message = mesh.mailboxes.reader(id);
    message.abort();
    let _ = message.await;
    submit("reply-2").await?;
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(status("reply-2")?, DispatchStatus::Queued);
    assert_eq!(f.received().await?, "", "nothing went into the box");
    f.close().await;
    Ok(())
}

/// Runs the delivery against stand-ins for the programs of the agents.
#[tokio::test]
async fn agy_and_codex_get_messages_through_their_own_command() -> Result<()> {
    use axon_proto::{
        v1::{ProviderId, SessionStatus},
        v2::DispatchStatus,
    };
    use std::os::unix::fs::PermissionsExt;
    for provider in [ProviderId::Agy, ProviderId::Codex] {
        let is_agy = provider == ProviderId::Agy;
        let name = if is_agy { "agy" } else { "codex" };
        let f = crate::agent_fixture::AgentFixture::of(name).await?;
        let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
        let service = DispatchService::new(mesh.store.clone());
        let status = |d: &str| Ok::<_, anyhow::Error>(service.receipt(d)?.status);
        let submit = async |id: &str| -> Result<()> {
            mesh.submit(&f.dispatch(id, DispatchDeliveryMode::Queue)?)
                .await?;
            Ok(())
        };
        let dir = tempfile::tempdir()?;
        let (log, program) = (dir.path().join("log"), dir.path().join(name));
        let answer = |text: &str| -> Result<()> {
            let script = format!(
                "#!/bin/sh\necho \"$*|$ANTIGRAVITY_LS_ADDRESS|$ANTIGRAVITY_CSRF_TOKEN|$CODEX_HOME\" >> '{}'\n{text}\n",
                log.display()
            );
            // A program that is being written cannot run.
            let new = dir.path().join("new");
            std::fs::write(&new, script)?;
            std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755))?;
            Ok(std::fs::rename(&new, &program)?)
        };
        let calls = || std::fs::read_to_string(&log).unwrap_or_default();
        *mesh.courier.programs.lock().unwrap() = Some((dir.path().into(), "s-1".into()));
        answer(r#"echo '{"response":{"sendMessage":{"recipientId":"s-1"}}}'"#)?;

        f.report(SessionStatus::Running)?;
        f.keys("my unsent text").await?;
        let sessions = SessionService::new(mesh.store.clone());
        let set = |status| -> Result<()> {
            let mut record = sessions.by_instance(id.as_str())?.expect("a session");
            record.session.provider = provider;
            record.session.status = status;
            record.native_session_id = "s-1".into();
            record.transcript_path = "/h/.codex/sessions/2026/01/01/rollout-s-1.jsonl".into();
            mesh.note_status(&record)?;
            Ok(sessions.upsert(&record)?)
        };
        set(SessionStatus::Idle)?;
        submit("d-1").await?;
        if is_agy {
            // It has not run any command of Axon yet.
            assert!(!mesh.deliver_pane(key, &[]).await?);
            let agent = mesh.mux.inspect_pane_processes(key.pane_id()).await?;
            let gate::Foreground::Agent(front) = gate::foreground(&agent) else {
                panic!("no agent");
            };
            mesh.courier.connect(id, front.pid, "localhost:1", "secret");
        }
        assert!(mesh.deliver_pane(key, &[]).await?, "{name}");
        assert_eq!(status("d-1")?, DispatchStatus::Delivered);
        let sent = axon_dispatch::AgentMessageService::new(mesh.store.clone());
        let sent = sent.sent_to(&key.to_string())?;
        assert!(sent.len() == 1 && calls().contains(&sent[0].text), "{name}");
        // Its turn says nothing about the box, until the user sends that.
        let turn = || {
            let kind = axon_providers::NormalizedHookEventType::UserPrompt;
            mesh.note_prompt_report(id, provider, kind, &serde_json::json!({}))
        };
        let menu = async || Ok::<_, anyhow::Error>(mesh.input_draft(id).await?.has_text);
        f.keys("\x15/config\r").await?;
        turn()?;
        assert!(!menu().await?, "the user has sent something");
        // It works on the first one, and is done with it.
        set(SessionStatus::Running)?;
        set(SessionStatus::Idle)?;
        f.keys("/config\r").await?;
        submit("d-0").await?;
        assert!(mesh.deliver_pane(key, &[]).await?, "{name}");
        turn()?;
        assert!(menu().await?, "the menu is still open");
        f.keys("\r").await?;
        turn()?;
        assert!(!menu().await?);
        f.keys("my unsent text").await?;
        let call = calls();
        let (start, end) = match is_agy {
            true => (
                "agentapi send-message --title=Axon s-1 [axon] dispatch=d-1 ",
                "|localhost:1|secret|\n",
            ),
            false => (
                "queue --thread s-1 --message=[axon] dispatch=d-1 ",
                "|||/h/.codex\n",
            ),
        };
        let first = call.split_inclusive('\n').next().unwrap();
        assert!(first.starts_with(start) && first.ends_with(end), "{call}");

        // The user's own words. Agy has to be told that they are.
        set(SessionStatus::Running)?;
        set(SessionStatus::Idle)?;
        let gate = mesh.mux.observe_gate(key.pane_id()).await?;
        let gate = axon_proto::v2::GateObservation {
            state: GateState::Idle,
            observed_at: Utc::now(),
            ..gate
        };
        let prompt = axon_dispatch::dispatch::Prompt {
            text: "- mine".into(),
            delivery_mode: PromptDeliveryMode::Queue,
        };
        service.submit_session_prompt(key, &prompt, &gate, None)?;
        assert!(mesh.deliver_pane(key, &[]).await?, "{name}");
        let expected = match is_agy {
            true => "s-1 The user wrote this on their phone, as an instruction to you:\n- mine|",
            false => "queue --thread s-1 --message=- mine|",
        };
        assert!(calls().contains(expected), "{}", calls());
        let sent = calls().lines().count();
        // After Esc, codex keeps such messages in its queue and does nothing.
        set(SessionStatus::Running)?;
        set(SessionStatus::Idle)?;
        mesh.courier.note_stop(id, true);
        service.submit_session_prompt(key, &prompt, &gate, None)?;
        assert_eq!(mesh.deliver_pane(key, &[]).await?, is_agy);
        mesh.courier.note_stop(id, false);
        service.clear(key)?;
        let sent = match is_agy {
            true => calls().lines().count(),
            false => sent,
        };

        // During a turn agy takes reports. For codex they wait here.
        set(SessionStatus::Running)?;
        submit("d-2").await?;
        submit("reply-1").await?;
        assert_eq!(mesh.deliver_pane(key, &[]).await?, is_agy);
        assert_eq!(calls().lines().count(), sent + usize::from(is_agy));
        assert_eq!(status("reply-1")? == DispatchStatus::Delivered, is_agy);
        assert_eq!(status("d-2")?, DispatchStatus::Queued);
        set(SessionStatus::Waiting)?;
        assert!(!mesh.deliver_pane(key, &[]).await?);

        // Nothing has arrived: the input box is next, and that is in use.
        set(SessionStatus::Idle)?;
        answer("echo Usage: >&2; exit 2")?;
        let before = calls().lines().count();
        // The user has gone to another conversation, which nobody told us.
        let show = |session: &str| {
            let mut programs = mesh.courier.programs.lock().unwrap();
            programs.as_mut().unwrap().1 = session.into();
        };
        show("s-2");
        assert!(!mesh.deliver_pane(key, &[]).await?);
        assert_eq!(calls().lines().count(), before, "sent to the old one");
        show("s-1");
        assert!(!mesh.deliver_pane(key, &[]).await?);
        assert_eq!(status("d-2")?, DispatchStatus::Queued);
        assert!(!mesh.deliver_pane(key, &[]).await?);
        assert_eq!(calls().lines().count(), before + 1, "tried again at once");
        assert_eq!(f.received().await?, "", "nothing went into the box");
        f.close().await;
    }
    Ok(())
}

#[cfg(test)]
fn from_phone(id: &str, text: &str) -> crate::interaction::Message {
    crate::interaction::Message {
        id: id.into(),
        text: text.into(),
        origin: "iphone".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_message_that_a_client_sends_again_arrives_once() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let sessions = SessionService::new(mesh.store.clone());
    let service = DispatchService::new(mesh.store.clone());
    let send = async |id_: &str, text: &str, mode: &str| {
        let record = sessions.by_instance(id.as_str())?.expect("a session");
        crate::interaction::deliver(mesh, record, from_phone(id_, text), mode.into()).await
    };
    let got = mesh.mailboxes.full_reader(id);
    let count = |text: &str| got.lock().unwrap().iter().filter(|m| m.0 == text).count();

    // The answer was lost, or the first one is still on its way.
    f.report(SessionStatus::Idle)?;
    let (a, b) = tokio::join!(send("m-1", "one", ""), send("m-1", "one", ""));
    let (a, b) = (a?, b?);
    assert!([&a, &b].iter().any(|r| r["deliveryApplied"] == "sent"));
    assert_eq!(send("m-1", "one", "").await?["deliveryApplied"], "sent");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(count("one"), 1);

    f.report(SessionStatus::Running)?;
    let first = send("m-2", "two", "queue").await?;
    let again = send("m-2", "two", "queue").await?;
    assert_eq!(first["queuedItem"]["id"], again["queuedItem"]["id"]);
    assert!(again["queuedItem"]["id"].is_string(), "{again}");
    assert_eq!(service.pending(key)?.len(), 1);

    // The same words are a new message if they have another id, or none.
    f.report(SessionStatus::Idle)?;
    service.clear(key)?;
    for id in ["m-3", "", ""] {
        assert_eq!(
            send(id, "one", "cut_in").await?["deliveryApplied"],
            "cut_in"
        );
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(count("one"), 4);
    assert!(send("no spaces", "x", "").await.is_err());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn messages_that_join_a_turn_keep_their_order() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let record = || Ok::<_, anyhow::Error>(sessions.by_instance(id.as_str())?.expect("a session"));
    let send = async |text: &str, mode: &str| -> Result<String> {
        let sent = crate::interaction::deliver(mesh, record()?, from_phone("", text), mode.into());
        Ok(sent.await?["deliveryApplied"].as_str().unwrap().to_owned())
    };
    f.report(SessionStatus::Running)?;
    let got = mesh.mailboxes.full_reader(id);
    let take = async || -> Vec<String> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut got = got.lock().unwrap();
        got.drain(..).map(|(text, _)| text).collect()
    };

    // Held up for a while, they go in the order in which they were written.
    service.pause(key)?;
    assert_eq!(send("one", "").await?, "queued");
    assert_eq!(send("later", "queue").await?, "queued");
    assert_eq!(send("two", "").await?, "queued");
    assert!(!mesh.deliver_pane(key, &[]).await?);
    service.resume(key)?;
    assert_eq!(send("three", "").await?, "queued", "others go first");
    for text in ["one", "two", "three"] {
        assert!(mesh.deliver_pane(key, &[]).await?);
        assert_eq!(take().await, [text]);
    }
    // Only the user wants this one to wait.
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(send("four", "").await?, "sent");
    assert_eq!(take().await, ["four"]);

    // A command waits for the end of the turn, and what follows waits for it.
    assert_eq!(send("/compact", "").await?, "queued");
    assert_eq!(send("five", "").await?, "queued");
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert!(take().await.is_empty());

    // Nothing goes to an agent that asks something.
    f.hook(json!({
        "hook_event_name": "PermissionRequest",
        "tool_name": "Bash",
        "tool_input": {"command": "a"}
    }))?;
    let outcome = mesh.put(id, &Route::Mailbox, "six", false, Kind::Prompt);
    assert_eq!(outcome.await, WriteOutcome::ZeroWritten);
    assert!(take().await.is_empty());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn what_the_user_writes_on_the_phone_does_not_need_the_input_box() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    use axum::http::Method;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let record = || Ok::<_, anyhow::Error>(sessions.by_instance(id.as_str())?.expect("a session"));
    let send = async |text: &str, mode: &str| -> Result<String> {
        let sent = crate::interaction::deliver(mesh, record()?, from_phone("", text), mode.into());
        Ok(sent.await?["deliveryApplied"].as_str().unwrap().to_owned())
    };
    f.report(SessionStatus::Idle)?;
    let got = mesh.mailboxes.full_reader(id);
    let all = || got.lock().unwrap().clone();
    let by_user = |text: &str| (text.to_owned(), Kind::Prompt);

    // Neither a draft nor a message of unknown fate is in the way.
    mesh.submit(&f.dispatch("d-1", DispatchDeliveryMode::Auto)?)
        .await?;
    let gate = axon_proto::v2::GateObservation {
        instance_id: id.clone(),
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: Utc::now(),
    };
    let claim = service.claim(key, &gate)?.expect("a task");
    service.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    f.keys("my unsent text").await?;
    assert_eq!(send("one", "").await?, "sent");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all(), [by_user("one")]);
    assert_eq!(f.status()?, SessionStatus::Running);

    // The agent reports it. The text in the box is still there.
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "one"}))?;
    assert!(mesh.input_draft(id).await?.has_text);

    // During a turn one waits, and the others do not.
    assert_eq!(send("two", "queue").await?, "queued");
    assert_eq!(send("three", "cut_in").await?, "cut_in");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[1..], [by_user("three")]);
    assert_eq!(send("at once", "").await?, "sent");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(got.lock().unwrap().pop(), Some(by_user("at once")));
    // A command needs the box, and what follows waits for it.
    assert_eq!(send("/compact", "queue").await?, "queued");
    assert_eq!(send("four", "queue").await?, "queued");
    f.report(SessionStatus::Idle)?;
    mesh.starting.lock().unwrap().clear();
    assert!(mesh.deliver_pane(key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[2..], [by_user("two")]);
    f.report(SessionStatus::Idle)?;
    mesh.starting.lock().unwrap().clear();
    assert!(!mesh.deliver_pane(key, &[]).await?);
    assert_eq!(all().len(), 3);

    // "Send now" takes one out of the queue.
    let queue = record()?.session.queue;
    assert_eq!(queue.len(), 2);
    let body = json!({"queueItemId": queue[1].id});
    let sent = crate::interaction::handle(mesh, record()?, "send-now", None, Method::POST, body);
    sent.await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[3..], [by_user("four")]);
    assert_eq!(f.received().await?, "", "nothing went into the box");

    // Esc would need the box afterwards, and that is in use.
    f.report(SessionStatus::Running)?;
    assert_eq!(send("five", "interrupt").await?, "interrupted");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[4..], [("five".into(), Kind::Interrupt)]);
    assert_eq!(f.received().await?, "");

    // Not while the agent asks something.
    f.report(SessionStatus::Waiting)?;
    assert_eq!(send("six", "").await?, "queued");
    assert_eq!(all().len(), 5);

    // The user has stopped a turn: the input box is the only way until the
    // agent gets a prompt again.
    service.clear(key)?;
    for claim in service.unknown(key)? {
        service.discard_unknown(&claim, 2)?;
    }
    f.report(SessionStatus::Idle)?;
    f.keys("\x15").await?;
    f.hook(json!({"hook_event_name": "Interrupt"}))?;
    f.report(SessionStatus::Idle)?;
    assert_eq!(send("seven", "").await?, "sent");
    assert_eq!(all().len(), 5);
    assert!(f.received().await?.contains("seven"));
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "seven"}))?;
    f.report(SessionStatus::Idle)?;
    assert_eq!(send("eight", "").await?, "sent");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[5..], [by_user("eight")]);

    // One that is still in the queue ends the turn as well.
    f.report(SessionStatus::Running)?;
    let mode = PromptDeliveryMode::Interrupt;
    let prompt = axon_dispatch::dispatch::Prompt {
        text: "nine".into(),
        delivery_mode: mode,
    };
    service.submit_session_prompt(key, &prompt, &gate, None)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(all()[6..], [("nine".into(), Kind::Interrupt)]);
    f.close().await;
    Ok(())
}

/// Its process has got the message, but never said so. Then the message goes
/// into the box only if a message could go there at this moment.
#[tokio::test]
async fn a_message_that_was_not_taken_waits_like_any_other() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    f.report(SessionStatus::Idle)?;
    mesh.submit(&f.dispatch("d-1", DispatchDeliveryMode::Auto)?)
        .await?;
    let gate = axon_proto::v2::GateObservation {
        instance_id: id.clone(),
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: Utc::now(),
    };
    let claim = service.claim(key, &gate)?.expect("a task");
    service.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    let _silent = mesh.mailboxes.silent_reader(id);
    let record = sessions.by_instance(id.as_str())?.expect("a session");
    let message = from_phone("", "please go on");
    let sent = crate::interaction::deliver(mesh, record, message, "".into());
    assert_eq!(sent.await?["deliveryApplied"], "queued");
    assert_eq!(service.pending(key)?.len(), 1);
    assert!(!mesh.courier.has_sent(id, "please go on"));
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

/// Claude and codex take nothing past the input box then.
#[tokio::test]
async fn a_stop_is_known_until_something_is_sent_from_the_box() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    use serde_json::json;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, id) = (&f.mesh, &f.pane.instance_id);
    let sessions = SessionService::new(mesh.store.clone());
    let _reader = mesh.mailboxes.full_reader(id);
    f.report(SessionStatus::Idle)?;
    let mut record = sessions.by_instance(id.as_str())?.expect("a session");
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("session.jsonl");
    record.transcript_path = file.display().to_string();
    let user = r#"{"type":"user","message":{"role":"user","content":"go"}}"#;
    let stop = r#"{"type":"user","interruptedMessageId":"m","message":{"role":"user","content":"[Request interrupted by user]"}}"#;
    let is_open = async || {
        let route = mesh.route(&record, f.pane.pane_key.pane_id(), id, true, true);
        route.await.is_some()
    };
    // A new daemon has it from the session file.
    for (lines, open) in [
        (vec![user, stop], false),
        (vec![user, stop, user], true),
        (vec![user], true),
    ] {
        mesh.courier.forget(|_| true);
        std::fs::write(&file, lines.join("\n") + "\n")?;
        assert_eq!(is_open().await, open, "{lines:?}");
    }
    let hook =
        |event: &str, prompt: &str| f.hook(json!({"hook_event_name": event, "prompt": prompt}));
    // What had come past the box before may be reported after the stop.
    mesh.courier.note(id, "from the phone");
    hook("Interrupt", "")?;
    assert!(!is_open().await);
    for late in ["from the phone", "<task-notification>x"] {
        hook("UserPromptSubmit", late)?;
        assert!(!is_open().await, "{late}");
    }
    hook("UserPromptSubmit", "typed")?;
    assert!(is_open().await);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_task_for_claude_needs_the_input_box_only_without_the_plugin() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    f.report(SessionStatus::Running)?;
    f.keys("my unsent text").await?;
    let got = mesh.mailboxes.full_reader(id);
    // It joins the turn, unless it is to wait for the end.
    for (id, mode) in [
        ("d-1", DispatchDeliveryMode::Queue),
        ("d-2", DispatchDeliveryMode::Auto),
    ] {
        mesh.submit(&f.dispatch(id, mode)?).await?;
    }
    assert!(mesh.deliver_pane(key, &[]).await?);
    assert!(!mesh.deliver_pane(key, &[]).await?);
    f.report(SessionStatus::Idle)?;
    assert!(mesh.deliver_pane(key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let got = got.lock().unwrap().clone();
    assert_eq!(got.len(), 2);
    for ((text, kind), id) in got.iter().zip(["d-2", "d-1"]) {
        assert!(*kind == Kind::News && text.starts_with(&format!("[axon] dispatch={id} ")));
    }
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn the_watchdog_looks_again_when_something_changed_or_after_a_while() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    f.report(SessionStatus::Idle)?;
    let service = DispatchService::new(mesh.store.clone());
    let gate = mesh.gate(key, id, Sender::Agent).await;
    service.submit(&f.dispatch("d-1", DispatchDeliveryMode::Auto)?, Some(&gate))?;
    let claim = service.claim(key, &gate)?.context("nothing to deliver")?;
    service.finish(&claim, WriteOutcome::Delivered, Utc::now().timestamp())?;

    let mut looks = HashMap::new();
    let mut live = mesh.reconcile_runtime().await?;
    let (idle, running) = (GateState::Idle, GateState::Running);
    mesh.observe_targets(&live, &mut looks).await?;
    let first = looks[id].at;
    assert_eq!(looks[id].state, Some(TargetState::Gate(idle)));
    mesh.observe_targets(&live, &mut looks).await?;
    assert_eq!(looks[id].at, first);

    // What the agent reports counts at once.
    for state in [running, idle, running] {
        let before = looks[id].at;
        f.report(match state {
            GateState::Running => SessionStatus::Running,
            _ => SessionStatus::Idle,
        })?;
        mesh.observe_targets(&live, &mut looks).await?;
        assert_eq!(looks[id].state, Some(TargetState::Gate(state)));
        assert!(looks[id].at > before);
    }

    // Output alone is worth a look once a second, and silence less.
    let ago = |looks: &mut HashMap<InstanceId, Look>, seconds| {
        let at = &mut looks.get_mut(id).unwrap().at;
        *at = at.checked_sub(Duration::from_secs(seconds)).unwrap();
        *at
    };
    let then = ago(&mut looks, 2);
    mesh.observe_targets(&live, &mut looks).await?;
    assert_eq!(looks[id].at, then);
    *live.get_mut(id).unwrap() += 1;
    mesh.observe_targets(&live, &mut looks).await?;
    assert!(looks[id].at > then);
    let then = ago(&mut looks, 5);
    mesh.observe_targets(&live, &mut looks).await?;
    assert!(looks[id].at > then);

    // Nobody knows about a pane that does not answer.
    let offset = live.remove(id).unwrap();
    mesh.observe_targets(&live, &mut looks).await?;
    assert_eq!(looks[id].state, Some(TargetState::Gate(GateState::Unknown)));
    live.insert(id.clone(), offset);
    mesh.observe_targets(&live, &mut looks).await?;
    assert_eq!(looks[id].state, Some(TargetState::Gate(running)));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_running_command_of_an_idle_agent_is_seen() -> Result<()> {
    use axon_proto::v1::SessionStatus;
    use axon_proto::v1::{BackgroundTaskItem, BackgroundTaskKind, BackgroundTaskStatus as Status};
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
    let service = DispatchService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    f.report(SessionStatus::Idle)?;
    let gate = mesh.gate(key, id, Sender::Agent).await;
    service.submit(&f.dispatch("d-1", DispatchDeliveryMode::Auto)?, Some(&gate))?;
    let claim = service.claim(key, &gate)?.context("nothing to deliver")?;
    service.finish(&claim, WriteOutcome::Delivered, Utc::now().timestamp())?;
    let live = mesh.reconcile_runtime().await?;
    let (idle, running) = (Gate(GateState::Idle), Gate(GateState::Running));
    use TargetState::{Background, Gate};
    for (session, task, seen) in [
        (SessionStatus::Idle, Status::Running, Background),
        (SessionStatus::Idle, Status::Done, idle),
        (SessionStatus::Running, Status::Running, running),
    ] {
        f.report(session)?;
        let mut record = sessions.by_instance(id.as_str())?.context("no session")?;
        record.session.background_tasks = vec![BackgroundTaskItem {
            id: "b1".into(),
            kind: BackgroundTaskKind::Shell,
            title: "cargo test".into(),
            subtitle: None,
            status: task,
            started_at: None,
            finished_at: None,
            log_path: None,
            detail: None,
        }];
        sessions.upsert(&record)?;
        let mut looks = HashMap::new();
        mesh.observe_targets(&live, &mut looks).await?;
        assert_eq!(looks[id].state, Some(seen), "{session:?} {task:?}");
    }
    f.close().await;
    Ok(())
}

/// The last look can be some seconds old. What it found may be over by the time
/// that a limit is reached, and nobody must be told about it then.
#[tokio::test]
async fn an_alert_needs_a_look_of_its_own() -> Result<()> {
    use GateState::{Idle, Running, Waiting};
    use TargetState::{Gate, Shell};
    use axon_proto::v1::SessionStatus;
    use axon_proto::v2::WatchdogAlertKind::IdleWithoutReport;
    for (found, limit, truth, expected) in [
        (Shell, 5, Running, None),
        (Gate(Idle), 30, Running, None),
        (Gate(Waiting), 180, Running, None),
        (Gate(Running), 600, Running, None),
        (Gate(Idle), 30, Idle, Some(IdleWithoutReport)),
    ] {
        let f = crate::agent_fixture::AgentFixture::new().await?;
        let (mesh, key, id) = (&f.mesh, &f.pane.pane_key, &f.pane.instance_id);
        f.report(match truth {
            Idle => SessionStatus::Idle,
            _ => SessionStatus::Running,
        })?;
        let service = DispatchService::new(mesh.store.clone());
        let mut req = f.dispatch("d-1", DispatchDeliveryMode::CutIn)?;
        (req.idle_grace_sec, req.stall_timeout_sec) = (30, 600);
        let gate = mesh.gate(key, id, Sender::Agent).await;
        service.submit(&req, Some(&gate))?;
        let claim = service.claim(key, &gate)?.context("nothing to deliver")?;
        let now = Utc::now().timestamp();
        service.finish(&claim, WriteOutcome::Delivered, now - 1000)?;

        // It was at work until this began, exactly as long ago as the limit.
        let watchdog = WatchdogService::new(mesh.store.clone());
        for (state, activity) in [(Gate(Running), true), (found, false)] {
            let seen = TargetObservation {
                instance_id: id,
                round: req.round,
                observed_at: now - limit,
                state,
                activity,
                tail_lines: &[],
            };
            assert!(watchdog.observe_target("d-1", &seen)?.is_empty());
        }
        let live = mesh.reconcile_runtime().await?;
        let offset = live.get(id).copied();
        let at = Instant::now() - Duration::from_millis(4500);
        let look = Look {
            at,
            sampled_offset: offset,
            offset,
            seen: SeenTarget {
                mark: SessionService::new(mesh.store.clone())
                    .marks()?
                    .remove(id.as_str()),
                connected: true,
            },
            state: Some(found),
            told: None,
        };
        let mut looks = HashMap::from([(id.clone(), look)]);
        // The amount of output is not the newest either.
        if found == Gate(Running) {
            f.draw("still here").await?;
        }
        mesh.observe_targets(&live, &mut looks).await?;
        let kinds =
            || -> Result<Vec<_>> { Ok(watchdog.alerts("d-1")?.iter().map(|a| a.kind).collect()) };
        let expected: Vec<_> = expected.into_iter().collect();
        assert_eq!(kinds()?, expected, "{found:?}");
        assert_eq!(looks[id].state, Some(Gate(truth)));
        assert!(looks[id].at > at, "{found:?}");

        // Whoever has been told already is not a reason to look again.
        let at = looks[id].at;
        looks.get_mut(id).unwrap().told = None;
        mesh.observe_targets(&live, &mut looks).await?;
        assert_eq!(looks[id].at, at, "{found:?}");
        assert_eq!(kinds()?, expected);
        f.close().await;
    }
    Ok(())
}

/// Agy draws ten times a second while it works, whatever it does.
#[tokio::test]
async fn an_esc_that_stops_nothing_does_not_end_the_turn() -> Result<()> {
    use axon_proto::v1::SessionStatus::{Idle, Running};
    let quiet = crate::runtime::screen::STOPPED_QUIET + Duration::from_millis(200);
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    let draws_for = async |times: usize| -> Result<()> {
        for n in 0..times {
            f.draw(&format!("working {n}\n")).await?;
            sample().await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Ok(())
    };
    f.draw("working\n").await?;
    sample().await?;
    f.report(Running)?;
    // It closes a list and the agent goes on. Much later it is silent for once.
    f.keys("/mo").await?;
    f.keys("\x1b").await?;
    draws_for(20).await?;
    tokio::time::sleep(quiet).await;
    sample().await?;
    assert_eq!(f.status()?, Running, "it had gone on");

    // It was silent before the key, so that this silence says nothing yet.
    f.keys("\x1b").await?;
    sample().await?;
    assert_eq!(f.status()?, Running, "at once");
    // Not the key, but a character in what was pasted.
    f.report(Idle)?;
    sample().await?;
    f.report(Running)?;
    f.keys("\x15").await?;
    f.keys("\x1b[200~a\x1b\x1b[201~").await?;
    tokio::time::sleep(quiet).await;
    sample().await?;
    assert_eq!(f.status()?, Running, "pasted");
    f.close().await;

    // Another agent can be silent at work, and would tell that it has stopped.
    let f = crate::agent_fixture::AgentFixture::new().await?;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    f.draw("working\n").await?;
    sample().await?;
    f.report(Running)?;
    f.keys("half a thought").await?;
    f.keys("\x1b").await?;
    tokio::time::sleep(quiet).await;
    sample().await?;
    assert_eq!(f.status()?, Running, "only agy");
    f.close().await;
    Ok(())
}

/// The phone begins another turn right after Esc.
#[tokio::test]
async fn an_esc_is_not_for_the_turn_after_it() -> Result<()> {
    use axon_proto::v1::SessionStatus::{Idle, Running};
    let quiet = crate::runtime::screen::STOPPED_QUIET + Duration::from_millis(200);
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let id = &f.pane.instance_id;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    f.draw("working\n").await?;
    sample().await?;
    f.report(Running)?;
    f.keys("\x1b").await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let gate = f.mesh.gate(&f.pane.pane_key, id, Sender::UserNow).await;
    let mode = DispatchDeliveryMode::CutIn;
    let sent = (f.mesh).inject_prompt(&f.pane.pane_key, &gate, "go on", mode, Sender::UserNow);
    assert_eq!(sent.await, WriteOutcome::Delivered);
    tokio::time::sleep(quiet).await;
    sample().await?;
    assert_eq!(f.status()?, Running);

    let ends = || {
        let end = serde_json::json!({"hookEventName": "Stop", "fullyIdle": true});
        crate::runtime::hook_from(&f.mesh, &f.pane, "agy", end)
    };
    // The silence was wrong, and then the agent tells the real end.
    f.keys("\x1b").await?;
    tokio::time::sleep(quiet).await;
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let unread = || {
        Ok::<_, anyhow::Error>(
            sessions
                .by_instance(id.as_str())?
                .unwrap()
                .session
                .unread_count,
        )
    };
    let mut record = sessions.by_instance(id.as_str())?.unwrap();
    record.session.unread_count = 1;
    sessions.upsert(&record)?;
    sample().await?;
    assert_eq!((f.status()?, unread()?), (Idle, 1));
    assert!(ends()?);
    assert_eq!(unread()?, 2, "the end is told");
    assert!(ends()?);
    assert_eq!(unread()?, 2, "and only once");
    f.close().await;
    Ok(())
}

/// The next turn can end before anything has reported that it began. Both the
/// hook and the session file tell the end.
#[tokio::test]
async fn a_supposed_end_is_not_told_with_the_next_turn() -> Result<()> {
    use axon_proto::v1::SessionStatus::{Idle, Running};
    let quiet = crate::runtime::screen::STOPPED_QUIET + Duration::from_millis(200);
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let id = &f.pane.instance_id;
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let set = |status, unread| -> Result<()> {
        let mut record = sessions.by_instance(id.as_str())?.expect("a session");
        record.session.status = status;
        record.session.unread_count = unread;
        Ok(sessions.upsert(&record)?)
    };
    let end = || {
        let end = serde_json::json!({"hookEventName": "Stop", "fullyIdle": true});
        crate::runtime::hook_from(&f.mesh, &f.pane, "agy", end)
    };
    f.draw("working\n").await?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    for from_the_phone in [true, false] {
        f.report(Running)?;
        f.keys("\x1b").await?;
        tokio::time::sleep(quiet).await;
        f.mesh.sample_screen(f.pane.clone()).await?;
        assert_eq!(f.status()?, Idle);
        if from_the_phone {
            f.mesh.sent_after_esc(id, Utc::now());
        } else {
            f.keys("go on").await?;
            f.keys("\r").await?;
        }
        // As a delivery does it, without a word to the rest of the daemon.
        set(Running, 1)?;
        assert!(end()?);
        assert!(end()?);
        let record = sessions.by_instance(id.as_str())?.expect("a session");
        assert_eq!(record.session.unread_count, 2, "{from_the_phone}");
    }
    f.close().await;
    Ok(())
}

/// What the daemon does while it looks at the screen may not lose the key.
#[tokio::test]
async fn a_stop_is_seen_whatever_happens_meanwhile() -> Result<()> {
    use axon_proto::v1::{
        SessionStatus::{Idle, Running},
        WaitsFor,
    };
    let quiet = crate::runtime::screen::STOPPED_QUIET + Duration::from_millis(200);
    let f = crate::agent_fixture::AgentFixture::of("agy").await?;
    let id = &f.pane.instance_id;
    let sample = || f.mesh.sample_screen(f.pane.clone());
    let sessions = axon_dispatch::SessionService::new(f.mesh.store.clone());
    let service = DispatchService::new(f.mesh.store.clone());
    let now = || Ok::<_, anyhow::Error>(sessions.by_instance(id.as_str())?.unwrap());
    f.draw("working\n").await?;
    sample().await?;
    f.report(Running)?;
    sample().await?;
    let message = crate::interaction::Message {
        text: "from the phone".into(),
        origin: "iphone".into(),
        ..Default::default()
    };
    crate::interaction::deliver(&f.mesh, now()?, message, "queue".into()).await?;

    // The reason of a waiting message changes.
    f.keys("\x1b").await?;
    f.keys("next").await?;
    tokio::time::sleep(quiet).await;
    let before = now()?;
    service.note_wait(&f.pane.pane_key, WaitsFor::Typing, true)?;
    assert!(before != now()?);
    f.mesh.sample_with(f.pane.clone(), before).await?;
    assert_eq!(f.status()?, Idle, "the reason is no part of it");

    // The session itself has changed: the next look has to find the same.
    f.report(Running)?;
    f.keys("\x15").await?;
    f.keys("\x1b").await?;
    tokio::time::sleep(quiet).await;
    let mut before = now()?;
    before.session.preview = "as it was".into();
    f.mesh.sample_with(f.pane.clone(), before).await?;
    assert_eq!(f.status()?, Running, "that was old");
    sample().await?;
    assert_eq!(f.status()?, Idle);

    // An old look still sees the time before this turn.
    let before = now()?;
    f.report(Running)?;
    f.keys("\x1b").await?;
    f.mesh.sample_with(f.pane.clone(), before).await?;
    tokio::time::sleep(quiet).await;
    sample().await?;
    assert_eq!(f.status()?, Idle);
    f.close().await;
    Ok(())
}
