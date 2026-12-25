//! Durable queues own the work. Dropping these loops on shutdown cannot leave
//! detached PTY writers behind. M3 fences interrupted attempts on restart.
#[path = "gate.rs"]
pub(crate) mod gate;
pub use gate::Observer;

use std::{collections::HashMap, time::Duration};

use anyhow::{Context, Result};
use axon_dispatch::{
    DispatchService, WatchdogService, WorkspaceTreeService,
    dispatch::{Delivery, WriteOutcome},
    watchdog::{AlertDelivery, TargetObservation, TargetState},
};
use axon_mux::Mux;
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    v1::PromptDeliveryMode,
    v2::{DispatchDeliveryMode, DispatchRequest, GateState, PaneLifecycleState},
};
use chrono::Utc;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::warn;

use crate::Mesh;

#[derive(Clone, PartialEq, Eq, Hash)]
enum Destination {
    Pane(PaneKey),
    // Push sequence numbers are ordered within a dispatch at the receiver.
    Push(String),
}

impl Mesh {
    pub(crate) async fn workers(&self) {
        tokio::join!(self.drain(), self.supervise());
    }

    fn pending_work(&self) -> Result<HashMap<Destination, Vec<AlertDelivery>>> {
        let mut work = HashMap::new();
        for alert in WatchdogService::new(self.store.clone()).pending()? {
            if alert.in_flight {
                continue;
            }
            let dest = if alert.sender_node_id != self.store.owner() {
                Destination::Push(alert.alert.dispatch_id.clone())
            } else if let Some(key) = alert.sender_pane_key.clone() {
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

    async fn deliver_pane(&self, key: &PaneKey, alerts: &[AlertDelivery]) -> Result<bool> {
        if key.backend() != PaneBackend::Native || key.node_id() != self.store.owner() {
            return Ok(false);
        }
        let Ok(physical) = self.mux.observe_gate(key.pane_id()).await else {
            self.clear_defer_tracking_for_pane(key);
            return Ok(false);
        };
        let pane = key.clone();
        let instance = physical.instance_id.clone();
        // pending_panes also lists quarantined writes. Do not poll the
        // physical process or try to drain them until explicitly resolved.
        let quarantined = self
            .db(move |m| {
                let has_unknown_item = DispatchService::new(m.store.clone())
                    .unknown(&pane)?
                    .iter()
                    .any(|claim| claim.item().instance_id == instance);
                if has_unknown_item {
                    return Ok(true);
                }
                let has_unknown_alert = WatchdogService::new(m.store.clone())
                    .quarantined_for_pane(&pane)?
                    .iter()
                    .any(|a| a.sender_instance.as_ref() == Some(&instance));
                Ok(has_unknown_alert)
            })
            .await?;
        if quarantined {
            return Ok(false);
        }
        let gate::GateSample {
            gate,
            block_kind,
            last_output_changed,
        } = self.gate_with_meta(key, &physical.instance_id).await;
        if let Some(kind @ (gate::DeferBlockKind::Draft | gate::DeferBlockKind::PromptNotFound)) =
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
        // Clear Draft/PromptNotFound timers immediately once cleared (#67).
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
        for alert in alerts {
            let id = alert.alert.dispatch_id.clone();
            let kind = alert.alert.kind;
            let observed = gate.clone();
            if let Some(claim) = self
                .db(move |m| {
                    Ok(WatchdogService::new(m.store.clone()).claim_inbox(
                        &id,
                        kind,
                        Some(&observed),
                        Utc::now().timestamp(),
                    )?)
                })
                .await?
            {
                let outcome = self
                    .inject(key, &gate, &claim.pointer, DispatchDeliveryMode::Safe)
                    .await;
                let id = alert.alert.dispatch_id.clone();
                let remote_target = alert.alert.pane_key.node_id() != self.store.owner();
                self.db(move |m| {
                    let watchdog = WatchdogService::new(m.store.clone());
                    watchdog.finish_inbox(&id, kind, claim.attempt, outcome)?;
                    if outcome == WriteOutcome::Delivered {
                        watchdog.mark_acked(&id, kind, Utc::now().timestamp())?;
                        let _ = m.prune_dispatches_in_db();
                        if remote_target {
                            m.heartbeat_wake.notify_one();
                        }
                    }
                    Ok(())
                })
                .await?;
                return Ok(outcome == WriteOutcome::Delivered);
            }
        }
        let pane = key.clone();
        let observed = gate.clone();
        if let Some(claim) = self
            .db(move |m| Ok(DispatchService::new(m.store.clone()).claim(&pane, &observed)?))
            .await?
        {
            let pointer = pointer(&claim.item().delivery);
            let is_prompt = matches!(claim.item().delivery, Delivery::Prompt(_));
            let outcome = match &pointer {
                Ok((text, mode)) if is_prompt => self.inject_prompt(key, &gate, text, *mode).await,
                Ok((text, mode)) => self.inject(key, &gate, text, *mode).await,
                Err(_) => WriteOutcome::ZeroWritten,
            };
            let unknown_dispatch = if outcome == WriteOutcome::UnknownPartialWrite {
                match &claim.item().delivery {
                    Delivery::Dispatch(req) => Some((**req).clone()),
                    Delivery::Prompt(_) => None,
                }
            } else {
                None
            };
            let close_notice = match &claim.item().delivery {
                Delivery::Dispatch(req)
                    if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) =>
                {
                    Some(req.dispatch_id.clone())
                }
                _ => None,
            };
            let delivered_id = if outcome == WriteOutcome::Delivered {
                match &claim.item().delivery {
                    Delivery::Dispatch(req) => Some(req.dispatch_id.clone()),
                    Delivery::Prompt(_) => None,
                }
            } else {
                None
            };
            self.db(move |m| {
                let service = DispatchService::new(m.store.clone());
                service.finish(&claim, outcome, Utc::now().timestamp())?;
                if let Some(id) = close_notice {
                    let _ = service.close_watch(&id);
                }
                Ok(())
            })
            .await?;
            if let Some(id) = delivered_id {
                self.defer_blocked_since.lock().unwrap().remove(&id);
                self.defer_notified
                    .lock()
                    .unwrap()
                    .retain(|(did, _), _| did != &id);
            }
            if let Some(req) = unknown_dispatch {
                self.notify_unknown_sender(&req).await;
            }
            pointer?;
            return Ok(outcome == WriteOutcome::Delivered);
        }
        if block_kind == Some(gate::DeferBlockKind::RunningQuiet)
            && let Some(last_changed) = last_output_changed
        {
            self.track_quiet_running_deferrals(key, last_changed)
                .await?;
        }
        Ok(false)
    }

    async fn supervise(&self) {
        let mut tick = interval(Duration::from_millis(300));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut previous = HashMap::new();
        let mut stop = self.stop.clone();
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = tick.tick() => {}
            }
            let watermarks = match self.reconcile_runtime().await {
                Ok(live) => live,
                Err(error) => {
                    warn!(%error, "cannot refresh shim watermarks");
                    HashMap::new()
                }
            };
            if let Err(error) = self.observe_targets(&watermarks, &mut previous).await {
                warn!(%error, "watchdog scan failed");
            }
        }
    }

    // Startup recovery would invalidate active claims. During normal operation
    // accept only individual matching records, never infer death from absence.
    async fn reconcile_runtime(&self) -> Result<HashMap<InstanceId, u64>> {
        let _guard = self.lifecycle.lock().await;
        let report = self.mux.reconcile_shims().await?;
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
                for hello in &report.live {
                    if counts[&hello.instance_id] == 1 && tree.mark_live(hello).is_ok() {
                        live.insert(hello.instance_id.clone(), hello.output_offset);
                    }
                }
                let mut exits = vec![];
                for exit in &report.exits {
                    if counts[&exit.instance_id] != 1 {
                        continue;
                    }
                    if tree.record_exit(exit).is_ok() {
                        if let Ok(axon_dispatch::persist::ExitPersistOutcome::PreservedFailedRestore) =
                            axon_dispatch::PersistService::new(m.store.clone())
                                .handle_instance_exit(exit)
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
        // Under self.lifecycle, no spawn_with_pane_id is in progress. Retire
        // stale `creating` panes (spawn timeout > 15s) or already-`closing`
        // panes whose shim is confirmed absent so they never pin snapshot_complete=false.
        let now = Utc::now().timestamp();
        let candidates = self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                let mut list = tree.stale_creating(now - 15)?;
                list.extend(tree.closing_instances()?);
                Ok(list)
            })
            .await?;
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
        previous: &mut HashMap<InstanceId, u64>,
    ) -> Result<()> {
        let mut targets: HashMap<InstanceId, Vec<_>> = HashMap::new();
        for (req, instance) in self
            .db(|m| Ok(WatchdogService::new(m.store.clone()).active_dispatches()?))
            .await?
        {
            if req.target.node_id() == self.store.owner()
                && !axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
            {
                targets.entry(instance).or_default().push(req);
            }
        }
        previous.retain(|id, _| targets.contains_key(id));
        let mut samples = JoinSet::new();
        for (id, requests) in targets {
            let activity = live.get(&id).is_some_and(|&offset| {
                previous
                    .insert(id.clone(), offset)
                    .is_some_and(|last| last < offset)
            });
            let instance = id.clone();
            let Ok(pane) = self
                .db(move |m| Ok(WorkspaceTreeService::new(m.store.clone()).instance(&instance)?))
                .await
            else {
                continue;
            };
            let mesh = self.clone();
            let connected = live.contains_key(&id);
            samples.spawn(async move {
                let state = if pane.lifecycle_state == PaneLifecycleState::Exited {
                    TargetState::Exited
                } else if connected {
                    let gate = mesh.gate(&pane.pane_key, &id).await;
                    if gate.source.eq_ignore_ascii_case("shell") {
                        TargetState::Shell
                    } else {
                        TargetState::Gate(gate.state)
                    }
                } else {
                    TargetState::Gate(GateState::Unknown)
                };
                (id, state, activity, requests)
            });
        }
        while let Some(sample) = samples.join_next().await {
            let (id, state, activity, requests) = sample?;
            self.db(move |m| {
                let watchdog = WatchdogService::new(m.store.clone());
                for task in requests {
                    let observation = TargetObservation {
                        instance_id: &id,
                        round: task.round,
                        observed_at: Utc::now().timestamp(),
                        state,
                        activity,
                        // No permission to export terminal history in Phase 1.
                        tail_lines: &[],
                    };
                    match watchdog.observe_target(&task.dispatch_id, &observation) {
                        Ok(alerts) if !alerts.is_empty() => m.notify.notify_one(),
                        Ok(_) => {}
                        Err(error) => warn!(%error, "cannot persist watchdog observation"),
                    }
                }
                if state == TargetState::Exited {
                    let _ = m.prune_dispatches_in_db();
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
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
        Delivery::Dispatch(req) => Ok((dispatch_pointer(req)?, req.delivery_mode)),
    }
}

fn dispatch_pointer(req: &DispatchRequest) -> Result<String> {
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
async fn draft_deferred_dispatch_notifies_sender_without_force_delivering() -> Result<()> {
    use axon_dispatch::WorkspaceTreeService;
    use axon_mux::{Mux, SpawnRequest};
    use std::os::unix::fs::PermissionsExt;

    let expected_bin = std::env::current_exe()?
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.join("axon"));
    let axon_bin = std::env::var_os("CARGO_BIN_EXE_axon")
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(|| expected_bin.clone().filter(|p| p.is_file()))
        .unwrap_or_else(|| {
            panic!(
                "missing axon binary at {:?}; build it first with `cargo build -p axon-cli` before running `cargo test -p axon-mesh`",
                expected_bin
            )
        });

    let dir = tempfile::tempdir()?;
    let fake_claude = dir.path().join("claude");
    std::fs::write(&fake_claude, std::fs::read("/bin/cat")?)?;
    std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755))?;

    let mut cfg: crate::NodeConfig = format!(
        "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
        dir.path().display(),
        dir.path().display(),
        dir.path().display()
    )
    .parse()?;
    cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
    cfg.db_path = crate::expand(&cfg.db_path)?;
    let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
    let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
    let mux = axon_mux::NativePtyBackend::new(
        &cfg.node_id,
        dir.path().join("shims"),
        &cfg.unix_socket,
        axon_bin.to_string_lossy().into_owned(),
    )?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (mesh, _worker) = Mesh::new(
        cfg,
        std::collections::HashMap::new(),
        store,
        channels,
        mux,
        stop_rx,
        None,
    )?;
    mesh.draft_defer_notify_secs
        .store(1, std::sync::atomic::Ordering::Relaxed);

    let tree = WorkspaceTreeService::new(mesh.store.clone());
    // Sender pane (exists as live pane so local reply- notice can queue cleanly).
    let sender = tree.create_initial_window(
        "s-1",
        Some("default"),
        "w-sender",
        "sender",
        "p-sender",
        (80, 24),
    )?;
    tree.mark_live(&axon_proto::v2::ShimHandshake {
        min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
        max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION,
        boot_id: axon_mux::boot_id(),
        pane_id: "p-sender".into(),
        instance_id: sender.instance_id.clone(),
        child_pid: 1234,
        child_start_time: 1,
        control_gen: 1,
        output_offset: 0,
    })?;

    // Target pane running fake_claude on a real PTY.
    let tty_file = dir.path().join("tty.txt");
    let out_file = dir.path().join("in.bin");
    let target = tree.create_window("s-1", "w-target", "target", "p-target")?;
    let hello = mesh
        .mux
        .spawn_pane(SpawnRequest {
            pane_id: "p-target".into(),
            instance_id: target.instance_id.clone(),
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "tty > '{}'; stty raw -echo; exec '{}' > '{}'",
                    tty_file.display(),
                    fake_claude.display(),
                    out_file.display()
                ),
            ],
            cwd: Some(dir.path().to_path_buf()),
            cols: 80,
            rows: 24,
        })
        .await?;
    tree.mark_live(&hello)?;

    let mut tty_path = String::new();
    for _ in 0..50 {
        if out_file.is_file()
            && let Ok(t) = std::fs::read_to_string(&tty_file)
            && !t.trim().is_empty()
        {
            tty_path = t.trim().to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!tty_path.is_empty(), "fixture tty not ready");

    // Show a Claude screen with an uncommitted draft.
    let write_screen = |text: &str| -> Result<()> {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().write(true).open(&tty_path)?;
        write!(f, "\x1b[2J\x1b[H{}", text.replace('\n', "\r\n"))?;
        f.flush()?;
        Ok(())
    };
    write_screen(
        "────────────────────────────────────────\n❯ user draft not sent\n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("user draft not sent")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let req = DispatchRequest {
        dispatch_id: "d-draft-55".into(),
        target: target.pane_key.clone(),
        round: Some(1),
        channel_id: Some("origin/ch-55".parse()?),
        doc_path: None,
        headline: "queued behind draft".into(),
        delivery_mode: DispatchDeliveryMode::Queue,
        stall_timeout_sec: 300,
        max_timeout_sec: None,
        idle_grace_sec: 30,
        sender_node_id: "origin".into(),
        sender_pane_key: Some(sender.pane_key.clone()),
    };
    let receipt = mesh.submit(&req).await?;
    assert_eq!(receipt.status, axon_proto::v2::DispatchStatus::Queued);

    // First deliver_pane records defer_blocked_since; threshold (1s) not elapsed yet.
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    let notice_id = format!(
        "reply-{}",
        &axon_proto::auth::sha256_hex("draft-deferred:d-draft-55")[..48]
    );
    assert!(
        DispatchService::new(mesh.store.clone())
            .receipt(&notice_id)
            .is_err()
    );

    // #67: Draft clears while agent is busy (normal Running screen) -> timer MUST reset!
    tokio::time::sleep(Duration::from_millis(600)).await;
    write_screen(
        "✶ Working on task (esc to interrupt)\n────────────────────────────────────────\n❯ \n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("Working on task")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert!(
        mesh.defer_blocked_since.lock().unwrap().is_empty(),
        "clearing draft must reset defer_blocked_since timer"
    );

    // A new draft appears -> 0.4s later (>1.0s since first draft, <1.0s since new draft!)
    // MUST NOT notify yet!
    write_screen(
        "────────────────────────────────────────\n❯ second draft text\n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("second draft text")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert!(
        DispatchService::new(mesh.store.clone())
            .receipt(&notice_id)
            .is_err(),
        "new draft must not inherit old draft's elapsed time"
    );

    // After threshold (1s) of continuous new draft, deliver_pane notifies sender WITHOUT force-delivering.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert_eq!(
        DispatchService::new(mesh.store.clone())
            .receipt("d-draft-55")?
            .status,
        axon_proto::v2::DispatchStatus::Queued
    );
    assert!(
        std::fs::read(&out_file)?.is_empty(),
        "draft-deferred dispatch must NOT force-deliver"
    );
    let notice_rec = DispatchService::new(mesh.store.clone()).receipt(&notice_id)?;
    assert_eq!(notice_rec.status, axon_proto::v2::DispatchStatus::Queued);
    let sender_items = DispatchService::new(mesh.store.clone()).pending(&sender.pane_key)?;
    let notice_item = sender_items
        .iter()
        .find_map(|i| match &i.delivery {
            Delivery::Dispatch(r) if r.dispatch_id == notice_id => Some(r),
            _ => None,
        })
        .expect("sender pane must have queued draft-deferred notice");
    assert!(
        notice_item.headline.contains("对方输入框里有没发出的内容"),
        "unexpected notice: {}",
        notice_item.headline
    );

    // #66: Switch to an unrecognized UI screen (PromptNotFound) -> notifies with distinct wording
    // after threshold without force-delivering.
    write_screen("Unrecognized upgraded TUI modal without any prompt symbol\n")?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("Unrecognized upgraded TUI modal")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert!(
        std::fs::read(&out_file)?.is_empty(),
        "PromptNotFound dispatch must NOT force-deliver"
    );
    let prompt_notice_id = format!(
        "reply-{}",
        &axon_proto::auth::sha256_hex("prompt-unrecognized:d-draft-55")[..48]
    );
    let sender_items = DispatchService::new(mesh.store.clone()).pending(&sender.pane_key)?;
    let prompt_notice = sender_items
        .iter()
        .find_map(|i| match &i.delivery {
            Delivery::Dispatch(r) if r.dispatch_id == prompt_notice_id => Some(r),
            _ => None,
        })
        .expect("sender pane must have queued unrecognized-prompt notice");
    assert!(
        prompt_notice.headline.contains("认不出对方的输入框"),
        "unexpected prompt notice: {}",
        prompt_notice.headline
    );

    // #67: Pruning against empty active panes clears all defer tracking maps.
    mesh.prune_defer_tracking_to_panes(&std::collections::HashSet::new());
    assert!(mesh.defer_blocked_since.lock().unwrap().is_empty());
    assert!(mesh.defer_notified.lock().unwrap().is_empty());

    // Clear the draft / restore idle prompt -> next deliver_pane delivers d-draft-55 normally.
    write_screen(
        "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if !mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("Unrecognized upgraded TUI modal")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert_eq!(
        DispatchService::new(mesh.store.clone())
            .receipt("d-draft-55")?
            .status,
        axon_proto::v2::DispatchStatus::Delivered
    );

    let _ = mesh
        .mux
        .kill_pane_tree("p-target", &target.instance_id, Duration::from_secs(2))
        .await;
    Ok(())
}

#[tokio::test]
async fn stale_spinner_recovers_after_quiet_and_quiet_running_notifies_once() -> Result<()> {
    use axon_dispatch::{SessionService, WorkspaceTreeService};
    use axon_mux::{Mux, SpawnRequest};
    use std::os::unix::fs::PermissionsExt;

    let expected_bin = std::env::current_exe()?
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.join("axon"));
    let axon_bin = std::env::var_os("CARGO_BIN_EXE_axon")
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_file())
        .or_else(|| expected_bin.clone().filter(|p| p.is_file()))
        .unwrap_or_else(|| {
            panic!(
                "missing axon binary at {:?}; build it first with `cargo build -p axon-cli` before running `cargo test -p axon-mesh`",
                expected_bin
            )
        });

    let dir = tempfile::tempdir()?;
    let fake_claude = dir.path().join("claude");
    std::fs::write(&fake_claude, std::fs::read("/bin/cat")?)?;
    std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755))?;

    let mut cfg: crate::NodeConfig = format!(
        "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
        dir.path().display(),
        dir.path().display(),
        dir.path().display()
    )
    .parse()?;
    cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
    cfg.db_path = crate::expand(&cfg.db_path)?;
    let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
    let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
    let mux = axon_mux::NativePtyBackend::new(
        &cfg.node_id,
        dir.path().join("shims"),
        &cfg.unix_socket,
        axon_bin.to_string_lossy().into_owned(),
    )?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (mesh, _worker) = Mesh::new(
        cfg,
        std::collections::HashMap::new(),
        store,
        channels,
        mux,
        stop_rx,
        None,
    )?;
    mesh.stale_spinner_quiet_secs
        .store(2, std::sync::atomic::Ordering::Relaxed);
    mesh.running_quiet_notify_secs
        .store(2, std::sync::atomic::Ordering::Relaxed);

    let tree = WorkspaceTreeService::new(mesh.store.clone());
    let sender = tree.create_initial_window(
        "s-1",
        Some("default"),
        "w-sender",
        "sender",
        "p-sender",
        (80, 24),
    )?;
    tree.mark_live(&axon_proto::v2::ShimHandshake {
        min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
        max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION,
        boot_id: axon_mux::boot_id(),
        pane_id: "p-sender".into(),
        instance_id: sender.instance_id.clone(),
        child_pid: 1234,
        child_start_time: 1,
        control_gen: 1,
        output_offset: 0,
    })?;

    let tty_file = dir.path().join("tty.txt");
    let out_file = dir.path().join("in.bin");
    let target = tree.create_window("s-1", "w-target", "target", "p-target")?;
    let hello = mesh
        .mux
        .spawn_pane(SpawnRequest {
            pane_id: "p-target".into(),
            instance_id: target.instance_id.clone(),
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "tty > '{}'; stty raw -echo; exec '{}' > '{}'",
                    tty_file.display(),
                    fake_claude.display(),
                    out_file.display()
                ),
            ],
            cwd: Some(dir.path().to_path_buf()),
            cols: 80,
            rows: 24,
        })
        .await?;
    tree.mark_live(&hello)?;

    let mut tty_path = String::new();
    for _ in 0..50 {
        if out_file.is_file()
            && let Ok(t) = std::fs::read_to_string(&tty_file)
            && !t.trim().is_empty()
        {
            tty_path = t.trim().to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!tty_path.is_empty(), "fixture tty not ready");

    let write_screen = |text: &str| -> Result<()> {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().write(true).open(&tty_path)?;
        write!(f, "\x1b[2J\x1b[H{}", text.replace('\n', "\r\n"))?;
        f.flush()?;
        Ok(())
    };

    // Exact incident screen from #71: orphaned braille glyph above empty input box.
    write_screen(
        "⡿ ✓ 6/• 未重启任何 axon daemon…\n────────────────────────────────────────\n> \n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("未重启任何 axon daemon")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let req = DispatchRequest {
        dispatch_id: "d-stale-71".into(),
        target: target.pane_key.clone(),
        round: Some(1),
        channel_id: Some("origin/ch-71".parse()?),
        doc_path: None,
        headline: "queued behind stale spinner".into(),
        delivery_mode: DispatchDeliveryMode::Queue,
        stall_timeout_sec: 300,
        max_timeout_sec: None,
        idle_grace_sec: 30,
        sender_node_id: "origin".into(),
        sender_pane_key: Some(sender.pane_key.clone()),
    };
    mesh.submit(&req).await?;

    // 1. Immediately after rendering, spinner is fresh -> stays Running & queued.
    let g1 = mesh.gate(&target.pane_key, &target.instance_id).await;
    assert_eq!(g1.state, GateState::Running, "g1={g1:?}");
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);

    // 2. While PTY keeps outputting bytes (simulating live spinning), even past 2.2s
    //    it must stay Running and NOT recover to Idle.
    for tick in 0..6 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        write_screen(&format!(
            "⡿ ✓ 6/• 未重启任何 axon daemon… ({tick})\n────────────────────────────────────────\n> \n────────────────────────────────────────\n"
        ))?;
        assert_eq!(
            mesh.gate(&target.pane_key, &target.instance_id).await.state,
            GateState::Running
        );
    }

    // 3. When authoritative hook/transcript says Running, even > 2.2s of complete silence
    //    must NOT downgrade to Idle.
    let pane_inst = tree.instance(&target.instance_id)?;
    mesh.sample_screen(pane_inst.clone()).await?;
    let sess = SessionService::new(mesh.store.clone())
        .by_instance(target.instance_id.as_str())?
        .expect("session created by sample_screen");
    mesh.set_authoritative_running(&target.instance_id, Some(&sess.run_id));
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert_eq!(
        mesh.gate(&target.pane_key, &target.instance_id).await.state,
        GateState::Running,
        "authoritative hook/transcript Running must veto stale-spinner downgrade"
    );
    mesh.set_authoritative_running(&target.instance_id, None);

    // 4. Strong working signal (`esc to interrupt`, e.g. long silent command) must NEVER
    //    downgrade to Idle even after silence; instead, once quiet >= running_quiet_notify_secs,
    //    it notifies sender ONCE with `WAIT: [dispatch] running_quiet` without force-delivering.
    write_screen(
        "✶ Running long command (esc to interrupt)\n────────────────────────────────────────\n❯ \n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("Running long command")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let quiet_notice_id = format!(
        "reply-{}",
        &axon_proto::auth::sha256_hex("running-quiet:d-stale-71")[..48]
    );
    // 4a. Active output while Running -> must NEVER notify.
    for tick in 0..6 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        write_screen(&format!(
            "✶ Running long command ({tick}s • esc to interrupt)\n────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"
        ))?;
        assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
        assert!(
            DispatchService::new(mesh.store.clone())
                .receipt(&quiet_notice_id)
                .is_err(),
            "active-output Running must not spam WAIT notice"
        );
    }
    // 4b. Silence while Running -> stays Running and sends ONE `running_quiet` notice.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert_eq!(
        mesh.gate(&target.pane_key, &target.instance_id).await.state,
        GateState::Running,
        "strong cancel hint must never downgrade to Idle"
    );
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    assert!(
        std::fs::read(&out_file)?.is_empty(),
        "quiet-running notice must NOT force-deliver"
    );
    let sender_items = DispatchService::new(mesh.store.clone()).pending(&sender.pane_key)?;
    let quiet_notices: Vec<_> = sender_items
        .iter()
        .filter_map(|i| match &i.delivery {
            Delivery::Dispatch(r) if r.dispatch_id == quiet_notice_id => Some(r),
            _ => None,
        })
        .collect();
    assert_eq!(quiet_notices.len(), 1, "expected exactly one WAIT notice");
    assert!(
        quiet_notices[0]
            .headline
            .contains("对方显示运行中但持续无输出"),
        "unexpected quiet notice: {}",
        quiet_notices[0].headline
    );
    // Repeated ticks must not duplicate the notice.
    assert!(!mesh.deliver_pane(&target.pane_key, &[]).await?);
    let sender_items_after = DispatchService::new(mesh.store.clone()).pending(&sender.pane_key)?;
    assert_eq!(
        sender_items_after
            .iter()
            .filter(
                |i| matches!(&i.delivery, Delivery::Dispatch(r) if r.dispatch_id == quiet_notice_id)
            )
            .count(),
        1
    );

    // 5. Draft below stale spinner -> must NOT recover to Idle.
    write_screen(
        "⡿ ✓ 6/• 未重启任何 axon daemon…\n────────────────────────────────────────\n> unfinished draft\n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("unfinished draft")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert_ne!(
        mesh.gate(&target.pane_key, &target.instance_id).await.state,
        GateState::Idle,
        "draft in input box must not downgrade to Idle"
    );

    // 6. Restore exact incident screen (frozen braille glyph + empty input box) with NO
    //    authoritative hook/transcript Running -> wait past quiet threshold -> sample_screen
    //    repairs session status to Idle and deliver_pane delivers d-stale-71 cleanly!
    write_screen(
        "⡿ ✓ 6/• 未重启任何 axon daemon…\n────────────────────────────────────────\n> \n────────────────────────────────────────\n",
    )?;
    for _ in 0..40 {
        if !mesh
            .mux
            .peek_capture("p-target", 40, true)
            .await
            .unwrap_or_default()
            .contains("unfinished draft")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Seed output tracker and wait past quiet threshold (and db_age >= 3s).
    assert_eq!(
        mesh.gate(&target.pane_key, &target.instance_id).await.state,
        GateState::Running
    );
    tokio::time::sleep(Duration::from_millis(2200)).await;
    // Wait until session updated_at age >= 3s so merge_activity transitions Running -> Idle.
    let mut sess_now = SessionService::new(mesh.store.clone())
        .by_instance(target.instance_id.as_str())?
        .unwrap();
    sess_now.session.updated_at = Utc::now() - chrono::Duration::seconds(10);
    SessionService::new(mesh.store.clone()).upsert(&sess_now)?;
    mesh.sample_screen(pane_inst).await?;
    let repaired = SessionService::new(mesh.store.clone())
        .by_instance(target.instance_id.as_str())?
        .unwrap();
    assert_eq!(
        repaired.session.status,
        axon_proto::v1::SessionStatus::Idle,
        "sample_screen must repair stale spinner session status to Idle"
    );
    assert!(
        mesh.deliver_pane(&target.pane_key, &[]).await?,
        "stale frozen braille spinner must recover to Idle and deliver queued dispatch"
    );
    assert_eq!(
        DispatchService::new(mesh.store.clone())
            .receipt("d-stale-71")?
            .status,
        axon_proto::v2::DispatchStatus::Delivered
    );

    let _ = mesh
        .mux
        .kill_pane_tree("p-target", &target.instance_id, Duration::from_secs(2))
        .await;
    Ok(())
}
