use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    PersistService, SessionRecord, SessionService, WorkspaceTreeService, tree::PaneInstance,
};
use axon_mux::{Mux, ProcessInfo, ProcessSnapshot, boot_id, read_start_time};
use axon_proto::{
    address::InstanceId,
    v1::{AgentSession, ProviderId, SessionStatus},
    v2::PaneLifecycleState,
};
use axon_providers::{ModelStateSnapshot, NativeSession, usage};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use tokio::{
    sync::broadcast,
    time::{Instant, sleep, sleep_until},
};
use tracing::warn;

use super::shown::Shown;
use crate::{
    Mesh,
    workers::gate::{self, Foreground},
};

const MIN_SCAN_INTERVAL: Duration = Duration::from_secs(1);
/// Silence after Esc that proves a turn stopped. Agents redraw a running
/// clock at least once a second.
pub(crate) const STOPPED_QUIET: Duration = Duration::from_secs(3);

#[derive(Default)]
struct ScanCadence {
    last_event: Option<Instant>,
    idle_rounds: u32,
}

impl ScanCadence {
    // None means no live panes. A live shell counts as Idle.
    fn delay(&mut self, status: Option<SessionStatus>) -> Duration {
        let Some(status) = status else {
            self.idle_rounds = 0;
            return Duration::from_secs(5);
        };
        if matches!(status, SessionStatus::Running | SessionStatus::Waiting)
            || self
                .last_event
                .is_some_and(|t| t.elapsed() < Duration::from_secs(10))
        {
            self.idle_rounds = 0;
            return MIN_SCAN_INTERVAL;
        }
        let delay = MIN_SCAN_INTERVAL * (1 << self.idle_rounds);
        self.idle_rounds = (self.idle_rounds + 1).min(2);
        delay
    }

    async fn wait(&mut self, status: Option<SessionStatus>, wake: &mut broadcast::Receiver<()>) {
        // Coalesce writes during sampling and the hot interval. Only a backoff
        // or the first pane launch needs to listen for an early wake.
        let earliest = Instant::now() + MIN_SCAN_INTERVAL;
        let delay = self.delay(status);
        let notified = tokio::select! {
            _ = sleep(delay) => !wake.is_empty(),
            _ = wake.recv(), if delay > MIN_SCAN_INTERVAL => true,
        };
        if notified {
            if status.is_some() && Instant::now() < earliest {
                sleep_until(earliest).await;
            }
            self.last_event = Some(Instant::now());
            *wake = wake.resubscribe();
        }
    }
}

fn pane_processes(
    snapshot: &ProcessSnapshot,
    boot: &str,
    pane: &PaneInstance,
) -> Option<Vec<ProcessInfo>> {
    let pid = pane.child_pid?;
    if boot.is_empty()
        || pane.boot_id.as_deref() != Some(boot)
        || read_start_time(pid)? != pane.child_start_time?
    {
        return None;
    }
    let root = snapshot.get(pid)?;
    Some(snapshot.pane_processes(pid, &root.tty))
}

/// None if it is not clear what is in front.
fn shown(rows: &[ProcessInfo]) -> Option<Shown> {
    let root = rows.first()?;
    match gate::foreground(rows) {
        Foreground::Agent(agent) | Foreground::Busy(agent) => {
            Some(Shown::Agent(agent.provider_id, agent.pid))
        }
        Foreground::Shell | Foreground::Unknown => Some(Shown::Shell {
            command: gate::in_front(rows).unwrap_or(root).comm.clone(),
            cwd: super::process_cwd(root.pid),
        }),
    }
}

impl Mesh {
    pub(super) async fn scan_screens(&self) {
        let mut wake = self.store.subscribe_owner();
        let mut stop = self.stop.clone();
        let mut cadence = ScanCadence::default();
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = async {
                    if let Err(error) = self.sync_targets(false).await {
                        warn!(%error, "cannot refresh transcript bindings");
                    }
                    let status = self.scan_once().await.unwrap_or_else(|error| {
                        warn!(%error, "cannot scan panes");
                        Some(SessionStatus::Running)
                    });
                    cadence.wait(status, &mut wake).await;
                } => {}
            }
        }
    }

    pub(crate) async fn scan_once(&self) -> Result<Option<SessionStatus>> {
        let (panes, mut sessions, persisted_keys) = self
            .db(|m| {
                let mut panes = WorkspaceTreeService::new(m.store.clone())
                    .snapshot()?
                    .pane_instances;
                panes.retain(|p| p.lifecycle_state == PaneLifecycleState::Live);
                let mut sessions = HashMap::new();
                let mut persisted_keys = HashSet::new();
                if !panes.is_empty() {
                    for record in SessionService::new(m.store.clone()).list()? {
                        sessions.insert(record.instance_id.clone(), record);
                    }
                    for row in PersistService::new(m.store.clone()).list()? {
                        if !row.pending_restore && !row.restore_failed {
                            persisted_keys.insert(row.pane_key);
                        }
                    }
                }
                Ok((panes, sessions, persisted_keys))
            })
            .await?;
        if panes.is_empty() {
            self.providers.persisted_launch_pid.lock().unwrap().clear();
            let now = std::time::Instant::now();
            self.shown.lock().unwrap().look(vec![], now);
            return Ok(None);
        }
        {
            let live_ids: HashSet<&str> = panes.iter().map(|p| p.instance_id.as_str()).collect();
            self.providers
                .persisted_launch_pid
                .lock()
                .unwrap()
                .retain(|id, _| live_ids.contains(id.as_str()));
        }
        let status = panes
            .iter()
            .filter_map(|p| sessions.get(p.instance_id.as_str()))
            .map(|r| r.session.status)
            .find(|s| *s != SessionStatus::Idle)
            .unwrap_or(SessionStatus::Idle);

        let (samples, shown) = tokio::task::spawn_blocking(move || {
            let boot = boot_id();
            let roots: Vec<_> = panes.iter().filter_map(|p| p.child_pid).collect();
            let snapshot = ProcessSnapshot::of_panes(&roots, Duration::from_millis(350)).ok();
            let sample = |pane: PaneInstance| {
                let processes = snapshot
                    .as_ref()
                    .and_then(|ps| pane_processes(ps, &boot, &pane));
                let shown = processes.as_deref().and_then(shown);
                let id = pane.instance_id.clone();
                ((pane, processes), (id, shown))
            };
            panes.into_iter().map(sample).unzip::<_, _, Vec<_>, _>()
        })
        .await?;
        if (self.shown.lock().unwrap()).look(shown, std::time::Instant::now()) {
            self.topology_wake.notify_one();
        }
        stream::iter(samples)
            .for_each_concurrent(4, |(pane, processes)| {
                let before = sessions.remove(pane.instance_id.as_str());
                let is_persisted = persisted_keys.contains(&pane.pane_key);
                async move {
                    if let Err(error) = self
                        .sample_pane(pane, before, processes, is_persisted)
                        .await
                    {
                        tracing::debug!(%error, "pane sample unavailable");
                    }
                }
            })
            .await;
        Ok(Some(status))
    }

    pub(crate) async fn sample_screen(&self, pane: PaneInstance) -> Result<()> {
        let id = pane.instance_id.clone();
        let key = pane.pane_key.clone();
        let (before, is_persisted) = self
            .db(move |m| {
                let before = SessionService::new(m.store.clone())
                    .by_instance(id.as_str())?
                    .filter(|r| r.active);
                let persisted = PersistService::new(m.store.clone())
                    .get(&key)?
                    .is_some_and(|r| !r.pending_restore && !r.restore_failed);
                Ok((before, persisted))
            })
            .await?;
        self.sample_pane(pane, before, None, is_persisted).await
    }

    /// A look at the screen that began when the session was still like this.
    #[cfg(test)]
    pub(crate) async fn sample_with(
        &self,
        pane: PaneInstance,
        before: SessionRecord,
    ) -> Result<()> {
        self.sample_pane(pane, Some(before), None, false).await
    }

    async fn sample_pane(
        &self,
        pane: PaneInstance,
        before: Option<SessionRecord>,
        processes: Option<Vec<ProcessInfo>>,
        is_persisted: bool,
    ) -> Result<()> {
        let name = pane.pane_key.pane_id();
        ensure!(
            self.mux.observe_gate(name).await?.instance_id == pane.instance_id,
            "stale sample"
        );
        let processes = match processes {
            Some(rows) => rows,
            None => self.mux.inspect_pane_processes(name).await?,
        };
        let (mut record, pid) = match gate::foreground(&processes) {
            Foreground::Unknown => return Ok(()),
            Foreground::Shell => {
                let Some(mut old) = before.clone() else {
                    return Ok(());
                };
                if Utc::now().timestamp() - old.session.updated_at.timestamp() < 3 {
                    return Ok(());
                }
                old.active = false;
                return self.save_sample(pane, before, old, None).await;
            }
            Foreground::Agent(agent) | Foreground::Busy(agent) => {
                let adapter = self
                    .providers
                    .registry
                    .get(agent.provider_id)
                    .context("unknown provider")?;
                let mut record = match &before {
                    Some(old) if old.session.provider == agent.provider_id => old.clone(),
                    _ => self.providers.new_session(&pane, agent.provider_id)?,
                };
                follow_process(&mut record, agent.pid);
                // A freshly discovered CLI pane need not have emitted a hook.
                if record.session.cwd.is_empty() {
                    let pid = agent.pid;
                    if let Some(cwd) =
                        tokio::task::spawn_blocking(move || super::process_cwd(pid)).await?
                    {
                        record.session.cwd = cwd;
                    }
                }
                let env = &self.providers.env;
                let id = &record.native_session_id;
                // The agent itself has told which one it uses.
                let native = match adapter.held_session(agent.pid, id, env).await {
                    Some(native) => Some(native),
                    None => {
                        let cwd = &record.session.cwd;
                        adapter
                            .resolve_native_session(name, agent.pid, cwd, false, env)
                            .await
                    }
                };
                if let Some(native) = native {
                    apply_native_session(&mut record, native);
                }
                if is_persisted {
                    let already_synced = self
                        .providers
                        .persisted_launch_pid
                        .lock()
                        .unwrap()
                        .get(pane.instance_id.as_str())
                        .copied()
                        == Some((agent.provider_id, agent.pid));
                    if !already_synced {
                        let agent_proc = processes.iter().find(|p| p.pid == agent.pid);
                        if let Some(spec) = self
                            .inspect_live_launch(agent.provider_id, agent.pid, agent_proc)
                            .await
                        {
                            let key = pane.pane_key.clone();
                            let inst = pane.instance_id.as_str().to_owned();
                            let prov = agent.provider_id;
                            let updated = self
                                .db(move |m| {
                                    Ok(PersistService::new(m.store.clone()).update_launch_config(
                                        &key, &inst, prov, &spec.env, &spec.args,
                                    )?)
                                })
                                .await
                                .unwrap_or(false);
                            if updated {
                                self.providers.persisted_launch_pid.lock().unwrap().insert(
                                    pane.instance_id.as_str().to_owned(),
                                    (agent.provider_id, agent.pid),
                                );
                            }
                        }
                    }
                }
                // Wait until the transcript is being followed: what is written
                // from then on arrives by itself.
                if !record.state_known
                    && !record.transcript_path.is_empty()
                    && before
                        .as_ref()
                        .is_some_and(|b| b.transcript_path == record.transcript_path)
                    && let Some(status) = self.status_from_history(&record, agent.pid).await
                {
                    // The file does not tell that a tool still waits for permission.
                    if record.session.status != SessionStatus::Waiting
                        || status != SessionStatus::Running
                    {
                        record.session.status = status;
                    }
                    record.state_known = true;
                }
                (record, agent.pid)
            }
        };
        // This look notices when it is gone.
        let id = &pane.instance_id;
        let refused = self.dialogs.lock().unwrap().refused_at(id);
        if refused.is_some() {
            Box::pin(self.gate(&pane.pane_key, id, gate::Sender::User)).await;
            if self.dialogs.lock().unwrap().refused_at(id).is_none() {
                // What was read before is old now.
                return Ok(());
            }
        }
        let (screen, output_offset) = self.mux.capture_with_offset(name, 40, true).await?;
        let (output_quiet, _) = self.record_pane_output(&pane.instance_id, output_offset);
        let adapter = self
            .providers
            .registry
            .get(record.session.provider)
            .context("unknown provider")?;
        if let Ok(model) = adapter
            .inspect_model_state(pid, &screen, &record.transcript_path, &self.providers.env)
            .await
        {
            update_model(&mut record.session, &model);
        }
        // Right after a stopped turn without a report from the agent, silence
        // means that it really stopped: a working agent keeps drawing.
        self.input_draft(&pane.instance_id).await?;
        let stopped = {
            let mut drafts = self.drafts.lock().unwrap();
            let draft = drafts.entry(pane.instance_id.clone()).or_default();
            draft.seen_drawing(output_quiet);
            // Some agents are also silent while they wait for a tool. Of those,
            // only one with an empty box is taken for a stopped one.
            let is_sure = adapter.always_draws_at_work() || draft.interrupted;
            draft.stopping.filter(|esc| {
                let since = (Utc::now() - *esc).to_std().unwrap_or_default();
                is_sure
                    && record.session.status == SessionStatus::Running
                    && output_quiet.min(since) >= STOPPED_QUIET
            })
        };
        if stopped.is_some() {
            record.session.status = SessionStatus::Idle;
        }
        // Agents say nothing of a new conversation before its first prompt.
        let has_menu = {
            let drafts = self.drafts.lock().unwrap();
            let draft = drafts.get(&pane.instance_id);
            draft.is_some_and(|d| d.tracker.has_menu())
        };
        let mut began = None;
        if record.session.status == SessionStatus::Idle && (has_menu || !record.state_known) {
            let new = adapter.new_conversation(pid, &self.providers.env).await;
            // The times of files are a few milliseconds behind.
            let late = chrono::Duration::milliseconds(10);
            began = new.map(|(id, at)| (id, chrono::DateTime::<Utc>::from(at) + late));
        }
        self.save_observed(pane, before, record, Some(screen), began, stopped)
            .await
    }

    /// Whether the user stopped the last turn. None if there is no session file.
    pub(crate) async fn ends_with_a_stop(&self, record: &SessionRecord) -> Option<bool> {
        if record.transcript_path.is_empty() {
            return None;
        }
        let target = super::transcript::target(record);
        let provider = self.providers.registry.get(target.provider_id)?;
        let page = provider
            .recent_entries(&target.transcript, &self.providers.env)
            .await
            .ok()?;
        Some(super::transcript::ends_with_a_stop(&page.entries))
    }

    /// The status of an agent that was running before anything was reported,
    /// from the end of its session file.
    async fn status_from_history(&self, record: &SessionRecord, pid: u32) -> Option<SessionStatus> {
        let target = super::transcript::target(record);
        let provider = self.providers.registry.get(target.provider_id)?;
        // A file that told nothing need not be read again until it grows.
        let instance: axon_proto::address::InstanceId = record.instance_id.parse().ok()?;
        let size = tokio::fs::metadata(&record.transcript_path)
            .await
            .map_or(0, |m| m.len());
        let seen = (record.transcript_path.clone(), size);
        if self.histories_read.lock().unwrap().get(&instance) == Some(&seen) {
            return None;
        }
        let page = provider
            .recent_entries(&target.transcript, &self.providers.env)
            .await
            .ok()?;
        let Some(status) = super::transcript::status_after(&page.entries) else {
            self.histories_read.lock().unwrap().insert(instance, seen);
            return None;
        };
        // An earlier process may have died in the middle of a turn.
        let written = tokio::fs::metadata(&page.source)
            .await
            .ok()?
            .modified()
            .ok()?;
        if axon_mux::proc::started_at(pid).is_some_and(|start| written < start) {
            return Some(SessionStatus::Idle);
        }
        Some(status)
    }

    pub(super) async fn save_sample(
        &self,
        pane: PaneInstance,
        before: Option<SessionRecord>,
        record: SessionRecord,
        screen: Option<String>,
    ) -> Result<()> {
        self.save_observed(pane, before, record, screen, None, None)
            .await
    }

    async fn save_observed(
        &self,
        pane: PaneInstance,
        before: Option<SessionRecord>,
        mut record: SessionRecord,
        screen: Option<String>,
        began: Option<(String, chrono::DateTime<Utc>)>,
        // The Esc that has ended the turn.
        stopped: Option<chrono::DateTime<Utc>>,
    ) -> Result<()> {
        // The shell that starts an agent again is in front before that, and after it if
        // that did not work. Neither ends the conversation.
        if !record.active && self.wakes_up(&pane.instance_id) {
            return Ok(());
        }
        let read = screen.map(|screen| self.usage_on(&pane.instance_id, &record, screen));
        self.db(move |m| {
            let sessions = SessionService::new(m.store.clone());
            let now = sessions
                .by_instance(&record.instance_id)?
                .filter(|r| r.active);
            // Discard a slow capture if a hook, exit or transcript batch won the race.
            if WorkspaceTreeService::new(m.store.clone())
                .instance(&pane.instance_id)?
                .lifecycle_state
                != PaneLifecycleState::Live
                || !same(now.as_ref(), before.as_ref())
                || !m.end_by_silence(&pane.instance_id, before.as_ref(), stopped)
            {
                return Ok(());
            }
            // The agent has ended, or another one runs in the same shell.
            if before.as_ref().is_some_and(|b| {
                !record.active
                    || b.session.provider != record.session.provider
                    || b.is_replaced_by(&record.process)
            }) {
                m.forget_agent(&pane.instance_id)?;
            }
            if let Some((id, at)) = &began
                && *id != record.native_session_id
                && (m.drafts.lock().unwrap().get(&pane.instance_id))
                    .is_some_and(|d| d.has_begun(*at))
            {
                let native = NativeSession {
                    session_id: id.clone(),
                    ..Default::default()
                };
                apply_native_session(&mut record, native);
            }
            let mut done = false;
            if let Some(read) = read {
                update_usage(&mut record, read.usage.clone());
                m.keep_usage(&pane.instance_id, read);
                let now = Utc::now();
                let is_due = m.providers.settle_subagents(&mut record, now);
                done = super::resolve_turn_completion(
                    &mut record,
                    is_due,
                    super::CompletionHint::Observed,
                    now.timestamp(),
                );
            }
            if before.as_ref() != Some(&record) {
                let (rev, seq) = m.publish_session(&mut record, done, &[])?;
                if done {
                    m.providers.turns.told_late(&record);
                    m.enqueue(&record, crate::push::Notice::Done(rev, seq));
                }
            }
            if let Some((id, at)) = began {
                m.conversation_began(&pane.instance_id, id, at)?;
            }
            Ok(())
        })
        .await
    }
}

impl Mesh {
    /// Most screens are the same as a second ago.
    fn usage_on(
        &self,
        instance: &InstanceId,
        record: &SessionRecord,
        screen: String,
    ) -> Arc<UsageRead> {
        let last = self.usages_read.lock().unwrap().get(instance).cloned();
        last.filter(|r| r.is_of(record, &screen))
            .unwrap_or_else(|| Arc::new(UsageRead::new(record, screen)))
    }

    /// Only once it is sure that this agent still runs in the pane.
    fn keep_usage(&self, instance: &InstanceId, read: Arc<UsageRead>) {
        let mut reads = self.usages_read.lock().unwrap();
        reads.insert(instance.clone(), read);
    }
}

/// Why a message waits changes with every key, and is no part of what was seen.
fn same(a: Option<&SessionRecord>, b: Option<&SessionRecord>) -> bool {
    let known = |r: &SessionRecord| {
        let mut r = r.clone();
        for item in &mut r.session.queue {
            (item.waits_for, item.takes_draft) = (None, false);
        }
        r
    };
    a == b || a.map(known) == b.map(known)
}

impl Mesh {
    /// Notes that the silence after this Esc has ended the turn. False if by now
    /// that is not what the silence was about. Call it with the database, which
    /// every report of a turn waits for.
    fn end_by_silence(
        &self,
        instance: &axon_proto::address::InstanceId,
        before: Option<&SessionRecord>,
        esc: Option<chrono::DateTime<Utc>>,
    ) -> bool {
        let mut drafts = self.drafts.lock().unwrap();
        let Some(draft) = drafts.get_mut(instance) else {
            return esc.is_none();
        };
        if esc.is_some() && draft.stopping != esc {
            return false;
        }
        if esc.is_some() {
            draft.stopping = None;
            draft.supposed_end = Some(Utc::now());
            self.courier.note_stop(instance, true);
        } else if before.is_none_or(|b| b.session.status == SessionStatus::Idle) {
            // Its turn is over anyway.
            draft.stopping = None;
        }
        true
    }

    /// Whether only silence had told that the turn was over, before this. The
    /// real end has come then.
    pub(super) fn take_supposed_end(
        &self,
        instance: &axon_proto::address::InstanceId,
        at: chrono::DateTime<Utc>,
    ) -> bool {
        let mut drafts = self.drafts.lock().unwrap();
        let end = drafts.get_mut(instance).map(|d| &mut d.supposed_end);
        end.and_then(|end| end.take_if(|end| at.timestamp() >= end.timestamp()))
            .is_some()
    }
}

/// Notes which process the agent is. One that was started again in the same
/// shell knows nothing of the last conversation, unless it says so itself.
/// Returns whether it was.
pub(super) fn follow_process(record: &mut SessionRecord, pid: u32) -> bool {
    let Some(start) = axon_mux::proc::read_start_time(pid) else {
        return false;
    };
    let process = format!("{pid}:{start}");
    let is_new = record.is_replaced_by(&process);
    record.process = process;
    if is_new {
        begin_run(record);
        record.hook_at = None;
        record.native_session_id.clear();
        record.transcript_path.clear();
        let s = &mut record.session;
        for field in [
            &mut s.model_id,
            &mut s.model_label,
            &mut s.model_short,
            &mut s.effort,
        ] {
            field.clear();
        }
    }
    is_new
}

fn begin_run(record: &mut SessionRecord) {
    record.run_id = super::fresh_id();
    record.state_known = false;
    record.session.background_tasks.clear();
    record.deferred_done_at = None;
    record.session.preview.clear();
    record.session.status = SessionStatus::Idle;
}

fn apply_native_session(record: &mut SessionRecord, native: NativeSession) {
    if native.session_id.is_empty() {
        if record.transcript_path.is_empty() && !native.transcript_path.is_empty() {
            record.transcript_path = native.transcript_path;
        }
        return;
    }
    if record.native_session_id.is_empty() {
        record.native_session_id = native.session_id;
        if !native.transcript_path.is_empty() {
            record.transcript_path = native.transcript_path;
        }
        return;
    }
    if record.native_session_id == native.session_id {
        if !native.transcript_path.is_empty() && record.transcript_path != native.transcript_path {
            record.transcript_path = native.transcript_path;
        }
        return;
    }
    begin_run(record);
    record.native_session_id = native.session_id;
    record.transcript_path = native.transcript_path;
}

pub(crate) fn update_model(s: &mut AgentSession, model: &ModelStateSnapshot) {
    let set = |field: &mut String, value: &String| {
        if model.is_complete || !value.is_empty() {
            field.clone_from(value);
        }
    };
    set(&mut s.model_id, &model.current_model_id);
    set(&mut s.model_label, &model.current_model_label);
    set(&mut s.effort, &model.current_effort);
    let mut families = model.models.iter();
    match families.find(|m| m.id == model.current_family_id) {
        Some(family) => s.model_short.clone_from(&family.short_label),
        None => set(&mut s.model_short, &String::new()),
    }
}

/// The quotas on a screen, for the same agent in the same conversation.
pub(crate) struct UsageRead {
    screen: String,
    process: String,
    conversation: String,
    provider: ProviderId,
    usage: Option<usage::Snapshot>,
}

impl UsageRead {
    fn new(record: &SessionRecord, screen: String) -> Self {
        let provider = record.session.provider;
        let id = super::provider(provider).as_str();
        Self {
            usage: usage::parse_from_screen(&screen, id, Default::default()),
            screen,
            process: record.process.clone(),
            conversation: record.native_session_id.clone(),
            provider,
        }
    }

    fn is_of(&self, record: &SessionRecord, screen: &str) -> bool {
        self.screen == screen
            && self.process == record.process
            && self.conversation == record.native_session_id
            && self.provider == record.session.provider
    }
}

fn update_usage(record: &mut SessionRecord, snapshot: Option<usage::Snapshot>) {
    let Some(snapshot) = snapshot else {
        return;
    };
    let s = &mut record.session;
    if let Some(pct) = snapshot.context_used_pct {
        s.ctx_pct = pct.into();
    }
    let windows = usage::format_quota_windows(Some(&snapshot));
    if !windows.is_empty() {
        s.quotas = windows;
        let (text, pct) = usage::format_quota_text(Some(&snapshot));
        s.quota_text = text;
        s.quota_pct = pct.into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_change_that_only_processes_show_makes_the_panes_be_told_again() -> Result<()> {
        use futures_util::FutureExt;
        let f = crate::agent_fixture::AgentFixture::new().await?;
        let revision = || f.mesh.shown.lock().unwrap().revision;
        let is_woken = || f.mesh.topology_wake.notified().now_or_never().is_some();
        // It may be from before this pane was opened.
        ProcessSnapshot::invalidate_cache();
        f.mesh.scan_once().await?;
        assert_eq!((revision(), is_woken()), (1, true));
        f.mesh.scan_once().await?;
        assert_eq!((revision(), is_woken()), (1, false), "nothing has changed");
        Ok(())
    }

    #[test]
    fn a_shell_is_shown_with_its_command_and_an_agent_without() {
        let pid = std::process::id();
        let row = |pid, ppid, comm: &str, stat: &str| ProcessInfo {
            pid,
            ppid,
            pgid: pid,
            stat: stat.into(),
            tty: "pts/1".into(),
            comm: comm.into(),
            args: comm.into(),
            argv: vec![comm.into()],
            holds_tty: Some(true),
            tty_raw: Some(false),
            modes: None,
        };
        let command = |rows: &[ProcessInfo]| match shown(rows) {
            Some(Shown::Shell { command, cwd }) => {
                assert!(cwd.is_some());
                command
            }
            other => panic!("{other:?}"),
        };
        let shell = row(pid, 1, "zsh", "Ss+");
        assert_eq!(command(std::slice::from_ref(&shell)), "zsh");
        let waits = row(pid, 1, "zsh", "Ss");
        let rows = [waits.clone(), row(pid + 1, pid, "nvim", "S+")];
        assert_eq!(command(&rows), "nvim");
        let agent = row(pid + 1, pid, "claude", "S+");
        let expected = Some(Shown::Agent(axon_proto::v1::ProviderId::Claude, pid + 1));
        assert_eq!(shown(&[waits.clone(), agent.clone()]), expected);
        // Its tools come and go.
        let tool = row(pid + 2, pid + 1, "cargo", "S");
        assert_eq!(shown(&[waits, agent, tool]), expected);
        assert_eq!(shown(&[]), None);
    }

    #[test]
    fn another_process_has_another_model() {
        let mut record = crate::runtime::fixture();
        let pid = std::process::id();
        follow_process(&mut record, pid);
        record.session.model_label = "Sample (High)".into();
        record.session.effort = "high".into();
        assert!(!follow_process(&mut record, pid));
        assert_eq!(record.session.effort, "high");
        record.process = format!("{pid}:1");
        assert!(follow_process(&mut record, pid));
        let session = &record.session;
        assert_eq!([&session.model_label, &session.effort], [""; 2]);
    }

    #[test]
    fn a_model_that_is_not_known_replaces_an_old_one_only_if_that_is_sure() {
        let mut session = crate::runtime::fixture().session;
        let chosen = ModelStateSnapshot {
            current_model_id: "sample-high".into(),
            current_model_label: "Sample (High)".into(),
            current_effort: "high".into(),
            is_complete: true,
            ..Default::default()
        };
        update_model(&mut session, &chosen);
        let first = session.clone();
        update_model(&mut session, &chosen);
        assert_eq!(session, first, "nothing to tell the phones");
        // Its status line was hidden.
        update_model(&mut session, &ModelStateSnapshot::default());
        assert_eq!(session, first);
        let unknown = ModelStateSnapshot {
            is_complete: true,
            ..Default::default()
        };
        update_model(&mut session, &unknown);
        let left = [&session.model_id, &session.model_label, &session.effort];
        assert_eq!(left, [""; 3]);
    }

    #[test]
    fn snapshot_requires_the_same_boot_process_and_start_time() {
        let pid = std::process::id();
        let boot = boot_id();
        let snapshot = ProcessSnapshot::capture().unwrap();
        let mut pane = PaneInstance {
            pane_key: "node:p1".parse().unwrap(),
            instance_id: "launch".parse().unwrap(),
            window_id: "w".into(),
            pane_index: 1,
            lifecycle_state: PaneLifecycleState::Live,
            operation_id: "spawn".into(),
            boot_id: Some(boot.clone()),
            child_pid: Some(pid),
            child_start_time: read_start_time(pid),
            control_gen: None,
            exit_code: None,
            exit_reason: None,
            final_offset: None,
            exited_at: None,
        };
        assert_eq!(pane_processes(&snapshot, &boot, &pane).unwrap()[0].pid, pid);
        assert!(pane_processes(&ProcessSnapshot::default(), &boot, &pane).is_none());
        assert!(pane_processes(&snapshot, "different-boot", &pane).is_none());
        pane.child_start_time = Some(0);
        assert!(pane_processes(&snapshot, &boot, &pane).is_none());
        pane.child_start_time = None;
        assert!(pane_processes(&snapshot, &boot, &pane).is_none());
    }

    #[test]
    fn scan_delay_tracks_live_activity_and_caps_idle_backoff() {
        use SessionStatus::*;
        let mut cadence = ScanCadence::default();
        for active in [Some(Running), Some(Waiting), None] {
            for seconds in [1, 2, 4, 4] {
                assert_eq!(cadence.delay(Some(Idle)), Duration::from_secs(seconds));
            }
            let delay = Duration::from_secs(if active.is_none() { 5 } else { 1 });
            assert_eq!(cadence.delay(active), delay);
            assert_eq!(cadence.delay(active), delay);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn frequent_writes_cannot_accelerate_hot_scans() {
        use SessionStatus::*;
        let (tx, mut wake) = broadcast::channel(2);
        let mut cadence = ScanCadence::default();
        for status in [Running, Waiting, Idle, Idle] {
            let start = Instant::now();
            tokio::join!(cadence.wait(Some(status), &mut wake), async {
                for _ in 0..9 {
                    sleep(Duration::from_millis(100)).await;
                    tx.send(()).unwrap();
                }
            });
            assert_eq!(start.elapsed(), Duration::from_secs(1));
            assert_eq!(cadence.last_event, Some(Instant::now()));
            assert!(wake.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_wakes_only_wait_out_the_remaining_minimum_interval() {
        let (tx, mut wake) = broadcast::channel(2);
        let idle = Some(SessionStatus::Idle);
        for idle_rounds in [1, 2] {
            for millis in [100, 1500] {
                let mut cadence = ScanCadence {
                    idle_rounds,
                    ..Default::default()
                };
                let start = Instant::now();
                tokio::join!(cadence.wait(idle, &mut wake), async {
                    sleep(Duration::from_millis(millis)).await;
                    tx.send(()).unwrap();
                });
                assert_eq!(start.elapsed(), Duration::from_millis(millis.max(1000)));
                assert_eq!(cadence.delay(idle), Duration::from_secs(1));
                assert!(wake.is_empty());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn store_wakes_idle_scan_and_keeps_it_fast_for_ten_seconds() {
        let (tx, mut wake) = broadcast::channel(2);
        let mut cadence = ScanCadence::default();
        let idle = Some(SessionStatus::Idle);
        cadence.wait(idle, &mut wake).await;
        cadence.wait(idle, &mut wake).await;
        let start = Instant::now();
        tokio::join!(cadence.wait(idle, &mut wake), async {
            sleep(Duration::from_millis(100)).await;
            tx.send(()).unwrap();
        });
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        for _ in 0..10 {
            let start = Instant::now();
            cadence.wait(idle, &mut wake).await;
            assert_eq!(start.elapsed(), Duration::from_secs(1));
        }
        for seconds in [1, 2, 4] {
            assert_eq!(cadence.delay(idle), Duration::from_secs(seconds));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_launch_wakes_empty_scan_but_sampling_writes_do_not_spin() {
        let (tx, mut wake) = broadcast::channel(2);
        let mut cadence = ScanCadence::default();
        let start = Instant::now();
        tx.send(()).unwrap();
        cadence.wait(None, &mut wake).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        for _ in 0..5 {
            tx.send(()).unwrap();
        }
        cadence.wait(Some(SessionStatus::Idle), &mut wake).await;
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        assert!(wake.is_empty());
    }

    #[tokio::test]
    async fn the_same_screen_is_read_again_only_for_another_agent_or_conversation() -> Result<()> {
        let (_dir, mesh) = crate::tests::search_fixture()?;
        let id: InstanceId = "launch".parse()?;
        let mut record = crate::runtime::fixture();
        record.session.provider = ProviderId::Claude;
        // Whether the same reading serves again. It is kept afterwards, as by a look.
        let is_kept = |record: &SessionRecord, screen: &str| {
            let last = mesh.usages_read.lock().unwrap().get(&id).cloned();
            let read = mesh.usage_on(&id, record, screen.into());
            mesh.keep_usage(&id, read.clone());
            last.is_some_and(|last| Arc::ptr_eq(&last, &read))
        };
        let shown = || {
            let reads = mesh.usages_read.lock().unwrap();
            reads[&id].usage.as_ref().and_then(|u| u.context_used_pct)
        };
        let screens = [
            ("ctx 24% used", Some(24)),
            ("ctx 25% used", Some(25)),
            ("nothing", None),
        ];
        for (screen, used) in screens {
            assert!(!is_kept(&record, screen));
            assert!(is_kept(&record, screen));
            assert_eq!(shown(), used);
        }
        let screen = "nothing";
        record.process = "7:7".into();
        assert!(!is_kept(&record, screen) && is_kept(&record, screen));
        record.native_session_id = "another".into();
        assert!(!is_kept(&record, screen) && is_kept(&record, screen));
        record.session.provider = ProviderId::Codex;
        assert!(!is_kept(&record, screen) && is_kept(&record, screen));
        // Another agent may start in the same shell.
        mesh.forget_agent(&id)?;
        assert!(!is_kept(&record, screen));
        Ok(())
    }

    #[test]
    fn partial_usage_capture_preserves_last_known_quota() {
        let mut record = crate::runtime::fixture();
        for screen in ["ctx 24% used │ 5h 25% used │ 7d 80% left", "ctx 27% used"] {
            let read = UsageRead::new(&record, screen.into());
            update_usage(&mut record, read.usage);
        }
        assert_eq!(record.session.ctx_pct, 27);
        assert_eq!(record.session.quota_pct, 75);
        assert_eq!(record.session.quotas[1].remaining_pct, 80);
    }

    #[tokio::test]
    async fn native_session_id_change_switches_run_and_same_id_move_updates_path() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let proc_root = root.join("proc");
        let pid = 4242u32;
        std::fs::create_dir_all(proc_root.join(pid.to_string())).unwrap();
        std::fs::write(
            proc_root.join(pid.to_string()).join("environ"),
            format!("HOME={}\0", root.display()),
        )
        .unwrap();
        let sessions_dir = root.join(".claude/sessions");
        let proj_a = root.join(".claude/projects/-tmp-a");
        let proj_b = root.join(".claude/projects/-tmp-b");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();

        let id1 = "11111111-1111-1111-1111-111111111111";
        let id2 = "22222222-2222-2222-2222-222222222222";
        let path1 = proj_a.join(format!("{id1}.jsonl"));
        let path1_moved = proj_b.join(format!("{id1}.jsonl"));
        let path2 = proj_b.join(format!("{id2}.jsonl"));
        std::fs::write(&path1, "").unwrap();
        std::fs::write(&path2, "").unwrap();

        let env = axon_providers::EnvMap::from([
            ("HOME".into(), root.display().to_string()),
            ("AXON_PROC_ROOT".into(), proc_root.display().to_string()),
        ]);
        let adapter = axon_providers::default_registry()
            .get(axon_proto::v1::ProviderId::Claude)
            .unwrap();
        let mut record = crate::runtime::fixture();
        record.session.status = SessionStatus::Running;
        record.session.preview = "old preview".into();
        let original_run = record.run_id.clone();

        // 1) Initial session binding from sessions/<pid>.json.
        std::fs::write(
            sessions_dir.join(format!("{pid}.json")),
            format!(r#"{{"pid":{pid},"sessionId":"{id1}","cwd":"/tmp/a"}}"#),
        )
        .unwrap();
        let first = adapter
            .resolve_native_session("p1", pid, "/tmp/a", false, &env)
            .await
            .unwrap();
        apply_native_session(&mut record, first);
        assert_eq!(record.run_id, original_run);
        assert_eq!(record.native_session_id, id1);
        assert_eq!(record.transcript_path, path1.to_string_lossy());

        // 2) Same session moved to a new project directory keeps run_id and updates transcript_path.
        std::fs::rename(&path1, &path1_moved).unwrap();
        std::fs::write(
            sessions_dir.join(format!("{pid}.json")),
            format!(r#"{{"pid":{pid},"sessionId":"{id1}","cwd":"/tmp/b"}}"#),
        )
        .unwrap();
        let moved = adapter
            .resolve_native_session("p1", pid, "/tmp/b", false, &env)
            .await
            .unwrap();
        apply_native_session(&mut record, moved);
        assert_eq!(record.run_id, original_run);
        assert_eq!(record.native_session_id, id1);
        assert_eq!(record.transcript_path, path1_moved.to_string_lossy());

        // 3) /clear updates sessions/<pid>.json to a new sessionId -> switches run_id & resets state.
        std::fs::write(
            sessions_dir.join(format!("{pid}.json")),
            format!(r#"{{"pid":{pid},"sessionId":"{id2}","cwd":"/tmp/b"}}"#),
        )
        .unwrap();
        let cleared = adapter
            .resolve_native_session("p1", pid, "/tmp/b", false, &env)
            .await
            .unwrap();
        apply_native_session(&mut record, cleared);
        assert_ne!(record.run_id, original_run);
        assert_eq!(record.native_session_id, id2);
        assert_eq!(record.transcript_path, path2.to_string_lossy());
        assert_eq!(record.session.status, SessionStatus::Idle);
        assert!(record.session.preview.is_empty());
    }

    #[tokio::test]
    async fn a_new_conversation_and_its_free_box_come_together() -> Result<()> {
        let f = crate::agent_fixture::AgentFixture::of("codex").await?;
        let id = &f.pane.instance_id;
        let sessions = SessionService::new(f.mesh.store.clone());
        let stored = || Ok::<_, anyhow::Error>(sessions.by_instance(id.as_str())?.unwrap());
        f.report(SessionStatus::Idle)?;
        let mut record = stored()?;
        record.native_session_id = "1".into();
        record.transcript_path = "/s/1.jsonl".into();
        sessions.upsert(&record)?;
        let before = stored()?;
        f.keys("/new\r").await?;
        let save = async |before: &SessionRecord| {
            let (pane, record) = (f.pane.clone(), before.clone());
            let began = Some(("2".to_owned(), Utc::now()));
            f.mesh
                .save_observed(pane, Some(before.clone()), record, None, began, None)
                .await
        };

        // The user has renamed it in the meantime.
        let mut newer = before.clone();
        newer.session.title = "new".into();
        sessions.upsert(&newer)?;
        save(&before).await?;
        assert_eq!(stored()?.native_session_id, "1");
        assert!(f.mesh.input_draft(id).await?.has_text);

        save(&stored()?).await?;
        let now = stored()?;
        assert_eq!(now.native_session_id, "2");
        assert_eq!((now.state_known, &*now.transcript_path), (false, ""));
        assert!(!f.mesh.input_draft(id).await?.has_text);
        f.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn an_outdated_sample_does_not_forget_the_new_agent() -> Result<()> {
        use serde_json::json;
        let f = crate::agent_fixture::AgentFixture::new().await?;
        let id = &f.pane.instance_id;
        let sessions = SessionService::new(f.mesh.store.clone());
        f.hook(json!({"hook_event_name": "SessionStart"}))?;
        let before = sessions.by_instance(id.as_str())?;
        let mut ended = before.clone().unwrap();
        ended.active = false;

        // The next agent reports before the sample is stored.
        f.hook(json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash"}))?;
        f.mesh
            .save_sample(f.pane.clone(), before, ended, None)
            .await?;
        assert!(f.mesh.has_reported(id));
        assert!(f.mesh.dialogs.lock().unwrap().is_open(id));

        let before = sessions.by_instance(id.as_str())?;
        let mut ended = before.clone().unwrap();
        ended.active = false;
        f.mesh
            .save_sample(f.pane.clone(), before, ended, None)
            .await?;
        assert!(!f.mesh.has_reported(id));
        assert!(!f.mesh.dialogs.lock().unwrap().is_open(id));
        f.close().await;
        Ok(())
    }
}
