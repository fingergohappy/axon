use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    PersistService, SessionRecord, SessionService, WorkspaceTreeService, tree::PaneInstance,
};
use axon_mux::{Mux, ProcessInfo, ProcessSnapshot, boot_id, read_start_time};
use axon_proto::{
    v1::SessionStatus,
    v2::{GateState, PaneLifecycleState},
};
use axon_providers::{
    ModelStateSnapshot, NativeSession,
    usage::{self, ScreenActivity},
};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use tokio::{
    sync::broadcast,
    time::{Instant, sleep, sleep_until},
};
use tracing::warn;

use super::provider;
use crate::{
    Mesh,
    workers::gate::{self, Foreground},
};

const MIN_SCAN_INTERVAL: Duration = Duration::from_secs(1);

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
                    let _ = tokio::task::spawn_blocking(axon_providers::release_freed_heap).await;
                    cadence.wait(status, &mut wake).await;
                } => {}
            }
        }
    }

    async fn scan_once(&self) -> Result<Option<SessionStatus>> {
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

        let samples = tokio::task::spawn_blocking(move || {
            let boot = boot_id();
            let snapshot = ProcessSnapshot::capture_cached(Duration::from_millis(350)).ok();
            panes
                .into_iter()
                .map(|pane| {
                    let processes = snapshot
                        .as_ref()
                        .and_then(|ps| pane_processes(ps, &boot, &pane));
                    (pane, processes)
                })
                .collect::<Vec<_>>()
        })
        .await?;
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
        let foreground = gate::foreground(&processes);
        let busy = matches!(foreground, Foreground::Busy(_));
        let mut record = match foreground {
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
                // A freshly discovered CLI pane need not have emitted a hook.
                if record.session.cwd.is_empty() {
                    let pid = agent.pid;
                    if let Some(cwd) =
                        tokio::task::spawn_blocking(move || super::process_cwd(pid)).await?
                    {
                        record.session.cwd = cwd;
                    }
                }
                if let Some(native) = adapter
                    .resolve_native_session(
                        name,
                        agent.pid,
                        &record.session.cwd,
                        false,
                        &self.providers.env,
                    )
                    .await
                {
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
                record
            }
        };
        let (screen, output_offset) = self.mux.capture_with_offset(name, 40, true).await?;
        let (output_quiet, _) = self.record_pane_output(&pane.instance_id, output_offset);
        let adapter = self
            .providers
            .registry
            .get(record.session.provider)
            .context("unknown provider")?;
        if let Ok(model) = adapter
            .inspect_model_state(name, &screen, &record.transcript_path, &self.providers.env)
            .await
        {
            update_model(&mut record, model);
        }
        self.save_sample(pane, before, record, Some((screen, busy, output_quiet)))
            .await
    }

    pub(super) async fn save_sample(
        &self,
        pane: PaneInstance,
        before: Option<SessionRecord>,
        mut record: SessionRecord,
        screen: Option<(String, bool, Duration)>,
    ) -> Result<()> {
        self.db(move |m| {
            let sessions = SessionService::new(m.store.clone());
            // Discard a slow capture if a hook, exit or transcript batch won the race.
            if WorkspaceTreeService::new(m.store.clone())
                .instance(&pane.instance_id)?
                .lifecycle_state
                != PaneLifecycleState::Live
                || sessions
                    .by_instance(&record.instance_id)?
                    .filter(|r| r.active)
                    != before
            {
                return Ok(());
            }
            let mut done = false;
            if let Some((screen, busy, output_quiet)) = screen {
                let id = provider(record.session.provider).as_str();
                let previous = record.session.status;
                let locked = previous == SessionStatus::Waiting
                    && sessions.has_pending(&record.session.id, &record.run_id)?;
                let age = Utc::now().timestamp() - record.session.updated_at.timestamp();
                let clean = usage::strip_ansi(&screen);
                let (raw_activity, working_signal) =
                    usage::detect_screen_activity_detail(&clean, id);
                let input_box = usage::inspect_input_box(&screen, id);
                let has_prompt = usage::has_input_prompt(&clean, id);
                let stale_spinner_threshold = Duration::from_secs(
                    m.stale_spinner_quiet_secs
                        .load(std::sync::atomic::Ordering::Relaxed),
                );
                let stale_spinner = raw_activity == ScreenActivity::Working
                    && working_signal == Some(usage::WorkingSignal::SpinnerOnly)
                    && !busy
                    && input_box == usage::InputBoxState::Empty
                    && output_quiet >= stale_spinner_threshold
                    && !m.is_authoritatively_running(&pane.instance_id, &record.run_id);
                let activity = if stale_spinner {
                    GateState::Idle
                } else {
                    match raw_activity {
                        ScreenActivity::Waiting => GateState::Waiting,
                        ScreenActivity::Working => GateState::Running,
                        ScreenActivity::Idle | ScreenActivity::Interrupted if busy => {
                            GateState::Running
                        }
                        ScreenActivity::Idle | ScreenActivity::Interrupted => GateState::Idle,
                    }
                };
                let dismissed_on_screen = raw_activity == ScreenActivity::Interrupted
                    || (raw_activity == ScreenActivity::Idle && !busy && has_prompt);
                record.session.status = merge_activity(
                    previous,
                    activity,
                    locked,
                    age,
                    dismissed_on_screen,
                    raw_activity == ScreenActivity::Interrupted,
                );
                if !stale_spinner
                    && matches!(
                        raw_activity,
                        ScreenActivity::Interrupted | ScreenActivity::Idle
                    )
                    && !busy
                    && record.session.status == SessionStatus::Idle
                {
                    m.set_authoritative_running(&pane.instance_id, None);
                }
                update_usage(&mut record, &screen, id);
                let background = usage::detect_screen_background_tasks(&screen, id);
                let now = Utc::now();
                m.providers.track_tasks(&mut record, |tracker| {
                    tracker.reconcile_screen(&background, now);
                });
                let same_run = before
                    .as_ref()
                    .is_none_or(|old| old.run_id == record.run_id);
                let candidate_done = same_run
                    && previous == SessionStatus::Running
                    && record.session.status == SessionStatus::Idle
                    && !stale_spinner;
                done = super::resolve_turn_completion(
                    &mut record,
                    candidate_done,
                    super::CompletionHint::Observed,
                    now.timestamp(),
                );
            }
            if before.as_ref() != Some(&record) {
                let (rev, seq) = m.publish_session(&mut record, done, &[])?;
                if done {
                    m.enqueue(&record, crate::push::Notice::Done(rev, seq));
                }
            }
            Ok(())
        })
        .await
    }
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
    record.run_id = super::fresh_id();
    record.native_session_id = native.session_id;
    record.transcript_path = native.transcript_path;
    record.session.background_tasks.clear();
    record.deferred_done_at = None;
    record.session.preview.clear();
    if record.session.status != SessionStatus::Waiting {
        record.session.status = SessionStatus::Idle;
    }
}

fn merge_activity(
    previous: SessionStatus,
    activity: GateState,
    pending: bool,
    age_secs: i64,
    dismissed_on_screen: bool,
    interrupted: bool,
) -> SessionStatus {
    // A missing spinner is weak evidence. Give a fresh hook a few frames
    // and never retire an approval by absence of text alone. Positive evidence
    // (Esc interruption or an active idle input prompt after >= 2s) unlocks
    // stale Waiting so post-Esc drafts are never submitted and dispatches resume.
    match activity {
        GateState::Waiting => SessionStatus::Waiting,
        _ if interrupted && previous == SessionStatus::Waiting => SessionStatus::Idle,
        _ if pending && dismissed_on_screen && age_secs >= 2 => SessionStatus::Idle,
        _ if pending => SessionStatus::Waiting,
        GateState::Running => SessionStatus::Running,
        GateState::Idle if age_secs >= 3 => SessionStatus::Idle,
        _ => previous,
    }
}

fn update_model(record: &mut SessionRecord, model: ModelStateSnapshot) {
    let s = &mut record.session;
    if !model.current_model_id.is_empty() {
        s.model_id = model.current_model_id;
    }
    if !model.current_model_label.is_empty() {
        s.model_label = model.current_model_label;
    }
    if !model.current_effort.is_empty() {
        s.effort = model.current_effort;
    }
    if let Some(choice) = model
        .models
        .iter()
        .find(|m| m.id == model.current_family_id)
    {
        s.model_short.clone_from(&choice.short_label);
    }
}

fn update_usage(record: &mut SessionRecord, screen: &str, id: &str) {
    let Some(snapshot) = usage::parse_from_screen(screen, id, Default::default()) else {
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

    #[test]
    fn screen_cannot_dismiss_pending_prompts_or_recent_activity() {
        use SessionStatus::*;
        assert_eq!(
            merge_activity(Waiting, GateState::Idle, true, 30, false, false),
            Waiting
        );
        assert_eq!(
            merge_activity(Waiting, GateState::Running, true, 30, false, false),
            Waiting
        );
        assert_eq!(
            merge_activity(Waiting, GateState::Idle, true, 1, true, false),
            Waiting
        );
        assert_eq!(
            merge_activity(Waiting, GateState::Idle, true, 2, true, false),
            Idle
        );
        assert_eq!(
            merge_activity(Waiting, GateState::Idle, true, 0, true, true),
            Idle
        );
        assert_eq!(
            merge_activity(Waiting, GateState::Idle, false, 30, false, false),
            Idle
        );
        assert_eq!(
            merge_activity(Running, GateState::Idle, false, 1, false, false),
            Running
        );
        assert_eq!(
            merge_activity(Running, GateState::Waiting, false, 1, false, false),
            Waiting
        );
    }

    #[test]
    fn partial_usage_capture_preserves_last_known_quota() {
        let mut record = crate::runtime::fixture();
        update_usage(
            &mut record,
            "ctx 24% used │ 5h 25% used │ 7d 80% left",
            "claude",
        );
        update_usage(&mut record, "ctx 27% used", "claude");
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
}
