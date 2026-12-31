//! Native provider state. Process samples, private hooks and transcript batches
//! revalidate the launch inside Mesh::db before merging into its current run.
mod hook;
pub(crate) mod pages;
pub(crate) mod reply;
pub(crate) mod screen;
pub(crate) mod shown;
pub(crate) mod transcript;

#[cfg(any(test, target_os = "linux"))]
pub(crate) use hook::agent_of;
pub(crate) use hook::hook;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use axon_dispatch::{
    ReadStateService, SessionRecord, SessionService, subagents, tree::PaneInstance,
};
use axon_proto::{
    address::PaneKey,
    topology::{AgentProvider, AgentState, PaneStateEvent},
    v1::{AgentSession, BackgroundTaskStatus, ProviderId, SessionStatus},
};
use axon_providers::{BackgroundTaskTracker, EnvMap, Registry, default_registry};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::Mesh;

#[cfg(target_os = "linux")]
pub(crate) fn process_cwd(pid: u32) -> Option<String> {
    std::fs::read_link(format!("/proc/{pid}/cwd"))
        .ok()?
        .into_os_string()
        .into_string()
        .ok()
}

#[cfg(target_os = "macos")]
pub(crate) fn process_cwd(pid: u32) -> Option<String> {
    let mut buf = std::mem::MaybeUninit::<libc::proc_vnodepathinfo>::zeroed();
    let len = size_of::<libc::proc_vnodepathinfo>() as i32;
    // SAFETY: the buffer matches PROC_PIDVNODEPATHINFO. Inspect the bounded
    // path only after the kernel returned a complete structure.
    let info = unsafe {
        if libc::proc_pidinfo(
            pid.try_into().ok()?,
            libc::PROC_PIDVNODEPATHINFO,
            0,
            buf.as_mut_ptr().cast(),
            len,
        ) != len
        {
            return None;
        }
        buf.assume_init()
    };
    let bytes = info
        .pvi_cdir
        .vip_path
        .into_iter()
        .flatten()
        .take_while(|b| *b != 0)
        .map(|b| b as u8)
        .collect();
    String::from_utf8(bytes).ok()
}

pub(crate) struct Providers {
    pub(crate) registry: Arc<Registry>,
    pub(crate) env: EnvMap,
    ready: tokio::sync::Notify,
    readers: pages::Readers,
    bindings: tokio::sync::Mutex<Option<transcript::Bindings>>,
    trackers: Mutex<HashMap<String, BackgroundTaskTracker>>,
    echoed_prompts: Mutex<HashMap<String, HashSet<String>>>,
    pub(crate) turns: reply::Turns,
    persisted_launch_pid: Mutex<HashMap<String, (ProviderId, u32)>>,
}

impl Default for Providers {
    fn default() -> Self {
        Self {
            registry: Arc::new(default_registry()),
            env: std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect(),
            ready: Default::default(),
            readers: Default::default(),
            bindings: Default::default(),
            trackers: Default::default(),
            echoed_prompts: Default::default(),
            turns: Default::default(),
            persisted_launch_pid: Default::default(),
        }
    }
}

pub(crate) fn provider(id: ProviderId) -> AgentProvider {
    match id {
        ProviderId::Agy => AgentProvider::Agy,
        ProviderId::Claude => AgentProvider::Claude,
        ProviderId::Codex => AgentProvider::Codex,
        ProviderId::Pi => AgentProvider::Pi,
        ProviderId::OpenCode => AgentProvider::OpenCode,
    }
}

pub(crate) fn state(status: SessionStatus, unread_done: bool) -> AgentState {
    match status {
        SessionStatus::Running => AgentState::Running,
        SessionStatus::Waiting => AgentState::Waiting,
        SessionStatus::Idle if unread_done => AgentState::Done,
        SessionStatus::Idle => AgentState::Idle,
    }
}

/// Fallback timeout (10 minutes) for Agy sessions stopped with ongoing
/// background tasks (e.g. a dev server) and no subsequent activity.
pub(crate) const AGY_BG_DONE_FALLBACK_SECS: i64 = 10 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompletionHint {
    /// Hook event carrying optional `fullyIdle` and whether termination must
    /// complete immediately (error or user cancellation).
    Hook {
        fully_idle: Option<bool>,
        immediate: bool,
    },
    /// Transcript `is_final` or screen `Running -> Idle` observation.
    Observed,
}

/// Single source of truth for deciding whether a turn completion fires `done`
/// now or is deferred while Agy still has running background tasks.
///
/// Only `ProviderId::Agy` defers completion; all other providers pass through
/// `candidate_done` unchanged and never populate `deferred_done_at`.
pub(crate) fn resolve_turn_completion(
    record: &mut SessionRecord,
    candidate_done: bool,
    hint: CompletionHint,
    now_ts: i64,
) -> bool {
    if !record.active || record.session.status != SessionStatus::Idle {
        record.deferred_done_at = None;
        return candidate_done;
    }
    if record.session.provider != ProviderId::Agy {
        record.deferred_done_at = None;
        return candidate_done;
    }

    let has_running_bg = record
        .session
        .background_tasks
        .iter()
        .any(|t| t.status == BackgroundTaskStatus::Running);

    // An end that was put off is due once the agent itself says that nothing goes
    // on, whatever tasks are known here.
    let is_due = record.deferred_done_at.is_some()
        && matches!(
            hint,
            CompletionHint::Hook {
                fully_idle: Some(true),
                ..
            } | CompletionHint::Hook {
                immediate: true,
                ..
            }
        );
    if candidate_done || is_due {
        let defer = match hint {
            CompletionHint::Hook {
                immediate: true, ..
            } => false,
            CompletionHint::Hook {
                fully_idle: Some(false),
                ..
            } => true,
            CompletionHint::Hook {
                fully_idle: Some(true),
                ..
            } => false,
            CompletionHint::Hook {
                fully_idle: None, ..
            } => false,
            CompletionHint::Observed => has_running_bg,
        };
        if defer {
            record.deferred_done_at.get_or_insert(now_ts);
            return false;
        }
        record.deferred_done_at = None;
        return true;
    }

    // How long it waits for subagents depends on what they report. See `settle_subagents`.
    if let Some(since) = record.deferred_done_at
        && !subagents::is_working(&record.session)
        && now_ts.saturating_sub(since) >= AGY_BG_DONE_FALLBACK_SECS
    {
        record.deferred_done_at = None;
        return true;
    }
    false
}

fn fresh_id() -> String {
    Uuid::new_v4().to_string()
}

impl Providers {
    pub(crate) fn new_session(&self, pane: &PaneInstance, id: ProviderId) -> Result<SessionRecord> {
        let adapter = self.registry.get(id).context("unknown provider")?;
        let key = &pane.pane_key;
        Ok(SessionRecord {
            pane_key: key.to_string(),
            instance_id: pane.instance_id.to_string(),
            native_session_id: String::new(),
            transcript_path: String::new(),
            run_id: fresh_id(),
            active: true,
            deferred_done_at: None,
            state_known: false,
            process: String::new(),
            hook_at: None,
            session: AgentSession {
                id: format!("{}:{}", key.node_id(), fresh_id()),
                machine_id: key.node_id().to_owned(),
                pane_id: key.pane_id().to_owned(),
                pane_coord: format!("{}.{}", pane.window_id, pane.pane_index),
                title: adapter.display_name().into(),
                short_title: provider(id).short().into(),
                task_title: String::new(),
                provider: id,
                cwd: String::new(),
                branch: String::new(),
                model_id: String::new(),
                model_label: String::new(),
                model_short: String::new(),
                effort: String::new(),
                ctx_pct: 0,
                quota_text: String::new(),
                quota_pct: 0,
                quotas: vec![],
                status: SessionStatus::Idle,
                attached: true,
                pinned: false,
                muted: false,
                preview: String::new(),
                unread_count: 0,
                updated_at: Utc::now(),
                queue_paused: false,
                queue: vec![],
                supports_send_now: adapter.send_now_capability(&self.env).supports_trigger,
                background_tasks: vec![],
            },
        })
    }

    /// Ends the subagents of agy that are over. Returns whether the turn, whose end was put off, has
    /// ended with the last of them: nothing else would tell that.
    fn settle_subagents(&self, record: &mut SessionRecord, now: DateTime<Utc>) -> bool {
        if record.session.provider != ProviderId::Agy || !subagents::is_working(&record.session) {
            return false;
        }
        let is_idle = record.active && record.session.status == SessionStatus::Idle;
        let has_waited = (record.deferred_done_at)
            .filter(|_| is_idle)
            .and_then(|at| DateTime::from_timestamp(at, 0));
        let mut is_due = false;
        self.track_tasks(record, |tasks| {
            is_due = tasks.settle_subagents(has_waited, now);
        });
        is_due
    }

    fn track_tasks(
        &self,
        record: &mut SessionRecord,
        apply: impl FnOnce(&mut BackgroundTaskTracker),
    ) {
        let mut trackers = self.trackers.lock().unwrap();
        let tracker = trackers.entry(record.run_id.clone()).or_insert_with(|| {
            let mut tracker = BackgroundTaskTracker::new();
            tracker.seed(&record.session.background_tasks, Utc::now());
            tracker
        });
        apply(tracker);
        record.session.background_tasks = tracker.items();
    }
}

impl Mesh {
    /// Inspects ONLY whitelisted config-dir env vars and skip-permission CLI
    /// flags from a live running agent process. Returns `None` if neither
    /// process environment nor process argv could be read.
    pub(crate) async fn inspect_live_launch(
        &self,
        provider: ProviderId,
        pid: u32,
        proc_info: Option<&axon_mux::ProcessInfo>,
    ) -> Option<axon_providers::LaunchSpec> {
        let mut keys: Vec<&'static str> = axon_providers::config_dir_env_keys(provider).to_vec();
        keys.push("HOME");
        let proc_root = self
            .providers
            .env
            .get("AXON_PROC_ROOT")
            .map(std::path::PathBuf::from);
        let raw_env = tokio::task::spawn_blocking(move || {
            axon_mux::read_process_env_keys_from_root(pid, &keys, proc_root.as_deref())
        })
        .await
        .ok()
        .flatten();
        if raw_env.is_none()
            && (proc_info.is_none() || !axon_providers::config_dir_env_keys(provider).is_empty())
        {
            return None;
        }
        let raw_env = raw_env.unwrap_or_default();
        let argv = proc_info.map(|p| p.argv.as_slice()).unwrap_or(&[]);
        let args = proc_info.map(|p| p.args.as_str()).unwrap_or("");
        let fallback_home = axon_providers::user_home(&self.providers.env);
        Some(axon_providers::extract_launch_spec(
            provider,
            argv,
            args,
            &raw_env,
            fallback_home,
        ))
    }

    /// Returns (done revision, committed session or prompt event sequence).
    pub(crate) fn publish_session(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
    ) -> Result<(u64, i64)> {
        self.publish_session_with_persist(record, done, items, true, None)
    }

    /// `referral`: of the new request in `items`, if a lead is asked about it first.
    pub(crate) fn publish_request(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
        referral: Option<&axon_dispatch::Referral>,
    ) -> Result<(u64, i64)> {
        self.publish_session_with_persist(record, done, items, true, referral)
    }

    /// Like `publish_session`, but emits `timeline.append` live events without
    /// inserting JSONL-derived items into `timeline_items`.
    pub(crate) fn publish_session_ephemeral(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
    ) -> Result<(u64, i64)> {
        self.publish_session_with_persist(record, done, items, false, None)
    }

    fn publish_session_with_persist(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
        persist_items: bool,
        referral: Option<&axon_dispatch::Referral>,
    ) -> Result<(u64, i64)> {
        let key: PaneKey = record.pane_key.parse()?;
        let read = ReadStateService::new(self.store.clone());
        let meta = read.get(&key)?;
        let unread_done = done || meta.unread_done();
        let session = &mut record.session;
        session.pinned = meta.pinned;
        if let Some(name) = meta.custom_name.as_deref() {
            axon_dispatch::apply_custom_name(session, Some(name));
        }
        session.updated_at = Utc::now();
        if done {
            session.unread_count += 1;
        }
        if !record.active {
            session.status = SessionStatus::Idle;
            session.attached = false;
        }
        let event = PaneStateEvent {
            pane_key: key,
            provider: if record.active {
                provider(session.provider)
            } else {
                AgentProvider::Shell
            },
            state: state(session.status, unread_done),
            unread_done,
            hook_msg: if record.active {
                session.preview.clone()
            } else {
                String::new()
            },
            updated_at: session.updated_at,
        };
        let sessions = SessionService::new(self.store.clone());
        let instance = record.instance_id.parse()?;
        let mut open = self.askers.of(&instance);
        let new = items.iter().find_map(|i| {
            let question = i.question.as_ref().map(|q| &q.ask_id);
            i.approval.as_ref().map(|a| &a.perm_id).or(question)
        });
        if let Some(id) = new {
            open.extend(self.dialogs.lock().unwrap().beside(&instance, id));
        }
        let request = axon_dispatch::Request {
            open: &open,
            referral,
        };
        let seq =
            sessions.ingest_with_options(record, &event, done, items, persist_items, request)?;
        self.note_status(record)?;
        self.notify.notify_one();
        Ok((meta.done_rev + u64::from(done), seq))
    }
}

#[cfg(test)]
impl Mesh {
    pub(crate) fn ingest_for_test(
        &self,
        record: &SessionRecord,
        entry: axon_providers::ChatEntry,
    ) -> Result<()> {
        self.ingest_entries(axon_providers::watcher::TranscriptUpdate::without_ack(
            transcript::target(record),
            vec![entry],
            String::new(),
        ))
    }
}

#[cfg(test)]
pub(crate) fn hook_from_agent(
    mesh: &Mesh,
    pane: &axon_dispatch::tree::PaneInstance,
    payload: serde_json::Value,
) -> Result<bool> {
    hook_from(mesh, pane, "claude", payload)
}

/// The agent asks for something, and `lead` is to be asked about it. The ID of that.
#[cfg(test)]
pub(crate) fn ask_lead(
    mesh: &Mesh,
    pane: &axon_dispatch::tree::PaneInstance,
    lead: &PaneKey,
    payload: serde_json::Value,
) -> Result<Option<String>> {
    let req = serde_json::from_value(serde_json::json!({
        "provider": "claude", "paneId": pane.pane_key.pane_id(),
        "instanceId": pane.instance_id, "payload": payload,
    }))?;
    let approvals = axon_proto::config::Approvals {
        ask: vec![lead.clone()],
        ..Default::default()
    };
    let taken = mesh.ingest_hook(req, None, None, Some(approvals))?;
    Ok(taken.referral.map(|(id, ..)| id))
}

#[cfg(test)]
pub(crate) fn hook_from(
    mesh: &Mesh,
    pane: &axon_dispatch::tree::PaneInstance,
    provider: &str,
    payload: serde_json::Value,
) -> Result<bool> {
    let req = serde_json::from_value(serde_json::json!({
        "provider": provider,
        "paneId": pane.pane_key.pane_id(),
        "instanceId": pane.instance_id.as_str(),
        "payload": payload,
    }))?;
    Ok(mesh.ingest_hook(req, None, None, None)?.accepted)
}

#[cfg(test)]
pub(crate) fn fixture() -> SessionRecord {
    let providers = Providers {
        registry: Arc::new(default_registry()),
        env: EnvMap::new(),
        bindings: Default::default(),
        trackers: Default::default(),
        echoed_prompts: Default::default(),
        turns: Default::default(),
        persisted_launch_pid: Default::default(),
        ready: Default::default(),
        readers: Default::default(),
    };
    providers
        .new_session(
            &PaneInstance {
                pane_key: "node:p1".parse().unwrap(),
                instance_id: "launch".parse().unwrap(),
                window_id: "w".into(),
                pane_index: 1,
                lifecycle_state: axon_proto::v2::PaneLifecycleState::Live,
                operation_id: "spawn".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )
        .unwrap()
}

#[cfg(test)]
mod agy_background_done_tests {
    use super::*;
    use axon_dispatch::{ChannelService, Store, WorkspaceTreeService};
    use axon_mux::NativePtyBackend;
    use axon_proto::{
        config::NodeConfig,
        v1::{BackgroundTaskItem, BackgroundTaskKind, BackgroundTaskStatus},
    };
    use axon_providers::{BackgroundTaskEvent, ChatEntry, watcher::TranscriptUpdate};
    use serde_json::json;

    fn mesh_at(
        db_path: &std::path::Path,
        dir: &std::path::Path,
    ) -> Result<(Mesh, crate::push::Worker, PaneInstance)> {
        let cfg = NodeConfig {
            node_id: "node".into(),
            db_path: db_path.display().to_string(),
            unix_socket: dir.join("axon.sock").display().to_string(),
            bark_url: "http://127.0.0.1:1".into(),
            ..Default::default()
        };
        let store = Store::open(&cfg.db_path, "node")?;
        let channels = ChannelService::new_unrestricted(store.clone())?;
        let mux = NativePtyBackend::new(
            "node",
            dir.join("shims"),
            dir.join("axon.sock"),
            std::env::current_exe()?,
        )?;
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        // Without it the daemon stops.
        std::mem::forget(stop_tx);
        let (mesh, worker) = Mesh::new(
            cfg,
            Default::default(),
            store.clone(),
            channels,
            mux,
            stop_rx,
            None,
        )?;
        let tree = WorkspaceTreeService::new(store);
        let pane = match tree.snapshot()?.pane_instances.into_iter().next() {
            Some(existing) => existing,
            None => {
                tree.create_session("s1", "main")?;
                let created = tree.create_window("s1", "w1", "W1", "p1")?;
                tree.mark_live(&axon_proto::v2::ShimHandshake {
                    min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
                    max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION,
                    boot_id: "boot-1".into(),
                    pane_id: created.pane_key.pane_id().into(),
                    instance_id: created.instance_id.clone(),
                    child_pid: 42,
                    child_start_time: 100,
                    output_offset: 0,
                    control_gen: 1,
                })?
            }
        };
        Ok((mesh, worker.expect("push worker enabled"), pane))
    }

    fn running_bg_task() -> BackgroundTaskItem {
        BackgroundTaskItem {
            id: "task-1".into(),
            kind: BackgroundTaskKind::Shell,
            title: "cargo test".into(),
            subtitle: None,
            status: BackgroundTaskStatus::Running,
            started_at: None,
            finished_at: None,
            log_path: None,
            detail: None,
        }
    }

    /// Since the store was opened: events do not outlive it.
    fn count_pane_done_events(store: &Store, pane_key: &str) -> usize {
        let first = store.events_after(0, 1).unwrap().min_retained_seq;
        store
            .events_since(
                store.owner(),
                store.cursor().unwrap().log_epoch,
                first.max(1) - 1,
                500,
            )
            .unwrap()
            .events
            .into_iter()
            .filter(|e| e.event_type == "pane.done" && e.payload["paneKey"] == pane_key)
            .count()
    }

    #[test]
    fn hook_path_defers_agy_stop_when_fully_idle_false_and_preserves_error_cancel_and_legacy()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, mut push_worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.session.status = SessionStatus::Running;
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let send_hook = |payload: serde_json::Value| -> Result<bool> {
            let req: hook::Hook = serde_json::from_value(json!({
                "provider": "agy",
                "paneId": pane.pane_key.pane_id(),
                "instanceId": pane.instance_id.as_str(),
                "payload": payload,
            }))?;
            Ok(mesh.ingest_hook(req, None, None, None)?.accepted)
        };

        // 1. Stop(fullyIdle: false) -> Idle, NOT done, no pane.done, no push, deferred_done_at set.
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": false
        }))?);
        let after_bg = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        assert_eq!(after_bg.session.status, SessionStatus::Idle);
        assert!(after_bg.deferred_done_at.is_some());
        assert_eq!(
            ReadStateService::new(mesh.store.clone())
                .get(&pane.pane_key)?
                .done_rev,
            0
        );
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            0
        );
        assert_eq!(push_worker.drain_done_pushes(), 0);

        // 2. Stop(fullyIdle: true) -> completes once.
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": true
        }))?);
        let after_full = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        assert_eq!(after_full.deferred_done_at, None);
        assert_eq!(
            ReadStateService::new(mesh.store.clone())
                .get(&pane.pane_key)?
                .done_rev,
            1
        );
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            1
        );
        assert_eq!(push_worker.drain_done_pushes(), 1);

        // 3. Stop without `fullyIdle` -> legacy behavior (completes immediately).
        assert!(send_hook(json!({"hookEventName": "PreInvocation"}))?);
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL"
        }))?);
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            2
        );

        // 4. USER_CANCELED and ERROR with fullyIdle: false -> immediate completion.
        assert!(send_hook(json!({"hookEventName": "PreInvocation"}))?);
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "USER_CANCELED",
            "fullyIdle": false
        }))?);
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            3
        );
        assert!(send_hook(json!({"hookEventName": "PreInvocation"}))?);
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "ERROR",
            "error": "boom",
            "fullyIdle": false
        }))?);
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            4
        );
        Ok(())
    }

    #[test]
    fn transcript_path_defers_agy_is_final_while_background_task_running() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, mut push_worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.session.status = SessionStatus::Running;
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let update = TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![
                ChatEntry {
                    role: "bg_event".into(),
                    text: "Tool is running as a background task".into(),
                    background_events: vec![BackgroundTaskEvent {
                        action: "start".into(),
                        id: "task-1".into(),
                        kind: Some(BackgroundTaskKind::Shell),
                        title: "sleep 10".into(),
                        status: Some(BackgroundTaskStatus::Running),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                ChatEntry {
                    role: "assistant".into(),
                    text: "Running in background...".into(),
                    is_final: Some(true),
                    ..Default::default()
                },
            ],
            String::new(),
        );
        mesh.ingest_entries(update)?;

        let after = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        assert_eq!(after.session.status, SessionStatus::Idle);
        assert!(after.deferred_done_at.is_some());
        assert_eq!(
            ReadStateService::new(mesh.store.clone())
                .get(&pane.pane_key)?
                .done_rev,
            0
        );
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            0
        );
        assert_eq!(push_worker.drain_done_pushes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn screen_contents_never_change_the_status() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, _worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let sessions = SessionService::new(mesh.store.clone());
        let mut record = mesh.providers.new_session(&pane, ProviderId::Claude)?;
        for status in [
            SessionStatus::Running,
            SessionStatus::Waiting,
            SessionStatus::Idle,
        ] {
            record.session.status = status;
            record.session.updated_at = Utc::now() - chrono::Duration::seconds(60);
            sessions.upsert(&record)?;
            for screen in [
                "────\n❯ \n────\n",
                "✻ Thinking… (esc to interrupt)\n",
                "Do you want to proceed?\n❯ 1. Yes\n",
                "Interrupted by user\n",
            ] {
                let now = sessions.by_instance(pane.instance_id.as_str())?.unwrap();
                mesh.save_sample(pane.clone(), Some(now.clone()), now, Some(screen.into()))
                    .await?;
                let after = sessions.by_instance(pane.instance_id.as_str())?.unwrap();
                assert_eq!(after.session.status, status, "{screen}");
            }
        }
        Ok(())
    }

    #[test]
    fn interrupted_turn_becomes_idle_and_closes_the_open_approval() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, _worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let record = mesh.providers.new_session(&pane, ProviderId::Claude)?;
        let sessions = SessionService::new(mesh.store.clone());
        sessions.upsert(&record)?;
        let req: hook::Hook = serde_json::from_value(json!({
            "provider": "claude",
            "paneId": pane.pane_key.pane_id(),
            "instanceId": pane.instance_id.as_str(),
            "payload": {
                "hook_event_name": "PermissionRequest",
                "tool_name": "Bash",
                "tool_input": {"command": "ls"},
            },
        }))?;
        assert!(mesh.ingest_hook(req, None, None, None)?.accepted);
        let status = || -> Result<_> {
            let r = sessions.by_instance(pane.instance_id.as_str())?.unwrap();
            let open = sessions.has_pending(&r.session.id, &r.run_id)?;
            Ok((r.session.status, open))
        };
        assert_eq!(status()?, (SessionStatus::Waiting, true));

        mesh.ingest_entries(TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![ChatEntry {
                role: axon_providers::INTERRUPT.into(),
                ..Default::default()
            }],
            String::new(),
        ))?;
        assert_eq!(status()?, (SessionStatus::Idle, false));
        Ok(())
    }

    #[tokio::test]
    async fn full_agy_background_lifecycle_emits_exactly_one_done_and_one_push() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, mut push_worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.session.status = SessionStatus::Running;
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let send_hook = |payload: serde_json::Value| -> Result<bool> {
            let req: hook::Hook = serde_json::from_value(json!({
                "provider": "agy",
                "paneId": pane.pane_key.pane_id(),
                "instanceId": pane.instance_id.as_str(),
                "payload": payload,
            }))?;
            Ok(mesh.ingest_hook(req, None, None, None)?.accepted)
        };

        // 1. Background task starts in transcript + Agy emits Stop(fullyIdle: false).
        mesh.ingest_entries(TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![ChatEntry {
                role: "bg_event".into(),
                text: "Tool is running as a background task".into(),
                background_events: vec![BackgroundTaskEvent {
                    action: "start".into(),
                    id: "task-1".into(),
                    kind: Some(BackgroundTaskKind::Shell),
                    title: "cargo test".into(),
                    status: Some(BackgroundTaskStatus::Running),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            String::new(),
        ))?;
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": false
        }))?);

        // 2. Trailing assistant(is_final=true) and screen idle scan must NOT emit done.
        mesh.ingest_entries(TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![ChatEntry {
                role: "assistant".into(),
                text: "Waiting for background command...".into(),
                is_final: Some(true),
                ..Default::default()
            }],
            String::new(),
        ))?;
        let current = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        mesh.save_sample(
            pane.clone(),
            Some(current.clone()),
            current,
            Some("────────────────────\n❯ \n────────────────────\n".into()),
        )
        .await?;
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            0
        );
        assert_eq!(push_worker.drain_done_pushes(), 0);

        // 3. Background task finishes, Agy resumes (PostToolUse), then emits Stop(fullyIdle: true).
        mesh.ingest_entries(TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![ChatEntry {
                role: "bg_event".into(),
                text: "Task finished".into(),
                background_events: vec![BackgroundTaskEvent {
                    action: "finish".into(),
                    id: "task-1".into(),
                    kind: Some(BackgroundTaskKind::Shell),
                    status: Some(BackgroundTaskStatus::Done),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            String::new(),
        ))?;
        assert!(send_hook(json!({
            "hookEventName": "PostToolUse",
            "toolCall": {"name": "read_file"}
        }))?);
        assert!(send_hook(json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": true
        }))?);

        assert_eq!(
            ReadStateService::new(mesh.store.clone())
                .get(&pane.pane_key)?
                .done_rev,
            1
        );
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            1
        );
        assert_eq!(push_worker.drain_done_pushes(), 1);
        Ok(())
    }

    /// A log in which one command ends at once, and the next one goes on in the
    /// background and is cancelled.
    fn log_with_a_cancelled_task(dir: &std::path::Path) -> Result<String> {
        let call = |step: i64, summary: &str, line: &str| {
            json!({"step_index":step,"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE",
                "tool_calls":[{"name":"run_command",
                    "args":{"toolSummary":summary,"CommandLine":line}}]})
        };
        let result = |step: i64, text: &str| {
            json!({"step_index":step,"type":"GENERIC","source":"MODEL","status":"DONE",
                "created_at":"2026-01-01T00:00:00Z","content":text})
        };
        let rows = [
            call(1, "Look at files", "ls"),
            result(2, "Command exited with code 0"),
            call(3, "Fetch the package", "curl"),
            result(
                4,
                "Tool is running as a background task with task id: c/task-4\nTask Description: curl",
            ),
            result(5, "Task \"c/task-4\" cancelled."),
        ];
        let path = dir.join("transcript.jsonl");
        std::fs::write(&path, rows.map(|r| format!("{r}\n")).concat())?;
        Ok(path.display().to_string())
    }

    /// What versions before this one have stored: a task that never ends, with
    /// the name of another command.
    #[tokio::test]
    async fn a_task_that_was_stored_as_running_is_corrected_after_a_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, _worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let sessions = SessionService::new(mesh.store.clone());
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.transcript_path = log_with_a_cancelled_task(dir.path())?;
        let row = |step: i64, content: &str| {
            json!({"step_index":step,"type":"GENERIC","source":"MODEL","status":"DONE",
                "created_at":"2026-01-01T00:00:00Z","content":content})
        };
        let rows = [
            json!({"step_index":6,"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE",
                "tool_calls":[{"name":"manage_task","args":{"Action":"list"}}]}),
            row(7, "No background tasks are currently running."),
            row(
                9,
                "Tool is running as a background task with task id: c/task-9\nTask Description: make",
            ),
        ];
        let log = std::fs::read_to_string(&record.transcript_path)?;
        let more = rows.map(|r| format!("{r}\n")).concat();
        std::fs::write(&record.transcript_path, log + &more)?;
        record.session.background_tasks = vec![
            BackgroundTaskItem {
                id: "c/task-4".into(),
                title: "Look at files".into(),
                subtitle: Some("ls".into()),
                ..running_bg_task()
            },
            // The log says nothing of it.
            running_bg_task(),
            // The log does not tell its end.
            BackgroundTaskItem {
                id: "c/task-9".into(),
                status: BackgroundTaskStatus::Done,
                ..running_bg_task()
            },
        ];
        sessions.upsert(&record)?;

        let (_guard, cancel) = tokio::sync::oneshot::channel();
        let _daemon = mesh.follow_transcripts(cancel);
        let tasks = changed_tasks(&mesh, &record).await?;
        assert_eq!(tasks.len(), 3);
        assert_eq!(tasks[0], running_bg_task());
        let task = |id: &str| tasks.iter().find(|t| t.id == id).unwrap();
        assert_eq!(task("c/task-9"), &record.session.background_tasks[2]);
        let corrected = task("c/task-4");
        assert_eq!(corrected.status, BackgroundTaskStatus::Done);
        assert_eq!(corrected.title, "Fetch the package");
        assert_eq!(corrected.subtitle.as_deref(), Some("curl"));
        Ok(())
    }

    /// The tasks of this session once they are others than these.
    async fn changed_tasks(mesh: &Mesh, old: &SessionRecord) -> Result<Vec<BackgroundTaskItem>> {
        let sessions = SessionService::new(mesh.store.clone());
        let end = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let now = sessions.by_instance(&old.instance_id)?.unwrap();
            if now.session.background_tasks != old.session.background_tasks {
                return Ok(now.session.background_tasks);
            }
            anyhow::ensure!(tokio::time::Instant::now() < end, "nothing has changed");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// The transcripts are followed while an old log is read, and the daemon can stop.
    #[tokio::test]
    async fn nothing_waits_for_the_correction_of_tasks() -> Result<()> {
        use std::io::Write;
        let dir = tempfile::tempdir()?;
        let (mesh, _worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        let log = dir.path().join("transcript.jsonl");
        // Makes the older way read the full log as well.
        let cut = json!({"step_index":0,"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE",
            "content":"Hello","truncated_fields":["content"]});
        std::fs::write(&log, format!("{cut}\n"))?;
        // Takes no space, but a long time to read.
        std::fs::File::create(dir.path().join("transcript_full.jsonl"))?.set_len(1 << 38)?;
        record.transcript_path = log.display().to_string();
        record.session.background_tasks = vec![running_bg_task()];
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let (guard, cancel) = tokio::sync::oneshot::channel();
        let daemon = mesh.follow_transcripts(cancel);
        let writes = async {
            for step in 1.. {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                let row = json!({"step_index":step,"type":"GENERIC","source":"MODEL",
                    "status":"DONE","content":"Task \"task-1\" cancelled."});
                writeln!(
                    std::fs::OpenOptions::new().append(true).open(&log)?,
                    "{row}"
                )?;
            }
            anyhow::Ok(())
        };
        let tasks = tokio::select! {
            tasks = changed_tasks(&mesh, &record) => tasks?,
            failed = writes => return failed,
        };
        assert_eq!(tasks[0].status, BackgroundTaskStatus::Done);
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), daemon).await???;
        Ok(())
    }

    #[tokio::test]
    async fn a_cancelled_task_does_not_put_off_the_end_of_the_turn() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, _worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.session.status = SessionStatus::Running;
        // The user has not looked at an earlier turn.
        record.session.unread_count = 1;
        record.transcript_path = log_with_a_cancelled_task(dir.path())?;
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let target = transcript::target(&record);
        let agy = mesh.providers.registry.get(ProviderId::Agy).unwrap();
        let start = axon_providers::StreamCursor {
            file: record.transcript_path.clone(),
            ..Default::default()
        };
        let mut entries = agy
            .poll_transcript(&target.transcript, Some(&start), &mesh.providers.env)
            .await?
            .entries;
        entries.push(ChatEntry {
            role: "assistant".into(),
            text: "Stopped it.".into(),
            is_final: Some(true),
            ..Default::default()
        });
        mesh.ingest_entries(TranscriptUpdate::without_ack(
            target,
            entries,
            String::new(),
        ))?;
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            1
        );
        let after = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        assert_eq!(after.deferred_done_at, None);
        Ok(())
    }

    /// Whatever else keeps a task here for running that has ended.
    #[test]
    fn a_put_off_end_is_told_when_agy_says_that_it_is_idle() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mesh, mut push_worker, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
        let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
        record.session.status = SessionStatus::Running;
        record.session.unread_count = 1;
        record.session.background_tasks = vec![running_bg_task()];
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        let dones = || count_pane_done_events(&mesh.store, &pane.pane_key.to_string());
        mesh.ingest_entries(TranscriptUpdate::without_ack(
            transcript::target(&record),
            vec![ChatEntry {
                role: "assistant".into(),
                text: "All done.".into(),
                is_final: Some(true),
                ..Default::default()
            }],
            String::new(),
        ))?;
        assert_eq!(dones(), 0);
        assert_eq!(push_worker.drain_done_pushes(), 0);
        let hook: hook::Hook = serde_json::from_value(json!({
            "provider": "agy",
            "paneId": pane.pane_key.pane_id(),
            "instanceId": pane.instance_id.as_str(),
            "payload": {"hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                "fullyIdle": true},
        }))?;
        assert!(mesh.ingest_hook(hook, None, None, None)?.accepted);
        assert_eq!(dones(), 1);
        assert_eq!(push_worker.drain_done_pushes(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn agy_ten_minute_fallback_fires_once_and_survives_daemon_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db_path = dir.path().join("axon.db");
        let now = Utc::now().timestamp();
        let pane = {
            let (mesh, _push_worker, pane) = mesh_at(&db_path, dir.path())?;
            let mut record = mesh.providers.new_session(&pane, ProviderId::Agy)?;
            record.session.status = SessionStatus::Idle;
            record.session.background_tasks = vec![running_bg_task()];
            // Far from the end, for a busy machine takes its time.
            record.deferred_done_at = Some(now - AGY_BG_DONE_FALLBACK_SECS / 2);
            SessionService::new(mesh.store.clone()).upsert(&record)?;
            pane
        };

        // Simulate daemon restart #1: 300s elapsed (< 600s) -> must NOT fire yet.
        let idle_screen = "────────────────────\n❯ \n────────────────────\n";
        {
            let (mesh, mut push_worker, pane2) = mesh_at(&db_path, dir.path())?;
            assert_eq!(pane2.instance_id, pane.instance_id);
            let loaded = SessionService::new(mesh.store.clone())
                .by_instance(pane.instance_id.as_str())?
                .unwrap();
            assert!(loaded.deferred_done_at.is_some());
            mesh.save_sample(
                pane.clone(),
                Some(loaded.clone()),
                loaded,
                Some(idle_screen.into()),
            )
            .await?;
            assert_eq!(
                count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
                0
            );
            assert_eq!(push_worker.drain_done_pushes(), 0);
            // Advance deferred_done_at past the 10-minute threshold and drop Mesh (restart #2).
            let mut aged = SessionService::new(mesh.store.clone())
                .by_instance(pane.instance_id.as_str())?
                .unwrap();
            aged.deferred_done_at = Some(now - AGY_BG_DONE_FALLBACK_SECS - 1);
            SessionService::new(mesh.store.clone()).upsert(&aged)?;
        }

        // Simulate daemon restart #2: >= 600s elapsed -> fires ONCE and clears deferred_done_at.
        let (mesh, mut push_worker, _) = mesh_at(&db_path, dir.path())?;
        let loaded = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        mesh.save_sample(
            pane.clone(),
            Some(loaded.clone()),
            loaded,
            Some(idle_screen.into()),
        )
        .await?;
        let after = SessionService::new(mesh.store.clone())
            .by_instance(pane.instance_id.as_str())?
            .unwrap();
        assert_eq!(after.deferred_done_at, None);
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            1
        );
        assert_eq!(push_worker.drain_done_pushes(), 1);

        // Next scan must NOT fire a second time.
        mesh.save_sample(
            pane.clone(),
            Some(after.clone()),
            after,
            Some(idle_screen.into()),
        )
        .await?;
        assert_eq!(
            count_pane_done_events(&mesh.store, &pane.pane_key.to_string()),
            1
        );
        Ok(())
    }

    #[test]
    fn non_agy_providers_complete_immediately_even_with_running_background_tasks() {
        for provider in [
            ProviderId::Claude,
            ProviderId::Codex,
            ProviderId::Pi,
            ProviderId::OpenCode,
        ] {
            let mut record = fixture();
            record.session.provider = provider;
            record.session.status = SessionStatus::Idle;
            record.session.background_tasks = vec![running_bg_task()];

            assert!(
                resolve_turn_completion(
                    &mut record,
                    true,
                    CompletionHint::Observed,
                    Utc::now().timestamp()
                ),
                "{provider:?} must not defer Observed completion"
            );
            assert_eq!(record.deferred_done_at, None);

            assert!(
                resolve_turn_completion(
                    &mut record,
                    true,
                    CompletionHint::Hook {
                        fully_idle: Some(false),
                        immediate: false,
                    },
                    Utc::now().timestamp()
                ),
                "{provider:?} must not defer Hook completion"
            );
            assert_eq!(record.deferred_done_at, None);
        }
    }

    /// Agy with a prompt, and what its hooks and its log report. The fields are those of 1.6.6.
    struct Agy {
        mesh: Mesh,
        push: crate::push::Worker,
        pane: PaneInstance,
        _dir: tempfile::TempDir,
    }

    impl Agy {
        fn new() -> Result<Self> {
            let dir = tempfile::tempdir()?;
            let (mesh, push, pane) = mesh_at(&dir.path().join("axon.db"), dir.path())?;
            let agy = Self {
                mesh,
                push,
                pane,
                _dir: dir,
            };
            agy.hook("main", "SessionStart", json!({}))?;
            agy.hook("main", "PreInvocation", json!({"initialNumSteps": 1}))?;
            Ok(agy)
        }

        fn hook(&self, id: &str, event: &str, more: serde_json::Value) -> Result<()> {
            self.hook_of("main", id, event, more)
        }

        fn hook_of(
            &self,
            root: &str,
            id: &str,
            event: &str,
            more: serde_json::Value,
        ) -> Result<()> {
            let mut raw = json!({"hookEventName": event, "conversationId": id,
                "rootConversationId": root, "cwd": "/w",
                "transcriptPath": format!("/brain/{id}/.system_generated/logs/transcript_full.jsonl")});
            let more = more.as_object().expect("an object").clone();
            raw.as_object_mut().expect("an object").extend(more);
            // An error is what a hook of another conversation got.
            let _ = hook_from(&self.mesh, &self.pane, "agy", raw);
            Ok(())
        }

        fn stop(&self, id: &str, fully_idle: bool) -> Result<()> {
            let more = json!({"terminationReason": "NO_TOOL_CALL", "error": "",
                "fullyIdle": fully_idle});
            self.hook(id, "Stop", more)
        }

        fn log(&self, action: &str, id: &str) -> Result<()> {
            let entry = ChatEntry {
                role: "bg_event".into(),
                background_events: vec![BackgroundTaskEvent {
                    action: action.into(),
                    id: id.into(),
                    kind: Some(BackgroundTaskKind::Subagent),
                    title: id.into(),
                    only_known: action == "finish",
                    is_guess: action == "finish",
                    ..Default::default()
                }],
                ..Default::default()
            };
            self.mesh.ingest_for_test(&self.record()?, entry)
        }

        fn says(&self, step: i64, text: &str) -> Result<()> {
            let entry = ChatEntry {
                source_id: format!("s{step}:0"),
                role: "assistant".into(),
                text: text.into(),
                is_final: Some(true),
                ..Default::default()
            };
            self.mesh.ingest_for_test(&self.record()?, entry)
        }

        /// What clients see.
        fn status(&self) -> Result<SessionStatus> {
            let sessions = SessionService::new(self.mesh.store.clone());
            Ok(sessions.as_told(self.record()?.session)?.status)
        }

        fn record(&self) -> Result<SessionRecord> {
            let sessions = SessionService::new(self.mesh.store.clone());
            Ok(sessions
                .by_instance(self.pane.instance_id.as_str())?
                .unwrap())
        }

        async fn look(&self) -> Result<()> {
            let now = self.record()?;
            self.mesh
                .save_sample(
                    self.pane.clone(),
                    Some(now.clone()),
                    now,
                    Some("> \n".into()),
                )
                .await
        }

        /// The status after a look at the screen, and how often the user was told of an end.
        async fn state(&mut self) -> Result<(SessionStatus, usize)> {
            self.look().await?;
            let done = count_pane_done_events(&self.mesh.store, &self.pane.pane_key.to_string());
            assert_eq!(
                self.push.drain_done_pushes(),
                usize::from(done > 0 && self.is_new(done))
            );
            Ok((self.status()?, done))
        }

        /// Each end is pushed once: when it is seen first.
        fn is_new(&self, done: usize) -> bool {
            let seen = self._dir.path().join(format!("done-{done}"));
            !seen.exists() && std::fs::write(seen, "").is_ok()
        }

        /// All that clients were told of its status, in order.
        fn told(&self) -> Result<Vec<String>> {
            let store = &self.mesh.store;
            let first = store.events_after(0, 1)?.min_retained_seq;
            let epoch = store.cursor()?.log_epoch;
            let events = store.events_since(store.owner(), epoch, first.max(1) - 1, 500)?;
            let mut told: Vec<_> = (events.events.into_iter())
                .filter(|e| e.event_type == "pane.state")
                .map(|e| e.payload["state"].as_str().unwrap_or_default().to_owned())
                .collect();
            told.dedup();
            Ok(told)
        }

        fn subagents(&self) -> Result<Vec<BackgroundTaskStatus>> {
            let tasks = self.record()?.session.background_tasks;
            Ok(tasks.iter().map(|t| t.status).collect())
        }

        /// Its turn has ended, and the subagent has reported last, so long ago.
        fn passes(
            &self,
            seconds: i64,
            id: &str,
            ended: Option<BackgroundTaskStatus>,
        ) -> Result<()> {
            let mut record = self.record()?;
            let at = Utc::now() - chrono::Duration::seconds(seconds);
            record.deferred_done_at = record.deferred_done_at.map(|_| at.timestamp());
            if !id.is_empty() {
                self.mesh.providers.track_tasks(&mut record, |tasks| {
                    tasks.report_subagent(id, ended, at);
                });
            }
            Ok(SessionService::new(self.mesh.store.clone()).upsert(&record)?)
        }

        fn restart(self) -> Result<Self> {
            let Self { mesh, _dir, .. } = self;
            drop(mesh);
            let (mesh, push, pane) = mesh_at(&_dir.path().join("axon.db"), _dir.path())?;
            Ok(Self {
                mesh,
                push,
                pane,
                _dir,
            })
        }
    }

    #[tokio::test]
    async fn agy_keeps_its_conversation_while_subagents_begin_and_end() -> Result<()> {
        let agy = Agy::new()?;
        // Only the list of its tasks changes.
        let rest = |agy: &Agy| -> Result<SessionRecord> {
            let mut record = agy.record()?;
            record.session.background_tasks.clear();
            record.session.updated_at = Default::default();
            Ok(record)
        };
        let before = rest(&agy)?;
        assert_eq!(before.native_session_id, "main");
        for event in ["SessionStart", "PreInvocation", "PreToolUse", "PostToolUse"] {
            agy.hook("sub", event, json!({"toolCall": {"name": "run_command"}}))?;
            assert_eq!(rest(&agy)?, before, "{event}");
        }
        agy.stop("sub", true)?;
        assert_eq!(rest(&agy)?, before);

        // `/new`, `/fork` and `/resume`: that conversation has no other root.
        agy.hook_of("next", "next", "SessionStart", json!({}))?;
        let next = agy.record()?;
        assert_eq!(next.native_session_id, "next");
        assert_ne!(next.run_id, before.run_id);
        // Those that the last one has left behind say nothing about this one.
        agy.hook("sub", "PreInvocation", json!({}))?;
        agy.stop("sub", true)?;
        assert_eq!(agy.record()?, next);
        Ok(())
    }

    #[tokio::test]
    async fn agy_runs_until_its_subagents_have_ended_and_tells_it_once() -> Result<()> {
        use SessionStatus::{Idle, Running};
        let mut agy = Agy::new()?;
        for id in ["a", "b"] {
            agy.hook(id, "SessionStart", json!({}))?;
            agy.log("start", id)?;
        }
        // It waits for both, then for the second one.
        agy.stop("main", false)?;
        assert_eq!(agy.record()?.session.status, Idle, "its own turn is over");
        assert_eq!(agy.state().await?, (Running, 0));
        agy.says(4, "waiting")?;
        assert_eq!(agy.state().await?, (Running, 0));
        // One waits for its own command.
        agy.stop("a", false)?;
        assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Running; 2]);
        agy.log("finish", "a")?;
        agy.stop("a", true)?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
        agy.stop("main", false)?;
        agy.says(8, "one more")?;
        assert_eq!(agy.state().await?, (Running, 0));

        agy.log("finish", "b")?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 10}))?;
        agy.stop("b", true)?;
        agy.stop("main", true)?;
        agy.says(10, "all done")?;
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.told()?, ["idle", "running", "done"]);
        Ok(())
    }

    /// The last turn of the agent ends before that of the subagent, and no hook tells that all is over.
    #[tokio::test]
    async fn the_last_subagent_may_end_after_agy() -> Result<()> {
        use SessionStatus::{Idle, Running};
        let mut agy = Agy::new()?;
        agy.hook("a", "SessionStart", json!({}))?;
        agy.log("start", "a")?;
        agy.stop("main", false)?;
        agy.log("finish", "a")?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
        agy.stop("main", false)?;
        agy.says(8, "all done")?;
        agy.hook(
            "a",
            "PostToolUse",
            json!({"toolCall": {"name": "send_message"}}),
        )?;
        assert_eq!(agy.state().await?, (Running, 0));
        agy.stop("a", true)?;
        // It can still wake the agent.
        assert_eq!(agy.state().await?, (Running, 0));
        agy.passes(6, "a", Some(BackgroundTaskStatus::Done))?;
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.told()?, ["idle", "running", "done"]);

        // It says nothing about later turns, in which something else goes on.
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 20}))?;
        agy.stop("main", false)?;
        for seconds in [0, 594, 596, 599] {
            agy.passes(seconds, "", None)?;
            assert_eq!(agy.status()?, Idle, "{seconds}");
        }
        assert_eq!(agy.state().await?, (Idle, 1));
        agy.passes(AGY_BG_DONE_FALLBACK_SECS, "", None)?;
        assert_eq!(agy.state().await?, (Idle, 2));
        Ok(())
    }

    /// The same if its hook is the first one, or if agy still uses tools then.
    #[tokio::test]
    async fn agy_may_end_its_turn_right_after_the_last_subagent() -> Result<()> {
        use SessionStatus::{Idle, Running};
        for has_tool in [false, true] {
            let mut agy = Agy::new()?;
            agy.hook("a", "SessionStart", json!({}))?;
            agy.stop("a", true)?;
            if has_tool {
                let tool = json!({"toolCall": {"name": "run_command"}});
                agy.hook("main", "PostToolUse", tool)?;
                agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
            }
            agy.stop("main", false)?;
            assert_eq!(agy.state().await?, (Running, 0));
            agy.passes(6, "a", Some(BackgroundTaskStatus::Done))?;
            assert_eq!(agy.state().await?, (Idle, 1));
            assert_eq!(agy.state().await?, (Idle, 1));
            assert_eq!(agy.told()?, ["idle", "running", "done"], "{has_tool}");
        }
        Ok(())
    }

    /// The last subagent has ended, and agy is woken by the user or by that subagent.
    #[tokio::test]
    async fn agy_may_be_woken_and_end_its_turn_right_after_the_last_subagent() -> Result<()> {
        use SessionStatus::{Idle, Running};
        for is_user in [false, true] {
            let mut agy = Agy::new()?;
            agy.hook("a", "SessionStart", json!({}))?;
            agy.log("start", "a")?;
            agy.stop("main", false)?;
            agy.stop("a", true)?;
            assert_eq!(agy.state().await?, (Running, 0));
            if is_user {
                let prompt = ChatEntry {
                    source_id: "s8:0".into(),
                    role: "user".into(),
                    text: "And this?".into(),
                    ..Default::default()
                };
                agy.mesh.ingest_for_test(&agy.record()?, prompt)?;
            } else {
                agy.log("finish", "a")?;
            }
            agy.hook("main", "PreInvocation", json!({"initialNumSteps": 9}))?;
            assert_eq!(agy.state().await?, (Running, 0));
            agy.stop("main", false)?;
            assert_eq!(agy.state().await?, (Running, 0), "{is_user}");
            agy.passes(4, "a", Some(BackgroundTaskStatus::Done))?;
            assert_eq!(agy.state().await?, (Running, 0), "{is_user}");
            agy.passes(6, "a", Some(BackgroundTaskStatus::Done))?;
            assert_eq!(agy.state().await?, (Idle, 1), "{is_user}");
            assert_eq!(agy.state().await?, (Idle, 1), "{is_user}");
            assert_eq!(agy.told()?, ["idle", "running", "done"], "{is_user}");
        }
        Ok(())
    }

    /// Then it waits for the command as if there had been no subagent.
    #[tokio::test]
    async fn agy_may_wait_for_a_command_right_after_the_last_subagent() -> Result<()> {
        use SessionStatus::{Idle, Running};
        let mut agy = Agy::new()?;
        agy.hook("a", "SessionStart", json!({}))?;
        let command = ChatEntry {
            role: "bg_event".into(),
            background_events: vec![BackgroundTaskEvent {
                action: "start".into(),
                id: "command".into(),
                kind: Some(BackgroundTaskKind::Shell),
                ..Default::default()
            }],
            ..Default::default()
        };
        agy.mesh.ingest_for_test(&agy.record()?, command)?;
        agy.stop("main", false)?;
        agy.stop("a", true)?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
        agy.stop("main", false)?;
        assert_eq!(agy.state().await?, (Running, 0));
        agy.passes(6, "a", Some(BackgroundTaskStatus::Done))?;
        assert_eq!(agy.state().await?, (Idle, 0));
        agy.passes(AGY_BG_DONE_FALLBACK_SECS, "", None)?;
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.state().await?, (Idle, 1));
        Ok(())
    }

    /// Then its steps are counted from there again. The hook of the end is lost.
    #[tokio::test]
    async fn a_reply_after_a_rewind_ends_the_turn() -> Result<()> {
        let mut agy = Agy::new()?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 10}))?;
        agy.stop("main", true)?;
        agy.says(8, "read late")?;
        assert_eq!(agy.state().await?, (SessionStatus::Idle, 1));
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 5}))?;
        agy.says(5, "again")?;
        assert_eq!(agy.record()?.session.status, SessionStatus::Idle);
        let done = count_pane_done_events(&agy.mesh.store, &agy.pane.pane_key.to_string());
        assert_eq!(done, 2);
        Ok(())
    }

    #[test]
    fn a_hook_of_a_subagent_without_an_id_is_ignored() -> Result<()> {
        let agy = Agy::new()?;
        let before = agy.record()?;
        for event in ["SessionStart", "PreInvocation", "Stop"] {
            agy.hook("", event, json!({}))?;
        }
        assert_eq!(agy.record()?, before);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_or_cancelled_subagent_of_agy_has_ended() -> Result<()> {
        use BackgroundTaskStatus::{Done, Error};
        for (more, status) in [
            (json!({"error": "no quota"}), Error),
            (json!({"terminationReason": "ERROR"}), Error),
            (json!({"terminationReason": "USER_CANCELED"}), Done),
            (json!({"terminationReason": "USER_CANCELLED"}), Done),
        ] {
            let mut agy = Agy::new()?;
            agy.hook("a", "SessionStart", json!({}))?;
            agy.stop("main", false)?;
            let mut stop = more.clone();
            stop["fullyIdle"] = false.into();
            agy.hook("a", "Stop", stop)?;
            assert_eq!(agy.state().await?, (SessionStatus::Running, 0));
            agy.passes(6, "a", Some(status))?;
            assert_eq!(agy.state().await?, (SessionStatus::Idle, 1), "{more}");
            assert_eq!(agy.subagents()?, [status], "{more}");
        }
        Ok(())
    }

    /// It sends word of its progress, and works on while the agent answers that.
    #[tokio::test]
    async fn a_message_of_a_subagent_need_not_be_its_last() -> Result<()> {
        let mut agy = Agy::new()?;
        agy.hook("a", "SessionStart", json!({}))?;
        agy.log("start", "a")?;
        agy.stop("main", false)?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
        agy.log("finish", "a")?;
        agy.hook("a", "PreInvocation", json!({}))?;
        agy.stop("main", false)?;
        agy.says(8, "go on")?;
        assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Running]);
        // The command that it waits for takes long.
        agy.passes(2 * AGY_BG_DONE_FALLBACK_SECS, "a", None)?;
        assert_eq!(agy.state().await?, (SessionStatus::Running, 0));
        assert_eq!(agy.told()?, ["idle", "running"]);
        Ok(())
    }

    /// The log, which names the subagents, is read up to two seconds after their hooks.
    #[tokio::test]
    async fn the_log_may_name_a_subagent_late() -> Result<()> {
        use SessionStatus::{Idle, Running};
        let mut agy = Agy::new()?;
        agy.hook("a", "SessionStart", json!({}))?;
        agy.stop("main", false)?;
        assert_eq!(agy.state().await?, (Running, 0));
        agy.log("start", "a")?;
        assert_eq!(agy.record()?.session.background_tasks[0].title, "a");
        assert_eq!(agy.state().await?, (Running, 0));

        // By then the next one has ended.
        agy.hook("b", "SessionStart", json!({}))?;
        agy.stop("b", true)?;
        agy.stop("a", true)?;
        agy.passes(6, "a", Some(BackgroundTaskStatus::Done))?;
        agy.passes(6, "b", Some(BackgroundTaskStatus::Done))?;
        assert_eq!(agy.state().await?, (Idle, 1));
        agy.log("start", "b")?;
        assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Done; 2]);
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.told()?, ["idle", "running", "done"]);
        Ok(())
    }

    /// No hook of theirs tells that they have ended.
    #[tokio::test]
    async fn lost_subagents_of_agy_do_not_run_for_ever() -> Result<()> {
        use SessionStatus::{Idle, Running};
        let waits = || -> Result<Agy> {
            let agy = Agy::new()?;
            agy.hook("a", "SessionStart", json!({}))?;
            agy.log("start", "a")?;
            agy.stop("main", false)?;
            Ok(agy)
        };
        // The agent says that nothing goes on.
        let mut agy = waits()?;
        agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
        agy.stop("main", true)?;
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Done]);

        // Nothing was heard for two hours.
        let mut agy = waits()?;
        agy.passes(2 * 60 * 60 - 60, "a", None)?;
        assert_eq!(agy.state().await?, (Running, 0));
        agy.passes(2 * 60 * 60, "a", None)?;
        assert_eq!(agy.state().await?, (Idle, 1));
        assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Done]);

        // It may have ended while the daemon was away.
        for is_heard in [false, true] {
            let mut agy = waits()?.restart()?;
            assert_eq!(agy.state().await?, (Running, 0));
            let at = Utc::now() - chrono::Duration::seconds(AGY_BG_DONE_FALLBACK_SECS);
            let mut record = agy.record()?;
            record.deferred_done_at = Some(at.timestamp());
            // The daemon was started at that time.
            let mut tracker = BackgroundTaskTracker::new();
            tracker.seed(&record.session.background_tasks, at);
            let run = record.run_id.clone();
            (agy.mesh.providers.trackers.lock().unwrap()).insert(run, tracker);
            SessionService::new(agy.mesh.store.clone()).upsert(&record)?;
            if is_heard {
                agy.hook("a", "PostToolUse", json!({}))?;
                assert_eq!(agy.state().await?, (Running, 0));
                continue;
            }
            // Since then the events have started anew.
            assert_eq!(agy.state().await?, (Idle, 1));
            assert_eq!(agy.subagents()?, [BackgroundTaskStatus::Done]);
        }
        Ok(())
    }

    /// The message of the next one is there before it has ended its turn. Then no hook tells of an end.
    #[tokio::test]
    async fn agy_goes_on_at_once_with_the_message_of_the_next_subagent() -> Result<()> {
        use SessionStatus::{Idle, Running};
        for is_read_late in [false, true] {
            let mut agy = Agy::new()?;
            for id in ["a", "b"] {
                agy.hook(id, "SessionStart", json!({}))?;
                agy.log("start", id)?;
            }
            agy.stop("main", false)?;
            agy.log("finish", "a")?;
            agy.hook("main", "PreInvocation", json!({"initialNumSteps": 8}))?;
            agy.stop("a", true)?;
            agy.log("finish", "b")?;
            if !is_read_late {
                agy.says(8, "one more")?;
                assert_eq!(agy.state().await?, (Running, 0));
            }
            agy.hook("main", "PreInvocation", json!({"initialNumSteps": 10}))?;
            agy.stop("b", true)?;
            if is_read_late {
                agy.passes(6, "b", Some(BackgroundTaskStatus::Done))?;
                agy.says(8, "one more")?;
            }
            assert_eq!(agy.state().await?, (Running, 0));
            agy.stop("main", true)?;
            agy.says(10, "all done")?;
            assert_eq!(agy.state().await?, (Idle, 1));
            assert_eq!(agy.told()?, ["idle", "running", "done"]);
        }
        Ok(())
    }

    /// One of the subagents may send something to the user.
    #[tokio::test]
    async fn the_live_activity_goes_on_while_agy_waits_for_subagents() -> Result<()> {
        let mut agy = Agy::new()?;
        agy.log("start", "a")?;
        agy.stop("main", false)?;
        let live = |agy: &mut Agy| -> Result<_> {
            let notice = crate::push::Notice::Message("m-1", agy.mesh.store.cursor()?.seq);
            agy.mesh.enqueue(&agy.record()?, notice);
            agy.push.drain_live().pop().context("a notice")
        };
        assert_eq!(live(&mut agy)?, ("running".into(), "update".into()));
        agy.log("finish", "a")?;
        agy.stop("main", true)?;
        assert_eq!(live(&mut agy)?, ("idle".into(), "end".into()));
        Ok(())
    }
}
