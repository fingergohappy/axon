//! Native provider state. Process samples, private hooks and transcript batches
//! revalidate the launch inside Mesh::db before merging into its current run.
mod hook;
mod screen;
pub(crate) mod transcript;

pub(crate) use hook::hook;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use axon_dispatch::{ReadStateService, SessionRecord, SessionService, tree::PaneInstance};
use axon_proto::{
    address::PaneKey,
    topology::{AgentProvider, AgentState, PaneStateEvent},
    v1::{AgentSession, ProviderId, SessionStatus},
};
use axon_providers::{BackgroundTaskTracker, EnvMap, Registry, default_registry};
use chrono::Utc;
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
    bindings: tokio::sync::Mutex<Option<transcript::Bindings>>,
    trackers: Mutex<HashMap<String, BackgroundTaskTracker>>,
    echoed_prompts: Mutex<HashMap<String, HashSet<String>>>,
}

impl Default for Providers {
    fn default() -> Self {
        Self {
            registry: Arc::new(default_registry()),
            env: std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect(),
            ready: Default::default(),
            bindings: Default::default(),
            trackers: Default::default(),
            echoed_prompts: Default::default(),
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
    /// Returns (done revision, committed session or prompt event sequence).
    pub(crate) fn publish_session(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
    ) -> Result<(u64, i64)> {
        self.publish_session_with_persist(record, done, items, true)
    }

    /// Like `publish_session`, but emits `timeline.append` live events without
    /// inserting JSONL-derived items into `timeline_items`.
    pub(crate) fn publish_session_ephemeral(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
    ) -> Result<(u64, i64)> {
        self.publish_session_with_persist(record, done, items, false)
    }

    fn publish_session_with_persist(
        &self,
        record: &mut SessionRecord,
        done: bool,
        items: &[axon_proto::v1::TimelineItem],
        persist_items: bool,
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
        let seq = sessions.ingest_with_options(record, &event, done, items, persist_items)?;
        self.notify.notify_one();
        Ok((meta.done_rev + u64::from(done), seq))
    }
}

#[cfg(test)]
fn fixture() -> SessionRecord {
    let providers = Providers {
        registry: Arc::new(default_registry()),
        env: EnvMap::new(),
        bindings: Default::default(),
        trackers: Default::default(),
        echoed_prompts: Default::default(),
        ready: Default::default(),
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
