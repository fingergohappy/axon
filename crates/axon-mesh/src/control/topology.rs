//! Take the owner view once. Peer responses are never themselves aggregated.
use crate::{Mesh, runtime, workers::gate};
use anyhow::{Context, Result};
use axon_dispatch::{SessionService, Snapshot, read_state::PaneMeta, tree::PaneInstance};
use axon_mux::{
    proc::{LAUNCH_COMMAND_ENV, ProcessSnapshot, read_start_time},
    read_process_env_keys,
};
use axon_proto::{
    address::PaneKey,
    layout::SplitTree,
    topology::{
        AgentProvider, AgentState, HostSummary, PaneBackend, PaneSummary, SessionSummary,
        TopologyResponse, WindowSummary,
    },
    v1::AgentSession,
    v2::{AdapterSurface, HostCursor, PaneLifecycleState},
};
use chrono::{DateTime, Timelike, Utc};
use futures_util::future::join_all;
use std::{
    collections::HashMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;

fn host_summary(id: &str, cursor: HostCursor) -> HostSummary {
    HostSummary {
        id: id.into(),
        label: id.into(),
        os: String::new(),
        online: false,
        snapshot_complete: false,
        snapshot_rev: cursor.seq as u64,
        log_epoch: cursor.log_epoch,
        latest_seq: cursor.seq,
        rtt_ms: 0,
        error: String::new(),
        boot_id: String::new(),
        updated_at: Utc::now(),
    }
}

fn pane_summary(
    key: PaneKey,
    session: &str,
    window: &WindowSummary,
    metadata: &HashMap<&PaneKey, &PaneMeta>,
) -> PaneSummary {
    let meta = metadata.get(&key).copied();
    PaneSummary {
        pane_id: key.pane_id().into(),
        backend: key.backend(),
        key,
        instance_id: None,
        session: session.into(),
        window_id: window.window_id.clone(),
        window_index: window.window_index,
        window_name: window.window_name.clone(),
        pane_index: 0,
        window_pane_count: window.split_tree.pane_ids().len() as u32,
        pane_pid: 0,
        pane_tty: String::new(),
        fg_command: String::new(),
        launch_command: String::new(),
        started_at: None,
        cwd: String::new(),
        title: String::new(),
        provider: AgentProvider::Shell,
        state: AgentState::Idle,
        unread_done: meta.is_some_and(PaneMeta::unread_done),
        done_rev: meta.map_or(0, |m| m.done_rev),
        read_through: meta.map_or(0, |m| m.read_through),
        hook_msg: String::new(),
        display_name: meta.and_then(|m| m.custom_name.clone()).unwrap_or_default(),
        dir_name: String::new(),
        summary: String::new(),
        ctx_pct: 0,
        model_id: String::new(),
        model_label: String::new(),
        quota_text: String::new(),
        quota_pct: 0,
        pinned: meta.is_some_and(|m| m.pinned),
        persisted: meta.is_some_and(|m| m.persisted),
        parent_pane_key: meta.and_then(|m| m.parent_pane_key.clone()),
        attached: false,
        sleep: None,
        unsent: None,
    }
}

/// What a pane shows of the conversation in it.
pub(crate) fn show_session(pane: &mut PaneSummary, s: &AgentSession) {
    pane.provider = runtime::provider(s.provider);
    pane.state = runtime::state(s.status, pane.unread_done);
    pane.hook_msg.clone_from(&s.preview);
    pane.summary.clone_from(&s.preview);
    pane.title.clone_from(&s.title);
    // Without one, that of the process is shown.
    if !s.cwd.is_empty() {
        pane.cwd.clone_from(&s.cwd);
        pane.dir_name = dir_name(&s.cwd);
    }
    pane.model_id.clone_from(&s.model_id);
    pane.model_label.clone_from(&s.model_label);
    pane.ctx_pct = s.ctx_pct as i32;
    pane.quota_text.clone_from(&s.quota_text);
    pane.quota_pct = s.quota_pct as i32;
}

fn fill_missing_cwd(cwd: &mut String, pid: u32) {
    if cwd.is_empty()
        && let Some(path) = runtime::process_cwd(pid)
    {
        *cwd = path;
    }
}

/// Reads what `axon shell-init` exported just before the shell started `pid`.
fn launch_command(pid: u32) -> String {
    read_process_env_keys(pid, &[LAUNCH_COMMAND_ENV])
        .and_then(|mut env| env.remove(LAUNCH_COMMAND_ENV))
        .filter(|name| {
            (1..=32).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._+-".contains(&b))
        })
        .unwrap_or_default()
}

/// A snapshot serves for a while, but a pane may have been opened since. Peers
/// keep what they are told, so it must not be without its program.
fn processes_of(panes: &[PaneInstance]) -> std::io::Result<Arc<ProcessSnapshot>> {
    let snapshot = ProcessSnapshot::capture_cached(Duration::from_millis(350))?;
    let is_missing = |p: &PaneInstance| {
        let pid = p.child_pid.unwrap_or_default();
        p.lifecycle_state == PaneLifecycleState::Live
            && p.child_start_time.is_some()
            && snapshot.get(pid).is_none()
            && read_start_time(pid) == p.child_start_time
    };
    match panes.iter().any(is_missing) {
        true => ProcessSnapshot::capture_cached(Duration::ZERO),
        false => Ok(snapshot),
    }
}

fn started_at(pid: u32) -> Option<DateTime<Utc>> {
    DateTime::<Utc>::from(axon_mux::proc::started_at(pid)?).with_nanosecond(0)
}

fn dir_name(path: &str) -> String {
    Path::new(path)
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned()
}

impl Mesh {
    pub(crate) async fn local_topology(&self) -> Result<TopologyResponse> {
        #[cfg(test)]
        self.pause("the panes of this machine").await;
        // Never run ps, read /proc or touch SQLite on the reactor, and keep
        // the database permit free while the OS process snapshot is taken.
        let (snapshot, sessions) = self
            .db(|m| {
                Ok((
                    m.store.snapshot()?,
                    SessionService::new(m.store.clone()).list_as_told()?,
                ))
            })
            .await?;
        let m = self.clone();
        let view =
            tokio::task::spawn_blocking(move || m.project_topology(snapshot, sessions)).await??;
        Ok(self.cache_topology(self.store.owner(), view, false))
    }

    fn project_topology(
        &self,
        snapshot: Snapshot,
        sessions: Vec<axon_dispatch::SessionRecord>,
    ) -> Result<TopologyResponse> {
        let node = self.store.owner();
        let cursor = snapshot.cursor;
        let mut host = host_summary(node, cursor);
        host.os = std::env::consts::OS.into();
        host.online = true;
        host.snapshot_complete = true;
        host.boot_id = axon_mux::boot_id();
        let workspace = snapshot.workspace;
        let agents: HashMap<_, _> = sessions
            .into_iter()
            .map(|s| (s.instance_id, s.session))
            .collect();
        let meta: HashMap<_, _> = snapshot
            .pane_meta
            .iter()
            .map(|m| (&m.pane_key, m))
            .collect();
        let names: HashMap<_, _> = workspace
            .sessions
            .iter()
            .map(|s| (&s.session_id, &s.name))
            .collect();
        let windows: HashMap<_, _> = workspace
            .windows
            .iter()
            .map(|w| (&w.summary.window_id, &w.summary))
            .collect();
        let processes = (!workspace.pane_instances.is_empty())
            .then(|| processes_of(&workspace.pane_instances).ok())
            .flatten();
        let mut panes = vec![];
        let unsent = snapshot.unsent;
        let unsent_of = |key: &PaneKey| Some(unsent.get(&key.to_string())?.for_clients());
        let mut sleepers: HashMap<_, _> = (workspace.sleepers.into_iter())
            .map(|s| (s.pane_key.clone(), s))
            .collect();
        for p in workspace.pane_instances {
            // While it ends or starts, its pane is shown as one that sleeps.
            if sleepers.contains_key(&p.pane_key) && p.lifecycle_state != PaneLifecycleState::Live {
                continue;
            }
            if p.lifecycle_state != PaneLifecycleState::Live {
                host.snapshot_complete = false;
                continue;
            }
            let window = windows.get(&p.window_id).context("missing window")?;
            let name = names.get(&window.session_id).context("missing session")?;
            let sleeper = sleepers.remove(&p.pane_key);
            let mut pane = pane_summary(p.pane_key, name, window, &meta);
            pane.pane_index = p.pane_index;
            pane.pane_pid = p.child_pid.unwrap_or_default();
            pane.attached = self
                .attachments
                .lock()
                .unwrap()
                .contains_key(&p.instance_id);
            if let Some(s) = agents.get(p.instance_id.as_str()) {
                show_session(&mut pane, s);
            }
            pane.sleep = sleeper.and_then(|s| s.for_clients());
            pane.unsent = unsent_of(&pane.key);
            // A ps row alone cannot establish the pane identity.
            if let Some(ps) = &processes
                && p.boot_id.as_deref() == Some(host.boot_id.as_str())
                && p.child_start_time.is_some()
                && read_start_time(pane.pane_pid) == p.child_start_time
                && let Some(root) = ps.get(pane.pane_pid)
            {
                let rows = ps.pane_processes(pane.pane_pid, &root.tty);
                let fg = gate::in_front(&rows).unwrap_or(root);
                pane.pane_tty = root.tty.clone();
                pane.fg_command = fg.comm.clone();
                let mut started = pane.pane_pid;
                if let gate::Foreground::Agent(agent) | gate::Foreground::Busy(agent) =
                    gate::foreground(&rows)
                {
                    if pane.provider == AgentProvider::Shell {
                        pane.provider = runtime::provider(agent.provider_id);
                    }
                    pane.launch_command = launch_command(agent.pid);
                    started = agent.pid;
                }
                pane.started_at = started_at(started);
                fill_missing_cwd(&mut pane.cwd, pane.pane_pid);
            }
            pane.dir_name = dir_name(&pane.cwd);
            pane.instance_id = Some(p.instance_id);
            panes.push(pane);
        }
        for (key, sleeper) in sleepers {
            let window = windows.get(&sleeper.window_id).context("missing window")?;
            let name = names.get(&window.session_id).context("missing session")?;
            let mut pane = pane_summary(key, name, window, &meta);
            let ids = window.split_tree.pane_ids();
            let index = ids.iter().position(|id| *id == pane.pane_id);
            pane.pane_index = index.unwrap_or_default() as u32;
            pane.provider = runtime::provider(sleeper.provider);
            if let Some(s) = agents.get(&sleeper.instance_id) {
                show_session(&mut pane, s);
            }
            if pane.cwd.is_empty() {
                pane.cwd.clone_from(&sleeper.cwd);
            }
            pane.dir_name = dir_name(&pane.cwd);
            pane.sleep = sleeper.for_clients();
            pane.unsent = unsent_of(&pane.key);
            panes.push(pane);
        }

        let mut view = TopologyResponse {
            latest_seq: cursor.seq,
            cursors: [(node.into(), cursor)].into(),
            hosts: vec![host],
            sessions: workspace.sessions,
            windows: workspace.windows.into_iter().map(|w| w.summary).collect(),
            panes,
        };
        let surfaces = self.adapters.lock().unwrap().surfaces();
        Self::add_surfaces(node, surfaces, &meta, &mut view)?;
        Ok(view)
    }

    fn add_surfaces(
        node: &str,
        mut surfaces: Vec<AdapterSurface>,
        meta: &HashMap<&PaneKey, &PaneMeta>,
        view: &mut TopologyResponse,
    ) -> Result<()> {
        if surfaces.is_empty() {
            return Ok(());
        }
        surfaces.sort_by(|a, b| a.surface_id.cmp(&b.surface_id));
        let group = SessionSummary {
            host_id: node.into(),
            session_id: "local".into(),
            name: "Local".into(),
            window_count: surfaces.len() as u32,
        };
        for (index, s) in surfaces.into_iter().enumerate() {
            let key = PaneKey::new(node, PaneBackend::Local, &s.surface_id)?;
            let window = WindowSummary {
                host_id: node.into(),
                session_id: group.session_id.clone(),
                window_id: s.surface_id.clone(),
                window_index: index as u32,
                window_name: s.title.clone(),
                split_tree: SplitTree::new(s.surface_id.clone()),
                pane_rects: vec![],
                active_pane_id: s.surface_id,
                window_width: 0,
                window_height: 0,
            };
            let mut pane = pane_summary(key, &group.name, &window, meta);
            pane.title = s.title;
            pane.dir_name = dir_name(&s.cwd);
            pane.cwd = s.cwd;
            pane.provider = s.provider;
            pane.state = s.state;
            pane.attached = true;
            view.windows.push(window);
            view.panes.push(pane);
        }
        view.sessions.push(group);
        Ok(())
    }

    pub(crate) async fn aggregate_topology(&self) -> Result<TopologyResponse> {
        let mut nodes: Vec<_> = self.peers.keys().collect();
        nodes.sort();
        // Clients read on after the number that this machine gives, so what is
        // known here of the peers has to be in their panes. In the other order
        // an event in between would be in neither.
        let mut view = self.local_topology().await?;
        let remote = join_all(nodes.into_iter().map(|node| self.peer_topology(node))).await;
        for peer in remote {
            let peer = peer?;
            view.cursors.extend(peer.cursors);
            view.hosts.extend(peer.hosts);
            view.sessions.extend(peer.sessions);
            view.windows.extend(peer.windows);
            view.panes.extend(peer.panes);
        }
        Ok(view)
    }

    /// The peer is asked only if its events do not tell how things are now.
    async fn peer_topology(&self, node: &str) -> Result<TopologyResponse> {
        match self.followed_topology(node) {
            Some(view) => Ok(view),
            None => self.fetch_topology(node, true).await,
        }
    }

    // A feed already applies its own refresh. Only independent requests
    // invalidate its pending poll or backoff.
    pub(crate) async fn fetch_topology(
        &self,
        node: &str,
        notify_feed: bool,
    ) -> Result<TopologyResponse> {
        let start = Instant::now();
        let result = timeout(
            Duration::from_secs(3),
            self.get::<TopologyResponse>(node, "/peer/v1/topology"),
        )
        .await;
        if let Ok(Ok(mut view)) = result
            && owner_view(&view, node)
        {
            view.hosts[0].rtt_ms = start.elapsed().as_millis() as u64;
            let seq = view.latest_seq;
            let put = || self.cache_topology(node, view, notify_feed);
            return Ok(self.follow_answer(node, start, put, seq));
        }
        self.unfollow(node);
        let mut views = self.topologies.lock().unwrap();
        let view = views.entry(node.into()).or_insert_with(|| {
            let cursor = HostCursor {
                log_epoch: 0,
                seq: 0,
            };
            TopologyResponse {
                hosts: vec![host_summary(node, cursor)],
                cursors: [(node.into(), cursor)].into(),
                ..Default::default()
            }
        });
        let host = &mut view.hosts[0];
        let was_complete = host.snapshot_complete;
        host.online = false;
        host.snapshot_complete = false;
        host.rtt_ms = start.elapsed().as_millis() as u64;
        host.error = "peer unavailable".into();
        host.updated_at = Utc::now();
        let offline = view.clone();
        drop(views);
        if notify_feed && was_complete {
            self.wake_peer_feed(node);
        }
        Ok(offline)
    }

    fn cache_topology(
        &self,
        node: &str,
        mut view: TopologyResponse,
        notify_feed: bool,
    ) -> TopologyResponse {
        let mut views = self.topologies.lock().unwrap();
        let mut changed = false;
        if let Some(old) = views.get(node) {
            let previous = &old.hosts[0];
            let current = &view.hosts[0];
            let same_boot = previous.boot_id.is_empty()
                || current.boot_id.is_empty()
                || previous.boot_id == current.boot_id;
            if previous.log_epoch > current.log_epoch
                || (previous.log_epoch == current.log_epoch
                    && same_boot
                    && previous.latest_seq > current.latest_seq)
            {
                return old.clone();
            }
            // An in-progress create/close is not evidence of absence. Keep
            // previously visible tabs until an authoritative snapshot lands,
            // while still advancing cursors and merging any new panes.
            if !current.snapshot_complete
                && !old.panes.is_empty()
                && node != self.store.owner()
                && previous.log_epoch == current.log_epoch
                && previous.boot_id == current.boot_id
            {
                let mut stale = old.clone();
                stale.hosts[0].online = current.online;
                stale.hosts[0].snapshot_complete = false;
                stale.hosts[0].rtt_ms = current.rtt_ms;
                stale.hosts[0].updated_at = current.updated_at;
                stale.hosts[0].error = "incomplete snapshot".into();
                stale.hosts[0].latest_seq = current.latest_seq;
                stale.latest_seq = view.latest_seq;
                stale.cursors = view.cursors;
                for pane in view.panes {
                    if let Some(slot) = stale.panes.iter_mut().find(|p| p.key == pane.key) {
                        *slot = pane;
                    } else {
                        stale.panes.push(pane);
                    }
                }
                view = stale;
            }
            let accepted = &view.hosts[0];
            changed = previous.log_epoch != accepted.log_epoch
                || previous.boot_id != accepted.boot_id
                || previous.snapshot_complete != accepted.snapshot_complete;
        }
        views.insert(node.to_owned(), view.clone());
        drop(views);
        if node != self.store.owner()
            && view
                .hosts
                .first()
                .is_some_and(|h| h.online && h.snapshot_complete)
        {
            self.reconcile_bootstrap_topology(node, &view);
        }
        if notify_feed && changed {
            self.wake_peer_feed(node);
        }
        view
    }
}

// Never accept a forwarded third node or another node's vector cursor.
fn owner_view(view: &TopologyResponse, node: &str) -> bool {
    let [host] = view.hosts.as_slice() else {
        return false;
    };
    host.id == node
        && host.online
        && host.latest_seq >= 0
        && host.latest_seq == view.latest_seq
        && view.cursors.len() == 1
        && view.cursors.get(node)
            == Some(&HostCursor {
                log_epoch: host.log_epoch,
                seq: host.latest_seq,
            })
        && view.sessions.iter().all(|s| s.host_id == node)
        && view.windows.iter().all(|w| w.host_id == node)
        && view.panes.iter().all(|p| p.key.node_id() == node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::v2::AdapterCapabilities;

    #[test]
    fn process_cwd_only_fills_missing_hook_cwd() {
        let pid = std::process::id();
        let mut cwd = String::from("/agent/project");
        fill_missing_cwd(&mut cwd, pid);
        assert_eq!(cwd, "/agent/project");
        cwd.clear();
        fill_missing_cwd(&mut cwd, pid);
        assert_eq!(Path::new(&cwd), std::env::current_dir().unwrap());
    }

    #[test]
    fn surface_metadata_is_scoped_to_the_full_pane_key() {
        let surface = |id: &str| AdapterSurface {
            surface_id: id.into(),
            capabilities: AdapterCapabilities {
                can_input: false,
                can_peek: false,
                can_resize: false,
            },
            title: "Editor".into(),
            cwd: "/project".into(),
            provider: AgentProvider::Claude,
            state: AgentState::Done,
        };
        let local = PaneMeta {
            pane_key: "host:local:a".parse().unwrap(),
            done_rev: 7,
            read_through: 4,
            pinned: true,
            persisted: false,
            custom_name: Some("Review".into()),
            parent_pane_key: None,
            meta_version: 2,
            pin_version: 1,
            name_version: 1,
            persist_version: 0,
        };
        let native = PaneMeta {
            pane_key: "host:b".parse().unwrap(),
            ..local.clone()
        };
        let meta = HashMap::from([(&local.pane_key, &local), (&native.pane_key, &native)]);
        let mut view = TopologyResponse::default();
        Mesh::add_surfaces("host", vec![surface("a"), surface("b")], &meta, &mut view).unwrap();
        let pane = &view.panes[0];
        assert_eq!(pane.key, local.pane_key);
        assert!(pane.pinned && pane.unread_done);
        assert_eq!(pane.display_name, "Review");
        assert_eq!((pane.done_rev, pane.read_through), (7, 4));
        assert_eq!(pane.title, "Editor");
        assert_eq!(pane.state, AgentState::Done);
        let other = &view.panes[1];
        assert!(!other.pinned && !other.unread_done);
        assert!(other.display_name.is_empty());
        assert_eq!((other.done_rev, other.read_through), (0, 0));
    }

    #[test]
    fn cache_topology_accepts_regressed_seq_across_boot_change() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = axon_proto::config::NodeConfig {
            node_id: "owner".into(),
            db_path: dir.path().join("axon.db").display().to_string(),
            unix_socket: dir.path().join("axon.sock").display().to_string(),
            ..Default::default()
        };
        let store = axon_dispatch::Store::open(&cfg.db_path, "owner").unwrap();
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone()).unwrap();
        let mux = axon_mux::NativePtyBackend::new(
            "owner",
            dir.path().join("shims"),
            dir.path().join("axon.sock"),
            std::env::current_exe().unwrap(),
        )
        .unwrap();
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _worker) =
            Mesh::new(cfg, Default::default(), store, channels, mux, stop_rx, None).unwrap();

        let make = |boot_id: &str, seq: i64| TopologyResponse {
            latest_seq: seq,
            hosts: vec![axon_proto::topology::HostSummary {
                id: "peer".into(),
                label: "peer".into(),
                os: "linux".into(),
                online: true,
                snapshot_complete: true,
                rtt_ms: 1,
                boot_id: boot_id.into(),
                log_epoch: 7,
                latest_seq: seq,
                snapshot_rev: 0,
                updated_at: Utc::now(),
                error: String::new(),
            }],
            ..Default::default()
        };
        let seeded = mesh.cache_topology("peer", make("boot-1", 50), false);
        assert_eq!(seeded.hosts[0].latest_seq, 50);
        let same_boot = mesh.cache_topology("peer", make("boot-1", 45), false);
        assert_eq!(same_boot.hosts[0].latest_seq, 50);
        let rebooted = mesh.cache_topology("peer", make("boot-2", 42), false);
        assert_eq!(rebooted.hosts[0].boot_id, "boot-2");
        assert_eq!(rebooted.hosts[0].latest_seq, 42);
    }
}
