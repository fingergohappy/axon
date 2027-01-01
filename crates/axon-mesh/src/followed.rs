//! What is known of the panes of a peer without asking it again. Its events
//! bring the last answer up to date, so a client that polls does not make every
//! machine look at all of its processes.
//!
//! The answer serves only as long as every event since was understood. It is
//! asked for again after `FRESH` in any case.
use std::time::{Duration, Instant};

use axon_proto::{
    address::{PaneBackend, PaneKey},
    topology::{
        AgentProvider, AgentState, PaneStateEvent, PaneSummary, TopologyDeltaEvent,
        TopologyResponse,
    },
    v1::{AgentSession, EventEnvelope},
    v2::HostCursor,
};
use http::Method;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{Mesh, control::show_session, projection::from_owner, runtime};

/// For what no event tells, such as the time a request takes.
const FRESH: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(crate) struct Followed {
    /// When the peer gave the answer that is being followed.
    asked: Option<Instant>,
    /// Clients can know the events up to here.
    told: Option<HostCursor>,
    /// When the peer last answered a request of this machine to change something.
    changed: Option<Instant>,
}

/// What daemons tell each other all the time. It changes no pane.
const NO_CHANGE: [&str; 3] = [
    "/peer/v1/desktop-presence",
    "/peer/v1/devices/sync",
    "/peer/v1/presence",
];

impl Mesh {
    /// The panes of a peer, if they are as good as those of a new answer.
    pub(crate) fn followed_topology(&self, node: &str) -> Option<TopologyResponse> {
        let followed = self.followed.lock().unwrap();
        let entry = followed.get(node)?;
        let asked = entry.asked?;
        if entry.changed.is_some_and(|changed| changed >= asked) {
            return None;
        }
        let views = self.topologies.lock().unwrap();
        let view = views.get(node)?;
        let host = view.hosts.first()?;
        (asked.elapsed() < FRESH && host.online && host.snapshot_complete).then(|| view.clone())
    }

    /// Puts the answer of a peer in its place and follows it from now on.
    pub(crate) fn follow_answer(
        &self,
        node: &str,
        asked: Instant,
        put: impl FnOnce() -> TopologyResponse,
        seq: i64,
    ) -> TopologyResponse {
        let mut followed = self.followed.lock().unwrap();
        let view = put();
        let entry = followed.entry(node.into()).or_default();
        let host = &view.hosts[0];
        // Another answer can have been newer. This one can also be older than
        // events that clients have by now.
        let is_behind = entry
            .told
            .is_some_and(|told| (told.log_epoch, told.seq) > (host.log_epoch, host.latest_seq));
        if host.latest_seq == seq && !is_behind {
            entry.asked = Some(asked);
        }
        view
    }

    /// To be called when the peer has answered a request. Who asked for a change
    /// sees it at once, not only when the events of the peer tell of it.
    pub(crate) fn has_changed(&self, node: &str, method: &Method, path: &str) {
        let path = path.split('?').next().unwrap_or(path);
        if *method != Method::GET && !NO_CHANGE.contains(&path) {
            let mut followed = self.followed.lock().unwrap();
            followed.entry(node.into()).or_default().changed = Some(Instant::now());
        }
    }

    /// Until there is another answer.
    pub(crate) fn unfollow(&self, node: &str) {
        if let Some(entry) = self.followed.lock().unwrap().get_mut(node) {
            entry.asked = None;
        }
    }

    /// To be called before clients can see the events up to `next`. No answer
    /// serves then that does not contain them.
    pub(crate) fn expect_events(&self, node: &str, next: HostCursor) -> Option<Instant> {
        let mut followed = self.followed.lock().unwrap();
        let entry = followed.entry(node.into()).or_default();
        entry.told = Some(next);
        entry.asked.take()
    }

    /// Whether these events say all that they mean for the panes of the peer.
    pub(crate) fn tells_enough(
        &self,
        node: &str,
        after: Option<HostCursor>,
        next: HostCursor,
        events: &[EventEnvelope],
    ) -> bool {
        let views = self.topologies.lock().unwrap();
        let view = views.get(node);
        view.is_some_and(|view| changed(node, view, after, next, events).is_some())
    }

    /// To be called after that, before this machine reads its own panes again:
    /// what clients can know of a peer is in its panes, also if it goes away.
    /// `events` are all from `after` to `next`, and `asked` is what
    /// `expect_events` returned.
    pub(crate) fn follow_events(
        &self,
        node: &str,
        after: Option<HostCursor>,
        next: HostCursor,
        events: &[EventEnvelope],
        asked: Option<Instant>,
    ) {
        let mut followed = self.followed.lock().unwrap();
        let Some(entry) = followed.get_mut(node) else {
            return;
        };
        let asked = entry.asked.take().or(asked);
        let mut views = self.topologies.lock().unwrap();
        if let Some(view) = views.get_mut(node)
            && let Some(new) = changed(node, view, after, next, events)
        {
            *view = new;
            entry.asked = asked;
        }
    }
}

/// The panes of a peer after these events. None if it has to be asked.
fn changed(
    node: &str,
    view: &TopologyResponse,
    after: Option<HostCursor>,
    next: HostCursor,
    events: &[EventEnvelope],
) -> Option<TopologyResponse> {
    let seen = view.latest_seq;
    // Between an older answer and these events there are others.
    let has_gap = after.is_some_and(|c| c.log_epoch == next.log_epoch && c.seq > seen);
    if view.hosts.first()?.log_epoch != next.log_epoch || has_gap {
        return None;
    }
    let mut view = view.clone();
    for event in events.iter().filter(|e| e.seq > seen) {
        show_event(node, &mut view, event)?;
    }
    if next.seq > seen {
        view.latest_seq = next.seq;
        view.hosts[0].latest_seq = next.seq;
        view.hosts[0].snapshot_rev = next.seq as u64;
        view.cursors.insert(node.into(), next);
    }
    view.hosts[0].updated_at = chrono::Utc::now();
    Some(view)
}

/// Whether this tells only of panes that are there, and in the same place.
fn changes_no_layout(view: &TopologyResponse, delta: &TopologyDeltaEvent) -> bool {
    delta.removed_pane_keys.is_empty()
        && delta.upserted_panes.iter().all(|new| {
            let place = |p: &PaneSummary| {
                (
                    p.instance_id.clone(),
                    p.session.clone(),
                    p.window_id.clone(),
                    p.window_index,
                    p.window_name.clone(),
                    p.pane_index,
                    p.window_pane_count,
                )
            };
            let old = view.panes.iter().find(|p| p.key == new.key);
            old.is_some_and(|old| place(old) == place(new))
        })
}

/// None if the peer has to be asked what this means for its panes.
fn show_event(node: &str, view: &mut TopologyResponse, e: &EventEnvelope) -> Option<()> {
    /// They tell of conversations, tasks or machines, not of panes. The end of
    /// a question is none of them: it can change what a pane is said to do. Its
    /// beginning comes with the state of the pane.
    const OTHERS: [&str; 14] = [
        "approval.applying",
        "approval.requested",
        "channel.",
        "device.",
        "dispatch.",
        "host.",
        "media.",
        "presence.",
        "question.applying",
        "question.requested",
        "queue.",
        "reply.",
        "timeline.",
        "watchdog.",
    ];
    fn read<T: DeserializeOwned>(value: &Value) -> Option<T> {
        serde_json::from_value(value.clone()).ok()
    }
    let p = &e.payload;
    let pane = |view: &mut TopologyResponse| {
        let key: PaneKey = read(&p["paneKey"])?;
        let index = view.panes.iter().position(|pane| pane.key == key)?;
        Some(index)
    };
    match e.event_type.as_str() {
        "session.upsert" if from_owner(node, e) => {
            let session: AgentSession = read(&p["session"])?;
            let pane = view.panes.iter_mut().find(|pane| {
                pane.backend == PaneBackend::Native && pane.pane_id == session.pane_id
            });
            // Headless workers have sessions as well, and no pane.
            if let Some(pane) = pane {
                if pane.provider != runtime::provider(session.provider) {
                    // An agent has just started. More is to be said of it.
                    return None;
                }
                show_session(pane, &session);
            }
        }
        "pane.state" => {
            let state: PaneStateEvent = read(p)?;
            // A peer that does not say this yet has to be asked.
            let (done, read) = (p["doneRev"].as_u64()?, p["readThrough"].as_u64()?);
            let index = pane(view)?;
            let pane = &mut view.panes[index];
            if state.provider != pane.provider {
                // An agent has started or ended. What the pane shows then is
                // not in here.
                return None;
            }
            pane.state = state.state;
            pane.unread_done = done > read;
            pane.hook_msg = state.hook_msg;
            pane.done_rev = done;
            pane.read_through = read;
        }
        "pane.done" | "pane.read" | "pane.meta" => {
            let index = pane(view)?;
            let pane = &mut view.panes[index];
            pane.done_rev = p["doneRev"].as_u64()?;
            pane.read_through = p["readThrough"].as_u64()?;
            pane.unread_done = p["unreadDone"].as_bool()?;
            pane.pinned = p["pinned"].as_bool()?;
            pane.persisted = p["persisted"].as_bool()?;
            pane.display_name = p["displayName"].as_str()?.into();
            pane.parent_pane_key = read(&p["parentPaneKey"])?;
            if matches!(pane.state, AgentState::Idle | AgentState::Done)
                && pane.provider != AgentProvider::Shell
            {
                pane.state = match pane.unread_done {
                    true => AgentState::Done,
                    false => AgentState::Idle,
                };
            }
        }
        "window.renamed" => {
            let (id, name) = (p["windowId"].as_str()?, p["windowName"].as_str()?);
            let window = view.windows.iter_mut().find(|w| w.window_id == id)?;
            window.window_name = name.into();
            for pane in view.panes.iter_mut().filter(|pane| pane.window_id == id) {
                pane.window_name = name.into();
            }
        }
        "topology.delta" if from_owner(node, e) => {
            let delta: TopologyDeltaEvent = read(p)?;
            if !changes_no_layout(view, &delta) {
                return None;
            }
            for new in delta.upserted_panes {
                let old = view.panes.iter_mut().find(|pane| pane.key == new.key)?;
                *old = new;
            }
        }
        kind if OTHERS.iter().any(|prefix| kind.starts_with(prefix)) => {}
        // The process and the place of the pane change with it. That is rare.
        "pane.sleep" => return None,
        _ => return None,
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use std::{
        future::IntoFuture,
        io::Write,
        process::{Child, Command, Stdio},
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::SeqCst},
        },
    };

    use anyhow::{Context, Result};
    use axon_dispatch::{
        ReadStateService, SessionRecord, SessionService, WorkspaceTreeService,
        read_state::{Change, MetaPatch},
    };
    use axon_proto::{
        topology::PaneStateEvent,
        v1::SessionStatus,
        v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake},
    };
    use axum::{extract::Request, middleware::Next, response::IntoResponse};
    use serde_json::json;
    use tempfile::TempDir;
    use tokio::{sync::watch, time::timeout};

    use super::*;
    use crate::peers::tests::node;
    use crate::rest::bootstrap::CachedBootstrap;

    /// Two machines. The second one has a window with an agent.
    struct Pair {
        gateway: Mesh,
        owner: Mesh,
        /// How often the owner was asked for its panes.
        asked: Arc<AtomicUsize>,
        /// The owner does not answer, as when it sleeps.
        sleeps: Arc<AtomicBool>,
        health: Arc<Health>,
        /// What runs in its window, a shell that waits for a line.
        program: Child,
        record: SessionRecord,
        tasks: Vec<tokio::task::JoinHandle<()>>,
        _keep: [(TempDir, watch::Sender<bool>); 2],
    }

    struct Reporter {
        owner: Mesh,
        record: SessionRecord,
    }

    impl Reporter {
        /// What a hook or the transcript reports.
        fn turn(&mut self, status: SessionStatus, done: bool) -> Result<()> {
            let session = &mut self.record.session;
            session.status = status;
            session.preview = format!("{status:?} {done}");
            let state = PaneStateEvent {
                pane_key: self.record.pane_key.parse()?,
                provider: runtime::provider(session.provider),
                state: runtime::state(status, done),
                unread_done: done,
                hook_msg: session.preview.clone(),
                updated_at: chrono::Utc::now(),
            };
            let sessions = SessionService::new(self.owner.store.clone());
            sessions.ingest(&self.record, &state, done, &[])?;
            Ok(())
        }

        /// Until the other machine knows all of it.
        async fn told(&self, gateway: &Mesh) -> Result<()> {
            let wait = async {
                loop {
                    let seq = gateway.store.projected_cursor("owner")?.map(|c| c.seq);
                    if seq == Some(self.owner.store.cursor()?.seq) {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            timeout(Duration::from_secs(5), wait).await?
        }
    }

    /// Requests for the health of the owner.
    #[derive(Default)]
    struct Health {
        asked: AtomicUsize,
        /// So many of the next ones get no answer.
        /// Below zero if more were asked than were to be lost.
        to_lose: AtomicIsize,
        /// They fail at once, as when there is no way to the owner.
        is_refused: AtomicBool,
    }

    impl Drop for Pair {
        fn drop(&mut self) {
            let _ = self.program.kill();
            let _ = self.program.wait();
            self.tasks.iter().for_each(|task| task.abort());
        }
    }

    impl Pair {
        async fn new() -> Result<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}", listener.local_addr()?);
            let (owner_dir, owner, owner_stop) =
                node("owner", "gateway", "http://127.0.0.1:0".into())?;
            let (dir, gateway, stop) = node("gateway", "owner", url)?;
            let (asked, sleeps) = (Arc::<AtomicUsize>::default(), Arc::<AtomicBool>::default());
            let health = Arc::<Health>::default();
            let shared = (asked.clone(), sleeps.clone(), health.clone());
            let watch = move |request: Request, next: Next| {
                let (count, silent, health) = shared.clone();
                async move {
                    if request.uri().path() == crate::refusal::HEALTH {
                        health.asked.fetch_add(1, SeqCst);
                        if health.is_refused.load(SeqCst) {
                            return http::StatusCode::BAD_GATEWAY.into_response();
                        }
                        if health.to_lose.fetch_sub(1, SeqCst) > 0 {
                            std::future::pending::<()>().await;
                        }
                    }
                    if request.uri().path() == "/peer/v1/topology" {
                        count.fetch_add(1, SeqCst);
                    }
                    if silent.load(SeqCst) {
                        std::future::pending::<()>().await;
                    }
                    let answer = next.run(request).await;
                    if silent.load(SeqCst) {
                        std::future::pending::<()>().await;
                    }
                    answer.into_response()
                }
            };
            let routes = owner.routes(false).layer(axum::middleware::from_fn(watch));
            let server = axum::serve(listener, routes).into_future();
            let tree = WorkspaceTreeService::new(owner.store.clone());
            let pane =
                tree.create_initial_window("s", Some("default"), "w", "one", "p", (80, 24))?;
            // The /bin/sh of macOS becomes another program after it has begun.
            let program = Command::new("/bin/bash").stdin(Stdio::piped()).spawn()?;
            let pid = program.id();
            tree.mark_live(&ShimHandshake {
                min_protocol_version: SHIM_PROTOCOL_VERSION,
                max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
                boot_id: axon_mux::boot_id(),
                pane_id: "p".into(),
                instance_id: pane.instance_id.clone(),
                child_pid: pid,
                child_start_time: axon_mux::proc::read_start_time(pid).context("no start time")?,
                control_gen: 1,
                output_offset: 0,
            })?;
            let mut record = runtime::fixture();
            record.pane_key = pane.pane_key.to_string();
            record.instance_id = pane.instance_id.to_string();
            record.session.id = "owner:session".into();
            record.session.machine_id = "owner".into();
            record.session.pane_id = "p".into();
            record.session.cwd = "/w/project".into();
            let mut pair = Self {
                gateway,
                owner,
                asked,
                sleeps,
                health,
                program,
                record,
                tasks: vec![tokio::spawn(async { drop(server.await) })],
                _keep: [(owner_dir, owner_stop), (dir, stop)],
            };
            pair.turn(SessionStatus::Idle, false)?;
            Ok(pair)
        }

        fn project(&mut self) {
            for mesh in [&self.gateway, &self.owner] {
                let mesh = mesh.clone();
                self.tasks
                    .push(tokio::spawn(async move { mesh.project().await }));
            }
        }

        fn reporter(&self) -> Reporter {
            Reporter {
                owner: self.owner.clone(),
                record: self.record.clone(),
            }
        }

        fn turn(&mut self, status: SessionStatus, done: bool) -> Result<()> {
            let mut reporter = self.reporter();
            reporter.turn(status, done)?;
            self.record = reporter.record;
            Ok(())
        }

        async fn told(&self) -> Result<()> {
            self.reporter().told(&self.gateway).await
        }

        /// What a client of the gateway sees of the owner.
        async fn seen(&self) -> Result<Vec<PaneSummary>> {
            let mut view = self.gateway.aggregate_topology().await?;
            view.panes.retain(|p| p.key.node_id() == "owner");
            // It must also be something that a client accepts.
            Ok(serde_json::from_value(json!(view.panes))?)
        }

        async fn owner_panes(&self) -> Result<usize> {
            Ok(self.owner.local_topology().await?.panes.len())
        }

        /// The clients see what is, and how often the owner was asked for it.
        async fn compare(&self, what: &str) -> Result<usize> {
            // The owner may yet have to tell of its processes.
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.told().await?;
            let before = self.asked.load(SeqCst);
            let seen = self.seen().await?;
            let asked = self.asked.load(SeqCst) - before;
            assert_eq!(seen, self.owner.local_topology().await?.panes, "{what}");
            Ok(asked)
        }

        /// The panes of the owner have been read, and its events come in.
        async fn follow(&self) -> Result<()> {
            let ready = async {
                loop {
                    self.told().await?;
                    self.seen().await?;
                    if self.gateway.followed_topology("owner").is_some() {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            timeout(Duration::from_secs(5), ready).await?
        }
    }

    #[tokio::test]
    async fn clients_see_every_change_of_a_peer_that_nobody_asks() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        let key: PaneKey = pair.record.pane_key.parse()?;
        let meta = ReadStateService::new(pair.owner.store.clone());

        let start = Instant::now();
        let before = pair.asked.load(SeqCst);
        pair.turn(SessionStatus::Running, false)?;
        pair.compare("a turn begins").await?;
        for round in 1..=3 {
            pair.turn(SessionStatus::Idle, true)?;
            pair.compare("a turn ends").await?;
            assert_eq!(pair.seen().await?[0].done_rev, round);
        }
        assert_eq!(pair.seen().await?[0].state, AgentState::Done);
        meta.mark_read(&key, 3)?;
        pair.compare("the user has read it").await?;
        assert!(!pair.seen().await?[0].unread_done);
        let patch = MetaPatch {
            pinned: Some(Change {
                value: true,
                expected_version: 0,
            }),
            ..Default::default()
        };
        meta.patch(&key, patch)?;
        pair.compare("it is pinned").await?;
        pair.record.session.pinned = true;
        pair.record.session.title = "Another title".into();
        pair.record.session.cwd = "/w/elsewhere".into();
        pair.record.session.ctx_pct = 42.into();
        pair.turn(SessionStatus::Waiting, false)?;
        pair.compare("it asks something").await?;
        assert_eq!(pair.seen().await?[0].dir_name, "elsewhere");
        // It may have been asked once because of its age, on a slow machine.
        if start.elapsed() < FRESH {
            assert_eq!(pair.asked.load(SeqCst), before, "it was asked for this");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_peer_is_asked_when_its_events_do_not_tell_enough() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        // A window that nobody has heard of.
        let tree = WorkspaceTreeService::new(pair.owner.store.clone());
        let before = pair.asked.load(SeqCst);
        tree.create_window("s", "w2", "two", "p2")?;
        pair.told().await?;
        assert!(pair.asked.load(SeqCst) > before);
        assert_eq!(pair.seen().await?.len(), pair.owner_panes().await?);

        // Conversation that ended: the shell has another directory and title.
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        pair.record.active = false;
        let before = pair.asked.load(SeqCst);
        SessionService::new(pair.owner.store.clone()).upsert(&pair.record)?;
        pair.told().await?;
        assert!(pair.asked.load(SeqCst) > before);
        pair.compare("the agent has ended").await?;
        assert_eq!(pair.seen().await?[0].provider, AgentProvider::Shell);
        Ok(())
    }

    #[tokio::test]
    async fn an_agent_that_sleeps_is_seen_from_another_machine() -> Result<()> {
        use axon_dispatch::sleep::{Bedtime, SleepService};
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        let tree = WorkspaceTreeService::new(pair.owner.store.clone());
        let sleep = SleepService::new(pair.owner.store.clone());
        pair.record.native_session_id = "talk".into();
        pair.record.state_known = true;
        pair.record.session.status = SessionStatus::Idle;
        SessionService::new(pair.owner.store.clone()).upsert(&pair.record)?;
        let key: PaneKey = pair.record.pane_key.parse()?;
        // A client that only follows the events, here and there, knows it as well.
        let told = |store: &axon_dispatch::Store| -> Result<Value> {
            let mut last = Value::Null;
            for event in store.events_after(0, 1000)?.events {
                match event.event_type.as_str() {
                    "pane.sleep" => last = event.payload["sleep"].clone(),
                    "topology.delta" => {
                        for pane in event.payload["upsertedPanes"]
                            .as_array()
                            .into_iter()
                            .flatten()
                        {
                            last = pane["sleep"].clone();
                        }
                    }
                    _ => {}
                }
            }
            Ok(last)
        };
        let state = async || -> Result<Option<String>> {
            let panes = pair.seen().await?;
            assert_eq!(panes.len(), 1);
            for store in [&pair.owner.store, &pair.gateway.store] {
                assert_eq!(told(store)?, json!(panes[0].sleep));
            }
            Ok(panes[0].sleep.as_ref().map(|sleep| sleep.state.clone()))
        };
        let bed = Bedtime {
            pane: (tree.snapshot()?.pane_instances.pop()).context("no pane")?,
            session_id: pair.record.session.id.clone(),
            run_id: pair.record.run_id.clone(),
            launch: Default::default(),
            cwd: "/w/project".into(),
            screen: "last words".into(),
            cols: 80,
            rows: 24,
        };
        for stays in [true, false] {
            let slept = sleep.begin(&bed, 1000, axon_dispatch::sleep::Wish::Asked)?;
            assert!(slept.is_ok(), "{slept:?}");
            pair.compare("it ends").await?;
            assert_eq!(state().await?.as_deref(), Some("ending"));
            if stays {
                sleep.stay(&key, &bed.pane.instance_id)?;
                pair.compare("it stays").await?;
                assert_eq!(state().await?, None);
            }
        }
        tree.record_exit(&ShimExitRecord {
            pane_id: "p".into(),
            instance_id: bed.pane.instance_id.clone(),
            exit_code: Some(0),
            exit_reason: "exited".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        })?;
        pair.compare("it sleeps").await?;
        assert_eq!(state().await?.as_deref(), Some("asleep"));
        let (_, pane) = sleep.wake(&key)?.context("it does not sleep")?;
        pair.compare("it wakes up").await?;
        assert_eq!(state().await?.as_deref(), Some("waking"));
        sleep.fail(&key, &pane.instance_id, "no", None)?;
        pair.compare("it cannot").await?;
        assert_eq!(state().await?.as_deref(), Some("failed"));
        let (_, pane) = sleep.wake(&key)?.context("it does not sleep")?;
        let pid = pair.program.id();
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p".into(),
            instance_id: pane.instance_id.clone(),
            child_pid: pid,
            child_start_time: axon_mux::proc::read_start_time(pid).context("no start time")?,
            control_gen: 1,
            output_offset: 0,
        })?;
        pair.compare("it is there").await?;
        assert_eq!(state().await?.as_deref(), Some("waking"));
        assert!(sleep.is_up(&key, &pane.instance_id)?);
        pair.compare("it is awake").await?;
        assert_eq!(state().await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn the_end_of_a_session_reaches_another_machine() -> Result<()> {
        async fn names(gateway: &Mesh) -> Result<Vec<String>> {
            let mut sessions = gateway.aggregate_topology().await?.sessions;
            sessions.retain(|s| s.host_id == "owner");
            Ok(sessions.into_iter().map(|s| s.name).collect())
        }
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        assert_eq!(names(&pair.gateway).await?, ["default"]);
        let tree = WorkspaceTreeService::new(pair.owner.store.clone());
        let revision = tree.snapshot()?.windows[0].revision;
        let pane = tree.close_window("w", revision)?.remove(0);
        pair.told().await?;
        let kept = || pair.gateway.topologies.lock().unwrap()["owner"].clone();
        // Until its program has ended, a window stays for others, and so does the
        // session: never one without the other.
        assert_eq!(kept().sessions.len(), kept().windows.len());
        tree.record_exit(&ShimExitRecord {
            pane_id: "p".into(),
            instance_id: pane.instance_id,
            exit_code: Some(0),
            exit_reason: "exited".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        })?;
        pair.told().await?;
        // Before a client asks for anything.
        assert!(kept().sessions.is_empty(), "{:?}", kept().sessions);
        // The last known panes do not bring it back when the peer goes away.
        pair.sleeps.store(true, SeqCst);
        pair.gateway.unfollow("owner");
        assert!(names(&pair.gateway).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn only_events_that_are_understood_keep_an_answer() -> Result<()> {
        let pair = Pair::new().await?;
        let gateway = &pair.gateway;
        let key = &pair.record.pane_key;
        let event = |seq, kind: &str, payload| EventEnvelope {
            seq,
            ts: chrono::Utc::now(),
            event_type: kind.into(),
            session_id: None,
            payload,
        };
        let state = |more: Value| {
            let mut state = json!({"paneKey": key, "provider": "claude", "state": "running",
                "unreadDone": false, "hookMsg": "", "updatedAt": chrono::Utc::now()});
            let state_fields = state.as_object_mut().unwrap();
            state_fields.extend(more.as_object().unwrap().clone());
            state
        };
        let current = state(json!({"doneRev": 4, "readThrough": 4}));
        let mut other_agent = current.clone();
        other_agent["provider"] = json!("codex");
        let cases = [
            ("timeline.append", json!({}), true),
            ("pane.state", current.clone(), true),
            // From a peer that is still to be updated.
            ("pane.state", state(json!({})), false),
            // An agent has just started, or ended.
            ("pane.state", other_agent, false),
            ("pane.layout", json!({"hostId": "owner"}), false),
            ("question.resolved", json!({}), false),
            ("something.new", json!({}), false),
            (
                "topology.delta",
                json!({"upsertedPanes": [], "removedPaneKeys": [key],
                "reason": "pane_closed"}),
                false,
            ),
        ];
        for (kind, payload, is_kept) in cases {
            let view = gateway.fetch_topology("owner", false).await?;
            let host = &view.hosts[0];
            let next = HostCursor {
                log_epoch: host.log_epoch,
                seq: host.latest_seq + 1,
            };
            assert!(gateway.followed_topology("owner").is_some(), "{kind}");
            let asked = gateway.expect_events("owner", next);
            // Clients may know the event already.
            assert!(gateway.followed_topology("owner").is_none(), "{kind}");
            let events = [event(next.seq, kind, payload)];
            gateway.follow_events("owner", None, next, &events, asked);
            let view = gateway.followed_topology("owner");
            assert_eq!(view.is_some(), is_kept, "{kind}");
            if let Some(view) = view {
                assert_eq!(view.cursors["owner"], next);
            }
            // The next answer is older than what the clients know, until the
            // owner has got there.
            gateway.fetch_topology("owner", false).await?;
            assert_eq!(gateway.followed_topology("owner").is_some(), is_kept);
            gateway.followed.lock().unwrap().clear();
            gateway.topologies.lock().unwrap().clear();
        }

        gateway.fetch_topology("owner", false).await?;
        {
            let mut followed = gateway.followed.lock().unwrap();
            let entry = followed.get_mut("owner").context("not followed")?;
            entry.asked = entry.asked.and_then(|at| at.checked_sub(FRESH));
        }
        assert!(gateway.followed_topology("owner").is_none(), "too old");

        gateway.fetch_topology("owner", false).await?;
        assert!(gateway.followed_topology("owner").is_some());
        pair.tasks[0].abort();
        gateway.fetch_topology("owner", false).await?;
        assert!(gateway.followed_topology("owner").is_none(), "offline");
        Ok(())
    }

    #[tokio::test]
    async fn an_answer_that_misses_events_does_not_serve() -> Result<()> {
        let pair = Pair::new().await?;
        let gateway = &pair.gateway;
        let state = |seq, done: Value| EventEnvelope {
            seq,
            ts: chrono::Utc::now(),
            event_type: "pane.state".into(),
            session_id: None,
            payload: json!({"paneKey": pair.record.pane_key, "provider": "claude",
                "state": "running", "unreadDone": false, "hookMsg": "", "doneRev": done,
                "readThrough": 0, "updatedAt": chrono::Utc::now()}),
        };
        let view = gateway.fetch_topology("owner", false).await?;
        let (epoch, seq) = (view.hosts[0].log_epoch, view.latest_seq);
        let at = |seq| HostCursor {
            log_epoch: epoch,
            seq,
        };
        let done = || gateway.topologies.lock().unwrap()["owner"].panes[0].done_rev;

        // The events before this one are not in the answer.
        let asked = gateway.expect_events("owner", at(seq + 9));
        let event = [state(seq + 9, json!(7))];
        gateway.follow_events("owner", Some(at(seq + 8)), at(seq + 9), &event, asked);
        assert!(gateway.followed_topology("owner").is_none());
        assert_eq!(done(), 0);
        // They are not in this one either.
        gateway.fetch_topology("owner", false).await?;
        assert!(gateway.followed_topology("owner").is_none());

        // An answer from before the log began anew comes late.
        gateway.followed.lock().unwrap().clear();
        gateway.expect_events(
            "owner",
            HostCursor {
                log_epoch: epoch + 1,
                seq: 1,
            },
        );
        gateway.topologies.lock().unwrap().clear();
        gateway.fetch_topology("owner", false).await?;
        assert!(gateway.followed_topology("owner").is_none());

        // Only the first one of two is understood.
        gateway.followed.lock().unwrap().clear();
        gateway.fetch_topology("owner", false).await?;
        assert!(gateway.followed_topology("owner").is_some());
        let asked = gateway.expect_events("owner", at(seq + 2));
        let events = [state(seq + 1, json!(7)), state(seq + 2, Value::Null)];
        gateway.follow_events("owner", Some(at(seq)), at(seq + 2), &events, asked);
        assert!(gateway.followed_topology("owner").is_none());
        assert_eq!(done(), 0, "half of the events");
        Ok(())
    }

    /// Clients read on after `latest_seq`. What came before it has to be in the
    /// panes, or nobody ever tells them.
    async fn a_turn_ends_while_the_panes_are_read(is_followed: bool) -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        if !is_followed {
            pair.gateway.unfollow("owner");
        }
        // While this machine looks at its own panes, a turn ends on the
        // other one, whose panes may have been read by then.
        let mut late = pair.reporter();
        let (gateway, asked) = (pair.gateway.clone(), pair.asked.clone());
        let before = asked.load(SeqCst);
        let event = async move {
            if !is_followed {
                let is_asked = async {
                    while asked.load(SeqCst) == before {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                };
                let _ = timeout(Duration::from_millis(500), is_asked).await;
            }
            late.turn(SessionStatus::Idle, true).unwrap();
            late.told(&gateway).await.unwrap();
        };
        let point = "the panes of this machine";
        (pair.gateway.pauses.lock().unwrap()).insert(point, Box::pin(event));

        let view = pair.gateway.aggregate_topology().await?;
        let events = pair.gateway.store.events_after(0, 1000)?.events;
        let known = events.iter().filter(|e| e.seq <= view.latest_seq);
        let done = known.filter_map(|e| e.payload["doneRev"].as_u64()).max();
        assert_eq!(done, Some(1), "the event is part of the answer");
        let key = pair.record.pane_key.parse()?;
        let pane = view.panes.iter().find(|p| p.key == key);
        assert_eq!(pane.context("no pane")?.done_rev, 1);
        Ok(())
    }

    #[tokio::test]
    async fn followed_panes_are_never_older_than_the_number_of_the_answer() -> Result<()> {
        a_turn_ends_while_the_panes_are_read(true).await
    }

    #[tokio::test]
    async fn panes_that_were_asked_for_are_never_older_than_the_number_either() -> Result<()> {
        a_turn_ends_while_the_panes_are_read(false).await
    }

    /// Nobody asks for the panes, and then the peer goes away.
    async fn the_last_known_panes(before: impl AsyncFn(&Pair) -> Result<()>) -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        pair.gateway.unfollow("owner");
        before(&pair).await?;
        pair.told().await?;
        pair.turn(SessionStatus::Idle, true)?;
        pair.told().await?;
        pair.sleeps.store(true, SeqCst);
        pair.gateway.unfollow("owner");
        let view = pair.gateway.aggregate_topology().await?;
        let host = view.hosts.iter().find(|h| h.id == "owner");
        assert!(!host.context("no host")?.online);
        let pane = view.panes.iter().find(|p| p.key.node_id() == "owner");
        assert_eq!(pane.context("no pane")?.done_rev, 1);
        Ok(())
    }

    #[tokio::test]
    async fn the_last_known_panes_of_a_peer_have_all_that_it_told() -> Result<()> {
        the_last_known_panes(async |_| Ok(())).await
    }

    #[tokio::test]
    async fn events_that_do_not_tell_enough_do_not_stop_the_later_ones() -> Result<()> {
        the_last_known_panes(async |pair| {
            let store = &pair.owner.store;
            for kind in ["something.new", "question.resolved"] {
                store.append_event(kind, None, json!({}))?;
                pair.told().await?;
            }
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn the_panes_change_together_with_the_number() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        pair.gateway.unfollow("owner");
        let gateway = pair.gateway.clone();
        let next = gateway
            .store
            .projected_cursor("owner")?
            .context("no cursor")?;
        let kept = CachedBootstrap {
            response: Default::default(),
            log_epoch: next.log_epoch,
            boot_id: String::new(),
            event_seq: next.seq,
            topology_seq: next.seq,
            answered: chrono::Utc::now(),
        };
        {
            let mut all = gateway.bootstraps.lock().unwrap();
            all.kept.insert("owner".into(), kept);
        }
        let turns = async {
            for _ in 0..100 {
                pair.turn(SessionStatus::Idle, true)?;
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            pair.told().await
        };
        // What a request does whose peer does not answer.
        let looks = async {
            loop {
                let look = gateway.db(|m| {
                    let known = m.store.projected_cursor("owner")?.map(|c| c.seq);
                    let panes = m.topologies.lock().unwrap()["owner"].latest_seq;
                    let sessions = m.bootstraps.lock().unwrap().kept["owner"].event_seq;
                    Ok((known, panes, sessions))
                });
                let (known, panes, sessions) = look.await?;
                assert!(Some(panes) >= known, "{panes} is older than {known:?}");
                assert!(Some(sessions) >= known, "{sessions}, not {known:?}");
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            result = turns => result,
            result = looks => result,
        }
    }

    #[tokio::test]
    async fn who_changes_something_at_a_peer_sees_it_at_once() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.turn(SessionStatus::Idle, true)?;
        pair.follow().await?;
        assert!(pair.seen().await?[0].unread_done);
        // From now on no event comes in.
        for task in &pair.tasks[1..] {
            task.abort();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let asked = Instant::now();
        let path = format!("/peer/v1/panes/{}/read", pair.record.pane_key);
        let read = json!({"readThrough": 1});
        pair.gateway.post::<Value>("owner", &path, &read).await?;
        let late = pair.gateway.topologies.lock().unwrap()["owner"].clone();
        let seq = late.latest_seq;
        // This request was on its way before.
        pair.gateway.follow_answer("owner", asked, || late, seq);
        assert!(!pair.seen().await?[0].unread_done);

        // The other way that a request of a client takes to a peer.
        assert!(pair.gateway.followed_topology("owner").is_some());
        let request = Request::patch(format!("/sessions/{}", pair.record.session.id))
            .header("content-type", "application/json")
            .body(json!({"title": "Another"}).to_string().into())?;
        let answer = crate::rest::relay(&pair.gateway, "owner", request).await;
        let answer = answer.map_err(|_| anyhow::anyhow!("not relayed"))?;
        assert!(answer.status().is_success(), "{}", answer.status());
        assert_eq!(pair.seen().await?[0].title, "Another");
        Ok(())
    }

    #[tokio::test]
    async fn what_daemons_tell_each_other_does_not_make_them_ask() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        for path in NO_CHANGE {
            let path = format!("{path}?bootId=1");
            pair.gateway.has_changed("owner", &Method::POST, &path);
        }
        pair.gateway
            .has_changed("owner", &Method::GET, "/peer/v1/panes");
        assert!(pair.gateway.followed_topology("owner").is_some());
        Ok(())
    }

    #[tokio::test]
    async fn another_program_in_front_reaches_the_clients_of_another_machine() -> Result<()> {
        let mut pair = Pair::new().await?;
        pair.project();
        pair.owner.scan_once().await?;
        pair.follow().await?;
        let command = || {
            let view = pair.gateway.followed_topology("owner")?;
            Some(view.panes[0].fg_command.clone())
        };
        assert_eq!(command().as_deref(), Some("bash"));
        let mut line = pair.program.stdin.take().context("no input")?;
        writeln!(line, "exec sleep 60")?;
        let pid = pair.program.id();
        let is_there = async {
            let command = || {
                let all = axon_mux::proc::ProcessSnapshot::capture().unwrap();
                all.get(pid).map(|p| p.comm.clone())
            };
            while command().as_deref() != Some("sleep") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // A snapshot of the processes is used again for a while.
            tokio::time::sleep(Duration::from_millis(400)).await;
        };
        timeout(Duration::from_secs(5), is_there).await?;
        let before = pair.asked.load(SeqCst);
        pair.owner.shown.lock().unwrap().pass_pause();
        pair.owner.scan_once().await?;
        let is_told = async {
            while command().as_deref() != Some("sleep") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(Duration::from_secs(3), is_told).await?;
        assert_eq!(pair.asked.load(SeqCst), before, "it was asked for this");
        Ok(())
    }

    #[test]
    fn a_window_with_another_name_is_a_change_of_the_layout() -> Result<()> {
        let pane = |name: &str| -> Result<PaneSummary> {
            Ok(serde_json::from_value(json!({
                "key":"owner:p","backend":"native","paneId":"p","session":"s","windowId":"w",
                "windowIndex":0,"windowName":name,"paneIndex":0,"windowPaneCount":1,"panePid":1,
                "paneTty":"","fgCommand":name,"cwd":"","title":"","provider":"shell",
                "state":"idle","unreadDone":false,"doneRev":0,"readThrough":0,"hookMsg":"",
                "displayName":"","dirName":"","summary":"","ctxPct":0,"modelId":"",
                "modelLabel":"","quotaText":"","quotaPct":0,"pinned":false,"attached":false,
            }))?)
        };
        let view = TopologyResponse {
            panes: vec![pane("one")?],
            ..Default::default()
        };
        let delta = |pane| TopologyDeltaEvent {
            upserted_panes: vec![pane],
            removed_pane_keys: vec![],
            reason: String::new(),
        };
        let mut same_name = pane("two")?;
        same_name.window_name = "one".into();
        assert!(changes_no_layout(&view, &delta(same_name)));
        // The windows have it as well, and are not in the event.
        assert!(!changes_no_layout(&view, &delta(pane("two")?)));
        Ok(())
    }

    #[tokio::test]
    async fn a_peer_that_falls_silent_is_noticed_and_comes_back() -> Result<()> {
        const SILENCE: Duration = Duration::from_millis(400);
        const PATIENCE: Duration = Duration::from_millis(200);
        let mut pair = Pair::new().await?;
        pair.project();
        pair.follow().await?;
        let gateway = pair.gateway.clone();
        pair.tasks.push(tokio::spawn(async move {
            gateway.watch_peer("owner", SILENCE, PATIENCE).await
        }));
        let is_online = || {
            let views = pair.gateway.topologies.lock().unwrap();
            views["owner"].hosts[0].online
        };
        let until = async |online| {
            let start = Instant::now();
            let wait = async {
                while is_online() != online {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            timeout(Duration::from_secs(8), wait).await?;
            anyhow::Ok(start.elapsed())
        };
        tokio::time::sleep(SILENCE * 3).await;
        assert!(is_online(), "it is quiet, but it answers");
        let health = pair.health.clone();
        let stays = async |time| {
            let end = Instant::now() + time;
            while Instant::now() < end {
                assert!(is_online(), "a short loss is reported");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let asked = async |more| {
            let goal = health.asked.load(SeqCst) + more;
            while health.asked.load(SeqCst) < goal {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        // One lost request.
        health.to_lose.store(1, SeqCst);
        timeout(SILENCE * 5, asked(1)).await?;
        stays(SILENCE * 2).await;
        assert!(health.to_lose.load(SeqCst) <= 0);
        // For a moment there is no way to it, so a request fails at once.
        health.is_refused.store(true, SeqCst);
        timeout(SILENCE * 5, asked(1)).await?;
        stays(PATIENCE / 2).await;
        health.is_refused.store(false, SeqCst);
        stays(SILENCE * 2).await;

        let before = health.asked.load(SeqCst);
        pair.sleeps.store(true, SeqCst);
        let time = until(false).await?;
        assert!(health.asked.load(SeqCst) >= before + 2);
        assert!(time < SILENCE + PATIENCE * 6, "{time:?}");
        assert!(pair.gateway.followed_topology("owner").is_none());
        pair.sleeps.store(false, SeqCst);
        until(true).await?;
        Ok(())
    }
}
