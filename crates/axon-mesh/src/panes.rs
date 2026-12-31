use crate::{Api, Mesh, auth::Sender, headless::Caller};
use anyhow::{Context, Result, bail, ensure};
use axon_dispatch::{
    Error, ReadStateService, WorkspaceTreeService,
    read_state::PaneMeta,
    tree::{PaneInstance, WindowRecord},
};
use axon_mux::{Mux, SpawnRequest};
use axon_proto::{
    address::{PaneKey, validate_id, validate_node_name},
    layout::SplitAxis,
    topology::{KillPaneRequest, PaneBackend, SessionSummary, SplitPaneRequest},
    v2::{PaneLifecycleState as Life, ShimExitRecord},
};
use axum::{
    Extension, Json,
    extract::{Path, State},
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt, time::Duration};
use uuid::Uuid;

/// Distinguishes pane creation failures that definitely happened before the
/// child command could start (`NotCreated`) from failures during or after
/// `mux.spawn_pane` (`Uncertain`), so `axon wrap --fallback` never re-runs the
/// user's command when a shim/process may already be starting or running.
#[derive(Debug)]
pub(crate) enum CreateFailure {
    NotCreated(anyhow::Error),
    Uncertain {
        status: http::StatusCode,
        source: anyhow::Error,
    },
}

impl fmt::Display for CreateFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotCreated(err) => fmt::Display::fmt(err, f),
            Self::Uncertain { source, .. } => fmt::Display::fmt(source, f),
        }
    }
}

impl std::error::Error for CreateFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::NotCreated(err) | Self::Uncertain { source: err, .. } => Some(err.as_ref()),
        }
    }
}

fn not_created(err: impl Into<anyhow::Error>) -> anyhow::Error {
    anyhow::Error::new(CreateFailure::NotCreated(err.into()))
}

fn uncertain(status: http::StatusCode, err: impl Into<anyhow::Error>) -> anyhow::Error {
    anyhow::Error::new(CreateFailure::Uncertain {
        status,
        source: err.into(),
    })
}

#[derive(Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    session: Option<String>,
    window: Option<String>,
    #[serde(alias = "displayName", alias = "customName")]
    name: Option<String>,
    cwd: Option<String>,
    #[serde(alias = "cmd")]
    command: Option<String>,
    argv: Option<Vec<String>>,
    #[serde(skip)]
    env: BTreeMap<String, String>,
    parent_pane_key: Option<PaneKey>,
}

pub(super) enum Destination {
    Legacy,
    Session(String),
    Window(String),
    Named {
        name: String,
        create: bool,
    },
    /// The session with this ID, or if it has no windows any more, one with
    /// this name.
    Remembered {
        id: String,
        name: String,
    },
    Split(PaneKey, SplitAxis),
}

impl Create {
    fn display_name(&self) -> Result<Option<String>> {
        let Some(raw) = self.name.as_deref() else {
            return Ok(None);
        };
        let name = trimmed_name(raw)?;
        axon_dispatch::read_state::validate_display_name(name)?;
        Ok(Some(name.to_owned()))
    }

    pub(super) fn window(
        window: Option<String>,
        command: Option<String>,
        cwd: Option<String>,
        parent_pane_key: Option<PaneKey>,
    ) -> Self {
        Self {
            window,
            command,
            cwd,
            parent_pane_key,
            ..Self::default()
        }
    }

    /// With the arguments as they are, instead of a line for `/bin/sh`.
    pub(super) fn started(
        window: String,
        argv: Vec<String>,
        env: BTreeMap<String, String>,
        cwd: String,
        parent_pane_key: Option<PaneKey>,
    ) -> Self {
        Self {
            window: Some(window),
            argv: Some(argv),
            env,
            cwd: Some(cwd),
            parent_pane_key,
            ..Self::default()
        }
    }

    pub(super) fn restored(
        window: Option<String>,
        argv: Vec<String>,
        env: BTreeMap<String, String>,
        cwd: Option<String>,
    ) -> Self {
        Self {
            window,
            argv: Some(argv),
            env,
            cwd,
            ..Self::default()
        }
    }
}

/// A blank command means the default shell. `sh -c ""` would exit at once and
/// close the new window.
fn launch_argv(argv: Option<Vec<String>>, command: Option<String>) -> Result<Vec<String>> {
    match (argv, command.filter(|cmd| !cmd.trim().is_empty())) {
        (Some(args), None) if !args.is_empty() => Ok(args),
        (None, Some(cmd)) => Ok(vec!["/bin/sh".into(), "-c".into(), cmd]),
        (None, None) => Ok(vec![
            std::env::var("SHELL").unwrap_or_else(|_| "/bin/sh".into()),
        ]),
        _ => bail!("choose argv or command"),
    }
}

pub(super) fn trimmed_name(raw: &str) -> Result<&str> {
    // Check the original input so trimming cannot hide a tab or newline.
    ensure!(!raw.chars().any(char::is_control), "invalid workspace name");
    let name = raw.trim();
    ensure!(!name.is_empty(), "invalid workspace name");
    Ok(name)
}

/// The ID to open a window in, with a name if the session is new.
type SessionChoice = (String, Option<String>);

/// `closed` are those that went with their last window, the latest first. One of them
/// comes back under its name, so that templates and clients that remember its ID still
/// mean the right one.
fn session_without_windows(
    sessions: &[SessionSummary],
    closed: &[SessionSummary],
    name: String,
) -> SessionChoice {
    let waiting = sessions.iter().filter(|s| s.window_count == 0);
    match waiting.chain(closed).find(|s| s.name == name) {
        Some(session) => (session.session_id.clone(), None),
        None => (Uuid::new_v4().to_string(), Some(name)),
    }
}

fn legacy_session(
    sessions: &[SessionSummary],
    closed: &[SessionSummary],
    raw: Option<&str>,
) -> Result<SessionChoice> {
    let name = trimmed_name(raw.unwrap_or("default"))?;
    if let Some(existing) = sessions
        .iter()
        .find(|s| s.session_id == name)
        .or_else(|| {
            sessions
                .iter()
                .find(|s| s.name == name && s.window_count > 0)
        })
        .or_else(|| sessions.iter().find(|s| s.name == name))
    {
        return Ok((existing.session_id.clone(), None));
    }
    // Nobody gives a session such a name: it is the ID of one that was there.
    if Uuid::parse_str(name).is_ok() && closed.iter().any(|s| s.session_id == name) {
        return remembered_session(sessions, closed, name.to_owned(), None);
    }
    let (id, new) = session_without_windows(sessions, closed, name.to_owned());
    // Its name is a handy ID for a new one, unless a renamed one has that.
    let is_free = validate_id(name).is_ok() && !closed.iter().any(|s| s.session_id == name);
    Ok(match new {
        Some(name) if is_free => (name.clone(), Some(name)),
        new => (id, new),
    })
}

/// Its ID counts while it has windows. Without any it is only used again if no other
/// one has taken its name. Without `name` somebody has chosen the ID itself: then it
/// counts while the session is listed, and a closed one tells its name.
fn remembered_session(
    sessions: &[SessionSummary],
    closed: &[SessionSummary],
    id: String,
    name: Option<String>,
) -> Result<SessionChoice> {
    let old = sessions.iter().chain(closed).find(|s| s.session_id == id);
    let is_chosen = name.is_none() && sessions.iter().any(|s| s.session_id == id);
    if is_chosen || old.is_some_and(|s| s.window_count > 0) {
        return Ok((id, None));
    }
    let is_named = name.is_some();
    let Some(name) = name.or_else(|| old.map(|s| s.name.clone())) else {
        return Err(Error::NotFound.into());
    };
    let mut live = sessions
        .iter()
        .filter(|s| s.window_count > 0 && s.name == name);
    match (live.next(), live.next(), old) {
        (Some(session), None, _) => Ok((session.session_id.clone(), None)),
        (Some(_), Some(_), _) if is_named => {
            Err(Error::Conflict("several sessions have the name of the one to use").into())
        }
        (_, _, Some(_)) => Ok((id, None)),
        (_, _, None) => Ok(session_without_windows(sessions, closed, name)),
    }
}

pub(super) fn meta(p: &PaneMeta) -> Value {
    let mut value = json!({
        "paneKey": p.pane_key, "doneRev": p.done_rev, "readThrough": p.read_through,
        "unreadDone": p.unread_done(), "pinned": p.pinned, "customName": p.custom_name,
        "metaVersion": p.meta_version, "pinVersion": p.pin_version, "nameVersion": p.name_version
    });
    if let Some(parent) = &p.parent_pane_key {
        value["parentPaneKey"] = json!(parent);
    }
    value
}

impl Mesh {
    pub(crate) async fn live_pane(&self, key: &PaneKey) -> Result<PaneInstance> {
        let key = key.clone();
        self.db(move |m| m.lookup(&key)).await
    }
    pub(crate) async fn pane_state(&self, key: &PaneKey) -> Result<Option<PaneInstance>> {
        let key = key.clone();
        self.db(move |m| {
            Ok(WorkspaceTreeService::new(m.store.clone())
                .snapshot()?
                .pane_instances
                .into_iter()
                .find(|p| p.pane_key == key && p.lifecycle_state != Life::Exited))
        })
        .await
    }
    /// The pane, also if its agent sleeps. It has no process then.
    pub(super) fn place(&self, key: &PaneKey) -> Result<PaneInstance> {
        let sleeper = axon_dispatch::SleepService::new(self.store.clone()).get(key)?;
        match sleeper {
            Some(row) => Ok(WorkspaceTreeService::new(self.store.clone())
                .instance(&row.instance_id.parse()?)?)
            .map(|pane| PaneInstance {
                window_id: row.window_id,
                ..pane
            }),
            None => self.lookup(key),
        }
    }
    pub(super) fn lookup(&self, key: &PaneKey) -> Result<PaneInstance> {
        WorkspaceTreeService::new(self.store.clone())
            .snapshot()?
            .pane_instances
            .into_iter()
            .find(|p| p.pane_key == *key && p.lifecycle_state == Life::Live)
            .ok_or(Error::NotFound.into())
    }
    pub(crate) fn caller_pane_sync(
        &self,
        pid: u32,
        include_creating: bool,
    ) -> Result<Option<PaneInstance>> {
        // A daemon that was started inside a pane makes that pane an ancestor
        // of every worker. Their hooks and commands do not belong to it.
        if self.caller_is_worker(pid)? {
            return Ok(None);
        }
        let (ancestors, sid) = axon_mux::process_ancestors(pid);
        let panes = WorkspaceTreeService::new(self.store.clone())
            .snapshot()?
            .pane_instances;
        let boot = axon_mux::boot_id();
        Ok(match_caller_pane(
            &panes,
            &boot,
            &ancestors,
            sid,
            include_creating,
            axon_mux::read_start_time,
        ))
    }
    /// The live pane that the process runs in. A pane starts its command before
    /// the daemon has stored which process that is, so this waits for panes that
    /// are being created.
    pub(crate) async fn caller_pane(&self, pid: u32) -> Result<Option<PaneInstance>> {
        let (pane, is_creating) = self
            .db(move |m| {
                // First, so that none can become live in between unseen.
                let is_creating = WorkspaceTreeService::new(m.store.clone())
                    .snapshot()?
                    .pane_instances
                    .iter()
                    .any(|p| p.lifecycle_state == Life::Creating);
                Ok((m.caller_pane_sync(pid, false)?, is_creating))
            })
            .await?;
        if pane.is_some() || !is_creating {
            return Ok(pane);
        }
        drop(self.lifecycle.lock().await);
        self.db(move |m| m.caller_pane_sync(pid, false)).await
    }
    pub(super) fn window(&self, key: &PaneKey) -> Result<WindowRecord> {
        let id = self.place(key)?.window_id;
        WorkspaceTreeService::new(self.store.clone())
            .snapshot()?
            .windows
            .into_iter()
            .find(|w| w.summary.window_id == id)
            .context("missing window")
    }
    pub(super) async fn spawn(&self, req: Create, destination: Destination) -> Result<Value> {
        self.spawn_with_pane_id(req, destination, None).await
    }

    pub(super) async fn spawn_with_pane_id(
        &self,
        req: Create,
        destination: Destination,
        preferred_pane_id: Option<String>,
    ) -> Result<Value> {
        let display_name = req.display_name().map_err(not_created)?;
        let parent_pane_key = req.parent_pane_key;
        let window_name = req.window.or_else(|| display_name.clone());
        let command = match req.command {
            Some(command) => Some(crate::own_codex::resume_command(command).await),
            None => None,
        };
        let argv = launch_argv(req.argv, command).map_err(not_created)?;
        if argv[0].is_empty() || argv.iter().any(|arg| arg.contains('\0')) {
            return Err(not_created(anyhow::anyhow!("invalid argv")));
        }
        let fallback_pane_id = format!("p-{}", &Uuid::new_v4().simple().to_string()[..16]);
        let _guard = self.lifecycle.lock().await;
        let (intent, mut launch, session_id) = self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                let pane_id = match preferred_pane_id {
                    Some(id)
                        if validate_id(&id).is_ok()
                            && !tree
                                .snapshot()?
                                .pane_instances
                                .iter()
                                .any(|p| p.pane_key.pane_id() == id) =>
                    {
                        id
                    }
                    _ => fallback_pane_id,
                };
                let mut launch = SpawnRequest::new(pane_id, argv);
                launch.env = req.env;
                if let Some(cwd) = req.cwd {
                    let path = std::path::PathBuf::from(crate::expand(&cwd)?);
                    ensure!(path.is_dir(), "invalid working directory");
                    launch.cwd = Some(path);
                }
                let (intent, session_id) = if let Destination::Split(key, axis) = destination {
                    let w = m.window(&key)?;
                    let intent = tree.split_pane(
                        &w.summary.window_id,
                        w.revision,
                        key.pane_id(),
                        &launch.pane_id,
                        axis,
                        0.5,
                    )?;
                    (intent, w.summary.session_id)
                } else {
                    let mut window = window_name.as_deref().unwrap_or(&launch.pane_id);
                    let snapshot = tree.snapshot()?;
                    let (sessions, closed) = (&snapshot.sessions, &tree.closed_sessions()?);
                    let (session, name) = match destination {
                        Destination::Session(name) => {
                            session_without_windows(sessions, closed, name)
                        }
                        Destination::Window(id) => remembered_session(sessions, closed, id, None)?,
                        Destination::Named { name, create } => {
                            // Resolve names under the same lifecycle lock as the
                            // launch. The native API permits duplicate names.
                            match (crate::compat::named_session(&snapshot, &name)?, create) {
                                (Some(_), true) => {
                                    return Err(Error::Conflict("session already exists").into());
                                }
                                (Some(id), false) => (id, None),
                                (None, true) => session_without_windows(sessions, closed, name),
                                (None, false) => return Err(Error::NotFound.into()),
                            }
                        }
                        Destination::Legacy => {
                            window = trimmed_name(window)?;
                            legacy_session(sessions, closed, req.session.as_deref())?
                        }
                        Destination::Remembered { id, name } => {
                            remembered_session(sessions, closed, id, Some(name))?
                        }
                        Destination::Split(..) => unreachable!(),
                    };
                    let intent = tree.create_initial_window(
                        &session,
                        name.as_deref(),
                        &Uuid::new_v4().to_string(),
                        window,
                        &launch.pane_id,
                        (launch.cols, launch.rows),
                    )?;
                    (intent, session)
                };
                Ok((intent, launch, session_id))
            })
            .await
            .map_err(not_created)?;
        launch.instance_id = intent.instance_id.clone();
        let id = &intent.instance_id;
        let pane = intent.pane_key.pane_id();
        let hello = self.start(launch).await?;
        let result = self
            .db(move |m| {
                let p = WorkspaceTreeService::new(m.store.clone()).mark_live(&hello)?;
                ensure!(p.lifecycle_state == Life::Live, "pane already closing");
                let mut value = json!(p);
                value["sessionId"] = json!(session_id);
                if display_name.is_some() || parent_pane_key.is_some() {
                    let metadata = ReadStateService::new(m.store.clone());
                    let updated =
                        metadata.set_initial_meta(&p.pane_key, display_name, parent_pane_key)?;
                    if let Some(name) = updated.custom_name {
                        value["displayName"] = json!(name);
                    }
                    if let Some(parent) = updated.parent_pane_key {
                        value["parentPaneKey"] = json!(parent);
                    }
                }
                Ok(value)
            })
            .await;
        if let Err(err) = result {
            let _ = self
                .mux
                .kill_pane_tree(pane, id, Duration::from_millis(300))
                .await;
            return Err(uncertain(http::StatusCode::INTERNAL_SERVER_ERROR, err));
        }
        result
    }
    /// Starts a launch that is reserved. The caller holds the lifecycle lock.
    pub(crate) async fn start(
        &self,
        launch: SpawnRequest,
    ) -> Result<axon_proto::v2::ShimHandshake> {
        let (pane, id) = (launch.pane_id.clone(), launch.instance_id.clone());
        let (pane, id) = (pane.as_str(), &id);
        match self.mux.spawn_pane(launch).await {
            Ok(h) => {
                axon_mux::ProcessSnapshot::invalidate_cache();
                Ok(h)
            }
            Err(e) => {
                let pre_exec_validation = matches!(
                    e,
                    axon_mux::MuxError::Address(_)
                        | axon_mux::MuxError::Layout(_)
                        | axon_mux::MuxError::NotStarted(_)
                );
                if pre_exec_validation {
                    let _ = self
                        .record_exit(ShimExitRecord {
                            pane_id: pane.into(),
                            instance_id: id.clone(),
                            exit_code: None,
                            exit_reason: "spawn_failed".into(),
                            exited_at: Utc::now(),
                            final_offset: 0,
                        })
                        .await;
                    return Err(not_created(e));
                }
                // Failure after exec can leave a live shim. Never fabricate
                // an exit for a matching launch or a startup timeout.
                let evidence = self
                    .mux
                    .reconcile_shims()
                    .await
                    .map_err(|err| uncertain(http::StatusCode::INTERNAL_SERVER_ERROR, err))?;
                if let Some(h) = evidence
                    .live
                    .iter()
                    .find(|h| &h.instance_id == id && h.pane_id == pane)
                {
                    Ok(h.clone())
                } else {
                    if let Some(exit) = evidence
                        .exits
                        .iter()
                        .find(|v| &v.instance_id == id && v.pane_id == pane)
                    {
                        let _ = self.record_exit(exit.clone()).await;
                        let _ = self.mux.ack_exit_record(pane, id).await;
                    } else if !matches!(e, axon_mux::MuxError::Timeout(_))
                        && !evidence
                            .isolated
                            .iter()
                            .any(|(p, _)| p.file_stem() == Some(pane.as_ref()))
                    {
                        let _ = self
                            .record_exit(ShimExitRecord {
                                pane_id: pane.into(),
                                instance_id: id.clone(),
                                exit_code: None,
                                exit_reason: "spawn_failed".into(),
                                exited_at: Utc::now(),
                                final_offset: 0,
                            })
                            .await;
                    }
                    let status = if matches!(e, axon_mux::MuxError::Timeout(_)) {
                        http::StatusCode::GATEWAY_TIMEOUT
                    } else {
                        http::StatusCode::INTERNAL_SERVER_ERROR
                    };
                    Err(uncertain(status, e))
                }
            }
        }
    }
    async fn record_exit(&self, exit: ShimExitRecord) -> Result<()> {
        self.db(move |m| {
            WorkspaceTreeService::new(m.store.clone()).record_exit(&exit)?;
            Ok(())
        })
        .await
    }
    pub(super) fn remote(&self, peer: Option<Extension<Sender>>, key: &PaneKey) -> Result<bool> {
        ensure!(key.backend() == PaneBackend::Native, "requires native pane");
        ensure!(
            !key.is_worker(),
            "not available for a headless worker, which has no terminal; use axon peek, axon dispatch or axon kill"
        );
        self.remote_host(peer, key.node_id())
    }
    pub(super) fn remote_host(&self, peer: Option<Extension<Sender>>, host: &str) -> Result<bool> {
        validate_node_name(host)?;
        let remote = host != self.store.owner();
        if remote && peer.is_some() {
            return Err(Error::Forbidden.into());
        }
        Ok(remote)
    }
}

pub(super) async fn create(
    State(m): State<Mesh>,
    caller: Caller,
    Json(req): Json<Create>,
) -> Api<Value> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    Ok(Json(
        tokio::spawn(async move { m.spawn(req, Destination::Legacy).await }).await??,
    ))
}
pub(super) async fn split(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    caller: Caller,
    Path(key): Path<PaneKey>,
    Json(req): Json<SplitPaneRequest>,
) -> Api<Value> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(key.node_id(), &format!("/peer/v1/panes/{key}/split"), &req)
                .await?,
        ));
    }
    Ok(Json(
        tokio::spawn(async move {
            let mut create = Create::window(None, req.command, req.cwd, req.parent_pane_key);
            create.name = req.display_name;
            m.spawn(create, Destination::Split(key, req.axis)).await
        })
        .await??,
    ))
}
pub(super) async fn kill(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
    Json(req): Json<KillPaneRequest>,
) -> Api<Value> {
    if !req.kill_tree {
        return Err(Error::Invalid("killTree must be true").into());
    }
    if key.is_worker() && !m.remote_host(peer.clone(), key.node_id())? {
        return Ok(Json(
            tokio::spawn(async move { m.stop_worker(key).await }).await??,
        ));
    }
    if key.is_worker() || m.remote(peer, &key)? {
        return Ok(Json(
            m.rpc(
                key.node_id(),
                http::Method::DELETE,
                &format!("/peer/v1/panes/{key}"),
                serde_json::to_vec(&req)?,
            )
            .await?,
        ));
    }
    tokio::spawn(close(m, key, false)).await?
}

pub(super) async fn close_split(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.rpc(
                key.node_id(),
                http::Method::DELETE,
                &format!("/peer/v1/panes/{key}/split"),
                vec![],
            )
            .await?,
        ));
    }
    tokio::spawn(close(m, key, true)).await?
}

pub(crate) async fn close(m: Mesh, key: PaneKey, split_only: bool) -> Api<Value> {
    close_checked(m, key, split_only, None).await
}

pub(crate) async fn close_checked(
    m: Mesh,
    key: PaneKey,
    split_only: bool,
    expected: Option<axon_dispatch::SessionRecord>,
) -> Api<Value> {
    let _guard = m.lifecycle.lock().await;
    let (pane, was_creating) = m
        .db(move |m| {
            let tree = WorkspaceTreeService::new(m.store.clone());
            if let Some(r) = expected {
                // Recheck under the lifecycle lock and the database permit,
                // immediately before marking this particular launch closing.
                let current =
                    axon_dispatch::SessionService::new(m.store.clone()).get(&r.session.id)?;
                if !current.is_some_and(|s| {
                    s.active && s.run_id == r.run_id && s.instance_id == r.instance_id
                }) || m.place(&key)?.instance_id.as_str() != r.instance_id
                {
                    return Err(Error::Conflict("session replaced").into());
                }
            }
            let snap = tree.snapshot()?;
            let live = snap
                .pane_instances
                .into_iter()
                .find(|p| p.pane_key == key && p.lifecycle_state != Life::Exited);
            let existing = match live {
                Some(pane) => pane,
                None if snap.sleepers.iter().any(|s| s.pane_key == key) => m.place(&key)?,
                None => return Err(Error::NotFound.into()),
            };
            let was_creating = existing.lifecycle_state == Life::Creating;
            let pane = if existing.lifecycle_state == Life::Closing {
                Some(existing)
            } else {
                let w = snap
                    .windows
                    .into_iter()
                    .find(|w| w.summary.window_id == existing.window_id)
                    .context("missing window")?;
                if w.summary.split_tree.pane_ids().len() == 1 {
                    if split_only {
                        return Err(Error::Conflict("last pane requires killTree").into());
                    }
                    tree.close_window(&w.summary.window_id, w.revision)?.pop()
                } else {
                    tree.close_pane(&w.summary.window_id, w.revision, key.pane_id())?
                }
            };
            let _ = axon_dispatch::PersistService::new(m.store.clone()).clear_for_pane(&key);
            Ok((pane, was_creating))
        })
        .await?;
    let Some(pane) = pane else {
        // It has slept, so there was nothing to end.
        return Ok(Json(json!(axon_mux::ReapReport::default())));
    };
    let grace = Duration::from_millis(500);
    let report = match m
        .mux
        .kill_pane_tree(pane.pane_key.pane_id(), &pane.instance_id, grace)
        .await
    {
        Ok(report) => report,
        Err(_) => {
            match m
                .mux
                .force_close_without_controller(
                    pane.pane_key.pane_id(),
                    &pane.instance_id,
                    pane.boot_id.as_deref(),
                    pane.child_pid,
                    pane.child_start_time,
                    grace,
                )
                .await?
            {
                axon_mux::ForceCloseOutcome::Reaped(report) => report,
                axon_mux::ForceCloseOutcome::ExitRecorded(record) => {
                    let pane_id = record.pane_id.clone();
                    let instance_id = record.instance_id.clone();
                    m.db(move |m| {
                        WorkspaceTreeService::new(m.store.clone()).record_exit(&record)?;
                        let _ = m.prune_dispatches_in_db();
                        Ok(())
                    })
                    .await?;
                    let _ = m.mux.ack_exit_record(&pane_id, &instance_id).await;
                    axon_mux::ReapReport::default()
                }
                axon_mux::ForceCloseOutcome::ConfirmedAbsent(report) => {
                    let reason = if was_creating {
                        "spawn_timeout"
                    } else {
                        "shim_lost"
                    };
                    let synthetic = ShimExitRecord {
                        pane_id: pane.pane_key.pane_id().to_owned(),
                        instance_id: pane.instance_id.clone(),
                        exit_code: None,
                        exit_reason: reason.into(),
                        exited_at: Utc::now(),
                        final_offset: 0,
                    };
                    m.db(move |m| {
                        WorkspaceTreeService::new(m.store.clone()).record_exit(&synthetic)?;
                        let _ = m.prune_dispatches_in_db();
                        Ok(())
                    })
                    .await?;
                    report
                }
            }
        }
    };
    Ok(Json(json!(report)))
}
#[derive(Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct Read {
    read_through: Option<u64>,
}
pub(super) async fn read(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
    req: Option<Json<Read>>,
) -> Api<Value> {
    let req = req.map(|r| r.0).unwrap_or_default();
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(key.node_id(), &format!("/peer/v1/panes/{key}/read"), &req)
                .await?,
        ));
    }
    Ok(Json(
        m.db(move |m| {
            m.place(&key)?;
            let service = ReadStateService::new(m.store.clone());
            let through = req.read_through.unwrap_or(service.get(&key)?.done_rev);
            Ok(meta(&service.mark_read(&key, through)?))
        })
        .await?,
    ))
}

fn match_caller_pane(
    panes: &[PaneInstance],
    boot: &str,
    ancestors: &[(u32, u64)],
    sid: Option<u32>,
    include_creating: bool,
    read_start: impl Fn(u32) -> Option<u64>,
) -> Option<PaneInstance> {
    let eligible = |p: &&PaneInstance| {
        (p.lifecycle_state == Life::Live
            || (include_creating && p.lifecycle_state == Life::Creating))
            && !boot.is_empty()
            && p.boot_id.as_deref() == Some(boot)
            && p.child_pid.is_some_and(|pid| pid >= 2)
            && p.child_start_time.is_some_and(|start| start > 0)
    };
    for &(apid, astart) in ancestors {
        if let Some(pane) = panes
            .iter()
            .filter(eligible)
            .find(|p| p.child_pid == Some(apid) && p.child_start_time == Some(astart))
        {
            return Some(pane.clone());
        }
    }
    if let Some(sid) = sid
        && let Some(pane) = panes
            .iter()
            .filter(eligible)
            .find(|p| p.child_pid == Some(sid))
        && read_start(sid) == pane.child_start_time
    {
        return Some(pane.clone());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_session_prefers_id_then_active_then_empty_session() {
        let session = |id: &str, name: &str, window_count| SessionSummary {
            host_id: "ffl".into(),
            session_id: id.into(),
            name: name.into(),
            window_count,
        };
        let sessions = [
            session("old", "dev", 0),
            session("active", "dev", 2),
            session("dev", "renamed", 0),
        ];
        for (count, expected) in [(3, "dev"), (2, "active"), (1, "old")] {
            assert_eq!(
                legacy_session(&sessions[..count], &[], Some(" dev ")).unwrap(),
                (expected.into(), None)
            );
        }
        // One that is closed comes back, but not under the name that it had before.
        let closed = [session("last", "dev", 0), session("first", "dev", 0)];
        assert_eq!(
            legacy_session(&[], &closed, Some("dev")).unwrap(),
            ("last".into(), None)
        );
        let renamed = [session("dev", "renamed", 0)];
        let (id, name) = legacy_session(&[], &renamed, Some("dev")).unwrap();
        assert_ne!(id, "dev");
        assert_eq!(name.as_deref(), Some("dev"));
        // `axon tree` shows such IDs, so somebody may still have one.
        let id = "287eefa6-0000-4000-8000-000000000000";
        let closed = [session(id, "dev", 0)];
        assert_eq!(
            legacy_session(&[], &closed, Some(id)).unwrap(),
            (id.into(), None)
        );
        assert_eq!(
            legacy_session(&sessions[1..2], &closed, Some(id)).unwrap(),
            ("active".into(), None)
        );
        assert_eq!(
            legacy_session(&[], &[], None).unwrap(),
            ("default".into(), Some("default".into()))
        );
        let (id, name) = legacy_session(&[], &[], Some(" 前端 api.v2 ")).unwrap();
        assert!(validate_id(&id).is_ok());
        assert_eq!(name.as_deref(), Some("前端 api.v2"));
        assert!(legacy_session(&[], &[], Some("  ")).is_err());
        assert!(legacy_session(&[], &[], Some("\tfoo")).is_err());
    }

    #[test]
    fn a_remembered_session_gives_way_to_a_live_one_with_its_name() {
        let list = |sessions: &[(&str, &str, u32)]| -> Vec<SessionSummary> {
            sessions
                .iter()
                .map(|(id, name, window_count)| SessionSummary {
                    host_id: "ffl".into(),
                    session_id: (*id).into(),
                    name: (*name).into(),
                    window_count: *window_count,
                })
                .collect()
        };
        let find = |sessions: &[(&str, &str, u32)]| {
            remembered_session(&list(sessions), &[], "s1".into(), Some("Work".into()))
        };
        let id = |sessions| find(sessions).unwrap().0;
        assert_eq!(id(&[("s1", "Renamed", 1), ("s2", "Work", 1)]), "s1");
        assert_eq!(id(&[("s1", "Work", 0), ("s2", "Work", 1)]), "s2");
        assert_eq!(id(&[("s1", "Work", 0), ("s2", "Work", 0)]), "s1");
        let error = find(&[("s2", "Work", 1), ("s3", "Work", 1)]).unwrap_err();
        assert!(matches!(error.downcast_ref(), Some(Error::Conflict(_))));
        // An ID that looks like the name does not count.
        let (new, name) = find(&[("Work", "Archive", 1)]).unwrap();
        assert!(new != "Work" && new != "s1");
        assert_eq!(name.as_deref(), Some("Work"));

        // A client that only has the ID of one that is closed.
        let closed = list(&[("s1", "Work", 0), ("s0", "Work", 0)]);
        let find = |sessions: &[(&str, &str, u32)], id: &str| {
            remembered_session(&list(sessions), &closed, id.into(), None)
        };
        let id = |sessions, id| find(sessions, id).unwrap();
        assert_eq!(id(&[], "s1"), ("s1".into(), None));
        assert_eq!(id(&[("s2", "Work", 1)], "s1"), ("s2".into(), None));
        let several = [("s2", "Work", 1), ("s3", "Work", 1)];
        assert_eq!(id(&several, "s1"), ("s1".into(), None));
        // One that is listed without windows is what the client has chosen.
        let waiting = [("s1", "Work", 0), ("s2", "Work", 1)];
        assert_eq!(id(&waiting, "s1"), ("s1".into(), None));
        // A template only knows a name that several have by now.
        let named = Some("Work".to_owned());
        let error = remembered_session(&list(&several), &closed, "s1".into(), named).unwrap_err();
        assert!(matches!(error.downcast_ref(), Some(Error::Conflict(_))));
        let error = find(&[], "never").unwrap_err();
        assert!(matches!(error.downcast_ref(), Some(Error::NotFound)));
    }

    #[test]
    fn create_display_name_aliases_and_unicode_limit() {
        assert_eq!(Create::default().display_name().unwrap(), None);
        let name = "前端".repeat(64);
        for field in ["name", "displayName", "customName"] {
            let req: Create =
                serde_json::from_value(json!({(field): format!(" {name} ")})).unwrap();
            assert_eq!(req.display_name().unwrap().as_deref(), Some(name.as_str()));
        }
        for invalid in ["   ", "foo\n", "a\0b", &format!("{name}字")] {
            let req: Create = serde_json::from_value(json!({"name": invalid})).unwrap();
            assert!(req.display_name().is_err());
        }
    }

    #[test]
    fn blank_command_launches_default_shell() {
        let shell = launch_argv(None, None).unwrap();
        assert_eq!(shell.len(), 1);
        for blank in ["", "  ", "\n"] {
            assert_eq!(launch_argv(None, Some(blank.into())).unwrap(), shell);
        }
        assert_eq!(
            launch_argv(None, Some("echo hi".into())).unwrap(),
            ["/bin/sh", "-c", "echo hi"]
        );
        let argv = vec!["agy".to_owned()];
        assert_eq!(launch_argv(Some(argv.clone()), None).unwrap(), argv);
        assert!(launch_argv(Some(argv), Some("echo hi".into())).is_err());
        assert!(launch_argv(Some(vec![]), None).is_err());
    }

    fn sample_instance(
        pane_id: &str,
        pid: u32,
        start: u64,
        boot: &str,
        state: Life,
    ) -> PaneInstance {
        PaneInstance {
            pane_key: format!("ffl:{pane_id}").parse().unwrap(),
            instance_id: format!("inst-{pane_id}").parse().unwrap(),
            window_id: "w-1".into(),
            pane_index: 0,
            lifecycle_state: state,
            operation_id: "op-1".into(),
            control_gen: Some(1),
            boot_id: Some(boot.into()),
            child_pid: Some(pid),
            child_start_time: Some(start),
            exit_code: None,
            exit_reason: None,
            exited_at: None,
            final_offset: None,
        }
    }

    #[test]
    fn match_caller_pane_prefers_closest_ancestor_and_validates_identity() {
        let outer = sample_instance("p-outer", 100, 1000, "boot-1", Life::Live);
        let inner = sample_instance("p-inner", 200, 2000, "boot-1", Life::Live);
        let creating = sample_instance("p-creating", 300, 3000, "boot-1", Life::Creating);
        let exited = sample_instance("p-exited", 400, 4000, "boot-1", Life::Exited);
        let old_boot = sample_instance("p-old", 500, 5000, "boot-0", Life::Live);
        let panes = vec![
            outer.clone(),
            inner.clone(),
            creating.clone(),
            exited,
            old_boot,
        ];

        // Closest ancestor wins over outer ancestor.
        let found = match_caller_pane(
            &panes,
            "boot-1",
            &[(999, 9999), (200, 2000), (100, 1000)],
            Some(200),
            false,
            |_| None,
        )
        .unwrap();
        assert_eq!(found.pane_key, inner.pane_key);

        // Wrong start_time (PID reuse), Exited state, and old boot_id never match.
        assert!(
            match_caller_pane(&panes, "boot-1", &[(200, 2999)], None, false, |_| None).is_none()
        );
        assert!(
            match_caller_pane(&panes, "boot-1", &[(400, 4000)], Some(400), true, |_| Some(
                4000
            ))
            .is_none()
        );
        assert!(
            match_caller_pane(
                &panes,
                "boot-1",
                &[(500, 5000)],
                Some(500),
                false,
                |_| Some(5000)
            )
            .is_none()
        );

        // Reparented descendant in pane's private session matches only when read_start agrees.
        let via_sid =
            match_caller_pane(&panes, "boot-1", &[(999, 9999)], Some(100), false, |pid| {
                (pid == 100).then_some(1000)
            })
            .unwrap();
        assert_eq!(via_sid.pane_key, outer.pane_key);
        assert!(
            match_caller_pane(
                &panes,
                "boot-1",
                &[(999, 9999)],
                Some(100),
                false,
                |_| Some(1001),
            )
            .is_none()
        );

        // Creating pane only matches when include_creating is true.
        assert!(
            match_caller_pane(&panes, "boot-1", &[(300, 3000)], None, false, |_| None).is_none()
        );
        let found_creating =
            match_caller_pane(&panes, "boot-1", &[(300, 3000)], None, true, |_| None).unwrap();
        assert_eq!(found_creating.pane_key, creating.pane_key);
    }

    #[tokio::test]
    async fn spawn_reports_not_created_before_exec_and_uncertain_on_timeout_or_post_spawn()
    -> Result<()> {
        use axum::body::to_bytes;
        use axum::response::IntoResponse;
        use std::future::IntoFuture as _;
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir()?;
        let pid_file = dir.path().join("fake-shim.pid");
        let fake_shim = dir.path().join("fake-shim.sh");
        std::fs::write(
            &fake_shim,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 15\n",
                pid_file.display()
            ),
        )?;
        std::fs::set_permissions(&fake_shim, std::fs::Permissions::from_mode(0o755))?;

        let store = axon_dispatch::Store::open(":memory:", "n1")?;
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
        let mux = axon_mux::NativePtyBackend::new(
            "n1",
            dir.path().join("shims"),
            dir.path().join("axon.sock"),
            &fake_shim,
        )?;
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _) = Mesh::new(
            crate::NodeConfig {
                node_id: "n1".into(),
                ..Default::default()
            },
            std::collections::HashMap::new(),
            store.clone(),
            channels,
            mux,
            stop_rx,
            None,
        )?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(axum::serve(listener, mesh.routes(true)).into_future());
        let client = reqwest::Client::new();

        // 1. Pre-spawn validation rejection (invalid cwd) -> 400 + createOutcome: "not_created".
        let resp = client
            .post(format!("http://{addr}/v1/panes"))
            .json(&json!({"cwd": "/nonexistent-axon-dir-64", "command": "echo hi"}))
            .send()
            .await?;
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
        let body: Value = resp.json().await?;
        assert_eq!(body["createOutcome"], "not_created", "body={body}");

        // 2. Real MuxError::Timeout during spawn_pane -> 504 + createOutcome: "uncertain",
        // and pane remains `creating` (never fabricated `exited`).
        let resp = client
            .post(format!("http://{addr}/v1/panes"))
            .json(&json!({"cwd": dir.path().to_str().unwrap(), "command": "echo hi"}))
            .send()
            .await?;
        // Clean up the hanging fake shim child so no stray process remains.
        if let Ok(raw_pid) = std::fs::read_to_string(&pid_file)
            && let Ok(pid) = raw_pid.trim().parse::<i32>()
        {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        server.abort();
        assert_eq!(resp.status(), reqwest::StatusCode::GATEWAY_TIMEOUT);
        let body: Value = resp.json().await?;
        assert_eq!(body["createOutcome"], "uncertain", "body={body}");
        let snap = WorkspaceTreeService::new(store).snapshot()?;
        assert_eq!(snap.pane_instances.len(), 1);
        assert_eq!(snap.pane_instances[0].lifecycle_state, Life::Creating);

        // 3. Post-spawn failure (e.g. mark_live / set_initial_meta) -> 500 + createOutcome: "uncertain".
        let post_spawn = crate::ApiError::from(uncertain(
            http::StatusCode::INTERNAL_SERVER_ERROR,
            anyhow::anyhow!("mark_live failed"),
        ))
        .into_response();
        assert_eq!(post_spawn.status(), http::StatusCode::INTERNAL_SERVER_ERROR);
        let body: Value =
            serde_json::from_slice(&to_bytes(post_spawn.into_body(), 16 * 1024).await?)?;
        assert_eq!(body["createOutcome"], "uncertain", "body={body}");
        Ok(())
    }
}
