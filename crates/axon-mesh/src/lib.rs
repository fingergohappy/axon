//! Owner-directed Phase 1 gateway. All database operations return owned data
//! before a network or physical mux operation starts.
mod adapter;
#[cfg(test)]
mod agent_fixture;
mod agent_messages;
mod asker;
mod auth;
#[cfg(test)]
mod box_tests;
mod bus;
mod compat;
mod control;
mod courier;
mod database;
mod dialogs;
mod events;
mod files;
mod focus;
mod followed;
mod headless;
pub mod heap;
mod history;
mod input_box;
mod interaction;
mod invoke;
pub mod language;
mod listen;
mod mailbox;
#[cfg(test)]
mod naming_tests;
#[cfg(test)]
mod new_conversation_tests;
mod origins;
mod own_codex;
mod panes;
mod peers;
mod persist;
mod presence;
pub mod priority;
mod projection;
mod push;
#[cfg(feature = "quic")]
pub mod quic;
mod referral;
mod refusal;
mod rest;
mod runtime;
mod search;
mod sleep;
mod takes_draft;
#[cfg(test)]
mod takes_draft_tests;
mod templates;
mod term;
mod tls;
pub mod update;
#[cfg(test)]
mod waits_tests;
mod way_out;
#[cfg(test)]
mod way_out_tests;
mod workers;

pub use referral::visible;
pub use term::link::WsTermStream;
pub use tls::http_client_builder;
pub use workers::Observer;

use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    AXON_TIMELINE_RETENTION_SECS, ChannelService, DispatchService, DraftService,
    EVENT_RETENTION_SECS, InputDraft, ReferralService, SessionService, Store, TimelineService,
    WorkspaceTreeService,
};

#[derive(Default)]
struct DraftState {
    tracker: axon_mux::draft::DraftTracker,
    /// The user stopped a running turn and has sent nothing since. The agent
    /// may have put the stopped prompt back into the box.
    interrupted: bool,
    /// When Esc was pressed during the turn that is under way, whatever the box
    /// holds. Not every agent reports that it has stopped.
    stopping: Option<chrono::DateTime<chrono::Utc>>,
    /// Since when the agent has gone on drawing after that.
    draws_since: Option<std::time::Instant>,
    /// When the silence after Esc was taken for the end of the turn. If the agent
    /// then reports an end, that was wrong.
    supposed_end: Option<chrono::DateTime<chrono::Utc>>,
    /// What was typed into a dialog, which is not in the box. It counts if the
    /// dialog is gone: maybe it was gone already when the user typed.
    dialog: axon_mux::draft::DraftTracker,
    /// When something was last done that may have changed the mode of the agent.
    mode_key: Option<chrono::DateTime<chrono::Utc>>,
    last_key: Option<chrono::DateTime<chrono::Utc>>,
    /// How often the box had been sent when a message last came past it. Some
    /// agents report only that a turn begins, not with which prompt.
    passed: Option<u32>,
    /// When the user last sent something or opened a menu, and the time before.
    steps: [Option<chrono::DateTime<chrono::Utc>>; 2],
    /// The conversation that the agent began last, and when.
    conversation: Option<(String, chrono::DateTime<chrono::Utc>)>,
    /// When the daemon last wrote a command that may open a menu. The tracker
    /// only follows those that the user types.
    commanded: Option<chrono::DateTime<chrono::Utc>>,
    /// When it was last known that no menu is open: at a new turn, or after Esc.
    /// A report can come before the daemon hears that its command has arrived.
    menu_closed: Option<chrono::DateTime<chrono::Utc>>,
    /// When the last command from the phone was written, whatever it opens.
    phone_command: Option<chrono::DateTime<chrono::Utc>>,
    /// When Esc was last pressed, here or in the terminal.
    last_esc: Option<chrono::DateTime<chrono::Utc>>,
    /// When the daemon last pressed Esc to close whatever is open.
    freed: Option<chrono::DateTime<chrono::Utc>>,
    /// The last message that went through the box, until the agent reports it.
    boxed: Option<input_box::Boxed>,
}

/// What the hooks of an agent have reported since the daemon started.
struct HookReports {
    provider: ProviderId,
    /// The latest prompts, without spaces.
    prompts: std::collections::VecDeque<String>,
}

impl DraftState {
    fn restored(stored: InputDraft) -> Self {
        Self {
            tracker: axon_mux::draft::DraftTracker::restored(stored.has_text, stored.interrupted),
            interrupted: stored.interrupted,
            stopping: stored.interrupted.then(chrono::Utc::now),
            draws_since: None,
            supposed_end: None,
            dialog: Default::default(),
            mode_key: None,
            last_key: None,
            passed: None,
            steps: [None; 2],
            conversation: None,
            commanded: None,
            menu_closed: None,
            phone_command: None,
            last_esc: None,
            freed: None,
            boxed: None,
        }
    }

    /// Whether a command that the daemon has sent may have opened a menu that is
    /// still there.
    fn may_be_in_a_menu(&self) -> bool {
        self.commanded
            .is_some_and(|at| self.menu_closed.is_none_or(|closed| closed < at))
    }

    /// The agent reported a new turn or the end of a command.
    fn reported(&mut self) {
        self.tracker.reported();
        self.menu_closed = Some(chrono::Utc::now());
    }

    /// The box was sent, so nothing covers it.
    fn prompted(&mut self) {
        self.tracker.prompted();
        self.menu_closed = Some(chrono::Utc::now());
    }

    /// Whether the last thing that the user did has begun a conversation, which
    /// started then.
    fn has_begun(&self, at: chrono::DateTime<chrono::Utc>) -> bool {
        // What was typed ahead comes after it, whatever the times say.
        let typed_ahead = chrono::Duration::seconds(5);
        match self.steps {
            [Some(last), before] => {
                last < at && before.is_none_or(|before| last - before >= typed_ahead)
            }
            _ => false,
        }
    }

    fn not_interrupted(&mut self) {
        self.interrupted = false;
        self.tracker.forget_esc();
    }

    /// Another turn has begun then, so an earlier Esc was not for this one, and
    /// neither was an end that silence had told.
    fn turn_began(&mut self, at: chrono::DateTime<chrono::Utc>) {
        self.stopping = self.stopping.filter(|esc| *esc > at);
        self.supposed_end = self.supposed_end.filter(|end| *end > at);
    }

    /// The agent works, or not, as it has drawn something now or was silent for
    /// this time. One that goes on for a while was not stopped by Esc.
    fn seen_drawing(&mut self, silence: Duration) {
        let now = chrono::Utc::now();
        let long_ago = |at: Option<chrono::DateTime<chrono::Utc>>, seconds| {
            at.is_none_or(|at| now - at >= chrono::Duration::seconds(seconds))
        };
        // Keys are drawn too. And it takes a moment to stop.
        if silence >= Duration::from_secs(1)
            || !long_ago(self.last_key, 1)
            || !long_ago(self.stopping, 2)
        {
            self.draws_since = None;
            return;
        }
        let since = *self.draws_since.get_or_insert_with(std::time::Instant::now);
        if since.elapsed() >= Duration::from_secs(2) {
            self.stopping = None;
        }
    }

    fn summary(&self) -> InputDraft {
        InputDraft {
            has_text: self.tracker.has_text() || self.dialog.holds_text(),
            interrupted: self.interrupted,
        }
    }

    /// What the next daemon has to know. It cannot tell a menu from a draft.
    fn stored(&self) -> InputDraft {
        let mut draft = self.summary();
        draft.has_text |= self.may_be_in_a_menu();
        draft
    }
}

/// How long keys wait for what the database knows about the input box. It can be busy for
/// seconds.
const KEYS_WAIT: Duration = Duration::from_millis(20);
/// After that no key waits at all for a while: a paste comes in many pieces.
const KEYS_WAIT_AGAIN: Duration = Duration::from_secs(1);
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60 * 60);
use axon_mux::{Mux, NativePtyBackend};
use axon_proto::v1::{ProviderId, SessionStatus};
use axon_proto::{
    address::ChannelId,
    config::{ConfigError, NodeConfig, PeerEntry, PeersConfig},
    v1::HealthResponse,
    v2::ADAPTER_CAPABILITIES,
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, State},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
    serve::Listener,
};
use http::StatusCode;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    env, fs, io,
    ops::Deref,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixListener, UnixStream},
    sync::{Notify, Semaphore},
};

pub fn crate_name() -> &'static str {
    "axon-mesh"
}

pub fn expand(path: &str) -> Result<String> {
    ensure!(!path.trim().is_empty(), "missing path");
    let p = if path == "~" || path.starts_with("~/") {
        format!("{}{}", env::var("HOME")?, &path[1..])
    } else {
        path.to_string()
    };
    Ok(std::path::absolute(p)?
        .to_str()
        .context("invalid path")?
        .into())
}

pub fn config_from_env() -> Option<PathBuf> {
    env::var_os("AXON_CONFIG")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// A configuration file that Axon cannot use.
#[derive(Debug)]
pub struct BadConfig {
    path: PathBuf,
    line: Option<usize>,
    pub error: ConfigError,
}

impl std::fmt::Display for BadConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.path.display())?;
        match (&self.error, self.line) {
            // That has the line itself.
            (ConfigError::InvalidToml { .. }, _) => write!(f, ", {}", self.error),
            (_, Some(line)) => write!(f, ", line {line}: {}", self.error),
            (_, None) => write!(f, ": {}", self.error),
        }
    }
}

impl std::error::Error for BadConfig {}

/// This one, that of the environment or the usual one. It need not exist.
pub fn config_path(path: Option<&Path>) -> Result<PathBuf> {
    let explicit = path.map(PathBuf::from).or_else(config_from_env);
    let path = explicit.as_deref();
    let path = path.unwrap_or(Path::new("~/.config/axon/config.toml"));
    Ok(expand(path.to_str().context("invalid config path")?)?.into())
}

fn read_config(path: &Path, is_required: bool) -> Result<String> {
    match fs::read_to_string(path) {
        Err(e) if !is_required && e.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(anyhow::anyhow!("cannot read {}: {e}", path.display())),
        Ok(text) => Ok(text),
    }
}

pub fn load_config(path: Option<&Path>) -> Result<(NodeConfig, PeersConfig)> {
    let is_explicit = path.is_some() || config_from_env().is_some();
    let path = config_path(path)?;
    let _ = files::CONFIG.set(path.clone());
    config_from(&path, &read_config(&path, is_explicit)?)
}

/// What a daemon would make of this text in this file.
pub fn config_from(path: &Path, raw: &str) -> Result<(NodeConfig, PeersConfig)> {
    let bad = |path: &Path, text: &str, error: ConfigError| BadConfig {
        path: path.to_owned(),
        line: error.line(text),
        error,
    };
    let peers_path = path.with_file_name("peers.toml");
    let table = read_config(&peers_path, false)?;
    let mut node: NodeConfig = raw.parse().map_err(|e| bad(path, raw, e))?;
    let peers: PeersConfig = table.parse().map_err(|e| bad(&peers_path, &table, e))?;
    node.db_path = expand(&node.db_path)?;
    let local = raw.parse::<toml::Table>().unwrap_or_default();
    // The host name can change at any time, and the history belongs to the one
    // that the database has. What is wrong with that, the daemon will tell.
    if !local.contains_key("node_id") {
        match Store::owner_of(&node.db_path) {
            Ok(Some(owner)) => node.node_id = owner,
            // Then the name is known to be there, and the host name may be wrong.
            Err(error) if error.is_busy() => {
                return Err(error).with_context(|| format!("cannot read {}", node.db_path));
            }
            _ => {}
        }
    }
    // The shared inventory may list the exact local ID. Normalizing another
    // spelling to it must never silently remove a different host.
    let literal = |text: &str| text.parse::<toml::Table>().unwrap_or_default();
    let local = local
        .get("node_id")
        .and_then(|v| v.as_str())
        .unwrap_or(&node.node_id);
    if let Some(entries) = literal(&table).get("peers").and_then(|v| v.as_array()) {
        for (p, entry) in peers.peers.iter().zip(entries) {
            if p.id == node.node_id {
                ensure!(
                    entry["id"].as_str() == Some(local),
                    "peers.toml spells the name of this machine another way than node_id ({local}). Write it the same way in both"
                );
            }
        }
    }
    node.unix_socket = expand(&node.unix_socket)?;
    for root in &mut node.allowed_workspaces {
        *root = expand(root)?;
    }
    Ok((node, peers))
}

#[derive(Clone)]
struct Mesh(Arc<Inner>);
impl Deref for Mesh {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}
#[derive(Clone)]
pub(crate) struct CachedPeerView {
    pub(crate) view: Value,
    pub(crate) fetched_at: i64,
}

pub(crate) struct InFlightDispatchGuard {
    mesh: Mesh,
    dispatch_id: String,
}

impl Drop for InFlightDispatchGuard {
    fn drop(&mut self) {
        self.mesh
            .in_flight_dispatches
            .lock()
            .unwrap()
            .remove(&self.dispatch_id);
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct OutputActivity {
    pub(crate) last_offset: u64,
    pub(crate) last_changed: std::time::Instant,
}

struct Inner {
    config: NodeConfig,
    peers: HashMap<String, PeerEntry>,
    peer_wakes: HashMap<String, Arc<Notify>>,
    peer_event_slots: HashMap<String, Arc<Semaphore>>,
    store: Store,
    stop: tokio::sync::watch::Receiver<bool>,
    database: database::Database,
    channels: ChannelService,
    mux: Arc<NativePtyBackend>,
    http: reqwest::Client,
    ws_connector: Option<tokio_tungstenite::Connector>,
    nonces: Mutex<HashMap<(String, String), i64>>,
    dispatch_locks: Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    in_flight_dispatches: Mutex<HashSet<String>>,
    /// By their number in the queue.
    waiting: Mutex<HashMap<i64, workers::Waiting>>,
    defer_blocked_since: Mutex<
        HashMap<
            String,
            (
                axon_proto::address::PaneKey,
                workers::gate::DeferBlockKind,
                std::time::Instant,
            ),
        >,
    >,
    defer_notified:
        Mutex<HashMap<(String, workers::gate::DeferBlockKind), axon_proto::address::PaneKey>>,
    draft_defer_notify_secs: std::sync::atomic::AtomicU64,
    pane_output_activity: Mutex<HashMap<axon_proto::address::InstanceId, OutputActivity>>,
    /// When something was last sent in a pane, by the user or the daemon. For a
    /// command of the daemon the time before it was written: it can begin a
    /// conversation before the daemon hears that it has arrived.
    last_sent: Mutex<HashMap<axon_proto::address::InstanceId, chrono::DateTime<chrono::Utc>>>,
    /// The terminal modes that were looked up, and the amount of output then.
    /// Only output can change them.
    modes_read: Mutex<HashMap<axon_proto::address::InstanceId, (u64, axon_mux::proc::TermModes)>>,
    /// How long an agent that has not reported a state must draw nothing to
    /// count as idle.
    unreported_quiet_ms: std::sync::atomic::AtomicU64,
    /// How long an agent gets to act on Esc.
    esc_rest_ms: std::sync::atomic::AtomicU64,
    /// Who may press Esc, see `EscKey`.
    esc_keys: Mutex<HashMap<axon_proto::address::InstanceId, Arc<tokio::sync::Mutex<()>>>>,
    /// What a test does at a point between the checks and the key.
    #[cfg(test)]
    pauses: Mutex<HashMap<&'static str, futures_util::future::BoxFuture<'static, ()>>>,
    /// Another program that has the terminal, for a test.
    #[cfg(test)]
    in_front: Mutex<Option<axon_mux::ProcessInfo>>,
    /// Takes the shims for old ones, which do not report terminal modes.
    #[cfg(test)]
    old_shims: std::sync::atomic::AtomicBool,
    /// How many snapshots were taken for the terminal modes.
    #[cfg(test)]
    snapshots: std::sync::atomic::AtomicUsize,
    started: chrono::DateTime<chrono::Utc>,
    /// When the daemon last began to write a message to this agent.
    drafts: Mutex<HashMap<axon_proto::address::InstanceId, DraftState>>,
    /// Each with a number, and until when the terminal may take them.
    keys_under_way: Mutex<HashMap<axon_proto::address::InstanceId, Vec<(u64, std::time::Instant)>>>,
    takes: Mutex<HashMap<axon_proto::address::InstanceId, takes_draft::Takes>>,
    #[cfg(test)]
    looks_for_a_way: std::sync::atomic::AtomicUsize,
    /// Prompts that agents reported since the last message was sent to them.
    /// Has an entry only for launches whose hooks are known to work.
    hook_reports: Mutex<HashMap<axon_proto::address::InstanceId, HookReports>>,
    prompt_reported: tokio::sync::Notify,
    mailboxes: Arc<mailbox::Mailboxes>,
    askers: Arc<asker::Askers>,
    courier: courier::Courier,
    /// Unknown messages that may have been removed from the box, and since when.
    vanished: Mutex<HashMap<i64, Option<std::time::Instant>>>,
    /// Unknown messages whose agent is at rest, and since when.
    unsettled: Mutex<HashMap<i64, std::time::Instant>>,
    /// Alerts whose delivery has remained unknown, and since when.
    lost_alerts: Mutex<HashMap<(String, axon_proto::v2::WatchdogAlertKind), std::time::Instant>>,
    /// Idle agents that got a message past the input box and have not yet said
    /// that they work on it.
    starting: Mutex<HashMap<axon_proto::address::InstanceId, std::time::Instant>>,
    dialogs: Mutex<dialogs::Dialogs>,
    /// What the agent of each launch does, to handle keys without the database.
    /// None if there is no agent.
    statuses: Mutex<HashMap<axon_proto::address::InstanceId, Option<SessionStatus>>>,
    /// When keys last went on without an answer of the database.
    keys_went_on: Mutex<Option<std::time::Instant>>,
    /// Session files that were read for the state, and how long they were.
    histories_read: Mutex<HashMap<axon_proto::address::InstanceId, (String, u64)>>,
    /// What the last screen of an agent told of its quotas.
    usages_read: Mutex<HashMap<axon_proto::address::InstanceId, Arc<runtime::screen::UsageRead>>>,
    prompt_report_ms: std::sync::atomic::AtomicU64,
    running_quiet_notify_secs: std::sync::atomic::AtomicU64,
    providers: runtime::Providers,
    topologies: Mutex<HashMap<String, axon_proto::topology::TopologyResponse>>,
    /// To be locked before `topologies` and `bootstraps`, and after the database.
    followed: Mutex<HashMap<String, followed::Followed>>,
    shown: Mutex<runtime::shown::ShownPanes>,
    heard: Mutex<HashMap<String, peers::Heard>>,
    attachments: Mutex<HashMap<axon_proto::address::InstanceId, usize>>,
    presence: events::Presence,
    desktop_presence: presence::DesktopPresence,
    waiting_fallback_delay_ms: std::sync::atomic::AtomicU64,
    push: Option<push::Queue>,
    bootstraps: Mutex<rest::bootstrap::Bootstraps>,
    views: Mutex<HashMap<String, CachedPeerView>>,
    adapters: Mutex<adapter::Registry>,
    notify: Notify,
    topology_wake: Notify,
    outbox_wake: Notify,
    heartbeat_wake: Notify,
    noted: refusal::Noted,
    listening: listen::Listening,
    headless: headless::Headless,
    outbox_result: tokio::sync::broadcast::Sender<(ChannelId, String)>,
    lifecycle: tokio::sync::Mutex<()>,
    restore_lock: tokio::sync::Mutex<()>,
    sleep: sleep::Sleep,
    observer: Option<Arc<dyn Observer>>,
}

struct ApiError(anyhow::Error);
type Api<T> = Result<Json<T>, ApiError>;
impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        Self(e.into())
    }
}
fn classify_api_error(err: &anyhow::Error) -> (StatusCode, String) {
    use axon_dispatch::Error::*;
    let status = match err.downcast_ref::<axon_dispatch::Error>() {
        Some(NotFound) => StatusCode::NOT_FOUND,
        Some(Forbidden) => StatusCode::FORBIDDEN,
        Some(Conflict(_) | RevisionConflict | Newer { .. } | Renamed { .. }) => {
            StatusCode::CONFLICT
        }
        _ if err.is::<bus::ExternalEditConflict>() => StatusCode::CONFLICT,
        _ if err.is::<headless::PeerRefusal>() => err
            .downcast_ref::<headless::PeerRefusal>()
            .map_or(StatusCode::BAD_REQUEST, |refusal| refusal.status),
        Some(Sql(_) | Io(_) | Poisoned) => StatusCode::INTERNAL_SERVER_ERROR,
        _ if err.is::<auth::PeerHttpError>() => err
            .downcast_ref::<auth::PeerHttpError>()
            .map(|e| e.status)
            .unwrap_or(StatusCode::BAD_GATEWAY),
        _ if err.is::<reqwest::Error>() => err
            .downcast_ref::<reqwest::Error>()
            .and_then(|e| e.status())
            .unwrap_or(StatusCode::BAD_GATEWAY),
        _ => StatusCode::BAD_REQUEST,
    };
    let msg = if status.is_server_error()
        || err.is::<reqwest::Error>()
        || err.is::<auth::PeerHttpError>()
    {
        status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_owned()
    } else {
        err.to_string()
    };
    (status, msg)
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let Some(cf) = self.0.downcast_ref::<panes::CreateFailure>() {
            return match cf {
                panes::CreateFailure::NotCreated(inner) => {
                    let (status, msg) = classify_api_error(inner);
                    (
                        status,
                        axum::Json(json!({"error": msg, "createOutcome": "not_created"})),
                    )
                        .into_response()
                }
                panes::CreateFailure::Uncertain { status, source } => {
                    tracing::warn!(error = %source, status = %status, "pane create outcome uncertain");
                    let msg = status
                        .canonical_reason()
                        .unwrap_or("request failed")
                        .to_owned();
                    (
                        *status,
                        axum::Json(json!({"error": msg, "createOutcome": "uncertain"})),
                    )
                        .into_response()
                }
            };
        }
        if let Some(why) = self.0.downcast_ref::<sleep::Refused>() {
            let body = json!({"error": why.to_string(), "awake": why.code()});
            return (StatusCode::CONFLICT, axum::Json(body)).into_response();
        }
        // Another machine knows best why it has not started a program, or not ended one.
        if let Some(peer) = self.0.downcast_ref::<auth::PeerHttpError>()
            && let Ok(body) = serde_json::from_str::<serde_json::Value>(&peer.body)
            && (body["createOutcome"] == "not_created" || body["awake"].is_string())
        {
            return (peer.status, axum::Json(body)).into_response();
        }
        let (status, msg) = classify_api_error(&self.0);
        (status, axum::Json(json!({"error": msg}))).into_response()
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LocalPeer {
    pub(crate) pid: Option<u32>,
}

#[derive(Clone)]
struct Private;
struct Local(UnixListener);
impl Listener for Local {
    type Io = UnixStream;
    type Addr = LocalPeer;
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (s, _) = Listener::accept(&mut self.0).await;
            if let Ok(cred) = s.peer_cred()
                && cred.uid() == unsafe { libc::geteuid() }
            {
                let pid = cred
                    .pid()
                    .and_then(|p| u32::try_from(p).ok())
                    .filter(|&p| p >= 2);
                return (s, LocalPeer { pid });
            }
        }
    }
    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr().map(|_| LocalPeer::default())
    }
}

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, Local>> for LocalPeer {
    fn connect_info(stream: axum::serve::IncomingStream<'_, Local>) -> Self {
        *stream.remote_addr()
    }
}

struct SocketGuard(PathBuf, fs::File);
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = self.1.unlock();
    }
}
fn bind_local(path: &Path) -> Result<(Local, SocketGuard)> {
    let parent = path.parent().context("missing socket directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)?;
    let meta = fs::symlink_metadata(parent)?;
    ensure!(
        meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o7777 == 0o700,
        "unix_socket requires a private directory (0700) owned by the daemon user"
    );
    let lock = fs::File::open(parent)?;
    lock.try_lock().with_context(|| {
        format!(
            "another Axon runs already, with the socket {}",
            path.display()
        )
    })?;
    if let Ok(meta) = fs::symlink_metadata(path) {
        ensure!(
            meta.file_type().is_socket(),
            "refusing to replace non-socket"
        );
        fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    let guard = SocketGuard(path.into(), lock);
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok((Local(listener), guard))
}

async fn health(State(m): State<Mesh>) -> Api<HealthResponse> {
    Ok(Json(HealthResponse {
        ok: true,
        version: update::version().into(),
        protocol_version: 1,
        latest_seq: m.db(|m| Ok(m.store.cursor()?.seq)).await?,
        adapter_capabilities: ADAPTER_CAPABILITIES.iter().map(|&c| c.into()).collect(),
    }))
}
/// Whether a prompt that the agent got (without spaces) holds this message. The
/// user may have added something before sending it. A short one says little.
fn is_prompt(got: &str, message: &str) -> bool {
    let message = without_space(message);
    !message.is_empty() && (got == message || long(&message) && got.contains(&message))
}

/// Such a message is not the same as another one by chance.
fn long(message: &str) -> bool {
    message.chars().filter(|c| !c.is_whitespace()).count() >= 12
}

/// Some session files know the time to the second only. Then a prompt of the
/// very same second may have been sent before.
fn sent_since(
    sent: chrono::DateTime<chrono::Utc>,
    since: chrono::DateTime<chrono::Utc>,
    unique: bool,
) -> bool {
    sent >= since
        || unique && sent.timestamp_subsec_nanos() == 0 && sent.timestamp() == since.timestamp()
}

/// The write itself has long ended by then.
const GONE_AFTER_SECS: i64 = 15;

/// Whether these words were sent from the input box. Agents also wake
/// themselves, and a command leaves no trace of what else was in the box.
fn from_box(text: &str) -> bool {
    let text = text.trim_start();
    !text.is_empty() && !text.starts_with(['<', '/', '!'])
}

fn without_space(text: &str) -> String {
    text.split_whitespace().collect()
}

impl Mesh {
    fn new(
        config: NodeConfig,
        peers: HashMap<String, PeerEntry>,
        store: Store,
        channels: ChannelService,
        mux: NativePtyBackend,
        stop: tokio::sync::watch::Receiver<bool>,
        observer: Option<Arc<dyn Observer>>,
    ) -> Result<(Self, Option<push::Worker>)> {
        let (push, worker) = push::setup(&config)?;
        // The report that a turn has ended may have come while no daemon ran.
        SessionService::new(store.clone()).doubt_running()?;
        let mesh = Mesh(Arc::new(Inner {
            config,
            stop,
            database: database::Database::start()?,
            peer_wakes: peers
                .keys()
                .map(|id| (id.clone(), Arc::new(Notify::new())))
                .collect(),
            peer_event_slots: peers
                .keys()
                .map(|id| (id.clone(), Arc::new(Semaphore::new(4))))
                .collect(),
            peers,
            store,
            channels,
            mux: Arc::new(mux),
            ws_connector: tls::ws_connector()?,
            http: tls::http_client_builder()?
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(auth::RPC_TIMEOUT)
                .connect_timeout(Duration::from_secs(8))
                .tcp_keepalive(Some(Duration::from_secs(15)))
                .build()?,
            nonces: Mutex::default(),
            dispatch_locks: Mutex::default(),
            in_flight_dispatches: Mutex::default(),
            defer_blocked_since: Mutex::default(),
            waiting: Mutex::default(),
            defer_notified: Mutex::default(),
            draft_defer_notify_secs: std::sync::atomic::AtomicU64::new(
                std::env::var("AXON_DRAFT_DEFER_NOTIFY_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .filter(|&v| v > 0)
                    .unwrap_or(60),
            ),
            pane_output_activity: Mutex::default(),
            last_sent: Mutex::default(),
            modes_read: Mutex::default(),
            unreported_quiet_ms: std::sync::atomic::AtomicU64::new(10_000),
            esc_rest_ms: std::sync::atomic::AtomicU64::new(1000),
            esc_keys: Mutex::default(),
            #[cfg(test)]
            pauses: Mutex::default(),
            #[cfg(test)]
            in_front: Mutex::default(),
            #[cfg(test)]
            old_shims: Default::default(),
            #[cfg(test)]
            snapshots: Default::default(),
            started: chrono::Utc::now(),
            drafts: Mutex::default(),
            keys_under_way: Mutex::default(),
            takes: Mutex::default(),
            #[cfg(test)]
            looks_for_a_way: Default::default(),
            hook_reports: Mutex::default(),
            mailboxes: Default::default(),
            askers: Default::default(),
            courier: Default::default(),
            vanished: Mutex::default(),
            unsettled: Mutex::default(),
            lost_alerts: Mutex::default(),
            starting: Mutex::default(),
            prompt_reported: tokio::sync::Notify::new(),
            dialogs: Mutex::default(),
            keys_went_on: Mutex::default(),
            statuses: Mutex::default(),
            histories_read: Mutex::default(),
            usages_read: Mutex::default(),
            prompt_report_ms: std::sync::atomic::AtomicU64::new(8000),
            running_quiet_notify_secs: std::sync::atomic::AtomicU64::new(120),
            providers: runtime::Providers::default(),
            topologies: Mutex::default(),
            followed: Mutex::default(),
            shown: Mutex::default(),
            heard: Mutex::default(),
            attachments: Mutex::default(),
            presence: events::Presence::default(),
            desktop_presence: presence::DesktopPresence::default(),
            waiting_fallback_delay_ms: std::sync::atomic::AtomicU64::new(
                push::DEFAULT_WAITING_FALLBACK_DELAY.as_millis() as u64,
            ),
            push,
            bootstraps: Mutex::default(),
            views: Mutex::default(),
            adapters: Mutex::default(),
            notify: Notify::new(),
            topology_wake: Notify::new(),
            outbox_wake: Notify::new(),
            heartbeat_wake: Notify::new(),
            noted: refusal::Noted::default(),
            listening: listen::Listening::default(),
            headless: headless::Headless::default(),
            outbox_result: tokio::sync::broadcast::channel(128).0,
            lifecycle: tokio::sync::Mutex::default(),
            restore_lock: tokio::sync::Mutex::default(),
            sleep: Default::default(),
            observer,
        }));
        Ok((mesh, worker))
    }

    pub(crate) fn record_pane_output(
        &self,
        instance_id: &axon_proto::address::InstanceId,
        offset: u64,
    ) -> (Duration, std::time::Instant) {
        let now = std::time::Instant::now();
        let mut map = self.pane_output_activity.lock().unwrap();
        let entry = map.entry(instance_id.clone()).or_insert(OutputActivity {
            last_offset: offset,
            last_changed: now,
        });
        if entry.last_offset != offset {
            entry.last_offset = offset;
            entry.last_changed = now;
            (Duration::ZERO, now)
        } else {
            (
                now.saturating_duration_since(entry.last_changed),
                entry.last_changed,
            )
        }
    }

    pub(crate) fn prune_pane_output_activity(
        &self,
        live: &HashMap<axon_proto::address::InstanceId, u64>,
    ) {
        let now = std::time::Instant::now();
        {
            let mut map = self.pane_output_activity.lock().unwrap();
            map.retain(|id, _| live.contains_key(id));
            for (id, &offset) in live {
                let entry = map.entry(id.clone()).or_insert(OutputActivity {
                    last_offset: offset,
                    last_changed: now,
                });
                if entry.last_offset != offset {
                    entry.last_offset = offset;
                    entry.last_changed = now;
                }
            }
        }
    }

    /// Drop what is known about agents that have exited. A shim that cannot be
    /// reached for a moment has not: its dialog is still open.
    pub(crate) async fn forget_exited(
        &self,
        live: &HashMap<axon_proto::address::InstanceId, u64>,
    ) -> Result<()> {
        let mut absent: std::collections::HashSet<_> = std::collections::HashSet::new();
        absent.extend(self.drafts.lock().unwrap().keys().cloned());
        absent.extend(self.hook_reports.lock().unwrap().keys().cloned());
        absent.extend(self.dialogs.lock().unwrap().instances().cloned());
        absent.extend(self.statuses.lock().unwrap().keys().cloned());
        absent.extend(self.histories_read.lock().unwrap().keys().cloned());
        absent.extend(self.usages_read.lock().unwrap().keys().cloned());
        absent.extend(self.last_sent.lock().unwrap().keys().cloned());
        absent.extend(self.sleep.handed.lock().unwrap().keys().cloned());
        absent.extend(self.sleep.went_on.lock().unwrap().keys().cloned());
        absent.extend(self.modes_read.lock().unwrap().keys().cloned());
        absent.extend(self.courier.instances());
        absent.retain(|id| !live.contains_key(id));
        if absent.is_empty() {
            return Ok(());
        }
        let exited = self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                absent.retain(|id| {
                    tree.instance(id).is_ok_and(|p| {
                        p.lifecycle_state == axon_proto::v2::PaneLifecycleState::Exited
                    })
                });
                Ok(absent)
            })
            .await?;
        let kept = |id: &axon_proto::address::InstanceId| !exited.contains(id);
        self.drafts.lock().unwrap().retain(|id, _| kept(id));
        self.keys_under_way.lock().unwrap().retain(|id, _| kept(id));
        self.takes.lock().unwrap().retain(|id, _| kept(id));
        self.hook_reports.lock().unwrap().retain(|id, _| kept(id));
        self.dialogs.lock().unwrap().retain(kept);
        self.statuses.lock().unwrap().retain(|id, _| kept(id));
        self.starting.lock().unwrap().retain(|id, _| kept(id));
        self.histories_read.lock().unwrap().retain(|id, _| kept(id));
        self.usages_read.lock().unwrap().retain(|id, _| kept(id));
        self.last_sent.lock().unwrap().retain(|id, _| kept(id));
        (self.sleep.handed.lock().unwrap()).retain(|id, _| kept(id));
        (self.sleep.went_on.lock().unwrap()).retain(|id, _| kept(id));
        self.modes_read.lock().unwrap().retain(|id, _| kept(id));
        self.courier.forget(|id| exited.contains(id));
        Ok(())
    }

    /// Whether the input box of this launch holds unsent text.
    pub(crate) async fn input_draft(
        &self,
        instance: &axon_proto::address::InstanceId,
    ) -> Result<InputDraft> {
        if let Some(state) = self.drafts.lock().unwrap().get(instance) {
            return Ok(state.summary());
        }
        let id = instance.clone();
        let stored = self
            .db(move |m| Ok(DraftService::new(m.store.clone()).get(id.as_str())?))
            .await?;
        // Keys may have arrived during the read. They know better.
        Ok(self
            .drafts
            .lock()
            .unwrap()
            .entry(instance.clone())
            .or_insert_with(|| DraftState::restored(stored))
            .summary())
    }

    /// Correct what the keys suggest by something the agent has reported.
    fn settle_input(
        &self,
        instance: &axon_proto::address::InstanceId,
        change: impl FnOnce(&mut DraftState),
    ) -> Result<()> {
        let drafts = DraftService::new(self.store.clone());
        let mut states = self.drafts.lock().unwrap();
        let state = match states.entry(instance.clone()) {
            Entry::Occupied(state) => state.into_mut(),
            Entry::Vacant(slot) => {
                slot.insert(DraftState::restored(drafts.get(instance.as_str())?))
            }
        };
        let before = state.stored();
        change(state);
        let after = state.stored();
        drop(states);
        if after != before {
            drafts.set(instance.as_str(), after)?;
        }
        Ok(())
    }

    /// Agents do not report that a command was allowed, only that it ended,
    /// which can take long.
    fn note_choice(&self, instance: &axon_proto::address::InstanceId) {
        let (last, answered) = {
            let mut dialogs = self.dialogs.lock().unwrap();
            let before = dialogs.requests(instance);
            let last = dialogs.answered(instance);
            (last, gone(before, &dialogs.requests(instance)))
        };
        if !last && answered.is_empty() {
            return;
        }
        let id = instance.clone();
        self.in_background(move |m| {
            let sessions = SessionService::new(m.store.clone());
            let Some(mut record) = sessions.by_instance(id.as_str())?.filter(|r| r.active) else {
                return Ok(());
            };
            for request in &answered {
                sessions.expire_prompt(&record.session.id, &record.run_id, request)?;
            }
            {
                // The agent may have reported something newer.
                let dialogs = m.dialogs.lock().unwrap();
                if !last || dialogs.is_open(&id) || !dialogs.is_closing(&id) {
                    return Ok(());
                }
            }
            sessions.expire_prompts(&record.session.id, &record.run_id)?;
            record.session.status = SessionStatus::Running;
            record.session.unread_count = 0;
            m.publish_session(&mut record, false, &[])?;
            Ok(())
        });
    }

    /// Call this when the session of the agent is stored, not before: with the
    /// menu gone, messages can follow at once.
    fn conversation_began(
        &self,
        instance: &axon_proto::address::InstanceId,
        id: String,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        self.settle_input(instance, |d| {
            if d.has_begun(at) {
                // That command is over, and no menu is open.
                d.tracker.reported();
            }
            if d.commanded.is_some_and(|sent| sent < at) {
                d.menu_closed = Some(at);
            }
            d.conversation = Some((id, at));
        })
    }

    fn store_draft(&self, instance: &axon_proto::address::InstanceId) {
        let id = instance.clone();
        self.in_background(move |m| {
            // Store what holds now: more keys may have followed.
            let now = m.drafts.lock().unwrap().get(&id).map(DraftState::stored);
            let drafts = DraftService::new(m.store.clone());
            Ok(drafts.set(id.as_str(), now.unwrap_or_default())?)
        });
    }

    /// Keys must not wait for the database.
    fn in_background(&self, f: impl FnOnce(&Mesh) -> Result<()> + Send + 'static) {
        let m = self.clone();
        tokio::spawn(async move {
            if let Err(error) = m.db(f).await {
                tracing::warn!(%error, "cannot store what the keys did");
            }
        });
    }

    /// Whether hooks of this agent have arrived since the daemon started.
    fn has_reported(&self, instance: &axon_proto::address::InstanceId) -> bool {
        self.hook_reports.lock().unwrap().contains_key(instance)
    }

    /// What was typed into the dialog has gone with it. If it was answered, the
    /// answer was submitted, and the rest was typed after that, into the box.
    fn dialog_closed(
        &self,
        instance: &axon_proto::address::InstanceId,
        answered: bool,
    ) -> Result<()> {
        if self.dialogs.lock().unwrap().is_open(instance) {
            return Ok(());
        }
        self.settle_input(instance, |d| {
            if answered && d.dialog.holds_text() {
                d.tracker.unsure();
            }
            d.dialog = Default::default();
        })
    }

    /// The agent is gone, and another one may start in the same shell.
    fn forget_agent(&self, instance: &axon_proto::address::InstanceId) -> Result<()> {
        self.hook_reports.lock().unwrap().remove(instance);
        self.doubt_unsettled(instance)?;
        self.dialogs.lock().unwrap().clear(instance);
        self.histories_read.lock().unwrap().remove(instance);
        self.usages_read.lock().unwrap().remove(instance);
        self.courier.forget(|id| id == instance);
        self.settle_input(instance, |d| {
            d.dialog = Default::default();
            d.boxed = None;
            d.prompted();
            d.not_interrupted();
            (d.stopping, d.supposed_end) = (None, None);
        })
    }

    /// Something was sent then from here, which begins a turn or belongs to the
    /// one that is under way. An Esc before it tells nothing any more.
    fn sent_after_esc(
        &self,
        instance: &axon_proto::address::InstanceId,
        at: chrono::DateTime<chrono::Utc>,
    ) {
        if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
            draft.turn_began(at);
        }
    }

    /// What may have reached the last agent is not in the box of the next one,
    /// so it need not wait there as long as usual.
    fn doubt_unsettled(&self, instance: &axon_proto::address::InstanceId) -> Result<()> {
        let tree = WorkspaceTreeService::new(self.store.clone());
        let Ok(pane) = tree.instance(instance) else {
            return Ok(());
        };
        for claim in DispatchService::new(self.store.clone()).unknown(&pane.pane_key)? {
            if claim.item().instance_id == *instance {
                let mut vanished = self.vanished.lock().unwrap();
                vanished.entry(claim.item().id).or_default();
            }
        }
        Ok(())
    }

    /// The agent reported a message after the delivery had been given up. Then
    /// nobody needs to look whether it arrived. Returns the settled items.
    fn confirm_late(
        &self,
        pane: &axon_proto::address::PaneKey,
        instance: &axon_proto::address::InstanceId,
    ) -> Result<Vec<i64>> {
        use axon_dispatch::dispatch::{Delivery, WriteOutcome};
        let service = DispatchService::new(self.store.clone());
        let mut settled = Vec::new();
        for claim in service.unknown(pane)? {
            let item = claim.item();
            let arrived = match &item.delivery {
                // A part of it, or its id alone, may come from anywhere.
                Delivery::Dispatch(request) => self.was_reported(
                    instance,
                    &without_space(&workers::dispatch_pointer(request)?),
                ),
                Delivery::Prompt(prompt) => self
                    .hook_reports
                    .lock()
                    .unwrap()
                    .get(instance)
                    .is_some_and(|r| r.prompts.iter().any(|p| is_prompt(p, &prompt.text))),
            };
            if item.instance_id == *instance && arrived {
                let now = chrono::Utc::now().timestamp();
                service.reconcile_unknown(&claim, WriteOutcome::Delivered, now)?;
                settled.push(claim.item().id);
            }
        }
        if !settled.is_empty() {
            self.notify.notify_one();
            self.heartbeat_wake.notify_one();
        }
        Ok(settled)
    }

    /// The same, from prompts and when they were sent, as the session file or a
    /// hook tells. Only those since the delivery began count.
    ///
    /// If other words have left the box since then, these may not wait there any
    /// more. `give_up_lost` decides about that once the agent has come to rest,
    /// because until then it may still have the message in a queue of its own.
    fn settle_by_prompts(
        &self,
        pane: &axon_proto::address::PaneKey,
        instance: &axon_proto::address::InstanceId,
        prompts: &[(String, chrono::DateTime<chrono::Utc>)],
    ) -> Result<()> {
        use axon_dispatch::dispatch::{Delivery, WriteOutcome};
        if prompts.is_empty() {
            return Ok(());
        }
        let service = DispatchService::new(self.store.clone());
        for claim in service.unknown(pane)? {
            let item = claim.item();
            if item.instance_id != *instance {
                continue;
            }
            // An older version did not note when. It ended before this one started.
            let since = claim.claimed_at().unwrap_or(self.started);
            let message = match &item.delivery {
                Delivery::Prompt(prompt) => prompt.text.clone(),
                Delivery::Dispatch(request) => workers::dispatch_pointer(request)?,
            };
            let mut others = false;
            let mut arrived = false;
            for (text, sent) in prompts {
                if !sent_since(*sent, since, long(&message)) {
                    continue;
                }
                let text = without_space(text);
                if is_prompt(&text, &message) {
                    arrived = true;
                } else if !text.contains(&without_space(&message)) {
                    others |= from_box(&text)
                        && !self.courier.has_sent(instance, &text)
                        && *sent >= since + chrono::Duration::seconds(GONE_AFTER_SECS);
                }
            }
            if arrived {
                let now = chrono::Utc::now().timestamp();
                service.reconcile_unknown(&claim, WriteOutcome::Delivered, now)?;
                self.vanished.lock().unwrap().remove(&item.id);
                self.forget_status(instance);
                self.heartbeat_wake.notify_one();
            } else if others {
                let mut vanished = self.vanished.lock().unwrap();
                vanished.entry(item.id).or_default();
            } else {
                continue;
            }
            self.notify.notify_one();
        }
        Ok(())
    }

    fn was_reported(&self, instance: &axon_proto::address::InstanceId, prompt: &str) -> bool {
        if prompt.is_empty() {
            return false;
        }
        self.hook_reports
            .lock()
            .unwrap()
            .get(instance)
            .is_some_and(|r| r.prompts.iter().any(|p| p.contains(prompt)))
    }

    fn note_prompt_report(
        &self,
        instance: &axon_proto::address::InstanceId,
        provider: ProviderId,
        kind: axon_providers::NormalizedHookEventType,
        payload: &serde_json::Value,
    ) -> Result<()> {
        use axon_providers::NormalizedHookEventType::{SessionEnd, SessionStart, UserPrompt};
        if kind == SessionEnd {
            return self.forget_agent(instance);
        }
        let prompt = payload["prompt"].as_str().unwrap_or_default();
        // The agent wakes itself with these, whatever the user has open.
        let by_itself =
            prompt.trim_start().starts_with("<task-notification") || payload["by_itself"] == true;
        let interrupted = payload["hook_event_name"] == "Interrupt";
        // One that came past the input box does not end a stop. Its report can
        // be late.
        if interrupted
            || kind == SessionStart
            || kind == UserPrompt && !by_itself && !self.courier.has_sent(instance, prompt)
        {
            self.courier.note_stop(instance, interrupted);
        }
        if interrupted || matches!(kind, SessionStart | UserPrompt) && !by_itself {
            self.settle_input(instance, |d| {
                // A new turn has begun, whoever has asked for it. The report of
                // one that was stopped at once can be late.
                if !interrupted {
                    d.turn_began(chrono::Utc::now() - chrono::Duration::seconds(2));
                }
                let ours = match prompt.trim().is_empty() {
                    true => d.passed == Some(d.tracker.submits()),
                    false => self.courier.has_sent(instance, prompt),
                };
                if kind == UserPrompt && !interrupted && ours {
                    return;
                }
                d.dialog = Default::default();
                if interrupted {
                    d.reported();
                } else {
                    // Whatever was in the box has been sent, or is gone.
                    d.prompted();
                    d.not_interrupted();
                }
                if kind == UserPrompt && !interrupted {
                    d.prompt_reported(prompt);
                }
            })?;
        }
        let mut reports = self.hook_reports.lock().unwrap();
        let new = || HookReports {
            provider,
            prompts: Default::default(),
        };
        let reports = reports.entry(instance.clone()).or_insert_with(new);
        if reports.provider != provider {
            *reports = new();
        }
        if kind == UserPrompt && !prompt.is_empty() {
            reports.prompts.push_back(without_space(prompt));
            if reports.prompts.len() > 32 {
                reports.prompts.pop_front();
            }
            self.prompt_reported.notify_waiters();
        }
        Ok(())
    }

    /// Call this before sending a message. False if the agent does not report
    /// the prompts that it gets.
    fn expect_prompt_report(&self, instance: &axon_proto::address::InstanceId) -> bool {
        let mut reports = self.hook_reports.lock().unwrap();
        let Some(reports) = reports.get_mut(instance) else {
            return false;
        };
        reports.prompts.clear();
        // The others were not seen to report prompts sent during a turn.
        reports.provider == ProviderId::Claude
    }

    async fn prompt_was_reported(
        &self,
        instance: &axon_proto::address::InstanceId,
        prompt: &str,
    ) -> bool {
        let prompt = without_space(prompt);
        let limit = Duration::from_millis(
            self.prompt_report_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        tokio::time::timeout(limit, async {
            loop {
                let next = self.prompt_reported.notified();
                tokio::pin!(next);
                next.as_mut().enable();
                if self.was_reported(instance, &prompt) {
                    return;
                }
                next.await;
            }
        })
        .await
        .is_ok()
    }

    fn note_status(&self, record: &axon_dispatch::SessionRecord) -> Result<()> {
        let instance: axon_proto::address::InstanceId = record.instance_id.parse()?;
        if record.session.status != SessionStatus::Idle {
            self.starting.lock().unwrap().remove(&instance);
            // What is open after a turn is not from the command before it.
            if let Some(draft) = self.drafts.lock().unwrap().get_mut(&instance) {
                draft.phone_command = None;
                draft.supposed_end = None;
            }
        }
        self.statuses
            .lock()
            .unwrap()
            .insert(instance, record.active.then_some(record.session.status));
        Ok(())
    }

    /// The stored status was changed elsewhere. Read it again when needed.
    fn forget_status(&self, instance: &axon_proto::address::InstanceId) {
        self.statuses.lock().unwrap().remove(instance);
    }

    /// None if no agent runs there.
    async fn agent_status(
        &self,
        instance: &axon_proto::address::InstanceId,
    ) -> Result<Option<SessionStatus>> {
        if let Some(status) = self.statuses.lock().unwrap().get(instance) {
            return Ok(*status);
        }
        let id = instance.clone();
        let stored = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await?
            .and_then(|r| r.active.then_some(r.session.status));
        let mut statuses = self.statuses.lock().unwrap();
        Ok(*statuses.entry(instance.clone()).or_insert(stored))
    }

    /// Something is done to the agent that may change what it does without asking.
    async fn note_mode_key(
        &self,
        instance: &axon_proto::address::InstanceId,
        at: chrono::DateTime<chrono::Utc>,
    ) {
        if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
            draft.mode_key = draft.mode_key.max(Some(at));
        }
        let id = instance.clone();
        let stored = self.db(move |m| {
            let sleep = axon_dispatch::sleep::SleepService::new(m.store.clone());
            Ok(sleep.note_mode_key(id.as_str(), at)?)
        });
        if let Err(error) = stored.await {
            tracing::warn!(%error, "cannot note what may change the mode of an agent");
        }
    }

    /// What keys have to know about the agent: its status, and what was in its input box
    /// before the daemon started. None if the database does not answer at once.
    async fn known_to_keys(
        &self,
        instance: &axon_proto::address::InstanceId,
    ) -> Result<Option<Option<SessionStatus>>> {
        let last = *self.keys_went_on.lock().unwrap();
        let limit = match last.is_some_and(|at| at.elapsed() < KEYS_WAIT_AGAIN) {
            true => Duration::ZERO,
            false => KEYS_WAIT,
        };
        let known = async {
            let status = self.agent_status(instance).await?;
            self.input_draft(instance).await?;
            Ok(status)
        };
        match tokio::time::timeout(limit, known).await {
            Ok(known) => known.map(Some),
            Err(_) => {
                *self.keys_went_on.lock().unwrap() = Some(std::time::Instant::now());
                Ok(None)
            }
        }
    }

    /// Call before the keys are written, so that no message can slip in
    /// behind text that is on its way.
    pub(crate) async fn note_input(
        &self,
        instance: &axon_proto::address::InstanceId,
        bytes: &[u8],
    ) -> Result<()> {
        use axon_mux::draft::{DraftTracker, MenuKey, menu_keys};
        let known = self.known_to_keys(instance).await?;
        let status = known.unwrap_or_else(|| {
            let statuses = self.statuses.lock().unwrap();
            statuses.get(instance).copied().flatten()
        });
        let mut choices = 0;
        // Whether these keys refuse the dialog, and whether by Esc.
        let mut refuses = None;
        // Whether they send text.
        let mut sends = false;
        // Whether they may change what the agent does without asking.
        let mut is_mode_key = false;
        let changed = {
            let mut drafts = self.drafts.lock().unwrap();
            let state = drafts.entry(instance.clone()).or_default();
            state.last_key = Some(chrono::Utc::now());
            state.disturb();
            let before = state.stored();
            let mut feed = |tracker: &mut DraftTracker| {
                let before = tracker.mode_keys();
                tracker.feed(bytes);
                is_mode_key |= tracker.mode_keys() != before;
            };
            if axon_mux::draft::has_esc(bytes) {
                state.last_esc = state.last_key;
            }
            if status == Some(SessionStatus::Waiting) {
                // These keys go to the dialog, not into the input box.
                if state.dialog.is_clean()
                    && let Some(keys) = menu_keys(bytes)
                {
                    // Shift+Tab is one of them.
                    feed(&mut DraftTracker::default());
                    let takes = |k: &&MenuKey| matches!(k, MenuKey::Enter | MenuKey::Number(1..=3));
                    choices = keys.iter().filter(takes).count();
                    refuses = keys.contains(&MenuKey::No).then_some(false);
                } else {
                    let typed = state.dialog.holds_text();
                    let submits = state.dialog.submits();
                    feed(&mut state.dialog);
                    // The dialog may be gone already.
                    sends = state.dialog.submits() != submits;
                    // The text belongs to the choice.
                    let enter = menu_keys(bytes) == Some(vec![MenuKey::Enter]);
                    choices = usize::from(typed && !state.dialog.holds_text() && enter);
                }
                if axon_mux::draft::has_esc(bytes) {
                    refuses = Some(true);
                }
            } else {
                if state.dialog.holds_text() {
                    state.tracker.unsure();
                }
                state.dialog = Default::default();
                let running = status == Some(SessionStatus::Running);
                state.tracker.during_turn(running);
                // Text and Enter can come in one piece.
                // Not Enter alone, which answers a question. In a shell, an
                // agent may have started that was not noticed yet.
                let keys = menu_keys(bytes);
                let enter = match &keys {
                    Some(keys) => keys.contains(&MenuKey::Enter),
                    None => bytes.contains(&b'\r'),
                };
                // After Esc the agent may have put its prompt back.
                let has_text = !state.tracker.is_clean() || state.interrupted;
                sends = enter && (status.is_none() || keys.is_none() || has_text);
                let (submits, menu) = (state.tracker.submits(), state.tracker.has_menu());
                let exits = state.tracker.exits();
                let escs = state.tracker.free_escs();
                feed(&mut state.tracker);
                sends |= keys.is_none() && state.tracker.submits() != submits;
                if state.tracker.exits() != exits {
                    state.menu_closed = state.last_key;
                }
                let opened = !menu && state.tracker.has_menu();
                match state.tracker.submits().wrapping_sub(submits) {
                    0 if !opened => {}
                    0 | 1 => state.steps = [state.last_key, state.steps[0]],
                    _ => state.steps = [state.last_key; 2],
                }
                // A shell command, which may start an agent with an empty box.
                let enter = bytes.ends_with(b"\r")
                    || menu_keys(bytes).is_some_and(|k| k.last() == Some(&MenuKey::Enter));
                if known == Some(None) && enter {
                    state.tracker = DraftTracker::default();
                    state.boxed = None;
                }
                // Esc in an idle agent leaves the box as it is.
                state.interrupted = state.tracker.escaped() && (state.interrupted || running);
                if state.tracker.submits() != submits {
                    (state.stopping, state.supposed_end) = (None, None);
                } else if running && state.tracker.free_escs() != escs {
                    state.stopping = state.last_key;
                    state.draws_since = None;
                }
            }
            if is_mode_key {
                state.mode_key = state.last_key;
            }
            if known.is_none() {
                // There may be more in the box, or these keys were for a dialog.
                state.tracker.unsure();
            }
            state.stored() != before
        };
        if is_mode_key {
            let at = chrono::Utc::now();
            match status {
                // Before it is written, or the next daemon would not know of it.
                Some(_) => self.note_mode_key(instance, at).await,
                // Most likely a command of a shell, which should not have to wait.
                None => {
                    let (mesh, id) = (self.clone(), instance.clone());
                    tokio::spawn(async move { mesh.note_mode_key(&id, at).await });
                }
            }
        }
        if sends {
            let mut last = self.last_sent.lock().unwrap();
            last.insert(instance.clone(), chrono::Utc::now());
        }
        if let Some(by_esc) = refuses {
            self.dialogs.lock().unwrap().refuse_first(instance, by_esc);
        }
        for _ in 0..choices {
            self.note_choice(instance);
        }
        if changed {
            self.store_draft(instance);
        }
        Ok(())
    }

    pub(crate) fn wake_peer_feed(&self, node: &str) {
        if let Some(wake) = self.peer_wakes.get(node) {
            wake.notify_one();
        }
    }

    /// The Store has a single synchronous WAL connection. Queue on an
    /// asynchronous permit before taking a blocking thread. Cancellation
    /// keeps the permit with the actual operation until it has returned.
    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Mesh) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let m = self.clone();
        self.database.call(move || f(&m)).await
    }

    fn routes(&self, private: bool) -> Router {
        let control = Router::new()
            .nest("/v1", control::routes().merge(rest::routes()))
            .route("/v1/events", get(events::page))
            .route("/v1/ws", get(events::upgrade))
            .route("/v1/presence", get(presence::get).post(presence::update))
            .route("/v1/voice/config", get(rest::voice_config))
            .route_layer(middleware::from_fn_with_state(self.clone(), auth::client));
        let clients = Router::new()
            .route("/v1/peers", get(peers::list))
            .route("/v1/panes", get(peers::panes).post(panes::create))
            .route("/v1/dispatch", post(bus::dispatch))
            .route("/v1/reply", post(bus::reply))
            .route("/v1/channels", post(bus::create))
            .route("/v1/channels/accept", post(bus::accept_by_path))
            .route("/v1/channels/{owner}/{id}", get(bus::read))
            .route("/v1/channels/{owner}/{id}/append", post(bus::append))
            .route("/v1/channels/{owner}/{id}/accept", post(bus::accept))
            .route("/v1/ws/term", get(term::client));
        let clients = if private {
            clients
                .route(
                    "/internal/node",
                    get(|State(m): State<Mesh>| async move { Json(m.config.node_id.clone()) }),
                )
                .route("/internal/listeners", get(listen::list))
                .route("/internal/language", get(language::show))
                .route("/internal/hook", post(runtime::hook))
                .route("/internal/approval", post(asker::wait))
                .route("/internal/referral", post(referral::request))
                .route("/internal/referrals", get(referral::list))
                .route("/internal/inbox", post(mailbox::wait))
                .route("/internal/inbox/confirm", post(mailbox::confirm))
                .route("/internal/inbox/agy", post(courier::introduce))
                .merge(rest::private())
                // CLI uses the same handlers over the uid-checked socket,
                // without distributing the client bearer to child processes.
                .nest("/internal/cli", control::routes())
                .route(
                    "/internal/cli/presence",
                    get(presence::get).post(presence::update),
                )
                .route("/internal/adapter", get(adapter::upgrade))
                // Only here: a bearer token does not say which agent asks.
                .route(
                    "/internal/invoke",
                    post(invoke::request).layer(DefaultBodyLimit::max(invoke::MAX_REQUEST)),
                )
                .layer(Extension(Private))
        } else {
            clients.route_layer(middleware::from_fn_with_state(self.clone(), auth::client))
        };
        let peers = Router::new()
            .nest("/peer/v1", control::routes().merge(rest::routes()))
            .route("/peer/v1/terminal/{id}", get(term::resolve))
            .route("/peer/v1/devices/sync", post(rest::devices::sync))
            .route("/peer/v1/presence", post(events::presence))
            .route("/peer/v1/desktop-presence", post(presence::peer_sync))
            .route(refusal::HEALTH, get(peers::health))
            .route("/peer/v1/snapshot", get(peers::snapshot))
            .route("/peer/v1/events", get(peers::events))
            .route("/peer/v1/dispatch", post(bus::receive))
            .route("/peer/v1/receipts", get(bus::receipts))
            .route("/peer/v1/notify", post(bus::notify_sender))
            .route("/peer/v1/channels/{owner}/{id}", get(bus::read))
            .route("/peer/v1/channels/{owner}/{id}/append", post(bus::append))
            .route("/peer/v1/channels/{owner}/{id}/accept", post(bus::accept))
            .route("/peer/v1/watchdog/alert", post(bus::push))
            .route("/peer/v1/referral/ask", post(referral::ask))
            .route("/peer/v1/referral/act", post(referral::act))
            .route("/peer/v1/referral/decided", post(referral::decided))
            .route(
                "/peer/v1/invoke",
                post(invoke::receive).layer(DefaultBodyLimit::max(invoke::MAX_PEER_REQUEST)),
            )
            .route("/peer/v1/term", get(term::peer))
            .route_layer(middleware::from_fn_with_state(self.clone(), auth::peer))
            .route_layer(middleware::from_fn_with_state(self.clone(), refusal::layer));
        clients
            .merge(control)
            .merge(peers)
            .route("/v1/health", get(health))
            .layer(DefaultBodyLimit::max(auth::MAX_BODY))
            .with_state(self.clone())
    }

    /// When a user logs out without lingering, systemd ends the daemon, the shims
    /// and all programs at once. No record is left, and the machine has not
    /// started again. Any doubt keeps a pane: most starts of the daemon are
    /// updates, with all panes alive.
    async fn lost_panes(
        &self,
        unverified: Vec<axon_dispatch::tree::PaneInstance>,
        live: &[axon_proto::v2::ShimHandshake],
        current_boot: &str,
    ) -> (
        Vec<axon_proto::v2::ShimExitRecord>,
        Vec<axon_dispatch::tree::PaneInstance>,
    ) {
        let of_this_boot = unverified
            .iter()
            .filter(|pane| pane.boot_id.as_deref() == Some(current_boot));
        let asked = of_this_boot.filter_map(|pane| {
            Some(axon_mux::Unverified {
                id: pane.pane_key.pane_id().to_owned(),
                instance: pane.instance_id.clone(),
                child: (pane.child_pid?, pane.child_start_time?),
            })
        });
        let lost = self.mux.clear_lost(asked.collect(), live).await;
        let is_kept = |pane: &axon_dispatch::tree::PaneInstance| {
            !lost.iter().any(|lost| lost.instance == pane.instance_id)
        };
        let kept = unverified.into_iter().filter(is_kept).collect();
        let ended = |pane: axon_mux::Unverified| axon_proto::v2::ShimExitRecord {
            pane_id: pane.id,
            instance_id: pane.instance,
            exit_code: None,
            exit_reason: "shim_lost".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        };
        (lost.into_iter().map(ended).collect(), kept)
    }

    async fn startup(&self) -> Result<()> {
        let report = self.mux.reconcile_shims().await?;
        let live_handshakes = report.live.clone();
        let current_boot = axon_mux::boot_id();
        let boot_for_tree = current_boot.clone();
        // M3 performs recover_applying atomically inside reconcile_startup.
        let actions = self
            .db(move |m| {
                m.store.restart_log()?;
                let actions = WorkspaceTreeService::new(m.store.clone())
                    .reconcile_startup_for_boot(&boot_for_tree, &report.live, &report.exits)?;
                DraftService::new(m.store.clone()).prune()?;
                Ok(actions)
            })
            .await?;
        for exit in &actions.ack_exits {
            self.mux
                .ack_exit_record(&exit.pane_id, &exit.instance_id)
                .await?;
        }
        for pane in actions.retry_close {
            if let Err(e) = self
                .mux
                .kill_pane_tree(
                    pane.pane_key.pane_id(),
                    &pane.instance_id,
                    Duration::from_millis(500),
                )
                .await
            {
                tracing::warn!("retry close: {e}");
            }
        }
        tracing::info!(
            recovered = actions.recovered_applying,
            recovered_in_flight = actions.recovered_in_flight,
            reboot_exited = actions.reboot_exited.len(),
            isolated = report.isolated.len(),
            unverified = actions.unverified.len(),
            "startup reconciliation"
        );
        let recovered_unknown_dispatches = actions.recovered_unknown_dispatches;
        let ack_exits = actions.ack_exits;
        let (lost, unverified_panes) = self
            .lost_panes(actions.unverified, &live_handshakes, &current_boot)
            .await;
        let any_lost = !lost.is_empty();
        match self
            .db(move |m| {
                let tree = WorkspaceTreeService::new(m.store.clone());
                for exit in &lost {
                    tracing::info!(pane = %exit.pane_id, "nothing is left of this pane");
                    // What waits for an agent that comes back stays.
                    if let Err(error) = tree.record_lost(exit) {
                        tracing::warn!(pane = %exit.pane_id, %error, "cannot end a lost pane");
                    }
                }
                let report = axon_dispatch::PersistService::new(m.store.clone())
                    .reconcile_startup(
                        &current_boot,
                        &live_handshakes,
                        &ack_exits,
                        &unverified_panes,
                    )?;
                for (old_key, old_inst, new_key, new_inst) in &report.adopted_restores {
                    m.origins()
                        .migrate_sender(old_key, old_inst, new_key, new_inst);
                }
                if any_lost {
                    m.prune_dispatches_in_db()?;
                }
                Ok(report)
            })
            .await
        {
            Ok(persist_report) => {
                if persist_report.pending_restore > 0
                    || persist_report.without_conversation > 0
                    || persist_report.dropped_same_boot_exit > 0
                {
                    tracing::info!(
                        kept_live = persist_report.kept_live,
                        pending_restore = persist_report.pending_restore,
                        without_conversation = persist_report.without_conversation,
                        dropped_same_boot_exit = persist_report.dropped_same_boot_exit,
                        "persisted agent startup reconciliation"
                    );
                }
                if persist_report.pending_restore > 0 {
                    persist::log_restored(&self.restore_at_start().await);
                }
            }
            Err(error) => {
                tracing::warn!(%error, "persisted agent startup reconciliation failed");
            }
        }
        if let Err(error) = self.resume_sleepers().await {
            tracing::warn!(%error, "cannot go on with agents that wake up");
        }
        match self.db(|m| Ok(m.channels.recover_pending()?)).await {
            Ok(report) => {
                for (channel_id, error) in &report.failed {
                    tracing::warn!(
                        %channel_id,
                        %error,
                        "startup channel projection recovery failed; skipping"
                    );
                }
                if report.recovered > 0 || !report.failed.is_empty() {
                    tracing::info!(
                        recovered = report.recovered,
                        failed = report.failed.len(),
                        "startup channel recovery finished"
                    );
                }
            }
            Err(error) => {
                tracing::warn!(%error, "startup channel recovery query failed");
            }
        }
        let (pruned_events, pruned_dispatches, pruned_timeline) = self
            .db(|m| {
                let now = chrono::Utc::now().timestamp();
                let pruned_events = m.store.prune_events_before(now - EVENT_RETENTION_SECS)?;
                let pruned_dispatches = m.prune_dispatches_in_db()?;
                let pruned_timeline = TimelineService::new(m.store.clone())
                    .prune_jsonl_and_closed(now - AXON_TIMELINE_RETENTION_SECS)?;
                ReferralService::new(m.store.clone()).prune(now)?;
                Ok((pruned_events, pruned_dispatches, pruned_timeline))
            })
            .await?;
        if pruned_events > 0 || pruned_dispatches > 0 || pruned_timeline > 0 {
            tracing::info!(
                pruned_events,
                pruned_dispatches,
                pruned_timeline,
                "startup retention cleanup"
            );
        }
        for req in recovered_unknown_dispatches {
            self.notify_unknown_sender(&req).await;
        }
        Ok(())
    }

    pub(crate) fn track_in_flight_dispatch(&self, dispatch_id: String) -> InFlightDispatchGuard {
        self.in_flight_dispatches
            .lock()
            .unwrap()
            .insert(dispatch_id.clone());
        InFlightDispatchGuard {
            mesh: self.clone(),
            dispatch_id,
        }
    }

    pub(crate) fn remote_peer_states(
        &self,
    ) -> HashMap<String, axon_dispatch::dispatch::RemotePeerState> {
        let views = self.views.lock().unwrap();
        let mut peers = HashMap::new();
        for (node, cached) in views.iter() {
            let view = &cached.view;
            if view["online"] != true || view["snapshotComplete"] != true {
                continue;
            }
            let Some(panes) = view["snapshot"]["workspace"]["paneInstances"].as_array() else {
                continue;
            };
            // Require explicit target confirmation of pending replies / open
            // dispatches before allowing sender-side pruning. Older peers that
            // omit this field are treated as UnknownRemote (fallback TTL only).
            let Some(pending_replies) = view["snapshot"]["pendingReplyDispatchIds"].as_array()
            else {
                continue;
            };
            let mut state = axon_dispatch::dispatch::RemotePeerState {
                snapshot_fetched_at: cached.fetched_at,
                ..Default::default()
            };
            let workers = view["snapshot"]["workers"].as_array().into_iter().flatten();
            for p in panes.iter().chain(workers) {
                if let Some(key) = p["paneKey"].as_str() {
                    state.live_panes.insert(key.to_owned());
                }
            }
            if let Some(pending) = view["snapshot"]["pendingRestorePaneKeys"].as_array() {
                for key in pending.iter().filter_map(|v| v.as_str()) {
                    state.live_panes.insert(key.to_owned());
                }
            }
            for id in pending_replies.iter().filter_map(|v| v.as_str()) {
                state.pending_dispatches.insert(id.to_owned());
            }
            peers.insert(node.clone(), state);
        }
        peers
    }

    pub(crate) fn prune_dispatches_in_db(&self) -> Result<usize> {
        let remote_peers = self.remote_peer_states();
        let in_flight = self.in_flight_dispatches.lock().unwrap().clone();
        let deleted = DispatchService::new(self.store.clone()).prune_closed(
            &remote_peers,
            &in_flight,
            chrono::Utc::now().timestamp(),
        )?;
        let origins = self.origins();
        for id in &deleted {
            origins.remove(id);
        }
        Ok(deleted.len())
    }

    async fn maintenance(&self) {
        let mut tick = tokio::time::interval_at(
            tokio::time::Instant::now() + MAINTENANCE_INTERVAL,
            MAINTENANCE_INTERVAL,
        );
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stop = self.stop.clone();
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = tick.tick() => {}
            }
            if let Err(error) = self
                .db(|m| {
                    let now = chrono::Utc::now().timestamp();
                    let pruned_events = m.store.prune_events_before(now - EVENT_RETENTION_SECS)?;
                    let retired = DispatchService::new(m.store.clone())
                        .retire_exited_instances_for_boot(&axon_mux::boot_id(), now)?;
                    let pruned_dispatches = m.prune_dispatches_in_db()?;
                    let pruned_timeline = TimelineService::new(m.store.clone())
                        .prune_jsonl_and_closed(now - AXON_TIMELINE_RETENTION_SECS)?;
                    DraftService::new(m.store.clone()).prune()?;
                    ReferralService::new(m.store.clone()).prune(now)?;
                    if pruned_events > 0
                        || retired > 0
                        || pruned_dispatches > 0
                        || pruned_timeline > 0
                    {
                        tracing::info!(
                            pruned_events,
                            retired,
                            pruned_dispatches,
                            pruned_timeline,
                            "periodic retention cleanup"
                        );
                    }
                    Ok(())
                })
                .await
            {
                tracing::warn!(%error, "periodic retention cleanup failed");
            }
            self.clean_files();
        }
    }
}

/// The requests that are no longer there.
fn gone(before: Vec<String>, now: &[String]) -> Vec<String> {
    before.into_iter().filter(|id| !now.contains(id)).collect()
}

/// How long the steps at the end may take, one after the other. Whoever started
/// the daemon kills it at some time after it has asked it to stop: launchd after
/// 5 s, systemd after 45 s on Fedora and 90 s elsewhere.
struct End {
    servers: Duration,
    workers: Duration,
    /// The reader of the transcripts writes what it has read.
    transcripts: Duration,
    sockets: Duration,
    /// Writes that have been asked for, and the one that is under way.
    database: Duration,
}

const END: End = if cfg!(target_os = "macos") {
    End {
        servers: Duration::from_millis(1000),
        workers: Duration::from_millis(1000),
        transcripts: Duration::from_millis(1500),
        sockets: Duration::from_millis(500),
        database: Duration::from_millis(1000),
    }
} else {
    End {
        servers: Duration::from_secs(5),
        workers: Duration::from_secs(6),
        transcripts: Duration::from_secs(15),
        sockets: Duration::from_secs(1),
        database: Duration::from_secs(15),
    }
};

/// After `serve`, for threads that still read or write a file.
pub const LAST_THREADS: Duration = if cfg!(target_os = "macos") {
    Duration::from_millis(300)
} else {
    Duration::from_secs(1)
};

/// From the wish to stop to the end of the process, whatever hangs. More than all
/// of the steps, and less than what would kill it.
pub const END_LIMIT: Duration = if cfg!(target_os = "macos") {
    Duration::from_millis(4600)
} else {
    Duration::from_secs(40)
};

/// Since the wish to stop, for a text file that is being replaced.
const LAST_WRITE: Duration = END_LIMIT
    .saturating_sub(LAST_THREADS)
    .saturating_sub(Duration::from_millis(100));

const _: () = {
    let steps = END.servers.as_millis() + END.workers.as_millis() + END.transcripts.as_millis();
    let steps = steps + END.sockets.as_millis() + END.database.as_millis();
    // The first two are taken at the same time.
    let steps = steps - END.servers.as_millis() + LAST_THREADS.as_millis();
    assert!(steps < END_LIMIT.as_millis());
};

async fn listen(config: &NodeConfig) -> Result<TcpListener> {
    let tcp = TcpListener::bind(config.listen.trim()).await?;
    ensure!(
        !config.auth_token.is_empty() || tcp.local_addr()?.ip().is_loopback(),
        "unsafe listener"
    );
    Ok(tcp)
}

pub async fn serve(
    config: NodeConfig,
    inventory: PeersConfig,
    observer: Option<Arc<dyn Observer>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    config.validate()?;
    inventory.validate()?;
    #[cfg(not(feature = "quic"))]
    ensure!(
        config.quic_listen.is_empty(),
        "quic_listen requires building with --features quic"
    );
    let mut peers = HashMap::new();
    let mut urls = std::collections::HashSet::new();
    for mut p in inventory.peers {
        let url = url::Url::parse(&p.url)?;
        ensure!(
            urls.insert(url.clone()),
            "peers.toml has the address {url} twice"
        );
        if p.id != config.node_id {
            ensure!(
                !config.cluster_secret.trim().is_empty(),
                "peers.toml has other machines, so config.toml needs a cluster_secret, the same on all of them"
            );
            ensure!(
                url.host_str()
                    .zip(url.port_or_known_default())
                    .is_none_or(|(h, p)| format!("{h}:{p}") != config.listen),
                "peers.toml calls this machine {} (its url is the `listen` address), but its name is {}. Use the same name there and in node_id",
                p.id,
                config.node_id
            );
            p.url = url.as_str().trim_end_matches('/').into();
            peers.insert(p.id.clone(), p);
        }
    }
    #[cfg(not(feature = "quic"))]
    if peers.values().any(|peer| !peer.quic_addr.is_empty()) {
        tracing::warn!(
            "peer quic_addr configured without --features quic, falling back to WebSocket (WSS for HTTPS peers)"
        );
    }
    let (config, store, channels, mux, uds, _guard, acceptor) =
        tokio::task::spawn_blocking(move || -> Result<_> {
            let acceptor = tls::acceptor(&config)?;
            // Cache the OS boot identifier here before any heartbeat or topology reads.
            axon_mux::boot_id();
            let socket = Path::new(&config.unix_socket);
            let (uds, _guard) = bind_local(socket)?;
            let mux = NativePtyBackend::new(
                &config.node_id,
                socket.parent().unwrap().join("shims"),
                socket,
                env::current_exe()?,
            )?;
            let store = Store::open(&config.db_path, &config.node_id)?;
            files::start_writing(
                Path::new(&config.db_path)
                    .parent()
                    .unwrap_or(Path::new(".")),
            )?;
            let channels = if config.allowed_workspaces.is_empty() {
                ChannelService::new_unrestricted(store.clone())?
            } else {
                // ChannelService pins physical directories and rejects symlinks in
                // document paths. Resolve only the trusted configuration roots.
                let roots = config
                    .allowed_workspaces
                    .iter()
                    .map(|p| {
                        Ok(Path::new(p)
                            .canonicalize()?
                            .to_str()
                            .context("invalid workspace")?
                            .to_owned())
                    })
                    .collect::<Result<Vec<_>>>()?;
                ChannelService::new(store.clone(), &roots)?
            };
            Ok((config, store, channels, mux, uds, _guard, acceptor))
        })
        .await??;
    let (stop, wait) = tokio::sync::watch::channel(false);
    let (mesh, worker) = Mesh::new(config, peers, store, channels, mux, wait.clone(), observer)?;
    // Only now is it certain that no other daemon runs here.
    let tcp = listen(&mesh.config).await;
    #[cfg(feature = "quic")]
    let udp = quic::Server::bind(&mesh.config, acceptor.as_ref()).await;
    let database = mesh.database.clone();
    let (reader, cancel) = tokio::sync::oneshot::channel();
    let mut transcripts = None;
    let mut stopped = None;
    let result = async {
        mesh.startup().await?;
        mesh.resume_referrals().await;
        let transcripts = transcripts.insert(mesh.follow_transcripts(cancel));
        let wait_for_stop = move || {
            let mut rx = wait.clone();
            async move {
                let _ = rx.changed().await;
            }
        };
        let public = async {
            let address = mesh.config.listen.trim();
            let again = || listen(&mesh.config);
            let mut tried = tcp;
            loop {
                let tcp = listen::wait(&mesh, listen::TCP, address, tried, again).await;
                let Some(tcp) = tcp else {
                    return Ok(());
                };
                let at = tcp.local_addr().ok();
                let routes = mesh.routes(false);
                let stopped = wait_for_stop();
                let served = async {
                    if let Some(acceptor) = acceptor.clone() {
                        axum::serve(tls::TlsListener::new(tcp, acceptor), routes)
                            .with_graceful_shutdown(stopped)
                            .await
                    } else {
                        axum::serve(tcp, routes)
                            .with_graceful_shutdown(stopped)
                            .await
                    }
                };
                tokio::select! {
                    result = served => return result,
                    _ = listen::is_gone(at) => {}
                }
                tried = again().await;
            }
        };
        let servers = async {
            #[cfg(feature = "quic")]
            let public =
                async { tokio::try_join!(public, quic::run(udp, &mesh, acceptor.as_ref())).map(|_| ()) };
            tokio::try_join!(
                public,
                axum::serve(
                    uds,
                    mesh.routes(true)
                        .into_make_service_with_connect_info::<LocalPeer>()
                )
                .with_graceful_shutdown(wait_for_stop())
            )
        };
        tokio::pin!(servers);
        let workers = mesh.workers();
        tokio::pin!(workers);
        tokio::select! {
            result = &mut servers => { result?; }
            _ = shutdown => {
                stop.send_replace(true);
                files::stop_writing();
                stopped = Some(tokio::time::Instant::now());
                let (srv_res, _) = tokio::join!(
                    tokio::time::timeout(END.servers, &mut servers),
                    tokio::time::timeout(END.workers, &mut workers),
                );
                if let Ok(result) = srv_res {
                    result?;
                }
            }
            result = transcripts => { result??; anyhow::bail!("provider worker stopped") },
            _ = mesh.project() => anyhow::bail!("event projection stopped"),
            _ = &mut workers => anyhow::bail!("delivery workers stopped"),
            _ = mesh.heartbeats() => anyhow::bail!("heartbeat stopped"),
            _ = mesh.watch_peers() => anyhow::bail!("the watch over the peers stopped"),
            _ = mesh.pushes(worker) => anyhow::bail!("push worker stopped"),
            _ = mesh.sync_presence() => anyhow::bail!("presence sync stopped"),
            _ = mesh.sync_desktop_presence() => anyhow::bail!("desktop presence sync stopped"),
            _ = mesh.outbox() => anyhow::bail!("outbox stopped"),
            _ = mesh.maintenance() => anyhow::bail!("maintenance stopped"),
            _ = priority::watch(mesh.config.cpu_priority) => anyhow::bail!("priority watch stopped"),
        }
        Ok(())
    }
    .await;
    stop.send_replace(true);
    // It may not have come so far that it heeds the other.
    drop(reader);
    if let Some(transcripts) = transcripts.filter(|t| !t.is_finished()) {
        let ended = async { transcripts.await? };
        let ended = tokio::time::timeout(END.transcripts, ended).await;
        if let Err(error) = ended.map_err(anyhow::Error::from).flatten() {
            tracing::warn!(%error, "the transcripts did not end well");
        }
    }
    // Hyper may finish the HTTP handshake before the upgraded task exits.
    // Keep the runtime alive long enough for the final stream-state frames.
    drop(mesh);
    let _ = tokio::time::timeout(END.sockets, stop.closed()).await;
    if tokio::time::timeout(END.database, database.close())
        .await
        .is_err()
    {
        tracing::warn!("the database is still busy at the end");
    }
    // It has had all the time since the wish to stop. If it is not ready even now,
    // the next start clears up.
    files::stop_writing();
    let stopped = stopped.unwrap_or_else(tokio::time::Instant::now);
    let written = tokio::task::spawn_blocking(files::wait_for_write);
    if tokio::time::timeout_at(stopped + LAST_WRITE, written)
        .await
        .is_err()
    {
        tracing::warn!("a file is still being written at the end");
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Installs `cat` under an agent's name. macOS kills an unmodified copy of
    /// a system binary, so the copy is signed again.
    pub(crate) fn copy_cat(dst: &std::path::Path) -> Result<()> {
        std::fs::copy("/bin/cat", dst)?;
        #[cfg(target_os = "macos")]
        {
            let signed = std::process::Command::new("/usr/bin/codesign")
                .args(["--force", "--sign", "-"])
                .arg(dst)
                .status()?;
            anyhow::ensure!(signed.success(), "codesign failed for {}", dst.display());
            // The first launch of a new binary is slow.
            let warm = std::process::Command::new(dst)
                .stdin(std::process::Stdio::null())
                .status()?;
            anyhow::ensure!(warm.success(), "cannot run {}", dst.display());
        }
        Ok(())
    }

    pub(super) fn search_fixture() -> Result<(tempfile::TempDir, Mesh)> {
        let dir = tempfile::tempdir()?;
        let config = NodeConfig {
            node_id: "a".into(),
            cluster_secret: "test-secret".into(),
            ..Default::default()
        };
        let store = Store::open(":memory:", "a")?;
        let channels = ChannelService::new(store.clone(), &[])?;
        let mux = NativePtyBackend::new(
            "a",
            dir.path().join("shims"),
            dir.path().join("socket"),
            "unused",
        )?;
        let peer = PeerEntry {
            id: "b".into(),
            url: "http://127.0.0.1:0".into(),
            quic_addr: String::new(),
        };
        let (mesh, _) = Mesh::new(
            config,
            [("b".into(), peer)].into(),
            store,
            channels,
            mux,
            tokio::sync::watch::channel(false).1,
            None,
        )?;
        Ok((dir, mesh))
    }

    /// It may be called something else every day, for example by the network.
    #[test]
    fn a_new_host_name_does_not_rename_the_machine() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (file, db) = (dir.path().join("config.toml"), dir.path().join("axon.db"));
        let name = |line: &str| -> Result<String> {
            let text = format!("{line}\ndb_path = \"{}\"\n", db.display());
            Ok(config_from(&file, &text)?.0.node_id)
        };
        let of_the_host = NodeConfig::default().node_id;
        assert_eq!(name("")?, of_the_host, "there is no database yet");
        assert!(!db.exists());
        drop(Store::open(&db, "as-it-was")?);
        assert_eq!(name("")?, "as-it-was");
        // Then the daemon says what to do.
        assert_eq!(name("node_id = \"other\"")?, "other");
        fs::write(&db, "no database")?;
        assert_eq!(name("")?, of_the_host);
        Ok(())
    }

    #[cfg(not(feature = "quic"))]
    #[tokio::test]
    async fn rejects_quic_listener_before_opening_sockets_or_tls_files() {
        let config = super::NodeConfig {
            quic_listen: "127.0.0.1:7421".into(),
            tls_cert: "unused.crt".into(),
            tls_key: "unused.key".into(),
            ..Default::default()
        };
        let err = super::serve(config, Default::default(), None, async {})
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "quic_listen requires building with --features quic"
        );
    }

    #[test]
    fn smoke() {
        assert_eq!(super::crate_name(), "axon-mesh");
    }

    #[tokio::test]
    async fn startup_succeeds_when_pending_channel_doc_is_unwritable() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let store = Store::open(":memory:", "a")?;
        let channels = ChannelService::new_unrestricted(store.clone())?;
        let doc = dir.path().join("removed/task.md");
        let id = channels
            .create(&doc, "# Test\n\n## Task — a → b\n\nbrief")?
            .channel_id;
        // Make parent dir read-only so append records pending=1 in SQLite
        // while the subsequent publish fails.
        let parent = doc.parent().unwrap();
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o500))?;
        let append_res = channels.append(
            &id,
            &axon_proto::v2::ChannelAppendRequest {
                dispatch_id: None,
                round: None,
                section_id: "s1".into(),
                kind: axon_proto::v2::ChannelAppendKind::Report,
                heading: "## Report".into(),
                body: "details".into(),
                status_line: Some("DONE: ok".into()),
            },
        );
        assert!(append_res.is_err());

        let config = NodeConfig {
            node_id: "a".into(),
            cluster_secret: "test-secret".into(),
            ..Default::default()
        };
        let mux = NativePtyBackend::new(
            "a",
            dir.path().join("shims"),
            dir.path().join("socket"),
            "unused",
        )?;
        let (mesh, _) = Mesh::new(
            config,
            HashMap::new(),
            store,
            channels,
            mux,
            tokio::sync::watch::channel(false).1,
            None,
        )?;
        let res = mesh.startup().await;
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        res?;
        Ok(())
    }

    #[tokio::test]
    async fn close_dead_shim_and_stuck_creating_pane_transitions_directly_to_exited() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let store = Store::open(":memory:", "a")?;
        let channels = ChannelService::new_unrestricted(store.clone())?;
        let config = NodeConfig {
            node_id: "a".into(),
            cluster_secret: "test-secret".into(),
            ..Default::default()
        };
        let mux = NativePtyBackend::new(
            "a",
            dir.path().join("shims"),
            dir.path().join("socket"),
            "unused",
        )?;
        let (mesh, _) = Mesh::new(
            config,
            HashMap::new(),
            store.clone(),
            channels,
            mux,
            tokio::sync::watch::channel(false).1,
            None,
        )?;
        let tree = WorkspaceTreeService::new(store.clone());
        // 1. Live pane on current boot whose shim died (no controller, no .sock).
        let live_pane =
            tree.create_initial_window("s1", Some("S1"), "w1", "W1", "p-dead", (80, 24))?;
        tree.mark_live(&axon_proto::v2::ShimHandshake {
            min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p-dead".into(),
            instance_id: live_pane.instance_id.clone(),
            child_pid: 999_999,
            child_start_time: 1,
            output_offset: 0,
            control_gen: 1,
        })?;
        // 2. Stuck creating pane (e.g. spawn timeout) with no shim.
        let creating_pane =
            tree.create_initial_window("s1", None, "w2", "W2", "p-creating", (80, 24))?;

        assert!(!mesh.local_topology().await?.hosts[0].snapshot_complete);

        let _ = panes::close(mesh.clone(), live_pane.pane_key.clone(), false)
            .await
            .map_err(|_| anyhow::anyhow!("closing dead-shim live pane failed"))?;
        assert_eq!(
            tree.instance(&live_pane.instance_id)?.lifecycle_state,
            axon_proto::v2::PaneLifecycleState::Exited
        );

        let _ = panes::close(mesh.clone(), creating_pane.pane_key.clone(), false)
            .await
            .map_err(|_| anyhow::anyhow!("closing stuck creating pane failed"))?;
        assert_eq!(
            tree.instance(&creating_pane.instance_id)?.lifecycle_state,
            axon_proto::v2::PaneLifecycleState::Exited
        );

        assert!(mesh.local_topology().await?.hosts[0].snapshot_complete);
        Ok(())
    }

    #[tokio::test]
    async fn a_process_is_known_to_be_in_a_pane_that_is_still_being_created() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Store::open(":memory:", "a")?;
        let (mesh, _) = Mesh::new(
            NodeConfig {
                node_id: "a".into(),
                cluster_secret: "test-secret".into(),
                ..Default::default()
            },
            HashMap::new(),
            store.clone(),
            ChannelService::new_unrestricted(store.clone())?,
            NativePtyBackend::new(
                "a",
                dir.path().join("shims"),
                dir.path().join("socket"),
                "unused",
            )?,
            tokio::sync::watch::channel(false).1,
            None,
        )?;
        let pid = std::process::id();
        assert!(mesh.caller_pane(pid).await?.is_none());

        // As `spawn` does it. This process stands for the command in the pane.
        let guard = mesh.lifecycle.lock().await;
        let tree = WorkspaceTreeService::new(store.clone());
        let pane = tree.create_initial_window("s1", Some("S1"), "w1", "W1", "p-new", (80, 24))?;
        let asked = tokio::spawn({
            let mesh = mesh.clone();
            async move { mesh.caller_pane(pid).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!asked.is_finished());
        tree.mark_live(&axon_proto::v2::ShimHandshake {
            min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p-new".into(),
            instance_id: pane.instance_id.clone(),
            child_pid: pid,
            child_start_time: axon_mux::read_start_time(pid).unwrap(),
            output_offset: 0,
            control_gen: 1,
        })?;
        drop(guard);
        assert_eq!(asked.await??.unwrap().pane_key, pane.pane_key);
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_snapshot_still_syncs_peer_events_without_false_pane_removal() -> Result<()>
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let owner_dir = tempfile::tempdir()?;
        let owner_store = Store::open(":memory:", "owner")?;
        let (owner_stop_tx, owner_stop_rx) = tokio::sync::watch::channel(false);
        let (owner, _) = Mesh::new(
            NodeConfig {
                node_id: "owner".into(),
                cluster_secret: "test-secret".into(),
                ..Default::default()
            },
            [(
                "gw".into(),
                PeerEntry {
                    id: "gw".into(),
                    url: "http://127.0.0.1:0".into(),
                    quic_addr: String::new(),
                },
            )]
            .into(),
            owner_store.clone(),
            ChannelService::new_unrestricted(owner_store.clone())?,
            NativePtyBackend::new(
                "owner",
                owner_dir.path().join("shims"),
                owner_dir.path().join("socket"),
                "unused",
            )?,
            owner_stop_rx,
            None,
        )?;
        let tree = WorkspaceTreeService::new(owner_store.clone());
        let live = tree.create_initial_window("s1", Some("S1"), "w1", "W1", "p-live", (80, 24))?;
        tree.mark_live(&axon_proto::v2::ShimHandshake {
            min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p-live".into(),
            instance_id: live.instance_id.clone(),
            child_pid: 999_998,
            child_start_time: 1,
            output_offset: 0,
            control_gen: 1,
        })?;
        // A second pane stays in `creating`, making owner snapshot_complete=false.
        let _creating =
            tree.create_initial_window("s1", None, "w2", "W2", "p-creating", (80, 24))?;
        assert!(!owner.local_topology().await?.hosts[0].snapshot_complete);

        let gw_dir = tempfile::tempdir()?;
        let gw_store = Store::open(":memory:", "gw")?;
        let (gw_stop_tx, gw_stop_rx) = tokio::sync::watch::channel(false);
        let peer = PeerEntry {
            id: "owner".into(),
            url: format!("http://{}", listener.local_addr()?),
            quic_addr: String::new(),
        };
        let (gw, _) = Mesh::new(
            NodeConfig {
                node_id: "gw".into(),
                cluster_secret: "test-secret".into(),
                ..Default::default()
            },
            [("owner".into(), peer)].into(),
            gw_store.clone(),
            ChannelService::new_unrestricted(gw_store.clone())?,
            NativePtyBackend::new(
                "gw",
                gw_dir.path().join("shims"),
                gw_dir.path().join("socket"),
                "unused",
            )?,
            gw_stop_rx,
            None,
        )?;

        let server = tokio::spawn(axum::serve(listener, owner.routes(false)).into_future());
        let project = tokio::spawn({
            let gw = gw.clone();
            async move { gw.project().await }
        });

        // Emit a real owner event while owner's snapshot_complete is false.
        owner_store.append_event(
            "pane.read",
            None,
            serde_json::json!({"paneKey": "owner:p-live", "readThrough": 7}),
        )?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut saw_event = false;
        while tokio::time::Instant::now() < deadline {
            let page = gw_store.events_after(0, 200)?;
            if page
                .events
                .iter()
                .any(|e| e.event_type == "pane.read" && e.payload["readThrough"] == 7)
            {
                saw_event = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        gw_stop_tx.send_replace(true);
        owner_stop_tx.send_replace(true);
        let _ = tokio::time::timeout(Duration::from_secs(2), project).await;
        server.abort();

        assert!(
            saw_event,
            "peer event pull must not stall when snapshot_complete=false"
        );
        let final_page = gw_store.events_after(0, 200)?;
        for e in &final_page.events {
            if e.event_type == "topology.delta" {
                assert!(
                    e.payload["removedPaneKeys"]
                        .as_array()
                        .unwrap_or(&vec![])
                        .iter()
                        .all(|k| k.as_str() != Some("owner:p-live")),
                    "must not falsely remove live pane while snapshot_complete=false: {e:?}"
                );
            }
        }
        Ok(())
    }

    fn is_executable_file(path: &Path) -> bool {
        let Ok(meta) = fs::metadata(path) else {
            return false;
        };
        if !meta.is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            meta.permissions().mode() & 0o111 != 0
        }
        #[cfg(not(unix))]
        {
            true
        }
    }

    fn find_axon_binary_from(exe: &Path, cargo_target_dir: Option<&Path>) -> Option<PathBuf> {
        let bin_name = format!("axon{}", env::consts::EXE_SUFFIX);
        let mut dir = exe.parent();
        while let Some(current) = dir {
            let candidate = current.join(&bin_name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
            let at_target_root = current.file_name() == Some(std::ffi::OsStr::new("target"))
                || cargo_target_dir.is_some_and(|root| root == current)
                || current.join("CACHEDIR.TAG").is_file();
            if at_target_root {
                break;
            }
            dir = current.parent();
        }
        None
    }

    /// Locate the compiled `axon` binary across both legacy (`target/debug/deps/...`)
    /// and Cargo 1.101+ (`target/debug/build/<pkg>/<hash>/...`) test layouts.
    pub(crate) fn axon_test_binary() -> PathBuf {
        if let Some(path) = env::var_os("CARGO_BIN_EXE_axon")
            .map(PathBuf::from)
            .filter(|p| is_executable_file(p))
        {
            return path;
        }
        let exe = env::current_exe().expect("resolve current_exe for axon test binary");
        let target_dir = env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .map(|p| std::path::absolute(&p).unwrap_or(p));
        find_axon_binary_from(&exe, target_dir.as_deref()).unwrap_or_else(|| {
            panic!(
                "missing axon binary near {:?}; build it first with `cargo build -p axon-cli` before running `cargo test -p axon-mesh`",
                exe
            )
        })
    }

    #[test]
    fn axon_test_binary_walks_up_across_new_build_layout_and_stops_at_target() -> Result<()> {
        let root = tempfile::tempdir()?;
        let write_exec = |path: &Path| -> Result<()> {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(path, b"#!/bin/sh\n")?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
            Ok(())
        };

        // 1. Legacy layout: <root>/target/debug/deps/axon_mesh-abc -> <root>/target/debug/axon
        let target = root.path().join("target");
        let debug_bin = target.join("debug/axon");
        write_exec(&debug_bin)?;
        let legacy_exe = target.join("debug/deps/axon_mesh-abc");
        fs::create_dir_all(legacy_exe.parent().unwrap())?;
        assert_eq!(
            find_axon_binary_from(&legacy_exe, None),
            Some(debug_bin.clone())
        );

        // 2. Cargo 1.101 layout: <root>/target/debug/build/axon-mesh/<hash>/axon_mesh
        let new_dir = target.join("debug/build/axon-mesh/5970ef6b412e92b2");
        let new_exe = new_dir.join("axon_mesh");
        fs::create_dir_all(&new_dir)?;
        assert_eq!(
            find_axon_binary_from(&new_exe, None),
            Some(debug_bin.clone())
        );

        // 3. Decoy directory named `axon` in intermediate dir must be ignored.
        fs::create_dir_all(new_dir.join("axon"))?;
        assert_eq!(
            find_axon_binary_from(&new_exe, None),
            Some(debug_bin.clone())
        );

        // 4. Decoy non-executable file named `axon` in intermediate dir must be ignored.
        let non_exec = target.join("debug/build/axon-mesh/axon");
        fs::write(&non_exec, b"not executable")?;
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644))?;
        assert_eq!(
            find_axon_binary_from(&new_exe, None),
            Some(debug_bin.clone())
        );

        // 5. Missing binary inside target must stop at `target` and never escape to parent.
        fs::remove_file(&debug_bin)?;
        let decoy_above = root.path().join("axon");
        write_exec(&decoy_above)?;
        assert_eq!(find_axon_binary_from(&new_exe, None), None);

        // 6. Custom CARGO_TARGET_DIR marked by CACHEDIR.TAG also stops at its root.
        let custom_root = root.path().join("custom-out");
        let custom_exe = custom_root.join("debug/build/axon-mesh/deadbeef/axon_mesh");
        fs::create_dir_all(custom_exe.parent().unwrap())?;
        fs::write(
            custom_root.join("CACHEDIR.TAG"),
            b"Signature: 8a477f597d28d172789f06886806bc55\n",
        )?;
        assert_eq!(find_axon_binary_from(&custom_exe, None), None);

        Ok(())
    }
}
