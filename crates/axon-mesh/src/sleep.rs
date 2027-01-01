//! Ends the process of an agent that nobody uses, and starts it again in the same
//! place when it is wanted. See `axon_dispatch::sleep` for what is stored.
//!
//! Whatever is not certain keeps an agent awake: that only costs memory.
use std::{
    collections::{HashMap, HashSet},
    io::ErrorKind,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    Error, SessionRecord, SessionService, SleepService, WorkspaceTreeService,
    sleep::{Awake, Bedtime, Kept, Launch, SleepState, Sleeper, Stay, Wish},
    tree::PaneInstance,
};
use axon_mux::{Mux, MuxError, ProcessInfo, ProcessSnapshot, SpawnRequest};
use axon_proto::{
    address::{InstanceId, PaneKey},
    topology::EnvChange,
    v1::ERR_CONFLICT,
    v2::{GateObservation, GateState, PaneLifecycleState},
};
use axon_providers::{EnvMap, OwnStatus, ProviderId, helpers::Helpers, wake};
use axum::{
    Extension, Json,
    extract::{Path as UrlPath, State},
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::{
    Api, Mesh,
    auth::Sender,
    rest::error,
    workers::gate::{self, Foreground},
};

#[cfg(test)]
mod tests;

/// It may write out what it has in memory.
const GRACE: Duration = Duration::from_secs(8);
const LOOK: Duration = Duration::from_millis(100);
/// It has drawn its input box and nothing more for this long.
const QUIET: Duration = Duration::from_millis(250);
/// The same after a key that may have opened something, which can take a moment to show.
const QUIET_AFTER_ENTER: Duration = Duration::from_secs(1);
/// After that its terminal is shown, whatever is there.
const SHOWN_AFTER: Duration = Duration::from_secs(20);
const TIDY: Duration = Duration::from_secs(60);
/// An agent that had to stay awake is not looked at again before that.
const NOT_AGAIN: Duration = Duration::from_secs(10 * 60);
/// The name that a shell has if it was started here to wake an agent.
const WAKER: &str = "axon-wake";
const MOST_AT_ONCE: usize = 256 * 1024;

/// Settings of agents that are no secrets. They are stored.
const SETTINGS: &[&str] = &[
    axon_mux::proc::LAUNCH_COMMAND_ENV,
    "ANTHROPIC_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "CLAUDE_CODE_EFFORT_LEVEL",
    "CLAUDE_CODE_SUBAGENT_MODEL",
    "CLAUDE_CODE_MAX_OUTPUT_TOKENS",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
    "MAX_THINKING_TOKENS",
    "IS_SANDBOX",
];

/// These may be secrets, or name an account or a place. They are only compared: the
/// new launch must get them from where the old one had them.
const COMPARED: &[&str] = &[
    "PATH",
    "VIRTUAL_ENV",
    "CONDA_PREFIX",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_CUSTOM_HEADERS",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_BEARER_TOKEN_BEDROCK",
    "GOOGLE_API_KEY",
    "GEMINI_API_KEY",
    "OPENAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "OPENROUTER_API_KEY",
];

/// These say which account it has, and where it gets its answers. They are compared, too,
/// but are no secrets, so another value is noticed later as well.
const ACCOUNTS: &[&str] = &[
    "HOME",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_BEDROCK_BASE_URL",
    "ANTHROPIC_VERTEX_BASE_URL",
    "ANTHROPIC_VERTEX_PROJECT_ID",
    "ANTHROPIC_FOUNDRY_BASE_URL",
    "ANTHROPIC_FOUNDRY_RESOURCE",
    "AWS_PROFILE",
    "AWS_REGION",
    "CLOUD_ML_REGION",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_GEMINI_BASE_URL",
    "OPENAI_BASE_URL",
    "DEEPSEEK_BASE_URL",
    "OPENROUTER_BASE_URL",
];

/// What is stored, so that the next launch gets the same again.
fn stored_names(provider: ProviderId) -> impl Iterator<Item = &'static str> {
    let folders = axon_providers::config_dir_env_keys(provider);
    folders.iter().chain(SETTINGS).copied()
}

fn compared_names() -> impl Iterator<Item = &'static str> {
    COMPARED.iter().chain(ACCOUNTS).copied()
}

/// A shell can need long for its files while the machine is busy, above all after it has
/// started.
const SHELL_WITHIN: Duration = Duration::from_secs(5);
const SHELL_WITHIN_TO_WAKE: Duration = Duration::from_secs(15);

#[derive(Default)]
pub(crate) struct Sleep {
    /// Launches that wake up. Their keys go into the store. Who holds the lock decides
    /// where they go, and writes them.
    waking: Mutex<HashMap<InstanceId, Arc<tokio::sync::Mutex<()>>>>,
    /// How many clients may show this launch now, or write to it. A paused stream shows
    /// nothing, and those that tell what is on their screen are not among them.
    watched: Mutex<HashMap<InstanceId, usize>>,
    /// When it was last given a message past its input box. Until it reports something
    /// after that, the message may be nowhere else.
    pub(crate) handed: Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>,
    /// When its conversation last went on. Not every agent has hooks.
    pub(crate) went_on: Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>,
    /// When an agent was found that has to stay awake.
    refused: Mutex<HashMap<PaneKey, Instant>>,
    /// When panes were last used. It may still be on its way to the database.
    used: Mutex<HashMap<PaneKey, i64>>,
    /// When something was last done to these that may have changed their mode, as long as
    /// the database does not have it.
    unstored: Arc<Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>>,
    /// Panes whose agent is just being started again, until somebody follows it.
    starting: Mutex<HashMap<PaneKey, usize>>,
    /// Launches that somebody follows until their input box is there.
    followed: Mutex<HashSet<InstanceId>>,
    /// Somebody is looking for unused agents.
    looks: Arc<tokio::sync::Mutex<()>>,
}

/// Only in memory, and another one each time.
static THIS_RUN: LazyLock<String> = LazyLock::new(|| uuid::Uuid::new_v4().to_string());

/// A client that may show a launch.
pub(crate) struct Watch(Mesh, PaneKey, InstanceId);

impl Drop for Watch {
    fn drop(&mut self) {
        self.0.sleep.let_go(&self.2);
        self.0.note_use(&self.1);
    }
}

/// Something is being written to a launch, which must not be put to sleep meanwhile.
pub(crate) struct Hand(Mesh, InstanceId);

impl Drop for Hand {
    fn drop(&mut self) {
        self.0.sleep.let_go(&self.1);
    }
}

/// An agent is being started again.
struct Starting(Mesh, PaneKey);

impl Starting {
    fn new(mesh: &Mesh, key: &PaneKey) -> Self {
        let mut starting = mesh.sleep.starting.lock().unwrap();
        *starting.entry(key.clone()).or_default() += 1;
        Self(mesh.clone(), key.clone())
    }
}

impl Drop for Starting {
    fn drop(&mut self) {
        let mut starting = self.0.sleep.starting.lock().unwrap();
        if let Some(count) = starting.get_mut(&self.1) {
            *count -= 1;
            if *count == 0 {
                starting.remove(&self.1);
            }
        }
    }
}

/// What is known of a launch that is followed until its input box is there.
struct Follow {
    begun: Instant,
    /// Its input box was there once.
    was_ready: bool,
    /// The user has its terminal since before the daemon started, and may have typed.
    was_shown: bool,
}

/// What stands in the terminal of an agent that wakes up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum There {
    /// Its input box. This is its process.
    Box(u32),
    /// The same while it works on something, which it takes text for all the same.
    Works(u32),
    /// The agent, with something else.
    Agent,
    /// The agent with its input box, but the user has begun or opened another conversation.
    Moved,
    /// The shell that has started it, and that goes on after it.
    OnlyShell,
    Unknown,
}

impl Sleep {
    pub(crate) fn unstored(&self) -> Arc<Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>> {
        self.unstored.clone()
    }

    fn hold(&self, instance: &InstanceId) {
        let mut watched = self.watched.lock().unwrap();
        *watched.entry(instance.clone()).or_default() += 1;
    }

    fn let_go(&self, instance: &InstanceId) {
        let mut watched = self.watched.lock().unwrap();
        if let Some(count) = watched.get_mut(instance) {
            *count -= 1;
            if *count == 0 {
                watched.remove(instance);
            }
        }
    }
}

/// Why an agent is not put to sleep.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Refused {
    #[error(transparent)]
    Known(#[from] Awake),
    #[error("it is shown on a computer or a phone")]
    Shown,
    #[error("its input box may hold text that nobody has sent")]
    Draft,
    #[error("it runs `{0}`")]
    Child(String),
    #[error("it could not be started again as it was: {0}")]
    Again(String),
}

impl Refused {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Known(why) => why.code(),
            Self::Shown => "shown",
            Self::Draft => "draft",
            Self::Child(_) => "child",
            Self::Again(_) => "again",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Setting {
    /// Seconds without use. None: never.
    after: Option<i64>,
}

type Peer = Option<Extension<Sender>>;

pub(crate) async fn put_to_sleep(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(key): UrlPath<PaneKey>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        let path = format!("/peer/v1/panes/{key}/sleep");
        return Ok(Json(m.post(key.node_id(), &path, &json!({})).await?));
    }
    // It goes on if the client leaves.
    let target = key.clone();
    tokio::spawn(async move { m.sleep_now(&target, Wish::Asked).await }).await??;
    Ok(Json(json!({"paneKey":key,"sleep":SleepState::Asleep})))
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Wanted {
    /// The code of a change of its environment that the user has seen and accepts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    despite: Option<String>,
}

pub(crate) async fn wake_up(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(key): UrlPath<PaneKey>,
    Json(req): Json<Wanted>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        let path = format!("/peer/v1/panes/{key}/wake");
        return Ok(Json(m.post(key.node_id(), &path, &req).await?));
    }
    let state = m.wake_for(&key, req.despite).await?;
    let mut answer = json!({"paneKey":key,"sleep":state});
    if state == Some(SleepState::Failed)
        && let Some(row) = m.sleeper(&key).await?
    {
        answer["error"] = json!(row.error);
        answer["change"] = json!(row.change);
    }
    Ok(Json(answer))
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Seen {
    at: chrono::DateTime<Utc>,
}

/// A client has shown the user what may not have arrived.
pub(crate) async fn unsent_is_seen(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(key): UrlPath<PaneKey>,
    Json(seen): Json<Seen>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        let path = format!("/peer/v1/panes/{key}/unsent/seen");
        return Ok(Json(m.post(key.node_id(), &path, &seen).await?));
    }
    let target = key.clone();
    m.db(move |m| Ok(SleepService::new(m.store.clone()).unsent_is_seen(&target, seen.at)?))
        .await?;
    Ok(Json(json!({"paneKey":key})))
}

pub(crate) async fn setting(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(host): UrlPath<String>,
) -> Api<Setting> {
    if m.remote_host(peer, &host)? {
        let path = format!("/peer/v1/machines/{host}/sleep");
        return Ok(Json(m.get(&host, &path).await?));
    }
    Ok(Json(Setting {
        after: m.sleeps_after(),
    }))
}

pub(crate) async fn set(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(host): UrlPath<String>,
    Json(req): Json<Setting>,
) -> Api<Setting> {
    if m.remote_host(peer, &host)? {
        let path = format!("/peer/v1/machines/{host}/sleep");
        return Ok(Json(m.post(&host, &path, &req).await?));
    }
    if req.after.is_some_and(|after| after < 60) {
        return Err(Error::Invalid("an agent must be unused for a minute or more").into());
    }
    let after = req.after;
    m.db(move |m| {
        let sleep = SleepService::new(m.store.clone());
        if after.is_some() && sleep.sleeps_after().is_none() {
            // Nobody has watched until now who uses what, so it counts from here on.
            let panes = WorkspaceTreeService::new(m.store.clone()).snapshot()?;
            let keys: Vec<_> = (panes.pane_instances.into_iter())
                .map(|p| p.pane_key)
                .collect();
            sleep.note_use(&keys, Utc::now().timestamp())?;
        }
        Ok(sleep.set_sleeps_after(after)?)
    })
    .await?;
    m.sleep.refused.lock().unwrap().clear();
    Ok(Json(req))
}

/// All that was found out about an agent that can be put to sleep.
struct Ready {
    bed: Bedtime,
    /// When its hooks have last reported anything.
    reported: Option<i64>,
    agent: u32,
    helpers: Helpers,
}

/// The processes of a pane as they are now, and not those of an earlier launch.
async fn processes_of(pane: &PaneInstance) -> Result<Vec<ProcessInfo>> {
    let (child_pid, start) = (pane.child_pid, pane.child_start_time);
    tokio::task::spawn_blocking(move || {
        let pid = child_pid.context("no process")?;
        let snapshot = ProcessSnapshot::capture()?;
        ensure!(axon_mux::read_start_time(pid) == start, "another process");
        let tty = &snapshot.get(pid).context("no process")?.tty;
        Ok(snapshot.pane_processes(pid, tty))
    })
    .await?
}

/// Whether the agent is still in front, and nothing runs with it but its own helpers.
fn is_alone(rows: &[ProcessInfo], agent: u32, helpers: &Helpers) -> Result<(), Refused> {
    if find(rows)?.agent.pid != agent {
        return Err(Awake::Changed.into());
    }
    match child(rows, agent, helpers) {
        Some(child) => Err(Refused::Child(base(&child.comm).into())),
        None => Ok(()),
    }
}

/// How the agent hangs on the process that its pane was started with.
enum Root {
    Agent,
    /// The shell and its options. It is there again after the agent has ended.
    Shell(Vec<String>),
}

struct Found<'a> {
    agent: &'a ProcessInfo,
    provider: ProviderId,
    root: Root,
}

fn base(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn is_shell(name: &str) -> bool {
    matches!(
        base(name).trim_start_matches('-'),
        "sh" | "bash" | "zsh" | "dash" | "ksh" | "fish"
    )
}

/// The shell without what it was told to run. None if it runs a script, which would
/// go on with something else after the agent.
fn plain_shell(argv: &[String]) -> Option<Vec<String>> {
    if let [shell @ .., command, _, name] = argv
        && command == "-ic"
        && name == WAKER
        && shell.first().is_some_and(|shell| is_shell(shell))
    {
        return Some(shell.to_vec());
    }
    let (shell, options) = argv.split_first()?;
    let is_plain = is_shell(shell)
        && options.iter().all(|o| {
            o.starts_with('-') && o != "--" && (o.starts_with("--") || !o.contains(['c', 's']))
        });
    // A login shell has its dash from whoever starts it, not from its command line.
    let is_login = shell.starts_with('-');
    is_plain.then(|| {
        let shell = shell.trim_start_matches('-').to_owned();
        let login = is_login.then(|| "-l".to_owned());
        (std::iter::once(shell).chain(login))
            .chain(options.iter().cloned())
            .collect()
    })
}

fn find(rows: &[ProcessInfo]) -> Result<Found<'_>, Refused> {
    let Foreground::Agent(agent) = gate::foreground(rows) else {
        return Err(Awake::NoAgent.into());
    };
    let root = rows.first().ok_or(Awake::NoAgent)?;
    let provider = agent.provider_id;
    let agent = rows.iter().find(|p| p.pid == agent.pid);
    let agent = agent.ok_or(Awake::NoAgent)?;
    let root = match agent.pid == root.pid {
        true => Root::Agent,
        false => Root::Shell(
            plain_shell(&root.argv)
                .ok_or_else(|| Refused::Again(format!("`{}` has started it", base(&root.comm))))?,
        ),
    };
    Ok(Found {
        agent,
        provider,
        root,
    })
}

/// Axon's own hook that Claude starts after each turn, and that only waits for a message
/// for it. If there is one, it is no longer idle.
fn waits_for_messages(row: &ProcessInfo) -> bool {
    match row.argv.as_slice() {
        [axon, hook, rest @ ..] if base(axon) == "axon" => {
            hook == "hook" && rest.iter().any(|arg| arg == "--wait")
        }
        [shell, script, ..] => is_shell(shell) && base(script) == "axon-hook.sh.wait",
        _ => false,
    }
}

/// Whether this is the agent itself, which a script of its package has started.
fn is_same(agent: &ProcessInfo, row: &ProcessInfo) -> bool {
    let name = |word: Option<&String>| word.map(|w| base(w).trim_end_matches(".js").to_owned());
    row.ppid == agent.pid
        && agent.argv.len() > 1
        && !row.argv.is_empty()
        && name(agent.argv.get(1)) == name(row.argv.first())
        && agent.argv[2..] == row.argv[1..]
}

/// The first process that is neither the agent nor certainly one of its own helpers. What
/// a helper has started, such as a browser, may be in use.
fn child<'a>(rows: &'a [ProcessInfo], agent: u32, helpers: &Helpers) -> Option<&'a ProcessInfo> {
    let own = rows.iter().find(|row| row.pid == agent);
    let own: Vec<u32> = (rows.iter())
        .filter(|row| row.pid == agent || own.is_some_and(|own| is_same(own, row)))
        .map(|row| row.pid)
        .collect();
    let cwd = |row: &ProcessInfo| crate::runtime::process_cwd(row.pid).unwrap_or_default();
    let knows = |row: &ProcessInfo| helpers.knows(&row.argv, &cwd(row));
    rows.iter().find(|row| {
        let is_known = own.contains(&row.pid) || row.pid == rows[0].pid;
        if is_known || row.stat.starts_with('Z') || waits_for_messages(row) {
            return false;
        }
        // From here up to the agent, each of them has to be known.
        let mut one = *row;
        for _ in 0..rows.len() {
            if own.contains(&one.ppid) {
                return !knows(one);
            }
            let Some(parent) = rows.iter().find(|p| p.pid == one.ppid) else {
                return true;
            };
            let is_only = rows.iter().filter(|p| p.ppid == parent.pid).count() == 1;
            let is_started = is_only && helpers.only_starts(&parent.argv, &cwd(parent));
            let is_named = helpers.is_part(&parent.argv) && knows(one);
            if !is_started && !is_named {
                return true;
            }
            one = parent;
        }
        true
    })
}

fn quoted(word: &str) -> String {
    let is_plain = !word.is_empty()
        && (word.bytes()).all(|b| b.is_ascii_alphanumeric() || b"/_-.+:=,@%".contains(&b));
    match is_plain {
        true => word.to_owned(),
        false => format!("'{}'", word.replace('\'', "'\\''")),
    }
}

/// The command of it as it has to be now. Reads the transcript, so not for a thread
/// that others wait for.
fn command_now(
    provider: ProviderId,
    launch: &Launch,
    known: wake::Known,
) -> Result<Vec<String>, String> {
    let file = std::fs::File::open(&launch.transcript)
        .map_err(|_| "its conversation is not there".to_owned())?;
    let lines = std::io::BufReader::new(file);
    let begun = launch.begun_at;
    let known = wake::Known { begun, ..known };
    let argv = wake::as_it_was(provider, &launch.argv, known, lines)?;
    match launch.shell.is_empty() {
        true => Ok(argv),
        false => in_shell(&launch.shell, &launch.env, &argv),
    }
}

/// `env` as a program, so that an alias of the shell does not take part.
fn in_shell(
    shell: &[String],
    env: &std::collections::BTreeMap<String, String>,
    argv: &[String],
) -> Result<Vec<String>, String> {
    let env = env.iter().map(|(k, v)| format!("{k}={v}"));
    let words: Vec<String> = env.chain(argv.iter().cloned()).collect();
    if base(&shell[0]) == "fish" && words.iter().any(|w| w.contains(['\'', '\\'])) {
        return Err("fish would read its command in another way".into());
    }
    let line = |words: &[String]| {
        let words: Vec<String> = words.iter().map(|w| quoted(w)).collect();
        words.join(" ")
    };
    // On macOS, bash says with each start that it is old. That would stand below what
    // the agent says when it cannot start.
    let quiet = match base(&shell[0]) == "bash" {
        true => "env BASH_SILENCE_DEPRECATION_WARNING=1 ",
        false => "",
    };
    let script = format!("env {}; exec {quiet}{}", line(&words), line(shell));
    // With the same options, or it would not read the same files.
    let run = ["-ic".to_owned(), script, WAKER.to_owned()];
    Ok(shell.iter().cloned().chain(run).collect())
}

/// What was said last before only the shell was left. The shell has started twice, before
/// the agent and after it, so what stands there twice is its greeting.
fn last_words(screen: &str) -> Option<&str> {
    let lines: Vec<&str> = screen.lines().map(str::trim).collect();
    let is_said = |line: &&&str| {
        // Not the prompt of the shell, if it is there already.
        line.chars().filter(|c| c.is_alphabetic()).count() > 8
            && lines.iter().filter(|other| other == line).count() == 1
    };
    lines.iter().rfind(is_said).copied()
}

/// The folder that Claude looks for the conversation in is that of the project, and
/// not the one where it works now.
fn claude_folder(file: &str, near: [&str; 2]) -> Option<String> {
    let project = Path::new(file).parent()?.file_name()?.to_str()?;
    let name = |path: &Path| -> String {
        let path = path.to_string_lossy();
        path.chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect()
    };
    near.into_iter()
        .flat_map(|path| Path::new(path).ancestors())
        .find(|path| path.is_absolute() && path.is_dir() && name(path) == project)
        .map(|path| path.to_string_lossy().into_owned())
}

/// An agent that has not been asked anything has nothing to go on with.
fn has_conversation(provider: ProviderId, file: &str) -> bool {
    use std::io::BufRead;
    let Ok(open) = std::fs::File::open(file) else {
        return false;
    };
    if provider != ProviderId::Claude {
        return open.metadata().is_ok_and(|m| m.len() > 0);
    }
    let lines = std::io::BufReader::new(open).split(b'\n');
    let answer = b"\"type\":\"assistant\"";
    lines
        .map_while(std::io::Result::ok)
        .any(|line| line.windows(answer.len()).any(|part| part == answer))
}

const PASTE: (&[u8], &[u8]) = (b"\x1b[200~", b"\x1b[201~");

/// A single key or an escape sequence, and no text.
fn is_key(stroke: &[u8]) -> bool {
    (stroke[0] < 0x20 || stroke[0] == 0x7f) && !stroke.starts_with(PASTE.0)
}

/// Whether something else may be in front after this one, such as a dialog, a menu or no
/// agent any more. Whoever only moves within the box or takes text from it stays there.
fn may_switch(stroke: &[u8]) -> bool {
    let stays: [&[u8]; 12] = [
        b"\x7f", b"\x08", b"\x01", b"\x05", b"\x0b", b"\x15", b"\x17", b"\x1b[C", b"\x1b[D",
        b"\x1b[H", b"\x1b[F", b"\x1b[3~",
    ];
    is_key(stroke) && !stays.contains(&stroke)
}

/// Text that arrives at once is taken for a paste, and Enter soon after it for a new
/// line in it. Codex waits 120 ms for more.
fn pause_after(stroke: &[u8]) -> Duration {
    match is_key(stroke) {
        true => Duration::from_millis(50),
        false => Duration::from_millis(300),
    }
}

/// The terminal does not take more at once.
fn pieces(mut stroke: &[u8]) -> Vec<&[u8]> {
    let mut all = Vec::new();
    while stroke.len() > MOST_AT_ONCE {
        // Not within a character.
        let begins = |at: &usize| stroke[*at] & 0xc0 != 0x80;
        let at = (MOST_AT_ONCE - 3..=MOST_AT_ONCE).rev().find(begins);
        let (piece, rest) = stroke.split_at(at.unwrap_or(MOST_AT_ONCE));
        all.push(piece);
        stroke = rest;
    }
    all.push(stroke);
    all
}

/// What the user has pressed, so that Enter does not become part of a paste.
fn strokes(mut bytes: &[u8]) -> Vec<&[u8]> {
    let mut all = Vec::new();
    while let Some(&first) = bytes.first() {
        let len = match first {
            0x1b if bytes.starts_with(PASTE.0) => bytes
                .windows(PASTE.1.len())
                .position(|part| part == PASTE.1)
                .map_or(bytes.len(), |at| at + PASTE.1.len()),
            0x1b => match bytes.get(1) {
                Some(b'[') => bytes[2..]
                    .iter()
                    .position(|b| (0x40..=0x7e).contains(b))
                    .map_or(bytes.len(), |at| at + 3),
                Some(b'O') => bytes.len().min(3),
                // Esc itself, or Alt with a key.
                Some(0x1b) | None => 1,
                Some(_) => 2,
            },
            0..=0x1f | 0x7f => 1,
            _ => bytes
                .iter()
                .position(|b| *b < 0x20 || *b == 0x7f)
                .unwrap_or(bytes.len()),
        };
        let (stroke, rest) = bytes.split_at(len);
        all.push(stroke);
        bytes = rest;
    }
    all
}

#[cfg(unix)]
fn size_of_tty(tty: &str) -> Option<(u16, u16)> {
    use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
    let path = Path::new("/dev").join(tty.trim_start_matches("/dev/"));
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOCTTY | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let mut size: libc::winsize = unsafe { std::mem::zeroed() };
    // SAFETY: the file is open and `size` is what the call writes.
    let done = unsafe { libc::ioctl(file.as_raw_fd(), libc::TIOCGWINSZ, &mut size) } == 0;
    (done && size.ws_col > 0 && size.ws_row > 0).then_some((size.ws_col, size.ws_row))
}

/// What a new shell of this kind has. It reads its files anew, which may set
/// variables that the daemon does not have.
async fn env_of_shell(
    shell: &[String],
    env: &EnvMap,
    folder: &str,
    within: Duration,
) -> Option<HashMap<String, String>> {
    /// All that the files of the shell have begun goes with it if nobody waits any more.
    struct Group(Option<u32>);
    impl Drop for Group {
        fn drop(&mut self) {
            if let Some(group) = self.0 {
                // SAFETY: the shell is not reaped yet, so the group is its own.
                unsafe { libc::kill(-(group as i32), libc::SIGKILL) };
            }
        }
    }
    let mut command = tokio::process::Command::new(&shell[0]);
    command
        .args(&shell[1..])
        .args(["-ic", "env -0"])
        .env_clear()
        .envs(env.iter())
        // Its files can do something else there.
        .current_dir(folder)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    // SAFETY: setsid is async-signal-safe. Without a terminal the shell gives nothing that
    // it starts a group of its own.
    unsafe {
        command.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = command.spawn().ok()?;
    let mut output = child.stdout.take()?;
    let mut group = Group(child.id());
    let mut text = Vec::new();
    let read = async {
        tokio::io::AsyncReadExt::read_to_end(&mut output, &mut text).await?;
        // From here on the number can belong to another one.
        let ended = child.wait().await;
        group.0 = None;
        ended
    };
    tokio::time::timeout(within, read).await.ok()?.ok()?;
    let text = String::from_utf8(text).ok()?;
    let pairs = text.split('\0').filter_map(|line| {
        let (name, value) = line.split_once('=')?;
        // Something may have been printed before.
        let name = name.rsplit('\n').next()?;
        Some((name.to_owned(), value.to_owned()))
    });
    Some(pairs.collect())
}

impl Mesh {
    pub(crate) fn watch(&self, key: &PaneKey, instance: &InstanceId) -> Watch {
        self.sleep.hold(instance);
        self.note_use(key);
        Watch(self.clone(), key.clone(), instance.clone())
    }

    /// For whoever writes to a launch without showing it. Either the state tells that it
    /// is to sleep, or whoever wants to put it to sleep finds this.
    pub(crate) async fn hand(&self, instance: &InstanceId) -> Result<(Hand, Option<SleepState>)> {
        self.sleep.hold(instance);
        let hand = Hand(self.clone(), instance.clone());
        // Almost always. Whoever begins to put it to sleep notes that first, and then
        // looks for this hand.
        if !SleepService::new(self.store.clone()).may_be(instance.as_str()) {
            return Ok((hand, None));
        }
        let id = instance.clone();
        let state = self.db(move |m| Ok(SleepService::new(m.store.clone()).state_of(&id)?));
        Ok((hand, state.await?))
    }

    /// The same for what must not reach one that sleeps or wakes up.
    pub(crate) async fn hand_awake(&self, instance: &InstanceId) -> Result<Hand> {
        match self.hand(instance).await? {
            (hand, None) => Ok(hand),
            _ => Err(Error::Conflict("the agent is asleep").into()),
        }
    }

    /// The input box is empty as far as anybody can tell, and nothing covers it.
    fn has_clean_box(&self, id: &InstanceId) -> bool {
        let drafts = self.drafts.lock().unwrap();
        drafts.get(id).is_some_and(|d| {
            d.tracker.is_clean()
                && !d.tracker.is_covered()
                && !d.interrupted
                && !d.dialog.holds_text()
                && d.boxed.as_ref().is_none_or(|message| message.is_over())
                && !d.may_be_in_a_menu()
        })
    }

    /// It has got something, and has not reported anything since.
    fn has_unread(&self, id: &InstanceId, hook_at: Option<i64>) -> bool {
        let went_on = self.sleep.went_on.lock().unwrap().get(id).copied();
        let reported = hook_at.max(went_on.map(|at| at.timestamp_millis()));
        let is_after = |at: Option<chrono::DateTime<Utc>>| {
            at.filter(|at| reported.is_none_or(|reported| at.timestamp_millis() >= reported))
        };
        let handed = self.sleep.handed.lock().unwrap().get(id).copied();
        // Not everything that is sent with Enter begins a turn.
        let sent = self.last_sent.lock().unwrap().get(id).copied();
        let is_recent = |at| Utc::now() - at < chrono::Duration::seconds(60);
        // What came during a turn begins the next one, a moment after the report that
        // this one is over.
        let may_go_on = handed.is_some()
            && reported.is_some_and(|at| Utc::now().timestamp_millis() - at < 3000);
        self.is_starting(id)
            || may_go_on
            || is_after(handed).is_some()
            || is_after(sent).is_some_and(is_recent)
    }

    pub(crate) fn went_on(&self, id: &InstanceId, at: chrono::DateTime<Utc>) {
        let mut all = self.sleep.went_on.lock().unwrap();
        let last = all.entry(id.clone()).or_insert(at);
        *last = at.max(*last);
    }

    /// Whether anything has come since that speaks against its sleep.
    fn is_used(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        session: &str,
        reported: Option<i64>,
    ) -> bool {
        self.is_watched(id)
            || self.is_on_screen(key, session)
            || self.has_unstored_mode(id)
            || self.has_dialog(id)
            || self.has_keys_under_way(id)
            || self.has_unread(id, reported)
            || !self.has_clean_box(id)
    }

    fn is_on_screen(&self, key: &PaneKey, session: &str) -> bool {
        let shown = self.presence.sessions_shown();
        shown.contains(session) || shown.contains(&key.to_string())
    }

    /// Something is done to the agent that may change what it does without asking. Keys do
    /// not wait until that is stored, but the agent stays awake until then.
    pub(crate) fn note_mode_key(&self, instance: &InstanceId, at: chrono::DateTime<Utc>) {
        if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
            draft.mode_key = draft.mode_key.max(Some(at));
        }
        (self.sleep.unstored.lock().unwrap()).insert(instance.clone(), at);
        let id = instance.clone();
        self.in_background(move |m| {
            SleepService::new(m.store.clone()).note_mode_key(id.as_str(), at)?;
            let mut unstored = m.sleep.unstored.lock().unwrap();
            if unstored.get(&id).is_some_and(|last| *last <= at) {
                unstored.remove(&id);
            }
            Ok(())
        });
    }

    fn has_unstored_mode(&self, id: &InstanceId) -> bool {
        self.sleep.unstored.lock().unwrap().contains_key(id)
    }

    fn is_watched(&self, instance: &InstanceId) -> bool {
        self.sleep.watched.lock().unwrap().contains_key(instance)
    }

    fn sleeps_after(&self) -> Option<i64> {
        SleepService::new(self.store.clone()).sleeps_after()
    }

    /// The user has looked at this pane or has written something there.
    pub(crate) fn note_use(&self, key: &PaneKey) {
        let key = key.clone();
        let now = Utc::now().timestamp();
        self.sleep.used.lock().unwrap().insert(key.clone(), now);
        // It counts from the moment when the user sets that.
        if self.sleeps_after().is_none() {
            return;
        }
        self.in_background(move |m| Ok(SleepService::new(m.store.clone()).note_use(&[key], now)?));
    }

    /// Until an update cannot go back any more: then the message for one that sleeps would
    /// be lost with the new database.
    pub(crate) async fn sleeper_is_kept(&self, key: &PaneKey) -> Result<()> {
        if self.sleeper(key).await?.is_some() {
            self.update_is_over().await;
        }
        Ok(())
    }

    /// One that sleeps takes messages like one that works: they wait, and wake it.
    pub(crate) async fn gate_of_sleeper(&self, key: &PaneKey) -> Result<Option<GateObservation>> {
        self.sleeper_is_kept(key).await?;
        Ok(self.sleeper(key).await?.and_then(|row| {
            Some(GateObservation {
                instance_id: row.instance_id.parse().ok()?,
                source: axon_dispatch::sleep::ASLEEP.into(),
                state: GateState::Running,
                run_id: None,
                observed_at: Utc::now(),
            })
        }))
    }

    /// The same for the sessions that a phone has open, and the panes on a screen.
    pub(crate) fn note_sessions_shown(&self, open: HashSet<String>) {
        if open.is_empty() || self.sleeps_after().is_none() {
            return;
        }
        self.in_background(move |m| {
            let sessions = SessionService::new(m.store.clone());
            let mut keys = Vec::new();
            for id in &open {
                match sessions.get(id)? {
                    Some(record) => keys.push(record.pane_key.parse()?),
                    None => keys.extend(id.parse::<PaneKey>()),
                }
            }
            let now = Utc::now().timestamp();
            Ok(SleepService::new(m.store.clone()).note_use(&keys, now)?)
        });
    }

    /// Does not ask the database for a pane whose agent is certainly awake.
    pub(crate) async fn sleeper(&self, key: &PaneKey) -> Result<Option<Sleeper>> {
        if !SleepService::new(self.store.clone()).may_be(&key.to_string()) {
            return Ok(None);
        }
        let key = key.clone();
        self.db(move |m| Ok(SleepService::new(m.store.clone()).get(&key)?))
            .await
    }

    /// The same with all that is needed to wake it.
    async fn kept(&self, key: &PaneKey) -> Result<Option<Kept>> {
        if self.sleeper(key).await?.is_none() {
            return Ok(None);
        }
        let key = key.clone();
        self.db(move |m| Ok(SleepService::new(m.store.clone()).kept(&key)?))
            .await
    }

    /// What it showed last, if its process is not there. Looking does not wake it.
    pub(crate) async fn last_screen(
        &self,
        key: &PaneKey,
        lines: usize,
        ansi: bool,
    ) -> Result<Option<String>> {
        let kept = self.kept(key).await?;
        let Some(kept) = kept.filter(|kept| kept.row.state != SleepState::Waking) else {
            return Ok(None);
        };
        let text = if ansi {
            kept.screen
        } else {
            without_colours(&kept.screen)
        };
        let skipped = text.lines().count().saturating_sub(lines);
        Ok(Some(
            text.lines().skip(skipped).collect::<Vec<_>>().join("\n"),
        ))
    }

    /// If the new version does not work, the database comes back as it was before the
    /// update. It would know nothing of an agent that has ended since then, and would
    /// start one again that runs already. This takes as long as the new version needs
    /// for its first answer.
    pub(crate) async fn update_is_over(&self) {
        let notes = crate::update::Notes::beside(&self.config.db_path);
        while notes.may_go_back() {
            sleep(LOOK).await;
        }
    }

    /// Ends the agent if nothing speaks against it.
    pub(crate) async fn sleep_now(&self, key: &PaneKey, wish: Wish) -> Result<()> {
        self.update_is_over().await;
        let pane = match self.live_pane(key).await {
            Ok(pane) => pane,
            Err(_) if self.sleeper(key).await?.is_some() => return Ok(()),
            Err(error) => return Err(error),
        };
        let id = pane.instance_id.clone();
        let looked_at = self.last_key(&id);
        if self.is_watched(&id) {
            return Err(Refused::Shown.into());
        }
        let bed = match self.bedtime(&pane).await? {
            Ok(bed) => bed,
            Err(why) => return Err(why.into()),
        };
        // From here on whoever comes finds that it sleeps, and whoever was there
        // before is seen by the second look.
        let Ready {
            bed,
            reported,
            agent,
            helpers,
        } = bed;
        let session = bed.session_id.clone();
        let used = self.sleep.used.lock().unwrap().get(key).copied();
        let used_key = key.clone();
        let begun = self
            .db(move |m| {
                let sleep = SleepService::new(m.store.clone());
                if let Some(used) = used {
                    sleep.note_use(&[used_key], used)?;
                }
                Ok(sleep.begin(&bed, Utc::now().timestamp(), wish)?)
            })
            .await?;
        if let Err(why) = begun {
            return Err(Refused::from(why).into());
        }
        #[cfg(test)]
        self.pause("a process before it ends").await;
        // It may have started something since the first look.
        let still = processes_of(&pane)
            .await
            .is_ok_and(|rows| is_alone(&rows, agent, &helpers).is_ok());
        let mut ends =
            still && self.last_key(&id) == looked_at && !self.is_used(key, &id, &session, reported);
        if ends {
            let pane = pane.clone();
            ends = self
                .db(move |m| Ok(SleepService::new(m.store.clone()).ask(&pane, reported)?))
                .await?;
        }
        if !ends {
            self.stay(key, &id).await?;
            return Err(Refused::from(Awake::Changed).into());
        }
        self.end(&pane).await
    }

    async fn stay(&self, key: &PaneKey, id: &InstanceId) -> Result<Stay> {
        let (key, id) = (key.clone(), id.clone());
        let stay = self
            .db(move |m| Ok(SleepService::new(m.store.clone()).stay(&key, &id)?))
            .await?;
        if stay == Stay::Stays {
            // A message may have come meanwhile.
            self.notify.notify_one();
        }
        Ok(stay)
    }

    /// The daemon may have stopped before it asked the agent to end. Nobody knows what
    /// has come since, so it stays. Whoever has been asked has to end, but only this
    /// launch: by now there can be another one.
    async fn end_or_stay(&self, key: &PaneKey, id: &InstanceId) -> Result<()> {
        if self.stay(key, id).await? != Stay::Asked {
            return Ok(());
        }
        let launch = id.clone();
        let pane = self
            .db(move |m| Ok(WorkspaceTreeService::new(m.store.clone()).instance(&launch)?))
            .await?;
        self.end(&pane).await
    }

    /// Ends one that is noted as ending, and waits until that is recorded.
    async fn end(&self, pane: &PaneInstance) -> Result<()> {
        let (key, id) = (&pane.pane_key, &pane.instance_id);
        let ended = self.mux.kill_pane_tree(key.pane_id(), id, GRACE).await;
        if let Err(error) = &ended {
            tracing::warn!(pane = %key, %error, "an agent that is to sleep has not ended yet");
        }
        let limit = Instant::now() + GRACE;
        while Instant::now() < limit {
            match self.sleeper(key).await? {
                Some(row) if row.state == SleepState::Ending => sleep(LOOK).await,
                _ => {
                    tracing::info!(pane = %key, "an agent sleeps");
                    self.topology_wake.notify_one();
                    return Ok(());
                }
            }
        }
        // `tend` goes on with it.
        Err(Error::Conflict("the agent has not ended yet").into())
    }

    /// Everything that has to be known before it ends, or what speaks against it.
    async fn bedtime(&self, pane: &PaneInstance) -> Result<Result<Ready, Refused>> {
        let (key, id) = (&pane.pane_key, &pane.instance_id);
        let instance = pane.clone();
        let (awake, record) = self
            .db(move |m| {
                let awake = SleepService::new(m.store.clone()).keeps_awake(&instance)?;
                let sessions = SessionService::new(m.store.clone());
                Ok((awake, sessions.by_instance(instance.instance_id.as_str())?))
            })
            .await?;
        if let Some(why) = awake {
            return Ok(Err(why.into()));
        }
        let Some(record) = record else {
            return Ok(Err(Awake::NoAgent.into()));
        };
        if self.is_on_screen(key, &record.session.id) {
            return Ok(Err(Refused::Shown));
        }
        self.input_draft(id).await?;
        if !self.has_clean_box(id) {
            return Ok(Err(Refused::Draft));
        }
        if self.has_unread(id, record.hook_at) {
            return Ok(Err(Awake::Busy.into()));
        }
        if self.has_unstored_mode(id) {
            return Ok(Err(Awake::Changed.into()));
        }
        let gate = self.gate_with_meta(key, id, gate::Sender::Agent).await;
        if gate.gate.state != GateState::Idle || gate.refusal.is_some() || self.has_dialog(id) {
            return Ok(Err(Awake::Busy.into()));
        }
        let rows = processes_of(pane).await?;
        let found = match find(&rows) {
            Ok(found) if found.provider == record.session.provider => found,
            Ok(_) => return Ok(Err(Awake::NoAgent.into())),
            Err(why) => return Ok(Err(why)),
        };
        let helpers = {
            let (provider, pid) = (found.provider, found.agent.pid);
            let (argv, cwd) = (found.agent.argv.clone(), record.session.cwd.clone());
            let mut env = self.providers.env.clone();
            tokio::task::spawn_blocking(move || {
                // It may have a folder of its own for its settings.
                let names = axon_providers::config_dir_env_keys(provider);
                names.iter().for_each(|name| drop(env.remove(*name)));
                env.extend(axon_mux::read_process_env_keys(pid, names).unwrap_or_default());
                Helpers::of(provider, &argv, &cwd, &env)
            })
            .await?
        };
        if let Err(why) = is_alone(&rows, found.agent.pid, &helpers) {
            return Ok(Err(why));
        }
        if found.provider == ProviderId::Claude {
            // Only this file tells later that its input box is there.
            let program = self.providers.registry.get(found.provider);
            let program = program.context("no provider")?;
            let env = &self.providers.env;
            let own = program.own_state(found.agent.pid, &record.transcript_path, env);
            if own.await.is_none_or(|own| own.status != OwnStatus::Idle) {
                return Ok(Err(Awake::Busy.into()));
            }
        }
        let launch = match self.launch_of(id, &found, &record).await? {
            Ok(launch) => launch,
            Err(why) => return Ok(Err(Refused::Again(why))),
        };
        let tty = rows[0].tty.clone();
        let (cols, lines) = tokio::task::spawn_blocking(move || size_of_tty(&tty))
            .await?
            .unwrap_or((80, 24));
        let screen = self
            .mux
            .peek_capture(key.pane_id(), lines.into(), true)
            .await?;
        let (reported, agent) = (record.hook_at, found.agent.pid);
        let bed = Bedtime {
            pane: pane.clone(),
            session_id: record.session.id,
            run_id: record.run_id,
            launch: launch.0,
            cwd: launch.1,
            screen,
            cols,
            rows: lines,
        };
        Ok(Ok(Ready {
            bed,
            reported,
            agent,
            helpers,
        }))
    }

    /// The command that brings the same agent back, and its folder.
    async fn launch_of(
        &self,
        instance_id: &InstanceId,
        found: &Found<'_>,
        record: &SessionRecord,
    ) -> Result<Result<(Launch, String), String>> {
        let (provider, pid) = (found.provider, found.agent.pid);
        let again = match wake::again(provider, &found.agent.argv) {
            Ok(again) => again,
            Err(why) => return Ok(Err(why)),
        };
        let file = record.transcript_path.clone();
        let here = record.session.cwd.clone();
        let names: Vec<_> = stored_names(provider).chain(compared_names()).collect();
        let looked = tokio::task::spawn_blocking(move || {
            let begun = crate::runtime::process_cwd(pid).unwrap_or_default();
            let folder = match provider {
                ProviderId::Claude => claude_folder(&file, [&begun, &here]),
                _ if Path::new(&here).is_dir() => Some(here),
                _ => None,
            };
            let env = axon_mux::read_process_env_keys(pid, &names);
            (has_conversation(provider, &file), folder, env)
        });
        let (has_conversation, folder, env) = looked.await?;
        if !has_conversation {
            return Ok(Err("there is no conversation to go on with".into()));
        }
        let Some(folder) = folder else {
            return Ok(Err("the folder of its conversation is not there".into()));
        };
        let Some(env) = env else {
            return Ok(Err("its environment cannot be read".into()));
        };
        // It must get the same again from where the next launch gets it.
        let shell: &[String] = match &found.root {
            Root::Agent => &[],
            Root::Shell(shell) => shell,
        };
        let Some(next) = self.env_of_next(shell, &folder, SHELL_WITHIN).await else {
            return Ok(Err("what its shell sets cannot be read".into()));
        };
        let mut other = compared_names()
            // The user may have changed the path since, like everybody does.
            .filter(|name| shell.is_empty() || *name != "PATH")
            .filter(|name| env.get(*name) != next.get(*name));
        if let Some(name) = other.next() {
            return Ok(Err(format!("{name} was set for it alone")));
        }
        let mut new = stored_names(provider)
            .filter(|name| *name != axon_mux::proc::LAUNCH_COMMAND_ENV)
            .filter(|name| !env.contains_key(*name) && next.contains_key(*name));
        if let Some(name) = new.next() {
            return Ok(Err(format!("{name} was not set for it")));
        }
        let kept = stored_names(provider)
            .filter_map(|name| Some((name.to_owned(), env.get(name)?.clone())));
        let needs = compared_names().filter(|name| env.contains_key(*name));
        let checks = ACCOUNTS.iter().filter_map(|name| {
            let check = self.check_of(name, env.get(*name)?)?;
            Some(((*name).to_owned(), check))
        });
        let argv = wake::resumed(
            provider,
            &again,
            &record.native_session_id,
            &record.transcript_path,
            &folder,
        );
        let mut launch = Launch {
            argv: match argv {
                Ok(argv) => argv,
                Err(why) => return Ok(Err(why)),
            },
            env: kept.collect(),
            needs: needs.map(str::to_owned).collect(),
            checks: checks.collect(),
            shell: match &found.root {
                Root::Agent => vec![],
                Root::Shell(shell) => shell.to_vec(),
            },
            transcript: record.transcript_path.clone(),
            begun_at: axon_mux::proc::started_at(pid).map(Into::into),
            transcript_size: 0,
            mode_key: None,
        };
        if provider == ProviderId::Codex
            && !launch.argv.iter().any(|arg| arg == "--no-daemon")
            && crate::own_codex::is_possible(crate::own_codex::LIMIT).await
        {
            launch.argv.insert(1, "--no-daemon".into());
        }
        if provider == ProviderId::Claude {
            // It would ask whether to go on with a summary instead, and the next key
            // of the user would answer that.
            for name in [
                "CLAUDE_CODE_RESUME_THRESHOLD_MINUTES",
                "CLAUDE_CODE_RESUME_TOKEN_THRESHOLD",
            ] {
                launch.env.insert(name.into(), "1000000000".into());
            }
        }
        // Whether it can be told at all. What it is then comes out when it has ended.
        let (begun_at, instance) = (launch.begun_at, instance_id.clone());
        let stored = self
            .db(move |m| {
                let sleep = SleepService::new(m.store.clone());
                Ok(sleep.mode_key(instance.as_str(), begun_at)?)
            })
            .await?;
        let drafts = self
            .drafts
            .lock()
            .unwrap()
            .get(instance_id)
            .and_then(|d| d.mode_key)
            .filter(|at| begun_at.is_none_or(|begun| *at >= begun));
        let known = wake::Known {
            mode_key: stored.max(drafts),
            ..Default::default()
        };
        let tried = launch.clone();
        let looked = tokio::task::spawn_blocking(move || {
            let file = std::fs::metadata(&tried.transcript);
            let size = file.map_err(|error| error.to_string())?.len();
            command_now(provider, &tried, known).map(|_| size)
        });
        launch.mode_key = known.mode_key;
        launch.transcript_size = match looked.await? {
            Ok(size) => size,
            Err(why) => return Ok(Err(why)),
        };
        Ok(Ok((launch, folder)))
    }

    /// What a new launch gets by itself, from the daemon or from a new shell.
    async fn env_of_next(
        &self,
        shell: &[String],
        folder: &str,
        within: Duration,
    ) -> Option<HashMap<String, String>> {
        match shell.is_empty() {
            true => Some(self.providers.env.clone().into_iter().collect()),
            false => env_of_shell(shell, &self.providers.env, folder, within).await,
        }
    }

    /// Stands for the value of a variable without telling it. None: this machine has no
    /// secret, and without one the value could be found by trying.
    fn check_of(&self, name: &str, value: &str) -> Option<String> {
        let config = &self.config;
        let secrets = [
            &config.auth_token,
            &config.cluster_secret,
            &config.hook_secret,
        ];
        if secrets.iter().all(|secret| secret.is_empty()) {
            return None;
        }
        let key = format!("{secrets:?}");
        let text = format!("sleep\0{name}\0{value}");
        Some(axon_proto::auth::compute_hmac(&key, text))
    }

    /// In what the next launch would differ from the one that was put to sleep, and in
    /// words why it is not woken because of that. Of a secret, only whether it is there
    /// is known.
    async fn env_change(&self, row: &Sleeper, launch: &Launch) -> Option<(EnvChange, String)> {
        let within = SHELL_WITHIN_TO_WAKE;
        let now = self.env_of_next(&launch.shell, &row.cwd, within).await;
        let Some(now) = now else {
            let change = EnvChange {
                names: vec![],
                code: "unread".into(),
            };
            return Some((change, "its environment cannot be read".into()));
        };
        let had = |name: &str| launch.needs.iter().any(|needed| needed == name);
        let compared = compared_names().map(|name| (name, had(name)));
        let stored = stored_names(row.provider)
            .filter(|name| *name != axon_mux::proc::LAUNCH_COMMAND_ENV)
            // It gets those that it had.
            .filter(|name| !launch.env.contains_key(*name))
            .map(|name| (name, false));
        let (mut names, mut said, mut all) = (vec![], vec![], String::new());
        for (name, before) in compared.chain(stored) {
            let value = now.get(name);
            let check = value
                .filter(|_| !COMPARED.contains(&name))
                .and_then(|value| self.check_of(name, value));
            let was = launch.checks.get(name);
            let what = match (before, value.is_some()) {
                (true, false) => "is not set any more",
                (false, true) => "is set now",
                (true, true) if was.is_some() && was != check.as_ref() => "has another value",
                _ => continue,
            };
            // Nothing is stored that could tell the value. What is made with this number
            // holds until the daemon ends, and then the user is asked again.
            let passing = value.filter(|_| check.is_none());
            let passing = passing.map(|value| axon_proto::auth::compute_hmac(&THIS_RUN, value));
            all += &format!("{name} {what} {}\n", check.or(passing).unwrap_or_default());
            said.push(format!("{name} {what}"));
            names.push(name.to_owned());
        }
        if names.is_empty() {
            return None;
        }
        // Only to tell one change from another.
        let code = axon_proto::auth::compute_hmac("change", all);
        let change = EnvChange {
            names,
            code: code[code.len() - 12..].to_owned(),
        };
        let why = format!("its environment has changed: {}", said.join(", "));
        Some((change, why))
    }

    /// Starts it again, unless that is under way. Returns once its terminal is there,
    /// which is before its input box. None: it does not sleep.
    ///
    /// What has begun goes on if whoever asked for it does not wait any longer.
    pub(crate) async fn wake(&self, key: &PaneKey) -> Result<Option<SleepState>> {
        self.wake_for(key, None).await
    }

    /// `despite`: the user has seen this change of its environment, and wants it all the
    /// same. That is for this one time.
    async fn wake_for(&self, key: &PaneKey, despite: Option<String>) -> Result<Option<SleepState>> {
        if !SleepService::new(self.store.clone()).may_be(&key.to_string()) {
            return Ok(None);
        }
        let (mesh, key) = (self.clone(), key.clone());
        tokio::spawn(async move { mesh.wake_it(&key, despite).await }).await?
    }

    async fn wake_it(&self, key: &PaneKey, despite: Option<String>) -> Result<Option<SleepState>> {
        self.update_is_over().await;
        let limit = Instant::now() + 2 * GRACE;
        let kept = loop {
            match self.kept(key).await? {
                None => return Ok(None),
                Some(kept) if kept.row.state != SleepState::Ending => break kept,
                _ if Instant::now() > limit => {
                    return Err(Error::Conflict("the agent has not ended yet").into());
                }
                _ => sleep(LOOK).await,
            }
        };
        if kept.row.state == SleepState::Waking {
            return Ok(Some(kept.row.state));
        }
        // Others wait for the lock, and this can take a moment. Nothing changes any more
        // in the conversation of one that sleeps.
        let command_of = |kept: &Kept| {
            let (provider, launch) = (kept.row.provider, kept.launch.clone());
            tokio::task::spawn_blocking(move || {
                let known = wake::Known {
                    mode_key: launch.mode_key,
                    ended_at: Some(launch.transcript_size),
                    ..Default::default()
                };
                command_now(provider, &launch, known)
            })
        };
        let (command, other) =
            tokio::join!(command_of(&kept), self.env_change(&kept.row, &kept.launch));
        let (mut command, mut change) = (command?, None);
        // What is wrong with the command comes first: nobody can want that.
        if command.is_ok()
            && let Some((other, why)) = other
            && despite.as_ref() != Some(&other.code)
        {
            (command, change) = (Err(why), Some(other));
        }
        // Until somebody follows it, or has noted that it does not start.
        let starting = Starting::new(self, key);
        let guard = self.lifecycle.lock().await;
        let (target, seen) = (key.clone(), kept.row.instance_id);
        let reserved = self
            .db(move |m| {
                let sleep = SleepService::new(m.store.clone());
                if (sleep.get(&target)?).is_none_or(|row| row.instance_id != seen) {
                    return Ok(None);
                }
                match sleep.wake(&target) {
                    Err(axon_dispatch::Error::Conflict(why)) => {
                        sleep.cannot(&target, why)?;
                        Ok(None)
                    }
                    woken => Ok(woken?),
                }
            })
            .await?;
        let Some((kept, pane)) = reserved else {
            // Somebody else was faster.
            let state = self.sleeper(key).await?.map(|row| row.state);
            if state != Some(SleepState::Asleep) {
                return Ok(state);
            }
            // It has been awake meanwhile, so nothing that was found out is about this
            // sleep, nor what the user has accepted.
            drop((starting, guard));
            return Box::pin(self.wake_it(key, None)).await;
        };
        self.forget_status(&pane.instance_id);
        self.now_wakes(&pane.instance_id);
        self.topology_wake.notify_one();
        #[cfg(test)]
        self.pause("before it is started").await;
        let id = pane.instance_id.clone();
        let started = self.start_again(key, kept, pane, command, change).await;
        if started.is_err() {
            // Whatever has become of it, somebody has to follow it.
            self.bring_up_later(key.clone(), id);
        }
        started
    }

    async fn start_again(
        &self,
        key: &PaneKey,
        Kept { row, launch, .. }: Kept,
        pane: PaneInstance,
        command: Result<Vec<String>, String>,
        change: Option<EnvChange>,
    ) -> Result<Option<SleepState>> {
        let has_folder = Path::new(&row.cwd).is_dir();
        let change = change.filter(|_| has_folder);
        let was_tried = has_folder && command.is_ok();
        let started = match has_folder {
            false => Err(anyhow::anyhow!("its folder {} is not there", row.cwd)),
            true => match command {
                Err(why) => Err(anyhow::anyhow!(why)),
                Ok(argv) => {
                    let mut request = SpawnRequest::new(key.pane_id(), argv);
                    request.instance_id = pane.instance_id.clone();
                    // A shell gives it to the agent alone.
                    if launch.shell.is_empty() {
                        request.env = launch.env.clone();
                    }
                    request.cwd = Some(row.cwd.clone().into());
                    (request.cols, request.rows) = (row.cols, row.rows);
                    self.start(request).await
                }
            },
        };
        let id = pane.instance_id.clone();
        let target = key.clone();
        match started {
            Ok(hello) => {
                self.db(move |m| {
                    let live = WorkspaceTreeService::new(m.store.clone()).mark_live(&hello)?;
                    ensure!(
                        live.lifecycle_state == PaneLifecycleState::Live,
                        "it is closing"
                    );
                    Ok(())
                })
                .await?;
                self.bring_up_later(key.clone(), id);
                Ok(Some(SleepState::Waking))
            }
            Err(error) => {
                tracing::warn!(pane = %key, %error, "an agent does not wake up");
                let launch = id.clone();
                let may_live = self
                    .db(move |m| {
                        let pane = WorkspaceTreeService::new(m.store.clone()).instance(&launch)?;
                        Ok(was_tried && pane.lifecycle_state != PaneLifecycleState::Exited)
                    })
                    .await?;
                if may_live {
                    // Two of them must not have the same conversation. Whether this one
                    // is there comes out when all launches are looked at.
                    self.bring_up_later(target, id);
                    return Ok(Some(SleepState::Waking));
                }
                self.sleep.waking.lock().unwrap().remove(&id);
                let why = error.to_string();
                self.db(move |m| {
                    let sleep = SleepService::new(m.store.clone());
                    Ok(sleep.fail(&target, &id, &why, change.as_ref())?)
                })
                .await?;
                Ok(Some(SleepState::Failed))
            }
        }
    }

    /// Keys that a client sends without a terminal stream. True if they are kept until
    /// the agent, which they wake, has its input box.
    pub(crate) async fn keys_wake(&self, key: &PaneKey, bytes: &[u8]) -> Result<bool> {
        if self.sleeper(key).await?.is_none() {
            return Ok(false);
        }
        if self.wake(key).await? == Some(SleepState::Failed) {
            return Err(error(ERR_CONFLICT, "the agent does not wake up"));
        }
        let id = match self.live_pane(key).await {
            Ok(pane) => pane.instance_id,
            Err(_) => return Err(error(ERR_CONFLICT, "the agent does not wake up")),
        };
        self.hold_keys(key, &id, bytes).await
    }

    /// Whether the agent of this launch goes to sleep, or has done so. The next launch may
    /// be there already.
    pub(crate) async fn has_left(&self, key: &PaneKey, instance: &InstanceId) -> Result<bool> {
        let row = self.sleeper(key).await?;
        Ok(row.is_some_and(|row| {
            row.state != SleepState::Waking || row.instance_id != instance.as_str()
        }))
    }

    /// The same for a terminal, which cannot be told that they did not arrive: the user gets
    /// them back then.
    pub(crate) async fn typed_to_sleeper(&self, key: &PaneKey, bytes: &[u8]) -> Result<bool> {
        match self.keys_wake(key, bytes).await {
            Err(_) => self.keep_unsent(key, bytes).await.map(|()| true),
            kept => kept,
        }
    }

    pub(crate) async fn keep_unsent(&self, key: &PaneKey, bytes: &[u8]) -> Result<()> {
        let (key, bytes) = (key.clone(), bytes.to_vec());
        self.db(move |m| Ok(SleepService::new(m.store.clone()).keep_unsent(&key, &bytes)?))
            .await
    }

    /// Wakes it if it sleeps, and waits for its input box.
    pub(crate) async fn awaken(&self, key: &PaneKey) -> Result<()> {
        let limit = Instant::now() + SHOWN_AFTER;
        while let Some(state) = self.wake(key).await? {
            if state == SleepState::Failed || Instant::now() > limit {
                return Err(error(ERR_CONFLICT, "the agent does not wake up"));
            }
            sleep(LOOK).await;
        }
        Ok(())
    }

    /// Somebody wants it now, so one that did not wake up is tried once more.
    pub(crate) fn try_again(&self, key: &PaneKey) {
        let (mesh, key) = (self.clone(), key.clone());
        tokio::spawn(async move {
            let row = mesh.sleeper(&key).await;
            if matches!(&row, Ok(Some(row)) if row.state == SleepState::Failed)
                && let Err(error) = mesh.wake(&key).await
            {
                tracing::warn!(pane = %key, %error, "cannot wake an agent");
            }
        });
    }

    /// One is enough for each launch.
    fn bring_up_later(&self, key: PaneKey, id: InstanceId) {
        self.now_wakes(&id);
        if !self.sleep.followed.lock().unwrap().insert(id.clone()) {
            return;
        }
        let mesh = self.clone();
        tokio::spawn(async move {
            mesh.bring_up(&key, &id).await;
            mesh.sleep.waking.lock().unwrap().remove(&id);
            mesh.sleep.followed.lock().unwrap().remove(&id);
            // Messages have waited for it.
            mesh.notify.notify_one();
        });
    }

    /// Waits for the input box, and then writes what the user has typed meanwhile.
    async fn bring_up(&self, key: &PaneKey, id: &InstanceId) {
        let mut stop = self.stop.clone();
        // What is written cannot be taken back like the note that it was.
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => return,
            () = self.update_is_over() => {}
        }
        let mut follow = Follow {
            begun: Instant::now(),
            was_ready: false,
            was_shown: matches!(self.sleeper(key).await, Ok(Some(row)) if row.is_shown),
        };
        let mut pause = LOOK;
        loop {
            tokio::select! {
                _ = stop.wait_for(|stop| *stop) => return,
                _ = sleep(pause) => {}
            }
            let age = follow.begun.elapsed();
            // Nobody else would go on with it, and what is held would stay for ever.
            pause = match self.look_whether_up(key, id, &mut follow).await {
                Ok(true) => return,
                // It may wait for the user, who sees its terminal.
                Ok(false) if age > 10 * SHOWN_AFTER => Duration::from_secs(2),
                Ok(false) if age > SHOWN_AFTER => Duration::from_millis(500),
                Ok(false) => LOOK,
                Err(error) => {
                    tracing::warn!(pane = %key, %error, "cannot follow an agent that wakes up");
                    Duration::from_secs(1)
                }
            };
        }
    }

    /// True if there is nothing to wait for any more.
    async fn look_whether_up(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        follow: &mut Follow,
    ) -> Result<bool> {
        let row = self.sleeper(key).await?;
        let Some(row) =
            row.filter(|row| row.instance_id == id.as_str() && row.state == SleepState::Waking)
        else {
            return Ok(true);
        };
        let there = self.what_is_there(key, id, &row, QUIET).await;
        let is_up = match there {
            There::Box(agent) => {
                follow.was_ready = true;
                self.write_held(key, id, &row, agent).await? && self.is_up(key, id).await?
            }
            // The user has ended it, or it has ended after an answer of the user, who may
            // go on in this shell. Nothing that waits is for that.
            There::OnlyShell
                if follow.was_ready || follow.was_shown || self.last_key(id).is_some() =>
            {
                self.give_all_back(key, id).await?;
                true
            }
            // The user has left the conversation. What is held is not for the other one.
            There::Moved if follow.was_ready || row.is_shown => {
                self.give_back(key, id).await?;
                self.is_up(key, id).await?
            }
            // It did not start. In the shell nobody finds out why it is not there.
            There::OnlyShell => {
                self.give_up(key, id).await?;
                return Ok(true);
            }
            // The user sees its terminal, and it has said that it is there. Keys that were
            // held still wait for its box.
            There::Agent | There::Works(_) if row.is_shown && self.has_told(id).await? => {
                self.is_up(key, id).await?
            }
            _ => false,
        };
        if is_up {
            let took = follow.begun.elapsed().as_millis() as u64;
            tracing::info!(pane = %key, took, "an agent is awake again");
            self.topology_wake.notify_one();
            return Ok(true);
        }
        let has_box = matches!(there, There::Box(_));
        if !has_box && !row.is_shown && follow.begun.elapsed() >= SHOWN_AFTER {
            let (key, id) = (key.clone(), id.clone());
            self.db(move |m| Ok(SleepService::new(m.store.clone()).show(&key, &id)?))
                .await?;
        }
        Ok(false)
    }

    /// False if keys are still held for it.
    async fn is_up(&self, key: &PaneKey, id: &InstanceId) -> Result<bool> {
        let (pane, instance) = (key.clone(), id.clone());
        let is_up = self
            .db(move |m| Ok(SleepService::new(m.store.clone()).is_up(&pane, &instance)?))
            .await?;
        // Or somebody else has settled it.
        Ok(is_up || !self.is_waking(key, id).await?)
    }

    /// Whether this launch has reported anything about its conversation.
    async fn has_told(&self, id: &InstanceId) -> Result<bool> {
        let id = id.clone();
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await?;
        Ok(record.is_some_and(|r| r.active && r.state_known && r.hook_at.is_some()))
    }

    /// The agent has ended at once, and only its shell is left. That ends, too, and the
    /// pane sleeps on with all that waits for it, until somebody tries again.
    async fn give_up(&self, key: &PaneKey, id: &InstanceId) -> Result<()> {
        let screen = self.mux.peek_capture(key.pane_id(), 24, false).await;
        let screen = screen.unwrap_or_default();
        let why = match last_words(&screen) {
            Some(line) => format!(
                "it has ended at once: {}",
                axon_providers::clip_line(line, 200)
            ),
            None => "it has ended at once".to_owned(),
        };
        let launch = id.clone();
        self.db(move |m| Ok(SleepService::new(m.store.clone()).note_error(&launch, &why)?))
            .await?;
        self.mux.kill_pane_tree(key.pane_id(), id, GRACE).await?;
        let limit = Instant::now() + GRACE;
        while self.is_waking(key, id).await? && Instant::now() < limit {
            sleep(LOOK).await;
        }
        Ok(())
    }

    /// Nothing writes what is held any more. The user gets it to look at.
    async fn give_back(&self, key: &PaneKey, id: &InstanceId) -> Result<()> {
        let (key, id) = (key.clone(), id.clone());
        self.db(move |m| Ok(SleepService::new(m.store.clone()).give_back(&key, &id)?))
            .await
    }

    /// The same with the messages that wait for its conversation.
    async fn give_all_back(&self, key: &PaneKey, id: &InstanceId) -> Result<()> {
        let (key, id) = (key.clone(), id.clone());
        self.db(move |m| Ok(SleepService::new(m.store.clone()).give_all_back(&key, &id)?))
            .await
    }

    /// Writes what is held into the input box of this process. True if nothing is left.
    async fn write_held(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        row: &Sleeper,
        agent: u32,
    ) -> Result<bool> {
        let mut looked = Instant::now();
        let mut may_have_switched = false;
        loop {
            let (pane, instance) = (key.clone(), id.clone());
            let held = self
                .db(move |m| Ok(SleepService::new(m.store.clone()).held_keys(&pane, &instance)?))
                .await?;
            if held.is_empty() {
                return Ok(true);
            }
            if !self.may_drain(key, id).await? {
                return Ok(false);
            }
            for stroke in strokes(&held) {
                let goes_on = if may_have_switched {
                    self.still_has_box(key, id, row, agent).await
                } else {
                    looked.elapsed() < QUIET_AFTER_ENTER || self.is_in_front(key, id, agent).await
                };
                if !goes_on {
                    // It asks something, shows a menu or is gone. Later, this would come
                    // in the middle of what the user types until then.
                    self.give_back(key, id).await?;
                    return Ok(true);
                }
                if may_have_switched || looked.elapsed() >= QUIET_AFTER_ENTER {
                    looked = Instant::now();
                }
                for part in pieces(stroke) {
                    self.write_part(key, id, part).await?;
                }
                may_have_switched = may_switch(stroke);
                sleep(pause_after(stroke)).await;
            }
        }
    }

    /// Whether this process still has the keyboard and asks nothing.
    async fn is_in_front(&self, key: &PaneKey, id: &InstanceId, agent: u32) -> bool {
        if self.has_dialog(id) {
            return false;
        }
        let rows = self.mux.inspect_pane_processes(key.pane_id()).await;
        rows.is_ok_and(|rows| match gate::foreground(&rows) {
            Foreground::Agent(found) => found.pid == agent,
            _ => false,
        })
    }

    /// After a key that can have begun, opened or ended something: the same process works
    /// now in the same conversation, or nothing has come up for a while.
    async fn still_has_box(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        row: &Sleeper,
        agent: u32,
    ) -> bool {
        let limit = Instant::now() + 3 * QUIET_AFTER_ENTER;
        loop {
            match self.what_is_there(key, id, row, QUIET_AFTER_ENTER).await {
                There::Box(found) | There::Works(found) => return found == agent,
                There::OnlyShell | There::Moved => return false,
                _ if Instant::now() > limit => return false,
                _ => sleep(LOOK).await,
            }
        }
    }

    /// What the user types into a terminal that is shown comes before what was held,
    /// so that waits until this text has been sent. Once it is being written, new keys
    /// come after it.
    async fn may_drain(&self, key: &PaneKey, id: &InstanceId) -> Result<bool> {
        let _turn = self.turn_to_type(id).await;
        let Some(row) = self.sleeper(key).await? else {
            return Ok(false);
        };
        if row.instance_id != id.as_str() {
            return Ok(false);
        }
        if row.is_draining {
            return Ok(true);
        }
        if row.is_shown && (self.has_keys_under_way(id) || self.has_unsent_text(id).await?) {
            return Ok(false);
        }
        let (key, id) = (key.clone(), id.clone());
        self.db(move |m| Ok(SleepService::new(m.store.clone()).drain(&key, &id)?))
            .await?;
        Ok(true)
    }

    /// It is noted before that this is being written. If nobody knows then whether it has
    /// arrived, also because the daemon stops, it is not written again, and nothing that
    /// follows it is written by itself: the user gets all that to look at.
    async fn write_part(&self, key: &PaneKey, id: &InstanceId, part: &[u8]) -> Result<()> {
        let note =
            |f: fn(&SleepService, &PaneKey, &InstanceId, usize) -> axon_dispatch::Result<bool>| {
                let (pane, instance, count) = (key.clone(), id.clone(), part.len());
                self.db(move |m| {
                    Ok(f(
                        &SleepService::new(m.store.clone()),
                        &pane,
                        &instance,
                        count,
                    )?)
                })
            };
        let doubt = || {
            note(|sleep, key, _, _| {
                sleep.doubt(key)?;
                Ok(true)
            })
        };
        if !note(SleepService::will_write).await? {
            // What became of the part before could not be noted.
            doubt().await?;
            return Err(Error::Conflict("what was held has changed").into());
        }
        #[cfg(test)]
        self.pause("a held key").await;
        let write = self.mux.write_control_input(key.pane_id(), id, part);
        let Err(error) = self.write_keys(id, part, write).await else {
            note(|sleep, key, id, _| {
                sleep.has_written(key, id, true)?;
                Ok(true)
            })
            .await?;
            return Ok(());
        };
        let has_not_come = match &error {
            MuxError::Rejected(_) | MuxError::Address(_) => true,
            MuxError::Io(error) => matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ),
            _ => false,
        };
        if has_not_come {
            note(|sleep, key, id, _| {
                sleep.has_written(key, id, false)?;
                Ok(true)
            })
            .await?;
        } else {
            tracing::warn!(pane = %key, %error, "what was typed may not have arrived");
            doubt().await?;
        }
        Err(error.into())
    }

    /// Whether the agent that was started reads single keys, has set its terminal up like
    /// at its input box, and does not draw. No text on the screen is looked at.
    async fn what_is_there(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        row: &Sleeper,
        quiet: Duration,
    ) -> There {
        let Ok(rows) = self.mux.inspect_pane_processes(key.pane_id()).await else {
            return There::Unknown;
        };
        let agent = match gate::foreground(&rows) {
            Foreground::Agent(agent) if agent.provider_id == row.provider => agent,
            // As long as the agent runs, or has not begun, the shell still has its command.
            Foreground::Shell
                if rows.len() == 1
                    && !rows[0].argv.is_empty()
                    && rows[0].argv.last().is_none_or(|last| last != WAKER)
                    && plain_shell(&rows[0].argv).is_some() =>
            {
                return There::OnlyShell;
            }
            _ => return There::Unknown,
        };
        let record = {
            let id = id.clone();
            self.db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
        };
        let Ok(Some(record)) = record.await else {
            return There::Unknown;
        };
        let Some(program) = self.providers.registry.get(row.provider) else {
            return There::Unknown;
        };
        let env = &self.providers.env;
        let own = program
            .own_state(agent.pid, &record.transcript_path, env)
            .await;
        // Whatever is known of its conversation counts more than its command: the user may
        // have begun another one since.
        let native = row.native_session_id.as_str();
        let known = record.native_session_id.as_str();
        let is_other = !known.is_empty() && known != native
            || own.as_ref().is_some_and(|own| own.session_id != native);
        // pi gives itself a title, and nothing is left of its command.
        let has_told = own.is_some() || record.hook_at.is_some() && known == native;
        let argv = rows.iter().find(|r| r.pid == agent.pid).map(|r| &r.argv);
        let was_told = || argv.is_some_and(|argv| argv.iter().any(|arg| arg.contains(native)));
        if !is_other && !has_told && !was_told() {
            return There::Unknown;
        }
        let Some(root) = rows.first().filter(|r| r.tty_raw != Some(false)) else {
            return There::Agent;
        };
        let Ok((_, offset)) = self.mux.capture_with_offset(key.pane_id(), 1, false).await else {
            return There::Agent;
        };
        let (_, changed) = self.record_pane_output(id, offset);
        // Claude tells it in its own file, which it writes before anybody can type.
        let tells = row.provider == ProviderId::Claude;
        let has_box = root.modes.is_some_and(|m| {
            m.bracketed_paste && (tells || program.is_ready_at_start(m.cursor_shown))
        });
        if !has_box || self.has_dialog(id) {
            return There::Agent;
        }
        let status = own.map(|own| own.status);
        let is_idle = status.map_or(!tells, |status| status == OwnStatus::Idle);
        let works = match status {
            Some(status) => status == OwnStatus::Busy,
            // Its hooks tell it, and also when it asks something.
            None => {
                !tells
                    && record.state_known
                    && record.session.status == axon_proto::v1::SessionStatus::Running
            }
        };
        match is_other {
            false if works => There::Works(agent.pid),
            false if is_idle && changed.elapsed() >= quiet => There::Box(agent.pid),
            true if works || is_idle && changed.elapsed() >= quiet => There::Moved,
            _ => There::Agent,
        }
    }

    async fn is_waking(&self, key: &PaneKey, id: &InstanceId) -> Result<bool> {
        let row = self.sleeper(key).await?;
        Ok(row.is_some_and(|r| r.state == SleepState::Waking && r.instance_id == id.as_str()))
    }

    fn now_wakes(&self, id: &InstanceId) {
        let mut waking = self.sleep.waking.lock().unwrap();
        waking.entry(id.clone()).or_default();
    }

    /// Hold this from the question where keys go until they are there. None if it does
    /// not wake up: then the agent takes them.
    pub(crate) async fn turn_to_type(
        &self,
        id: &InstanceId,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let lock = self.sleep.waking.lock().unwrap().get(id).cloned()?;
        Some(lock.lock_owned().await)
    }

    /// Whether it has been started again and has no input box yet.
    pub(crate) fn wakes_up(&self, id: &InstanceId) -> bool {
        self.sleep.waking.lock().unwrap().contains_key(id)
    }

    /// True if the keys are kept until the agent has an input box.
    pub(crate) async fn hold_keys(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        bytes: &[u8],
    ) -> Result<bool> {
        if !self.wakes_up(id) {
            return Ok(false);
        }
        let (key, id, bytes) = (key.clone(), id.clone(), bytes.to_vec());
        self.db(move |m| Ok(SleepService::new(m.store.clone()).hold_keys(&key, &id, &bytes)?))
            .await
    }

    /// Before the daemon serves anybody: what was under way when it stopped.
    pub(crate) async fn resume_sleepers(&self) -> Result<()> {
        let rows = self
            .db(|m| {
                let tree = WorkspaceTreeService::new(m.store.clone()).snapshot()?;
                let sleep = SleepService::new(m.store.clone());
                for row in &tree.sleepers {
                    // Those that were not asked to end go on.
                    sleep.stay(&row.pane_key, &row.instance_id.parse()?)?;
                    // Something may have been on its way to it.
                    sleep.doubt(&row.pane_key)?;
                }
                sleep.prune()?;
                // Nobody knows how long they have not been used.
                let keys: Vec<_> = (tree.pane_instances.iter())
                    .map(|p| p.pane_key.clone())
                    .collect();
                sleep.note_first(&keys, Utc::now().timestamp())?;
                Ok(tree.sleepers)
            })
            .await?;
        for row in rows {
            if row.state == SleepState::Waking {
                self.bring_up_later(row.pane_key, row.instance_id.parse()?);
            }
        }
        Ok(())
    }

    /// Wakes those that something waits for, goes on with those that have not ended,
    /// and looks for those that nobody uses.
    pub(crate) async fn tend_sleepers(&self) {
        let mut changes = self.store.subscribe_owner();
        let mut stop = self.stop.clone();
        let mut looked = Instant::now();
        let mut failing: HashMap<PaneKey, Instant> = HashMap::new();
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|stop| *stop) => return,
                _ = changes.recv() => {}
                _ = sleep(TIDY) => {}
            }
            // One change seldom comes alone.
            sleep(Duration::from_millis(50)).await;
            while changes.try_recv().is_ok() {}
            // Almost always.
            if SleepService::new(self.store.clone()).has_any() {
                self.tend(&mut failing).await;
            }
            if looked.elapsed() >= TIDY {
                looked = Instant::now();
                // Others want to wake up meanwhile.
                if let Ok(turn) = self.sleep.looks.clone().try_lock_owned() {
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = mesh.sleep_unused().await {
                            tracing::warn!(%error, "cannot look for unused agents");
                        }
                        drop(turn);
                    });
                }
            }
        }
    }

    /// Looks once at all that sleep, end or wake up.
    async fn tend(&self, failing: &mut HashMap<PaneKey, Instant>) {
        let rows = self
            .db(|m| {
                let sleep = SleepService::new(m.store.clone());
                let rows = sleep.list()?;
                if rows.is_empty() {
                    return Ok((rows, HashSet::new()));
                }
                let mut wanted: HashSet<PaneKey> = sleep.wanted()?.into_iter().collect();
                let alerts = axon_dispatch::WatchdogService::new(m.store.clone()).pending()?;
                wanted.extend(alerts.into_iter().filter_map(|a| a.sender_pane_key));
                Ok((rows, wanted))
            })
            .await;
        let (rows, wanted) = match rows {
            Ok(found) => found,
            Err(error) => {
                tracing::warn!(%error, "cannot look after sleeping agents");
                return;
            }
        };
        failing.retain(|_, at| at.elapsed() < GRACE);
        for row in rows {
            let key = row.pane_key;
            let Ok(id) = row.instance_id.parse::<InstanceId>() else {
                continue;
            };
            let is_late = Utc::now().timestamp() - row.slept_at > 2 * GRACE.as_secs() as i64;
            match row.state {
                SleepState::Asleep if wanted.contains(&key) => {
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = mesh.wake(&key).await {
                            tracing::warn!(pane = %key, %error, "cannot wake an agent");
                        }
                    });
                }
                SleepState::Ending if is_late && !failing.contains_key(&key) => {
                    failing.insert(key.clone(), Instant::now());
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = mesh.end_or_stay(&key, &id).await {
                            tracing::warn!(pane = %key, %error, "cannot end an agent");
                        }
                    });
                }
                // Whoever has started it should follow it. Nobody else would, and all that
                // waits for it would wait for ever.
                SleepState::Waking if !self.is_followed(&key, &id) => {
                    tracing::warn!(pane = %key, "nobody has followed an agent that wakes up");
                    self.bring_up_later(key, id);
                }
                _ => {}
            }
        }
    }

    fn is_followed(&self, key: &PaneKey, id: &InstanceId) -> bool {
        // In this order: who starts it lets go only when it is followed.
        self.sleep.starting.lock().unwrap().contains_key(key)
            || self.sleep.followed.lock().unwrap().contains(id)
    }

    async fn sleep_unused(&self) -> Result<()> {
        // Without the setting nothing is counted, either.
        if self.sleeps_after().is_none() {
            return Ok(());
        }
        let shown: HashSet<_> = {
            let watched = self.sleep.watched.lock().unwrap();
            watched.keys().cloned().collect()
        };
        self.note_sessions_shown(self.presence.sessions_shown());
        let typed: HashMap<_, _> = {
            let drafts = self.drafts.lock().unwrap();
            let last = |d: &crate::DraftState| d.last_key.map(|at| at.timestamp());
            let typed = drafts
                .iter()
                .filter_map(|(id, d)| Some((id.clone(), last(d)?)));
            typed.collect()
        };
        let unused = self
            .db(move |m| {
                let sleep = SleepService::new(m.store.clone());
                let now = Utc::now().timestamp();
                let panes = WorkspaceTreeService::new(m.store.clone())
                    .snapshot()?
                    .pane_instances;
                let (watched, others): (Vec<_>, Vec<_>) = panes
                    .into_iter()
                    .filter(|p| p.lifecycle_state == PaneLifecycleState::Live)
                    .partition(|p| shown.contains(&p.instance_id));
                let keys = |panes: &[PaneInstance]| -> Vec<PaneKey> {
                    panes.iter().map(|p| p.pane_key.clone()).collect()
                };
                sleep.note_use(&keys(&watched), now)?;
                sleep.note_first(&keys(&others), now)?;
                for pane in &others {
                    if let Some(at) = typed.get(&pane.instance_id) {
                        sleep.note_use(std::slice::from_ref(&pane.pane_key), *at)?;
                    }
                }
                sleep.prune()?;
                let Some(after) = sleep.sleeps_after() else {
                    return Ok(vec![]);
                };
                let used = sleep.last_use()?;
                let sessions = SessionService::new(m.store.clone());
                let mut unused = Vec::new();
                for pane in others {
                    let session = sessions.by_instance(pane.instance_id.as_str())?;
                    let Some(session) = session.filter(|s| s.active) else {
                        continue;
                    };
                    let seen = used.get(&pane.pane_key.to_string()).copied();
                    let last = seen
                        .unwrap_or(now)
                        .max(session.session.updated_at.timestamp());
                    if now - last >= after {
                        unused.push((pane.pane_key, pane.instance_id));
                    }
                }
                Ok(unused)
            })
            .await?;
        for (key, id) in unused {
            // Others have taken their time to end.
            if !self
                .live_pane(&key)
                .await
                .is_ok_and(|p| p.instance_id == id)
            {
                continue;
            }
            {
                let mut refused = self.sleep.refused.lock().unwrap();
                refused.retain(|_, at| at.elapsed() < NOT_AGAIN);
                if refused.contains_key(&key) {
                    continue;
                }
            }
            if let Err(why) = self.sleep_now(&key, Wish::Unused).await {
                tracing::debug!(pane = %key, %why, "an unused agent stays awake");
                let mut refused = self.sleep.refused.lock().unwrap();
                refused.insert(key, Instant::now());
            }
        }
        Ok(())
    }
}

/// The text of a stored screen.
fn without_colours(screen: &str) -> String {
    let mut parts = screen.split('\x1b');
    let mut text = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let end = match part.strip_prefix('[') {
            Some(rest) => rest
                .find(|c: char| ('@'..='~').contains(&c))
                .map(|at| at + 2),
            None => part.chars().next().map(char::len_utf8),
        };
        text.push_str(part.get(end.unwrap_or(part.len())..).unwrap_or_default());
    }
    text
}
