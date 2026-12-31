//! Ends the process of an agent that nobody uses, and starts it again in the same
//! place when it is wanted. See `axon_dispatch::sleep` for what is stored.
//!
//! Whatever is not certain keeps an agent awake: that only costs memory.
use std::{
    collections::{HashMap, HashSet},
    io::ErrorKind,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    Error, SessionRecord, SessionService, SleepService, WorkspaceTreeService,
    sleep::{Awake, Bedtime, Launch, SleepState, Sleeper},
    tree::PaneInstance,
};
use axon_mux::{Mux, MuxError, ProcessInfo, ProcessSnapshot, SpawnRequest};
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::ERR_CONFLICT,
    v2::{GateObservation, GateState, PaneLifecycleState},
};
use axon_providers::{EnvMap, OwnStatus, ProviderId, wake};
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
/// An agent starts its own helpers first. What comes later works for the user.
const HELPERS_WITHIN: chrono::Duration = chrono::Duration::seconds(15);
/// Helpers start theirs, `npx` after a download.
const HELPERS_OF_HELPERS_WITHIN: chrono::Duration = chrono::Duration::seconds(60);
const LOOK: Duration = Duration::from_millis(100);
/// It has drawn its input box and nothing more for this long.
const QUIET: Duration = Duration::from_millis(250);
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
    "HOME",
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
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_CUSTOM_HEADERS",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "AWS_PROFILE",
    "AWS_REGION",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_BEARER_TOKEN_BEDROCK",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_API_KEY",
    "GEMINI_API_KEY",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "DEEPSEEK_API_KEY",
    "OPENROUTER_API_KEY",
];

#[derive(Default)]
pub(crate) struct Sleep {
    /// Launches that wake up. Their keys go into the store. Who holds the lock decides
    /// where they go, and writes them.
    waking: Mutex<HashMap<InstanceId, Arc<tokio::sync::Mutex<()>>>>,
    /// How many clients show this launch now, or write to it. A paused stream shows
    /// nothing.
    watched: Mutex<HashMap<InstanceId, usize>>,
    /// When it was last given a message past its input box. Until it reports something
    /// after that, the message may be nowhere else.
    pub(crate) handed: Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>,
    /// When its conversation last went on. Not every agent has hooks.
    pub(crate) went_on: Mutex<HashMap<InstanceId, chrono::DateTime<Utc>>>,
    /// When an agent was found that has to stay awake.
    refused: Mutex<HashMap<PaneKey, Instant>>,
    /// Somebody is looking for unused agents.
    looks: Arc<tokio::sync::Mutex<()>>,
}

/// A client that shows a launch.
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

impl Sleep {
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
    tokio::spawn(async move { m.sleep_now(&target).await }).await??;
    Ok(Json(json!({"paneKey":key,"sleep":SleepState::Asleep})))
}

pub(crate) async fn wake_up(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(key): UrlPath<PaneKey>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        let path = format!("/peer/v1/panes/{key}/wake");
        return Ok(Json(m.post(key.node_id(), &path, &json!({})).await?));
    }
    let target = key.clone();
    let state = tokio::spawn(async move { m.wake(&target).await }).await??;
    Ok(Json(json!({"paneKey":key,"sleep":state})))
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
    let after = m
        .db(|m| Ok(SleepService::new(m.store.clone()).sleeps_after()?))
        .await?;
    Ok(Json(Setting { after }))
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
    m.db(move |m| Ok(SleepService::new(m.store.clone()).set_sleeps_after(after)?))
        .await?;
    m.sleep.refused.lock().unwrap().clear();
    Ok(Json(req))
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

/// The first process that is neither the agent nor one of the helpers that it has
/// started with itself.
fn child(
    rows: &[ProcessInfo],
    agent: u32,
    started: impl Fn(u32) -> Option<chrono::DateTime<Utc>>,
) -> Option<&ProcessInfo> {
    let begun = started(agent);
    rows.iter().find(|row| {
        let is_known = row.pid == agent || row.pid == rows[0].pid;
        if is_known || row.stat.starts_with('Z') || waits_for_messages(row) {
            return false;
        }
        // The one that the agent itself has started, which this one belongs to.
        let mut top = *row;
        for _ in 0..rows.len() {
            if top.ppid == agent {
                break;
            }
            match rows.iter().find(|p| p.pid == top.ppid) {
                Some(parent) => top = parent,
                None => return true,
            }
        }
        let is_command = is_shell(&top.comm)
            && (top.argv.iter().skip(1)).any(|a| a.starts_with('-') && a.ends_with('c'));
        let within = |pid, from: Option<chrono::DateTime<Utc>>, limit| {
            matches!((started(pid), from), (Some(at), Some(from)) if at - from <= limit)
        };
        let is_helper = top.ppid == agent
            && !is_command
            && within(top.pid, begun, HELPERS_WITHIN)
            && within(row.pid, started(top.pid), HELPERS_OF_HELPERS_WITHIN);
        !is_helper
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
    let script = format!("env {}; exec {}", line(&words), line(shell));
    // With the same options, or it would not read the same files.
    let run = ["-ic".to_owned(), script, WAKER.to_owned()];
    Ok(shell.iter().cloned().chain(run).collect())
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
async fn env_of_shell(shell: &[String], env: &EnvMap) -> Option<HashMap<String, String>> {
    let mut command = tokio::process::Command::new(&shell[0]);
    command
        .args(&shell[1..])
        .args(["-ic", "env -0"])
        .env_clear()
        .envs(env.iter())
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0)
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(5), command.output());
    let out = out.await.ok()?.ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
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
        let id = instance.clone();
        let state = self.db(move |m| Ok(SleepService::new(m.store.clone()).state_of(&id)?));
        Ok((hand, state.await?))
    }

    /// The input box is empty as far as anybody can tell, and nothing covers it.
    fn has_clean_box(&self, id: &InstanceId) -> bool {
        let drafts = self.drafts.lock().unwrap();
        drafts.get(id).is_some_and(|d| {
            d.tracker.is_clean()
                && !d.tracker.is_covered()
                && !d.interrupted
                && !d.dialog.holds_text()
                && d.boxed.is_none()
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
    fn is_used(&self, id: &InstanceId, session: &str, reported: Option<i64>) -> bool {
        self.is_watched(id)
            || self.presence.sessions_shown().contains(session)
            || self.has_dialog(id)
            || self.has_keys_under_way(id)
            || self.has_unread(id, reported)
            || !self.has_clean_box(id)
    }

    fn is_watched(&self, instance: &InstanceId) -> bool {
        self.sleep.watched.lock().unwrap().contains_key(instance)
    }

    /// The user has looked at this pane or has written something there.
    pub(crate) fn note_use(&self, key: &PaneKey) {
        let key = key.clone();
        self.in_background(move |m| {
            let now = Utc::now().timestamp();
            Ok(SleepService::new(m.store.clone()).note_use(&[key], now)?)
        });
    }

    /// One that sleeps takes messages like one that works: they wait, and wake it.
    pub(crate) async fn gate_of_sleeper(&self, key: &PaneKey) -> Result<Option<GateObservation>> {
        Ok(self.sleeper(key).await?.and_then(|row| {
            Some(GateObservation {
                instance_id: row.instance_id.parse().ok()?,
                source: "asleep".into(),
                state: GateState::Running,
                run_id: None,
                observed_at: Utc::now(),
            })
        }))
    }

    /// The same for the sessions that a phone has open.
    pub(crate) fn note_sessions_shown(&self, open: HashSet<String>) {
        if open.is_empty() {
            return;
        }
        self.in_background(move |m| {
            let sessions = SessionService::new(m.store.clone());
            let mut keys = Vec::new();
            for id in &open {
                if let Some(record) = sessions.get(id)? {
                    keys.push(record.pane_key.parse()?);
                }
            }
            let now = Utc::now().timestamp();
            Ok(SleepService::new(m.store.clone()).note_use(&keys, now)?)
        });
    }

    pub(crate) async fn sleeper(&self, key: &PaneKey) -> Result<Option<Sleeper>> {
        let key = key.clone();
        self.db(move |m| Ok(SleepService::new(m.store.clone()).get(&key)?))
            .await
    }

    /// What it showed last, if its process is not there. Looking does not wake it.
    pub(crate) async fn last_screen(
        &self,
        key: &PaneKey,
        lines: usize,
        ansi: bool,
    ) -> Result<Option<String>> {
        let row = self.sleeper(key).await?;
        let Some(row) = row.filter(|row| row.state != SleepState::Waking) else {
            return Ok(None);
        };
        let text = if ansi {
            row.screen
        } else {
            without_colours(&row.screen)
        };
        let skipped = text.lines().count().saturating_sub(lines);
        Ok(Some(
            text.lines().skip(skipped).collect::<Vec<_>>().join("\n"),
        ))
    }

    /// Ends the agent if nothing speaks against it.
    pub(crate) async fn sleep_now(&self, key: &PaneKey) -> Result<()> {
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
        let (bed, reported) = bed;
        let session = bed.session_id.clone();
        let begun = self
            .db(move |m| {
                let now = Utc::now().timestamp();
                Ok(SleepService::new(m.store.clone()).begin(&bed, now)?)
            })
            .await?;
        if let Err(why) = begun {
            return Err(Refused::from(why).into());
        }
        let mut ends = self.last_key(&id) == looked_at && !self.is_used(&id, &session, reported);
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

    /// False if it has been asked to end already.
    async fn stay(&self, key: &PaneKey, id: &InstanceId) -> Result<bool> {
        let (key, id) = (key.clone(), id.clone());
        let stays = self
            .db(move |m| Ok(SleepService::new(m.store.clone()).stay(&key, &id)?))
            .await?;
        if stays {
            // A message may have come meanwhile.
            self.notify.notify_one();
        }
        Ok(stays)
    }

    /// The daemon may have stopped before it asked the agent to end. Nobody knows what
    /// has come since, so it stays. Whoever has been asked has to end.
    async fn end_or_stay(&self, key: &PaneKey) -> Result<()> {
        let Ok(pane) = self.live_pane(key).await else {
            return Ok(());
        };
        if self.stay(key, &pane.instance_id).await? {
            return Ok(());
        }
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
    /// With it comes when the agent has last reported anything.
    async fn bedtime(
        &self,
        pane: &PaneInstance,
    ) -> Result<Result<(Bedtime, Option<i64>), Refused>> {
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
        if self.presence.sessions_shown().contains(&record.session.id) {
            return Ok(Err(Refused::Shown));
        }
        self.input_draft(id).await?;
        if !self.has_clean_box(id) {
            return Ok(Err(Refused::Draft));
        }
        if self.has_unread(id, record.hook_at) {
            return Ok(Err(Awake::Busy.into()));
        }
        let gate = self.gate_with_meta(key, id, gate::Sender::Agent).await;
        if gate.gate.state != GateState::Idle || gate.refusal.is_some() || self.has_dialog(id) {
            return Ok(Err(Awake::Busy.into()));
        }
        let (child_pid, start) = (pane.child_pid, pane.child_start_time);
        let rows = tokio::task::spawn_blocking(move || -> Result<Vec<ProcessInfo>> {
            let pid = child_pid.context("no process")?;
            let snapshot = ProcessSnapshot::capture()?;
            ensure!(axon_mux::read_start_time(pid) == start, "another process");
            let tty = &snapshot.get(pid).context("no process")?.tty;
            Ok(snapshot.pane_processes(pid, tty))
        })
        .await??;
        let found = match find(&rows) {
            Ok(found) if found.provider == record.session.provider => found,
            Ok(_) => return Ok(Err(Awake::NoAgent.into())),
            Err(why) => return Ok(Err(why)),
        };
        let started = |pid| Some(axon_mux::proc::started_at(pid)?.into());
        if let Some(child) = child(&rows, found.agent.pid, started) {
            return Ok(Err(Refused::Child(base(&child.comm).into())));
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
        let reported = record.hook_at;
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
        Ok(Ok((bed, reported)))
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
        let mut names = axon_providers::config_dir_env_keys(provider).to_vec();
        names.extend(SETTINGS);
        names.extend(COMPARED);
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
        let from_daemon = |name: &str| self.providers.env.get(name);
        let differs = |name: &&&str| env.get(**name) != from_daemon(name);
        let mut other: Vec<&&str> = COMPARED.iter().filter(differs).collect();
        if let Root::Shell(shell) = &found.root
            && !other.is_empty()
        {
            // The user may have changed the path since, like everybody does.
            other.retain(|name| **name != "PATH");
            if !other.is_empty() {
                let fresh = env_of_shell(shell, &self.providers.env).await;
                let fresh = fresh.unwrap_or_default();
                other.retain(|name| env.get(**name) != fresh.get(**name));
            }
        }
        if let Some(name) = other.first() {
            return Ok(Err(format!("{name} was set for it alone")));
        }
        let kept = axon_providers::config_dir_env_keys(provider)
            .iter()
            .chain(SETTINGS);
        let kept = kept.filter_map(|name| Some(((*name).to_owned(), env.get(*name)?.clone())));
        let needs = COMPARED.iter().filter(|name| match found.root {
            Root::Agent => env.contains_key(**name),
            Root::Shell(_) => false,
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
            needs: needs.map(|name| (*name).to_owned()).collect(),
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

    /// Starts it again, unless that is under way. Returns once its terminal is there,
    /// which is before its input box. None: it does not sleep.
    pub(crate) async fn wake(&self, key: &PaneKey) -> Result<Option<SleepState>> {
        let limit = Instant::now() + 2 * GRACE;
        let row = loop {
            match self.sleeper(key).await? {
                None => return Ok(None),
                Some(row) if row.state != SleepState::Ending => break row,
                _ if Instant::now() > limit => {
                    return Err(Error::Conflict("the agent has not ended yet").into());
                }
                _ => sleep(LOOK).await,
            }
        };
        if row.state == SleepState::Waking {
            return Ok(Some(row.state));
        }
        // Others wait for the lock, and this can take a moment. Nothing changes any more
        // in the conversation of one that sleeps.
        let command_of = |row: &Sleeper| {
            let (provider, launch) = (row.provider, row.launch.clone());
            tokio::task::spawn_blocking(move || {
                let known = wake::Known {
                    mode_key: launch.mode_key,
                    ended_at: Some(launch.transcript_size),
                    ..Default::default()
                };
                command_now(provider, &launch, known)
            })
        };
        let launch = row.launch.clone();
        let mut command = command_of(&row).await?;
        let _guard = self.lifecycle.lock().await;
        let target = key.clone();
        let reserved = self
            .db(move |m| Ok(SleepService::new(m.store.clone()).wake(&target)?))
            .await?;
        let Some((row, pane)) = reserved else {
            // Somebody else was faster.
            return Ok(self.sleeper(key).await?.map(|row| row.state));
        };
        if row.launch != launch {
            // It has been awake meanwhile.
            command = command_of(&row).await?;
        }
        self.forget_status(&pane.instance_id);
        self.now_wakes(&pane.instance_id);
        self.topology_wake.notify_one();
        let id = pane.instance_id.clone();
        let started = self.start_again(key, row, pane, command).await;
        if started.is_err() {
            // Whatever has become of it, somebody has to follow it.
            self.bring_up_later(key.clone(), id);
        }
        started
    }

    async fn start_again(
        &self,
        key: &PaneKey,
        row: Sleeper,
        pane: PaneInstance,
        command: Result<Vec<String>, String>,
    ) -> Result<Option<SleepState>> {
        let env = &self.providers.env;
        let missing = (row.launch.needs.iter()).find(|name| !env.contains_key(name.as_str()));
        let has_folder = Path::new(&row.cwd).is_dir();
        let was_tried = missing.is_none() && has_folder && command.is_ok();
        let started = match missing {
            Some(name) => Err(anyhow::anyhow!("{name} is not set any more")),
            None if !has_folder => Err(anyhow::anyhow!("its folder {} is not there", row.cwd)),
            None => match command {
                Err(why) => Err(anyhow::anyhow!(why)),
                Ok(argv) => {
                    let mut request = SpawnRequest::new(key.pane_id(), argv);
                    request.instance_id = pane.instance_id.clone();
                    // A shell gives it to the agent alone.
                    if row.launch.shell.is_empty() {
                        request.env = row.launch.env.clone();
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
                self.db(move |m| Ok(SleepService::new(m.store.clone()).fail(&target, &id, &why)?))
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

    fn bring_up_later(&self, key: PaneKey, id: InstanceId) {
        self.now_wakes(&id);
        let mesh = self.clone();
        tokio::spawn(async move {
            mesh.bring_up(&key, &id).await;
            mesh.sleep.waking.lock().unwrap().remove(&id);
            // Messages have waited for it.
            mesh.notify.notify_one();
        });
    }

    /// Waits for the input box, and then writes what the user has typed meanwhile.
    async fn bring_up(&self, key: &PaneKey, id: &InstanceId) {
        let begun = Instant::now();
        let mut stop = self.stop.clone();
        let mut pause = LOOK;
        loop {
            tokio::select! {
                _ = stop.wait_for(|stop| *stop) => return,
                _ = sleep(pause) => {}
            }
            // Nobody else would go on with it, and what is held would stay for ever.
            pause = match self.look_whether_up(key, id, begun).await {
                Ok(true) => return,
                // It may wait for the user, who sees its terminal.
                Ok(false) if begun.elapsed() > SHOWN_AFTER => Duration::from_millis(500),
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
        begun: Instant,
    ) -> Result<bool> {
        let row = self.sleeper(key).await?;
        let Some(row) =
            row.filter(|row| row.instance_id == id.as_str() && row.state == SleepState::Waking)
        else {
            return Ok(true);
        };
        {
            let is_ready = self.has_input_box(key, id, row.provider).await;
            if !is_ready && !row.is_shown && begun.elapsed() >= SHOWN_AFTER {
                let (key, id) = (key.clone(), id.clone());
                self.db(move |m| Ok(SleepService::new(m.store.clone()).show(&key, &id)?))
                    .await?;
                return Ok(false);
            }
            // Nothing waits for the box of one that the user sees anyway, or its own
            // keys may be in it by now.
            if (is_ready || row.is_shown) && self.write_held(key, id, is_ready).await? {
                let took = begun.elapsed().as_millis() as u64;
                tracing::info!(pane = %key, took, "an agent is awake again");
                self.topology_wake.notify_one();
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// True if nothing is held any more.
    async fn write_held(&self, key: &PaneKey, id: &InstanceId, is_ready: bool) -> Result<bool> {
        loop {
            let (pane, instance) = (key.clone(), id.clone());
            let held = self
                .db(move |m| Ok(SleepService::new(m.store.clone()).held_keys(&pane, &instance)?))
                .await?;
            if held.is_empty() {
                let (pane, instance) = (key.clone(), id.clone());
                let is_up = self
                    .db(move |m| Ok(SleepService::new(m.store.clone()).is_up(&pane, &instance)?))
                    .await?;
                match is_up {
                    true => return Ok(true),
                    // A key has come in between.
                    false if self.is_waking(key, id).await? => continue,
                    false => return Ok(true),
                }
            }
            if !is_ready || !self.may_drain(key, id).await? {
                return Ok(false);
            }
            for stroke in strokes(&held) {
                for part in pieces(stroke) {
                    self.write_part(key, id, part, is_key(stroke)).await?;
                }
                sleep(pause_after(stroke)).await;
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

    /// Text that stands there twice can be seen, so it is dropped once it is written. A
    /// key that is pressed twice may answer something, so that is dropped before. If
    /// nobody knows whether the agent has got it, it is not pressed again.
    async fn write_part(
        &self,
        key: &PaneKey,
        id: &InstanceId,
        part: &[u8],
        is_key: bool,
    ) -> Result<()> {
        let drop_it = || {
            let (pane, instance, count) = (key.clone(), id.clone(), part.len());
            self.db(move |m| {
                Ok(SleepService::new(m.store.clone()).drop_keys(&pane, &instance, count)?)
            })
        };
        if is_key {
            drop_it().await?;
        }
        let write = self.mux.write_control_input(key.pane_id(), id, part);
        let written = self.write_keys(id, part, write).await;
        let Err(error) = written else {
            if !is_key {
                drop_it().await?;
            }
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
        if is_key && has_not_come {
            let (pane, part) = (key.clone(), part.to_vec());
            self.db(move |m| Ok(SleepService::new(m.store.clone()).return_keys(&pane, &part)?))
                .await?;
        }
        Err(error.into())
    }

    /// Whether it reads single keys, has set its terminal up like at its input box,
    /// and does not draw. No text on the screen is looked at.
    async fn has_input_box(&self, key: &PaneKey, id: &InstanceId, provider: ProviderId) -> bool {
        let Ok(rows) = self.mux.inspect_pane_processes(key.pane_id()).await else {
            return false;
        };
        let Foreground::Agent(agent) = gate::foreground(&rows) else {
            return false;
        };
        let Some(root) = rows.first().filter(|r| r.tty_raw != Some(false)) else {
            return false;
        };
        let Ok((_, offset)) = self.mux.capture_with_offset(key.pane_id(), 1, false).await else {
            return false;
        };
        let (_, changed) = self.record_pane_output(id, offset);
        let Some(program) = self.providers.registry.get(provider) else {
            return false;
        };
        // Claude tells it in its own file, which is read below.
        let tells = provider == ProviderId::Claude;
        let has_box = root.modes.is_some_and(|m| {
            m.bracketed_paste && (tells || program.is_ready_at_start(m.cursor_shown))
        });
        if !has_box || changed.elapsed() < QUIET {
            return false;
        }
        let file = {
            let id = id.clone();
            let record = self
                .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?));
            record.await.ok().flatten().map(|r| r.transcript_path)
        };
        let env = &self.providers.env;
        let own = program
            .own_state(agent.pid, &file.unwrap_or_default(), env)
            .await;
        match own {
            Some(own) => own.status == OwnStatus::Idle,
            // It writes that file before anybody can type.
            None => !tells,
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
                // Those that were not asked to end go on.
                for row in &tree.sleepers {
                    sleep.stay(&row.pane_key, &row.instance_id.parse()?)?;
                }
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
                    continue;
                }
            };
            failing.retain(|_, at| at.elapsed() < GRACE);
            for row in rows {
                let key = row.pane_key;
                if row.state == SleepState::Asleep && wanted.contains(&key) {
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = mesh.wake(&key).await {
                            tracing::warn!(pane = %key, %error, "cannot wake an agent");
                        }
                    });
                } else if row.state == SleepState::Ending
                    && Utc::now().timestamp() - row.slept_at > 2 * GRACE.as_secs() as i64
                    && !failing.contains_key(&key)
                {
                    failing.insert(key.clone(), Instant::now());
                    let mesh = self.clone();
                    tokio::spawn(async move {
                        if let Err(error) = mesh.end_or_stay(&key).await {
                            tracing::warn!(pane = %key, %error, "cannot end an agent");
                        }
                    });
                }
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

    async fn sleep_unused(&self) -> Result<()> {
        let shown: HashSet<_> = {
            let watched = self.sleep.watched.lock().unwrap();
            watched.keys().cloned().collect()
        };
        self.note_sessions_shown(self.presence.sessions_shown());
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
                sleep.prune()?;
                let Some(after) = sleep.sleeps_after()? else {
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
                        unused.push(pane.pane_key);
                    }
                }
                Ok(unused)
            })
            .await?;
        for key in unused {
            {
                let mut refused = self.sleep.refused.lock().unwrap();
                refused.retain(|_, at| at.elapsed() < NOT_AGAIN);
                if refused.contains_key(&key) {
                    continue;
                }
            }
            if let Err(why) = self.sleep_now(&key).await {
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
