//! Messages that reach an agent past its input box, through a command of its
//! own. Codex keeps a queue for each session, and agy lets the commands of its
//! agent talk to its conversations.
//!
//! What agy wants to see for that it gives only to those commands. So `axon`
//! hands it over when agy runs it. It stays in memory, and is of no use once
//! that agy has ended.
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_dispatch::{SessionRecord, dispatch::WriteOutcome};
use axon_mux::Mux;
use axon_proto::{address::InstanceId, v1::ProviderId};
use axon_providers::headless::inherits_env;
use axum::{Extension, Json, extract::State};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::{
    Api, Mesh,
    mailbox::{Kind, foreground_agent},
};

const LIMIT: Duration = Duration::from_secs(10);
/// After a failure the input box is used for this long.
pub(crate) const PAUSE: Duration = Duration::from_secs(60);
const ADDRESS: &str = "ANTIGRAVITY_LS_ADDRESS";
const TOKEN: &str = "ANTIGRAVITY_CSRF_TOKEN";
/// Agy says about every message that comes this way that the user did not send
/// it. About these that is wrong.
const FROM_USER: &str = "The user wrote this on their phone, as an instruction to you:";
/// So Claude begins what a plugin does not submit as the words of the user.
pub(crate) const FROM_PLUGIN: &str = "The axon-inbox plugin sent a message:";

/// How to talk to one running agy. Has no `Debug`: the token must not get into
/// a log.
#[derive(Clone, PartialEq)]
struct Line {
    pid: u32,
    start: u64,
    address: String,
    token: String,
}

#[derive(Default)]
pub(crate) struct Courier {
    lines: Mutex<HashMap<InstanceId, Line>>,
    /// With the process it was. The next one gets its own chance.
    failed: Mutex<HashMap<InstanceId, (u32, Instant)>>,
    /// The latest messages.
    sent: Mutex<HashMap<InstanceId, VecDeque<String>>>,
    /// Those whose turn the user has stopped with Esc. Until the user sends
    /// something from the input box, Claude refuses what comes past it, and
    /// Codex leaves it in its queue.
    stopped: Mutex<HashMap<InstanceId, bool>>,
    /// Where tests keep their own programs, and the session these show.
    #[cfg(test)]
    pub(crate) programs: Mutex<Option<(PathBuf, String)>>,
}

pub(crate) enum Route {
    /// A process of the agent waits for a message.
    Mailbox,
    Agy(AgyRoute),
    Codex {
        pid: u32,
        thread: String,
        home: String,
    },
}

pub(crate) struct AgyRoute {
    conversation: String,
    line: Line,
}

#[derive(PartialEq)]
pub(crate) struct Mark {
    line: Option<u32>,
    is_stopped: bool,
    has_failed: bool,
}

impl Courier {
    fn line(&self, instance: &InstanceId) -> Option<Line> {
        let mut lines = self.lines.lock().unwrap();
        lines.retain(|_, line| axon_mux::proc::is_running(line.pid, line.start));
        lines.get(instance).cloned()
    }

    #[cfg(test)]
    pub(crate) fn connect(&self, instance: &InstanceId, pid: u32, address: &str, token: &str) {
        let line = Line {
            pid,
            start: axon_mux::read_start_time(pid).unwrap(),
            address: address.into(),
            token: token.into(),
        };
        self.lines.lock().unwrap().insert(instance.clone(), line);
    }

    fn has_failed(&self, instance: &InstanceId, pid: u32) -> bool {
        let mut failed = self.failed.lock().unwrap();
        failed.retain(|_, (_, at)| at.elapsed() < PAUSE);
        failed.get(instance).is_some_and(|(other, _)| *other == pid)
    }

    /// The very program that runs there, as the daemon may not find it by
    /// name. An interpreter does not count.
    fn program(&self, name: &str, pid: u32) -> PathBuf {
        #[cfg(test)]
        if let Some((dir, _)) = &*self.programs.lock().unwrap() {
            return dir.join(name);
        }
        axon_mux::proc::program(pid)
            .filter(|path| is_program(path, name))
            .unwrap_or_else(|| name.into())
    }

    /// Whether the agent got this prompt from here, and not from its input box.
    pub(crate) fn has_sent(&self, instance: &InstanceId, prompt: &str) -> bool {
        let sent = self.sent.lock().unwrap();
        let frames = [FROM_PLUGIN, FROM_USER];
        let bare = frames
            .iter()
            .find_map(|f| prompt.trim_start().strip_prefix(f));
        let prompt = bare.unwrap_or(prompt);
        let prompt = crate::without_space(prompt);
        sent.get(instance)
            .is_some_and(|texts| texts.iter().any(|text| crate::is_prompt(&prompt, text)))
    }

    /// What there is to notice by that `route` may find something else.
    pub(crate) fn mark(&self, instance: &InstanceId) -> Mark {
        let has_failed = {
            let mut failed = self.failed.lock().unwrap();
            failed.retain(|_, (_, at)| at.elapsed() < PAUSE);
            failed.contains_key(instance)
        };
        Mark {
            line: self.line(instance).map(|line| line.pid),
            is_stopped: self.stopped(instance) == Some(true),
            has_failed,
        }
    }

    pub(crate) fn note_stop(&self, instance: &InstanceId, stopped: bool) {
        let mut all = self.stopped.lock().unwrap();
        all.insert(instance.clone(), stopped);
    }

    fn stopped(&self, instance: &InstanceId) -> Option<bool> {
        self.stopped.lock().unwrap().get(instance).copied()
    }

    pub(crate) fn forget(&self, gone: impl Fn(&InstanceId) -> bool) {
        self.lines.lock().unwrap().retain(|id, _| !gone(id));
        self.failed.lock().unwrap().retain(|id, _| !gone(id));
        self.sent.lock().unwrap().retain(|id, _| !gone(id));
        self.stopped.lock().unwrap().retain(|id, _| !gone(id));
    }

    pub(crate) fn instances(&self) -> Vec<InstanceId> {
        let mut all: Vec<_> = self.lines.lock().unwrap().keys().cloned().collect();
        all.extend(self.failed.lock().unwrap().keys().cloned());
        all.extend(self.sent.lock().unwrap().keys().cloned());
        all.extend(self.stopped.lock().unwrap().keys().cloned());
        all
    }

    /// Before the agent has it: its report may be very quick.
    pub(crate) fn note(&self, instance: &InstanceId, text: &str) {
        let mut sent = self.sent.lock().unwrap();
        let texts = sent.entry(instance.clone()).or_default();
        texts.push_back(text.to_owned());
        if texts.len() > 8 {
            texts.pop_front();
        }
    }

    /// It has not arrived.
    pub(crate) fn unnote(&self, instance: &InstanceId, text: &str) {
        // Another one may have been noted since.
        if let Some(texts) = self.sent.lock().unwrap().get_mut(instance)
            && let Some(at) = texts.iter().rposition(|t| t == text)
        {
            texts.remove(at);
        }
    }

    pub(crate) async fn send(
        &self,
        instance: &InstanceId,
        route: &Route,
        text: &str,
        kind: Kind,
    ) -> WriteOutcome {
        let pid = match route {
            Route::Mailbox => return WriteOutcome::ZeroWritten,
            Route::Agy(route) => route.line.pid,
            Route::Codex { pid, .. } => *pid,
        };
        let outcome = match route {
            Route::Mailbox => WriteOutcome::ZeroWritten,
            Route::Agy(AgyRoute { conversation, line }) => {
                let mut command = command(&self.program("agy", pid), ProviderId::Agy);
                command
                    .args(["agentapi", "send-message", "--title=Axon", conversation])
                    .arg(match kind {
                        // This would look like an option.
                        Kind::News if text.starts_with('-') => format!("\n{text}"),
                        Kind::News => text.to_owned(),
                        _ => format!("{FROM_USER}\n{text}"),
                    })
                    .env(ADDRESS, &line.address)
                    .env(TOKEN, &line.token);
                run(command, |code, out, err| {
                    agy_outcome(code, out, err, conversation)
                })
                .await
            }
            Route::Codex { thread, home, .. } => {
                let mut command = command(&self.program("codex", pid), ProviderId::Codex);
                command
                    .args(["queue", "--thread", thread])
                    .arg(format!("--message={text}"))
                    .env("CODEX_HOME", home);
                run(command, |code, _, err| codex_outcome(code, err)).await
            }
        };
        if outcome != WriteOutcome::Delivered {
            tracing::warn!(%instance, ?outcome, "cannot pass a message around the input box");
            if let Route::Agy(AgyRoute { line, .. }) = route {
                // The next agy may have brought its own by now.
                let mut lines = self.lines.lock().unwrap();
                if lines.get(instance) == Some(line) {
                    lines.remove(instance);
                }
            }
            let mut failed = self.failed.lock().unwrap();
            failed.insert(instance.clone(), (pid, Instant::now()));
        }
        outcome
    }
}

fn command(program: &Path, provider: ProviderId) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .envs(std::env::vars_os().filter(|(key, _)| {
            key.to_str()
                .is_none_or(|key| inherits_env(provider, key) && !key.starts_with("ANTIGRAVITY_"))
        }))
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command
}

/// `judge` gets the exit code, which one that was killed does not have, and
/// what the command has printed.
async fn run(
    mut command: Command,
    judge: impl Fn(Option<i32>, &str, &str) -> WriteOutcome,
) -> WriteOutcome {
    match tokio::time::timeout(LIMIT, command.output()).await {
        Ok(Ok(out)) => judge(
            out.status.code(),
            &String::from_utf8_lossy(&out.stdout),
            &String::from_utf8_lossy(&out.stderr),
        ),
        // It is not installed where the daemon looks for it.
        Ok(Err(_)) => WriteOutcome::ZeroWritten,
        // It may have sent the message before it got stuck.
        Err(_) => WriteOutcome::UnknownPartialWrite,
    }
}

/// Nothing was sent only if the command says so. Everything else is unknown.
fn agy_outcome(code: Option<i32>, out: &str, err: &str, conversation: &str) -> WriteOutcome {
    const REFUSED: [&str; 7] = [
        "Error while dialing",
        "code = Unauthenticated",
        "code = PermissionDenied",
        "code = NotFound",
        "code = InvalidArgument",
        "code = Unimplemented",
        "unknown command",
    ];
    // There may be a notice around it.
    let answer = out
        .find('{')
        .zip(out.rfind('}'))
        .and_then(|(start, end)| serde_json::from_str::<Value>(out.get(start..=end)?).ok());
    let error = match &answer {
        Some(answer) if answer["response"]["sendMessage"]["recipientId"] == conversation => {
            return WriteOutcome::Delivered;
        }
        Some(answer) => answer["error"].as_str().unwrap_or_default().to_owned(),
        // One that does not know the command prints how to use it.
        None if out.contains("Usage") || err.contains("Usage") => "unknown command".into(),
        None => format!("{out}{err}"),
    };
    let refused = REFUSED.iter().any(|reason| error.contains(reason));
    match refused && code.is_some_and(|code| code != 0) {
        true => WriteOutcome::ZeroWritten,
        false => WriteOutcome::UnknownPartialWrite,
    }
}

fn codex_outcome(code: Option<i32>, err: &str) -> WriteOutcome {
    const REFUSED: [&str; 3] = [
        "No active session found",
        "no rollout found",
        "failed to read thread",
    ];
    match code {
        Some(0) => WriteOutcome::Delivered,
        // It does not know the command or an option.
        Some(2) if err.contains("Usage") => WriteOutcome::ZeroWritten,
        Some(_) if REFUSED.iter().any(|reason| err.contains(reason)) => WriteOutcome::ZeroWritten,
        _ => WriteOutcome::UnknownPartialWrite,
    }
}

/// Some builds have the name of the platform behind their own.
fn is_program(path: &Path, name: &str) -> bool {
    let file = path.file_name().and_then(|f| f.to_str());
    file.is_some_and(|f| f == name || f.starts_with(&format!("{name}-")))
}

/// Whether this can only be the machine itself.
fn is_local(address: &str) -> bool {
    let host = address
        .strip_prefix("https://")
        .or_else(|| address.strip_prefix("http://"))
        .unwrap_or(address);
    host.rsplit_once(':').is_some_and(|(host, port)| {
        ["localhost", "127.0.0.1", "[::1]"].contains(&host) && port.parse::<u16>().is_ok()
    })
}

/// The directory that holds the session file.
fn codex_home(transcript: &str) -> Option<&str> {
    let (home, _) = transcript.rsplit_once("/sessions/")?;
    home.starts_with('/').then_some(home)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Introduction {
    pane_id: String,
    instance_id: InstanceId,
    /// The one whose agent runs the command.
    conversation: String,
    address: String,
    token: String,
}

/// A command that agy runs tells how to reach it.
pub(crate) async fn introduce(
    State(mesh): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(request): Json<Introduction>,
) -> Api<Value> {
    let caller = peer.and_then(|Extension(c)| c.0.pid);
    // The command does not wait for long, and the check goes on without it.
    let known = tokio::spawn(async move { mesh.note_line(request, caller).await });
    Ok(Json(json!({ "ok": known.await?? })))
}

/// Why there is no way yet: it opens with the end of the turn, and what is in the
/// input box does not matter then.
pub(crate) const AFTER_TURN: &str = "it goes when the turn is over";

impl Mesh {
    async fn note_line(&self, request: Introduction, caller: Option<u32>) -> Result<bool> {
        let token = &request.token;
        if !is_local(&request.address)
            || !(1..=4096).contains(&token.len())
            || token.contains(char::is_control)
        {
            return Ok(false);
        }
        let id = request.instance_id;
        let is_same = |l: &Line| l.address == request.address && l.token == request.token;
        if self.courier.line(&id).as_ref().is_some_and(is_same) {
            return Ok(true);
        }
        let front = self
            .agent_above(&request.pane_id, &id, ProviderId::Agy, caller)
            .await?;
        let Some((pid, _)) = front else {
            return Ok(false);
        };
        let Some(start) = axon_mux::read_start_time(pid) else {
            return Ok(false);
        };
        // An agy that this one has started would mean itself.
        if self.shown_session(ProviderId::Agy, pid).await != Some(request.conversation) {
            return Ok(false);
        }
        let line = Line {
            pid,
            start,
            address: request.address,
            token: request.token,
        };
        self.courier.lines.lock().unwrap().insert(id, line);
        self.notify.notify_one();
        Ok(true)
    }

    async fn shown_session(&self, provider: ProviderId, pid: u32) -> Option<String> {
        #[cfg(test)]
        if let Some((_, session)) = &*self.courier.programs.lock().unwrap() {
            return Some(session.clone());
        }
        let adapter = self.providers.registry.get(provider)?;
        adapter.shown_session(pid, &self.providers.env).await
    }

    /// Whether the user has stopped the agent and has sent nothing since. If
    /// that was before this daemon ran, the session file tells.
    async fn is_stopped(&self, record: &SessionRecord, instance: &InstanceId) -> bool {
        if let Some(known) = self.courier.stopped(instance) {
            return known;
        }
        let Some(stopped) = self.ends_with_a_stop(record).await else {
            return false;
        };
        let mut all = self.courier.stopped.lock().unwrap();
        // Something may have been reported in the meantime.
        *all.entry(instance.clone()).or_insert(stopped)
    }

    /// The way to an agent that does not lead through its input box.
    /// `needs_prompts`: a hook of Claude will not do.
    pub(crate) async fn route(
        &self,
        record: &SessionRecord,
        pane_id: &str,
        instance: &InstanceId,
        idle: bool,
        needs_prompts: bool,
    ) -> Option<Route> {
        let route = self.route_or_why(record, pane_id, instance, idle, needs_prompts);
        route.await.ok()
    }

    /// The same, or why there is none, for the log.
    pub(crate) async fn route_or_why(
        &self,
        record: &SessionRecord,
        pane_id: &str,
        instance: &InstanceId,
        idle: bool,
        needs_prompts: bool,
    ) -> Result<Route, &'static str> {
        let provider = record.session.provider;
        if matches!(provider, ProviderId::Claude | ProviderId::Codex)
            && self.is_stopped(record, instance).await
        {
            return Err("its last turn was stopped with Esc");
        }
        if self.mailboxes.takes_prompts(instance).await
            || !needs_prompts && self.mailboxes.is_open(instance)
        {
            return Ok(Route::Mailbox);
        }
        // Codex would only begin with it after the turn. Until then the message
        // is better off here.
        if provider == ProviderId::Codex && !idle {
            return Err(AFTER_TURN);
        }
        if !matches!(provider, ProviderId::Agy | ProviderId::Codex) {
            return Err("its plugin is not connected");
        }
        let session = &record.native_session_id;
        if session.is_empty() {
            return Err("its conversation is not known");
        }
        // To look at the processes is more work than this.
        let (line, home) = match provider {
            ProviderId::Agy => {
                let line = self.courier.line(instance);
                (Some(line.ok_or("agy has not told its address")?), None)
            }
            _ => {
                let home = codex_home(&record.transcript_path);
                let home = home.ok_or("the home of Codex is not known")?;
                (None, Some(home.to_owned()))
            }
        };
        const NOT_IN_FRONT: &str = "the agent is not in front";
        let processes = self.mux.inspect_pane_processes(pane_id).await;
        let processes = processes.map_err(|_| NOT_IN_FRONT)?;
        let pid = foreground_agent(&processes, provider).ok_or(NOT_IN_FRONT)?;
        if let Some(start) = self.new_start(record, pid)
            && self.sets_up(start).await
        {
            return Err("it is still setting itself up");
        }
        if self.courier.has_failed(instance, pid) {
            return Err("its command has failed before");
        }
        let route = match (line, home) {
            (Some(line), _) if line.pid == pid => {
                let conversation = session.clone();
                Route::Agy(AgyRoute { conversation, line })
            }
            (None, Some(home)) => {
                let thread = session.clone();
                Route::Codex { pid, thread, home }
            }
            _ => return Err("agy has not told its address since it was started"),
        };
        // Both would also take it for a conversation that the user has left.
        match self.shown_session(provider, pid).await {
            Some(shown) if shown == *session => Ok(route),
            Some(_) => Err("it shows another conversation"),
            None => Err("it is not known which conversation it shows"),
        }
    }
}

#[test]
fn only_a_clear_answer_counts() {
    use WriteOutcome::*;
    let sent = r#"{"response":{"sendMessage":{"recipientId":"c-1","content":"hi"}}}"#;
    let failed = |error: &str| json!({"response":{},"error":error}).to_string();
    let dial = "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp [::1]:46099: connect: connection refused\"";
    let eof = "rpc error: code = Unavailable desc = error reading from server: EOF";
    for (code, out, err, outcome) in [
        (Some(0), sent.to_owned(), "", Delivered),
        (Some(0), format!("New version!\n{sent}\n"), "", Delivered),
        (Some(0), sent.replace("c-1", "c-2"), "", UnknownPartialWrite),
        (Some(0), "{}".into(), "", UnknownPartialWrite),
        (Some(0), "sent".into(), "", UnknownPartialWrite),
        (Some(1), failed(dial), "", ZeroWritten),
        (Some(1), failed(eof), "", UnknownPartialWrite),
        (
            Some(1),
            failed("rpc error: code = Unauthenticated desc = token"),
            "",
            ZeroWritten,
        ),
        (
            Some(1),
            failed("unknown command: send-message"),
            "",
            ZeroWritten,
        ),
        (Some(2), String::new(), "Usage: agy", ZeroWritten),
        (Some(1), String::new(), "panic", UnknownPartialWrite),
        (None, String::new(), "", UnknownPartialWrite),
    ] {
        assert_eq!(agy_outcome(code, &out, err, "c-1"), outcome, "{out}{err}");
    }
    for (code, err, outcome) in [
        (Some(0), "", Delivered),
        (
            Some(2),
            "error: unexpected argument\n\nUsage: codex",
            ZeroWritten,
        ),
        (
            Some(1),
            "Error: No active session found matching 'x'.",
            ZeroWritten,
        ),
        (Some(1), "Error: connection closed", UnknownPartialWrite),
        (None, "", UnknownPartialWrite),
    ] {
        assert_eq!(codex_outcome(code, err), outcome, "{err}");
    }
}

#[test]
fn the_token_stays_on_this_machine() {
    for address in ["localhost:1", "https://127.0.0.1:46099", "[::1]:80"] {
        assert!(is_local(address), "{address}");
    }
    for address in [
        "\n://localhost:1",
        "evil:443",
        "localhost.evil:443",
        "http://localhost:1@evil:2",
        "localhost",
        "",
    ] {
        assert!(!is_local(address), "{address}");
    }
}

#[test]
fn knows_the_prompts_it_has_sent() {
    let courier = Courier::default();
    let id: InstanceId = "launch".parse().unwrap();
    assert!(!courier.has_sent(&id, "[axon] dispatch=1"));
    let texts = ["[axon] dispatch=1", "DONE: ok", ""].map(String::from);
    courier
        .sent
        .lock()
        .unwrap()
        .insert(id.clone(), texts.into());
    assert!(courier.has_sent(&id, "[axon]  dispatch=1\n"));
    assert!(courier.has_sent(&id, "DONE: ok"));
    for mine in ["mine", "", "why DONE: ok?"] {
        assert!(!courier.has_sent(&id, mine), "{mine}");
    }
    for frame in [FROM_USER, FROM_PLUGIN] {
        assert!(courier.has_sent(&id, &format!("{frame}\nDONE: ok")));
        assert!(!courier.has_sent(&id, &format!("{frame}\nmine")));
    }
    // This one has not arrived, whatever came after it.
    courier.note(&id, "later");
    courier.unnote(&id, "DONE: ok");
    assert!(!courier.has_sent(&id, "DONE: ok") && courier.has_sent(&id, "later"));
    courier.forget(|other| *other == id);
    assert!(!courier.has_sent(&id, "later"));
}

#[test]
fn an_interpreter_is_not_the_agent() {
    for (path, right) in [
        ("/v/bin/codex", true),
        ("/v/codex-aarch64-apple-darwin", true),
        ("/usr/bin/node", false),
        ("/usr/bin/codexer", false),
    ] {
        assert_eq!(is_program(Path::new(path), "codex"), right, "{path}");
    }
}

#[test]
fn codex_is_asked_in_its_own_directory() {
    let file = "/2026/01/01/rollout-x.jsonl";
    for (path, home) in [
        (format!("/h/.codex/sessions{file}"), Some("/h/.codex")),
        (format!("/sessions/c/sessions{file}"), Some("/sessions/c")),
        ("sessions/x".into(), None),
        (String::new(), None),
    ] {
        assert_eq!(codex_home(&path), home, "{path}");
    }
}
