//! Messages that reach an agent past its input box, through a command of its
//! own. Codex keeps a queue for each session, and agy lets the commands of its
//! agent talk to its conversations.
//!
//! What agy wants to see for that it gives only to those commands. So `axon`
//! hands it over when agy runs it. It stays in memory, and is of no use once
//! that agy has ended.
use std::{
    collections::HashMap,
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

use crate::{Api, Mesh, workers::gate};

const LIMIT: Duration = Duration::from_secs(10);
/// After a failure the input box is used for this long.
const PAUSE: Duration = Duration::from_secs(60);
const ADDRESS: &str = "ANTIGRAVITY_LS_ADDRESS";
const TOKEN: &str = "ANTIGRAVITY_CSRF_TOKEN";

/// How to talk to one running agy. Has no `Debug`: the token must not get into
/// a log.
#[derive(Clone)]
struct Line {
    pid: u32,
    start: u64,
    address: String,
    token: String,
}

#[derive(Default)]
pub(crate) struct Courier {
    lines: Mutex<HashMap<InstanceId, Line>>,
    failed: Mutex<HashMap<InstanceId, Instant>>,
    /// Where tests keep their own programs.
    #[cfg(test)]
    pub(crate) programs: Mutex<Option<PathBuf>>,
}

pub(crate) enum Route {
    /// A process of the agent waits for a message.
    Mailbox,
    Agy(AgyRoute),
    Codex {
        thread: String,
        home: String,
    },
}

pub(crate) struct AgyRoute {
    conversation: String,
    line: Line,
}

impl Courier {
    fn line(&self, instance: &InstanceId) -> Option<Line> {
        let mut lines = self.lines.lock().unwrap();
        lines.retain(|_, line| axon_mux::read_start_time(line.pid) == Some(line.start));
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

    fn has_failed(&self, instance: &InstanceId) -> bool {
        let mut failed = self.failed.lock().unwrap();
        failed.retain(|_, at| at.elapsed() < PAUSE);
        failed.contains_key(instance)
    }

    fn program(&self, name: &str) -> PathBuf {
        #[cfg(test)]
        if let Some(dir) = &*self.programs.lock().unwrap() {
            return dir.join(name);
        }
        name.into()
    }

    pub(crate) async fn send(
        &self,
        instance: &InstanceId,
        route: &Route,
        text: &str,
    ) -> WriteOutcome {
        let outcome = match route {
            Route::Mailbox => return WriteOutcome::ZeroWritten,
            Route::Agy(AgyRoute { conversation, line }) => {
                let mut command = command(&self.program("agy"), ProviderId::Agy);
                command
                    .args(["agentapi", "send-message", "--title=Axon"])
                    .args([conversation, text])
                    .env(ADDRESS, &line.address)
                    .env(TOKEN, &line.token);
                run(command, |ok, out| agy_outcome(ok, out, conversation)).await
            }
            Route::Codex { thread, home } => {
                let mut command = command(&self.program("codex"), ProviderId::Codex);
                command
                    .args(["queue", "--thread", thread, "--message", text])
                    .env("CODEX_HOME", home);
                run(command, |ok, _| match ok {
                    true => WriteOutcome::Delivered,
                    false => WriteOutcome::ZeroWritten,
                })
                .await
            }
        };
        if outcome != WriteOutcome::Delivered {
            tracing::warn!(%instance, ?outcome, "cannot pass a message around the input box");
            self.lines.lock().unwrap().remove(instance);
            let mut failed = self.failed.lock().unwrap();
            failed.insert(instance.clone(), Instant::now());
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

/// `judge` gets whether the command has succeeded, and what it has printed.
async fn run(mut command: Command, judge: impl Fn(bool, &str) -> WriteOutcome) -> WriteOutcome {
    match tokio::time::timeout(LIMIT, command.output()).await {
        Ok(Ok(out)) => judge(out.status.success(), &String::from_utf8_lossy(&out.stdout)),
        // It is not installed where the daemon looks for it.
        Ok(Err(_)) => WriteOutcome::ZeroWritten,
        // It may have sent the message before it got stuck.
        Err(_) => WriteOutcome::UnknownPartialWrite,
    }
}

fn agy_outcome(ok: bool, out: &str, conversation: &str) -> WriteOutcome {
    // The certain ways not to get through. Any other error may come late.
    const REFUSED: [&str; 6] = [
        "Error while dialing",
        "code = Unauthenticated",
        "code = PermissionDenied",
        "code = NotFound",
        "code = InvalidArgument",
        "code = Unimplemented",
    ];
    // An agy that does not know the command prints how to use it.
    let Ok(answer) = serde_json::from_str::<Value>(out) else {
        return WriteOutcome::ZeroWritten;
    };
    if ok && answer["response"]["sendMessage"]["recipientId"] == conversation {
        return WriteOutcome::Delivered;
    }
    let error = answer["error"].as_str().unwrap_or_default();
    match REFUSED.iter().any(|reason| error.contains(reason)) {
        true => WriteOutcome::ZeroWritten,
        false => WriteOutcome::UnknownPartialWrite,
    }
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
    Ok(Json(
        json!({ "ok": mesh.note_line(request, caller).await? }),
    ))
}

impl Mesh {
    async fn note_line(&self, request: Introduction, caller: Option<u32>) -> Result<bool> {
        let fits = |s: &str, max| (1..=max).contains(&s.len()) && !s.contains(char::is_control);
        if !fits(&request.address, 256) || !fits(&request.token, 4096) {
            return Ok(false);
        }
        let front = self
            .agent_above(
                &request.pane_id,
                &request.instance_id,
                ProviderId::Agy,
                caller,
            )
            .await?;
        // Another agy in between would mean itself.
        let Some(agent) = front.filter(|(_, between)| !between.iter().any(|c| is_agy(c))) else {
            return Ok(false);
        };
        let Some(start) = axon_mux::read_start_time(agent.0) else {
            return Ok(false);
        };
        let line = Line {
            pid: agent.0,
            start,
            address: request.address,
            token: request.token,
        };
        let id = request.instance_id;
        self.courier.failed.lock().unwrap().remove(&id);
        self.courier.lines.lock().unwrap().insert(id, line);
        self.notify.notify_one();
        Ok(true)
    }

    /// The way to an agent that does not lead through its input box.
    pub(crate) async fn route(
        &self,
        record: &SessionRecord,
        pane_id: &str,
        instance: &InstanceId,
        idle: bool,
    ) -> Option<Route> {
        if self.mailboxes.is_open(instance) {
            return Some(Route::Mailbox);
        }
        let session = &record.native_session_id;
        if session.is_empty() || self.courier.has_failed(instance) {
            return None;
        }
        let (route, pid) = match record.session.provider {
            ProviderId::Agy => {
                let line = self.courier.line(instance)?;
                let pid = line.pid;
                let conversation = session.clone();
                (Route::Agy(AgyRoute { conversation, line }), Some(pid))
            }
            // It would only begin with it after the turn. Until then the
            // message is better off here.
            ProviderId::Codex if idle => {
                let home = codex_home(&record.transcript_path)?.to_owned();
                let thread = session.clone();
                (Route::Codex { thread, home }, None)
            }
            _ => return None,
        };
        // It must still be the one that the user sees.
        let processes = self.mux.inspect_pane_processes(pane_id).await.ok()?;
        let gate::Foreground::Agent(front) = gate::foreground(&processes) else {
            return None;
        };
        let same =
            front.provider_id == record.session.provider && pid.is_none_or(|pid| pid == front.pid);
        same.then_some(route)
    }
}

fn is_agy(command: &str) -> bool {
    let program = command.split_whitespace().next().unwrap_or_default();
    program.rsplit('/').next() == Some("agy")
}

#[test]
fn only_a_clear_answer_of_agy_counts() {
    use WriteOutcome::*;
    let sent = r#"{"response":{"sendMessage":{"recipientId":"c-1","content":"hi"}}}"#;
    let failed = |error: &str| json!({"response":{},"error":error}).to_string();
    let cases = [
        (true, sent.to_owned(), Delivered),
        (true, sent.replace("c-1", "c-2"), UnknownPartialWrite),
        (true, "{}".into(), UnknownPartialWrite),
        (
            false,
            failed(
                "rpc error: code = Unavailable desc = connection error: desc = \"transport: Error while dialing: dial tcp [::1]:46099: connect: connection refused\"",
            ),
            ZeroWritten,
        ),
        (
            false,
            failed("rpc error: code = Unavailable desc = error reading from server: EOF"),
            UnknownPartialWrite,
        ),
        (
            false,
            failed("rpc error: code = Unauthenticated desc = token"),
            ZeroWritten,
        ),
        (false, "Usage: agy".into(), ZeroWritten),
    ];
    for (ok, out, outcome) in cases {
        assert_eq!(agy_outcome(ok, &out, "c-1"), outcome, "{out}");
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
    assert!(is_agy("/home/u/.local/bin/agy -p hi") && is_agy("agy"));
    assert!(!is_agy("bash -c axon tree; agy") && !is_agy(""));
}
