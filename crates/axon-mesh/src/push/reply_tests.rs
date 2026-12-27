//! What the notice of a finished turn says, from the hook to the phone, with the session files as
//! the agents write them.
use super::*;
use crate::{ChannelService, NativePtyBackend, Store, WorkspaceTreeService};
use axon_dispatch::tree::PaneInstance;
use axon_proto::v1::ProviderId;
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{collections::HashMap, io::Write, path::Path};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    sync::{mpsc::UnboundedReceiver, watch},
    time::{Instant, sleep, timeout},
};

const HOOKLESS: [&str; 4] = ["claude", "codex", "agy", "pi"];

struct Agent {
    provider: &'static str,
    pane: PaneInstance,
    log: std::path::PathBuf,
    session: String,
    step: std::cell::Cell<i64>,
    /// When the next records were made, if not now.
    made: std::cell::Cell<Option<chrono::DateTime<Utc>>>,
    cli: reqwest::Client,
}

impl Agent {
    async fn hook(&self, mut payload: Value) -> Result<()> {
        let extra = if self.provider == "agy" {
            json!({"conversationId": self.session, "transcriptPath": self.log})
        } else {
            json!({"session_id": self.session, "transcript_path": self.log})
        };
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        self.cli
            .post("http://localhost/internal/hook")
            .json(
                &json!({"provider": self.provider, "paneId": self.pane.pane_key.pane_id(),
                "instanceId": self.pane.instance_id, "payload": payload}),
            )
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    async fn prompted(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "PreInvocation"}),
            "pi" => json!({"hook_event_name": "user_prompt"}),
            _ => json!({"hook_event_name": "UserPromptSubmit", "prompt": "Fix it"}),
        })
        .await
    }

    async fn used_a_tool(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "PostToolUse", "toolCall": {"name": "run_command"}}),
            "pi" => json!({"hook_event_name": "tool_execution_end", "tool_name": "bash"}),
            _ => json!({"hook_event_name": "PostToolUse", "tool_name": "Bash"}),
        })
        .await
    }

    /// Without the reply, as if the hook did not have it.
    async fn stopped(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                "fullyIdle": true}),
            "pi" => json!({"hook_event_name": "agent_settled", "aborted": false}),
            _ => json!({"hook_event_name": "Stop", "last_assistant_message": null}),
        })
        .await
    }

    async fn interrupted(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "Stop", "terminationReason": "USER_CANCELED"}),
            "pi" => json!({"hook_event_name": "agent_settled", "aborted": true}),
            _ => json!({"hook_event_name": "Interrupt", "reason": "stop"}),
        })
        .await
    }

    fn write(&self, record: Value) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)
            .unwrap();
        file.write_all(format!("{record}\n").as_bytes()).unwrap();
    }

    fn row(&self, source: &str, kind: &str, fields: Value) {
        let step = self.step.replace(self.step.get() + 1);
        let now = self.made.get().unwrap_or_else(Utc::now);
        let now = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut row = json!({"step_index": step, "source": source, "type": kind,
            "status": "DONE", "created_at": now});
        row.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        self.write(row);
    }

    fn record(&self, kind: &str, key: &str, value: Value) {
        let now = self.made.get().unwrap_or_else(Utc::now);
        let now = now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        self.write(json!({"type": kind, "timestamp": now, key: value}));
    }

    fn user(&self, text: &str) {
        match self.provider {
            "claude" => self.record("user", "message", json!({"role": "user", "content": text})),
            "codex" => self.record(
                "event_msg",
                "payload",
                json!({"type": "user_message", "message": text}),
            ),
            "agy" => self.row(
                "USER_EXPLICIT",
                "USER_INPUT",
                json!({"content": format!("<USER_REQUEST>\n{text}\n</USER_REQUEST>")}),
            ),
            _ => self.record(
                "message",
                "message",
                json!({"role": "user", "content": [{"type": "text", "text": text}]}),
            ),
        }
    }

    /// With what it says before, if anything.
    fn tool(&self, text: &str) {
        match self.provider {
            "claude" => {
                if !text.is_empty() {
                    self.record(
                        "assistant",
                        "message",
                        json!({"id": "m1", "role": "assistant",
                        "stop_reason": "tool_use", "content": [{"type": "text", "text": text}]}),
                    );
                }
                self.record("assistant", "message", json!({"id": "m1", "role": "assistant",
                    "stop_reason": "tool_use", "content": [
                        {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls"}}]}));
                self.record(
                    "user",
                    "message",
                    json!({"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "Cargo.toml"}]}),
                );
            }
            "codex" => {
                if !text.is_empty() {
                    self.record(
                        "response_item",
                        "payload",
                        json!({"type": "message",
                        "role": "assistant", "phase": "commentary",
                        "content": [{"type": "output_text", "text": text}]}),
                    );
                }
                self.record(
                    "response_item",
                    "payload",
                    json!({"type": "function_call",
                    "name": "exec_command", "arguments": "{\"cmd\":\"ls\"}", "call_id": "c1"}),
                );
                self.record(
                    "response_item",
                    "payload",
                    json!({"type": "function_call_output",
                    "call_id": "c1", "output": "Cargo.toml"}),
                );
            }
            "agy" => {
                self.row(
                    "MODEL",
                    "PLANNER_RESPONSE",
                    json!({"content": text, "tool_calls": [
                    {"name": "run_command", "args": {"CommandLine": "ls"}}]}),
                );
                self.row("MODEL", "GENERIC", json!({"content":
                    "Created At: 2026-12-27T09:46:28-08:00\nCommand exited with code 0\nCargo.toml"}));
            }
            _ => {
                self.record(
                    "message",
                    "message",
                    json!({"role": "assistant", "stopReason": "toolUse",
                    "content": [{"type": "text", "text": text}, {"type": "toolCall", "id": "c1",
                        "name": "bash", "arguments": {"command": "ls"}}]}),
                );
                self.record(
                    "message",
                    "message",
                    json!({"role": "toolResult", "toolCallId": "c1",
                    "toolName": "bash", "isError": false,
                    "content": [{"type": "text", "text": "Cargo.toml"}]}),
                );
            }
        }
    }

    fn reply(&self, text: &str) {
        match self.provider {
            "claude" => self.record(
                "assistant",
                "message",
                json!({"id": "m2", "role": "assistant",
                "stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}),
            ),
            "codex" => self.record(
                "response_item",
                "payload",
                json!({"type": "message",
                "status": "completed", "role": "assistant", "phase": "final_answer",
                "content": [{"type": "output_text", "text": text}]}),
            ),
            "agy" => self.row(
                "MODEL",
                "PLANNER_RESPONSE",
                json!({"content": text, "thinking": "Request matches criteria"}),
            ),
            _ => self.record(
                "message",
                "message",
                json!({"role": "assistant", "stopReason": "stop",
                "content": [{"type": "text", "text": text}]}),
            ),
        }
    }
}

struct Phone(UnboundedReceiver<Value>);

impl Phone {
    async fn next(&mut self) -> Value {
        timeout(Duration::from_secs(9), self.0.recv())
            .await
            .expect("no notice")
            .unwrap()
    }

    async fn body(&mut self) -> String {
        self.next().await["body"].as_str().unwrap().to_owned()
    }
}

/// Runs a daemon with two agents of this kind and a phone.
async fn with<F>(
    root: &Path,
    provider: &'static str,
    test: impl FnOnce(Mesh, Agent, Agent, Phone) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let config = NodeConfig {
        node_id: "node".into(),
        db_path: root.join("axon.db").to_string_lossy().into(),
        push_relay_url: format!("http://{}", endpoint.local_addr()?),
        ..Default::default()
    };
    let store = Store::open(&config.db_path, "node")?;
    let tree = WorkspaceTreeService::new(store.clone());
    if tree.snapshot()?.pane_instances.is_empty() {
        tree.create_initial_window("s", Some("test"), "w1", "test", "p1", (80, 24))?;
        tree.create_window("s", "w2", "other", "p2")?;
    }
    let mut panes = tree.snapshot()?.pane_instances;
    panes.sort_by_key(|p| p.pane_key.to_string());
    let mut phone = DeviceRecord {
        device_id: "phone".into(),
        apns_token: "token".into(),
        updated_at: Utc::now(),
        ..Default::default()
    };
    phone.field_versions.apns_token = 1;
    DeviceService::new(store.clone()).merge(&phone)?;
    let (stop, wait) = watch::channel(false);
    let channels = ChannelService::new(store.clone(), &[])?;
    let shims = root.join("shims");
    let mux = NativePtyBackend::new("node", shims, root.join("socket"), "unused")?;
    let (mesh, worker) = Mesh::new(config, HashMap::new(), store, channels, mux, wait, None)?;
    let socket = root.join("hooks");
    let _ = std::fs::remove_file(&socket);
    let uds = tokio::net::UnixListener::bind(&socket)?;
    let cli = reqwest::Client::builder().unix_socket(socket).build()?;
    let mut agents = panes.into_iter().map(|pane| {
        let id = format!("{provider}-{}", pane.pane_key.pane_id());
        Agent {
            provider,
            pane,
            log: root.join(format!("{id}.jsonl")),
            session: id,
            step: Default::default(),
            made: Default::default(),
            cli: cli.clone(),
        }
    });
    let (one, two) = (agents.next().unwrap(), agents.next().unwrap());
    let (tx, sent) = mpsc::unbounded_channel();
    let relay = Router::new().route(
        "/v1/notify",
        post(move |Json(body): Json<Value>| async move {
            let _ = tx.send(body["notification"].clone());
            Json(json!({}))
        }),
    );
    let result = tokio::select! {
        result = timeout(Duration::from_secs(25), test(mesh.clone(), one, two, Phone(sent))) => result?,
        _ = axum::serve(uds, mesh.routes(true)) => anyhow::bail!("UDS stopped"),
        _ = axum::serve(endpoint, relay) => anyhow::bail!("relay stopped"),
        _ = mesh.collect_providers() => anyhow::bail!("watcher stopped"),
        _ = mesh.pushes(worker) => anyhow::bail!("push worker stopped"),
    };
    stop.send_replace(true);
    result
}

fn preview(mesh: &Mesh, agent: &Agent) -> Result<String> {
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_instance(agent.pane.instance_id.as_str())?;
    Ok(record.unwrap().session.preview)
}

/// Waits until the session shows this.
async fn shows(mesh: &Mesh, agent: &Agent, text: &str) -> Result<()> {
    let end = Instant::now() + Duration::from_secs(6);
    while preview(mesh, agent)? != text {
        let now = preview(mesh, agent)?;
        anyhow::ensure!(Instant::now() < end, "{} shows {now:?}", agent.provider);
        sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

async fn comes_late(provider: &'static str) -> Result<()> {
    let after = |millis: u64| async move {
        let tmp = TempDir::new()?;
        with(
            tmp.path(),
            provider,
            |mesh, agent, _, mut phone| async move {
                agent.prompted().await?;
                agent.user("Fix it");
                agent.tool("I will look first.");
                agent.used_a_tool().await?;
                agent.stopped().await?;
                sleep(Duration::from_millis(millis)).await;
                agent.reply("All of it is done.");
                assert_eq!(
                    phone.body().await,
                    "All of it is done.",
                    "{provider} {millis}"
                );
                shows(&mesh, &agent, "All of it is done.").await
            },
        )
        .await
    };
    tokio::try_join!(after(0), after(500), after(2000), after(4000))?;
    Ok(())
}

#[tokio::test]
async fn a_late_reply_of_claude() -> Result<()> {
    comes_late("claude").await
}

#[tokio::test]
async fn a_late_reply_of_codex() -> Result<()> {
    comes_late("codex").await
}

#[tokio::test]
async fn a_late_reply_of_agy() -> Result<()> {
    comes_late("agy").await
}

#[tokio::test]
async fn a_late_reply_of_pi() -> Result<()> {
    comes_late("pi").await
}

#[tokio::test]
async fn the_hook_brings_the_reply() -> Result<()> {
    for provider in ["claude", "codex"] {
        let tmp = TempDir::new()?;
        with(
            tmp.path(),
            provider,
            |mesh, agent, _, mut phone| async move {
                agent.prompted().await?;
                agent.user("Fix it");
                agent.used_a_tool().await?;
                agent.made.set(Some(Utc::now()));
                let began = Instant::now();
                let text =
                    "## Result\n\n**Done:** see [the log](https://example.com/a_b) and `a*b*c`.";
                agent
                    .hook(json!({"hook_event_name": "Stop", "last_assistant_message": text}))
                    .await?;
                assert_eq!(phone.body().await, "Result Done: see the log and a*b*c.");
                assert!(began.elapsed() < Duration::from_secs(1), "{provider}");
                // The clients show the marks as styles.
                assert!(preview(&mesh, &agent)?.contains("**Done:**"));
                // What it did before can still come from the file.
                agent.tool("I will look first.");
                sleep(Duration::from_millis(400)).await;
                assert!(preview(&mesh, &agent)?.contains("**Done:**"));
                Ok(())
            },
        )
        .await?;
    }
    Ok(())
}

async fn without_a_reply(provider: &'static str) -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        provider,
        |mesh, agent, other, mut phone| async move {
            // The last turn of the first one did end with a reply.
            agent.prompted().await?;
            agent.user("Fix it");
            agent.reply("The old reply.");
            agent.stopped().await?;
            assert_eq!(phone.body().await, "The old reply.");
            sleep(Duration::from_millis(1100)).await;

            for agent in [&agent, &other] {
                agent.prompted().await?;
                agent.user("Go on");
            }
            agent.tool("");
            agent.used_a_tool().await?;
            agent.stopped().await?;
            other.tool("I will look first.");
            other.used_a_tool().await?;
            other.stopped().await?;
            let mut bodies = [phone.body().await, phone.body().await];
            bodies.sort();
            assert_eq!(bodies, ["I will look first.", "已完成"], "{provider}");
            shows(&mesh, &agent, "已完成").await?;
            shows(&mesh, &other, "I will look first.").await?;

            // Nothing more comes after this.
            let began = Instant::now();
            agent.prompted().await?;
            agent.user("Go on");
            agent.tool("");
            agent.used_a_tool().await?;
            agent.interrupted().await?;
            assert_eq!(phone.body().await, "已中断", "{provider}");
            assert!(began.elapsed() < Duration::from_secs(2), "{provider}");
            shows(&mesh, &agent, "已中断").await
        },
    )
    .await
}

#[tokio::test]
async fn a_turn_without_a_reply_does_not_show_a_tool() -> Result<()> {
    let [a, b, c, d] = HOOKLESS.map(without_a_reply);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

async fn all_of_the_next_turn_is_late(provider: &'static str) -> Result<()> {
    let tmp = TempDir::new()?;
    with(tmp.path(), provider, |_, agent, _, mut phone| async move {
        agent.prompted().await?;
        agent.user("One");
        agent.reply("Reply one");
        agent.stopped().await?;
        assert_eq!(phone.body().await, "Reply one");
        sleep(Duration::from_millis(3100)).await;
        agent.prompted().await?;
        agent.made.set(Some(Utc::now()));
        agent.stopped().await?;
        sleep(Duration::from_millis(700)).await;
        agent.user("Two");
        agent.reply("Reply two");
        assert_eq!(phone.body().await, "Reply two", "{provider}");
        // Nor is it told twice.
        sleep(Duration::from_millis(500)).await;
        assert!(phone.0.try_recv().is_err(), "{provider}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn never_the_reply_of_the_turn_before() -> Result<()> {
    let [a, b, c, d] = HOOKLESS.map(all_of_the_next_turn_is_late);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

async fn next_turn_follows_at_once(provider: &'static str) -> Result<()> {
    let tmp = TempDir::new()?;
    with(tmp.path(), provider, |_, agent, _, mut phone| async move {
        agent.prompted().await?;
        agent.user("One");
        agent.tool("");
        let made = Utc::now();
        sleep(Duration::from_millis(3200)).await;
        agent.stopped().await?;
        agent.prompted().await?;
        agent.made.set(Some(made));
        agent.reply("Reply one");
        agent.made.set(None);
        sleep(Duration::from_millis(1100)).await;
        agent.user("Two");
        agent.tool("");
        assert_eq!(phone.body().await, "Reply one", "{provider}");
        // It has not ended the next turn.
        sleep(Duration::from_millis(500)).await;
        assert!(phone.0.try_recv().is_err(), "{provider}");
        agent.reply("Reply two");
        agent.stopped().await?;
        assert_eq!(phone.body().await, "Reply two", "{provider}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_next_turn_keeps_its_own_reply() -> Result<()> {
    let [a, b, c, d] = HOOKLESS.map(next_turn_follows_at_once);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

#[tokio::test]
async fn a_new_conversation_forgets_the_reply() -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        "claude",
        |mesh, mut agent, _, mut phone| async move {
            agent.prompted().await?;
            agent.user("One");
            agent.reply("Reply one");
            agent.stopped().await?;
            assert_eq!(phone.body().await, "Reply one");
            agent.session = "after-clear".into();
            agent.log.set_file_name("after-clear.jsonl");
            agent
                .hook(json!({"hook_event_name": "SessionStart", "source": "clear"}))
                .await?;
            assert_eq!(preview(&mesh, &agent)?, "");
            agent.prompted().await?;
            agent.used_a_tool().await?;
            agent.made.set(Some(Utc::now()));
            agent.stopped().await?;
            sleep(Duration::from_millis(500)).await;
            agent.user("Two");
            agent.reply("Reply two");
            assert_eq!(phone.body().await, "Reply two");
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn a_restart_of_the_daemon_loses_no_reply() -> Result<()> {
    let restarted = |provider: &'static str| async move {
        let tmp = TempDir::new()?;
        with(tmp.path(), provider, |mesh, agent, _, _| async move {
            agent.prompted().await?;
            agent.user("One");
            agent.tool("");
            agent.reply("Reply one");
            shows(&mesh, &agent, "Reply one").await?;
            agent.used_a_tool().await
        })
        .await?;
        with(
            tmp.path(),
            provider,
            |mesh, agent, _, mut phone| async move {
                agent.stopped().await?;
                assert_eq!(phone.body().await, "Reply one", "{provider}");
                shows(&mesh, &agent, "Reply one").await
            },
        )
        .await
    };
    let [a, b, c, d] = HOOKLESS.map(restarted);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

#[tokio::test]
async fn nobody_waits_for_the_reply_of_another() -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        "claude",
        |_, agent, other, mut phone| async move {
            let ask = |id: &str| {
                json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash",
            "tool_input": {"command": "rm **/*.log"}, "permission_id": id})
            };
            agent.prompted().await?;
            agent.user("One");
            agent.tool("");
            agent.stopped().await?;
            let began = Instant::now();
            other.hook(ask("other")).await?;
            let first = phone.next().await;
            assert_eq!(first["permId"], "other");
            assert_eq!(first["body"], "Bash: rm **/*.log");
            assert!(began.elapsed() < Duration::from_secs(1));

            // Its own notices stay in order, without the wait.
            agent.prompted().await?;
            agent.hook(ask("own")).await?;
            assert_eq!(phone.body().await, "已完成");
            assert_eq!(phone.next().await["permId"], "own");
            assert!(began.elapsed() < Duration::from_secs(2));
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn an_error_tells_the_reason() -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        "claude",
        |mesh, agent, _, mut phone| async move {
            agent.prompted().await?;
            agent.user("One");
            agent.used_a_tool().await?;
            agent.made.set(Some(Utc::now()));
            agent
                .hook(
                    json!({"hook_event_name": "StopFailure", "error": "rate_limit",
                "error_details": "Try again at 9pm"}),
                )
                .await?;
            let notice = phone.next().await;
            assert_eq!(notice["category"], "SILIGO_ERROR");
            assert_eq!(notice["body"], "API 失败（rate_limit）：Try again at 9pm");
            // The tool from before the error is read late.
            agent.tool("");
            sleep(Duration::from_millis(400)).await;
            assert!(preview(&mesh, &agent)?.starts_with("API 失败"));
            Ok(())
        },
    )
    .await
}

/// It has neither hooks nor a session file that Axon reads, so no turn of it ever ends here.
#[test]
fn opencode_reports_no_turns() {
    let opencode = axon_providers::default_registry()
        .get(ProviderId::OpenCode)
        .unwrap();
    for event in ["Stop", "session.idle"] {
        let hook = json!({"hook_event_name": event, "last_assistant_message": "Done."});
        assert!(opencode.normalize_hook(&hook).is_none());
    }
}
