//! What the notice of a finished turn says, from the hook to the phone, with the session files as
//! the agents write them.
use super::*;
use crate::{ChannelService, NativePtyBackend, Store, WorkspaceTreeService};
use axon_dispatch::{
    dispatch::{DispatchService, Prompt, PromptContext, WriteOutcome},
    tree::PaneInstance,
};
use axon_proto::{
    v1::{PromptDeliveryMode, ProviderId, TimelineItem, TimelineItemType},
    v2::{GateObservation, GateState, SHIM_PROTOCOL_VERSION, ShimHandshake},
};
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::{
    cell::Cell, collections::HashMap, io::Write, path::Path, rc::Rc, sync::atomic::AtomicU32,
};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    sync::{mpsc::UnboundedReceiver, watch},
    time::{Instant, sleep, timeout},
};

const AGENTS: [&str; 4] = ["claude", "codex", "agy", "pi"];

struct Agent {
    provider: &'static str,
    pane: PaneInstance,
    log: std::path::PathBuf,
    session: String,
    /// How many steps the conversation has. They are made in order, and written at any time.
    step: Cell<i64>,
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

    /// Before each call of the model with agy, otherwise only at the start of a turn.
    async fn prompted(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "PreInvocation", "initialNumSteps": self.step.get()}),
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

    /// agy does not tell the reply here.
    async fn stopped(&self, reply: Option<&str>) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                "fullyIdle": true}),
            "pi" => json!({"hook_event_name": "agent_settled", "aborted": false,
                "last_assistant_message": reply.unwrap_or_default()}),
            _ => json!({"hook_event_name": "Stop", "last_assistant_message": reply}),
        })
        .await
    }

    async fn interrupted(&self) -> Result<()> {
        self.hook(match self.provider {
            "agy" => json!({"hookEventName": "Stop", "terminationReason": "USER_CANCELED"}),
            "pi" => json!({"hook_event_name": "agent_settled", "aborted": true,
                "last_assistant_message": "I will look first."}),
            _ => json!({"hook_event_name": "Interrupt", "reason": "stop"}),
        })
        .await
    }

    fn write(&self, records: Vec<Value>) {
        append(&self.log, &records);
    }

    /// Without waiting for it.
    fn write_after(&self, millis: u64, records: Vec<Value>) {
        let log = self.log.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(millis)).await;
            append(&log, &records);
        });
    }

    fn row(&self, source: &str, kind: &str, fields: Value) -> Value {
        let step = self.step.replace(self.step.get() + 1);
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut row = json!({"step_index": step, "source": source, "type": kind,
            "status": "DONE", "created_at": now});
        row.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        row
    }

    fn record(&self, kind: &str, key: &str, value: Value) -> Value {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        json!({"type": kind, "timestamp": now, key: value})
    }

    /// As from the phone. The status changes here, before any hook.
    fn gets(&self, mesh: &Mesh, text: &str) -> Result<()> {
        let key = &self.pane.pane_key;
        let sessions = SessionService::new(mesh.store.clone());
        let session = sessions.by_instance(self.pane.instance_id.as_str())?;
        let gate = GateObservation {
            instance_id: self.pane.instance_id.clone(),
            run_id: None,
            state: GateState::Idle,
            source: "hook".into(),
            observed_at: Utc::now(),
        };
        let context = session.map(|r| PromptContext {
            session_id: r.session.id,
            run_id: r.run_id,
            item: TimelineItem {
                id: uuid::Uuid::new_v4().to_string(),
                item_type: TimelineItemType::User,
                text: text.into(),
                ts: Utc::now(),
                ..Default::default()
            },
        });
        let prompt = Prompt {
            text: text.into(),
            delivery_mode: PromptDeliveryMode::Auto,
        };
        let queue = DispatchService::new(mesh.store.clone());
        queue.submit_session_prompt(key, &prompt, &gate, context.as_ref())?;
        let claim = queue.claim(key, &gate)?.unwrap();
        queue.finish(&claim, WriteOutcome::Delivered, Utc::now().timestamp())?;
        Ok(())
    }

    fn user(&self, text: &str) -> Vec<Value> {
        vec![match self.provider {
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
        }]
    }

    /// With what it says before, if anything.
    fn tool(&self, text: &str) -> Vec<Value> {
        let mut made = vec![];
        match self.provider {
            "claude" => {
                if !text.is_empty() {
                    made.push(self.record(
                        "assistant",
                        "message",
                        json!({"id": "m1", "role": "assistant",
                        "stop_reason": "tool_use", "content": [{"type": "text", "text": text}]}),
                    ));
                }
                made.push(self.record("assistant", "message", json!({"id": "m1", "role": "assistant",
                    "stop_reason": "tool_use", "content": [
                        {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls"}}]})));
                made.push(self.record(
                    "user",
                    "message",
                    json!({"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "Cargo.toml"}]}),
                ));
            }
            "codex" => {
                if !text.is_empty() {
                    made.push(self.record(
                        "response_item",
                        "payload",
                        json!({"type": "message",
                        "role": "assistant", "phase": "commentary",
                        "content": [{"type": "output_text", "text": text}]}),
                    ));
                }
                made.push(self.record(
                    "response_item",
                    "payload",
                    json!({"type": "function_call",
                    "name": "exec_command", "arguments": "{\"cmd\":\"ls\"}", "call_id": "c1"}),
                ));
                made.push(self.record(
                    "response_item",
                    "payload",
                    json!({"type": "function_call_output",
                    "call_id": "c1", "output": "Cargo.toml"}),
                ));
            }
            "agy" => {
                made.push(self.row(
                    "MODEL",
                    "PLANNER_RESPONSE",
                    json!({"content": text, "tool_calls": [
                    {"name": "run_command", "args": {"CommandLine": "ls"}}]}),
                ));
                made.push(self.row("MODEL", "GENERIC", json!({"content":
                    "Created At: 2026-12-27T09:46:28-08:00\nCommand exited with code 0\nCargo.toml"})));
            }
            _ => {
                made.push(self.record(
                    "message",
                    "message",
                    json!({"role": "assistant", "stopReason": "toolUse",
                    "content": [{"type": "text", "text": text}, {"type": "toolCall", "id": "c1",
                        "name": "bash", "arguments": {"command": "ls"}}]}),
                ));
                made.push(self.record(
                    "message",
                    "message",
                    json!({"role": "toolResult", "toolCallId": "c1",
                    "toolName": "bash", "isError": false,
                    "content": [{"type": "text", "text": "Cargo.toml"}]}),
                ));
            }
        }
        made
    }

    fn reply(&self, text: &str) -> Vec<Value> {
        vec![match self.provider {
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
        }]
    }
}

fn append(log: &Path, records: &[Value]) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .unwrap();
    let lines: String = records.iter().map(|r| format!("{r}\n")).collect();
    file.write_all(lines.as_bytes()).unwrap();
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

    /// Nothing more comes.
    async fn is_quiet(&mut self, millis: u64) -> Result<()> {
        if let Ok(more) = timeout(Duration::from_millis(millis), self.0.recv()).await {
            anyhow::bail!("told once more: {more:?}");
        }
        Ok(())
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
    let address = endpoint.local_addr()?;
    with_relay(root, provider, address, async { Ok(endpoint) }, test).await
}

/// With a relay at this address that listens from some time on.
async fn with_relay<F>(
    root: &Path,
    provider: &'static str,
    address: std::net::SocketAddr,
    endpoint: impl Future<Output = Result<TcpListener>>,
    test: impl FnOnce(Mesh, Agent, Agent, Phone) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    let config = NodeConfig {
        node_id: "node".into(),
        db_path: root.join("axon.db").to_string_lossy().into(),
        push_relay_url: format!("http://{address}"),
        ..Default::default()
    };
    let store = Store::open(&config.db_path, "node")?;
    let tree = WorkspaceTreeService::new(store.clone());
    if tree.snapshot()?.pane_instances.is_empty() {
        tree.create_initial_window("s", Some("test"), "w1", "test", "p1", (80, 24))?;
        tree.create_window("s", "w2", "other", "p2")?;
        for pane in tree.snapshot()?.pane_instances {
            // A prompt is only written to a pane that lives.
            tree.mark_live(&ShimHandshake {
                min_protocol_version: SHIM_PROTOCOL_VERSION,
                max_protocol_version: SHIM_PROTOCOL_VERSION,
                boot_id: "boot".into(),
                pane_id: pane.pane_key.pane_id().into(),
                instance_id: pane.instance_id,
                child_pid: 123,
                child_start_time: 999,
                control_gen: 1,
                output_offset: 0,
            })?;
        }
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
        _ = async { axum::serve(endpoint.await?, relay).await?; Ok::<_, anyhow::Error>(()) } => {
            anyhow::bail!("relay stopped")
        }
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

/// As when the user looks at the pane.
fn read(mesh: &Mesh, agent: &Agent) -> Result<()> {
    let service = ReadStateService::new(mesh.store.clone());
    let rev = service.get(&agent.pane.pane_key)?.done_rev;
    service.mark_read(&agent.pane.pane_key, rev)?;
    Ok(())
}

/// Three messages from the phone, 0.1 s between them. All that the agent writes comes `late` after
/// it was made. The second turn only uses a tool.
async fn three_turns(provider: &'static str, late: u64, is_read: bool) -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        provider,
        |mesh, agent, _, mut phone| async move {
            // Known to the daemon, as when it was started.
            agent.write(vec![]);
            agent
                .hook(json!({"hook_event_name": "session_start"}))
                .await?;
            agent
                .hook(json!({"hook_event_name": "SessionStart", "hookEventName": "SessionStart"}))
                .await?;
            sleep(Duration::from_millis(300)).await;
            for (prompt, reply) in [
                ("One", Some("Reply one")),
                ("Two", None),
                ("Three", Some("Reply three")),
            ] {
                agent.gets(&mesh, prompt)?;
                let mut records = agent.user(prompt);
                agent.prompted().await?;
                records.extend(agent.tool("I will look first."));
                agent.used_a_tool().await?;
                if let Some(text) = reply {
                    if provider == "agy" {
                        agent.prompted().await?;
                    }
                    records.extend(agent.reply(text));
                } else if provider == "agy" {
                    // It says nothing after the tool.
                    agent.prompted().await?;
                    records.extend(agent.tool(""));
                }
                if late == 0 {
                    agent.write(records);
                    agent.stopped(reply).await?;
                } else {
                    agent.stopped(reply).await?;
                    agent.write_after(late, records);
                }
                if is_read {
                    read(&mesh, &agent)?;
                }
                sleep(Duration::from_millis(100)).await;
            }
            for expected in ["Reply one", "Done", "Reply three"] {
                assert_eq!(phone.body().await, expected, "{provider} {late} {is_read}");
            }
            if is_read {
                read(&mesh, &agent)?;
            }
            phone.is_quiet(late + 700).await?;
            shows(&mesh, &agent, "Reply three").await
        },
    )
    .await
    .map_err(|e| e.context(format!("{provider}, {late} ms late, read: {is_read}")))
}

async fn from_the_phone(provider: &'static str) -> Result<()> {
    for is_read in [false, true] {
        let turns = |late| three_turns(provider, late, is_read);
        tokio::try_join!(turns(0), turns(500), turns(2000), turns(4000))?;
    }
    Ok(())
}

#[tokio::test]
async fn three_turns_of_claude_from_the_phone() -> Result<()> {
    from_the_phone("claude").await
}

#[tokio::test]
async fn three_turns_of_codex_from_the_phone() -> Result<()> {
    from_the_phone("codex").await
}

#[tokio::test]
async fn three_turns_of_agy_from_the_phone() -> Result<()> {
    from_the_phone("agy").await
}

#[tokio::test]
async fn three_turns_of_pi_from_the_phone() -> Result<()> {
    from_the_phone("pi").await
}

#[tokio::test]
async fn the_hook_brings_the_reply() -> Result<()> {
    for provider in ["claude", "codex", "pi"] {
        let tmp = TempDir::new()?;
        with(
            tmp.path(),
            provider,
            |mesh, agent, _, mut phone| async move {
                agent.prompted().await?;
                agent.write(agent.user("Fix it"));
                shows(&mesh, &agent, "Fix it").await?;
                agent.used_a_tool().await?;
                let began = Instant::now();
                let text =
                    "## Result\n\n**Done:** see [the log](https://example.com/a_b) and `a*b*c`.";
                agent.stopped(Some(text)).await?;
                assert_eq!(phone.body().await, "Result Done: see the log and a*b*c.");
                assert!(began.elapsed() < Duration::from_secs(1), "{provider}");
                // The clients show the marks as styles.
                assert!(preview(&mesh, &agent)?.contains("**Done:**"));
                // What it did before can still come from the file.
                agent.write(agent.tool("I will look first."));
                sleep(Duration::from_millis(400)).await;
                assert!(preview(&mesh, &agent)?.contains("**Done:**"), "{provider}");
                phone.is_quiet(300).await
            },
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_reply_that_does_not_come_is_not_told_later() -> Result<()> {
    let tmp = TempDir::new()?;
    with(tmp.path(), "agy", |mesh, agent, _, mut phone| async move {
        let mut records = agent.user("One");
        agent.prompted().await?;
        agent.write(std::mem::take(&mut records));
        let reply = agent.reply("Reply one");
        let began = Instant::now();
        agent.stopped(None).await?;
        assert_eq!(phone.body().await, "Done");
        let waited = began.elapsed().as_millis();
        assert!((4900..6500).contains(&waited), "{waited}");
        read(&mesh, &agent)?;
        agent.write(reply);
        shows(&mesh, &agent, "Reply one").await?;
        phone.is_quiet(700).await
    })
    .await
}

/// Agy was woken again, and that turn has ended before the reply of the last one is read.
#[tokio::test]
async fn a_reply_that_is_read_after_the_next_turn_is_no_end() -> Result<()> {
    let late = |has_prompt: bool, is_seen: bool| async move {
        let tmp = TempDir::new()?;
        with(tmp.path(), "agy", |mesh, agent, _, mut phone| async move {
            let what = format!("{has_prompt} {is_seen}");
            let state = || -> Result<_> {
                let key = &agent.pane.pane_key;
                let sessions = SessionService::new(mesh.store.clone());
                let session = sessions.by_instance(agent.pane.instance_id.as_str())?;
                let read = axon_dispatch::ReadStateService::new(mesh.store.clone());
                Ok((session.unwrap().session.status, read.get(key)?.done_rev))
            };
            agent.write(agent.user("One"));
            agent.prompted().await?;
            let mut late = agent.reply("One more");
            if has_prompt {
                late.extend(agent.user("And this?"));
            }
            agent.prompted().await?;
            let last = agent.reply("All done");
            agent.stopped(None).await?;
            if is_seen {
                read(&mesh, &agent)?;
            }
            agent.write(late);
            sleep(Duration::from_millis(600)).await;
            assert_eq!(state()?, (SessionStatus::Idle, 1), "{what}");
            agent.write(last);
            assert_eq!(phone.body().await, "All done", "{what}");
            shows(&mesh, &agent, "All done").await?;
            if !is_seen {
                assert_eq!(state()?, (SessionStatus::Idle, 1), "{what}");
            }
            // Longer than a notice waits for its hook.
            phone.is_quiet(5500).await
        })
        .await
    };
    tokio::try_join!(
        late(false, false),
        late(false, true),
        late(true, false),
        late(true, true)
    )?;
    Ok(())
}

async fn is_interrupted(provider: &'static str) -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        provider,
        |mesh, agent, _, mut phone| async move {
            agent.write(agent.user("One"));
            agent.prompted().await?;
            agent.write(agent.reply("Reply one"));
            agent.stopped(Some("Reply one")).await?;
            assert_eq!(phone.body().await, "Reply one");
            agent.gets(&mesh, "Two")?;
            agent.write(agent.user("Two"));
            agent.prompted().await?;
            agent.write(agent.tool("I will look first."));
            agent.used_a_tool().await?;
            let began = Instant::now();
            agent.interrupted().await?;
            assert_eq!(phone.body().await, "Interrupted", "{provider}");
            assert!(began.elapsed() < Duration::from_secs(1), "{provider}");
            shows(&mesh, &agent, "Interrupted").await?;
            phone.is_quiet(500).await
        },
    )
    .await
}

#[tokio::test]
async fn an_interrupted_turn_says_so() -> Result<()> {
    let [a, b, c, d] = AGENTS.map(is_interrupted);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

/// Without the hooks of a turn its file still ends it, once.
#[tokio::test]
async fn a_lost_hook_loses_no_notice() -> Result<()> {
    let lost = |provider: &'static str| async move {
        let tmp = TempDir::new()?;
        with(
            tmp.path(),
            provider,
            |mesh, agent, _, mut phone| async move {
                for text in ["Reply one", "Reply two"] {
                    agent.write(agent.user("Go on"));
                    agent.prompted().await?;
                    agent.used_a_tool().await?;
                    sleep(Duration::from_millis(300)).await;
                    agent.write(agent.reply(text));
                    assert_eq!(phone.body().await, text, "{provider}");
                    read(&mesh, &agent)?;
                }
                // It comes after all.
                agent.stopped(Some("Reply two")).await?;
                phone.is_quiet(500).await?;
                assert_eq!(preview(&mesh, &agent)?, "Reply two");
                Ok(())
            },
        )
        .await
    };
    let [a, b, c, d] = AGENTS.map(lost);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

/// Claude goes on by itself when a task in the background is done, without a hook for that. What it
/// says before a tool can look like its last words.
#[tokio::test]
async fn a_turn_that_nobody_asked_for_is_told() -> Result<()> {
    let woken = |is_file_first: bool, is_read: bool| async move {
        let tmp = TempDir::new()?;
        with(
            tmp.path(),
            "claude",
            |mesh, agent, _, mut phone| async move {
                agent.write(agent.user("One"));
                agent.prompted().await?;
                agent.write(agent.reply("Reply one"));
                agent.stopped(Some("Reply one")).await?;
                assert_eq!(phone.body().await, "Reply one");
                shows(&mesh, &agent, "Reply one").await?;
                if is_read {
                    read(&mesh, &agent)?;
                }
                agent.write(agent.user(
                    "<task-notification><task-id>b1</task-id><status>completed</status>\
                     <summary>Build finished</summary></task-notification>",
                ));
                let mut early = agent.reply("I will look at it.");
                early[0]["message"]["stop_reason"] = Value::Null;
                agent.write(early);
                sleep(Duration::from_millis(400)).await;
                agent.write(agent.tool(""));
                agent.used_a_tool().await?;
                if is_file_first {
                    agent.write(agent.reply("Reply two"));
                    shows(&mesh, &agent, "Reply two").await?;
                    agent.stopped(Some("Reply two")).await?;
                } else {
                    agent.stopped(Some("Reply two")).await?;
                    agent.write(agent.reply("Reply two"));
                }
                assert_eq!(phone.body().await, "Reply two");
                phone.is_quiet(5600).await?;
                assert_eq!(preview(&mesh, &agent)?, "Reply two");
                Ok(())
            },
        )
        .await
        .map_err(|e| e.context(format!("file first: {is_file_first}, read: {is_read}")))
    };
    tokio::try_join!(
        woken(true, false),
        woken(true, true),
        woken(false, false),
        woken(false, true)
    )?;
    Ok(())
}

#[tokio::test]
async fn a_new_conversation_forgets_the_reply() -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        "claude",
        |mesh, mut agent, _, mut phone| async move {
            agent.write(agent.user("One"));
            agent.prompted().await?;
            agent.stopped(Some("Reply one")).await?;
            assert_eq!(phone.body().await, "Reply one");
            agent.session = "after-clear".into();
            agent.log.set_file_name("after-clear.jsonl");
            agent
                .hook(json!({"hook_event_name": "SessionStart", "source": "clear"}))
                .await?;
            assert_eq!(preview(&mesh, &agent)?, "");
            agent.prompted().await?;
            agent.used_a_tool().await?;
            agent.stopped(None).await?;
            assert_eq!(phone.body().await, "Done");
            Ok(())
        },
    )
    .await
}

/// What the hooks of agy have told is forgotten. Then nothing is better than an old reply.
#[tokio::test]
async fn after_a_restart_of_the_daemon_no_old_reply_is_told() -> Result<()> {
    let restarted = |provider: &'static str| async move {
        let tmp = TempDir::new()?;
        with(tmp.path(), provider, |mesh, agent, _, _| async move {
            agent.write(agent.user("One"));
            agent.prompted().await?;
            agent.write(agent.reply("Reply one"));
            agent.stopped(Some("Reply one")).await?;
            shows(&mesh, &agent, "Reply one").await?;
            agent.write(agent.user("Two"));
            agent.prompted().await?;
            agent.used_a_tool().await
        })
        .await?;
        with(tmp.path(), provider, |_, agent, _, mut phone| async move {
            agent.stopped(Some("Reply two")).await?;
            let expected = if provider == "agy" {
                "Done"
            } else {
                "Reply two"
            };
            assert_eq!(phone.body().await, expected, "{provider}");
            Ok(())
        })
        .await
    };
    let [a, b, c, d] = AGENTS.map(restarted);
    tokio::try_join!(a, b, c, d)?;
    Ok(())
}

#[tokio::test]
async fn nobody_waits_for_the_reply_of_another() -> Result<()> {
    let tmp = TempDir::new()?;
    with(
        tmp.path(),
        "agy",
        |mesh, agent, other, mut phone| async move {
            let ask = |step: &str| {
                json!({"hookEventName": "PreToolUse", "toolCall": {"name": "ask_question", "args":
                {"questions": [{"question": step, "options": ["Yes", "No"]}]}}})
            };
            agent.user("One");
            agent.prompted().await?;
            agent.stopped(None).await?;
            let began = Instant::now();
            other.hook(ask("Now?")).await?;
            let first = phone.next().await;
            assert_eq!(first["category"], "SILIGO_QUESTION");
            assert!(began.elapsed() < Duration::from_secs(1));

            // Its own notices stay in order, without the wait.
            agent.gets(&mesh, "Two")?;
            agent.reply("Reply one");
            agent.user("Two");
            agent.prompted().await?;
            agent.hook(ask("Really?")).await?;
            assert_eq!(phone.body().await, "Done");
            assert_eq!(phone.next().await["category"], "SILIGO_QUESTION");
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
            agent.write(agent.user("One"));
            agent.prompted().await?;
            agent.used_a_tool().await?;
            let tool = agent.tool("");
            // Its row can be read before the hook comes.
            let mut row = agent.reply("API Error: 429").remove(0);
            row["isApiErrorMessage"] = true.into();
            agent.write(vec![row]);
            sleep(Duration::from_millis(400)).await;
            agent
                .hook(
                    json!({"hook_event_name": "StopFailure", "error": "rate_limit",
                "error_details": "Try again at 9pm"}),
                )
                .await?;
            let notice = phone.next().await;
            assert_eq!(notice["category"], "SILIGO_ERROR");
            assert_eq!(notice["body"], "API error (rate_limit): Try again at 9pm");
            agent.write(tool);
            sleep(Duration::from_millis(400)).await;
            assert!(preview(&mesh, &agent)?.starts_with("API error"));
            phone.is_quiet(300).await
        },
    )
    .await
}

/// In a process of its own, whose reads can be counted.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn the_wait_does_not_read_a_long_session_file() -> Result<()> {
    const NAME: &str = "push::reply_tests::the_wait_does_not_read_a_long_session_file";
    if std::env::var_os("AXON_TEST_READS").is_none() {
        let mut child = tokio::process::Command::new(std::env::current_exe()?);
        child
            .args(["--exact", NAME, "--nocapture"])
            .env("AXON_TEST_READS", "1");
        let done = timeout(Duration::from_secs(60), child.kill_on_drop(true).status()).await??;
        anyhow::ensure!(done.success(), "{done}");
        return Ok(());
    }
    let count = || -> u64 {
        let io = std::fs::read_to_string("/proc/self/io").unwrap();
        io.lines()
            .find_map(|l| l.strip_prefix("rchar: "))
            .unwrap()
            .parse()
            .unwrap()
    };
    let tmp = TempDir::new()?;
    with(tmp.path(), "agy", |mesh, agent, _, mut phone| async move {
        for _ in 0..100 {
            let output = "x".repeat(1 << 20);
            agent.write(vec![agent.row(
                "MODEL",
                "GENERIC",
                json!({"content": output}),
            )]);
        }
        agent.prompted().await?;
        // Once the watcher follows the file.
        let end = Instant::now() + Duration::from_secs(6);
        while preview(&mesh, &agent)? != "One" {
            anyhow::ensure!(Instant::now() < end, "not followed");
            agent.write(agent.user("One"));
            sleep(Duration::from_millis(500)).await;
        }
        agent.prompted().await?;
        // The daemon also looks at processes, so this counts the same time without a wait.
        let mut reads = vec![];
        for is_waiting in [false, true] {
            let before = count();
            if is_waiting {
                agent.stopped(None).await?;
            }
            // The file changes all the time.
            for _ in 0..8 {
                sleep(Duration::from_millis(500)).await;
                agent.write(vec![agent.row("SYSTEM", "CHECKPOINT", json!({}))]);
            }
            sleep(Duration::from_millis(1200)).await;
            reads.push(count() - before);
        }
        assert_eq!(phone.body().await, "Done");
        println!("read {reads:?} bytes without and with a wait, of a file of 100 MiB");
        assert!(reads[1] < reads[0] + (4 << 20), "{reads:?}");
        Ok(())
    })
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

/// Runs `before` while there is no relay, and `after` once there is one.
async fn without_relay<B, A>(
    before: impl FnOnce(Mesh, Rc<Agent>) -> B,
    after: impl FnOnce(Phone) -> A,
) -> Result<()>
where
    B: Future<Output = Result<()>>,
    A: Future<Output = Result<()>>,
{
    let tmp = TempDir::new()?;
    // The system gives these ports to nobody by itself. One that is bound without a listener
    // refuses nothing on macOS: the first try would wait until there is one.
    // macOS also lets it be bound here if somebody listens on all addresses, and that one answers.
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let address = loop {
        let n = std::process::id() * 100 + NEXT.fetch_add(1, Ordering::Relaxed);
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], 20_000 + (n % 12_000) as u16));
        let is_answered = std::net::TcpStream::connect(address).is_ok();
        if !is_answered && std::net::TcpListener::bind(address).is_ok() {
            break address;
        }
    };
    let open = Rc::new(Notify::new());
    let opened = open.clone();
    let endpoint = async move {
        opened.notified().await;
        Ok(TcpListener::bind(address).await?)
    };
    with_relay(
        tmp.path(),
        "claude",
        address,
        endpoint,
        |mesh, agent, _, phone| async move {
            agent.prompted().await?;
            before(mesh, Rc::new(agent)).await?;
            open.notify_one();
            after(phone).await
        },
    )
    .await
}

/// Long enough for a first try, and shorter than the pause after it.
const TRY: Duration = Duration::from_millis(600);

async fn asks(agent: &Agent) -> Result<()> {
    agent
        .hook(
            json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash",
            "tool_use_id": "t1", "tool_input": {"command": "make"}}),
        )
        .await
}

async fn gets_only(mut phone: Phone, body: &str) -> Result<()> {
    assert_eq!(phone.body().await, body);
    phone.is_quiet(PAUSE.as_millis() as u64 + 600).await
}

#[tokio::test]
async fn a_notice_without_a_connection_is_sent_once_more() -> Result<()> {
    without_relay(
        |_, agent| async move {
            agent.stopped(Some("All done.")).await?;
            sleep(TRY).await;
            Ok(())
        },
        |phone| gets_only(phone, "All done."),
    )
    .await?;
    without_relay(
        |_, agent| async move {
            asks(&agent).await?;
            sleep(TRY).await;
            Ok(())
        },
        |phone| gets_only(phone, "Bash: make"),
    )
    .await
}

#[tokio::test]
async fn there_is_no_third_try() -> Result<()> {
    without_relay(
        |_, agent| async move {
            agent.stopped(Some("All done.")).await?;
            sleep(PAUSE + 2 * TRY).await;
            Ok(())
        },
        |mut phone| async move { phone.is_quiet(2 * PAUSE.as_millis() as u64).await },
    )
    .await
}

#[tokio::test]
async fn the_second_try_leaves_out_what_is_out_of_date() -> Result<()> {
    let quiet =
        |mut phone: Phone| async move { phone.is_quiet(PAUSE.as_millis() as u64 + 600).await };
    // The next turn goes on.
    without_relay(
        |_, agent| async move {
            agent.stopped(Some("One.")).await?;
            sleep(TRY).await;
            agent.prompted().await
        },
        quiet,
    )
    .await?;
    // It is even over.
    without_relay(
        |_, agent| async move {
            agent.stopped(Some("One.")).await?;
            sleep(TRY).await;
            agent.prompted().await?;
            agent.stopped(Some("Two.")).await
        },
        |phone| gets_only(phone, "Two."),
    )
    .await?;
    // Somebody has answered in the terminal.
    without_relay(
        |_, agent| async move {
            asks(&agent).await?;
            sleep(TRY).await;
            agent
                .hook(
                    json!({"hook_event_name": "PostToolUse", "tool_name": "Bash",
                    "tool_use_id": "t1"}),
                )
                .await
        },
        quiet,
    )
    .await?;
    // The user does not want to hear of the session any more.
    without_relay(
        |mesh, agent| async move {
            agent.stopped(Some("One.")).await?;
            sleep(TRY).await;
            let sessions = SessionService::new(mesh.store.clone());
            let mut record = sessions
                .by_instance(agent.pane.instance_id.as_str())?
                .unwrap();
            record.session.muted = true;
            sessions.upsert(&record)?;
            Ok(())
        },
        quiet,
    )
    .await
}

/// Each way in which a turn can end and the next one begin.
#[tokio::test]
async fn the_second_try_knows_every_kind_of_turn() -> Result<()> {
    // Only the session file tells the ends, and the next prompt comes before a hook could.
    without_relay(
        |_, agent| async move {
            agent.write(agent.user("Fix it"));
            agent.write(agent.reply("One."));
            sleep(TRY).await;
            agent.prompted().await?;
            sleep(TRY).await;
            agent.write(agent.user("Fix it"));
            agent.write(agent.reply("Two."));
            Ok(())
        },
        |phone| gets_only(phone, "Two."),
    )
    .await?;
    // The agent goes on by itself, which no hook tells.
    without_relay(
        |_, agent| async move {
            agent.stopped(Some("One.")).await?;
            sleep(TRY).await;
            agent.stopped(Some("Two.")).await
        },
        |phone| gets_only(phone, "Two."),
    )
    .await?;
    // The screen shows the end of the first turn since the start.
    without_relay(
        |mesh, agent| async move {
            let sessions = SessionService::new(mesh.store.clone());
            let record = sessions
                .by_instance(agent.pane.instance_id.as_str())?
                .unwrap();
            let turns = &mesh.providers.turns;
            let number = || turns.number(&record.session.id, &record.run_id);
            turns.told_late(&record);
            let before = number();
            agent.prompted().await?;
            assert_ne!(number(), before);
            Ok(())
        },
        |_| async { Ok(()) },
    )
    .await
}

#[tokio::test]
async fn the_second_try_does_not_wait_for_the_desktop_again() -> Result<()> {
    let delay = Duration::from_secs(3);
    without_relay(
        |mesh, agent| async move {
            mesh.set_waiting_fallback_delay(delay);
            mesh.desktop_presence
                .insert_local_for_test("mac", Duration::from_secs(60));
            asks(&agent).await?;
            sleep(delay + TRY).await;
            Ok(())
        },
        |mut phone| async move {
            assert_eq!(timeout(delay, phone.body()).await?, "Bash: make");
            phone.is_quiet(delay.as_millis() as u64 + 600).await
        },
    )
    .await
}

#[tokio::test]
async fn few_pushes_wait_for_a_second_try() -> Result<()> {
    without_relay(
        |mesh, agent| async move {
            for n in 0..SECOND_TRIES + 2 {
                let mut phone = DeviceRecord {
                    device_id: format!("phone{n}"),
                    apns_token: format!("token{n}"),
                    updated_at: Utc::now(),
                    ..Default::default()
                };
                phone.field_versions.apns_token = 1;
                DeviceService::new(mesh.store.clone()).merge(&phone)?;
            }
            agent.stopped(Some("All done.")).await?;
            sleep(TRY).await;
            Ok(())
        },
        |mut phone| async move {
            for _ in 0..SECOND_TRIES {
                assert_eq!(phone.body().await, "All done.");
            }
            phone.is_quiet(PAUSE.as_millis() as u64 + 600).await
        },
    )
    .await
}
