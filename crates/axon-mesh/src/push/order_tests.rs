//! Hooks and entries of the session file reach the daemon in any order, and some never do. Each turn
//! still has to be told once, with its own last words.
use super::*;
use crate::{ChannelService, NativePtyBackend, Store, WorkspaceTreeService};
use axon_dispatch::tree::PaneInstance;
use axon_proto::v2::{SHIM_PROTOCOL_VERSION, ShimHandshake};
use axon_providers::ChatEntry;
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::watch, time::sleep};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    // Hooks.
    Prompt,
    Tool,
    /// Another call of the model, which only agy tells.
    Call,
    Stop,
    // Entries.
    User,
    Wake,
    /// Text before a tool that looks like the last one.
    Early,
    ToolRow,
    Last,
}
use Event::*;

/// Every order that keeps the order of the hooks and that of the file. The agent waits for its
/// hooks, so it cannot write what follows before those have arrived.
fn orders(hooks: &[Event], file: &[Event]) -> Vec<Vec<Event>> {
    let (Some((hook, later)), Some((entry, after))) = (hooks.split_first(), file.split_first())
    else {
        return vec![[hooks, file].concat()];
    };
    let mut all = vec![];
    let begin = |first: Event, rest: Vec<Vec<Event>>| {
        rest.into_iter().map(move |r| [vec![first], r].concat())
    };
    all.extend(begin(*hook, orders(later, file)));
    let needs: &[Event] = match entry {
        Early | ToolRow => &[Prompt],
        Last => &[Prompt, Tool, Call],
        _ => &[],
    };
    if !hooks.iter().any(|h| needs.contains(h)) {
        all.extend(begin(*entry, orders(hooks, after)));
    }
    all
}

/// A turn with everything in the usual order.
fn usual(provider: &str) -> Vec<Event> {
    match provider {
        "agy" => vec![Prompt, User, ToolRow, Tool, Call, Last, Stop],
        _ => vec![Prompt, User, ToolRow, Tool, Last, Stop],
    }
}

fn turns(provider: &str) -> BTreeSet<(Option<Event>, Vec<Event>)> {
    let mut all = BTreeSet::new();
    let agy = provider == "agy";
    for is_woken in [false, true] {
        for (has_tool, is_early) in [(false, false), (true, false), (true, true)] {
            if agy && is_early {
                continue;
            }
            // agy tells each call. The others say nothing when they wake.
            let mut hooks = vec![];
            hooks.extend((agy || !is_woken).then_some(Prompt));
            if has_tool {
                hooks.push(Tool);
                hooks.extend(agy.then_some(Call));
            }
            hooks.push(Stop);
            let mut file = vec![];
            match is_woken {
                false => file.push(User),
                true => file.extend((!agy).then_some(Wake)),
            }
            file.extend(is_early.then_some(Early));
            file.extend(has_tool.then_some(ToolRow));
            file.push(Last);
            for order in orders(&hooks, &file) {
                for lost in order.iter().copied() {
                    let left = order.iter().copied().filter(|e| *e != lost).collect();
                    all.insert((Some(lost), left));
                }
                all.insert((None, order));
            }
        }
    }
    all
}

struct Session {
    provider: &'static str,
    pane: PaneInstance,
    id: String,
    /// The number of steps before this turn, for agy.
    step: i64,
}

impl Session {
    async fn hook(&self, mesh: &Mesh, payload: Value) -> Result<()> {
        let (provider, pane) = (self.provider, self.pane.clone());
        let taken = mesh.db(move |m| crate::runtime::hook_from(m, &pane, provider, payload));
        anyhow::ensure!(taken.await?, "hook refused");
        Ok(())
    }

    async fn entry(&self, mesh: &Mesh, role: &str, text: &str, step: i64) -> Result<()> {
        let instance = self.pane.instance_id.to_string();
        let entry = ChatEntry {
            role: role.into(),
            text: text.into(),
            is_final: (role == "assistant").then_some(true),
            ts: Utc::now().to_rfc3339(),
            source_id: match self.provider {
                "agy" => format!("s{}:0", self.step + step),
                _ => format!("o{}:0", uuid::Uuid::new_v4().as_u128() as u32),
            },
            ..Default::default()
        };
        mesh.db(move |m| {
            let record = SessionService::new(m.store.clone()).by_instance(&instance)?;
            m.ingest_for_test(&record.unwrap(), entry)
        })
        .await
    }

    async fn happens(&self, mesh: &Mesh, event: Event, last: &str) -> Result<()> {
        let agy = self.provider == "agy";
        let hook = match (event, self.provider) {
            (Prompt, "agy") => json!({"hookEventName": "PreInvocation",
                "initialNumSteps": self.step + 1}),
            (Call, _) => json!({"hookEventName": "PreInvocation",
                "initialNumSteps": self.step + 3}),
            (Tool, "agy") => json!({"hookEventName": "PostToolUse",
                "toolCall": {"name": "run_command"}}),
            (Stop, "agy") => json!({"hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                "fullyIdle": true}),
            (Prompt, "pi") => json!({"hook_event_name": "user_prompt"}),
            (Tool, "pi") => json!({"hook_event_name": "tool_execution_end", "tool_name": "bash"}),
            (Stop, "pi") => json!({"hook_event_name": "agent_settled", "aborted": false,
                "last_assistant_message": last}),
            (Prompt, _) => json!({"hook_event_name": "UserPromptSubmit", "prompt": "Go on"}),
            (Tool, _) => json!({"hook_event_name": "PostToolUse", "tool_name": "Bash"}),
            (Stop, _) => json!({"hook_event_name": "Stop", "last_assistant_message": last}),
            (User, _) => return self.entry(mesh, "user", "Go on", 0).await,
            (Wake, _) => return self.entry(mesh, "background", "Task done", 0).await,
            (Early, _) => return self.entry(mesh, "assistant", "Let me look", 1).await,
            (ToolRow, _) => return self.entry(mesh, "tool", "Bash(ls)", 1).await,
            (Last, _) => {
                let step = if agy { 3 } else { 0 };
                return self.entry(mesh, "assistant", last, step).await;
            }
        };
        self.hook(mesh, hook).await
    }

    async fn preview(&self, mesh: &Mesh) -> Result<String> {
        let instance = self.pane.instance_id.to_string();
        mesh.db(move |m| {
            let record = SessionService::new(m.store.clone()).by_instance(&instance)?;
            Ok(record.unwrap().session.preview)
        })
        .await
    }

    /// The usual turn, this one and the usual one again.
    async fn runs(&mut self, mesh: &Mesh, turn: &[Event], is_read: bool) -> Result<()> {
        let usual = usual(self.provider);
        for (name, events) in [("A", &usual[..]), ("B", turn), ("C", &usual[..])] {
            let words = |name| format!("Reply {name} of {}", self.id);
            let mut has_moved = false;
            for event in events {
                self.happens(mesh, *event, &words(name)).await?;
                let shown = self.preview(mesh).await?;
                has_moved |= name == "B" && shown != words("A");
                anyhow::ensure!(!has_moved || shown != words("A"), "shows the turn before");
            }
            if is_read {
                let key = self.pane.pane_key.clone();
                mesh.db(move |m| {
                    let service = ReadStateService::new(m.store.clone());
                    let rev = service.get(&key)?.done_rev;
                    Ok(service.mark_read(&key, rev)?)
                })
                .await?;
            }
            self.step += 4;
        }
        let shown = self.preview(mesh).await?;
        let expected = format!("Reply C of {}", self.id);
        anyhow::ensure!(shown == expected, "shows {shown:?} at the end");
        Ok(())
    }
}

async fn each_end_is_told_once(provider: &'static str) -> Result<()> {
    let turns: Vec<_> = turns(provider).into_iter().collect();
    let tmp = TempDir::new()?;
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let config = NodeConfig {
        node_id: "node".into(),
        db_path: tmp.path().join("axon.db").to_string_lossy().into(),
        push_relay_url: format!("http://{}", endpoint.local_addr()?),
        ..Default::default()
    };
    let store = Store::open(&config.db_path, "node")?;
    let tree = WorkspaceTreeService::new(store.clone());
    tree.create_initial_window("s", Some("test"), "w", "test", "p", (80, 24))?;
    let mut sessions = vec![];
    for at in 0..turns.len() {
        let id = format!("{at}");
        let pane = tree.create_window("s", &format!("w{at}"), &id, &format!("p{at}"))?;
        let pane = tree.mark_live(&ShimHandshake {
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
        sessions.push(Session {
            provider,
            pane,
            id,
            step: 0,
        });
    }
    let mut phone = DeviceRecord {
        device_id: "phone".into(),
        apns_token: "token".into(),
        updated_at: Utc::now(),
        ..Default::default()
    };
    phone.field_versions.apns_token = 1;
    DeviceService::new(store.clone()).merge(&phone)?;
    let (_stop, wait) = watch::channel(false);
    let channels = ChannelService::new(store.clone(), &[])?;
    let mux = NativePtyBackend::new(
        "node",
        tmp.path().join("shims"),
        tmp.path().join("socket"),
        "",
    )?;
    let (mesh, worker) = Mesh::new(config, HashMap::new(), store, channels, mux, wait, None)?;
    let (tx, mut sent) = mpsc::unbounded_channel();
    let relay = Router::new().route(
        "/v1/notify",
        post(move |Json(body): Json<Value>| async move {
            let _ = tx.send(body["notification"].clone());
            Json(json!({}))
        }),
    );
    let test = async {
        let mut wrong = vec![];
        for (at, session) in sessions.iter_mut().enumerate() {
            let (lost, events) = &turns[at];
            if let Err(why) = session.runs(&mesh, events, at % 2 == 1).await {
                wrong.push(format!("without {lost:?}, {events:?}: {why}"));
            }
        }
        // What was only in the file comes later.
        sleep(Duration::from_millis(6500)).await;
        let mut told: HashMap<String, Vec<String>> = HashMap::new();
        while let Ok(notice) = sent.try_recv() {
            let text = |key: &str| notice[key].as_str().unwrap().to_owned();
            told.entry(text("sessionId"))
                .or_default()
                .push(text("body"));
        }
        for (session, (lost, events)) in sessions.iter().zip(&turns) {
            let service = SessionService::new(mesh.store.clone());
            let record = service
                .by_instance(session.pane.instance_id.as_str())?
                .unwrap();
            let words = |name| format!("Reply {name} of {}", session.id);
            let second = match (provider, lost) {
                ("agy", Some(Last)) => "Done".into(),
                _ => words("B"),
            };
            let told = told.remove(&record.session.id).unwrap_or_default();
            if told != [words("A"), second, words("C")] {
                wrong.push(format!("without {lost:?}, {events:?}: told {told:?}"));
            }
        }
        println!("{provider}: {} orders, {} wrong", turns.len(), wrong.len());
        anyhow::ensure!(
            wrong.is_empty(),
            "{}",
            wrong[..wrong.len().min(12)].join("\n")
        );
        Ok(())
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(100), test) => result?,
        _ = axum::serve(endpoint, relay) => anyhow::bail!("relay stopped"),
        _ = mesh.pushes(worker) => anyhow::bail!("push worker stopped"),
    }
}

#[tokio::test]
async fn each_end_of_claude_is_told_once() -> Result<()> {
    each_end_is_told_once("claude").await
}

#[tokio::test]
async fn each_end_of_codex_is_told_once() -> Result<()> {
    each_end_is_told_once("codex").await
}

#[tokio::test]
async fn each_end_of_agy_is_told_once() -> Result<()> {
    each_end_is_told_once("agy").await
}

#[tokio::test]
async fn each_end_of_pi_is_told_once() -> Result<()> {
    each_end_is_told_once("pi").await
}
