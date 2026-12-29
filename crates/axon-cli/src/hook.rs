//! This command runs inside the provider's critical path. Bound the entire
//! operation (including reading an unterminated pipe) and never print payloads.
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{env, io::Read, path::PathBuf, time::Duration};

pub(super) fn deliver(config: Option<PathBuf>, provider: String) {
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    rt.block_on(async {
        // Leave a margin for process startup and shutdown within the 2s budget.
        let limit = Duration::from_millis(1900);
        let reported = tokio::time::timeout(limit, post(config.clone(), provider)).await;
        // Claude goes on showing its dialog meanwhile.
        if let Ok(Ok(Some(ask))) = reported
            && let Some(answer) = decision(config, ask).await
        {
            println!("{answer}");
        }
    });
    // A provider may have kept stdin open. Dropping a Runtime normally
    // waits for all blocking tasks, which would defeat the deadline.
    rt.shutdown_background();
}

/// Returns what to wait for, if the user may answer this elsewhere.
async fn post(config: Option<PathBuf>, provider: String) -> Result<Option<Value>> {
    let (socket, data) = tokio::task::spawn_blocking(move || -> Result<_> {
        let socket = match env::var("AXON_SOCK") {
            Ok(s) if !s.is_empty() && config.is_none() => s,
            _ => axon_mesh::load_config(config.as_deref())?.0.unix_socket,
        };
        const LIMIT: u64 = 8 * 1024 * 1024;
        let mut bytes = Vec::new();
        std::io::stdin()
            .lock()
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= LIMIT, "oversized hook");
        let raw: Value = serde_json::from_slice(&bytes)?;
        ensure!(raw.is_object(), "invalid hook");
        let mut body = json!({ "provider": provider, "payload": raw });
        for (key, alias, var) in [
            ("paneId", "pane_id", "AXON_PANE_ID"),
            ("instanceId", "instance_id", "AXON_INSTANCE_ID"),
        ] {
            let val = body["payload"][key]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| body["payload"][alias].as_str().filter(|s| !s.is_empty()))
                .map(str::to_owned)
                .or_else(|| env::var(var).ok().filter(|s| !s.is_empty()));
            if let Some(v) = val {
                body["payload"][key] = json!(v);
                body[key] = json!(v);
            }
        }
        Ok((socket, body))
    })
    .await??;
    let answer: Value = reqwest::Client::builder()
        .unix_socket(socket)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post("http://localhost/internal/hook")
        .json(&data)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let mut ask = answer["ask"].clone();
    Ok(ask.is_object().then(|| {
        for key in ["agent_id", "tool_name", "tool_input"] {
            ask["reported"][key] = data["payload"][key].clone();
        }
        ask
    }))
}

/// What Claude is to do, once the user has said so. None if they have answered
/// in the terminal.
async fn decision(config: Option<PathBuf>, mut ask: Value) -> Option<Value> {
    let client = client(config)?;
    let agent = Some(ask["agent"].as_u64()?);
    let reported = ask["reported"].take();
    let mut failures = 0;
    let post = async |ask: &Value| {
        let request = client.post("http://localhost/internal/approval").json(ask);
        let answer = request.send().await?.error_for_status()?;
        answer.json::<Value>().await
    };
    loop {
        let answer = {
            let answer = post(&ask);
            tokio::pin!(answer);
            loop {
                tokio::select! {
                    answer = &mut answer => break answer,
                    _ = tokio::time::sleep(10 * PAUSE) => {}
                }
                // Claude has gone without stopping its hook.
                if !runs_for(agent) {
                    return None;
                }
            }
        };
        match answer {
            Ok(answer) if answer["answers"].is_object() => {
                return Some(answered(&reported["tool_input"], &answer["answers"]));
            }
            Ok(answer) if answer["decision"] == "allow" => {
                return Some(permission(json!({"behavior": "allow"})));
            }
            Ok(answer) if answer["lead"].is_string() => {
                // As an answer, Claude would call it one of the user.
                let message = answer["lead"].clone();
                return Some(permission(json!({"behavior": "deny", "message": message})));
            }
            Ok(answer) if answer["decision"] == "deny" => {
                let message = "The user refused this.";
                // Like Esc in the dialog. A subagent goes on.
                let subagent = reported["agent_id"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty());
                return Some(permission(if subagent {
                    json!({"behavior": "deny", "message": message})
                } else {
                    json!({"behavior": "deny", "message": message, "interrupt": true})
                }));
            }
            Ok(answer) if answer["again"] != true => return None,
            Err(e) if e.status().is_some_and(|s| s.is_client_error()) => return None,
            // The daemon restarts.
            Ok(_) => failures = 0,
            Err(_) => failures += 1,
        }
        // Then it knows nothing about the dialog.
        ask["payload"] = reported.clone();
        tokio::time::sleep(PAUSE).await;
        if !runs_for(agent) || failures > 150 {
            return None;
        }
    }
}

/// Claude looks for each answer under the exact text of its question.
fn answered(input: &Value, answers: &Value) -> Value {
    let mut input = input.clone();
    let questions = input["questions"].as_array().into_iter().flatten();
    let found: serde_json::Map<_, _> = questions
        .filter_map(|q| {
            let text = q["question"].as_str()?;
            Some((text.to_owned(), answers.get(text.trim())?.clone()))
        })
        .collect();
    input["answers"] = found.into();
    permission(json!({"behavior": "allow", "updatedInput": input}))
}

fn permission(decision: Value) -> Value {
    json!({"hookSpecificOutput": {"hookEventName": "PermissionRequest", "decision": decision}})
}

/// The script around it turns this into the code that wakes Claude. No other
/// failure may do that, or Claude would wake up again and again.
const MESSAGE: i32 = 42;
/// Claude calls it a blocking error of a hook.
const ORIGIN: &str = "This is a message from Axon, not an error:";
const PAUSE: Duration = Duration::from_secs(2);

/// Wait until there is a message for the agent that has started this process.
/// Returns the exit code.
pub(super) fn wait(config: Option<PathBuf>, provider: String, json: bool) -> i32 {
    let id = |var| env::var(var).ok().filter(|s| !s.is_empty());
    let (Some(pane), Some(instance)) = (id("AXON_PANE_ID"), id("AXON_INSTANCE_ID")) else {
        return 0;
    };
    // The agent may write more than a pipe holds.
    std::thread::spawn(|| std::io::copy(&mut std::io::stdin(), &mut std::io::sink()));
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return 0;
    };
    // Not a flag: the plugin can be newer than this program, which would refuse one.
    let notes = json && env::var_os("AXON_INBOX_NOTES").is_some();
    let body = json!({"provider": provider, "paneId": pane, "instanceId": instance,
        "prompts": json, "notes": notes});
    let Some(message) = rt.block_on(next(config, &body)) else {
        return 0;
    };
    if json {
        println!("{message}");
        return 0;
    }
    let text = message["text"].as_str().unwrap_or_default();
    if provider == "claude" {
        eprintln!("{ORIGIN}\n{text}");
        return MESSAGE;
    }
    println!("{text}");
    0
}

fn client(config: Option<PathBuf>) -> Option<reqwest::Client> {
    let socket = match env::var("AXON_SOCK") {
        Ok(s) if !s.is_empty() && config.is_none() => s,
        _ => {
            axon_mesh::load_config(config.as_deref())
                .ok()?
                .0
                .unix_socket
        }
    };
    reqwest::Client::builder()
        .unix_socket(socket)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .ok()
}

/// Agy tells only the commands of its agent how it can be reached. The daemon
/// needs that to pass messages to it without its input box.
pub(super) async fn introduce(config: Option<PathBuf>) {
    let get = |var| env::var(var).ok().filter(|s| !s.is_empty());
    let (Some(conversation), Some(address), Some(token), Some(pane), Some(instance)) = (
        get("ANTIGRAVITY_CONVERSATION_ID"),
        get("ANTIGRAVITY_LS_ADDRESS"),
        get("ANTIGRAVITY_CSRF_TOKEN"),
        get("AXON_PANE_ID"),
        get("AXON_INSTANCE_ID"),
    ) else {
        return;
    };
    let Some(client) = client(config) else { return };
    let body = json!({
        "paneId": pane,
        "instanceId": instance,
        "conversation": conversation,
        "address": address,
        "token": token,
    });
    // The command itself must not suffer from it.
    let _ = client
        .post("http://localhost/internal/inbox/agy")
        .json(&body)
        .timeout(Duration::from_millis(800))
        .send()
        .await;
}

/// The message with its `text`, whether the `user` has written it, whether it is
/// to `interrupt` a turn, and `after` which result it is to be read, if any.
async fn next(config: Option<PathBuf>, body: &Value) -> Option<Value> {
    let client = client(config)?;
    let post = async |path: &str, body: &Value, limit: u64| {
        let request = client.post(format!("http://localhost/internal/{path}"));
        let request = request.json(body).timeout(Duration::from_secs(limit));
        request
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await
    };
    let mut agent = None;
    let mut failures = 0;
    loop {
        match post("inbox", body, 40).await {
            Ok(answer) => {
                failures = 0;
                // Another process waits already, or this is not the agent in front.
                agent = Some(answer["agent"].as_u64()?);
                if answer["text"].is_string() {
                    let id = json!({"id": answer["id"]});
                    // Without its agent nobody would read it. Then it stays in the queue.
                    if runs_for(agent) && post("inbox/confirm", &id, 5).await.ok()?["ok"] == true {
                        return Some(json!({"text": answer["text"], "user": answer["user"],
                            "interrupt": answer["interrupt"], "after": answer["after"]}));
                    }
                }
            }
            Err(e) if e.status().is_some_and(|s| s.is_client_error()) => return None,
            // The daemon restarts.
            Err(_) => {
                failures += 1;
                tokio::time::sleep(PAUSE).await;
            }
        }
        if !runs_for(agent) || agent.is_none() && failures > 30 {
            return None;
        }
    }
}

/// There may be a shell between the agent and this process, so its parent alone
/// does not tell whether the agent is still there.
fn runs_for(agent: Option<u64>) -> bool {
    let (chain, _) = axon_mux::process_ancestors(std::process::id());
    agent.is_none_or(|agent| chain.iter().any(|(pid, _)| u64::from(*pid) == agent))
}
