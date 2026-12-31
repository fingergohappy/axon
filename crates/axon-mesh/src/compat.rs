//! Nekox's historical /tmux routes operate exclusively on the owner's
//! native workspace. Adapter surfaces and arbitrary socket IDs are excluded.
use crate::{
    Mesh, files, interaction,
    panes::{self, Create, Destination},
    rest::error,
};
use anyhow::{Context, Result};
use axon_dispatch::{
    Error, SessionService, WorkspaceTreeService, sleep::SleepState, tree::WorkspaceSnapshot,
};
use axon_mux::Mux;
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    topology::AgentProvider,
    v1::{ERR_BAD_REQUEST, ERR_CONFLICT, ERR_PAYLOAD_TOO_LARGE},
};
use axum::{
    Json,
    body::to_bytes,
    extract::Request,
    response::{IntoResponse, Response},
};
use http::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

fn bad(msg: &str) -> anyhow::Error {
    error(ERR_BAD_REQUEST, msg)
}

/// Closed windows and exited panes remain in the native history. They
/// must neither prevent name reuse nor be targets for a later operation.
pub(super) fn named_session(tree: &WorkspaceSnapshot, name: &str) -> Result<Option<String>> {
    let mut matches = tree
        .sessions
        .iter()
        .filter(|s| s.window_count > 0 && s.name == name);
    let id = matches.next().map(|s| s.session_id.clone());
    if matches.next().is_some() {
        return Err(error(ERR_CONFLICT, "ambiguous session name"));
    }
    Ok(id)
}

pub(crate) fn can_launch(p: &axon_proto::topology::PaneSummary) -> bool {
    p.provider == AgentProvider::Shell
        && matches!(
            p.fg_command.trim_start_matches('-'),
            "sh" | "bash" | "zsh" | "fish" | "dash" | "ksh"
        )
}

async fn views(m: &Mesh) -> Result<Vec<Value>> {
    let topology = m.local_topology().await?;
    let sessions = m
        .db(|m| Ok(SessionService::new(m.store.clone()).list()?))
        .await?;
    let tracked: HashMap<_, _> = sessions
        .into_iter()
        .map(|s| (s.instance_id, s.session.id))
        .collect();
    let panes = topology.panes.into_iter()
        .filter(|p| p.key.backend() == PaneBackend::Native && p.key.node_id() == m.store.owner())
        .map(|p| {
            let agent = p.instance_id.as_ref().and_then(|i| tracked.get(i.as_str()));
            let mut view = json!({
                "id":p.key, "machineId":m.store.owner(), "paneId":p.pane_id,
                "session":p.session,"window":p.window_index,"windowName":p.window_name,
                "index":p.pane_index,"fg":p.fg_command,"pid":p.pane_pid,
                "tty":p.pane_tty,"cwd":p.cwd,
                "paneCoord":format!("{}:{}.{} ({})",p.session,p.window_index,p.pane_index,p.pane_id),
                "canLaunch":agent.is_none() && can_launch(&p),
            });
            if let Some(id) = agent {
                view["trackedSessionId"] = json!(id);
            }
            view
        }).collect();
    Ok(panes)
}

async fn capture(m: &Mesh, key: &PaneKey, lines: usize, ansi: bool) -> Result<String> {
    if let Some(text) = m.last_screen(key, lines, ansi).await? {
        return Ok(text);
    }
    let _guard = m.lifecycle.lock().await;
    m.checked_pid(key).await?;
    Ok(m.mux.peek_capture(key.pane_id(), lines, ansi).await?)
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Action {
    name: String,
    session: String,
    window_name: Option<String>,
    cwd: String,
    command: String,
    wait_ms: i64,
    capture_lines: usize,
    text: String,
    keys: Vec<String>,
}

async fn body(req: Request) -> Result<Action> {
    let bytes = to_bytes(req.into_body(), 64 * 1024)
        .await
        .map_err(|_| error(ERR_PAYLOAD_TOO_LARGE, "request too large"))?;
    serde_json::from_slice(&bytes).map_err(|_| bad("invalid request"))
}

fn line_count(n: usize) -> usize {
    if n == 0 { 45 } else { n.min(2000) }
}

async fn run(m: &Mesh, key: &PaneKey, launch: &InstanceId, action: &Action) -> Result<Value> {
    if !action.command.trim().is_empty() {
        let command = format!("{}\r", action.command.trim());
        let (_hand, state) = m.hand(launch).await?;
        if state.is_some() {
            return Err(bad("its agent sleeps"));
        }
        let now = chrono::Utc::now();
        m.last_sent.lock().unwrap().insert(launch.clone(), now);
        let write = interaction::input(m, key, launch, command.as_bytes());
        m.write_keys(launch, command.as_bytes(), write).await?;
        let wait = if action.wait_ms == 0 {
            800
        } else {
            action.wait_ms.clamp(0, 10000)
        };
        tokio::time::sleep(Duration::from_millis(wait as u64)).await;
    }
    let pane = views(m)
        .await?
        .into_iter()
        .find(|p| p["paneId"] == key.pane_id())
        .ok_or(Error::NotFound)?;
    let screen = if action.command.trim().is_empty() {
        String::new()
    } else {
        capture(m, key, line_count(action.capture_lines), false).await?
    };
    Ok(json!({"pane":pane,"screenTail":screen}))
}

async fn create(m: Mesh, create: bool, mut action: Action) -> Result<Value> {
    let name = if create {
        &action.name
    } else {
        &action.session
    }
    .trim()
    .to_owned();
    if name.is_empty() || name.chars().any(char::is_control) || name.contains('/') {
        return Err(bad("invalid session name"));
    }
    let cwd = std::mem::take(&mut action.cwd);
    let cwd = m.db(move |m| files::workspace(m, &cwd)).await?;
    let window = action.window_name.take().filter(|s| !s.trim().is_empty());
    // Start a persistent shell first. A short command should return to
    // that shell and leave its output available to subsequent /screen.
    let create_req = Create::window(window, None, Some(cwd), None);
    let pane = m
        .spawn(create_req, Destination::Named { name, create })
        .await?;
    let key = serde_json::from_value(pane["paneKey"].clone())?;
    let launch = serde_json::from_value(pane["instanceId"].clone())?;
    run(&m, &key, &launch, &action).await
}

async fn close_session(m: Mesh, name: String) -> Result<()> {
    let _guard = m.lifecycle.lock().await;
    let panes = m
        .db(move |m| {
            let tree = WorkspaceTreeService::new(m.store.clone());
            let snapshot = tree.snapshot()?;
            let id = named_session(&snapshot, &name)?.ok_or(Error::NotFound)?;
            let mut panes = vec![];
            let persist = axon_dispatch::PersistService::new(m.store.clone());
            for window in snapshot
                .windows
                .into_iter()
                .filter(|w| w.summary.session_id == id)
            {
                for row in &snapshot.sleepers {
                    if row.window_id == window.summary.window_id {
                        let _ = persist.clear_for_pane(&row.pane_key);
                    }
                }
                panes.extend(tree.close_window(&window.summary.window_id, window.revision)?);
            }
            for pane in &panes {
                let _ = persist.clear_for_pane(&pane.pane_key);
            }
            Ok(panes)
        })
        .await?;
    let mut result = Ok(());
    for pane in panes {
        if let Err(e) = m
            .mux
            .kill_pane_tree(
                pane.pane_key.pane_id(),
                &pane.instance_id,
                Duration::from_millis(500),
            )
            .await
        {
            result = Err(e.into());
        }
    }
    result
}

pub(crate) async fn handle(
    m: &Mesh,
    resource: &str,
    target: Option<String>,
    action: Option<String>,
    req: Request,
) -> Result<Response> {
    let node = m.store.owner();
    let value = match (req.method().clone(), resource, target, action.as_deref()) {
        (Method::GET, "panes", None, None) => json!({"machineId":node,"panes":views(m).await?}),
        (Method::POST, "sessions" | "windows", None, None) => {
            let pane =
                tokio::spawn(create(m.clone(), resource == "sessions", body(req).await?)).await??;
            return Ok((StatusCode::CREATED, Json(pane)).into_response());
        }
        (Method::DELETE, "sessions", Some(name), None) => {
            tokio::spawn(close_session(m.clone(), name.clone())).await??;
            json!({"ok":true,"target":name})
        }
        (method, "panes", Some(id), operation) => {
            let key = PaneKey::new(node, PaneBackend::Native, &id)
                .map_err(|_| bad("invalid native pane ID"))?;
            match (method, operation) {
                (Method::GET, Some("screen")) => {
                    let query: HashMap<_, _> = url::form_urlencoded::parse(
                        req.uri().query().unwrap_or_default().as_bytes(),
                    )
                    .collect();
                    let lines = query
                        .get("lines")
                        .and_then(|s| s.parse().ok())
                        .unwrap_or_default();
                    let ansi = query
                        .get("ansi")
                        .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"));
                    let text = capture(m, &key, line_count(lines), ansi).await?;
                    json!({"machineId":node,"paneId":id,"text":text,"ansi":ansi})
                }
                (Method::POST, Some("keys" | "run")) => {
                    let args = body(req).await?;
                    if operation == Some("keys")
                        && m.keys_wake(&key, &encode_keys(&args.keys, &args.text)?)
                            .await?
                    {
                        return Ok(Json(json!({"ok":true})).into_response());
                    }
                    let launch = m.live_pane(&key).await?.instance_id;
                    if m.wakes_up(&launch) {
                        return Err(bad("its agent wakes up"));
                    }
                    if operation == Some("keys") {
                        let bytes = encode_keys(&args.keys, &args.text)?;
                        let (_hand, state) = m.hand(&launch).await?;
                        if state.is_some_and(|state| state != SleepState::Waking) {
                            return Err(bad("its agent falls asleep"));
                        }
                        let write = interaction::input(m, &key, &launch, &bytes);
                        m.write_keys(&launch, &bytes, write).await?;
                        json!({"ok":true})
                    } else {
                        if args.command.trim().is_empty() {
                            return Err(bad("command is required"));
                        }
                        run(m, &key, &launch, &args).await?
                    }
                }
                (Method::DELETE, None) => {
                    let _ = tokio::spawn(panes::close(m.clone(), key, false))
                        .await?
                        .map_err(|e| e.0)?;
                    json!({"ok":true,"target":id})
                }
                _ => return Err(bad("unknown pane operation")),
            }
        }
        _ => return Err(bad("unknown operation")),
    };
    Ok(Json(value).into_response())
}

/// Expand shortcut labels/ids/aliases (e.g. `"↑"`, `"↓"`, `"↵"`, `"alt_m"`)
/// into their `tmux_keys` sequences before encoding. Literal `text` is passed
/// through untouched.
pub(crate) fn encode_shortcut_keys(
    keys: &[String],
    text: &str,
    shortcuts: &[axon_providers::Shortcut],
) -> Result<Vec<u8>> {
    let names = keys
        .iter()
        .flat_map(|name| {
            shortcuts
                .iter()
                .find(|s| {
                    s.label == *name
                        || s.id == *name
                        || s.aliases.iter().any(|a| a.eq_ignore_ascii_case(name))
                })
                .map(|s| s.tmux_keys.clone())
                .unwrap_or_else(|| vec![name.clone()])
        })
        .collect::<Vec<_>>();
    encode_keys(&names, text)
}

pub(crate) fn encode_keys(keys: &[String], text: &str) -> Result<Vec<u8>> {
    let mut bytes = text.as_bytes().to_vec();
    for key in keys {
        let lower = key.to_ascii_lowercase();
        let sequence = match lower.as_str() {
            "enter" | "return" | "ret" | "cr" => "\r",
            "esc" | "escape" | "stop" => "\x1b",
            "space" => " ",
            "tab" => "\t",
            "btab" | "s-tab" | "shift+tab" | "shift-tab" => "\x1b[Z",
            "bspace" | "backspace" => "\x7f",
            "dc" | "delete" => "\x1b[3~",
            "insert" | "ic" => "\x1b[2~",
            "up" => "\x1b[A",
            "down" => "\x1b[B",
            "right" => "\x1b[C",
            "left" => "\x1b[D",
            "home" => "\x1b[H",
            "end" => "\x1b[F",
            "pageup" | "ppage" => "\x1b[5~",
            "pagedown" | "npage" => "\x1b[6~",
            _ if key.chars().count() == 1 => key,
            _ => {
                if let Some(c) = ["c-", "ctrl-", "ctrl+", "ctrl_"]
                    .iter()
                    .find_map(|p| lower.strip_prefix(p))
                    && c.len() == 1
                    && c.as_bytes()[0].is_ascii_alphabetic()
                {
                    bytes.push(c.as_bytes()[0] & 31);
                } else if let Some(c) = ["m-", "alt-", "alt+"]
                    .iter()
                    .find_map(|p| lower.strip_prefix(p))
                    && c.len() == 1
                {
                    bytes.push(27);
                    bytes.push(*key.as_bytes().last().context("empty meta key")?);
                } else {
                    return Err(bad("unsupported key"));
                }
                continue;
            }
        };
        bytes.extend_from_slice(sequence.as_bytes());
    }
    if bytes.is_empty() {
        return Err(bad("keys or text is required"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn named_keys_preserve_literals_and_reject_unknown_names() {
        let keys = ["A", "Enter", "M-m", "ctrl+c", "BTab", "Up", "Escape"].map(String::from);
        assert_eq!(
            encode_keys(&keys, "λ").unwrap(),
            "λA\r\x1bm\x03\x1b[Z\x1b[A\x1b".as_bytes()
        );
        assert!(encode_keys(&["unknown".into()], "").is_err());
        assert!(encode_keys(&[], "").is_err());
    }
}
