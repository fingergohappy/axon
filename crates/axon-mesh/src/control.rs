//! One set of control handlers for clients and authenticated, single-hop peers.
mod topology;
pub(crate) use topology::show_session;

use crate::{
    Api, Mesh,
    auth::Sender,
    headless::Caller,
    history,
    panes::{self, Create, Destination},
    search, templates, update,
};
use anyhow::Result;
use axon_dispatch::{
    DispatchService, Error, PersistService, PersistedAgentRow, ReadStateService, SessionService,
    WorkspaceTreeService,
    read_state::{Change, MetaPatch, validate_display_name},
};
use axon_mux::Mux;
use axon_proto::{
    address::{PaneKey, validate_id},
    layout::SplitAxis,
    topology::{
        CreateSessionRequest, CreateWindowRequest, DispatchEdge, DispatchesResponse, InterruptKind,
        InterruptRequest, MovePaneRequest, PaneProcess, PatchPaneRequest, PeekResponse,
        ProcessesResponse, RenameSessionRequest, TopologyResponse,
    },
    v2::DispatchStatus,
};
use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State},
    routing::{delete, get, patch, post, put},
};
use futures_util::future::join_all;
use http::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::time::timeout;

pub(super) fn routes() -> Router<Mesh> {
    Router::new()
        .route("/topology", get(topology))
        .route("/dispatches", get(dispatches))
        .route("/search", get(search::handle))
        .route("/history/sessions", get(history::handle))
        .route("/persisted", get(crate::persist::list))
        .route("/persisted/{key}", delete(crate::persist::remove))
        .route("/restore", post(crate::persist::restore))
        .route("/workers", get(crate::headless::list))
        .route("/machines/{host}/workers", post(crate::headless::create))
        .route(
            "/machines/{host}/templates",
            get(templates::list).post(templates::create),
        )
        .route(
            "/machines/{host}/templates/{id}",
            put(templates::replace).delete(templates::remove),
        )
        .route(
            "/machines/{host}/templates/{id}/start",
            post(templates::start),
        )
        .route(
            "/machines/{host}/update",
            get(update::show).post(update::start),
        )
        .route("/machines/{host}/sessions", post(create_session))
        .route(
            "/machines/{host}/sessions/{id}/windows",
            post(create_window),
        )
        .route("/machines/{host}/sessions/{id}", patch(rename_session))
        .route("/panes/{key}", patch(patch_pane).delete(panes::kill))
        .route(
            "/panes/{key}/split",
            post(panes::split).delete(panes::close_split),
        )
        .route("/panes/{key}/window", post(move_pane))
        .route("/panes/{key}/sleep", post(crate::sleep::put_to_sleep))
        .route("/panes/{key}/wake", post(crate::sleep::wake_up))
        .route(
            "/panes/{key}/unsent/seen",
            post(crate::sleep::unsent_is_seen),
        )
        .route(
            "/machines/{host}/sleep",
            get(crate::sleep::setting).post(crate::sleep::set),
        )
        .route("/panes/{key}/read", post(panes::read))
        .route("/panes/{key}/focus", post(focus))
        .route("/panes/{key}/interrupt", post(interrupt))
        .route("/panes/{key}/processes", get(processes))
        .route("/panes/{key}/early-end", get(early_end))
        .route("/panes/{key}/peek", get(peek))
        .route("/panes/{key}/queue/unknown", get(queue_unknown))
        .route("/panes/{key}/queue/resolve", post(queue_resolve))
}

type Peer = Option<Extension<Sender>>;

#[derive(Deserialize, Default)]
struct TopologyQuery {
    #[serde(default)]
    local: Option<String>,
}

async fn topology(
    State(m): State<Mesh>,
    peer: Peer,
    Query(query): Query<TopologyQuery>,
) -> Api<TopologyResponse> {
    let local_only = query
        .local
        .as_deref()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    Ok(Json(if peer.is_some() || local_only {
        m.local_topology().await?
    } else {
        m.aggregate_topology().await?
    }))
}

#[derive(Deserialize)]
struct DispatchesQuery {
    active: Option<bool>,
    limit: Option<usize>,
}

fn dispatch_status_rank(status: DispatchStatus) -> u8 {
    match status {
        DispatchStatus::Delivered => 5,
        DispatchStatus::Queued => 4,
        DispatchStatus::BlockedWaiting
        | DispatchStatus::PaneNotFound
        | DispatchStatus::RejectedSelf
        | DispatchStatus::PendingOwner => 3,
        DispatchStatus::Unknown => 2,
        DispatchStatus::PeerOffline => 1,
    }
}

fn merge_dispatch_edge(a: DispatchEdge, b: DispatchEdge) -> DispatchEdge {
    let rank_a = dispatch_status_rank(a.status);
    let rank_b = dispatch_status_rank(b.status);
    let status = if rank_a > rank_b || (rank_a == rank_b && a.updated_at >= b.updated_at) {
        a.status
    } else {
        b.status
    };
    DispatchEdge {
        dispatch_id: a.dispatch_id,
        sender_node_id: a.sender_node_id,
        sender_pane_key: a.sender_pane_key.or(b.sender_pane_key),
        target_pane_key: a.target_pane_key,
        headline: if !a.headline.is_empty() {
            a.headline
        } else {
            b.headline
        },
        channel_id: if !a.channel_id.is_empty() {
            a.channel_id
        } else {
            b.channel_id
        },
        round: a.round.or(b.round),
        status,
        watch_closed: a.watch_closed || b.watch_closed,
        created_at: a.created_at.min(b.created_at),
        updated_at: a.updated_at.max(b.updated_at),
    }
}

async fn dispatches(
    State(m): State<Mesh>,
    peer: Peer,
    Query(query): Query<DispatchesQuery>,
) -> Api<DispatchesResponse> {
    let active_only = query.active.unwrap_or(false);
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    if peer.is_some() {
        let edges = m
            .db(move |m| Ok(DispatchService::new(m.store.clone()).list_edges(active_only, limit)?))
            .await?;
        return Ok(Json(DispatchesResponse { dispatches: edges }));
    }
    // Fetch without active filter from local + peers so a watch_closed=1 on one side
    // overrides a stale watch_closed=0 on the other side before filtering.
    let fetch_limit = if active_only { 500 } else { limit };
    let local = m
        .db(move |m| Ok(DispatchService::new(m.store.clone()).list_edges(false, fetch_limit)?))
        .await?;
    let mut nodes: Vec<_> = m.peers.keys().cloned().collect();
    nodes.sort();
    let path = format!("/peer/v1/dispatches?active=false&limit={fetch_limit}");
    let remote = join_all(nodes.into_iter().map(|node| {
        let mesh = m.clone();
        let path = path.clone();
        async move {
            timeout(
                Duration::from_secs(3),
                mesh.get::<DispatchesResponse>(&node, &path),
            )
            .await
            .ok()
            .and_then(Result::ok)
            .map(|r| r.dispatches)
            .unwrap_or_default()
        }
    }))
    .await;
    let mut merged: HashMap<String, DispatchEdge> = HashMap::new();
    for edge in local.into_iter().chain(remote.into_iter().flatten()) {
        match merged.remove(&edge.dispatch_id) {
            Some(existing) => {
                merged.insert(
                    edge.dispatch_id.clone(),
                    merge_dispatch_edge(existing, edge),
                );
            }
            None => {
                merged.insert(edge.dispatch_id.clone(), edge);
            }
        }
    }
    let mut edges: Vec<DispatchEdge> = merged
        .into_values()
        .filter(|e| {
            !active_only
                || (!e.watch_closed
                    && matches!(e.status, DispatchStatus::Queued | DispatchStatus::Delivered))
        })
        .collect();
    edges.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.dispatch_id.cmp(&a.dispatch_id))
    });
    edges.truncate(limit);
    Ok(Json(DispatchesResponse { dispatches: edges }))
}

async fn create_session(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path(host): Path<String>,
    Json(req): Json<CreateSessionRequest>,
) -> Api<Value> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            m.post(&host, &format!("/peer/v1/machines/{host}/sessions"), &req)
                .await?,
        ));
    }
    let create = Create::window(req.window_name, req.command, req.cwd, req.parent_pane_key);
    Ok(Json(
        tokio::spawn(async move { m.spawn(create, Destination::Session(req.name)).await })
            .await??,
    ))
}

async fn create_window(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    Path((host, id)): Path<(String, String)>,
    Json(req): Json<CreateWindowRequest>,
) -> Api<Value> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    validate_id(&id)?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            m.post(
                &host,
                &format!("/peer/v1/machines/{host}/sessions/{id}/windows"),
                &req,
            )
            .await?,
        ));
    }
    let create = Create::window(req.name, req.command, req.cwd, req.parent_pane_key);
    Ok(Json(
        tokio::spawn(async move { m.spawn(create, Destination::Window(id)).await }).await??,
    ))
}

async fn rename_session(
    State(m): State<Mesh>,
    peer: Peer,
    Path((host, id)): Path<(String, String)>,
    Json(req): Json<RenameSessionRequest>,
) -> Api<Value> {
    validate_id(&id)?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            m.rpc(
                &host,
                Method::PATCH,
                &format!("/peer/v1/machines/{host}/sessions/{id}"),
                serde_json::to_vec(&req)?,
            )
            .await?,
        ));
    }
    Ok(Json(
        m.db(move |m| {
            WorkspaceTreeService::new(m.store.clone()).rename_session(&id, &req.name)?;
            Ok(json!({"sessionId":id,"name":req.name}))
        })
        .await?,
    ))
}

async fn patch_pane(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
    Json(req): Json<PatchPaneRequest>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.rpc(
                key.node_id(),
                Method::PATCH,
                &format!("/peer/v1/panes/{key}"),
                serde_json::to_vec(&req)?,
            )
            .await?,
        ));
    }
    if req == PatchPaneRequest::default() {
        return Err(Error::Invalid("empty pane patch").into());
    }
    let display_name = req
        .display_name
        .map(|raw| -> axon_dispatch::Result<_> {
            if raw.chars().any(char::is_control) {
                return Err(Error::Invalid("invalid display name"));
            }
            let name = raw.trim();
            if name.is_empty() {
                return Ok(None);
            }
            validate_display_name(name)?;
            Ok(Some(name.to_owned()))
        })
        .transpose()?;
    let window_name = req
        .window_name
        .as_deref()
        .map(panes::trimmed_name)
        .transpose()?
        .map(str::to_owned);
    let _guard = m.lifecycle.lock().await;
    if req.persisted == Some(true) && m.sleeper(&key).await?.is_some() {
        // How it was started is read from its process.
        return Err(Error::Conflict("the agent is asleep").into());
    }
    // If enabling persistence on a freshly opened Agent that hasn't emitted
    // a session record yet (or to capture live whitelisted launch config),
    // inspect the live foreground process outside the DB lock.
    let mut detected_agent: Option<(
        axon_proto::v1::ProviderId,
        String,
        Option<axon_providers::LaunchSpec>,
    )> = None;
    if req.persisted == Some(true)
        && let Ok(processes) = m.mux.inspect_pane_processes(key.pane_id()).await
        && let crate::workers::gate::Foreground::Agent(agent)
        | crate::workers::gate::Foreground::Busy(agent) =
            crate::workers::gate::foreground(&processes)
    {
        let pid = agent.pid;
        let agent_proc = processes.iter().find(|p| p.pid == pid);
        let launch_spec = m
            .inspect_live_launch(agent.provider_id, pid, agent_proc)
            .await;
        let cwd = tokio::task::spawn_blocking(move || crate::runtime::process_cwd(pid))
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        detected_agent = Some((agent.provider_id, cwd, launch_spec));
    }
    let result = m
        .db(move |m| {
            let pane = m.place(&key)?;
            let window = m.window(&key)?;
            let snapshot = WorkspaceTreeService::new(m.store.clone()).snapshot()?;
            let session_name = snapshot
                .sessions
                .iter()
                .find(|s| s.session_id == window.summary.session_id)
                .map(|s| s.name.clone())
                .unwrap_or_default();
            let active_session = SessionService::new(m.store.clone())
                .by_instance(pane.instance_id.as_str())?
                .filter(|r| r.active);
            let persist_target = if req.persisted == Some(true) {
                if let Some(record) = active_session {
                    let live_spec = detected_agent
                        .as_ref()
                        .filter(|(prov, _, _)| *prov == record.session.provider)
                        .and_then(|(_, _, spec)| spec.clone());
                    Some((
                        record.session.provider,
                        record.native_session_id,
                        record.session.cwd,
                        live_spec,
                    ))
                } else if let Some((provider, cwd, live_spec)) = detected_agent {
                    Some((provider, String::new(), cwd, live_spec))
                } else {
                    return Err(Error::Conflict("only agent panes can be persisted").into());
                }
            } else {
                None
            };

            let metadata = ReadStateService::new(m.store.clone());
            let current = metadata.get(&key)?;
            let patch = MetaPatch {
                pinned: req.pinned.map(|value| Change {
                    expected_version: current.pin_version,
                    value,
                }),
                custom_name: display_name.map(|value| Change {
                    expected_version: current.name_version,
                    value,
                }),
                persisted: req.persisted.map(|value| Change {
                    expected_version: current.persist_version,
                    value,
                }),
            };
            let rename = window_name
                .as_deref()
                .map(|name| (window.summary.window_id.as_str(), window.revision, name));
            let (updated, window_name) = metadata.patch_and_describe(&key, patch, rename)?;
            let persist = PersistService::new(m.store.clone());
            let has_conversation = (persist_target.as_ref()).map(|(_, id, _, _)| !id.is_empty());
            if let Some((provider, native_session_id, cwd, live_spec)) = persist_target {
                let latest_window = m.window(&key)?;
                let existing = persist.get(&key)?;
                let (launch_env, launch_args) = match live_spec {
                    Some(spec) => (spec.env, spec.args),
                    None => existing
                        .filter(|row| row.provider == provider)
                        .map(|row| (row.launch_env, row.launch_args))
                        .unwrap_or_default(),
                };
                persist.upsert(&PersistedAgentRow {
                    pane_key: key.clone(),
                    instance_id: pane.instance_id.as_str().to_owned(),
                    boot_id: pane.boot_id.unwrap_or_else(axon_mux::boot_id),
                    session_id: latest_window.summary.session_id.clone(),
                    session_name,
                    window_id: latest_window.summary.window_id.clone(),
                    window_name: latest_window.summary.window_name.clone(),
                    window_index: latest_window.summary.window_index,
                    split_tree_json: serde_json::to_string(&latest_window.summary.split_tree)?,
                    display_name: updated.custom_name.clone().unwrap_or_default(),
                    pinned: updated.pinned,
                    provider,
                    native_session_id,
                    cwd,
                    pending_restore: false,
                    updated_at: 0,
                    restored_at: 0,
                    restore_failed: false,
                    launch_env,
                    launch_args,
                    restore_error: String::new(),
                })?;
            } else if req.persisted == Some(false) {
                persist.clear_for_pane(&key)?;
            }
            let mut answer = json!({
                "paneKey":key,
                "windowName":window_name,
                "displayName":updated.custom_name.unwrap_or_default(),
                "pinned":updated.pinned,
                "persisted":updated.persisted
            });
            if let Some(has_conversation) = has_conversation {
                answer["hasConversation"] = has_conversation.into();
            }
            Ok(answer)
        })
        .await?;
    Ok(Json(result))
}

async fn focus(State(m): State<Mesh>, peer: Peer, Path(key): Path<PaneKey>) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(
                key.node_id(),
                &format!("/peer/v1/panes/{key}/focus"),
                &json!({}),
            )
            .await?,
        ));
    }
    Ok(Json(
        m.db(move |m| {
            let window = m.window(&key)?;
            Ok(json!(
                WorkspaceTreeService::new(m.store.clone()).focus_pane(
                    &window.summary.window_id,
                    window.revision,
                    key.pane_id()
                )?
            ))
        })
        .await?,
    ))
}

async fn move_pane(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
    Json(req): Json<MovePaneRequest>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(key.node_id(), &format!("/peer/v1/panes/{key}/window"), &req)
                .await?,
        ));
    }
    let requested = req
        .window_name
        .as_deref()
        .map(panes::trimmed_name)
        .transpose()?
        .map(str::to_owned);
    // Creation and close read the window before they write it.
    let _guard = m.lifecycle.lock().await;
    Ok(Json(
        m.db(move |m| {
            let source = m.window(&key)?;
            let tree = WorkspaceTreeService::new(m.store.clone());
            let from = (source.summary.window_id.as_str(), source.revision);
            if let Some(id) = &req.window_id {
                if requested.is_some() {
                    return Err(Error::Conflict("choose a window or name a new one").into());
                }
                if id == from.0 {
                    return Err(Error::Conflict("pane is already in this window").into());
                }
            }
            if source.summary.split_tree.pane_ids().len() == 1 {
                return Err(Error::Conflict("pane is not in a split").into());
            }
            let window = if let Some(id) = &req.window_id {
                let find = || -> Result<_> {
                    tree.snapshot()?
                        .windows
                        .into_iter()
                        .find(|w| w.summary.window_id == *id)
                        .ok_or_else(|| Error::NotFound.into())
                };
                let dest = find()?;
                tree.move_pane(
                    from,
                    (id, dest.revision),
                    key.pane_id(),
                    &dest.summary.active_pane_id,
                    SplitAxis::Horizontal,
                    0.5,
                )?;
                find()?
            } else {
                let name = match requested {
                    Some(name) => name,
                    None => ReadStateService::new(m.store.clone())
                        .get(&key)?
                        .custom_name
                        .unwrap_or_else(|| source.summary.window_name.clone()),
                };
                tree.break_pane(
                    from,
                    key.pane_id(),
                    &uuid::Uuid::new_v4().to_string(),
                    &name,
                )?
            };
            let mut value = json!(window);
            value["paneKey"] = json!(key);
            Ok(value)
        })
        .await?,
    ))
}

impl Mesh {
    // The physical APIs below address a shim by pane ID. Fence replacement
    // with the lifecycle lock and verify that the instance still matches.
    pub(crate) async fn checked_pid(&self, key: &PaneKey) -> Result<u32> {
        let pane = self.live_pane(key).await?;
        if self.mux.observe_gate(key.pane_id()).await?.instance_id != pane.instance_id {
            return Err(Error::Conflict("stale pane instance").into());
        }
        pane.child_pid.ok_or_else(|| Error::NotFound.into())
    }
}

async fn interrupt(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
    Json(req): Json<InterruptRequest>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(
                key.node_id(),
                &format!("/peer/v1/panes/{key}/interrupt"),
                &req,
            )
            .await?,
        ));
    }
    if m.sleeper(&key).await?.is_some() {
        // There is nothing to stop, and while it starts this would end it.
        return Err(Error::Conflict("the agent is asleep").into());
    }
    if req.kind == InterruptKind::Esc {
        let instance = m.live_pane(&key).await?.instance_id;
        let _hand = m.hand_awake(&instance).await?;
        let esc = m.esc_key(&key, &instance).await;
        if !m.refuse_request(&esc).await? {
            m.press_esc_key(&esc).await?;
        }
        return Ok(Json(json!({"ok":true})));
    }
    let _guard = m.lifecycle.lock().await;
    m.checked_pid(&key).await?;
    let instance = m.live_pane(&key).await?.instance_id;
    let _hand = m.hand_awake(&instance).await?;
    let write = m
        .mux
        .send_interrupt(key.pane_id(), axon_mux::InterruptKind::CtrlC);
    m.write_keys(&instance, b"\x03", write).await?;
    Ok(Json(json!({"ok":true})))
}

/// Waits a moment for the program of a new pane to end. Null if it goes on.
async fn early_end(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
) -> Api<Option<axon_mux::Ending>> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.get(key.node_id(), &format!("/peer/v1/panes/{key}/early-end"))
                .await?,
        ));
    }
    let of_key = key.clone();
    let instance = m
        .db(move |m| {
            // It may have ended already.
            Ok(WorkspaceTreeService::new(m.store.clone()).last_instance(&of_key)?)
        })
        .await?;
    let until = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        let ending = m.mux.ending(key.pane_id(), &instance);
        if ending.is_some() || tokio::time::Instant::now() > until {
            return Ok(Json(ending));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn processes(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
) -> Api<ProcessesResponse> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.get(key.node_id(), &format!("/peer/v1/panes/{key}/processes"))
                .await?,
        ));
    }
    let _guard = m.lifecycle.lock().await;
    let pane_pid = m.checked_pid(&key).await?;
    let rows = m.mux.inspect_pane_processes(key.pane_id()).await?;
    let pane_tty = rows
        .iter()
        .find(|p| p.pid == pane_pid)
        .map(|p| p.tty.clone())
        .unwrap_or_default();
    let processes = rows
        .into_iter()
        .map(|p| PaneProcess {
            pid: p.pid,
            ppid: p.ppid,
            stat: p.stat,
            comm: p.comm,
            args: p.args,
        })
        .collect();
    Ok(Json(ProcessesResponse {
        pane_pid,
        pane_tty,
        processes,
    }))
}

#[derive(Deserialize)]
struct Peek {
    lines: Option<usize>,
    ansi: Option<u8>,
}

async fn peek(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
    Query(query): Query<Peek>,
) -> Api<PeekResponse> {
    let lines = query.lines.unwrap_or(40);
    let ansi = query.ansi.unwrap_or(0);
    if !(1..=2000).contains(&lines) || ansi > 1 {
        return Err(Error::Invalid("invalid lines or ansi").into());
    }
    if key.is_worker() && !m.remote_host(peer.clone(), key.node_id())? {
        return Ok(Json(m.peek_worker(key, lines).await?));
    }
    if key.is_worker() || m.remote(peer, &key)? {
        return Ok(Json(
            m.get(
                key.node_id(),
                &format!("/peer/v1/panes/{key}/peek?lines={lines}&ansi={ansi}"),
            )
            .await?,
        ));
    }
    if let Some(text) = m.last_screen(&key, lines, ansi == 1).await? {
        return Ok(Json(PeekResponse { text }));
    }
    let _guard = m.lifecycle.lock().await;
    m.checked_pid(&key).await?;
    let text = m.mux.peek_capture(key.pane_id(), lines, ansi == 1).await?;
    Ok(Json(PeekResponse { text }))
}

async fn queue_unknown(State(m): State<Mesh>, peer: Peer, Path(key): Path<PaneKey>) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.get(
                key.node_id(),
                &format!("/peer/v1/panes/{key}/queue/unknown"),
            )
            .await?,
        ));
    }
    let body = m
        .db(move |m| {
            let mut items = Vec::new();
            for claim in DispatchService::new(m.store.clone()).unknown(&key)? {
                let item = claim.item();
                match &item.delivery {
                    axon_dispatch::dispatch::Delivery::Dispatch(req) => {
                        items.push(json!({
                            "kind": "dispatch",
                            "itemId": item.id,
                            "dispatchId": req.dispatch_id,
                            "instanceId": item.instance_id,
                            "headline": req.headline,
                        }));
                    }
                    axon_dispatch::dispatch::Delivery::Prompt(prompt) => {
                        items.push(json!({
                            "kind": "prompt",
                            "itemId": item.id,
                            "instanceId": item.instance_id,
                            "text": prompt.text,
                        }));
                    }
                }
            }
            for alert in
                axon_dispatch::WatchdogService::new(m.store.clone()).quarantined_for_pane(&key)?
            {
                items.push(json!({
                    "kind": "alert",
                    "dispatchId": alert.alert.dispatch_id,
                    "alertKind": alert.alert.kind,
                    "instanceId": alert.sender_instance,
                    "attempts": alert.attempts,
                }));
            }
            Ok(json!({
                "paneKey": key,
                "items": items,
            }))
        })
        .await?;
    Ok(Json(body))
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct QueueResolveRequest {
    action: String,
    #[serde(default)]
    item_id: Option<i64>,
    #[serde(default)]
    dispatch_id: Option<String>,
    #[serde(default)]
    alert_kind: Option<axon_proto::v2::WatchdogAlertKind>,
    #[serde(default)]
    all: bool,
}

async fn queue_resolve(
    State(m): State<Mesh>,
    peer: Peer,
    Path(key): Path<PaneKey>,
    Json(req): Json<QueueResolveRequest>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(
                key.node_id(),
                &format!("/peer/v1/panes/{key}/queue/resolve"),
                &req,
            )
            .await?,
        ));
    }
    let delivered = match req.action.as_str() {
        "delivered" => true,
        "discard" => false,
        _ => return Err(Error::Invalid("action must be 'delivered' or 'discard'").into()),
    };
    if !req.all && req.item_id.is_none() && req.dispatch_id.is_none() {
        return Err(Error::Invalid("supply itemId, dispatchId, or all=true").into());
    }
    if let Some(id) = &req.dispatch_id {
        validate_id(id)?;
    }
    let pane_key = key.clone();
    let (resolved, remaining, wake_heartbeat) = m
        .db(move |m| {
            let now = chrono::Utc::now().timestamp();
            let dispatch = DispatchService::new(m.store.clone());
            let watchdog = axon_dispatch::WatchdogService::new(m.store.clone());
            let mut resolved = 0usize;
            let mut wake_heartbeat = false;

            for claim in dispatch.unknown(&pane_key)? {
                let item = claim.item();
                let matches = req.all
                    || req.item_id.is_some_and(|id| id == item.id)
                    || (req.alert_kind.is_none()
                        && req.dispatch_id.as_deref().is_some_and(|did| {
                            matches!(
                                &item.delivery,
                                axon_dispatch::dispatch::Delivery::Dispatch(d) if d.dispatch_id == did
                            )
                        }));
                if !matches {
                    continue;
                }
                if let axon_dispatch::dispatch::Delivery::Dispatch(d) = &item.delivery
                    && d.sender_node_id != m.store.owner()
                {
                    wake_heartbeat = true;
                }
                if delivered {
                    dispatch.reconcile_unknown(
                        &claim,
                        axon_dispatch::dispatch::WriteOutcome::Delivered,
                        now,
                    )?;
                } else {
                    dispatch.discard_unknown(&claim, now)?;
                }
                resolved += 1;
            }

            if req.item_id.is_none() {
                for alert in watchdog.quarantined_for_pane(&pane_key)? {
                    let matches = req.all
                        || (req
                            .dispatch_id
                            .as_deref()
                            .is_some_and(|did| did == alert.alert.dispatch_id)
                            && req
                                .alert_kind
                                .is_none_or(|k| k == alert.alert.kind));
                    if !matches {
                        continue;
                    }
                    if alert.alert.pane_key.node_id() != m.store.owner() {
                        wake_heartbeat = true;
                    }
                    watchdog.resolve_in_flight(
                        &alert.alert.dispatch_id,
                        alert.alert.kind,
                        delivered,
                        now,
                    )?;
                    resolved += 1;
                }
            }

            let remaining =
                dispatch.unknown(&pane_key)?.len() + watchdog.quarantined_for_pane(&pane_key)?.len();
            if resolved > 0 {
                let _ = m.prune_dispatches_in_db();
            }
            Ok((resolved, remaining, wake_heartbeat))
        })
        .await?;
    if resolved > 0 {
        m.notify.notify_one();
        if wake_heartbeat {
            m.heartbeat_wake.notify_one();
        }
    }
    Ok(Json(json!({
        "paneKey": key,
        "resolved": resolved,
        "remaining": remaining,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;

    #[test]
    fn merge_dispatch_edge_deduplicates_sender_and_target_copies() {
        let t1 = DateTime::from_timestamp(100, 0).unwrap();
        let t2 = DateTime::from_timestamp(120, 0).unwrap();
        let sender_copy = DispatchEdge {
            dispatch_id: "d-1".into(),
            sender_node_id: "ffl".into(),
            sender_pane_key: Some("ffl:p-lead".parse().unwrap()),
            target_pane_key: "mini:p-worker".parse().unwrap(),
            headline: "review".into(),
            channel_id: "ffl/task-1".into(),
            round: Some(1),
            status: DispatchStatus::Queued,
            watch_closed: false,
            created_at: t1,
            updated_at: t1,
        };
        let target_copy = DispatchEdge {
            dispatch_id: "d-1".into(),
            sender_node_id: "ffl".into(),
            sender_pane_key: None,
            target_pane_key: "mini:p-worker".parse().unwrap(),
            headline: String::new(),
            channel_id: "ffl/task-1".into(),
            round: None,
            status: DispatchStatus::Delivered,
            watch_closed: true,
            created_at: t2,
            updated_at: t2,
        };
        let merged = merge_dispatch_edge(sender_copy, target_copy);
        assert_eq!(merged.status, DispatchStatus::Delivered);
        assert!(merged.watch_closed);
        assert_eq!(merged.created_at, t1);
        assert_eq!(merged.updated_at, t2);
        assert_eq!(merged.sender_pane_key, Some("ffl:p-lead".parse().unwrap()));
        assert_eq!(merged.headline, "review");
        assert_eq!(merged.round, Some(1));
    }
}
