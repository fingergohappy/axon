//! Peer handlers do not forward. The replying node owns both retries.
use crate::{Api, Mesh, auth::Sender, origins::Origin};
use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    DispatchService, Error, OutboxService, WatchdogService, outbox::PendingReply,
    watchdog::ReplyConfirmation,
};
use axon_proto::{
    address::{ChannelId, PaneKey},
    auth::sha256_hex,
    v2::{
        ChannelAppendRequest, ChannelMeta, DispatchDeliveryMode, DispatchReceipt, DispatchRequest,
        DispatchStatus as Status, WatchdogPushEvent,
    },
    words,
};
use axum::{
    Extension, Json,
    extract::{Path, State},
};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

/// Dispatch and reply-notice RPCs run gate sampling (up to 3s) plus the
/// delivery wait loop (up to 1.5s) on the remote peer, so each attempt needs
/// more budget than a brief jitter while 3 total attempts stay under the 35s
/// CLI client timeout.
const DISPATCH_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const DISPATCH_RETRY_DELAYS: [Duration; 2] =
    [Duration::from_millis(300), Duration::from_millis(700)];
const APPEND_RETRY_DELAYS: [Duration; 1] = [Duration::from_millis(250)];

const UNMATCHED_LATE_REPLY: &str = "unmatched dispatch for late reply";

#[derive(Debug)]
pub(crate) struct ExternalEditConflict(String);

impl std::fmt::Display for ExternalEditConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ExternalEditConflict {}

/// Says which document is not there, in the words of the caller, who may be on
/// another node.
fn no_doc(error: Error, which: &str) -> anyhow::Error {
    let is_missing = matches!(error, Error::NotFound);
    let error = anyhow::Error::from(error);
    match is_missing {
        true => error.context(format!("no such document: {which}")),
        false => error,
    }
}

fn is_retryable_transport_error(err: &anyhow::Error) -> bool {
    crate::auth::peer_http_status(err).is_none()
        && err
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|e| e.status().is_none())
}

fn is_pre_connect_error(err: &anyhow::Error) -> bool {
    crate::auth::peer_http_status(err).is_none()
        && err
            .downcast_ref::<reqwest::Error>()
            .is_none_or(|e| e.is_connect())
}

async fn retry_dispatch_transport<T, F, Fut>(
    node: &str,
    id: &str,
    delays: &[Duration],
    mut op: F,
) -> std::result::Result<T, (anyhow::Error, bool)>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = 0usize;
    let mut all_connect = true;
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) => {
                all_connect &= is_pre_connect_error(&err);
                if attempt < delays.len() && is_retryable_transport_error(&err) {
                    let delay = delays[attempt];
                    attempt += 1;
                    tracing::warn!(
                        node,
                        id,
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        error = %err,
                        "peer dispatch transport error; retrying"
                    );
                    tokio::time::sleep(delay).await;
                } else {
                    return Err((err, all_connect));
                }
            }
        }
    }
}

async fn retry_transport<T, F, Fut>(
    op_name: &'static str,
    node: &str,
    id: &str,
    delays: &[Duration],
    mut op: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = 0usize;
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) if attempt < delays.len() && is_retryable_transport_error(&err) => {
                let delay = delays[attempt];
                attempt += 1;
                tracing::warn!(
                    node,
                    id,
                    attempt,
                    delay_ms = delay.as_millis() as u64,
                    error = %err,
                    "{op_name} transport error; retrying"
                );
                tokio::time::sleep(delay).await;
            }
            Err(err) => return Err(err),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Create {
    doc_path: String,
    task: Option<String>,
}
pub(super) async fn create(State(m): State<Mesh>, Json(req): Json<Create>) -> Api<ChannelMeta> {
    Ok(Json(
        m.db(move |m| {
            Ok(match req.task {
                Some(task) => m.channels.create(req.doc_path, &task)?,
                None => {
                    let path = req.doc_path.clone();
                    m.channels
                        .register(req.doc_path)
                        .map_err(|e| no_doc(e, &path))?
                }
            })
        })
        .await?,
    ))
}
fn channel(m: &Mesh, path: (String, String), peer: Option<Extension<Sender>>) -> Result<ChannelId> {
    let id = ChannelId::new(path.0, path.1)?;
    if peer.is_some() && id.owner_node_id() != m.store.owner() {
        return Err(Error::Forbidden.into());
    }
    Ok(id)
}
pub(super) async fn read(
    State(m): State<Mesh>,
    Path(path): Path<(String, String)>,
    peer: Option<Extension<Sender>>,
) -> Api<String> {
    let id = channel(&m, path, peer)?;
    Ok(Json(if id.owner_node_id() == m.store.owner() {
        m.db(move |m| m.channels.read(&id).map_err(|e| no_doc(e, &id.to_string())))
            .await?
    } else {
        m.get(id.owner_node_id(), &format!("/peer/v1/channels/{id}"))
            .await?
    }))
}
pub(super) async fn append(
    State(m): State<Mesh>,
    Path(path): Path<(String, String)>,
    peer: Option<Extension<Sender>>,
    Json(req): Json<ChannelAppendRequest>,
) -> Api<Value> {
    let id = channel(&m, path, peer)?;
    m.append(&id, &req).await?;
    Ok(Json(json!({"ok":true})))
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AcceptPath {
    doc_path: Option<String>,
    channel_id: Option<ChannelId>,
}
pub(super) async fn accept(
    State(m): State<Mesh>,
    Path(path): Path<(String, String)>,
    peer: Option<Extension<Sender>>,
) -> Api<ChannelMeta> {
    let id = channel(&m, path, peer)?;
    let meta = if id.owner_node_id() == m.store.owner() {
        let meta = m
            .db(move |m| {
                let meta = m.channels.accept_external_edit(&id);
                meta.map_err(|e| no_doc(e, &id.to_string()))
            })
            .await?;
        m.outbox_wake.notify_one();
        meta
    } else {
        m.post(
            id.owner_node_id(),
            &format!("/peer/v1/channels/{id}/accept"),
            &json!({}),
        )
        .await?
    };
    Ok(Json(meta))
}
pub(super) async fn accept_by_path(
    State(m): State<Mesh>,
    Json(req): Json<AcceptPath>,
) -> Api<ChannelMeta> {
    let meta = match (req.channel_id, req.doc_path) {
        (Some(id), None) => {
            if id.owner_node_id() == m.store.owner() {
                let meta = m
                    .db(move |m| {
                        let meta = m.channels.accept_external_edit(&id);
                        meta.map_err(|e| no_doc(e, &id.to_string()))
                    })
                    .await?;
                m.outbox_wake.notify_one();
                meta
            } else {
                m.post(
                    id.owner_node_id(),
                    &format!("/peer/v1/channels/{id}/accept"),
                    &json!({}),
                )
                .await?
            }
        }
        (None, Some(path)) => {
            let meta = m
                .db(move |m| {
                    let meta = m.channels.accept_external_edit_by_path(&path);
                    meta.map_err(|e| no_doc(e, &path))
                })
                .await?;
            m.outbox_wake.notify_one();
            meta
        }
        _ => return Err(Error::Invalid("expected channelId or docPath").into()),
    };
    Ok(Json(meta))
}
pub(super) async fn push(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(push): Json<WatchdogPushEvent>,
) -> Api<Value> {
    let node_first = node.clone();
    let push_first = push.clone();
    let first = m
        .db(move |m| m.origins().receive_push(&node_first, &push_first))
        .await;
    if let Err(err) = first {
        // If the target peer restored a persisted pane onto a new instance_id
        // before the next heartbeat, verify the new instance against the peer's
        // own authenticated snapshot/receipt before migrating (#61).
        let mismatch = err
            .downcast_ref::<axon_dispatch::Error>()
            .is_some_and(|e| matches!(e, axon_dispatch::Error::Conflict(_)));
        if mismatch {
            let dispatch_id = push.alert.dispatch_id.clone();
            let pane_key = push.alert.pane_key.clone();
            let new_inst = push.instance_id.clone();
            let node_check = node.clone();
            let stored_old = m
                .db(move |m| {
                    let svc = DispatchService::new(m.store.clone());
                    let Ok(rec) = svc.receipt(&dispatch_id) else {
                        return Ok(None);
                    };
                    if rec
                        .target_instance_id
                        .as_ref()
                        .is_some_and(|old| old != &new_inst)
                        && pane_key.node_id() == node_check
                        && matches!(rec.status, Status::Queued | Status::Delivered)
                    {
                        Ok(rec.target_instance_id)
                    } else {
                        Ok(None)
                    }
                })
                .await?;
            if let Some(old_inst) = stored_old {
                let mut verified = false;
                if let Ok(view) = m.fetch_view(&node).await
                    && let Some(panes) = view["snapshot"]["workspace"]["paneInstances"].as_array()
                {
                    let pane_str = push.alert.pane_key.to_string();
                    verified = panes.iter().any(|p| {
                        p["lifecycleState"].as_str() != Some("exited")
                            && p["paneKey"].as_str() == Some(pane_str.as_str())
                            && p["instanceId"].as_str() == Some(push.instance_id.as_str())
                    });
                }
                if !verified {
                    let path = format!("/peer/v1/receipts?ids={}", push.alert.dispatch_id);
                    if let Ok(list) = m
                        .get::<Vec<(DispatchRequest, DispatchReceipt)>>(&node, &path)
                        .await
                    {
                        verified = list.iter().any(|(req, rec)| {
                            req.dispatch_id == push.alert.dispatch_id
                                && req.target == push.alert.pane_key
                                && rec.target_instance_id.as_ref() == Some(&push.instance_id)
                        });
                    }
                }
                if verified {
                    let node_retry = node.clone();
                    let push_retry = push.clone();
                    m.db(move |m| {
                        let _ = DispatchService::new(m.store.clone())
                            .migrate_remote_target_instance(
                                &push_retry.alert.dispatch_id,
                                &old_inst,
                                &push_retry.instance_id,
                                Utc::now().timestamp(),
                            )?;
                        m.origins().receive_push(&node_retry, &push_retry)
                    })
                    .await?;
                    m.notify.notify_one();
                    return Ok(Json(json!({"ok":true})));
                }
            }
        }
        return Err(err.into());
    }
    m.notify.notify_one();
    Ok(Json(json!({"ok":true})))
}
#[derive(Serialize, Deserialize)]
pub(super) struct PeerReceipt {
    #[serde(flatten)]
    receipt: DispatchReceipt,
    #[serde(rename = "bootId", default)]
    boot_id: String,
}
pub(super) async fn receive(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(req): Json<DispatchRequest>,
) -> Api<PeerReceipt> {
    req.validate_for_peer()?;
    if req.sender_node_id != node || req.dispatch_id.starts_with("reply-") {
        return Err(Error::Forbidden.into());
    }
    Ok(Json(PeerReceipt {
        receipt: m.submit(&req).await?,
        boot_id: axon_mux::boot_id(),
    }))
}
pub(super) async fn dispatch(
    State(m): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(mut req): Json<DispatchRequest>,
) -> Api<DispatchReceipt> {
    if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) {
        return Err(Error::Forbidden.into());
    }
    let caller_pid = peer.and_then(|Extension(c)| c.0.pid);
    // Serialize only calls sharing a dispatch UUID. Otherwise two concurrent
    // submissions could both reach different targets before either receipt
    // has been committed. Never hold a connection or SQLite lock over RPC.
    let lock = {
        let mut locks = m.dispatch_locks.lock().unwrap();
        locks.retain(|_, weak| weak.strong_count() > 0);
        let weak = locks.entry(req.dispatch_id.clone()).or_default();
        let lock = weak.upgrade().unwrap_or_default();
        *weak = std::sync::Arc::downgrade(&lock);
        lock
    };
    let _guard = lock.lock().await;
    let _in_flight = m.track_in_flight_dispatch(req.dispatch_id.clone());
    let (req, sender, is_proven, old) = m
        .db(move |m| {
            let mut is_proven = false;
            if let Some(pid) = caller_pid
                && let Some(pane) = m.caller_pane_sync(pid, false)?
            {
                req.sender_pane_key = Some(pane.pane_key);
                is_proven = true;
            } else if req.sender_pane_key.as_ref().is_some_and(PaneKey::is_worker)
                || caller_pid
                    .map(|pid| m.caller_is_worker(pid))
                    .transpose()?
                    .unwrap_or(false)
            {
                anyhow::bail!(
                    "a headless worker cannot dispatch: it has no terminal to receive the reply. End the turn with QUESTION: and let the lead dispatch"
                );
            }
            let channel = req.channel_id.as_ref().map(ToString::to_string);
            let path = req.doc_path.clone().or(channel).unwrap_or_default();
            let req = m.channels.prepare_dispatch(req);
            let req = req.map_err(|e| no_doc(e, &path))?;
            let service = DispatchService::new(m.store.clone());
            // Check the stored fingerprint before forwarding any retry.
            let old = if req.target.node_id() != m.store.owner() {
                match service.receipt(&req.dispatch_id) {
                    Ok(previous) => Some(service.record_remote(&req, &previous, now())?),
                    Err(Error::NotFound) => None,
                    Err(e) => return Err(e.into()),
                }
            } else {
                None
            };
            let sender = if old.is_none() {
                req.sender_pane_key
                    .as_ref()
                    .map(|key| m.lookup(key).map(|p| p.instance_id))
                    .transpose()?
            } else {
                None
            };
            // Persist remote dispatches BEFORE the first RPC attempt so a crash
            // or lost response never leaves an untracked remote execution.
            if req.target.node_id() != m.store.owner() && old.is_none() {
                let pending = DispatchReceipt {
                    dispatch_id: req.dispatch_id.clone(),
                    status: Status::Unknown,
                    target_instance_id: None,
                    target_gate: None,
                    moves: 0,
                };
                m.origins().record(
                    &req,
                    &pending,
                    Some(Origin {
                        sender: sender.clone(),
                        is_proven,
                        boot_id: String::new(),
                    }),
                )?;
            }
            Ok((req, sender, is_proven, old))
        })
        .await?;
    let node = req.target.node_id();
    let (worker, host) = (req.target.is_worker(), node.to_owned());
    let result = if node == m.store.owner() {
        let result = m.submit(&req).await?;
        if let Some(sender) = sender
            && matches!(result.status, Status::Queued | Status::Delivered)
        {
            m.db(move |m| {
                let watchdog = WatchdogService::new(m.store.clone());
                watchdog.watch_sender(&req.dispatch_id, &sender)?;
                if is_proven {
                    watchdog.prove_sender(&req.dispatch_id)?;
                }
                Ok(())
            })
            .await?;
        }
        result
    } else {
        match retry_dispatch_transport(node, &req.dispatch_id, &DISPATCH_RETRY_DELAYS, || {
            m.post_with_timeout::<PeerReceipt>(
                node,
                "/peer/v1/dispatch",
                &req,
                DISPATCH_RPC_TIMEOUT,
            )
        })
        .await
        {
            Ok(r) => {
                m.db(move |m| {
                    m.origins().hear(
                        req.target.node_id(),
                        &req,
                        &r.receipt,
                        (!r.boot_id.is_empty()).then_some(r.boot_id.as_str()),
                    )
                })
                .await?
            }
            Err((e, _)) if crate::auth::peer_http_status(&e).is_some() => {
                if old.is_none()
                    && crate::auth::peer_http_status(&e).is_some_and(|s| s.is_client_error())
                {
                    let id = req.dispatch_id.clone();
                    let _ = m
                        .db(move |m| {
                            let _ = DispatchService::new(m.store.clone())
                                .abort_unreached_remote(&id)?;
                            m.origins().remove(&id);
                            Ok(())
                        })
                        .await;
                }
                return Err(if worker {
                    crate::headless::explain_peer(&host, "headless workers", e).into()
                } else {
                    e.into()
                });
            }
            Err(_) if old.is_some() => return Ok(Json(old.unwrap())),
            Err((e, all_connect)) => {
                // Only treat as peer_offline when EVERY attempt failed before connecting.
                // Any post-connect failure keeps the pre-persisted `unknown` row & origin
                // journal for reconciliation.
                tracing::warn!(
                    node,
                    dispatch = %req.dispatch_id,
                    offline = all_connect,
                    error = %e,
                    "peer dispatch RPC failed"
                );
                if all_connect {
                    let id = req.dispatch_id.clone();
                    m.db(move |m| {
                        let _ =
                            DispatchService::new(m.store.clone()).abort_unreached_remote(&id)?;
                        m.origins().remove(&id);
                        Ok(())
                    })
                    .await?;
                    return Ok(Json(DispatchReceipt {
                        dispatch_id: req.dispatch_id,
                        status: Status::PeerOffline,
                        target_instance_id: None,
                        target_gate: None,
                        moves: 0,
                    }));
                }
                DispatchReceipt {
                    dispatch_id: req.dispatch_id,
                    status: Status::Unknown,
                    target_instance_id: None,
                    target_gate: None,
                    moves: 0,
                }
            }
        }
    };
    Ok(Json(result))
}

fn now() -> i64 {
    Utc::now().timestamp()
}

#[derive(serde::Deserialize, Default)]
pub(super) struct ReceiptQuery {
    #[serde(default)]
    ids: Option<String>,
}

const HEADER_RECEIPTS_ALL_STATES: &str = "x-axon-receipts-all-states";
const HEADER_RECEIPTS_PRUNED: &str = "x-axon-receipts-pruned";
const HEADER_RECEIPTS_PROVEN_SINCE: &str = "x-axon-receipts-proven-since";
const STALE_UNKNOWN_NOTIFY_MAX_AGE_SECS: i64 = 3600;
const RECEIPT_PROOF_CLOCK_SKEW_SECS: i64 = 60;

type Updates = Vec<(DispatchRequest, DispatchReceipt)>;
pub(super) async fn receipts(
    State(m): State<Mesh>,
    Extension(Sender(peer)): Extension<Sender>,
    axum::extract::Query(query): axum::extract::Query<ReceiptQuery>,
) -> std::result::Result<(http::HeaderMap, Json<Updates>), crate::ApiError> {
    let filter: Option<Vec<String>> = query.ids.map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .take(200)
            .map(str::to_owned)
            .collect()
    });
    let all_states = filter.is_some();
    let (list, pruned_hits, proven_since) = m
        .db(move |m| {
            let svc = DispatchService::new(m.store.clone());
            let list = svc.settled_receipts_for_sender(&peer, filter.as_deref())?;
            let (pruned_hits, proven_since) = match &filter {
                Some(ids) => svc.pruned_receipt_proof(ids)?,
                None => (Vec::new(), 0),
            };
            Ok((list, pruned_hits, proven_since))
        })
        .await?;
    let mut headers = http::HeaderMap::new();
    if all_states {
        headers.insert(
            http::HeaderName::from_static(HEADER_RECEIPTS_ALL_STATES),
            http::HeaderValue::from_static("1"),
        );
        if let Ok(val) = http::HeaderValue::from_str(&proven_since.to_string()) {
            headers.insert(
                http::HeaderName::from_static(HEADER_RECEIPTS_PROVEN_SINCE),
                val,
            );
        }
        if !pruned_hits.is_empty()
            && let Ok(val) = http::HeaderValue::from_str(&pruned_hits.join(","))
        {
            headers.insert(http::HeaderName::from_static(HEADER_RECEIPTS_PRUNED), val);
        }
    }
    Ok((headers, Json(list)))
}
impl Mesh {
    pub(crate) async fn notify_unknown_sender(&self, req: &DispatchRequest) {
        if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
            || req.sender_node_id != self.store.owner()
        {
            return;
        }
        let Some(sender) = &req.sender_pane_key else {
            return;
        };
        if sender == &req.target || sender.node_id() != self.store.owner() {
            return;
        }
        let digest = sha256_hex(format!("unknown:{}", req.dispatch_id));
        let notice = DispatchRequest {
            dispatch_id: format!("reply-{}", &digest[..48]),
            target: sender.clone(),
            round: req.round,
            channel_id: req.channel_id.clone(),
            doc_path: None,
            headline: format!(
                "BLOCKED: [dispatch] unknown delivery dispatch={} target={} | {}",
                req.dispatch_id,
                req.target,
                words::MAY_NOT_HAVE_ARRIVED
            ),
            delivery_mode: DispatchDeliveryMode::Queue,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: req.target.node_id().to_owned(),
            sender_pane_key: None,
        };
        if let Err(error) = self.submit(&notice).await {
            tracing::debug!(
                dispatch = %req.dispatch_id,
                sender = %sender,
                %error,
                "failed to notify sender pane of unknown delivery"
            );
        }
    }

    pub(crate) async fn notify_unreached_sender(&self, req: &DispatchRequest) {
        if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
            || req.sender_node_id != self.store.owner()
        {
            return;
        }
        let Some(sender) = &req.sender_pane_key else {
            return;
        };
        if sender == &req.target || sender.node_id() != self.store.owner() {
            return;
        }
        let digest = sha256_hex(format!("unreached:{}", req.dispatch_id));
        let notice = DispatchRequest {
            dispatch_id: format!("reply-{}", &digest[..48]),
            target: sender.clone(),
            round: req.round,
            channel_id: req.channel_id.clone(),
            doc_path: None,
            headline: format!(
                "BLOCKED: [dispatch] peer_offline dispatch={} target={} | {}",
                req.dispatch_id,
                req.target,
                words::HAS_NOT_ARRIVED
            ),
            delivery_mode: DispatchDeliveryMode::Queue,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: req.target.node_id().to_owned(),
            sender_pane_key: None,
        };
        if let Err(error) = self.submit(&notice).await {
            tracing::debug!(
                dispatch = %req.dispatch_id,
                sender = %sender,
                %error,
                "failed to notify sender pane of unreached dispatch"
            );
        }
    }

    pub(crate) async fn notify_draft_deferred_sender(
        &self,
        req: &DispatchRequest,
        kind: crate::workers::gate::DeferBlockKind,
    ) {
        if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) {
            return;
        }
        let Some(sender) = req.sender_pane_key.clone() else {
            return;
        };
        if sender == req.target {
            return;
        }
        let (digest_seed, headline) = match kind {
            crate::workers::gate::DeferBlockKind::Draft => (
                format!("draft-deferred:{}", req.dispatch_id),
                format!(
                    "WAIT: [dispatch] draft_deferred dispatch={} target={} | {}",
                    req.dispatch_id,
                    req.target,
                    words::WAITS_FOR_DRAFT
                ),
            ),
            crate::workers::gate::DeferBlockKind::StateUnknown => (
                format!("state-unknown:{}", req.dispatch_id),
                format!(
                    "WAIT: [dispatch] state_unknown dispatch={} target={} | {}",
                    req.dispatch_id,
                    req.target,
                    words::WAITS_FOR_STATE
                ),
            ),
            crate::workers::gate::DeferBlockKind::RunningQuiet => (
                format!("running-quiet:{}", req.dispatch_id),
                format!(
                    "WAIT: [dispatch] running_quiet dispatch={} target={} | {}",
                    req.dispatch_id,
                    req.target,
                    words::WAITS_FOR_TURN
                ),
            ),
        };
        let digest = sha256_hex(digest_seed);
        if sender.node_id() == self.store.owner() {
            let notice = DispatchRequest {
                dispatch_id: format!("reply-{}", &digest[..48]),
                target: sender.clone(),
                round: req.round,
                channel_id: req.channel_id.clone(),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            if let Err(error) = self.submit(&notice).await {
                tracing::debug!(
                    dispatch = %req.dispatch_id,
                    sender = %sender,
                    %error,
                    "failed to notify local sender of draft-deferred dispatch"
                );
            }
        } else {
            let notice = DispatchRequest {
                dispatch_id: format!("notice-{}", &digest[..48]),
                target: sender.clone(),
                round: req.round,
                channel_id: req.channel_id.clone(),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            let peer = sender.node_id().to_owned();
            if let Err(error) = self
                .post_with_timeout::<PeerReceipt>(
                    &peer,
                    "/peer/v1/dispatch",
                    &notice,
                    DISPATCH_RPC_TIMEOUT,
                )
                .await
            {
                tracing::debug!(
                    dispatch = %req.dispatch_id,
                    sender = %sender,
                    %error,
                    "failed to notify remote sender of draft-deferred dispatch"
                );
            }
        }
    }

    pub(crate) async fn notify_restore_failed_sender(&self, req: &DispatchRequest, reason: &str) {
        if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id) {
            return;
        }
        let Some(sender) = req.sender_pane_key.clone() else {
            return;
        };
        if sender == req.target {
            return;
        }
        let digest = sha256_hex(format!("restore-failed:{}", req.dispatch_id));
        let brief: String = reason
            .replace(['\r', '\n'], " ")
            .chars()
            .take(120)
            .collect();
        let headline = format!(
            "BLOCKED: [dispatch] restore_failed dispatch={} target={} | {}",
            req.dispatch_id,
            req.target,
            words::restore_failed(brief)
        );
        if sender.node_id() == self.store.owner() {
            let notice = DispatchRequest {
                dispatch_id: format!("reply-{}", &digest[..48]),
                target: sender.clone(),
                round: req.round,
                channel_id: req.channel_id.clone(),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            if let Err(error) = self.submit(&notice).await {
                tracing::debug!(
                    dispatch = %req.dispatch_id,
                    sender = %sender,
                    %error,
                    "failed to notify local sender of restore failure"
                );
            }
        } else {
            let notice = DispatchRequest {
                dispatch_id: format!("notice-{}", &digest[..48]),
                target: sender.clone(),
                round: req.round,
                channel_id: req.channel_id.clone(),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            let peer = sender.node_id().to_owned();
            if let Err(error) = self
                .post_with_timeout::<PeerReceipt>(
                    &peer,
                    "/peer/v1/dispatch",
                    &notice,
                    DISPATCH_RPC_TIMEOUT,
                )
                .await
            {
                tracing::debug!(
                    dispatch = %req.dispatch_id,
                    sender = %sender,
                    %error,
                    "failed to notify remote sender of restore failure"
                );
            }
        }
    }

    pub(crate) async fn notify_unconfirmed_missing_sender(&self, req: &DispatchRequest) {
        if axon_dispatch::dispatch::is_notice_dispatch_id(&req.dispatch_id)
            || req.sender_node_id != self.store.owner()
        {
            return;
        }
        let Some(sender) = &req.sender_pane_key else {
            return;
        };
        if sender == &req.target || sender.node_id() != self.store.owner() {
            return;
        }
        let digest = sha256_hex(format!("unconfirmed:{}", req.dispatch_id));
        let notice = DispatchRequest {
            dispatch_id: format!("reply-{}", &digest[..48]),
            target: sender.clone(),
            round: req.round,
            channel_id: req.channel_id.clone(),
            doc_path: None,
            headline: format!(
                "BLOCKED: [dispatch] unconfirmed dispatch={} target={} | {}",
                req.dispatch_id,
                req.target,
                words::NOT_CONFIRMED
            ),
            delivery_mode: DispatchDeliveryMode::Queue,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: req.target.node_id().to_owned(),
            sender_pane_key: None,
        };
        if let Err(error) = self.submit(&notice).await {
            tracing::debug!(
                dispatch = %req.dispatch_id,
                sender = %sender,
                %error,
                "failed to notify sender pane of unconfirmed missing dispatch"
            );
        }
    }

    pub(super) async fn refresh_receipts(&self, node: &str) -> Result<()> {
        let in_flight_before = self.in_flight_dispatches.lock().unwrap().clone();
        let target = node.to_owned();
        let pending_ids = self
            .db(move |m| {
                Ok(DispatchService::new(m.store.clone()).unsettled_remote_ids_for_node(&target)?)
            })
            .await?;
        if pending_ids.is_empty() {
            return Ok(());
        }
        let mut updates: Vec<Value> = Vec::new();
        let mut returned_ids = std::collections::HashSet::new();
        let mut pruned_ids = std::collections::HashSet::new();
        let mut all_states = true;
        let mut proven_since: Option<i64> = Some(0);
        for chunk in pending_ids.chunks(100) {
            let path = format!("/peer/v1/receipts?ids={}", chunk.join(","));
            let (mut batch, headers): (Vec<Value>, _) = self.get_with_headers(node, &path).await?;
            all_states &= headers
                .get(HEADER_RECEIPTS_ALL_STATES)
                .and_then(|v| v.to_str().ok())
                == Some("1");
            if let Some(raw_pruned) = headers
                .get(HEADER_RECEIPTS_PRUNED)
                .and_then(|v| v.to_str().ok())
            {
                for id in raw_pruned
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    pruned_ids.insert(id.to_owned());
                }
            }
            match headers
                .get(HEADER_RECEIPTS_PROVEN_SINCE)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<i64>().ok())
            {
                Some(ts) => {
                    proven_since = proven_since.map(|prev| prev.max(ts));
                }
                None => {
                    proven_since = None;
                }
            }
            for item in &batch {
                if let Some(id) = item
                    .get(0)
                    .and_then(|req| req.get("dispatchId"))
                    .and_then(Value::as_str)
                    .or_else(|| {
                        item.get(1)
                            .and_then(|rec| rec.get("dispatchId"))
                            .and_then(Value::as_str)
                    })
                {
                    returned_ids.insert(id.to_owned());
                }
            }
            updates.append(&mut batch);
        }
        let in_flight_after = self.in_flight_dispatches.lock().unwrap().clone();
        let queried_ids: std::collections::HashSet<String> = pending_ids.into_iter().collect();
        let node_owned = node.to_owned();
        let (newly_unknown, newly_unreached, newly_unconfirmed) = self
            .db(move |m| {
                let newly_unknown = if updates.is_empty() {
                    Vec::new()
                } else {
                    m.origins().reconcile(&node_owned, updates)
                };
                let mut newly_unreached = Vec::new();
                let mut newly_unconfirmed = Vec::new();
                if all_states {
                    let svc = DispatchService::new(m.store.clone());
                    let now = Utc::now().timestamp();
                    for (req, created_at) in svc.unreached_unknown_remote_for_node(&node_owned)? {
                        if !queried_ids.contains(&req.dispatch_id)
                            || returned_ids.contains(&req.dispatch_id)
                            || in_flight_before.contains(&req.dispatch_id)
                            || in_flight_after.contains(&req.dispatch_id)
                        {
                            continue;
                        }
                        let too_old =
                            now.saturating_sub(created_at) > STALE_UNKNOWN_NOTIFY_MAX_AGE_SECS;
                        let proven_never_arrived = !pruned_ids.contains(&req.dispatch_id)
                            && proven_since.is_some_and(|ps| {
                                ps == 0 || created_at >= ps + RECEIPT_PROOF_CLOCK_SKEW_SECS
                            });
                        if too_old {
                            if let Some(closed) =
                                svc.close_unconfirmed_remote_unknown(&req.dispatch_id, now)?
                            {
                                m.origins().remove(&closed.dispatch_id);
                            }
                        } else if proven_never_arrived {
                            if let Some(marked) =
                                svc.mark_unreached_remote_unknown(&req.dispatch_id, now)?
                            {
                                m.origins().remove(&marked.dispatch_id);
                                newly_unreached.push(marked);
                            }
                        } else if let Some(closed) =
                            svc.close_unconfirmed_remote_unknown(&req.dispatch_id, now)?
                        {
                            m.origins().remove(&closed.dispatch_id);
                            newly_unconfirmed.push(closed);
                        }
                    }
                }
                Ok((newly_unknown, newly_unreached, newly_unconfirmed))
            })
            .await?;
        for req in newly_unknown {
            self.notify_unknown_sender(&req).await;
        }
        for req in newly_unreached {
            self.notify_unreached_sender(&req).await;
        }
        for req in newly_unconfirmed {
            self.notify_unconfirmed_missing_sender(&req).await;
        }
        Ok(())
    }
    async fn append(&self, id: &ChannelId, req: &ChannelAppendRequest) -> Result<()> {
        if id.owner_node_id() == self.store.owner() {
            let (id, req) = (id.clone(), req.clone());
            self.db(move |m| match m.channels.append(&id, &req) {
                Ok(()) => Ok(()),
                Err(Error::Conflict(msg)) if msg.contains("external") => {
                    Err(ExternalEditConflict(msg.to_owned()).into())
                }
                Err(err) => Err(no_doc(err, &id.to_string())),
            })
            .await?;
        } else {
            let owner = id.owner_node_id();
            let path = format!("/peer/v1/channels/{id}/append");
            let ack: Value = match retry_transport(
                "peer channel append",
                owner,
                &req.section_id,
                &APPEND_RETRY_DELAYS,
                || self.post(owner, &path, req),
            )
            .await
            {
                Ok(v) => v,
                Err(err)
                    if err
                        .downcast_ref::<crate::auth::PeerHttpError>()
                        .is_some_and(|e| {
                            e.status == reqwest::StatusCode::CONFLICT && e.body.contains("external")
                        }) =>
                {
                    return Err(ExternalEditConflict(err.to_string()).into());
                }
                Err(err) => return Err(err),
            };
            ensure!(ack["ok"] == true, "missing append ACK");
        }
        Ok(())
    }

    async fn notify_channel_conflict(&self, item: &PendingReply) {
        let Some(sender) = item.notify.clone() else {
            return;
        };
        let digest = sha256_hex(format!(
            "channel-conflict:{}:{}",
            item.channel_id, item.report.section_id
        ));
        let headline = format!(
            "BLOCKED: [channel] external edit conflict channel={} | {}",
            item.channel_id,
            words::conflict_in_channel(&item.channel_id)
        );
        if sender.node_id() == self.store.owner() {
            let notice = DispatchRequest {
                dispatch_id: format!("reply-{}", &digest[..48]),
                target: sender.clone(),
                round: item.report.round,
                channel_id: Some(item.channel_id.clone()),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            if let Err(error) = self.submit(&notice).await {
                tracing::debug!(
                    channel = %item.channel_id,
                    sender = %sender,
                    %error,
                    "failed to notify local sender of channel external edit conflict"
                );
            }
        } else {
            let notice = DispatchRequest {
                dispatch_id: format!("chconf-{}", &digest[..48]),
                target: sender.clone(),
                round: item.report.round,
                channel_id: Some(item.channel_id.clone()),
                doc_path: None,
                headline,
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            };
            if let Err(error) = self
                .post_with_timeout::<PeerReceipt>(
                    sender.node_id(),
                    "/peer/v1/dispatch",
                    &notice,
                    DISPATCH_RPC_TIMEOUT,
                )
                .await
            {
                tracing::debug!(
                    channel = %item.channel_id,
                    sender = %sender,
                    %error,
                    "failed to notify remote sender of channel external edit conflict"
                );
            }
        }
    }
    pub(crate) async fn submit(&self, req: &DispatchRequest) -> Result<DispatchReceipt> {
        req.validate_for_peer()?;
        ensure!(
            req.target.node_id() == self.store.owner() && req.headline.len() <= 65536,
            "wrong target or oversized headline"
        );
        if req.target.is_worker() {
            return self.submit_worker(req).await;
        }
        self.sleeper_is_kept(&req.target).await?;
        let gate = match self.live_pane(&req.target).await {
            Ok(p) => {
                let sender = crate::workers::gate::Sender::Agent;
                let gate = self.gate_settled(&req.target, &p.instance_id, sender);
                Some(gate.await)
            }
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::NotFound)) => {
                self.gate_of_sleeper(&req.target).await?
            }
            Err(e) => return Err(e),
        };
        let request = req.clone();
        let mut receipt = self
            .db(move |m| {
                let service = DispatchService::new(m.store.clone());
                let r = service.submit(&request, gate.as_ref())?;
                if axon_dispatch::dispatch::is_notice_dispatch_id(&request.dispatch_id) {
                    let _ = service.close_watch(&request.dispatch_id);
                }
                Ok(r)
            })
            .await?;
        if receipt.status != Status::Queued {
            return Ok(receipt);
        }
        self.notify.notify_one();
        self.try_again(&req.target);
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let id = req.dispatch_id.clone();
            let r = self
                .db(move |m| Ok(DispatchService::new(m.store.clone()).receipt(&id)?))
                .await?;
            // It may be for another launch by now.
            receipt = r;
            if receipt.status != Status::Queued {
                break;
            }
        }
        Ok(receipt)
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Reply {
    target: Option<PaneKey>,
    channel_id: Option<ChannelId>,
    doc_path: Option<String>,
    sender_pane_key: Option<PaneKey>,
    report: Report,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Report {
    dispatch_id: Option<String>,
    round: Option<u32>,
    section_id: Option<String>,
    kind: axon_proto::v2::ChannelAppendKind,
    heading: String,
    body: String,
    status_line: Option<String>,
}
pub(super) async fn reply(
    State(m): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(mut req): Json<Reply>,
) -> Api<DispatchReceipt> {
    let caller_pid = peer.and_then(|Extension(c)| c.0.pid);
    let mut results = m.outbox_result.subscribe();
    let (id, report, target, mut status) = m
        .db(move |m| {
            let mut caller = None;
            if let Some(pid) = caller_pid
                && let Some(pane) = m.caller_pane_sync(pid, false)?
            {
                req.sender_pane_key = Some(pane.pane_key);
                caller = Some(pane.instance_id);
            }
            let id = match (req.channel_id, req.doc_path) {
                (Some(id), None) => id,
                (None, Some(path)) => {
                    let channel = m.channels.register(&path);
                    channel.map_err(|e| no_doc(e, &path))?.channel_id
                }
                _ => return Err(Error::Invalid("expected channelId or local docPath").into()),
            };
            let mut report = req.report;
            let matches = |(r, _): &(DispatchRequest, axon_proto::address::InstanceId)| {
                r.channel_id.as_ref() == Some(&id)
                    && !r.dispatch_id.starts_with("reply-")
                    && r.target.node_id() == m.store.owner()
                    && req.sender_pane_key.as_ref().is_none_or(|p| p == &r.target)
                    && report
                        .dispatch_id
                        .as_ref()
                        .is_none_or(|d| d == &r.dispatch_id)
                    && report.round.is_none_or(|n| Some(n) == r.round)
                    && r.sender_pane_key == req.target
            };
            let dispatches = DispatchService::new(m.store.clone());
            // Only the agent that would have got it can tell.
            if let (Some(answered), Some(caller)) = (&report.dispatch_id, &caller)
                && dispatches.uncertain()?.iter().any(|task| {
                    &task.0.dispatch_id == answered && &task.1 == caller && matches(task)
                })
            {
                dispatches.confirm_answered(answered, now())?;
            }
            let mut tasks = WatchdogService::new(m.store.clone())
                .active_dispatches()?
                .into_iter()
                .filter(matches)
                .peekable();
            if tasks.peek().is_none() {
                tasks = dispatches
                    .delivered()?
                    .into_iter()
                    .filter(matches)
                    .peekable();
            }
            let task = tasks.next();
            if tasks.next().is_some() {
                return Err(Error::Conflict("ambiguous task, supply dispatchId").into());
            }
            if let Some((r, _)) = task {
                report.dispatch_id = Some(r.dispatch_id);
                report.round = r.round;
            } else if report.dispatch_id.is_some() || id.owner_node_id() != m.store.owner() {
                return Err(Error::Invalid("no matching delivered dispatch").into());
            }
            let section_id = match report.section_id {
                Some(section) => section,
                None => sha256_hex(serde_json::to_vec(&(
                    &id,
                    &req.target,
                    &report.dispatch_id,
                    report.round,
                    &report.kind,
                    &report.heading,
                    &report.body,
                    &report.status_line,
                ))?),
            };
            let report = ChannelAppendRequest {
                dispatch_id: report.dispatch_id,
                round: report.round,
                section_id,
                kind: report.kind,
                heading: report.heading,
                body: report.body,
                status_line: report.status_line,
            };
            let status = OutboxService::new(m.store.clone()).enqueue(
                &id,
                &report,
                req.target.as_ref(),
                now(),
            )?;
            Ok((id, report, req.target, status))
        })
        .await?;
    if status == Status::PendingOwner {
        m.outbox_wake.notify_one();
        // Disconnect never cancels the RPC. Return a pending receipt if the
        // first attempt was slow or the owner has not confirmed it yet.
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            while let Ok((channel, section)) = results.recv().await {
                if channel == id && section == report.section_id {
                    break;
                }
            }
        })
        .await;
        let copy = report.clone();
        status = m
            .db(move |m| {
                Ok(OutboxService::new(m.store.clone()).enqueue(
                    &id,
                    &copy,
                    target.as_ref(),
                    now(),
                )?)
            })
            .await?;
    }
    Ok(Json(DispatchReceipt {
        dispatch_id: report.dispatch_id.unwrap_or(report.section_id),
        status,
        target_gate: None,
        target_instance_id: None,
        moves: 0,
    }))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Notice {
    task: Option<(DispatchRequest, DispatchReceipt)>,
    notification: Option<DispatchRequest>,
}
pub(super) async fn notify_sender(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(notice): Json<Notice>,
) -> Api<DispatchReceipt> {
    Ok(Json(m.receive_notice(&node, &notice).await?))
}
impl Mesh {
    fn confirm(
        &self,
        r: &DispatchRequest,
        receipt: &DispatchReceipt,
        what: ReplyConfirmation,
    ) -> Result<()> {
        let instance = receipt
            .target_instance_id
            .as_ref()
            .context("missing launch")?;
        WatchdogService::new(self.store.clone()).confirm_reply(
            &r.dispatch_id,
            instance,
            r.round,
            what,
        )?;
        Ok(())
    }
    async fn receive_notice(&self, node: &str, notice: &Notice) -> Result<DispatchReceipt> {
        if let Some(n) = &notice.notification {
            ensure!(
                n.sender_node_id == node
                    && n.dispatch_id.starts_with("reply-")
                    && n.delivery_mode == DispatchDeliveryMode::Queue
                    && n.sender_pane_key.is_none(),
                "invalid notification"
            );
        }
        let mut retargeted_sender: Option<PaneKey> = None;
        let mut confirmed_task: Option<(DispatchRequest, DispatchReceipt)> = None;
        if let Some((req, receipt)) = &notice.task {
            ensure!(
                req.target.node_id() == node
                    && req.sender_node_id == self.store.owner()
                    && req.sender_pane_key.as_ref()
                        == notice.notification.as_ref().map(|n| &n.target)
                    && notice
                        .notification
                        .as_ref()
                        .is_none_or(|n| req.channel_id == n.channel_id)
                    && receipt.status == Status::Delivered,
                "wrong notification target"
            );
            let (request, proof) = (req.clone(), receipt.clone());
            let notice_headline = notice
                .notification
                .as_ref()
                .map(|n| n.headline.clone())
                .unwrap_or_default();
            let peer_node = node.to_owned();
            let (confirm_req, confirm_proof, migrated_sender) = self
                .db(move |m| {
                    let remote = request.target.node_id() != m.store.owner();
                    let (confirm_req, confirm_proof, migrated_sender) = if remote {
                        match DispatchService::new(m.store.clone()).lookup(&request.dispatch_id) {
                            Ok((stored_req, stored_receipt)) => {
                                ensure!(
                                    stored_req.target.node_id() == peer_node
                                        && stored_req.channel_id == request.channel_id
                                        && stored_req.round == request.round,
                                    "wrong notification target"
                                );
                                let migrated_sender = if stored_req.sender_pane_key
                                    != request.sender_pane_key
                                {
                                    stored_req.sender_pane_key.clone()
                                } else {
                                    None
                                };
                                if stored_receipt.status != Status::Delivered {
                                    // The agent may have been woken for it, and is in
                                    // another launch than the one that it was queued for.
                                    m.origins().hear(&peer_node, &stored_req, &proof, None)?;
                                    let updated = DispatchService::new(m.store.clone())
                                        .receipt(&request.dispatch_id)?;
                                    (stored_req, updated, migrated_sender)
                                } else {
                                    (stored_req, stored_receipt, migrated_sender)
                                }
                            }
                            Err(Error::NotFound) => {
                                tracing::warn!(
                                    node = %peer_node,
                                    dispatch = %request.dispatch_id,
                                    channel = ?request.channel_id,
                                    target = %request.target,
                                    sender = ?request.sender_pane_key,
                                    "late reply notification did not match any local dispatch record; refusing unverified injection"
                                );
                                let _ = m.store.append_event(
                                    "reply.unmatched",
                                    None,
                                    json!({
                                        "dispatchId": request.dispatch_id,
                                        "channelId": request.channel_id,
                                        "targetNodeId": peer_node,
                                        "targetPaneKey": request.target,
                                        "senderPaneKey": request.sender_pane_key,
                                        "headline": notice_headline,
                                    }),
                                );
                                return Err(Error::Conflict(UNMATCHED_LATE_REPLY).into());
                            }
                            Err(err) => return Err(err.into()),
                        }
                    } else {
                        (request, proof, None)
                    };
                    m.confirm(&confirm_req, &confirm_proof, ReplyConfirmation::ReportStored)?;
                    if confirm_req.sender_pane_key.is_none() {
                        // For an external sender this authenticated receipt is
                        // the entire notification. There is no PTY to enqueue.
                        m.confirm(
                            &confirm_req,
                            &confirm_proof,
                            ReplyConfirmation::NotificationDelivered,
                        )?;
                        let _ = m.prune_dispatches_in_db();
                        if remote {
                            m.heartbeat_wake.notify_one();
                        }
                    }
                    Ok((confirm_req, confirm_proof, migrated_sender))
                })
                .await?;
            retargeted_sender = migrated_sender;
            confirmed_task = Some((confirm_req, confirm_proof));
            if notice.notification.is_none() {
                return Ok(receipt.clone());
            }
        } else {
            ensure!(node == self.store.owner(), "missing task");
        }
        let mut n = notice
            .notification
            .as_ref()
            .context("missing notification")?
            .clone();
        if let Some(target) = retargeted_sender {
            n.target = target;
        }
        let r = self.submit(&n).await?;
        if r.status == Status::Delivered {
            let (n, r, task) = (n, r.clone(), confirmed_task);
            self.db(move |m| {
                m.confirm(&n, &r, ReplyConfirmation::ReportStored)?;
                m.confirm(&n, &r, ReplyConfirmation::NotificationDelivered)?;
                if let Some((req, receipt)) = task {
                    let remote = req.target.node_id() != m.store.owner();
                    m.confirm(&req, &receipt, ReplyConfirmation::NotificationDelivered)?;
                    let _ = m.prune_dispatches_in_db();
                    if remote {
                        m.heartbeat_wake.notify_one();
                    }
                }
                Ok(())
            })
            .await?;
        }
        Ok(r)
    }

    async fn send_reply(&self, item: &PendingReply) -> Result<()> {
        self.append(&item.channel_id, &item.report).await?;
        let task = if let Some(id) = item.report.dispatch_id.clone() {
            Some(
                self.db(move |m| {
                    let service = DispatchService::new(m.store.clone());
                    let (r, _) = service
                        .delivered()?
                        .into_iter()
                        .find(|(r, _)| r.dispatch_id == id)
                        .context("missing dispatch")?;
                    let receipt = service.receipt(&id)?;
                    m.confirm(&r, &receipt, ReplyConfirmation::ReportStored)?;
                    Ok((r, receipt))
                })
                .await?,
            )
        } else {
            None
        };
        let notification = item.notify.as_ref().map(|target| {
            let digest = sha256_hex(format!("{}:{}", item.channel_id, item.report.section_id));
            DispatchRequest {
                dispatch_id: format!("reply-{}", &digest[..48]),
                target: target.clone(),
                round: item.report.round,
                channel_id: Some(item.channel_id.clone()),
                doc_path: None,
                headline: format!("{} | axon channel read {}", item.headline, item.channel_id),
                delivery_mode: DispatchDeliveryMode::Queue,
                stall_timeout_sec: 300,
                max_timeout_sec: None,
                idle_grace_sec: 30,
                sender_node_id: self.config.node_id.clone(),
                sender_pane_key: None,
            }
        });
        let notice = Notice { task, notification };
        let (node, expected) = match (&notice.notification, &notice.task) {
            (Some(n), _) => (n.target.node_id(), &n.dispatch_id),
            (None, Some((req, _))) => (req.sender_node_id.as_str(), &req.dispatch_id),
            (None, None) => return Ok(()),
        };
        let receipt = if node == self.store.owner() {
            self.receive_notice(node, &notice).await?
        } else {
            self.post_with_timeout(node, "/peer/v1/notify", &notice, DISPATCH_RPC_TIMEOUT)
                .await?
        };
        ensure!(
            &receipt.dispatch_id == expected,
            "wrong notification receipt"
        );
        confirm_notification(receipt.status)?;
        if let Some((r, receipt)) = notice.task {
            self.db(move |m| m.confirm(&r, &receipt, ReplyConfirmation::NotificationDelivered))
                .await?;
        }
        Ok(())
    }
    async fn deliver_reply(&self, item: PendingReply) -> Result<()> {
        let result = self.send_reply(&item).await;
        let is_external_conflict = result
            .as_ref()
            .err()
            .is_some_and(|e| e.is::<ExternalEditConflict>());
        if is_external_conflict {
            self.notify_channel_conflict(&item).await;
        }
        let key = (item.channel_id.clone(), item.report.section_id.clone());
        self.db(move |m| {
            let out = OutboxService::new(m.store.clone());
            match result {
                Ok(()) => {
                    out.mark_acked(item.id, now())?;
                    let _ = m.prune_dispatches_in_db();
                }
                Err(error) if error.is::<ExternalEditConflict>() => {
                    tracing::warn!(
                        channel = %item.channel_id,
                        section = %item.report.section_id,
                        error = %error,
                        "channel document externally modified; keeping reply pending for retry"
                    );
                    out.retry(
                        &item,
                        now(),
                        "channel document externally modified; run axon channel accept",
                    )?;
                }
                Err(error) if error.is::<PermanentNotice>() => {
                    tracing::warn!(
                        channel = %item.channel_id,
                        section = %item.report.section_id,
                        error = %error,
                        "outbox reply notification permanently rejected"
                    );
                    out.mark_failed(&item, now(), &error.to_string())?;
                    let _ = m.prune_dispatches_in_db();
                }
                Err(error)
                    if error
                        .downcast_ref::<crate::auth::PeerHttpError>()
                        .is_some_and(|e| {
                            e.status == reqwest::StatusCode::CONFLICT
                                && e.body.contains(UNMATCHED_LATE_REPLY)
                        }) =>
                {
                    tracing::error!(
                        channel = %item.channel_id,
                        section = %item.report.section_id,
                        dispatch = ?item.report.dispatch_id,
                        error = %error,
                        "late reply unmatched on sender after report stored in channel"
                    );
                    let _ = m.store.append_event(
                        "reply.unmatched",
                        None,
                        json!({
                            "channelId": item.channel_id,
                            "sectionId": item.report.section_id,
                            "dispatchId": item.report.dispatch_id,
                            "notifyPaneKey": item.notify,
                            "error": UNMATCHED_LATE_REPLY,
                        }),
                    );
                    out.mark_failed(
                        &item,
                        now(),
                        "unmatched dispatch for late reply (report stored in channel)",
                    )?;
                    let _ = m.prune_dispatches_in_db();
                }
                Err(error)
                    if crate::auth::peer_http_status(&error)
                        .is_some_and(|s| matches!(s.as_u16(), 400 | 403 | 404 | 409 | 422))
                        || matches!(
                            error.downcast_ref::<Error>(),
                            Some(
                                Error::Invalid(_)
                                    | Error::Conflict(_)
                                    | Error::Forbidden
                                    | Error::NotFound
                            )
                        ) =>
                {
                    tracing::warn!(
                        channel = %item.channel_id,
                        section = %item.report.section_id,
                        error = %error,
                        "outbox reply permanently rejected by owner or sender"
                    );
                    out.mark_failed(&item, now(), "owner or sender rejected reply")?;
                    let _ = m.prune_dispatches_in_db();
                }
                Err(error) => {
                    tracing::warn!(
                        channel = %item.channel_id,
                        section = %item.report.section_id,
                        error = %error,
                        "outbox reply delivery failed; scheduling retry"
                    );
                    out.retry(&item, now(), "pending owner or notification ACK")?
                }
            }
            Ok(())
        })
        .await?;
        let _ = self.outbox_result.send(key);
        Ok(())
    }

    pub(super) async fn outbox(&self) {
        loop {
            match self
                .db(|m| Ok(OutboxService::new(m.store.clone()).due(now(), 64)?))
                .await
            {
                Ok(items) => {
                    stream::iter(items)
                        .for_each_concurrent(16, |item| async move {
                            if let Err(e) = self.deliver_reply(item).await {
                                tracing::warn!("outbox update: {e}");
                            }
                        })
                        .await
                }
                Err(e) => tracing::warn!("outbox scan: {e}"),
            }
            tokio::select! {
                _ = self.outbox_wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(300)) => {}
            }
        }
    }
}

#[derive(Debug)]
struct PermanentNotice(Status);
impl std::fmt::Display for PermanentNotice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "report stored, notification rejected: {:?}", self.0)
    }
}
impl std::error::Error for PermanentNotice {}

fn confirm_notification(status: Status) -> Result<()> {
    match status {
        Status::Delivered => Ok(()),
        Status::Queued | Status::BlockedWaiting => anyhow::bail!("notification pending"),
        terminal => Err(PermanentNotice(terminal).into()),
    }
}

#[test]
fn notification_receipts_distinguish_waiting_from_rejection() {
    use Status::*;
    assert!(confirm_notification(Delivered).is_ok());
    for pending in [Queued, BlockedWaiting] {
        assert!(
            !confirm_notification(pending)
                .unwrap_err()
                .is::<PermanentNotice>()
        );
    }
    for rejected in [
        PaneNotFound,
        RejectedSelf,
        Unknown,
        PeerOffline,
        PendingOwner,
    ] {
        assert!(
            confirm_notification(rejected)
                .unwrap_err()
                .is::<PermanentNotice>()
        );
    }
}

#[test]
fn dispatch_rpc_timeout_fits_with_retries_under_cli_timeout() {
    assert!(DISPATCH_RPC_TIMEOUT >= crate::auth::RPC_TIMEOUT);
    let total_delays: Duration = DISPATCH_RETRY_DELAYS.iter().copied().sum();
    let worst_case = DISPATCH_RPC_TIMEOUT * (DISPATCH_RETRY_DELAYS.len() as u32 + 1) + total_delays;
    assert!(worst_case < Duration::from_secs(35));
}

#[tokio::test]
async fn retry_transport_retries_only_transport_errors() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();

    // 1. Transient dropped socket on attempt 1, 200 OK on attempt 2 -> succeeds.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (s1, _) = listener.accept().await.unwrap();
        drop(s1);
        let (mut s2, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 512];
        let _ = s2.read(&mut buf).await;
        let _ = s2
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await;
    });
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_ref = attempts.clone();
    let body = retry_transport(
        "test dispatch",
        "peer-a",
        "d1",
        &[Duration::from_millis(20), Duration::from_millis(20)],
        || {
            let client = client.clone();
            let attempts = attempts_ref.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                let text = client
                    .post(format!("http://{addr}/peer/v1/dispatch"))
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?;
                Ok(text)
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(body, "ok");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    server.await.unwrap();

    // 2. HTTP 403 status error must NOT retry.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut s1, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 512];
        let _ = s1.read(&mut buf).await;
        let _ = s1
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
    });
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_ref = attempts.clone();
    let err = retry_transport(
        "test dispatch",
        "peer-a",
        "d2",
        &[Duration::from_millis(20), Duration::from_millis(20)],
        || {
            let client = client.clone();
            let attempts = attempts_ref.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                client
                    .post(format!("http://{addr}/peer/v1/dispatch"))
                    .send()
                    .await?
                    .error_for_status()?;
                Ok(())
            }
        },
    )
    .await
    .unwrap_err();
    assert!(
        err.downcast_ref::<reqwest::Error>()
            .and_then(|e| e.status())
            .is_some_and(|s| s == http::StatusCode::FORBIDDEN)
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    server.await.unwrap();

    // 3. Non-reqwest local errors must NOT retry.
    let mut local_attempts = 0usize;
    let err = retry_transport::<(), _, _>(
        "test dispatch",
        "peer-a",
        "d3",
        &[Duration::from_millis(20)],
        || {
            local_attempts += 1;
            async { Err(anyhow::anyhow!("local failure")) }
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("local failure"));
    assert_eq!(local_attempts, 1);
}

#[tokio::test]
async fn remote_dispatch_persists_before_first_rpc_and_checks_all_attempts_for_offline()
-> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let peer_addr = listener.local_addr()?;

    let mut cfg: crate::NodeConfig = format!(
        "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
        dir.path().display(),
        dir.path().display(),
        dir.path().display()
    )
    .parse()?;
    cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
    cfg.db_path = crate::expand(&cfg.db_path)?;
    let peers: crate::PeersConfig =
        format!("[[peers]]\nid = \"remote\"\nurl = \"http://{peer_addr}\"\n").parse()?;
    let peer_map = peers.peers.into_iter().map(|p| (p.id.clone(), p)).collect();
    let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
    let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
    let mux = axon_mux::NativePtyBackend::new(
        &cfg.node_id,
        dir.path().join("shims"),
        &cfg.unix_socket,
        "/bin/true",
    )?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (mesh, _worker) = Mesh::new(cfg, peer_map, store, channels, mux, stop_rx, None)?;

    let missing = dir.path().join("missing.md").display().to_string();
    let request = Create {
        doc_path: missing.clone(),
        task: None,
    };
    let error = create(State(mesh.clone()), Json(request)).await;
    let (status, text) = crate::classify_api_error(&error.err().unwrap().0);
    assert_eq!(status, reqwest::StatusCode::NOT_FOUND);
    assert_eq!(text, format!("no such document: {missing}"));

    let doc = dir.path().join("task.md");
    std::fs::write(&doc, "# Task\n\n## Task\n\nhello\n")?;
    let channel_id = mesh.channels.register(&doc)?.channel_id;

    let make_req = |id: &str| DispatchRequest {
        dispatch_id: id.into(),
        target: "remote:p-worker".parse().unwrap(),
        round: Some(1),
        channel_id: Some(channel_id.clone()),
        doc_path: None,
        headline: "test".into(),
        delivery_mode: DispatchDeliveryMode::Safe,
        stall_timeout_sec: 300,
        max_timeout_sec: None,
        idle_grace_sec: 30,
        sender_node_id: "origin".into(),
        sender_pane_key: None,
    };

    // Case 1: DB already has status='unknown' while first RPC is still in-flight,
    // and advances to Delivered once peer responds.
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let mesh_inflight = mesh.clone();
    let req1 = make_req("d-inflight");
    let dispatch_task = tokio::spawn(async move {
        dispatch(State(mesh_inflight), None, Json(req1))
            .await
            .map(|Json(r)| r)
            .map_err(|e| e.0)
    });
    let server1 = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = sock.read(&mut buf).await;
        let _ = accepted_tx.send(());
        let _ = release_rx.await;
        let body = serde_json::to_string(&json!({
            "dispatchId": "d-inflight",
            "status": "delivered",
            "targetInstanceId": "inst-remote-1",
            "bootId": "boot-r1"
        }))
        .unwrap();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
        listener
    });
    accepted_rx.await.unwrap();
    let in_flight = DispatchService::new(mesh.store.clone()).receipt("d-inflight")?;
    assert_eq!(in_flight.status, Status::Unknown);
    // #49: Triggering prune_dispatches_in_db while the RPC is hanging must NOT
    // delete the pre-persisted `unknown` dispatch row or its origin journal,
    // even when a peer snapshot without the target pane is cached.
    mesh.views.lock().unwrap().insert(
        "peer".into(),
        crate::CachedPeerView {
            view: json!({
                "nodeId": "peer",
                "online": true,
                "snapshotComplete": true,
                "snapshot": {
                    "workspace": { "paneInstances": [] },
                    "pendingRestorePaneKeys": [],
                    "pendingReplyDispatchIds": []
                }
            }),
            fetched_at: Utc::now().timestamp() + 10,
        },
    );
    assert_eq!(mesh.prune_dispatches_in_db()?, 0);
    assert_eq!(
        DispatchService::new(mesh.store.clone())
            .receipt("d-inflight")?
            .status,
        Status::Unknown
    );
    assert!(
        dir.path()
            .join(format!("origin-{}.json", sha256_hex("d-inflight")))
            .exists(),
        "origin journal must survive prune while RPC is in flight"
    );
    let _ = release_tx.send(());
    let receipt1 = dispatch_task.await??;
    assert_eq!(receipt1.status, Status::Delivered);
    let listener = server1.await.unwrap();

    // Case 2: Attempt 1 accepts TCP and closes without response (post-connect failure),
    // then listener is dropped so Attempts 2-3 fail with connection refused (is_connect).
    // Must return Unknown (NOT PeerOffline) and retain DB row!
    let server2 = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 2048];
        let _ = sock.read(&mut buf).await;
        drop(sock);
        drop(listener);
    });
    let receipt2 = dispatch(
        State(mesh.clone()),
        None,
        Json(make_req("d-drop-then-refuse")),
    )
    .await
    .map(|Json(r)| r)
    .map_err(|e| e.0)?;
    server2.await.unwrap();
    assert_eq!(receipt2.status, Status::Unknown);
    assert_eq!(
        DispatchService::new(mesh.store.clone())
            .receipt("d-drop-then-refuse")?
            .status,
        Status::Unknown
    );

    // Case 3: Listener is already closed -> EVERY attempt fails at connect ->
    // returns PeerOffline and removes the pre-persisted row.
    let receipt3 = dispatch(State(mesh.clone()), None, Json(make_req("d-all-offline")))
        .await
        .map(|Json(r)| r)
        .map_err(|e| e.0)?;
    assert_eq!(receipt3.status, Status::PeerOffline);
    assert!(matches!(
        DispatchService::new(mesh.store.clone()).receipt("d-all-offline"),
        Err(Error::NotFound)
    ));
    Ok(())
}

#[tokio::test]
async fn refresh_receipts_reconciles_queued_and_marks_unreached_unknown_peer_offline() -> Result<()>
{
    use axon_dispatch::WorkspaceTreeService;
    use axon_proto::v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimHandshake};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let peer_addr = listener.local_addr()?;

    let mut cfg: crate::NodeConfig = format!(
        "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
        dir.path().display(),
        dir.path().display(),
        dir.path().display()
    )
    .parse()?;
    cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
    cfg.db_path = crate::expand(&cfg.db_path)?;
    let peers: crate::PeersConfig =
        format!("[[peers]]\nid = \"peer\"\nurl = \"http://{peer_addr}\"\n").parse()?;
    let peer_map = peers.peers.into_iter().map(|p| (p.id.clone(), p)).collect();
    let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
    let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
    let mux = axon_mux::NativePtyBackend::new(
        &cfg.node_id,
        dir.path().join("shims"),
        &cfg.unix_socket,
        "/bin/true",
    )?;
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (mesh, _worker) = Mesh::new(cfg, peer_map, store, channels, mux, stop_rx, None)?;

    // Register a live local sender pane so unreached notification can queue to it.
    let tree = WorkspaceTreeService::new(mesh.store.clone());
    let created =
        tree.create_initial_window("s-1", Some("default"), "w-1", "sender", "sender", (80, 24))?;
    tree.mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
        boot_id: axon_mux::boot_id(),
        pane_id: "sender".into(),
        instance_id: created.instance_id.clone(),
        child_pid: 1234,
        child_start_time: 1,
        control_gen: 1,
        output_offset: 0,
    })?;
    let sender_pane = created.pane_key.clone();

    let make_req = |id: &str| DispatchRequest {
        dispatch_id: id.into(),
        target: "peer:p-target".parse().unwrap(),
        round: Some(1),
        channel_id: Some("origin/ch-53".parse().unwrap()),
        doc_path: None,
        headline: format!("task {id}"),
        delivery_mode: DispatchDeliveryMode::Queue,
        stall_timeout_sec: 300,
        max_timeout_sec: None,
        idle_grace_sec: 30,
        sender_node_id: "origin".into(),
        sender_pane_key: Some(sender_pane.clone()),
    };
    let req_queued = make_req("d-queued");
    let req_unreached = make_req("d-unreached");
    let req_pruned = make_req("d-pruned");
    let req_replied = make_req("d-replied");
    let req_old = make_req("d-old");
    let req_inflight = make_req("d-inflight");
    for req in [
        &req_queued,
        &req_unreached,
        &req_pruned,
        &req_replied,
        &req_inflight,
    ] {
        let pending = DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            status: Status::Unknown,
            target_instance_id: None,
            target_gate: None,
            moves: 0,
        };
        mesh.origins().record(
            req,
            &pending,
            Some(Origin {
                is_proven: false,
                sender: Some(created.instance_id.clone()),
                boot_id: String::new(),
            }),
        )?;
    }

    // Mark d-replied as watch_closed=1 (already replied/closed) and record d-old 13 hours in the past.
    DispatchService::new(mesh.store.clone()).close_watch("d-replied")?;
    DispatchService::new(mesh.store.clone()).record_remote(
        &req_old,
        &DispatchReceipt {
            dispatch_id: "d-old".into(),
            status: Status::Unknown,
            target_instance_id: None,
            target_gate: None,
            moves: 0,
        },
        Utc::now().timestamp() - 46800,
    )?;

    // Keep d-inflight marked in-flight during refresh_receipts.
    let _in_flight_guard = mesh.track_in_flight_dispatch("d-inflight".into());

    let peer_queued_receipt = DispatchReceipt {
        dispatch_id: "d-queued".into(),
        status: Status::Queued,
        target_instance_id: Some("inst-peer-1".parse()?),
        target_gate: None,
        moves: 0,
    };
    let resp_body = serde_json::to_string(&vec![(req_queued.clone(), peer_queued_receipt)])?;
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{HEADER_RECEIPTS_ALL_STATES}: 1\r\n{HEADER_RECEIPTS_PROVEN_SINCE}: 0\r\n{HEADER_RECEIPTS_PRUNED}: d-pruned\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
            resp_body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    mesh.refresh_receipts("peer").await?;
    server.await.unwrap();

    let svc = DispatchService::new(mesh.store.clone());
    // 1. Peer had d-queued in queued state -> sender advances Unknown -> Queued.
    let rec_queued = svc.receipt("d-queued")?;
    assert_eq!(rec_queued.status, Status::Queued);
    assert_eq!(
        rec_queued.target_instance_id.as_ref().map(|i| i.as_str()),
        Some("inst-peer-1")
    );

    // 2. Genuinely never arrived (proven_since=0, not in pruned) ->
    //    marked PeerOffline, origin journal removed, retryable notice sent.
    let rec_unreached = svc.receipt("d-unreached")?;
    assert_eq!(rec_unreached.status, Status::PeerOffline);
    assert!(
        !dir.path()
            .join(format!("origin-{}.json", sha256_hex("d-unreached")))
            .exists(),
        "origin journal should be removed once marked peer_offline"
    );
    let unreached_notice_id = format!("reply-{}", &sha256_hex("unreached:d-unreached")[..48]);
    let unreached_notice = svc.receipt(&unreached_notice_id)?;
    assert_eq!(unreached_notice.status, Status::Queued);

    // 3. Completed & pruned on target (in x-axon-receipts-pruned) ->
    //    MUST NOT become PeerOffline and MUST NOT say "safe to retry"!
    let rec_pruned = svc.receipt("d-pruned")?;
    assert_eq!(rec_pruned.status, Status::Unknown);
    let pruned_notice_id = format!("reply-{}", &sha256_hex("unconfirmed:d-pruned")[..48]);
    let sender_items = svc.pending(&sender_pane)?;
    let pruned_headline = sender_items
        .iter()
        .find_map(|i| match &i.delivery {
            axon_dispatch::dispatch::Delivery::Dispatch(r) if r.dispatch_id == pruned_notice_id => {
                Some(r.headline.clone())
            }
            _ => None,
        })
        .expect("expected cautious unconfirmed notice for pruned dispatch");
    assert!(pruned_headline.contains(words::NOT_CONFIRMED.get()));
    assert!(!pruned_headline.contains("safe to retry"));
    assert!(
        svc.receipt(&format!(
            "reply-{}",
            &sha256_hex("unreached:d-pruned")[..48]
        ))
        .is_err()
    );

    // 4. Already replied/closed (watch_closed=1) -> untouched, ZERO notice.
    let rec_replied = svc.receipt("d-replied")?;
    assert_eq!(rec_replied.status, Status::Unknown);
    assert!(
        svc.receipt(&format!(
            "reply-{}",
            &sha256_hex("unreached:d-replied")[..48]
        ))
        .is_err()
    );
    assert!(
        svc.receipt(&format!(
            "reply-{}",
            &sha256_hex("unconfirmed:d-replied")[..48]
        ))
        .is_err()
    );

    // 5. Very old dispatch (13h ago) -> silently closed (watch_closed=1), ZERO notice.
    let rec_old = svc.receipt("d-old")?;
    assert_eq!(rec_old.status, Status::Unknown);
    assert!(
        !svc.unsettled_remote_ids_for_node("peer")?
            .contains(&"d-old".to_owned()),
        "old unconfirmed dispatch must be closed (watch_closed=1)"
    );
    assert!(
        svc.receipt(&format!("reply-{}", &sha256_hex("unreached:d-old")[..48]))
            .is_err()
    );
    assert!(
        svc.receipt(&format!("reply-{}", &sha256_hex("unconfirmed:d-old")[..48]))
            .is_err()
    );

    // 6. d-inflight is still in-flight -> stays Unknown.
    let rec_inflight = svc.receipt("d-inflight")?;
    assert_eq!(rec_inflight.status, Status::Unknown);
    Ok(())
}
