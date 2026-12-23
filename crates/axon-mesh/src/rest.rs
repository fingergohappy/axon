//! SiliGo v1. A peer request always terminates here, including on owner mismatch.
//! Authorize the route before reading its body and never forward client credentials.
mod agent;
mod bootstrap;
pub(crate) mod devices;
mod sessions;

use crate::{Mesh, auth, compat, files, interaction};
use anyhow::{Context, Result, ensure};
use axon_dispatch::{SessionRecord, SessionService};
use axon_proto::v1::*;
use axum::{
    Json, Router,
    body::{Body, Bytes, to_bytes},
    extract::{DefaultBodyLimit, Path, Request, State},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use http::{Method, StatusCode, header};
use serde_json::Value;
use std::{collections::HashMap, time::Duration};

pub(super) fn routes() -> Router<Mesh> {
    Router::new()
        .route("/bootstrap", get(handle))
        .route("/sessions", post(handle))
        .route("/sessions/{id}", patch(handle).delete(handle))
        .route("/sessions/{id}/{action}", get(handle).post(handle))
        .route("/sessions/{id}/queue/{qid}", post(handle).delete(handle))
        .route("/machines/{host}/dirs", get(handle).post(handle))
        .route("/machines/{host}/tmux/{resource}", get(handle).post(handle))
        .route(
            "/machines/{host}/tmux/{resource}/{target}",
            axum::routing::delete(handle),
        )
        .route(
            "/machines/{host}/tmux/panes/{target}/{op}",
            get(handle).post(handle),
        )
        .route("/devices/apns", post(handle))
        .route("/agent/send", post(handle))
        .route("/agent/session", post(handle))
        .route("/media/{media}", get(handle))
        .layer(DefaultBodyLimit::max(files::MAX_UPLOAD))
}

pub(super) fn private() -> Router<Mesh> {
    Router::new()
        .route("/internal/send", post(handle))
        .route("/internal/session", post(handle))
        .layer(DefaultBodyLimit::max(files::MAX_UPLOAD))
}

#[derive(Debug)]
struct Domain(&'static str, String);
impl std::fmt::Display for Domain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.1)
    }
}
impl std::error::Error for Domain {}
pub(crate) fn error(code: &'static str, msg: impl Into<String>) -> anyhow::Error {
    Domain(code, msg.into()).into()
}

pub(crate) fn failure(e: anyhow::Error) -> Response {
    use axon_dispatch::Error::*;
    let (code, message) = if let Some(Domain(code, msg)) = e.downcast_ref::<Domain>() {
        (*code, msg.as_str())
    } else {
        match e.downcast_ref::<axon_dispatch::Error>() {
            Some(NotFound) => (ERR_SESSION_NOT_FOUND, "session not found"),
            Some(Conflict(_) | RevisionConflict) => (ERR_CONFLICT, "conflicting operation"),
            Some(Sql(_) | Io(_) | Poisoned | Json(_)) => (ERR_INTERNAL, "storage error"),
            _ if e.is::<tokio::task::JoinError>() || e.is::<std::io::Error>() => {
                (ERR_INTERNAL, "internal error")
            }
            _ if e.is::<axon_mux::MuxError>() => (ERR_PROVIDER_ERROR, "terminal unavailable"),
            _ => (ERR_BAD_REQUEST, "invalid request"),
        }
    };
    let status = match code {
        ERR_UNAUTHORIZED => StatusCode::UNAUTHORIZED,
        ERR_SESSION_NOT_FOUND
        | ERR_APPROVAL_NOT_FOUND
        | ERR_QUESTION_NOT_FOUND
        | ERR_MEDIA_NOT_FOUND
        | ERR_QUEUE_ITEM_NOT_FOUND => StatusCode::NOT_FOUND,
        ERR_CONFLICT => StatusCode::CONFLICT,
        ERR_MACHINE_OFFLINE => StatusCode::SERVICE_UNAVAILABLE,
        ERR_PAYLOAD_TOO_LARGE => StatusCode::PAYLOAD_TOO_LARGE,
        ERR_PROVIDER_ERROR => StatusCode::BAD_GATEWAY,
        ERR_INTERNAL => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::BAD_REQUEST,
    };
    (
        status,
        axum::Json(ErrorResponse {
            error: ErrorBody {
                code: code.into(),
                message: message.into(),
                details: Default::default(),
            },
        }),
    )
        .into_response()
}

pub(super) fn unauthorized() -> Response {
    failure(error(ERR_UNAUTHORIZED, "unauthorized"))
}

async fn read(body: Body, limit: usize) -> Result<Bytes> {
    to_bytes(body, limit)
        .await
        .map_err(|_| error(ERR_PAYLOAD_TOO_LARGE, "request body too large"))
}

async fn json_body(req: Request) -> Result<Value> {
    let bytes = read(req.into_body(), auth::MAX_BODY).await?;
    if bytes.is_empty() {
        return Ok(serde_json::json!({}));
    }
    let data: Value = serde_json::from_slice(&bytes)?;
    ensure!(data.is_object(), "expected an object");
    Ok(data)
}

fn owner(id: &str) -> Result<&str> {
    let (node, suffix) = id.split_once(':').context("missing owner")?;
    axon_proto::address::validate_node_name(node)?;
    axon_proto::address::validate_id(suffix)?;
    Ok(node)
}

fn active(m: &Mesh, id: &str) -> Result<SessionRecord> {
    SessionService::new(m.store.clone())
        .get(id)?
        .filter(|r| r.active)
        .ok_or_else(|| error(ERR_SESSION_NOT_FOUND, "session not found"))
}

pub(crate) async fn session(m: &Mesh, id: &str) -> Result<SessionRecord> {
    let id = id.to_owned();
    m.db(move |m| active(m, &id)).await
}

async fn handle(
    State(m): State<Mesh>,
    path: Result<Path<HashMap<String, String>>, axum::extract::rejection::PathRejection>,
    req: Request,
) -> Response {
    match path {
        Ok(Path(path)) => route(&m, path, req).await.unwrap_or_else(failure),
        Err(_) => failure(error(ERR_BAD_REQUEST, "invalid path")),
    }
}

async fn route(m: &Mesh, mut path: HashMap<String, String>, req: Request) -> Result<Response> {
    let peer = req.extensions().get::<auth::Sender>().is_some();
    let method = req.method().clone();
    let local = m.store.owner();
    if let Some(id) = path.remove("media") {
        let node = owner(&id).map_err(|_| error(ERR_MEDIA_NOT_FOUND, "invalid media id"))?;
        if node != local {
            return relay(m, node, req).await;
        }
        return files::handle(m, None, "media", Some(id), req).await;
    }
    if let Some(node) = path.remove("host") {
        if node != local {
            return relay(m, &node, req).await;
        }
        let op = path.remove("op");
        let target = path.remove("target");
        if op.is_some() || path.contains_key("resource") {
            let resource = path.get("resource").map_or("panes", String::as_str);
            ensure!(
                matches!(
                    (&method, resource, target.is_some(), op.as_deref()),
                    (&Method::GET, "panes", false, None)
                        | (&Method::POST, "sessions" | "windows", false, None)
                        | (&Method::GET, "panes", true, Some("screen"))
                        | (&Method::POST, "panes", true, Some("keys" | "run"))
                        | (&Method::DELETE, "sessions" | "panes", true, None)
                ),
                "invalid tmux operation"
            );
            return compat::handle(m, resource, target, op, req).await;
        }
        return files::handle(m, None, "dirs", None, req).await;
    }
    if let Some(id) = path.remove("id") {
        let node = owner(&id).map_err(|_| error(ERR_SESSION_NOT_FOUND, "invalid session id"))?;
        if node != local {
            return relay(m, node, req).await;
        }
        let record = session(m, &id).await?;
        let qid = path.remove("qid");
        let action = path
            .get("action")
            .map_or(if qid.is_some() { "queue" } else { "" }, String::as_str);
        match (&method, action) {
            (&Method::GET, "timeline") => sessions::timeline(m, record, req.uri()).await,
            (&Method::PATCH, "") => sessions::patch(m, id, json_body(req).await?).await,
            (&Method::DELETE, "") => sessions::delete(m, record).await,
            (&Method::GET, "diff" | "file") | (&Method::POST, "attachments") => {
                files::handle(m, Some(record), action, None, req).await
            }
            (&Method::GET, "models" | "commands")
            | (
                &Method::POST,
                "prompt" | "send-now" | "queue" | "approve" | "answer" | "model" | "keys",
            )
            | (&Method::DELETE, "queue") => {
                let body = json_body(req).await?;
                let m = m.clone();
                let action = action.to_owned();
                // A disconnected HTTP client must not cancel a committed claim mid-write.
                let result = tokio::spawn(async move {
                    interaction::handle(&m, record, &action, qid, method, body).await
                })
                .await??;
                Ok(Json(result).into_response())
            }
            _ => anyhow::bail!("unsupported session action"),
        }
    } else {
        match req.uri().path() {
            "/bootstrap" => bootstrap::get(m, peer).await,
            "/devices/apns" => devices::register(m, json_body(req).await?, peer).await,
            "/sessions" => sessions::create(m, req).await,
            "/agent/send" | "/internal/send" => agent::run(m, req, true).await,
            "/agent/session" | "/internal/session" => agent::run(m, req, false).await,
            _ => anyhow::bail!("unsupported request"),
        }
    }
}

// Authenticate exactly the bytes sent to the owner. Header allowlists are
// intentional. Cookies, authorization and query tokens must stay on this hop.
async fn relay(m: &Mesh, node: &str, req: Request) -> Result<Response> {
    ensure!(
        req.extensions().get::<auth::Sender>().is_none(),
        "wrong owner"
    );
    let offline = || error(ERR_MACHINE_OFFLINE, "owner unavailable");
    axon_proto::address::validate_node_name(node)?;
    if !m.peers.contains_key(node) {
        return Err(offline());
    }
    let (parts, body) = req.into_parts();
    let suffix = match parts.uri.path() {
        "/internal/send" => "/agent/send",
        "/internal/session" => "/agent/session",
        p => p,
    };
    let mut path = format!("/peer/v1{suffix}");
    if suffix.starts_with("/agent/") {
        // Identity fallback headers aren't covered by peer HMAC. Bind them
        // to the signed query instead, ignoring any caller-provided query.
        let query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(
                ["x-siligo-session-id", "x-siligo-pane-id"]
                    .into_iter()
                    .filter_map(|key| Some((key, parts.headers.get(key)?.to_str().ok()?))),
            )
            .finish();
        if !query.is_empty() {
            path.push('?');
            path.push_str(&query);
        }
    } else if let Some(raw) = parts.uri.query() {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(url::form_urlencoded::parse(raw.as_bytes()).filter(|(k, _)| k != "token"))
            .finish();
        if !query.is_empty() {
            path.push('?');
            path.push_str(&query);
        }
    }
    let upload = suffix == "/agent/send" || suffix.ends_with("/attachments");
    let bytes = read(
        body,
        if upload {
            files::MAX_UPLOAD
        } else {
            auth::MAX_BODY
        },
    )
    .await?;
    let (url, mut headers) = m.signed_request(node, parts.method.clone(), &path, &bytes)?;
    for key in ["range", "content-type"] {
        if let Some(value) = parts.headers.get(key) {
            headers.insert(key, value.clone());
        }
    }
    let resp = m
        .http
        .request(parts.method, url)
        .headers(headers)
        .body(bytes)
        .timeout(Duration::from_secs(
            if upload || suffix.starts_with("/media/") {
                60
            } else {
                20
            },
        ))
        .send()
        .await
        .map_err(|_| offline())?;
    if resp.status().is_redirection() || resp.status() == StatusCode::UNAUTHORIZED {
        return Err(offline());
    }
    let mut out = Response::builder().status(resp.status());
    for key in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::CONTENT_DISPOSITION,
        header::CACHE_CONTROL,
        header::CONTENT_SECURITY_POLICY,
        header::X_CONTENT_TYPE_OPTIONS,
    ] {
        if let Some(value) = resp.headers().get(&key) {
            out = out.header(key, value);
        }
    }
    Ok(out.body(Body::from_stream(resp.bytes_stream()))?)
}
