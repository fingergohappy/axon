//! SiliGo v1. A peer request always terminates here, including on owner mismatch.
//! Authorize the route before reading its body and never forward client credentials.
mod agent;
pub(crate) mod bootstrap;
pub(crate) mod devices;
mod sessions;

use crate::{Mesh, auth, compat, files, interaction};
use anyhow::{Context, Result, ensure};
use axon_dispatch::{SessionRecord, SessionService};
use axon_proto::address::PaneKey;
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
        .route("/machines/{host}/doc", get(handle).put(handle))
        .route("/machines/{host}/doc/picture", get(handle))
        .route("/machines/{host}/doc/nvim", post(handle))
        .route("/machines/{host}/docs", get(handle))
        .route(
            "/machines/{host}/files",
            get(handle).patch(handle).put(handle),
        )
        .route("/machines/{host}/files/list", get(handle))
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
        .route("/panes/{key}/attachments", post(handle))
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
    if let Some(crate::panes::CreateFailure::Uncertain { status, .. }) =
        e.downcast_ref::<crate::panes::CreateFailure>()
    {
        let code = if *status == StatusCode::GATEWAY_TIMEOUT {
            ERR_PROVIDER_ERROR
        } else {
            ERR_INTERNAL
        };
        let message = status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_owned();
        return (
            *status,
            axum::Json(ErrorResponse {
                error: ErrorBody {
                    code: code.into(),
                    message,
                    details: Default::default(),
                },
            }),
        )
            .into_response();
    }
    let inner = match e.downcast_ref::<crate::panes::CreateFailure>() {
        Some(crate::panes::CreateFailure::NotCreated(src)) => src,
        _ => &e,
    };
    let (code, message) = if let Some(Domain(code, msg)) = inner.downcast_ref::<Domain>() {
        (*code, msg.as_str())
    } else {
        match inner.downcast_ref::<axon_dispatch::Error>() {
            Some(NotFound) => (ERR_SESSION_NOT_FOUND, "session not found"),
            Some(Conflict(_) | RevisionConflict) => (ERR_CONFLICT, "conflicting operation"),
            Some(Sql(_) | Io(_) | Poisoned | Json(_)) => (ERR_INTERNAL, "storage error"),
            _ if inner.is::<tokio::task::JoinError>() || inner.is::<std::io::Error>() => {
                (ERR_INTERNAL, "internal error")
            }
            _ if inner.is::<axon_mux::MuxError>() => (ERR_PROVIDER_ERROR, "terminal unavailable"),
            _ => (ERR_BAD_REQUEST, "invalid request"),
        }
    };
    let status = match code {
        ERR_UNAUTHORIZED => StatusCode::UNAUTHORIZED,
        ERR_SESSION_NOT_FOUND
        | ERR_APPROVAL_NOT_FOUND
        | ERR_QUESTION_NOT_FOUND
        | ERR_MEDIA_NOT_FOUND
        | ERR_DOCUMENT_NOT_FOUND
        | ERR_EDITOR_NOT_FOUND
        | ERR_FILE_NOT_FOUND
        | ERR_FOLDER_NOT_FOUND
        | ERR_QUEUE_ITEM_NOT_FOUND => StatusCode::NOT_FOUND,
        ERR_CONFLICT
        | ERR_SCREEN_UNAVAILABLE
        | ERR_PROMPT_NOT_WAITING
        | ERR_PROMPT_MISMATCH
        | ERR_MENU_OPEN
        | ERR_MENU_UNKNOWN
        | ERR_AGENT_STARTING => StatusCode::CONFLICT,
        ERR_MACHINE_OFFLINE | ERR_BUSY => StatusCode::SERVICE_UNAVAILABLE,
        ERR_DOCUMENT_NOT_WRITABLE
        | ERR_FILE_NOT_READABLE
        | ERR_FILE_NOT_WRITABLE
        | ERR_HIDDEN_PATH
        | ERR_OUTSIDE_WORKSPACE
        | ERR_SYMBOLIC_LINK => StatusCode::FORBIDDEN,
        ERR_NOT_A_FILE | ERR_NOT_A_FOLDER | ERR_NOT_TEXT => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ERR_HASH_MISMATCH => StatusCode::UNPROCESSABLE_ENTITY,
        ERR_PEER_TOO_OLD => StatusCode::NOT_IMPLEMENTED,
        ERR_DISK_FULL => StatusCode::INSUFFICIENT_STORAGE,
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
    if let Some(key) = path.remove("key") {
        let key: PaneKey = key
            .parse()
            .map_err(|_| error(ERR_BAD_REQUEST, "invalid pane key"))?;
        if key.node_id() != local {
            return relay(m, key.node_id(), req).await;
        }
        m.live_pane(&key)
            .await
            .map_err(|_| error(ERR_SESSION_NOT_FOUND, "pane not found"))?;
        return files::pane_upload(m, &key, req).await;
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
        let action = match req.uri().path().rsplit('/').next() {
            Some(action @ ("doc" | "docs" | "picture" | "nvim" | "files" | "list")) => {
                action.to_owned()
            }
            _ => "dirs".to_owned(),
        };
        return files::handle(m, None, &action, None, req).await;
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
    let is_text = files::is_text_route(suffix);
    let upload = suffix == "/agent/send" || suffix.ends_with("/attachments") || is_text;
    let bytes = read(
        body,
        if upload {
            files::MAX_UPLOAD
        } else {
            auth::MAX_BODY
        },
    )
    .await?;
    let has_body = !bytes.is_empty();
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
        .await;
    let resp = match resp {
        Ok(resp) => resp,
        // Without a route, a node hangs up on a large body, and what it said
        // before can get lost.
        Err(_) if is_text && has_body && lacks_text_files(m, node).await => return Err(too_old()),
        Err(_) => return Err(offline()),
    };
    if resp.status().is_redirection() || resp.status() == StatusCode::UNAUTHORIZED {
        return Err(offline());
    }
    if is_text && has_no_route(&resp) {
        return Err(too_old());
    }
    let mut out = Response::builder().status(resp.status());
    for key in files::TEXT_HEADERS {
        if let Some(value) = resp.headers().get(&key) {
            out = out.header(key, value);
        }
    }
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

/// Handlers always explain themselves in JSON.
fn has_no_route(resp: &reqwest::Response) -> bool {
    let kind = resp.headers().get(header::CONTENT_TYPE);
    let is_json = kind.is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    resp.status() == StatusCode::NOT_FOUND && !is_json
}

fn too_old() -> anyhow::Error {
    error(
        ERR_PEER_TOO_OLD,
        "Axon on the machine with this file is too old for this",
    )
}

/// Asks for no file in particular, which a node with the route refuses.
async fn lacks_text_files(m: &Mesh, node: &str) -> bool {
    let path = format!("/peer/v1/machines/{node}/files");
    let Ok((url, headers)) = m.signed_request(node, Method::GET, &path, &[]) else {
        return false;
    };
    let request = m.http.get(url).headers(headers).timeout(auth::RPC_TIMEOUT);
    request.send().await.is_ok_and(|resp| has_no_route(&resp))
}

pub(crate) async fn voice_config(State(m): State<Mesh>) -> impl IntoResponse {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({
            "geminiApiKey": m.config.gemini_api_key.trim(),
            "geminiLiveModel": m.config.gemini_live_model.trim(),
            "openaiApiKey": m.config.openai_api_key.trim(),
        })),
    )
}

#[cfg(test)]
mod voice_config_tests {
    use super::*;
    use crate::{ChannelService, NativePtyBackend, Store};
    use axon_proto::config::NodeConfig;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn voice_config_requires_bearer_sets_no_store_and_is_not_exposed_on_peer_or_health()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = NodeConfig {
            node_id: "hub".into(),
            auth_token: "client-bearer".into(),
            cluster_secret: "cluster-secret".into(),
            gemini_api_key: "gem-test-key".into(),
            gemini_live_model: "gemini-2.5-flash-native-audio-preview".into(),
            openai_api_key: "oai-test-key".into(),
            ..Default::default()
        };
        let store = Store::open(":memory:", "hub")?;
        let channels = ChannelService::new(store.clone(), &[])?;
        let mux = NativePtyBackend::new(
            "hub",
            dir.path().join("shims"),
            dir.path().join("socket"),
            "unused",
        )?;
        let (mesh, _) = Mesh::new(
            config,
            Default::default(),
            store,
            channels,
            mux,
            tokio::sync::watch::channel(false).1,
            None,
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let client = reqwest::Client::new();
        let check = async {
            let unauth = client.get(format!("{base}/v1/voice/config")).send().await?;
            assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

            let wrong = client
                .get(format!("{base}/v1/voice/config"))
                .bearer_auth("wrong-token")
                .send()
                .await?;
            assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

            let ok = client
                .get(format!("{base}/v1/voice/config"))
                .bearer_auth("client-bearer")
                .send()
                .await?;
            assert_eq!(ok.status(), StatusCode::OK);
            assert_eq!(
                ok.headers()
                    .get(header::CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store")
            );
            let body: Value = ok.json().await?;
            assert_eq!(
                body,
                serde_json::json!({
                    "geminiApiKey": "gem-test-key",
                    "geminiLiveModel": "gemini-2.5-flash-native-audio-preview",
                    "openaiApiKey": "oai-test-key",
                })
            );

            let peer = client
                .get(format!("{base}/peer/v1/voice/config"))
                .send()
                .await?;
            assert_ne!(peer.status(), StatusCode::OK);

            let health = client.get(format!("{base}/v1/health")).send().await?;
            assert_eq!(health.status(), StatusCode::OK);
            let health_text = health.text().await?;
            assert!(!health_text.contains("gem-test-key"));
            assert!(!health_text.contains("oai-test-key"));
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _ = axum::serve(listener, mesh.routes(false)) => anyhow::bail!("server exited early"),
            result = check => result,
        }
    }
}
