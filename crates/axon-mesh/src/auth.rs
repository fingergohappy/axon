use crate::Mesh;
use anyhow::{Context, Result};
use axon_proto::auth::*;
use axum::{
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    middleware::Next,
    response::Response,
};
use chrono::Utc;
use http::{HeaderMap, Method, StatusCode};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::HashMap, time::Duration};
use uuid::Uuid;

pub(super) const MAX_BODY: usize = 12 * 1024 * 1024;
pub(super) const RPC_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_NONCES: usize = 65_536;

#[derive(Clone)]
pub(super) struct Sender(pub String);

pub(super) async fn client(
    State(m): State<Mesh>,
    req: Request,
    next: Next,
) -> Result<Response, Response> {
    let auth = req
        .headers()
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let token = req
        .uri()
        .query()
        .filter(|_| {
            matches!(req.uri().path(), "/v1/ws" | "/v1/ws/term")
                || req.uri().path().starts_with("/v1/media/")
        })
        .and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "token")
                .map(|(_, v)| v)
        });
    if !check_bearer(&m.config.auth_token, auth, token.as_deref()) {
        return Err(crate::rest::unauthorized());
    }
    Ok(next.run(req).await)
}

fn purpose(path: &str) -> &'static str {
    if matches!(
        path.split('?').next(),
        Some("/peer/v1/term" | "/peer/v1/quic/term")
    ) {
        PEER_AUTH_PURPOSE_STREAM
    } else {
        PEER_AUTH_PURPOSE_RPC
    }
}

// Reject impossible requests without polling the body. verify_hmac checks
// freshness again after the read, using the original timestamp header.
async fn read_peer_body(
    headers: &HeaderMap,
    ts: &str,
    sig: &str,
    now: i64,
    body: Body,
    limit: usize,
) -> Result<Bytes, StatusCode> {
    let timestamp = ts
        .trim()
        .parse::<i64>()
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    if now.abs_diff(timestamp) > DEFAULT_MAX_HMAC_SKEW_SECS as u64
        || !sig
            .trim()
            .strip_prefix("sha256=")
            .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    for value in headers.get_all(http::header::CONTENT_LENGTH) {
        let length = value
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(StatusCode::BAD_REQUEST)?;
        if length > limit as u64 {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
    }
    to_bytes(body, limit)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)
}

pub(super) fn remember_nonce(
    seen: &mut HashMap<(String, String), i64>,
    node: &str,
    nonce: &str,
    now: i64,
) -> Result<(), StatusCode> {
    let key = (node.to_owned(), nonce.to_owned());
    if seen.get(&key).is_some_and(|expires| *expires >= now) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if seen.len() >= MAX_NONCES {
        seen.retain(|_, expires| *expires >= now);
        if seen.len() >= MAX_NONCES {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    // A request timestamped 300s in the future is still valid 600s
    // after arrival. Keep the nonce through the inclusive final second.
    seen.insert(key, now + 2 * DEFAULT_MAX_HMAC_SKEW_SECS);
    Ok(())
}

pub(super) async fn peer(
    State(m): State<Mesh>,
    req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let (mut parts, body) = req.into_parts();
    let denied = StatusCode::UNAUTHORIZED;
    let field = |key: &str| {
        parts
            .headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .ok_or(denied)
    };
    let node = field(HEADER_NODE_ID)?;
    let ts = field(HEADER_TIMESTAMP)?;
    let nonce = field(HEADER_NONCE)?;
    let sig = field(HEADER_SIGNATURE)?;
    if !m.peers.contains_key(node) || nonce.len() > 256 {
        return Err(denied);
    }

    // Router::nest strips the mount point, but the signature covers
    // the complete original request target including any query.
    let uri = parts
        .extensions
        .get::<axum::extract::OriginalUri>()
        .map_or(&parts.uri, |original| &original.0);
    let path = uri.path_and_query().ok_or(denied)?.as_str();
    let limit = if uri.path() == "/peer/v1/agent/send" || uri.path().ends_with("/attachments") {
        crate::files::MAX_UPLOAD
    } else {
        MAX_BODY
    };
    let body = read_peer_body(&parts.headers, ts, sig, Utc::now().timestamp(), body, limit).await?;
    let msg = canonical_peer_message(
        PEER_AUTH_VERSION,
        purpose(path),
        node,
        &m.config.node_id,
        parts.method.as_str(),
        path,
        &sha256_hex(&body),
        ts,
        nonce,
    );
    let now = Utc::now().timestamp();
    verify_hmac(
        &m.config.cluster_secret,
        msg,
        sig,
        ts,
        now,
        DEFAULT_MAX_HMAC_SKEW_SECS,
    )
    .map_err(|_| denied)?;
    remember_nonce(&mut m.nonces.lock().unwrap(), node, nonce, now)?;
    parts.extensions.insert(Sender(node.into()));
    Ok(next.run(Request::from_parts(parts, Body::from(body))).await)
}

impl Mesh {
    pub(crate) fn signed_request(
        &self,
        node: &str,
        method: Method,
        path: &str,
        body: &[u8],
    ) -> Result<(String, HeaderMap)> {
        let base = &self.peers.get(node).context("unknown peer")?.url;
        let ts = Utc::now().timestamp().to_string();
        let nonce = Uuid::new_v4().to_string();
        let msg = canonical_peer_message(
            PEER_AUTH_VERSION,
            purpose(path),
            &self.config.node_id,
            node,
            method.as_str(),
            path,
            &sha256_hex(body),
            &ts,
            &nonce,
        );
        let signature = compute_hmac(&self.config.cluster_secret, msg);
        let mut headers = HeaderMap::new();
        for (k, v) in [
            (HEADER_NODE_ID, &self.config.node_id),
            (HEADER_NONCE, &nonce),
            (HEADER_TIMESTAMP, &ts),
            (HEADER_SIGNATURE, &signature),
        ] {
            headers.insert(http::HeaderName::from_bytes(k.as_bytes())?, v.parse()?);
        }
        Ok((format!("{base}{path}"), headers))
    }
    pub(crate) async fn rpc<T: DeserializeOwned>(
        &self,
        node: &str,
        method: Method,
        path: &str,
        body: Vec<u8>,
    ) -> Result<T> {
        self.rpc_with_timeout(node, method, path, body, RPC_TIMEOUT)
            .await
    }
    pub(crate) async fn rpc_with_timeout<T: DeserializeOwned>(
        &self,
        node: &str,
        method: Method,
        path: &str,
        body: Vec<u8>,
        req_timeout: Duration,
    ) -> Result<T> {
        let (url, headers) = self.signed_request(node, method.clone(), path, &body)?;
        let mut resp = self
            .http
            .request(method, url)
            .timeout(req_timeout)
            .headers(headers)
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await?
            .error_for_status()?;
        anyhow::ensure!(resp.status().is_success(), "unexpected redirect");
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            anyhow::ensure!(
                bytes.len() + chunk.len() <= MAX_BODY,
                "oversized peer response"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub(crate) async fn get<T: DeserializeOwned>(&self, node: &str, path: &str) -> Result<T> {
        self.rpc(node, Method::GET, path, vec![]).await
    }
    pub(crate) async fn get_with_timeout<T: DeserializeOwned>(
        &self,
        node: &str,
        path: &str,
        req_timeout: Duration,
    ) -> Result<T> {
        self.rpc_with_timeout(node, Method::GET, path, vec![], req_timeout)
            .await
    }
    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        node: &str,
        path: &str,
        value: &impl Serialize,
    ) -> Result<T> {
        self.rpc(node, Method::POST, path, serde_json::to_vec(value)?)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unreadable_body() -> Body {
        Body::from_stream(futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<std::io::Result<Bytes>>> {
                panic!("invalid peer headers must be rejected before reading the body")
            },
        ))
    }

    #[tokio::test]
    async fn peer_prechecks_run_before_buffering() {
        let mut headers = HeaderMap::new();
        let sig = compute_hmac("test", "message");
        for (ts, signature) in [
            ("invalid", sig.as_str()),
            ("699", &sig),
            ("1301", &sig),
            ("-9223372036854775808", &sig),
            ("1000", "other"),
            ("1000", "sha256=short"),
        ] {
            assert_eq!(
                read_peer_body(&headers, ts, signature, 1000, unreadable_body(), MAX_BODY).await,
                Err(StatusCode::UNAUTHORIZED)
            );
        }
        headers.insert(http::header::CONTENT_LENGTH, (MAX_BODY + 1).into());
        assert_eq!(
            read_peer_body(&headers, "1000", &sig, 1000, unreadable_body(), MAX_BODY).await,
            Err(StatusCode::PAYLOAD_TOO_LARGE)
        );
        headers.insert(http::header::CONTENT_LENGTH, MAX_BODY.into());
        for ts in ["700", "1300"] {
            assert!(
                read_peer_body(&headers, ts, &sig, 1000, Body::empty(), MAX_BODY)
                    .await
                    .is_ok()
            );
        }
    }

    #[test]
    fn nonce_capacity_preserves_live_entries_through_expiry() {
        let mut seen = HashMap::new();
        remember_nonce(&mut seen, "a", "first", 0).unwrap();
        for i in 1..MAX_NONCES {
            remember_nonce(&mut seen, "a", &i.to_string(), 1).unwrap();
        }
        let expiry = 2 * DEFAULT_MAX_HMAC_SKEW_SECS;
        assert_eq!(
            remember_nonce(&mut seen, "b", "first", expiry),
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(seen.len(), MAX_NONCES);
        assert_eq!(
            remember_nonce(&mut seen, "a", "first", expiry),
            Err(StatusCode::UNAUTHORIZED)
        );
        remember_nonce(&mut seen, "b", "first", expiry + 1).unwrap();
        assert_eq!(seen.len(), MAX_NONCES);
        assert_eq!(
            remember_nonce(&mut seen, "a", "1", expiry + 1),
            Err(StatusCode::UNAUTHORIZED)
        );
    }
}
