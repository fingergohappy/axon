//! Why two machines do not come together, in words for `axon peers`.
//!
//! The one that refuses knows why. It tells the details only to somebody whose
//! signature proves the same `cluster_secret`: names and clocks are nobody
//! else's business. Everybody else learns that the secret is not the same.
use crate::{Mesh, auth::PeerHttpError};
use axon_proto::{address::validate_node_name, auth::*};
use axum::{
    Json,
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use chrono::Utc;
use http::{HeaderMap, HeaderName, Method, StatusCode};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
};

/// The only route that explains a refusal. Every machine asks for it regularly.
pub(crate) const HEALTH: &str = "/peer/v1/health";
/// Whom the sender wants to reach. The signature covers the name, so without
/// this a wrong one looks like a wrong secret.
pub(crate) const TARGET: HeaderName = HeaderName::from_static("x-axon-target-id");
const NOTED: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Reason {
    Secret,
    /// It is another machine than the sender thinks.
    Name,
    /// The sender is not in peers.toml.
    Unknown,
    Clock,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Refusal {
    reason: Reason,
    /// The real name of the machine that refuses, for whoever has the secret.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    node_id: String,
    /// How far the clock of the sender is ahead of the one here.
    #[serde(default, skip_serializing_if = "is_zero")]
    ahead_seconds: i64,
}

fn is_zero(seconds: &i64) -> bool {
    *seconds == 0
}

/// What has been logged, so that a problem every 15 seconds is one line.
#[derive(Default)]
pub(crate) struct Noted {
    refused: Mutex<HashSet<(String, Reason)>>,
    unreachable: Mutex<HashMap<String, String>>,
}

impl Noted {
    fn is_new(&self, node: &str, reason: Reason) -> bool {
        let mut refused = self.refused.lock().unwrap();
        // Strangers choose their names themselves.
        refused.len() < NOTED && refused.insert((node.into(), reason))
    }

    /// After every heartbeat. The error is empty if all is well.
    pub(crate) fn heartbeat(&self, node: &str, error: &str) {
        let mut unreachable = self.unreachable.lock().unwrap();
        if error.is_empty() {
            if unreachable.remove(node).is_some() {
                tracing::info!(node, "the other machine is online again");
            }
        } else if unreachable.get(node).is_none_or(|old| old != error) {
            tracing::warn!(node, "the other machine is offline: {error}");
            unreachable.insert(node.into(), error.into());
        }
    }
}

/// None if this is not about the signature.
fn explain(m: &Mesh, headers: &HeaderMap, path: &str, now: i64) -> Option<(String, Refusal)> {
    let field = |key: &str| headers.get(key).and_then(|v| v.to_str().ok());
    let node = field(HEADER_NODE_ID)?;
    validate_node_name(node).ok()?;
    let refusal = |reason, node_id: &str, ahead_seconds| {
        let node_id = node_id.to_owned();
        let refusal = Refusal {
            reason,
            node_id,
            ahead_seconds,
        };
        Some((node.to_owned(), refusal))
    };
    let own = &m.config.node_id;
    let target = field(TARGET.as_str()).unwrap_or(own);
    let (ts, nonce) = (field(HEADER_TIMESTAMP)?, field(HEADER_NONCE)?);
    let sent = ts.trim().parse::<i64>().ok()?;
    let message = canonical_peer_message(
        PEER_AUTH_VERSION,
        PEER_AUTH_PURPOSE_RPC,
        node,
        target,
        Method::GET.as_str(),
        path,
        &sha256_hex(b""),
        ts,
        nonce,
    );
    let signature = field(HEADER_SIGNATURE)?;
    // The clocks are a question of their own.
    if verify_hmac(&m.config.cluster_secret, message, signature, ts, sent, 0).is_err() {
        return refusal(Reason::Secret, "", 0);
    }
    if target != own {
        return refusal(Reason::Name, own, 0);
    }
    if !m.peers.contains_key(node) {
        return refusal(Reason::Unknown, own, 0);
    }
    if now.abs_diff(sent) > DEFAULT_MAX_HMAC_SKEW_SECS as u64 {
        return refusal(Reason::Clock, own, sent.saturating_sub(now));
    }
    None
}

/// Goes around the check of the signature, which decides alone who gets in.
pub(crate) async fn layer(State(m): State<Mesh>, req: Request, next: Next) -> Response {
    let uri = req
        .extensions()
        .get::<axum::extract::OriginalUri>()
        .map_or(req.uri(), |original| &original.0);
    let asks = req.method() == Method::GET && uri.path() == HEALTH;
    let path = uri.path_and_query().map(|path| path.as_str().to_owned());
    let headers = asks.then(|| req.headers().clone());
    let response = next.run(req).await;
    if response.status() != StatusCode::UNAUTHORIZED {
        return response;
    }
    let Some((headers, path)) = headers.zip(path) else {
        return response;
    };
    let Some((node, refusal)) = explain(&m, &headers, &path, Utc::now().timestamp()) else {
        return response;
    };
    if m.noted.is_new(&node, refusal.reason) {
        let own = &m.config.node_id;
        let why = match refusal.reason {
            Reason::Secret => "the cluster_secret is not the same on both, or not set".into(),
            Reason::Name => format!("it takes this machine for another one, but this is {own}"),
            Reason::Unknown => format!("{node} is not in peers.toml here"),
            Reason::Clock => "the clocks are too far apart".into(),
        };
        tracing::warn!(node, "refused another machine: {why}");
    }
    (StatusCode::UNAUTHORIZED, Json(refusal)).into_response()
}

/// What to do about an error of the heartbeat. Never a secret, and no text of
/// whoever has answered.
pub(crate) fn describe(own: &str, node: &str, url: &str, error: &anyhow::Error) -> String {
    let Some(http) = error.downcast_ref::<PeerHttpError>() else {
        if let Some(error) = error.downcast_ref::<reqwest::Error>()
            && !error.is_timeout()
            && error.is_connect()
        {
            // The outer ones only say that it failed.
            let mut cause: &dyn std::error::Error = error;
            while let Some(inner) = cause.source() {
                cause = inner;
            }
            return format!("cannot connect to {url}: {cause}");
        }
        let is_timeout = error.is::<tokio::time::error::Elapsed>()
            || error
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout);
        return match is_timeout {
            true => format!("no answer from {url}: check the address and the firewall there"),
            false => format!("what answers on {url} is not an Axon that this one understands"),
        };
    };
    if http.status != StatusCode::UNAUTHORIZED {
        return format!("{url} answers with HTTP status {}", http.status.as_u16());
    }
    let refusal = serde_json::from_str::<Refusal>(&http.body).ok();
    let refusal =
        refusal.filter(|r| r.node_id.is_empty() || validate_node_name(&r.node_id).is_ok());
    let Some(refusal) = refusal else {
        // Versions up to 0.3.0 do not say why.
        return format!(
            "{node} refuses this machine: compare cluster_secret, the names in peers.toml and the clocks on both"
        );
    };
    match refusal.reason {
        Reason::Secret => format!(
            "{node} refuses this machine: cluster_secret is not the same on both, or not set there"
        ),
        Reason::Name => format!(
            "{url} is {}, not {node}: correct the id in peers.toml here",
            refusal.node_id
        ),
        Reason::Unknown => {
            format!("{node} does not know this machine: add {own} to peers.toml there")
        }
        Reason::Clock => format!(
            "the clock here is {} minutes {} that of {node}: set both to the right time",
            refusal.ahead_seconds.unsigned_abs() / 60,
            match refusal.ahead_seconds > 0 {
                true => "ahead of",
                false => "behind",
            }
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::tests::node;
    use anyhow::Result;
    use std::sync::Arc;

    const URL: &str = "http://127.0.0.1:1";

    /// Starts machine `b`, which knows `knows` and has this secret. Machine `a`
    /// calls it `called`.
    async fn ask(knows: &str, secret: &str, called: &str) -> Result<String> {
        let (_b_dir, mut b, _b_stop) = node("b", knows, URL.into())?;
        let config = &mut Arc::get_mut(&mut b.0).unwrap().config;
        config.cluster_secret = secret.into();
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", tcp.local_addr()?);
        tokio::spawn(axum::serve(tcp, b.routes(false)).into_future());

        let (_a_dir, a, _a_stop) = node("a", called, url.clone())?;
        a.heartbeat(called).await?;
        a.heartbeat(called).await?;
        let peers = a.store.peers()?;
        let error = peers[0].error.replace(&url, "URL");
        assert_eq!(peers[0].online, error.is_empty());
        assert!(!error.contains("secret-of"), "{error}");
        // One line for each of the two logs, however often it happens.
        assert_eq!(
            b.noted.refused.lock().unwrap().len(),
            usize::from(!error.is_empty())
        );
        assert_eq!(
            a.noted.unreachable.lock().unwrap().len(),
            usize::from(!error.is_empty())
        );
        Ok(error)
    }

    #[tokio::test]
    async fn each_reason_has_its_own_words() -> Result<()> {
        assert_eq!(ask("a", "test-secret", "b").await?, "");
        for (knows, secret, called, expected) in [
            (
                "a",
                "secret-of-b",
                "b",
                "b refuses this machine: cluster_secret is not the same on both, or not set there",
            ),
            (
                "a",
                "",
                "b",
                "b refuses this machine: cluster_secret is not the same on both, or not set there",
            ),
            (
                "a",
                "test-secret",
                "c",
                "URL is b, not c: correct the id in peers.toml here",
            ),
            (
                "x",
                "test-secret",
                "b",
                "b does not know this machine: add a to peers.toml there",
            ),
        ] {
            assert_eq!(ask(knows, secret, called).await?, expected);
        }
        let (_dir, a, _stop) = node("a", "b", URL.into())?;
        a.heartbeat("b").await?;
        let error = &a.store.peers()?[0].error;
        let start = format!("cannot connect to {URL}: ");
        assert!(
            error.starts_with(&start) && error.contains("refused"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn a_stranger_learns_nothing_but_the_secret() -> Result<()> {
        let (_a_dir, a, _a_stop) = node("a", "c", URL.into())?;
        let (_b_dir, mut b, _b_stop) = node("b", "x", URL.into())?;
        let (_, headers) = a.signed_request("c", Method::GET, HEALTH, &[])?;
        assert_eq!(headers[&TARGET], "c");
        let now = Utc::now().timestamp();
        let reason = |b: &Mesh, now| {
            let (node, refusal) = explain(b, &headers, HEALTH, now).unwrap();
            assert_eq!(node, "a");
            refusal
        };
        assert_eq!(reason(&b, now).node_id, "b");
        let config = &mut Arc::get_mut(&mut b.0).unwrap().config;
        config.cluster_secret = "secret-of-b".into();
        let refusal = reason(&b, now);
        assert_eq!(
            (refusal.reason, refusal.node_id.as_str()),
            (Reason::Secret, "")
        );
        assert_eq!(serde_json::to_string(&refusal)?, r#"{"reason":"secret"}"#);
        // Only this route tells the target.
        let (_, headers) = a.signed_request("c", Method::GET, "/peer/v1/snapshot", &[])?;
        assert!(!headers.contains_key(&TARGET));
        Ok(())
    }

    #[test]
    fn clocks_that_differ_are_told_in_minutes() -> Result<()> {
        let (_a_dir, a, _a_stop) = node("a", "b", URL.into())?;
        let (_b_dir, b, _b_stop) = node("b", "a", URL.into())?;
        let (_, headers) = a.signed_request("b", Method::GET, HEALTH, &[])?;
        let now = Utc::now().timestamp();
        assert!(explain(&b, &headers, HEALTH, now).is_none());
        for (ahead, expected) in [
            (3600, "the clock here is 60 minutes ahead of that of b"),
            (-900, "the clock here is 15 minutes behind that of b"),
        ] {
            let (_, refusal) = explain(&b, &headers, HEALTH, now - ahead).unwrap();
            assert_eq!(refusal.reason, Reason::Clock);
            let body = serde_json::to_string(&Refusal {
                ahead_seconds: ahead,
                ..refusal
            })?;
            let status = reqwest::StatusCode::UNAUTHORIZED;
            let text = describe("a", "b", URL, &PeerHttpError { status, body }.into());
            assert!(text.starts_with(expected), "{text}");
        }
        // Versions up to 0.3.0 say only no.
        let status = reqwest::StatusCode::UNAUTHORIZED;
        let body = String::new();
        let text = describe("a", "b", URL, &PeerHttpError { status, body }.into());
        assert!(text.contains("compare cluster_secret"), "{text}");
        Ok(())
    }
}
