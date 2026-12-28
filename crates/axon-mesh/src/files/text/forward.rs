//! Passes a request on to the node that has the file.
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Result, ensure};
use axon_proto::{
    auth::sha256_hex,
    v1::{ERR_MACHINE_OFFLINE, ERR_PEER_TOO_OLD, ERR_WRITE_UNCERTAIN},
};
use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{Method, StatusCode, header},
    response::Response,
};
use futures_util::{StreamExt, stream};
use tokio::time::{Instant, sleep_until, timeout};

use super::{HEADERS, limit_of, transfer};
use crate::{Mesh, auth, rest::error};

/// For the answer, after the last piece of the request. The other node lets a
/// request wait for its turn, and a disk can be slow.
const ANSWER: Duration = Duration::from_secs(60);
/// Only the pauses are limited, as nobody knows how fast the network is.
const WHOLE: Duration = Duration::from_secs(60 * 60);

pub(crate) async fn forward(m: &Mesh, node: &str, req: Request) -> Result<Response> {
    ensure!(
        req.extensions().get::<auth::Sender>().is_none(),
        "wrong owner"
    );
    axon_proto::address::validate_node_name(node)?;
    if !m.peers.contains_key(node) {
        return Err(offline());
    }
    let (parts, body) = req.into_parts();
    let mut path = format!("/peer/v1{}", parts.uri.path());
    let query = super::pairs(parts.uri.query().unwrap_or_default());
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(query.filter(|(key, _)| key != "token"))
        .finish();
    if !query.is_empty() {
        // A plus is a plus here, and it has written that as %2B.
        path = format!("{path}?{}", query.replace('+', "%20"));
    }
    let limit = limit_of(&parts.method);
    let is_write = limit.is_some();
    let (body, hash, _room) = match limit {
        Some(limit) => {
            let (body, room) = transfer::receive(&parts.headers, body, limit, |n| n).await?;
            let body = Bytes::from(body);
            let (body, hash) = transfer::apart(move || {
                let hash = sha256_hex(&body);
                (body, hash)
            })
            .await?;
            (body, hash, Some(room))
        }
        None => (Bytes::new(), sha256_hex([]), None),
    };
    let (url, mut headers) = m.signed(node, parts.method.clone(), &path, &hash)?;
    headers.insert(auth::BODY_HASH, hash.parse()?);
    let mut request = m.http.request(parts.method, url).timeout(WHOLE);
    let sent = Arc::new(Mutex::new((Instant::now(), is_write && body.is_empty())));
    if is_write {
        headers.insert(header::CONTENT_LENGTH, body.len().into());
        let progress = sent.clone();
        let pieces = transfer::pieces(body).map(move |piece| {
            *progress.lock().unwrap() = (Instant::now(), true);
            Ok::<_, std::convert::Infallible>(piece)
        });
        request = request.body(reqwest::Body::wrap_stream(pieces));
    }
    let resp = match send(request.headers(headers), &sent).await {
        Ok(resp) => resp,
        // Without a route, a node hangs up on a large body, and what it said
        // before can get lost.
        Err(true) if lacks_route(m, node).await => return Err(too_old()),
        Err(true) => return Err(uncertain()),
        Err(false) => return Err(offline()),
    };
    // The other node has refused it before it looked at the body.
    if resp.status().is_redirection() || resp.status() == StatusCode::UNAUTHORIZED {
        return Err(offline());
    }
    if has_no_route(&resp) {
        return Err(too_old());
    }
    let mut out = Response::builder().status(resp.status());
    let kept = [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CACHE_CONTROL,
        header::X_CONTENT_TYPE_OPTIONS,
    ];
    for key in kept.iter().chain(&HEADERS) {
        if let Some(value) = resp.headers().get(key) {
            out = out.header(key, value);
        }
    }
    if is_write {
        // Without the whole answer, nobody knows what it was.
        let answer = timeout(ANSWER, resp.bytes()).await;
        let answer = answer.ok().and_then(Result::ok).ok_or_else(uncertain)?;
        return Ok(out.body(answer.into())?);
    }
    let body = stream::unfold(resp.bytes_stream(), |mut body| async {
        let piece = match timeout(ANSWER, body.next()).await {
            Ok(piece) => piece?.map_err(std::io::Error::other),
            Err(e) => Err(e.into()),
        };
        Some((piece, body))
    });
    Ok(out.body(Body::from_stream(body))?)
}

/// Or whether the other node may have got a request to write.
async fn send(
    request: reqwest::RequestBuilder,
    sent: &Mutex<(Instant, bool)>,
) -> std::result::Result<reqwest::Response, bool> {
    let mut sending = std::pin::pin!(request.send());
    loop {
        let limit = sent.lock().unwrap().0 + ANSWER;
        tokio::select! {
            result = &mut sending => {
                return result.map_err(|e| !e.is_connect() && sent.lock().unwrap().1);
            }
            _ = sleep_until(limit) => {
                let (last, has_begun) = *sent.lock().unwrap();
                if last + ANSWER <= Instant::now() {
                    return Err(has_begun);
                }
            }
        }
    }
}

/// Asks for no file in particular, which a node with the route refuses.
async fn lacks_route(m: &Mesh, node: &str) -> bool {
    let path = format!("/peer/v1/machines/{node}/files");
    let hash = sha256_hex([]);
    let Ok((url, mut headers)) = m.signed(node, Method::GET, &path, &hash) else {
        return false;
    };
    headers.insert(auth::BODY_HASH, hash.parse().expect("a hash is plain text"));
    let request = m.http.get(url).headers(headers).timeout(auth::RPC_TIMEOUT);
    request.send().await.is_ok_and(|resp| has_no_route(&resp))
}

/// Handlers always explain themselves in JSON.
fn has_no_route(resp: &reqwest::Response) -> bool {
    let kind = resp.headers().get(header::CONTENT_TYPE);
    let is_json = kind.is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    resp.status() == StatusCode::NOT_FOUND && !is_json
}

fn offline() -> anyhow::Error {
    error(ERR_MACHINE_OFFLINE, "owner unavailable")
}

fn too_old() -> anyhow::Error {
    error(
        ERR_PEER_TOO_OLD,
        "Axon on the machine with this file is too old for this",
    )
}

fn uncertain() -> anyhow::Error {
    error(
        ERR_WRITE_UNCERTAIN,
        "the connection broke, and the file may have been written",
    )
}
