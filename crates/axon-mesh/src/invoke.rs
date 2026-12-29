//! Passes the call of an agent to an adapter, here or on another node, and
//! brings the answer back. Axon does not look into it and keeps none of it: a
//! log line has the action, the caller, the time and the error code.
//!
//! A call is never sent twice, as nobody knows what the first one did. If its
//! outcome is lost, the caller is told so (`unknown`). Whoever stops waiting
//! drops the request, which cancels it on every node on the way.
use std::time::{Duration, Instant};

use anyhow::Result;
use axon_proto::{
    address::{validate_id, validate_node_name},
    topology::AgentProvider,
    v2::{
        Invoke, InvokeCaller, InvokeError, InvokeOutcome, InvokeRequest, MAX_INVOKE_TIMEOUT_MS,
        MIN_INVOKE_TIMEOUT_MS,
    },
};
use axum::{Extension, Json, extract::State};
use http::StatusCode;
use uuid::Uuid;

use crate::{
    Api, Mesh,
    auth::{PeerHttpError, Sender},
    headless::{Caller, PeerRefusal, explain_peer},
};

/// A call is small. Only answers have pictures.
pub(crate) const MAX_REQUEST: usize = 1024 * 1024;

/// What goes to another node also has an ID and the caller, so whatever one node
/// takes from its agents fits.
pub(crate) const MAX_PEER_REQUEST: usize = MAX_REQUEST + 4096;

/// How much longer this node waits than the one with the adapter, whose answer
/// says more.
const MARGIN: Duration = Duration::from_secs(10);

const MAX_NAME: usize = 80;

pub(crate) fn error(code: &str, message: impl Into<String>) -> InvokeError {
    InvokeError {
        code: code.into(),
        message: message.into(),
    }
}

pub(crate) fn refusal(status: StatusCode, text: impl Into<String>) -> anyhow::Error {
    PeerRefusal {
        status,
        text: text.into(),
    }
    .into()
}

/// From a process on this node.
pub(crate) async fn request(
    State(m): State<Mesh>,
    caller: Caller,
    Json(req): Json<InvokeRequest>,
) -> Api<InvokeOutcome> {
    check_timeout(req.timeout_ms)?;
    let caller = m.invoke_caller(caller).await?;
    let invoke = Invoke {
        id: Uuid::new_v4().to_string(),
        capability: req.capability,
        action: req.action,
        params: req.params,
        caller,
        timeout_ms: req.timeout_ms,
    };
    let outcome = match req.host {
        Some(host) if host != m.store.owner() => m.invoke_on(&host, &invoke).await?,
        _ => m.invoke_here(invoke).await,
    };
    Ok(Json(outcome))
}

/// From another node, for one of its own agents.
pub(crate) async fn receive(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(invoke): Json<Invoke>,
) -> Api<InvokeOutcome> {
    check_timeout(invoke.timeout_ms)?;
    let caller = &invoke.caller;
    if caller.node != node || caller.pane_key.node_id() != node {
        return Err(refusal(
            StatusCode::FORBIDDEN,
            "the caller is not on the node that sent this",
        )
        .into());
    }
    Ok(Json(m.invoke_here(invoke).await))
}

fn check_timeout(ms: u64) -> Result<()> {
    anyhow::ensure!(
        (MIN_INVOKE_TIMEOUT_MS..=MAX_INVOKE_TIMEOUT_MS).contains(&ms),
        "timeoutMs must be in {MIN_INVOKE_TIMEOUT_MS}..={MAX_INVOKE_TIMEOUT_MS}"
    );
    Ok(())
}

pub(crate) fn is_hidden(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{ad}' | '\u{61c}' | '\u{180e}' | '\u{200b}'..='\u{200f}'
            | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}'
            | '\u{fe00}'..='\u{fe0f}' | '\u{e0000}'..='\u{e0fff}')
}

/// The user reads the name where they allow the action. Nothing in it may
/// change how the rest looks.
pub(crate) fn plain_name(name: &str) -> String {
    name.chars()
        .filter(|&c| !is_hidden(c))
        .take(MAX_NAME)
        .collect()
}

/// Cancels the call unless it has ended, and writes the log line.
struct Call<'a> {
    mesh: &'a Mesh,
    id: String,
    action: String,
    caller: String,
    started: Instant,
    code: String,
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.mesh.adapters.lock().unwrap().cancel(&self.id);
        tracing::info!(
            action = self.action,
            caller = self.caller,
            ms = self.started.elapsed().as_millis() as u64,
            code = self.code,
            "adapter call"
        );
    }
}

impl Mesh {
    /// The pane that the process runs in. Everything else is refused: the user
    /// must be able to tell who asks.
    async fn invoke_caller(&self, caller: Caller) -> Result<InvokeCaller> {
        let pane = match caller.and_then(|Extension(info)| info.0.pid) {
            Some(pid) => self.caller_pane(pid).await?,
            None => None,
        };
        let Some(pane) = pane else {
            return Err(refusal(
                StatusCode::FORBIDDEN,
                "only a process in an Axon pane can do this, and this one is in none",
            ));
        };
        let view = self.local_topology().await?;
        let row = view.panes.iter().find(|p| p.key == pane.pane_key);
        let name = row.map_or("", |p| match p.display_name.as_str() {
            "" => &p.window_name,
            name => name,
        });
        Ok(InvokeCaller {
            node: self.store.owner().into(),
            name: plain_name(name),
            provider: row.map_or(AgentProvider::Shell, |p| p.provider),
            pane_key: pane.pane_key,
        })
    }

    async fn invoke_here(&self, mut invoke: Invoke) -> InvokeOutcome {
        invoke.caller.name = plain_name(&invoke.caller.name);
        let limit = Duration::from_millis(invoke.timeout_ms);
        // Dropped after `answer`, and also if the caller stops waiting.
        let mut call = Call {
            mesh: self,
            id: String::new(),
            action: invoke.action.clone(),
            caller: invoke.caller.pane_key.to_string(),
            started: Instant::now(),
            code: "cancelled".into(),
        };
        let sent = self.adapters.lock().unwrap().call(&invoke);
        let outcome = match sent {
            Err(error) => InvokeOutcome::Error(error),
            Ok(answer) => {
                call.id = invoke.id;
                let mut stop = self.stop.clone();
                let unknown = |text: String| InvokeOutcome::Error(error("unknown", text));
                tokio::select! {
                    biased;
                    answer = answer => answer.unwrap_or_else(|_| {
                        unknown("the connection to the app was lost during the action".into())
                    }),
                    _ = tokio::time::sleep(limit) => unknown(format!(
                        "no answer within {} s, so the action was cancelled", limit.as_secs()
                    )),
                    _ = stop.wait_for(|stop| *stop) => {
                        unknown("the Axon daemon stopped during the action".into())
                    }
                }
            }
        };
        call.code = match &outcome {
            InvokeOutcome::Value(_) => "ok".into(),
            // The app may have put anything there.
            InvokeOutcome::Error(e) if validate_id(&e.code).is_ok() => e.code.clone(),
            InvokeOutcome::Error(_) => "other".into(),
        };
        outcome
    }

    async fn invoke_on(&self, host: &str, invoke: &Invoke) -> Result<InvokeOutcome> {
        validate_node_name(host)?;
        if !self.peers.contains_key(host) {
            return Err(refusal(
                StatusCode::NOT_FOUND,
                format!("no host {host}, see `axon peers`"),
            ));
        }
        let unavailable = |text: String| Ok(InvokeOutcome::Error(error("unavailable", text)));
        let name = host.to_owned();
        let is_offline = self
            .db(move |m| Ok(m.store.peers()?.iter().any(|p| p.id == name && !p.online)))
            .await?;
        if is_offline {
            return unavailable(format!("{host} is offline"));
        }
        let limit = Duration::from_millis(invoke.timeout_ms) + MARGIN;
        let mut stop = self.stop.clone();
        // A POST, which this client never repeats once any of it was sent.
        let failed = tokio::select! {
            sent = self.post_with_timeout(host, "/peer/v1/invoke", invoke, limit) => match sent {
                Ok(outcome) => return Ok(outcome),
                Err(failed) => failed,
            },
            _ = stop.wait_for(|stop| *stop) => anyhow::anyhow!("stopped"),
        };
        if let Some(http) = failed.downcast_ref::<PeerHttpError>() {
            if http.status == StatusCode::NOT_FOUND {
                return unavailable(format!("the Axon on {host} is too old for this"));
            }
            if http.status.is_client_error() {
                return Err(explain_peer(host, "adapter calls", failed));
            }
        } else if failed
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_connect)
        {
            return unavailable(format!("cannot connect to {host}"));
        }
        Ok(InvokeOutcome::Error(error(
            "unknown",
            format!("the connection to {host} was lost during the action"),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_cannot_change_the_text_around_it() {
        assert_eq!(plain_name("修 bug\n\u{202e}x\u{1b}[1m"), "修 bugx[1m");
        assert_eq!(plain_name(&"长".repeat(200)).chars().count(), MAX_NAME);
    }

    #[test]
    fn the_largest_request_fits_into_a_message_to_a_peer() {
        // The CLI writes every field, and these are the shortest names.
        let text = |n| {
            format!(
                r#"{{"capability":"d","action":"a","params":{{"s":"{}"}}}}"#,
                "x".repeat(n)
            )
        };
        let text = text(MAX_REQUEST - text(0).len());
        assert_eq!(text.len(), MAX_REQUEST);
        let request: InvokeRequest = serde_json::from_str(&text).unwrap();
        let node = "n".repeat(24);
        let pane = "p".repeat(axon_proto::address::MAX_ID_LEN);
        let invoke = Invoke {
            id: Uuid::new_v4().to_string(),
            capability: request.capability,
            action: request.action,
            params: request.params,
            caller: InvokeCaller {
                pane_key: format!("{node}:{pane}").parse().unwrap(),
                node,
                name: plain_name(&"\u{10ffff}".repeat(200)),
                provider: AgentProvider::OpenCode,
            },
            timeout_ms: MAX_INVOKE_TIMEOUT_MS,
        };
        let sent = serde_json::to_vec(&invoke).unwrap().len();
        assert!(sent > MAX_REQUEST && sent <= MAX_PEER_REQUEST, "{sent}");
    }
}
