//! Owner-local SiliGo interaction. All handler reads are revalidated at
//! mutation time; claims are durable before the first physical write.
mod answers;
mod models;
mod queue;

use crate::{Mesh, compat::encode_keys, rest::error};
use anyhow::{Result, ensure};
use axon_dispatch::{SessionRecord, SessionService};
use axon_mux::Mux;
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::*,
    v2::{GateObservation, GateState},
};
use axon_providers::AgentProvider;
use http::Method;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::sleep;

pub(crate) use answers::extract_approval_popup;
pub(crate) use queue::{checked_paste, deliver};

fn provider(m: &Mesh, r: &SessionRecord) -> Result<Arc<dyn AgentProvider>> {
    m.providers
        .registry
        .get(r.session.provider)
        .ok_or_else(|| error(ERR_PROVIDER_ERROR, "unknown provider"))
}

fn current(m: &Mesh, r: &SessionRecord) -> Result<SessionRecord> {
    SessionService::new(m.store.clone())
        .get(&r.session.id)?
        .filter(|s| {
            s.active
                && s.instance_id == r.instance_id
                && s.run_id == r.run_id
                && s.session.provider == r.session.provider
        })
        .ok_or_else(|| error(ERR_CONFLICT, "session run changed"))
}

async fn gate(m: &Mesh, r: &SessionRecord) -> Result<GateObservation> {
    let gate = m
        .gate_settled(&r.pane_key.parse()?, &r.instance_id.parse()?)
        .await;
    if m.observer.is_none()
        && !gate
            .run_id
            .as_deref()
            .is_some_and(|id| id.ends_with(&format!(":{}", r.run_id)))
    {
        return Err(error(ERR_CONFLICT, "unverified foreground agent"));
    }
    Ok(gate)
}

pub(crate) async fn input(
    m: &Mesh,
    key: &PaneKey,
    instance: &InstanceId,
    bytes: &[u8],
) -> Result<()> {
    m.mux
        .write_control_input(key.pane_id(), instance, bytes)
        .await
        .map_err(|_| error(ERR_PROVIDER_ERROR, "terminal input failed"))
}

async fn keys(m: &Mesh, r: &SessionRecord, bytes: &[u8]) -> Result<()> {
    if gate(m, r).await?.state == GateState::Unknown {
        return Err(error(ERR_CONFLICT, "unverified agent"));
    }
    input(m, &r.pane_key.parse()?, &r.instance_id.parse()?, bytes).await
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Request {
    text: String,
    #[serde(alias = "deliveryMode")]
    delivery: String,
    origin: String,
    queue_item_id: String,
    keys: Vec<String>,
}

pub(crate) async fn handle(
    m: &Mesh,
    record: SessionRecord,
    action: &str,
    qid: Option<String>,
    method: Method,
    body: Value,
) -> Result<Value> {
    match action {
        "prompt" => {
            let req: Request = serde_json::from_value(body)?;
            deliver(m, record, req.text, req.delivery, req.origin, vec![]).await
        }
        "send-now" => queue::send_now(m, record, serde_json::from_value(body)?).await,
        "queue" => queue::control(m, record, qid, method, body).await,
        "approve" => answers::approve(m, record, body).await,
        "answer" => answers::answer(m, record, body).await,
        "models" | "model" => models::models(m, record, (action == "model").then_some(body)).await,
        "commands" => models::commands(m, record).await,
        "keys" => {
            let req: Request = serde_json::from_value(body)?;
            let shortcuts = provider(m, &record)?.shortcuts();
            let names = req
                .keys
                .into_iter()
                .flat_map(|name| {
                    shortcuts
                        .iter()
                        .find(|s| {
                            s.label == name
                                || s.id == name
                                || s.aliases.iter().any(|a| a.eq_ignore_ascii_case(&name))
                        })
                        .map(|s| s.tmux_keys.clone())
                        .unwrap_or_else(|| vec![name])
                })
                .collect::<Vec<_>>();
            let bytes = encode_keys(&names, &req.text)?;
            ensure!(!bytes.is_empty(), "keys or text required");
            keys(m, &record, &bytes).await?;
            Ok(json!({"ok":true}))
        }
        _ => Err(error(ERR_BAD_REQUEST, "unknown session action")),
    }
}
