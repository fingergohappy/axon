//! Owner-local Nekox interaction. All handler reads are revalidated at
//! mutation time; claims are durable before the first physical write.
mod answers;
mod models;
mod queue;

use crate::{
    Mesh,
    compat::{encode_keys, encode_shortcut_keys},
    rest::error,
    workers::gate::Sender,
};
use anyhow::{Result, ensure};
use axon_dispatch::{SessionRecord, SessionService, sleep::SleepState};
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
pub(crate) use queue::{Message, checked_paste, deliver, earlier_result};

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

/// The same conversation, whose agent may have been woken since the request came in.
async fn since(m: &Mesh, r: &SessionRecord) -> Result<SessionRecord> {
    let r = r.clone();
    m.db(move |m| {
        SessionService::new(m.store.clone())
            .get(&r.session.id)?
            .filter(|now| now.active && now.run_id == r.run_id)
            .ok_or_else(|| error(ERR_CONFLICT, "session run changed"))
    })
    .await
}

/// The session after a message was written or put back. The agent may have begun
/// another conversation since, and `/exit` may have ended it: that does not undo
/// what was `written`.
fn settled_session(m: &Mesh, r: &SessionRecord, written: bool) -> Result<SessionRecord> {
    SessionService::new(m.store.clone())
        .get(&r.session.id)?
        .filter(|s| {
            let same = s.instance_id == r.instance_id && !r.is_replaced_by(&s.process);
            written || s.active && same
        })
        .ok_or_else(|| error(ERR_CONFLICT, "the agent has ended"))
}

async fn gate(m: &Mesh, r: &SessionRecord) -> Result<GateObservation> {
    gate_for(m, r, Sender::User).await
}

/// For a message that shall not wait for anything but a menu.
async fn gate_now(m: &Mesh, r: &SessionRecord) -> Result<GateObservation> {
    gate_for(m, r, Sender::UserNow).await
}

async fn gate_for(m: &Mesh, r: &SessionRecord, sender: Sender) -> Result<GateObservation> {
    let gate = m
        .gate_settled(&r.pane_key.parse()?, &r.instance_id.parse()?, sender)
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
    let keys = m.keys(instance);
    m.mux
        .write_control_input(key.pane_id(), instance, bytes)
        .await
        .map_err(|_| error(ERR_PROVIDER_ERROR, "terminal input failed"))?;
    keys.written();
    Ok(())
}

async fn keys(m: &Mesh, r: &SessionRecord, bytes: &[u8]) -> Result<()> {
    if m.keys_wake(&r.pane_key.parse()?, bytes).await? {
        return Ok(());
    }
    let r = &since(m, r).await?;
    let (_hand, state) = m.hand(&r.instance_id.parse()?).await?;
    let key = r.pane_key.parse()?;
    // Before anybody looks where they go.
    let under_way = match state {
        None => None,
        Some(SleepState::Waking) => {
            let under_way = m.keys(&r.instance_id.parse()?);
            // It may have begun to write what was held since the first look.
            if m.keys_wake(&key, bytes).await? {
                under_way.written();
                return Ok(());
            }
            Some(under_way)
        }
        Some(_) => return Err(error(ERR_CONFLICT, "the agent falls asleep")),
    };
    // Keys are for the user to judge: the agent need not have reported a state.
    gate(m, r).await?;
    let instance = r.instance_id.parse()?;
    if bytes == b"\x1b" {
        let esc = m.esc_key(&r.pane_key.parse()?, &instance).await;
        if m.refuse_request(&esc).await? {
            return Ok(());
        }
    }
    let write = input(m, &key, &instance, bytes);
    m.write_keys(&instance, bytes, write).await?;
    if let Some(under_way) = under_way {
        under_way.written();
    }
    Ok(())
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Request {
    text: String,
    #[serde(alias = "deliveryMode")]
    delivery: String,
    origin: String,
    message_id: String,
    queue_item_id: String,
    keys: Vec<String>,
    takes_draft: Option<bool>,
}

pub(crate) use answers::{NobodyWaits, answer_for_lead, refuse_for_lead};

/// The session in a response takes the place of the one that a client has, so it has to say what the
/// events say. See `SessionService::as_told`.
pub(crate) async fn as_told(m: &Mesh, mut response: Value) -> Value {
    if let Ok(session) = serde_json::from_value(response["session"].clone())
        && let Ok(told) = m
            .db(move |m| Ok(SessionService::new(m.store.clone()).as_told(session)?))
            .await
    {
        // Whatever goes wrong here, what was asked for is done.
        response["session"] = json!(told);
    }
    response
}

pub(crate) async fn handle(
    m: &Mesh,
    record: SessionRecord,
    action: &str,
    qid: Option<String>,
    method: Method,
    body: Value,
) -> Result<Value> {
    let response = act(m, record, action, qid, method, body).await?;
    Ok(as_told(m, response).await)
}

async fn act(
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
            let message = Message {
                id: req.message_id,
                text: req.text,
                origin: req.origin,
                attachments: vec![],
                takes_draft: req.takes_draft,
            };
            deliver(m, record, message, req.delivery).await
        }
        "send-now" => queue::send_now(m, record, serde_json::from_value(body)?).await,
        "queue" => queue::control(m, record, qid, method, body).await,
        "approve" => answers::approve(m, record, body, None).await,
        "answer" => answers::answer(m, record, body, None).await,
        "models" | "model" => models::models(m, record, (action == "model").then_some(body)).await,
        "commands" => models::commands(m, record).await,
        "keys" => {
            let req: Request = serde_json::from_value(body)?;
            let shortcuts = provider(m, &record)?.shortcuts();
            let bytes = encode_shortcut_keys(&req.keys, &req.text, &shortcuts)?;
            ensure!(!bytes.is_empty(), "keys or text required");
            keys(m, &record, &bytes).await?;
            Ok(json!({"ok":true}))
        }
        _ => Err(error(ERR_BAD_REQUEST, "unknown session action")),
    }
}
