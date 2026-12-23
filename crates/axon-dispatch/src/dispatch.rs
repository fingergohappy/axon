//! The caller registers local paths with ChannelService before submitting a
//! channel-only request. A successful submit is durable, not proof of a PTY
//! write. Claim a queued item, perform M2 I/O, then finish the exact claim.
//! M2 must still check the instance and gate at both physical write barriers.
use axon_proto::{
    address::{InstanceId, PaneKey, validate_id},
    auth::sha256_hex,
    v1::PromptDeliveryMode,
    v2::{
        DispatchDeliveryMode, DispatchReceipt, DispatchRequest, DispatchStatus as Status,
        GateObservation, GateState,
    },
};
use chrono::Utc;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Error, Result, Store, emit};

mod queue;
pub use queue::{Claim, Delivery, PromptContext, QueueItem, WriteOutcome};
pub(crate) use queue::{recover_applying, retire_prompts, write_blocked};
#[cfg(test)]
mod tests;

pub(crate) const SCHEMA: &str = "
CREATE TABLE dispatches (
    dispatch_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL, request_json TEXT NOT NULL,
    target_pane_key TEXT NOT NULL, target_instance_id TEXT, sender_node_id TEXT NOT NULL,
    sender_pane_key TEXT, channel_id TEXT NOT NULL, round INTEGER, delivery_mode TEXT NOT NULL,
    status TEXT NOT NULL, receipt_json TEXT NOT NULL, stall_timeout_sec INTEGER NOT NULL,
    max_timeout_sec INTEGER, idle_grace_sec INTEGER NOT NULL, created_at INTEGER NOT NULL,
    delivered_at INTEGER, last_activity_at INTEGER, updated_at INTEGER NOT NULL
) STRICT;
CREATE INDEX dispatch_status ON dispatches(status,target_pane_key);
CREATE TABLE paused_queues (pane_key TEXT PRIMARY KEY) STRICT;
CREATE TABLE delivery_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT, pane_key TEXT NOT NULL, instance_id TEXT NOT NULL,
    dispatch_id TEXT UNIQUE REFERENCES dispatches(dispatch_id), prompt_json TEXT,
    position INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'queued',
    claim_token TEXT UNIQUE, created_at INTEGER NOT NULL,
    CHECK ((dispatch_id IS NULL) <> (prompt_json IS NULL)),
    CHECK (status IN ('queued','applying','unknown')),
    CHECK ((status='queued') = (claim_token IS NULL))
) STRICT;
CREATE INDEX queue_order ON delivery_queue(pane_key,status,position,id);
CREATE UNIQUE INDEX one_writer ON delivery_queue(pane_key) WHERE status='applying';
";

#[derive(Clone)]
pub struct DispatchService(Store);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Deliver,
    Queue,
    BlockedWaiting,
}

/// Stale, future and shell-only observations are never evidence of a safe prompt.
pub fn effective_gate(gate: &GateObservation, now: i64) -> GateState {
    let source = gate.source.trim();
    if source.is_empty()
        || source.eq_ignore_ascii_case("shell")
        || !(0..=5).contains(&now.saturating_sub(gate.observed_at.timestamp()))
    {
        GateState::Unknown
    } else {
        gate.state
    }
}

pub fn prompt_decision(mode: PromptDeliveryMode, state: GateState) -> Decision {
    use PromptDeliveryMode::*;
    match (mode, state) {
        (Queue, _) => Decision::Queue,
        (_, GateState::Waiting | GateState::Unknown) => Decision::BlockedWaiting,
        (Auto, GateState::Running) => Decision::Queue,
        _ => Decision::Deliver,
    }
}

pub fn dispatch_decision(mode: DispatchDeliveryMode, state: GateState) -> Decision {
    use DispatchDeliveryMode::*;
    let prompt = match mode {
        Safe | Auto => PromptDeliveryMode::Auto,
        Queue => PromptDeliveryMode::Queue,
        CutIn => PromptDeliveryMode::CutIn,
        Interrupt => PromptDeliveryMode::Interrupt,
    };
    prompt_decision(prompt, state)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Prompt {
    pub text: String,
    #[serde(default)]
    pub delivery_mode: PromptDeliveryMode,
}

impl DispatchService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    pub fn receipt(&self, id: &str) -> Result<DispatchReceipt> {
        validate_id(id)?;
        self.0
            .read(|tx| cached(tx, id, None)?.ok_or(Error::NotFound))
    }

    /// None means the target pane was not found. Missing gate evidence for
    /// an existing pane must be represented by an Unknown observation.
    pub fn submit(
        &self,
        req: &DispatchRequest,
        gate: Option<&GateObservation>,
    ) -> Result<DispatchReceipt> {
        req.validate_for_peer()?;
        if req.target.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        let raw = serde_json::to_string(req)?;
        let fingerprint = sha256_hex(&raw);
        self.0.write(|tx| {
            if let Some(receipt) = cached(tx, &req.dispatch_id, Some(&fingerprint))? {
                return Ok(receipt);
            }
            let now = Utc::now().timestamp();
            let state = gate.map(|g| effective_gate(g, now));
            let status = if req.sender_pane_key.as_ref() == Some(&req.target) {
                Status::RejectedSelf
            } else if let Some(state) = state {
                match dispatch_decision(req.delivery_mode, state) {
                    Decision::BlockedWaiting => Status::BlockedWaiting,
                    _ => Status::Queued,
                }
            } else {
                Status::PaneNotFound
            };
            let receipt = DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                status,
                target_gate: state,
                target_instance_id: gate.map(|g| g.instance_id.clone()),
            };
            insert(tx, req, &raw, &fingerprint, &receipt, now)?;
            if let (Status::Queued, Some(g)) = (status, gate) {
                enqueue(
                    tx,
                    &req.target,
                    &g.instance_id,
                    Some(&req.dispatch_id),
                    None,
                    matches!(
                        req.delivery_mode,
                        DispatchDeliveryMode::CutIn | DispatchDeliveryMode::Interrupt
                    ),
                )?;
            }
            Ok(receipt)
        })
    }

    /// Persist the sender's copy for watchdog RPCs. A remote queued receipt
    /// is never actionable on this node. An eventual delivery may advance it.
    pub fn record_remote(
        &self,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        now: i64,
    ) -> Result<DispatchReceipt> {
        req.validate_for_peer()?;
        if req.sender_node_id != self.0.owner() || req.target.node_id() == self.0.owner() {
            return Err(Error::Forbidden);
        }
        if receipt.dispatch_id != req.dispatch_id
            || (matches!(receipt.status, Status::Queued | Status::Delivered)
                && receipt.target_instance_id.is_none())
        {
            return Err(Error::Invalid("remote receipt"));
        }
        let raw = serde_json::to_string(req)?;
        let fingerprint = sha256_hex(&raw);
        self.0.write(|tx| {
            if let Some(old) = cached(tx, &req.dispatch_id, Some(&fingerprint))? {
                if let (Some(before), Some(after)) =
                    (&old.target_instance_id, &receipt.target_instance_id)
                    && before != after
                {
                    return Err(Error::Conflict("remote instance changed"));
                }
                // A transport failure cannot erase an already pinned launch.
                let advance = match old.status {
                    Status::PeerOffline | Status::Unknown => {
                        matches!(receipt.status, Status::Queued | Status::Delivered)
                    }
                    Status::Queued => {
                        receipt.status != Status::Queued && receipt.target_instance_id.is_some()
                    }
                    _ => false,
                };
                if !advance {
                    return Ok(old);
                }
                save_receipt(tx, receipt, now)?;
            } else {
                insert(tx, req, &raw, &fingerprint, receipt, now)?;
            }
            Ok(receipt.clone())
        })
    }

    /// For non-dispatch v1 input. On Deliver, immediately try to claim the
    /// head. Queue mode waits for normal idle draining. Both respect pause.
    pub fn submit_prompt(
        &self,
        target: &PaneKey,
        prompt: &Prompt,
        gate: &GateObservation,
    ) -> Result<(Decision, Option<i64>)> {
        self.submit_session_prompt(target, prompt, gate, None)
    }

    /// Keep the display text and attachment metadata separate from the
    /// actual PTY paste, including across restarts and delayed delivery.
    pub fn submit_session_prompt(
        &self,
        target: &PaneKey,
        prompt: &Prompt,
        gate: &GateObservation,
        context: Option<&PromptContext>,
    ) -> Result<(Decision, Option<i64>)> {
        if target.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        if prompt.text.trim().is_empty() {
            return Err(Error::Invalid("empty prompt"));
        }
        self.0.write(|tx| {
            let decision = prompt_decision(
                prompt.delivery_mode,
                effective_gate(gate, Utc::now().timestamp()),
            );
            if decision == Decision::BlockedWaiting {
                return Ok((decision, None));
            }
            let mut payload = serde_json::to_value(prompt)?;
            if let Some(context) = context {
                if !context.active(tx, target, &gate.instance_id)? {
                    return Err(Error::Conflict("stale prompt run"));
                }
                payload["context"] = serde_json::to_value(context)?;
            }
            let id = enqueue(
                tx,
                target,
                &gate.instance_id,
                None,
                Some(payload.to_string()),
                matches!(
                    prompt.delivery_mode,
                    PromptDeliveryMode::CutIn | PromptDeliveryMode::Interrupt
                ),
            )?;
            queue::sync_prompts(tx, target, None)?;
            Ok((decision, Some(id)))
        })
    }

    /// Delivery history, including closed tasks. Use WatchdogService::active_dispatches for polling.
    pub fn delivered(&self) -> Result<Vec<(DispatchRequest, InstanceId)>> {
        self.0.read(|tx| list_delivered(tx, false))
    }
}

pub(crate) fn list_delivered(
    tx: &Transaction<'_>,
    active_only: bool,
) -> Result<Vec<(DispatchRequest, InstanceId)>> {
    let sql = if active_only {
        "SELECT request_json,target_instance_id FROM dispatches INDEXED BY active_dispatches
         WHERE status='delivered' AND watch_closed=0 ORDER BY delivered_at,dispatch_id"
    } else {
        "SELECT request_json,target_instance_id FROM dispatches
         WHERE status='delivered' ORDER BY delivered_at,dispatch_id"
    };
    let mut stmt = tx.prepare(sql)?;
    stmt.query([])?
        .and_then(|r| -> Result<_> {
            Ok((
                serde_json::from_str(&r.get::<_, String>(0)?)?,
                InstanceId::new(r.get::<_, String>(1)?)?,
            ))
        })
        .collect()
}

pub(crate) fn cached(
    tx: &Transaction<'_>,
    id: &str,
    fingerprint: Option<&str>,
) -> Result<Option<DispatchReceipt>> {
    let entry: Option<(String, String)> = tx
        .query_row(
            "SELECT request_hash,receipt_json FROM dispatches WHERE dispatch_id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((stored, raw)) = entry else {
        return Ok(None);
    };
    if fingerprint.is_some_and(|value| value != stored) {
        return Err(Error::Conflict("dispatch ID reused with different request"));
    }
    Ok(Some(serde_json::from_str(&raw)?))
}

fn literal(value: impl Serialize) -> Result<String> {
    serde_json::to_value(value)?
        .as_str()
        .map(str::to_string)
        .ok_or(Error::Invalid("enum literal"))
}

fn insert(
    tx: &Transaction<'_>,
    req: &DispatchRequest,
    raw: &str,
    fingerprint: &str,
    receipt: &DispatchReceipt,
    now: i64,
) -> Result<()> {
    let delivered = (receipt.status == Status::Delivered).then_some(now);
    tx.execute(
        "INSERT INTO dispatches(dispatch_id,request_hash,request_json,target_pane_key,target_instance_id,
        sender_node_id,sender_pane_key,channel_id,round,delivery_mode,status,receipt_json,stall_timeout_sec,max_timeout_sec,
        idle_grace_sec,created_at,delivered_at,last_activity_at,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        params![
            req.dispatch_id,
            fingerprint,
            raw,
            req.target.to_string(),
            receipt.target_instance_id.as_ref().map(InstanceId::as_str),
            req.sender_node_id,
            req.sender_pane_key.as_ref().map(ToString::to_string),
            req.channel_id.as_ref().ok_or(Error::Invalid("channel"))?.to_string(),
            req.round,
            literal(req.delivery_mode)?,
            literal(receipt.status)?,
            serde_json::to_string(receipt)?,
            req.stall_timeout_sec,
            req.max_timeout_sec,
            req.idle_grace_sec,
            now,
            delivered,
            delivered,
            now
        ],
    )?;
    emit(tx, "dispatch.status", json!(receipt))
}

pub(crate) fn save_receipt(
    tx: &Transaction<'_>,
    receipt: &DispatchReceipt,
    now: i64,
) -> Result<()> {
    let delivered = (receipt.status == Status::Delivered).then_some(now);
    tx.execute(
        "UPDATE dispatches SET status=?,receipt_json=?,target_instance_id=?,delivered_at=?,last_activity_at=?,updated_at=?
         WHERE dispatch_id=?",
        params![literal(receipt.status)?, serde_json::to_string(receipt)?,
            receipt.target_instance_id.as_ref().map(InstanceId::as_str),
            delivered, delivered, now, receipt.dispatch_id],
    )?;
    emit(tx, "dispatch.status", json!(receipt))
}

fn enqueue(
    tx: &Transaction<'_>,
    key: &PaneKey,
    instance: &InstanceId,
    id: Option<&str>,
    prompt: Option<String>,
    urgent: bool,
) -> Result<i64> {
    tx.execute(
        "INSERT INTO delivery_queue(pane_key,instance_id,dispatch_id,prompt_json,created_at,position)
         VALUES(?1,?2,?3,?4,unixepoch(),CASE WHEN ?5 THEN
            coalesce((SELECT min(position)-1 FROM delivery_queue WHERE pane_key=?1 AND status='queued'),-1)
            ELSE 0 END)",
        params![key.to_string(), instance.as_str(), id, prompt, urgent],
    )?;
    let item = tx.last_insert_rowid();
    emit(
        tx,
        "queue.added",
        json!({"paneKey":key,"itemId":item,"dispatchId":id}),
    )?;
    Ok(item)
}
