//! The caller registers local paths with ChannelService before submitting a
//! channel-only request. A successful submit is durable, not proof of a PTY
//! write. Claim a queued item, perform M2 I/O, then finish the exact claim.
//! M2 must still check the instance and gate at both physical write barriers.
use axon_proto::{
    address::{InstanceId, PaneKey, validate_id},
    auth::sha256_hex,
    topology::DispatchEdge,
    v1::PromptDeliveryMode,
    v2::{
        DispatchDeliveryMode, DispatchReceipt, DispatchRequest, DispatchStatus as Status,
        GateObservation, GateState,
    },
};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use std::collections::{HashMap, HashSet};

use crate::{Error, Result, Store, emit};

/// Fallback retention for dispatches whose remote target stays unreachable.
pub const DISPATCH_FALLBACK_RETENTION_SECS: i64 = 7 * 24 * 60 * 60;

/// Returns true for system-generated notification dispatches (`reply-`, `chconf-`,
/// `notice-`) that must be delivered verbatim without wrapping as a new task or
/// starting watchdog supervision.
pub fn is_notice_dispatch_id(id: &str) -> bool {
    id.starts_with("reply-") || id.starts_with("chconf-") || id.starts_with("notice-")
}

mod queue;
pub(crate) mod waits;
pub use queue::{
    Accepted, Claim, Delivery, Direct, PromptContext, QueueItem, WriteOutcome, is_command,
};
pub(crate) use queue::{
    adopt_prompts, direct_blocked, hold_prompts, move_prompts, not_delivered, recover_applying,
    retire_exited_instance, retire_exited_instances, retire_prompts, write_blocked,
};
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

fn like_node_prefix(node: &str) -> String {
    format!(
        "{}:%",
        node.replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_")
    )
}

#[derive(Clone)]
pub struct DispatchService(Store);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// This very message is here already.
    Known,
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

/// Reports and notices are news for an agent that waits for them, whatever mode
/// they were sent with. They are held back only as long as a new task would be.
pub fn delivery_mode(request: &DispatchRequest) -> DispatchDeliveryMode {
    if is_notice_dispatch_id(&request.dispatch_id) {
        DispatchDeliveryMode::Safe
    } else {
        request.delivery_mode
    }
}

/// `takes_input`: the agent keeps a message that arrives during a turn.
pub fn dispatch_decision(
    mode: DispatchDeliveryMode,
    state: GateState,
    takes_input: bool,
) -> Decision {
    use DispatchDeliveryMode::*;
    let prompt = match mode {
        Safe | Auto if takes_input => PromptDeliveryMode::CutIn,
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

    pub fn lookup(&self, id: &str) -> Result<(DispatchRequest, DispatchReceipt)> {
        validate_id(id)?;
        self.0.read(|tx| {
            let pair: Option<(String, String)> = tx
                .query_row(
                    "SELECT request_json, receipt_json FROM dispatches WHERE dispatch_id=?1",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((req_raw, rec_raw)) = pair else {
                return Err(Error::NotFound);
            };
            Ok((
                serde_json::from_str(&req_raw)?,
                serde_json::from_str(&rec_raw)?,
            ))
        })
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
            let gate = gate
                .map(|g| {
                    // Whoever delivers it looks at the agent again.
                    let now = crate::sleep::seen_now(&self.0, tx, &req.target, g)?;
                    Ok::<_, Error>(now.unwrap_or_else(|| g.clone()))
                })
                .transpose()?;
            let gate = gate.as_ref();
            let state = gate.map(|g| effective_gate(g, now));
            let status = if req.sender_pane_key.as_ref() == Some(&req.target) {
                Status::RejectedSelf
            } else if let Some(state) = state {
                match dispatch_decision(req.delivery_mode, state, false) {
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
                moves: 0,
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
        self.keep_remote(req, receipt, now, false)
    }

    /// The same for what `node`, the machine of the target, says itself. The agent may
    /// have been put to sleep and woken while the dispatch was queued: then it is in
    /// another launch now.
    pub fn hear_remote(
        &self,
        node: &str,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        now: i64,
    ) -> Result<DispatchReceipt> {
        self.keep_remote(req, receipt, now, req.target.node_id() == node)
    }

    fn keep_remote(
        &self,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        now: i64,
        may_move: bool,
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
                // An answer from before the target was woken, that came late.
                if receipt.moves < old.moves {
                    return Ok(old);
                }
                let is_moved = matches!(
                    (&old.target_instance_id, &receipt.target_instance_id),
                    (Some(before), Some(after)) if before != after
                );
                let goes_on = receipt.moves > old.moves;
                if is_moved && !(may_move && goes_on && old.status == Status::Queued) {
                    return Err(Error::Conflict("remote instance changed"));
                }
                // A transport failure cannot erase an already pinned launch.
                let advance = match old.status {
                    Status::PeerOffline | Status::Unknown => matches!(
                        receipt.status,
                        Status::Queued
                            | Status::Delivered
                            | Status::PaneNotFound
                            | Status::BlockedWaiting
                            | Status::RejectedSelf
                    ),
                    Status::Queued => {
                        is_moved
                            || receipt.status != Status::Queued
                                && receipt.target_instance_id.is_some()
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

    /// Remove a pre-persisted `unknown` remote dispatch row when every RPC
    /// attempt failed before connecting (or peer returned a 4xx rejection
    /// without accepting). Never removes a row that already advanced or
    /// acquired a target instance ID.
    pub fn abort_unreached_remote(&self, id: &str) -> Result<bool> {
        validate_id(id)?;
        self.0.write(|tx| {
            let deleted = tx.execute(
                "DELETE FROM dispatches
                 WHERE dispatch_id=?1 AND status='unknown' AND target_instance_id IS NULL",
                [id],
            )?;
            if deleted > 0 {
                tx.execute("DELETE FROM watchdog_state WHERE dispatch_id=?1", [id])?;
                tx.execute("DELETE FROM watchdog_dedup WHERE dispatch_id=?1", [id])?;
            }
            Ok(deleted > 0)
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
            if let Some(context) = context
                && queue::accepted(tx, target, &context.session_id, &context.item.id)?.is_some()
            {
                return Ok((Decision::Known, None));
            }
            let Some(gate) = &crate::sleep::seen_now(&self.0, tx, target, gate)? else {
                // What is there now has to be looked at first.
                return Ok((Decision::BlockedWaiting, None));
            };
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

    /// Tasks whose fate is unknown, also those that were given up.
    pub fn uncertain(&self) -> Result<Vec<(DispatchRequest, InstanceId)>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT request_json,target_instance_id FROM dispatches
                 WHERE status='unknown' AND target_instance_id IS NOT NULL",
            )?;
            stmt.query([])?
                .and_then(|r| -> Result<_> {
                    Ok((
                        serde_json::from_str(&r.get::<_, String>(0)?)?,
                        InstanceId::new(r.get::<_, String>(1)?)?,
                    ))
                })
                .collect()
        })
    }

    /// The agent answers it, so it has arrived.
    pub fn confirm_answered(&self, id: &str, now: i64) -> Result<()> {
        self.0.write(|tx| {
            let mut receipt = cached(tx, id, None)?.ok_or(Error::NotFound)?;
            if receipt.status != Status::Unknown {
                return Ok(());
            }
            receipt.status = Status::Delivered;
            save_receipt(tx, &receipt, now)?;
            tx.execute(
                "DELETE FROM delivery_queue WHERE dispatch_id=? AND status='unknown'",
                [id],
            )?;
            Ok(())
        })
    }

    pub fn retire_exited_instances(&self, now: i64) -> Result<usize> {
        self.retire_exited_instances_for_boot("", now)
    }

    pub fn retire_exited_instances_for_boot(
        &self,
        current_boot_id: &str,
        now: i64,
    ) -> Result<usize> {
        self.0
            .write(|tx| queue::retire_exited_instances(tx, current_boot_id, now))
    }

    /// Mark a dispatch row's watchdog supervision as closed (used for
    /// system-generated notifications such as `chconf-` / `notice-`).
    pub fn close_watch(&self, id: &str) -> Result<()> {
        validate_id(id)?;
        self.0.write(|tx| {
            tx.execute(
                "UPDATE dispatches SET watch_closed=1 WHERE dispatch_id=?1",
                [id],
            )?;
            Ok(())
        })
    }

    /// Migrate a remote dispatch's recorded `target_instance_id` after the
    /// target peer authenticatedly restored a persisted pane onto a new
    /// instance at the same `pane_key`.
    pub fn migrate_remote_target_instance(
        &self,
        dispatch_id: &str,
        old_instance: &InstanceId,
        new_instance: &InstanceId,
        now: i64,
    ) -> Result<bool> {
        if old_instance == new_instance {
            return Ok(false);
        }
        self.0.write(|tx| {
            let raw: Option<String> = tx
                .query_row(
                    "SELECT receipt_json FROM dispatches
                     WHERE dispatch_id=?1 AND target_instance_id=?2
                       AND status IN ('queued','delivered') AND watch_closed=0",
                    params![dispatch_id, old_instance.as_str()],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else {
                return Ok(false);
            };
            let mut receipt: DispatchReceipt = serde_json::from_str(&raw)?;
            receipt.target_instance_id = Some(new_instance.clone());
            tx.execute(
                "UPDATE dispatches
                 SET target_instance_id=?2, receipt_json=?3, updated_at=?4
                 WHERE dispatch_id=?1 AND target_instance_id=?5",
                params![
                    dispatch_id,
                    new_instance.as_str(),
                    serde_json::to_string(&receipt)?,
                    now,
                    old_instance.as_str(),
                ],
            )?;
            Ok(true)
        })
    }
}

/// Authoritative target-side liveness and pending-reply state from a peer's
/// `/peer/v1/snapshot`. A peer is only eligible for remote dispatch pruning
/// once it explicitly supplies both live panes and pending reply/dispatch IDs.
#[derive(Debug, Default, Clone)]
pub struct RemotePeerState {
    pub live_panes: HashSet<String>,
    pub pending_dispatches: HashSet<String>,
    /// Local Unix timestamp recorded immediately BEFORE `/peer/v1/snapshot` was requested.
    /// Absence from `live_panes` only confirms closure for dispatches created strictly
    /// earlier (`snapshot_fetched_at > row.created_at`).
    pub snapshot_fetched_at: i64,
}

impl DispatchService {
    /// Returns true if any non-reply dispatch targeting `target_node` has
    /// `created_at >= since`, meaning a peer snapshot captured at `since` cannot
    /// yet satisfy `snapshot_fetched_at > created_at` for pruning.
    pub fn has_remote_dispatch_at_or_after(&self, target_node: &str, since: i64) -> Result<bool> {
        let prefix = format!("{target_node}:%");
        self.0.read(|tx| {
            Ok(tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM dispatches
                    WHERE dispatch_id NOT LIKE 'reply-%'
                      AND dispatch_id NOT LIKE 'chconf-%'
                      AND dispatch_id NOT LIKE 'notice-%'
                      AND target_pane_key LIKE ?1
                      AND created_at >= ?2
                )",
                params![prefix, since],
                |r| r.get::<_, bool>(0),
            )?)
        })
    }

    /// Delete dispatches whose target pane is closed (not live and not awaiting
    /// reboot restore), with no pending reply_outbox, no pending watchdog_dedup
    /// alerts, no delivery_queue reference, not currently in-flight, and (for
    /// remote targets) explicit confirmation from a post-creation peer snapshot
    /// that it has no pending reply or open target dispatch for that dispatch ID.
    /// Also cleans up associated watchdog_state, watchdog_dedup, finished
    /// reply_outbox, and reply-* rows. Dispatches whose target is not known-live
    /// and that have not updated for 7 days are pruned as a fallback (still
    /// respecting delivery_queue and in_flight).
    pub fn prune_closed(
        &self,
        remote_peers: &HashMap<String, RemotePeerState>,
        in_flight: &HashSet<String>,
        now: i64,
    ) -> Result<Vec<String>> {
        let owner = self.0.owner().to_owned();
        let fallback_cutoff = now.saturating_sub(DISPATCH_FALLBACK_RETENTION_SECS);
        self.0.write(|tx| {
            let local_live: HashSet<String> = {
                let mut stmt = tx.prepare(
                    "SELECT pane_key FROM pane_instances WHERE lifecycle_state <> 'exited'
                     UNION
                     SELECT pane_key FROM persisted_agents WHERE pending_restore = 1
                     UNION
                     SELECT pane_key FROM sleeping_agents
                     UNION
                     SELECT worker_key FROM headless_workers
                     WHERE state NOT IN ('stopped','promoted')
                     UNION
                     SELECT worker_key FROM headless_turns WHERE status<>'finished'",
                )?;
                stmt.query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<HashSet<_>>>()?
            };

            struct RowInfo {
                dispatch_id: String,
                status: String,
                target_pane_key: String,
                watch_closed: i64,
                created_at: i64,
                updated_at: i64,
            }
            let rows: Vec<RowInfo> = {
                let mut stmt = tx.prepare(
                    "SELECT dispatch_id, status, target_pane_key, watch_closed, created_at, updated_at
                     FROM dispatches
                     WHERE dispatch_id NOT LIKE 'reply-%'
                       AND dispatch_id NOT LIKE 'chconf-%'
                       AND dispatch_id NOT LIKE 'notice-%'",
                )?;
                stmt.query_map([], |r| {
                    Ok(RowInfo {
                        dispatch_id: r.get(0)?,
                        status: r.get(1)?,
                        target_pane_key: r.get(2)?,
                        watch_closed: r.get(3)?,
                        created_at: r.get(4)?,
                        updated_at: r.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };

            let mut deleted = Vec::new();
            let mut pruned_target_ids = Vec::new();
            for row in rows {
                if in_flight.contains(&row.dispatch_id) {
                    continue;
                }
                let queued_ref: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM delivery_queue WHERE dispatch_id=?1)",
                    [&row.dispatch_id],
                    |r| r.get(0),
                )?;
                if queued_ref {
                    continue;
                }
                let target_node = row
                    .target_pane_key
                    .split_once(':')
                    .map(|(n, _)| n)
                    .unwrap_or("");
                enum TargetState {
                    Live,
                    ConfirmedClosed,
                    UnknownRemote,
                }
                let target_state = if target_node == owner {
                    if local_live.contains(&row.target_pane_key) {
                        TargetState::Live
                    } else {
                        TargetState::ConfirmedClosed
                    }
                } else if let Some(peer) = remote_peers.get(target_node) {
                    if peer.live_panes.contains(&row.target_pane_key)
                        || peer.pending_dispatches.contains(&row.dispatch_id)
                    {
                        TargetState::Live
                    } else if peer.snapshot_fetched_at > row.created_at {
                        TargetState::ConfirmedClosed
                    } else {
                        TargetState::UnknownRemote
                    }
                } else {
                    TargetState::UnknownRemote
                };
                if matches!(target_state, TargetState::Live) {
                    continue;
                }
                let has_pending_reply: bool = tx.query_row(
                    "SELECT EXISTS(
                        SELECT 1 FROM reply_outbox
                        WHERE json_extract(report_json, '$.dispatchId')=?1
                          AND status='pending_owner'
                    )",
                    [&row.dispatch_id],
                    |r| r.get(0),
                )?;
                let has_pending_alert: bool = tx.query_row(
                    "SELECT EXISTS(
                        SELECT 1 FROM watchdog_dedup
                        WHERE dispatch_id=?1
                          AND delivery_status NOT IN ('acked','failed')
                    )",
                    [&row.dispatch_id],
                    |r| r.get(0),
                )?;
                let normal_ok = matches!(target_state, TargetState::ConfirmedClosed)
                    && !has_pending_reply
                    && !has_pending_alert
                    && match row.status.as_str() {
                        "delivered" => row.watch_closed != 0,
                        "queued" | "applying" => false,
                        _ => true,
                    };
                let fallback_ok = row.updated_at <= fallback_cutoff;
                if normal_ok || fallback_ok {
                    tx.execute(
                        "DELETE FROM watchdog_state WHERE dispatch_id=?1",
                        [&row.dispatch_id],
                    )?;
                    tx.execute(
                        "DELETE FROM watchdog_dedup WHERE dispatch_id=?1",
                        [&row.dispatch_id],
                    )?;
                    tx.execute(
                        "DELETE FROM reply_outbox
                         WHERE json_extract(report_json, '$.dispatchId')=?1
                           AND ((status='acked' OR (status='failed' AND coalesce(last_error,'') NOT LIKE '%unmatched%')) OR ?2)",
                        params![&row.dispatch_id, fallback_ok],
                    )?;
                    tx.execute(
                        "DELETE FROM dispatches WHERE dispatch_id=?1",
                        [&row.dispatch_id],
                    )?;
                    if target_node == owner {
                        pruned_target_ids.push(row.dispatch_id.clone());
                    }
                    deleted.push(row.dispatch_id);
                }
            }
            if !pruned_target_ids.is_empty() {
                self.0.record_pruned_targets(
                    &pruned_target_ids,
                    now,
                    DISPATCH_FALLBACK_RETENTION_SECS,
                );
            }

            // Clean up reply-* dispatches whose parent dispatch is no longer present.
            struct ReplyRow {
                dispatch_id: String,
                status: String,
                target_pane_key: String,
                sender_node_id: String,
                channel_id: String,
                round: Option<u32>,
                watch_closed: i64,
                updated_at: i64,
            }
            let replies: Vec<ReplyRow> = {
                let mut stmt = tx.prepare(
                    "SELECT dispatch_id, status, target_pane_key, sender_node_id,
                            channel_id, round, watch_closed, updated_at
                     FROM dispatches
                     WHERE dispatch_id LIKE 'reply-%'
                        OR dispatch_id LIKE 'chconf-%'
                        OR dispatch_id LIKE 'notice-%'",
                )?;
                stmt.query_map([], |r| {
                    Ok(ReplyRow {
                        dispatch_id: r.get(0)?,
                        status: r.get(1)?,
                        target_pane_key: r.get(2)?,
                        sender_node_id: r.get(3)?,
                        channel_id: r.get(4)?,
                        round: r.get(5)?,
                        watch_closed: r.get(6)?,
                        updated_at: r.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for r in replies {
                let queued_ref: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM delivery_queue WHERE dispatch_id=?1)",
                    [&r.dispatch_id],
                    |row| row.get(0),
                )?;
                if queued_ref {
                    continue;
                }
                let parent_prefix = like_node_prefix(&r.sender_node_id);
                let has_parent: bool = tx.query_row(
                    "SELECT EXISTS(
                        SELECT 1 FROM dispatches
                        WHERE dispatch_id NOT LIKE 'reply-%'
                          AND channel_id=?1
                          AND round IS ?2
                          AND target_pane_key LIKE ?3 ESCAPE '\\'
                          AND sender_pane_key IS ?4
                    )",
                    params![&r.channel_id, r.round, &parent_prefix, &r.target_pane_key],
                    |row| row.get(0),
                )?;
                if has_parent {
                    continue;
                }
                let has_pending_alert: bool = tx.query_row(
                    "SELECT EXISTS(
                        SELECT 1 FROM watchdog_dedup
                        WHERE dispatch_id=?1
                          AND delivery_status NOT IN ('acked','failed')
                    )",
                    [&r.dispatch_id],
                    |row| row.get(0),
                )?;
                let fallback_ok = r.updated_at <= fallback_cutoff;
                let settled = !has_pending_alert
                    && (r.watch_closed != 0
                        || !matches!(r.status.as_str(), "queued" | "applying" | "delivered"));
                if settled || fallback_ok {
                    tx.execute(
                        "DELETE FROM watchdog_state WHERE dispatch_id=?1",
                        [&r.dispatch_id],
                    )?;
                    tx.execute(
                        "DELETE FROM watchdog_dedup WHERE dispatch_id=?1",
                        [&r.dispatch_id],
                    )?;
                    tx.execute(
                        "DELETE FROM dispatches WHERE dispatch_id=?1",
                        [&r.dispatch_id],
                    )?;
                    deleted.push(r.dispatch_id);
                }
            }

            // Clean up standalone finished reply_outbox rows (without dispatchId) after fallback TTL.
            tx.execute(
                "DELETE FROM reply_outbox
                 WHERE json_extract(report_json, '$.dispatchId') IS NULL
                   AND status IN ('acked','failed')
                   AND updated_at <= ?1",
                [fallback_cutoff],
            )?;

            Ok(deleted)
        })
    }

    /// Settled target-owned receipts for a given remote sender node.
    /// When `dispatch_ids` is `Some`, only receipts matching those IDs are returned;
    /// when `None` (legacy peer), returns a bounded recent window.
    pub fn settled_receipts_for_sender(
        &self,
        sender_node: &str,
        dispatch_ids: Option<&[String]>,
    ) -> Result<Vec<(DispatchRequest, DispatchReceipt)>> {
        if let Some(ids) = dispatch_ids
            && ids.is_empty()
        {
            return Ok(Vec::new());
        }
        let prefix = like_node_prefix(self.0.owner());
        self.0.read(|tx| {
            if let Some(ids) = dispatch_ids {
                let placeholders = (0..ids.len())
                    .map(|i| format!("?{}", i + 3))
                    .collect::<Vec<_>>()
                    .join(",");
                let sql = format!(
                    "SELECT request_json, receipt_json FROM dispatches
                     WHERE sender_node_id=?1 AND target_pane_key LIKE ?2 ESCAPE '\\'
                       AND dispatch_id NOT LIKE 'reply-%'
                       AND dispatch_id NOT LIKE 'chconf-%'
                       AND dispatch_id NOT LIKE 'notice-%'
                       AND status IN ('queued','delivered','pane_not_found','blocked_waiting','rejected_self','unknown')
                       AND dispatch_id IN ({placeholders})
                     ORDER BY updated_at DESC, dispatch_id DESC"
                );
                let mut stmt = tx.prepare(&sql)?;
                let mut bound: Vec<rusqlite::types::Value> = Vec::with_capacity(ids.len() + 2);
                bound.push(sender_node.to_owned().into());
                bound.push(prefix.into());
                for id in ids {
                    bound.push(id.clone().into());
                }
                stmt.query(rusqlite::params_from_iter(bound))?
                    .and_then(|r| -> Result<_> {
                        Ok((
                            serde_json::from_str(&r.get::<_, String>(0)?)?,
                            serde_json::from_str(&r.get::<_, String>(1)?)?,
                        ))
                    })
                    .collect()
            } else {
                let mut stmt = tx.prepare(
                    "SELECT request_json, receipt_json FROM dispatches
                     WHERE sender_node_id=?1 AND target_pane_key LIKE ?2 ESCAPE '\\'
                       AND dispatch_id NOT LIKE 'reply-%'
                       AND status IN ('delivered','pane_not_found','blocked_waiting','unknown')
                       AND updated_at >= unixepoch() - 300
                     ORDER BY updated_at DESC, dispatch_id DESC
                     LIMIT 64",
                )?;
                stmt.query(params![sender_node, prefix])?
                    .and_then(|r| -> Result<_> {
                        Ok((
                            serde_json::from_str(&r.get::<_, String>(0)?)?,
                            serde_json::from_str(&r.get::<_, String>(1)?)?,
                        ))
                    })
                    .collect()
            }
        })
    }

    /// Return `(pruned_hits, proven_since)` for the given queried `ids`, using
    /// the bounded target-prune log on `Store`. `proven_since == 0` means no
    /// untracked pruning has ever occurred on this database; otherwise pruning
    /// is only completely tracked for dispatches created after `proven_since`.
    pub fn pruned_receipt_proof(&self, ids: &[String]) -> Result<(Vec<String>, i64)> {
        Ok(self.0.pruned_target_proof(ids))
    }

    /// Dispatch IDs originated by this node for `target_node` that are still
    /// unsettled (`queued` or `unknown`) and therefore need receipt reconciliation.
    pub fn unsettled_remote_ids_for_node(&self, target_node: &str) -> Result<Vec<String>> {
        let prefix = like_node_prefix(target_node);
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT dispatch_id FROM dispatches
                 WHERE sender_node_id=?1 AND target_pane_key LIKE ?2 ESCAPE '\\'
                   AND dispatch_id NOT LIKE 'reply-%'
                   AND dispatch_id NOT LIKE 'chconf-%'
                   AND dispatch_id NOT LIKE 'notice-%'
                   AND watch_closed = 0
                   AND status IN ('queued','unknown')
                 ORDER BY created_at, dispatch_id",
            )?;
            stmt.query(params![self.0.owner(), prefix])?
                .and_then(|r| Ok(r.get::<_, String>(0)?))
                .collect()
        })
    }

    /// Remote dispatches originated by this node for `target_node` that are
    /// still open (`watch_closed = 0`, no stored reply) and `unknown` with no
    /// `target_instance_id` (i.e. peer never confirmed receipt). Returns
    /// `(request, created_at)`.
    pub fn unreached_unknown_remote_for_node(
        &self,
        target_node: &str,
    ) -> Result<Vec<(DispatchRequest, i64)>> {
        let prefix = like_node_prefix(target_node);
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT request_json, created_at FROM dispatches
                 WHERE sender_node_id=?1 AND target_pane_key LIKE ?2 ESCAPE '\\'
                   AND dispatch_id NOT LIKE 'reply-%'
                   AND dispatch_id NOT LIKE 'chconf-%'
                   AND dispatch_id NOT LIKE 'notice-%'
                   AND watch_closed = 0
                   AND status = 'unknown' AND target_instance_id IS NULL
                   AND NOT EXISTS(
                       SELECT 1 FROM watchdog_state ws
                       WHERE ws.dispatch_id = dispatches.dispatch_id
                         AND json_extract(ws.state_json, '$.report_stored') = 1
                   )
                 ORDER BY created_at, dispatch_id",
            )?;
            stmt.query(params![self.0.owner(), prefix])?
                .and_then(|r| -> Result<_> {
                    Ok((serde_json::from_str(&r.get::<_, String>(0)?)?, r.get(1)?))
                })
                .collect()
        })
    }

    /// Mark an `unknown` remote dispatch (with no `target_instance_id`, still open
    /// and without a stored reply) as `peer_offline` once the target peer proves
    /// it never received it.
    pub fn mark_unreached_remote_unknown(
        &self,
        dispatch_id: &str,
        now: i64,
    ) -> Result<Option<DispatchRequest>> {
        self.0.write(|tx| {
            let row: Option<String> = tx
                .query_row(
                    "SELECT request_json FROM dispatches
                     WHERE dispatch_id=?1 AND status='unknown' AND target_instance_id IS NULL
                       AND watch_closed = 0
                       AND NOT EXISTS(
                           SELECT 1 FROM watchdog_state ws
                           WHERE ws.dispatch_id = dispatches.dispatch_id
                             AND json_extract(ws.state_json, '$.report_stored') = 1
                       )",
                    [dispatch_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw_req) = row else {
                return Ok(None);
            };
            let req: DispatchRequest = serde_json::from_str(&raw_req)?;
            let receipt = DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                status: Status::PeerOffline,
                target_instance_id: None,
                target_gate: None,
                moves: 0,
            };
            tx.execute(
                "UPDATE dispatches
                 SET status='peer_offline', receipt_json=?2, watch_closed=1, updated_at=?3
                 WHERE dispatch_id=?1 AND status='unknown' AND target_instance_id IS NULL
                   AND watch_closed = 0",
                params![dispatch_id, serde_json::to_string(&receipt)?, now],
            )?;
            emit(
                tx,
                "dispatch.status",
                json!({
                    "dispatchId": req.dispatch_id,
                    "status": Status::PeerOffline,
                    "targetPaneKey": req.target,
                    "senderNodeId": req.sender_node_id,
                    "watchClosed": true,
                }),
            )?;
            Ok(Some(req))
        })
    }

    /// Close supervision (`watch_closed = 1`) on an `unknown` remote dispatch
    /// without marking it `peer_offline` when the peer cannot prove the dispatch
    /// never arrived (e.g. already pruned on target, unproven window, or too old).
    pub fn close_unconfirmed_remote_unknown(
        &self,
        dispatch_id: &str,
        now: i64,
    ) -> Result<Option<DispatchRequest>> {
        self.0.write(|tx| {
            let row: Option<String> = tx
                .query_row(
                    "SELECT request_json FROM dispatches
                     WHERE dispatch_id=?1 AND status='unknown' AND target_instance_id IS NULL
                       AND watch_closed = 0
                       AND NOT EXISTS(
                           SELECT 1 FROM watchdog_state ws
                           WHERE ws.dispatch_id = dispatches.dispatch_id
                             AND json_extract(ws.state_json, '$.report_stored') = 1
                       )",
                    [dispatch_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw_req) = row else {
                return Ok(None);
            };
            let req: DispatchRequest = serde_json::from_str(&raw_req)?;
            tx.execute(
                "UPDATE dispatches
                 SET watch_closed=1, updated_at=?2
                 WHERE dispatch_id=?1 AND status='unknown' AND target_instance_id IS NULL
                   AND watch_closed = 0",
                params![dispatch_id, now],
            )?;
            emit(
                tx,
                "dispatch.status",
                json!({
                    "dispatchId": req.dispatch_id,
                    "status": Status::Unknown,
                    "targetPaneKey": req.target,
                    "senderNodeId": req.sender_node_id,
                    "watchClosed": true,
                }),
            )?;
            Ok(Some(req))
        })
    }

    /// Remote dispatches originated by this node that are still awaiting
    /// confirmation on `target_node` (`queued` or `unknown`).
    pub fn queued_remote_for_node(
        &self,
        target_node: &str,
    ) -> Result<Vec<(DispatchRequest, DispatchReceipt)>> {
        let prefix = like_node_prefix(target_node);
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT request_json, receipt_json FROM dispatches
                 WHERE sender_node_id=?1 AND target_pane_key LIKE ?2 ESCAPE '\\'
                   AND dispatch_id NOT LIKE 'reply-%'
                   AND status IN ('queued','unknown') AND target_instance_id IS NOT NULL
                 ORDER BY created_at, dispatch_id",
            )?;
            stmt.query(params![self.0.owner(), prefix])?
                .and_then(|r| -> Result<_> {
                    Ok((
                        serde_json::from_str(&r.get::<_, String>(0)?)?,
                        serde_json::from_str(&r.get::<_, String>(1)?)?,
                    ))
                })
                .collect()
        })
    }

    /// List dispatch edges for the graph view, excluding internal reply-* notifications.
    pub fn list_edges(&self, active_only: bool, limit: usize) -> Result<Vec<DispatchEdge>> {
        let limit = if limit == 0 { 100 } else { limit.min(500) };
        self.0.read(|tx| {
            let sql = if active_only {
                "SELECT dispatch_id, sender_node_id, sender_pane_key, target_pane_key,
                        request_json, channel_id, round, receipt_json, watch_closed,
                        created_at, updated_at
                 FROM dispatches
                 WHERE dispatch_id NOT LIKE 'reply-%'
                   AND watch_closed = 0
                   AND status IN ('queued', 'delivered')
                 ORDER BY updated_at DESC, dispatch_id DESC
                 LIMIT ?"
            } else {
                "SELECT dispatch_id, sender_node_id, sender_pane_key, target_pane_key,
                        request_json, channel_id, round, receipt_json, watch_closed,
                        created_at, updated_at
                 FROM dispatches
                 WHERE dispatch_id NOT LIKE 'reply-%'
                 ORDER BY updated_at DESC, dispatch_id DESC
                 LIMIT ?"
            };
            let mut stmt = tx.prepare(sql)?;
            stmt.query([limit as i64])?
                .and_then(|r| -> Result<DispatchEdge> {
                    let req: DispatchRequest = serde_json::from_str(&r.get::<_, String>(4)?)?;
                    let receipt: DispatchReceipt = serde_json::from_str(&r.get::<_, String>(7)?)?;
                    let sender_pane_key = r
                        .get::<_, Option<String>>(2)?
                        .map(|raw| raw.parse())
                        .transpose()?;
                    let created_at = DateTime::from_timestamp(r.get(9)?, 0)
                        .ok_or(Error::Invalid("dispatch created_at"))?;
                    let updated_at = DateTime::from_timestamp(r.get(10)?, 0)
                        .ok_or(Error::Invalid("dispatch updated_at"))?;
                    Ok(DispatchEdge {
                        dispatch_id: r.get(0)?,
                        sender_node_id: r.get(1)?,
                        sender_pane_key,
                        target_pane_key: r.get::<_, String>(3)?.parse()?,
                        headline: req.headline,
                        channel_id: r.get(5)?,
                        round: r.get(6)?,
                        status: receipt.status,
                        watch_closed: r.get::<_, i64>(8)? != 0,
                        created_at,
                        updated_at,
                    })
                })
                .collect()
        })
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
    let mut stmt = tx.prepare_cached(sql)?;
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

pub(crate) fn insert(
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
    emit_dispatch_status(tx, &req.dispatch_id)
}

pub(crate) fn save_receipt(
    tx: &Transaction<'_>,
    receipt: &DispatchReceipt,
    now: i64,
) -> Result<()> {
    let delivered = (receipt.status == Status::Delivered).then_some(now);
    let close_reply =
        receipt.dispatch_id.starts_with("reply-") && receipt.status == Status::Delivered;
    tx.execute(
        "UPDATE dispatches SET status=?,receipt_json=?,target_instance_id=?,delivered_at=?,last_activity_at=?,updated_at=?,
         watch_closed=CASE WHEN ? THEN 1 ELSE watch_closed END
         WHERE dispatch_id=?",
        params![
            literal(receipt.status)?,
            serde_json::to_string(receipt)?,
            receipt.target_instance_id.as_ref().map(InstanceId::as_str),
            delivered,
            delivered,
            now,
            close_reply,
            receipt.dispatch_id
        ],
    )?;
    emit_dispatch_status(tx, &receipt.dispatch_id)
}

pub(crate) fn emit_dispatch_status(tx: &Transaction<'_>, dispatch_id: &str) -> Result<()> {
    struct StatusRow {
        receipt_json: String,
        request_json: String,
        sender_node_id: String,
        sender_pane_key: Option<String>,
        target_pane_key: String,
        channel_id: String,
        round: Option<u32>,
        watch_closed: i64,
        created_at: i64,
        updated_at: i64,
    }
    let row = tx
        .query_row(
            "SELECT receipt_json, request_json, sender_node_id, sender_pane_key, target_pane_key,
                    channel_id, round, watch_closed, created_at, updated_at
             FROM dispatches WHERE dispatch_id=?",
            [dispatch_id],
            |r| {
                Ok(StatusRow {
                    receipt_json: r.get(0)?,
                    request_json: r.get(1)?,
                    sender_node_id: r.get(2)?,
                    sender_pane_key: r.get(3)?,
                    target_pane_key: r.get(4)?,
                    channel_id: r.get(5)?,
                    round: r.get(6)?,
                    watch_closed: r.get(7)?,
                    created_at: r.get(8)?,
                    updated_at: r.get(9)?,
                })
            },
        )
        .optional()?;
    let Some(StatusRow {
        receipt_json,
        request_json,
        sender_node_id,
        sender_pane_key,
        target_pane_key,
        channel_id,
        round,
        watch_closed,
        created_at,
        updated_at,
    }) = row
    else {
        return Ok(());
    };
    let req: DispatchRequest = serde_json::from_str(&request_json)?;
    let mut payload: serde_json::Value = serde_json::from_str(&receipt_json)?;
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("senderNodeId".into(), json!(sender_node_id));
        if let Some(sender) = sender_pane_key {
            obj.insert("senderPaneKey".into(), json!(sender));
        }
        obj.insert("targetPaneKey".into(), json!(target_pane_key));
        obj.insert("headline".into(), json!(req.headline));
        obj.insert("channelId".into(), json!(channel_id));
        if let Some(r) = round {
            obj.insert("round".into(), json!(r));
        }
        obj.insert("watchClosed".into(), json!(watch_closed != 0));
        if let Some(ts) = DateTime::from_timestamp(created_at, 0) {
            obj.insert(
                "createdAt".into(),
                json!(ts.to_rfc3339_opts(SecondsFormat::Secs, true)),
            );
        }
        if let Some(ts) = DateTime::from_timestamp(updated_at, 0) {
            obj.insert(
                "updatedAt".into(),
                json!(ts.to_rfc3339_opts(SecondsFormat::Secs, true)),
            );
        }
    }
    emit(tx, "dispatch.status", payload)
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
