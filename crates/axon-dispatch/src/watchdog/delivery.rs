use axon_proto::{
    address::{InstanceId, PaneKey},
    v2::{GateObservation, GateState, WatchdogAlert, WatchdogAlertKind as Kind, WatchdogPushEvent},
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;

use super::{State, Task, WatchdogService, kind_key};
use crate::{
    Error, Result,
    dispatch::{WriteOutcome, effective_gate},
    emit,
};

#[derive(Debug, Clone)]
pub struct AlertDelivery {
    pub alert: WatchdogAlert,
    pub sender_node_id: String,
    pub sender_pane_key: Option<PaneKey>,
    pub attempts: u64,
    /// An uncertain local PTY write must be reconciled before retrying.
    pub in_flight: bool,
}

#[derive(Debug)]
pub struct InboxClaim {
    pub pane_key: PaneKey,
    pub instance_id: InstanceId,
    pub attempt: u64,
    /// Never inject the tail, the original request or a remote headline.
    pub pointer: String,
}

impl WatchdogService {
    /// Bind the sender launch seen at dispatch time. A later replacement pane
    /// must not inherit a pending notification intended for an old launch.
    pub fn watch_sender(&self, id: &str, instance: &InstanceId) -> Result<()> {
        self.store.write(|tx| {
            let json = tx
                .query_row(
                    "SELECT state_json FROM dispatches LEFT JOIN watchdog_state USING(dispatch_id)
                 WHERE dispatch_id=? AND sender_node_id=? AND sender_pane_key IS NOT NULL
                   AND status IN ('queued','applying','delivered')",
                    params![id, self.store.owner()],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(Error::Forbidden)?;
            let mut state = State::decode(json)?;
            if state
                .sender_instance
                .as_ref()
                .is_some_and(|pinned| pinned != instance)
            {
                return Err(Error::Conflict("sender launch already bound"));
            }
            state.sender_instance = Some(instance.clone());
            state.save(tx, id)
        })
    }

    /// Remote destinations use begin_push. Local destinations use claim_inbox.
    /// A sender outside a managed pane can inspect its inbox without injection.
    pub fn pending(&self) -> Result<Vec<AlertDelivery>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT alert_json,sender_node_id,sender_pane_key,attempts,in_flight
                 FROM watchdog_dedup w JOIN dispatches USING(dispatch_id)
                 WHERE delivery_status='pending_inbox' ORDER BY w.rowid",
            )?;
            let mut rows = stmt.query([])?;
            let mut items = Vec::new();
            while let Some(row) = rows.next()? {
                items.push(AlertDelivery {
                    alert: serde_json::from_str(&row.get::<_, String>(0)?)?,
                    sender_node_id: row.get(1)?,
                    sender_pane_key: row
                        .get::<_, Option<String>>(2)?
                        .map(|v| v.parse())
                        .transpose()?,
                    attempts: row.get(3)?,
                    in_flight: row.get(4)?,
                });
            }
            Ok(items)
        })
    }

    /// Include pending, delivered, acknowledged and abandoned alerts.
    pub fn alerts(&self, id: &str) -> Result<Vec<WatchdogAlert>> {
        axon_proto::address::validate_id(id)?;
        self.store.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT alert_json FROM watchdog_dedup WHERE dispatch_id=? ORDER BY rowid",
            )?;
            stmt.query([id])?
                .and_then(|row| -> Result<_> {
                    Ok(serde_json::from_str(&row.get::<_, String>(0)?)?)
                })
                .collect()
        })
    }

    /// RPC retries reuse the original sequence, even after a crash. A stuck
    /// push only blocks later alerts for this particular dispatch.
    pub fn begin_push(&self, id: &str, kind: Kind) -> Result<Option<WatchdogPushEvent>> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.target.node_id() != self.store.owner()
                || task.request.sender_node_id == self.store.owner()
            {
                return Err(Error::Forbidden);
            }
            let mut stmt = tx.prepare(
                "UPDATE watchdog_dedup SET attempts=attempts+1
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox'
                   AND NOT EXISTS (
                      SELECT 1 FROM watchdog_dedup older
                      WHERE older.dispatch_id=watchdog_dedup.dispatch_id
                        AND older.push_seq<watchdog_dedup.push_seq
                        AND older.delivery_status NOT IN ('acked','failed')
                   )
                 RETURNING alert_json,push_seq",
            )?;
            let mut rows = stmt.query(params![id, kind_key(kind)?])?;
            let Some(row) = rows.next()? else {
                return Ok(None);
            };
            let push = WatchdogPushEvent {
                alert: serde_json::from_str(&row.get::<_, String>(0)?)?,
                instance_id: task.instance,
                round: task.request.round,
                seq: row.get(1)?,
            };
            delivery_event(tx, id, kind, "push")?;
            Ok(Some(push))
        })
    }

    /// Permanently abandon an orphaned remote push. A transient network
    /// error must instead leave the alert pending for begin_push to retry.
    pub fn mark_push_failed(&self, id: &str, kind: Kind) -> Result<()> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.target.node_id() != self.store.owner() || task.request.sender_node_id == self.store.owner() {
                return Err(Error::Forbidden);
            }
            let key = kind_key(kind)?;
            let changed = tx.execute(
                "UPDATE watchdog_dedup SET delivery_status='failed'
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox'",
                params![id, key],
            )?;
            if changed != 0 {
                delivery_event(tx, id, kind, "failed")?;
            } else if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=? AND delivery_status='failed')",
                params![id, key],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(Error::Conflict("no pending remote push"));
            }
            Ok(())
        })
    }

    /// None means the sender is offline or has no trusted gate. The physical
    /// layer must still recheck both gate and instance at the point of write.
    pub fn claim_inbox(
        &self,
        id: &str,
        kind: Kind,
        gate: Option<&GateObservation>,
        now: i64,
    ) -> Result<Option<InboxClaim>> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            if task.request.sender_node_id != self.store.owner() {
                return Err(Error::Forbidden);
            }
            let (Some(pane_key), Some(instance), Some(gate)) = (task.request.sender_pane_key, task.state.sender_instance, gate) else {
                return Ok(None);
            };
            if instance != gate.instance_id || !matches!(effective_gate(gate, now), GateState::Idle | GateState::Done) {
                return Ok(None);
            }
            if crate::dispatch::write_blocked(tx, &pane_key, &instance)? || !crate::tree::allows_delivery(tx, &pane_key, &instance)? {
                return Ok(None);
            }
            let key = kind_key(kind)?;
            let claimed = tx.execute(
                "UPDATE watchdog_dedup SET in_flight=1,attempts=attempts+1
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status='pending_inbox' AND in_flight=0",
                params![id, key],
            )?;
            if claimed == 0 {
                return Ok(None);
            }
            let attempt = tx.query_row("SELECT attempts FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=?", params![id, key], |row| {
                row.get(0)
            })?;
            delivery_event(tx, id, kind, "claimed")?;
            Ok(Some(InboxClaim {
                pane_key,
                instance_id: instance,
                attempt,
                pointer: format!("BLOCKED: [watchdog] {key} dispatch={id}"),
            }))
        })
    }

    /// Reconcile an interrupted attempt explicitly using its persisted number.
    /// UnknownPartialWrite leaves it quarantined, including across restarts.
    pub fn finish_inbox(
        &self,
        id: &str,
        kind: Kind,
        attempt: u64,
        outcome: WriteOutcome,
    ) -> Result<()> {
        self.store.write(|tx| {
            let (status, in_flight) = match outcome {
                WriteOutcome::ZeroWritten | WriteOutcome::BlockedWaiting => {
                    ("pending_inbox", false)
                }
                WriteOutcome::Delivered => ("delivered", false),
                WriteOutcome::UnknownPartialWrite => ("pending_inbox", true),
            };
            if tx.execute(
                "UPDATE watchdog_dedup SET delivery_status=?,in_flight=?
                 WHERE dispatch_id=? AND alert_kind=? AND attempts=?
                   AND in_flight=1 AND delivery_status='pending_inbox'",
                params![status, in_flight, id, kind_key(kind)?, attempt],
            )? == 0
            {
                return Err(Error::Conflict("no matching watchdog claim"));
            }
            delivery_event(tx, id, kind, if in_flight { "unknown" } else { status })
        })
    }

    /// The remote target ACKs durable inbox acceptance. The initiating node
    /// separately ACKs actual delivery (or explicit consumption outside a pane).
    pub fn mark_acked(&self, id: &str, kind: Kind, now: i64) -> Result<()> {
        self.store.write(|tx| {
            let task = Task::load(tx, id)?;
            let remote = task.request.sender_node_id != self.store.owner();
            let external = !remote && task.request.sender_pane_key.is_none();
            let key = kind_key(kind)?;
            let changed = tx.execute(
                "UPDATE watchdog_dedup SET delivery_status='acked',acked_at=?
                 WHERE dispatch_id=? AND alert_kind=? AND delivery_status NOT IN ('acked','failed')
                 AND (delivery_status='delivered' OR (? AND attempts>0) OR ?)",
                params![now, id, key, remote, external],
            )?;
            if changed > 0 {
                delivery_event(tx, id, kind, "acked")?;
            } else if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind=? AND delivery_status='acked')",
                params![id, key],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(Error::Conflict("watchdog alert not delivered"));
            }
            Ok(())
        })
    }
}

fn delivery_event(tx: &Transaction<'_>, id: &str, kind: Kind, action: &str) -> Result<()> {
    emit(
        tx,
        "watchdog.delivery",
        json!({"dispatchId":id, "kind":kind,"action":action}),
    )
}
