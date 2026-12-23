use super::*;
use uuid::Uuid;

#[derive(Debug)]
pub enum Delivery {
    Dispatch(Box<DispatchRequest>),
    Prompt(Prompt),
}

#[derive(Debug)]
pub struct QueueItem {
    pub id: i64,
    pub target: PaneKey,
    pub instance_id: InstanceId,
    pub delivery: Delivery,
    attempt: Option<String>,
}

/// The private token fences late results after a zero-write requeue.
#[derive(Debug)]
pub struct Claim {
    item: QueueItem,
}

impl Claim {
    pub fn item(&self) -> &QueueItem {
        &self.item
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    ZeroWritten,
    BlockedWaiting,
    Delivered,
    UnknownPartialWrite,
}

impl WriteOutcome {
    fn status(self) -> Status {
        match self {
            WriteOutcome::ZeroWritten => Status::Queued,
            WriteOutcome::BlockedWaiting => Status::BlockedWaiting,
            WriteOutcome::Delivered => Status::Delivered,
            WriteOutcome::UnknownPartialWrite => Status::Unknown,
        }
    }
}

impl DispatchService {
    pub fn pause(&self, target: &PaneKey) -> Result<()> {
        self.set_paused(target, true)
    }
    pub fn resume(&self, target: &PaneKey) -> Result<()> {
        self.set_paused(target, false)
    }

    fn set_paused(&self, target: &PaneKey, paused: bool) -> Result<()> {
        if target.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        self.0.write(|tx| {
            let sql = if paused {
                "INSERT OR IGNORE INTO paused_queues VALUES(?)"
            } else {
                "DELETE FROM paused_queues WHERE pane_key=?"
            };
            if tx.execute(sql, [target.to_string()])? != 0 {
                emit(
                    tx,
                    "queue.paused",
                    json!({"paneKey":target,"paused":paused}),
                )?;
            }
            Ok(())
        })
    }

    pub fn pending(&self, target: &PaneKey) -> Result<Vec<QueueItem>> {
        self.0.read(|tx| load_items(tx, target, "queued", -1))
    }

    /// Discover work after restart, including adapter surfaces absent from the
    /// native workspace. Unknown attempts require explicit reconciliation.
    pub fn pending_panes(&self) -> Result<Vec<PaneKey>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT pane_key FROM delivery_queue
                 WHERE status IN ('queued','unknown') ORDER BY pane_key",
            )?;
            stmt.query([])?
                .and_then(|row| -> Result<_> { Ok(row.get::<_, String>(0)?.parse::<PaneKey>()?) })
                .collect()
        })
    }

    pub fn promote(&self, target: &PaneKey, id: i64) -> Result<()> {
        self.0.write(|tx| {
            if tx.execute(
                "UPDATE delivery_queue SET position=(
                SELECT min(position)-1 FROM delivery_queue WHERE pane_key=?1 AND status='queued')
                WHERE pane_key=?1 AND id=?2 AND status='queued'",
                params![target.to_string(), id],
            )? == 0
            {
                return Err(Error::NotFound);
            }
            emit(tx, "queue.promoted", json!({"paneKey":target,"itemId":id}))
        })
    }

    /// Cancel pending work only. Keep the original acceptance receipt on
    /// duplicate submit. Clearing never revokes an already-issued claim.
    pub fn clear(&self, target: &PaneKey) -> Result<usize> {
        self.0.write(|tx| {
            let key = target.to_string();
            tx.execute(
                "UPDATE dispatches SET status='cleared',updated_at=unixepoch()
                WHERE dispatch_id IN (SELECT dispatch_id FROM delivery_queue WHERE pane_key=? AND status='queued')",
                [&key],
            )?;
            let count = tx.execute("DELETE FROM delivery_queue WHERE pane_key=? AND status='queued'", [key])?;
            if count != 0 {
                emit(tx, "queue.cleared", json!({"paneKey":target,"count":count}))?;
            }
            Ok(count)
        })
    }

    /// The caller must independently establish the outcome of this exact
    /// launch before resolving an interrupted or partially written delivery.
    /// A confirmed zero-byte attempt is the only way back into the queue.
    pub fn reconcile_unknown(
        &self,
        claim: &Claim,
        outcome: WriteOutcome,
        now: i64,
    ) -> Result<Status> {
        if outcome == WriteOutcome::UnknownPartialWrite {
            return Err(Error::Invalid("unverified delivery"));
        }
        self.complete(claim, "unknown", outcome, now)
    }

    /// Includes v1 prompts and v2 dispatches. Never drain these automatically.
    pub fn unknown(&self, target: &PaneKey) -> Result<Vec<Claim>> {
        self.0.read(|tx| {
            Ok(load_items(tx, target, "unknown", -1)?
                .into_iter()
                .map(|item| Claim { item })
                .collect())
        })
    }

    /// An idle drain may consume explicit Queue work. A new instance cannot
    /// inherit old work, even when it has the same pane key.
    pub fn claim(&self, target: &PaneKey, gate: &GateObservation) -> Result<Option<Claim>> {
        self.0.write(|tx| {
            let busy=write_blocked(tx,target,&gate.instance_id)?;
            // A close or a replacement in the workspace supersedes even a
            // fresh observation. Verify it before retiring any queued work.
            if busy || !crate::tree::allows_delivery(tx, target, &gate.instance_id)? {
                return Ok(None);
            }
            let (mut item, state, now) = loop {
                let Some(item) = load_items(tx, target, "queued", 1)?.pop() else {
                    return Ok(None);
                };
                let now = Utc::now().timestamp();
                let state = effective_gate(gate, now);
                if state == GateState::Unknown {
                    // A long drain can outlive the original observation.
                    return Ok(None);
                }
                if item.instance_id == gate.instance_id {
                    break (item, state, now);
                }
                settle(tx, &item, Status::PaneNotFound, now)?;
            };
            let immediate = match &item.delivery {
                Delivery::Dispatch(req) => dispatch_decision(req.delivery_mode, state),
                Delivery::Prompt(req) => prompt_decision(req.delivery_mode, state),
            };
            if immediate != Decision::Deliver && !matches!(state, GateState::Idle | GateState::Done) {
                return Ok(None);
            }
            let token = Uuid::new_v4();
            if tx.execute(
                "UPDATE delivery_queue SET status='applying',claim_token=? WHERE id=? AND status='queued'",
                params![token.to_string(), item.id],
            )? != 1
            {
                return Err(Error::Conflict("claim lost"));
            }
            if let Delivery::Dispatch(req) = &item.delivery
                && tx.execute(
                    "UPDATE dispatches SET status='applying',updated_at=? WHERE dispatch_id=? AND status='queued'",
                    params![now, req.dispatch_id],
                )? != 1
            {
                return Err(Error::Conflict("not queued"));
            }
            emit(tx, "queue.applying", json!({"paneKey":target,"itemId":item.id,"instanceId":item.instance_id}))?;
            item.attempt = Some(token.to_string());
            Ok(Some(Claim { item }))
        })
    }

    /// Map an uncertain transport result to UnknownPartialWrite. Only a
    /// proven zero-byte failure may be requeued or reported as blocked.
    pub fn finish(&self, claim: &Claim, outcome: WriteOutcome, now: i64) -> Result<Status> {
        self.complete(claim, "applying", outcome, now)
    }

    fn complete(
        &self,
        claim: &Claim,
        expected: &str,
        outcome: WriteOutcome,
        now: i64,
    ) -> Result<Status> {
        self.0.write(|tx| {
            let held: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM delivery_queue
                WHERE id=? AND status=? AND claim_token=?)",
                params![claim.item.id, expected, claim.item.attempt],
                |r| r.get(0),
            )?;
            if !held {
                return Err(Error::Conflict("expired delivery claim"));
            }
            let status = outcome.status();
            settle(tx, &claim.item, status, now)?;
            Ok(status)
        })
    }
}

// A watchdog pointer and a queued prompt use the same physical input buffer.
// Whichever one has an outstanding or uncertain write fences the other.
pub(crate) fn write_blocked(
    tx: &Transaction<'_>,
    target: &PaneKey,
    instance: &InstanceId,
) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)
          OR EXISTS(SELECT 1 FROM delivery_queue WHERE pane_key=?1 AND status='applying')
          OR EXISTS(SELECT 1 FROM delivery_queue
                    WHERE pane_key=?1 AND instance_id=?2 AND status='unknown')
          OR EXISTS(SELECT 1 FROM watchdog_dedup w
                    JOIN dispatches d USING(dispatch_id)
                    JOIN watchdog_state s USING(dispatch_id)
                    WHERE w.in_flight=1 AND d.sender_pane_key=?1
                      AND json_extract(s.state_json,'$.sender_instance')=?2)",
        params![target.to_string(), instance.as_str()],
        |r| r.get(0),
    )?)
}

fn load_items(
    tx: &Transaction<'_>,
    target: &PaneKey,
    status: &str,
    limit: i64,
) -> Result<Vec<QueueItem>> {
    let mut stmt = tx.prepare(
        "SELECT q.id,q.instance_id,d.request_json,q.prompt_json,q.claim_token FROM delivery_queue q
        LEFT JOIN dispatches d USING(dispatch_id) WHERE q.pane_key=? AND q.status=?
        ORDER BY q.position,q.id LIMIT ?",
    )?;
    stmt.query(params![target.to_string(), status, limit])?
        .and_then(|row| -> Result<_> {
            let delivery = match row.get::<_, Option<String>>(2)? {
                Some(raw) => Delivery::Dispatch(serde_json::from_str(&raw)?),
                None => Delivery::Prompt(serde_json::from_str(&row.get::<_, String>(3)?)?),
            };
            Ok(QueueItem {
                id: row.get(0)?,
                instance_id: InstanceId::new(row.get::<_, String>(1)?)?,
                target: target.clone(),
                delivery,
                attempt: row.get(4)?,
            })
        })
        .collect()
}

fn settle(tx: &Transaction<'_>, item: &QueueItem, status: Status, now: i64) -> Result<()> {
    if let Delivery::Dispatch(req) = &item.delivery {
        let mut receipt = cached(tx, &req.dispatch_id, None)?.ok_or(Error::NotFound)?;
        receipt.status = status;
        save_receipt(tx, &receipt, now)?;
    }
    if status == Status::Queued || status == Status::Unknown {
        tx.execute(
            "UPDATE delivery_queue SET status=?1,claim_token=CASE WHEN ?1='unknown' THEN claim_token END WHERE id=?2",
            params![literal(status)?, item.id],
        )?;
    } else {
        tx.execute("DELETE FROM delivery_queue WHERE id=?", [item.id])?;
    }
    emit(
        tx,
        "queue.status",
        json!({"paneKey":item.target,"itemId":item.id,"status":status}),
    )
}

pub(crate) fn recover_applying(tx: &Transaction<'_>) -> Result<usize> {
    let ids = tx
        .prepare("SELECT dispatch_id FROM dispatches WHERE status='applying' ORDER BY dispatch_id")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        let mut receipt = cached(tx, id, None)?.ok_or(Error::NotFound)?;
        receipt.status = Status::Unknown;
        save_receipt(tx, &receipt, Utc::now().timestamp())?;
    }
    let count = tx.execute(
        "UPDATE delivery_queue SET status='unknown' WHERE status='applying'",
        [],
    )?;
    if count != 0 {
        emit(tx, "queue.recovered", json!({"unknown":count}))?;
    }
    Ok(count)
}
