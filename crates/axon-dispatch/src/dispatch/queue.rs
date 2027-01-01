use super::*;
use axon_proto::v1::{AgentSession, QueuedPrompt, SessionStatus, TimelineItem};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptContext {
    pub session_id: String,
    pub run_id: String,
    pub item: TimelineItem,
}

impl PromptContext {
    pub(super) fn active(
        &self,
        tx: &Transaction<'_>,
        key: &PaneKey,
        instance: &InstanceId,
    ) -> Result<bool> {
        Ok(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE active=1 AND id=? AND run_id=? AND pane_key=? AND instance_id=?)",
            params![self.session_id,self.run_id,key.to_string(),instance.as_str()],
            |row|row.get(0),
        )?)
    }
}

/// What became of a message that a client sends once more.
#[derive(Debug)]
pub enum Accepted {
    Queued(i64, TimelineItem),
    Delivered(TimelineItem),
    /// Nobody knows how much of it was written.
    Unknown,
}

/// A message is in the queue until it is delivered, and in the timeline then.
pub(super) fn accepted(
    tx: &Transaction<'_>,
    target: &PaneKey,
    session: &str,
    message: &str,
) -> Result<Option<Accepted>> {
    let waiting = tx
        .query_row(
            "SELECT id,status,prompt_json -> '$.context.item' FROM delivery_queue
             WHERE pane_key=? AND dispatch_id IS NULL
             AND prompt_json ->> '$.context.session_id'=? AND prompt_json ->> '$.context.item.id'=?",
            params![target.to_string(), session, message],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )
        .optional()?;
    if let Some((id, status, item)) = waiting {
        return Ok(Some(match status.as_str() {
            "unknown" => Accepted::Unknown,
            _ => Accepted::Queued(id, serde_json::from_str(&item)?),
        }));
    }
    let item = tx
        .query_row(
            "SELECT item_json FROM timeline_items WHERE session_id=? AND item_id=?",
            [session, message],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    Ok(match item {
        Some(item) => Some(Accepted::Delivered(serde_json::from_str(&item)?)),
        None => None,
    })
}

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
    pub context: Option<Box<PromptContext>>,
    attempt: Option<String>,
}

/// What an agent takes past its input box at the moment.
#[derive(Debug, Clone, Copy)]
pub struct Direct {
    /// A message that shall wait for the end of the turn may go as well.
    pub idle: bool,
    pub tasks: bool,
    /// What the user has written elsewhere.
    pub prompts: bool,
    /// The agent keeps what the user writes during a turn until its next step.
    pub joins: bool,
}

/// Commands are for the input box. No other way knows them.
pub fn is_command(text: &str) -> bool {
    text.trim_start().starts_with(['/', '!'])
}

struct Requested {
    id: i64,
    immediate: bool,
    direct: bool,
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

    /// When the delivery began. None for one of an older version.
    pub fn claimed_at(&self) -> Option<chrono::DateTime<Utc>> {
        began(self.item.attempt.as_ref()?.parse().ok()?)
    }
}

fn began(token: Uuid) -> Option<chrono::DateTime<Utc>> {
    let (secs, nanos) = token.get_timestamp()?.to_unix();
    chrono::DateTime::from_timestamp(secs.try_into().ok()?, nanos)
}

#[test]
fn a_claim_knows_when_it_began() {
    let now = Utc::now().timestamp();
    let at = began(Uuid::now_v7()).unwrap().timestamp();
    assert!((now..now + 5).contains(&at));
    // The older version made these.
    assert_eq!(began(Uuid::new_v4()), None);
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
                sync_prompts(tx, target, None)?;
            }
            Ok(())
        })
    }

    pub fn pending(&self, target: &PaneKey) -> Result<Vec<QueueItem>> {
        self.0.read(|tx| load_items(tx, target, "queued", -1, None))
    }

    /// Discover work after restart, including adapter surfaces absent from the
    /// native workspace. Unknown attempts require explicit reconciliation.
    pub fn pending_panes(&self) -> Result<Vec<PaneKey>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare_cached(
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
            sync_prompts(tx, target, None)?;
            emit(tx, "queue.promoted", json!({"paneKey":target,"itemId":id}))
        })
    }

    pub fn accepted_prompt(
        &self,
        target: &PaneKey,
        session: &str,
        message: &str,
    ) -> Result<Option<Accepted>> {
        self.0.read(|tx| accepted(tx, target, session, message))
    }

    /// Session clients must never delete a v2 dispatch or a previous launch's work.
    pub fn delete_prompts(
        &self,
        target: &PaneKey,
        instance: &InstanceId,
        id: Option<i64>,
    ) -> Result<()> {
        self.0.write(|tx| {
            let count = tx.execute(
                "DELETE FROM delivery_queue WHERE pane_key=?1 AND instance_id=?2 AND status='queued'
                AND dispatch_id IS NULL AND (?3 IS NULL OR id=?3)",
                params![target.to_string(),instance.as_str(),id],
            )?;
            if count == 0 && id.is_some() {
                return Err(Error::NotFound);
            }
            if count > 0 {
                emit(
                    tx,
                    "queue.cleared",
                    json!({"paneKey":target,"itemId":id,"count":count}),
                )?;
                sync_prompts(tx, target, None)?;
            }
            Ok(())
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
                sync_prompts(tx, target, None)?;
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

    /// Discard an uncertain delivery from the queue without claiming it was
    /// delivered or retrying it. Unblocks subsequent work on the pane while
    /// preserving the dispatch's `unknown` status and fingerprint.
    pub fn discard_unknown(&self, claim: &Claim, now: i64) -> Result<()> {
        self.0.write(|tx| {
            let deleted = tx.execute(
                "DELETE FROM delivery_queue WHERE id=?1 AND status='unknown' AND claim_token=?2",
                params![claim.item.id, claim.item.attempt],
            )?;
            if deleted == 0 {
                return Err(Error::Conflict("expired delivery claim"));
            }
            if let Delivery::Dispatch(req) = &claim.item.delivery {
                tx.execute(
                    "UPDATE dispatches SET updated_at=max(updated_at,?1) WHERE dispatch_id=?2",
                    params![now, req.dispatch_id],
                )?;
                emit_dispatch_status(tx, &req.dispatch_id)?;
            }
            if matches!(claim.item.delivery, Delivery::Prompt(_)) {
                sync_prompts(tx, &claim.item.target, None)?;
            }
            emit(
                tx,
                "queue.status",
                json!({"paneKey": claim.item.target, "itemId": claim.item.id, "status": Status::Unknown, "discarded": true}),
            )
        })
    }

    /// Includes v1 prompts and v2 dispatches. Never drain these automatically.
    pub fn unknown(&self, target: &PaneKey) -> Result<Vec<Claim>> {
        self.0.read(|tx| {
            Ok(load_items(tx, target, "unknown", -1, None)?
                .into_iter()
                .map(|item| Claim { item })
                .collect())
        })
    }

    /// An idle drain may consume explicit Queue work. A new instance cannot
    /// inherit old work, even when it has the same pane key.
    pub fn claim(&self, target: &PaneKey, gate: &GateObservation) -> Result<Option<Claim>> {
        self.claim_next(target, gate, None, false, false)
    }

    /// Like `claim`, for an agent that keeps messages arriving during a turn.
    /// Dispatches need not wait for its end, except in queue mode. The next one
    /// that need not wait goes past those that do.
    pub fn claim_during_turn(
        &self,
        target: &PaneKey,
        gate: &GateObservation,
    ) -> Result<Option<Claim>> {
        self.claim_next(target, gate, None, true, false)
    }

    /// Like `claim`, but only what the user has written. It goes past the tasks
    /// of other agents, which wait for better evidence that the agent is idle.
    pub fn claim_from_user(
        &self,
        target: &PaneKey,
        gate: &GateObservation,
    ) -> Result<Option<Claim>> {
        self.claim_next(target, gate, None, false, true)
    }

    /// An explicit send may select a specific queued prompt even when
    /// auto-draining is paused or waits for an uncertain delivery. Never
    /// override an outstanding writer.
    pub fn claim_prompt(
        &self,
        target: &PaneKey,
        gate: &GateObservation,
        id: i64,
        immediate: bool,
    ) -> Result<Option<Claim>> {
        let direct = false;
        let requested = Requested {
            id,
            immediate,
            direct,
        };
        self.claim_next(target, gate, Some(requested), false, false)
    }

    /// The same for an agent that gets it past its input box. An uncertain write
    /// into that box is no reason to keep the user waiting.
    pub fn claim_prompt_direct(
        &self,
        target: &PaneKey,
        gate: &GateObservation,
        id: i64,
        immediate: bool,
    ) -> Result<Option<Claim>> {
        let direct = true;
        let requested = Requested {
            id,
            immediate,
            direct,
        };
        self.claim_next(target, gate, Some(requested), false, false)
    }

    /// The next message for an agent that gets it past its input box, whatever
    /// was typed there. A write into the box whose result is unknown holds up
    /// new tasks, which may depend on it, but neither reports nor notices, nor
    /// what the user has written.
    pub fn claim_direct(
        &self,
        target: &PaneKey,
        instance: &InstanceId,
        way: Direct,
    ) -> Result<Option<Claim>> {
        self.0.write(|tx| {
            let next = direct_items(tx, target, instance, way)?.into_iter().next();
            next.map(|item| take(tx, item, Utc::now().timestamp()))
                .transpose()
        })
    }

    /// The same for this message of the user, during a turn that it may join. None
    /// if another one goes first.
    pub fn claim_prompt_joining(
        &self,
        target: &PaneKey,
        instance: &InstanceId,
        id: i64,
    ) -> Result<Option<Claim>> {
        let way = Direct {
            idle: false,
            tasks: false,
            prompts: true,
            joins: true,
        };
        self.0.write(|tx| {
            let next = direct_items(tx, target, instance, way)?
                .into_iter()
                .find(|item| matches!(item.delivery, Delivery::Prompt(_)))
                .filter(|item| item.id == id);
            next.map(|item| take(tx, item, Utc::now().timestamp()))
                .transpose()
        })
    }

    /// Whether `claim_direct` has something to take.
    pub fn has_direct(&self, target: &PaneKey, instance: &InstanceId, way: Direct) -> Result<bool> {
        self.0
            .read(|tx| Ok(!direct_items(tx, target, instance, way)?.is_empty()))
    }

    fn claim_next(
        &self,
        target: &PaneKey,
        gate: &GateObservation,
        requested: Option<Requested>,
        takes_input: bool,
        from_user: bool,
    ) -> Result<Option<Claim>> {
        self.0.write(|tx| {
            let selected = requested.as_ref().and_then(|r| r.immediate.then_some(r.id));
            let busy = match &requested {
                Some(r) if r.direct && !r.immediate => {
                    direct_blocked(tx, target, &gate.instance_id)?
                }
                _ => blocked(tx, target, &gate.instance_id, selected.is_some())?,
            };
            // A close or a replacement in the workspace supersedes even a
            // fresh observation. Verify it before retiring any queued work.
            if busy || !crate::tree::allows_delivery(tx, target, &gate.instance_id)? {
                return Ok(None);
            }
            let mut items = load_items(tx, target, "queued", -1, selected)?.into_iter();
            let (item, now) = loop {
                let Some(item) = items.next() else {
                    return Ok(None);
                };
                if let Some(r) = &requested
                    && (r.id != item.id
                        || !matches!(item.delivery, Delivery::Prompt(_))
                        || item.instance_id != gate.instance_id)
                {
                    return Ok(None);
                }
                let now = Utc::now().timestamp();
                let state = effective_gate(gate, now);
                if state == GateState::Unknown {
                    // A long drain can outlive the original observation.
                    return Ok(None);
                }
                if item.instance_id != gate.instance_id {
                    settle(tx, &item, Status::PaneNotFound, now)?;
                    continue;
                }
                if from_user && !matches!(item.delivery, Delivery::Prompt(_)) {
                    continue;
                }
                let decision = match &item.delivery {
                    Delivery::Dispatch(req) => {
                        dispatch_decision(delivery_mode(req), state, takes_input)
                    }
                    Delivery::Prompt(_) if selected.is_some() => {
                        prompt_decision(PromptDeliveryMode::CutIn, state)
                    }
                    Delivery::Prompt(req) => prompt_decision(req.delivery_mode, state),
                };
                if decision == Decision::Deliver
                    || matches!(state, GateState::Idle | GateState::Done)
                {
                    break (item, now);
                }
                if !takes_input {
                    return Ok(None);
                }
            };
            take(tx, item, now).map(Some)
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
            let mut status = outcome.status();
            // The agent may end mid-write. Never requeue the old input for
            // another one after a confirmed zero-byte failure.
            if status == Status::Queued
                && claim.item.context.is_some()
                && !still_belongs(tx, claim.item.id)?
            {
                status = Status::PaneNotFound;
            }
            settle(tx, &claim.item, status, now)?;
            Ok(status)
        })
    }
}

// A watchdog pointer, queued prompt and explicit reply share the PTY.
// Esc can make the gate idle before a claimed chat reply finishes.
pub(crate) fn write_blocked(
    tx: &Transaction<'_>,
    target: &PaneKey,
    instance: &InstanceId,
) -> Result<bool> {
    blocked(tx, target, instance, false)
}
/// Another delivery or an answer is under way, or the user has paused the queue.
pub(crate) fn direct_blocked(
    tx: &Transaction<'_>,
    target: &PaneKey,
    instance: &InstanceId,
) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)
          OR EXISTS(SELECT 1 FROM delivery_queue WHERE pane_key=?1 AND status='applying')
          OR EXISTS(SELECT 1 FROM sessions s
                    WHERE s.active=1 AND s.pane_key=?1 AND s.instance_id=?2
                      AND (EXISTS(SELECT 1 FROM questions q WHERE q.session_id=s.id
                                  AND q.run_id=s.run_id AND q.status='applying')
                        OR EXISTS(SELECT 1 FROM approvals a WHERE a.session_id=s.id
                                  AND a.run_id=s.run_id AND a.status='applying')))",
        params![target.to_string(), instance.as_str()],
        |r| r.get(0),
    )?)
}
/// `explicit`: the user wants this one sent now, whether the queue is paused or
/// it is not known what became of an earlier one.
fn blocked(
    tx: &Transaction<'_>,
    target: &PaneKey,
    instance: &InstanceId,
    explicit: bool,
) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1 AND NOT ?3)
          OR EXISTS(SELECT 1 FROM delivery_queue WHERE pane_key=?1 AND status='applying')
          OR EXISTS(SELECT 1 FROM delivery_queue
                    WHERE pane_key=?1 AND instance_id=?2 AND status='unknown' AND NOT ?3)
          OR EXISTS(SELECT 1 FROM sessions s
                    WHERE s.active=1 AND s.pane_key=?1 AND s.instance_id=?2
                      AND (EXISTS(SELECT 1 FROM questions q WHERE q.session_id=s.id
                                  AND q.run_id=s.run_id AND q.status='applying')
                        OR EXISTS(SELECT 1 FROM approvals a WHERE a.session_id=s.id
                                  AND a.run_id=s.run_id AND a.status='applying')))
          OR EXISTS(SELECT 1 FROM watchdog_dedup w
                    JOIN dispatches d USING(dispatch_id)
                    JOIN watchdog_state s USING(dispatch_id)
                    WHERE w.in_flight=1 AND NOT ?3 AND d.sender_pane_key=?1
                      AND json_extract(s.state_json,'$.sender_instance')=?2)",
        params![target.to_string(), instance.as_str(), explicit],
        |r| r.get(0),
    )?)
}

fn take(tx: &Transaction<'_>, mut item: QueueItem, now: i64) -> Result<Claim> {
    // Tells when, which outlives a restart.
    let token = Uuid::now_v7();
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
    emit(
        tx,
        "queue.applying",
        json!({"paneKey":item.target,"itemId":item.id,"instanceId":item.instance_id}),
    )?;
    item.attempt = Some(token.to_string());
    Ok(Claim { item })
}

/// What can go past the input box now, in its order.
fn direct_items(
    tx: &Transaction<'_>,
    target: &PaneKey,
    instance: &InstanceId,
    way: Direct,
) -> Result<Vec<QueueItem>> {
    if direct_blocked(tx, target, instance)? || !crate::tree::allows_delivery(tx, target, instance)?
    {
        return Ok(vec![]);
    }
    let tasks = way.tasks && !write_blocked(tx, target, instance)?;
    let mut prompts = way.prompts;
    let joins = way.joins && !way.idle;
    let items = load_items(tx, target, "queued", -1, None)?
        .into_iter()
        .filter(|item| item.instance_id == *instance)
        .filter(|item| match &item.delivery {
            Delivery::Dispatch(req) => {
                (tasks || super::is_notice_dispatch_id(&req.dispatch_id))
                    && (way.idle
                        || dispatch_decision(delivery_mode(req), GateState::Running, true)
                            == Decision::Deliver)
            }
            // The user wants this one to wait, but not the others.
            Delivery::Prompt(prompt)
                if joins && prompt.delivery_mode == PromptDeliveryMode::Queue =>
            {
                false
            }
            Delivery::Prompt(prompt) => {
                // Those behind one that has to wait, wait for it.
                prompts = prompts
                    && !is_command(&prompt.text)
                    && (way.idle
                        || joins
                        || prompt_decision(prompt.delivery_mode, GateState::Running)
                            == Decision::Deliver);
                prompts
            }
        })
        .collect();
    Ok(items)
}

fn load_items(
    tx: &Transaction<'_>,
    target: &PaneKey,
    status: &str,
    limit: i64,
    id: Option<i64>,
) -> Result<Vec<QueueItem>> {
    let mut stmt = tx.prepare(
        "SELECT q.id,q.instance_id,d.request_json,q.prompt_json,q.claim_token FROM delivery_queue q
        LEFT JOIN dispatches d USING(dispatch_id) WHERE q.pane_key=?1 AND q.status=?2
        AND (?4 IS NULL OR q.id=?4) ORDER BY q.position,q.id LIMIT ?3",
    )?;
    stmt.query(params![target.to_string(), status, limit, id])?
        .and_then(|row| -> Result<_> {
            let mut context = None;
            let delivery = match row.get::<_, Option<String>>(2)? {
                Some(raw) => Delivery::Dispatch(serde_json::from_str(&raw)?),
                None => {
                    let mut raw: serde_json::Value =
                        serde_json::from_str(&row.get::<_, String>(3)?)?;
                    if let Some(value) = raw.as_object_mut().and_then(|obj| obj.remove("context")) {
                        context = Some(serde_json::from_value(value)?);
                    }
                    Delivery::Prompt(serde_json::from_value(raw)?)
                }
            };
            Ok(QueueItem {
                id: row.get(0)?,
                instance_id: InstanceId::new(row.get::<_, String>(1)?)?,
                target: target.clone(),
                delivery,
                context,
                attempt: row.get(4)?,
            })
        })
        .collect()
}

fn instance_exited(tx: &Transaction<'_>, pane: &str, instance: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pane_instances WHERE pane_key=?1 AND instance_id=?2 AND lifecycle_state='exited')",
        [pane, instance],
        |r| r.get(0),
    )?)
}

fn settle(tx: &Transaction<'_>, item: &QueueItem, status: Status, now: i64) -> Result<()> {
    let exited = matches!(status, Status::Queued | Status::Unknown)
        && instance_exited(tx, &item.target.to_string(), item.instance_id.as_str())?;
    let effective_status = if exited && status == Status::Queued {
        Status::PaneNotFound
    } else {
        status
    };
    if let Delivery::Dispatch(req) = &item.delivery {
        let mut receipt = cached(tx, &req.dispatch_id, None)?.ok_or(Error::NotFound)?;
        receipt.status = effective_status;
        save_receipt(tx, &receipt, now)?;
    }
    if !exited && (effective_status == Status::Queued || effective_status == Status::Unknown) {
        tx.execute(
            "UPDATE delivery_queue SET status=?1,claim_token=CASE WHEN ?1='unknown' THEN claim_token END WHERE id=?2",
            params![literal(effective_status)?, item.id],
        )?;
    } else {
        tx.execute("DELETE FROM delivery_queue WHERE id=?", [item.id])?;
    }
    if matches!(item.delivery, Delivery::Prompt(_)) {
        let delivered = item
            .context
            .as_deref()
            .filter(|_| effective_status == Status::Delivered);
        sync_prompts(tx, &item.target, delivered)?;
    }
    emit(
        tx,
        "queue.status",
        json!({"paneKey":item.target,"itemId":item.id,"status":effective_status}),
    )
}

pub(crate) fn recover_applying(tx: &Transaction<'_>) -> Result<(usize, Vec<DispatchRequest>)> {
    let rows: Vec<(String, String)> = tx
        .prepare(
            "SELECT dispatch_id, request_json FROM dispatches WHERE status='applying' ORDER BY dispatch_id",
        )?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut unknown_dispatches = Vec::new();
    for (id, raw) in &rows {
        let mut receipt = cached(tx, id, None)?.ok_or(Error::NotFound)?;
        receipt.status = Status::Unknown;
        save_receipt(tx, &receipt, Utc::now().timestamp())?;
        if !id.starts_with("reply-")
            && let Ok(req) = serde_json::from_str::<DispatchRequest>(raw)
        {
            unknown_dispatches.push(req);
        }
    }
    let interrupted = tx.prepare(
        "SELECT DISTINCT pane_key FROM delivery_queue WHERE status='applying' AND dispatch_id IS NULL",
    )?.query_map([], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let count = tx.execute(
        "UPDATE delivery_queue SET status='unknown' WHERE status='applying'",
        [],
    )?;
    for key in interrupted {
        sync_prompts(tx, &key.parse()?, None)?;
    }
    if count != 0 {
        emit(tx, "queue.recovered", json!({"unknown":count}))?;
    }
    Ok((count, unknown_dispatches))
}

pub(crate) fn retire_prompts(tx: &Transaction<'_>, pane: &str, instance: &str) -> Result<()> {
    // What waits for an agent that comes back stays.
    tx.execute(
        "DELETE FROM delivery_queue WHERE pane_key=?1 AND instance_id=?2 AND dispatch_id IS NULL
         AND (status='unknown' OR status='queued' AND NOT EXISTS(
             SELECT 1 FROM persisted_agents
             WHERE pane_key=?1 AND instance_id=?2 AND pending_restore=1
         ))",
        [pane, instance],
    )?;
    tx.execute(
        "DELETE FROM paused_queues
         WHERE pane_key = ?1
           AND NOT EXISTS(
               SELECT 1 FROM pane_instances
               WHERE pane_key = ?1 AND instance_id <> ?2 AND lifecycle_state <> 'exited'
           )
           AND NOT EXISTS(
               SELECT 1 FROM persisted_agents
               WHERE pane_key = ?1 AND pending_restore = 1
           )",
        [pane, instance],
    )?;
    Ok(())
}

/// Whether the agent that this prompt was written for is still there, maybe with
/// another conversation: `move_prompts` follows it, but not to another process.
fn still_belongs(tx: &Transaction<'_>, id: i64) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_queue q JOIN sessions s
             ON s.id=q.prompt_json ->> '$.context.session_id'
             AND s.run_id=q.prompt_json ->> '$.context.run_id'
             AND s.pane_key=q.pane_key AND s.instance_id=q.instance_id
         WHERE q.id=? AND s.active=1)",
        [id],
        |r| r.get(0),
    )?)
}

/// The agent has begun another conversation. What the user has written and was
/// not delivered yet goes into that one. So does what may have been delivered,
/// if somebody finds that it was not.
pub(crate) fn move_prompts(
    tx: &Transaction<'_>,
    pane: &str,
    instance: &str,
    run: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE delivery_queue SET prompt_json=json_set(prompt_json,'$.context.run_id',?3)
         WHERE pane_key=?1 AND instance_id=?2 AND dispatch_id IS NULL
         AND status IN ('queued','applying','unknown')
         AND json_type(prompt_json,'$.context') IS NOT NULL",
        [pane, instance, run],
    )?;
    Ok(())
}

/// Nothing goes out of the queue before the user wants it to go on. False if no prompt of
/// the user is in it.
pub(crate) fn hold_prompts(tx: &Transaction<'_>, pane: &PaneKey, instance: &str) -> Result<bool> {
    let key = pane.to_string();
    let waits: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_queue WHERE pane_key=?1 AND instance_id=?2
             AND dispatch_id IS NULL AND status='queued')",
        [&key, instance],
        |r| r.get(0),
    )?;
    if waits && tx.execute("INSERT OR IGNORE INTO paused_queues VALUES(?)", [&key])? > 0 {
        emit(tx, "queue.paused", json!({"paneKey":pane,"paused":true}))?;
    }
    Ok(waits)
}

/// The prompts of the user for this launch, as the agent would have got them. They are
/// not in the queue any more.
pub(crate) fn take_prompts(
    tx: &Transaction<'_>,
    pane: &PaneKey,
    instance: &InstanceId,
) -> Result<Vec<String>> {
    let key = pane.to_string();
    let of_it = "pane_key=?1 AND instance_id=?2 AND dispatch_id IS NULL AND status='queued'";
    let texts = tx
        .prepare(&format!(
            "SELECT prompt_json ->> 'text' FROM delivery_queue WHERE {of_it} ORDER BY position,id"
        ))?
        .query_map([&key, instance.as_str()], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    if !texts.is_empty() {
        let sql = format!("DELETE FROM delivery_queue WHERE {of_it}");
        tx.execute(&sql, [&key, instance.as_str()])?;
        sync_prompts(tx, pane, None)?;
    }
    Ok(texts)
}

/// An agent that was restored has a session of its own. What the user has written
/// for the one before belongs to it now.
pub(crate) fn adopt_prompts(
    tx: &Transaction<'_>,
    pane: &PaneKey,
    instance: &str,
    session: &str,
    run: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE delivery_queue SET prompt_json=json_set(prompt_json,
             '$.context.session_id',?3,'$.context.run_id',?4)
         WHERE pane_key=?1 AND instance_id=?2 AND dispatch_id IS NULL AND status='queued'
         AND EXISTS(SELECT 1 FROM sessions s
             WHERE s.id=prompt_json ->> '$.context.session_id' AND s.instance_id<>?2)",
        params![pane.to_string(), instance, session, run],
    )?;
    sync_prompts(tx, pane, None)
}

/// Retire queued and unknown delivery_queue rows for an exited pane instance.
/// Queued dispatches transition to `pane_not_found`; unknown rows are removed
/// from the queue while keeping their dispatch status as `unknown`.
pub(crate) fn retire_exited_instance(
    tx: &Transaction<'_>,
    pane: &str,
    instance: &str,
    current_boot_id: &str,
    now: i64,
) -> Result<usize> {
    // Do not discard queued dispatches or alerts for a reboot-exited persisted
    // agent that is about to be restored (Item #22, #59 — including clean-shutdown
    // SIGTERM/eof exits from a previous boot before PersistService::reconcile_startup runs).
    let awaiting_restore: bool = tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM persisted_agents pa
            LEFT JOIN pane_instances p ON p.instance_id = pa.instance_id
            WHERE pa.instance_id = ?1
              AND pa.restore_failed = 0
              AND (
                  pa.pending_restore = 1
                  OR (
                      pa.native_session_id <> ''
                      AND (
                          p.exit_reason IN ('host_rebooted', 'reboot_restore')
                          OR (?2 <> '' AND pa.boot_id <> ?2)
                      )
                  )
              )
        )",
        params![instance, current_boot_id],
        |r| r.get(0),
    )?;
    if awaiting_restore || crate::sleep::is_of(tx, pane, instance)? {
        return Ok(0);
    }
    let rows: Vec<(i64, Option<String>, String)> = {
        let mut stmt = tx.prepare(
            "SELECT id, dispatch_id, status FROM delivery_queue
             WHERE pane_key=?1 AND instance_id=?2 AND status IN ('queued','unknown')
             ORDER BY id",
        )?;
        stmt.query_map([pane, instance], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut had_prompt = false;
    let mut retired = 0;
    for (id, dispatch_id, row_status) in rows {
        tx.execute("DELETE FROM delivery_queue WHERE id=?", [id])?;
        retired += 1;
        if dispatch_id.is_none() {
            had_prompt = true;
        }
        let event_status = if row_status == "queued" {
            if let Some(did) = dispatch_id {
                let mut receipt = cached(tx, &did, None)?.ok_or(Error::NotFound)?;
                if receipt.status == Status::Queued {
                    receipt.status = Status::PaneNotFound;
                    save_receipt(tx, &receipt, now)?;
                }
            }
            Status::PaneNotFound
        } else {
            Status::Unknown
        };
        emit(
            tx,
            "queue.status",
            json!({"paneKey": pane, "itemId": id, "status": event_status}),
        )?;
    }
    let orphaned: Vec<String> = {
        let mut stmt = tx.prepare(
            "SELECT dispatch_id FROM dispatches
             WHERE target_pane_key=?1 AND target_instance_id=?2 AND status='queued'
             ORDER BY dispatch_id",
        )?;
        stmt.query_map([pane, instance], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for did in orphaned {
        let mut receipt = cached(tx, &did, None)?.ok_or(Error::NotFound)?;
        if receipt.status == Status::Queued {
            receipt.status = Status::PaneNotFound;
            save_receipt(tx, &receipt, now)?;
            retired += 1;
        }
    }
    let still_live_or_pending: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pane_instances WHERE pane_key=?1 AND lifecycle_state<>'exited')
             OR EXISTS(SELECT 1 FROM persisted_agents WHERE pane_key=?1 AND pending_restore=1)",
        [pane],
        |r| r.get(0),
    )?;
    if !still_live_or_pending {
        tx.execute("DELETE FROM paused_queues WHERE pane_key=?", [pane])?;
    }
    if had_prompt && let Ok(key) = pane.parse::<PaneKey>() {
        sync_prompts(tx, &key, None)?;
    }
    retired += crate::watchdog::retire_exited_sender_alerts(tx, pane, instance)?;
    Ok(retired)
}

pub(crate) fn retire_exited_instances(
    tx: &Transaction<'_>,
    current_boot_id: &str,
    now: i64,
) -> Result<usize> {
    let pairs: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT DISTINCT q.pane_key, q.instance_id
             FROM delivery_queue q
             JOIN pane_instances p ON p.instance_id=q.instance_id AND p.pane_key=q.pane_key
             WHERE p.lifecycle_state='exited' AND q.status IN ('queued','unknown')
             UNION
             SELECT DISTINCT d.target_pane_key, d.target_instance_id
             FROM dispatches d
             JOIN pane_instances p ON p.instance_id=d.target_instance_id AND p.pane_key=d.target_pane_key
             WHERE p.lifecycle_state='exited' AND d.status='queued'
             ORDER BY 1, 2",
        )?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut total = 0;
    for (pane, instance) in pairs {
        total += retire_exited_instance(tx, &pane, &instance, current_boot_id, now)?;
    }
    Ok(total)
}

/// Project the physical queue in its own transaction, so a bootstrap or
/// reconnect never sees a delivered user item as still queued.
pub(super) fn sync_prompts(
    tx: &Transaction<'_>,
    target: &PaneKey,
    delivered: Option<&PromptContext>,
) -> Result<()> {
    let pane = target.to_string();
    let Some((instance, run, raw)) = tx
        .query_row(
            "SELECT instance_id,run_id,session_json FROM sessions WHERE active=1 AND pane_key=?",
            [&pane],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(());
    };
    let mut session: AgentSession = serde_json::from_str(&raw)?;
    let paused = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?)",
        [&pane],
        |r| r.get::<_, bool>(0),
    )?;
    let mut stmt = tx.prepare(
        "SELECT id,coalesce(prompt_json ->> '$.context.item.text',prompt_json ->> 'text'),created_at,
         prompt_json ->> '$.context.item.id',prompt_json -> '$.context.item.attachments'
         FROM delivery_queue WHERE pane_key=? AND instance_id=? AND dispatch_id IS NULL
         AND status IN ('queued','applying') ORDER BY position,id",
    )?;
    let queue = stmt
        .query([&pane, &instance])?
        .and_then(|r| -> Result<_> {
            Ok(QueuedPrompt {
                id: r.get::<_, i64>(0)?.to_string(),
                text: r.get(1)?,
                created_at: chrono::DateTime::from_timestamp(r.get(2)?, 0)
                    .ok_or(Error::Invalid("queue time"))?,
                message_id: r.get(3)?,
                attachments: match r.get::<_, Option<String>>(4)? {
                    Some(raw) => serde_json::from_str(&raw)?,
                    None => vec![],
                },
                waits_for: None,
                takes_draft: false,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if let Some(context) = delivered.filter(|c| c.session_id == session.id) {
        let mut item = context.item.clone();
        item.ts = Utc::now();
        crate::TimelineService::insert(tx, &session.id, &item)?;
        // A command such as `/new` may have begun another conversation already.
        if context.run_id == run && session.status != SessionStatus::Waiting {
            // Most commands begin no turn, and then nothing reports an end. The
            // agent tells if this one did.
            if !is_command(&item.text) {
                session.status = SessionStatus::Running;
                session.preview = item.text;
            }
        }
    } else if queue == session.queue && paused == session.queue_paused {
        return Ok(());
    }
    session.queue = queue;
    session.queue_paused = paused;
    session.updated_at = Utc::now();
    tx.execute(
        "UPDATE sessions SET session_json=? WHERE id=?",
        params![serde_json::to_string(&session)?, session.id],
    )?;
    crate::session::emit_upsert(tx, &session)
}
