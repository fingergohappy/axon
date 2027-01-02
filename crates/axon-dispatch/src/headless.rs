//! Durable state of headless workers. A worker owns no process between turns:
//! its identity is the provider session plus the launch settings kept here.
//! Each accepted dispatch is one turn, and turns of a worker never overlap.
use std::{collections::BTreeMap, str::FromStr};

use axon_proto::{
    address::{ChannelId, InstanceId, PaneKey},
    auth::sha256_hex,
    headless::{WorkerState, WorkerSummary},
    v1::ProviderId,
    v2::{DispatchDeliveryMode, DispatchReceipt, DispatchRequest, DispatchStatus as Status},
};
use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Error, Result, Store,
    channel::sections,
    dispatch::{cached, insert, is_notice_dispatch_id, save_receipt},
};

/// A stopped worker stays listed for a while, an unused one much longer:
/// removing it gives up the session that a follow-up would resume.
pub const STOPPED_RETENTION_SECS: i64 = 7 * 24 * 60 * 60;
pub const IDLE_RETENTION_SECS: i64 = 30 * 24 * 60 * 60;

pub(crate) const SCHEMA: &str = "
CREATE TABLE headless_workers (
    worker_key TEXT PRIMARY KEY NOT NULL, instance_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL, profile_name TEXT,
    launch_env_json TEXT NOT NULL DEFAULT '{}', cwd TEXT NOT NULL,
    parent_pane_key TEXT, channel_id TEXT NOT NULL,
    fed_sections INTEGER NOT NULL DEFAULT 0, fed_digest TEXT NOT NULL DEFAULT '',
    provider_session_id TEXT,
    state TEXT NOT NULL DEFAULT 'starting' CHECK(state IN
        ('starting','running','idle_cold','waiting_lead','promoted','stopped','failed')),
    permission_profile TEXT NOT NULL DEFAULT 'bypass', model TEXT, effort TEXT,
    recent_steps_json TEXT NOT NULL DEFAULT '[]', last_error TEXT NOT NULL DEFAULT '',
    promoted_pane_key TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
) STRICT;
CREATE TABLE headless_turns (
    id INTEGER PRIMARY KEY AUTOINCREMENT, dispatch_id TEXT NOT NULL UNIQUE,
    worker_key TEXT NOT NULL REFERENCES headless_workers(worker_key) ON DELETE CASCADE,
    request_json TEXT NOT NULL, document TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued' CHECK(status IN ('queued','running','finished')),
    pid INTEGER, start_time INTEGER, boot_id TEXT, read_offset INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL, started_at INTEGER, finished_at INTEGER
) STRICT;
CREATE INDEX headless_turn_order ON headless_turns(status,id);
CREATE UNIQUE INDEX one_headless_turn ON headless_turns(worker_key) WHERE status='running';
";

#[derive(Debug, Clone)]
pub struct NewWorker {
    pub provider: ProviderId,
    pub profile: Option<String>,
    /// Already expanded and checked against the provider's whitelist.
    pub env: BTreeMap<String, String>,
    pub cwd: String,
    pub channel_id: ChannelId,
    pub name: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub parent: Option<PaneKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub summary: WorkerSummary,
    pub instance_id: InstanceId,
    pub env: BTreeMap<String, String>,
    /// Document sections the provider session has already seen.
    pub fed_sections: usize,
    /// Of those sections, to notice when they were edited.
    pub fed_digest: String,
    pub steps_json: String,
}

/// The process of a turn. Its start time guards against PID reuse and the
/// boot ID against a reboot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnProcess {
    pub pid: u32,
    pub start_time: u64,
    pub boot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Turn {
    pub request: DispatchRequest,
    /// The whole channel as it was when this dispatch arrived. Text appended
    /// later belongs to a later dispatch.
    pub document: String,
    /// None if the daemon went away before it could record the launch.
    pub process: Option<TurnProcess>,
    pub read_offset: u64,
    pub started_at: i64,
}

#[derive(Debug, Clone)]
pub struct TurnOutcome {
    pub state: WorkerState,
    pub error: String,
    /// Set once the provider session holds this turn, so the next one can
    /// resume it.
    pub session_id: Option<String>,
    /// The turn went well, so its text need not be sent again. After a failure
    /// a repeated paragraph costs less than one the worker never saw.
    pub fed: bool,
    pub steps_json: String,
}

#[derive(Clone)]
pub struct HeadlessService(Store);

fn literal(value: impl Serialize) -> Result<String> {
    serde_json::to_value(value)?
        .as_str()
        .map(str::to_owned)
        .ok_or(Error::Invalid("enum literal"))
}

fn unliteral<T: DeserializeOwned>(value: String) -> Result<T> {
    Ok(serde_json::from_value(value.into())?)
}

fn parse<T: FromStr>(value: Option<String>) -> Result<Option<T>>
where
    Error: From<T::Err>,
{
    Ok(value.map(|text| text.parse()).transpose()?)
}

fn time(seconds: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp(seconds, 0).ok_or(Error::Invalid("worker time"))
}

/// What there is to list: the steps of all workers are several megabytes.
const SUMMARY: &str = "SELECT worker_key,name,provider,profile_name,cwd,channel_id,state,
    parent_pane_key,provider_session_id,model,effort,last_error,created_at,updated_at,
    (SELECT count(*) FROM headless_turns t
     WHERE t.worker_key=headless_workers.worker_key AND t.status='queued')";
const REST: &str = "instance_id,launch_env_json,fed_sections,recent_steps_json,fed_digest";

fn summary(row: &Row<'_>) -> Result<WorkerSummary> {
    Ok(WorkerSummary {
        worker_key: row.get::<_, String>(0)?.parse()?,
        name: row.get(1)?,
        provider: unliteral(row.get(2)?)?,
        profile: row.get(3)?,
        cwd: row.get(4)?,
        channel_id: row.get::<_, String>(5)?.parse()?,
        state: unliteral(row.get(6)?)?,
        parent_pane_key: parse(row.get(7)?)?,
        provider_session_id: row.get(8)?,
        model: row.get(9)?,
        effort: row.get(10)?,
        last_error: row.get(11)?,
        created_at: time(row.get(12)?)?,
        updated_at: time(row.get(13)?)?,
        queued: row.get(14)?,
    })
}

fn worker(row: &Row<'_>) -> Result<Worker> {
    Ok(Worker {
        summary: summary(row)?,
        instance_id: row.get::<_, String>(15)?.parse()?,
        env: serde_json::from_str(&row.get::<_, String>(16)?)?,
        fed_sections: row.get(17)?,
        fed_digest: row.get(19)?,
        steps_json: row.get(18)?,
    })
}

fn load(tx: &Transaction<'_>, key: &str) -> Result<Worker> {
    tx.prepare_cached(&format!(
        "{SUMMARY},{REST} FROM headless_workers WHERE worker_key=?"
    ))?
    .query([key])?
    .and_then(worker)
    .next()
    .ok_or(Error::NotFound)?
}

const TURN: &str = "SELECT worker_key,request_json,document,pid,start_time,boot_id,read_offset,
    coalesce(started_at,0) FROM headless_turns";

fn turn(row: &Row<'_>) -> Result<(String, Turn)> {
    let process = match (row.get(3)?, row.get::<_, Option<i64>>(4)?, row.get(5)?) {
        (Some(pid), Some(start_time), Some(boot_id)) => Some(TurnProcess {
            pid,
            start_time: start_time as u64,
            boot_id,
        }),
        _ => None,
    };
    Ok((
        row.get(0)?,
        Turn {
            request: serde_json::from_str(&row.get::<_, String>(1)?)?,
            document: row.get(2)?,
            process,
            read_offset: row.get::<_, i64>(6)? as u64,
            started_at: row.get(7)?,
        },
    ))
}

impl HeadlessService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    pub fn create(&self, new: &NewWorker) -> Result<Worker> {
        let key = PaneKey::fresh_worker(self.0.owner())?.to_string();
        let now = Utc::now().timestamp();
        self.0.write(|tx| {
            tx.execute(
                "INSERT INTO headless_workers(worker_key,instance_id,name,provider,profile_name,
                 launch_env_json,cwd,parent_pane_key,channel_id,model,effort,created_at,updated_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12)",
                params![
                    key,
                    InstanceId::fresh().as_str(),
                    new.name,
                    literal(new.provider)?,
                    new.profile,
                    serde_json::to_string(&new.env)?,
                    new.cwd,
                    new.parent.as_ref().map(ToString::to_string),
                    new.channel_id.to_string(),
                    new.model,
                    new.effort,
                    now
                ],
            )?;
            load(tx, &key)
        })
    }

    pub fn get(&self, key: &PaneKey) -> Result<Worker> {
        self.0.read(|tx| load(tx, &key.to_string()))
    }

    /// Newest first.
    pub fn list(&self) -> Result<Vec<WorkerSummary>> {
        self.0.read(|tx| {
            let newest = "FROM headless_workers ORDER BY created_at DESC,rowid DESC";
            tx.prepare_cached(&format!("{SUMMARY} {newest}"))?
                .query([])?
                .and_then(summary)
                .collect()
        })
    }

    /// Everything that can reject a dispatch before its document is fetched.
    /// Some means that this exact request was accepted earlier.
    pub fn check(&self, req: &DispatchRequest) -> Result<Option<DispatchReceipt>> {
        let fingerprint = sha256_hex(serde_json::to_string(req)?);
        self.0.read(|tx| accept(tx, req, &fingerprint))
    }

    /// Queue one turn. `document` is the complete channel text.
    pub fn submit(&self, req: &DispatchRequest, document: &str) -> Result<DispatchReceipt> {
        req.validate_for_peer()?;
        if req.target.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        let raw = serde_json::to_string(req)?;
        let fingerprint = sha256_hex(&raw);
        self.0.write(|tx| {
            if let Some(receipt) = accept(tx, req, &fingerprint)? {
                return Ok(receipt);
            }
            let now = Utc::now().timestamp();
            let key = req.target.to_string();
            let receipt = DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                status: Status::Queued,
                target_instance_id: Some(load(tx, &key)?.instance_id),
                target_gate: None,
                moves: 0,
            };
            insert(tx, req, &raw, &fingerprint, &receipt, now)?;
            tx.execute(
                "INSERT INTO headless_turns(dispatch_id,worker_key,request_json,document,created_at)
                 VALUES(?,?,?,?,?)",
                params![req.dispatch_id, key, raw, document, now],
            )?;
            tx.execute(
                "UPDATE headless_workers SET updated_at=? WHERE worker_key=?",
                params![now, key],
            )?;
            Ok(receipt)
        })
    }

    /// Claim the turns that may start now, oldest first. A worker runs one
    /// turn at a time, and so does a provider session, whoever refers to it.
    pub fn claim(&self, capacity: usize) -> Result<Vec<(Worker, Turn)>> {
        self.0.write(|tx| {
            let running: usize = tx.query_row(
                "SELECT count(*) FROM headless_turns WHERE status='running'",
                [],
                |r| r.get(0),
            )?;
            let mut claimed = Vec::new();
            while running + claimed.len() < capacity {
                let next: Option<(String, i64)> = tx
                    .query_row(
                        "SELECT w.worker_key,t.id
                         FROM headless_turns t JOIN headless_workers w USING(worker_key)
                         WHERE t.status='queued' AND w.state NOT IN ('stopped','promoted')
                           AND NOT EXISTS (
                             SELECT 1 FROM headless_turns r
                             JOIN headless_workers o ON o.worker_key=r.worker_key
                             WHERE r.status='running' AND (o.worker_key=w.worker_key
                               OR (o.provider=w.provider AND o.launch_env_json=w.launch_env_json
                                   AND o.provider_session_id=w.provider_session_id)))
                         ORDER BY t.id LIMIT 1",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                let Some((key, id)) = next else { break };
                let now = Utc::now().timestamp();
                tx.execute(
                    "UPDATE headless_turns SET status='running',started_at=? WHERE id=?",
                    params![now, id],
                )?;
                tx.execute(
                    "UPDATE headless_workers SET state='running',last_error='',updated_at=?
                     WHERE worker_key=?",
                    params![now, key],
                )?;
                let (_, turn) = tx.query_row_and_then(&format!("{TURN} WHERE id=?"), [id], turn)?;
                claimed.push((load(tx, &key)?, turn));
            }
            Ok(claimed)
        })
    }

    /// Turns a previous daemon left behind. Their processes may still run.
    pub fn running(&self) -> Result<Vec<(Worker, Turn)>> {
        self.0.read(|tx| {
            tx.prepare(&format!("{TURN} WHERE status='running' ORDER BY id"))?
                .query([])?
                .and_then(|row| {
                    let (key, turn) = turn(row)?;
                    Ok((load(tx, &key)?, turn))
                })
                .collect()
        })
    }

    /// The launch succeeded, so the dispatch counts as delivered.
    pub fn started(&self, dispatch_id: &str, process: &TurnProcess) -> Result<()> {
        self.0.write(|tx| {
            if tx.execute(
                "UPDATE headless_turns SET pid=?,start_time=?,boot_id=?
                 WHERE dispatch_id=? AND status='running'",
                params![
                    process.pid,
                    process.start_time as i64,
                    process.boot_id,
                    dispatch_id
                ],
            )? == 0
            {
                return Err(Error::Conflict("turn is not running"));
            }
            deliver(tx, dispatch_id)
        })
    }

    /// A launch that failed was still accepted, and its report can only be
    /// matched to a delivered dispatch.
    pub fn delivered(&self, dispatch_id: &str) -> Result<()> {
        self.0.write(|tx| deliver(tx, dispatch_id))
    }

    /// Steps and the offset they cover change together, so a restarted daemon
    /// neither repeats nor loses one.
    pub fn progress(&self, dispatch_id: &str, read_offset: u64, steps_json: &str) -> Result<()> {
        self.0.write(|tx| {
            tx.execute(
                "UPDATE headless_turns SET read_offset=? WHERE dispatch_id=? AND status='running'",
                params![read_offset as i64, dispatch_id],
            )?;
            tx.execute(
                "UPDATE headless_workers SET recent_steps_json=?,updated_at=unixepoch()
                 WHERE worker_key=(SELECT worker_key FROM headless_turns WHERE dispatch_id=?)",
                params![steps_json, dispatch_id],
            )?;
            Ok(())
        })
    }

    /// The first line of a report the worker filed on its own.
    pub fn own_report(&self, dispatch_id: &str) -> Result<Option<String>> {
        self.0.read(|tx| {
            Ok(tx
                .query_row(
                    "SELECT headline FROM reply_outbox
                     WHERE json_extract(report_json,'$.dispatchId')=? AND status<>'failed'
                     ORDER BY id DESC LIMIT 1",
                    [dispatch_id],
                    |r| r.get(0),
                )
                .optional()?)
        })
    }

    pub fn finish(&self, dispatch_id: &str, outcome: &TurnOutcome) -> Result<()> {
        self.0.write(|tx| {
            let row: Option<(String, String)> = tx
                .query_row(
                    "SELECT worker_key,document FROM headless_turns
                     WHERE dispatch_id=? AND status='running'",
                    [dispatch_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let Some((key, document)) = row else {
                return Ok(());
            };
            let parts = sections(&document);
            let now = Utc::now().timestamp();
            tx.execute(
                "UPDATE headless_turns SET status='finished',document='',finished_at=?
                 WHERE dispatch_id=?",
                params![now, dispatch_id],
            )?;
            tx.execute(
                "UPDATE headless_workers SET last_error=?2,recent_steps_json=?3,updated_at=?4,
                   state=CASE WHEN state IN ('stopped','promoted') THEN state ELSE ?5 END,
                   provider_session_id=coalesce(?6,provider_session_id),
                   fed_sections=CASE WHEN ?7 THEN ?8 ELSE fed_sections END,
                   fed_digest=CASE WHEN ?7 THEN ?9 ELSE fed_digest END
                 WHERE worker_key=?1",
                params![
                    key,
                    outcome.error,
                    outcome.steps_json,
                    now,
                    outcome.state.as_str(),
                    outcome.session_id,
                    outcome.fed,
                    parts.len(),
                    fed_digest(&parts)
                ],
            )?;
            Ok(())
        })
    }

    /// Accept no more work and drop what has not started. Returns the turn
    /// whose process is still to be ended.
    pub fn stop(&self, key: &PaneKey) -> Result<Option<String>> {
        let key = key.to_string();
        self.0.write(|tx| {
            load(tx, &key)?;
            let now = Utc::now().timestamp();
            tx.execute(
                "UPDATE headless_workers SET state='stopped',updated_at=? WHERE worker_key=?",
                params![now, key],
            )?;
            let queued: Vec<String> = tx
                .prepare(
                    "UPDATE headless_turns SET status='finished',document='',finished_at=?
                     WHERE worker_key=? AND status='queued' RETURNING dispatch_id",
                )?
                .query_map(params![now, key], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            for id in queued {
                if let Some(mut receipt) = cached(tx, &id, None)? {
                    receipt.status = Status::PaneNotFound;
                    save_receipt(tx, &receipt, now)?;
                }
            }
            Ok(tx
                .query_row(
                    "SELECT dispatch_id FROM headless_turns
                     WHERE worker_key=? AND status='running'",
                    [&key],
                    |r| r.get(0),
                )
                .optional()?)
        })
    }

    /// Returns the removed workers so that their output files can go too.
    pub fn prune(&self, now: i64) -> Result<Vec<PaneKey>> {
        self.0.write(|tx| {
            tx.prepare(
                "DELETE FROM headless_workers
                 WHERE updated_at<=CASE WHEN state='stopped' THEN ?1 ELSE ?2 END
                   AND NOT EXISTS (SELECT 1 FROM headless_turns t
                     WHERE t.worker_key=headless_workers.worker_key AND t.status<>'finished')
                 RETURNING worker_key",
            )?
            .query(params![
                now - STOPPED_RETENTION_SECS,
                now - IDLE_RETENTION_SECS
            ])?
            .and_then(|row| Ok(row.get::<_, String>(0)?.parse()?))
            .collect()
        })
    }
}

fn accept(
    tx: &Transaction<'_>,
    req: &DispatchRequest,
    fingerprint: &str,
) -> Result<Option<DispatchReceipt>> {
    if let Some(receipt) = cached(tx, &req.dispatch_id, Some(fingerprint))? {
        return Ok(Some(receipt));
    }
    if matches!(
        req.delivery_mode,
        DispatchDeliveryMode::CutIn | DispatchDeliveryMode::Interrupt
    ) {
        return Err(Error::Invalid(
            "a headless worker cannot be cut into or interrupted; dispatch normally to queue the next turn",
        ));
    }
    if is_notice_dispatch_id(&req.dispatch_id) {
        return Err(Error::Invalid("a headless worker takes no notices"));
    }
    let worker = load(tx, &req.target.to_string())?;
    if !worker.summary.state.accepts_work() {
        return Err(Error::Conflict("this headless worker is stopped"));
    }
    if req.channel_id.as_ref() != Some(&worker.summary.channel_id) {
        return Err(Error::Conflict(
            "this headless worker serves another channel document; spawn a new worker for this one",
        ));
    }
    Ok(None)
}

/// Blank lines at the end do not count: an append adds one.
pub fn fed_digest(parts: &[&str]) -> String {
    sha256_hex(parts.concat().trim_end())
}

fn deliver(tx: &Transaction<'_>, dispatch_id: &str) -> Result<()> {
    let mut receipt = cached(tx, dispatch_id, None)?.ok_or(Error::NotFound)?;
    if receipt.status != Status::Delivered {
        receipt.status = Status::Delivered;
        save_receipt(tx, &receipt, Utc::now().timestamp())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
