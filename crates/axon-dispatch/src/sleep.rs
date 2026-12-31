//! Agents whose process has been ended to free its memory, while their pane stays.
//!
//! The leaf stays in its window without a launch of its own. The row here says what
//! to start again, and what the terminal showed last. Checking that nothing is under
//! way and noting the row are one transaction, so a message is either seen by the
//! check or finds the row, and then wakes the agent.
use std::collections::BTreeMap;

use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::ProviderId,
    v2::{PaneLifecycleState, ShimExitRecord},
};
use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    Error, Result, Store, emit,
    persist::parse_provider,
    tree::{self, PaneInstance},
};

/// Not a migration: an older version does not know of it, and shows the other panes.
pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sleeping_agents (
    pane_key TEXT PRIMARY KEY NOT NULL,
    pane_id TEXT NOT NULL,
    window_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('ending','asleep','waking','failed')),
    provider TEXT NOT NULL,
    native_session_id TEXT NOT NULL,
    cwd TEXT NOT NULL,
    launch_json TEXT NOT NULL,
    screen TEXT NOT NULL,
    cols INTEGER NOT NULL,
    rows INTEGER NOT NULL,
    error TEXT NOT NULL DEFAULT '',
    slept_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS pane_use (
    pane_key TEXT PRIMARY KEY NOT NULL,
    used_at INTEGER NOT NULL
) STRICT;";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SleepState {
    /// It was asked to end. Until its end is recorded it may still be there.
    Ending,
    Asleep,
    /// A new launch is under way, and has not come as far as its input box.
    Waking,
    /// The last try to wake it did not work. Only somebody who asks starts another.
    Failed,
}

impl SleepState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ending => "ending",
            Self::Asleep => "asleep",
            Self::Waking => "waking",
            Self::Failed => "failed",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        Ok(match raw {
            "ending" => Self::Ending,
            "asleep" => Self::Asleep,
            "waking" => Self::Waking,
            "failed" => Self::Failed,
            _ => return Err(Error::Invalid("sleep state")),
        })
    }
}

/// How to start it again with the conversation that it had.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Launch {
    pub argv: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sleeper {
    pub pane_key: PaneKey,
    pub window_id: String,
    /// The launch that has ended, or the one that is under way.
    pub instance_id: String,
    pub state: SleepState,
    pub provider: ProviderId,
    pub native_session_id: String,
    pub cwd: String,
    pub launch: Launch,
    /// What the terminal showed last, with its colours.
    pub screen: String,
    pub cols: u16,
    pub rows: u16,
    pub error: String,
    pub slept_at: i64,
}

/// Why an agent has to stay awake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Awake {
    #[error("no agent is known in this pane")]
    NoAgent,
    #[error("the agent works or waits for an answer")]
    Busy,
    #[error("a background task or a subagent is still running")]
    Task,
    #[error("a request waits for an answer")]
    Request,
    #[error("messages wait for the agent")]
    Queue,
    #[error("a dispatched task is still open")]
    Dispatch,
    #[error("its conversation is not known, so it could not go on with it")]
    Conversation,
    #[error("something has changed in the meantime")]
    Changed,
}

/// What was true when everything outside of the database was looked at.
#[derive(Debug, Clone)]
pub struct Bedtime {
    pub pane: PaneInstance,
    pub session_id: String,
    pub run_id: String,
    pub launch: Launch,
    pub screen: String,
    pub cols: u16,
    pub rows: u16,
}

#[derive(Clone)]
pub struct SleepService(Store);

impl SleepService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    pub fn get(&self, key: &PaneKey) -> Result<Option<Sleeper>> {
        self.0.read(|tx| load(tx, key))
    }

    pub fn list(&self) -> Result<Vec<Sleeper>> {
        self.0.read(list)
    }

    /// What in the database keeps this launch awake.
    pub fn keeps_awake(&self, pane: &PaneInstance) -> Result<Option<Awake>> {
        self.0.read(|tx| keeps_awake(tx, pane))
    }

    /// Note that it is about to end, unless something is under way. From here on a
    /// message for it waits until it has been woken.
    pub fn begin(&self, bed: &Bedtime, now: i64) -> Result<std::result::Result<Sleeper, Awake>> {
        self.0.write(|tx| {
            let pane = &bed.pane;
            if load(tx, &pane.pane_key)?.is_some() {
                return Ok(Err(Awake::Changed));
            }
            if let Some(why) = keeps_awake(tx, pane)? {
                return Ok(Err(why));
            }
            let (id, run, native, provider, cwd): (String, String, String, String, String) = tx
                .query_row(
                    "SELECT id,run_id,native_session_id,session_json ->> '$.provider',
                            session_json ->> '$.cwd'
                     FROM sessions WHERE active=1 AND pane_key=?1 AND instance_id=?2",
                    params![pane.pane_key.to_string(), pane.instance_id.as_str()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?;
            if id != bed.session_id || run != bed.run_id {
                return Ok(Err(Awake::Changed));
            }
            tx.execute(
                "INSERT INTO sleeping_agents(pane_key,pane_id,window_id,instance_id,state,provider,
                     native_session_id,cwd,launch_json,screen,cols,rows,slept_at,updated_at)
                 VALUES(?1,?2,?3,?4,'ending',?5,?6,?7,?8,?9,?10,?11,?12,?12)",
                params![
                    pane.pane_key.to_string(),
                    pane.pane_key.pane_id(),
                    pane.window_id,
                    pane.instance_id.as_str(),
                    provider,
                    native,
                    cwd,
                    serde_json::to_string(&bed.launch)?,
                    bed.screen,
                    bed.cols,
                    bed.rows,
                    now
                ],
            )?;
            let row = load(tx, &pane.pane_key)?.ok_or(Error::NotFound)?;
            Ok(Ok(row))
        })
    }

    /// It has not been asked to end after all, and goes on as before.
    pub fn stay(&self, key: &PaneKey, instance: &InstanceId) -> Result<bool> {
        self.0.write(|tx| {
            let n = tx.execute(
                "DELETE FROM sleeping_agents WHERE pane_key=?1 AND instance_id=?2 AND state='ending'",
                params![key.to_string(), instance.as_str()],
            )?;
            Ok(n > 0)
        })
    }

    /// Reserve a new launch in the same place. The conversation, what waits for it
    /// and its record for a restart of the machine belong to that one from now on.
    /// None if there is nothing to wake, or somebody else does it already.
    pub fn wake(&self, key: &PaneKey) -> Result<Option<(Sleeper, PaneInstance)>> {
        self.0.write(|tx| {
            let Some(mut row) = load(tx, key)? else {
                return Ok(None);
            };
            if !matches!(row.state, SleepState::Asleep | SleepState::Failed) {
                return Ok(None);
            }
            let pane = tree::reserve_again(tx, key, &row.window_id)?;
            let (old, new) = (row.instance_id.clone(), pane.instance_id.as_str());
            let name = key.to_string();
            // Without a process: the new one is no other agent.
            tx.execute(
                "UPDATE sessions SET instance_id=?3,process='',hook_at=NULL
                 WHERE pane_key=?1 AND instance_id=?2 AND active=1",
                params![name, old, new],
            )?;
            tx.execute(
                "UPDATE delivery_queue SET instance_id=?3 WHERE pane_key=?1 AND instance_id=?2",
                params![name, old, new],
            )?;
            let waiting: Vec<(String, String)> = tx
                .prepare(
                    "SELECT dispatch_id,receipt_json FROM dispatches
                     WHERE target_pane_key=?1 AND target_instance_id=?2 AND watch_closed=0",
                )?
                .query_map([&name, &old], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            for (id, raw) in waiting {
                let mut receipt: serde_json::Value = serde_json::from_str(&raw)?;
                receipt["targetInstanceId"] = json!(new);
                tx.execute(
                    "UPDATE dispatches SET target_instance_id=?2,receipt_json=?3,
                     updated_at=unixepoch() WHERE dispatch_id=?1",
                    params![id, new, receipt.to_string()],
                )?;
            }
            tx.execute(
                "UPDATE persisted_agents SET instance_id=?3,boot_id='',updated_at=unixepoch()
                 WHERE pane_key=?1 AND instance_id=?2",
                params![name, old, new],
            )?;
            set_state(tx, key, SleepState::Waking, Some(new), "")?;
            row.state = SleepState::Waking;
            row.instance_id = new.to_owned();
            row.error.clear();
            Ok(Some((row, pane)))
        })
    }

    /// It has come as far as its input box.
    pub fn is_up(&self, key: &PaneKey, instance: &InstanceId) -> Result<bool> {
        self.0.write(|tx| {
            let gone = tx.execute(
                "DELETE FROM sleeping_agents WHERE pane_key=?1 AND instance_id=?2 AND state='waking'",
                params![key.to_string(), instance.as_str()],
            )?;
            if gone > 0 {
                used(tx, key, chrono::Utc::now().timestamp())?;
                tell(tx, key, None, "")?;
            }
            Ok(gone > 0)
        })
    }

    /// Whether anything waits for one that sleeps. Not for one that has failed:
    /// that would try again for ever.
    pub fn wanted(&self) -> Result<Vec<PaneKey>> {
        self.0.read(|tx| {
            tx.prepare_cached(
                "SELECT s.pane_key FROM sleeping_agents s WHERE s.state='asleep' AND EXISTS(
                     SELECT 1 FROM delivery_queue q WHERE q.pane_key=s.pane_key AND q.status='queued')",
            )?
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|key| Ok(key?.parse()?))
            .collect()
        })
    }

    /// Note that somebody looked at the pane, or that something was written there.
    pub fn note_use(&self, keys: &[PaneKey], now: i64) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        self.0
            .write(|tx| keys.iter().try_for_each(|key| used(tx, key, now)))
    }

    /// When each pane was last used, as far as anybody has noted it.
    pub fn last_use(&self) -> Result<BTreeMap<String, i64>> {
        self.0.read(|tx| {
            Ok(tx
                .prepare_cached("SELECT pane_key,used_at FROM pane_use")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Forget the use of panes that are gone.
    pub fn prune(&self) -> Result<usize> {
        self.0.write(|tx| {
            Ok(tx.execute(
                "DELETE FROM pane_use WHERE pane_key NOT IN
                 (SELECT pane_key FROM pane_instances WHERE lifecycle_state<>'exited'
                  UNION SELECT pane_key FROM sleeping_agents)",
                [],
            )?)
        })
    }
}

fn used(tx: &Transaction<'_>, key: &PaneKey, now: i64) -> Result<()> {
    tx.prepare_cached(
        "INSERT INTO pane_use VALUES(?1,?2)
         ON CONFLICT(pane_key) DO UPDATE SET used_at=max(used_at,excluded.used_at)",
    )?
    .execute(params![key.to_string(), now])?;
    Ok(())
}

fn row(r: &Row<'_>) -> Result<Sleeper> {
    Ok(Sleeper {
        pane_key: r.get::<_, String>("pane_key")?.parse()?,
        window_id: r.get("window_id")?,
        instance_id: r.get("instance_id")?,
        state: SleepState::parse(&r.get::<_, String>("state")?)?,
        provider: parse_provider(&r.get::<_, String>("provider")?)?,
        native_session_id: r.get("native_session_id")?,
        cwd: r.get("cwd")?,
        launch: serde_json::from_str(&r.get::<_, String>("launch_json")?)?,
        screen: r.get("screen")?,
        cols: r.get("cols")?,
        rows: r.get("rows")?,
        error: r.get("error")?,
        slept_at: r.get("slept_at")?,
    })
}

pub(crate) fn load(tx: &Transaction<'_>, key: &PaneKey) -> Result<Option<Sleeper>> {
    let mut stmt = tx.prepare_cached("SELECT * FROM sleeping_agents WHERE pane_key=?")?;
    let mut rows = stmt.query([key.to_string()])?;
    rows.next()?.map(row).transpose()
}

pub(crate) fn list(tx: &Transaction<'_>) -> Result<Vec<Sleeper>> {
    let mut stmt = tx.prepare_cached("SELECT * FROM sleeping_agents ORDER BY pane_key")?;
    let mut rows = stmt.query([])?;
    let mut all = Vec::new();
    while let Some(next) = rows.next()? {
        all.push(row(next)?);
    }
    Ok(all)
}

fn keeps_awake(tx: &Transaction<'_>, pane: &PaneInstance) -> Result<Option<Awake>> {
    let key = pane.pane_key.to_string();
    let instance = pane.instance_id.as_str();
    let is_live: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pane_instances
                       WHERE instance_id=?1 AND pane_key=?2 AND lifecycle_state='live')",
        params![instance, key],
        |r| r.get(0),
    )?;
    if !is_live {
        return Ok(Some(Awake::Changed));
    }
    let session: Option<(String, String, String, bool, bool, bool)> = tx
        .query_row(
            "SELECT id,run_id,native_session_id,state_known,
                 session_json ->> '$.status'='idle' AND deferred_done_at IS NULL,
                 EXISTS(SELECT 1 FROM json_each(session_json,'$.backgroundTasks')
                        WHERE value ->> '$.status'='running')
             FROM sessions WHERE active=1 AND pane_key=?1 AND instance_id=?2",
            [&key, instance],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;
    let Some((id, run, native, state_known, is_idle, has_tasks)) = session else {
        return Ok(Some(Awake::NoAgent));
    };
    if native.is_empty() {
        return Ok(Some(Awake::Conversation));
    }
    // Without a report, idle is only a guess.
    if !state_known || !is_idle {
        return Ok(Some(Awake::Busy));
    }
    if has_tasks {
        return Ok(Some(Awake::Task));
    }
    let asks: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM approvals WHERE session_id=?1 AND run_id=?2
                       AND status IN ('pending','applying'))
             OR EXISTS(SELECT 1 FROM questions WHERE session_id=?1 AND run_id=?2
                       AND status IN ('pending','applying'))
             OR EXISTS(SELECT 1 FROM referrals WHERE session_id=?1 AND state<>'ended')",
        [&id, &run],
        |r| r.get(0),
    )?;
    if asks {
        return Ok(Some(Awake::Request));
    }
    let waits: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_queue WHERE pane_key=?1)
             OR EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)
             OR EXISTS(SELECT 1 FROM reply_outbox
                       WHERE notify_pane_key=?1 AND status='pending_owner')",
        [&key],
        |r| r.get(0),
    )?;
    if waits {
        return Ok(Some(Awake::Queue));
    }
    // Its own tasks, and those that it has given to others and waits for.
    let is_open: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM dispatches
                       WHERE (target_pane_key=?1 OR sender_pane_key=?1) AND watch_closed=0
                         AND status IN ('queued','applying','delivered','unknown','peer_offline'))
             OR EXISTS(SELECT 1 FROM headless_workers w JOIN headless_turns t USING(worker_key)
                       WHERE w.parent_pane_key=?1 AND t.status<>'finished')",
        [&key],
        |r| r.get(0),
    )?;
    Ok(is_open.then_some(Awake::Dispatch))
}

fn tell(
    tx: &Transaction<'_>,
    key: &PaneKey,
    state: Option<SleepState>,
    error: &str,
) -> Result<()> {
    emit(
        tx,
        "pane.sleep",
        json!({"paneKey":key,"sleep":state,"error":error}),
    )
}

fn set_state(
    tx: &Transaction<'_>,
    key: &PaneKey,
    state: SleepState,
    instance: Option<&str>,
    error: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE sleeping_agents SET state=?2,instance_id=coalesce(?3,instance_id),error=?4,
         updated_at=unixepoch() WHERE pane_key=?1",
        params![key.to_string(), state.as_str(), instance, error],
    )?;
    tell(tx, key, Some(state), error)
}

/// The end of a launch that was put to sleep, or that did not come up again. True if
/// its pane stays.
pub(crate) fn accept_end(
    tx: &Transaction<'_>,
    pane: &PaneInstance,
    exit: &ShimExitRecord,
) -> Result<bool> {
    let Some(row) = load(tx, &pane.pane_key)? else {
        return Ok(false);
    };
    if row.instance_id != pane.instance_id.as_str()
        || pane.lifecycle_state == PaneLifecycleState::Closing
    {
        return Ok(false);
    }
    match row.state {
        SleepState::Ending => set_state(tx, &row.pane_key, SleepState::Asleep, None, "")?,
        // Nothing is wrong with the agent if the machine has gone down in between.
        SleepState::Waking if exit.exit_reason == "host_rebooted" => {
            set_state(tx, &row.pane_key, SleepState::Asleep, None, "")?
        }
        SleepState::Waking => {
            let why = match exit.exit_code {
                Some(code) => format!("it ended with code {code}"),
                None => format!("it ended: {}", exit.exit_reason),
            };
            set_state(tx, &row.pane_key, SleepState::Failed, None, &why)?
        }
        SleepState::Asleep | SleepState::Failed => {}
    }
    Ok(true)
}

/// Whether this launch is ending to sleep, sleeps or wakes up.
pub(crate) fn is_of(tx: &Transaction<'_>, pane: &str, instance: &str) -> Result<bool> {
    Ok(tx
        .prepare_cached("SELECT 1 FROM sleeping_agents WHERE pane_key=? AND instance_id=?")?
        .query_row([pane, instance], |_| Ok(()))
        .optional()?
        .is_some())
}

/// The same, but not one that wakes up: what it reports counts again.
pub(crate) fn is_silent(tx: &Transaction<'_>, pane: &str, instance: &str) -> Result<bool> {
    Ok(tx
        .prepare_cached(
            "SELECT 1 FROM sleeping_agents WHERE pane_key=? AND instance_id=? AND state<>'waking'",
        )?
        .query_row([pane, instance], |_| Ok(()))
        .optional()?
        .is_some())
}

/// Its pane is closed for good. True if there was no launch to end.
pub(crate) fn forget(tx: &Transaction<'_>, pane_id: &str) -> Result<bool> {
    let mut stmt = tx.prepare("SELECT * FROM sleeping_agents WHERE pane_id=?")?;
    let mut rows = stmt.query([pane_id])?;
    let Some(sleeper) = rows.next()?.map(row).transpose()? else {
        return Ok(false);
    };
    drop(rows);
    let key = sleeper.pane_key.to_string();
    tx.execute("DELETE FROM sleeping_agents WHERE pane_key=?", [&key])?;
    let instance: InstanceId = sleeper.instance_id.parse()?;
    if tree::is_there(tx, &instance)? {
        return Ok(false);
    }
    let now = chrono::Utc::now().timestamp();
    // What the end of its launch would have done if it had not been asleep.
    crate::dispatch::retire_exited_instance(tx, &key, instance.as_str(), "", now)?;
    emit(
        tx,
        "pane.exited",
        json!({"paneKey":key,"instanceId":instance,"exitCode":null,
               "reason":"closed","finalOffset":0}),
    )?;
    Ok(true)
}

pub(crate) fn move_window(tx: &Transaction<'_>, pane_id: &str, from: &str, to: &str) -> Result<bool> {
    Ok(tx.execute(
        "UPDATE sleeping_agents SET window_id=?3 WHERE pane_id=?1 AND window_id=?2",
        [pane_id, from, to],
    )? > 0)
}

#[cfg(test)]
mod tests;
