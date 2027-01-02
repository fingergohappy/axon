//! Nekox session snapshots and append-only timeline. Only wire data goes
//! into session.upsert. Native IDs and transcript paths stay owner-local.
use axon_proto::{
    address::PaneKey,
    topology::{AgentState, PaneStateEvent},
    v1::{AgentSession, SessionStatus, TimelineItem},
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BinaryHeap, HashMap},
};

use crate::{
    Error, Referral, Result, Store,
    dispatch::waits,
    prompts, referrals,
    store::{cursor, emit_session},
    subagents,
};

pub(crate) const SCHEMA: &str = "
CREATE TABLE sessions (
    id TEXT PRIMARY KEY, pane_key TEXT NOT NULL, instance_id TEXT NOT NULL,
    run_id TEXT NOT NULL, native_session_id TEXT NOT NULL, transcript_path TEXT NOT NULL,
    active INTEGER NOT NULL, session_json TEXT NOT NULL,
    provider TEXT GENERATED ALWAYS AS (session_json ->> 'provider'),
    model_id TEXT GENERATED ALWAYS AS (session_json ->> 'modelId'),
    ctx_pct INTEGER GENERATED ALWAYS AS (session_json ->> 'ctxPct'),
    quota_pct INTEGER GENERATED ALWAYS AS (session_json ->> 'quotaPct'),
    status TEXT GENERATED ALWAYS AS (session_json ->> 'status'),
    unread_count INTEGER GENERATED ALWAYS AS (session_json ->> 'unreadCount'),
    pinned INTEGER GENERATED ALWAYS AS (session_json ->> 'pinned'),
    muted INTEGER GENERATED ALWAYS AS (session_json ->> 'muted'),
    attached INTEGER GENERATED ALWAYS AS (session_json ->> 'attached'),
    queue_paused INTEGER GENERATED ALWAYS AS (session_json ->> 'queuePaused'),
    updated_at TEXT GENERATED ALWAYS AS (session_json ->> 'updatedAt')
) STRICT;
CREATE UNIQUE INDEX active_session_per_pane ON sessions(pane_key) WHERE active=1;
CREATE INDEX session_instance ON sessions(instance_id);
CREATE TABLE timeline_items (
    ordinal INTEGER PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(id),
    item_id TEXT NOT NULL, item_json TEXT NOT NULL,
    UNIQUE(session_id,item_id)
) STRICT;
CREATE INDEX timeline_page ON timeline_items(session_id,ordinal);
";

pub(crate) const DEFERRED_DONE_MIGRATION: &str =
    "ALTER TABLE sessions ADD COLUMN deferred_done_at INTEGER;";

pub(crate) const STATE_KNOWN_MIGRATION: &str =
    "ALTER TABLE sessions ADD COLUMN state_known INTEGER NOT NULL DEFAULT 0;";

/// Includes the sessions that are over, unlike `active_session_per_pane`.
pub(crate) const BY_PANE: &str = "CREATE INDEX IF NOT EXISTS session_pane ON sessions(pane_key);";

pub(crate) const PROCESS_MIGRATION: &str =
    "ALTER TABLE sessions ADD COLUMN process TEXT NOT NULL DEFAULT '';
     ALTER TABLE sessions ADD COLUMN hook_at INTEGER;";

/// Changes with the state of an agent, not with what it says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionMark {
    run_id: String,
    status: String,
    state_known: bool,
    process: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRecord {
    pub session: AgentSession,
    pub pane_key: String,
    pub instance_id: String,
    pub run_id: String,
    pub native_session_id: String,
    pub transcript_path: String,
    pub active: bool,
    pub deferred_done_at: Option<i64>,
    /// Whether `session.status` comes from the agent itself (its hooks or its
    /// session file) in this run. Otherwise the status is only a default.
    pub state_known: bool,
    /// The process of the agent: its PID and when it was started. Empty as long
    /// as it is not known.
    pub process: String,
    /// When a hook of this process last reported something, in milliseconds.
    /// None if its hooks are not known to work. Those that ran while the daemon
    /// was away are lost.
    pub hook_at: Option<i64>,
}

impl SessionRecord {
    /// Whether that is another process than this one, as after the agent was
    /// started again in the same shell.
    pub fn is_replaced_by(&self, process: &str) -> bool {
        !self.process.is_empty() && !process.is_empty() && self.process != process
    }
}

pub const AXON_TIMELINE_RETENTION_SECS: i64 = 7 * 24 * 60 * 60;

#[derive(Clone)]
pub struct SessionService(Store);

/// What else there is to say about a new prompt.
#[derive(Clone, Copy, Default)]
pub struct Request<'a> {
    /// Can still be answered beside it.
    pub open: &'a [String],
    /// The agent that is asked about it before the user.
    pub referral: Option<&'a Referral>,
}

const MAX_ROWS: usize = 5000;
/// Not `*`: the other columns are parts of `session_json`, and SQLite would take
/// each of them out of it for every row.
const RECORD: &str = "SELECT pane_key,instance_id,active,session_json,run_id,native_session_id,
     transcript_path,deferred_done_at,state_known,process,hook_at FROM sessions";
const ACTIVE_SESSIONS: &str =
    "INDEXED BY active_session_per_pane WHERE active=1 ORDER BY pane_key LIMIT ?";
const CLOSED_SESSIONS: &str = "WHERE active=0 ORDER BY rowid DESC LIMIT ?";
const ACTIVE_ORDINAL: &str = "SELECT ordinal FROM timeline_items INDEXED BY timeline_page
     WHERE session_id=?1 AND ordinal<=?2 ORDER BY ordinal DESC LIMIT 1";

#[derive(Default)]
pub struct SearchRows {
    pub sessions: HashMap<String, SessionRecord>,
    /// (session ID, raw TimelineItem JSON), newest ordinal first.
    pub items: Vec<(String, String)>,
    pub truncated: bool,
}

impl SearchRows {
    fn load_sessions(&mut self, tx: &Transaction<'_>, which: &str) -> Result<()> {
        let mut stmt = tx.prepare_cached(&format!("{RECORD} {which}"))?;
        let mut rows = stmt.query([MAX_ROWS - self.sessions.len() + 1])?;
        while let Some(row) = rows.next()? {
            if self.sessions.len() == MAX_ROWS {
                self.truncated = true;
                break;
            }
            let mut record = session_record(row)?;
            waits::fill(tx, &mut record.session)?;
            self.sessions.insert(record.session.id.clone(), record);
        }
        Ok(())
    }

    // Merge one indexed ordinal per session. Fetch bodies only for the global
    // newest MAX_ROWS, so a busy pane can't exhaust the budget ahead of others.
    fn load_active_items(&mut self, tx: &Transaction<'_>) -> Result<()> {
        let mut next = tx.prepare_cached(ACTIVE_ORDINAL)?;
        let mut ordinal = |id: &str, upper: i64| {
            next.query_row(params![id, upper], |r| r.get::<_, i64>(0))
                .optional()
        };
        let mut heads = BinaryHeap::new();
        for id in self.sessions.keys() {
            if let Some(n) = ordinal(id, i64::MAX)? {
                heads.push((n, id));
            }
        }
        let mut body = tx.prepare_cached("SELECT item_json FROM timeline_items WHERE ordinal=?")?;
        while let Some((n, id)) = heads.pop() {
            if self.items.len() == MAX_ROWS {
                self.truncated = true;
                break;
            }
            self.items
                .push((id.clone(), body.query_row([n], |r| r.get(0))?));
            if let Some(upper) = n.checked_sub(1)
                && let Some(previous) = ordinal(id, upper)?
            {
                heads.push((previous, id));
            }
        }
        Ok(())
    }
}

fn records(
    tx: &Transaction<'_>,
    filter: &str,
    args: impl rusqlite::Params,
    limit: i64,
) -> Result<Vec<SessionRecord>> {
    let mut stmt = tx.prepare_cached(&format!(
        "{RECORD} WHERE {filter} ORDER BY active DESC,updated_at DESC,rowid DESC LIMIT {limit}"
    ))?;
    let mut found: Vec<_> = stmt
        .query(args)?
        .and_then(session_record)
        .collect::<Result<_>>()?;
    for record in &mut found {
        waits::fill(tx, &mut record.session)?;
    }
    Ok(found)
}

thread_local! {
    /// The active sessions of each instance as they were read last, with their
    /// text. They are read several times a second, and seldom are others.
    static PARSED: RefCell<HashMap<String, (String, AgentSession)>> = RefCell::default();
}
/// Those of closed panes stay until there are this many.
const MAX_PARSED: usize = 256;

/// Only the same text gives the same session, so this cannot be an old one.
fn parsed(instance: &str, text: &str) -> Result<AgentSession> {
    PARSED.with_borrow_mut(|all| {
        if let Some((known, session)) = all.get(instance)
            && known == text
        {
            return Ok(session.clone());
        }
        let session: AgentSession = serde_json::from_str(text)?;
        if all.len() >= MAX_PARSED {
            all.clear();
        }
        all.insert(instance.to_owned(), (text.to_owned(), session.clone()));
        Ok(session)
    })
}

fn session_record(r: &rusqlite::Row<'_>) -> Result<SessionRecord> {
    let text = r.get_ref("session_json")?;
    let text = text.as_str().map_err(rusqlite::Error::from)?;
    let instance_id: String = r.get("instance_id")?;
    let active = r.get("active")?;
    Ok(SessionRecord {
        session: match active {
            true => parsed(&instance_id, text)?,
            false => serde_json::from_str(text)?,
        },
        pane_key: r.get("pane_key")?,
        instance_id,
        run_id: r.get("run_id")?,
        native_session_id: r.get("native_session_id")?,
        transcript_path: r.get("transcript_path")?,
        active,
        deferred_done_at: r.get("deferred_done_at")?,
        state_known: r.get("state_known")?,
        process: r.get("process")?,
        hook_at: r.get("hook_at")?,
    })
}

/// What clients are told of a session that waits for a lead or for subagents.
fn tell(tx: &Transaction<'_>, session: &mut AgentSession) -> Result<()> {
    referrals::tell(tx, session)?;
    if subagents::told_as_running(tx, session)? {
        session.status = SessionStatus::Running;
    }
    Ok(())
}

/// Tells of the session as it is.
pub(crate) fn tell_active(tx: &Transaction<'_>, pane: &str) -> Result<()> {
    match records(tx, "pane_key=? AND active=1", [pane], 1)?.pop() {
        Some(record) => emit_upsert(tx, &record.session),
        None => Ok(()),
    }
}

pub(crate) fn emit_upsert(tx: &Transaction<'_>, session: &AgentSession) -> Result<()> {
    // Whoever changed it may have read it a while ago.
    let mut session = session.clone();
    waits::fill(tx, &mut session)?;
    tell(tx, &mut session)?;
    emit_session(
        tx,
        "session.upsert",
        Some(&session.id),
        json!({"session":session}),
    )
}

fn emit_remove(tx: &Transaction<'_>, id: &str) -> Result<()> {
    emit_session(tx, "session.remove", Some(id), json!({"sessionId":id}))
}

fn default_short_title(session: &AgentSession) -> String {
    if let Some(name) = std::path::Path::new(&session.cwd)
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
    {
        return name.to_owned();
    }
    use axon_proto::v1::ProviderId::*;
    match session.provider {
        Agy => "agy",
        Claude => "cld",
        Codex => "cdx",
        Pi => "pi",
        OpenCode => "oc",
    }
    .to_owned()
}

/// A pane name is the entire title. Never append a previous task to it.
/// A default derived from the working directory is always a single component.
pub fn apply_custom_name(session: &mut AgentSession, name: Option<&str>) -> bool {
    let default;
    let (title, short, task) = match name {
        Some(title) => {
            let (short, task) = title.split_once(" · ").unwrap_or((title, ""));
            (title, short, task)
        }
        None => {
            default = default_short_title(session);
            (default.as_str(), default.as_str(), "")
        }
    };
    if session.title == title && session.short_title == short && session.task_title == task {
        return false;
    }
    title.clone_into(&mut session.title);
    short.clone_into(&mut session.short_title);
    task.clone_into(&mut session.task_title);
    true
}

/// Mirror pane changes into the active Nekox snapshot in the caller's
/// transaction. Reading an old completion cannot dismiss a new prompt.
pub(crate) fn sync_pane(
    tx: &Transaction<'_>,
    key: &PaneKey,
    pinned: Option<bool>,
    custom_name: Option<Option<&str>>,
    read_done: bool,
) -> Result<()> {
    let Some(record) = records(tx, "pane_key=? AND active=1", [key.to_string()], 1)?.pop() else {
        return Ok(());
    };
    let mut session = record.session;
    let next_pin = pinned.unwrap_or(session.pinned);
    let next_count = if read_done && session.status != SessionStatus::Waiting {
        0
    } else {
        session.unread_count
    };
    let renamed = custom_name.is_some_and(|name| apply_custom_name(&mut session, name));
    if renamed || session.pinned != next_pin || session.unread_count != next_count {
        session.pinned = next_pin;
        session.unread_count = next_count;
        session.updated_at = chrono::Utc::now();
        tx.execute(
            "UPDATE sessions SET session_json=? WHERE id=?",
            params![waits::to_store(&session)?, session.id],
        )?;
        emit_upsert(tx, &session)?;
    }
    Ok(())
}

impl SessionService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    pub fn get(&self, id: &str) -> Result<Option<SessionRecord>> {
        self.0.read(|tx| Ok(records(tx, "id=?", [id], 1)?.pop()))
    }

    pub fn by_instance(&self, instance_id: &str) -> Result<Option<SessionRecord>> {
        self.0.read(|tx| {
            Ok(records(tx, "instance_id=?", [instance_id], 1)?
                .into_iter()
                .next())
        })
    }

    pub fn by_pane(&self, pane_key: &str) -> Result<Option<SessionRecord>> {
        self.0
            .read(|tx| Ok(records(tx, "pane_key=?", [pane_key], 1)?.into_iter().next()))
    }

    pub fn list(&self) -> Result<Vec<SessionRecord>> {
        self.0.read(|tx| records(tx, "active=1", [], -1))
    }

    /// The same as clients are told of it, see `tell`.
    pub fn list_as_told(&self) -> Result<Vec<SessionRecord>> {
        self.0.read(|tx| {
            let mut all = records(tx, "active=1", [], -1)?;
            for record in &mut all {
                tell(tx, &mut record.session)?;
            }
            Ok(all)
        })
    }

    pub fn as_told(&self, mut session: AgentSession) -> Result<AgentSession> {
        self.0.read(|tx| tell(tx, &mut session))?;
        Ok(session)
    }

    /// What there is of `list` to notice a change by, without the rest.
    pub fn marks(&self) -> Result<HashMap<String, SessionMark>> {
        self.0.read(|tx| {
            tx.prepare_cached(
                "SELECT instance_id,run_id,status,state_known,process FROM sessions
                 WHERE active=1",
            )?
            .query([])?
            .and_then(|r| {
                let mark = SessionMark {
                    run_id: r.get(1)?,
                    status: r.get(2)?,
                    state_known: r.get(3)?,
                    process: r.get(4)?,
                };
                Ok((r.get(0)?, mark))
            })
            .collect()
        })
    }

    /// Snapshot only raw message bodies. The caller decodes and matches them
    /// after releasing the store connection and the gateway's database permit.
    pub fn scan_search(&self, include_closed: bool) -> Result<SearchRows> {
        self.0.read(|tx| {
            let mut result = SearchRows::default();
            result.load_sessions(tx, ACTIVE_SESSIONS)?;
            if include_closed {
                result.load_sessions(tx, CLOSED_SESSIONS)?;
                let mut stmt = tx.prepare_cached(
                    "SELECT session_id, item_json FROM timeline_items ORDER BY ordinal DESC LIMIT ?"
                )?;
                let mut rows = stmt.query([MAX_ROWS + 1])?;
                while let Some(row) = rows.next()? {
                    if result.items.len() == MAX_ROWS {
                        result.truncated = true;
                        break;
                    }
                    result.items.push((row.get(0)?, row.get(1)?));
                }
            } else {
                result.load_active_items(tx)?;
            }
            Ok(result)
        })
    }

    pub fn pending_approvals(&self) -> Result<Vec<axon_proto::v1::PendingApproval>> {
        self.pending()
    }
    pub fn pending_questions(&self) -> Result<Vec<axon_proto::v1::PendingQuestion>> {
        self.pending()
    }

    /// Also what another agent is to look at first: the user can be quicker.
    fn pending<P: prompts::Prompt>(&self) -> Result<Vec<P>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(&format!(
                "SELECT p.data_json FROM {} p JOIN sessions s ON s.id=p.session_id AND s.run_id=p.run_id
                 WHERE s.active=1 AND p.status IN ('pending','applying') ORDER BY p.rowid", P::TABLE))?;
            stmt.query([])?.and_then(|row| Ok(serde_json::from_str(&row.get::<_, String>(0)?)?)).collect()
        })
    }

    pub fn has_pending(&self, session_id: &str, run_id: &str) -> Result<bool> {
        self.0.read(|tx| {
            Ok(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM approvals WHERE session_id=?1 AND run_id=?2 AND status IN ('pending','applying'))
              OR EXISTS(SELECT 1 FROM questions WHERE session_id=?1 AND run_id=?2 AND status IN ('pending','applying'))",
                [session_id, run_id],
                |r| r.get(0),
            )?)
        })
    }

    /// The approvals and questions that nobody has settled yet, by their ids.
    pub fn open_requests(&self, session_id: &str, run_id: &str) -> Result<Vec<String>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare_cached(
                "SELECT permission_id FROM approvals WHERE session_id=?1 AND run_id=?2 AND status IN ('pending','applying')
                 UNION ALL
                 SELECT ask_id FROM questions WHERE session_id=?1 AND run_id=?2 AND status IN ('pending','applying')",
            )?;
            let ids = stmt.query_map([session_id, run_id], |r| r.get(0))?;
            Ok(ids.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Whether this one was open once and is settled now.
    pub fn is_settled(&self, session_id: &str, run_id: &str, id: &str) -> Result<bool> {
        self.0.read(|tx| {
            Ok(tx.query_row(
                "SELECT count(*) > 0 AND sum(status IN ('pending','applying')) = 0 FROM (
                 SELECT status FROM approvals WHERE session_id=?1 AND run_id=?2 AND permission_id=?3
                 UNION ALL
                 SELECT status FROM questions WHERE session_id=?1 AND run_id=?2 AND ask_id=?3)",
                [session_id, run_id, id],
                |r| r.get(0),
            )?)
        })
    }

    /// Whether these agents still work has to be found out again.
    pub fn doubt_running(&self) -> Result<()> {
        let running = serde_json::to_value(SessionStatus::Running)?;
        self.0.write(|tx| {
            tx.execute(
                "UPDATE sessions SET state_known=0
                 WHERE active=1 AND state_known=1 AND session_json ->> '$.status' = ?",
                [running.as_str()],
            )?;
            Ok(())
        })
    }

    pub fn expire_prompts(&self, session_id: &str, run_id: &str) -> Result<usize> {
        self.0.write(|tx| prompts::expire(tx, session_id, run_id))
    }

    /// Only this approval or question, if nobody has answered it.
    pub fn expire_prompt(&self, session_id: &str, run_id: &str, id: &str) -> Result<()> {
        self.0
            .write(|tx| prompts::expire_one(tx, [session_id, run_id, id]))
    }

    pub fn upsert(&self, record: &SessionRecord) -> Result<()> {
        self.upsert_with_events(record, &[])
    }

    /// Save the final projection first, so mirrored pane metadata and read
    /// receipts cannot publish intermediate session snapshots.
    /// Return the committed watermark (timeline.append for a new message).
    pub fn edit(
        &self,
        record: &SessionRecord,
        edits: crate::read_state::PaneEdits,
        message: Option<(&TimelineItem, bool)>,
    ) -> Result<i64> {
        self.0.write(|tx| {
            self.save(tx, record, edits.rename)?;
            edits.apply(tx, &record.pane_key.parse()?, &record.session)?;
            if let Some((item, notify)) = message {
                TimelineService::insert_event(
                    tx,
                    &record.session.id,
                    item,
                    json!({"item":item,"notify":notify}),
                )?;
            }
            Ok(cursor(tx)?.seq)
        })
    }

    pub fn upsert_with_events(
        &self,
        record: &SessionRecord,
        events: &[(&str, Value)],
    ) -> Result<()> {
        self.0.write(|tx| {
            self.save(tx, record, false)?;
            for (kind, payload) in events {
                emit_session(tx, kind, Some(&record.session.id), payload.clone())?;
            }
            Ok(())
        })
    }

    /// A hook or transcript batch is one observation. Never publish waiting
    /// without its prompt, or advance done_rev without the matching session.
    /// Capture the seq of the event the client should open, before later
    /// timeline/pane events advance the cursor. Store::write only returns
    /// it on commit, so a concurrent writer cannot change this association.
    pub fn ingest(
        &self,
        record: &SessionRecord,
        state: &PaneStateEvent,
        done: bool,
        items: &[TimelineItem],
    ) -> Result<i64> {
        self.ingest_with_options(record, state, done, items, true, Request::default())
    }

    pub fn ingest_with_options(
        &self,
        record: &SessionRecord,
        state: &PaneStateEvent,
        done: bool,
        items: &[TimelineItem],
        persist_items: bool,
        Request { open, referral }: Request<'_>,
    ) -> Result<i64> {
        let id = &record.session.id;
        let run = &record.run_id;
        if state.pane_key.to_string() != record.pane_key {
            return Err(Error::Invalid("observation pane"));
        }
        self.0.write(|tx| {
            // To be put to sleep is not to be done, nor to fail.
            if crate::sleep::reports(&self.0, tx, &record.instance_id)?
                == crate::sleep::Reports::AreSilent
            {
                return Err(Error::Conflict("the agent is asleep"));
            }
            if let Some(referral) = referral {
                if referral.session_id != *id
                    || referral.run_id != *run
                    || !items.iter().any(|i| {
                        let question = i.question.as_ref().map(|q| &q.ask_id);
                        let approval = i.approval.as_ref().map(|a| &a.perm_id);
                        approval.or(question) == Some(&referral.request_id)
                    })
                {
                    return Err(Error::Invalid("referral"));
                }
                // First of all: what is told of the session depends on both.
                prompts::expire_pending(tx, id, run, open)?;
                referrals::insert(tx, referral)?;
            }
            self.save(tx, record, false)?;
            if record.active {
                crate::persist::sync_session_info_in_tx(
                    tx,
                    &record.pane_key,
                    &record.instance_id,
                    record.session.provider,
                    &record.native_session_id,
                    !record.transcript_path.is_empty(),
                    &record.session.cwd,
                )?;
            }
            let mut seq = cursor(tx)?.seq; // session.upsert (or removal)
            if done {
                crate::read_state::mark_done(tx, &state.pane_key)?;
            }
            let introduces_prompt = items
                .iter()
                .any(|item| item.approval.is_some() || item.question.is_some());
            if record.session.status != SessionStatus::Waiting || introduces_prompt {
                // A reply may have dismissed the dialog while still sending keys,
                // and a single pane can only display one foreground prompt at a time.
                let waiting = record.session.status == SessionStatus::Waiting;
                prompts::expire_pending(tx, id, run, if waiting { open } else { &[] })?;
            }
            for item in items {
                if let Some(a) = &item.approval
                    && (a.session_id != *id || !prompts::insert(tx, run, a)?)
                {
                    return Err(Error::Conflict("invalid or duplicate approval"));
                }
                if let Some(q) = &item.question
                    && (q.session_id != *id || !prompts::insert(tx, run, q)?)
                {
                    return Err(Error::Conflict("invalid or duplicate question"));
                }
                if item.approval.is_some() || item.question.is_some() {
                    seq = cursor(tx)?.seq; // approval.requested or question.requested
                }
                if persist_items || item.approval.is_some() || item.question.is_some() {
                    TimelineService::insert(tx, id, item)?;
                } else {
                    TimelineService::emit_only(tx, id, item)?;
                }
            }
            let mut state = state.clone();
            if state.state == AgentState::Waiting
                && referrals::as_told(tx, id, SessionStatus::Waiting)? != SessionStatus::Waiting
            {
                state.state = AgentState::Running;
            }
            if subagents::told_as_running(tx, &record.session)? {
                state.state = AgentState::Running;
            }
            // Another machine learns only from this that a turn has ended.
            let meta = crate::read_state::load_in_tx(tx, &state.pane_key)?;
            let mut payload = serde_json::to_value(state)?;
            payload["doneRev"] = json!(meta.done_rev);
            payload["readThrough"] = json!(meta.read_through);
            emit_session(tx, "pane.state", Some(id), payload)?;
            Ok(seq)
        })
    }

    fn save(&self, tx: &Transaction<'_>, record: &SessionRecord, rename: bool) -> Result<()> {
        let key = record.pane_key.parse::<PaneKey>()?;
        let mut session = record.session.clone();
        let s = &mut session;
        if rename {
            let title = record.session.title.as_str();
            apply_custom_name(s, (!title.is_empty()).then_some(title));
        }
        if key.node_id() != self.0.owner() || s.machine_id != self.0.owner() {
            return Err(Error::Forbidden);
        }
        if !s
            .id
            .split_once(':')
            .is_some_and(|(node, id)| node == self.0.owner() && !id.is_empty())
            || key.pane_id() != s.pane_id
            || record.instance_id.is_empty()
            || record.run_id.is_empty()
        {
            return Err(Error::Invalid("session identity"));
        }
        // What an agent says while it is being ended does not count. The user can
        // still give the conversation another name, or mark it as read.
        let reports = crate::sleep::reports(&self.0, tx, &record.instance_id)?;
        let is_silent = reports == crate::sleep::Reports::AreSilent;
        // The shell that it is started in may be in front for a while, or be left if it
        // does not start. Neither is the end of its conversation, and what waits for it
        // must not go with that.
        let wakes_up = reports == crate::sleep::Reports::KeepIt;
        if wakes_up && !record.active {
            return Err(Error::Conflict("the agent wakes up"));
        }
        if is_silent {
            let old = records(tx, "id=?", params![s.id], 1)?.pop();
            let is_same = old.is_some_and(|old| {
                old.active == record.active
                    && old.run_id == record.run_id
                    && old.native_session_id == record.native_session_id
                    && old.session.status == record.session.status
            });
            if !is_same {
                return Err(Error::Conflict("the agent is asleep"));
            }
        }
        if record.active
            && !is_silent
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pane_instances WHERE pane_key=?1)
                 AND NOT EXISTS(SELECT 1 FROM pane_instances WHERE pane_key=?1 AND instance_id=?2
                                AND lifecycle_state IN ('creating','live'))",
                params![record.pane_key, record.instance_id],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Error::Conflict("stale pane instance"));
        }
        let mut is_new = true;
        let mut was_active = record.active;
        for old in records(
            tx,
            "id=? OR (active=1 AND pane_key=? AND ?)",
            params![s.id, record.pane_key, record.active],
            -1,
        )? {
            if old.session.id == s.id
                && (old.instance_id != record.instance_id || old.pane_key != record.pane_key)
            {
                return Err(Error::Conflict("session identity changed"));
            }
            let is_same_agent = old.session.id == s.id && old.session.provider == s.provider;
            if wakes_up && old.active && !is_same_agent {
                return Err(Error::Conflict("the agent wakes up"));
            }
            if old.session.id == s.id {
                is_new = false;
                was_active = old.active;
            }
            let is_replaced = old.is_replaced_by(&record.process);
            if old.session.id != s.id
                || old.run_id != record.run_id
                || !record.active
                || is_replaced
            {
                // The same agent with another conversation, as after `/new`.
                let goes_on =
                    old.active && record.active && is_same_agent && (wakes_up || !is_replaced);
                if goes_on {
                    let (pane, run) = (&record.pane_key, &record.run_id);
                    crate::dispatch::move_prompts(tx, pane, &record.instance_id, run)?;
                    // They were written for the conversation that it was to go on with.
                    // The user says whether they are for this one.
                    if wakes_up
                        && old.native_session_id != record.native_session_id
                        && crate::sleep::has_another(
                            tx,
                            &record.instance_id,
                            &record.native_session_id,
                        )?
                        && crate::dispatch::hold_prompts(tx, &key, &record.instance_id)?
                    {
                        s.queue_paused = true;
                    }
                } else if old.active {
                    let (pane, instance) = (&old.pane_key, &old.instance_id);
                    crate::dispatch::retire_prompts(tx, pane, instance)?;
                    // What is on its way belongs to no run any more.
                    crate::dispatch::move_prompts(tx, pane, instance, "")?;
                    s.queue.clear();
                    s.queue_paused = false;
                }
                prompts::expire(tx, &old.session.id, &old.run_id)?;
            }
            if old.session.id != s.id {
                let closed_at =
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
                tx.execute(
                    "UPDATE sessions SET active=0, session_json=json_set(session_json,'$.updatedAt',?2) WHERE id=?1",
                    params![&old.session.id, closed_at],
                )?;
                emit_remove(tx, &old.session.id)?;
            }
        }
        tx.execute(
                "INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json,deferred_done_at,state_known,process,hook_at)
                 VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET run_id=excluded.run_id,
                 native_session_id=excluded.native_session_id,transcript_path=excluded.transcript_path,
                 session_json=excluded.session_json,
                 deferred_done_at=excluded.deferred_done_at,state_known=excluded.state_known,
                 process=excluded.process,hook_at=excluded.hook_at",
                params![
                    s.id,
                    record.pane_key,
                    record.instance_id,
                    record.run_id,
                    record.native_session_id,
                    record.transcript_path,
                    record.active,
                    waits::to_store(s)?,
                    record.deferred_done_at,
                    record.state_known,
                    record.process,
                    record.hook_at
                ],
            )?;
        // Any update of this column writes the index of the active ones again.
        if was_active != record.active {
            let sql = "UPDATE sessions SET active=? WHERE id=?";
            tx.execute(sql, params![record.active, s.id])?;
        }
        if !record.active {
            return emit_remove(tx, &s.id);
        }
        emit_upsert(tx, s)?;
        if is_new {
            let (instance, run) = (&record.instance_id, &record.run_id);
            crate::dispatch::adopt_prompts(tx, &key, instance, &s.id, run)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct TimelineService(Store);

impl TimelineService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// The same transcript entry may be observed more than once after restart.
    pub fn append(&self, session_id: &str, item: &TimelineItem) -> Result<bool> {
        self.0.write(|tx| Self::insert(tx, session_id, item))
    }

    pub(crate) fn insert(
        tx: &Transaction<'_>,
        session_id: &str,
        item: &TimelineItem,
    ) -> Result<bool> {
        Self::insert_event(tx, session_id, item, json!({"item":item}))
    }

    fn insert_event(
        tx: &Transaction<'_>,
        session_id: &str,
        item: &TimelineItem,
        payload: Value,
    ) -> Result<bool> {
        let inserted = Self::insert_row(tx, session_id, item)?;
        if inserted {
            emit_session(tx, "timeline.append", Some(session_id), payload)?;
        }
        Ok(inserted)
    }

    pub(crate) fn emit_only(
        tx: &Transaction<'_>,
        session_id: &str,
        item: &TimelineItem,
    ) -> Result<()> {
        if item.id.is_empty() {
            return Err(Error::Invalid("timeline item id"));
        }
        emit_session(
            tx,
            "timeline.append",
            Some(session_id),
            json!({"item": item}),
        )
    }

    /// The card of this approval or question, as it is now. Clients put it in the
    /// place of the one that they have, and do not notify the user of it.
    pub(crate) fn emit_request(tx: &Transaction<'_>, session_id: &str, id: &str) -> Result<()> {
        let item = tx
            .query_row(
                "SELECT item_json FROM timeline_items WHERE session_id=?1
                 AND ?2 IN (item_json->>'$.approval.permId', item_json->>'$.question.askId')
                 ORDER BY ordinal DESC LIMIT 1",
                [session_id, id],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let Some(item) = item else { return Ok(()) };
        let mut item: TimelineItem = serde_json::from_str(&item)?;
        Self::hydrate_item(tx, session_id, &mut item)?;
        Self::emit_only(tx, session_id, &item)
    }

    fn insert_row(tx: &Transaction<'_>, session_id: &str, item: &TimelineItem) -> Result<bool> {
        if item.id.is_empty() {
            return Err(Error::Invalid("timeline item id"));
        }
        let inserted = tx.execute(
            "INSERT INTO timeline_items(session_id,item_id,item_json) VALUES(?,?,?)
                 ON CONFLICT(session_id,item_id) DO NOTHING",
            params![session_id, item.id, serde_json::to_string(item)?],
        )?;
        Ok(inserted != 0)
    }

    fn hydrate_item(tx: &Transaction<'_>, session_id: &str, item: &mut TimelineItem) -> Result<()> {
        if let Some(stored) = &mut item.approval
            && let Some(live) = prompts::latest_for_timeline::<axon_proto::v1::PendingApproval>(
                tx,
                session_id,
                &stored.perm_id,
                stored.created_at,
            )?
        {
            *stored = live;
        }
        if let Some(stored) = &mut item.question
            && let Some(live) = prompts::latest_for_timeline::<axon_proto::v1::PendingQuestion>(
                tx,
                session_id,
                &stored.ask_id,
                stored.created_at,
            )?
        {
            *stored = live;
        }
        Ok(())
    }

    pub fn get_with_ordinal(
        &self,
        session_id: &str,
        item_id: &str,
    ) -> Result<Option<(i64, TimelineItem)>> {
        self.0.read(|tx| {
            tx.query_row(
                "SELECT ordinal, item_json FROM timeline_items WHERE session_id=?1 AND item_id=?2",
                params![session_id, item_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?
            .map(|(ord, raw)| {
                let mut item: TimelineItem = serde_json::from_str(&raw)?;
                Self::hydrate_item(tx, session_id, &mut item)?;
                Ok((ord, item))
            })
            .transpose()
        })
    }

    /// Axon-authored items in ascending ordinal order, optionally strictly before `before_ordinal`.
    pub fn list_with_ordinals(
        &self,
        session_id: &str,
        before_ordinal: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, TimelineItem)>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT ordinal, item_json FROM timeline_items
                 WHERE session_id=?1 AND (?2 IS NULL OR ordinal<?2)
                 ORDER BY ordinal DESC LIMIT ?3",
            )?;
            let mut items = stmt
                .query(params![session_id, before_ordinal, limit.clamp(1, 5001)])?
                .and_then(|r| {
                    let ord = r.get::<_, i64>(0)?;
                    let mut item: TimelineItem = serde_json::from_str(&r.get::<_, String>(1)?)?;
                    Self::hydrate_item(tx, session_id, &mut item)?;
                    Ok((ord, item))
                })
                .collect::<Result<Vec<_>>>()?;
            items.reverse();
            Ok(items)
        })
    }

    /// Newest phone/client-origin user prompts persisted for a session, used to
    /// deduplicate echoed user entries read back from provider JSONL files.
    pub fn list_phone_prompts(&self, session_id: &str, limit: usize) -> Result<Vec<TimelineItem>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT item_json FROM timeline_items
                 WHERE session_id=?1
                   AND json_valid(item_json)
                   AND (item_json ->> 'type') = 'user'
                   AND coalesce(item_json ->> 'origin', '') NOT IN ('', 'terminal')
                 ORDER BY ordinal DESC LIMIT ?2",
            )?;
            let mut items = stmt
                .query(params![session_id, limit.clamp(1, 500)])?
                .and_then(|r| Ok(serde_json::from_str(&r.get::<_, String>(0)?)?))
                .collect::<Result<Vec<_>>>()?;
            items.reverse();
            Ok(items)
        })
    }

    /// Purge legacy JSONL-derived rows and closed sessions' Axon-authored rows
    /// older than `closed_cutoff_ts` (Unix seconds).
    pub fn prune_jsonl_and_closed(&self, closed_cutoff_ts: i64) -> Result<usize> {
        self.0.write(|tx| {
            Ok(tx.execute(
                "DELETE FROM timeline_items
                 WHERE item_id LIKE 'jsonl:%'
                    OR (json_valid(item_json) AND (
                           (item_json ->> 'type') = 'steps'
                        OR ((item_json ->> 'type') = 'user' AND coalesce(item_json ->> 'origin', '') = 'terminal')
                        OR ((item_json ->> 'type') = 'assistant'
                            AND coalesce(item_json ->> 'origin', '') = ''
                            AND coalesce(json_array_length(item_json -> 'attachments'), 0) = 0)
                    ))
                    OR session_id IN (
                        SELECT id FROM sessions
                        WHERE active = 0
                          AND unixepoch(updated_at) IS NOT NULL
                          AND unixepoch(updated_at) <= ?1
                    )",
                [closed_cutoff_ts],
            )?)
        })
    }

    /// Latest items in insertion order. A cursor is scoped to its session.
    pub fn list(
        &self,
        session_id: &str,
        before: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TimelineItem>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT item_json FROM timeline_items WHERE session_id=?1 AND
                 (?2 IS NULL OR ordinal<(SELECT ordinal FROM timeline_items WHERE session_id=?1 AND item_id=?2))
                 ORDER BY ordinal DESC LIMIT ?3",
            )?;
            let mut items = stmt
                .query(params![session_id, before, limit.clamp(1, 1001)])?
                .and_then(|r| {
                    let mut item: TimelineItem = serde_json::from_str(&r.get::<_, String>(0)?)?;
                    Self::hydrate_item(tx, session_id, &mut item)?;
                    Ok(item)
                })
                .collect::<Result<Vec<_>>>()?;
            items.reverse();
            Ok(items)
        })
    }
}

#[cfg(test)]
mod search_tests {
    use super::*;

    fn store_with_active_sessions() -> Result<Store> {
        let store = Store::open(":memory:", "a")?;
        let session = json!({
            "id":"a:one", "title":"old but live", "shortTitle":"", "taskTitle":"",
            "provider":"codex", "machineId":"a", "branch":"", "paneId":"one", "paneCoord":"",
            "cwd":"", "modelId":"", "modelLabel":"", "modelShort":"", "effort":"",
            "ctxPct":0, "quotaText":"", "quotaPct":0, "quotas":[], "status":"idle",
            "attached":true, "pinned":false, "muted":false, "preview":"", "unreadCount":0,
            "updatedAt":"2026-01-01T00:00:00Z", "queuePaused":false, "queue":[],
            "supportsSendNow":false
        });
        store.write(|tx| {
            tx.execute(
                "INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json)
                 VALUES ('a:one','a:one','i','r','','',1,?1),
                 ('a:two','a:two','j','r','','',1,json_set(?1,'$.id','a:two','$.paneId','two'))",
                [session.to_string()],
            )?;
            Ok(())
        })?;
        Ok(store)
    }

    #[test]
    fn a_session_is_what_its_row_says_however_it_was_written() -> Result<()> {
        let title = |service: &SessionService| -> Result<_> {
            let all = service.list()?;
            let one = all.into_iter().find(|s| s.instance_id == "i").unwrap();
            assert_eq!(service.by_instance("i")?.unwrap().session, one.session);
            Ok(one.session.title)
        };
        let set = |store: &Store, name: &str| {
            store.write(|tx| {
                tx.execute(
                    "UPDATE sessions SET session_json=json_set(session_json,'$.title',?)
                     WHERE id='a:one'",
                    [name],
                )?;
                Ok(())
            })
        };
        let store = store_with_active_sessions()?;
        let service = SessionService::new(store.clone());
        for name in ["old but live", "new", "old but live"] {
            set(&store, name)?;
            assert_eq!(title(&service)?, name);
            assert_eq!(title(&service)?, name);
        }
        // The other columns are not part of the text.
        let known = service.by_instance("i")?.unwrap().state_known;
        store.write(|tx| {
            tx.execute("UPDATE sessions SET state_known=?,run_id='r2'", [!known])?;
            Ok(())
        })?;
        let now = service.by_instance("i")?.unwrap();
        assert_eq!((now.state_known, now.run_id.as_str()), (!known, "r2"));
        // What is taken back was never there.
        let undone: Result<()> = store.write(|tx| {
            tx.execute(
                "UPDATE sessions SET session_json=json_set(session_json,'$.title','undone')",
                [],
            )?;
            assert_eq!(records(tx, "id='a:one'", [], 1)?[0].session.title, "undone");
            Err(Error::Conflict("undo"))
        });
        assert!(undone.is_err());
        assert_eq!(title(&service)?, "old but live");
        // The same instance in another database, and one that nobody can read.
        let other = store_with_active_sessions()?;
        set(&other, "other")?;
        assert_eq!(title(&SessionService::new(other))?, "other");
        assert_eq!(title(&service)?, "old but live");
        store.write(|tx| Ok(tx.execute("UPDATE sessions SET session_json='{}'", [])?))?;
        assert!(service.list().is_err());
        set(&store, "still not whole")?;
        assert!(service.list().is_err());
        Ok(())
    }

    #[test]
    fn active_search_uses_indexes_and_skips_closed_history() -> Result<()> {
        let store = store_with_active_sessions()?;
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO timeline_items(session_id,item_id,item_json)
                    VALUES ('a:one','first','raw active message');
                 WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<5001)
                 INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json)
                    SELECT 'a:c'||n, 'a:p', 'i', 'r', '', '', 0,
                           json_set(session_json,'$.id','a:c'||n,'$.paneId','p')
                    FROM sessions, ids WHERE id='a:one';
                 INSERT INTO timeline_items(session_id,item_id,item_json)
                    SELECT id, 'closed', 'closed message' FROM sessions WHERE active=0;",
            )?;
            Ok(())
        })?;
        store.read(|tx| {
            for (sql, index) in [
                (
                    format!("{RECORD} {ACTIVE_SESSIONS}"),
                    "active_session_per_pane",
                ),
                (ACTIVE_ORDINAL.into(), "timeline_page"),
            ] {
                let mut stmt = tx.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let plan: String = stmt.raw_query().next()?.unwrap().get(3)?;
                assert!(plan.contains(index), "{plan}");
                if sql == ACTIVE_ORDINAL {
                    assert!(
                        plan.contains("SEARCH") && plan.contains("session_id=?"),
                        "{plan}"
                    );
                }
            }
            Ok(())
        })?;
        let service = SessionService::new(store);
        let active = service.scan_search(false)?;
        assert!(!active.truncated);
        assert_eq!(active.sessions.len(), 2);
        assert!(active.sessions.values().all(|s| s.active));
        assert_eq!(
            active.items,
            [("a:one".into(), "raw active message".into())]
        );
        let history = service.scan_search(true)?;
        assert!(history.truncated);
        assert_eq!(history.sessions.len(), MAX_ROWS);
        assert_eq!(history.sessions["a:one"].session.title, "old but live");
        assert!(history.sessions.contains_key("a:two"));
        assert!(history.sessions.contains_key("a:c5001"));
        assert!(!history.sessions.contains_key("a:c1"));
        assert_eq!(history.items.len(), MAX_ROWS);
        assert!(
            history
                .items
                .iter()
                .all(|(_, body)| body == "closed message")
        );
        Ok(())
    }

    #[test]
    fn active_search_merges_interleaved_sessions_before_applying_global_limit() -> Result<()> {
        let store = store_with_active_sessions()?;
        store.write(|tx| {
            tx.execute_batch(
                "WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<5001)
                 INSERT INTO timeline_items(session_id,item_id,item_json)
                 SELECT CASE n%2 WHEN 1 THEN 'a:one' ELSE 'a:two' END,n,n FROM ids;",
            )?;
            Ok(())
        })?;
        for closed in [false, true] {
            let rows = SessionService::new(store.clone()).scan_search(closed)?;
            assert!(rows.truncated);
            assert_eq!(rows.items.len(), MAX_ROWS);
            for (i, (id, body)) in rows.items.iter().enumerate() {
                assert_eq!(id, if i % 2 == 0 { "a:one" } else { "a:two" });
                assert_eq!(body, &(5001 - i).to_string());
            }
        }
        Ok(())
    }
}
