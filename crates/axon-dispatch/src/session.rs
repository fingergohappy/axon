//! SiliGo session snapshots and append-only timeline. Only wire data goes
//! into session.upsert. Native IDs and transcript paths stay owner-local.
use axon_proto::{
    address::PaneKey,
    topology::PaneStateEvent,
    v1::{AgentSession, SessionStatus, TimelineItem},
};
use rusqlite::{Transaction, params};
use serde_json::{Value, json};

use crate::{
    Error, Result, Store, prompts,
    store::{cursor, emit_session},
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRecord {
    pub session: AgentSession,
    pub pane_key: String,
    pub instance_id: String,
    pub run_id: String,
    pub native_session_id: String,
    pub transcript_path: String,
    pub active: bool,
}

#[derive(Clone)]
pub struct SessionService(Store);

fn records(
    tx: &Transaction<'_>,
    filter: &str,
    args: impl rusqlite::Params,
    limit: i64,
) -> Result<Vec<SessionRecord>> {
    let mut stmt = tx.prepare_cached(&format!("SELECT * FROM sessions WHERE {filter} ORDER BY active DESC,updated_at DESC,rowid DESC LIMIT {limit}"))?;
    stmt.query(args)?
        .and_then(|r| {
            Ok(SessionRecord {
                session: serde_json::from_str(&r.get::<_, String>("session_json")?)?,
                pane_key: r.get("pane_key")?,
                instance_id: r.get("instance_id")?,
                run_id: r.get("run_id")?,
                native_session_id: r.get("native_session_id")?,
                transcript_path: r.get("transcript_path")?,
                active: r.get("active")?,
            })
        })
        .collect()
}

fn emit_upsert(tx: &Transaction<'_>, session: &AgentSession) -> Result<()> {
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

fn format_session_title(short: &str, task: &str) -> String {
    [short, task]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" · ")
}

/// Mirror pane changes into the active SiliGo snapshot in the caller's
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
    let (next_short, next_title) = match custom_name {
        Some(Some(name)) => {
            if session.title == name {
                (session.short_title.clone(), session.title.clone())
            } else {
                let short = name.to_owned();
                let title = format_session_title(&short, &session.task_title);
                (short, title)
            }
        }
        Some(None) => {
            let short = default_short_title(&session);
            let title = format_session_title(&short, &session.task_title);
            (short, title)
        }
        None => (session.short_title.clone(), session.title.clone()),
    };
    if (
        session.pinned,
        session.unread_count,
        session.short_title.as_str(),
        session.title.as_str(),
    ) != (
        next_pin,
        next_count,
        next_short.as_str(),
        next_title.as_str(),
    ) {
        session.pinned = next_pin;
        session.unread_count = next_count;
        session.short_title = next_short;
        session.title = next_title;
        session.updated_at = chrono::Utc::now();
        tx.execute(
            "UPDATE sessions SET session_json=? WHERE id=?",
            params![serde_json::to_string(&session)?, session.id],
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

    pub fn pending_approvals(&self) -> Result<Vec<axon_proto::v1::PendingApproval>> {
        self.pending()
    }
    pub fn pending_questions(&self) -> Result<Vec<axon_proto::v1::PendingQuestion>> {
        self.pending()
    }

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

    pub fn expire_prompts(&self, session_id: &str, run_id: &str) -> Result<usize> {
        self.0.write(|tx| prompts::expire(tx, session_id, run_id))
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
            self.save(tx, record)?;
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
            self.save(tx, record)?;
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
        let id = &record.session.id;
        let run = &record.run_id;
        if state.pane_key.to_string() != record.pane_key {
            return Err(Error::Invalid("observation pane"));
        }
        self.0.write(|tx| {
            self.save(tx, record)?;
            let mut seq = cursor(tx)?.seq; // session.upsert (or removal)
            if done {
                crate::read_state::mark_done(tx, &state.pane_key)?;
            }
            if record.session.status != SessionStatus::Waiting {
                // A reply may have dismissed the dialog while still sending keys.
                prompts::expire_pending(tx, id, run)?;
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
                TimelineService::insert(tx, id, item)?;
            }
            emit_session(tx, "pane.state", Some(id), serde_json::to_value(state)?)?;
            Ok(seq)
        })
    }

    fn save(&self, tx: &Transaction<'_>, record: &SessionRecord) -> Result<()> {
        let key = record.pane_key.parse::<PaneKey>()?;
        let mut session = record.session.clone();
        let s = &mut session;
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
        if record.active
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
            if old.session.id != s.id || old.run_id != record.run_id || !record.active {
                if old.active {
                    crate::dispatch::retire_prompts(tx, &old.pane_key, &old.instance_id)?;
                    s.queue.clear();
                    s.queue_paused = false;
                }
                prompts::expire(tx, &old.session.id, &old.run_id)?;
            }
            if old.session.id != s.id {
                tx.execute("UPDATE sessions SET active=0 WHERE id=?", [&old.session.id])?;
                emit_remove(tx, &old.session.id)?;
            }
        }
        tx.execute(
                "INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json)
                 VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET run_id=excluded.run_id,
                 native_session_id=excluded.native_session_id,transcript_path=excluded.transcript_path,
                 active=excluded.active,session_json=excluded.session_json",
                params![
                    s.id,
                    record.pane_key,
                    record.instance_id,
                    record.run_id,
                    record.native_session_id,
                    record.transcript_path,
                    record.active,
                    serde_json::to_string(s)?
                ],
            )?;
        if record.active {
            emit_upsert(tx, s)
        } else {
            emit_remove(tx, &s.id)
        }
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

    /// A history fetch races live updates and concurrent cold reads. Only
    /// the first observer may populate an empty timeline.
    pub fn seed(&self, session_id: &str, items: &[TimelineItem]) -> Result<()> {
        self.0.write(|tx| {
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM timeline_items WHERE session_id=?)",
                [session_id],
                |r| r.get::<_, bool>(0),
            )? {
                for item in items {
                    Self::insert_row(tx, session_id, item)?;
                }
            }
            Ok(())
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
                .and_then(|r| Ok(serde_json::from_str(&r.get::<_, String>(0)?)?))
                .collect::<Result<Vec<_>>>()?;
            items.reverse();
            Ok(items)
        })
    }
}
