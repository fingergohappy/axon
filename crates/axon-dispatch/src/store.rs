use std::{
    collections::HashMap,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    sync::{Arc, Mutex},
};

use axon_proto::{
    address::validate_node_name,
    topology::{HostStatusEvent, HostSummary},
    v1::{EventEnvelope, EventsResponse, ResyncRequiredPayload},
    v2::{HostCursor, PeerHealth},
};
use chrono::Utc;
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::{Error, Result, channel, dispatch, outbox, read_state, tree, watchdog};

/// Keep at most the last 24 hours of events (continuous prefix).
pub const EVENT_RETENTION_SECS: i64 = 24 * 60 * 60;

const CORE: &str = "
CREATE TABLE meta (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    owner_node_id TEXT NOT NULL, log_epoch INTEGER NOT NULL CHECK(log_epoch>0),
    latest_seq INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE events (
    owner_node TEXT NOT NULL, log_epoch INTEGER NOT NULL, seq INTEGER NOT NULL,
    ts INTEGER NOT NULL, type TEXT NOT NULL, session_id TEXT, payload_json TEXT NOT NULL,
    PRIMARY KEY(owner_node,log_epoch,seq)
) WITHOUT ROWID;
CREATE TABLE peers_cache (
    node_id TEXT PRIMARY KEY, online INTEGER NOT NULL, rtt_ms INTEGER NOT NULL,
    boot_id TEXT NOT NULL, version TEXT NOT NULL, snapshot_complete INTEGER NOT NULL,
    snapshot_rev INTEGER NOT NULL, log_epoch INTEGER NOT NULL, latest_seq INTEGER NOT NULL,
    error TEXT NOT NULL, updated_at INTEGER NOT NULL
) STRICT;
";

// One entry per user_version, applied in order in a single IMMEDIATE transaction.
const MIGRATIONS: &[&[&str]] = &[
    &[
        CORE,
        tree::SCHEMA,
        channel::SCHEMA,
        dispatch::SCHEMA,
        outbox::SCHEMA,
        watchdog::SCHEMA,
        read_state::SCHEMA,
    ],
    &[outbox::OPTIONAL_NOTIFY, watchdog::PUSH_LIFECYCLE],
    &[
        "ALTER TABLE events ADD COLUMN origin_node TEXT;
         CREATE INDEX local_event_type ON events(type,seq) WHERE origin_node IS NULL;
         CREATE TABLE projection_cursors(node TEXT PRIMARY KEY, epoch INTEGER NOT NULL, seq INTEGER NOT NULL) STRICT;",
        crate::session::SCHEMA,
        crate::prompts::SCHEMA,
        crate::registry::SCHEMA,
    ],
    &[crate::push_dedup::SCHEMA],
    &[crate::persist::PANE_META_MIGRATION, crate::persist::SCHEMA],
    &[read_state::PARENT_PANE_MIGRATION],
    &[crate::persist::RESTORE_FAILURE_MIGRATION],
    &[crate::session::DEFERRED_DONE_MIGRATION],
    &[crate::persist::LAUNCH_CONFIG_MIGRATION],
    &[crate::session::STATE_KNOWN_MIGRATION, crate::drafts::SCHEMA],
    &[crate::headless::SCHEMA],
    &["DROP TABLE events;"],
    &[crate::registry::CONVERSATION_MIGRATION],
    &[crate::templates::SCHEMA],
    &[crate::agent_messages::SCHEMA],
    &[crate::session::PROCESS_MIGRATION],
];

/// Not a migration: an index, or a table that nothing else needs, changes nothing
/// for an older version, which could not open the database any more after a
/// migration.
const INDEXES: &[&str] = &[
    outbox::BY_DISPATCH,
    crate::session::BY_PANE,
    crate::tree::BY_SESSION,
    crate::referrals::SCHEMA,
    crate::sleep::SCHEMA,
];

/// Is added to `user_version` as long as an agent sleeps. A version that knows nothing of
/// that would take it for one that has ended, and throw away what waits for it. So it must
/// not open the database before all are awake.
pub(crate) const WITH_SLEEPERS: usize = 1000;

/// The events are a queue to the clients and peers that are connected, not a
/// record: what agents say is in their own files, the state of everything else
/// in the other tables. So they stay in memory. Who has missed some, also
/// because of a restart, reads the current state again.
///
/// `event_log` says from where on nothing is missing: `floor` for clients, who
/// get everything, and `own_floor` for peers, who get only what happened here.
/// `last` is the newest event that this connection has written.
const EVENTS: &str = "PRAGMA temp_store=MEMORY;
    CREATE TEMP TABLE events (
        seq INTEGER PRIMARY KEY, ts INTEGER NOT NULL, type TEXT NOT NULL,
        session_id TEXT, payload_json TEXT NOT NULL, origin_node TEXT);
    CREATE INDEX temp.local_event_type ON events(type,seq) WHERE origin_node IS NULL;
    CREATE TEMP TABLE event_log AS
        SELECT latest_seq AS last, latest_seq AS floor, latest_seq AS own_floor, 0 AS bytes
        FROM meta;";
/// Enough for an hour of normal work, at about 1 KB each.
const EVENTS_KEPT: i64 = 5000;
/// Some hold the whole output of a tool.
const EVENT_BYTES_KEPT: i64 = 32 << 20;

const PRUNED_TARGET_MAX_ENTRIES: usize = 512;

#[derive(Debug, Default)]
pub(crate) struct PrunedTargetLog {
    pub(crate) proven_since: i64,
    pub(crate) entries: Vec<(String, i64)>,
}

#[derive(Clone)]
pub struct Store {
    owner: Arc<str>,
    conn: Arc<Mutex<Connection>>,
    wake: broadcast::Sender<()>,
    owner_wake: broadcast::Sender<()>,
    pruned_target_log: Arc<Mutex<PrunedTargetLog>>,
    /// What the watchdog found when it looked at an open task last. It does not
    /// need what is only here after a restart.
    pub(crate) last_looks: Arc<Mutex<HashMap<String, crate::watchdog::Look>>>,
    pub(crate) asleep: Arc<Mutex<crate::sleep::Asleep>>,
}

enum TransactionKind {
    Read,
    OwnerWrite,
    PeerImport,
}

/// Only local topology and read state, never a recursive peer projection.
pub struct Snapshot {
    pub cursor: HostCursor,
    pub workspace: tree::WorkspaceSnapshot,
    pub pane_meta: Vec<read_state::PaneMeta>,
    pub pending_restore_pane_keys: Vec<String>,
    /// Text for these panes that may not have arrived.
    pub unsent: std::collections::BTreeMap<String, crate::sleep::Unsent>,
    pub pending_reply_dispatch_ids: Vec<String>,
    /// Pane key and instance of every headless worker that still takes work.
    pub workers: Vec<(String, String)>,
}

impl Store {
    /// The machine name that a database belongs to. None if there is no file.
    pub fn owner_of(path: impl AsRef<Path>) -> Result<Option<String>> {
        use rusqlite::OpenFlags;
        let path = path.as_ref();
        if !path.exists() {
            return Ok(None);
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)?;
        // A daemon that ends holds it for a moment.
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(conn.query_row("SELECT owner_node_id FROM meta", [], |r| r.get(0))?)
    }

    /// For a database that was put back as it was some time ago. What has come
    /// after that is gone, and its numbers will be given again: with a new epoch
    /// those who follow the events do not take the new ones for the old.
    pub fn begin_epoch(path: impl AsRef<Path>) -> Result<()> {
        use rusqlite::OpenFlags;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute(
            "UPDATE meta SET log_epoch=max(log_epoch+1,?)",
            [Utc::now().timestamp_micros()],
        )?;
        // Nothing is left beside the file, which can then be moved alone.
        let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        match busy {
            0 => Ok(()),
            _ => Err(Error::Conflict("the database is in use")),
        }
    }

    pub fn open(path: impl AsRef<Path>, owner: &str) -> Result<Self> {
        validate_node_name(owner)?;
        let mut path = path.as_ref();
        let physical;
        // The database contains full task documents and offline replies. Limit
        // access from creation without changing permissions on existing paths.
        if path != Path::new(":memory:") {
            if let Some(dir) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(dir)?;
                // SQLite NOFOLLOW also checks ancestors. Trust the configured
                // parent while preserving the check on the database itself.
                physical = dir
                    .canonicalize()?
                    .join(path.file_name().ok_or(Error::Invalid("database path"))?);
                path = &physical;
            }
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
            {
                Ok(_) => (),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => return Err(e.into()),
            }
        }
        // Treat configuration as a literal file path, never a SQLite URI.
        use rusqlite::OpenFlags;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let mut conn = Connection::open_with_flags(path, flags)?;
        conn.execute_batch("PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;")?;
        let mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if mode != "wal" && !(path == Path::new(":memory:") && mode == "memory") {
            return Err(Error::Conflict("WAL unavailable"));
        }
        conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: usize = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let found = version;
        let version = found % WITH_SLEEPERS;
        if version > MIGRATIONS.len() || found >= 2 * WITH_SLEEPERS {
            return Err(Error::Newer {
                path: path.display().to_string(),
                found,
                known: MIGRATIONS.len(),
            });
        }
        for (index, migration) in MIGRATIONS.iter().enumerate().skip(version) {
            for sql in *migration {
                tx.execute_batch(sql)?;
            }
            tx.pragma_update(None, "user_version", index + 1)?;
        }
        for sql in INDEXES {
            tx.execute_batch(sql)?;
        }
        crate::sleep::mark(&tx)?;
        if version == 0 {
            // Seed new files independently of OS boot, so replacing a lost
            // database does not routinely reuse the previous epoch.
            tx.execute(
                "INSERT INTO meta(singleton,owner_node_id,log_epoch) VALUES(1,?,?)",
                params![owner, Utc::now().timestamp_micros()],
            )?;
        }
        let stored: String = tx.query_row("SELECT owner_node_id FROM meta", [], |r| r.get(0))?;
        if stored != owner {
            if !is_unused(&tx)? {
                return Err(Error::Renamed {
                    path: path.display().to_string(),
                    stored,
                    owner: owner.into(),
                });
            }
            // What it has heard from others may be about another machine now, and
            // whoever has heard from it starts anew.
            tx.execute_batch("DELETE FROM peers_cache; DELETE FROM projection_cursors;")?;
            tx.execute(
                "UPDATE meta SET owner_node_id=?1,latest_seq=0,log_epoch=max(log_epoch+1,?2)",
                params![owner, Utc::now().timestamp_micros()],
            )?;
        }
        let has_history = cursor(&tx)?.seq > 0;
        tx.commit()?;
        // The space of a dropped table goes back to the disk. Without room for
        // the copy, or with the file in use, the next start tries again.
        let _ = shrink(&conn);
        conn.execute_batch(EVENTS)?;
        crate::dispatch::waits::prepare(&conn)?;
        // The same few dozen statements run several times a second.
        conn.set_prepared_statement_cache_capacity(128);
        let initial_proven_since = if has_history {
            Utc::now().timestamp()
        } else {
            0
        };
        let store = Self {
            owner: owner.into(),
            conn: Arc::new(Mutex::new(conn)),
            wake: broadcast::channel(256).0,
            owner_wake: broadcast::channel(256).0,
            pruned_target_log: Arc::new(Mutex::new(PrunedTargetLog {
                proven_since: initial_proven_since,
                entries: Vec::new(),
            })),
            last_looks: Default::default(),
            asleep: Default::default(),
        };
        crate::sleep::look_again(&store)?;
        Ok(store)
    }

    pub(crate) fn record_pruned_targets(&self, ids: &[String], now: i64, retention_secs: i64) {
        if ids.is_empty() {
            return;
        }
        let Ok(mut log) = self.pruned_target_log.lock() else {
            return;
        };
        let cutoff = now.saturating_sub(retention_secs);
        let mut proven_since = log.proven_since;
        log.entries.retain(|(_, ts)| {
            if *ts < cutoff {
                proven_since = proven_since.max(*ts);
                false
            } else {
                true
            }
        });
        for id in ids {
            if !log.entries.iter().any(|(existing, _)| existing == id) {
                log.entries.push((id.clone(), now));
            }
        }
        if log.entries.len() > PRUNED_TARGET_MAX_ENTRIES {
            let overflow = log.entries.len() - PRUNED_TARGET_MAX_ENTRIES;
            for (_, ts) in log.entries.drain(..overflow) {
                proven_since = proven_since.max(ts);
            }
        }
        log.proven_since = proven_since;
    }

    pub(crate) fn pruned_target_proof(&self, ids: &[String]) -> (Vec<String>, i64) {
        let Ok(log) = self.pruned_target_log.lock() else {
            return (Vec::new(), Utc::now().timestamp());
        };
        let hits = ids
            .iter()
            .filter(|id| log.entries.iter().any(|(existing, _)| existing == *id))
            .cloned()
            .collect();
        (hits, log.proven_since)
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    fn transaction<T>(
        &self,
        kind: TransactionKind,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
        then: impl FnOnce(&T) -> Result<()>,
    ) -> Result<T> {
        let behavior = match kind {
            TransactionKind::Read => TransactionBehavior::Deferred,
            TransactionKind::OwnerWrite | TransactionKind::PeerImport => {
                TransactionBehavior::Immediate
            }
        };
        let mut conn = self.conn.lock().map_err(|_| Error::Poisoned)?;
        let tx = conn.transaction_with_behavior(behavior)?;
        let before = if matches!(behavior, TransactionBehavior::Immediate) {
            Some(cursor(&tx)?)
        } else {
            None
        };
        let value = f(&tx)?;
        let changed = if let Some(before) = before {
            before != cursor(&tx)?
        } else {
            false
        };
        tx.commit()?;
        if changed {
            let _ = self.wake.send(());
            if matches!(kind, TransactionKind::OwnerWrite) {
                let _ = self.owner_wake.send(());
            }
        }
        then(&value)?;
        Ok(value)
    }

    pub(crate) fn write<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        self.transaction(TransactionKind::OwnerWrite, f, |_| Ok(()))
    }

    /// `then` runs if all was written, and before anybody else can look.
    /// So it must not use the store itself.
    pub(crate) fn write_then<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
        then: impl FnOnce(&T) -> Result<()>,
    ) -> Result<T> {
        self.transaction(TransactionKind::OwnerWrite, f, then)
    }

    /// Only for peer checkpoints and events marked with origin_node.
    pub(crate) fn write_peer_import<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.transaction(TransactionKind::PeerImport, f, |_| Ok(()))
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        self.transaction(TransactionKind::Read, f, |_| Ok(()))
    }

    /// Wakeups are hints after commit. Always read the persisted page for
    /// ordering and catch-up, including after a lagged subscription.
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.wake.subscribe()
    }

    /// Like subscribe(), but only for owner events and local log epoch changes.
    pub fn subscribe_owner(&self) -> broadcast::Receiver<()> {
        self.owner_wake.subscribe()
    }

    pub fn append_event(&self, kind: &str, session_id: Option<&str>, payload: Value) -> Result<()> {
        self.write(|tx| emit_session(tx, kind, session_id, payload))
    }

    pub fn cursor(&self) -> Result<HostCursor> {
        self.read(cursor)
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        let escaped_owner = self
            .owner
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        let target_prefix = format!("{escaped_owner}:%");
        self.read(|tx| {
            let pending_restore_pane_keys = {
                let mut stmt = tx.prepare(
                    "SELECT pane_key FROM persisted_agents WHERE pending_restore = 1
                     UNION SELECT pane_key FROM sleeping_agents ORDER BY pane_key",
                )?;
                stmt.query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            let pending_reply_dispatch_ids = {
                let mut stmt = tx.prepare(
                    "SELECT DISTINCT json_extract(report_json, '$.dispatchId')
                     FROM reply_outbox
                     WHERE status = 'pending_owner'
                       AND json_extract(report_json, '$.dispatchId') IS NOT NULL
                     UNION
                     SELECT dispatch_id
                     FROM dispatches
                     WHERE dispatch_id NOT LIKE 'reply-%'
                       AND dispatch_id NOT LIKE 'chconf-%'
                       AND dispatch_id NOT LIKE 'notice-%'
                       AND target_pane_key LIKE ?1 ESCAPE '\\'
                       AND status IN ('queued', 'applying', 'delivered')
                       AND watch_closed = 0",
                )?;
                stmt.query_map([&target_prefix], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            let workers = tx
                .prepare(
                    "SELECT worker_key,instance_id FROM headless_workers
                     WHERE state NOT IN ('stopped','promoted') ORDER BY worker_key",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Snapshot {
                cursor: cursor(tx)?,
                workspace: tree::snapshot(tx)?,
                pane_meta: read_state::snapshot(tx)?,
                pending_restore_pane_keys,
                unsent: crate::sleep::unsent(tx)?,
                pending_reply_dispatch_ids,
                workers,
            })
        })
    }

    pub fn rebuild_log(&self) -> Result<HostCursor> {
        self.write(|tx| {
            tx.execute("DELETE FROM events", [])?;
            tx.execute(
                "UPDATE event_log SET last=0,floor=0,own_floor=0,bytes=0",
                [],
            )?;
            tx.execute("UPDATE meta SET log_epoch=log_epoch+1,latest_seq=0", [])?;
            cursor(tx)
        })
    }

    /// To be called once after a start. Something may have changed without
    /// an event, or with one that nobody has read. So whoever knows the state
    /// from before has to read it again, even when the numbers agree.
    pub fn restart_log(&self) -> Result<()> {
        self.write(|tx| match cursor(tx)?.seq {
            0 => Ok(()),
            _ => gap(tx, true),
        })
    }

    pub fn prune_events(&self, keep_last: u32) -> Result<usize> {
        if keep_last == 0 {
            return Ok(0);
        }
        self.write(|tx| drop_through(tx, cursor(tx)?.seq - i64::from(keep_last)))
    }

    /// Delete only a continuous prefix strictly before the first event whose
    /// timestamp is at or after `cutoff_ts`. Late-arriving peer events with
    /// older timestamps after that point stay intact, so there are no holes.
    pub fn prune_events_before(&self, cutoff_ts: i64) -> Result<usize> {
        self.write(|tx| {
            let keep: Option<i64> = tx.query_row(
                "SELECT min(seq) FROM events WHERE ts>=?",
                [cutoff_ts],
                |r| r.get(0),
            )?;
            let through = match keep {
                Some(seq) => seq - 1,
                None => cursor(tx)?.seq,
            };
            drop_through(tx, through)
        })
    }

    /// Strict peer catch-up, including a cursor issued at an empty snapshot.
    pub fn events_since(
        &self,
        owner_node: &str,
        log_epoch: u64,
        after_seq: i64,
        limit: usize,
    ) -> Result<EventsResponse> {
        self.event_page(owner_node, Some(log_epoch), after_seq, limit, false)
    }

    /// On v1 only, zero requests the oldest available page, even after pruning.
    pub fn v1_events_since(&self, after_seq: i64, limit: usize) -> Result<EventsResponse> {
        self.event_page(self.owner(), None, after_seq, limit, false)
    }

    /// Gateway replay. Zero is the start of a fresh log.
    pub fn events_after(&self, after_seq: i64, limit: usize) -> Result<EventsResponse> {
        self.event_page(self.owner(), None, after_seq, limit, true)
    }

    fn event_page(
        &self,
        owner_node: &str,
        peer_epoch: Option<u64>,
        after_seq: i64,
        limit: usize,
        gateway: bool,
    ) -> Result<EventsResponse> {
        if after_seq < 0 {
            return Err(Error::Invalid("negative after_seq"));
        }
        if owner_node != self.owner() {
            return Err(Error::Forbidden);
        }
        let limit = if limit == 0 { 200 } else { limit.min(1000) };
        self.read(|tx| {
            let current = cursor(tx)?;
            let is_peer = peer_epoch.is_some();
            let (last, floor, own_floor): (i64, i64, i64) =
                tx.query_row("SELECT last,floor,own_floor FROM event_log", [], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
            let start = match () {
                // Another connection has written events, which are not here.
                () if last != current.seq => current.seq,
                () if is_peer => own_floor,
                () => floor,
            };
            let min = tx.query_row(
                "SELECT coalesce(min(seq),0) FROM events WHERE seq>?",
                [start],
                |r| r.get(0),
            )?;
            let from_oldest = after_seq == 0 && !is_peer && !gateway;
            let mut page = EventsResponse {
                latest_seq: current.seq,
                min_retained_seq: min,
                resync_required: peer_epoch.is_some_and(|epoch| epoch != current.log_epoch)
                    || after_seq > current.seq
                    || (after_seq < start && !from_oldest),
                ..Default::default()
            };
            if page.resync_required {
                return Ok(page);
            }
            let mut stmt = tx.prepare(
                "SELECT seq,ts,type,session_id,payload_json FROM events
                 WHERE seq>? AND (? OR origin_node IS NULL) ORDER BY seq LIMIT ?",
            )?;
            let mut rows = stmt.query(params![after_seq.max(start), !is_peer, limit + 1])?;
            while let Some(row) = rows.next()? {
                if page.events.len() == limit {
                    page.has_more = true;
                    break;
                }
                page.events.push(EventEnvelope {
                    seq: row.get(0)?,
                    ts: timestamp(row.get(1)?)?,
                    event_type: row.get(2)?,
                    session_id: row.get(3)?,
                    payload: serde_json::from_str(&row.get::<_, String>(4)?)?,
                });
            }
            Ok(page)
        })
    }

    /// A failed heartbeat invalidates completeness but retains the last known
    /// boot and watermark. Only a complete snapshot advances the cursor.
    /// Returns true only for an accepted transition between two known boots.
    pub fn cache_peer(
        &self,
        health: &PeerHealth,
        snapshot: Option<(u64, HostCursor)>,
    ) -> Result<bool> {
        validate_node_name(&health.node_id)?;
        if health.node_id == self.owner()
            || snapshot.is_some_and(|(_, c)| !health.online || c.seq < 0 || c.log_epoch == 0)
        {
            return Err(Error::Invalid("peer snapshot"));
        }
        self.write(|tx| {
            let previous = cached_peer(tx, &health.node_id)?;
            let (rev, mark) = snapshot.unwrap_or((0, HostCursor { log_epoch: 0, seq: 0 }));
            let changed = tx.execute(
                "INSERT INTO peers_cache(node_id,online,rtt_ms,boot_id,version,snapshot_complete,snapshot_rev,
                    log_epoch,latest_seq,error,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                 ON CONFLICT(node_id) DO UPDATE SET online=excluded.online,rtt_ms=excluded.rtt_ms,
                    boot_id=coalesce(nullif(excluded.boot_id,''),boot_id),
                    version=coalesce(nullif(excluded.version,''),version),
                    snapshot_complete=excluded.snapshot_complete,
                    snapshot_rev=CASE WHEN excluded.snapshot_complete THEN excluded.snapshot_rev ELSE snapshot_rev END,
                    log_epoch=CASE WHEN excluded.snapshot_complete THEN excluded.log_epoch ELSE log_epoch END,
                    latest_seq=CASE WHEN excluded.snapshot_complete THEN excluded.latest_seq ELSE latest_seq END,
                    error=excluded.error,updated_at=excluded.updated_at
                 WHERE updated_at<=excluded.updated_at AND
                    (NOT excluded.snapshot_complete OR excluded.log_epoch>log_epoch
                     OR (excluded.log_epoch=log_epoch AND (
                         (excluded.boot_id<>'' AND boot_id<>'' AND excluded.boot_id<>boot_id)
                         OR (excluded.latest_seq>=latest_seq AND excluded.snapshot_rev>=snapshot_rev)
                     )))",
                params![
                    health.node_id,
                    health.online,
                    health.rtt_ms,
                    health.boot_id,
                    health.version,
                    snapshot.is_some(),
                    rev,
                    mark.log_epoch,
                    mark.seq,
                    health.error,
                    health.updated_at.timestamp()
                ],
            )?;
            if changed != 0 {
                // Compare the effective values after SQL has preserved the
                // last known boot ID. RTT and cursor updates are cache-only.
                let host = cached_peer(tx, &health.node_id)?.ok_or(Error::NotFound)?;
                let rebooted = health.online && !host.boot_id.is_empty() && previous.as_ref()
                    .is_some_and(|old| !old.boot_id.is_empty() && old.boot_id != host.boot_id);
                if previous.is_none_or(|old| {
                    (old.online, old.snapshot_complete, &old.boot_id, &old.error)
                        != (host.online, host.snapshot_complete, &host.boot_id, &host.error)
                }) {
                    emit(tx, "host.status", json!(HostStatusEvent::from(&host)))?;
                }
                return Ok(rebooted);
            }
            Ok(false)
        })
    }

    /// The version that each machine had when it last answered.
    pub fn peer_versions(&self) -> Result<std::collections::HashMap<String, String>> {
        self.read(|tx| {
            let mut stmt = tx.prepare("SELECT node_id,version FROM peers_cache")?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn peers(&self) -> Result<Vec<HostSummary>> {
        self.read(|tx| {
            let mut stmt = tx.prepare("SELECT * FROM peers_cache ORDER BY node_id")?;
            stmt.query([])?.and_then(decode_peer).collect()
        })
    }
}

fn cached_peer(tx: &Transaction<'_>, node: &str) -> Result<Option<HostSummary>> {
    let mut stmt = tx.prepare_cached("SELECT * FROM peers_cache WHERE node_id=?")?;
    let mut rows = stmt.query([node])?;
    rows.next()?.map(decode_peer).transpose()
}

fn decode_peer(r: &rusqlite::Row<'_>) -> Result<HostSummary> {
    Ok(HostSummary {
        id: r.get("node_id")?,
        label: r.get("node_id")?,
        os: String::new(),
        online: r.get("online")?,
        rtt_ms: r.get("rtt_ms")?,
        boot_id: r.get("boot_id")?,
        snapshot_complete: r.get("snapshot_complete")?,
        snapshot_rev: r.get("snapshot_rev")?,
        log_epoch: r.get("log_epoch")?,
        latest_seq: r.get("latest_seq")?,
        error: r.get("error")?,
        updated_at: timestamp(r.get("updated_at")?)?,
    })
}

fn timestamp(seconds: i64) -> Result<chrono::DateTime<Utc>> {
    chrono::DateTime::from_timestamp(seconds, 0).ok_or(Error::Invalid("timestamp"))
}

/// Whether there is nothing yet that has the name of this machine in it. So any
/// table counts that is not known to be without it, also a later one.
fn is_unused(tx: &Transaction<'_>) -> Result<bool> {
    const WITHOUT: [&str; 5] = [
        "meta",
        "peers_cache",
        "projection_cursors",
        "devices",
        "sleep_settings",
    ];
    let tables = tx
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for table in tables.iter().filter(|name| !WITHOUT.contains(&&***name)) {
        let sql = format!("SELECT EXISTS(SELECT 1 FROM \"{table}\")");
        if tx.query_row(&sql, [], |r| r.get(0))? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn cursor(tx: &Transaction<'_>) -> Result<HostCursor> {
    Ok(tx
        .prepare_cached("SELECT log_epoch,latest_seq FROM meta")?
        .query_row([], |r| {
            Ok(HostCursor {
                log_epoch: r.get(0)?,
                seq: r.get(1)?,
            })
        })?)
}

pub(crate) fn emit(tx: &Transaction<'_>, kind: &str, payload: Value) -> Result<()> {
    emit_session(tx, kind, None, payload)
}

pub(crate) fn emit_session(
    tx: &Transaction<'_>,
    kind: &str,
    session_id: Option<&str>,
    payload: Value,
) -> Result<()> {
    append(tx, kind, session_id, payload, None)
}

/// `origin` is the peer that an event comes from, and its time there.
pub(crate) fn append(
    tx: &Transaction<'_>,
    kind: &str,
    session_id: Option<&str>,
    payload: Value,
    origin: Option<(&str, i64)>,
) -> Result<()> {
    let payload = serde_json::to_string(&payload)?;
    let seq: i64 = tx.query_row(
        "UPDATE meta SET latest_seq=latest_seq+1 RETURNING latest_seq",
        [],
        |r| r.get(0),
    )?;
    tx.prepare_cached(
        "INSERT INTO events(seq,ts,type,session_id,payload_json,origin_node)
         VALUES(?,coalesce(?,unixepoch()),?,?,?,?)",
    )?
    .execute(params![
        seq,
        origin.map(|o| o.1),
        kind,
        session_id,
        payload,
        origin.map(|o| o.0)
    ])?;
    let bytes: i64 = tx
        .prepare_cached(
            "UPDATE event_log SET last=?1, bytes=bytes+?2,
                floor=iif(last=?1-1,floor,?1-1), own_floor=iif(last=?1-1,own_floor,?1-1)
             RETURNING bytes",
        )?
        .query_row(params![seq, payload.len() as i64], |r| r.get(0))?;
    let mut through = seq - EVENTS_KEPT;
    let mut excess = bytes - EVENT_BYTES_KEPT;
    if excess > 0 {
        let mut stmt = tx.prepare(
            "SELECT seq,octet_length(payload_json) FROM events WHERE seq<? ORDER BY seq",
        )?;
        let mut rows = stmt.query([seq])?;
        while excess > 0
            && let Some(row) = rows.next()?
        {
            through = through.max(row.get(0)?);
            excess -= row.get::<_, i64>(1)?;
        }
    }
    drop_through(tx, through)?;
    Ok(())
}

/// Forget the events up to `seq`.
fn drop_through(tx: &Transaction<'_>, seq: i64) -> Result<usize> {
    let (bytes, own): (i64, i64) = tx
        .prepare_cached(
            "SELECT coalesce(sum(octet_length(payload_json)),0),
                coalesce(max(iif(origin_node IS NULL,seq,0)),0)
             FROM events WHERE seq<=?",
        )?
        .query_row([seq], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let deleted = tx
        .prepare_cached("DELETE FROM events WHERE seq<=?")?
        .execute([seq])?;
    if deleted > 0 {
        tx.prepare_cached(
            "UPDATE event_log SET bytes=bytes-?, floor=max(floor,?), own_floor=max(own_floor,?)",
        )?
        .execute([bytes, seq, own])?;
    }
    Ok(deleted)
}

/// Changes without events: clients have to read the state again. Peers only if
/// the changes are ours, as they never get what came from another node.
pub(crate) fn gap(tx: &Transaction<'_>, is_own: bool) -> Result<()> {
    let seq: i64 = tx.query_row(
        "UPDATE meta SET latest_seq=latest_seq+1 RETURNING latest_seq",
        [],
        |r| r.get(0),
    )?;
    tx.execute(
        "UPDATE event_log SET last=?1, floor=?1,
            own_floor=iif(?2 OR last!=?1-1,?1,own_floor)",
        params![seq, is_own],
    )?;
    Ok(())
}

fn shrink(conn: &Connection) -> rusqlite::Result<()> {
    let count = |name| conn.pragma_query_value(None, name, |r| r.get::<_, i64>(0));
    let free = count("freelist_count")?;
    if free > 256 && free * 4 > count("page_count")? {
        conn.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);")?;
    }
    Ok(())
}

pub fn resync_event(after_seq: i64, page: &EventsResponse) -> EventEnvelope {
    EventEnvelope {
        seq: 0,
        ts: Utc::now(),
        event_type: "resync.required".into(),
        session_id: None,
        payload: json!(ResyncRequiredPayload {
            after_seq,
            min_retained_seq: page.min_retained_seq,
            latest_seq: page.latest_seq
        }),
    }
}

#[cfg(test)]
mod tests;
