use std::{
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

/// Retain only the most recent 24 hours of events (continuous prefix).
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
];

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
    pub pending_reply_dispatch_ids: Vec<String>,
    /// Pane key and instance of every headless worker that still takes work.
    pub workers: Vec<(String, String)>,
}

impl Store {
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
        if version > MIGRATIONS.len() {
            return Err(Error::Conflict("unsupported schema version"));
        }
        for (index, migration) in MIGRATIONS.iter().enumerate().skip(version) {
            for sql in *migration {
                tx.execute_batch(sql)?;
            }
            tx.pragma_update(None, "user_version", index + 1)?;
        }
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
            return Err(Error::Conflict("database belongs to another owner"));
        }
        tx.commit()?;
        let has_history: bool =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM events)", [], |r| r.get(0))?;
        let initial_proven_since = if has_history {
            Utc::now().timestamp()
        } else {
            0
        };
        Ok(Self {
            owner: owner.into(),
            conn: Arc::new(Mutex::new(conn)),
            wake: broadcast::channel(256).0,
            owner_wake: broadcast::channel(256).0,
            pruned_target_log: Arc::new(Mutex::new(PrunedTargetLog {
                proven_since: initial_proven_since,
                entries: Vec::new(),
            })),
        })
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
        Ok(value)
    }

    pub(crate) fn write<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        self.transaction(TransactionKind::OwnerWrite, f)
    }

    /// Only for peer checkpoints and events marked with origin_node.
    pub(crate) fn write_peer_import<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.transaction(TransactionKind::PeerImport, f)
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        self.transaction(TransactionKind::Read, f)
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
                    "SELECT pane_key FROM persisted_agents WHERE pending_restore = 1 ORDER BY pane_key",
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
                pending_reply_dispatch_ids,
                workers,
            })
        })
    }

    pub fn rebuild_log(&self) -> Result<HostCursor> {
        self.write(|tx| {
            tx.execute("DELETE FROM events", [])?;
            tx.execute("UPDATE meta SET log_epoch=log_epoch+1,latest_seq=0", [])?;
            cursor(tx)
        })
    }

    pub fn prune_events(&self, keep_last: u32) -> Result<usize> {
        if keep_last == 0 {
            return Ok(0);
        }
        self.write(|tx| {
            Ok(tx.execute(
                "DELETE FROM events WHERE owner_node=? AND log_epoch=(SELECT log_epoch FROM meta)
             AND seq <= (SELECT latest_seq FROM meta)-?",
                params![self.owner(), keep_last],
            )?)
        })
    }

    /// Delete only a continuous prefix strictly before the first event whose
    /// timestamp is at or after `cutoff_ts`. Late-arriving peer events with
    /// older timestamps after that point stay intact so `min_retained_seq`
    /// never hides holes.
    pub fn prune_events_before(&self, cutoff_ts: i64) -> Result<usize> {
        self.write(|tx| {
            let current = cursor(tx)?;
            let first_keep: Option<i64> = tx.query_row(
                "SELECT min(seq) FROM events
                 WHERE owner_node=?1 AND log_epoch=?2 AND ts>=?3",
                params![self.owner(), current.log_epoch, cutoff_ts],
                |r| r.get(0),
            )?;
            let deleted = match first_keep {
                Some(keep_seq) => tx.execute(
                    "DELETE FROM events
                     WHERE owner_node=?1 AND log_epoch=?2 AND seq<?3",
                    params![self.owner(), current.log_epoch, keep_seq],
                )?,
                None => tx.execute(
                    "DELETE FROM events
                     WHERE owner_node=?1 AND log_epoch=?2",
                    params![self.owner(), current.log_epoch],
                )?,
            };
            Ok(deleted)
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

    /// Gateway replay. Zero starts a fresh log. After pruning even the cursor
    /// immediately preceding the first retained event needs a new snapshot.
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
            let min: i64 = tx.query_row(
                "SELECT coalesce(min(seq),0) FROM events WHERE owner_node=? AND log_epoch=?",
                params![owner_node, current.log_epoch],
                |r| r.get(0),
            )?;
            let log_epoch = peer_epoch.unwrap_or(current.log_epoch);
            let pruned_all = min == 0 && current.seq > 0;
            let mut page = EventsResponse {
                latest_seq: current.seq,
                min_retained_seq: min,
                resync_required: log_epoch != current.log_epoch
                    || after_seq > current.seq
                    || (pruned_all
                        && after_seq < current.seq
                        && !(peer_epoch.is_none() && !gateway && after_seq == 0))
                    || (gateway && min > 1 && after_seq < min)
                    || (after_seq < min - 1 && !(peer_epoch.is_none() && after_seq == 0)),
                ..Default::default()
            };
            if page.resync_required {
                return Ok(page);
            }
            let mut stmt = tx.prepare(
                "SELECT seq,ts,type,session_id,payload_json FROM events
                 WHERE owner_node=? AND log_epoch=? AND seq>?
                 AND (? OR origin_node IS NULL) ORDER BY seq LIMIT ?",
            )?;
            let mut rows = stmt.query(params![
                owner_node,
                log_epoch,
                after_seq,
                peer_epoch.is_none(),
                limit + 1
            ])?;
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
                    boot_id=coalesce(nullif(excluded.boot_id,''),boot_id),version=excluded.version,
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

pub(crate) fn cursor(tx: &Transaction<'_>) -> Result<HostCursor> {
    Ok(
        tx.query_row("SELECT log_epoch,latest_seq FROM meta", [], |r| {
            Ok(HostCursor {
                log_epoch: r.get(0)?,
                seq: r.get(1)?,
            })
        })?,
    )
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
    tx.execute("UPDATE meta SET latest_seq=latest_seq+1", [])?;
    tx.execute(
        "INSERT INTO events(owner_node,log_epoch,seq,ts,type,session_id,payload_json)
        SELECT owner_node_id,log_epoch,latest_seq,unixepoch(),?,?,? FROM meta",
        params![kind, session_id, serde_json::to_string(&payload)?],
    )?;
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
