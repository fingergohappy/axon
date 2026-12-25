//! The owner commits the append and its event before publishing the file.
//! A pending projection can be retried after either side of the atomic rename.
//! Only local file operations run inside the serialized writer transaction.

mod document;
mod markdown;
#[cfg(test)]
mod tests;

use std::{path::Path, sync::Arc};

use axon_proto::{
    address::ChannelId,
    v2::{ChannelAppendRequest, ChannelMeta, DispatchRequest},
};
use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;
use uuid::Uuid;

use crate::{Error, Result, Store, emit};
use document::{Document, Workspace};
pub(crate) use markdown::validate_report;
pub use markdown::{embed, is_report_section, prose_lines, sections};

// Limit the complete UTF-8 projection, including separators and headings.
const MAX_DOCUMENT_BYTES: usize = 8 * 1024 * 1024;

fn check_size(bytes: usize) -> Result<()> {
    if bytes > MAX_DOCUMENT_BYTES {
        return Err(Error::Invalid("channel document exceeds 8 MiB"));
    }
    Ok(())
}

pub(crate) const SCHEMA: &str = "
CREATE TABLE channels (
    owner_node_id TEXT NOT NULL, channel_id TEXT NOT NULL, doc_path TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
    pending INTEGER NOT NULL, disk_stamp TEXT UNIQUE,
    PRIMARY KEY(owner_node_id, channel_id)
) STRICT;
CREATE TABLE channel_sections (
    owner_node_id TEXT NOT NULL, channel_id TEXT NOT NULL, section_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL, dispatch_id TEXT, round INTEGER,
    request_json TEXT, markdown TEXT NOT NULL,
    PRIMARY KEY(owner_node_id, channel_id, section_id),
    UNIQUE(owner_node_id, channel_id, ordinal),
    FOREIGN KEY(owner_node_id, channel_id) REFERENCES channels(owner_node_id, channel_id)
) STRICT;
";

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoverReport {
    pub recovered: usize,
    pub failed: Vec<(ChannelId, String)>,
}

#[derive(Clone)]
pub struct ChannelService {
    store: Store,
    roots: Arc<[Workspace]>,
    unrestricted: bool,
}

impl ChannelService {
    /// Pin existing, absolute workspace roots. An empty list authorizes nothing.
    pub fn new(store: Store, allowed_workspaces: &[String]) -> Result<Self> {
        let roots = allowed_workspaces
            .iter()
            .map(|path| Workspace::new(path))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            store,
            roots: roots.into(),
            unrestricted: false,
        })
    }

    /// Allow channel documents in any directory accessible to the daemon user.
    pub fn new_unrestricted(store: Store) -> Result<Self> {
        Ok(Self {
            store,
            roots: Arc::from([]),
            unrestricted: true,
        })
    }

    fn open_doc(&self, path: &Path, create: bool) -> Result<Document<'_>> {
        if self.unrestricted {
            Document::open_unrestricted(path, create)
        } else {
            Document::open(&self.roots, path, create)
        }
    }

    /// Local submissions only. Replace a workspace path with a stable opaque
    /// ID before hashing or forwarding the request. Peer input must go directly
    /// through DispatchRequest::validate_for_peer and never reach this method.
    pub fn prepare_dispatch(&self, mut request: DispatchRequest) -> Result<DispatchRequest> {
        request.validate()?;
        if request.sender_node_id != self.store.owner() {
            return Err(Error::Forbidden);
        }
        if let Some(path) = request.doc_path.take() {
            request.channel_id = Some(self.register(path)?.channel_id);
        }
        request.validate_for_peer()?;
        Ok(request)
    }

    /// With exactly one allowed workspace, the path can also be relative to it.
    /// The task is a complete Markdown document containing a Task heading.
    /// A channel may contain at most 8 MiB, including all appended sections.
    pub fn create(&self, path: impl AsRef<Path>, task: &str) -> Result<ChannelMeta> {
        check_size(task.len())?;
        markdown::validate_initial(task)?;
        self.host(path.as_ref(), Some(task))
    }

    /// Import an existing local task verbatim. Subsequent registrations verify
    /// its projection instead of reimporting out-of-band edits.
    pub fn register(&self, path: impl AsRef<Path>) -> Result<ChannelMeta> {
        self.host(path.as_ref(), None)
    }

    fn host(&self, path: &Path, initial: Option<&str>) -> Result<ChannelMeta> {
        let owner = self.store.owner();
        self.store.write(|tx| {
            let file = self.open_doc(path, initial.is_some())?;
            let path = file.path();
            let mut existing: Option<String> = tx
                .query_row(
                    "SELECT channel_id FROM channels WHERE doc_path=?",
                    [&path],
                    |row| row.get(0),
                )
                .optional()?;
            // APFS can resolve multiple spellings to the same file. Never
            // case-fold paths on case-sensitive hosts or rebind the original
            // name. project() still checks its authorization and disk stamp.
            let mut disk = None;
            if existing.is_none() {
                disk = file.load()?;
                if let Some(old) = &disk {
                    existing = tx
                        .query_row(
                            "SELECT channel_id FROM channels WHERE disk_stamp=?",
                            [&old.stamp],
                            |row| row.get(0),
                        )
                        .optional()?;
                }
            }
            let id = if let Some(id) = existing {
                if let Some(task) = initial
                    && !tx.query_row(
                        "SELECT markdown=? FROM channel_sections
                         WHERE owner_node_id=? AND channel_id=? AND ordinal=0",
                        [task, owner, &id],
                        |row| row.get::<_, bool>(0),
                    )?
                {
                    return Err(Error::Conflict("different task registered at this path"));
                }
                ChannelId::new(owner, id)?
            } else {
                let task = match (initial, disk.as_ref()) {
                    (Some(text), Some(old)) if text != old.text => {
                        return Err(Error::Conflict("document already exists"));
                    }
                    (Some(text), _) => text,
                    (None, Some(old)) => {
                        markdown::validate_initial(&old.text)?;
                        &old.text
                    }
                    (None, None) => return Err(Error::NotFound),
                };
                let id = ChannelId::new(owner, Uuid::new_v4().to_string())?;
                let now = Utc::now().timestamp();
                tx.execute(
                    "INSERT INTO channels(owner_node_id,channel_id,doc_path,
                     created_at,updated_at,pending,disk_stamp) VALUES(?1,?2,?3,?4,?4,?5,?6)",
                    params![
                        owner,
                        id.id(),
                        path,
                        now,
                        disk.is_none(),
                        disk.as_ref().map(|d| &d.stamp)
                    ],
                )?;
                // Empty ID is reserved for the imported document. validate_id
                // excludes it for every caller-provided section.
                tx.execute(
                    "INSERT INTO channel_sections(owner_node_id,channel_id,section_id,ordinal,markdown)
                     VALUES(?,?,'',0,?)",
                    params![owner, id.id(), task],
                )?;
                emit(tx, "channel.created", json!({"channelId": id}))?;
                id
            };
            // Project inside the same transaction so a failed initial write
            // rolls back the newly inserted channel row instead of leaving pending=1.
            Ok(self.project(tx, &id)?.0)
        })
    }

    /// Peer reads return only the log contents, never local path metadata.
    pub fn read(&self, id: &ChannelId) -> Result<String> {
        self.store.write(|tx| Ok(self.project(tx, id)?.1))
    }

    /// Adopt the current on-disk contents of an externally edited channel
    /// document while preserving recorded section IDs for idempotency. If a
    /// pending section had not yet been published to disk, it is materialized
    /// on top of the accepted disk content.
    pub fn accept_external_edit(&self, id: &ChannelId) -> Result<ChannelMeta> {
        let owner = self.store.owner();
        if id.owner_node_id() != owner {
            return Err(Error::Forbidden);
        }
        self.store.write(|tx| self.accept_in_tx(tx, id))
    }

    /// Resolve a local channel document by path (without running `project()`)
    /// and adopt its current on-disk contents.
    pub fn accept_external_edit_by_path(&self, path: impl AsRef<Path>) -> Result<ChannelMeta> {
        let owner = self.store.owner();
        self.store.write(|tx| {
            let file = self.open_doc(path.as_ref(), false)?;
            let doc_path = file.path();
            let id: Option<String> = tx
                .query_row(
                    "SELECT channel_id FROM channels WHERE owner_node_id=? AND doc_path=?",
                    params![owner, &doc_path],
                    |row| row.get(0),
                )
                .optional()?;
            let id = id.ok_or(Error::NotFound)?;
            let cid = ChannelId::new(owner, id)?;
            self.accept_in_tx(tx, &cid)
        })
    }

    fn accept_in_tx(&self, tx: &Transaction<'_>, id: &ChannelId) -> Result<ChannelMeta> {
        let owner = self.store.owner();
        let key = [owner, id.id()];
        let (doc_path, created, pending): (String, i64, bool) = tx
            .query_row(
                "SELECT doc_path,created_at,pending FROM channels
                 WHERE owner_node_id=? AND channel_id=?",
                key,
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        let file = self.open_doc(Path::new(&doc_path), false)?;
        let disk = file.load()?.ok_or(Error::NotFound)?;
        check_size(disk.text.len())?;

        let now = Utc::now().timestamp();
        let max_ordinal: i64 = tx.query_row(
            "SELECT coalesce(max(ordinal), 0) FROM channel_sections
             WHERE owner_node_id=? AND channel_id=?",
            key,
            |r| r.get(0),
        )?;

        if !pending || max_ordinal == 0 {
            tx.execute(
                "UPDATE channel_sections SET markdown=''
                 WHERE owner_node_id=? AND channel_id=? AND ordinal>0",
                key,
            )?;
            tx.execute(
                "UPDATE channel_sections SET markdown=?3
                 WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal=0",
                params![owner, id.id(), &disk.text],
            )?;
            tx.execute(
                "UPDATE channels SET disk_stamp=?3, pending=0, updated_at=?4
                 WHERE owner_node_id=?1 AND channel_id=?2",
                params![owner, id.id(), &disk.stamp, now],
            )?;
            emit(tx, "channel.accepted", json!({"channelId": id}))?;
            return Ok(ChannelMeta {
                channel_id: id.clone(),
                owner_node_id: owner.to_owned(),
                doc_path,
                created_at: DateTime::from_timestamp(created, 0)
                    .ok_or(Error::Invalid("channel creation time"))?,
                updated_at: DateTime::from_timestamp(now, 0)
                    .ok_or(Error::Invalid("channel update time"))?,
            });
        }

        // Pending projection: preserve the unprojected trailing section on top
        // of the accepted disk text unless the disk already ends with it.
        let last_markdown: String = tx.query_row(
            "SELECT markdown FROM channel_sections
             WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal=?3",
            params![owner, id.id(), max_ordinal],
            |r| r.get(0),
        )?;
        let trimmed_last = last_markdown.trim_start_matches('\n');
        let already_on_disk = !trimmed_last.is_empty() && disk.text.ends_with(trimmed_last);
        tx.execute(
            "UPDATE channel_sections SET markdown=''
             WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal>0 AND ordinal<?3",
            params![owner, id.id(), max_ordinal],
        )?;
        tx.execute(
            "UPDATE channel_sections SET markdown=?3
             WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal=0",
            params![owner, id.id(), &disk.text],
        )?;
        if already_on_disk {
            tx.execute(
                "UPDATE channel_sections SET markdown=''
                 WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal=?3",
                params![owner, id.id(), max_ordinal],
            )?;
            tx.execute(
                "UPDATE channels SET disk_stamp=?3, pending=0, updated_at=?4
                 WHERE owner_node_id=?1 AND channel_id=?2",
                params![owner, id.id(), &disk.stamp, now],
            )?;
            emit(tx, "channel.accepted", json!({"channelId": id}))?;
            return Ok(ChannelMeta {
                channel_id: id.clone(),
                owner_node_id: owner.to_owned(),
                doc_path,
                created_at: DateTime::from_timestamp(created, 0)
                    .ok_or(Error::Invalid("channel creation time"))?,
                updated_at: DateTime::from_timestamp(now, 0)
                    .ok_or(Error::Invalid("channel update time"))?,
            });
        }
        let separator = if disk.text.ends_with("\n\n") {
            ""
        } else if disk.text.ends_with('\n') {
            "\n"
        } else {
            "\n\n"
        };
        let normalized_last = format!("{separator}{trimmed_last}");
        check_size(disk.text.len() + normalized_last.len())?;
        tx.execute(
            "UPDATE channel_sections SET markdown=?4
             WHERE owner_node_id=?1 AND channel_id=?2 AND ordinal=?3",
            params![owner, id.id(), max_ordinal, &normalized_last],
        )?;
        tx.execute(
            "UPDATE channels SET disk_stamp=?3, pending=1, updated_at=?4
             WHERE owner_node_id=?1 AND channel_id=?2",
            params![owner, id.id(), &disk.stamp, now],
        )?;
        let (meta, _) = self.project(tx, id)?;
        emit(tx, "channel.accepted", json!({"channelId": id}))?;
        Ok(meta)
    }

    /// Retry with the original request (including section_id) after any I/O
    /// failure. Success confirms the log and its durable file projection.
    pub fn append(&self, id: &ChannelId, req: &ChannelAppendRequest) -> Result<()> {
        self.record(id, req)?;
        self.read(id)?;
        Ok(())
    }

    fn record(&self, id: &ChannelId, req: &ChannelAppendRequest) -> Result<()> {
        let section = markdown::section(req)?;
        let request = serde_json::to_string(req)?;
        let owner = self.store.owner();
        self.store.write(|tx| {
            let (_, text) = self.project(tx, id)?;
            let old: Option<String> = tx
                .query_row(
                    "SELECT request_json FROM channel_sections
                     WHERE owner_node_id=? AND channel_id=? AND section_id=?",
                    params![owner, id.id(), req.section_id],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(old) = old {
                if old == request {
                    return Ok(());
                }
                return Err(Error::Conflict("different request for section ID"));
            }
            let separator = if text.ends_with("\n\n") {
                ""
            } else if text.ends_with('\n') {
                "\n"
            } else {
                "\n\n"
            };
            // Check after deduplication so a retry at the limit still succeeds.
            // No oversized append or event may commit before projection.
            check_size(text.len() + separator.len() + section.len())?;
            tx.execute(
                "INSERT INTO channel_sections(owner_node_id,channel_id,section_id,ordinal,
                 dispatch_id,round,request_json,markdown)
                 SELECT ?1,?2,?3,max(ordinal)+1,?4,?5,?6,?7
                 FROM channel_sections WHERE owner_node_id=?1 AND channel_id=?2",
                params![
                    owner,
                    id.id(),
                    req.section_id,
                    req.dispatch_id,
                    req.round,
                    request,
                    format!("{separator}{section}")
                ],
            )?;
            tx.execute(
                "UPDATE channels SET pending=1,updated_at=? WHERE owner_node_id=? AND channel_id=?",
                params![Utc::now().timestamp(), owner, id.id()],
            )?;
            emit(
                tx,
                "channel.appended",
                json!({
                    "channelId": id, "sectionId": req.section_id, "kind": req.kind,
                    "dispatchId": req.dispatch_id, "round": req.round
                }),
            )
        })
    }

    /// Attempt every pending file and isolate individual projection errors so
    /// one unwritable or externally modified document never blocks others or
    /// daemon startup.
    pub fn recover_pending(&self) -> Result<RecoverReport> {
        let ids = self.store.read(|tx| {
            let mut stmt = tx.prepare("SELECT channel_id FROM channels WHERE pending=1")?;
            Ok(stmt
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        let mut report = RecoverReport::default();
        for id in &ids {
            let cid = ChannelId::new(self.store.owner(), id)?;
            match self.read(&cid) {
                Ok(_) => report.recovered += 1,
                Err(error) => report.failed.push((cid, error.to_string())),
            }
        }
        Ok(report)
    }

    // Always reload the current log under BEGIN IMMEDIATE. A second caller may
    // already have materialized this request and committed a newer section.
    fn project(&self, tx: &Transaction<'_>, id: &ChannelId) -> Result<(ChannelMeta, String)> {
        let owner = self.store.owner();
        if id.owner_node_id() != owner {
            return Err(Error::Forbidden);
        }
        let key = [owner, id.id()];
        let (doc_path, created, updated, pending, stamp): (String, i64, i64, bool, Option<String>) =
            tx.query_row(
                "SELECT doc_path,created_at,updated_at,pending,disk_stamp FROM channels
                 WHERE owner_node_id=? AND channel_id=?",
                key,
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?
            .ok_or(Error::NotFound)?;
        let file = self.open_doc(Path::new(&doc_path), false)?;
        let disk = file.load()?;
        let mut stmt = tx.prepare(
            "SELECT markdown FROM channel_sections WHERE owner_node_id=? AND channel_id=? ORDER BY ordinal"
        )?;
        let mut text = String::new();
        let mut rows = stmt.query(key)?;
        while let Some(row) = rows.next()? {
            let section = row
                .get_ref(0)?
                .as_str()
                .map_err(|_| Error::Invalid("channel markdown"))?;
            check_size(text.len() + section.len())?;
            text.push_str(section);
        }
        let actual = disk.as_ref().map(|d| d.stamp.as_str());
        let matches_log = disk.as_ref().is_some_and(|v| v.text == text);
        if !pending && (actual != stamp.as_deref() || !matches_log) {
            return Err(Error::Conflict("external document edit"));
        }
        if pending {
            let next = match disk.as_ref() {
                Some(current) if matches_log => {
                    // Rename succeeded before a crash or failed DB commit.
                    file.sync()?;
                    current.stamp.clone()
                }
                _ if actual == stamp.as_deref() => file.publish(&text, actual)?,
                _ => return Err(Error::Conflict("external edit during channel projection")),
            };
            tx.execute(
                "UPDATE channels SET disk_stamp=?, pending=0 WHERE owner_node_id=? AND channel_id=?",
                params![next, owner, id.id()],
            )?;
        }
        let meta = ChannelMeta {
            channel_id: id.clone(),
            owner_node_id: owner.to_owned(),
            doc_path,
            created_at: DateTime::from_timestamp(created, 0)
                .ok_or(Error::Invalid("channel creation time"))?,
            updated_at: DateTime::from_timestamp(updated, 0)
                .ok_or(Error::Invalid("channel update time"))?,
        };
        Ok((meta, text))
    }
}
