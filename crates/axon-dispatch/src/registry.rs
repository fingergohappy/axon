//! Device credentials stay out of the event log. Sync readers use the
//! versioned record, including its tombstone even after re-registration.
use crate::{Error, Result, Store, emit, store::emit_session};
use axon_proto::v1::{DeviceRecord, MediaRecord};
use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;
use uuid::Uuid;

pub(crate) const SCHEMA: &str = "
CREATE TABLE devices (
    device_id TEXT PRIMARY KEY, data_json TEXT NOT NULL,
    field_versions TEXT GENERATED ALWAYS AS (data_json -> 'fieldVersions'),
    revoked_version INTEGER GENERATED ALWAYS AS (data_json ->> 'revokedVersion'),
    revoked_at TEXT GENERATED ALWAYS AS (data_json ->> 'revokedAt')
) STRICT;
CREATE TABLE media (
    id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES sessions(id),
    content_type TEXT NOT NULL, size_bytes INTEGER NOT NULL CHECK(size_bytes>=0),
    storage_path TEXT NOT NULL, created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX media_session ON media(session_id);
";

#[derive(Clone)]
pub struct DeviceService(Store);

fn device(tx: &Transaction<'_>, id: &str) -> Result<Option<DeviceRecord>> {
    let raw = tx
        .query_row(
            "SELECT data_json FROM devices WHERE device_id=?",
            [id],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    Ok(raw.map(|s| serde_json::from_str(&s)).transpose()?)
}

/// Version wins first, including the revocation watermark. Break independent
/// same-version edits deterministically on all peers, preferring explicit clear.
fn merge_fields(current: &mut DeviceRecord, next: &DeviceRecord) {
    if (next.revoked_version, next.revoked_at) > (current.revoked_version, current.revoked_at) {
        current.revoked_version = next.revoked_version;
        current.revoked_at = next.revoked_at;
    }
    macro_rules! merge {
        ($field:ident) => {{
            let old = &mut current.field_versions.$field;
            let incoming = next.field_versions.$field;
            if current.revoked_version >= *old && current.revoked_version >= incoming {
                *old = current.revoked_version;
                current.$field.clear();
            } else if (incoming, next.$field.is_empty(), &next.$field)
                > (*old, current.$field.is_empty(), &current.$field)
            {
                *old = incoming;
                current.$field.clone_from(&next.$field);
            }
        }};
    }
    merge!(apns_token);
    merge!(environment);
    merge!(live_activity_token);
    merge!(session_id);
    merge!(bark_url);
    merge!(relay_token);
    macro_rules! merge_flag {
        ($field:ident) => {{
            let old = &mut current.field_versions.$field;
            let incoming = next.field_versions.$field;
            if current.revoked_version >= *old && current.revoked_version >= incoming {
                *old = current.revoked_version;
                current.$field = None;
            } else if (incoming, next.$field.is_none(), next.$field)
                > (*old, current.$field.is_none(), current.$field)
            {
                *old = incoming;
                current.$field = next.$field;
            }
        }};
    }
    merge_flag!(mute_when_desktop_active);
    merge_flag!(muted);
    current.updated_at = current.updated_at.max(next.updated_at);
}

impl DeviceService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    /// Delivery enumerates identities only. Read current credentials and
    /// eligibility immediately before claiming each push.
    pub fn ids(&self) -> Result<Vec<String>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare("SELECT device_id FROM devices ORDER BY device_id")?;
            Ok(stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn list(&self) -> Result<Vec<DeviceRecord>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare("SELECT data_json FROM devices ORDER BY device_id")?;
            stmt.query([])?
                .and_then(|row| Ok(serde_json::from_str(&row.get::<_, String>(0)?)?))
                .collect()
        })
    }
    pub fn get(&self, id: &str) -> Result<Option<DeviceRecord>> {
        self.0.read(|tx| device(tx, id))
    }

    pub fn merge(&self, next: &DeviceRecord) -> Result<DeviceRecord> {
        if next.device_id.trim().is_empty()
            || (next.revoked_version > 0) != next.revoked_at.is_some()
        {
            return Err(Error::Invalid("device identity or tombstone"));
        }
        // Canonicalize subsecond timestamps before comparing persisted records.
        let next: DeviceRecord = serde_json::from_value(serde_json::to_value(next)?)?;
        self.0.write(|tx| {
            let old = device(tx, &next.device_id)?;
            let mut merged = old.clone().unwrap_or_else(|| DeviceRecord {
                device_id: next.device_id.clone(),
                ..Default::default()
            });
            merge_fields(&mut merged, &next);
            if old.as_ref() != Some(&merged) {
                tx.execute(
                    "INSERT INTO devices(device_id,data_json) VALUES(?,?)
                    ON CONFLICT(device_id) DO UPDATE SET data_json=excluded.data_json",
                    params![merged.device_id, serde_json::to_string(&merged)?],
                )?;
                emit(
                    tx,
                    "device.updated",
                    json!({"deviceId":merged.device_id,"revokedVersion":merged.revoked_version}),
                )?;
            }
            Ok(merged)
        })
    }

    pub fn revoke(&self, id: &str, version: u64, at: DateTime<Utc>) -> Result<DeviceRecord> {
        self.merge(&DeviceRecord {
            device_id: id.to_owned(),
            revoked_version: version,
            revoked_at: Some(at),
            updated_at: at,
            ..Default::default()
        })
    }
}

#[derive(Clone)]
pub struct MediaService(Store);

/// `/clear` and `/resume` change the conversation of a session.
pub(crate) const CONVERSATION_MIGRATION: &str = "
ALTER TABLE media ADD COLUMN native_session_id TEXT NOT NULL DEFAULT '';
UPDATE media SET native_session_id =
    coalesce((SELECT native_session_id FROM sessions WHERE id = media.session_id), '');
";

/// How long the files of a pane stay if it was not closed on purpose. The same
/// conversation may go on in another one.
const LOST_PANE_SECS: i64 = 7 * 24 * 60 * 60;

/// `latest` has the last instance of each pane, `kept` the panes that are there,
/// will be restored or were lost only recently, and `talks` the conversations
/// that may go on in one of them. ?1 is the end of the time above, ?2 this boot
/// of the host: a pane that ended in an earlier one may have been closed by the
/// shutdown.
const PANES: &str = "WITH latest AS MATERIALIZED (
    SELECT pane_key, pane_id, lifecycle_state, coalesce(exit_reason, '') AS reason,
        coalesce(boot_id, '') AS boot, coalesce(exited_at, updated_at) AS ended, max(rowid)
    FROM pane_instances GROUP BY pane_key),
kept AS MATERIALIZED (
    SELECT pane_key FROM latest WHERE lifecycle_state <> 'exited' OR ended > ?1 AND (
        reason IN ('host_rebooted','reboot_restore','shim_lost','spawn_timeout')
        OR ?2 <> '' AND boot NOT IN ('', ?2))
    UNION SELECT pane_key FROM persisted_agents
    UNION SELECT pane_key FROM sleeping_agents),
talks AS MATERIALIZED (
    SELECT provider, native_session_id AS id FROM sessions
    WHERE native_session_id <> '' AND pane_key IN (SELECT pane_key FROM kept)
    UNION SELECT provider, native_session_id FROM persisted_agents WHERE native_session_id <> '')";

impl MediaService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Register an already stored file. No filesystem operations occur in
    /// this transaction. The serving layer must open beneath its media root.
    pub fn create(
        &self,
        session_id: &str,
        content_type: &str,
        size_bytes: u64,
        storage_path: &str,
    ) -> Result<MediaRecord> {
        self.create_batch(session_id, &[(content_type, size_bytes, storage_path)])?
            .pop()
            .ok_or(Error::Invalid("missing media record"))
    }

    /// Register (content type, byte count, relative storage path) triples in
    /// order. The records and their events commit together or all roll back.
    pub fn create_batch(
        &self,
        session_id: &str,
        files: &[(&str, u64, &str)],
    ) -> Result<Vec<MediaRecord>> {
        self.0.write(|tx| {
            let mut rows = Vec::with_capacity(files.len());
            for &(content_type, size_bytes, storage_path) in files {
                if storage_path
                    .split('/')
                    .any(|s| matches!(s, "" | "." | ".."))
                    || storage_path.contains('\\')
                    || storage_path.chars().any(char::is_control)
                    || content_type.trim().is_empty()
                    || !content_type.is_ascii()
                    || content_type.chars().any(char::is_control)
                    || size_bytes > i64::MAX as u64
                {
                    return Err(Error::Invalid("media metadata"));
                }
                let item = MediaRecord {
                    id: format!("{}:{}", self.0.owner(), Uuid::new_v4()),
                    session_id: session_id.into(),
                    content_type: content_type.into(),
                    size_bytes,
                    storage_path: storage_path.into(),
                    created_at: DateTime::from_timestamp_secs(Utc::now().timestamp()).unwrap(),
                };
                tx.execute(
                    "INSERT INTO media(id,session_id,content_type,size_bytes,storage_path,created_at,native_session_id)
                     VALUES(?1,?2,?3,?4,?5,?6,coalesce((SELECT native_session_id FROM sessions WHERE id=?2),''))",
                    params![item.id, item.session_id, item.content_type, item.size_bytes, item.storage_path, item.created_at.timestamp()],
                )?;
                emit_session(tx, "media.created", Some(session_id), json!({"id":item.id,"contentType":content_type,"sizeBytes":size_bytes}))?;
                rows.push(item);
            }
            Ok(rows)
        })
    }

    /// The id and storage path of the files of panes that are gone, unless their
    /// conversation goes on. `boot` is the current one of this host.
    pub fn of_gone_panes(&self, boot: &str, now: i64) -> Result<Vec<(String, String)>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(&format!(
                "{PANES} SELECT m.id, m.storage_path FROM media m
                 JOIN sessions s ON s.id = m.session_id
                 WHERE s.pane_key IN (SELECT pane_key FROM latest)
                 AND s.pane_key NOT IN (SELECT pane_key FROM kept)
                 AND NOT EXISTS (SELECT 1 FROM talks t WHERE t.provider = s.provider
                    AND t.id = CASE m.native_session_id WHEN '' THEN s.native_session_id
                        ELSE m.native_session_id END)"
            ))?;
            let rows = stmt.query_map(params![now - LOST_PANE_SECS, boot], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Those of these pane ids whose pane is gone, with its conversations.
    pub fn gone_panes(&self, pane_ids: &[String], boot: &str, now: i64) -> Result<Vec<String>> {
        if pane_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.0.read(|tx| {
            let mut stmt = tx.prepare(&format!(
                "{PANES} SELECT l.pane_id FROM latest l
                 WHERE l.pane_id IN (SELECT value FROM json_each(?3))
                 AND l.pane_key NOT IN (SELECT pane_key FROM kept)
                 AND l.pane_key NOT IN (SELECT s.pane_key FROM sessions s
                    JOIN talks t ON t.provider = s.provider AND t.id = s.native_session_id)"
            ))?;
            let ids = serde_json::to_string(pane_ids)?;
            let rows = stmt.query_map(params![now - LOST_PANE_SECS, boot, ids], |r| r.get(0))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Call this once the file is gone.
    pub fn forget(&self, ids: &[String]) -> Result<()> {
        self.0.write(|tx| {
            for id in ids {
                tx.execute("DELETE FROM media WHERE id=?", [id])?;
            }
            Ok(())
        })
    }

    pub fn get(&self, id: &str) -> Result<Option<MediaRecord>> {
        let (owner, uuid) = id.split_once(':').ok_or(Error::Invalid("media ID"))?;
        if owner != self.0.owner() {
            return Err(Error::Forbidden);
        }
        if !Uuid::try_parse(uuid).is_ok_and(|u| u.to_string() == uuid) {
            return Err(Error::Invalid("media ID"));
        }
        self.0.read(|tx| {
            let mut stmt = tx.prepare("SELECT session_id,content_type,size_bytes,storage_path,created_at FROM media WHERE id=?")?;
            let mut rows = stmt.query([id])?;
            let Some(r) = rows.next()? else { return Ok(None) };
            Ok(Some(MediaRecord {
                id: id.into(),
                session_id: r.get(0)?,
                content_type: r.get(1)?,
                size_bytes: r.get(2)?,
                storage_path: r.get(3)?,
                created_at: DateTime::from_timestamp_secs(r.get(4)?).ok_or(Error::Invalid("media timestamp"))?,
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_go_with_their_pane() -> Result<()> {
        let store = Store::open(":memory:", "node")?;
        let day = 24 * 60 * 60;
        let now = 100 * day;
        let in_boot = |boot: &str, name: &str, state: &str, reason: &str, at: i64| {
            store.write(|tx| {
                tx.execute(
                    "INSERT INTO pane_instances(instance_id,pane_id,pane_key,window_id,pane_index,backend,
                     lifecycle_state,operation_id,exit_reason,exited_at,created_at,updated_at,boot_id)
                     VALUES(?1,?2,'node:'||?2,'w',0,'native',?3,?1,nullif(?4,''),nullif(?5,0),1,1,?6)",
                    params![Uuid::new_v4().to_string(), name, state, reason, at, boot],
                )?;
                Ok(())
            })
        };
        let pane = |name: &str, state: &str, reason: &str, at: i64| {
            in_boot("now", name, state, reason, at)
        };
        let session = |name: &str, pane: &str, native: &str, active: bool| {
            store.write(|tx| {
                tx.execute(
                    "INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json)
                     VALUES('node:'||?1,'node:'||?2,?1,'run',?3,'',?4,'{\"provider\":\"claude\"}')",
                    params![name, pane, native, active],
                )?;
                Ok(())
            })?;
            MediaService::new(store.clone()).create(&format!("node:{name}"), "image/png", 1, name)
        };
        store.write(|tx| {
            Ok(tx.execute_batch(
                "INSERT INTO workspace_sessions VALUES('s','node','s',1,1);
                 INSERT INTO windows(window_id,session_id,host_id,window_index,window_name,split_tree_json)
                 VALUES('w','s','node',0,'w','{}');",
            )?)
        })?;
        // The agent has ended, but its shell is still there.
        pane("open", "exited", "exited", now)?;
        pane("open", "live", "", 0)?;
        session("ended", "open", "", false)?;
        pane("gone", "exited", "exited", now)?;
        let gone = session("gone", "gone", "", false)?;
        // Resumed in another pane.
        pane("left", "exited", "exited", now)?;
        session("left", "left", "talk", false)?;
        session("resumed", "open", "talk", true)?;
        // The host has restarted. The user may resume the conversation.
        pane("lost", "exited", "host_rebooted", now - 6 * day)?;
        session("lost", "lost", "other", false)?;
        // Its shell has ended with the host.
        in_boot("old", "shutdown", "exited", "SIGHUP", now - 6 * day)?;
        session("shutdown", "shutdown", "", false)?;
        // Restored after that, then closed.
        pane("restored", "exited", "host_rebooted", now - 1)?;
        pane("restored", "exited", "", now)?;
        let restored = session("restored", "restored", "", false)?;
        // It had another conversation when it got the file. That goes on.
        pane("cleared", "exited", "exited", now)?;
        session("cleared", "cleared", "talk", false)?;
        store.write(|tx| {
            let sql = "UPDATE sessions SET native_session_id='new' WHERE id='node:cleared'";
            tx.execute(sql, [])?;
            Ok(())
        })?;
        // That of an agent which will be restored elsewhere.
        pane("shared", "exited", "exited", now)?;
        session("shared", "shared", "saved", false)?;
        pane("kept", "exited", "exited", now)?;
        session("kept", "kept", "", false)?;
        store.write(|tx| {
            tx.execute(
                "INSERT INTO persisted_agents(pane_key,instance_id,session_id,session_name,window_id,window_name,
                 window_index,split_tree_json,provider,native_session_id,updated_at)
                 VALUES('node:kept','i','s','s','w','w',0,'{}','claude','saved',1)",
                [],
            )?;
            Ok(())
        })?;

        let service = MediaService::new(store.clone());
        assert_eq!(
            service.of_gone_panes("now", now)?,
            [
                (gone.id.clone(), "gone".to_owned()),
                (restored.id.clone(), "restored".to_owned())
            ]
        );
        let all = [
            "open", "gone", "left", "lost", "shutdown", "restored", "shared", "kept", "unknown",
        ];
        let all = all.map(str::to_owned);
        let mut panes = service.gone_panes(&all, "now", now)?;
        panes.sort();
        assert_eq!(panes, ["gone", "restored"]);
        assert!(service.gone_panes(&[], "now", now)?.is_empty());
        service.forget(&[gone.id, restored.id])?;
        assert!(service.of_gone_panes("now", now)?.is_empty());
        let later = service.of_gone_panes("now", now + 2 * day)?;
        let paths: Vec<_> = later.iter().map(|(_, path)| path.as_str()).collect();
        assert_eq!(paths, ["lost", "shutdown"]);
        Ok(())
    }

    #[test]
    fn later_media_insert_failure_rolls_back_rows_and_events() -> Result<()> {
        let store = Store::open(":memory:", "node")?;
        store.write(|tx| {
            tx.execute_batch(
                "INSERT INTO sessions(id,pane_key,instance_id,run_id,native_session_id,transcript_path,active,session_json)
                VALUES ('node:s','node:p','instance','run','','',1,'{}');
                CREATE TEMP TRIGGER fail_second BEFORE INSERT ON media
                WHEN NEW.storage_path='inbox/second'
                BEGIN SELECT RAISE(ABORT,'second insert failed'); END;"
            )?;
            Ok(())
        })?;
        let service = MediaService::new(store.clone());
        let before = store.cursor()?;
        let first = ("text/plain", 1, "inbox/first");
        let second = ("text/plain", 2, "inbox/second");
        let err = service
            .create_batch("node:s", &[first, second])
            .unwrap_err();
        assert!(err.to_string().contains("second insert failed"), "{err}");
        assert_eq!(store.cursor()?, before);
        let count: i64 =
            store.read(|tx| Ok(tx.query_row("SELECT count(*) FROM media", [], |r| r.get(0))?))?;
        assert_eq!(count, 0);
        assert!(
            service
                .create("node:s", "image/图", 1, "inbox/file")
                .is_err()
        );
        let rows = service.create_batch("node:s", &[first, ("text/plain", 3, "inbox/last")])?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].storage_path, "inbox/last");
        assert_eq!(service.get(&rows[0].id)?, Some(rows[0].clone()));
        Ok(())
    }

    #[test]
    fn device_mute_when_desktop_active_defaults_true_merges_versions_and_resets_on_revoke()
    -> Result<()> {
        let store = Store::open(":memory:", "node")?;
        let svc = DeviceService::new(store);
        let now = Utc::now();
        let initial = svc.merge(&DeviceRecord {
            device_id: "iphone".into(),
            apns_token: "tok".into(),
            field_versions: axon_proto::v1::DeviceFieldVersions {
                apns_token: 1,
                ..Default::default()
            },
            updated_at: now,
            ..Default::default()
        })?;
        assert_eq!(initial.mute_when_desktop_active, None);
        assert!(initial.mutes_when_desktop_active());

        let opted_out = svc.merge(&DeviceRecord {
            device_id: "iphone".into(),
            mute_when_desktop_active: Some(false),
            field_versions: axon_proto::v1::DeviceFieldVersions {
                mute_when_desktop_active: 2,
                ..Default::default()
            },
            updated_at: now,
            ..Default::default()
        })?;
        assert_eq!(opted_out.mute_when_desktop_active, Some(false));
        assert!(!opted_out.mutes_when_desktop_active());
        assert_eq!(opted_out.apns_token, "tok");

        // Stale version cannot overwrite newer false.
        let stale = svc.merge(&DeviceRecord {
            device_id: "iphone".into(),
            mute_when_desktop_active: Some(true),
            field_versions: axon_proto::v1::DeviceFieldVersions {
                mute_when_desktop_active: 1,
                ..Default::default()
            },
            updated_at: now,
            ..Default::default()
        })?;
        assert_eq!(stale.mute_when_desktop_active, Some(false));

        // Revocation clears mute_when_desktop_active back to default None.
        let revoked = svc.revoke("iphone", 5, now)?;
        assert_eq!(revoked.mute_when_desktop_active, None);
        assert!(revoked.mutes_when_desktop_active());
        Ok(())
    }

    #[test]
    fn device_mute_merges_versions_and_resets_on_revoke() -> Result<()> {
        let svc = DeviceService::new(Store::open(":memory:", "node")?);
        let now = Utc::now();
        let patch = |muted, version| DeviceRecord {
            device_id: "iphone".into(),
            muted,
            field_versions: axon_proto::v1::DeviceFieldVersions {
                muted: version,
                ..Default::default()
            },
            updated_at: now,
            ..Default::default()
        };
        assert!(!svc.merge(&patch(None, 0))?.is_muted());
        assert!(svc.merge(&patch(Some(true), 3))?.is_muted());
        // A late write, and a record of a node that does not know the field.
        assert!(svc.merge(&patch(Some(false), 2))?.is_muted());
        assert!(svc.merge(&patch(None, 0))?.is_muted());
        assert!(!svc.merge(&patch(Some(false), 4))?.is_muted());
        assert!(svc.merge(&patch(Some(true), 5))?.is_muted());

        assert_eq!(svc.revoke("iphone", 6, now)?.muted, None);
        assert!(!svc.merge(&patch(Some(true), 5))?.is_muted());
        assert!(svc.merge(&patch(Some(true), 7))?.is_muted());
        Ok(())
    }
}
