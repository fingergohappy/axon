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
    {
        let old = &mut current.field_versions.mute_when_desktop_active;
        let incoming = next.field_versions.mute_when_desktop_active;
        if current.revoked_version >= *old && current.revoked_version >= incoming {
            *old = current.revoked_version;
            current.mute_when_desktop_active = None;
        } else if (
            incoming,
            next.mute_when_desktop_active.is_none(),
            next.mute_when_desktop_active,
        ) > (
            *old,
            current.mute_when_desktop_active.is_none(),
            current.mute_when_desktop_active,
        ) {
            *old = incoming;
            current.mute_when_desktop_active = next.mute_when_desktop_active;
        }
    }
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
                    "INSERT INTO media(id,session_id,content_type,size_bytes,storage_path,created_at) VALUES(?,?,?,?,?,?)",
                    params![item.id, item.session_id, item.content_type, item.size_bytes, item.storage_path, item.created_at.timestamp()],
                )?;
                emit_session(tx, "media.created", Some(session_id), json!({"id":item.id,"contentType":content_type,"sizeBytes":size_bytes}))?;
                rows.push(item);
            }
            Ok(rows)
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
}
