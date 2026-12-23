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
    current.updated_at = current.updated_at.max(next.updated_at);
}

impl DeviceService {
    pub fn new(store: Store) -> Self {
        Self(store)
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
        if storage_path
            .split('/')
            .any(|s| matches!(s, "" | "." | ".."))
            || storage_path.contains('\\')
            || storage_path.chars().any(char::is_control)
            || content_type.trim().is_empty()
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
        self.0.write(|tx| {
            tx.execute(
                "INSERT INTO media(id,session_id,content_type,size_bytes,storage_path,created_at) VALUES(?,?,?,?,?,?)",
                params![item.id, item.session_id, item.content_type, item.size_bytes, item.storage_path, item.created_at.timestamp()],
            )?;
            emit_session(tx, "media.created", Some(session_id), json!({"id":item.id,"contentType":content_type,"sizeBytes":size_bytes}))?;
            Ok(item)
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
