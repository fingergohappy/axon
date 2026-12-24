//! Device secrets travel only in authenticated device sync requests. A peer
//! merges without forwarding. Heartbeats repair missed writes and tombstones.
use super::*;
use axon_dispatch::DeviceService;
use chrono::Utc;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Registration {
    device_id: String,
    apns_token: Option<String>,
    environment: Option<String>,
    live_activity_token: Option<String>,
    session_id: Option<String>,
    bark_url: Option<String>,
    relay_token: Option<String>,
    mute_when_desktop_active: Option<bool>,
    field_versions: DeviceFieldVersions,
    revoked: bool,
    revoked_version: u64,
    revoked_at: Option<chrono::DateTime<Utc>>,
}

fn validate(id: &str, fields: &[&str]) -> Result<()> {
    ensure!(!id.trim().is_empty() && id.len() <= 256, "invalid deviceId");
    ensure!(fields.iter().all(|v| v.len() <= 16384), "oversized field");
    Ok(())
}

fn update(m: &Mesh, req: Registration) -> Result<DeviceRecord> {
    let devices = DeviceService::new(m.store.clone());
    let id = req.device_id.trim();
    validate(
        &req.device_id,
        &[
            req.apns_token.as_deref().unwrap_or_default(),
            req.environment.as_deref().unwrap_or_default(),
            req.live_activity_token.as_deref().unwrap_or_default(),
            req.session_id.as_deref().unwrap_or_default(),
            req.bark_url.as_deref().unwrap_or_default(),
            req.relay_token.as_deref().unwrap_or_default(),
        ],
    )?;
    let old = devices.get(id)?.unwrap_or_default();
    let v = old.field_versions;
    let now = Utc::now();
    let latest = [
        v.apns_token,
        v.environment,
        v.live_activity_token,
        v.session_id,
        v.bark_url,
        v.relay_token,
        v.mute_when_desktop_active,
        old.revoked_version,
    ]
    .into_iter()
    .max()
    .unwrap();
    let next = latest
        .saturating_add(1)
        .max(u64::try_from(now.timestamp_micros()).unwrap_or(0));
    if req.revoked || req.revoked_at.is_some() || req.revoked_version > 0 {
        return Ok(devices.revoke(
            id,
            if req.revoked_version == 0 {
                next
            } else {
                req.revoked_version
            },
            req.revoked_at.unwrap_or(now),
        )?);
    }
    let mut patch = DeviceRecord {
        device_id: id.into(),
        updated_at: now,
        ..Default::default()
    };
    macro_rules! set {
        ($field:ident) => {
            if let Some(value) = req.$field {
                patch.$field = value.trim().into();
                let version = req.field_versions.$field;
                patch.field_versions.$field = if version > 0 { version } else { next };
            }
        };
    }
    set!(apns_token);
    set!(environment);
    set!(live_activity_token);
    set!(session_id);
    set!(bark_url);
    set!(relay_token);
    if let Some(value) = req.mute_when_desktop_active {
        patch.mute_when_desktop_active = Some(value);
        let version = req.field_versions.mute_when_desktop_active;
        patch.field_versions.mute_when_desktop_active = if version > 0 { version } else { next };
    }
    Ok(devices.merge(&patch)?)
}

pub(super) async fn register(m: &Mesh, body: Value, peer: bool) -> Result<Response> {
    ensure!(!peer, "use device sync");
    let req = serde_json::from_value(body)?;
    let device = m.db(move |m| update(m, req)).await?;
    let response = json!({
        "ok": true,
        "deviceId": device.device_id,
        "muteWhenDesktopActive": device.mutes_when_desktop_active(),
        "updatedAt": device.updated_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    });
    replicate(m, device);
    Ok(Json(response).into_response())
}

pub(crate) fn replicate(m: &Mesh, device: DeviceRecord) {
    let mesh = m.clone();
    tokio::spawn(async move {
        join_all(
            mesh.peers
                .keys()
                .map(|node| send(&mesh, node, std::slice::from_ref(&device))),
        )
        .await;
    });
}

async fn send(m: &Mesh, node: &str, records: &[DeviceRecord]) {
    if !records.is_empty()
        && m.post::<Value>(node, "/peer/v1/devices/sync", &records)
            .await
            .is_err()
    {
        tracing::debug!(node, "device sync deferred");
    }
}

pub(crate) async fn repair(m: &Mesh, node: &str) -> Result<()> {
    let devices = m
        .db(|m| Ok(DeviceService::new(m.store.clone()).list()?))
        .await?;
    for batch in devices.chunks(16) {
        send(m, node, batch).await;
    }
    Ok(())
}

pub(crate) async fn sync(
    State(m): State<Mesh>,
    Json(mut devices): Json<Vec<DeviceRecord>>,
) -> crate::Api<Value> {
    for record in &mut devices {
        validate(
            &record.device_id,
            &[
                &record.apns_token,
                &record.environment,
                &record.live_activity_token,
                &record.session_id,
                &record.bark_url,
                &record.relay_token,
            ],
        )?;
        record.device_id = record.device_id.trim().to_owned();
    }
    m.db(move |m| {
        let svc = DeviceService::new(m.store.clone());
        for record in devices {
            svc.merge(&record)?;
        }
        Ok(())
    })
    .await?;
    Ok(Json(json!({"ok":true})))
}
