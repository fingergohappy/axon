//! Device secrets travel only in authenticated device sync requests. A peer
//! merges without forwarding. Heartbeats repair missed writes and tombstones.
use super::*;
use crate::auth::Sender;
use axon_dispatch::DeviceService;
use axum::Extension;
use chrono::Utc;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::json;

/// How long a client waits for the other hosts to confirm that it is muted.
const ACK_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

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
    muted: Option<bool>,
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
        v.muted,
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
    macro_rules! set_flag {
        ($field:ident) => {
            if req.$field.is_some() {
                patch.$field = req.$field;
                let version = req.field_versions.$field;
                patch.field_versions.$field = if version > 0 { version } else { next };
            }
        };
    }
    set_flag!(mute_when_desktop_active);
    set_flag!(muted);
    Ok(devices.merge(&patch)?)
}

pub(super) async fn register(m: &Mesh, body: Value, peer: bool) -> Result<Response> {
    ensure!(!peer, "use device sync");
    let req = serde_json::from_value(body)?;
    let device = m.db(move |m| update(m, req)).await?;
    // Each host pushes for its own sessions, so the client has to know which of
    // them keep the device quiet. Only the switch itself is worth the wait.
    let muted_hosts = if device.is_muted() {
        let mut hosts = muting_peers(m, &device).await;
        hosts.push(m.config.node_id.clone());
        hosts
    } else {
        replicate(m, device.clone());
        vec![]
    };
    let response = json!({
        "ok": true,
        "deviceId": device.device_id,
        "muteWhenDesktopActive": device.mutes_when_desktop_active(),
        "muted": device.is_muted(),
        "mutedHosts": muted_hosts,
        "updatedAt": device.updated_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    });
    Ok(Json(response).into_response())
}

/// Send the record to all peers and return those that answer in time that they
/// keep the device quiet. The others still get it, now or with a heartbeat.
async fn muting_peers(m: &Mesh, device: &DeviceRecord) -> Vec<String> {
    let sends: Vec<_> = m
        .peers
        .keys()
        .cloned()
        .map(|node| {
            let (mesh, device) = (m.clone(), device.clone());
            // On its own, so that it goes on after the wait or a lost client.
            tokio::spawn(async move {
                let reply = send(&mesh, &node, std::slice::from_ref(&device)).await?;
                reply["muted"]
                    .as_array()?
                    .iter()
                    .any(|id| *id == device.device_id)
                    .then_some(node)
            })
        })
        .collect();
    join_all(
        sends
            .into_iter()
            .map(|sent| tokio::time::timeout(ACK_WAIT, sent)),
    )
    .await
    .into_iter()
    .filter_map(|sent| sent.ok()?.ok()?)
    .collect()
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

async fn send(m: &Mesh, node: &str, records: &[DeviceRecord]) -> Option<Value> {
    if records.is_empty() {
        return None;
    }
    let reply = m.post(node, "/peer/v1/devices/sync", &records).await;
    if reply.is_err() {
        tracing::debug!(node, "device sync deferred");
    }
    reply.ok()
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
    Extension(Sender(node)): Extension<Sender>,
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
    let (muted, newer) = m
        .db(move |m| {
            let svc = DeviceService::new(m.store.clone());
            let (mut muted, mut newer) = (vec![], vec![]);
            for record in devices {
                let device = svc.merge(&record)?;
                if device.is_muted() {
                    muted.push(device.device_id.clone());
                    if !record.is_muted() {
                        newer.push(device);
                    }
                }
            }
            Ok((muted, newer))
        })
        .await?;
    // A host that was away sends its records as soon as it is back. It must not
    // push to a device that was muted meanwhile until our next heartbeat.
    if !newer.is_empty() {
        let mesh = m.clone();
        tokio::spawn(async move { send(&mesh, &node, &newer).await });
    }
    Ok(Json(json!({"ok": true, "muted": muted})))
}
