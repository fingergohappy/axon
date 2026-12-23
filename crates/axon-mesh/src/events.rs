//! A broadcast is only a wakeup. The WAL is the single ordered queue for
//! both replay and live delivery, including events imported by this gateway.
use crate::{ApiError, Mesh, rest};
use anyhow::Result;
use axon_dispatch::resync_event;
use axon_proto::{
    address::PaneKey,
    v1::{EventEnvelope, EventsResponse},
};
use axum::{
    Json,
    extract::{
        Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use http::HeaderMap;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{broadcast, mpsc},
    time::{Instant, interval_at, sleep_until, timeout},
};
use uuid::Uuid;

#[derive(Deserialize, Default)]
#[serde(default)]
pub(super) struct Params {
    after_seq: Option<i64>,
    limit: Option<usize>,
    device_id: String,
}

pub(super) async fn page(
    State(m): State<Mesh>,
    uri: http::Uri,
) -> Result<Json<EventsResponse>, Response> {
    let Query(q) = Query::<Params>::try_from_uri(&uri).map_err(|e| rest::failure(e.into()))?;
    if q.limit == Some(0) {
        return Err(rest::failure(axon_dispatch::Error::Invalid("limit").into()));
    }
    let mut page = m
        .db(move |m| {
            Ok(m.store
                .events_after(q.after_seq.unwrap_or(0), q.limit.unwrap_or(200))?)
        })
        .await
        .map_err(rest::failure)?;
    for event in &mut page.events {
        public_event(&m, event);
    }
    Ok(Json(page))
}

// An old removal replayed after a network partition is no longer proof of
// absence. Check at delivery, not just on import, for REST and WS alike.
fn public_event(m: &Mesh, e: &mut EventEnvelope) {
    match e.event_type.as_str() {
        "topology.delta" => {
            let views = m.topologies.lock().unwrap();
            if let Some(keys) = e.payload["removedPaneKeys"].as_array_mut() {
                keys.retain(|raw| {
                    let Ok(key) = serde_json::from_value::<PaneKey>(raw.clone()) else {
                        return false;
                    };
                    let node = key.node_id();
                    views.get(node).is_some_and(|view| {
                        view.hosts
                            .first()
                            .is_some_and(|h| h.online && h.snapshot_complete)
                            && !view.panes.iter().any(|p| p.key == key)
                    })
                });
            }
        }
        "host.status" => normalize_host_id(&mut e.payload),
        "pane.meta" if e.payload["displayName"].is_null() => e.payload["displayName"] = json!(""),
        _ => {}
    }
}

// Pre-v3 rows stored HostSummary instead of HostStatusEvent.
fn normalize_host_id(payload: &mut Value) {
    if payload["hostId"].is_null() && payload["id"].as_str().is_some_and(|id| !id.is_empty()) {
        payload["hostId"] = payload["id"].clone();
    }
}

fn device_id(headers: &HeaderMap, query: &str) -> axon_dispatch::Result<String> {
    let raw = ["x-siligo-device-id", "x-silico-device-id"]
        .iter()
        .filter_map(|name| headers.get(*name)?.to_str().ok())
        .find(|s| !s.trim().is_empty())
        .unwrap_or(query);
    if raw.len() > 128 || raw.chars().any(char::is_control) {
        return Err(axon_dispatch::Error::Invalid("invalid device_id"));
    }
    Ok(raw.trim().into())
}

/// Count foreground connections by device. A stale disconnect must not
/// remove a newer subscription for the same phone.
#[derive(Clone, Default)]
pub(super) struct Presence(Arc<Mutex<HashMap<String, usize>>>);
struct Client {
    presence: Presence,
    device: String,
    foreground: bool,
}
impl Presence {
    fn connect(&self, device: String) -> Client {
        let mut client = Client {
            presence: self.clone(),
            device,
            foreground: false,
        };
        client.foreground(true);
        client
    }
}

impl Client {
    fn foreground(&mut self, active: bool) {
        if self.device.is_empty() || self.foreground == active {
            return;
        }
        self.foreground = active;
        let mut devices = self.presence.0.lock().unwrap();
        let n = devices.entry(self.device.clone()).or_default();
        if active {
            *n += 1
        } else {
            *n -= 1;
            if *n == 0 {
                devices.remove(&self.device);
            }
        }
    }
}
impl Drop for Client {
    fn drop(&mut self) {
        self.foreground(false)
    }
}

pub(super) async fn upgrade(
    State(m): State<Mesh>,
    headers: HeaderMap,
    Query(q): Query<Params>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    if q.after_seq.is_some_and(|seq| seq < 0) {
        return Err(axon_dispatch::Error::Invalid("negative after_seq").into());
    }
    let device = device_id(&headers, &q.device_id)?;
    // Subscribe before establishing the snapshot watermark and before the
    // 101 response. An omitted cursor is a live-only subscription.
    let live = m.store.subscribe();
    let latest = m.db(|m| Ok(m.store.cursor()?.seq)).await?;
    let client = m.presence.connect(device);
    Ok(ws
        .max_message_size(64 * 1024)
        .on_upgrade(move |socket| async move {
            let _ = serve(
                socket,
                m,
                client,
                live,
                q.after_seq.unwrap_or(latest),
                latest,
            )
            .await;
        }))
}

async fn forward(
    m: &Mesh,
    mut live: broadcast::Receiver<()>,
    mut after: i64,
    mut watermark: i64,
    out: mpsc::Sender<EventEnvelope>,
) -> Result<()> {
    let mut overflow = false;
    loop {
        // Catch up to a fixed cut. Notifications received during paging
        // remain queued, and cannot overtake any entry of this batch.
        loop {
            let limit = watermark.saturating_sub(after).clamp(1, 200) as usize;
            let page = m
                .db(move |m| Ok(m.store.events_after(after, limit)?))
                .await?;
            if overflow || page.resync_required {
                out.send(resync_event(after, &page)).await?;
                overflow = false;
            }
            if page.resync_required {
                after = page.latest_seq;
                break;
            }
            for event in page.events {
                if event.seq > after && event.seq <= watermark {
                    after = event.seq;
                    out.send(event).await?;
                }
            }
            if after >= watermark || !page.has_more {
                break;
            }
        }
        match live.recv().await {
            Ok(()) => {}
            Err(broadcast::error::RecvError::Closed) => return Ok(()),
            Err(broadcast::error::RecvError::Lagged(_)) => {
                // Signal overflow explicitly, but still drain all events
                // that are recoverable from the durable log.
                overflow = true;
            }
        }
        live = live.resubscribe();
        watermark = m.db(|m| Ok(m.store.cursor()?.seq)).await?;
    }
}

async fn serve(
    ws: WebSocket,
    m: Mesh,
    mut client: Client,
    live: broadcast::Receiver<()>,
    after: i64,
    watermark: i64,
) -> Result<()> {
    let mut stop = m.stop.clone();
    let (out, mut events) = mpsc::channel(32);
    let (mut sink, mut input) = ws.split();
    let (control, mut controls) = mpsc::channel(1);
    let (mut terminals, mut frames) = crate::term::legacy::Subscriptions::new();
    let writer = async {
        const PERIOD: Duration = Duration::from_secs(15);
        let mut ticks = interval_at(Instant::now() + PERIOD, PERIOD);
        let mut pending = None;
        let mut until = Instant::now();
        loop {
            let msg = tokio::select! {
                Some(frame) = controls.recv() => match frame {
                    Message::Ping(bytes) => Message::Pong(bytes),
                    Message::Pong(bytes) => {
                        if pending.is_some_and(|id: Uuid| id.as_bytes() == bytes.as_ref()) {
                            pending = None;
                        }
                        continue;
                    }
                    _ => unreachable!("only ping and pong use the control channel"),
                },
                _ = sleep_until(until), if pending.is_some() => anyhow::bail!("pong timeout"),
                _ = ticks.tick() => {
                    let id = Uuid::new_v4();
                    pending = Some(id);
                    until = Instant::now() + Duration::from_secs(5);
                    Message::Ping(id.as_bytes().to_vec().into())
                }
                Some(mut event) = events.recv() => {
                    public_event(&m, &mut event);
                    Message::Text(serde_json::to_string(&event)?.into())
                }
                Some(frame) = frames.recv() => {
                    let Some(event) = frame.current() else { continue };
                    Message::Text(serde_json::to_string(&event)?.into())
                }
            };
            timeout(Duration::from_secs(5), sink.send(msg)).await??;
        }
    };
    let reader = async {
        while let Some(msg) = input.next().await {
            match msg? {
                frame @ (Message::Ping(_) | Message::Pong(_)) => control.send(frame).await?,
                Message::Text(text) => {
                    let msg: Value = serde_json::from_str(&text)?;
                    match msg["type"].as_str() {
                        Some(kind) if kind.starts_with("terminal.") => {
                            terminals.handle(&m, &msg).await?
                        }
                        Some("client.state") => client.foreground(
                            !msg["state"]
                                .as_str()
                                .unwrap_or("")
                                .trim()
                                .eq_ignore_ascii_case("background"),
                        ),
                        Some("ping") => {
                            let latest = m.db(|m| Ok(m.store.cursor()?.seq)).await?;
                            out.send(EventEnvelope {
                                seq: 0,
                                ts: Utc::now(),
                                event_type: "pong".into(),
                                session_id: None,
                                payload: json!({"latestSeq":latest}),
                            })
                            .await?;
                        }
                        _ => {}
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
        Ok(())
    };
    tokio::select! {
        _ = stop.wait_for(|s| *s) => {},
        r = writer => return r,
        r = reader => return r,
        r = forward(&m, live, after, watermark, out.clone()) => return r,
    }
    let _ = timeout(Duration::from_millis(500), sink.send(Message::Close(None))).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presence_counts_overlapping_connections_and_cleans_up_on_drop() {
        let presence = Presence::default();
        let first = presence.connect("phone".into());
        let mut second = presence.connect("phone".into());
        second.foreground(true);
        assert_eq!(presence.0.lock().unwrap()["phone"], 2);
        second.foreground(false);
        second.foreground(false);
        assert_eq!(presence.0.lock().unwrap()["phone"], 1);
        second.foreground(true);
        drop(first);
        assert_eq!(presence.0.lock().unwrap()["phone"], 1);
        drop(second);
        assert!(presence.0.lock().unwrap().is_empty());
    }

    #[test]
    fn device_ids_are_bounded_and_header_takes_precedence() {
        let mut headers = HeaderMap::new();
        assert!(device_id(&headers, &"a".repeat(128)).is_ok());
        assert!(device_id(&headers, &"a".repeat(129)).is_err());
        assert!(device_id(&headers, "phone\n").is_err());
        headers.insert("x-siligo-device-id", "phone".parse().unwrap());
        assert_eq!(device_id(&headers, "tablet").unwrap(), "phone");
        headers.insert("x-siligo-device-id", "a".repeat(129).parse().unwrap());
        assert!(device_id(&headers, "tablet").is_err());
    }

    #[test]
    fn only_legacy_host_ids_are_backfilled() {
        for mut p in [
            json!({"id":"b"}),
            json!({"id":"b","hostId":null}),
            json!({"hostId":"b"}),
            json!({"id":"c","hostId":"b"}),
        ] {
            normalize_host_id(&mut p);
            assert_eq!(p["hostId"], "b");
        }
        let mut empty = json!({"id":""});
        normalize_host_id(&mut empty);
        assert!(empty.get("hostId").is_none());
    }
}
