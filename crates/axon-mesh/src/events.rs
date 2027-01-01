//! A broadcast is only a wakeup. The WAL is the single ordered queue for
//! both replay and live delivery, including events imported by this gateway.
use crate::{
    ApiError, Mesh, auth,
    focus::{self, View},
    rest,
};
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
    collections::{HashMap, HashSet},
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
    /// The sessions that the client has open, separated by commas.
    focus: Option<String>,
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
// absence. Check at delivery, not just on import, on every transport.
pub(crate) fn public_event(m: &Mesh, e: &mut EventEnvelope) {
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
        "pane.meta" => {
            if e.payload["displayName"].is_null() {
                e.payload["displayName"] = json!("");
            }
            if e.payload["persisted"].is_null() {
                e.payload["persisted"] = json!(false);
            }
        }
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
    validate_device_id(raw)
}

pub(crate) fn validate_device_id(raw: &str) -> axon_dispatch::Result<String> {
    if raw.len() > 128 || raw.chars().any(char::is_control) {
        return Err(axon_dispatch::Error::Invalid("invalid device_id"));
    }
    Ok(raw.trim().into())
}

/// Count foreground connections by device. A stale disconnect must not
/// remove a newer subscription for the same phone.
#[derive(Clone, Default)]
pub(super) struct Presence {
    local: Arc<Mutex<HashMap<String, usize>>>,
    /// The sessions that each connection in the foreground shows.
    open: Arc<Mutex<HashMap<Uuid, HashSet<String>>>>,
    changed: tokio::sync::watch::Sender<()>,
    peers: Arc<Mutex<HashMap<String, Lease>>>,
}

#[derive(Deserialize, Default)]
pub(super) struct PresenceSource {
    #[serde(default)]
    boot_id: String,
    /// The sessions of this machine that are open there, separated by commas.
    #[serde(default)]
    open: String,
}

struct Lease {
    boot_id: String,
    until: Instant,
    devices: HashSet<String>,
    open: HashSet<String>,
}

const LEASE_TTL: Duration = Duration::from_secs(45);

/// Each authenticated source replaces only its own snapshot. Never relay
/// learned leases: even a partitioned cluster must forget lost clients.
pub(super) async fn presence(
    State(m): State<Mesh>,
    axum::Extension(auth::Sender(node)): axum::Extension<auth::Sender>,
    Query(source): Query<PresenceSource>,
    Json(devices): Json<HashSet<String>>,
) -> crate::Api<Value> {
    for id in &devices {
        if id.is_empty() || device_id(&HeaderMap::new(), id)? != *id {
            return Err(axon_dispatch::Error::Invalid("invalid device_id").into());
        }
    }
    // Those of all clients there, so there can be more than one of them may have.
    let open = source.open.split(',').filter(|id| !id.is_empty());
    let open: HashSet<_> = open.take(4096).map(String::from).collect();
    m.note_sessions_shown(open.clone());
    m.presence.replace(node, source.boot_id, devices, open);
    Ok(Json(json!({"ok":true})))
}

impl Mesh {
    pub(super) async fn sync_presence(&self) {
        if self.peers.is_empty() {
            return std::future::pending().await;
        }
        // Each destination has one ordered sender. A stalled request can only
        // coalesce that peer's updates, never delay another peer's withdrawal.
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("boot_id", &axon_mux::boot_id())
            .finish();
        let path = format!("/peer/v1/presence?{query}&open=");
        futures_util::future::join_all(
            self.peers
                .keys()
                .map(|node| self.sync_presence_to(node, &path)),
        )
        .await;
    }

    async fn sync_presence_to(&self, node: &str, path: &str) {
        let mut changed = self.presence.changed.subscribe();
        let mut refresh = tokio::time::interval(LEASE_TTL / 3);
        loop {
            tokio::select! {
                _ = refresh.tick() => {},
                _ = changed.changed() => {},
            }
            let local: Vec<_> = self
                .presence
                .local
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            // Only a name that is safe in a URL can belong to a session.
            let mut open = self.presence.open();
            open.retain(|id| {
                id.strip_prefix(node).is_some_and(|id| id.starts_with(':'))
                    && (id.bytes()).all(|b| b.is_ascii_alphanumeric() || b":-_.~".contains(&b))
            });
            let open: Vec<_> = open.into_iter().collect();
            let path = format!("{path}{}", open.join(","));
            let _ = timeout(
                Duration::from_secs(1),
                self.post::<Value>(node, &path, &local),
            )
            .await;
        }
    }
}

pub(crate) struct Client {
    presence: Presence,
    device: String,
    foreground: bool,
    focus: mpsc::Sender<HashSet<String>>,
    id: Uuid,
    open: HashSet<String>,
}
impl Presence {
    #[cfg(test)]
    pub(super) fn expire(&self, node: &str) {
        self.peers.lock().unwrap().get_mut(node).unwrap().until = Instant::now();
    }

    pub(super) fn peer_rebooted(&self, node: &str, boot_id: &str) {
        // A signed snapshot from the new boot may precede its heartbeat.
        // Old senders without a boot ID are invalidated on a known reboot.
        let mut peers = self.peers.lock().unwrap();
        if peers.get(node).is_some_and(|l| l.boot_id != boot_id) {
            peers.remove(node);
        }
    }

    /// The sessions that the clients of this machine show.
    fn open(&self) -> HashSet<String> {
        let open = self.open.lock().unwrap();
        open.values().flatten().cloned().collect()
    }

    /// The sessions that any client shows, as far as this machine knows, and the panes that
    /// are on the screen of a computer.
    pub(crate) fn sessions_shown(&self) -> HashSet<String> {
        let mut all = self.open();
        let now = Instant::now();
        let peers = self.peers.lock().unwrap();
        let leases = peers.values().filter(|lease| now < lease.until);
        all.extend(leases.flat_map(|lease| lease.open.iter().cloned()));
        all
    }

    fn replace(
        &self,
        node: String,
        boot_id: String,
        devices: HashSet<String>,
        open: HashSet<String>,
    ) {
        self.peers.lock().unwrap().insert(
            node,
            Lease {
                boot_id,
                devices,
                open,
                until: Instant::now() + LEASE_TTL,
            },
        );
    }

    /// A node-wide Bark endpoint has no device binding. Suppress it while
    /// any client is in the foreground.
    pub(super) fn active(&self, device: Option<&str>) -> bool {
        let local = self.local.lock().unwrap();
        if device.map_or(!local.is_empty(), |id| local.contains_key(id)) {
            return true;
        }
        let now = Instant::now();
        self.peers.lock().unwrap().values().any(|l| {
            now < l.until && device.map_or(!l.devices.is_empty(), |id| l.devices.contains(id))
        })
    }

    pub(crate) fn connect(&self, device: String) -> Client {
        let mut client = Client {
            presence: self.clone(),
            device,
            foreground: false,
            // Replaced when it subscribes.
            focus: mpsc::channel(1).0,
            id: Uuid::new_v4(),
            open: HashSet::new(),
        };
        client.foreground(true);
        client
    }
}

impl Client {
    pub(crate) async fn command(
        &mut self,
        m: &Mesh,
        msg: &Value,
        out: &mpsc::Sender<EventEnvelope>,
    ) -> Result<()> {
        match msg["type"].as_str() {
            // The panes on the screen of a computer. That is only for their sleep: it says
            // nothing of whether the user is there.
            Some("client.state") if msg["paneKeys"].is_array() => {
                let keys = serde_json::from_value(msg["paneKeys"].clone())?;
                let keys = focus::parse(keys)?;
                self.show(keys.clone());
                m.note_sessions_shown(keys);
            }
            Some("client.state") => self.foreground(
                !msg["state"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .eq_ignore_ascii_case("background"),
            ),
            Some("events.focus") => {
                let open = serde_json::from_value(msg["sessionIds"].clone());
                match open.ok().and_then(|open| focus::parse(open).ok()) {
                    Some(open) => {
                        self.show(open.clone());
                        m.note_sessions_shown(open.clone());
                        self.focus.send(open).await?
                    }
                    // The list from before stays.
                    None => {
                        let error = json!({"code":"invalid_focus","message":"invalid sessionIds"});
                        out.send(focus::control("events.error", error)).await?;
                    }
                }
            }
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
        Ok(())
    }

    /// What it shows counts while it is in the foreground.
    fn show(&mut self, open: HashSet<String>) {
        self.open = open;
        let mut all = self.presence.open.lock().unwrap();
        let before = all.remove(&self.id).unwrap_or_default();
        let now = match self.foreground {
            true => self.open.clone(),
            false => HashSet::new(),
        };
        let has_changed = before != now;
        if !now.is_empty() {
            all.insert(self.id, now);
        }
        drop(all);
        if has_changed {
            self.presence.changed.send_replace(());
        }
    }

    pub(crate) fn foreground(&mut self, active: bool) {
        if self.foreground == active {
            return;
        }
        self.foreground = active;
        self.show(self.open.clone());
        // Notices go to devices. One without a name still shows its sessions.
        if self.device.is_empty() {
            return;
        }
        let mut devices = self.presence.local.lock().unwrap();
        self.presence.changed.send_replace(());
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
        self.show(HashSet::new());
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
    let open = q
        .focus
        .map(|ids| ids.split(',').map(String::from).collect());
    let (feed, client) = subscribe(&m, device, open.map(focus::parse).transpose()?).await?;
    let after = q.after_seq.unwrap_or(feed.latest);
    Ok(ws
        .max_message_size(64 * 1024)
        .on_upgrade(move |socket| async move {
            let _ = serve(socket, m, client, feed, after).await;
        }))
}

/// What one connection reads from.
pub(crate) struct Feed {
    live: broadcast::Receiver<()>,
    pub(crate) latest: i64,
    /// None: the client has not said what is open and gets everything.
    view: Option<View>,
    focus: mpsc::Receiver<HashSet<String>>,
}

// Subscribe before the watermark and before acknowledging either transport.
pub(crate) async fn subscribe(
    m: &Mesh,
    device: String,
    open: Option<HashSet<String>>,
) -> Result<(Feed, Client)> {
    let live = m.store.subscribe();
    let latest = m.db(|m| Ok(m.store.cursor()?.seq)).await?;
    let mut client = m.presence.connect(device);
    let (changes, focus) = mpsc::channel(8);
    client.focus = changes;
    if let Some(open) = &open {
        client.show(open.clone());
        m.note_sessions_shown(open.clone());
    }
    let feed = Feed {
        live,
        latest,
        view: open.map(View::new),
        focus,
    };
    Ok((feed, client))
}

pub(crate) async fn forward(
    m: &Mesh,
    feed: Feed,
    mut after: i64,
    out: mpsc::Sender<EventEnvelope>,
) -> Result<()> {
    let Feed {
        mut live,
        latest: mut watermark,
        mut view,
        focus: mut changes,
    } = feed;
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
                if let Some(view) = &mut view {
                    view.reset();
                }
            }
            if page.resync_required {
                after = page.latest_seq;
                break;
            }
            for event in page.events {
                if event.seq > after && event.seq <= watermark {
                    after = event.seq;
                    let event = match &mut view {
                        Some(view) => view.pass(event),
                        None => Some(event),
                    };
                    if let Some(event) = event {
                        out.send(event).await?;
                    }
                }
            }
            if after >= watermark || !page.has_more {
                break;
            }
        }
        if let Some(cursor) = view.as_mut().and_then(|view| view.cursor(after)) {
            out.send(cursor).await?;
        }
        // Between two batches, so that nothing of an earlier view follows the
        // confirmation.
        loop {
            tokio::select! {
                biased;
                Some(open) = changes.recv() => {
                    let ids: Vec<_> = open.iter().cloned().collect();
                    view.get_or_insert_default().set(open);
                    out.send(focus::control("events.focused", json!({"sessionIds":ids}))).await?;
                }
                event = live.recv() => match event {
                    Ok(()) => break,
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Signal overflow explicitly, but still drain all events
                        // that are still in the log.
                        overflow = true;
                        break;
                    }
                },
            }
        }
        live = live.resubscribe();
        watermark = m.db(|m| Ok(m.store.cursor()?.seq)).await?;
    }
}

async fn serve(ws: WebSocket, m: Mesh, mut client: Client, feed: Feed, after: i64) -> Result<()> {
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
                        _ => client.command(&m, &msg, &out).await?,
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
        r = forward(&m, feed, after, out.clone()) => return r,
    }
    let _ = timeout(Duration::from_millis(500), sink.send(Message::Close(None))).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whatever a client calls itself, what it shows must not be put to sleep.
    #[test]
    fn a_client_without_a_name_shows_its_sessions() {
        let presence = Presence::default();
        let mut client = presence.connect(String::new());
        client.show(HashSet::from(["a:one".to_owned()]));
        assert!(presence.sessions_shown().contains("a:one"));
        assert!(!presence.active(None));
        client.foreground(false);
        assert!(presence.sessions_shown().is_empty());
        client.foreground(true);
        drop(client);
        assert!(presence.sessions_shown().is_empty());
    }

    #[test]
    fn presence_counts_overlapping_connections_and_cleans_up_on_drop() {
        let presence = Presence::default();
        let first = presence.connect("phone".into());
        let mut second = presence.connect("phone".into());
        second.foreground(true);
        assert_eq!(presence.local.lock().unwrap()["phone"], 2);
        second.foreground(false);
        second.foreground(false);
        assert_eq!(presence.local.lock().unwrap()["phone"], 1);
        second.foreground(true);
        drop(first);
        assert_eq!(presence.local.lock().unwrap()["phone"], 1);
        drop(second);
        assert!(presence.local.lock().unwrap().is_empty());
    }

    #[test]
    fn a_session_is_shown_while_its_client_is_in_the_foreground() {
        let presence = Presence::default();
        let one = || HashSet::from(["a:1".to_owned()]);
        let mut phone = presence.connect("phone".into());
        assert!(presence.sessions_shown().is_empty());
        phone.show(one());
        assert_eq!(presence.sessions_shown(), one());
        phone.foreground(false);
        assert!(presence.sessions_shown().is_empty());
        phone.foreground(true);
        assert_eq!(presence.sessions_shown(), one());
        phone.show(HashSet::new());
        assert!(presence.sessions_shown().is_empty());
        phone.show(one());
        drop(phone);
        assert!(presence.sessions_shown().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn peer_leases_expire_and_withdraw_independently() {
        let p = Presence::default();
        for node in ["one", "two"] {
            let (phone, open) = (
                HashSet::from(["phone".into()]),
                HashSet::from(["a:1".into()]),
            );
            p.replace(node.into(), "first".into(), phone, open);
        }
        p.replace("one".into(), "first".into(), HashSet::new(), HashSet::new());
        assert_eq!(p.sessions_shown(), HashSet::from(["a:1".into()]));
        assert!(p.active(Some("phone")));
        assert!(!p.active(Some("other")));
        assert!(p.active(None));
        tokio::time::advance(Duration::from_secs(44)).await;
        assert!(p.active(Some("phone")));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!p.active(Some("phone")));
        assert!(!p.active(None));
        assert!(p.sessions_shown().is_empty());
    }

    #[test]
    fn reboot_drops_only_old_or_unversioned_leases_of_that_peer() {
        let p = Presence::default();
        p.replace(
            "other".into(),
            "old".into(),
            HashSet::from(["tablet".into()]),
            HashSet::new(),
        );
        for boot in ["", "old", "new"] {
            p.replace(
                "gateway".into(),
                boot.into(),
                HashSet::from(["phone".into()]),
                HashSet::new(),
            );
            p.peer_rebooted("gateway", "new");
            assert_eq!(p.active(Some("phone")), boot == "new");
            assert!(p.active(Some("tablet")));
        }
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

    /// What is on the screen of a computer is only for the sleep of agents. The phone hears of
    /// everything as before.
    #[tokio::test]
    async fn what_is_on_screen_changes_nothing_for_others() -> Result<()> {
        let f = crate::agent_fixture::AgentFixture::new().await?;
        let (mesh, key) = (&f.mesh, &f.pane.pane_key);
        let (mut feed, mut mac) = subscribe(mesh, "mac".into(), None).await?;
        let (_phone_feed, mut phone) = subscribe(mesh, "phone".into(), None).await?;
        phone.foreground(false);
        let (out, _events) = mpsc::channel(8);
        let now = || {
            let devices = ["mac", "phone"].map(|device| mesh.presence.active(Some(device)));
            (devices, mesh.desktop_presence.is_active())
        };
        let before = now();
        let shown = json!({"type":"client.state","paneKeys":[key]});
        mac.command(mesh, &shown, &out).await?;
        assert_eq!(now(), before);
        assert_eq!(
            mesh.presence.sessions_shown(),
            HashSet::from([key.to_string()])
        );
        // Also if it was in the background: the message does not say that it is not.
        mac.foreground(false);
        let before = now();
        mac.command(mesh, &shown, &out).await?;
        assert_eq!(now(), before);
        assert!(mesh.presence.sessions_shown().is_empty());
        // The agent is done.
        f.report(axon_proto::v1::SessionStatus::Running)?;
        f.report(axon_proto::v1::SessionStatus::Idle)?;
        let sessions = axon_dispatch::SessionService::new(mesh.store.clone());
        let record = sessions.by_pane(&key.to_string())?.unwrap();
        assert!(crate::push::tests::reaches(mesh, &record, "phone").await?);
        // It still gets every event.
        assert!(feed.view.is_none() && feed.focus.try_recv().is_err());
        Ok(())
    }
}
