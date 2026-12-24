//! In-memory Desktop Presence Lease store, cross-node peer sync, and
//! transition-only `presence.updated` event emission.
use crate::{Api, Mesh, auth};
use axon_dispatch::Error;
use axon_proto::topology::{DesktopPresenceRequest, DesktopPresenceStatus};
use axum::{Extension, Json, extract::State};
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout},
};

pub(crate) const DEFAULT_TTL_SEC: u64 = 45;
pub(crate) const MIN_TTL_SEC: u64 = 10;
pub(crate) const MAX_TTL_SEC: u64 = 120;
const MAX_CLIENTS_PER_NODE: usize = 256;
const PEER_REFRESH_INTERVAL: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct LeaseEntry {
    expires_mono: Instant,
    expires_wall: DateTime<Utc>,
}

struct PeerSnapshot {
    boot_id: String,
    leases: HashMap<String, LeaseEntry>,
}

#[derive(Default)]
struct StateInner {
    local: HashMap<String, LeaseEntry>,
    peers: HashMap<String, PeerSnapshot>,
    last_broadcast_active: bool,
}

#[derive(Clone)]
pub(crate) struct DesktopPresence {
    state: Arc<Mutex<StateInner>>,
    /// Signaled only when local leases change (drives outbound peer sync).
    local_changed: watch::Sender<()>,
    /// Signaled when any local or peer lease changes (drives local expiry timer).
    expiry_changed: watch::Sender<()>,
    active_tx: watch::Sender<bool>,
}

impl Default for DesktopPresence {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(StateInner::default())),
            local_changed: watch::channel(()).0,
            expiry_changed: watch::channel(()).0,
            active_tx: watch::channel(false).0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PeerDesktopLease {
    client_id: String,
    remaining_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PeerDesktopSync {
    #[serde(default)]
    boot_id: String,
    #[serde(default)]
    leases: Vec<PeerDesktopLease>,
}

fn validate_label(
    raw: &str,
    name: &'static str,
    allow_empty: bool,
) -> axon_dispatch::Result<String> {
    if raw.chars().any(char::is_control) {
        return Err(Error::Invalid(name));
    }
    let trimmed = raw.trim();
    if (!allow_empty && trimmed.is_empty()) || trimmed.chars().count() > 128 {
        return Err(Error::Invalid(name));
    }
    Ok(trimmed.to_owned())
}

fn prune_and_summarize(
    inner: &mut StateInner,
    now_mono: Instant,
) -> (
    DesktopPresenceStatus,
    Option<Instant>,
    Option<DesktopPresenceStatus>,
) {
    inner.local.retain(|_, lease| lease.expires_mono > now_mono);
    inner.peers.retain(|_, snap| {
        snap.leases.retain(|_, lease| lease.expires_mono > now_mono);
        !snap.leases.is_empty()
    });

    let mut active_ids: HashSet<&str> = HashSet::new();
    let mut max_wall: Option<DateTime<Utc>> = None;
    let mut earliest_mono: Option<Instant> = None;

    for (id, lease) in &inner.local {
        active_ids.insert(id.as_str());
        max_wall = Some(match max_wall {
            Some(cur) => cur.max(lease.expires_wall),
            None => lease.expires_wall,
        });
        earliest_mono = Some(match earliest_mono {
            Some(cur) => cur.min(lease.expires_mono),
            None => lease.expires_mono,
        });
    }
    for snap in inner.peers.values() {
        for (id, lease) in &snap.leases {
            active_ids.insert(id.as_str());
            max_wall = Some(match max_wall {
                Some(cur) => cur.max(lease.expires_wall),
                None => lease.expires_wall,
            });
            earliest_mono = Some(match earliest_mono {
                Some(cur) => cur.min(lease.expires_mono),
                None => lease.expires_mono,
            });
        }
    }

    let status = DesktopPresenceStatus {
        desktop_active: !active_ids.is_empty(),
        active_clients: active_ids.len(),
        expires_at: (!active_ids.is_empty()).then_some(max_wall).flatten(),
    };
    let transition = if status.desktop_active != inner.last_broadcast_active {
        inner.last_broadcast_active = status.desktop_active;
        Some(status.clone())
    } else {
        None
    };
    (status, earliest_mono, transition)
}

impl DesktopPresence {
    fn sync_active_watch(&self, active: bool) {
        if *self.active_tx.borrow() != active {
            self.active_tx.send_replace(active);
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        let now = Instant::now();
        let mut inner = self.state.lock().unwrap();
        let (status, _, _) = prune_and_summarize(&mut inner, now);
        // Keep the watch channel coherent if an expiry happened before the watcher ran.
        self.sync_active_watch(status.desktop_active);
        status.desktop_active
    }

    pub(crate) fn subscribe_active(&self) -> watch::Receiver<bool> {
        self.active_tx.subscribe()
    }

    pub(crate) fn apply_local(
        &self,
        req: DesktopPresenceRequest,
    ) -> axon_dispatch::Result<(DesktopPresenceStatus, Option<DesktopPresenceStatus>)> {
        let client_id = validate_label(&req.client_id, "invalid clientId", false)?;
        let _ = validate_label(&req.client, "invalid client", true)?;
        let _ = validate_label(&req.host_id, "invalid hostId", true)?;
        let ttl_sec = req
            .ttl_sec
            .unwrap_or(DEFAULT_TTL_SEC)
            .clamp(MIN_TTL_SEC, MAX_TTL_SEC);
        let ttl = Duration::from_secs(ttl_sec);
        let now_mono = Instant::now();
        let now_wall = Utc::now();
        let mut inner = self.state.lock().unwrap();
        inner.local.retain(|_, lease| lease.expires_mono > now_mono);
        if req.active {
            if !inner.local.contains_key(&client_id) && inner.local.len() >= MAX_CLIENTS_PER_NODE {
                return Err(Error::Invalid("too many active presence clients"));
            }
            inner.local.insert(
                client_id,
                LeaseEntry {
                    expires_mono: now_mono + ttl,
                    expires_wall: now_wall + chrono::Duration::seconds(ttl_sec as i64),
                },
            );
        } else {
            inner.local.remove(&client_id);
        }
        let (status, _, transition) = prune_and_summarize(&mut inner, now_mono);
        self.sync_active_watch(status.desktop_active);
        drop(inner);
        self.expiry_changed.send_replace(());
        self.local_changed.send_replace(());
        Ok((status, transition))
    }

    #[cfg(test)]
    pub(crate) fn insert_local_for_test(
        &self,
        client_id: &str,
        ttl: Duration,
    ) -> (DesktopPresenceStatus, Option<DesktopPresenceStatus>) {
        let now_mono = Instant::now();
        let now_wall = Utc::now();
        let mut inner = self.state.lock().unwrap();
        inner.local.insert(
            client_id.to_owned(),
            LeaseEntry {
                expires_mono: now_mono + ttl,
                expires_wall: now_wall
                    + chrono::Duration::milliseconds(ttl.as_millis().max(1000) as i64),
            },
        );
        let (status, _, transition) = prune_and_summarize(&mut inner, now_mono);
        self.sync_active_watch(status.desktop_active);
        drop(inner);
        self.expiry_changed.send_replace(());
        self.local_changed.send_replace(());
        (status, transition)
    }

    pub(super) fn apply_peer(
        &self,
        peer_node: String,
        payload: PeerDesktopSync,
    ) -> axon_dispatch::Result<(DesktopPresenceStatus, Option<DesktopPresenceStatus>)> {
        if payload.leases.len() > MAX_CLIENTS_PER_NODE {
            return Err(Error::Invalid("too many peer presence leases"));
        }
        let now_mono = Instant::now();
        let now_wall = Utc::now();
        let max_ms = MAX_TTL_SEC * 1000;
        let mut leases = HashMap::new();
        for item in payload.leases {
            let client_id = validate_label(&item.client_id, "invalid clientId", false)?;
            let remaining_ms = item.remaining_ms.min(max_ms);
            if remaining_ms == 0 {
                continue;
            }
            let dur = Duration::from_millis(remaining_ms);
            leases.insert(
                client_id,
                LeaseEntry {
                    expires_mono: now_mono + dur,
                    expires_wall: now_wall + chrono::Duration::milliseconds(remaining_ms as i64),
                },
            );
        }
        let mut inner = self.state.lock().unwrap();
        if leases.is_empty() {
            inner.peers.remove(&peer_node);
        } else {
            inner.peers.insert(
                peer_node,
                PeerSnapshot {
                    boot_id: payload.boot_id,
                    leases,
                },
            );
        }
        let (status, _, transition) = prune_and_summarize(&mut inner, now_mono);
        self.sync_active_watch(status.desktop_active);
        drop(inner);
        // Only wake the local expiry timer; never re-trigger outbound peer sync!
        self.expiry_changed.send_replace(());
        Ok((status, transition))
    }

    pub(crate) fn peer_rebooted(
        &self,
        peer_node: &str,
        boot_id: &str,
    ) -> Option<DesktopPresenceStatus> {
        let now_mono = Instant::now();
        let mut inner = self.state.lock().unwrap();
        if inner
            .peers
            .get(peer_node)
            .is_some_and(|snap| snap.boot_id != boot_id)
        {
            inner.peers.remove(peer_node);
        }
        let (status, _, transition) = prune_and_summarize(&mut inner, now_mono);
        self.sync_active_watch(status.desktop_active);
        drop(inner);
        self.expiry_changed.send_replace(());
        transition
    }

    pub(crate) fn check_expiry(
        &self,
    ) -> (
        DesktopPresenceStatus,
        Option<Instant>,
        Option<DesktopPresenceStatus>,
    ) {
        let now_mono = Instant::now();
        let mut inner = self.state.lock().unwrap();
        let (status, next_expiry, transition) = prune_and_summarize(&mut inner, now_mono);
        self.sync_active_watch(status.desktop_active);
        (status, next_expiry, transition)
    }

    fn local_sync_payload(&self, boot_id: &str) -> PeerDesktopSync {
        let now_mono = Instant::now();
        let mut inner = self.state.lock().unwrap();
        inner.local.retain(|_, lease| lease.expires_mono > now_mono);
        let leases = inner
            .local
            .iter()
            .filter_map(|(client_id, lease)| {
                let rem = lease.expires_mono.saturating_duration_since(now_mono);
                let ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX);
                (ms > 0).then(|| PeerDesktopLease {
                    client_id: client_id.clone(),
                    remaining_ms: ms.min(MAX_TTL_SEC * 1000),
                })
            })
            .collect();
        PeerDesktopSync {
            boot_id: boot_id.to_owned(),
            leases,
        }
    }
}

async fn emit_if_transitioned(m: &Mesh, transition: Option<DesktopPresenceStatus>) {
    if let Some(ev) = transition {
        let payload = json!(ev);
        if let Err(err) = m
            .db(move |m| Ok(m.store.append_event("presence.updated", None, payload)?))
            .await
        {
            tracing::warn!(%err, "failed to emit presence.updated");
        }
    }
}

pub(super) async fn update(
    State(m): State<Mesh>,
    Json(req): Json<DesktopPresenceRequest>,
) -> Api<DesktopPresenceStatus> {
    let (status, transition) = m.desktop_presence.apply_local(req)?;
    emit_if_transitioned(&m, transition).await;
    Ok(Json(status))
}

pub(super) async fn get(State(m): State<Mesh>) -> Api<DesktopPresenceStatus> {
    let (status, _, transition) = m.desktop_presence.check_expiry();
    emit_if_transitioned(&m, transition).await;
    Ok(Json(status))
}

pub(super) async fn peer_sync(
    State(m): State<Mesh>,
    Extension(auth::Sender(node)): Extension<auth::Sender>,
    Json(payload): Json<PeerDesktopSync>,
) -> Api<Value> {
    let (_, transition) = m.desktop_presence.apply_peer(node, payload)?;
    emit_if_transitioned(&m, transition).await;
    Ok(Json(json!({"ok": true})))
}

impl Mesh {
    pub(super) async fn sync_desktop_presence(&self) {
        let expiry_loop = self.watch_desktop_presence_expiry();
        let peer_loop = async {
            if self.peers.is_empty() {
                let mut stop = self.stop.clone();
                let _ = stop.wait_for(|v| *v).await;
                return;
            }
            let boot_id = axon_mux::boot_id();
            join_all(
                self.peers
                    .keys()
                    .map(|node| self.sync_desktop_presence_to(node, &boot_id)),
            )
            .await;
        };
        tokio::join!(expiry_loop, peer_loop);
    }

    async fn watch_desktop_presence_expiry(&self) {
        let mut changed = self.desktop_presence.expiry_changed.subscribe();
        let mut stop = self.stop.clone();
        loop {
            let (_, next_expiry, transition) = self.desktop_presence.check_expiry();
            emit_if_transitioned(self, transition).await;
            if let Some(deadline) = next_expiry {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|v| *v) => return,
                    _ = changed.changed() => {},
                    _ = sleep_until(deadline) => {},
                }
            } else {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|v| *v) => return,
                    _ = changed.changed() => {},
                }
            }
        }
    }

    async fn sync_desktop_presence_to(&self, node: &str, boot_id: &str) {
        let mut changed = self.desktop_presence.local_changed.subscribe();
        let mut stop = self.stop.clone();
        let mut refresh = tokio::time::interval(PEER_REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_non_empty = false;
        loop {
            let woke_by_change = tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = changed.changed() => true,
                _ = refresh.tick() => false,
            };
            let payload = self.desktop_presence.local_sync_payload(boot_id);
            let non_empty = !payload.leases.is_empty();
            if !woke_by_change && !non_empty && !last_non_empty {
                continue;
            }
            last_non_empty = non_empty;
            let _ = timeout(
                Duration::from_secs(2),
                self.post::<Value>(node, "/peer/v1/desktop-presence", &payload),
            )
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(client_id: &str, active: bool, ttl_sec: Option<u64>) -> DesktopPresenceRequest {
        DesktopPresenceRequest {
            client_id: client_id.into(),
            client: "nekox-macos".into(),
            host_id: "mini".into(),
            active,
            idle_sec: 2,
            ttl_sec,
        }
    }

    #[test]
    fn renew_ttl_clamp_revoke_and_transition_only_events() {
        let presence = DesktopPresence::default();
        assert!(!presence.is_active());

        // First active lease transitions false -> true and emits once.
        let (status, ev) = presence.apply_local(req("c1", true, Some(5))).unwrap();
        assert!(status.desktop_active);
        assert_eq!(status.active_clients, 1);
        assert!(status.expires_at.is_some());
        assert_eq!(ev, Some(status));

        // Renewing does NOT emit a duplicate transition event.
        let (status2, ev2) = presence.apply_local(req("c1", true, Some(300))).unwrap();
        assert!(status2.desktop_active);
        assert_eq!(status2.active_clients, 1);
        assert!(ev2.is_none());

        // Second client keeps desktopActive=true without emitting transition.
        let (status3, ev3) = presence.apply_local(req("c2", true, None)).unwrap();
        assert!(status3.desktop_active);
        assert_eq!(status3.active_clients, 2);
        assert!(ev3.is_none());

        // Revoking one client while another stays active does not flip desktopActive.
        let (status4, ev4) = presence.apply_local(req("c1", false, None)).unwrap();
        assert!(status4.desktop_active);
        assert_eq!(status4.active_clients, 1);
        assert!(ev4.is_none());

        // Revoking the last client transitions true -> false and emits once.
        let (status5, ev5) = presence.apply_local(req("c2", false, None)).unwrap();
        assert!(!status5.desktop_active);
        assert_eq!(status5.active_clients, 0);
        assert!(status5.expires_at.is_none());
        assert_eq!(ev5, Some(status5));

        // Repeating revocation does not emit again.
        let (_, ev6) = presence.apply_local(req("c2", false, None)).unwrap();
        assert!(ev6.is_none());
    }

    #[tokio::test]
    async fn natural_ttl_expiry_transitions_to_inactive() {
        let presence = DesktopPresence::default();
        let (_, ev) = presence.insert_local_for_test("c1", Duration::from_millis(60));
        assert!(ev.is_some_and(|s| s.desktop_active));
        assert!(presence.is_active());
        tokio::time::sleep(Duration::from_millis(90)).await;
        let (status, next, transition) = presence.check_expiry();
        assert!(!status.desktop_active);
        assert_eq!(status.active_clients, 0);
        assert!(next.is_none());
        assert!(transition.is_some_and(|s| !s.desktop_active));
    }

    #[test]
    fn peer_sync_dedups_clients_and_invalidates_on_peer_reboot() {
        let presence = DesktopPresence::default();
        let (s1, ev1) = presence
            .apply_peer(
                "mini".into(),
                PeerDesktopSync {
                    boot_id: "boot-1".into(),
                    leases: vec![PeerDesktopLease {
                        client_id: "nekox-1".into(),
                        remaining_ms: 45_000,
                    }],
                },
            )
            .unwrap();
        assert!(s1.desktop_active);
        assert_eq!(s1.active_clients, 1);
        assert!(ev1.is_some());

        // Same boot_id does not invalidate.
        assert!(presence.peer_rebooted("mini", "boot-1").is_none());
        assert!(presence.is_active());

        // New boot_id invalidates peer snapshot and transitions true -> false.
        let ev2 = presence.peer_rebooted("mini", "boot-2");
        assert!(ev2.is_some_and(|s| !s.desktop_active && s.active_clients == 0));
        assert!(!presence.is_active());
    }

    #[test]
    fn apply_peer_never_wakes_local_sync() {
        let presence = DesktopPresence::default();
        let mut local_rx = presence.local_changed.subscribe();
        let mut expiry_rx = presence.expiry_changed.subscribe();
        let _ = local_rx.borrow_and_update();
        let _ = expiry_rx.borrow_and_update();

        presence
            .apply_peer(
                "mini".into(),
                PeerDesktopSync {
                    boot_id: "boot-1".into(),
                    leases: vec![PeerDesktopLease {
                        client_id: "nekox-1".into(),
                        remaining_ms: 45_000,
                    }],
                },
            )
            .unwrap();
        assert!(!local_rx.has_changed().unwrap());
        assert!(expiry_rx.has_changed().unwrap());
        let _ = expiry_rx.borrow_and_update();

        presence.peer_rebooted("mini", "boot-2");
        assert!(!local_rx.has_changed().unwrap());
        assert!(expiry_rx.has_changed().unwrap());

        presence
            .apply_local(req("local-1", true, Some(45)))
            .unwrap();
        assert!(local_rx.has_changed().unwrap());
    }
}
