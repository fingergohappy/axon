use crate::{Api, Mesh, auth::Sender, panes::meta, refusal};
use anyhow::{Result, ensure};
use axon_dispatch::{
    DispatchService, WatchdogService, watchdog::PeerReconciliation as Reconciliation,
};
use axon_proto::{
    v1::EventsResponse,
    v2::{DispatchStatus, HostCursor, PeerHealth},
};
use axum::{
    Extension, Json,
    extract::{Query, State},
};
use chrono::Utc;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::time::timeout;

pub(super) const MAX_EVENTS_WAIT_MS: u64 = 20_000;

#[derive(Deserialize)]
pub(super) struct Page {
    epoch: u64,
    after_seq: i64,
    #[serde(default)]
    limit: usize,
    #[serde(default)]
    wait_ms: u64,
}
pub(super) async fn events(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Query(p): Query<Page>,
) -> Api<EventsResponse> {
    // Only authenticated peers with a free slot can park a request. All
    // others still get a normal page, without queueing for a permit.
    let permit = peer
        .filter(|_| p.wait_ms > 0)
        .and_then(|Extension(Sender(node))| m.peer_event_slots.get(&node))
        .and_then(|slots| slots.clone().try_acquire_owned().ok());
    let wait = if permit.is_some() {
        Duration::from_millis(p.wait_ms.min(MAX_EVENTS_WAIT_MS))
    } else {
        Duration::ZERO
    };
    let deadline = tokio::time::Instant::now() + wait;
    // Subscribe before reading so a commit racing the query cannot be missed.
    let mut rx = m.store.subscribe_owner();
    let mut stop = m.stop.clone();
    let read = || {
        m.db(move |m| {
            Ok(m.store
                .events_since(m.store.owner(), p.epoch, p.after_seq, p.limit)?)
        })
    };
    let mut page = read().await?;
    // Imports also advance latest_seq. Only owner rows or resync justify
    // an early reply, even if notifications keep arriving.
    while !wait.is_zero() && !page.resync_required && page.events.is_empty() {
        let expired = tokio::select! {
            biased;
            _ = stop.wait_for(|v| *v) => break,
            _ = tokio::time::sleep_until(deadline) => true,
            // A lagged receiver needs the same catch-up read. Coalesce bursts
            // before querying, keeping any wake that races the new read.
            _ = rx.recv() => false,
        };
        rx = rx.resubscribe();
        page = read().await?;
        if expired {
            break;
        }
    }
    Ok(Json(page))
}
pub(super) async fn health(State(m): State<Mesh>) -> Json<PeerHealth> {
    Json(PeerHealth {
        node_id: m.config.node_id.clone(),
        online: true,
        rtt_ms: 0,
        boot_id: axon_mux::boot_id(),
        version: crate::update::version().into(),
        updated_at: Utc::now(),
        error: String::new(),
    })
}
pub(super) async fn list(State(m): State<Mesh>) -> Api<Value> {
    let (mut peers, versions) = m
        .db(|m| Ok((m.store.peers()?, m.store.peer_versions()?)))
        .await?;
    peers.retain(|p| m.peers.contains_key(&p.id));
    let peers = peers.iter().map(|peer| {
        let mut row = json!(peer);
        let version = versions.get(&peer.id).filter(|version| !version.is_empty());
        row["version"] = json!(version);
        row
    });
    Ok(Json(peers.collect()))
}
/// What a peer still runs: panes, and headless workers, which are in no
/// workspace. Older peers do not list the latter.
pub(crate) fn live_instances(view: &Value) -> Option<Vec<&Value>> {
    let snapshot = &view["snapshot"];
    let panes = snapshot["workspace"]["paneInstances"].as_array()?;
    let workers = snapshot["workers"].as_array().into_iter().flatten();
    Some(
        panes
            .iter()
            .filter(|pane| pane["lifecycleState"] != "exited")
            .chain(workers)
            .collect(),
    )
}

pub(super) async fn snapshot(State(m): State<Mesh>) -> Api<Value> {
    Ok(Json(m.db(Mesh::snapshot).await?))
}
pub(super) async fn panes(State(m): State<Mesh>) -> Api<Vec<Value>> {
    let mut views = vec![m.db(Mesh::snapshot).await?];
    let m = &m;
    let states = &m.db(|m| Ok(m.store.peers()?)).await?;
    let mut others = join_all(m.peers.keys().map(|node| async move {
        let offline = states.iter().any(|p| p.id == *node && !p.online);
        if !offline && let Ok(view) = m.fetch_view(node).await {
            return view;
        }
        let mut view = m
            .views
            .lock()
            .unwrap()
            .get(node)
            .map(|cached| cached.view.clone())
            .unwrap_or_else(|| json!({"nodeId":node,"surfaces":[]}));
        view["online"] = json!(false);
        view["snapshotComplete"] = json!(false);
        view
    }))
    .await;
    others.sort_by(|a, b| a["nodeId"].as_str().cmp(&b["nodeId"].as_str()));
    views.extend(others);
    Ok(Json(views))
}
/// When a peer has last answered.
#[derive(Clone, Copy)]
pub(crate) struct Heard {
    /// It stands still while this host sleeps.
    at: Instant,
    pub(crate) time: chrono::DateTime<Utc>,
}

impl Heard {
    pub(crate) fn now() -> Self {
        let (at, time) = (Instant::now(), Utc::now());
        Self { at, time }
    }
}

impl Mesh {
    fn snapshot(&self) -> Result<Value> {
        let s = self.store.snapshot()?;
        let surfaces = self.adapters.lock().unwrap().surfaces();
        Ok(json!({
            "nodeId": self.config.node_id, "online": true,
            "snapshotComplete": true, "surfaces": surfaces,
            "snapshot": {
                "cursor": s.cursor, "workspace": s.workspace,
                "paneMeta": s.pane_meta.iter().map(meta).collect::<Vec<_>>(),
                "pendingRestorePaneKeys": s.pending_restore_pane_keys,
                "pendingReplyDispatchIds": s.pending_reply_dispatch_ids,
                "workers": s.workers.iter()
                    .map(|(key, instance)| json!({"paneKey": key, "instanceId": instance}))
                    .collect::<Vec<_>>()
            }
        }))
    }
    pub(crate) async fn fetch_view(&self, node: &str) -> Result<Value> {
        // Capture local timestamp BEFORE sending the snapshot RPC so it is a
        // strict lower bound on when the peer generated the snapshot.
        let fetched_at = Utc::now().timestamp();
        let view: Value =
            timeout(Duration::from_secs(3), self.get(node, "/peer/v1/snapshot")).await??;
        ensure!(
            view["nodeId"] == node
                && view["snapshotComplete"] == true
                && view["snapshot"]["workspace"]["paneInstances"].is_array(),
            "incomplete snapshot"
        );
        let cursor: HostCursor = serde_json::from_value(view["snapshot"]["cursor"].clone())?;
        let mut views = self.views.lock().unwrap();
        if let Some(old) = views.get(node)
            && let Ok(last) =
                serde_json::from_value::<HostCursor>(old.view["snapshot"]["cursor"].clone())
            && (last.log_epoch, last.seq) > (cursor.log_epoch, cursor.seq)
        {
            return Ok(old.view.clone());
        }
        views.insert(
            node.into(),
            crate::CachedPeerView {
                view: view.clone(),
                fetched_at,
            },
        );
        Ok(view)
    }
    pub(crate) async fn heartbeat(&self, node: &str) -> Result<bool> {
        let health = self.ask_health(node, Duration::from_secs(5)).await;
        self.take_health(node, health).await
    }

    async fn ask_health(&self, node: &str, patience: Duration) -> PeerHealth {
        let start = Instant::now();
        let mut h = match timeout(patience, self.get::<PeerHealth>(node, refusal::HEALTH))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|answer| answer)
            .and_then(|h| {
                ensure!(
                    h.node_id == node && h.online,
                    "the answer of another machine"
                );
                Ok(h)
            }) {
            Ok(h) => {
                let mut heard = self.heard.lock().unwrap();
                heard.insert(node.into(), Heard::now());
                drop(heard);
                h
            }
            Err(error) => PeerHealth {
                node_id: node.into(),
                online: false,
                rtt_ms: 0,
                boot_id: String::new(),
                version: String::new(),
                updated_at: Utc::now(),
                error: refusal::describe(
                    &self.config.node_id,
                    node,
                    self.peers.get(node).map_or("", |peer| &peer.url),
                    &error,
                ),
            },
        };
        h.rtt_ms = start.elapsed().as_millis() as u64;
        h.updated_at = Utc::now();
        h
    }

    /// Whether to ask again soon.
    async fn take_health(&self, node: &str, h: PeerHealth) -> Result<bool> {
        self.noted.heartbeat(node, &h.error);
        let pre_queued = {
            let target_node = node.to_owned();
            self.db(move |m| {
                Ok(DispatchService::new(m.store.clone()).queued_remote_for_node(&target_node)?)
            })
            .await?
        };
        let mut view = None;
        if h.online {
            view = self.fetch_view(node).await.ok();
            crate::rest::devices::repair(self, node).await?;
            // Before reconciling receipts, migrate target_instance_id for any
            // remote dispatches whose target pane was restored onto a new
            // instance at the same pane_key (#61).
            if let Some(live) = view.as_ref().and_then(live_instances) {
                let mut live_by_pane: std::collections::HashMap<
                    String,
                    axon_proto::address::InstanceId,
                > = std::collections::HashMap::new();
                let mut all_live_instances: std::collections::HashSet<String> =
                    std::collections::HashSet::new();
                for p in live {
                    if let Some(inst_str) = p["instanceId"].as_str() {
                        all_live_instances.insert(inst_str.to_owned());
                        if let Some(pane_key) = p["paneKey"].as_str()
                            && let Ok(inst_id) = inst_str.parse()
                        {
                            live_by_pane.insert(pane_key.to_owned(), inst_id);
                        }
                    }
                }
                if !live_by_pane.is_empty() {
                    let target_node = node.to_owned();
                    let _ = self
                        .db(move |m| {
                            let svc = DispatchService::new(m.store.clone());
                            let wd = WatchdogService::new(m.store.clone());
                            let now = Utc::now().timestamp();
                            for (req, rec) in svc.queued_remote_for_node(&target_node)? {
                                if let Some(old_inst) = &rec.target_instance_id
                                    && !all_live_instances.contains(old_inst.as_str())
                                    && let Some(new_inst) =
                                        live_by_pane.get(&req.target.to_string())
                                {
                                    let _ = svc.migrate_remote_target_instance(
                                        &req.dispatch_id,
                                        old_inst,
                                        new_inst,
                                        now,
                                    );
                                }
                            }
                            for (task, old_inst) in wd.active_dispatches()? {
                                if task.target.node_id() != target_node
                                    || task.sender_node_id != m.store.owner()
                                {
                                    continue;
                                }
                                if !all_live_instances.contains(old_inst.as_str())
                                    && let Some(new_inst) =
                                        live_by_pane.get(&task.target.to_string())
                                {
                                    let _ = svc.migrate_remote_target_instance(
                                        &task.dispatch_id,
                                        &old_inst,
                                        new_inst,
                                        now,
                                    );
                                }
                            }
                            Ok(())
                        })
                        .await;
                }
            }
            if let Err(e) = self.refresh_receipts(node).await {
                tracing::warn!(node, "receipt reconciliation: {e}");
            }
        }
        let cursor = view.as_ref().and_then(|v| {
            serde_json::from_value::<HostCursor>(v["snapshot"]["cursor"].clone()).ok()
        });
        self.db(move |m| {
            let node = &h.node_id;
            // Invalidate replay eligibility before cache_peer can publish
            // host.status and wake either REST or WS clients.
            if !h.online || cursor.is_none() {
                if let Some(view) = m.topologies.lock().unwrap().get_mut(node) {
                    let host = &mut view.hosts[0];
                    host.online = h.online;
                    host.snapshot_complete = false;
                    host.error.clone_from(&h.error);
                }
                m.wake_peer_feed(node);
            }
            if m.store.cache_peer(&h, cursor.map(|c| (c.seq as u64, c)))? {
                m.presence.peer_rebooted(node, &h.boot_id);
                m.invalidate_bootstrap_on_reboot(node, &h.boot_id);
                if let Some(status) = m.desktop_presence.peer_rebooted(node, &h.boot_id) {
                    let _ = m
                        .store
                        .append_event("presence.updated", None, json!(status));
                }
                m.wake_peer_feed(node);
            }
            let watchdog = WatchdogService::new(m.store.clone());
            let now = Utc::now().timestamp();
            let pending_restore: std::collections::HashSet<&str> = view
                .as_ref()
                .and_then(|v| v["snapshot"]["pendingRestorePaneKeys"].as_array())
                .into_iter()
                .flatten()
                .filter_map(|k| k.as_str())
                .collect();
            let pending_replies: std::collections::HashSet<&str> = view
                .as_ref()
                .and_then(|v| v["snapshot"]["pendingReplyDispatchIds"].as_array())
                .into_iter()
                .flatten()
                .filter_map(|k| k.as_str())
                .collect();
            let live_panes = view.as_ref().and_then(live_instances);
            for (task, id) in watchdog.active_dispatches()? {
                if task.target.node_id() != node || task.sender_node_id != m.store.owner() {
                    continue;
                }
                let target_str = task.target.to_string();
                let evidence = match &live_panes {
                    None => Reconciliation::Pending,
                    Some(panes) if panes.iter().any(|p| p["instanceId"] == id.as_str()) => {
                        Reconciliation::InstanceLive
                    }
                    Some(_)
                        if pending_restore.contains(target_str.as_str())
                            || pending_replies.contains(task.dispatch_id.as_str()) =>
                    {
                        Reconciliation::Pending
                    }
                    Some(_) => Reconciliation::InstanceMissing,
                };
                match watchdog.observe_peer(&task.dispatch_id, &h, evidence, now) {
                    Ok(Some(_)) => m.notify.notify_one(),
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(%error, dispatch = %task.dispatch_id, "peer observation failed")
                    }
                }
            }
            if let Some(panes) = &live_panes {
                let service = DispatchService::new(m.store.clone());
                for (req, old_receipt) in pre_queued {
                    let target_str = req.target.to_string();
                    if pending_restore.contains(target_str.as_str())
                        || pending_replies.contains(req.dispatch_id.as_str())
                        || panes.iter().any(|p| p["paneKey"] == target_str.as_str())
                    {
                        continue;
                    }
                    let Ok(mut current) = service.receipt(&req.dispatch_id) else {
                        continue;
                    };
                    if current.status != DispatchStatus::Queued {
                        continue;
                    }
                    let check_id = current
                        .target_instance_id
                        .as_ref()
                        .or(old_receipt.target_instance_id.as_ref());
                    let missing = check_id
                        .is_some_and(|id| !panes.iter().any(|p| p["instanceId"] == id.as_str()));
                    if !missing {
                        continue;
                    }
                    current.status = DispatchStatus::PaneNotFound;
                    if let Err(error) = m.origins().record(&req, &current, None) {
                        tracing::warn!(%error, dispatch = %req.dispatch_id, "failed retiring remote queued dispatch");
                    }
                }
            }
            if let Err(error) = m.prune_dispatches_in_db() {
                tracing::warn!(%error, "heartbeat dispatch cleanup failed");
            }
            let needs_recheck = if let Some(fetched_at) =
                m.views.lock().unwrap().get(node).map(|c| c.fetched_at)
            {
                DispatchService::new(m.store.clone())
                    .has_remote_dispatch_at_or_after(node, fetched_at)
                    .unwrap_or(false)
            } else {
                false
            };
            Ok(needs_recheck)
        })
        .await
    }

    /// A peer that sleeps or has lost its network does not say so. If nothing
    /// was heard of one for a while, it is asked whether it is there, with the
    /// smallest request there is.
    pub(super) async fn watch_peers(&self) {
        const SILENCE: Duration = Duration::from_secs(4);
        const PATIENCE: Duration = Duration::from_secs(2);
        let watches = self.peers.keys();
        let watches = watches.map(|node| self.watch_peer(node, SILENCE, PATIENCE));
        let mut stop = self.stop.clone();
        tokio::select! {
            _ = stop.wait_for(|v| *v) => {}
            _ = join_all(watches) => {}
        }
        // The others end by themselves.
        std::future::pending().await
    }

    pub(crate) async fn watch_peer(&self, node: &str, quiet: Duration, patience: Duration) {
        let is_online = || {
            let views = self.topologies.lock().unwrap();
            let host = views.get(node).and_then(|view| view.hosts.first());
            host.is_some_and(|host| host.online)
        };
        let silence = || {
            let heard = self.heard.lock().unwrap();
            heard.get(node).map_or(quiet, |last| last.at.elapsed())
        };
        let mut is_lost = false;
        loop {
            tokio::time::sleep(quiet.saturating_sub(silence()).max(patience / 2)).await;
            if !is_online() {
                // Whoever follows its events asks it again and again.
                continue;
            }
            if std::mem::take(&mut is_lost) {
                self.heartbeat_wake.notify_one();
            }
            let start = tokio::time::Instant::now();
            if silence() < quiet || self.ask_health(node, patience).await.online {
                continue;
            }
            // One lost packet is no reason, and neither is a network that is
            // changing: then a request can fail at once.
            tokio::time::sleep_until(start + patience).await;
            if silence() < quiet {
                continue;
            }
            let health = self.ask_health(node, patience).await;
            // Something else may have come through in the meantime.
            if health.online || silence() < quiet {
                continue;
            }
            is_lost = true;
            if let Err(error) = self.take_health(node, health).await {
                tracing::warn!(node, %error, "cannot note that a peer is gone");
            }
        }
    }

    pub(super) async fn heartbeats(&self) {
        let mut ticks = tokio::time::interval(Duration::from_secs(15));
        let mut recheck = false;
        loop {
            tokio::select! {
                _ = ticks.tick() => {}
                _ = tokio::time::sleep(Duration::from_millis(1050)), if recheck => {}
                _ = self.heartbeat_wake.notified() => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            self.nonces
                .lock()
                .unwrap()
                .retain(|_, expiry| *expiry >= Utc::now().timestamp());
            let results = join_all(self.peers.keys().map(|node| async move {
                match self.heartbeat(node).await {
                    Ok(needs_recheck) => needs_recheck,
                    Err(e) => {
                        tracing::warn!(node, "heartbeat: {e}");
                        false
                    }
                }
            }))
            .await;
            recheck = results.into_iter().any(|b| b);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{ChannelService, NativePtyBackend, NodeConfig, PeerEntry, Store};
    use axon_proto::v1::EventEnvelope;
    use tempfile::TempDir;
    use tokio::sync::watch;

    fn fixture() -> Result<(TempDir, Mesh, watch::Sender<bool>)> {
        node("owner", "gateway", "http://127.0.0.1:0".into())
    }

    pub(crate) fn node(
        id: &str,
        peer: &str,
        url: String,
    ) -> Result<(TempDir, Mesh, watch::Sender<bool>)> {
        let dir = tempfile::tempdir()?;
        let config = NodeConfig {
            node_id: id.into(),
            cluster_secret: "test-secret".into(),
            unix_socket: dir.path().join("socket").to_string_lossy().into(),
            ..Default::default()
        };
        let store = Store::open(":memory:", &config.node_id)?;
        let channels = ChannelService::new(store.clone(), &[])?;
        let mux = NativePtyBackend::new(
            &config.node_id,
            dir.path().join("shims"),
            dir.path().join("socket"),
            "unused",
        )?;
        let (stop, wait) = watch::channel(false);
        let entry = PeerEntry {
            id: peer.into(),
            url,
            quic_addr: String::new(),
        };
        let peers = [(peer.into(), entry)].into();
        let (mesh, _) = Mesh::new(config, peers, store, channels, mux, wait, None)?;
        Ok((dir, mesh, stop))
    }

    async fn request(m: &Mesh, extra: &str) -> Result<EventsResponse> {
        let epoch = m.store.cursor()?.log_epoch;
        let uri = format!("/peer/v1/events?epoch={epoch}&after_seq=0{extra}").parse()?;
        let query = Query::try_from_uri(&uri)?;
        let peer = Some(Extension(Sender("gateway".into())));
        let Json(page) = events(State(m.clone()), peer, query)
            .await
            .map_err(|e| e.0)?;
        Ok(page)
    }

    #[tokio::test]
    async fn fifth_poll_skips_wait_and_cancellation_releases_slots() -> Result<()> {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        let (_dir, m, _stop) = fixture()?;
        let slots = &m.peer_event_slots["gateway"];
        let mut pending: FuturesUnordered<_> =
            (0..4).map(|_| request(&m, "&wait_ms=20000")).collect();
        assert!(
            timeout(Duration::from_millis(25), pending.next())
                .await
                .is_err()
        );
        assert_eq!(slots.available_permits(), 0);
        let page = tokio::select! {
            _ = pending.next() => anyhow::bail!("a poll returned before its deadline"),
            result = timeout(Duration::from_millis(500), request(&m, "&wait_ms=20000")) => result??,
        };
        assert!(page.events.is_empty() && !page.resync_required);
        assert_eq!(slots.available_permits(), 0);
        drop(pending);
        assert_eq!(slots.available_permits(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn owner_commit_wakes_long_poll() -> Result<()> {
        let (_dir, m, _stop) = fixture()?;
        let page = timeout(Duration::from_millis(500), request(&m, "")).await??;
        assert!(page.events.is_empty());
        let poll = request(&m, "&wait_ms=20000");
        tokio::pin!(poll);
        assert!(timeout(Duration::from_millis(25), &mut poll).await.is_err());
        m.store
            .append_event("pane.state", None, json!({"paneKey":"owner:p"}))?;
        let page = timeout(Duration::from_millis(500), poll).await??;
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].event_type, "pane.state");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn imported_event_neither_finishes_nor_extends_long_poll() -> Result<()> {
        let (_dir, m, _stop) = fixture()?;
        let started = tokio::time::Instant::now();
        let poll = request(&m, "&wait_ms=60000");
        tokio::pin!(poll);
        assert!(timeout(Duration::from_secs(5), &mut poll).await.is_err());
        let event = EventEnvelope {
            seq: 1,
            ts: Utc::now(),
            event_type: "pane.read".into(),
            session_id: None,
            payload: json!({"paneKey":"remote:p"}),
        };
        m.store.project_peer(
            "remote",
            None,
            HostCursor {
                log_epoch: 1,
                seq: 1,
            },
            &[event],
        )?;
        assert_eq!(m.store.cursor()?.seq, 1);
        let page = timeout(Duration::from_secs(16), poll).await??;
        assert!(started.elapsed() >= Duration::from_secs(20));
        assert_eq!(page.latest_seq, 1);
        assert!(page.events.is_empty() && !page.resync_required);
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_interrupts_long_poll() -> Result<()> {
        let (_dir, m, stop) = fixture()?;
        let poll = request(&m, "&wait_ms=20000");
        tokio::pin!(poll);
        assert!(timeout(Duration::from_millis(25), &mut poll).await.is_err());
        stop.send_replace(true);
        let page = timeout(Duration::from_millis(500), poll).await??;
        assert!(page.events.is_empty() && !page.resync_required);
        Ok(())
    }

    #[tokio::test]
    async fn stop_precedes_local_wake_and_offline_peer_backoff_wake() -> Result<()> {
        use futures_util::FutureExt;
        let (_dir, m, stop) = fixture()?;
        let mut live = m.store.subscribe_owner();
        let mut project = std::pin::pin!(m.project());
        // The fixture's peer is offline. Wait for its first host.status
        // commit, then let both loops enter their respective waits.
        tokio::select! {
            _ = &mut project => anyhow::bail!("projection stopped early"),
            result = timeout(Duration::from_secs(2), live.recv()) => result??,
        }
        assert!(
            timeout(Duration::from_millis(25), &mut project)
                .await
                .is_err()
        );
        m.topology_wake.notify_one();
        m.wake_peer_feed("gateway");
        stop.send_replace(true);
        timeout(Duration::from_millis(500), project).await?;
        // Both notifications must remain unconsumed when stop is ready.
        assert!(m.topology_wake.notified().now_or_never().is_some());
        assert!(m.peer_wakes["gateway"].notified().now_or_never().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn external_topology_changes_and_heartbeat_invalidation_wake_the_feed() -> Result<()> {
        use futures_util::FutureExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let (_owner_dir, owner, _stop_owner) = fixture()?;
        let (_dir, gateway, _stop) = node(
            "gateway",
            "owner",
            format!("http://{}", listener.local_addr()?),
        )?;
        let wake = &gateway.peer_wakes["owner"];
        let verify = async {
            let initial = gateway.fetch_topology("owner", true).await?;
            assert!(initial.hosts[0].snapshot_complete);
            owner
                .store
                .append_event("pane.read", None, json!({"paneKey":"owner:p"}))?;
            gateway.fetch_topology("owner", true).await?;
            assert!(wake.notified().now_or_never().is_none());
            owner.store.rebuild_log()?;
            gateway.fetch_topology("owner", true).await?;
            assert!(wake.notified().now_or_never().is_some());

            // Feed-driven refreshes must not cancel themselves.
            owner.store.rebuild_log()?;
            gateway.fetch_topology("owner", false).await?;
            assert!(wake.notified().now_or_never().is_none());
            let Json(mut previous) = health(State(owner.clone())).await;
            previous.boot_id = "previous-boot".into();
            gateway.store.cache_peer(&previous, None)?;
            gateway.heartbeat("owner").await?;
            assert!(wake.notified().now_or_never().is_some());
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _ = axum::serve(listener, owner.routes(false)) => anyhow::bail!("server stopped early"),
            result = verify => result?,
        }
        gateway.heartbeat("owner").await?;
        assert!(wake.notified().now_or_never().is_some());
        assert!(!gateway.topologies.lock().unwrap()["owner"].hosts[0].snapshot_complete);
        Ok(())
    }

    #[tokio::test]
    async fn gateway_keeps_signed_poll_until_peer_invalidation_or_stop() -> Result<()> {
        use axum::{
            extract::Request,
            middleware::{self, Next},
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let (_owner_dir, owner, _stop_owner) = fixture()?;
        let (_gateway_dir, gateway, stop) = node(
            "gateway",
            "owner",
            format!("http://{}", listener.local_addr()?),
        )?;
        let (tx, mut polls) = tokio::sync::mpsc::unbounded_channel();
        let routes =
            owner
                .routes(false)
                .layer(middleware::from_fn(move |req: Request, next: Next| {
                    tx.send(req.uri().clone()).unwrap();
                    next.run(req)
                }));
        let verify = async {
            let mut project = std::pin::pin!(gateway.project());
            let exercise = async {
                assert_eq!(polls.recv().await.unwrap().path(), "/peer/v1/topology");
                let first = polls.recv().await.unwrap();
                let Query(query) = Query::<Page>::try_from_uri(&first)?;
                assert_eq!((query.after_seq, query.wait_ms), (0, 20_000));
                // Advance only after the real HTTP request has reached the owner.
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(4)).await;
                tokio::time::resume();
                owner
                    .store
                    .append_event("timeline.append", None, json!({}))?;
                let second = polls.recv().await.unwrap();
                let Query(query) = Query::<Page>::try_from_uri(&second)?;
                assert_eq!(query.after_seq, 1);
                assert_eq!(gateway.store.projected_cursor("owner")?.unwrap().seq, 1);
                // A heartbeat may detect a reboot even while the cached
                // topology looks complete. Force a fresh view before resuming.
                gateway.wake_peer_feed("unrelated");
                assert!(
                    timeout(Duration::from_millis(25), polls.recv())
                        .await
                        .is_err()
                );
                gateway.wake_peer_feed("owner");
                let (refresh, resumed) = timeout(Duration::from_millis(500), async {
                    (polls.recv().await.unwrap(), polls.recv().await.unwrap())
                })
                .await?;
                assert_eq!(refresh.path(), "/peer/v1/topology");
                assert_eq!(resumed.path(), "/peer/v1/events");
                let Query(query) = Query::<Page>::try_from_uri(&resumed)?;
                assert_eq!((query.after_seq, query.wait_ms), (1, 20_000));
                Ok::<_, anyhow::Error>(())
            };
            tokio::select! {
                _ = &mut project => anyhow::bail!("projection stopped early"),
                result = timeout(Duration::from_secs(7), exercise) => result??,
            }
            gateway.topology_wake.notify_one();
            gateway.wake_peer_feed("owner");
            stop.send_replace(true);
            timeout(Duration::from_millis(500), project).await?;
            assert!(polls.is_empty());
            Ok(())
        };
        tokio::select! {
            _ = axum::serve(listener, routes) => anyhow::bail!("server stopped early"),
            result = verify => result,
        }
    }

    #[tokio::test]
    async fn cross_node_queued_dispatch_retires_on_both_target_and_sender_when_pane_exits()
    -> Result<()> {
        use crate::origins::Origin;
        use axon_dispatch::WorkspaceTreeService;
        use axon_proto::v2::{
            DispatchRequest, GateObservation, GateState, SHIM_PROTOCOL_VERSION, ShimExitRecord,
            ShimHandshake,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let (_owner_dir, owner, _stop_owner) = fixture()?;
        let sender_dir = tempfile::tempdir()?;
        let sender_cfg = NodeConfig {
            node_id: "gateway".into(),
            cluster_secret: "test-secret".into(),
            unix_socket: sender_dir.path().join("axon.sock").display().to_string(),
            ..Default::default()
        };
        let sender_store = Store::open(":memory:", "gateway")?;
        let sender_channels = ChannelService::new(sender_store.clone(), &[])?;
        let sender_mux = NativePtyBackend::new(
            "gateway",
            sender_dir.path().join("shims"),
            sender_dir.path().join("socket"),
            "unused",
        )?;
        let (_stop_sender, wait_sender) = watch::channel(false);
        let peer_entry = PeerEntry {
            id: "owner".into(),
            url: format!("http://{}", listener.local_addr()?),
            quic_addr: String::new(),
        };
        let (gateway, _) = Mesh::new(
            sender_cfg,
            [("owner".into(), peer_entry)].into(),
            sender_store,
            sender_channels,
            sender_mux,
            wait_sender,
            None,
        )?;

        // Create a live pane on owner and queue a cross-node dispatch from gateway.
        let tree = WorkspaceTreeService::new(owner.store.clone());
        tree.create_session("s1", "work")?;
        let pane = tree.create_window("s1", "w1", "win", "p1")?;
        let live = tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "boot-1".into(),
            pane_id: "p1".into(),
            instance_id: pane.instance_id.clone(),
            child_pid: 123,
            child_start_time: 456,
            control_gen: 1,
            output_offset: 0,
        })?;
        let gate = GateObservation {
            instance_id: live.instance_id.clone(),
            source: "hook".into(),
            state: GateState::Running,
            run_id: None,
            observed_at: Utc::now(),
        };
        let req: DispatchRequest = serde_json::from_value(json!({
            "dispatchId": "cross-q1",
            "target": "owner:p1",
            "channelId": "gateway/task",
            "headline": "check",
            "senderNodeId": "gateway",
            "senderPaneKey": "gateway:s1"
        }))?;
        let receipt = DispatchService::new(owner.store.clone()).submit(&req, Some(&gate))?;
        assert_eq!(receipt.status, DispatchStatus::Queued);
        gateway.origins().record(
            &req,
            &receipt,
            Some(Origin {
                is_proven: false,
                sender: Some("sender-inst".parse()?),
                boot_id: "boot-1".into(),
            }),
        )?;
        assert_eq!(
            DispatchService::new(gateway.store.clone())
                .receipt("cross-q1")?
                .status,
            DispatchStatus::Queued
        );

        // Target pane exits before delivery.
        tree.record_exit(&ShimExitRecord {
            pane_id: "p1".into(),
            instance_id: live.instance_id,
            exit_code: Some(0),
            exit_reason: "eof".into(),
            final_offset: 0,
            exited_at: Utc::now(),
        })?;
        let owner_dispatch = DispatchService::new(owner.store.clone());
        assert!(owner_dispatch.pending(&req.target)?.is_empty());
        assert_eq!(
            owner_dispatch.receipt("cross-q1")?.status,
            DispatchStatus::PaneNotFound
        );

        let verify = async {
            let before_hb = gateway.store.cursor()?.seq;
            let needs_recheck = gateway.heartbeat("owner").await?;
            let events = gateway.store.events_after(before_hb, 20)?.events;
            assert!(events.iter().any(|e| {
                e.event_type == "dispatch.status"
                    && e.payload["dispatchId"] == "cross-q1"
                    && e.payload["status"] == "pane_not_found"
            }));
            if needs_recheck {
                tokio::time::sleep(Duration::from_millis(1050)).await;
                assert!(!gateway.heartbeat("owner").await?);
            }
            assert!(matches!(
                DispatchService::new(gateway.store.clone()).receipt("cross-q1"),
                Err(axon_dispatch::Error::NotFound)
            ));
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _ = axum::serve(listener, owner.routes(false)) => anyhow::bail!("server stopped early"),
            result = verify => result,
        }
    }

    #[tokio::test]
    async fn heartbeat_preserves_dispatch_during_peer_restore_and_migrates_instance_for_receipts_and_push()
    -> Result<()> {
        use crate::origins::Origin;
        use axon_dispatch::{PersistService, PersistedAgentRow, WorkspaceTreeService};
        use axon_proto::v1::ProviderId;
        use axon_proto::v2::{
            DispatchRequest, DispatchStatus, GateObservation, GateState, SHIM_PROTOCOL_MAX_VERSION,
            SHIM_PROTOCOL_VERSION, ShimHandshake, WatchdogAlert, WatchdogAlertKind,
            WatchdogPushEvent,
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (_owner_dir, owner, _stop_o) = fixture()?;
        let (_gw_dir, gateway, _stop_g) = node("gateway", "owner", format!("http://{addr}"))?;

        // 1. Owner has a live persisted pane on boot-1 with a queued dispatch from gateway.
        let tree = WorkspaceTreeService::new(owner.store.clone());
        let old_pane =
            tree.create_initial_window("s-1", Some("work"), "w-1", "agent", "p-restore", (80, 24))?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
            boot_id: "boot-1".into(),
            pane_id: "p-restore".into(),
            instance_id: old_pane.instance_id.clone(),
            child_pid: 1001,
            child_start_time: 10,
            control_gen: 1,
            output_offset: 0,
        })?;
        let persist = PersistService::new(owner.store.clone());
        let old_persisted = PersistedAgentRow {
            pane_key: old_pane.pane_key.clone(),
            instance_id: old_pane.instance_id.as_str().into(),
            boot_id: "boot-1".into(),
            session_id: "s-1".into(),
            session_name: "work".into(),
            window_id: "w-1".into(),
            window_name: "agent".into(),
            window_index: 0,
            split_tree_json: r#"{"type":"leaf","paneId":"p-restore"}"#.into(),
            display_name: "agent".into(),
            pinned: false,
            provider: ProviderId::Claude,
            native_session_id: "sess-61".into(),
            cwd: "/tmp".into(),
            pending_restore: false,
            updated_at: 1,
            restored_at: 0,
            restore_failed: false,
            launch_env: std::collections::BTreeMap::new(),
            launch_args: Vec::new(),
            restore_error: String::new(),
        };
        persist.upsert(&old_persisted)?;

        let req: DispatchRequest = serde_json::from_value(json!({
            "dispatchId": "cross-restore-61",
            "target": old_pane.pane_key,
            "channelId": "gateway/ch-61",
            "headline": "task across restore",
            "deliveryMode": "queue",
            "senderNodeId": "gateway",
            "senderPaneKey": "gateway:s1"
        }))?;
        let old_gate = GateObservation {
            instance_id: old_pane.instance_id.clone(),
            run_id: Some("Claude-1001".into()),
            state: GateState::Running,
            source: "process".into(),
            observed_at: Utc::now(),
        };
        let receipt = DispatchService::new(owner.store.clone()).submit(&req, Some(&old_gate))?;
        assert_eq!(receipt.status, DispatchStatus::Queued);
        gateway.origins().record(
            &req,
            &receipt,
            Some(Origin {
                is_proven: false,
                sender: Some("sender-inst".parse()?),
                boot_id: "boot-1".into(),
            }),
        )?;

        // 2. Owner reboots: old instance exits and pending_restore=1 is set.
        tree.reconcile_startup_for_boot("boot-2", &[], &[])?;
        persist.reconcile_startup("boot-2", &[], &[], &[])?;

        let verify = async {
            // While owner has pendingRestorePaneKeys=[owner:p-restore], gateway heartbeat
            // MUST truly connect to owner, fetch pendingRestorePaneKeys, and keep dispatch Queued.
            gateway.heartbeat("owner").await?;
            assert!(
                gateway
                    .store
                    .peers()?
                    .iter()
                    .any(|p| p.id == "owner" && p.online),
                "owner must be online during phase 2 heartbeat"
            );
            assert!(
                gateway.views.lock().unwrap()["owner"].view["snapshot"]["pendingRestorePaneKeys"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|k| k == "owner:p-restore")),
                "gateway must have fetched owner pendingRestorePaneKeys"
            );
            assert_eq!(
                DispatchService::new(gateway.store.clone())
                    .receipt("cross-restore-61")?
                    .status,
                DispatchStatus::Queued
            );

            // 3. Owner finishes restore onto a new instance at the SAME pane_key and delivers.
            let new_pane = tree.create_window("s-1", "w-2", "agent", "p-restore")?;
            tree.mark_live(&ShimHandshake {
                min_protocol_version: SHIM_PROTOCOL_VERSION,
                max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
                boot_id: "boot-2".into(),
                pane_id: "p-restore".into(),
                instance_id: new_pane.instance_id.clone(),
                child_pid: 2002,
                child_start_time: 20,
                control_gen: 1,
                output_offset: 0,
            })?;
            let mut restored_row = old_persisted;
            restored_row.instance_id = new_pane.instance_id.as_str().into();
            restored_row.boot_id = "boot-2".into();
            restored_row.window_id = "w-2".into();
            restored_row.pending_restore = false;
            persist.complete_restore(&old_pane.pane_key, &restored_row)?;

            let new_idle = GateObservation {
                instance_id: new_pane.instance_id.clone(),
                run_id: Some("Claude-2002".into()),
                state: GateState::Idle,
                source: "process".into(),
                observed_at: Utc::now(),
            };
            let owner_svc = DispatchService::new(owner.store.clone());
            let claim = owner_svc.claim(&new_pane.pane_key, &new_idle)?.unwrap();
            owner_svc.finish(
                &claim,
                axon_dispatch::dispatch::WriteOutcome::Delivered,
                Utc::now().timestamp(),
            )?;

            // 4. Even BEFORE the next heartbeat, bus::push authenticates the restored
            //    instance against owner's live snapshot/receipt, migrates target_instance_id,
            //    and accepts the post-restore WatchdogPushEvent (while still rejecting spoofed IDs).
            let good_push = WatchdogPushEvent {
                alert: WatchdogAlert {
                    dispatch_id: "cross-restore-61".into(),
                    pane_key: new_pane.pane_key.clone(),
                    kind: WatchdogAlertKind::Stalled,
                    tail_lines: vec![],
                    timestamp: Utc::now(),
                },
                instance_id: new_pane.instance_id.clone(),
                round: None,
                seq: 1,
            };
            let mut bad_push = good_push.clone();
            bad_push.instance_id = "wrong".parse()?;
            assert!(
                crate::bus::push(
                    State(gateway.clone()),
                    axum::Extension(crate::auth::Sender("owner".into())),
                    Json(bad_push),
                )
                .await
                .is_err()
            );
            let _ = crate::bus::push(
                State(gateway.clone()),
                axum::Extension(crate::auth::Sender("owner".into())),
                Json(good_push),
            )
            .await
            .map_err(|e| e.0)?;

            // 5. Gateway heartbeat + refresh_receipts sees Delivered on the migrated instance.
            gateway.heartbeat("owner").await?;
            let gw_rec = DispatchService::new(gateway.store.clone()).receipt("cross-restore-61")?;
            assert_eq!(gw_rec.status, DispatchStatus::Delivered);
            assert_eq!(
                gw_rec.target_instance_id,
                Some(new_pane.instance_id.clone())
            );
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _ = axum::serve(listener, owner.routes(false)) => anyhow::bail!("server stopped early"),
            result = verify => result,
        }
    }
}
