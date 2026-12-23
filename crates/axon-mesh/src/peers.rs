use crate::{Api, Mesh, panes::meta};
use anyhow::{Result, ensure};
use axon_dispatch::{WatchdogService, watchdog::PeerReconciliation as Reconciliation};
use axon_proto::{
    v1::EventsResponse,
    v2::{HostCursor, PeerHealth},
};
use axum::{
    Json,
    extract::{Query, State},
};
use chrono::Utc;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::time::timeout;

#[derive(Deserialize)]
pub(super) struct Page {
    epoch: u64,
    after_seq: i64,
    #[serde(default)]
    limit: usize,
}
pub(super) async fn events(State(m): State<Mesh>, Query(p): Query<Page>) -> Api<EventsResponse> {
    Ok(Json(
        m.db(move |m| {
            Ok(m.store
                .events_since(m.store.owner(), p.epoch, p.after_seq, p.limit)?)
        })
        .await?,
    ))
}
pub(super) async fn health(State(m): State<Mesh>) -> Json<PeerHealth> {
    Json(PeerHealth {
        node_id: m.config.node_id.clone(),
        online: true,
        rtt_ms: 0,
        boot_id: axon_mux::boot_id(),
        version: env!("CARGO_PKG_VERSION").into(),
        updated_at: Utc::now(),
        error: String::new(),
    })
}
pub(super) async fn list(State(m): State<Mesh>) -> Api<Value> {
    let mut peers = m.db(|m| Ok(m.store.peers()?)).await?;
    peers.retain(|p| m.peers.contains_key(&p.id));
    Ok(Json(json!(peers)))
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
            .cloned()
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
impl Mesh {
    fn snapshot(&self) -> Result<Value> {
        let s = self.store.snapshot()?;
        let surfaces = self.adapters.lock().unwrap().surfaces();
        Ok(json!({
            "nodeId": self.config.node_id, "online": true,
            "snapshotComplete": true, "surfaces": surfaces,
            "snapshot": {
                "cursor": s.cursor, "workspace": s.workspace,
                "paneMeta": s.pane_meta.iter().map(meta).collect::<Vec<_>>()
            }
        }))
    }
    async fn fetch_view(&self, node: &str) -> Result<Value> {
        let view: Value = timeout(
            Duration::from_millis(650),
            self.get(node, "/peer/v1/snapshot"),
        )
        .await??;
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
                serde_json::from_value::<HostCursor>(old["snapshot"]["cursor"].clone())
            && (last.log_epoch, last.seq) > (cursor.log_epoch, cursor.seq)
        {
            return Ok(old.clone());
        }
        views.insert(node.into(), view.clone());
        Ok(view)
    }
    async fn heartbeat(&self, node: &str) -> Result<()> {
        let start = Instant::now();
        let mut h = match timeout(
            Duration::from_secs(2),
            self.get::<PeerHealth>(node, "/peer/v1/health"),
        )
        .await
        {
            Ok(Ok(h)) if h.node_id == node && h.online => h,
            _ => PeerHealth {
                node_id: node.into(),
                online: false,
                rtt_ms: 0,
                boot_id: String::new(),
                version: String::new(),
                updated_at: Utc::now(),
                error: "peer unavailable".into(),
            },
        };
        h.rtt_ms = start.elapsed().as_millis() as u64;
        h.updated_at = Utc::now();
        let mut view = None;
        if h.online {
            view = self.fetch_view(node).await.ok();
            crate::rest::devices::repair(self, node).await?;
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
            if (!h.online || cursor.is_none())
                && let Some(view) = m.topologies.lock().unwrap().get_mut(node)
            {
                let host = &mut view.hosts[0];
                host.online = h.online;
                host.snapshot_complete = false;
                host.error.clone_from(&h.error);
            }
            if m.store.cache_peer(&h, cursor.map(|c| (c.seq as u64, c)))? {
                m.presence.peer_rebooted(node, &h.boot_id);
            }
            let watchdog = WatchdogService::new(m.store.clone());
            let now = Utc::now().timestamp();
            for (task, id) in watchdog.active_dispatches()? {
                if task.target.node_id() != node || task.sender_node_id != m.store.owner() {
                    continue;
                }
                let evidence = match view
                    .as_ref()
                    .and_then(|v| v["snapshot"]["workspace"]["paneInstances"].as_array())
                {
                    None => Reconciliation::Pending,
                    Some(panes) if panes.iter().any(|p| p["instanceId"] == id.as_str()) => {
                        Reconciliation::InstanceLive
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
            Ok(())
        })
        .await
    }
    pub(super) async fn heartbeats(&self) {
        let mut ticks = tokio::time::interval(Duration::from_secs(15));
        loop {
            ticks.tick().await;
            self.nonces
                .lock()
                .unwrap()
                .retain(|_, expiry| *expiry >= Utc::now().timestamp());
            join_all(self.peers.keys().map(|node| async move {
                if let Err(e) = self.heartbeat(node).await {
                    tracing::warn!(node, "heartbeat: {e}");
                }
            }))
            .await;
        }
    }
}
