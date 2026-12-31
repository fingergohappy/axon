//! Each gateway tails only the owner logs of its configured peers. Slow
//! nodes have independent loops. No network request holds a DB transaction.
use crate::{Mesh, followed::changes_no_layout, peers::MAX_EVENTS_WAIT_MS};
use anyhow::{Result, ensure};
use axon_proto::{
    address::PaneKey,
    topology::{HostStatusEvent, HostSummary, TopologyDeltaEvent, TopologyResponse},
    v1::{EventEnvelope, EventsResponse},
    v2::HostCursor,
};
use futures_util::future::join_all;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const POLL: Duration = Duration::from_millis(400);

// Legacy peers ignore wait_ms. Allow for network latency when detecting
// a short empty response, even if imported events advanced latest_seq.
fn poll_delay(page: &EventsResponse, elapsed: Duration) -> Duration {
    if page.events.is_empty() && !page.has_more && elapsed < Duration::from_secs(1) {
        POLL
    } else {
        Duration::ZERO
    }
}

fn complete(view: &TopologyResponse) -> bool {
    view.hosts
        .first()
        .is_some_and(|h| h.online && h.snapshot_complete)
}

fn online(view: &TopologyResponse) -> bool {
    view.hosts
        .first()
        .is_some_and(|h| h.online && h.log_epoch != 0)
}

/// Keep previously known panes in the projection baseline while a snapshot is
/// incomplete so window/pane deletions are deferred until an authoritative
/// complete snapshot arrives, without blocking upserts or event pulling.
fn merge_baseline(
    previous: Option<TopologyResponse>,
    mut view: TopologyResponse,
) -> TopologyResponse {
    if !complete(&view)
        && let Some(old) = previous
        && !epoch_changed(&old, &view)
        && !boot_changed(&old, &view)
    {
        for pane in old.panes {
            if !view.panes.iter().any(|p| p.key == pane.key) {
                view.panes.push(pane);
            }
        }
    }
    view
}

// Keep the projection baseline independent of the REST cache. A concurrent
// /topology request may already have replaced that cache after a partition.
#[derive(Default)]
struct PeerFeed {
    last: Option<HostSummary>,
    /// Only to notice a restart or a new log.
    baseline: Option<TopologyResponse>,
    retry: bool,
}

impl PeerFeed {
    fn backoff(&self) -> Duration {
        if self.last.as_ref().is_some_and(|h| h.online) {
            POLL
        } else {
            Duration::from_secs(2)
        }
    }
}

fn epoch_changed(old: &TopologyResponse, new: &TopologyResponse) -> bool {
    old.hosts[0].log_epoch != new.hosts[0].log_epoch
}

fn boot_changed(old: &TopologyResponse, new: &TopologyResponse) -> bool {
    old.hosts[0].boot_id != new.hosts[0].boot_id
}

fn delta(previous: Option<&TopologyResponse>, view: &TopologyResponse) -> TopologyDeltaEvent {
    let old = previous.map_or(&[][..], |p| p.panes.as_slice());
    let upserted_panes = view
        .panes
        .iter()
        .filter(|p| !old.contains(p))
        .cloned()
        .collect();
    let removed_pane_keys = old
        .iter()
        .filter(|p| complete(view) && !view.panes.iter().any(|new| new.key == p.key))
        .map(|p| p.key.clone())
        .collect();
    TopologyDeltaEvent {
        upserted_panes,
        removed_pane_keys,
        reason: "pane_closed".into(),
    }
}

pub(crate) fn from_owner(node: &str, e: &EventEnvelope) -> bool {
    let p = &e.payload;
    match e.event_type.as_str() {
        "pane.layout" | "window.renamed" | "session.closed" => p["hostId"] == node,
        "pane.exited" | "pane.state" | "pane.meta" | "pane.read" => p["paneKey"]
            .as_str()
            .and_then(|s| s.parse::<PaneKey>().ok())
            .is_some_and(|k| k.node_id() == node),
        "dispatch.status" => {
            p["senderNodeId"] == node
                || p["targetPaneKey"]
                    .as_str()
                    .and_then(|s| s.parse::<PaneKey>().ok())
                    .is_some_and(|k| k.node_id() == node)
        }
        "topology.delta" => {
            serde_json::from_value::<TopologyDeltaEvent>(p.clone()).is_ok_and(|d| {
                d.upserted_panes
                    .iter()
                    .all(|pane| pane.key.node_id() == node)
                    && d.removed_pane_keys.iter().all(|k| k.node_id() == node)
            })
        }
        "session.upsert" | "session.remove" | "timeline.append" | "approval.requested"
        | "approval.applying" | "approval.resolved" | "question.requested"
        | "question.applying" | "question.resolved" => e
            .session_id
            .as_deref()
            .and_then(|s| s.split_once(':'))
            .is_some_and(|(owner, _)| owner == node),
        _ => false,
    }
}

impl Mesh {
    pub(super) async fn project(&self) {
        tokio::join!(
            self.local_changes(),
            join_all(self.peers.keys().map(|node| self.peer_changes(node)))
        );
    }

    async fn local_changes(&self) {
        let mut previous = None;
        let mut last = None;
        let mut live = self.store.subscribe_owner();
        let mut stop = self.stop.clone();
        loop {
            // A native pane may have been created via the CLI, or exited
            // spontaneously while another window was being edited.
            live = live.resubscribe();
            let step = async {
                let state = self
                    .db(|m| {
                        Ok((
                            m.store.topology_revision()?,
                            m.adapters.lock().unwrap().surfaces(),
                            m.attachments.lock().unwrap().clone(),
                            m.shown.lock().unwrap().revision,
                        ))
                    })
                    .await?;
                if last.as_ref() != Some(&state) {
                    let view = self.local_topology().await?;
                    let event = delta(previous.as_ref(), &view);
                    let (rev, seen) = (state.0, view.latest_seq);
                    if self
                        .db(move |m| Ok(m.store.publish_topology(rev, seen, event)?))
                        .await?
                    {
                        previous = Some(merge_baseline(previous.take(), view));
                        last = Some(state);
                    }
                }
                Ok::<_, anyhow::Error>(())
            };
            if let Err(e) = step.await {
                tracing::warn!(%e,"local topology refresh failed");
            }
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = live.recv() => {},
                _ = self.topology_wake.notified() => {},
                _ = sleep(Duration::from_secs(3)) => {}
            }
        }
    }

    async fn peer_changes(&self, node: &str) {
        let mut feed = PeerFeed::default();
        let mut stop = self.stop.clone();
        let peer_wake = &self.peer_wakes[node];
        loop {
            let step = async {
                let owner = node.to_owned();
                let expected = self
                    .db(move |m| Ok(m.store.projected_cursor(&owner)?))
                    .await?;
                if self.needs_refresh(node, &feed)
                    && !self.refresh(node, &mut feed, expected, false).await?
                {
                    return Ok(Some(feed.backoff()));
                }
                let epoch = feed.last.as_ref().unwrap().log_epoch;
                let after = expected.map_or(0, |c| c.seq);
                // Only interrupt the long request. A blocking DB write can
                // commit after cancellation, leaving the feed baseline stale.
                let started = Instant::now();
                let page = tokio::select! {
                    biased;
                    _ = peer_wake.notified() => return Ok(None),
                    result = self.pull(node, epoch, after) => result?,
                };
                let delay = poll_delay(&page, started.elapsed());
                self.apply_page(node, &mut feed, expected, page, delay)
                    .await
                    .map(Some)
            };
            let step = tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                result = step => result,
            };
            let was_retry = feed.retry;
            feed.retry = step.is_err();
            if !matches!(step, Ok(Some(_))) {
                self.unfollow(node);
            }
            let delay = match step {
                Ok(None) => {
                    // A reboot can be detected before the topology cache changes.
                    feed.retry = true;
                    continue;
                }
                Ok(Some(Duration::ZERO)) => continue,
                Ok(Some(delay)) => delay,
                Err(err) => {
                    tracing::debug!(node,%err,"peer event feed unavailable");
                    // Probe reachability immediately after the first failure,
                    // but back off if the probe or subsequent page also fails.
                    if !was_retry {
                        continue;
                    }
                    feed.backoff()
                }
            };
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = peer_wake.notified() => feed.retry = true,
                _ = sleep(delay) => {}
            }
        }
    }

    // Return true only if an incremental page still belongs to this view.
    async fn refresh(
        &self,
        node: &str,
        feed: &mut PeerFeed,
        expected: Option<HostCursor>,
        resync: bool,
    ) -> Result<bool> {
        if feed.baseline.is_none() {
            feed.baseline = self
                .topologies
                .lock()
                .unwrap()
                .get(node)
                .cloned()
                .filter(|v| v.hosts[0].log_epoch != 0);
        }
        if resync {
            self.unfollow(node);
            self.topologies.lock().unwrap().remove(node);
        }
        let view = self.fetch_topology(node, false).await?;
        let h = &view.hosts[0];
        if feed.last.as_ref().is_none_or(|old| {
            (old.online, old.snapshot_complete, &old.boot_id, &old.error)
                != (h.online, h.snapshot_complete, &h.boot_id, &h.error)
        }) {
            let host = serde_json::to_value(HostStatusEvent::from(h))?;
            self.db(move |m| Ok(m.store.append_event("host.status", None, host)?))
                .await?;
        }
        feed.last = Some(h.clone());
        if !online(&view) {
            return Ok(false);
        }
        let next = view.cursors[node];
        let old = feed.baseline.as_ref();
        // Only replace the projection cursor on log_epoch change, explicit resync,
        // or a post-power-loss seq regression on the same log_epoch; a normal
        // boot_id change with monotonic seq keeps pulling missed events while
        // evicting stale session/bootstrap caches.
        let seq_regressed =
            expected.is_some_and(|c| c.log_epoch == next.log_epoch && next.seq < c.seq);
        let replace = resync
            || seq_regressed
            || expected.is_some_and(|c| c.log_epoch != next.log_epoch)
            || old.is_some_and(|prev| epoch_changed(prev, &view));
        let rebooted = old.is_some_and(|prev| boot_changed(prev, &view));
        if replace {
            // Before the clients hear of it, and again for a request that was
            // already on its way.
            self.evict_bootstrap(node);
            let owner = node.to_owned();
            let asked = self.expect_events(node, next);
            self.db(move |m| Ok(m.store.project_peer_snapshot(&owner, expected, next)?))
                .await?;
            self.follow_events(node, Some(next), next, &[], asked);
            self.evict_bootstrap(node);
            // The events in between are not coming any more, and one of them
            // may have been about a dispatch.
            if let Err(error) = self.refresh_receipts(node).await {
                tracing::debug!(node, %error, "receipt refresh after resync failed");
            }
        } else if rebooted {
            self.evict_bootstrap(node);
            self.views.lock().unwrap().remove(node);
        }
        feed.baseline = Some(view);
        Ok(!replace)
    }

    fn needs_refresh(&self, node: &str, feed: &PeerFeed) -> bool {
        // Heartbeat and REST can independently invalidate or replace a view.
        // Recheck it even when the owner's event log has not advanced, but do
        // not stall event pulling solely because snapshot_complete is false.
        let stale =
            self.topologies
                .lock()
                .unwrap()
                .get(node)
                .is_none_or(|cached| {
                    !online(cached)
                        || feed.baseline.as_ref().is_none_or(|old| {
                            epoch_changed(old, cached) || boot_changed(old, cached)
                        })
                        || feed.last.as_ref().is_some_and(|last| {
                            last.snapshot_complete != cached.hosts[0].snapshot_complete
                        })
                });
        feed.retry
            || stale
            || feed
                .last
                .as_ref()
                .is_none_or(|h| !h.online || h.log_epoch == 0)
    }

    /// Whether the windows and panes of the peer have to be read again.
    fn changes_layout(&self, node: &str, e: &EventEnvelope) -> bool {
        e.event_type == "topology.delta"
            && serde_json::from_value(e.payload.clone()).is_ok_and(|delta| {
                let views = self.topologies.lock().unwrap();
                let view = views.get(node);
                !view.is_some_and(|view| changes_no_layout(view, &delta))
            })
    }

    async fn pull(&self, node: &str, epoch: u64, after: i64) -> Result<EventsResponse> {
        let path = format!(
            "/peer/v1/events?epoch={epoch}&after_seq={after}&limit=100&wait_ms={MAX_EVENTS_WAIT_MS}"
        );
        timeout(
            Duration::from_secs(25),
            self.get_with_timeout(node, &path, Duration::from_secs(24)),
        )
        .await?
    }

    async fn apply_page(
        &self,
        node: &str,
        feed: &mut PeerFeed,
        expected: Option<HostCursor>,
        mut page: EventsResponse,
        delay: Duration,
    ) -> Result<Duration> {
        if page.resync_required {
            self.refresh(node, feed, expected, true).await?;
            return Ok(feed.backoff());
        }
        let epoch = feed.last.as_ref().unwrap().log_epoch;
        let after = expected.map_or(0, |c| c.seq);
        ensure!(
            page.events.is_empty() || page.latest_seq > after,
            "non-advancing peer page"
        );
        let mut next = HostCursor {
            log_epoch: epoch,
            seq: page.latest_seq,
        };
        if page.has_more {
            next.seq = page
                .events
                .last()
                .ok_or_else(|| anyhow::anyhow!("empty continuation"))?
                .seq;
            ensure!(
                next.seq > after && next.seq <= page.latest_seq,
                "invalid peer page"
            );
        }
        let all = page.events.clone();
        page.events.retain(|e| from_owner(node, e));
        if page.events.iter().any(|e| self.changes_layout(node, e))
            && !self.refresh(node, feed, expected, false).await?
        {
            return Ok(feed.backoff());
        }
        let dispatch_or_exit = page
            .events
            .iter()
            .any(|e| matches!(e.event_type.as_str(), "dispatch.status" | "pane.exited"));
        if expected != Some(next) {
            let owner = node.to_owned();
            let events = page.events;
            let to_project = events.clone();
            let asked = self.expect_events(node, next);
            self.db(move |m| Ok(m.store.project_peer(&owner, expected, next, &to_project)?))
                .await?;
            self.follow_events(node, expected, next, &all, asked);
            self.apply_bootstrap_events(node, next, &events);
        }
        if dispatch_or_exit {
            let owner = node.to_owned();
            let has_queued = self
                .db(move |m| {
                    Ok(!axon_dispatch::DispatchService::new(m.store.clone())
                        .queued_remote_for_node(&owner)?
                        .is_empty())
                })
                .await?;
            if has_queued && let Err(error) = self.refresh_receipts(node).await {
                tracing::debug!(node, %error, "immediate receipt refresh failed");
            }
        }
        Ok(delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_rename_must_come_from_its_host() {
        let event = EventEnvelope {
            seq: 1,
            ts: chrono::Utc::now(),
            event_type: "window.renamed".into(),
            session_id: None,
            payload: serde_json::json!({"hostId":"a","windowId":"w","windowName":"Editor","revision":2}),
        };
        assert!(from_owner("a", &event));
        assert!(!from_owner("b", &event));
    }

    #[test]
    fn the_end_of_a_session_must_come_from_its_host() {
        let event = EventEnvelope {
            seq: 1,
            ts: chrono::Utc::now(),
            event_type: "session.closed".into(),
            session_id: None,
            payload: serde_json::json!({"hostId":"a","sessionId":"s","name":"work"}),
        };
        assert!(from_owner("a", &event));
        assert!(!from_owner("b", &event));
    }

    #[test]
    fn dispatch_status_projects_for_sender_or_target_node() {
        let event = EventEnvelope {
            seq: 2,
            ts: chrono::Utc::now(),
            event_type: "dispatch.status".into(),
            session_id: None,
            payload: serde_json::json!({
                "dispatchId": "d1",
                "status": "delivered",
                "senderNodeId": "ffl",
                "targetPaneKey": "mini:p1"
            }),
        };
        assert!(from_owner("ffl", &event));
        assert!(from_owner("mini", &event));
        assert!(!from_owner("mbp", &event));
    }

    #[test]
    fn only_short_empty_pages_need_legacy_poll_delay() {
        let mut page = EventsResponse {
            latest_seq: 7,
            ..Default::default()
        };
        let fast = Duration::from_millis(49);
        assert_eq!(poll_delay(&page, fast), Duration::from_millis(400));
        assert_eq!(poll_delay(&page, Duration::from_secs(1)), Duration::ZERO);
        assert_eq!(poll_delay(&page, Duration::from_secs(20)), Duration::ZERO);
        page.has_more = true;
        assert_eq!(poll_delay(&page, fast), Duration::ZERO);
        page.has_more = false;
        page.events.push(EventEnvelope {
            seq: 7,
            ts: chrono::Utc::now(),
            event_type: "pane.read".into(),
            session_id: None,
            payload: serde_json::json!({"paneKey":"owner:p"}),
        });
        assert_eq!(poll_delay(&page, fast), Duration::ZERO);
    }

    #[test]
    fn reboot_and_log_replacement_are_independent_generation_changes() {
        let mut view = TopologyResponse::default();
        view.hosts.push(HostSummary {
            id: "b".into(),
            label: "b".into(),
            os: String::new(),
            online: true,
            snapshot_complete: true,
            snapshot_rev: 4,
            log_epoch: 1,
            latest_seq: 4,
            rtt_ms: 0,
            error: String::new(),
            boot_id: "first".into(),
            updated_at: chrono::Utc::now(),
        });
        let mut old = view.clone();
        old.hosts[0].online = false;
        old.hosts[0].snapshot_complete = false;
        assert!(!epoch_changed(&old, &view));
        assert!(!boot_changed(&old, &view));
        view.hosts[0].boot_id = "second".into();
        assert!(!epoch_changed(&old, &view));
        assert!(boot_changed(&old, &view));
        view.hosts[0].boot_id = "first".into();
        view.hosts[0].log_epoch = 2;
        assert!(epoch_changed(&old, &view));
        assert!(!boot_changed(&old, &view));
    }

    #[tokio::test]
    async fn boot_id_change_with_same_epoch_pulls_intermediate_events_and_evicts_bootstrap()
    -> Result<()> {
        let dir = tempfile::tempdir()?;
        let owner_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let owner_addr = owner_listener.local_addr()?;

        let make_mesh = |id: &str, peers_toml: &str| -> Result<Mesh> {
            let sub = dir.path().join(id);
            std::fs::create_dir_all(&sub)?;
            let mut cfg: crate::NodeConfig = format!(
                "node_id = \"{id}\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
                sub.display(),
                sub.display(),
                sub.display()
            )
            .parse()?;
            cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
            cfg.db_path = crate::expand(&cfg.db_path)?;
            let peers: crate::PeersConfig = peers_toml.parse()?;
            let peer_map = peers.peers.into_iter().map(|p| (p.id.clone(), p)).collect();
            let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
            let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
            let mux = axon_mux::NativePtyBackend::new(
                &cfg.node_id,
                sub.join("shims"),
                &cfg.unix_socket,
                "/bin/true",
            )?;
            let (_tx, rx) = tokio::sync::watch::channel(false);
            Ok(Mesh::new(cfg, peer_map, store, channels, mux, rx, None)?.0)
        };

        let owner = make_mesh(
            "owner",
            "[[peers]]\nid = \"gw\"\nurl = \"http://127.0.0.1:1\"\n",
        )?;
        let gw = make_mesh(
            "gw",
            &format!("[[peers]]\nid = \"owner\"\nurl = \"http://{owner_addr}\"\n"),
        )?;

        let owner_router = owner.routes(false);
        let server = tokio::spawn(async move {
            let _ = axum::serve(owner_listener, owner_router).await;
        });

        let epoch = owner.store.cursor()?.log_epoch;
        let initial_seq = owner.store.cursor()?.seq;
        // Seed gw baseline with a PREVIOUS boot_id ("old-boot") and same log_epoch,
        // plus a cached bootstrap entry that must be evicted on boot_id change.
        let mut old_view = TopologyResponse::default();
        old_view.hosts.push(HostSummary {
            id: "owner".into(),
            label: "owner".into(),
            os: String::new(),
            online: true,
            snapshot_complete: true,
            snapshot_rev: initial_seq as u64,
            log_epoch: epoch,
            latest_seq: initial_seq,
            rtt_ms: 0,
            error: String::new(),
            boot_id: "old-boot".into(),
            updated_at: chrono::Utc::now(),
        });
        old_view.cursors.insert(
            "owner".into(),
            HostCursor {
                log_epoch: epoch,
                seq: initial_seq,
            },
        );
        gw.bootstraps.lock().unwrap().insert(
            "owner".into(),
            crate::rest::bootstrap::CachedBootstrap {
                response: axon_proto::v1::BootstrapResponse::default(),
                log_epoch: epoch,
                event_seq: initial_seq,
                topology_seq: initial_seq,
                answered: chrono::Utc::now(),
                boot_id: "old-boot".into(),
            },
        );
        let expected = HostCursor {
            log_epoch: epoch,
            seq: initial_seq,
        };
        gw.store.project_peer("owner", None, expected, &[])?;

        // Owner appends intermediate events while gw had old-boot (same log_epoch!).
        owner.store.append_event(
            "dispatch.status",
            None,
            serde_json::json!({
                "dispatchId": "d-reboot-1",
                "status": "delivered",
                "senderNodeId": "gw",
                "targetPaneKey": "owner:p1"
            }),
        )?;
        owner.store.append_event(
            "timeline.append",
            Some("owner:sess-1"),
            serde_json::json!({
                "sessionId": "owner:sess-1",
                "item": {"id": "it-1", "type": "assistant", "text": "survived reboot"}
            }),
        )?;

        let mut feed = PeerFeed {
            last: Some(old_view.hosts[0].clone()),
            baseline: Some(old_view),
            retry: true,
        };

        // Refresh sees new boot_id (owner's live boot_id != "old-boot") with SAME log_epoch:
        // must NOT replace/jump cursor (returns Ok(true)), and MUST evict stale bootstrap cache!
        let incremental_ok = gw
            .refresh("owner", &mut feed, Some(expected), false)
            .await?;
        assert!(
            incremental_ok,
            "boot_id change with same log_epoch must keep incremental pulling"
        );
        assert!(
            !gw.bootstraps.lock().unwrap().contains_key("owner"),
            "stale bootstrap cache must be evicted on boot_id change"
        );
        assert_eq!(
            gw.store.projected_cursor("owner")?,
            Some(expected),
            "cursor must NOT jump past intermediate events on boot_id change"
        );

        // Pulling from expected.seq now imports both intermediate events!
        let page = gw.pull("owner", epoch, expected.seq).await?;
        assert_eq!(page.events.len(), 2);
        gw.apply_page("owner", &mut feed, Some(expected), page, Duration::ZERO)
            .await?;
        let gw_events = gw.store.events_after(0, 100)?.events;
        assert!(
            gw_events
                .iter()
                .any(|e| e.event_type == "dispatch.status"
                    && e.payload["dispatchId"] == "d-reboot-1")
        );
        assert!(
            gw_events
                .iter()
                .any(|e| e.event_type == "timeline.append"
                    && e.payload["sessionId"] == "owner:sess-1")
        );

        // By contrast, a log_epoch change STILL performs full snapshot replacement (returns Ok(false)).
        let rebuilt = owner.store.rebuild_log()?;
        assert_ne!(rebuilt.log_epoch, epoch);
        let after_cursor = gw.store.projected_cursor("owner")?;
        let incremental_after_epoch = gw.refresh("owner", &mut feed, after_cursor, false).await?;
        assert!(
            !incremental_after_epoch,
            "log_epoch change must trigger snapshot replacement"
        );
        assert_eq!(gw.store.projected_cursor("owner")?, Some(rebuilt));

        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn post_power_loss_seq_regression_resets_cursor_and_misses_zero_new_events() -> Result<()>
    {
        use crate::{ChannelService, NativePtyBackend, NodeConfig, PeerEntry, Store};
        use std::future::IntoFuture as _;
        use tokio::net::TcpListener;

        let owner_dir = tempfile::tempdir()?;
        let owner_store = Store::open(":memory:", "owner")?;
        let (_owner_stop_tx, owner_stop_rx) = tokio::sync::watch::channel(false);
        let (owner, _) = Mesh::new(
            NodeConfig {
                node_id: "owner".into(),
                cluster_secret: "test-secret".into(),
                ..Default::default()
            },
            [(
                "gw".into(),
                PeerEntry {
                    id: "gw".into(),
                    url: "http://127.0.0.1:0".into(),
                    quic_addr: String::new(),
                },
            )]
            .into(),
            owner_store.clone(),
            ChannelService::new_unrestricted(owner_store.clone())?,
            NativePtyBackend::new(
                "owner",
                owner_dir.path().join("shims"),
                owner_dir.path().join("socket"),
                "unused",
            )?,
            owner_stop_rx,
            None,
        )?;
        // Simulate owner having lost tail commits after power loss: seq rolled back to 42 on same log_epoch.
        for i in 1..=42 {
            owner.store.append_event(
                "pane.read",
                None,
                serde_json::json!({"paneKey": "owner:p0", "readThrough": i}),
            )?;
        }
        let owner_cursor = owner.store.cursor()?;
        assert_eq!(owner_cursor.seq, 42);
        let epoch = owner_cursor.log_epoch;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(axum::serve(listener, owner.routes(false)).into_future());

        let gw_dir = tempfile::tempdir()?;
        let gw_store = Store::open(":memory:", "gw")?;
        let (_gw_stop_tx, gw_stop_rx) = tokio::sync::watch::channel(false);
        let (gw, _) = Mesh::new(
            NodeConfig {
                node_id: "gw".into(),
                cluster_secret: "test-secret".into(),
                ..Default::default()
            },
            [(
                "owner".into(),
                PeerEntry {
                    id: "owner".into(),
                    url: format!("http://{addr}"),
                    quic_addr: String::new(),
                },
            )]
            .into(),
            gw_store.clone(),
            ChannelService::new_unrestricted(gw_store.clone())?,
            NativePtyBackend::new(
                "gw",
                gw_dir.path().join("shims"),
                gw_dir.path().join("socket"),
                "unused",
            )?,
            gw_stop_rx,
            None,
        )?;

        // Gateway previously saw owner at boot-1 with seq=50 on the same log_epoch.
        let old_cursor = HostCursor {
            log_epoch: epoch,
            seq: 50,
        };
        gw.store.project_peer("owner", None, old_cursor, &[])?;
        let now = chrono::Utc::now();
        gw.store.cache_peer(
            &axon_proto::v2::PeerHealth {
                node_id: "owner".into(),
                online: true,
                rtt_ms: 1,
                boot_id: "boot-before-power-loss".into(),
                version: "0.1.0".into(),
                updated_at: now,
                error: String::new(),
            },
            Some((50, old_cursor)),
        )?;

        // cache_peer must accept the rebooted peer's regressed seq=42 on the same log_epoch.
        let rebooted = gw.store.cache_peer(
            &axon_proto::v2::PeerHealth {
                node_id: "owner".into(),
                online: true,
                rtt_ms: 1,
                boot_id: axon_mux::boot_id(),
                version: "0.1.0".into(),
                updated_at: now + chrono::Duration::seconds(1),
                error: String::new(),
            },
            Some((42, owner_cursor)),
        )?;
        assert!(
            rebooted,
            "cache_peer must accept boot_id change with regressed seq"
        );
        let cached = gw
            .store
            .peers()?
            .into_iter()
            .find(|p| p.id == "owner")
            .unwrap();
        assert_eq!(cached.latest_seq, 42);

        let mut old_view = owner.local_topology().await?;
        old_view.hosts[0].boot_id = "boot-before-power-loss".into();
        old_view.hosts[0].latest_seq = 50;
        old_view.latest_seq = 50;
        old_view.cursors.insert("owner".into(), old_cursor);
        let mut feed = PeerFeed {
            last: Some(old_view.hosts[0].clone()),
            baseline: Some(old_view),
            retry: true,
        };

        // Refresh detects seq regression (42 < 50) and resets projected cursor to 42 via snapshot.
        let incremental = gw
            .refresh("owner", &mut feed, Some(old_cursor), false)
            .await?;
        assert!(!incremental, "seq regression must trigger snapshot reset");
        assert_eq!(gw.store.projected_cursor("owner")?, Some(owner_cursor));

        // Now owner emits new events at reused seqs 43, 44, 45 — gateway must receive ALL of them.
        for seq_tag in ["evt-43", "evt-44", "evt-45"] {
            owner.store.append_event(
                "dispatch.status",
                None,
                serde_json::json!({
                    "dispatchId": seq_tag,
                    "status": "delivered",
                    "senderNodeId": "gw",
                    "targetPaneKey": "owner:p1"
                }),
            )?;
        }
        let client = gw.store.cursor()?.seq;
        let page = gw.pull("owner", epoch, 42).await?;
        assert!(!page.resync_required);
        assert_eq!(page.events.len(), 3);
        gw.apply_page("owner", &mut feed, Some(owner_cursor), page, Duration::ZERO)
            .await?;
        assert_eq!(
            gw.store.projected_cursor("owner")?,
            Some(HostCursor {
                log_epoch: epoch,
                seq: 45
            })
        );
        let imported = gw.store.events_after(client, 200)?.events;
        for seq_tag in ["evt-43", "evt-44", "evt-45"] {
            assert!(
                imported.iter().any(
                    |e| e.event_type == "dispatch.status" && e.payload["dispatchId"] == seq_tag
                ),
                "missing post-regression event {seq_tag}"
            );
        }

        server.abort();
        Ok(())
    }
}
