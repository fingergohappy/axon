//! Each gateway tails only the owner logs of its configured peers. Slow
//! nodes have independent loops. No network request holds a DB transaction.
use crate::Mesh;
use anyhow::{Result, ensure};
use axon_proto::{
    address::PaneKey,
    topology::{HostStatusEvent, HostSummary, TopologyDeltaEvent, TopologyResponse},
    v1::{EventEnvelope, EventsResponse},
    v2::HostCursor,
};
use futures_util::future::join_all;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const POLL: Duration = Duration::from_millis(400);

fn complete(view: &TopologyResponse) -> bool {
    view.hosts
        .first()
        .is_some_and(|h| h.online && h.snapshot_complete)
}

// Keep the projection baseline independent of the REST cache. A concurrent
// /topology request may already have replaced that cache after a partition.
#[derive(Default)]
struct PeerFeed {
    last: Option<HostSummary>,
    baseline: Option<TopologyResponse>,
    retry: bool,
}

fn generation_changed(old: &TopologyResponse, new: &TopologyResponse) -> bool {
    let (a, b) = (&old.hosts[0], &new.hosts[0]);
    a.log_epoch != b.log_epoch || a.boot_id != b.boot_id
}

fn delta(previous: Option<&TopologyResponse>, view: &TopologyResponse) -> TopologyDeltaEvent {
    let old = previous.map_or(&[][..], |p| p.panes.as_slice());
    let reboot = previous.is_some_and(|prev| generation_changed(prev, view));
    let upserted_panes = view
        .panes
        .iter()
        .filter(|p| reboot || !old.contains(p))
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
        reason: if reboot {
            "host_rebooted"
        } else {
            "pane_closed"
        }
        .into(),
    }
}

fn from_owner(node: &str, e: &EventEnvelope) -> bool {
    let p = &e.payload;
    match e.event_type.as_str() {
        "pane.layout" => p["hostId"] == node,
        "pane.exited" | "pane.state" | "pane.meta" | "pane.read" => p["paneKey"]
            .as_str()
            .and_then(|s| s.parse::<PaneKey>().ok())
            .is_some_and(|k| k.node_id() == node),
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
        let mut live = self.store.subscribe();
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
                        ))
                    })
                    .await?;
                if last.as_ref() != Some(&state) {
                    let view = self.local_topology().await?;
                    if complete(&view) {
                        let event = delta(previous.as_ref(), &view);
                        let rev = state.0;
                        if self
                            .db(move |m| Ok(m.store.publish_topology(rev, event)?))
                            .await?
                        {
                            previous = Some(view);
                            last = Some(state);
                        }
                    }
                }
                Ok::<_, anyhow::Error>(())
            };
            if let Err(e) = step.await {
                tracing::warn!(%e,"local topology refresh failed");
            }
            tokio::select! {
                _=live.recv()=>{},
                _=sleep(POLL)=>{}
            }
        }
    }

    async fn peer_changes(&self, node: &str) {
        let mut feed = PeerFeed::default();
        loop {
            let step = self.pull(node, &mut feed).await;
            let was_retry = feed.retry;
            feed.retry = step.is_err();
            match step {
                Ok(true) => continue,
                Ok(false) => {}
                Err(err) => {
                    tracing::debug!(node,%err,"peer event feed unavailable");
                    // Probe reachability immediately after the first failure,
                    // but back off if the probe or subsequent page also fails.
                    if !was_retry {
                        continue;
                    }
                }
            }
            sleep(if feed.last.as_ref().is_some_and(|h| h.online) {
                POLL
            } else {
                Duration::from_secs(2)
            })
            .await;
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
        let view = self.fetch_topology(node).await?;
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
        if !complete(&view) {
            return Ok(false);
        }
        let next = view.cursors[node];
        let old = feed.baseline.as_ref();
        let replace = resync
            || expected.is_some_and(|c| c.log_epoch != next.log_epoch)
            || old.is_some_and(|prev| generation_changed(prev, &view));
        if replace {
            let change = delta(old, &view);
            let owner = node.to_owned();
            self.db(move |m| {
                Ok(m.store
                    .project_peer_snapshot(&owner, expected, next, change)?)
            })
            .await?;
        }
        feed.baseline = Some(view);
        Ok(!replace)
    }

    async fn pull(&self, node: &str, feed: &mut PeerFeed) -> Result<bool> {
        let owner = node.to_owned();
        let expected = self
            .db(move |m| Ok(m.store.projected_cursor(&owner)?))
            .await?;
        // Heartbeat and REST can independently invalidate or replace a view.
        // Recheck it even when the owner's event log has not advanced.
        let stale = self
            .topologies
            .lock()
            .unwrap()
            .get(node)
            .is_none_or(|cached| {
                !complete(cached)
                    || feed
                        .baseline
                        .as_ref()
                        .is_none_or(|old| generation_changed(old, cached))
            });
        if (feed.retry
            || stale
            || feed
                .last
                .as_ref()
                .is_none_or(|h| !h.online || !h.snapshot_complete))
            && !self.refresh(node, feed, expected, false).await?
        {
            return Ok(false);
        }
        let epoch = feed.last.as_ref().unwrap().log_epoch;
        let after = expected.map_or(0, |c| c.seq);
        let path = format!("/peer/v1/events?epoch={epoch}&after_seq={after}&limit=100");
        let mut page: EventsResponse =
            timeout(Duration::from_millis(850), self.get(node, &path)).await??;
        if page.resync_required {
            self.refresh(node, feed, expected, true).await?;
            return Ok(false);
        }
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
        page.events.retain(|e| from_owner(node, e));
        if page.events.iter().any(|e| e.event_type == "topology.delta")
            && !self.refresh(node, feed, expected, false).await?
        {
            return Ok(false);
        }
        if expected != Some(next) {
            let owner = node.to_owned();
            self.db(move |m| Ok(m.store.project_peer(&owner, expected, next, &page.events)?))
                .await?;
        }
        Ok(page.has_more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(!generation_changed(&old, &view));
        view.hosts[0].boot_id = "second".into();
        assert_eq!(delta(Some(&old), &view).reason, "host_rebooted");
        view.hosts[0].boot_id = "first".into();
        view.hosts[0].log_epoch = 2;
        assert_eq!(delta(Some(&old), &view).reason, "host_rebooted");
    }
}
