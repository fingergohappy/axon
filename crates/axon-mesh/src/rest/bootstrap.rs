use super::*;
use axon_proto::{
    address::{PaneBackend, PaneKey},
    topology::{AgentProvider, PaneSummary, TopologyDeltaEvent, TopologyResponse},
    v2::HostCursor,
};
use futures_util::future::join_all;
use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};

#[derive(Clone, Debug)]
pub(crate) struct CachedBootstrap {
    pub(crate) response: BootstrapResponse,
    pub(crate) log_epoch: u64,
    pub(crate) boot_id: String,
    pub(crate) event_seq: i64,
    pub(crate) topology_seq: i64,
}

fn pane_info(node: &str, p: &PaneSummary) -> PaneInfo {
    PaneInfo {
        can_launch: crate::compat::can_launch(p),
        id: p.key.to_string(),
        machine_id: node.into(),
        pane_id: p.pane_id.clone(),
        pane_coord: format!("{}.{}", p.window_id, p.pane_index),
        proc: p.fg_command.clone(),
        cwd: p.cwd.clone(),
    }
}

fn sync_session_count(b: &mut BootstrapResponse) {
    if let Some(host) = b.machines.first_mut() {
        host.session_count = b.sessions.len() as i64;
    }
}

fn remove_pane(b: &mut BootstrapResponse, key: &PaneKey) {
    let key_str = key.to_string();
    let pane_id = key.pane_id();
    b.bare_panes
        .retain(|p| p.id != key_str && p.pane_id != pane_id);
    let mut removed_sids = HashSet::new();
    b.sessions.retain(|s| {
        if s.pane_id == pane_id {
            removed_sids.insert(s.id.clone());
            false
        } else {
            true
        }
    });
    if !removed_sids.is_empty() {
        b.pending_approvals
            .retain(|a| !removed_sids.contains(&a.session_id));
        b.pending_questions
            .retain(|q| !removed_sids.contains(&q.session_id));
    }
}

fn upsert_bare_pane(b: &mut BootstrapResponse, node: &str, p: &PaneSummary) {
    let key_str = p.key.to_string();
    if p.backend != PaneBackend::Native || b.sessions.iter().any(|s| s.pane_id == p.pane_id) {
        b.bare_panes
            .retain(|pane| pane.id != key_str && pane.pane_id != p.pane_id);
        return;
    }
    let info = pane_info(node, p);
    if let Some(existing) = b
        .bare_panes
        .iter_mut()
        .find(|pane| pane.id == info.id || pane.pane_id == info.pane_id)
    {
        *existing = info;
    } else {
        b.bare_panes.push(info);
    }
}

fn merge_remote_response(
    cache: &mut HashMap<String, CachedBootstrap>,
    node: &str,
    mut b: BootstrapResponse,
    known_epoch: u64,
    known_boot_id: String,
    rtt_ms: i64,
) -> BootstrapResponse {
    {
        let host = &mut b.machines[0];
        host.is_hub = false;
        host.role = "node".into();
        host.rtt_ms = rtt_ms;
    }
    sync_session_count(&mut b);
    if let Some(existing) = cache.get_mut(node)
        && existing.log_epoch != 0
        && existing.log_epoch == known_epoch
        && (existing.boot_id.is_empty()
            || known_boot_id.is_empty()
            || existing.boot_id == known_boot_id)
        && b.latest_seq < existing.event_seq
    {
        if existing.boot_id.is_empty() && !known_boot_id.is_empty() {
            existing.boot_id = known_boot_id;
        }
        if let Some(host) = existing.response.machines.first_mut() {
            host.online = true;
            host.rtt_ms = rtt_ms;
        }
        return existing.response.clone();
    }
    let seq = b.latest_seq;
    cache.insert(
        node.into(),
        CachedBootstrap {
            response: b.clone(),
            log_epoch: known_epoch,
            boot_id: known_boot_id,
            event_seq: seq,
            topology_seq: seq,
        },
    );
    b
}

fn apply_events_to_cache(
    cache: &mut HashMap<String, CachedBootstrap>,
    node: &str,
    next: HostCursor,
    events: &[EventEnvelope],
) {
    let Some(entry) = cache.get_mut(node) else {
        return;
    };
    if entry.log_epoch != 0 && next.log_epoch < entry.log_epoch {
        return;
    }
    if entry.log_epoch != 0 && next.log_epoch > entry.log_epoch {
        cache.remove(node);
        return;
    }
    if entry.log_epoch == 0 {
        entry.log_epoch = next.log_epoch;
    }
    let b = &mut entry.response;
    for e in events {
        if e.seq <= entry.event_seq {
            continue;
        }
        match e.event_type.as_str() {
            "session.upsert" => {
                if let Ok(session) =
                    serde_json::from_value::<AgentSession>(e.payload["session"].clone())
                    && session.machine_id == node
                    && owner(&session.id).ok() == Some(node)
                {
                    b.bare_panes.retain(|p| p.pane_id != session.pane_id);
                    if let Some(existing) = b.sessions.iter_mut().find(|s| s.id == session.id) {
                        *existing = session;
                    } else {
                        b.sessions.push(session);
                    }
                }
            }
            "session.remove" => {
                if let Some(id) = e.payload["sessionId"].as_str().or(e.session_id.as_deref()) {
                    b.sessions.retain(|s| s.id != id);
                    b.pending_approvals.retain(|a| a.session_id != id);
                    b.pending_questions.retain(|q| q.session_id != id);
                }
            }
            "pane.exited" => {
                if let Some(key) = e.payload["paneKey"]
                    .as_str()
                    .and_then(|s| s.parse::<PaneKey>().ok())
                    && key.node_id() == node
                {
                    remove_pane(b, &key);
                }
            }
            "window.closed" => {
                if let Some(window_id) = e.payload["windowId"].as_str() {
                    let prefix = format!("{window_id}.");
                    b.bare_panes.retain(|p| !p.pane_coord.starts_with(&prefix));
                }
            }
            "topology.delta" => {
                if let Ok(delta) = serde_json::from_value::<TopologyDeltaEvent>(e.payload.clone()) {
                    for key in &delta.removed_pane_keys {
                        if key.node_id() == node {
                            remove_pane(b, key);
                        }
                    }
                    for pane in &delta.upserted_panes {
                        if pane.key.node_id() == node {
                            upsert_bare_pane(b, node, pane);
                        }
                    }
                }
            }
            "approval.requested" | "approval.applying" => {
                if let Ok(approval) =
                    serde_json::from_value::<PendingApproval>(e.payload["approval"].clone())
                    && owner(&approval.session_id).ok() == Some(node)
                    && b.sessions.iter().any(|s| s.id == approval.session_id)
                {
                    if let Some(existing) = b.pending_approvals.iter_mut().find(|a| {
                        a.session_id == approval.session_id && a.perm_id == approval.perm_id
                    }) {
                        *existing = approval;
                    } else {
                        b.pending_approvals.push(approval);
                    }
                }
            }
            "approval.resolved" => {
                if let Some(perm_id) = e.payload["approval"]["permId"].as_str() {
                    let sid = e.payload["approval"]["sessionId"]
                        .as_str()
                        .or(e.session_id.as_deref());
                    b.pending_approvals.retain(|a| {
                        !(a.perm_id == perm_id && sid.is_none_or(|id| a.session_id == id))
                    });
                }
            }
            "question.requested" | "question.applying" => {
                if let Ok(question) =
                    serde_json::from_value::<PendingQuestion>(e.payload["question"].clone())
                    && owner(&question.session_id).ok() == Some(node)
                    && b.sessions.iter().any(|s| s.id == question.session_id)
                {
                    if let Some(existing) = b.pending_questions.iter_mut().find(|q| {
                        q.session_id == question.session_id && q.ask_id == question.ask_id
                    }) {
                        *existing = question;
                    } else {
                        b.pending_questions.push(question);
                    }
                }
            }
            "question.resolved" => {
                if let Some(ask_id) = e.payload["question"]["askId"].as_str() {
                    let sid = e.payload["question"]["sessionId"]
                        .as_str()
                        .or(e.session_id.as_deref());
                    b.pending_questions.retain(|q| {
                        !(q.ask_id == ask_id && sid.is_none_or(|id| q.session_id == id))
                    });
                }
            }
            _ => {}
        }
        entry.event_seq = entry.event_seq.max(e.seq);
    }
    entry.event_seq = entry.event_seq.max(next.seq);
    b.latest_seq = b.latest_seq.max(entry.event_seq).max(entry.topology_seq);
    sync_session_count(b);
}

fn reconcile_topology_in_cache(
    cache: &mut HashMap<String, CachedBootstrap>,
    node: &str,
    view: &TopologyResponse,
) {
    let Some(host) = view.hosts.first() else {
        return;
    };
    if !host.online || !host.snapshot_complete {
        return;
    }
    let Some(entry) = cache.get_mut(node) else {
        return;
    };
    if (entry.log_epoch != 0 && host.log_epoch != 0 && entry.log_epoch != host.log_epoch)
        || (!entry.boot_id.is_empty() && !host.boot_id.is_empty() && entry.boot_id != host.boot_id)
    {
        cache.remove(node);
        return;
    }
    if entry.log_epoch == 0 && host.log_epoch != 0 {
        entry.log_epoch = host.log_epoch;
    }
    if entry.boot_id.is_empty() && !host.boot_id.is_empty() {
        entry.boot_id = host.boot_id.clone();
    }
    if host.latest_seq < entry.topology_seq {
        return;
    }
    let live_native: HashMap<&str, &PaneSummary> = view
        .panes
        .iter()
        .filter(|p| p.key.node_id() == node && p.backend == PaneBackend::Native)
        .map(|p| (p.pane_id.as_str(), p))
        .collect();
    let b = &mut entry.response;
    b.sessions.retain(|s| {
        live_native
            .get(s.pane_id.as_str())
            .is_some_and(|p| p.provider != AgentProvider::Shell)
    });
    let live_sids: HashSet<&str> = b.sessions.iter().map(|s| s.id.as_str()).collect();
    b.pending_approvals
        .retain(|a| live_sids.contains(a.session_id.as_str()));
    b.pending_questions
        .retain(|q| live_sids.contains(q.session_id.as_str()));
    let live_session_panes: HashSet<&str> = b.sessions.iter().map(|s| s.pane_id.as_str()).collect();
    b.bare_panes = view
        .panes
        .iter()
        .filter(|p| {
            p.key.node_id() == node
                && p.backend == PaneBackend::Native
                && !live_session_panes.contains(p.pane_id.as_str())
        })
        .map(|p| pane_info(node, p))
        .collect();
    entry.topology_seq = entry.topology_seq.max(host.latest_seq);
    b.latest_seq = b.latest_seq.max(entry.event_seq).max(entry.topology_seq);
    sync_session_count(b);
}

impl Mesh {
    pub(crate) fn apply_bootstrap_events(
        &self,
        node: &str,
        next: HostCursor,
        events: &[EventEnvelope],
    ) {
        let mut cache = self.bootstraps.lock().unwrap();
        apply_events_to_cache(&mut cache, node, next, events);
    }

    pub(crate) fn reconcile_bootstrap_topology(&self, node: &str, view: &TopologyResponse) {
        let mut cache = self.bootstraps.lock().unwrap();
        reconcile_topology_in_cache(&mut cache, node, view);
    }

    pub(crate) fn evict_bootstrap(&self, node: &str) {
        self.bootstraps.lock().unwrap().remove(node);
    }

    pub(crate) fn invalidate_bootstrap_on_reboot(&self, node: &str, boot_id: &str) {
        let mut cache = self.bootstraps.lock().unwrap();
        if cache.get(node).is_some_and(|e| e.boot_id != boot_id) {
            cache.remove(node);
        }
    }
}

/// The current state of one session, on this host or another.
pub(crate) async fn session(m: &Mesh, id: &str) -> Result<Option<AgentSession>> {
    let Ok(node) = owner(id) else {
        return Ok(None);
    };
    if node != m.store.owner() {
        let cache = m.bootstraps.lock().unwrap();
        let sessions = cache.get(node).map(|b| &b.response.sessions);
        return Ok(sessions.and_then(|s| s.iter().find(|s| s.id == id).cloned()));
    }
    let id = id.to_owned();
    m.db(move |m| {
        let record = SessionService::new(m.store.clone()).get(&id)?;
        Ok(record.filter(|r| r.active).map(|r| r.session))
    })
    .await
}

async fn local(m: &Mesh) -> Result<BootstrapResponse> {
    // Cut replay before the process snapshot. Concurrent changes may replay
    // twice as upserts, but a slow process sample cannot skip an event.
    let mut result = m
        .db(|m| {
            let page = m.store.events_after(0, 1)?;
            let svc = SessionService::new(m.store.clone());
            let sessions: Vec<_> = svc.list()?.into_iter().map(|r| r.session).collect();
            let node = m.store.owner().to_owned();
            Ok(BootstrapResponse {
                protocol_version: 1,
                latest_seq: page.latest_seq,
                min_retained_seq: page.min_retained_seq,
                machines: vec![MachineInfo {
                    id: node.clone(),
                    name: node,
                    role: "hub".into(),
                    is_hub: true,
                    online: true,
                    os: std::env::consts::OS.into(),
                    session_count: sessions.len() as i64,
                    ..Default::default()
                }],
                sessions,
                pending_approvals: svc.pending_approvals()?,
                pending_questions: svc.pending_questions()?,
                ..Default::default()
            })
        })
        .await?;
    let owner = m.store.owner();
    for p in m.local_topology().await?.panes {
        if p.backend != PaneBackend::Native
            || result.sessions.iter().any(|s| s.pane_id == p.pane_id)
        {
            continue;
        }
        result.bare_panes.push(pane_info(owner, &p));
    }
    Ok(result)
}

async fn remote(m: &Mesh, node: &str) -> BootstrapResponse {
    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        m.get::<BootstrapResponse>(node, "/peer/v1/bootstrap"),
    )
    .await;
    // Copy topology metadata and release `topologies` before locking `bootstraps`.
    let (known_epoch, known_boot_id) = m
        .topologies
        .lock()
        .unwrap()
        .get(node)
        .and_then(|view| view.hosts.first())
        .map(|h| (h.log_epoch, h.boot_id.clone()))
        .unwrap_or_default();
    let mut cache = m.bootstraps.lock().unwrap();
    if let Ok(Ok(b)) = response
        && b.machines.len() == 1
        && b.machines[0].id == node
        && b.sessions
            .iter()
            .all(|s| s.machine_id == node && owner(&s.id).ok() == Some(node))
        && b.bare_panes.iter().all(|p| p.machine_id == node)
        && b.pending_approvals
            .iter()
            .all(|p| owner(&p.session_id).ok() == Some(node))
        && b.pending_questions
            .iter()
            .all(|p| owner(&p.session_id).ok() == Some(node))
    {
        return merge_remote_response(
            &mut cache,
            node,
            b,
            known_epoch,
            known_boot_id,
            started.elapsed().as_millis() as i64,
        );
    }
    let mut b = cache
        .get(node)
        .map(|c| c.response.clone())
        .unwrap_or_else(|| BootstrapResponse {
            machines: vec![MachineInfo {
                id: node.into(),
                name: node.into(),
                role: "node".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
    b.machines[0].online = false;
    sync_session_count(&mut b);
    for p in &mut b.bare_panes {
        p.can_launch = false;
    }
    b
}

pub(super) async fn get(m: &Mesh, peer: bool) -> Result<Response> {
    let mut result = local(m).await?;
    if !peer {
        let mut peers: Vec<_> = m.peers.keys().collect();
        peers.sort_unstable();
        for b in join_all(peers.into_iter().map(|node| remote(m, node))).await {
            result.machines.extend(b.machines);
            result.sessions.extend(b.sessions);
            result.bare_panes.extend(b.bare_panes);
            result.pending_approvals.extend(b.pending_approvals);
            result.pending_questions.extend(b.pending_questions);
        }
    }
    Ok(Json(result).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::topology::{AgentState, HostSummary};
    use chrono::Utc;
    use serde_json::json;

    fn sample_session(node: &str, id: &str, pane_id: &str) -> AgentSession {
        AgentSession {
            id: format!("{node}:{id}"),
            title: id.into(),
            short_title: id.into(),
            task_title: String::new(),
            provider: ProviderId::Claude,
            machine_id: node.into(),
            branch: String::new(),
            pane_id: pane_id.into(),
            pane_coord: format!("w1.{pane_id}"),
            cwd: "/tmp".into(),
            model_id: String::new(),
            model_label: String::new(),
            model_short: String::new(),
            effort: String::new(),
            ctx_pct: 0,
            quota_text: String::new(),
            quota_pct: 0,
            quotas: vec![],
            status: SessionStatus::Idle,
            attached: false,
            pinned: false,
            muted: false,
            preview: String::new(),
            unread_count: 0,
            updated_at: Utc::now(),
            queue_paused: false,
            queue: vec![],
            supports_send_now: false,
            background_tasks: vec![],
        }
    }

    fn sample_pane(node: &str, pane_id: &str, provider: AgentProvider, fg: &str) -> PaneSummary {
        PaneSummary {
            key: PaneKey::new(node, PaneBackend::Native, pane_id).unwrap(),
            pane_id: pane_id.into(),
            backend: PaneBackend::Native,
            instance_id: None,
            session: "main".into(),
            window_id: "w1".into(),
            window_index: 0,
            window_name: "w1".into(),
            pane_index: 0,
            window_pane_count: 1,
            pane_pid: 1,
            pane_tty: String::new(),
            fg_command: fg.into(),
            launch_command: String::new(),
            cwd: "/tmp".into(),
            title: String::new(),
            provider,
            state: AgentState::Idle,
            unread_done: false,
            done_rev: 0,
            read_through: 0,
            hook_msg: String::new(),
            display_name: String::new(),
            dir_name: "tmp".into(),
            summary: String::new(),
            ctx_pct: 0,
            model_id: String::new(),
            model_label: String::new(),
            quota_text: String::new(),
            quota_pct: 0,
            pinned: false,
            persisted: false,
            parent_pane_key: None,
            attached: false,
        }
    }

    fn seed_bootstrap(
        node: &str,
        seq: i64,
        sessions: Vec<AgentSession>,
        bare_panes: Vec<PaneInfo>,
    ) -> BootstrapResponse {
        BootstrapResponse {
            protocol_version: 1,
            latest_seq: seq,
            min_retained_seq: 1,
            machines: vec![MachineInfo {
                id: node.into(),
                name: node.into(),
                role: "node".into(),
                online: true,
                session_count: sessions.len() as i64,
                ..Default::default()
            }],
            sessions,
            bare_panes,
            pending_approvals: vec![],
            pending_questions: vec![],
            ..Default::default()
        }
    }

    fn envelope(seq: i64, kind: &str, session_id: Option<&str>, payload: Value) -> EventEnvelope {
        EventEnvelope {
            seq,
            ts: Utc::now(),
            event_type: kind.into(),
            session_id: session_id.map(Into::into),
            payload,
        }
    }

    #[test]
    fn peer_events_update_and_prune_cached_bootstrap() {
        let mut cache = HashMap::new();
        let s1 = sample_session("peer", "s1", "p1");
        let p2 = pane_info(
            "peer",
            &sample_pane("peer", "p2", AgentProvider::Shell, "zsh"),
        );
        let mut boot = seed_bootstrap("peer", 5, vec![s1.clone()], vec![p2]);
        boot.pending_approvals.push(PendingApproval {
            perm_id: "perm-1".into(),
            session_id: "peer:s1".into(),
            ..Default::default()
        });
        boot.pending_questions.push(PendingQuestion {
            ask_id: "ask-1".into(),
            session_id: "peer:s1".into(),
            ..Default::default()
        });
        merge_remote_response(&mut cache, "peer", boot, 1, "boot-a".into(), 5);

        let s2 = sample_session("peer", "s2", "p2");
        let p3 = sample_pane("peer", "p3", AgentProvider::Shell, "bash");
        let events = vec![
            envelope(6, "session.upsert", Some("peer:s2"), json!({"session": s2})),
            envelope(
                7,
                "approval.resolved",
                Some("peer:s1"),
                json!({"approval": {"permId": "perm-1", "sessionId": "peer:s1"}}),
            ),
            envelope(
                8,
                "question.resolved",
                Some("peer:s1"),
                json!({"question": {"askId": "ask-1", "sessionId": "peer:s1"}}),
            ),
            envelope(
                9,
                "session.remove",
                Some("peer:s1"),
                json!({"sessionId": "peer:s1"}),
            ),
            envelope(10, "pane.exited", None, json!({"paneKey": "peer:p2"})),
            envelope(
                11,
                "topology.delta",
                None,
                serde_json::to_value(TopologyDeltaEvent {
                    upserted_panes: vec![p3],
                    removed_pane_keys: vec![],
                    reason: "pane_opened".into(),
                })
                .unwrap(),
            ),
        ];
        apply_events_to_cache(
            &mut cache,
            "peer",
            HostCursor {
                log_epoch: 1,
                seq: 11,
            },
            &events,
        );
        let after = &cache["peer"].response;
        assert!(after.sessions.is_empty());
        assert!(after.pending_approvals.is_empty());
        assert!(after.pending_questions.is_empty());
        assert_eq!(after.machines[0].session_count, 0);
        assert_eq!(after.bare_panes.len(), 1);
        assert_eq!(after.bare_panes[0].pane_id, "p3");

        // Removing p3 via topology.delta clears bare_panes.
        apply_events_to_cache(
            &mut cache,
            "peer",
            HostCursor {
                log_epoch: 1,
                seq: 12,
            },
            &[envelope(
                12,
                "topology.delta",
                None,
                serde_json::to_value(TopologyDeltaEvent {
                    upserted_panes: vec![],
                    removed_pane_keys: vec![
                        PaneKey::new("peer", PaneBackend::Native, "p3").unwrap(),
                    ],
                    reason: "pane_closed".into(),
                })
                .unwrap(),
            )],
        );
        assert!(cache["peer"].response.bare_panes.is_empty());
    }

    #[test]
    fn topology_reconcile_prunes_exited_panes_and_reboot_evicts_cache() {
        let mut cache = HashMap::new();
        let s1 = sample_session("peer", "s1", "p1");
        let p2 = pane_info(
            "peer",
            &sample_pane("peer", "p2", AgentProvider::Shell, "zsh"),
        );
        merge_remote_response(
            &mut cache,
            "peer",
            seed_bootstrap("peer", 5, vec![s1], vec![p2]),
            1,
            "boot-a".into(),
            5,
        );

        let view = TopologyResponse {
            latest_seq: 10,
            cursors: [(
                "peer".into(),
                HostCursor {
                    log_epoch: 1,
                    seq: 10,
                },
            )]
            .into(),
            hosts: vec![HostSummary {
                id: "peer".into(),
                label: "peer".into(),
                os: "linux".into(),
                online: true,
                snapshot_complete: true,
                snapshot_rev: 10,
                log_epoch: 1,
                latest_seq: 10,
                rtt_ms: 2,
                error: String::new(),
                boot_id: "boot-a".into(),
                updated_at: Utc::now(),
            }],
            sessions: vec![],
            windows: vec![],
            // p2 is gone; p1 reverted from Claude back to Shell.
            panes: vec![sample_pane("peer", "p1", AgentProvider::Shell, "zsh")],
        };
        reconcile_topology_in_cache(&mut cache, "peer", &view);
        let after = &cache["peer"].response;
        assert!(after.sessions.is_empty());
        assert_eq!(after.machines[0].session_count, 0);
        assert_eq!(after.bare_panes.len(), 1);
        assert_eq!(after.bare_panes[0].pane_id, "p1");

        // Reboot (new boot_id) evicts the cached snapshot completely.
        let mut rebooted = view.clone();
        rebooted.hosts[0].boot_id = "boot-b".into();
        reconcile_topology_in_cache(&mut cache, "peer", &rebooted);
        assert!(!cache.contains_key("peer"));
    }

    #[test]
    fn older_bootstrap_response_does_not_regress_newer_projected_events() {
        let mut cache = HashMap::new();
        let s1 = sample_session("peer", "s1", "p1");
        merge_remote_response(
            &mut cache,
            "peer",
            seed_bootstrap("peer", 5, vec![s1.clone()], vec![]),
            1,
            "boot-a".into(),
            5,
        );
        apply_events_to_cache(
            &mut cache,
            "peer",
            HostCursor {
                log_epoch: 1,
                seq: 10,
            },
            &[envelope(
                10,
                "session.remove",
                Some("peer:s1"),
                json!({"sessionId": "peer:s1"}),
            )],
        );
        assert!(cache["peer"].response.sessions.is_empty());

        // Slow in-flight /peer/v1/bootstrap captured at seq 6 still contains s1.
        let merged = merge_remote_response(
            &mut cache,
            "peer",
            seed_bootstrap("peer", 6, vec![s1], vec![]),
            1,
            "boot-a".into(),
            3,
        );
        assert!(merged.sessions.is_empty());
        assert!(cache["peer"].response.sessions.is_empty());
    }

    #[test]
    fn topology_reconcile_watermark_does_not_skip_subsequent_approval_resolved_event() {
        let mut cache = HashMap::new();
        let s1 = sample_session("peer", "s1", "p1");
        let mut boot = seed_bootstrap("peer", 5, vec![s1], vec![]);
        boot.pending_approvals.push(PendingApproval {
            perm_id: "perm-1".into(),
            session_id: "peer:s1".into(),
            command: "cargo test".into(),
            ..Default::default()
        });
        merge_remote_response(&mut cache, "peer", boot, 1, "boot-a".into(), 5);

        // Topology refresh advances topology_seq to 10 (ahead of event_seq=5).
        let view = TopologyResponse {
            latest_seq: 10,
            hosts: vec![axon_proto::topology::HostSummary {
                id: "peer".into(),
                label: "peer".into(),
                os: "linux".into(),
                online: true,
                snapshot_complete: true,
                rtt_ms: 5,
                boot_id: "boot-a".into(),
                log_epoch: 1,
                latest_seq: 10,
                snapshot_rev: 0,
                updated_at: Utc::now(),
                error: String::new(),
            }],
            panes: vec![sample_pane("peer", "p1", AgentProvider::Claude, "claude")],
            ..Default::default()
        };
        reconcile_topology_in_cache(&mut cache, "peer", &view);
        assert_eq!(cache["peer"].response.pending_approvals.len(), 1);
        assert_eq!(cache["peer"].event_seq, 5);
        assert_eq!(cache["peer"].topology_seq, 10);

        // Subsequent event page delivers approval.resolved at seq 8 -> must NOT be skipped!
        apply_events_to_cache(
            &mut cache,
            "peer",
            HostCursor {
                log_epoch: 1,
                seq: 10,
            },
            &[envelope(
                8,
                "approval.resolved",
                Some("peer:s1"),
                json!({"approval": {"permId": "perm-1", "sessionId": "peer:s1"}}),
            )],
        );
        assert!(cache["peer"].response.pending_approvals.is_empty());
        assert_eq!(cache["peer"].event_seq, 10);
    }
}
