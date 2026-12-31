use super::*;
use axon_proto::{
    address::{PaneBackend, PaneKey},
    topology::{
        AgentProvider, HostStatusEvent, HostSummary, PaneSummary, TopologyDeltaEvent,
        TopologyResponse,
    },
    v2::HostCursor,
};
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use serde_json::json;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Instant,
};
use tokio::task::JoinHandle;

#[derive(Clone, Debug)]
pub(crate) struct CachedBootstrap {
    pub(crate) response: BootstrapResponse,
    pub(crate) log_epoch: u64,
    pub(crate) boot_id: String,
    pub(crate) event_seq: i64,
    pub(crate) topology_seq: i64,
    /// When the peer itself last answered. Events keep the rest up to date.
    /// By the clock: an `Instant` stands still while this host sleeps.
    pub(crate) answered: DateTime<Utc>,
}

#[derive(Default)]
pub(crate) struct Bootstraps {
    pub(crate) kept: HashMap<String, CachedBootstrap>,
    asked: HashMap<String, Asked>,
    /// Peers whose clients were given something incomplete. They are told once
    /// there is more.
    owed: HashSet<String>,
}

/// While a peer is asked, its events come in on another way. The answer can be
/// older than some of them.
#[derive(Default)]
struct Asked {
    /// What was asked for before the log of the peer began anew is not kept.
    round: u64,
    events: VecDeque<(HostCursor, Vec<EventEnvelope>)>,
    /// How many were dropped before the first of these.
    dropped: usize,
    /// Which is the first one that each request needs.
    needed: Vec<usize>,
}

impl Asked {
    fn end(&self) -> usize {
        self.dropped + self.events.len()
    }

    fn drop_until(&mut self, first: usize) {
        while self.dropped < first && self.events.pop_front().is_some() {
            self.dropped += 1;
        }
    }
}

impl Bootstraps {
    fn forget(&mut self, node: &str) {
        self.kept.remove(node);
        if let Some(asked) = self.asked.get_mut(node) {
            asked.round += 1;
            asked.drop_until(asked.end());
        }
    }
}

/// A request to a peer that is under way.
struct Asking<'a> {
    mesh: &'a Mesh,
    node: &'a str,
    /// The log and the start of the peer, as far as they were known.
    known: (u64, String),
    round: u64,
    first: usize,
}

impl<'a> Asking<'a> {
    fn new(mesh: &'a Mesh, node: &'a str) -> Self {
        let known = known(mesh, node);
        let mut all = mesh.bootstraps.lock().unwrap();
        let asked = all.asked.entry(node.into()).or_default();
        let (round, first) = (asked.round, asked.end());
        asked.needed.push(first);
        Self {
            mesh,
            node,
            known,
            round,
            first,
        }
    }

    /// Keeps the answer, with all that the peer has told since.
    fn keep(&self, b: BootstrapResponse, rtt_ms: i64) -> BootstrapResponse {
        let node = self.node;
        let known = known(self.mesh, node);
        let all = &mut *self.mesh.bootstraps.lock().unwrap();
        let asked = &all.asked[node];
        let is_same = asked.round == self.round && known == self.known;
        let (epoch, boot_id) = known;
        if !is_same {
            // It may be from before a restart of the peer.
            let mut once = HashMap::new();
            return merge_remote_response(&mut once, node, b, epoch, boot_id, rtt_ms);
        }
        let b = merge_remote_response(&mut all.kept, node, b, epoch, boot_id, rtt_ms);
        for (next, events) in asked.events.iter().skip(self.first - asked.dropped) {
            apply_events_to_cache(&mut all.kept, node, *next, events);
        }
        all.kept.get(node).map_or(b, |kept| kept.response.clone())
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        let mut all = self.mesh.bootstraps.lock().unwrap();
        let Some(asked) = all.asked.get_mut(self.node) else {
            return;
        };
        if let Some(at) = asked.needed.iter().position(|first| *first == self.first) {
            asked.needed.swap_remove(at);
        }
        if let Some(first) = asked.needed.iter().min().copied() {
            asked.drop_until(first);
        } else {
            all.asked.remove(self.node);
        }
    }
}

fn known(m: &Mesh, node: &str) -> (u64, String) {
    let views = m.topologies.lock().unwrap();
    let host = views.get(node).and_then(|view| view.hosts.first());
    host.map(|h| (h.log_epoch, h.boot_id.clone()))
        .unwrap_or_default()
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
        existing.answered = Utc::now();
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
            answered: Utc::now(),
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
            // The card of a request that is still open can be replaced.
            "timeline.append" => {
                let item = &e.payload["item"];
                if let Ok(new) = serde_json::from_value::<PendingApproval>(item["approval"].clone())
                {
                    let mut open = b.pending_approvals.iter_mut();
                    let same = |a: &&mut PendingApproval| {
                        a.session_id == new.session_id && a.perm_id == new.perm_id
                    };
                    if let Some(old) = open.find(same) {
                        *old = new;
                    }
                }
                if let Ok(new) = serde_json::from_value::<PendingQuestion>(item["question"].clone())
                {
                    let mut open = b.pending_questions.iter_mut();
                    let same = |q: &&mut PendingQuestion| {
                        q.session_id == new.session_id && q.ask_id == new.ask_id
                    };
                    if let Some(old) = open.find(same) {
                        *old = new;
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
    // A session of a later event may not have been there yet.
    if host.latest_seq < entry.topology_seq.max(entry.event_seq) {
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
    /// To be called before clients can know these events.
    pub(crate) fn apply_bootstrap_events(
        &self,
        node: &str,
        next: HostCursor,
        events: &[EventEnvelope],
    ) {
        let mut all = self.bootstraps.lock().unwrap();
        apply_events_to_cache(&mut all.kept, node, next, events);
        if let Some(asked) = all.asked.get_mut(node) {
            asked.events.push_back((next, events.to_vec()));
        }
    }

    pub(crate) fn reconcile_bootstrap_topology(&self, node: &str, view: &TopologyResponse) {
        let mut all = self.bootstraps.lock().unwrap();
        let was_kept = all.kept.contains_key(node);
        reconcile_topology_in_cache(&mut all.kept, node, view);
        if was_kept && !all.kept.contains_key(node) {
            all.forget(node);
        }
    }

    pub(crate) fn evict_bootstrap(&self, node: &str) {
        self.bootstraps.lock().unwrap().forget(node);
    }

    pub(crate) fn invalidate_bootstrap_on_reboot(&self, node: &str, boot_id: &str) {
        let mut all = self.bootstraps.lock().unwrap();
        if all.kept.get(node).is_none_or(|e| e.boot_id != boot_id) {
            all.forget(node);
        }
    }
}

async fn local(m: &Mesh) -> Result<BootstrapResponse> {
    // Cut replay before the process snapshot. Concurrent changes may replay
    // twice as upserts, but a slow process sample cannot skip an event.
    let mut result = m
        .db(|m| {
            let page = m.store.events_after(0, 1)?;
            let svc = SessionService::new(m.store.clone());
            let sessions: Vec<_> = svc.list_as_told()?.into_iter().map(|r| r.session).collect();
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

/// Heartbeats come every 15 seconds and give up after 5. What an older one said
/// is no longer known, as after a restart or when this host has slept.
const HEARD: i64 = 45;
/// How long a peer may work on its answer.
const ANSWER: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Offline,
    Unsure,
    Online,
}

fn reach(heard: Option<&HostSummary>, view: Option<&HostSummary>, now: i64) -> Reach {
    match heard {
        Some(h) if now - h.updated_at.timestamp() > HEARD => Reach::Unsure,
        Some(h) if !h.online => Reach::Offline,
        // A request has failed since the last heartbeat.
        Some(_) if view.is_some_and(|v| !v.online) => Reach::Unsure,
        Some(_) => Reach::Online,
        None => Reach::Unsure,
    }
}

/// Whether a peer has answered lately, and after it seemed to be lost. That is
/// only known by the second.
fn has_spoken(
    last: Option<DateTime<Utc>>,
    lost: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    last.is_some_and(|last| {
        (0..HEARD).contains(&(now - last).num_seconds())
            && lost.is_none_or(|lost| last >= lost + chrono::TimeDelta::seconds(1))
    })
}

/// How long a client waits for a peer.
fn patience(reach: Reach, cached: bool) -> Duration {
    match (reach, cached) {
        (Reach::Offline, _) => Duration::ZERO,
        (Reach::Unsure, _) => Duration::from_secs(1),
        (Reach::Online, true) => Duration::from_secs(2),
        (Reach::Online, false) => ANSWER,
    }
}

async fn remote(m: &Mesh, node: &str, heard: Option<&HostSummary>) -> BootstrapResponse {
    let (mut reach, lost) = {
        let views = m.topologies.lock().unwrap();
        let view = views.get(node).and_then(|view| view.hosts.first());
        let lost = [heard, view].into_iter().flatten().filter(|h| !h.online);
        let lost = lost.map(|h| h.updated_at).max();
        (reach(heard, view, Utc::now().timestamp()), lost)
    };
    let answered = {
        let all = m.bootstraps.lock().unwrap();
        all.kept.get(node).map(|kept| kept.answered)
    };
    let last = m.heard.lock().unwrap().get(node).map(|last| last.time);
    let has_spoken = has_spoken(last, lost, Utc::now());
    if reach == Reach::Unsure
        && answered.is_some_and(|at| (0..HEARD).contains(&(Utc::now() - at).num_seconds()))
    {
        // A slow peer would be announced again and again.
        reach = Reach::Online;
    }
    if reach == Reach::Offline && !has_spoken {
        // It may have come back a moment ago.
        m.heartbeat_wake.notify_one();
        return last_known(m, node);
    }
    let mut request = tokio::spawn(fetch(m.clone(), node.to_owned()));
    let wait = match has_spoken {
        true => patience(Reach::Online, answered.is_some()),
        false => patience(reach, answered.is_some()),
    };
    match tokio::time::timeout(wait, &mut request).await {
        Ok(Ok(Some(b))) => return b,
        Ok(_) => {
            // The next heartbeat tells the clients if it is gone.
            m.heartbeat_wake.notify_one();
            tell_later(m, node, None);
            return last_known(m, node);
        }
        Err(_) => {}
    }
    m.heartbeat_wake.notify_one();
    if reach == Reach::Online
        && let Some(b) = kept(m, node)
    {
        return b;
    }
    tell_later(m, node, Some(request));
    last_known(m, node)
}

/// The client of now was not given all of this peer. Asks on until it has
/// answered, and then tells the clients to ask again.
fn tell_later(m: &Mesh, node: &str, request: Option<JoinHandle<Option<BootstrapResponse>>>) {
    if !m.bootstraps.lock().unwrap().owed.insert(node.into()) {
        return;
    }
    let (m, node) = (m.clone(), node.to_owned());
    tokio::spawn(async move {
        let mut stop = m.stop.clone();
        let done = tokio::select! {
            _ = stop.wait_for(|v| *v) => return,
            done = answer_or_loss(&m, &node, request) => done,
        };
        if let Err(error) = match done {
            Ok(false) => Ok(()),
            done => {
                // Who comes from now on is not told by this.
                m.bootstraps.lock().unwrap().owed.remove(&node);
                match done {
                    Ok(_) => announce(&m, node).await,
                    Err(error) => Err(error),
                }
            }
        } {
            tracing::warn!(%error, "cannot announce a slow peer");
        }
    });
}

/// Whether there is an answer now. If not, nothing is owed any more: the clients
/// hear of the peer when it is back.
async fn answer_or_loss(
    m: &Mesh,
    node: &str,
    request: Option<JoinHandle<Option<BootstrapResponse>>>,
) -> Result<bool> {
    if let Some(request) = request
        && let Ok(Some(_)) = request.await
    {
        return Ok(true);
    }
    let mut pause = Duration::from_secs(1);
    loop {
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(15));
        let owner = node.to_owned();
        let is_lost = m.db(move |m| {
            let peers = m.store.peers()?;
            let is_lost = !peers.iter().any(|p| p.id == owner && p.online);
            if is_lost {
                // Before it can be written that it is back.
                m.bootstraps.lock().unwrap().owed.remove(&owner);
            }
            Ok(is_lost)
        });
        if is_lost.await? {
            return Ok(false);
        }
        if fetch(m.clone(), node.to_owned()).await.is_some() {
            return Ok(true);
        }
    }
}

/// Tells the clients that were given an old state to ask again.
async fn announce(m: &Mesh, node: String) -> Result<()> {
    m.db(move |m| {
        let peers = m.store.peers()?;
        // Otherwise the next heartbeat tells them.
        if let Some(host) = peers.iter().find(|p| p.id == node && p.online) {
            let status = json!(HostStatusEvent::from(host));
            m.store.append_event("host.status", None, status)?;
        }
        Ok(())
    })
    .await
}

async fn fetch(m: Mesh, node: String) -> Option<BootstrapResponse> {
    let node = node.as_str();
    let started = Instant::now();
    let asking = Asking::new(&m, node);
    let request = m.get::<BootstrapResponse>(node, "/peer/v1/bootstrap");
    let b = tokio::time::timeout(ANSWER, request).await.ok()?.ok()?;
    let valid = b.machines.len() == 1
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
            .all(|p| owner(&p.session_id).ok() == Some(node));
    if !valid {
        return None;
    }
    let rtt_ms = started.elapsed().as_millis() as i64;
    Some(asking.keep(b, rtt_ms))
}

fn kept(m: &Mesh, node: &str) -> Option<BootstrapResponse> {
    let all = m.bootstraps.lock().unwrap();
    let mut b = all.kept.get(node)?.response.clone();
    sync_session_count(&mut b);
    Some(b)
}

/// What the peer said last. That it is old is marked by a peer that is not online.
fn last_known(m: &Mesh, node: &str) -> BootstrapResponse {
    let mut b = kept(m, node).unwrap_or_else(|| BootstrapResponse {
        machines: vec![MachineInfo {
            id: node.into(),
            name: node.into(),
            role: "node".into(),
            ..Default::default()
        }],
        ..Default::default()
    });
    b.machines[0].online = false;
    for p in &mut b.bare_panes {
        p.can_launch = false;
    }
    b
}

pub(super) async fn get(m: &Mesh, peer: bool) -> Result<Response> {
    let mut result = local(m).await?;
    if !peer {
        let heard = m.db(|m| Ok(m.store.peers()?)).await?;
        let mut peers: Vec<_> = m.peers.keys().collect();
        peers.sort_unstable();
        let answers = peers
            .into_iter()
            .map(|node| remote(m, node, heard.iter().find(|p| p.id == *node)));
        for b in join_all(answers).await {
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
    use crate::peers::tests::node;
    use axon_proto::{topology::AgentState, v2::PeerHealth};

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
            started_at: None,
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
            sleep: None,
            unsent: None,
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
    fn a_new_card_replaces_only_one_that_is_still_open() {
        let approval = |id: &str, summary: &str| PendingApproval {
            perm_id: id.into(),
            session_id: "peer:s1".into(),
            summary: summary.into(),
            ..Default::default()
        };
        let question = |title: &str| PendingQuestion {
            ask_id: "ask-1".into(),
            session_id: "peer:s1".into(),
            title: title.into(),
            ..Default::default()
        };
        let mut cache = HashMap::new();
        let mut boot = seed_bootstrap("peer", 5, vec![sample_session("peer", "s1", "p1")], vec![]);
        boot.pending_approvals = vec![approval("perm-1", "Bash")];
        boot.pending_questions = vec![question("Which?")];
        merge_remote_response(&mut cache, "peer", boot, 1, "boot-a".into(), 5);
        let cards = [
            json!({"approval": approval("perm-1", "Bash, noted")}),
            json!({"question": question("Which? Noted")}),
            json!({"approval": approval("perm-0", "over")}),
        ];
        let event = |(seq, item)| {
            let payload = json!({"item": item});
            envelope(seq, "timeline.append", Some("peer:s1"), payload)
        };
        let events: Vec<_> = (6..).zip(cards).map(event).collect();
        let next = HostCursor {
            log_epoch: 1,
            seq: 8,
        };
        apply_events_to_cache(&mut cache, "peer", next, &events);
        let open = &cache["peer"].response;
        assert_eq!(open.pending_approvals, [approval("perm-1", "Bash, noted")]);
        assert_eq!(open.pending_questions, [question("Which? Noted")]);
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

    fn host(online: bool, age: i64) -> HostSummary {
        HostSummary {
            id: "owner".into(),
            label: "owner".into(),
            os: String::new(),
            online,
            snapshot_complete: online,
            snapshot_rev: 0,
            log_epoch: 1,
            latest_seq: 0,
            rtt_ms: 0,
            error: String::new(),
            boot_id: String::new(),
            updated_at: chrono::DateTime::from_timestamp(1000 - age, 0).unwrap(),
        }
    }

    #[test]
    fn only_a_recent_heartbeat_tells_that_a_peer_is_offline() {
        fn reach(heard: Option<&HostSummary>, view: Option<&HostSummary>) -> Reach {
            super::reach(heard, view, 1000)
        }
        let (up, down) = (host(true, 10), host(false, 10));
        assert_eq!(reach(Some(&down), None), Reach::Offline);
        assert_eq!(reach(Some(&down), Some(&up)), Reach::Offline);
        assert_eq!(reach(Some(&host(false, 60)), None), Reach::Unsure);
        assert_eq!(reach(Some(&host(true, 60)), Some(&up)), Reach::Unsure);
        assert_eq!(reach(Some(&up), Some(&down)), Reach::Unsure);
        assert_eq!(reach(None, None), Reach::Unsure);
        assert_eq!(reach(Some(&up), None), Reach::Online);
        assert_eq!(reach(Some(&up), Some(&up)), Reach::Online);
    }

    fn hear(m: &Mesh, online: bool, age: i64) -> Result<()> {
        let health = PeerHealth {
            node_id: "owner".into(),
            online,
            rtt_ms: 1,
            boot_id: "boot-a".into(),
            version: String::new(),
            updated_at: Utc::now() - chrono::Duration::seconds(age),
            error: String::new(),
        };
        m.store.cache_peer(&health, None)?;
        Ok(())
    }

    fn know(m: &Mesh, age: u64) {
        let sessions = vec![sample_session("owner", "s1", "p1")];
        let b = seed_bootstrap("owner", 5, sessions, vec![]);
        let cache = &mut m.bootstraps.lock().unwrap().kept;
        merge_remote_response(cache, "owner", b, 1, "boot-a".into(), 5);
        cache.get_mut("owner").unwrap().answered =
            Utc::now() - chrono::TimeDelta::seconds(age as i64);
    }

    async fn ask(m: &Mesh) -> Result<(BootstrapResponse, Duration)> {
        let started = Instant::now();
        let response = get(m, false).await?;
        let took = started.elapsed();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok((serde_json::from_slice(&body)?, took))
    }

    #[tokio::test]
    async fn a_silent_peer_costs_only_as_long_as_its_state_is_unknown() -> Result<()> {
        // It takes connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        for (online, age, least, most, shown) in [
            (true, 60, 1000, 1900, false),
            (true, 0, 2000, 2900, true),
            (false, 0, 0, 500, false),
        ] {
            let (_dir, m, _stop) = node("gateway", "owner", url.clone())?;
            hear(&m, online, age)?;
            know(&m, 60);
            let (b, took) = ask(&m).await?;
            let took = took.as_millis();
            println!("online={online} age={age}: {took} ms");
            assert!((least..most).contains(&took), "{online} {age}: {took} ms");
            assert_eq!(b.sessions.len(), 1);
            assert_eq!(b.sessions[0].id, "owner:s1");
            let owner = b.machines.iter().find(|h| h.id == "owner").unwrap();
            assert_eq!(owner.online, shown);
            assert_eq!(owner.session_count, 1);
        }
        Ok(())
    }

    /// `delay` says how long the owner takes for this request for its sessions.
    /// It fails without one.
    async fn with_owner(
        delay: impl Fn(usize) -> Option<Duration> + Clone + Send + Sync + 'static,
        test: impl AsyncFnOnce(&Mesh) -> Result<()>,
    ) -> Result<()> {
        use axum::{extract::Request, middleware::Next};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let (_owner_dir, owner, _stop_owner) =
            node("owner", "gateway", "http://127.0.0.1:0".into())?;
        let (_dir, gateway, _stop) = node("gateway", "owner", url)?;
        let asked = std::sync::Arc::new(AtomicUsize::new(0));
        let watch = move |r: Request, next: Next| {
            let delay = match r.uri().path() {
                "/peer/v1/bootstrap" => delay(asked.fetch_add(1, SeqCst)),
                _ => Some(Duration::ZERO),
            };
            async move {
                let Some(delay) = delay else {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                };
                tokio::time::sleep(delay).await;
                next.run(r).await
            }
        };
        let routes = owner.routes(false).layer(axum::middleware::from_fn(watch));
        tokio::select! {
            _ = axum::serve(listener, routes) => anyhow::bail!("server stopped early"),
            result = test(&gateway) => result,
        }
    }

    fn is_online(b: &BootstrapResponse) -> bool {
        b.machines.iter().any(|h| h.id == "owner" && h.online)
    }

    #[tokio::test]
    async fn clients_that_miss_a_peer_are_told_when_it_has_answered() -> Result<()> {
        with_owner(
            |n| (n >= 2).then_some(Duration::ZERO),
            async |gateway| {
                gateway.heartbeat("owner").await?;
                let (first, _) = ask(gateway).await?;
                assert!(!is_online(&first), "it must not look complete");
                let (second, _) = ask(gateway).await?;
                assert!(!is_online(&second));
                // To the heartbeats, nothing has changed.
                gateway.heartbeat("owner").await?;
                let told = async {
                    loop {
                        let page = gateway.store.events_after(second.latest_seq, 10)?;
                        if let Some(event) = page.events.last() {
                            return Ok::<_, anyhow::Error>(event.clone());
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                };
                let event = tokio::time::timeout(Duration::from_secs(8), told).await??;
                assert_eq!(event.event_type, "host.status");
                assert_eq!(event.payload["online"], true);
                assert_eq!(event.payload["hostId"], "owner");
                assert!(is_online(&ask(gateway).await?.0));
                assert!(gateway.bootstraps.lock().unwrap().owed.is_empty());
                // Once is enough for both of them.
                tokio::time::sleep(Duration::from_millis(1500)).await;
                let page = gateway.store.events_after(second.latest_seq, 10)?;
                assert_eq!(page.events.len(), 1);
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    async fn a_peer_that_has_just_answered_is_waited_for() -> Result<()> {
        // A heartbeat has failed, or another request.
        for by_heartbeat in [true, false] {
            with_owner(
                |_| Some(Duration::from_millis(1300)),
                async |gateway| {
                    hear(gateway, !by_heartbeat, 5)?;
                    let mut down = host(by_heartbeat, 0);
                    down.updated_at = Utc::now() - chrono::TimeDelta::seconds(5);
                    down.boot_id = "boot-b".into();
                    let view = TopologyResponse {
                        hosts: vec![down],
                        ..Default::default()
                    };
                    {
                        let mut views = gateway.topologies.lock().unwrap();
                        views.insert("owner".into(), view);
                    }
                    assert!(!is_online(&ask(gateway).await?.0));
                    let _: Value = gateway.get("owner", "/peer/v1/snapshot").await?;
                    gateway.evict_bootstrap("owner");
                    assert!(is_online(&ask(gateway).await?.0), "{by_heartbeat}");
                    Ok(())
                },
            )
            .await?;
        }
        Ok(())
    }

    #[test]
    fn only_a_late_sign_of_life_makes_up_for_a_loss() {
        let now = Utc::now();
        let ago = |ms| Some(now - chrono::TimeDelta::milliseconds(ms));
        for (last, lost, expected) in [
            (None, None, false),
            (ago(100), None, true),
            (ago(HEARD * 1000 + 100), None, false),
            (ago(3000), ago(5000), true),
            (ago(5000), ago(3000), false),
            // The time of the loss has no fractions, so this is not sure.
            (ago(4100), ago(5000), false),
            // This host has slept since.
            (ago(3_600_000), ago(3_605_000), false),
        ] {
            assert_eq!(has_spoken(last, lost, now), expected, "{last:?} {lost:?}");
        }
    }

    #[tokio::test]
    async fn a_lost_peer_is_not_online_because_it_has_answered_something() -> Result<()> {
        // It takes connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let (_dir, m, _stop) = node("gateway", "owner", url)?;
        hear(&m, false, 5)?;
        know(&m, 60);
        {
            let mut heard = m.heard.lock().unwrap();
            heard.insert("owner".into(), crate::peers::Heard::now());
        }
        let (b, took) = ask(&m).await?;
        assert!((2000..2900).contains(&took.as_millis()), "{took:?}");
        assert!(!is_online(&b));
        assert_eq!(b.sessions.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn nothing_is_owed_for_a_peer_that_is_known_to_be_lost() -> Result<()> {
        let (_dir, m, _stop) = node("gateway", "owner", "http://127.0.0.1:0".into())?;
        hear(&m, false, 0)?;
        m.bootstraps.lock().unwrap().owed.insert("owner".into());
        // Whoever asks after its return has to be told by somebody else.
        assert!(!answer_or_loss(&m, "owner", None).await?);
        assert!(m.bootstraps.lock().unwrap().owed.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn an_answer_does_not_undo_what_the_peer_has_told_since() -> Result<()> {
        let (_dir, m, _stop) = node("gateway", "owner", "http://127.0.0.1:0".into())?;
        let session = |id: &str| sample_session("owner", id, id);
        let tell = |seq, id: &str| {
            let next = HostCursor { log_epoch: 1, seq };
            let sid = format!("owner:{id}");
            let new = json!({"session": session(id)});
            let events = [envelope(seq, "session.upsert", Some(&sid), new)];
            m.apply_bootstrap_events("owner", next, &events);
        };
        let boot = |id: &str| {
            let mut up = host(true, 0);
            up.boot_id = id.into();
            let view = TopologyResponse {
                hosts: vec![up],
                ..Default::default()
            };
            m.topologies.lock().unwrap().insert("owner".into(), view);
        };
        let kept = || {
            let all = m.bootstraps.lock().unwrap();
            let kept = all.kept.get("owner")?;
            let ids = kept.response.sessions.iter().map(|s| s.pane_id.clone());
            Some((kept.event_seq, ids.collect::<Vec<_>>()))
        };
        let events = || {
            let all = m.bootstraps.lock().unwrap();
            all.asked.get("owner").map(|asked| asked.events.len())
        };
        let answer = |seq| seed_bootstrap("owner", seq, vec![session("s1")], vec![]);

        boot("boot-a");
        let first = Asking::new(&m, "owner");
        tell(6, "s2");
        let second = Asking::new(&m, "owner");
        tell(7, "s3");
        assert_eq!(events(), Some(2));
        assert_eq!(first.keep(answer(5), 1).sessions.len(), 3);
        assert_eq!(kept().context("nothing")?.0, 7);
        // Requests that overlap do not hold on to everything.
        drop(first);
        assert_eq!(events(), Some(1));
        m.bootstraps.lock().unwrap().kept.clear();
        second.keep(answer(6), 1);
        assert_eq!(kept(), Some((7, vec!["s1".into(), "s3".into()])));
        drop(second);
        assert_eq!(events(), None);

        // The log has begun anew. Requests from before and after do not mix.
        for old_ends_first in [true, false] {
            m.bootstraps.lock().unwrap().kept.clear();
            let old = Asking::new(&m, "owner");
            tell(8, "s4");
            m.evict_bootstrap("owner");
            let new = Asking::new(&m, "owner");
            tell(9, "s5");
            assert_eq!(old.keep(answer(7), 1).sessions.len(), 1);
            assert_eq!(kept(), None);
            let mut old = Some(old);
            if old_ends_first {
                old = None;
            }
            new.keep(answer(8), 1);
            assert_eq!(kept(), Some((9, vec!["s1".into(), "s5".into()])));
            drop(new);
            drop(old);
            assert_eq!(events(), None);
        }
        m.evict_bootstrap("owner");

        // The peer has started again, and its sessions are gone.
        let asking = Asking::new(&m, "owner");
        boot("boot-b");
        assert_eq!(asking.keep(answer(8), 1).sessions.len(), 1);
        assert_eq!(kept(), None);
        drop(asking);
        let asking = Asking::new(&m, "owner");
        m.invalidate_bootstrap_on_reboot("owner", "boot-b");
        asking.keep(answer(8), 1);
        assert_eq!(kept(), None);
        Ok(())
    }

    #[test]
    fn panes_from_before_a_conversation_do_not_remove_it() {
        let mut cache = HashMap::new();
        let old = seed_bootstrap("owner", 5, vec![], vec![]);
        merge_remote_response(&mut cache, "owner", old, 1, String::new(), 5);
        let next = HostCursor {
            log_epoch: 1,
            seq: 7,
        };
        let new = json!({"session": sample_session("owner", "s1", "p1")});
        let events = [envelope(7, "session.upsert", Some("owner:s1"), new)];
        apply_events_to_cache(&mut cache, "owner", next, &events);
        let mut view = TopologyResponse {
            hosts: vec![host(true, 0)],
            panes: vec![sample_pane("owner", "p1", AgentProvider::Shell, "zsh")],
            ..Default::default()
        };
        view.hosts[0].latest_seq = 6;
        reconcile_topology_in_cache(&mut cache, "owner", &view);
        assert_eq!(cache["owner"].response.sessions.len(), 1);
        view.hosts[0].latest_seq = 8;
        reconcile_topology_in_cache(&mut cache, "owner", &view);
        assert!(cache["owner"].response.sessions.is_empty());
    }

    #[tokio::test]
    async fn a_late_answer_is_kept_and_announced() -> Result<()> {
        use axum::{extract::Request, middleware::Next};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let (_owner_dir, owner, _stop_owner) =
            node("owner", "gateway", "http://127.0.0.1:0".into())?;
        let (_dir, gateway, _stop) = node("gateway", "owner", url)?;
        // A view that failed makes the state uncertain.
        hear(&gateway, true, 0)?;
        let mut down = host(false, 0);
        down.updated_at = Utc::now();
        down.boot_id = "boot-b".into();
        let view = TopologyResponse {
            hosts: vec![down],
            ..Default::default()
        };
        gateway
            .topologies
            .lock()
            .unwrap()
            .insert("owner".into(), view);
        know(&gateway, 60);
        let slow =
            owner
                .routes(false)
                .layer(axum::middleware::from_fn(|r: Request, next: Next| async {
                    tokio::time::sleep(Duration::from_millis(2300)).await;
                    next.run(r).await
                }));
        let verify = async {
            let mut events = gateway.store.subscribe_owner();
            let (b, _) = ask(&gateway).await?;
            assert!(b.machines.iter().any(|h| h.id == "owner" && !h.online));
            assert_eq!(b.sessions.len(), 1);
            tokio::time::timeout(Duration::from_secs(4), events.recv()).await??;
            let page = gateway.store.events_after(b.latest_seq, 10)?;
            let event = page.events.last().unwrap();
            assert_eq!(event.event_type, "host.status");
            assert_eq!(event.payload["hostId"], "owner");
            assert_eq!(event.payload["online"], true);
            // The next answer is current, and it is not announced again.
            let (b, _) = ask(&gateway).await?;
            assert!(b.machines.iter().any(|h| h.id == "owner" && h.online));
            assert!(b.sessions.is_empty());
            let again = tokio::time::timeout(Duration::from_secs(1), events.recv()).await;
            assert!(again.is_err());
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _ = axum::serve(listener, slow) => anyhow::bail!("server stopped early"),
            result = verify => result,
        }
    }
}
