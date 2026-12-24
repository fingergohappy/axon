use super::*;
use axon_proto::address::PaneBackend;
use futures_util::future::join_all;
use std::time::Instant;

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
    for p in m.local_topology().await?.panes {
        if p.backend != PaneBackend::Native
            || result.sessions.iter().any(|s| s.pane_id == p.pane_id)
        {
            continue;
        }
        result.bare_panes.push(PaneInfo {
            can_launch: crate::compat::can_launch(&p),
            id: p.key.to_string(),
            machine_id: m.store.owner().into(),
            pane_id: p.pane_id,
            pane_coord: format!("{}.{}", p.window_id, p.pane_index),
            proc: p.fg_command,
            cwd: p.cwd,
        });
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
    let mut cache = m.bootstraps.lock().unwrap();
    if let Ok(Ok(mut b)) = response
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
        let host = &mut b.machines[0];
        host.is_hub = false;
        host.role = "node".into();
        host.rtt_ms = started.elapsed().as_millis() as i64;
        cache.insert(node.into(), b.clone());
        return b;
    }
    let mut b = cache
        .get(node)
        .cloned()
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
