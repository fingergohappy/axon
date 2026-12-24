//! Opt-in Agent persistence control endpoints and reboot auto-restoration.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    path::Path,
    pin::Pin,
};

use anyhow::{Context, Result};
use axon_dispatch::{PersistService, PersistedAgentRow, WorkspaceTreeService};
use axon_proto::{
    address::PaneKey,
    layout::{SplitAxis, SplitNode, SplitTree},
    topology::{
        PersistedAgentRecord, PersistedAgentState, PersistedAgentsResponse, RestoreAgentsRequest,
        RestoreAgentsResponse,
    },
    v2::PaneLifecycleState,
};
use axon_providers::history::resume_command;
use axum::{
    Extension, Json,
    extract::{Path as AxumPath, State},
};
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use http::Method;
use serde_json::Value;

use crate::{
    Api, Mesh,
    auth::Sender,
    panes::{Create, Destination},
};

type Peer = Option<Extension<Sender>>;

pub(crate) async fn list(State(m): State<Mesh>, peer: Peer) -> Api<PersistedAgentsResponse> {
    let mut agents = m.local_persisted().await?;
    if peer.is_none() {
        let mut nodes: Vec<_> = m.peers.keys().cloned().collect();
        nodes.sort();
        let remote = join_all(nodes.into_iter().map(|node| {
            let m = m.clone();
            async move {
                m.get::<PersistedAgentsResponse>(&node, "/peer/v1/persisted")
                    .await
            }
        }))
        .await;
        for part in remote.into_iter().flatten() {
            agents.extend(part.agents);
        }
    }
    Ok(Json(PersistedAgentsResponse { agents }))
}

pub(crate) async fn remove(
    State(m): State<Mesh>,
    peer: Peer,
    AxumPath(key): AxumPath<PaneKey>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.rpc(
                key.node_id(),
                Method::DELETE,
                &format!("/peer/v1/persisted/{key}"),
                vec![],
            )
            .await?,
        ));
    }
    let target = key.clone();
    let removed = m
        .db(move |m| Ok(PersistService::new(m.store.clone()).delete_by_key(&target)?))
        .await?;
    Ok(Json(
        serde_json::json!({ "paneKey": key, "removed": removed }),
    ))
}

pub(crate) async fn restore(
    State(m): State<Mesh>,
    peer: Peer,
    req: Option<Json<RestoreAgentsRequest>>,
) -> Api<RestoreAgentsResponse> {
    let host = req.and_then(|r| r.0.host).filter(|h| !h.trim().is_empty());
    if let Some(target_host) = host {
        if m.remote_host(peer, &target_host)? {
            return Ok(Json(
                m.post(
                    &target_host,
                    "/peer/v1/restore",
                    &RestoreAgentsRequest {
                        host: Some(target_host.clone()),
                    },
                )
                .await?,
            ));
        }
        return Ok(Json(m.restore_persisted_agents(true).await?));
    }
    let mut response = m.restore_persisted_agents(true).await?;
    if peer.is_none() {
        let mut nodes: Vec<_> = m.peers.keys().cloned().collect();
        nodes.sort();
        let remote = join_all(nodes.into_iter().map(|node| {
            let m = m.clone();
            async move {
                m.post::<RestoreAgentsResponse>(
                    &node,
                    "/peer/v1/restore",
                    &RestoreAgentsRequest {
                        host: Some(node.clone()),
                    },
                )
                .await
            }
        }))
        .await;
        for part in remote.into_iter().flatten() {
            response.restored.extend(part.restored);
            response.skipped += part.skipped;
            response.failed += part.failed;
        }
    }
    Ok(Json(response))
}

fn first_leaf_id(node: &SplitNode<String>) -> &str {
    match node {
        SplitNode::Leaf { pane_id } => pane_id,
        SplitNode::Split { first, .. } => first_leaf_id(first),
    }
}

fn chain_node(ids: &[String]) -> SplitNode<String> {
    let mut iter = ids.iter();
    let first = iter.next().expect("non-empty chain");
    let mut node = SplitNode::Leaf {
        pane_id: first.clone(),
    };
    for id in iter {
        node = SplitNode::Split {
            axis: SplitAxis::Horizontal,
            ratio: 0.5,
            first: Box::new(node),
            second: Box::new(SplitNode::Leaf {
                pane_id: id.clone(),
            }),
        };
    }
    node
}

fn build_pruned_root(rows: &[PersistedAgentRow]) -> SplitNode<String> {
    let keep_ids: HashSet<String> = rows
        .iter()
        .map(|r| r.pane_key.pane_id().to_owned())
        .collect();
    if let Some(first_row) = rows.first()
        && let Ok(tree) = serde_json::from_str::<SplitTree<String>>(&first_row.split_tree_json)
        && let Some(pruned) = tree.prune(&|id| keep_ids.contains(id))
    {
        let pruned_ids: HashSet<String> = pruned.pane_ids().into_iter().collect();
        if pruned_ids == keep_ids {
            return pruned.root;
        }
    }
    let ordered: Vec<String> = rows
        .iter()
        .map(|r| r.pane_key.pane_id().to_owned())
        .collect();
    chain_node(&ordered)
}

impl Mesh {
    async fn local_persisted(&self) -> Result<Vec<PersistedAgentRecord>> {
        let host_id = self.store.owner().to_owned();
        let rows = self
            .db(|m| Ok(PersistService::new(m.store.clone()).list()?))
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| PersistedAgentRecord {
                resume_command: resume_command(row.provider, &row.native_session_id)
                    .unwrap_or_default(),
                state: if row.pending_restore || row.restore_failed {
                    PersistedAgentState::PendingRestore
                } else {
                    PersistedAgentState::Live
                },
                updated_at: DateTime::from_timestamp(row.updated_at, 0).unwrap_or_else(Utc::now),
                pane_key: row.pane_key,
                host_id: host_id.clone(),
                session_name: row.session_name,
                window_id: row.window_id,
                window_name: row.window_name,
                window_index: row.window_index,
                display_name: row.display_name,
                pinned: row.pinned,
                provider: row.provider,
                native_session_id: row.native_session_id,
                cwd: row.cwd,
            })
            .collect())
    }

    pub(crate) async fn restore_persisted_agents(
        &self,
        include_failed: bool,
    ) -> Result<RestoreAgentsResponse> {
        let _restore_guard = self.restore_lock.lock().await;
        let pending = self
            .db(move |m| {
                Ok(
                    PersistService::new(m.store.clone())
                        .pending_restore_filtered(include_failed)?,
                )
            })
            .await?;
        if pending.is_empty() {
            return Ok(RestoreAgentsResponse::default());
        }

        let mut response = RestoreAgentsResponse::default();
        let mut groups: BTreeMap<(String, u32, String), Vec<(PersistedAgentRow, String)>> =
            BTreeMap::new();
        for row in pending {
            let Some(cmd) = resume_command(row.provider, &row.native_session_id) else {
                let key = row.pane_key.clone();
                let _ = self
                    .db(move |m| Ok(PersistService::new(m.store.clone()).delete_by_key(&key)?))
                    .await;
                response.skipped += 1;
                continue;
            };
            groups
                .entry((
                    row.session_name.clone(),
                    row.window_index,
                    row.window_id.clone(),
                ))
                .or_default()
                .push((row, cmd));
        }

        let current_boot = axon_mux::boot_id();
        for ((session_name, _win_idx, old_window_id), items) in groups {
            {
                let _guard = self.lifecycle.lock().await;
                let win_id = old_window_id.clone();
                let boot = current_boot.clone();
                if let Err(error) = self
                    .db(move |m| {
                        Ok(PersistService::new(m.store.clone())
                            .retire_previous_boot_window(&win_id, &boot)?)
                    })
                    .await
                {
                    tracing::warn!(window_id = %old_window_id, %error, "failed retiring previous-boot window");
                }
            }

            let rows: Vec<PersistedAgentRow> = items.iter().map(|(r, _)| r.clone()).collect();
            let pruned_root = build_pruned_root(&rows);
            let by_old_pane: HashMap<String, (PersistedAgentRow, String)> = items
                .into_iter()
                .map(|(r, cmd)| (r.pane_key.pane_id().to_owned(), (r, cmd)))
                .collect();

            let root_leaf_id = first_leaf_id(&pruned_root).to_owned();
            let Some((root_row, root_cmd)) = by_old_pane.get(&root_leaf_id) else {
                continue;
            };

            let destination = match self.find_live_session_id(&session_name).await {
                Ok(Some(existing_id)) => Destination::Window(existing_id),
                _ => Destination::Session(session_name.clone()),
            };

            let root_key = match self
                .spawn_restored_leaf(root_row, root_cmd, destination, Some(&root_row.window_name))
                .await
            {
                Ok(key) => {
                    response.restored.push(key.clone());
                    key
                }
                Err(error) => {
                    tracing::warn!(
                        pane = %root_row.pane_key,
                        session = %session_name,
                        %error,
                        "failed restoring persisted agent root pane"
                    );
                    response.failed += by_old_pane.len();
                    continue;
                }
            };

            self.spawn_restored_children(&pruned_root, &root_key, &by_old_pane, &mut response)
                .await;
        }

        Ok(response)
    }

    async fn find_live_session_id(&self, session_name: &str) -> Result<Option<String>> {
        let name = session_name.to_owned();
        self.db(move |m| {
            let snap = WorkspaceTreeService::new(m.store.clone()).snapshot()?;
            let live_sessions: HashSet<&str> = snap
                .windows
                .iter()
                .filter(|w| {
                    snap.pane_instances.iter().any(|p| {
                        p.window_id == w.summary.window_id
                            && p.lifecycle_state == PaneLifecycleState::Live
                    })
                })
                .map(|w| w.summary.session_id.as_str())
                .collect();
            Ok(snap
                .sessions
                .into_iter()
                .find(|s| s.name == name && live_sessions.contains(s.session_id.as_str()))
                .map(|s| s.session_id))
        })
        .await
    }

    fn spawn_restored_children<'a>(
        &'a self,
        node: &'a SplitNode<String>,
        anchor_key: &'a PaneKey,
        by_old_pane: &'a HashMap<String, (PersistedAgentRow, String)>,
        response: &'a mut RestoreAgentsResponse,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let SplitNode::Split {
                axis,
                first,
                second,
                ..
            } = node
            else {
                return;
            };
            let second_leaf_id = first_leaf_id(second);
            let Some((second_row, second_cmd)) = by_old_pane.get(second_leaf_id) else {
                return;
            };
            let second_key = match self
                .spawn_restored_leaf(
                    second_row,
                    second_cmd,
                    Destination::Split(anchor_key.clone(), *axis),
                    None,
                )
                .await
            {
                Ok(key) => {
                    response.restored.push(key.clone());
                    key
                }
                Err(error) => {
                    tracing::warn!(
                        pane = %second_row.pane_key,
                        %error,
                        "failed restoring persisted split agent pane"
                    );
                    response.failed += 1;
                    return;
                }
            };
            self.spawn_restored_children(first, anchor_key, by_old_pane, response)
                .await;
            self.spawn_restored_children(second, &second_key, by_old_pane, response)
                .await;
        })
    }

    async fn spawn_restored_leaf(
        &self,
        old_row: &PersistedAgentRow,
        resume_cmd: &str,
        destination: Destination,
        window_name: Option<&str>,
    ) -> Result<PaneKey> {
        let cwd = (!old_row.cwd.trim().is_empty() && Path::new(&old_row.cwd).is_dir())
            .then(|| old_row.cwd.clone());
        let create = Create::window(
            window_name.map(str::to_owned),
            Some(resume_cmd.to_owned()),
            cwd,
            None,
        );
        let spawned = self
            .spawn_with_pane_id(
                create,
                destination,
                Some(old_row.pane_key.pane_id().to_owned()),
            )
            .await?;
        let new_key: PaneKey = spawned["paneKey"]
            .as_str()
            .context("missing restored paneKey")?
            .parse()?;
        let new_instance_id = spawned["instanceId"]
            .as_str()
            .context("missing restored instanceId")?
            .to_owned();
        let new_session_id = spawned["sessionId"]
            .as_str()
            .context("missing restored sessionId")?
            .to_owned();
        let new_window_id = spawned["windowId"]
            .as_str()
            .context("missing restored windowId")?
            .to_owned();

        let old_key = old_row.pane_key.clone();
        let old_instance_id = old_row.instance_id.clone();
        let mut new_row = old_row.clone();
        new_row.pane_key = new_key.clone();
        new_row.instance_id = new_instance_id.clone();
        new_row.boot_id = axon_mux::boot_id();
        new_row.session_id = new_session_id;
        new_row.window_id = new_window_id.clone();
        new_row.pending_restore = false;
        new_row.restored_at = Utc::now().timestamp();
        new_row.restore_failed = false;

        self.db(move |m| {
            let window = m.window(&new_row.pane_key)?;
            new_row.window_name = window.summary.window_name.clone();
            new_row.window_index = window.summary.window_index;
            new_row.split_tree_json = serde_json::to_string(&window.summary.split_tree)?;
            PersistService::new(m.store.clone()).complete_restore(&old_key, &new_row)?;
            if let Ok(new_inst) = new_instance_id.parse() {
                m.origins().migrate_sender(
                    &old_key,
                    &old_instance_id,
                    &new_row.pane_key,
                    &new_inst,
                );
            }
            Ok(())
        })
        .await?;
        self.notify.notify_one();
        Ok(new_key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::search_fixture;
    use axon_dispatch::{ReadStateService, SessionService, WorkspaceTreeService};
    use axon_proto::{
        layout::{SplitAxis, SplitTree},
        topology::{AgentProvider, AgentState, PaneMetaEvent, PaneStateEvent, TopologyResponse},
        v1::ProviderId,
        v2::{SHIM_PROTOCOL_VERSION, ShimHandshake},
    };
    use http::StatusCode;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    fn mark_live(
        mesh: &Mesh,
        pane: axon_dispatch::tree::PaneInstance,
    ) -> Result<axon_dispatch::tree::PaneInstance> {
        Ok(
            WorkspaceTreeService::new(mesh.store.clone()).mark_live(&ShimHandshake {
                min_protocol_version: SHIM_PROTOCOL_VERSION,
                max_protocol_version: SHIM_PROTOCOL_VERSION,
                boot_id: "boot-old".into(),
                pane_id: pane.pane_key.pane_id().into(),
                instance_id: pane.instance_id,
                child_pid: 123,
                child_start_time: 999,
                control_gen: 1,
                output_offset: 0,
            })?,
        )
    }

    #[tokio::test]
    async fn patch_persist_rejects_shell_accepts_agent_syncs_id_and_prunes_splits() -> Result<()> {
        let (_dir, mesh) = search_fixture()?;
        let tree = WorkspaceTreeService::new(mesh.store.clone());
        tree.create_session("s1", "work")?;
        let shell_pane = mark_live(
            &mesh,
            tree.create_window("s1", "w-shell", "Shell", "p-shell")?,
        )?;
        let agent_pane = mark_live(
            &mesh,
            tree.create_window("s1", "w-agent", "Agent", "p-agent")?,
        )?;

        // Bind an agent session with an empty native_session_id first (1.A: 预约持久化).
        let mut rec = mesh.providers.new_session(&agent_pane, ProviderId::Agy)?;
        rec.session.cwd = "/tmp".into();
        let sessions = SessionService::new(mesh.store.clone());
        sessions.upsert(&rec)?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let api = format!("http://{}/v1", listener.local_addr()?);
        let client = reqwest::Client::builder().no_proxy().build()?;
        let token = mesh.config.auth_token.clone();

        let test_body = async {
            // 1. Shell pane cannot be persisted -> 409 Conflict.
            let resp = client
                .patch(format!("{api}/panes/{}", shell_pane.pane_key))
                .bearer_auth(&token)
                .json(&json!({"persisted": true}))
                .send()
                .await?;
            assert_eq!(resp.status(), StatusCode::CONFLICT);

            // 2. Agent pane with empty native_session_id CAN be persisted -> 200 OK.
            let cursor_before = mesh.store.cursor()?;
            let resp = client
                .patch(format!("{api}/panes/{}", agent_pane.pane_key))
                .bearer_auth(&token)
                .json(&json!({"persisted": true, "pinned": true, "displayName": "Lead"}))
                .send()
                .await?;
            assert_eq!(resp.status(), StatusCode::OK);
            let patched: Value = resp.json().await?;
            assert_eq!(patched["persisted"], true);
            assert_eq!(patched["pinned"], true);
            assert_eq!(patched["displayName"], "Lead");

            // Verify pane.meta event carries persisted=true.
            let events = mesh.store.events_after(cursor_before.seq, 20)?.events;
            let meta_event = events
                .iter()
                .rev()
                .find(|e| e.event_type == "pane.meta")
                .expect("pane.meta event");
            let parsed_meta: PaneMetaEvent = serde_json::from_value(meta_event.payload.clone())?;
            assert!(parsed_meta.persisted);
            assert!(parsed_meta.pinned);
            assert_eq!(parsed_meta.display_name, "Lead");

            // 3. Topology exposes persisted=true on agent_pane and false on shell_pane.
            let topo: TopologyResponse = client
                .get(format!("{api}/topology"))
                .bearer_auth(&token)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let p_agent = topo
                .panes
                .iter()
                .find(|p| p.key == agent_pane.pane_key)
                .unwrap();
            let p_shell = topo
                .panes
                .iter()
                .find(|p| p.key == shell_pane.pane_key)
                .unwrap();
            assert!(p_agent.persisted);
            assert!(!p_shell.persisted);

            // 4. Once native_session_id arrives via SessionService::ingest, GET /v1/persisted reflects it.
            rec.native_session_id = "conv-1234".into();
            let state_event = PaneStateEvent {
                pane_key: agent_pane.pane_key.clone(),
                provider: AgentProvider::Agy,
                state: AgentState::Idle,
                unread_done: false,
                hook_msg: String::new(),
                updated_at: Utc::now(),
            };
            sessions.ingest(&rec, &state_event, false, &[])?;

            let persisted: PersistedAgentsResponse = client
                .get(format!("{api}/persisted"))
                .bearer_auth(&token)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            assert_eq!(persisted.agents.len(), 1);
            assert_eq!(persisted.agents[0].native_session_id, "conv-1234");
            assert_eq!(persisted.agents[0].resume_command, "agy --resume conv-1234");
            assert_eq!(persisted.agents[0].display_name, "Lead");
            assert_eq!(persisted.agents[0].session_name, "work");

            // 5. DELETE /v1/persisted/{key} removes it and clears pane_meta.persisted.
            let del = client
                .delete(format!("{api}/persisted/{}", agent_pane.pane_key))
                .bearer_auth(&token)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert_eq!(del["removed"], true);
            assert!(
                !ReadStateService::new(mesh.store.clone())
                    .get(&agent_pane.pane_key)?
                    .persisted
            );
            Ok::<(), anyhow::Error>(())
        };

        tokio::select! {
            _ = axum::serve(listener, mesh.routes(false)) => anyhow::bail!("server exited early"),
            res = test_body => res?,
        }

        // 6. Verify split-tree pruning preserves surviving persisted leaves only.
        let mut split = SplitTree::new("p1".to_owned());
        assert!(split.split("p1", "p2".into(), SplitAxis::Horizontal, 0.5));
        assert!(split.split("p2", "p3".into(), SplitAxis::Vertical, 0.5));
        let split_json = serde_json::to_string(&split)?;
        let make_row = |pane: &str| PersistedAgentRow {
            pane_key: format!("node:{pane}").parse().unwrap(),
            instance_id: format!("i-{pane}"),
            boot_id: "boot-old".into(),
            session_id: "s1".into(),
            session_name: "work".into(),
            window_id: "w1".into(),
            window_name: "win".into(),
            window_index: 0,
            split_tree_json: split_json.clone(),
            display_name: String::new(),
            pinned: false,
            provider: ProviderId::Claude,
            native_session_id: format!("sid-{pane}"),
            cwd: "/tmp".into(),
            pending_restore: true,
            updated_at: 0,
            restored_at: 0,
            restore_failed: false,
        };
        let pruned_two = build_pruned_root(&[make_row("p1"), make_row("p3")]);
        assert!(matches!(
            pruned_two,
            SplitNode::Split {
                axis: SplitAxis::Horizontal,
                ..
            }
        ));
        let pruned_one = build_pruned_root(&[make_row("p2")]);
        assert_eq!(
            pruned_one,
            SplitNode::Leaf {
                pane_id: "p2".into()
            }
        );
        Ok(())
    }
}
