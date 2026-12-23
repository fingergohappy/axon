use crate::{Api, Mesh, auth::Sender};
use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    Error, ReadStateService, WorkspaceTreeService,
    read_state::PaneMeta,
    tree::{PaneInstance, WindowRecord},
};
use axon_mux::{Mux, SpawnRequest};
use axon_proto::{
    address::{PaneKey, validate_id},
    layout::SplitAxis,
    topology::PaneBackend,
    v2::{PaneLifecycleState as Life, ShimExitRecord},
};
use axum::{
    Extension, Json,
    extract::{Path, State},
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use uuid::Uuid;

#[derive(Serialize, Deserialize, Default)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    session: Option<String>,
    window: Option<String>,
    axis: Option<SplitAxis>,
    cwd: Option<String>,
    #[serde(alias = "cmd")]
    command: Option<String>,
    argv: Option<Vec<String>>,
}

pub(super) fn meta(p: &PaneMeta) -> Value {
    json!({
        "paneKey": p.pane_key, "doneRev": p.done_rev, "readThrough": p.read_through,
        "unreadDone": p.unread_done(), "pinned": p.pinned, "customName": p.custom_name,
        "metaVersion": p.meta_version, "pinVersion": p.pin_version, "nameVersion": p.name_version
    })
}

impl Mesh {
    pub(crate) async fn live_pane(&self, key: &PaneKey) -> Result<PaneInstance> {
        let key = key.clone();
        self.db(move |m| m.lookup(&key)).await
    }
    pub(super) fn lookup(&self, key: &PaneKey) -> Result<PaneInstance> {
        WorkspaceTreeService::new(self.store.clone())
            .snapshot()?
            .pane_instances
            .into_iter()
            .find(|p| p.pane_key == *key && p.lifecycle_state == Life::Live)
            .ok_or(Error::NotFound.into())
    }
    fn window(&self, key: &PaneKey) -> Result<WindowRecord> {
        let id = self.lookup(key)?.window_id;
        WorkspaceTreeService::new(self.store.clone())
            .snapshot()?
            .windows
            .into_iter()
            .find(|w| w.summary.window_id == id)
            .context("missing window")
    }
    async fn spawn(&self, req: Create, split: Option<PaneKey>) -> Result<Value> {
        let argv = match (req.argv, req.command) {
            (Some(args), None) if !args.is_empty() => args,
            (None, Some(cmd)) => vec!["/bin/sh".into(), "-c".into(), cmd],
            (None, None) => vec![std::env::var("SHELL").unwrap_or_else(|_| "/bin/sh".into())],
            _ => anyhow::bail!("choose argv or command"),
        };
        ensure!(
            !argv[0].is_empty() && !argv.iter().any(|arg| arg.contains('\0')),
            "invalid argv"
        );
        let mut launch = SpawnRequest::new(
            format!("p-{}", &Uuid::new_v4().simple().to_string()[..16]),
            argv,
        );
        let _guard = self.lifecycle.lock().await;
        let (intent, mut launch) = self
            .db(move |m| {
                if let Some(cwd) = req.cwd {
                    let path = std::path::PathBuf::from(crate::expand(&cwd)?);
                    ensure!(path.is_dir(), "invalid working directory");
                    launch.cwd = Some(path);
                }
                let tree = WorkspaceTreeService::new(m.store.clone());
                let intent = if let Some(key) = split {
                    let w = m.window(&key)?;
                    tree.split_pane(
                        &w.summary.window_id,
                        w.revision,
                        key.pane_id(),
                        &launch.pane_id,
                        req.axis.unwrap_or(SplitAxis::Horizontal),
                        0.5,
                    )?
                } else {
                    let session = req.session.unwrap_or_else(|| "default".into());
                    let window = req.window.unwrap_or_else(|| launch.pane_id.clone());
                    validate_id(&session)?;
                    validate_id(&window)?;
                    if !tree
                        .snapshot()?
                        .sessions
                        .iter()
                        .any(|s| s.session_id == session)
                    {
                        tree.create_session(&session, &session)?;
                    }
                    tree.create_window(
                        &session,
                        &Uuid::new_v4().to_string(),
                        &window,
                        &launch.pane_id,
                    )?
                };
                Ok((intent, launch))
            })
            .await?;
        launch.instance_id = intent.instance_id.clone();
        let id = &intent.instance_id;
        let pane = intent.pane_key.pane_id();
        let hello = match self.mux.spawn_pane(launch).await {
            Ok(h) => h,
            Err(e) => {
                // Failure after exec can leave a live shim. Never fabricate
                // an exit for a matching launch or a startup timeout.
                let evidence = self.mux.reconcile_shims().await?;
                if let Some(h) = evidence
                    .live
                    .iter()
                    .find(|h| &h.instance_id == id && h.pane_id == pane)
                {
                    h.clone()
                } else {
                    if let Some(exit) = evidence
                        .exits
                        .iter()
                        .find(|v| &v.instance_id == id && v.pane_id == pane)
                    {
                        self.record_exit(exit.clone()).await?;
                        self.mux.ack_exit_record(pane, id).await?;
                    } else if !matches!(e, axon_mux::MuxError::Timeout(_))
                        && !evidence
                            .isolated
                            .iter()
                            .any(|(p, _)| p.file_stem() == Some(pane.as_ref()))
                    {
                        self.record_exit(ShimExitRecord {
                            pane_id: pane.into(),
                            instance_id: id.clone(),
                            exit_code: None,
                            exit_reason: "spawn_failed".into(),
                            exited_at: Utc::now(),
                            final_offset: 0,
                        })
                        .await?;
                    }
                    return Err(e.into());
                }
            }
        };
        match self
            .db(move |m| Ok(WorkspaceTreeService::new(m.store.clone()).mark_live(&hello)?))
            .await
        {
            Ok(p) if p.lifecycle_state == Life::Live => Ok(json!(p)),
            other => {
                let _ = self
                    .mux
                    .kill_pane_tree(pane, id, Duration::from_millis(300))
                    .await;
                other?;
                anyhow::bail!("pane already closing")
            }
        }
    }
    async fn record_exit(&self, exit: ShimExitRecord) -> Result<()> {
        self.db(move |m| {
            WorkspaceTreeService::new(m.store.clone()).record_exit(&exit)?;
            Ok(())
        })
        .await
    }
    fn remote(&self, peer: Option<Extension<Sender>>, key: &PaneKey) -> Result<bool> {
        ensure!(key.backend() == PaneBackend::Native, "requires native pane");
        let remote = key.node_id() != self.store.owner();
        if remote && peer.is_some() {
            return Err(Error::Forbidden.into());
        }
        Ok(remote)
    }
}

pub(super) async fn create(State(m): State<Mesh>, Json(req): Json<Create>) -> Api<Value> {
    Ok(Json(
        tokio::spawn(async move { m.spawn(req, None).await }).await??,
    ))
}
pub(super) async fn split(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
    Json(req): Json<Create>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(key.node_id(), &format!("/peer/v1/panes/{key}/split"), &req)
                .await?,
        ));
    }
    Ok(Json(
        tokio::spawn(async move { m.spawn(req, Some(key)).await }).await??,
    ))
}
pub(super) async fn kill(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
) -> Api<Value> {
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.rpc(
                key.node_id(),
                http::Method::DELETE,
                &format!("/peer/v1/panes/{key}"),
                vec![],
            )
            .await?,
        ));
    }
    let _guard = m.lifecycle.lock().await;
    let pane = m
        .db(move |m| {
            let tree = WorkspaceTreeService::new(m.store.clone());
            let closing = tree
                .snapshot()?
                .pane_instances
                .into_iter()
                .find(|p| p.pane_key == key && p.lifecycle_state == Life::Closing);
            let pane = if let Some(p) = closing {
                p
            } else {
                let w = m.window(&key)?;
                if w.summary.split_tree.pane_ids().len() == 1 {
                    tree.close_window(&w.summary.window_id, w.revision)?
                        .pop()
                        .context("empty window")?
                } else {
                    tree.close_pane(&w.summary.window_id, w.revision, key.pane_id())?
                }
            };
            Ok(pane)
        })
        .await?;
    let report = m
        .mux
        .kill_pane_tree(
            pane.pane_key.pane_id(),
            &pane.instance_id,
            Duration::from_millis(500),
        )
        .await?;
    Ok(Json(json!(report)))
}
#[derive(Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct Read {
    read_through: Option<u64>,
}
pub(super) async fn read(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Path(key): Path<PaneKey>,
    req: Option<Json<Read>>,
) -> Api<Value> {
    let req = req.map(|r| r.0).unwrap_or_default();
    if m.remote(peer, &key)? {
        return Ok(Json(
            m.post(key.node_id(), &format!("/peer/v1/panes/{key}/read"), &req)
                .await?,
        ));
    }
    Ok(Json(
        m.db(move |m| {
            m.lookup(&key)?;
            let service = ReadStateService::new(m.store.clone());
            let through = req.read_through.unwrap_or(service.get(&key)?.done_rev);
            Ok(meta(&service.mark_read(&key, through)?))
        })
        .await?,
    ))
}
