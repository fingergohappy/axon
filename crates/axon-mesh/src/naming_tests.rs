//! Exercise both client PATCH routes against the same owner, without starting a shim.
use crate::{Mesh, tests::search_fixture};
use anyhow::Result;
use axon_dispatch::{
    ReadStateService, SessionRecord, SessionService, WorkspaceTreeService, tree::PaneInstance,
};
use axon_proto::{
    layout::SplitAxis,
    v1::ProviderId,
    v2::{SHIM_PROTOCOL_VERSION, ShimHandshake},
};
use http::StatusCode;
use serde_json::{Value, json};
use tokio::net::TcpListener;

fn live_session(mesh: &Mesh, pane: PaneInstance) -> Result<SessionRecord> {
    let pane = WorkspaceTreeService::new(mesh.store.clone()).mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_VERSION,
        boot_id: "boot".into(),
        pane_id: pane.pane_key.pane_id().into(),
        instance_id: pane.instance_id,
        child_pid: 123,
        child_start_time: 999,
        control_gen: 1,
        output_offset: 0,
    })?;
    let mut r = mesh.providers.new_session(&pane, ProviderId::Codex)?;
    r.session.cwd = "/tmp/project".into();
    r.session.short_title = "old".into();
    r.session.task_title = "stale".into();
    r.session.title = "old · stale".into();
    let sessions = SessionService::new(mesh.store.clone());
    sessions.upsert(&r)?;
    Ok(sessions.get(&r.session.id)?.unwrap())
}

struct Owner {
    mesh: Mesh,
    initial: SessionRecord,
    pane_url: String,
    session_url: String,
}

async fn with_owner(check: impl AsyncFnOnce(&Owner) -> Result<()>) -> Result<()> {
    let (_dir, mesh) = search_fixture()?;
    let tree = WorkspaceTreeService::new(mesh.store.clone());
    tree.create_session("s", "Workspace")?;
    let initial = live_session(&mesh, tree.create_window("s", "w", "Editor", "main")?)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let api = format!("http://{}/v1", listener.local_addr()?);
    let owner = Owner {
        pane_url: format!("{api}/panes/{}", initial.pane_key),
        session_url: format!("{api}/sessions/{}", initial.session.id),
        initial,
        mesh,
    };
    tokio::select! {
        _ = axum::serve(listener, owner.mesh.routes(false)) => anyhow::bail!("owner stopped early"),
        result = check(&owner) => result,
    }
}

impl Owner {
    async fn patch(&self, url: &str, body: Value, expected: StatusCode) -> Result<Value> {
        let response = self.mesh.http.patch(url).json(&body).send().await?;
        let status = response.status();
        let data: Value = response.json().await?;
        assert_eq!(status, expected, "{url} {body} returned {data}");
        Ok(data)
    }

    fn current(&self) -> Result<SessionRecord> {
        Ok(SessionService::new(self.mesh.store.clone())
            .get(&self.initial.session.id)?
            .unwrap())
    }

    async fn rename(&self, url: &str, body: Value, display: &str, window: &str) -> Result<()> {
        let store = &self.mesh.store;
        let key = self.initial.pane_key.parse()?;
        let before = self.mesh.window(&key)?;
        let start = store.cursor()?.seq;
        let response = self.patch(url, body, StatusCode::OK).await?;

        let meta = ReadStateService::new(store.clone()).get(&key)?;
        assert_eq!(
            meta.custom_name.as_deref(),
            (!display.is_empty()).then_some(display)
        );
        let after = self.mesh.window(&key)?;
        assert_eq!(after.summary.window_name, window);
        let session = self.current()?.session;
        let title = if display.is_empty() {
            "project"
        } else {
            display
        };
        let (short, task) = title.split_once(" · ").unwrap_or((title, ""));
        assert_eq!(session.title, title);
        assert_eq!(session.short_title, short);
        assert_eq!(session.task_title, task);
        if url == self.pane_url {
            assert_eq!(response["displayName"], display);
            assert_eq!(response["windowName"], window);
        } else {
            assert_eq!(response["session"], json!(session));
        }

        let events = store.events_after(start, 20)?.events;
        let payloads = |kind: &str| {
            events
                .iter()
                .filter(|e| e.event_type == kind)
                .map(|e| &e.payload)
                .collect::<Vec<_>>()
        };
        let metas = payloads("pane.meta");
        assert_eq!(metas.len(), 1);
        assert_eq!(metas[0]["paneKey"], self.initial.pane_key);
        assert_eq!(metas[0]["session"], "Workspace");
        assert_eq!(metas[0]["displayName"], display);
        assert_eq!(metas[0]["windowName"], window);
        let sessions = payloads("session.upsert");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0]["session"], json!(session));
        let renames = payloads("window.renamed");
        if before.summary.window_name == window {
            assert!(renames.is_empty());
            assert!(payloads("pane.layout").is_empty());
            assert_eq!(before.revision, after.revision);
        } else {
            assert_eq!(renames.len(), 1);
            assert_eq!(renames[0]["hostId"], after.summary.host_id);
            assert_eq!(renames[0]["windowId"], "w");
            assert_eq!(renames[0]["windowName"], window);
            assert_eq!(renames[0]["revision"], after.revision);
        }
        Ok(())
    }
}

#[tokio::test]
async fn pane_and_window_renames_replace_stale_task_even_after_provider_refresh() -> Result<()> {
    with_owner(async |o| {
        o.rename(
            &o.pane_url,
            json!({"displayName":"  新名  "}),
            "新名",
            "新名",
        )
        .await?;
        let mut stale = o.initial.clone();
        stale.session.short_title = "新名".into();
        stale.session.title = "新名 · stale".into();
        o.mesh.publish_session(&mut stale, false, &[])?;
        let refreshed = o.current()?.session;
        assert_eq!(refreshed.title, "新名");
        assert_eq!(refreshed.short_title, "新名");
        assert!(refreshed.task_title.is_empty());
        let name = "code · review · tests";
        o.rename(&o.pane_url, json!({"displayName":name}), name, name)
            .await?;
        o.rename(
            &o.pane_url,
            json!({"windowName":"  Terminal  "}),
            "Terminal",
            "Terminal",
        )
        .await
    })
    .await
}

#[tokio::test]
async fn long_window_name_preserves_existing_pane_and_session() -> Result<()> {
    with_owner(async |o| {
        let name = "code · review";
        o.rename(&o.pane_url, json!({"displayName":name}), name, name)
            .await?;
        let key = o.initial.pane_key.parse()?;
        let metadata = ReadStateService::new(o.mesh.store.clone());
        let before = metadata.get(&key)?;
        let session = o.current()?;
        let start = o.mesh.store.cursor()?.seq;
        let long = "界".repeat(129);
        let response = o
            .patch(&o.pane_url, json!({"windowName":long}), StatusCode::OK)
            .await?;
        assert_eq!(response["windowName"], long);
        assert_eq!(response["displayName"], name);
        assert_eq!(o.mesh.window(&key)?.summary.window_name, long);
        assert_eq!(metadata.get(&key)?, before);
        assert_eq!(o.current()?, session);
        let events = o.mesh.store.events_after(start, 20)?.events;
        assert!(
            events
                .iter()
                .any(|e| e.event_type == "window.renamed" && e.payload["windowName"] == long)
        );
        assert!(!events.iter().any(|e| e.event_type == "session.upsert"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn repeated_names_do_not_revise_or_republish_the_window() -> Result<()> {
    with_owner(async |o| {
        // The first display name matches the existing window, but still needs
        // to reach the previously unnamed pane and its active session.
        o.rename(
            &o.pane_url,
            json!({"displayName":"Editor"}),
            "Editor",
            "Editor",
        )
        .await?;
        o.rename(&o.pane_url, json!({"displayName":""}), "", "Editor")
            .await?;
        o.rename(
            &o.pane_url,
            json!({"displayName":"Editor","windowName":"Editor"}),
            "Editor",
            "Editor",
        )
        .await?;
        let key = o.initial.pane_key.parse()?;
        let before = o.mesh.window(&key)?;
        let start = o.mesh.store.cursor()?.seq;
        for (url, body) in [
            (&o.pane_url, json!({"displayName":"Editor"})),
            (&o.session_url, json!({"title":"Editor"})),
            (&o.pane_url, json!({"windowName":"  Editor  "})),
        ] {
            o.patch(url, body, StatusCode::OK).await?;
            assert_eq!(o.mesh.window(&key)?, before);
        }
        let events = o.mesh.store.events_after(start, 20)?.events;
        assert!(
            !events
                .iter()
                .any(|e| matches!(e.event_type.as_str(), "pane.layout" | "window.renamed"))
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn empty_computed_title_rejects_the_whole_session_patch() -> Result<()> {
    with_owner(async |o| {
        let mut legacy = o.initial.clone();
        legacy.session.short_title.clear();
        SessionService::new(o.mesh.store.clone()).upsert(&legacy)?;
        let before = o.mesh.store.snapshot()?;
        o.patch(
            &o.session_url,
            json!({"taskTitle":"","pinned":true}),
            StatusCode::BAD_REQUEST,
        )
        .await?;
        let after = o.mesh.store.snapshot()?;
        assert_eq!(after.cursor, before.cursor);
        assert_eq!(after.pane_meta, before.pane_meta);
        assert_eq!(after.workspace, before.workspace);
        assert_eq!(o.current()?, legacy);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn session_edits_sync_both_names_and_clear_restores_cwd_only() -> Result<()> {
    with_owner(async |o| {
        o.rename(&o.session_url, json!({"title":"Phone"}), "Phone", "Phone")
            .await?;
        let title = "Phone · Work";
        o.rename(&o.session_url, json!({"taskTitle":"Work"}), title, title)
            .await?;
        let title = "iOS · Work";
        o.rename(&o.session_url, json!({"shortTitle":"iOS"}), title, title)
            .await?;
        o.rename(&o.pane_url, json!({"displayName":""}), "", title)
            .await?;
        o.rename(
            &o.pane_url,
            json!({"displayName":"A","windowName":"B"}),
            "A",
            "B",
        )
        .await?;
        o.rename(&o.pane_url, json!({"displayName":"   "}), "", "B")
            .await
    })
    .await
}

#[tokio::test]
async fn both_patch_routes_preserve_shared_window_and_sibling() -> Result<()> {
    with_owner(async |o| {
        let tree = WorkspaceTreeService::new(o.mesh.store.clone());
        let side = tree.split_pane("w", 1, "main", "side", SplitAxis::Horizontal, 0.5)?;
        let sibling = live_session(&o.mesh, side)?;
        let metadata = ReadStateService::new(o.mesh.store.clone());
        let key = sibling.pane_key.parse()?;
        let before = metadata.get(&key)?;
        for (url, body, name) in [
            (&o.pane_url, json!({"displayName":"Desktop"}), "Desktop"),
            (&o.session_url, json!({"title":"Mobile"}), "Mobile"),
        ] {
            o.rename(url, body, name, "Editor").await?;
            assert_eq!(metadata.get(&key)?, before);
            assert_eq!(
                SessionService::new(o.mesh.store.clone())
                    .get(&sibling.session.id)?
                    .as_ref(),
                Some(&sibling)
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn invalid_patches_leave_no_changes_and_limits_count_unicode_scalars() -> Result<()> {
    with_owner(async |o| {
        let limit = "界".repeat(128);
        o.rename(&o.pane_url, json!({"displayName":limit}), &limit, &limit)
            .await?;
        let store = &o.mesh.store;
        let before = store.snapshot()?;
        let original = o.current()?;
        for (url, body) in [
            (
                &o.pane_url,
                json!({"displayName":"bad\nname","windowName":"wrong"}),
            ),
            (&o.pane_url, json!({"displayName":"ok\n"})),
            (&o.pane_url, json!({"displayName":"\tfoo"})),
            (&o.pane_url, json!({"displayName":"\n"})),
            (&o.pane_url, json!({"displayName":"界".repeat(129)})),
            (&o.pane_url, json!({"windowName":"ok\n"})),
            (&o.pane_url, json!({"windowName":"\tfoo"})),
            (&o.pane_url, json!({"windowName":"\n"})),
            (&o.pane_url, json!({"windowName":""})),
            (&o.pane_url, json!({"windowName":"   "})),
            (&o.session_url, json!({"title":"bad\u{007f}title"})),
            (&o.session_url, json!({"shortTitle":"bad\tname"})),
            (
                &o.session_url,
                json!({"shortTitle":"ok","taskTitle":"bad\u{0000}task"}),
            ),
            (&o.session_url, json!({"title":"界".repeat(129)})),
            (
                &o.session_url,
                json!({"shortTitle":"界".repeat(125),"taskTitle":"x"}),
            ),
        ] {
            o.patch(url, body, StatusCode::BAD_REQUEST).await?;
        }
        let after = store.snapshot()?;
        assert_eq!(before.cursor, after.cursor);
        assert_eq!(before.pane_meta, after.pane_meta);
        assert_eq!(before.workspace, after.workspace);
        assert_eq!(original, o.current()?);
        let title = format!("{} · x", "界".repeat(124));
        o.rename(
            &o.session_url,
            json!({"shortTitle":"界".repeat(124),"taskTitle":"x"}),
            &title,
            &title,
        )
        .await
    })
    .await
}
