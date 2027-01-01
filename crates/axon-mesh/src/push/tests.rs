use super::*;
use crate::{ChannelService, NativePtyBackend, Store, WorkspaceTreeService};
use axum::{Json, Router, routing::post};
use http::{StatusCode, Uri, Version};
use serde_json::{Value, json};
use std::collections::HashMap;
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{sleep, timeout},
};

fn node(
    root: &TempDir,
    config: NodeConfig,
    peer: &str,
    address: &str,
    stop: watch::Receiver<bool>,
) -> Result<(Mesh, Option<Worker>)> {
    let dir = root.path().join(&config.node_id);
    let store = Store::open(dir.join("axon.db"), &config.node_id)?;
    let channels = ChannelService::new(store.clone(), &[])?;
    let mux = NativePtyBackend::new(
        &config.node_id,
        dir.join("shims"),
        dir.join("socket"),
        "unused",
    )?;
    Mesh::new(
        config,
        HashMap::from([(
            peer.into(),
            crate::PeerEntry {
                id: peer.into(),
                url: format!("http://{address}"),
                quic_addr: String::new(),
            },
        )]),
        store,
        channels,
        mux,
        stop,
        None,
    )
}

#[tokio::test]
async fn owner_dispatch_lease_recovery_and_token_tombstones() -> Result<()> {
    timeout(Duration::from_secs(12), exercise()).await?
}

async fn exercise() -> Result<()> {
    let tmp = TempDir::new()?;
    let (stop, wait) = watch::channel(false);
    let (tx, mut requests) = mpsc::unbounded_channel();
    let mock = Router::new().fallback(post(
        move |uri: Uri, version: Version, Json(body): Json<Value>| async move {
            tx.send((uri.path().to_owned(), version, body)).unwrap();
            match uri.path() {
                "/3/device/expired" => (StatusCode::GONE, Json(json!({"reason":"Unregistered"}))),
                "/3/device/wrong" => (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"reason":"DeviceTokenNotForTopic"})),
                ),
                _ => (StatusCode::OK, Json(json!({}))),
            }
        },
    ));
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", endpoint.local_addr()?);
    let owner_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let peer_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let a = owner_tcp.local_addr()?.to_string();
    let b = peer_tcp.local_addr()?.to_string();
    let key_path = tmp.path().join("push.p8");
    std::fs::write(
        &key_path,
        rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?.serialize_pem(),
    )?;
    let config = NodeConfig {
        node_id: "node".into(),
        cluster_secret: "test".into(),
        auth_token: "token".into(),
        apns_key_path: key_path.to_string_lossy().into(),
        apns_key_id: "key".into(),
        apns_team_id: "team".into(),
        apns_bundle_id: "bundle".into(),
        apns_endpoint: base.clone(),
        bark_url: format!("{base}/bark"),
        ..Default::default()
    };
    let (owner, worker) = node(&tmp, config.clone(), "gateway", &b, wait.clone())?;
    let (peer, peer_worker) = node(
        &tmp,
        NodeConfig {
            node_id: "gateway".into(),
            ..config
        },
        "node",
        &a,
        wait,
    )?;
    let mut worker = worker.unwrap();
    let mut peer_worker = peer_worker.unwrap();
    let tree = WorkspaceTreeService::new(owner.store.clone());
    let pane = tree.create_initial_window("s", Some("test"), "w", "test", "p1", (80, 24))?;
    let mut record = owner
        .providers
        .new_session(&pane, axon_proto::v1::ProviderId::Claude)?;
    let sessions = SessionService::new(owner.store.clone());
    sessions.upsert(&record)?;
    let id = record.session.id.clone();
    let client = reqwest::Client::builder().no_proxy().build()?;
    let send = |extra: Value| {
        let mut body = json!({"sessionId":id,"text":"done"});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        client
            .post(format!("http://{b}/v1/agent/send"))
            .bearer_auth("token")
            .json(&body)
            .send()
    };
    let verify = async {
        let registry = DeviceService::new(owner.store.clone());
        let replica = DeviceService::new(peer.store.clone());
        client.post(format!("http://{b}/v1/devices/apns")).bearer_auth("token")
            .json(&json!({"deviceId":"phone","apnsToken":"expired","liveActivityToken":"wrong","sessionId":id}))
            .send().await?.error_for_status()?;
        while registry.get("phone")?.is_none() {
            sleep(Duration::from_millis(10)).await;
        }
        let original = registry.get("phone")?.unwrap();

        let (mut ws, _) =
            tokio_tungstenite::connect_async(format!("ws://{b}/v1/ws?token=token&device_id=phone"))
                .await?;
        while !owner.presence.active(Some("phone")) {
            sleep(Duration::from_millis(10)).await;
        }
        for flags in [json!({"notify":false}), json!({"silent":true})] {
            send(flags).await?.error_for_status()?;
            assert!(worker.jobs.try_recv().is_err());
        }
        record.session.muted = true;
        sessions.upsert(&record)?;
        send(json!({})).await?.error_for_status()?;
        assert!(worker.jobs.try_recv().is_err());
        record.session.muted = false;
        sessions.upsert(&record)?;
        send(json!({})).await?.error_for_status()?;
        assert!(peer_worker.jobs.try_recv().is_err());
        let job = worker.jobs.try_recv()?;
        assert_eq!(job.notification.category, "SILIGO_TURN_DONE");
        let seq = job.notification.seq;
        assert!(seq > 0);
        let logged = &owner.store.events_after(seq - 1, 1)?.events[0];
        assert_eq!(logged.seq, seq);
        assert_eq!(logged.event_type, "timeline.append");
        assert_eq!(logged.session_id.as_ref(), Some(&id));
        owner.deliver_push(&worker.client, &job).await?;
        assert!(requests.try_recv().is_err());

        // Simulate losing the gateway without a final disconnect snapshot.
        owner.presence.expire("gateway");
        owner.deliver_push(&worker.client, &job).await?;
        let mut paths = vec![];
        for _ in 0..3 {
            let (path, version, _) = requests.try_recv()?;
            if path.starts_with("/3/") {
                assert_eq!(version, Version::HTTP_2);
            }
            paths.push(path);
        }
        paths.sort();
        assert_eq!(paths, ["/3/device/expired", "/3/device/wrong", "/bark"]);
        for devices in [&registry, &replica] {
            loop {
                let device = devices.get("phone")?.unwrap();
                if device.apns_token.is_empty() && device.live_activity_token.is_empty() {
                    assert_eq!(device.session_id, id);
                    assert_eq!(device.field_versions, original.field_versions);
                    assert!(devices.merge(&original)?.apns_token.is_empty());
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }
        let mut fresh = original.clone();
        fresh.apns_token = "fresh".into();
        fresh.field_versions.apns_token += 1;
        let updated = registry.merge(&fresh)?;
        clear_invalid(
            &registry,
            original,
            InvalidTokens {
                apns: true,
                live: false,
            },
        )?;
        assert_eq!(registry.get("phone")?.unwrap(), updated);
        owner.deliver_push(&worker.client, &job).await?;
        assert!(
            requests.try_recv().is_err(),
            "same event reached a backend twice"
        );
        ws.close(None).await?;
        stop.send_replace(true);
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {
        r = verify => r,
        _ = axum::serve(endpoint, mock) => anyhow::bail!("mock stopped"),
        _ = axum::serve(owner_tcp, owner.routes(false)) => anyhow::bail!("owner stopped"),
        _ = axum::serve(peer_tcp, peer.routes(false)) => anyhow::bail!("gateway stopped"),
        _ = peer.sync_presence() => anyhow::bail!("presence stopped"),
    }
}

#[tokio::test]
async fn private_hooks_drive_the_background_relay_worker() -> Result<()> {
    let tmp = TempDir::new()?;
    let (stop, wait) = watch::channel(false);
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let config = NodeConfig {
        node_id: "node".into(),
        db_path: tmp.path().join("node/axon.db").to_string_lossy().into(),
        push_relay_url: format!("http://{}", endpoint.local_addr()?),
        push_relay_token: "test".into(),
        ..Default::default()
    };
    let (mesh, worker) = node(&tmp, config, "offline", "127.0.0.1:0", wait)?;
    let pane = WorkspaceTreeService::new(mesh.store.clone()).create_initial_window(
        "s",
        Some("test"),
        "w",
        "test",
        "p1",
        (80, 24),
    )?;
    let path = tmp.path().join("socket");
    let uds = tokio::net::UnixListener::bind(&path)?;
    let cli = reqwest::Client::builder().unix_socket(path).build()?;
    let hook = |payload: Value| {
        cli.post("http://localhost/internal/hook")
        .json(&json!({"provider":"claude","paneId":"p1","instanceId":pane.instance_id,"payload":payload})).send()
    };

    let (tx, mut deliveries) = mpsc::unbounded_channel();
    let relay = Router::new().route(
        "/v1/notify",
        post(move |Json(body): Json<Value>| async move {
            tx.send(body["notification"].clone()).unwrap();
            if body["notification"]["body"]
                .as_str()
                .unwrap()
                .contains("second")
            {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"reason":"BadDeviceToken"})),
                )
            } else {
                (StatusCode::OK, Json(json!({})))
            }
        }),
    );
    let verify = async {
        cli.post("http://localhost/v1/devices/apns")
            .json(&json!({"deviceId":"phone","apnsToken":"expired"}))
            .send()
            .await?
            .error_for_status()?;
        let approval = json!({"hook_event_name":"Notification","notification_type":"permission_prompt","permission_id":"perm"});
        hook(approval.clone()).await?.error_for_status()?;
        let rejected = hook(approval)
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(rejected["accepted"], false);
        hook(
            json!({"hook_event_name":"PreToolUse","tool_name":"AskUserQuestion","tool_use_id":"ask",
            "tool_input":{"questions":[{"question":"Mode?","options":["yes","no"]}]}}),
        )
        .await?
        .error_for_status()?;
        hook(json!({"hook_event_name":"Stop"}))
            .await?
            .error_for_status()?;
        let read = axon_dispatch::ReadStateService::new(mesh.store.clone());
        let rev = read.get(&pane.pane_key)?.done_rev;
        assert!(rev > 0);
        let mut errors = vec!["first", "second"];
        let mut previous = 0;
        for category in [
            "SILIGO_APPROVAL",
            "SILIGO_QUESTION",
            "SILIGO_TURN_DONE",
            "SILIGO_ERROR",
            "SILIGO_ERROR",
        ] {
            if category == "SILIGO_ERROR" && errors.len() == 2 {
                // The notice of the finished turn has waited for the reply.
                for error in errors.drain(..) {
                    hook(json!({"hook_event_name":"StopFailure","error":error}))
                        .await?
                        .error_for_status()?;
                    assert_eq!(read.get(&pane.pane_key)?.done_rev, rev);
                }
            }
            let n = deliveries.recv().await.unwrap();
            assert_eq!(n["category"], category);
            let seq = n["seq"].as_i64().unwrap();
            assert!(seq > previous);
            previous = seq;
            let event = &mesh.store.events_after(seq - 1, 1)?.events[0];
            assert_eq!(event.seq, seq);
            assert_eq!(event.event_type, n["event"]);
            assert_eq!(event.session_id.as_deref(), n["sessionId"].as_str());
            match category {
                "SILIGO_APPROVAL" => assert_eq!(n["permId"], "perm"),
                "SILIGO_QUESTION" => assert_eq!(n["askId"], "ask"),
                _ => {}
            }
        }
        let devices = DeviceService::new(mesh.store.clone());
        while !devices.get("phone")?.unwrap().apns_token.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
        stop.send_replace(true);
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {
        result = timeout(Duration::from_secs(10), verify) => result?,
        _ = axum::serve(uds, mesh.routes(true)) => anyhow::bail!("UDS stopped"),
        _ = axum::serve(endpoint, relay) => anyhow::bail!("relay stopped"),
        _ = mesh.collect_providers() => anyhow::bail!("watcher stopped"),
        _ = mesh.pushes(worker) => anyhow::bail!("push worker stopped"),
    }
}

#[tokio::test]
async fn claim_uses_devices_updated_while_first_batch_is_in_flight() -> Result<()> {
    let tmp = TempDir::new()?;
    let (_stop, wait) = watch::channel(false);
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let config = NodeConfig {
        node_id: "node".into(),
        push_relay_url: format!("http://{}", endpoint.local_addr()?),
        ..Default::default()
    };
    let (mesh, worker) = node(&tmp, config, "offline", "127.0.0.1:0", wait)?;
    let mut worker = worker.unwrap();
    let pane = WorkspaceTreeService::new(mesh.store.clone()).create_initial_window(
        "s",
        Some("test"),
        "w",
        "test",
        "p1",
        (80, 24),
    )?;
    let record = mesh
        .providers
        .new_session(&pane, axon_proto::v1::ProviderId::Claude)?;
    SessionService::new(mesh.store.clone()).upsert(&record)?;
    mesh.enqueue(&record, Notice::Done(1, mesh.store.cursor()?.seq));
    let job = worker.jobs.try_recv()?;
    let devices = DeviceService::new(mesh.store.clone());
    let register = |id: &str, token: &str, version| {
        let mut d = DeviceRecord {
            device_id: id.into(),
            apns_token: token.into(),
            updated_at: Utc::now(),
            ..Default::default()
        };
        d.field_versions.apns_token = version;
        devices.merge(&d)
    };
    for i in 0..10 {
        register(&format!("d{i}"), &format!("token{i}"), 1)?;
    }

    let (tx, mut requests) = mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let relay = Router::new().route(
        "/v1/notify",
        post(move |Json(body): Json<Value>| async move {
            let token = body["apnsToken"].as_str().unwrap();
            tx.send(token.to_owned()).unwrap();
            if token == "token0" {
                gate.notified().await;
            }
            if token == "replacement" {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"reason":"BadDeviceToken"})),
                )
            } else {
                (StatusCode::OK, Json(json!({})))
            }
        }),
    );
    let verify = async {
        let update = async {
            for _ in 0..8 {
                assert!(requests.recv().await.unwrap().starts_with("token"));
            }
            register("d8", "replacement", 2)?;
            devices.revoke("d9", 2, Utc::now())?;
            release.notify_one();
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(mesh.deliver_push(&worker.client, &job), update)?;
        assert_eq!(requests.try_recv()?, "replacement");
        assert!(requests.try_recv().is_err());
        assert!(devices.get("d8")?.unwrap().apns_token.is_empty());
        // Revoked destinations must not consume the dedup claim.
        register("d9", "returned", 3)?;
        mesh.deliver_push(&worker.client, &job).await?;
        assert_eq!(requests.try_recv()?, "returned");
        assert!(requests.try_recv().is_err());
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = timeout(Duration::from_secs(5), verify) => result?,
        _ = axum::serve(endpoint, relay) => anyhow::bail!("relay stopped"),
    }
}

#[tokio::test]
async fn stalled_peer_cannot_delay_healthy_presence_or_withdrawal() -> Result<()> {
    let tmp = TempDir::new()?;
    let (_stop, wait) = watch::channel(false);
    let healthy = TcpListener::bind("127.0.0.1:0").await?;
    let stalled = TcpListener::bind("127.0.0.1:0").await?;
    let public = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!(
        "ws://{}/v1/ws?token=token&device_id=phone",
        public.local_addr()?
    );
    let config = NodeConfig {
        node_id: "gateway".into(),
        cluster_secret: "test".into(),
        auth_token: "token".into(),
        ..Default::default()
    };
    let (mut mesh, _) = node(
        &tmp,
        config,
        "healthy",
        &healthy.local_addr()?.to_string(),
        wait,
    )?;
    Arc::get_mut(&mut mesh.0).unwrap().peers.insert(
        "stalled".into(),
        crate::PeerEntry {
            id: "stalled".into(),
            url: format!("http://{}", stalled.local_addr()?),
            quic_addr: String::new(),
        },
    );
    let (tx, mut snapshots) = mpsc::unbounded_channel();
    let receiver = Router::new().route(
        "/peer/v1/presence",
        post(move |Json(list): Json<Value>| async move {
            tx.send(list).unwrap();
            Json(json!({"ok":true}))
        }),
    );
    let verify = async {
        // Accept the first request but never respond to it.
        let (_socket, _) = stalled.accept().await?;
        assert_eq!(snapshots.recv().await, Some(json!([])));
        timeout(Duration::from_millis(750), async {
            let (mut ws, _) = tokio_tungstenite::connect_async(url).await?;
            assert_eq!(snapshots.recv().await, Some(json!(["phone"])));
            ws.close(None).await?;
            assert_eq!(snapshots.recv().await, Some(json!([])));
            Ok::<_, anyhow::Error>(())
        })
        .await?
    };
    tokio::select! {
        result = timeout(Duration::from_secs(5), verify) => result?,
        _ = axum::serve(healthy, receiver) => anyhow::bail!("receiver stopped"),
        _ = axum::serve(public, mesh.routes(false)) => anyhow::bail!("gateway stopped"),
        _ = mesh.sync_presence() => anyhow::bail!("presence stopped"),
    }
}

#[tokio::test]
async fn desktop_presence_suppresses_done_delays_waiting_and_syncs_across_peers() -> Result<()> {
    use axon_proto::v1::{
        ApprovalStatus, PendingApproval, PendingQuestion, QuestionStatus, SessionStatus,
    };

    let tmp = TempDir::new()?;
    let (stop, wait) = watch::channel(false);
    let (tx, mut requests) = mpsc::unbounded_channel();
    let mock = Router::new().fallback(post(move |uri: Uri, Json(body): Json<Value>| async move {
        tx.send((uri.path().to_owned(), body)).unwrap();
        (StatusCode::OK, Json(json!({})))
    }));
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", endpoint.local_addr()?);
    let owner_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let peer_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let a = owner_tcp.local_addr()?.to_string();
    let b = peer_tcp.local_addr()?.to_string();
    let key_path = tmp.path().join("push.p8");
    std::fs::write(
        &key_path,
        rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?.serialize_pem(),
    )?;
    let config = NodeConfig {
        node_id: "owner".into(),
        cluster_secret: "test".into(),
        auth_token: "token".into(),
        apns_key_path: key_path.to_string_lossy().into(),
        apns_key_id: "key".into(),
        apns_team_id: "team".into(),
        apns_bundle_id: "bundle".into(),
        apns_endpoint: base.clone(),
        bark_url: format!("{base}/bark"),
        ..Default::default()
    };
    let (owner, worker) = node(&tmp, config.clone(), "gateway", &b, wait.clone())?;
    owner.set_waiting_fallback_delay(Duration::from_millis(120));
    let (gateway, _) = node(
        &tmp,
        NodeConfig {
            node_id: "gateway".into(),
            ..config
        },
        "owner",
        &a,
        wait,
    )?;
    let mut worker = worker.unwrap();
    let tree = WorkspaceTreeService::new(owner.store.clone());
    let pane = tree.create_initial_window("s", Some("test"), "w", "test", "p1", (80, 24))?;
    let mut record = owner
        .providers
        .new_session(&pane, axon_proto::v1::ProviderId::Claude)?;
    record.session.status = SessionStatus::Waiting;
    let sessions = SessionService::new(owner.store.clone());
    sessions.upsert(&record)?;
    let session_id = record.session.id.clone();

    let client = reqwest::Client::builder().no_proxy().build()?;
    let verify = async {
        // Register two devices: default (muteWhenDesktopActive omitted -> true) and opt-out (false).
        client
            .post(format!("http://{a}/v1/devices/apns"))
            .bearer_auth("token")
            .json(&json!({"deviceId":"phone-muted","apnsToken":"tok-muted"}))
            .send()
            .await?
            .error_for_status()?;
        client
            .post(format!("http://{a}/v1/devices/apns"))
            .bearer_auth("token")
            .json(&json!({"deviceId":"phone-always","apnsToken":"tok-always","muteWhenDesktopActive":false}))
            .send()
            .await?
            .error_for_status()?;

        // 1. Activate desktop presence on gateway; verify it syncs to owner & emits presence.updated once.
        let cursor_before = owner.store.cursor()?.seq;
        let res: Value = client
            .post(format!("http://{b}/v1/presence"))
            .bearer_auth("token")
            .json(&json!({
                "clientId": "nekox-macos-1",
                "client": "nekox-macos",
                "hostId": "gateway",
                "active": true,
                "idleSec": 2,
                "ttlSec": 45
            }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(res["desktopActive"], true);
        assert_eq!(res["activeClients"], 1);

        let wait_presence_updated = |after_seq: i64, expected_active: bool| {
            let owner = owner.clone();
            async move {
                timeout(Duration::from_secs(3), async {
                    loop {
                        if owner.desktop_presence.is_active() == expected_active {
                            let events: Vec<_> = owner
                                .store
                                .events_after(after_seq, 50)?
                                .events
                                .into_iter()
                                .filter(|e| e.event_type == "presence.updated")
                                .collect();
                            if !events.is_empty() {
                                return Ok::<_, anyhow::Error>(events);
                            }
                        }
                        sleep(Duration::from_millis(15)).await;
                    }
                })
                .await?
            }
        };

        let presence_events = wait_presence_updated(cursor_before, true).await?;
        assert_eq!(presence_events.len(), 1);
        assert_eq!(presence_events[0].payload["desktopActive"], true);

        let owner_status: Value = client
            .get(format!("http://{a}/v1/presence"))
            .bearer_auth("token")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(owner_status["desktopActive"], true);
        assert_eq!(owner_status["activeClients"], 1);

        // Renewing does not emit a second presence.updated event.
        client
            .post(format!("http://{b}/v1/presence"))
            .bearer_auth("token")
            .json(&json!({"clientId":"nekox-macos-1","active":true,"ttlSec":45}))
            .send()
            .await?
            .error_for_status()?;
        sleep(Duration::from_millis(40)).await;
        let presence_events: Vec<_> = owner
            .store
            .events_after(cursor_before, 50)?
            .events
            .into_iter()
            .filter(|e| e.event_type == "presence.updated")
            .collect();
        assert_eq!(presence_events.len(), 1);
        assert_eq!(presence_events[0].payload["desktopActive"], true);

        // 2. Done push: suppressed for phone-muted and bark, delivered immediately to phone-always.
        owner.enqueue(&record, Notice::Done(1, owner.store.cursor()?.seq));
        let done_job = worker.jobs.try_recv()?;
        owner.deliver_push(&worker.client, &done_job).await?;
        let (path, _) = timeout(Duration::from_secs(1), requests.recv())
            .await?
            .unwrap();
        assert_eq!(path, "/3/device/tok-always");
        sleep(Duration::from_millis(30)).await;
        assert!(requests.try_recv().is_err());

        // 3. Waiting approval resolved before fallback delay: only phone-always gets it immediately;
        // phone-muted & bark are cancelled after delay.
        let approvals = ApprovalService::new(owner.store.clone());
        let a1 = PendingApproval {
            perm_id: "a1".into(),
            session_id: session_id.clone(),
            command: "echo hi".into(),
            summary: "bash".into(),
            description: String::new(),
            screen_tail: String::new(),
            status: ApprovalStatus::Pending,
            created_at: Utc::now(),
            resolved_at: None,
        };
        approvals.create(&record.run_id, &a1)?;
        owner.enqueue(&record, Notice::Approval("a1", owner.store.cursor()?.seq));
        let a1_job = worker.jobs.try_recv()?;
        owner.deliver_push(&worker.client, &a1_job).await?;
        let (path, _) = timeout(Duration::from_secs(1), requests.recv())
            .await?
            .unwrap();
        assert_eq!(path, "/3/device/tok-always");
        // Resolve a1 on desktop before the 120ms fallback fires.
        approvals.claim(&session_id, &record.run_id, "a1")?;
        approvals.resolve(&session_id, &record.run_id, "a1", ApprovalStatus::Approved)?;
        sleep(Duration::from_millis(180)).await;
        assert!(
            requests.try_recv().is_err(),
            "resolved approval must not trigger fallback push"
        );

        // 4. Waiting question STILL pending after fallback delay: phone-always gets it immediately,
        // then phone-muted & bark receive fallback pushes after ~120ms!
        let questions = QuestionService::new(owner.store.clone());
        let q1 = PendingQuestion {
            ask_id: "q1".into(),
            session_id: session_id.clone(),
            title: "Choose".into(),
            questions: vec![],
            status: QuestionStatus::Pending,
            answers: None,
            created_at: Utc::now(),
            resolved_at: None,
        };
        questions.create(&record.run_id, &q1)?;
        owner.enqueue(&record, Notice::Question("q1", owner.store.cursor()?.seq));
        let q1_job = worker.jobs.try_recv()?;
        let before_deliver = std::time::Instant::now();
        owner.deliver_push(&worker.client, &q1_job).await?;
        let (path, _) = timeout(Duration::from_secs(1), requests.recv())
            .await?
            .unwrap();
        assert_eq!(path, "/3/device/tok-always");
        // Not delivered to muted device immediately (before the 120ms fallback elapses).
        if before_deliver.elapsed() < Duration::from_millis(100) {
            assert!(requests.try_recv().is_err());
        }
        // Delivered to both phone-muted and bark once 120ms fallback elapses.
        let mut fallback_paths = vec![];
        for _ in 0..2 {
            let (p, _) = timeout(Duration::from_secs(1), requests.recv())
                .await?
                .unwrap();
            fallback_paths.push(p);
        }
        assert!(
            before_deliver.elapsed() >= Duration::from_millis(120),
            "fallback pushes must wait for the configured delay"
        );
        fallback_paths.sort();
        assert_eq!(fallback_paths, ["/3/device/tok-muted", "/bark"]);

        // 5. Revoke presence on gateway; owner transitions back to inactive and emits presence.updated.
        let cursor_before_revoke = owner.store.cursor()?.seq;
        client
            .post(format!("http://{b}/v1/presence"))
            .bearer_auth("token")
            .json(&json!({"clientId":"nekox-macos-1","active":false}))
            .send()
            .await?
            .error_for_status()?;
        let revoke_events = wait_presence_updated(cursor_before_revoke, false).await?;
        assert_eq!(revoke_events.len(), 1);
        assert_eq!(revoke_events[0].payload["desktopActive"], false);
        stop.send_replace(true);
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = timeout(Duration::from_secs(10), verify) => result??,
        _ = axum::serve(endpoint, mock) => anyhow::bail!("mock stopped"),
        _ = axum::serve(owner_tcp, owner.routes(false)) => anyhow::bail!("owner stopped"),
        _ = axum::serve(peer_tcp, gateway.routes(false)) => anyhow::bail!("gateway stopped"),
        _ = gateway.sync_desktop_presence() => anyhow::bail!("gateway desktop presence stopped"),
        _ = owner.sync_desktop_presence() => anyhow::bail!("owner desktop presence stopped"),
    }
    Ok(())
}

#[tokio::test]
async fn a_muted_device_gets_nothing_from_any_host() -> Result<()> {
    use axon_proto::v1::{PendingQuestion, QuestionStatus};

    let tmp = TempDir::new()?;
    let (stop, wait) = watch::channel(false);
    let (tx, mut requests) = mpsc::unbounded_channel();
    let mock = Router::new().fallback(post(move |uri: Uri, Json(body): Json<Value>| async move {
        let target = if uri.path() == "/v1/notify" {
            body["apnsToken"]
                .as_str()
                .or(body["liveActivityToken"].as_str())
                .unwrap()
                .to_owned()
        } else {
            uri.path().to_owned()
        };
        // Also the answer of a host that does not know the switch.
        if !target.starts_with("/peer/") {
            tx.send(target).unwrap();
        }
        Json(json!({"ok":true}))
    }));
    let endpoint = TcpListener::bind("127.0.0.1:0").await?;
    let owner_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let gateway_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let mixed_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let e = endpoint.local_addr()?.to_string();
    let a = owner_tcp.local_addr()?.to_string();
    let b = gateway_tcp.local_addr()?.to_string();
    let c = mixed_tcp.local_addr()?.to_string();
    let config = |id: &str| NodeConfig {
        node_id: id.into(),
        cluster_secret: "test".into(),
        auth_token: "token".into(),
        push_relay_url: format!("http://{e}"),
        bark_url: format!("http://{e}/bark"),
        ..Default::default()
    };
    let (owner, worker) = node(&tmp, config("owner"), "gateway", &b, wait.clone())?;
    owner.set_waiting_fallback_delay(Duration::from_millis(200));
    let (gateway, _) = node(&tmp, config("gateway"), "owner", &a, wait.clone())?;
    let (mixed, _) = node(&tmp, config("mixed"), "old", &e, wait)?;
    let mut worker = worker.unwrap();
    let pane = WorkspaceTreeService::new(owner.store.clone()).create_initial_window(
        "s",
        Some("test"),
        "w",
        "test",
        "p1",
        (80, 24),
    )?;
    let mut record = owner
        .providers
        .new_session(&pane, axon_proto::v1::ProviderId::Claude)?;
    record.session.status = SessionStatus::Waiting;
    SessionService::new(owner.store.clone()).upsert(&record)?;
    let id = record.session.id.clone();
    let client = reqwest::Client::builder().no_proxy().build()?;
    let call = |host: &str, path: &str, body: Value| {
        let request = client
            .post(format!("http://{host}/v1/{path}"))
            .bearer_auth("token")
            .json(&body);
        async move {
            Ok::<Value, anyhow::Error>(request.send().await?.error_for_status()?.json().await?)
        }
    };
    let mut rev = 0;
    let mut deliver = async |owner: &Mesh, worker: &mut Worker| -> Result<Vec<String>> {
        rev += 1;
        owner.enqueue(&record, Notice::Done(rev, 1));
        let job = worker.jobs.try_recv()?;
        owner.deliver_push(&worker.client, &job).await?;
        let mut sent = vec![];
        while let Ok(target) = requests.try_recv() {
            sent.push(target);
        }
        sent.sort();
        Ok(sent)
    };
    let verify = async {
        let phone = json!({"deviceId":"phone","apnsToken":"phone","liveActivityToken":"island","sessionId":id});
        let reply = call(&a, "devices/apns", phone).await?;
        assert_eq!(reply["muted"], false);
        assert_eq!(reply["mutedHosts"], json!([]));
        assert_eq!(
            deliver(&owner, &mut worker).await?,
            ["/bark", "island", "phone"]
        );

        // The reply names a host only once that host keeps the device quiet.
        let reply = call(&b, "devices/apns", json!({"deviceId":"phone","muted":true})).await?;
        assert_eq!(reply["muted"], true);
        assert_eq!(reply["mutedHosts"], json!(["owner", "gateway"]));
        let stored = DeviceService::new(owner.store.clone())
            .get("phone")?
            .unwrap();
        assert!(stored.is_muted());
        assert_eq!(stored.apns_token, "phone");
        assert!(deliver(&owner, &mut worker).await?.is_empty());

        // A registration without the field, as of an older app, keeps it.
        let reply = call(
            &a,
            "devices/apns",
            json!({"deviceId":"phone","environment":"production"}),
        )
        .await?;
        assert_eq!(reply["muted"], true);
        assert!(deliver(&owner, &mut worker).await?.is_empty());

        // Another device is not affected, and Bark may be its fallback.
        call(
            &a,
            "devices/apns",
            json!({"deviceId":"tablet","apnsToken":"tablet"}),
        )
        .await?;
        assert_eq!(deliver(&owner, &mut worker).await?, ["/bark", "tablet"]);
        // Unless the muted device is the one that uses Bark.
        call(
            &a,
            "devices/apns",
            json!({"deviceId":"phone","barkUrl":format!("http://{e}/bark/")}),
        )
        .await?;
        assert_eq!(deliver(&owner, &mut worker).await?, ["tablet"]);

        call(
            &a,
            "devices/apns",
            json!({"deviceId":"phone","muted":false}),
        )
        .await?;
        assert_eq!(
            deliver(&owner, &mut worker).await?,
            ["/bark", "island", "phone", "tablet"]
        );

        // The switch off also reaches the other hosts.
        call(&b, "devices/apns", json!({"deviceId":"phone","muted":true})).await?;
        let reply = call(
            &b,
            "devices/apns",
            json!({"deviceId":"phone","muted":false}),
        )
        .await?;
        assert_eq!(reply["mutedHosts"], json!([]));
        let registry = DeviceService::new(owner.store.clone());
        while registry.get("phone")?.unwrap().is_muted() {
            sleep(Duration::from_millis(10)).await;
        }

        // A host that missed the switch gets it as soon as it reports back.
        let missed = registry.get("phone")?.unwrap();
        DeviceService::new(gateway.store.clone()).merge(&DeviceRecord {
            muted: Some(true),
            field_versions: axon_proto::v1::DeviceFieldVersions {
                muted: missed.field_versions.muted + 1,
                ..Default::default()
            },
            ..missed
        })?;
        devices::repair(&owner, "gateway").await?;
        while !registry.get("phone")?.unwrap().is_muted() {
            sleep(Duration::from_millis(10)).await;
        }

        // A revoked registration takes the mute with it.
        let reply = call(
            &b,
            "devices/apns",
            json!({"deviceId":"phone","revoked":true}),
        )
        .await?;
        assert_eq!(reply["muted"], false);
        let phone = json!({"deviceId":"phone","apnsToken":"phone","liveActivityToken":"island","sessionId":id});
        call(&b, "devices/apns", phone).await?;
        while registry.get("phone")?.unwrap().apns_token.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }

        // A host that did not confirm is not in the list.
        let reply = call(&c, "devices/apns", json!({"deviceId":"phone","muted":true})).await?;
        assert_eq!(reply["muted"], true);
        assert_eq!(reply["mutedHosts"], json!(["mixed"]));
        Ok::<_, anyhow::Error>(())
    };
    let served = async {
        tokio::select! {
            r = axum::serve(endpoint, mock) => r,
            r = axum::serve(owner_tcp, owner.routes(false)) => r,
            r = axum::serve(gateway_tcp, gateway.routes(false)) => r,
            r = axum::serve(mixed_tcp, mixed.routes(false)) => r,
        }
    };
    tokio::pin!(served);
    tokio::select! {
        result = timeout(Duration::from_secs(10), verify) => result??,
        _ = &mut served => anyhow::bail!("server stopped"),
    }

    // Muted while the fallback of a question waits for the desktop.
    let verify = async {
        call(
            &a,
            "presence",
            json!({"clientId":"mac","active":true,"ttlSec":45}),
        )
        .await?;
        let questions = QuestionService::new(owner.store.clone());
        for (ask, muted) in [("q1", true), ("q2", false)] {
            questions.create(
                &record.run_id,
                &PendingQuestion {
                    ask_id: ask.into(),
                    session_id: id.clone(),
                    title: "Choose".into(),
                    questions: vec![],
                    status: QuestionStatus::Pending,
                    answers: None,
                    created_at: Utc::now(),
                    resolved_at: None,
                },
            )?;
            for device in ["phone", "tablet"] {
                call(&a, "devices/apns", json!({"deviceId":device,"muted":false})).await?;
            }
            owner.enqueue(&record, Notice::Question(ask, 1));
            let job = worker.jobs.try_recv()?;
            owner.deliver_push(&worker.client, &job).await?;
            for device in ["phone", "tablet"] {
                call(&a, "devices/apns", json!({"deviceId":device,"muted":muted})).await?;
            }
            sleep(Duration::from_millis(500)).await;
            let mut sent = vec![];
            while let Ok(target) = requests.try_recv() {
                sent.push(target);
            }
            sent.sort();
            if muted {
                assert!(sent.is_empty(), "{sent:?}");
            } else {
                assert_eq!(sent, ["/bark", "island", "phone", "tablet"]);
            }
        }
        stop.send_replace(true);
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        result = timeout(Duration::from_secs(10), verify) => result?,
        _ = &mut served => anyhow::bail!("server stopped"),
    }
}

#[tokio::test]
async fn an_agent_of_another_agent_pushes_only_what_it_needs_from_the_user() -> Result<()> {
    let tmp = TempDir::new()?;
    let (_stop, wait) = watch::channel(false);
    let config = NodeConfig {
        node_id: "node".into(),
        ..Default::default()
    };
    let (mesh, _) = node(&tmp, config, "offline", "127.0.0.1:0", wait)?;
    let tree = WorkspaceTreeService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let metas = ReadStateService::new(mesh.store.clone());
    let agent = |name: &str| -> Result<SessionRecord> {
        let pane = tree.create_initial_window(
            &format!("s-{name}"),
            Some(name),
            &format!("w-{name}"),
            name,
            &format!("p-{name}"),
            (80, 24),
        )?;
        let record = mesh
            .providers
            .new_session(&pane, axon_proto::v1::ProviderId::Claude)?;
        sessions.upsert(&record)?;
        Ok(record)
    };
    let opened_by = |record: &SessionRecord, parent: &str| -> Result<()> {
        metas.set_initial_meta(&record.pane_key.parse()?, None, Some(parent.parse()?))?;
        Ok(())
    };
    let pushes = async |record: &SessionRecord, kind: PushKind| -> Result<bool> {
        let job = Job {
            queued_at: tokio::time::Instant::now(),
            key: uuid::Uuid::new_v4().to_string(),
            run: record.run_id.clone(),
            kind,
            notification: Notification {
                session_id: record.session.id.clone(),
                ..Default::default()
            },
            live: Default::default(),
            words: None,
            wait: None,
            status: record.session.status,
            turn: (0, 0),
            has_waited: false,
            again: None,
        };
        Ok(mesh
            .reserve(&job, None, false, |_, _| Ok(Some(())))
            .await?
            .is_some())
    };

    let mut lead = agent("lead")?;
    let lane = agent("lane")?;
    opened_by(&lane, &lead.pane_key)?;
    assert!(pushes(&lead, PushKind::Done).await?);
    for kind in [PushKind::Done, PushKind::Error, PushKind::Message] {
        assert!(!pushes(&lane, kind).await?);
    }
    assert!(pushes(&lane, PushKind::Approval("a".into())).await?);
    assert!(pushes(&lane, PushKind::Question("q".into())).await?);

    // A lead that sleeps does not hear of it, so the user has to.
    let sleep = axon_dispatch::SleepService::new(mesh.store.clone());
    let pane = tree.snapshot()?.pane_instances.into_iter();
    let pane = pane
        .into_iter()
        .find(|p| p.pane_key.to_string() == lead.pane_key);
    let pane = anyhow::Context::context(pane, "no lead")?;
    tree.mark_live(&axon_proto::v2::ShimHandshake {
        min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
        max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION,
        boot_id: axon_mux::boot_id(),
        pane_id: "p-lead".into(),
        instance_id: pane.instance_id.clone(),
        child_pid: 1234,
        child_start_time: 1,
        control_gen: 1,
        output_offset: 0,
    })?;
    lead.native_session_id = "talk".into();
    lead.state_known = true;
    sessions.upsert(&lead)?;
    let bed = axon_dispatch::sleep::Bedtime {
        pane: pane.clone(),
        session_id: lead.session.id.clone(),
        run_id: lead.run_id.clone(),
        launch: Default::default(),
        cwd: "/w".into(),
        screen: String::new(),
        cols: 80,
        rows: 24,
    };
    let asked = axon_dispatch::sleep::Wish::Asked;
    let slept = sleep.begin(&bed, 1, asked)?;
    assert!(slept.is_ok(), "{slept:?}");
    for kind in [PushKind::Done, PushKind::Error] {
        assert!(pushes(&lane, kind).await?);
    }
    sleep.stay(&pane.pane_key, &pane.instance_id)?;
    assert!(!pushes(&lane, PushKind::Done).await?);

    // From a shell that the lead opened, on another host, and for a headless one.
    let shell = tree.create_initial_window("s-sh", Some("sh"), "w-sh", "sh", "p-sh", (80, 24))?;
    metas.set_initial_meta(&shell.pane_key, None, Some(lead.pane_key.parse()?))?;
    let nested = agent("nested")?;
    opened_by(&nested, &shell.pane_key.to_string())?;
    let remote = agent("remote")?;
    opened_by(&remote, "offline:p-lead")?;
    let helper = agent("helper")?;
    opened_by(&helper, "node:w-0123456789abcdef")?;
    for record in [&nested, &remote, &helper] {
        assert!(
            !pushes(record, PushKind::Done).await?,
            "{}",
            record.pane_key
        );
    }

    // The user's own shell.
    let shell = tree.create_initial_window("s-my", Some("my"), "w-my", "my", "p-my", (80, 24))?;
    let own = agent("own")?;
    opened_by(&own, &shell.pane_key.to_string())?;
    assert!(pushes(&own, PushKind::Done).await?);

    lead.active = false;
    sessions.upsert(&lead)?;
    assert!(
        pushes(&lane, PushKind::Done).await?,
        "nobody else hears of it"
    );
    Ok(())
}

/// Nobody else tells that a message was not delivered: not the app that is open, and its
/// agent is not there any more. One that is muted stays so.
#[tokio::test]
async fn a_message_that_was_not_delivered_is_told() -> Result<()> {
    let f = crate::agent_fixture::AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    let mesh = &f.mesh;
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = sessions.by_pane(&f.pane.pane_key.to_string())?.unwrap();
    let reaches = async |record: &SessionRecord, kind: PushKind, key: &str| {
        let job = Job {
            queued_at: tokio::time::Instant::now(),
            key: key.into(),
            run: record.run_id.clone(),
            kind,
            notification: Notification {
                session_id: record.session.id.clone(),
                ..Default::default()
            },
            live: Default::default(),
            words: None,
            wait: None,
            status: record.session.status,
            turn: (0, 0),
            has_waited: false,
            again: None,
        };
        let sent = mesh.reserve(&job, Some("phone"), false, |_, _| Ok(Some(())));
        anyhow::Ok(sent.await?.is_some())
    };
    let (_feed, _phone) = crate::events::subscribe(mesh, "phone".into(), None).await?;
    assert!(mesh.presence.active(Some("phone")));
    record.active = false;
    sessions.upsert(&record)?;
    assert!(!reaches(&record, PushKind::Message, "a").await?);
    assert!(reaches(&record, PushKind::Lost, "b").await?);
    // Once.
    assert!(!reaches(&record, PushKind::Lost, "b").await?);
    record.session.muted = true;
    sessions.upsert(&record)?;
    assert!(!reaches(&record, PushKind::Lost, "c").await?);
    Ok(())
}
