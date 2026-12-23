use super::client::{Session, dial};
use super::*;
use crate::{ChannelService, NativePtyBackend, PeerEntry, Store, WorkspaceTreeService};
use axon_mux::{Mux, ShimConfig, SpawnRequest};
use axon_proto::term_frame::{StreamStatus, Subscribe};
use quinn::ConnectionError;
use rcgen::{CertifiedKey, KeyPair, generate_simple_self_signed};
use std::{env, fs, path::Path, process::Stdio};
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    process::Child,
    sync::watch,
    time::{Instant, sleep},
};
use url::Url;

#[test]
fn stream_ids_follow_open_order_even_when_subscribes_arrive_out_of_order() {
    let tabs = Arc::new(Mutex::new(Tabs::default()));
    let subscribe = |id, pane| TermFrame {
        flags: 0,
        stream_id: id,
        payload: Payload::Subscribe(sub(pane)),
    };
    let mut one = Slot::new(tabs.clone(), 1);
    let mut two = Slot::new(tabs.clone(), 2);
    let mut three = Slot::new(tabs.clone(), 3);
    three.bind(&subscribe(15, "owner:c")).unwrap();
    one.bind(&subscribe(5, "owner:a")).unwrap();
    assert_eq!(
        two.bind(&subscribe(15, "owner:b")),
        Err("invalid_stream_id")
    );
    assert_eq!(
        Slot::new(tabs.clone(), 4).bind(&subscribe(16, "owner:a")),
        Err("duplicate_pane")
    );
    drop(one);
    assert_eq!(
        Slot::new(tabs.clone(), 5).bind(&subscribe(16, "owner:a")),
        Err("invalid_stream_id")
    );
    Slot::new(tabs, 6).bind(&subscribe(17, "owner:a")).unwrap();
}

#[test]
fn loopback() -> Result<()> {
    isolated("loopback", exercise())
}

#[test]
fn dial_skips_unresponsive_address() -> Result<()> {
    isolated("dial_skips_unresponsive_address", async {
        let dir = TempDir::new()?;
        let identity = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
        fs::write(env::var("AXON_TLS_CA_FILE")?, identity.cert.pem())?;
        replace(dir.path(), &identity)?;
        let config = node_config(dir.path());
        let server = Server::bind(&config, tls::acceptor(&config)?.as_ref())
            .await?
            .unwrap();
        let target = server.endpoint.local_addr()?;
        // Prefer a blackholed IPv6 socket, with IPv4 for IPv6-disabled hosts.
        let blocked = UdpSocket::bind("[::1]:0").or_else(|_| UdpSocket::bind("127.0.0.1:0"))?;
        blocked.set_nonblocking(true)?;
        let candidates = [blocked.local_addr()?, target];
        let url = Url::parse("wss://127.0.0.1/v1/ws/term")?;
        let accept =
            async { Ok::<_, anyhow::Error>(server.endpoint.accept().await.unwrap().await?) };
        let (conn, _peer) = timeout(client::DIAL, async {
            tokio::try_join!(dial(&candidates[..], &url), accept)
        })
        .await??;
        assert!(blocked.recv_from(&mut [0; 1200])?.0 > 0);
        assert_eq!(conn.remote_address(), target);
        assert_eq!(cert(&conn)[0], *identity.cert.der());
        Ok(())
    })
}

fn isolated(name: &str, run: impl Future<Output = Result<()>>) -> Result<()> {
    // Isolate trust roots, shim children and all state from other tests.
    if env::var_os("AXON_QUIC_CHILD").is_some() {
        return tokio::runtime::Runtime::new()?
            .block_on(async { timeout(Duration::from_secs(30), run).await? });
    }
    let tmp = TempDir::new()?;
    let status = std::process::Command::new(env::current_exe()?)
        .args(["--exact", &format!("quic::tests::{name}"), "--nocapture"])
        .env("HOME", tmp.path())
        .env("AXON_QUIC_CHILD", "1")
        .env("AXON_TLS_CA_FILE", tmp.path().join("roots.pem"))
        .status()?;
    ensure!(
        status.success() && tmp.path().join("roots.pem").exists(),
        "QUIC test child failed"
    );
    Ok(())
}

#[test]
fn shim_child() -> Result<()> {
    if let Ok(config) = env::var("AXON_QUIC_SHIM") {
        axon_mux::run_shim(serde_json::from_str(&config)?)?;
    }
    Ok(())
}

fn replace(dir: &Path, identity: &CertifiedKey<KeyPair>) -> Result<()> {
    for (name, pem) in [
        ("cert", identity.cert.pem()),
        ("key", identity.signing_key.serialize_pem()),
    ] {
        fs::write(dir.join("tmp"), pem)?;
        fs::rename(dir.join("tmp"), dir.join(name))?;
    }
    Ok(())
}

async fn pane(m: &Mesh, dir: &Path, id: &str, script: &str) -> Result<Child> {
    let tree = WorkspaceTreeService::new(m.store.clone());
    let launch = tree.create_initial_window(id, Some(id), id, id, id, (80, 24))?;
    let mut request = SpawnRequest::new(
        id,
        vec![
            "/bin/sh".into(),
            "-c".into(),
            format!("stty raw -echo; printf READY; {script}"),
        ],
    );
    request.instance_id = launch.instance_id;
    request.cwd = Some(dir.into());
    let cfg = ShimConfig {
        node_id: "owner".into(),
        runtime_dir: dir.join("s"),
        axon_sock: dir.join("sock"),
        request,
        ring_bytes: 8 << 20,
    };
    let mut child = tokio::process::Command::new(env::current_exe()?)
        .args(["--exact", "quic::tests::shim_child"])
        .env("AXON_QUIC_SHIM", serde_json::to_string(&cfg)?)
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    loop {
        ensure!(child.try_wait()?.is_none(), "shim died during startup");
        if let Some(h) = m
            .mux
            .reconcile_shims()
            .await?
            .live
            .into_iter()
            .find(|h| h.pane_id == id)
            && m.mux.peek_capture(id, 128, false).await?.contains("READY")
        {
            tree.mark_live(&h)?;
            return Ok(child);
        }
        sleep(Duration::from_millis(10)).await;
    }
}

fn sub(key: &str) -> Subscribe {
    Subscribe {
        pane_key: key.parse().unwrap(),
        cols: 80,
        rows: 24,
        is_owner: true,
    }
}

async fn hydrated(tab: &mut TermTab) -> Result<(u64, u16, u16)> {
    let f = tab.recv().await?;
    let Payload::StreamState(state) = f.payload else {
        anyhow::bail!("missing ACK: {f:?}")
    };
    ensure!(
        state.state == StreamStatus::Connected && state.lease_granted == Some(true),
        "missing lease: {state:?}"
    );
    let Payload::HydrateSnapshot { cols, rows, .. } = tab.recv().await?.payload else {
        anyhow::bail!("missing snapshot")
    };
    Ok((
        state.lease_gen.context("missing lease generation")?,
        cols,
        rows,
    ))
}

async fn echo(tab: &mut TermTab, b: u8) -> Result<()> {
    tab.send(Payload::Input(vec![b])).await?;
    let f = tab.recv().await?;
    ensure!(
        matches!(f.payload,Payload::Output(ref bytes) if bytes==&[b]),
        "bad echo: {f:?}"
    );
    Ok(())
}

fn cert(conn: &Connection) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    *conn.peer_identity().unwrap().downcast().unwrap()
}

async fn security(m: &Mesh, addr: &str, url: &Url) -> Result<()> {
    let peer = |nonce: &str| {
        let timestamp = Utc::now().timestamp().to_string();
        let msg = canonical_peer_message(
            "v1",
            "stream",
            "edge",
            "owner",
            "GET",
            "/peer/v1/quic/term",
            &sha256_hex([]),
            &timestamp,
            nonce,
        );
        Auth::Peer {
            node: "edge".into(),
            timestamp,
            nonce: nonce.into(),
            signature: compute_hmac("secret", msg),
            zstd: true,
        }
    };
    let mut bad = peer("wrong");
    if let Auth::Peer { signature, .. } = &mut bad {
        *signature = compute_hmac("wrong", "bad");
    }
    let signed = peer("unique");
    let replay = serde_json::from_value(serde_json::to_value(&signed)?)?;
    let authenticated = Session::connect(addr, url, signed).await?;
    let mut link = authenticated.open().await?;
    link.send(&TermFrame {
        flags: 0,
        stream_id: 1,
        payload: Payload::Subscribe(sub("edge:other")),
    })
    .await?;
    assert!(
        matches!(link.next().await?.unwrap().payload,Payload::Error(e) if e.code=="wrong_owner")
    );
    for msg in [
        Auth::Client {
            token: "bad".into(),
            zstd: false,
        },
        bad,
        replay,
    ] {
        let conn = dial(addr, url).await?;
        let (mut tx, _) = conn.open_bi().await?;
        write_json(&mut tx, &msg).await?;
        assert!(matches!(
            conn.closed().await,
            ConnectionError::ApplicationClosed(_)
        ));
    }
    let conn = dial(addr, url).await?;
    let (mut tx, _) = conn.open_bi().await?;
    assert!(
        timeout(Duration::from_millis(30), conn.open_bi())
            .await
            .is_err()
    );
    tx.write_all(
        &TermFrame {
            flags: 0,
            stream_id: 1,
            payload: Payload::Subscribe(sub("owner:a")),
        }
        .encode()?,
    )
    .await?;
    assert!(matches!(
        conn.closed().await,
        ConnectionError::ApplicationClosed(_)
    ));
    assert!(m.attachments.lock().unwrap().is_empty());
    Ok(())
}

async fn rejected_subscriptions(client: &mut QuicTermClient) -> Result<()> {
    // Tab 1 already owns owner:a. Duplicate subscription must not transition
    // through Reconnecting or secretly create a new WebSocket.
    let mut duplicate = client.open_tab(2, sub("owner:a")).await?;
    assert!(duplicate.is_quic());
    let rejection = duplicate.recv().await?;
    assert_eq!((rejection.stream_id, rejection.flags), (2, 0));
    assert!(matches!(rejection.payload, Payload::Error(e) if e.code == "duplicate_pane"));
    assert!(duplicate.recv().await.is_err());

    // Bypass the client's ID/Subscribe checks for the other two wire errors.
    let session = client.session.as_ref().unwrap();
    for (id, payload, code) in [
        (1, Payload::Subscribe(sub("owner:b")), "invalid_stream_id"),
        (3, Payload::Pause, "unexpected_frame"),
    ] {
        let mut link = session.open().await?;
        link.send(&TermFrame {
            stream_id: id,
            flags: 0,
            payload,
        })
        .await?;
        let reply = link.next().await?.context("missing rejection")?;
        assert_eq!((reply.stream_id, reply.flags), (id, 0));
        assert!(matches!(reply.payload, Payload::Error(e) if e.code == code));
    }
    assert!(client.is_quic());
    Ok(())
}

async fn pause(tab: &mut TermTab) -> Result<()> {
    tab.send(Payload::Pause).await?;
    assert!(
        matches!(tab.recv().await?.payload, Payload::StreamState(s) if s.lease_granted == Some(false))
    );
    Ok(())
}

async fn paused_fallback(udp: &str, url: &Url, other_owner: bool) -> Result<()> {
    let mut client = connect_prefer_quic(udp, url.as_str(), "token", true).await?;
    let mut background = client.open_tab(1, sub("owner:b")).await?;
    assert!(background.is_quic());
    let (mut generation, _, _) = hydrated(&mut background).await?;
    pause(&mut background).await?;
    let mut active = if other_owner {
        let mut other = connect_prefer_quic("", url.as_str(), "token", false).await?;
        let mut tab = other.open_tab(1, sub("owner:b")).await?;
        generation = hydrated(&mut tab).await?.0;
        Some(tab)
    } else {
        None
    };
    client
        .session
        .as_ref()
        .unwrap()
        .conn
        .close(0u32.into(), b"paused disconnect");
    assert!(
        matches!(background.recv().await?.payload, Payload::StreamState(s) if s.state == StreamStatus::Reconnecting)
    );
    // Subscribe and Pause both acknowledge without a lease. The shim can
    // deliver the observer snapshot between the two acknowledgements.
    let mut acks = 0;
    while acks < 2 {
        match background.recv().await?.payload {
            Payload::StreamState(s)
                if s.state == StreamStatus::Connected && s.lease_granted == Some(false) =>
            {
                acks += 1
            }
            Payload::HydrateSnapshot { .. } => {}
            other => anyhow::bail!("unexpected paused fallback frame: {other:?}"),
        }
    }
    assert!(!background.is_quic());
    assert!(background.send(Payload::Input(vec![b'Z'])).await.is_err());
    if let Some(tab) = &mut active {
        echo(tab, b'B').await?;
        pause(tab).await?;
    }
    background.send(Payload::Resume).await?;
    assert!(background.send(Payload::Input(vec![b'Z'])).await.is_err());
    // When no other client held the lease, even a transient acquisition by
    // the background tab would increment the shim generation an extra time.
    assert_eq!(hydrated(&mut background).await?, (generation + 1, 80, 24));
    echo(&mut background, b'A').await?;
    pause(&mut background).await?;
    Ok(())
}

async fn stress(m: &Mesh, client: &mut QuicTermClient, len: u64) -> Result<TermTab> {
    let mut a = client.open_tab(1, sub("owner:a")).await?;
    let mut b = client.open_tab(2, sub("owner:b")).await?;
    assert!(a.is_quic() && b.is_quic());
    hydrated(&mut a).await?;
    hydrated(&mut b).await?;
    a.send(Payload::Input(b"go\n".to_vec())).await?;
    assert!(matches!(a.recv().await?.payload, Payload::Output(_)));
    // Stop reading A until the PTY has written the entire log. This exceeds
    // its receive window many times over, while B continuously types.
    let mut samples = vec![];
    let mut offsets = vec![];
    loop {
        let start = Instant::now();
        echo(&mut b, b'X').await?;
        samples.push(start.elapsed());
        sleep(Duration::from_millis(5)).await;
        let h = m
            .mux
            .reconcile_shims()
            .await?
            .live
            .into_iter()
            .find(|h| h.pane_id == "a")
            .unwrap();
        offsets.push(h.output_offset);
        if h.output_offset >= len && samples.len() >= 16 {
            break;
        }
    }
    samples.sort();
    eprintln!(
        "A PTY output={} bytes, A receive window=262144, B n={} p50={:?} p95={:?} max={:?}",
        offsets.last().unwrap(),
        samples.len(),
        samples[samples.len() / 2],
        samples[samples.len() * 95 / 100],
        samples.last().unwrap()
    );
    assert!(offsets[0] < len);
    assert!(samples.last().unwrap() < &Duration::from_millis(250));
    let mut drained = 0;
    while drained < 256 * 1024 {
        match a.recv().await?.payload {
            Payload::Output(data) => drained += data.len(),
            Payload::HydrateSnapshot { .. } => continue,
            _ => anyhow::bail!("background tab failed"),
        }
    }
    b.send(Payload::Pause).await?;
    assert!(
        matches!(b.recv().await?.payload,Payload::StreamState(s) if s.lease_granted==Some(false))
    );
    assert!(b.send(Payload::Input(vec![0])).await.is_err());
    b.send(Payload::Resume).await?;
    hydrated(&mut b).await?;
    Ok(b)
}

async fn one_hop(owner: &Mesh, udp: &str) -> Result<()> {
    let tmp = TempDir::new()?;
    let config = NodeConfig {
        node_id: "edge".into(),
        ..owner.config.clone()
    };
    let acceptor = tls::acceptor(&config)?;
    let server = Server::bind(&config, acceptor.as_ref()).await?.unwrap();
    let gateway = server.endpoint.local_addr()?.to_string();
    let store = Store::open(tmp.path().join("edge.db"), "edge")?;
    let channels = ChannelService::new(store.clone(), &[])?;
    let mux = NativePtyBackend::new(
        "edge",
        tmp.path().join("s"),
        tmp.path().join("sock"),
        "unused",
    )?;
    // No TCP listener at this address. Successful input requires both QUIC
    // legs, including production outbound peer signing and owner validation.
    let peer = PeerEntry {
        id: "owner".into(),
        url: "https://127.0.0.1:0".into(),
        quic_addr: udp.into(),
    };
    let (stop, wait) = watch::channel(false);
    let (mesh, _) = Mesh::new(
        config,
        [(peer.id.clone(), peer)].into(),
        store,
        channels,
        mux,
        wait,
        None,
    )?;
    let task = tokio::spawn(serve(Some(server), mesh));
    let mut client =
        connect_prefer_quic(&gateway, "wss://127.0.0.1:0/v1/ws/term", "token", true).await?;
    let mut tab = client.open_tab(9, sub("owner:b")).await?;
    hydrated(&mut tab).await?;
    echo(&mut tab, b'P').await?;
    stop.send_replace(true);
    task.await??;
    Ok(())
}

fn node_config(root: &Path) -> NodeConfig {
    NodeConfig {
        node_id: "owner".into(),
        quic_listen: "127.0.0.1:0".into(),
        tls_cert: root.join("cert").display().to_string(),
        tls_key: root.join("key").display().to_string(),
        auth_token: "token".into(),
        cluster_secret: "secret".into(),
        ..Default::default()
    }
}

async fn exercise() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("wss://{}/v1/ws/term", tcp.local_addr()?))?;
    let first = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let second = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    fs::write(
        env::var("AXON_TLS_CA_FILE")?,
        first.cert.pem() + &second.cert.pem(),
    )?;
    replace(root, &first)?;
    let config = NodeConfig {
        listen: tcp.local_addr()?.to_string(),
        ..node_config(root)
    };
    let acceptor = tls::acceptor(&config)?.unwrap();
    let tls = server_tls(&acceptor)?;
    assert_eq!(tls.max_early_data_size, 0);
    assert_eq!(tls.send_tls13_tickets, 0);
    let server = Server::bind(&config, Some(&acceptor)).await?.unwrap();
    let udp = server.endpoint.local_addr()?.to_string();
    let (stop, wait) = watch::channel(false);
    let store = Store::open(root.join("store"), "owner")?;
    let channels = ChannelService::new(store.clone(), &[])?;
    let mux = NativePtyBackend::new("owner", root.join("s"), root.join("sock"), "unused")?;
    let peer = PeerEntry {
        id: "edge".into(),
        url: "https://127.0.0.1".into(),
        quic_addr: String::new(),
    };
    let (mesh, _) = Mesh::new(
        config,
        [(peer.id.clone(), peer)].into(),
        store,
        channels,
        mux,
        wait,
        None,
    )?;
    let log = b"abcdefghij log line\r\n".repeat(1_600);
    fs::write(root.join("log"), &log)?;
    let mut a = pane(&mesh, root, "a", "read trigger; i=0; while [ $i -lt 128 ]; do cat log; sleep 0.01; i=$((i+1)); done; exec cat").await?;
    let mut b = pane(&mesh, root, "b", "exec cat").await?;
    let listener = tls::TlsListener::new(tcp, acceptor);
    let ws = tokio::spawn(axum::serve(listener, mesh.routes(false)).into_future());
    let task = tokio::spawn(serve(Some(server), mesh.clone()));

    let silent = dial(&udp, &url).await?;
    let auth_started = Instant::now();
    security(&mesh, &udp, &url).await?;
    for other_owner in [true, false] {
        timeout(HANDSHAKE, paused_fallback(&udp, &url, other_owner)).await??;
    }
    let mut client = connect_prefer_quic(&udp, url.as_str(), "token", false).await?;
    assert!(client.is_quic());
    let conn = client.session.as_ref().unwrap().conn.clone();
    assert_eq!(cert(&conn)[0], *first.cert.der());
    assert_eq!(conn.stats().path.current_mtu, 1200);
    replace(root, &second)?;
    let fresh = dial(&udp, &url).await?;
    assert_eq!(cert(&fresh)[0], *second.cert.der());
    let mut tab = stress(&mesh, &mut client, 128 * log.len() as u64).await?;
    assert_eq!(conn.stats().path.current_mtu, 1200);

    tab.send(Payload::Resize { cols: 96, rows: 32 }).await?;
    assert!(matches!(
        tab.recv().await?.payload,
        Payload::HydrateSnapshot {
            cols: 96,
            rows: 32,
            ..
        }
    ));
    // Do not consume a snapshot for this second resize. Force a write failure
    // so even a queued QUIC frame cannot confirm the speculative dimensions.
    tab.send(Payload::Resize {
        cols: 101,
        rows: 31,
    })
    .await?;
    conn.close(0u32.into(), b"test disconnect");
    assert!(tab.send(Payload::Input(vec![b'Z'])).await.is_err());
    assert!(
        matches!(tab.recv().await?.payload,Payload::StreamState(s) if s.state==StreamStatus::Reconnecting)
    );
    assert!(tab.send(Payload::Input(vec![b'Z'])).await.is_err());
    let (_, cols, rows) = hydrated(&mut tab).await?;
    assert_eq!((cols, rows), (96, 32));
    assert!(!tab.is_quic());
    echo(&mut tab, b'Y').await?;
    tab.send(Payload::Unsubscribe).await?;
    drop(tab);

    let blocked = UdpSocket::bind("127.0.0.1:0")?;
    let mut fallback = connect_prefer_quic(
        &blocked.local_addr()?.to_string(),
        url.as_str(),
        "token",
        true,
    )
    .await?;
    assert!(!fallback.is_quic());
    let mut tab = fallback.open_tab(1, sub("owner:b")).await?;
    hydrated(&mut tab).await?;
    echo(&mut tab, b'W').await?;
    drop(tab);

    // No request on control stream 0. It must hit the auth deadline,
    // independently of another active connection and of QUIC keepalives.
    assert!(matches!(
        timeout(Duration::from_secs(6), silent.closed()).await?,
        ConnectionError::ApplicationClosed(_)
    ));
    assert!(auth_started.elapsed() >= HANDSHAKE - Duration::from_millis(100));

    one_hop(&mesh, &udp).await?;
    let mut client = connect_prefer_quic(&udp, url.as_str(), "token", true).await?;
    let mut tab = client.open_tab(1, sub("owner:a")).await?;
    assert!(tab.is_quic());
    hydrated(&mut tab).await?;
    rejected_subscriptions(&mut client).await?;
    // A second client can observe the pane but cannot alter it, even when
    // bypassing the Rust client's own lease check and writing raw commands.
    let observer = Session::connect(
        &udp,
        &url,
        Auth::Client {
            token: "token".into(),
            zstd: true,
        },
    )
    .await?;
    let mut view = observer.open().await?;
    let send = |payload| TermFrame {
        stream_id: 1,
        flags: 0,
        payload,
    };
    let mut observe = sub("owner:a");
    observe.is_owner = false;
    view.send(&send(Payload::Subscribe(observe))).await?;
    assert!(
        matches!(view.next().await?.unwrap().payload,Payload::StreamState(s) if s.lease_granted==Some(false))
    );
    assert!(matches!(
        view.next().await?.unwrap().payload,
        Payload::HydrateSnapshot { .. }
    ));
    for cmd in [
        Payload::Resize { cols: 42, rows: 9 },
        Payload::Input(vec![b'Q']),
    ] {
        view.send(&send(cmd)).await?;
        assert!(
            matches!(view.next().await?.unwrap().payload,Payload::Error(e) if e.code=="lease_required")
        );
    }
    tab.send(Payload::Resize { cols: 90, rows: 30 }).await?;
    assert!(matches!(
        tab.recv().await?.payload,
        Payload::HydrateSnapshot {
            cols: 90,
            rows: 30,
            ..
        }
    ));
    echo(&mut tab, b'R').await?;
    stop.send_replace(true);
    let last = tab.recv().await?;
    assert!(
        matches!(last.payload, Payload::StreamState(s) if s.state==StreamStatus::Reconnecting && s.reason.as_deref()==Some("daemon stopping"))
    );
    task.await??;
    ws.abort();
    assert!(a.try_wait()?.is_none() && b.try_wait()?.is_none());
    for h in mesh.mux.reconcile_shims().await?.live {
        mesh.mux
            .kill_pane_tree(&h.pane_id, &h.instance_id, Duration::from_millis(50))
            .await?;
    }
    a.wait().await?;
    b.wait().await?;
    Ok(())
}
