use super::client::{Session, dial};
use super::*;
use crate::{ChannelService, NativePtyBackend, PeerEntry, Store, WorkspaceTreeService};
use axon_mux::{Mux, ShimConfig, SpawnRequest};
use axon_proto::term_frame::{StreamStatus, Subscribe};
use futures_util::FutureExt;
use quinn::ConnectionError;
use rcgen::{CertifiedKey, KeyPair, generate_simple_self_signed};
use serde_json::{Value, json};
use std::{env, fs, os::fd::AsFd, path::Path, process::Stdio};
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
fn events_credit_does_not_increase_tab_limit() {
    let tabs = Arc::new(Mutex::new(Tabs::default()));
    let mut held = vec![];
    for id in 1..=term::MAX_STREAMS as u32 + 1 {
        let mut slot = Slot::new(tabs.clone(), id.into());
        let result = slot.bind(&TermFrame {
            flags: 0,
            stream_id: id,
            payload: Payload::Subscribe(sub(&format!("owner:p{id}"))),
        });
        if held.len() == term::MAX_STREAMS {
            assert_eq!(result, Err("too_many_streams"));
        } else {
            result.unwrap();
            held.push(slot);
        }
    }
}

#[test]
fn invalid_event_parameters_fail_before_dial() {
    fn reject(url: &str, after: Option<i64>, device: &str, reason: &str) {
        let error = connect_events_prefer_quic("127.0.0.1:0", url, "token", after, device)
            .now_or_never()
            .expect("validation must precede dialing")
            .err()
            .expect("unexpected event subscription");
        assert!(error.to_string().contains(reason), "{error}");
    }
    let url = "wss://127.0.0.1/v1/ws";
    for invalid in [
        "ws://127.0.0.1/v1/ws",
        "wss://127.0.0.1/v1/ws?after_seq=1",
        "wss://127.0.0.1/v1/ws/term",
    ] {
        reject(invalid, None, "", "expected wss://host/v1/ws");
    }
    reject(url, Some(-1), "phone", "negative after_seq");
    reject(url, None, "phone\n", "invalid device_id");
    reject(url, None, &"x".repeat(129), "invalid device_id");
}

fn assert_events_unavailable(client: &QuicTermClient, reason: &str) {
    let error = client
        .open_events(None, "phone")
        .now_or_never()
        .expect("open_events must fail on the first poll")
        .err()
        .expect("unexpected event subscription");
    assert_eq!(error.to_string(), reason);
}

#[test]
fn loopback() -> Result<()> {
    isolated("loopback", exercise())
}

#[test]
fn single_stream_events_is_client_opt_in_only() -> Result<()> {
    for request in [
        json!({"mode":"client","token":"token","zstd":true}),
        json!({"mode":"client","token":"token","zstd":true,"singleStreamEvents":false}),
    ] {
        assert!(matches!(
            serde_json::from_value::<Auth>(request)?,
            Auth::Client {
                single_stream_events: false,
                zstd: true,
                ..
            }
        ));
    }
    let mut peer =
        json!({"mode":"peer","nodeId":"edge","timestamp":"0","nonce":"n","signature":"s"});
    assert!(serde_json::from_value::<Auth>(peer.clone()).is_ok());
    peer["singleStreamEvents"] = json!(true);
    assert!(serde_json::from_value::<Auth>(peer).is_err());
    Ok(())
}

#[test]
fn single_stream_events() -> Result<()> {
    isolated("single_stream_events", exercise_stream0())
}

async fn stream0_auth(
    addr: &str,
    token: &str,
    zstd: bool,
) -> Result<(Connection, SendStream, RecvStream)> {
    let conn = dial(addr, &Url::parse("wss://127.0.0.1/v1/ws")?).await?;
    let (mut tx, rx) = conn.open_bi().await?;
    assert_eq!(rx.id().index(), 0);
    // Use the native client's wire format and keep the write side open.
    write_frame(
        &mut tx,
        &json!({"mode":"client","token":token,"zstd":zstd,"singleStreamEvents":true}),
        MAX_CONTROL,
    )
    .await?;
    Ok((conn, tx, rx))
}

async fn stream0_subscribe(
    addr: &str,
    latest: i64,
) -> Result<(Connection, SendStream, RecvStream)> {
    let (conn, mut tx, mut rx) = stream0_auth(addr, "token", true).await?;
    assert_eq!(
        read_json::<Value>(&mut rx).await?,
        json!({"ok":true,"zstd":false,"events":true})
    );
    write_frame(
        &mut tx,
        &json!({"type":"events.subscribe","deviceId":"iphone"}),
        MAX_CONTROL,
    )
    .await?;
    assert_eq!(
        read_json::<Value>(&mut rx).await?,
        json!({"type":"events.subscribed","latestSeq":latest,"afterSeq":latest})
    );
    Ok((conn, tx, rx))
}

async fn exercise_stream0() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let identity = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    fs::write(env::var("AXON_TLS_CA_FILE")?, identity.cert.pem())?;
    replace(root, &identity)?;
    let mut config = node_config(root);
    // Another program has the port at first.
    let other = UdpSocket::bind("127.0.0.1:0")?;
    let addr = other.local_addr()?.to_string();
    config.quic_listen = addr.clone();
    let acceptor = tls::acceptor(&config)?;
    let tried = Server::bind(&config, acceptor.as_ref()).await;
    assert!(tried.is_err());
    let (stop, wait) = watch::channel(false);
    let store = Store::open(root.join("store"), "owner")?;
    let channels = ChannelService::new(store.clone(), &[])?;
    let mux = NativePtyBackend::new("owner", root.join("s"), root.join("sock"), "unused")?;
    let (mesh, _) = Mesh::new(config, Default::default(), store, channels, mux, wait, None)?;
    let task = tokio::spawn({
        let mesh = mesh.clone();
        async move { run(tried, &mesh, acceptor.as_ref()).await }
    });
    let is_free = async |expected: bool| {
        while mesh.listening.is_well(listen::QUIC) != Some(expected) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(10), is_free(false)).await?;
    drop(other);
    timeout(Duration::from_secs(10), is_free(true)).await?;

    let (conn, _tx, mut rx) = stream0_auth(&addr, "bad", false).await?;
    assert!(read_json::<Value>(&mut rx).await.is_err());
    assert!(
        matches!(conn.closed().await, ConnectionError::ApplicationClosed(close)
        if close.error_code == 1u32.into() && close.reason == b"authentication failed"[..])
    );

    for len in [None, Some(0u32), Some(MAX_CONTROL as u32 + 1)] {
        let (_conn, mut tx, mut rx) = stream0_auth(&addr, "token", false).await?;
        assert_eq!(
            read_json::<Value>(&mut rx).await?,
            json!({"ok":true,"zstd":false,"events":true})
        );
        if let Some(len) = len {
            tx.write_all(&len.to_be_bytes()).await?;
        } else {
            write_frame(
                &mut tx,
                &json!({"type":"events.subscribe","afterSeq":-1}),
                MAX_CONTROL,
            )
            .await?;
        }
        let error: Value = read_json(&mut rx).await?;
        assert_eq!(error["type"], "events.error");
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(rx.read(&mut [0]).await?, None);
    }

    let latest = mesh.store.cursor()?.seq;
    let (conn, mut tx, mut rx) = stream0_subscribe(&addr, latest).await?;
    assert!(mesh.presence.active(Some("iphone")));
    assert!(
        timeout(Duration::from_millis(100), conn.open_bi())
            .await
            .is_err()
    );
    mesh.store
        .append_event("pane.read", Some("s"), json!({"paneKey":"owner:b"}))?;
    let live: axon_proto::v1::EventEnvelope = read_json(&mut rx).await?;
    assert_eq!(live.seq, latest + 1);
    assert_eq!(live.event_type, "pane.read");
    assert_eq!(live.session_id.as_deref(), Some("s"));
    for state in ["background", "foreground"] {
        write_frame(
            &mut tx,
            &json!({"type":"client.state","state":state}),
            MAX_CONTROL,
        )
        .await?;
        write_frame(&mut tx, &json!({"type":"ping"}), MAX_CONTROL).await?;
        let pong: Value = read_json(&mut rx).await?;
        assert_eq!(pong["type"], "pong");
        assert_eq!(pong["payload"]["latestSeq"], live.seq);
        assert_eq!(mesh.presence.active(Some("iphone")), state == "foreground");
    }
    write_frame(&mut tx, &json!({"type":"events.unsubscribe"}), MAX_CONTROL).await?;
    assert_eq!(rx.read(&mut [0]).await?, None);
    assert!(!mesh.presence.active(Some("iphone")));

    let (_conn, mut tx, mut rx) = stream0_subscribe(&addr, live.seq).await?;
    tx.finish()?;
    assert_eq!(rx.read(&mut [0]).await?, None);
    assert!(!mesh.presence.active(Some("iphone")));

    let (_conn, _tx, mut rx) = stream0_subscribe(&addr, live.seq).await?;
    let deadline = Instant::now() + Duration::from_millis(500);
    stop.send_replace(true);
    assert_eq!(
        timeout_at(deadline, read_json::<Value>(&mut rx)).await??,
        json!({"type":"events.closing","reason":"daemon stopping"})
    );
    assert_eq!(timeout_at(deadline, rx.read(&mut [0])).await??, None);
    timeout_at(deadline, task).await???;
    assert!(!mesh.presence.active(Some("iphone")));
    Ok(())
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
        // A test that is killed cannot end its shims. This pipe closes with it,
        // and the pane ends with the shim. Keep it: the shim replaces its stdin.
        let mut test = fs::File::from(std::io::stdin().as_fd().try_clone_to_owned()?);
        std::thread::spawn(move || {
            let _ = std::io::Read::read(&mut test, &mut [0]);
            std::process::exit(1);
        });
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
        .stdin(Stdio::piped())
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
        tells_shown: false,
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
    assert!(!authenticated.events);
    rejected_events(
        &authenticated.conn,
        json!({"type":"events.subscribe"}),
        "forbidden",
    )
    .await?;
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
            single_stream_events: false,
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
    let after = m.store.cursor()?.seq;
    m.store
        .append_event("host.status", None, json!({"id":"owner"}))?;
    let mut events = client.open_events(Some(after), "phone").await?;
    let mut b = client.open_tab(2, sub("owner:b")).await?;
    assert!(a.is_quic() && b.is_quic());
    hydrated(&mut a).await?;
    hydrated(&mut b).await?;
    assert_eq!((events.latest_seq, events.after_seq), (after + 1, after));
    let replay = events.recv().await?;
    assert_eq!(replay["seq"], after + 1);
    assert_eq!(replay["payload"]["hostId"], "owner");
    rejected_events(
        &client.session.as_ref().unwrap().conn,
        json!({"type":"events.subscribe"}),
        "duplicate_events_stream",
    )
    .await?;
    echo(&mut b, b'E').await?;
    event_delivery(m, client, events).await?;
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
    event_errors(&mesh, &client).await?;
    unsubscribe_during_frame(&mesh, &conn).await?;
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
    let _events = client.open_events(None, "lost").await?;
    assert!(mesh.presence.active(Some("lost")));
    conn.close(0u32.into(), b"test disconnect");
    assert_events_unavailable(&client, "QUIC connection closed");
    disconnected(&mesh, "lost").await?;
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
    assert_events_unavailable(&fallback, "no QUIC session");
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

    event_transports(&mesh, &udp, &url).await?;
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
            single_stream_events: false,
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
    let mut events = client.open_events(None, "stop").await?;
    // Also stop a stream that has only sent the first prefix byte.
    let (mut partial, _rx) = observer.conn.open_bi().await?;
    partial.write_all(&[0]).await?;
    let deadline = Instant::now() + Duration::from_millis(500);
    stop.send_replace(true);
    assert_eq!(
        timeout_at(deadline, events.recv()).await??,
        json!({"type":"events.closing","reason":"daemon stopping"})
    );
    let last = timeout_at(deadline, tab.recv()).await??;
    assert!(
        matches!(last.payload, Payload::StreamState(s) if s.state==StreamStatus::Reconnecting && s.reason.as_deref()==Some("daemon stopping"))
    );
    timeout_at(deadline, task).await???;
    assert!(!mesh.presence.active(Some("stop")));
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

async fn rejected_events(conn: &Connection, request: Value, code: &str) -> Result<()> {
    let (mut tx, mut rx) = conn.open_bi().await?;
    // The refusal can come after the first byte, and then the rest is not taken.
    let _ = write_frame(&mut tx, &request, MAX_CONTROL).await;
    let error: Value = read_json(&mut rx).await?;
    assert_eq!(error["type"], "events.error");
    assert_eq!(error["code"], code);
    assert_eq!(rx.read(&mut [0]).await?, None);
    Ok(())
}

async fn disconnected(m: &Mesh, device: &str) -> Result<()> {
    timeout(Duration::from_secs(1), async {
        while m.presence.active(Some(device)) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    Ok(())
}

async fn event_errors(m: &Mesh, client: &QuicTermClient) -> Result<()> {
    let conn = &client.session.as_ref().unwrap().conn;
    for req in [
        json!({"type":"ping"}),
        json!({"type":"events.subscribe","afterSeq":-1}),
        json!({"type":"events.subscribe","deviceId":"phone\n"}),
        json!({"type":"events.subscribe","deviceId":"x".repeat(129)}),
    ] {
        rejected_events(conn, req, "invalid_request").await?;
    }
    for len in [0, MAX_CONTROL as u32 + 1] {
        let (mut tx, mut rx) = conn.open_bi().await?;
        tx.write_all(&len.to_be_bytes()).await?;
        assert_eq!(
            read_json::<Value>(&mut rx).await?["code"],
            "invalid_request"
        );
    }
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_all(&[2]).await?;
    assert_eq!(rx.read(&mut [0]).await?, None);
    for len in [None, Some(65537u32)] {
        let (mut tx, mut rx) = conn.open_bi().await?;
        write_frame(
            &mut tx,
            &json!({"type":"events.subscribe","deviceId":"fin"}),
            MAX_CONTROL,
        )
        .await?;
        let ready = read_json::<Value>(&mut rx).await?;
        assert_eq!(ready["type"], "events.subscribed");
        assert_eq!(ready["afterSeq"], m.store.cursor()?.seq);
        assert!(m.presence.active(Some("fin")));
        if let Some(len) = len {
            tx.write_all(&len.to_be_bytes()).await?;
        } else {
            tx.finish()?;
        }
        assert_eq!(rx.read(&mut [0]).await?, None);
        disconnected(m, "fin").await?;
    }
    Ok(())
}

async fn unsubscribe_during_frame(m: &Mesh, conn: &Connection) -> Result<()> {
    let (mut tx, mut rx) = conn.open_bi().await?;
    write_frame(
        &mut tx,
        &json!({"type":"events.subscribe","deviceId":"drain"}),
        MAX_CONTROL,
    )
    .await?;
    assert_eq!(
        read_json::<Value>(&mut rx).await?["type"],
        "events.subscribed"
    );
    // Exceed the 256 KiB receive window so the writer cannot finish before
    // we read the body. Wait for release while the frame is still blocked.
    let payload = json!({"data":"x".repeat(512 * 1024)});
    m.store.append_event("pane.read", None, payload.clone())?;
    let mut prefix = [0; 4];
    rx.read_exact(&mut prefix).await?;
    assert!(m.presence.active(Some("drain")));
    write_json(&mut tx, &json!({"type":"events.unsubscribe"})).await?;
    disconnected(m, "drain").await?;
    let frame: Value = read_body(&mut rx, prefix, 1024 * 1024).await?;
    assert_eq!(frame["payload"], payload);
    assert_eq!(rx.read(&mut [0]).await?, None);
    Ok(())
}

async fn event_delivery(
    m: &Mesh,
    client: &QuicTermClient,
    mut events: QuicEventsStream,
) -> Result<()> {
    assert!(m.presence.active(Some("phone")));
    m.store
        .append_event("pane.read", Some("s"), json!({"paneKey":"owner:b"}))?;
    let live: axon_proto::v1::EventEnvelope = serde_json::from_value(events.recv().await?)?;
    assert_eq!(live.seq, events.latest_seq + 1);
    assert_eq!(live.event_type, "pane.read");
    assert_eq!(live.session_id.as_deref(), Some("s"));
    for active in [false, true] {
        events.send_client_state(active).await?;
        events.ping().await?;
        let pong = events.recv().await?;
        assert_eq!(pong["type"], "pong");
        assert_eq!(pong["seq"], 0);
        assert_eq!(pong["payload"]["latestSeq"], live.seq);
        assert_eq!(m.presence.active(Some("phone")), active);
    }
    m.store.rebuild_log()?;
    let reset = events.recv().await?;
    assert_eq!(reset["type"], "resync.required");
    assert_eq!(reset["payload"]["afterSeq"], live.seq);
    assert_eq!(reset["payload"]["latestSeq"], 0);
    events.unsubscribe().await?;
    let next = client.open_events(None, "tablet").await?;
    assert!(!m.presence.active(Some("phone")));
    assert!(m.presence.active(Some("tablet")));
    next.unsubscribe().await?;
    assert!(!m.presence.active(Some("tablet")));
    Ok(())
}

async fn event_focus(m: &Mesh, addrs: [&str; 2], url: &str) -> Result<()> {
    let step = |session: &str| {
        m.store.append_event(
            "timeline.append",
            Some(session),
            json!({"item":{"id":"1","type":"steps"}}),
        )
    };
    for addr in addrs {
        let mut events = connect_events_prefer_quic(addr, url, "token", None, "").await?;
        events.ping().await?;
        assert_eq!(events.recv().await?["type"], "pong");
        step("b")?;
        assert_eq!(events.recv().await?["type"], "timeline.append");
        events.send_focus(&["a"]).await?;
        let ack = events.recv().await?;
        assert_eq!(ack["type"], "events.focused");
        assert_eq!(ack["payload"], json!({"sessionIds":["a"]}));
        for session in ["b", "b", "a"] {
            step(session)?;
        }
        for expected in ["timeline.changed", "timeline.append"] {
            assert_eq!(events.recv().await?["type"], expected);
        }
        let state = json!({"session":{"backgroundTasks":[{"id":"1"}]}});
        for expected in [state.clone(), json!({"session":{}})] {
            m.store
                .append_event("session.upsert", Some("b"), state.clone())?;
            assert_eq!(events.recv().await?["payload"], expected);
        }
        events.send_focus(&["b"]).await?;
        assert_eq!(events.recv().await?["type"], "events.focused");
        // A bad list is refused, and the one from before stays.
        events.send_focus(&["x".repeat(300).as_str()]).await?;
        let error = events.recv().await?;
        assert_eq!(error["type"], "events.error");
        assert_eq!(error["payload"]["code"], "invalid_focus");
        step("b")?;
        assert_eq!(events.recv().await?["type"], "timeline.append");
        events.unsubscribe().await?;
    }
    Ok(())
}

async fn event_transports(m: &Mesh, udp: &str, term_url: &Url) -> Result<()> {
    let url = term_url.join("/v1/ws")?;
    let device = "phone+&=1";
    let blocked = UdpSocket::bind("127.0.0.1:0")?;
    blocked.set_nonblocking(true)?;
    m.store.append_event("pane.read", None, json!({}))?;
    let after = m.store.cursor()?.seq;
    m.store
        .append_event("pane.meta", None, json!({"paneKey":"owner:b"}))?;
    assert!(after > 0);
    for (addr, quic) in [
        (udp.to_owned(), true),
        (blocked.local_addr()?.to_string(), false),
    ] {
        let mut events =
            connect_events_prefer_quic(&addr, url.as_str(), "token", Some(after), device).await?;
        assert_eq!(events.is_quic(), quic);
        assert_eq!(events.cursors(), quic.then_some((after + 1, after)));
        assert!(m.presence.active(Some(device)));
        let replay = events.recv().await?;
        assert_eq!(replay["seq"], after + 1);
        assert_eq!(replay["payload"]["displayName"], "");
        events.send_client_state(false).await?;
        events.ping().await?;
        assert_eq!(events.recv().await?["type"], "pong");
        assert!(!m.presence.active(Some(device)));
        if quic {
            events.send_client_state(true).await?;
            events.ping().await?;
            assert_eq!(events.recv().await?["type"], "pong");
            assert!(m.presence.active(Some(device)));
        }
        events.unsubscribe().await?;
        assert!(!m.presence.active(Some(device)));
    }
    assert!(blocked.recv_from(&mut [0; 1200])?.0 > 0);

    // An older terminal server authenticates but omits the events capability.
    event_focus(m, [udp, &blocked.local_addr()?.to_string()], url.as_str()).await?;
    let old = Server::bind(&m.config, tls::acceptor(&m.config)?.as_ref())
        .await?
        .unwrap();
    let addr = old.endpoint.local_addr()?.to_string();
    let legacy = || async {
        let conn = old.endpoint.accept().await.unwrap().await?;
        let (mut tx, mut rx) = conn.accept_bi().await?;
        assert_eq!(
            read_json::<Value>(&mut rx).await?,
            json!({"mode":"client","token":"token","zstd":false})
        );
        write_json(&mut tx, &json!({"ok":true,"zstd":false})).await?;
        // The client may drop this connection as soon as it sees the old Ack.
        let _ = tx.stopped().await;
        Ok::<_, anyhow::Error>(conn)
    };
    let (conn, mut ws) = tokio::try_join!(
        legacy(),
        connect_events_prefer_quic(&addr, url.as_str(), "token", None, device)
    )?;
    assert!(!ws.is_quic());
    assert_eq!(ws.cursors(), None);
    assert!(m.presence.active(Some(device)));
    m.store.append_event("pane.read", None, json!({}))?;
    assert_eq!(ws.recv().await?["type"], "pane.read");
    ws.unsubscribe().await?;
    disconnected(m, device).await?;
    drop(conn);
    let (_conn, client) = tokio::try_join!(
        legacy(),
        connect_prefer_quic(&addr, term_url.as_str(), "token", false)
    )?;
    assert!(client.is_quic());
    assert_events_unavailable(&client, "QUIC events unavailable");
    Ok(())
}
