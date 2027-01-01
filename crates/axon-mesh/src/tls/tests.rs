use super::*;
use crate::{ChannelService, Mesh, NativePtyBackend, Store};
use axon_proto::term_frame::{Payload, Subscribe, TermFrame};
use futures_util::{SinkExt, StreamExt};
use rcgen::generate_simple_self_signed;
use std::io::Write;
use tempfile::TempDir;
use tokio::{
    sync::{oneshot, watch},
    time::sleep,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_tls_with_config, tungstenite::Message,
};

fn replace(path: &Path, pem: &str) -> Result<()> {
    let tmp = path.with_extension("new");
    fs::write(&tmp, pem)?;
    fs::rename(tmp, path)?;
    Ok(())
}

fn client() -> Result<reqwest::Client> {
    Ok(http_client_builder()?
        .no_proxy()
        .tls_info(true)
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(2))
        .build()?)
}

async fn check_https(
    client: &reqwest::Client,
    addr: &str,
    expected: &rcgen::Certificate,
) -> Result<()> {
    let response = client
        .get(format!("https://{addr}/v1/health"))
        .send()
        .await?
        .error_for_status()?;
    let info = response
        .extensions()
        .get::<reqwest::tls::TlsInfo>()
        .unwrap();
    assert_eq!(info.peer_certificate(), Some(expected.der().as_ref()));
    assert_eq!(response.json::<serde_json::Value>().await?["ok"], true);
    Ok(())
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn wss(addr: &str, path: &str) -> Result<Ws> {
    let (stream, response) =
        connect_async_tls_with_config(format!("wss://{addr}{path}"), None, true, ws_connector()?)
            .await?;
    assert_eq!(response.status(), http::StatusCode::SWITCHING_PROTOCOLS);
    Ok(stream)
}

async fn ping(stream: &mut Ws) -> Result<()> {
    let payload = axum::body::Bytes::from_static(b"rotation");
    stream.send(Message::Ping(payload.clone())).await?;
    while let Some(message) = stream.next().await {
        if message? == Message::Pong(payload.clone()) {
            return Ok(());
        }
    }
    anyhow::bail!("WSS stream closed before pong")
}

fn isolated(name: &str, with_ca: bool, run: impl Future<Output = Result<()>>) -> Result<()> {
    // Set HOME and AXON_TLS_CA_FILE only for this test, never racing another
    // test's environment in the parent harness.
    if env::var("AXON_TEST_TLS_CHILD").as_deref() == Ok(name) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async { timeout(Duration::from_secs(15), run).await? })?;
        return Ok(());
    }
    let tmp = TempDir::new()?;
    let roots = tmp.path().join("roots.pem");
    let test = format!("tls::tests::{name}");
    let status = std::process::Command::new(env::current_exe()?)
        .args(["--exact", &test])
        .env("HOME", tmp.path())
        .env(
            "AXON_TLS_CA_FILE",
            if with_ca {
                roots.as_path()
            } else {
                Path::new("")
            },
        )
        .env("AXON_TEST_TLS_CHILD", name)
        .status()?;
    ensure!(
        status.success() && roots.exists() == with_ca,
        "TLS child failed"
    );
    Ok(())
}

#[test]
fn empty_ca_uses_default_trust() -> Result<()> {
    isolated("empty_ca_uses_default_trust", false, async {
        assert!(ws_connector()?.is_none());
        client()?;
        Ok(())
    })
}

#[test]
fn https_and_wss_survive_rotation() -> Result<()> {
    isolated("https_and_wss_survive_rotation", true, exercise())
}

async fn exercise() -> Result<()> {
    let tmp = TempDir::new()?;
    let addr = TcpListener::bind("127.0.0.1:0")
        .await?
        .local_addr()?
        .to_string();
    let path = |name: &str| tmp.path().join(name).to_string_lossy().into_owned();
    let config = NodeConfig {
        listen: addr.clone(),
        tls_cert: path("cert.pem"),
        tls_key: path("key.pem"),
        db_path: path("test.db"),
        unix_socket: path("runtime/axon.sock"),
        auth_token: "test".into(),
        ..Default::default()
    };
    let cert = PathBuf::from(&config.tls_cert);
    let key = PathBuf::from(&config.tls_key);
    let a = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let b = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    fs::File::create_new(env::var_os("AXON_TLS_CA_FILE").unwrap())?
        .write_all((a.cert.pem() + &b.cert.pem()).as_bytes())?;
    replace(&cert, &a.cert.pem())?;
    replace(&key, "bad key")?;
    assert!(acceptor(&config).is_err());
    replace(&key, &a.signing_key.serialize_pem())?;

    let (shutdown, stopped) = oneshot::channel();
    let daemon = crate::serve(config, Default::default(), None, async {
        let _ = stopped.await;
    });
    let verify = async {
        // Leave one TCP connection idle to ensure other handshakes can progress.
        let idle = loop {
            if let Ok(stream) = TcpStream::connect(&addr).await {
                break stream;
            }
            sleep(Duration::from_millis(10)).await;
        };
        let https = client()?;
        check_https(&https, &addr, &a.cert).await?;
        drop(idle);
        let health = format!("https://{addr}/v1/health");
        assert!(
            reqwest::Client::builder()
                .no_proxy()
                .build()?
                .get(&health)
                .send()
                .await
                .is_err()
        );
        assert!(
            client()?
                .get(health.replace("https:", "http:"))
                .send()
                .await
                .is_err()
        );
        let peer = client()?
            .get(format!("https://{addr}/peer/v1/health"))
            .send()
            .await?;
        assert_eq!(peer.status(), http::StatusCode::UNAUTHORIZED);
        let mut events = wss(&addr, "/v1/ws?token=test").await?;
        ping(&mut events).await?;
        wss(&addr, "/v1/ws/term?token=test")
            .await?
            .close(None)
            .await?;

        replace(&cert, &b.cert.pem())?;
        check_https(&https, &addr, &a.cert).await?; // B certificate, A key
        replace(&key, &b.signing_key.serialize_pem())?;
        check_https(&https, &addr, &b.cert).await?;
        replace(&cert, "bad pem")?;
        check_https(&https, &addr, &b.cert).await?;
        fs::remove_file(&key)?;
        check_https(&https, &addr, &b.cert).await?;
        ping(&mut events).await?;
        events.close(None).await?;
        wss(&addr, "/v1/ws/term?token=test")
            .await?
            .close(None)
            .await?;
        shutdown.send(()).unwrap();
        Ok(())
    };
    tokio::try_join!(daemon, verify)?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn repeated_failures_keep_key_and_back_off() -> Result<()> {
    let tmp = TempDir::new()?;
    let cert = tmp.path().join("tls.pem");
    let key = tmp.path().join("tls.key");
    let a = generate_simple_self_signed(vec!["localhost".into()])?;
    let b = generate_simple_self_signed(vec!["localhost".into()])?;
    replace(&cert, &a.cert.pem())?;
    replace(&key, &a.signing_key.serialize_pem())?;
    let reloader = Arc::new(CertReloader::new(&NodeConfig {
        tls_cert: cert.to_string_lossy().into(),
        tls_key: key.to_string_lossy().into(),
        ..Default::default()
    })?);
    replace(&cert, "corrupt")?;
    tokio::join!(reloader.refresh(), reloader.refresh());
    replace(&cert, &b.cert.pem())?;
    replace(&key, &b.signing_key.serialize_pem())?;
    reloader.refresh().await;
    assert_eq!(&reloader.current.lock().unwrap().cert[0], a.cert.der());
    tokio::time::advance(RETRY_DELAY).await;
    reloader.refresh().await;
    assert_eq!(&reloader.current.lock().unwrap().cert[0], b.cert.der());
    Ok(())
}

#[test]
fn https_presence_and_wss_term_between_peers() -> Result<()> {
    isolated("https_presence_and_wss_term_between_peers", true, peers())
}

async fn peers() -> Result<()> {
    let tmp = TempDir::new()?;
    let owner_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let gateway_tcp = TcpListener::bind("127.0.0.1:0").await?;
    let owner_addr = owner_tcp.local_addr()?.to_string();
    let gateway_addr = gateway_tcp.local_addr()?.to_string();
    let tls = generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    fs::File::create_new(env::var_os("AXON_TLS_CA_FILE").unwrap())?
        .write_all(tls.cert.pem().as_bytes())?;
    let key = tmp.path().join("key.pem");
    replace(&key, &tls.signing_key.serialize_pem())?;
    let (stop, wait) = watch::channel(false);
    let node = |tcp: TcpListener, id: &str, peer: &str, addr: &str| -> Result<_> {
        let dir = tmp.path().join(id);
        let config = NodeConfig {
            node_id: id.into(),
            listen: tcp.local_addr()?.to_string(),
            tls_cert: env::var("AXON_TLS_CA_FILE")?,
            tls_key: key.to_string_lossy().into(),
            auth_token: "test".into(),
            cluster_secret: "cluster".into(),
            ..Default::default()
        };
        let listener = TlsListener::new(tcp, acceptor(&config)?.unwrap());
        let store = Store::open(dir.join("axon.db"), id)?;
        let channels = ChannelService::new(store.clone(), &[])?;
        let mux = NativePtyBackend::new(id, dir.join("shims"), dir.join("socket"), "unused")?;
        let (mesh, _) = Mesh::new(
            config,
            [(
                peer.to_owned(),
                crate::PeerEntry {
                    id: peer.into(),
                    url: format!("https://{addr}"),
                    quic_addr: String::new(),
                },
            )]
            .into(),
            store,
            channels,
            mux,
            wait.clone(),
            None,
        )?;
        Ok((listener, mesh))
    };
    let (owner_tcp, owner) = node(owner_tcp, "owner", "gateway", &gateway_addr)?;
    let (gateway_tcp, gateway) = node(gateway_tcp, "gateway", "owner", &owner_addr)?;
    let (tx, mut upgrades) = tokio::sync::mpsc::unbounded_channel();
    let owner_routes = owner.routes(false).layer(axum::middleware::map_response(
        move |uri: http::Uri, response: axum::response::Response| {
            if uri.path() == "/peer/v1/term" {
                tx.send(response.status()).unwrap();
            }
            std::future::ready(response)
        },
    ));

    let verify = async {
        let https = client()?;
        let unsigned = https
            .post(format!("https://{owner_addr}/peer/v1/presence"))
            .json(&["phone"])
            .send()
            .await?;
        assert_eq!(unsigned.status(), http::StatusCode::UNAUTHORIZED);
        assert!(!owner.presence.active(Some("phone")));
        let mut events = wss(&gateway_addr, "/v1/ws?token=test&device_id=phone").await?;
        while !owner.presence.active(Some("phone")) {
            sleep(Duration::from_millis(10)).await;
        }

        // Only the owner's local stream can return pane_not_found over the
        // signed /peer/v1/term connection. TLS or auth failure on the proxy
        // path would instead return a Reconnecting state to the client.
        let mut term = wss(&gateway_addr, "/v1/ws/term?token=test").await?;
        let sub = TermFrame {
            stream_id: 7,
            flags: 0,
            payload: Payload::Subscribe(Subscribe {
                pane_key: "owner:missing".parse()?,
                cols: 80,
                rows: 24,
                is_owner: false,
                tells_shown: false,
            }),
        };
        term.send(Message::Binary(sub.encode()?.into())).await?;
        let response = term.next().await.context("terminal closed")??;
        assert_eq!(upgrades.try_recv()?, http::StatusCode::SWITCHING_PROTOCOLS);
        let frame = TermFrame::decode(&response.into_data())?;
        assert_eq!(frame.stream_id, sub.stream_id);
        assert!(
            matches!(frame.payload, Payload::Error(ref e) if e.code == "pane_not_found"),
            "{frame:?}"
        );
        term.close(None).await?;
        events.close(None).await?;
        while owner.presence.active(Some("phone")) {
            sleep(Duration::from_millis(10)).await;
        }
        stop.send_replace(true);
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {
        result = verify => result,
        _ = axum::serve(owner_tcp, owner_routes) => anyhow::bail!("owner stopped"),
        _ = axum::serve(gateway_tcp, gateway.routes(false)) => anyhow::bail!("gateway stopped"),
        _ = gateway.sync_presence() => anyhow::bail!("presence stopped"),
    }
}
