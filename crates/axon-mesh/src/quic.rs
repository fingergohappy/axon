//! Authenticate stream zero, then reuse it for events or grant credit for
//! independent terminal tabs and one optional client event stream.
mod client;
pub(crate) mod codec;
mod events;
#[cfg(test)]
mod tests;

pub(crate) use client::peer_stream;
pub use client::{QuicTermClient, TermTab, connect_prefer_quic};
pub use events::{EventsStream, QuicEventsStream, connect_events_prefer_quic};

use crate::{Mesh, auth::remember_nonce, listen, term, tls};
use anyhow::{Context, Result, ensure};
use axon_proto::{
    address::PaneKey,
    auth::*,
    config::NodeConfig,
    term_frame::{Payload, StreamError, TermFrame, VERSION},
};
use chrono::Utc;
use quinn::{
    Connection, Endpoint, EndpointConfig, RecvStream, SendStream, TransportConfig,
    crypto::rustls::{HandshakeData, QuicServerConfig},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::UdpSocket,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tokio_rustls::rustls::{self, server::NoServerSessionStorage};

const ALPN: &[u8] = b"axon-term-quic-v1";
const PEER_PATH: &str = "/peer/v1/quic/term";
const HANDSHAKE: Duration = Duration::from_secs(5);
const MAX_CONTROL: usize = 8192;
const MTU: u16 = 1200;

fn endpoint(socket: UdpSocket, server: Option<quinn::ServerConfig>) -> Result<Endpoint> {
    let mut config = EndpointConfig::default();
    config.max_udp_payload_size(MTU)?;
    Ok(Endpoint::new(
        config,
        server,
        socket,
        Arc::new(quinn::TokioRuntime),
    )?)
}

fn transport(server: bool) -> Arc<TransportConfig> {
    let mut transport = TransportConfig::default();
    transport
        .initial_mtu(MTU)
        .mtu_discovery_config(None)
        .max_concurrent_uni_streams(0u32.into())
        .max_concurrent_bidi_streams(u32::from(server).into())
        .stream_receive_window((256 * 1024u32).into())
        .receive_window((16 * 1024 * 1024u32).into())
        .keep_alive_interval(Some(Duration::from_secs(3)))
        .max_idle_timeout(Some(quinn::IdleTimeout::from(quinn::VarInt::from_u32(
            10_000,
        ))));
    Arc::new(transport)
}

fn server_tls(acceptor: &tls::Acceptor) -> Result<rustls::ServerConfig> {
    let mut server = rustls::ServerConfig::builder_with_provider(Arc::new(tls::provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_cert_resolver(acceptor.reloader.clone());
    server.alpn_protocols = vec![ALPN.to_vec()];
    server.max_early_data_size = 0;
    server.send_tls13_tickets = 0;
    server.session_storage = Arc::new(NoServerSessionStorage {});
    Ok(server)
}

fn check_alpn(conn: &Connection) -> Result<()> {
    ensure!(
        conn.handshake_data()
            .and_then(|d| d.downcast::<HandshakeData>().ok())
            .is_some_and(|d| d.protocol.as_deref() == Some(ALPN)),
        "missing terminal ALPN"
    );
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
enum Auth {
    Client {
        token: String,
        #[serde(default)]
        zstd: bool,
        // Older servers reject unknown fields, even when set to false.
        #[serde(
            default,
            rename = "singleStreamEvents",
            skip_serializing_if = "std::ops::Not::not"
        )]
        single_stream_events: bool,
    },
    Peer {
        #[serde(rename = "nodeId")]
        node: String,
        timestamp: String,
        nonce: String,
        signature: String,
        #[serde(default)]
        zstd: bool,
    },
}

#[derive(Serialize, Deserialize)]
struct Ack {
    ok: bool,
    zstd: bool,
    #[serde(default)]
    events: bool,
}

async fn read_json<T: DeserializeOwned>(rx: &mut RecvStream) -> Result<T> {
    let mut prefix = [0; 4];
    rx.read_exact(&mut prefix).await?;
    read_body(rx, prefix, MAX_CONTROL).await
}

async fn read_body<T: DeserializeOwned>(
    rx: &mut RecvStream,
    prefix: [u8; 4],
    max: usize,
) -> Result<T> {
    let len = u32::from_be_bytes(prefix) as usize;
    ensure!((1..=max).contains(&len), "invalid JSON length");
    let mut bytes = vec![0; len];
    rx.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn write_json(tx: &mut SendStream, msg: &impl Serialize) -> Result<()> {
    write_frame(tx, msg, MAX_CONTROL).await?;
    tx.finish()?;
    Ok(())
}

async fn write_frame(tx: &mut SendStream, msg: &impl Serialize, max: usize) -> Result<()> {
    let bytes = serde_json::to_vec(msg)?;
    ensure!(bytes.len() <= max, "oversize JSON message");
    tx.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    tx.write_all(&bytes).await?;
    Ok(())
}

enum Authenticated {
    Multiplex { local_only: bool, zstd: bool },
    SingleStreamEvents { tx: SendStream, rx: RecvStream },
}

async fn authenticate(mesh: &Mesh, conn: &Connection) -> Result<Authenticated> {
    check_alpn(conn)?;
    let (mut tx, mut rx) = conn.accept_bi().await?;
    ensure!(
        rx.id().index() == 0 && !rx.is_0rtt(),
        "missing control stream"
    );
    let (local_only, zstd) = match read_json(&mut rx).await? {
        Auth::Client {
            token,
            zstd,
            single_stream_events,
        } => {
            ensure!(
                check_bearer(&mesh.config.auth_token, None, Some(&token)),
                "invalid bearer"
            );
            if single_stream_events {
                write_frame(
                    &mut tx,
                    &Ack {
                        ok: true,
                        zstd: false,
                        events: true,
                    },
                    MAX_CONTROL,
                )
                .await?;
                return Ok(Authenticated::SingleStreamEvents { tx, rx });
            }
            (false, zstd)
        }
        Auth::Peer {
            node,
            timestamp,
            nonce,
            signature,
            zstd,
        } => {
            ensure!(
                mesh.peers.contains_key(&node) && (1..=256).contains(&nonce.len()),
                "invalid peer"
            );
            let msg = canonical_peer_message(
                PEER_AUTH_VERSION,
                PEER_AUTH_PURPOSE_STREAM,
                &node,
                &mesh.config.node_id,
                "GET",
                PEER_PATH,
                &sha256_hex([]),
                &timestamp,
                &nonce,
            );
            let now = Utc::now().timestamp();
            verify_hmac(
                &mesh.config.cluster_secret,
                msg,
                &signature,
                &timestamp,
                now,
                DEFAULT_MAX_HMAC_SKEW_SECS,
            )?;
            ensure!(
                remember_nonce(&mut mesh.nonces.lock().unwrap(), &node, &nonce, now).is_ok(),
                "nonce rejected"
            );
            (true, zstd)
        }
    };
    write_json(
        &mut tx,
        &Ack {
            ok: true,
            zstd,
            events: !local_only,
        },
    )
    .await?;
    Ok(Authenticated::Multiplex { local_only, zstd })
}

pub(super) struct Server {
    endpoint: Endpoint,
    reloader: Arc<tls::CertReloader>,
}

impl Server {
    pub(super) async fn bind(
        config: &NodeConfig,
        acceptor: Option<&tls::Acceptor>,
    ) -> Result<Option<Self>> {
        if config.quic_listen.is_empty() {
            return Ok(None);
        }
        let acceptor = acceptor.context("QUIC requires TLS")?;
        let crypto = QuicServerConfig::try_from(server_tls(acceptor)?)?;
        let mut server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        server.transport_config(transport(true));
        let socket = tokio::net::UdpSocket::bind(&config.quic_listen).await?;
        ensure!(
            !config.auth_token.is_empty() || socket.local_addr()?.ip().is_loopback(),
            "unsafe QUIC listener"
        );
        Ok(Some(Self {
            endpoint: endpoint(socket.into_std()?, Some(server))?,
            reloader: acceptor.reloader.clone(),
        }))
    }
}

/// Serves as soon as the address is there.
pub(super) async fn run(
    tried: Result<Option<Server>>,
    mesh: &Mesh,
    acceptor: Option<&tls::Acceptor>,
) -> io::Result<()> {
    let address = &mesh.config.quic_listen;
    if address.is_empty() {
        return Ok(());
    }
    let again = || Server::bind(&mesh.config, acceptor);
    let mut tried = tried;
    loop {
        let server = listen::wait(mesh, listen::QUIC, address, tried, again).await;
        let Some(server) = server.flatten() else {
            return Ok(());
        };
        let endpoint = server.endpoint.clone();
        tokio::select! {
            result = serve(Some(server), mesh.clone()) => return result,
            _ = listen::is_gone(endpoint.local_addr().ok()) => {}
        }
        // Until its connections have ended, it keeps the port.
        endpoint.close(0u32.into(), b"address gone");
        let _ = timeout(Duration::from_secs(1), endpoint.wait_idle()).await;
        drop(endpoint);
        tried = again().await;
    }
}

pub(super) async fn serve(server: Option<Server>, mesh: Mesh) -> io::Result<()> {
    let Some(server) = server else {
        return Ok(());
    };
    let mut stop = mesh.stop.clone();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.wait_for(|v| *v) => break,
            _ = connections.join_next(), if !connections.is_empty() => {},
            incoming = server.endpoint.accept() => {
                let Some(incoming) = incoming else {return Err(io::Error::other("QUIC listener closed"));};
                if connections.len() >= 256 { incoming.refuse(); continue; }
                connections.spawn(accept(mesh.clone(), server.reloader.clone(), incoming));
            }
        }
    }
    while connections.join_next().await.is_some() {}
    server.endpoint.close(0u32.into(), b"daemon stopping");
    Ok(())
}

async fn accept(mesh: Mesh, reloader: Arc<tls::CertReloader>, incoming: quinn::Incoming) {
    let mut stop = mesh.stop.clone();
    let handshake = async {
        reloader.refresh().await;
        incoming.await
    };
    let conn = tokio::select! {
        _ = stop.wait_for(|v| *v) => return,
        result = timeout(HANDSHAKE, handshake) => match result {
            Ok(Ok(conn)) => conn,
            _ => return,
        },
    };
    let authenticated = tokio::select! {
        _ = stop.wait_for(|v| *v) => return,
        result = timeout(HANDSHAKE, authenticate(&mesh, &conn)) => match result {
            Ok(Ok(options)) => options,
            _ => {
                conn.close(1u32.into(), b"authentication failed");
                return;
            }
        },
    };
    match authenticated {
        Authenticated::Multiplex { local_only, zstd } => {
            serve_tabs(mesh, conn, local_only, zstd).await;
        }
        Authenticated::SingleStreamEvents { tx, rx } => {
            let _ = events::serve_stream0(mesh, tx, rx, Instant::now() + HANDSHAKE).await;
        }
    }
}

// QUIC accepts streams in index order, but the Subscribe bytes can arrive in
// either order. Keep bounds only for unfinished subscriptions, not all past IDs.
#[derive(Default)]
struct Tabs {
    highest: u32,
    pending: HashMap<u64, (u32, Option<u32>)>,
    active: HashSet<PaneKey>,
}

struct Slot {
    index: u64,
    tabs: Arc<Mutex<Tabs>>,
    key: Option<PaneKey>,
}

impl Slot {
    fn new(tabs: Arc<Mutex<Tabs>>, index: u64) -> Self {
        let mut state = tabs.lock().unwrap();
        let lower = state.highest;
        state.pending.insert(index, (lower, None));
        drop(state);
        Self {
            index,
            tabs,
            key: None,
        }
    }

    fn bind(&mut self, frame: &TermFrame) -> Result<(), &'static str> {
        let Payload::Subscribe(sub) = &frame.payload else {
            return Err("unexpected_frame");
        };
        let id = frame.stream_id;
        let mut state = self.tabs.lock().unwrap();
        let (lower, upper) = state.pending.remove(&self.index).unwrap();
        if id <= lower || upper.is_some_and(|n| id >= n) {
            return Err("invalid_stream_id");
        }
        // Even a rejected Subscribe consumes its application stream ID.
        state.highest = state.highest.max(id);
        for (&index, (lo, hi)) in &mut state.pending {
            if index < self.index {
                *hi = Some(hi.unwrap_or(id).min(id));
            } else {
                *lo = (*lo).max(id);
            }
        }
        if state.active.len() >= term::MAX_STREAMS {
            return Err("too_many_streams");
        }
        if !state.active.insert(sub.pane_key.clone()) {
            return Err("duplicate_pane");
        }
        self.key = Some(sub.pane_key.clone());
        Ok(())
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut state = self.tabs.lock().unwrap();
        state.pending.remove(&self.index);
        if let Some(key) = &self.key {
            state.active.remove(key);
        }
    }
}

async fn reject_tab(mut tx: SendStream, stream_id: u32, code: &str) -> Result<()> {
    let frame = TermFrame {
        stream_id,
        flags: 0,
        payload: Payload::Error(StreamError {
            code: code.into(),
            message: code.replace('_', " "),
        }),
    };
    tx.write_all(&frame.encode()?).await?;
    tx.finish()?;
    tx.stopped().await?;
    Ok(())
}

// A zero high byte is the first byte of the JSON length prefix. Only
// terminal subscriptions carry an application stream ID.
async fn first_frame(rx: &mut RecvStream) -> Result<Option<TermFrame>> {
    match rx.read_u8().await? {
        0 => Ok(None),
        VERSION => Ok(Some(
            codec::read_after_first_byte(rx, VERSION, false).await?,
        )),
        _ => anyhow::bail!("unknown QUIC stream"),
    }
}

async fn serve_tabs(mesh: Mesh, conn: Connection, local_only: bool, zstd: bool) {
    // Reserve capacity for events even when every tab is in use.
    let limit = term::MAX_STREAMS + usize::from(!local_only);
    conn.set_max_concurrent_bi_streams((limit as u32).into());
    let events_active = Arc::new(AtomicBool::new(false));
    let tabs = Arc::new(Mutex::new(Tabs::default()));
    let mut tasks = JoinSet::new();
    let mut stop = mesh.stop.clone();
    loop {
        tokio::select! {
            biased;
            _ = stop.wait_for(|v| *v) => break,
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            result = conn.accept_bi(), if tasks.len() < limit => {
                let Ok((tx, mut rx)) = result else { return; };
                let mut slot = Slot::new(tabs.clone(), rx.id().index());
                let mesh = mesh.clone();
                let active = events_active.clone();
                tasks.spawn(async move {
                    let mut stop = mesh.stop.clone();
                    let deadline = Instant::now() + HANDSHAKE;
                    let first = tokio::select! {
                        biased;
                        _ = stop.wait_for(|v| *v) => return,
                        result = timeout_at(deadline, first_frame(&mut rx)) => result,
                    };
                    let first = match first {
                        Ok(Ok(Some(frame))) => frame,
                        Ok(Ok(None)) => {
                            drop(slot);
                            let _ = events::serve(mesh, tx, rx, local_only, active, deadline).await;
                            return;
                        }
                        _ => return,
                    };
                    if let Err(code) = slot.bind(&first) {
                        // A bare FIN looks like a transport loss to a fallback client.
                        tokio::select! {
                            _ = stop.wait_for(|v| *v) => {},
                            _ = timeout(HANDSHAKE, reject_tab(tx, first.stream_id, code)) => {},
                        }
                        return;
                    }
                    let _ = term::serve_tab(mesh, local_only, first, rx, tx, zstd).await;
                });
            }
        }
    }
    // term::serve sends Reconnecting and drains each tab independently.
    while tasks.join_next().await.is_some() {}
}
