use super::*;
use crate::term::link::Link;
use axon_proto::{
    config::PeerEntry,
    term_frame::{StreamStatus, Subscribe},
};
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method, header::AUTHORIZATION};
use quinn::crypto::rustls::QuicClientConfig;
use tokio::{net::ToSocketAddrs, time::Instant};
use tokio_tungstenite::Connector;
use url::Url;

pub(super) const DIAL: Duration = Duration::from_millis(900);

pub(super) struct Session {
    pub(super) conn: Connection,
    pub(super) events: bool,
    zstd: bool,
}

pub(super) async fn dial(addr: impl ToSocketAddrs, url: &Url) -> Result<Connection> {
    let deadline = Instant::now() + DIAL;
    let host = url
        .host_str()
        .context("missing TLS host")?
        .trim_matches(['[', ']']);
    let mut remotes = tokio::net::lookup_host(addr)
        .await?
        .collect::<Vec<_>>()
        .into_iter();
    let mut tls = tokio::task::spawn_blocking(tls::quic_client_config).await??;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    tls.enable_early_data = false;
    let mut config = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
    config.transport_config(transport(false));
    let mut last = anyhow::anyhow!("unknown QUIC address");
    while let Some(remote) = remotes.next() {
        // A blackholed AAAA record must leave time for the A record. Redistribute
        // unused time from fast failures, including unavailable local families.
        let budget =
            deadline.saturating_duration_since(Instant::now()) / (remotes.len() + 1) as u32;
        let attempt = async {
            let bind = if remote.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            let ep = endpoint(UdpSocket::bind(bind)?, None)?;
            let conn = ep.connect_with(config.clone(), remote, host)?.await?;
            check_alpn(&conn)?;
            Ok(conn)
        };
        last = match timeout(budget, attempt).await {
            Ok(Ok(conn)) => return Ok(conn),
            Ok(Err(err)) => err,
            Err(err) => err.into(),
        };
    }
    Err(last)
}

impl Session {
    pub(super) async fn connect(addr: &str, url: &Url, auth: Auth) -> Result<Self> {
        timeout(DIAL, async {
            let conn = dial(addr, url).await?;
            let (mut tx, mut rx) = conn.open_bi().await?;
            write_json(&mut tx, &auth).await?;
            let ack: Ack = read_json(&mut rx).await?;
            let offered = match auth {
                Auth::Client { zstd, .. } | Auth::Peer { zstd, .. } => zstd,
            };
            ensure!(
                ack.ok && (!ack.zstd || offered),
                "QUIC authentication rejected"
            );
            Ok(Self {
                conn,
                zstd: ack.zstd,
                events: ack.events,
            })
        })
        .await?
    }

    pub(super) async fn open(&self) -> Result<Link> {
        let (tx, rx) = timeout(DIAL, self.conn.open_bi()).await??;
        let zstd = self.zstd;
        let frames = stream::try_unfold(rx, move |mut rx| async move {
            let frame = codec::read(&mut rx, zstd).await?;
            Ok(Some((frame, rx)))
        })
        .boxed();
        Ok(Link::Quic(tx, frames))
    }
}

pub(super) fn peer_auth(mesh: &Mesh, node: &str) -> Result<Auth> {
    let (_, headers) = mesh.signed_request(node, Method::GET, PEER_PATH, &[])?;
    Ok(Auth::Peer {
        node: mesh.config.node_id.clone(),
        timestamp: headers[HEADER_TIMESTAMP].to_str()?.into(),
        nonce: headers[HEADER_NONCE].to_str()?.into(),
        signature: headers[HEADER_SIGNATURE].to_str()?.into(),
        zstd: true,
    })
}

pub(crate) async fn peer_stream(mesh: &Mesh, peer: &PeerEntry) -> Result<Link> {
    Session::connect(
        &peer.quic_addr,
        &Url::parse(&peer.url)?,
        peer_auth(mesh, &peer.id)?,
    )
    .await?
    .open()
    .await
}

struct Fallback {
    url: Url,
    headers: HeaderMap,
    connector: Option<Connector>,
}

impl Fallback {
    async fn open(&self) -> Result<Link> {
        Link::websocket(
            self.url.as_str(),
            self.headers.clone(),
            self.connector.clone(),
        )
        .await
    }
}

/// One authenticated connection shared by independent tabs. Each fallback tab
/// has its own WSS socket so a slow consumer cannot stall another tab.
pub struct QuicTermClient {
    pub(super) session: Option<Session>,
    ready_ws: Option<Link>,
    fallback: Arc<Fallback>,
    last: u32,
}

pub(super) fn wss_request(wss_url: &str, path: &str, token: &str) -> Result<(Url, HeaderMap)> {
    let url = Url::parse(wss_url)?;
    ensure!(
        url.scheme() == "wss"
            && url.path() == path
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected wss://host{path}"
    );
    let mut headers = HeaderMap::new();
    let mut value = http::HeaderValue::from_str(&format!("Bearer {token}"))?;
    value.set_sensitive(true);
    headers.insert(AUTHORIZATION, value);
    Ok((url, headers))
}

/// Dial the UDP address with the certificate name of the trusted WSS URL.
/// Empty or unavailable UDP routes go directly to the supplied WSS endpoint.
pub async fn connect_prefer_quic(
    quic_addr: &str,
    wss_url: &str,
    token: &str,
    zstd: bool,
) -> Result<QuicTermClient> {
    let (url, headers) = wss_request(wss_url, "/v1/ws/term", token)?;
    let fallback = Arc::new(Fallback {
        url,
        headers,
        connector: tokio::task::spawn_blocking(tls::ws_connector).await??,
    });
    let session = if quic_addr.is_empty() {
        None
    } else {
        Session::connect(
            quic_addr,
            &fallback.url,
            Auth::Client {
                token: token.into(),
                zstd,
                single_stream_events: false,
            },
        )
        .await
        .ok()
    };
    let ready_ws = if session.is_none() {
        Some(fallback.open().await?)
    } else {
        None
    };
    Ok(QuicTermClient {
        session,
        ready_ws,
        fallback,
        last: 0,
    })
}

impl QuicTermClient {
    pub fn is_quic(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|s| s.conn.close_reason().is_none())
    }

    /// IDs must increase for the lifetime of this client, including after fallback.
    pub async fn open_tab(&mut self, stream_id: u32, sub: Subscribe) -> Result<TermTab> {
        ensure!(stream_id > self.last, "invalid stream ID");
        let subscribe = TermFrame {
            stream_id,
            flags: 0,
            payload: Payload::Subscribe(sub.clone()),
        };
        subscribe.encode()?;
        self.last = stream_id;
        let mut link = None;
        if let Some(session) = &self.session
            && let Ok(mut quic) = session.open().await
            && matches!(timeout(DIAL, quic.send(&subscribe)).await, Ok(Ok(())))
        {
            link = Some(quic);
        }
        if link.is_none() {
            let mut ws = match self.ready_ws.take() {
                Some(ws) => ws,
                None => self.fallback.open().await?,
            };
            timeout(term::WRITE_TIMEOUT, ws.send(&subscribe)).await??;
            link = Some(ws);
        }
        Ok(TermTab {
            state: State::Live(link.unwrap()),
            instance: None,
            fallback: self.fallback.clone(),
            stream_id,
            sub,
            writable: false,
            paused: false,
            paused_fallback_needs_owner: false,
        })
    }
}

enum State {
    Live(Link),
    Lost,
    Resubscribe,
    Closed,
}

/// recv reports Reconnecting on loss, then subscribes afresh over WSS.
/// A failed send has unknown delivery status. Never retry interactive input.
pub struct TermTab {
    state: State,
    instance: Option<axon_proto::address::InstanceId>,
    fallback: Arc<Fallback>,
    stream_id: u32,
    sub: Subscribe,
    writable: bool,
    paused: bool,
    paused_fallback_needs_owner: bool,
}

impl TermTab {
    pub fn is_quic(&self) -> bool {
        matches!(self.state, State::Live(Link::Quic(..)))
    }

    fn frame(&self, payload: Payload) -> TermFrame {
        TermFrame {
            stream_id: self.stream_id,
            flags: 0,
            payload,
        }
    }

    async fn subscribe_wss(&mut self, paused: bool) -> Result<Link> {
        let mut ws = self.fallback.open().await?;
        let mut sub = self.sub.clone();
        if paused {
            sub.is_owner = false;
        }
        let subscribe = self.frame(Payload::Subscribe(sub));
        timeout(term::WRITE_TIMEOUT, ws.send(&subscribe)).await??;
        if paused {
            timeout(term::WRITE_TIMEOUT, ws.send(&self.frame(Payload::Pause))).await??;
        }
        Ok(ws)
    }

    /// Never retry an interrupted write, including cancellation by select!.
    pub async fn send(&mut self, payload: Payload) -> Result<()> {
        ensure!(matches!(self.state, State::Live(_)), "terminal unavailable");
        match &payload {
            Payload::Resize { .. } | Payload::Input(_) => ensure!(self.writable, "lease required"),
            Payload::Resume if self.paused_fallback_needs_owner => {
                // The shim fixes wants_lease at Subscribe. Discard this observer
                // and its queued frames before requesting a fresh owner grant.
                self.state = State::Closed;
                self.writable = false;
                let ws = self.subscribe_wss(false).await?;
                self.paused = false;
                self.paused_fallback_needs_owner = false;
                self.state = State::Live(ws);
                return Ok(());
            }
            Payload::Pause | Payload::Resume => {
                self.paused = matches!(payload, Payload::Pause);
                self.writable = false;
            }
            Payload::Unsubscribe => {}
            _ => anyhow::bail!("unexpected tab command"),
        }
        let closing = matches!(payload, Payload::Unsubscribe);
        let frame = self.frame(payload);
        let failed = if self.is_quic() && !closing {
            State::Lost
        } else {
            State::Closed
        };
        let State::Live(mut link) = std::mem::replace(&mut self.state, failed) else {
            unreachable!()
        };
        timeout(term::WRITE_TIMEOUT, link.send(&frame)).await??;
        if !closing {
            self.state = State::Live(link);
        }
        Ok(())
    }

    pub async fn recv(&mut self) -> Result<TermFrame> {
        loop {
            let result = match &mut self.state {
                State::Closed => anyhow::bail!("terminal tab closed"),
                State::Lost => {
                    self.writable = false;
                    self.state = State::Resubscribe;
                    return Ok(self.frame(Payload::StreamState(term::reconnecting(
                        self.sub.pane_key.clone(),
                        "QUIC disconnected",
                    ))));
                }
                State::Resubscribe => {
                    let ws = self.subscribe_wss(self.paused).await?;
                    self.paused_fallback_needs_owner = self.paused && self.sub.is_owner;
                    self.state = State::Live(ws);
                    continue;
                }
                State::Live(link) => link.next().await,
            };
            let frame = match result {
                Ok(Some(frame)) => frame,
                Ok(None) => continue,
                Err(err) if err.is::<codec::Disconnected>() && self.is_quic() => {
                    self.state = State::Lost;
                    continue;
                }
                Err(err) => {
                    self.state = State::Closed;
                    return Err(err);
                }
            };
            if let Err(err) = self.accept(&frame) {
                self.state = State::Closed;
                return Err(err);
            }
            if self.paused
                && matches!(&frame.payload, Payload::StreamState(s) if s.lease_granted==Some(true))
            {
                // A grant already in flight before Pause is no longer usable.
                continue;
            }
            return Ok(frame);
        }
    }

    fn accept(&mut self, frame: &TermFrame) -> Result<()> {
        ensure!(frame.stream_id == self.stream_id, "unexpected stream ID");
        match &frame.payload {
            Payload::StreamState(state) => {
                let grant = term::peer_generation(&self.sub, &mut self.instance, state)?;
                self.writable = !self.paused && grant > 0;
                if state.state != StreamStatus::Connected {
                    self.state = State::Closed;
                }
            }
            Payload::Error(e) => {
                self.writable = false;
                if e.code != "lease_required" {
                    self.state = State::Closed;
                }
            }
            Payload::HydrateSnapshot { cols, rows, .. } if self.instance.is_some() => {
                // Only a snapshot confirms the PTY size. A Resize in flight may be lost.
                self.sub.cols = *cols;
                self.sub.rows = *rows;
            }
            Payload::Output(_) if self.instance.is_some() => {}
            _ => anyhow::bail!("unexpected server frame"),
        }
        Ok(())
    }
}
