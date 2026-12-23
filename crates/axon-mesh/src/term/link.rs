//! Outgoing terminal transports. Preserve a partial frame when another branch
//! of the proxy's select wins (notably when forwarding interactive input).
use super::{MAX_FRAME, Mesh};
use anyhow::{Result, bail};
use axon_proto::term_frame::TermFrame;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, Method};
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{Message, client::IntoClientRequest, protocol::WebSocketConfig},
};

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(crate) async fn connect_ws(
    url: &str,
    headers: HeaderMap,
    connector: Option<Connector>,
    limit: usize,
) -> Result<Socket> {
    let mut request = url.into_client_request()?;
    request.headers_mut().extend(headers);
    let config = WebSocketConfig::default()
        .max_frame_size(Some(limit))
        .max_message_size(Some(limit));
    let (ws, _) = timeout(
        Duration::from_secs(4),
        connect_async_tls_with_config(request, Some(config), true, connector),
    )
    .await??;
    Ok(ws)
}

pub(crate) enum Link {
    Ws(Box<Socket>),
    #[cfg(feature = "quic")]
    Quic(
        quinn::SendStream,
        futures_util::stream::BoxStream<'static, Result<TermFrame>>,
    ),
}

impl Link {
    pub(super) async fn peer(mesh: &Mesh, node: &str) -> Result<Self> {
        #[cfg(feature = "quic")]
        if let Some(peer) = mesh.peers.get(node)
            && !peer.quic_addr.is_empty()
        {
            if let Ok(link) = crate::quic::peer_stream(mesh, peer).await {
                return Ok(link);
            }
            // Leave legacy WS inventories alone, but a blocked UDP path
            // must never downgrade a configured QUIC session to plaintext.
            anyhow::ensure!(
                peer.url.starts_with("https://"),
                "QUIC fallback requires a secure peer URL"
            );
        }
        let (url, headers) = mesh.signed_request(node, Method::GET, "/peer/v1/term", &[])?;
        Self::websocket(
            &url.replacen("http", "ws", 1),
            headers,
            mesh.ws_connector.clone(),
        )
        .await
    }

    pub(crate) async fn websocket(
        url: &str,
        headers: HeaderMap,
        connector: Option<Connector>,
    ) -> Result<Self> {
        let ws = connect_ws(url, headers, connector, MAX_FRAME).await?;
        Ok(Self::Ws(Box::new(ws)))
    }

    pub(crate) fn is_ws(&self) -> bool {
        matches!(self, Self::Ws(_))
    }

    pub(crate) async fn send(&mut self, frame: &TermFrame) -> Result<()> {
        let bytes = frame.encode()?;
        match self {
            Self::Ws(ws) => ws.send(Message::Binary(bytes.into())).await?,
            #[cfg(feature = "quic")]
            Self::Quic(tx, _) => tx.write_all(&bytes).await?,
        }
        Ok(())
    }

    pub(crate) async fn next(&mut self) -> Result<Option<TermFrame>> {
        match self {
            Self::Ws(ws) => match ws.next().await {
                Some(Ok(Message::Binary(bytes))) => Ok(Some(TermFrame::decode(&bytes)?)),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => Ok(None),
                _ => bail!("terminal websocket disconnected"),
            },
            #[cfg(feature = "quic")]
            Self::Quic(_, frames) => match frames.next().await {
                Some(result) => result.map(Some),
                None => bail!("QUIC stream closed"),
            },
        }
    }
}

/// Authenticated WebSocket binary terminal stream for direct remote CLI attach.
pub struct WsTermStream(Link);

impl WsTermStream {
    pub async fn connect(ws_url: &str, token: Option<&str>) -> Result<Self> {
        let mut headers = HeaderMap::new();
        if let Some(tok) = token.filter(|s| !s.is_empty()) {
            let mut value = http::HeaderValue::from_str(&format!("Bearer {tok}"))?;
            value.set_sensitive(true);
            headers.insert(http::header::AUTHORIZATION, value);
        }
        let connector = tokio::task::spawn_blocking(crate::tls::ws_connector).await??;
        Ok(Self(Link::websocket(ws_url, headers, connector).await?))
    }

    pub async fn send(&mut self, frame: &TermFrame) -> Result<()> {
        self.0.send(frame).await
    }

    pub async fn recv(&mut self) -> Result<Option<TermFrame>> {
        self.0.next().await
    }
}
