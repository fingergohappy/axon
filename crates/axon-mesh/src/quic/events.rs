//! A single length-prefixed JSON subscription per authenticated client.
use super::*;
use crate::{
    events as feed, focus,
    term::link::{Socket, connect_ws},
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{self, BoxStream},
};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::atomic::Ordering};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

const COMMAND: usize = 64 * 1024;
const EVENT: usize = 4 * 1024 * 1024;
const WRITE: Duration = Duration::from_secs(5);
const DRAIN: Duration = Duration::from_millis(450);

struct Active(Arc<AtomicBool>);

impl Drop for Active {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type")]
enum Request {
    #[serde(rename = "events.subscribe")]
    Subscribe {
        #[serde(rename = "afterSeq", skip_serializing_if = "Option::is_none")]
        after: Option<i64>,
        #[serde(rename = "deviceId", default)]
        device: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<Vec<String>>,
    },
}

async fn subscription(
    rx: &mut RecvStream,
    leading_zero_consumed: bool,
) -> Result<(Option<i64>, String, Option<HashSet<String>>)> {
    // Only the multiplex dispatcher consumes the first byte of the length.
    let mut prefix = [0; 4];
    rx.read_exact(&mut prefix[usize::from(leading_zero_consumed)..])
        .await?;
    let Request::Subscribe {
        after,
        device,
        focus: open,
    } = read_body(rx, prefix, MAX_CONTROL).await?;
    ensure!(after.is_none_or(|n| n >= 0), "negative afterSeq");
    Ok((
        after,
        feed::validate_device_id(&device)?,
        open.map(focus::parse).transpose()?,
    ))
}

async fn finish_events(tx: &mut SendStream, wait_stopped: bool) -> Result<()> {
    tx.finish()?;
    if wait_stopped {
        // Dropping the last connection handle can race the final frame and FIN.
        timeout(DRAIN, tx.stopped()).await??;
    }
    Ok(())
}

async fn reject(tx: &mut SendStream, code: &str, message: &str, wait_stopped: bool) -> Result<()> {
    write_frame(
        tx,
        &json!({"type":"events.error","code":code,"message":message}),
        MAX_CONTROL,
    )
    .await?;
    finish_events(tx, wait_stopped).await
}

async fn next_json(rx: &mut RecvStream, max: usize) -> Result<Option<Value>> {
    let mut prefix = [0; 4];
    let Some(n) = rx.read(&mut prefix).await? else {
        return Ok(None);
    };
    rx.read_exact(&mut prefix[n..]).await?;
    Ok(Some(read_body(rx, prefix, max).await?))
}

pub(super) async fn serve(
    mesh: Mesh,
    tx: SendStream,
    rx: RecvStream,
    local_only: bool,
    active: Arc<AtomicBool>,
    deadline: Instant,
) -> Result<()> {
    serve_inner(mesh, tx, rx, local_only, active, deadline, true, false).await
}

pub(super) async fn serve_stream0(
    mesh: Mesh,
    tx: SendStream,
    rx: RecvStream,
    deadline: Instant,
) -> Result<()> {
    let active = Arc::new(AtomicBool::new(false));
    serve_inner(mesh, tx, rx, false, active, deadline, false, true).await
}

#[allow(clippy::too_many_arguments)]
async fn serve_inner(
    mesh: Mesh,
    mut tx: SendStream,
    mut rx: RecvStream,
    local_only: bool,
    active: Arc<AtomicBool>,
    deadline: Instant,
    leading_zero_consumed: bool,
    wait_stopped: bool,
) -> Result<()> {
    let mut stop = mesh.stop.clone();
    let start = async {
        if local_only {
            reject(
                &mut tx,
                "forbidden",
                "events stream requires client auth",
                wait_stopped,
            )
            .await?;
            return Ok(None);
        }
        if active.swap(true, Ordering::Acquire) {
            reject(
                &mut tx,
                "duplicate_events_stream",
                "duplicate events stream",
                wait_stopped,
            )
            .await?;
            return Ok(None);
        }
        let guard = Active(active);
        let (after, device, open) = match subscription(&mut rx, leading_zero_consumed).await {
            Ok(request) => request,
            Err(_) => {
                drop(guard);
                reject(
                    &mut tx,
                    "invalid_request",
                    "invalid events.subscribe",
                    wait_stopped,
                )
                .await?;
                return Ok(None);
            }
        };
        let (feed, client) = feed::subscribe(&mesh, device, open).await?;
        let latest = feed.latest;
        let after = after.unwrap_or(latest);
        write_frame(
            &mut tx,
            &json!({"type":"events.subscribed","latestSeq":latest,"afterSeq":after}),
            EVENT,
        )
        .await?;
        Ok::<_, anyhow::Error>(Some((guard, feed, client, after)))
    };
    let Some((guard, feed, mut client, after)) = (tokio::select! {
        biased;
        _ = stop.wait_for(|s| *s) => return Ok(()),
        r = timeout_at(deadline, start) => r??,
    }) else {
        return Ok(());
    };

    let (out, mut events) = mpsc::channel(32);
    let reader = async {
        while let Some(msg) = next_json(&mut rx, COMMAND).await? {
            if msg["type"] == "events.unsubscribe" {
                break;
            }
            client.command(&mesh, &msg, &out).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (finish, mut finishing) = oneshot::channel();
    let writer = async {
        let stopping = loop {
            let mut event = tokio::select! {
                biased;
                stopping = &mut finishing => break stopping?,
                Some(event) = events.recv() => event,
            };
            feed::public_event(&mesh, &mut event);
            timeout(WRITE, write_frame(&mut tx, &event, EVENT)).await??;
        };
        if stopping {
            write_frame(
                &mut tx,
                &json!({"type":"events.closing","reason":"daemon stopping"}),
                EVENT,
            )
            .await?;
        }
        finish_events(&mut tx, stopping || wait_stopped).await
    };
    tokio::pin!(writer);
    let stopping = tokio::select! {
        biased;
        _ = stop.wait_for(|s| *s) => true,
        r = &mut writer => return r,
        r = reader => { r?; false },
        r = feed::forward(&mesh, feed, after, out.clone()) => return r,
    };
    // FIN acknowledges release. Let the writer finish any partial frame,
    // but never start another queued event once the reader has ended.
    drop(client);
    drop(guard);
    let _ = finish.send(stopping);
    if !stopping {
        tokio::select! {
            r = &mut writer => return r,
            _ = stop.wait_for(|s| *s) => {}
        }
    }
    timeout(DRAIN, writer).await?
}

/// Ready metadata is consumed by open_events. recv yields the original JSON
/// envelopes, including the final events.closing control message.
pub struct QuicEventsStream {
    pub latest_seq: i64,
    pub after_seq: i64,
    tx: Option<SendStream>,
    frames: BoxStream<'static, Result<Value>>,
}

impl QuicTermClient {
    pub async fn open_events(
        &self,
        after_seq: Option<i64>,
        device_id: &str,
    ) -> Result<QuicEventsStream> {
        let session = self.session.as_ref().context("no QUIC session")?;
        QuicEventsStream::open(session, after_seq, device_id).await
    }
}

impl QuicEventsStream {
    async fn open(session: &client::Session, after: Option<i64>, device: &str) -> Result<Self> {
        ensure!(
            session.conn.close_reason().is_none(),
            "QUIC connection closed"
        );
        ensure!(session.events, "QUIC events unavailable");
        timeout(HANDSHAKE, async {
            let (mut tx, mut rx) = session.conn.open_bi().await?;
            write_frame(
                &mut tx,
                &Request::Subscribe {
                    after,
                    device: device.into(),
                    focus: None,
                },
                MAX_CONTROL,
            )
            .await?;
            let ready: Value = read_json(&mut rx).await?;
            ensure!(
                ready["type"] == "events.subscribed",
                "event subscription rejected: {}",
                ready["code"]
            );
            let latest_seq = ready["latestSeq"].as_i64().context("missing latestSeq")?;
            let after_seq = ready["afterSeq"].as_i64().context("missing afterSeq")?;
            ensure!(
                latest_seq >= 0 && after_seq == after.unwrap_or(latest_seq),
                "unexpected event cursor"
            );
            // Retain partial reads across cancellation of recv().
            let frames = stream::try_unfold(rx, |mut rx| async move {
                Ok(next_json(&mut rx, EVENT).await?.map(|msg| (msg, rx)))
            })
            .boxed();
            Ok(Self {
                latest_seq,
                after_seq,
                tx: Some(tx),
                frames,
            })
        })
        .await?
    }

    pub async fn recv(&mut self) -> Result<Value> {
        self.frames.next().await.context("event stream closed")?
    }

    async fn send(&mut self, msg: &Value) -> Result<()> {
        // Cancellation after a partial write invalidates the send side.
        let mut tx = self.tx.take().context("event stream closed")?;
        timeout(WRITE, write_frame(&mut tx, msg, COMMAND)).await??;
        self.tx = Some(tx);
        Ok(())
    }

    pub async fn send_client_state(&mut self, foreground: bool) -> Result<()> {
        self.send(&state(foreground)).await
    }

    /// The sessions that are open here. `events.focused` confirms them.
    pub async fn send_focus(&mut self, sessions: &[&str]) -> Result<()> {
        self.send(&open(sessions)).await
    }

    pub async fn ping(&mut self) -> Result<()> {
        self.send(&json!({"type":"ping"})).await
    }

    pub async fn unsubscribe(mut self) -> Result<()> {
        self.send(&json!({"type":"events.unsubscribe"})).await?;
        self.tx.as_mut().unwrap().finish()?;
        // Keep the connection alive and drain in-flight events until the
        // server has released presence and the per-connection subscription.
        timeout(WRITE, async {
            while let Some(frame) = self.frames.next().await {
                frame?;
            }
            Ok(())
        })
        .await
        .context("timed out waiting for events FIN")?
    }
}

fn state(foreground: bool) -> Value {
    json!({"type":"client.state","state": if foreground {"foreground"} else {"background"}})
}

fn open(sessions: &[&str]) -> Value {
    json!({"type":"events.focus","sessionIds":sessions})
}

pub struct EventsStream(EventsTransport);

enum EventsTransport {
    Quic(QuicEventsStream),
    Wss(Box<Socket>),
}

/// Prefer an authenticated QUIC session. A legacy or unreachable listener
/// uses the same trusted WSS identity and subscription parameters.
pub async fn connect_events_prefer_quic(
    quic_addr: &str,
    wss_events_url: &str,
    token: &str,
    after_seq: Option<i64>,
    device_id: &str,
) -> Result<EventsStream> {
    let (mut url, headers) = client::wss_request(wss_events_url, "/v1/ws", token)?;
    ensure!(after_seq.is_none_or(|n| n >= 0), "negative after_seq");
    let device_id = feed::validate_device_id(device_id)?;
    if !quic_addr.is_empty()
        && let Ok(session) = client::Session::connect(
            quic_addr,
            &url,
            Auth::Client {
                token: token.into(),
                zstd: false,
                single_stream_events: false,
            },
        )
        .await
        && session.events
    {
        let events = QuicEventsStream::open(&session, after_seq, &device_id).await?;
        return Ok(EventsStream(EventsTransport::Quic(events)));
    }
    if let Some(after) = after_seq {
        url.query_pairs_mut()
            .append_pair("after_seq", &after.to_string());
    }
    url.query_pairs_mut().append_pair("device_id", &device_id);
    let connector = tokio::task::spawn_blocking(tls::ws_connector).await??;
    let ws = connect_ws(url.as_str(), headers, connector, EVENT).await?;
    Ok(EventsStream(EventsTransport::Wss(Box::new(ws))))
}

impl EventsStream {
    pub fn is_quic(&self) -> bool {
        matches!(self.0, EventsTransport::Quic(_))
    }

    /// The QUIC subscription's (latest_seq, after_seq). WSS has no ready frame.
    pub fn cursors(&self) -> Option<(i64, i64)> {
        match &self.0 {
            EventsTransport::Quic(q) => Some((q.latest_seq, q.after_seq)),
            EventsTransport::Wss(_) => None,
        }
    }

    pub async fn recv(&mut self) -> Result<Value> {
        match &mut self.0 {
            EventsTransport::Quic(q) => q.recv().await,
            EventsTransport::Wss(ws) => loop {
                match ws.next().await.context("event socket closed")?? {
                    Message::Text(text) => return Ok(serde_json::from_str(&text)?),
                    Message::Ping(_) => timeout(WRITE, ws.flush()).await??,
                    Message::Pong(_) => {}
                    _ => anyhow::bail!("event socket closed"),
                }
            },
        }
    }

    async fn send(&mut self, msg: Value) -> Result<()> {
        match &mut self.0 {
            EventsTransport::Quic(q) => q.send(&msg).await?,
            EventsTransport::Wss(ws) => {
                timeout(WRITE, ws.send(Message::Text(msg.to_string().into()))).await??
            }
        }
        Ok(())
    }

    pub async fn send_client_state(&mut self, foreground: bool) -> Result<()> {
        self.send(state(foreground)).await
    }

    pub async fn send_focus(&mut self, sessions: &[&str]) -> Result<()> {
        self.send(open(sessions)).await
    }

    pub async fn ping(&mut self) -> Result<()> {
        self.send(json!({"type":"ping"})).await
    }

    pub async fn unsubscribe(self) -> Result<()> {
        match self.0 {
            EventsTransport::Quic(q) => q.unsubscribe().await?,
            EventsTransport::Wss(mut ws) => timeout(WRITE, ws.close()).await??,
        }
        Ok(())
    }
}
