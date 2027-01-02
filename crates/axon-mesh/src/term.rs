//! One owner subscription per stream. The shim owns lease arbitration, the
//! snapshot cut and lag recovery. Never reconnect and replay interactive input.
pub(crate) mod legacy;
pub(crate) mod link;
use crate::{Mesh, Private};
use anyhow::{Result, bail, ensure};
use axon_mux::Mux;
use axon_proto::address::{InstanceId, PaneBackend, PaneKey};
use axon_proto::term_frame::{
    FrameHeader, HEADER_LEN, MAX_PAYLOAD_LEN, Payload, StreamError, StreamState, StreamStatus,
    Subscribe, TermFrame,
};
use axum::{
    extract::{
        FromRequestParts, Request, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::{IntoResponse, Response},
};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use http::{StatusCode, header};
use hyper_util::rt::TokioIo;
pub(crate) use legacy::resolve;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::{AbortHandle, JoinSet},
    time::{Instant, interval_at, sleep_until, timeout},
};
const MAX_FRAME: usize = HEADER_LEN + MAX_PAYLOAD_LEN;
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const PING_INTERVAL: Duration = Duration::from_secs(15);
const WS_IDLE: Duration = Duration::from_secs(45);
pub(crate) const MAX_STREAMS: usize = 64;

pub(crate) async fn client(State(mesh): State<Mesh>, mut request: Request) -> Response {
    if request.extensions().get::<Private>().is_some()
        && request
            .headers()
            .get(header::UPGRADE)
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"axon-term"))
    {
        let upgrade = hyper::upgrade::on(&mut request);
        tokio::spawn(async move {
            if let Ok(io) = upgrade.await {
                let (rx, tx) = tokio::io::split(TokioIo::new(io));
                let _ = serve(mesh, false, Reader::Raw(rx), Writer::Raw(tx)).await;
            }
        });
        return (
            StatusCode::SWITCHING_PROTOCOLS,
            [
                (header::CONNECTION, "Upgrade"),
                (header::UPGRADE, "axon-term"),
            ],
        )
            .into_response();
    }
    websocket(mesh, request, false).await
}

pub(crate) async fn peer(State(mesh): State<Mesh>, request: Request) -> Response {
    websocket(mesh, request, true).await
}

async fn websocket(mesh: Mesh, request: Request, local_only: bool) -> Response {
    let (mut parts, _) = request.into_parts();
    match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(ws) => ws
            .max_frame_size(MAX_FRAME)
            .max_message_size(MAX_FRAME)
            .on_upgrade(move |socket| async move {
                let (tx, rx) = socket.split();
                let _ = serve(mesh, local_only, Reader::Ws(rx), Writer::Ws(tx)).await;
            }),
        Err(err) => err.into_response(),
    }
}

type Raw = TokioIo<hyper::upgrade::Upgraded>;

enum Reader {
    Raw(ReadHalf<Raw>),
    #[cfg(feature = "quic")]
    Quic {
        rx: quinn::RecvStream,
        first: Option<TermFrame>,
        id: u32,
    },
    Ws(SplitStream<WebSocket>),
}

enum Writer {
    Raw(WriteHalf<Raw>),
    #[cfg(feature = "quic")]
    Quic(quinn::SendStream, bool),
    Ws(SplitSink<WebSocket, Message>),
}

impl Reader {
    async fn read(&mut self) -> Result<TermFrame> {
        match self {
            #[cfg(feature = "quic")]
            Reader::Quic { rx, first, id } => {
                if let Some(frame) = first.take() {
                    return Ok(frame);
                }
                // Only server output can be compressed. Never decompress input.
                let frame = crate::quic::codec::read(rx, false).await?;
                ensure!(
                    frame.stream_id == *id && !matches!(frame.payload, Payload::Subscribe(_)),
                    "tab binding changed"
                );
                Ok(frame)
            }
            Reader::Raw(rx) => {
                let mut header = [0; HEADER_LEN];
                rx.read_exact(&mut header).await?;
                let FrameHeader { payload_len, .. } = TermFrame::decode_header(&header)?;
                let mut bytes = header.to_vec();
                bytes.resize(HEADER_LEN + payload_len as usize, 0);
                rx.read_exact(&mut bytes[HEADER_LEN..]).await?;
                Ok(TermFrame::decode(&bytes)?)
            }
            Reader::Ws(rx) => {
                while let Some(message) = timeout(WS_IDLE, rx.next()).await? {
                    match message? {
                        Message::Binary(bytes) => return Ok(TermFrame::decode(&bytes)?),
                        Message::Ping(_) | Message::Pong(_) => continue,
                        _ => break,
                    }
                }
                bail!("terminal websocket closed")
            }
        }
    }
}

impl Writer {
    async fn write(&mut self, frame: &TermFrame) -> Result<()> {
        match self {
            #[cfg(feature = "quic")]
            Writer::Quic(tx, zstd) => {
                tx.write_all(&crate::quic::codec::encode(frame, *zstd)?)
                    .await?
            }
            Writer::Raw(tx) => tx.write_all(&frame.encode()?).await?,
            Writer::Ws(tx) => tx.send(Message::Binary(frame.encode()?.into())).await?,
        }
        Ok(())
    }
}

// Sample the acknowledged generation at ingress, before queueing input. An
// input queued before a Resume ACK must not acquire the later lease.
type Grant = Arc<AtomicU64>;

struct Command {
    payload: Payload,
    generation: u64,
    _budget: OwnedSemaphorePermit,
}

const MAX_QUEUED_COMMANDS: usize = 256;

struct QueueInner {
    items: VecDeque<Command>,
    closed: bool,
}

#[derive(Clone)]
struct CommandSender {
    inner: Arc<Mutex<QueueInner>>,
    notify: Arc<tokio::sync::Notify>,
}

struct CommandReceiver {
    inner: Arc<Mutex<QueueInner>>,
    notify: Arc<tokio::sync::Notify>,
}

fn command_queue() -> (CommandSender, CommandReceiver) {
    let inner = Arc::new(Mutex::new(QueueInner {
        items: VecDeque::new(),
        closed: false,
    }));
    let notify = Arc::new(tokio::sync::Notify::new());
    (
        CommandSender {
            inner: inner.clone(),
            notify: notify.clone(),
        },
        CommandReceiver { inner, notify },
    )
}

impl CommandSender {
    fn is_closed(&self) -> bool {
        self.inner.lock().unwrap().closed
    }

    /// Coalesce adjacent `Input` frames with the same lease generation (up to
    /// `MAX_PAYLOAD_LEN` per frame) so large pastes split across >64 frames
    /// never abort the stream while the downstream program is busy.
    fn try_send(&self, cmd: Command) -> std::result::Result<(), ()> {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed {
            return Err(());
        }
        if let Payload::Input(bytes) = &cmd.payload
            && let Some(back) = guard.items.back_mut()
            && back.generation == cmd.generation
            && let Payload::Input(prev) = &mut back.payload
            && prev.len() + bytes.len() <= MAX_PAYLOAD_LEN
        {
            prev.extend_from_slice(bytes);
            back._budget.merge(cmd._budget);
            return Ok(());
        }
        if guard.items.len() >= MAX_QUEUED_COMMANDS {
            return Err(());
        }
        guard.items.push_back(cmd);
        drop(guard);
        self.notify.notify_one();
        Ok(())
    }
}

impl CommandReceiver {
    async fn recv(&mut self) -> Option<Command> {
        loop {
            let notified = self.notify.notified();
            {
                let mut guard = self.inner.lock().unwrap();
                if let Some(cmd) = guard.items.pop_front() {
                    return Some(cmd);
                }
                if guard.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

impl Drop for CommandReceiver {
    fn drop(&mut self) {
        let mut guard = self.inner.lock().unwrap();
        guard.closed = true;
        guard.items.clear();
    }
}

struct Route {
    key: PaneKey,
    commands: CommandSender,
    grant: Grant,
    task: AbortHandle,
}

type Output = mpsc::Sender<(TermFrame, Option<Grant>)>;

#[cfg(feature = "quic")]
pub(crate) async fn serve_tab(
    mesh: Mesh,
    local_only: bool,
    first: TermFrame,
    rx: quinn::RecvStream,
    tx: quinn::SendStream,
    zstd: bool,
) -> Result<()> {
    let id = first.stream_id;
    serve(
        mesh,
        local_only,
        Reader::Quic {
            rx,
            first: Some(first),
            id,
        },
        Writer::Quic(tx, zstd),
    )
    .await
}

async fn serve(mesh: Mesh, local_only: bool, mut rx: Reader, mut tx: Writer) -> Result<()> {
    let (out, mut frames) = mpsc::channel::<(TermFrame, Option<Grant>)>(4);
    // Independent read/write futures keep a partial UDS read intact while
    // output arrives. Dropping the connection cancels every subscription.
    let writer = async move {
        // An idle pane can legitimately emit no output for hours. Detect
        // a blackholed WS link with control frames, not PTY activity.
        let mut ping = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
        loop {
            let (frame, grant) = tokio::select! {
                _ = ping.tick(), if matches!(tx, Writer::Ws(_)) => {
                    if let Writer::Ws(ws) = &mut tx {
                        timeout(WRITE_TIMEOUT, ws.send(Message::Ping(Default::default()))).await??;
                    }
                    continue;
                }
                frame = frames.recv() => match frame {
                    Some(frame) => frame,
                    None => return Ok::<_, anyhow::Error>(tx),
                }
            };
            timeout(WRITE_TIMEOUT, tx.write(&frame)).await??;
            #[cfg(feature = "quic")]
            if matches!(tx, Writer::Quic(..))
                && (matches!(&frame.payload, Payload::StreamState(s) if s.state != StreamStatus::Connected)
                    || matches!(&frame.payload, Payload::Error(e) if e.code != "lease_required"))
            {
                return Ok(tx);
            }
            if let (Payload::StreamState(state), Some(grant)) = (frame.payload, grant) {
                grant.store(generation(&state), Ordering::Release);
            }
        }
    };
    let mut streams = HashMap::<u32, Route>::new();
    let mut tasks = JoinSet::new();
    let reader = async {
        let budget = Arc::new(Semaphore::new(2 * MAX_PAYLOAD_LEN));
        let mut last = 0;
        loop {
            let frame = rx.read().await?;
            let id = frame.stream_id;
            while tasks.try_join_next().is_some() {}
            match frame.payload {
                Payload::Subscribe(sub) => {
                    streams.retain(|_, route| !route.commands.is_closed());
                    if id <= last {
                        error(&out, id, "invalid_stream_id").await?;
                        continue;
                    }
                    last = id;
                    if streams.len() >= MAX_STREAMS {
                        error(&out, id, "too_many_streams").await?;
                        continue;
                    }
                    if local_only && sub.pane_key.node_id() != mesh.config.node_id {
                        error(&out, id, "wrong_owner").await?;
                        continue;
                    }
                    if sub.pane_key.backend() != PaneBackend::Native {
                        error(&out, id, "unsupported_backend").await?;
                        continue;
                    }
                    let (commands, rx) = command_queue();
                    let grant = Grant::default();
                    let stream = Stream {
                        id,
                        grant: grant.clone(),
                        out: out.clone(),
                        rx,
                    };
                    let key = sub.pane_key.clone();
                    let task = tasks.spawn(stream.run(mesh.clone(), sub));
                    streams.insert(
                        id,
                        Route {
                            key,
                            commands,
                            grant,
                            task,
                        },
                    );
                }
                Payload::Unsubscribe => {
                    #[cfg(feature = "quic")]
                    if matches!(rx, Reader::Quic { .. }) {
                        return Ok(());
                    }
                    if let Some(route) = streams.remove(&id) {
                        route.task.abort();
                    }
                }
                payload @ (Payload::Input(_)
                | Payload::ConfirmedInput { .. }
                | Payload::Resize { .. }
                | Payload::Shown(_)
                | Payload::Pause
                | Payload::Resume) => {
                    let Some(route) = streams.get(&id) else {
                        error(&out, id, "unknown_stream").await?;
                        continue;
                    };
                    let generation = route.grant.load(Ordering::Acquire);
                    if matches!(payload, Payload::Pause | Payload::Resume) {
                        route.grant.store(0, Ordering::Release);
                    } else if generation == 0 && !matches!(payload, Payload::Shown(_)) {
                        error(&out, id, "lease_required").await?;
                        continue;
                    }
                    let len = match &payload {
                        Payload::Input(bytes) | Payload::ConfirmedInput { bytes, .. } => {
                            bytes.len()
                        }
                        _ => 0,
                    };
                    let permit = budget.clone().try_acquire_many_owned(len as u32);
                    if let Ok(permit) = permit
                        && route
                            .commands
                            .try_send(Command {
                                payload,
                                generation,
                                _budget: permit,
                            })
                            .is_ok()
                    {
                        continue;
                    }
                    // A dropped input would silently corrupt the command.
                    // Stop only this stream, letting other panes continue.
                    route.task.abort();
                    streams.remove(&id);
                    error(&out, id, "stream_unavailable").await?;
                }
                _ => error(&out, id, "unexpected_frame").await?,
            }
        }
    };
    let mut stop = mesh.stop.clone();
    tokio::pin!(writer);
    tokio::select! {
        biased;
        _ = stop.wait_for(|v| *v) => {}
        result = &mut writer => return result.map(|_| ()),
        result = reader => return result,
    }

    // Stop accepting input and release shim leases. Finish any partial UDS
    // frame before appending shutdown notifications on the same connection.
    streams.retain(|_, route| !route.commands.is_closed());
    tasks.abort_all();
    drop(out);
    timeout(Duration::from_millis(500), async {
        let mut tx = writer.await?;
        for (stream_id, route) in streams {
            let frame = TermFrame {
                stream_id,
                flags: 0,
                payload: Payload::StreamState(reconnecting(route.key, "daemon stopping")),
            };
            tx.write(&frame).await?;
        }
        #[cfg(feature = "quic")]
        if let Writer::Quic(mut stream, _) = tx {
            stream.finish()?;
            stream.stopped().await?;
        }
        Ok(())
    })
    .await?
}

pub(crate) fn reconnecting(key: PaneKey, reason: &str) -> StreamState {
    StreamState {
        state: StreamStatus::Reconnecting,
        pane_key: Some(key),
        instance_id: None,
        lease_granted: Some(false),
        lease_gen: None,
        reason: Some(reason.into()),
        hears_shown: false,
        confirms_input: false,
    }
}

fn generation(state: &StreamState) -> u64 {
    if state.state == StreamStatus::Connected && state.lease_granted == Some(true) {
        state.lease_gen.unwrap_or(0)
    } else {
        0
    }
}

async fn error(out: &Output, id: u32, code: &str) -> Result<()> {
    let payload = Payload::Error(StreamError {
        code: code.into(),
        message: code.replace('_', " "),
    });
    out.send((
        TermFrame {
            stream_id: id,
            flags: 0,
            payload,
        },
        None,
    ))
    .await?;
    Ok(())
}

// Bind the proxy stream to one launch for its entire lifetime. In
// particular, a stale ACK after a restart cannot authorize old input.
pub(crate) fn peer_generation(
    sub: &Subscribe,
    instance: &mut Option<InstanceId>,
    state: &StreamState,
) -> Result<u64> {
    ensure!(
        state
            .pane_key
            .as_ref()
            .is_none_or(|key| key == &sub.pane_key),
        "unexpected peer pane"
    );
    if state.state != StreamStatus::Connected {
        return Ok(0);
    }
    let launch = state
        .instance_id
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing launch"))?;
    ensure!(
        instance.get_or_insert_with(|| launch.clone()) == launch,
        "peer launch changed"
    );
    if state.lease_granted == Some(true) {
        ensure!(sub.is_owner && generation(state) > 0, "unexpected lease");
    }
    Ok(generation(state))
}

struct Attachment(Mesh, InstanceId);
impl Drop for Attachment {
    fn drop(&mut self) {
        let mut count = self.0.attachments.lock().unwrap();
        if let Some(n) = count.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                count.remove(&self.1);
            }
            drop(count);
            self.0.topology_wake.notify_one();
        }
    }
}

struct Stream {
    id: u32,
    grant: Grant,
    out: Output,
    rx: CommandReceiver,
}

/// Somebody looks at it from now on, so it does not fall asleep if there is still time. If
/// there is none, what is typed now would be lost. The client comes back, and that wakes it.
async fn is_looked_at(mesh: &Mesh, key: &PaneKey, instance: &InstanceId) -> Result<()> {
    mesh.hand_for_keys(key, instance).await.map(drop)
}

impl Stream {
    async fn send(&self, frame: TermFrame) -> Result<()> {
        self.out.send((frame, Some(self.grant.clone()))).await?;
        Ok(())
    }

    /// The client goes by the last one it gets, also in whether it can tell what it shows.
    async fn state(&self, mut state: StreamState) -> Result<()> {
        state.hears_shown = true;
        state.confirms_input = true;
        self.send(TermFrame {
            stream_id: self.id,
            flags: 0,
            payload: Payload::StreamState(state),
        })
        .await
    }

    async fn run(mut self, mesh: Mesh, sub: Subscribe) {
        let key = sub.pane_key.clone();
        let result = if key.node_id() == mesh.config.node_id {
            self.local(mesh, sub).await
        } else {
            self.proxy(mesh, sub).await
        };
        if result.is_err() {
            self.grant.store(0, Ordering::Release);
            let _ = self
                .state(reconnecting(key, "terminal connection lost"))
                .await;
        }
    }

    async fn local(&mut self, mesh: Mesh, sub: Subscribe) -> Result<()> {
        // A physical socket alone is not proof of workspace membership.
        // Only return `pane_not_found` when the database confirms the pane is
        // absent, exited, or closing; DB errors or a temporarily missing shim
        // controller must yield `reconnecting` so reconnecting clients retry.
        if let Some(row) = mesh.sleeper(&sub.pane_key).await? {
            use axon_dispatch::sleep::SleepState;
            // Whoever only looks does not wake it. One that did not wake up is tried
            // again by a request of its own, not by every client that comes back.
            let is_open = match sub.is_owner {
                // As long as the client covers it, nobody can type here.
                true if row.state != SleepState::Failed => {
                    mesh.is_open_again(&sub.pane_key, false).await?
                }
                _ => row.state == SleepState::Waking,
            };
            if !is_open {
                return error(&self.out, self.id, "pane_asleep").await;
            }
        }
        let pane = match mesh.pane_state(&sub.pane_key).await? {
            Some(pane) if pane.lifecycle_state == axon_proto::v2::PaneLifecycleState::Live => pane,
            Some(pane) if pane.lifecycle_state == axon_proto::v2::PaneLifecycleState::Creating => {
                bail!("pane still starting");
            }
            Some(_) | None => {
                return error(&self.out, self.id, "pane_not_found").await;
            }
        };
        let mut is_hidden = sub.hidden;
        let mut stream = mesh.mux.subscribe_stream(self.id, sub).await?;
        ensure!(
            stream.ack.instance_id.as_ref() == Some(&pane.instance_id),
            "unverified launch"
        );
        *mesh
            .attachments
            .lock()
            .unwrap()
            .entry(pane.instance_id.clone())
            .or_default() += 1;
        mesh.topology_wake.notify_one();
        let instance = pane.instance_id.clone();
        let _attachment = Attachment(mesh.clone(), pane.instance_id);
        let key = pane.pane_key;
        let looks = || Some(mesh.watch(&key, &instance));
        let mut watch = if is_hidden { None } else { looks() };
        // It may have been put to sleep since the first look.
        is_looked_at(&mesh, &key, &instance).await?;
        self.state(stream.ack.clone()).await?;
        loop {
            tokio::select! {
                result = stream.recv() => {
                    let exited = result.as_ref().map_or(true, |r| matches!(&r.frame.payload, Payload::StreamState(s) if s.state == StreamStatus::Exited));
                    if exited && mesh.sleeper(&key).await?.is_some() {
                        // Its pane is still there.
                        return error(&self.out, self.id, "pane_asleep").await;
                    }
                    self.send(result?.frame).await?;
                    if exited { return Ok(()); }
                }
                Some(cmd) = self.rx.recv() => {
                    match cmd.payload {
                        Payload::Pause => {
                            watch = None;
                            self.state(stream.pause().await?).await?
                        }
                        Payload::Resume => {
                            if !is_hidden {
                                watch = watch.or_else(looks);
                            }
                            is_looked_at(&mesh, &key, &instance).await?;
                            self.state(stream.resume().await?).await?
                        }
                        Payload::Shown(false) => {
                            is_hidden = true;
                            watch = None;
                        }
                        Payload::Shown(true) => {
                            is_hidden = false;
                            watch = watch.or_else(looks);
                            is_looked_at(&mesh, &key, &instance).await?;
                        }
                        payload => {
                            let Some(lease) = stream.lease().filter(|l| l.lease_gen == cmd.generation) else {
                                error(&self.out, self.id, "lease_required").await?;
                                continue;
                            };
                            let (number, payload) = match payload {
                                Payload::ConfirmedInput { number, bytes } => {
                                    (Some(number), Payload::Input(bytes))
                                }
                                other => (None, other),
                            };
                            match payload {
                                Payload::Input(bytes) => {
                                    let Ok(_hand) = mesh.hand_for_keys(&key, &instance).await else {
                                        return error(&self.out, self.id, "pane_asleep").await;
                                    };
                                    let write = stream.input(&lease, &bytes);
                                    mesh.write_keys(&instance, &bytes, write).await?;
                                    if let Some(number) = number {
                                        let payload = Payload::InputWritten(number);
                                        self.send(TermFrame { stream_id: self.id, flags: 0, payload }).await?;
                                    }
                                }
                                Payload::Resize {cols, rows} => stream.resize_with_lease(&lease, cols, rows).await?,
                                _ => unreachable!(),
                            }
                        }
                    }
                }
            }
        }
    }

    async fn proxy(&mut self, mesh: Mesh, sub: Subscribe) -> Result<()> {
        let mut link = link::Link::peer(&mesh, sub.pane_key.node_id()).await?;
        let frame = |payload| TermFrame {
            stream_id: self.id,
            flags: 0,
            payload,
        };
        let mut instance = None;
        timeout(
            WRITE_TIMEOUT,
            link.send(&frame(Payload::Subscribe(sub.clone()))),
        )
        .await??;
        let mut active = 0;
        let mut deadline = Instant::now() + WS_IDLE;
        loop {
            tokio::select! {
                _ = sleep_until(deadline), if link.is_ws() => bail!("peer websocket timed out"),
                message = link.next() => {
                    deadline = Instant::now() + WS_IDLE;
                    let Some(frame) = message? else {continue};
                    ensure!(frame.stream_id == self.id, "unexpected peer stream");
                    let done = match &frame.payload {
                        Payload::StreamState(state) => {
                            active = peer_generation(&sub, &mut instance, state)?;
                            if active == 0 {
                                self.grant.store(0, Ordering::Release);
                            }
                            state.state != StreamStatus::Connected
                        }
                        Payload::Error(err) => err.code != "lease_required",
                        Payload::Output(_) | Payload::HydrateSnapshot { .. } | Payload::InputWritten(_)
                            if instance.is_some() => false,
                        _ => bail!("unexpected peer frame"),
                    };
                    self.send(frame).await?;
                    if done { return Ok(()); }
                }
                Some(cmd) = self.rx.recv() => {
                    if matches!(cmd.payload, Payload::Pause | Payload::Resume) {
                        active = 0;
                    } else if active != cmd.generation && !matches!(cmd.payload, Payload::Shown(_)) {
                        error(&self.out, self.id, "lease_required").await?;
                        continue;
                    }
                    timeout(WRITE_TIMEOUT, link.send(&frame(cmd.payload))).await??;
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[tokio::test]
    async fn large_paste_across_many_input_frames_coalesces_without_aborting_stream() {
        let budget = Arc::new(Semaphore::new(2 * MAX_PAYLOAD_LEN));
        let (tx, mut rx) = command_queue();
        let mut expected = Vec::new();
        // Send 128 x 1 KiB frames (double the old 64-frame queue limit) before draining.
        for i in 0u8..128 {
            let chunk = vec![b'a' + (i % 26); 1024];
            expected.extend_from_slice(&chunk);
            let permit = budget
                .clone()
                .try_acquire_many_owned(chunk.len() as u32)
                .unwrap();
            assert!(
                tx.try_send(Command {
                    payload: Payload::Input(chunk),
                    generation: 1,
                    _budget: permit,
                })
                .is_ok(),
                "frame {i} should coalesce without overflowing queue"
            );
        }
        // Interleave a Resize to ensure ordering is preserved across non-Input frames.
        let zero = budget.clone().try_acquire_many_owned(0).unwrap();
        assert!(
            tx.try_send(Command {
                payload: Payload::Resize {
                    cols: 100,
                    rows: 30
                },
                generation: 1,
                _budget: zero,
            })
            .is_ok()
        );
        let tail = b"tail".to_vec();
        let tail_permit = budget
            .clone()
            .try_acquire_many_owned(tail.len() as u32)
            .unwrap();
        assert!(
            tx.try_send(Command {
                payload: Payload::Input(tail.clone()),
                generation: 1,
                _budget: tail_permit,
            })
            .is_ok()
        );

        let mut received = Vec::new();
        let mut saw_resize = false;
        let mut saw_tail = false;
        while !saw_tail {
            let cmd = rx.recv().await.unwrap();
            match cmd.payload {
                Payload::Input(bytes) => {
                    assert!(bytes.len() <= MAX_PAYLOAD_LEN);
                    if !saw_resize {
                        received.extend_from_slice(&bytes);
                    } else {
                        assert_eq!(bytes, tail);
                        saw_tail = true;
                    }
                }
                Payload::Resize {
                    cols: 100,
                    rows: 30,
                } => {
                    assert_eq!(received, expected);
                    saw_resize = true;
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }
        assert!(saw_resize && saw_tail);
    }

    #[test]
    fn proxy_keeps_stream_alive_on_lease_required_error() {
        let lease_err = Payload::Error(StreamError {
            code: "lease_required".into(),
            message: "lease".into(),
        });
        let fatal_err = Payload::Error(StreamError {
            code: "pane_not_found".into(),
            message: "gone".into(),
        });
        assert!(!matches!(&lease_err, Payload::Error(e) if e.code != "lease_required"));
        assert!(matches!(&fatal_err, Payload::Error(e) if e.code != "lease_required"));
    }

    #[test]
    fn proxy_rejects_unrequested_zero_and_cross_instance_grants() {
        let mut sub = Subscribe {
            pane_key: "peer:p".parse().unwrap(),
            cols: 80,
            rows: 24,
            is_owner: false,
            hidden: false,
        };
        let mut state = StreamState {
            state: StreamStatus::Connected,
            pane_key: Some(sub.pane_key.clone()),
            instance_id: Some(InstanceId::fresh()),
            lease_granted: Some(true),
            lease_gen: Some(4),
            reason: None,
            hears_shown: false,
            confirms_input: false,
        };
        let mut launch = None;
        assert!(peer_generation(&sub, &mut launch, &state).is_err());
        sub.is_owner = true;
        assert_eq!(peer_generation(&sub, &mut launch, &state).unwrap(), 4);
        state.lease_gen = Some(0);
        assert!(peer_generation(&sub, &mut launch, &state).is_err());
        state.lease_gen = Some(5);
        state.instance_id = Some(InstanceId::fresh());
        assert!(peer_generation(&sub, &mut launch, &state).is_err());
        state.state = StreamStatus::Reconnecting;
        assert_eq!(peer_generation(&sub, &mut launch, &state).unwrap(), 0);
    }

    /// Somebody who types into the terminal as a client does.
    pub(crate) struct Typist {
        commands: CommandSender,
        generation: u64,
        budget: Arc<Semaphore>,
        frames: mpsc::Receiver<(TermFrame, Option<Grant>)>,
    }

    impl Typist {
        pub(crate) async fn new(mesh: &Mesh, key: &PaneKey) -> Result<Self> {
            Self::of(mesh, key, false).await
        }

        pub(crate) async fn of(mesh: &Mesh, key: &PaneKey, hidden: bool) -> Result<Self> {
            let (out, mut frames) = mpsc::channel(256);
            let (commands, rx) = command_queue();
            let grant = Grant::default();
            let stream = Stream {
                id: 1,
                grant,
                out,
                rx,
            };
            let sub = Subscribe {
                pane_key: key.clone(),
                cols: 80,
                rows: 24,
                is_owner: true,
                hidden,
            };
            tokio::spawn(stream.run(mesh.clone(), sub));
            loop {
                let (frame, _) = frames
                    .recv()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("no stream"))?;
                if let Payload::StreamState(StreamState {
                    lease_gen: Some(generation),
                    ..
                }) = frame.payload
                {
                    return Ok(Self {
                        commands,
                        generation,
                        budget: Arc::new(Semaphore::new(1024)),
                        frames,
                    });
                }
            }
        }

        pub(crate) fn types(&mut self, keys: &str) -> Result<()> {
            self.send(Payload::Input(keys.into()), keys.len())
        }

        /// What the server tells next about the stream.
        pub(crate) async fn state(&mut self) -> Result<StreamState> {
            loop {
                let next = self.frames.recv().await;
                let (frame, _) = next.ok_or_else(|| anyhow::anyhow!("no stream"))?;
                if let Payload::StreamState(state) = frame.payload {
                    return Ok(state);
                }
            }
        }

        /// Whether the server tells that this is written. False if the stream ends first.
        pub(crate) async fn is_written(&mut self, number: u32, keys: &str) -> Result<bool> {
            let bytes = keys.into();
            self.send(Payload::ConfirmedInput { number, bytes }, keys.len())?;
            let limit = Duration::from_secs(10);
            while let Some((frame, _)) = timeout(limit, self.frames.recv()).await? {
                if let Payload::InputWritten(told) = frame.payload {
                    ensure!(told == number, "another number");
                    return Ok(true);
                }
            }
            Ok(false)
        }

        /// Why the stream is over.
        pub(crate) async fn end(mut self) -> String {
            while let Some((frame, _)) = self.frames.recv().await {
                if let Payload::Error(error) = frame.payload {
                    return error.code;
                }
            }
            String::new()
        }

        pub(crate) fn send(&mut self, payload: Payload, size: usize) -> Result<()> {
            let budget = self.budget.clone();
            let command = Command {
                payload,
                generation: self.generation,
                _budget: budget.try_acquire_many_owned(size as u32)?,
            };
            ensure!(
                self.commands.try_send(command).is_ok(),
                "the stream is over"
            );
            Ok(())
        }
    }

    #[tokio::test]
    async fn local_stream_returns_reconnecting_for_live_pane_without_controller_and_not_found_for_missing_or_exited()
    -> Result<()> {
        let (_dir, mesh) = crate::tests::search_fixture()?;
        let tree = axon_dispatch::WorkspaceTreeService::new(mesh.store.clone());
        let live = tree.create_initial_window("s1", Some("S1"), "w1", "W1", "p-live", (80, 24))?;
        tree.mark_live(&axon_proto::v2::ShimHandshake {
            min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p-live".into(),
            instance_id: live.instance_id.clone(),
            child_pid: 999_991,
            child_start_time: 1,
            output_offset: 0,
            control_gen: 1,
        })?;

        let run_sub = |key: PaneKey| {
            let mesh = mesh.clone();
            async move {
                let (out, mut rx) = mpsc::channel(4);
                let (_cmd_tx, cmd_rx) = command_queue();
                let stream = Stream {
                    id: 1,
                    grant: Grant::default(),
                    out,
                    rx: cmd_rx,
                };
                stream
                    .run(
                        mesh,
                        Subscribe {
                            pane_key: key,
                            cols: 80,
                            rows: 24,
                            is_owner: true,
                            hidden: false,
                        },
                    )
                    .await;
                rx.recv().await.expect("expected response frame").0.payload
            }
        };

        // 1. Live in DB, but shim controller temporarily absent ("no controller for pane") -> Reconnecting!
        let live_payload = run_sub(live.pane_key.clone()).await;
        assert!(
            matches!(
                live_payload,
                Payload::StreamState(ref s) if s.state == StreamStatus::Reconnecting
            ),
            "expected Reconnecting for live pane without controller, got {live_payload:?}"
        );

        // 2. Absent pane -> pane_not_found!
        let missing_payload = run_sub("a:p-missing".parse()?).await;
        assert!(
            matches!(missing_payload, Payload::Error(ref e) if e.code == "pane_not_found"),
            "expected pane_not_found for missing pane, got {missing_payload:?}"
        );

        // 3. Exited pane -> pane_not_found!
        tree.record_exit(&axon_proto::v2::ShimExitRecord {
            pane_id: "p-live".into(),
            instance_id: live.instance_id,
            exit_code: Some(0),
            exit_reason: "exited".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        })?;
        let exited_payload = run_sub(live.pane_key).await;
        assert!(
            matches!(exited_payload, Payload::Error(ref e) if e.code == "pane_not_found"),
            "expected pane_not_found for exited pane, got {exited_payload:?}"
        );
        Ok(())
    }
}
