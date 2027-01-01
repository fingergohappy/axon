//! Interactive attach over the daemon's private Unix socket, WSS, or QUIC.
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::{InstanceId, PaneKey},
    term_frame::{
        FrameHeader, HEADER_LEN, MAX_COLS, MAX_ROWS, Payload, StreamStatus, Subscribe, TermFrame,
        split_history,
    },
};
use std::{
    fmt,
    io::{self, IsTerminal, Write},
    os::fd::{AsFd, AsRawFd, OwnedFd, RawFd},
    panic,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, unix::AsyncFd},
    net::UnixStream,
    signal::unix::{Signal, SignalKind, signal},
    time::{sleep, timeout},
};

const STREAM: u32 = 1;
const RECONNECT_INITIAL_MS: u64 = 150;
const RECONNECT_MAX_MS: u64 = 2000;
const ESC_SEQUENCE_TIMEOUT: Duration = Duration::from_millis(20);
const MAX_CSI_DETACH_LEN: usize = 64;

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum AttachEndpoint {
    Unix {
        socket: String,
    },
    Remote {
        base_url: String,
        token: Option<String>,
        quic_addr: Option<String>,
    },
}

impl fmt::Debug for AttachEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix { socket } => f.debug_struct("Unix").field("socket", socket).finish(),
            Self::Remote {
                base_url,
                token,
                quic_addr,
            } => f
                .debug_struct("Remote")
                .field("base_url", base_url)
                .field("has_token", &token.is_some())
                .field("quic_addr", quic_addr)
                .finish(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DetachKey {
    pub(crate) byte: u8,
    pub(crate) key: char,
    pub(crate) label: String,
}

impl DetachKey {
    fn matches_csi(&self, seq: &[u8]) -> bool {
        if seq.len() < 4 || !seq.starts_with(b"\x1b[") {
            return false;
        }
        let final_byte = *seq.last().unwrap();
        let Ok(inner) = std::str::from_utf8(&seq[2..seq.len() - 1]) else {
            return false;
        };
        match final_byte {
            b'u' => {
                let mut parts = inner.split(';');
                let Some(key_field) = parts.next() else {
                    return false;
                };
                let Some(mod_field) = parts.next() else {
                    return false;
                };
                let _text_field = parts.next();
                if parts.next().is_some() {
                    return false;
                }
                let Some((key, shifted, base)) = parse_kitty_key_field(key_field) else {
                    return false;
                };
                let Some((mod_bits, event)) = parse_mods_and_event(mod_field) else {
                    return false;
                };
                if !matches!(event, 1 | 2) {
                    return false;
                }
                self.matches_codepoint_and_mods(key, shifted, base, mod_bits)
            }
            b'~' => {
                let mut parts = inner.split(';');
                let (Some(p0), Some(p1), Some(p2), None) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return false;
                };
                if p0 != "27" {
                    return false;
                }
                let Some((mod_bits, event)) = parse_mods_and_event(p1) else {
                    return false;
                };
                if !matches!(event, 1 | 2) {
                    return false;
                }
                let Ok(key) = p2.parse::<u32>() else {
                    return false;
                };
                self.matches_codepoint_and_mods(key, None, None, mod_bits)
            }
            _ => false,
        }
    }

    fn matches_codepoint_and_mods(
        &self,
        key: u32,
        shifted: Option<u32>,
        base: Option<u32>,
        mod_bits: u32,
    ) -> bool {
        const SHIFT: u32 = 1;
        const CTRL: u32 = 4;
        const CAPS_LOCK: u32 = 64;
        const NUM_LOCK: u32 = 128;

        let eff_mods = mod_bits & !(CAPS_LOCK | NUM_LOCK);
        let has_capslock = (mod_bits & CAPS_LOCK) != 0;
        let target = self.key as u32;
        match self.key {
            'a'..='z' => {
                eff_mods == CTRL
                    && (key == target
                        || (has_capslock && key == self.key.to_ascii_uppercase() as u32)
                        || base == Some(target))
            }
            '[' | '\\' | ']' => {
                (eff_mods == CTRL && (key == target || base == Some(target)))
                    || (eff_mods == (CTRL | SHIFT) && shifted == Some(target))
            }
            '@' | '^' | '_' => {
                (eff_mods == CTRL && (key == target || base == Some(target)))
                    || (eff_mods == (CTRL | SHIFT)
                        && (key == target || shifted == Some(target) || base == Some(target)))
            }
            _ => false,
        }
    }
}

fn parse_kitty_key_field(field: &str) -> Option<(u32, Option<u32>, Option<u32>)> {
    let mut parts = field.split(':');
    let key = parts.next()?.parse::<u32>().ok()?;
    let shifted = match parts.next() {
        None | Some("") => None,
        Some(s) => Some(s.parse::<u32>().ok()?),
    };
    let base = match parts.next() {
        None | Some("") => None,
        Some(s) => Some(s.parse::<u32>().ok()?),
    };
    if parts.next().is_some() {
        return None;
    }
    Some((key, shifted, base))
}

fn parse_mods_and_event(field: &str) -> Option<(u32, u32)> {
    let mut parts = field.split(':');
    let mods = parts.next()?.parse::<u32>().ok()?;
    if mods == 0 {
        return None;
    }
    let event = match parts.next() {
        None | Some("") => 1,
        Some(s) => s.parse::<u32>().ok()?,
    };
    if parts.next().is_some() {
        return None;
    }
    Some((mods - 1, event))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ParseOutput {
    pub(crate) forward: Vec<u8>,
    pub(crate) detached: bool,
}

pub(crate) struct DetachParser {
    key: Option<DetachKey>,
    pending: Vec<u8>,
    pending_since: Option<tokio::time::Instant>,
}

impl DetachParser {
    pub(crate) fn new(key: Option<DetachKey>) -> Self {
        Self {
            key,
            pending: Vec::new(),
            pending_since: None,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.pending.clear();
        self.pending_since = None;
    }

    pub(crate) fn flush_deadline(&self) -> Option<tokio::time::Instant> {
        self.pending_since.map(|t| t + ESC_SEQUENCE_TIMEOUT)
    }

    pub(crate) fn feed(&mut self, input: &[u8], now: tokio::time::Instant) -> ParseOutput {
        let Some(key) = self.key.clone() else {
            return ParseOutput {
                forward: input.to_vec(),
                detached: false,
            };
        };
        let mut out = ParseOutput::default();
        for &b in input {
            if self.pending.is_empty() {
                if b == 0x1b {
                    self.pending.push(b);
                    self.pending_since = Some(now);
                    continue;
                }
                if b == key.byte {
                    out.detached = true;
                    return out;
                }
                out.forward.push(b);
                continue;
            }

            if self.pending.len() == 1 {
                if b == b'[' {
                    self.pending.push(b);
                    continue;
                }
                self.pending.clear();
                self.pending_since = None;
                if key.byte == 0x1b {
                    out.detached = true;
                    return out;
                }
                out.forward.push(0x1b);
                if b == 0x1b {
                    self.pending.push(b);
                    self.pending_since = Some(now);
                } else if b == key.byte {
                    out.detached = true;
                    return out;
                } else {
                    out.forward.push(b);
                }
                continue;
            }

            if matches!(b, b'0'..=b'9' | b';' | b':') && self.pending.len() + 1 < MAX_CSI_DETACH_LEN
            {
                self.pending.push(b);
                continue;
            }

            if matches!(b, b'u' | b'~') {
                self.pending.push(b);
                let matched = key.matches_csi(&self.pending);
                if matched {
                    self.pending.clear();
                    self.pending_since = None;
                    out.detached = true;
                    return out;
                }
                out.forward.extend_from_slice(&self.pending);
                self.pending.clear();
                self.pending_since = None;
                continue;
            }

            out.forward.extend_from_slice(&self.pending);
            self.pending.clear();
            self.pending_since = None;
            if b == 0x1b {
                self.pending.push(b);
                self.pending_since = Some(now);
            } else if b == key.byte {
                out.detached = true;
                return out;
            } else {
                out.forward.push(b);
            }
        }
        out
    }

    pub(crate) fn flush_timeout(&mut self) -> ParseOutput {
        let mut out = ParseOutput::default();
        if self.pending.is_empty() {
            return out;
        }
        let Some(key) = &self.key else {
            out.forward.append(&mut self.pending);
            self.pending_since = None;
            return out;
        };
        if self.pending.as_slice() == [0x1b] && key.byte == 0x1b {
            self.pending.clear();
            self.pending_since = None;
            out.detached = true;
            return out;
        }
        out.forward.append(&mut self.pending);
        self.pending_since = None;
        out
    }
}

pub(crate) fn parse_detach_key(spec: &str) -> Result<Option<DetachKey>> {
    let trimmed = spec.trim();
    ensure!(
        !trimmed.is_empty(),
        "empty --detach-key (examples: ctrl-], ctrl-\\, ctrl-q, none)"
    );
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "none" | "off" | "disable") {
        return Ok(None);
    }
    let key = lower
        .strip_prefix("ctrl-")
        .or_else(|| lower.strip_prefix("ctrl+"))
        .or_else(|| lower.strip_prefix("c-"))
        .or_else(|| lower.strip_prefix('^'));
    let Some(rest) = key else {
        bail!("invalid --detach-key '{spec}' (examples: ctrl-], ctrl-\\, ctrl-q, none)");
    };
    let mut chars = rest.chars();
    let (Some(ch), None) = (chars.next(), chars.next()) else {
        bail!("invalid --detach-key '{spec}' (examples: ctrl-], ctrl-\\, ctrl-q, none)");
    };
    let (byte, display) = match ch {
        'a'..='z' => ((ch as u8) - b'a' + 1, ch.to_ascii_uppercase().to_string()),
        '@' => (0x00, "@".into()),
        '[' => (0x1b, "[".into()),
        '\\' => (0x1c, "\\".into()),
        ']' => (0x1d, "]".into()),
        '^' => (0x1e, "^".into()),
        '_' => (0x1f, "_".into()),
        _ => bail!("invalid --detach-key '{spec}' (examples: ctrl-], ctrl-\\, ctrl-q, none)"),
    };
    Ok(Some(DetachKey {
        byte,
        key: ch,
        label: format!("Ctrl+{display}"),
    }))
}

pub(crate) fn ws_term_url(base_url: &str) -> Result<String> {
    let base = base_url.trim().trim_end_matches('/');
    if let Some(rest) = base.strip_prefix("https://") {
        Ok(format!("wss://{rest}/v1/ws/term"))
    } else if let Some(rest) = base.strip_prefix("http://") {
        Ok(format!("ws://{rest}/v1/ws/term"))
    } else {
        bail!("expected http(s):// base URL");
    }
}

pub(crate) enum AttachEnd {
    Exited,
    Detached,
    HostClosed,
}

/// A wrapped command may exit before subscription or before Exited arrives.
#[derive(Debug)]
pub(crate) struct PaneUnavailable(&'static str);

impl fmt::Display for PaneUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

pub(crate) async fn attach(
    endpoint: &AttachEndpoint,
    key: PaneKey,
    detach_key: Option<DetachKey>,
    read_only: bool,
) -> Result<AttachEnd> {
    Signals::listen()?
        .run(async |detaching| session(endpoint, key, detach_key, read_only, detaching).await)
        .await
}

// Wrap registers before creating the pane. Keep the same receivers through
// subscription so a signal during creation isn't lost between listeners.
pub(crate) struct Signals {
    terminate: Signal,
    hangup: Signal,
    interrupt: Signal,
    quit: Signal,
}

impl Signals {
    pub(crate) fn listen() -> io::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            hangup: signal(SignalKind::hangup())?,
            interrupt: signal(SignalKind::interrupt())?,
            quit: signal(SignalKind::quit())?,
        })
    }

    pub(crate) async fn run(
        &mut self,
        session: impl AsyncFnOnce(&mut bool) -> Result<AttachEnd>,
    ) -> Result<AttachEnd> {
        let mut detaching = false;
        let result = tokio::select! {
            biased;
            // SIGTERM (e.g. host shutdown / reboot) must detach without closing
            // the pane or wiping persisted_agents; SIGHUP / PTY hangup means
            // the hosting terminal/tmux pane was actually closed.
            _ = self.terminate.recv() => Ok(AttachEnd::Detached),
            _ = self.hangup.recv() => Ok(AttachEnd::HostClosed),
            _ = self.interrupt.recv() => Ok(AttachEnd::Detached),
            _ = self.quit.recv() => Ok(AttachEnd::Detached),
            result = session(&mut detaching) => result,
        };
        // Output, resize or raw-mode setup can fail before stdin EOF.
        let result = match result {
            Err(_) if stdin_hung_up() => Ok(AttachEnd::HostClosed),
            result => result,
        };
        // Once the key is read, hanging up while flushing input or
        // waiting for the Pause acknowledgement must not kill the pane.
        match result {
            Ok(AttachEnd::HostClosed) if detaching => Ok(AttachEnd::Detached),
            result => result,
        }
    }
}

enum Transport {
    Unix {
        stream: UnixStream,
        buf: Vec<u8>,
    },
    Ws(axon_mesh::WsTermStream),
    #[cfg(feature = "quic")]
    Quic(axon_mesh::quic::TermTab),
}

impl Transport {
    async fn send(&mut self, payload: Payload) -> Result<()> {
        match self {
            Self::Unix { stream, .. } => {
                let frame = TermFrame {
                    stream_id: STREAM,
                    flags: 0,
                    payload,
                };
                stream.write_all(&frame.encode()?).await?;
                Ok(())
            }
            Self::Ws(ws) => {
                let frame = TermFrame {
                    stream_id: STREAM,
                    flags: 0,
                    payload,
                };
                ws.send(&frame).await
            }
            #[cfg(feature = "quic")]
            Self::Quic(tab) => tab.send(payload).await,
        }
    }

    async fn recv(&mut self) -> Result<Payload> {
        match self {
            Self::Unix { stream, buf } => {
                // Cancel-safe buffered read: partial header/body bytes stay in `buf`.
                while buf.len() < HEADER_LEN {
                    ensure!(stream.read_buf(buf).await? > 0, "terminal stream closed");
                }
                let header: &[u8; HEADER_LEN] = buf[..HEADER_LEN].try_into().unwrap();
                let FrameHeader {
                    stream_id,
                    payload_len,
                    ..
                } = TermFrame::decode_header(header)?;
                ensure!(stream_id == STREAM, "unexpected terminal stream");
                let total = HEADER_LEN + payload_len as usize;
                while buf.len() < total {
                    ensure!(stream.read_buf(buf).await? > 0, "terminal stream closed");
                }
                let frame: Vec<u8> = buf.drain(..total).collect();
                Ok(TermFrame::decode(&frame)?.payload)
            }
            Self::Ws(ws) => loop {
                if let Some(frame) = ws.recv().await? {
                    ensure!(frame.stream_id == STREAM, "unexpected terminal stream");
                    return Ok(frame.payload);
                }
            },
            #[cfg(feature = "quic")]
            Self::Quic(tab) => {
                let frame = tab.recv().await?;
                ensure!(frame.stream_id == STREAM, "unexpected terminal stream");
                Ok(frame.payload)
            }
        }
    }
}

async fn connect_and_subscribe(endpoint: &AttachEndpoint, sub: Subscribe) -> Result<Transport> {
    match endpoint {
        AttachEndpoint::Unix { socket } => {
            let stream = timeout(Duration::from_secs(5), upgrade(socket)).await??;
            let mut transport = Transport::Unix {
                stream,
                buf: Vec::new(),
            };
            transport.send(Payload::Subscribe(sub)).await?;
            Ok(transport)
        }
        AttachEndpoint::Remote {
            base_url,
            token,
            quic_addr,
        } => {
            let ws_url = ws_term_url(base_url)?;
            #[cfg(feature = "quic")]
            if let (Some(udp), Some(tok)) = (
                quic_addr.as_deref().filter(|s| !s.is_empty()),
                token.as_deref().filter(|s| !s.is_empty()),
            ) && ws_url.starts_with("wss://")
            {
                let mut client =
                    axon_mesh::quic::connect_prefer_quic(udp, &ws_url, tok, true).await?;
                let tab = client.open_tab(STREAM, sub).await?;
                return Ok(Transport::Quic(tab));
            }
            #[cfg(not(feature = "quic"))]
            let _ = quic_addr;
            let ws = axon_mesh::WsTermStream::connect(&ws_url, token.as_deref()).await?;
            let mut transport = Transport::Ws(ws);
            transport.send(Payload::Subscribe(sub)).await?;
            Ok(transport)
        }
    }
}

fn stdin_hung_up() -> bool {
    fd_hung_up(libc::STDIN_FILENO)
}

fn fd_hung_up(fd: RawFd) -> bool {
    let mut p = libc::pollfd {
        fd,
        // Request read events for Darwin's poll implementation. Only HUP
        // establishes closure, even if there are unread bytes.
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        // SAFETY: one valid pollfd, no ownership transfer and no waiting.
        let ready = unsafe { libc::poll(&mut p, 1, 0) };
        if ready >= 0 {
            return ready > 0 && p.revents & libc::POLLHUP != 0;
        }
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return false;
        }
    }
}

enum SubOutcome {
    Connected(Transport),
    Reconnecting,
    Exited,
    Detached,
    PaneNotFound,
}

enum DrainOutcome<T> {
    Done(T),
    Detached,
    HostClosed,
}

fn write_stderr_notice(always: bool, msg: &str) {
    if always || io::stderr().is_terminal() {
        let mut err = io::stderr().lock();
        let _ = err.write_all(msg.as_bytes());
        let _ = err.flush();
    }
}

fn format_detach_hint(detach_key: &Option<DetachKey>) -> String {
    match detach_key {
        Some(dk) => format!("detach: {}", dk.label),
        None => "detach key disabled".into(),
    }
}

async fn subscribe_once(
    endpoint: &AttachEndpoint,
    key: &PaneKey,
    cols: u16,
    rows: u16,
    read_only: bool,
    expected_instance: &mut Option<InstanceId>,
    is_reconnect: bool,
) -> Result<SubOutcome> {
    let mut transport = connect_and_subscribe(
        endpoint,
        Subscribe {
            pane_key: key.clone(),
            cols,
            rows,
            is_owner: !read_only,
            hidden: false,
        },
    )
    .await?;

    let ack = timeout(Duration::from_secs(10), transport.recv()).await??;
    match ack {
        Payload::StreamState(state) if state.state == StreamStatus::Exited => {
            Ok(SubOutcome::Exited)
        }
        Payload::StreamState(state) if state.state == StreamStatus::Reconnecting => {
            Ok(SubOutcome::Reconnecting)
        }
        Payload::Error(e) if e.code == "pane_not_found" => Ok(SubOutcome::PaneNotFound),
        Payload::StreamState(state) => {
            ensure!(
                state.state == StreamStatus::Connected,
                "terminal connection lost"
            );
            let Some(instance_id) = state.instance_id else {
                bail!("unexpected terminal identity");
            };
            ensure!(
                state.pane_key.as_ref() == Some(key),
                "unexpected terminal identity"
            );
            if let Some(expected) = expected_instance.as_ref() {
                if expected != &instance_id {
                    let _ = timeout(
                        Duration::from_millis(200),
                        transport.send(Payload::Unsubscribe),
                    )
                    .await;
                    return Ok(SubOutcome::Exited);
                }
            } else {
                *expected_instance = Some(instance_id);
            }
            if !(read_only || (state.lease_granted == Some(true) && state.lease_gen.is_some())) {
                if is_reconnect {
                    let _ = timeout(
                        Duration::from_millis(200),
                        transport.send(Payload::Unsubscribe),
                    )
                    .await;
                    return Ok(SubOutcome::Detached);
                }
                bail!("another client owns the interactive lease");
            }
            Ok(SubOutcome::Connected(transport))
        }
        Payload::Error(e) => bail!("{}", e.message),
        _ => bail!("expected terminal subscription acknowledgement"),
    }
}

async fn finish_detach(transport: &mut Transport) {
    // Pause is ordered after preceding input. Give the owner
    // a chance to acknowledge it before dropping the socket.
    let _ = timeout(Duration::from_secs(1), async {
        if transport.send(Payload::Pause).await.is_err() {
            return;
        }
        loop {
            match transport.recv().await {
                Ok(Payload::StreamState(s))
                    if s.state == StreamStatus::Exited || s.lease_granted != Some(true) =>
                {
                    break;
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
    })
    .await;
    let _ = transport.send(Payload::Unsubscribe).await;
}

async fn drain_keys_until<F, T>(
    stdin: &AsyncFd<OwnedFd>,
    resize: &mut Signal,
    parser: &mut DetachParser,
    detaching: &mut bool,
    buf: &mut [u8],
    fut: F,
) -> Result<DrainOutcome<T>>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    loop {
        let deadline = parser.flush_deadline();
        tokio::select! {
            out = &mut fut => return Ok(DrainOutcome::Done(out)),
            _ = resize.recv() => {
                // Fresh outer dimensions will be sent once reconnected.
            }
            _ = async {
                if let Some(at) = deadline {
                    tokio::time::sleep_until(at).await;
                }
            }, if deadline.is_some() => {
                if parser.flush_timeout().detached {
                    *detaching = true;
                    return Ok(DrainOutcome::Detached);
                }
            }
            count = read_keys(stdin, buf) => {
                if matches!(count, Ok(0))
                    || count.as_ref().is_err_and(|e| e.raw_os_error() == Some(libc::EIO))
                {
                    return Ok(DrainOutcome::HostClosed);
                }
                let bytes = &buf[..count?];
                if parser.feed(bytes, tokio::time::Instant::now()).detached {
                    *detaching = true;
                    return Ok(DrainOutcome::Detached);
                }
                // Discard keys typed while disconnected; never buffer or replay.
            }
        }
    }
}

pub(crate) async fn session(
    endpoint: &AttachEndpoint,
    key: PaneKey,
    detach_key: Option<DetachKey>,
    read_only: bool,
    detaching: &mut bool,
) -> Result<AttachEnd> {
    let mut resize = signal(SignalKind::window_change())?;
    let _raw = RawTerminal::enter().context("attach requires a terminal on stdin")?;
    let fd = io::stdin().as_fd().try_clone_to_owned()?;
    // SAFETY: AsyncFd exclusively owns this duplicate until it unregisters it.
    let stdin = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE)? };
    let (cols, rows) = dimensions()?;
    let mut expected_instance: Option<InstanceId> = None;
    let detach_hint = format_detach_hint(&detach_key);
    let mut parser = DetachParser::new(detach_key);
    let mode = if read_only { "read-only, " } else { "" };
    let mut buf = [0; 8192];
    let mut printed_attached = false;
    let mut history_shown = false;

    // Initial subscribe fails fast on connection error so `axon attach` against a stopped daemon
    // reports the error immediately, while `Reconnecting` transitions into the reconnect loop.
    let mut active_transport = match subscribe_once(
        endpoint,
        &key,
        cols,
        rows,
        read_only,
        &mut expected_instance,
        false,
    )
    .await?
    {
        SubOutcome::Connected(transport) => {
            write_stderr_notice(
                read_only,
                &format!("Attached to {key} ({mode}{detach_hint})\r\n"),
            );
            printed_attached = true;
            Some(transport)
        }
        SubOutcome::Reconnecting => None,
        SubOutcome::Exited => return Ok(AttachEnd::Exited),
        SubOutcome::Detached => return Ok(AttachEnd::Detached),
        SubOutcome::PaneNotFound => bail!(PaneUnavailable("pane not found")),
    };

    loop {
        if let Some(mut transport) = active_transport.take() {
            loop {
                let deadline = parser.flush_deadline();
                tokio::select! {
                    frame = transport.recv() => {
                        match frame {
                            Ok(Payload::HydrateSnapshot { raw_bytes, .. }) => {
                                let mut out = io::stdout().lock();
                                match split_history(&raw_bytes) {
                                    // The scrollback here also holds what was there before. Add
                                    // the history of the pane once and never clear anything.
                                    Some((head, history, screen)) => {
                                        out.write_all(head)?;
                                        if !history_shown {
                                            out.write_all(history)?;
                                        }
                                        out.write_all(screen)?;
                                    }
                                    None => out.write_all(&raw_bytes)?,
                                }
                                history_shown = true;
                                out.flush()?;
                            }
                            Ok(Payload::Output(raw_bytes)) => {
                                let mut out = io::stdout().lock();
                                out.write_all(&raw_bytes)?;
                                out.flush()?;
                            }
                            Ok(Payload::StreamState(state)) => match state.state {
                                StreamStatus::Exited => return Ok(AttachEnd::Exited),
                                StreamStatus::Reconnecting => break,
                                StreamStatus::Connected if !read_only && state.lease_granted != Some(true) => {
                                    return Ok(AttachEnd::Detached);
                                }
                                StreamStatus::Connected => {}
                            },
                            Ok(Payload::Error(e)) if e.code == "pane_not_found" => {
                                return Ok(AttachEnd::Exited);
                            }
                            Ok(Payload::Error(e)) => bail!("{}", e.message),
                            Ok(_) => bail!("unexpected terminal frame"),
                            Err(_) => break,
                        }
                    }
                    _ = resize.recv(), if !read_only => {
                        let (cols, rows) = dimensions()?;
                        if transport.send(Payload::Resize { cols, rows }).await.is_err() {
                            break;
                        }
                    }
                    _ = async {
                        if let Some(at) = deadline {
                            tokio::time::sleep_until(at).await;
                        }
                    }, if deadline.is_some() => {
                        let parsed = parser.flush_timeout();
                        *detaching = parsed.detached;
                        if !read_only
                            && !parsed.forward.is_empty()
                            && transport.send(Payload::Input(parsed.forward)).await.is_err()
                        {
                            if *detaching {
                                return Ok(AttachEnd::Detached);
                            }
                            break;
                        }
                        if *detaching {
                            finish_detach(&mut transport).await;
                            return Ok(AttachEnd::Detached);
                        }
                    }
                    count = read_keys(&stdin, &mut buf) => {
                        if matches!(count, Ok(0)) || count.as_ref().is_err_and(|e| e.raw_os_error() == Some(libc::EIO)) {
                            let _ = timeout(Duration::from_millis(200), async {
                                let _ = transport.send(Payload::Pause).await;
                                let _ = transport.send(Payload::Unsubscribe).await;
                            }).await;
                            return Ok(AttachEnd::HostClosed);
                        }
                        let bytes = &buf[..count?];
                        let parsed = parser.feed(bytes, tokio::time::Instant::now());
                        *detaching = parsed.detached;
                        if !read_only
                            && !parsed.forward.is_empty()
                            && transport.send(Payload::Input(parsed.forward)).await.is_err()
                        {
                            if *detaching {
                                return Ok(AttachEnd::Detached);
                            }
                            break;
                        }
                        if *detaching {
                            finish_detach(&mut transport).await;
                            return Ok(AttachEnd::Detached);
                        }
                    }
                }
            }
        }

        // Reconnect loop with exponential backoff while keeping stdin drained and detach responsive.
        write_stderr_notice(
            read_only,
            &format!("Connection lost to {key}; reconnecting... ({detach_hint})\r\n"),
        );
        let mut backoff_ms = RECONNECT_INITIAL_MS;
        loop {
            match drain_keys_until(
                &stdin,
                &mut resize,
                &mut parser,
                detaching,
                &mut buf,
                sleep(Duration::from_millis(backoff_ms)),
            )
            .await?
            {
                DrainOutcome::Done(()) => {}
                DrainOutcome::Detached => return Ok(AttachEnd::Detached),
                DrainOutcome::HostClosed => return Ok(AttachEnd::HostClosed),
            }
            let (cols, rows) = dimensions()?;
            let attempt = drain_keys_until(
                &stdin,
                &mut resize,
                &mut parser,
                detaching,
                &mut buf,
                subscribe_once(
                    endpoint,
                    &key,
                    cols,
                    rows,
                    read_only,
                    &mut expected_instance,
                    true,
                ),
            )
            .await?;
            match attempt {
                DrainOutcome::Detached => return Ok(AttachEnd::Detached),
                DrainOutcome::HostClosed => return Ok(AttachEnd::HostClosed),
                DrainOutcome::Done(Ok(SubOutcome::Connected(mut transport))) => {
                    if !read_only {
                        let (cols, rows) = dimensions()?;
                        if transport
                            .send(Payload::Resize { cols, rows })
                            .await
                            .is_err()
                        {
                            backoff_ms = (backoff_ms * 2).min(RECONNECT_MAX_MS);
                            continue;
                        }
                    }
                    parser.reset();
                    if !printed_attached {
                        write_stderr_notice(
                            read_only,
                            &format!("Attached to {key} ({mode}{detach_hint})\r\n"),
                        );
                        printed_attached = true;
                    } else {
                        write_stderr_notice(read_only, &format!("Reconnected to {key}\r\n"));
                    }
                    active_transport = Some(transport);
                    break;
                }
                DrainOutcome::Done(Ok(SubOutcome::Exited | SubOutcome::PaneNotFound)) => {
                    return Ok(AttachEnd::Exited);
                }
                DrainOutcome::Done(Ok(SubOutcome::Detached)) => return Ok(AttachEnd::Detached),
                DrainOutcome::Done(Ok(SubOutcome::Reconnecting) | Err(_)) => {
                    backoff_ms = (backoff_ms * 2).min(RECONNECT_MAX_MS);
                }
            }
        }
    }
}

async fn upgrade(path: &str) -> Result<UnixStream> {
    let mut socket = UnixStream::connect(path).await?;
    socket.write_all(b"GET /v1/ws/term HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: axon-term\r\n\r\n").await?;
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        ensure!(response.len() < 8192, "oversized HTTP response");
        response.push(socket.read_u8().await?);
    }
    let headers = std::str::from_utf8(&response)?;
    ensure!(
        headers.starts_with("HTTP/1.1 101 ")
            && headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("upgrade: axon-term")),
        "daemon refused terminal upgrade"
    );
    Ok(socket)
}

struct RawTerminal(Arc<libc::termios>);

impl RawTerminal {
    fn enter() -> io::Result<Self> {
        // SAFETY: stdin is borrowed for the syscall. tcgetattr initializes
        // termios on success and cfmakeraw only mutates our private copy.
        unsafe {
            let mut original = std::mem::zeroed();
            if libc::tcgetattr(libc::STDIN_FILENO, &mut original) < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut raw = original;
            libc::cfmakeraw(&mut raw);
            // Nonblocking terminal reads without changing the shell's shared
            // file-description flags or leaving a blocking stdin thread.
            raw.c_cc[libc::VMIN] = 0;
            raw.c_cc[libc::VTIME] = 0;
            // Release panics abort without running Drop. Install before setting
            // raw mode. The CLI attaches once, and the weak reference expires
            // on detach or if tcsetattr fails, leaving only the prior behavior.
            let original = Arc::new(original);
            let active = Arc::downgrade(&original);
            let previous = panic::take_hook();
            panic::set_hook(Box::new(move |info| {
                if let Some(saved) = active.upgrade() {
                    Self::restore(&saved);
                }
                previous(info);
            }));
            if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(original))
        }
    }

    fn restore(original: &libc::termios) {
        // SAFETY: original points to a copy initialized by tcgetattr.
        while unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, original) } < 0 {
            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }
}

impl Drop for RawTerminal {
    fn drop(&mut self) {
        Self::restore(&self.0);
        let _ = io::stdout().write_all(b"\x1b[?2026l\x1b[?1049l\x1b[?1l\x1b[?2004l\x1b[?9;1000;1002;1003;1005;1006l\x1b[?25h\x1b[0m");
        let _ = io::stdout().flush();
    }
}

async fn read_keys(stdin: &AsyncFd<OwnedFd>, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        let mut ready = stdin.readable().await?;
        // SAFETY: buf is writable for buf.len() bytes and the terminal has
        // VMIN=VTIME=0. A zero length read can mean readiness was drained.
        let n = unsafe { libc::read(stdin.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        if n > 0 || (n == 0 && ready.ready().is_read_closed()) {
            return Ok(n as usize);
        }
        if n < 0 {
            let err = io::Error::last_os_error();
            match err.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => {}
                _ => return Err(err),
            }
        }
        ready.clear_ready();
    }
}

/// None if stdout is no terminal or does not know its size.
pub(crate) fn columns() -> Option<usize> {
    // SAFETY: TIOCGWINSZ writes one winsize into the provided storage.
    let (failed, size) = unsafe {
        let mut size: libc::winsize = std::mem::zeroed();
        let status = libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size);
        (status < 0, size)
    };
    (!failed && size.ws_col > 0).then_some(size.ws_col.into())
}

fn dimensions() -> io::Result<(u16, u16)> {
    // SAFETY: TIOCGWINSZ writes one winsize into the provided storage.
    let size: libc::winsize = unsafe {
        let mut size = std::mem::zeroed();
        if libc::ioctl(libc::STDIN_FILENO, libc::TIOCGWINSZ, &mut size) < 0 {
            return Err(io::Error::last_os_error());
        }
        size
    };
    Ok((
        if size.ws_col == 0 {
            80
        } else {
            size.ws_col.min(MAX_COLS)
        },
        if size.ws_row == 0 {
            24
        } else {
            size.ws_row.min(MAX_ROWS)
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{env, fs::File, os::fd::FromRawFd, process::Command};

    fn open_pty() -> (File, File) {
        let (mut master, mut slave) = (-1, -1);
        // SAFETY: openpty initializes two distinct descriptors on success,
        // each transferred to a File exactly once.
        unsafe {
            let null = std::ptr::null_mut();
            assert_eq!(
                libc::openpty(&mut master, &mut slave, null, null.cast(), null.cast()),
                0
            );
            let pair = (File::from_raw_fd(master), File::from_raw_fd(slave));
            for fd in [master, slave] {
                assert_eq!(libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC), 0);
            }
            pair
        }
    }

    fn run_in_isolated_child(test_name: &str) -> bool {
        const CHILD: &str = "AXON_TEST_TERMINAL_CHILD";
        if env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = Command::new(env::current_exe().unwrap())
                .env_clear()
                .env("HOME", home.path())
                .env(CHILD, "1")
                .args(["--exact", test_name, "--test-threads=1"])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
            return false;
        }
        true
    }

    #[test]
    fn pty_readability_is_not_a_hangup() {
        // Isolate from sibling tests that call Command::new(current_exe()): a
        // concurrent fork() in the parent runner can briefly inherit `master`
        // before execve applies FD_CLOEXEC, delaying POLLHUP after drop(master).
        if !run_in_isolated_child("attach::tests::pty_readability_is_not_a_hangup") {
            return;
        }
        let (mut master, slave) = open_pty();
        let fd = slave.as_raw_fd();
        assert!(!fd_hung_up(fd));
        master.write_all(b"pending\n").unwrap();
        let mut p = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll borrows one initialized entry while slave is open.
        assert_eq!(unsafe { libc::poll(&mut p, 1, 1000) }, 1);
        assert_ne!(p.revents & libc::POLLIN, 0);
        assert!(!fd_hung_up(fd));
        drop(master);
        assert!(fd_hung_up(fd));
    }

    #[test]
    fn detach_key_parsing() {
        let def = parse_detach_key("ctrl-]").unwrap().unwrap();
        assert_eq!(def.byte, 0x1d);
        assert_eq!(def.label, "Ctrl+]");

        let bs = parse_detach_key("CTRL-\\").unwrap().unwrap();
        assert_eq!(bs.byte, 0x1c);
        assert_eq!(bs.label, "Ctrl+\\");

        let q = parse_detach_key("ctrl-q").unwrap().unwrap();
        assert_eq!(q.byte, 0x11);
        assert_eq!(q.label, "Ctrl+Q");

        assert_eq!(parse_detach_key("c-a").unwrap().unwrap().byte, 0x01);
        assert_eq!(parse_detach_key("^]").unwrap().unwrap().byte, 0x1d);
        assert_eq!(parse_detach_key("none").unwrap(), None);
        assert_eq!(parse_detach_key("OFF").unwrap(), None);

        for bad in ["", "ctrl-", "ctrl-ab", "alt-x", "ctrl-1"] {
            assert!(parse_detach_key(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn detach_parser_handles_legacy_csi_u_xterm_events_locks_splits_and_paste() {
        let now = tokio::time::Instant::now();
        let feed_once = |spec: &str, bytes: &[u8]| -> ParseOutput {
            let mut p = DetachParser::new(parse_detach_key(spec).unwrap());
            p.feed(bytes, now)
        };

        // 1. Default ctrl-] matches legacy 0x1d, CSI u, and xterm modifyOtherKeys.
        for seq in [
            b"\x1d".as_slice(),
            b"\x1b[93;5u",
            b"\x1b[93;5:1u",
            b"\x1b[93;5:2u",
            b"\x1b[93;5:1;29u",
            b"\x1b[93;69u",      // Ctrl + CapsLock
            b"\x1b[93;133u",     // Ctrl + NumLock
            b"\x1b[93;197u",     // Ctrl + CapsLock + NumLock
            b"\x1b[1098::93;5u", // Kitty base-layout alternate key
            b"\x1b[27;5;93~",
            b"\x1b[27;69;93~",
            b"\x1b[27;133;93~",
        ] {
            let out = feed_once("ctrl-]", seq);
            assert!(out.detached, "expected detach for {seq:?}");
            assert!(out.forward.is_empty(), "expected no forward for {seq:?}");
        }

        // 2. Kitty key release (:3) and wrong modifiers (Shift/Alt/Super) MUST forward, not detach.
        for seq in [
            b"\x1b[93;5:3u".as_slice(), // release
            b"\x1b[93;69:3u",           // release + CapsLock
            b"\x1b[93;6u",              // Ctrl+Shift+]
            b"\x1b[93:125;6u",          // Ctrl+Shift+] with shifted '}'
            b"\x1b[93;7u",              // Ctrl+Alt+]
            b"\x1b[93;13u",             // Ctrl+Super+]
            b"\x1b[27;6;93~",           // xterm Ctrl+Shift+]
            b"\x1b[27;7;93~",           // xterm Ctrl+Alt+]
            b"\x1b[113;5u",             // Ctrl+Q != Ctrl+]
        ] {
            let out = feed_once("ctrl-]", seq);
            assert!(!out.detached, "must NOT detach for {seq:?}");
            assert_eq!(out.forward, seq, "must forward {seq:?} verbatim");
        }

        // 3. Custom --detach-key specs (letters + shifted/unshifted punctuation + none).
        for (spec, seqs) in [
            (
                "ctrl-q",
                vec![
                    b"\x11".as_slice(),
                    b"\x1b[113;5u",
                    b"\x1b[113;69u",
                    b"\x1b[81;69u", // CapsLock uppercase Q without Shift
                    b"\x1b[27;5;113~",
                ],
            ),
            (
                "ctrl-\\",
                vec![b"\x1c".as_slice(), b"\x1b[92;5u", b"\x1b[27;5;92~"],
            ),
            (
                "ctrl-@",
                vec![
                    b"\x00".as_slice(),
                    b"\x1b[64;5u",
                    b"\x1b[64;6u",
                    b"\x1b[50:64;6u",
                    b"\x1b[27;5;64~",
                    b"\x1b[27;6;64~",
                ],
            ),
            (
                "ctrl-^",
                vec![
                    b"\x1e".as_slice(),
                    b"\x1b[94;5u",
                    b"\x1b[54:94;6u",
                    b"\x1b[27;5;94~",
                ],
            ),
            (
                "ctrl-_",
                vec![
                    b"\x1f".as_slice(),
                    b"\x1b[95;5u",
                    b"\x1b[45:95;6u",
                    b"\x1b[27;5;95~",
                ],
            ),
            ("ctrl-[", vec![b"\x1b[91;5u".as_slice(), b"\x1b[27;5;91~"]),
        ] {
            for seq in seqs {
                let out = feed_once(spec, seq);
                assert!(out.detached, "spec={spec} must detach on {seq:?}");
                assert!(out.forward.is_empty());
            }
        }
        // Ctrl+Shift+Q must NOT detach ctrl-q; Ctrl+[ must forward arrow keys and release.
        assert!(!feed_once("ctrl-q", b"\x1b[81;6u").detached);
        assert!(!feed_once("ctrl-q", b"\x1b[93;5u").detached);
        assert_eq!(
            feed_once("ctrl-[", b"\x1b[A"),
            ParseOutput {
                forward: b"\x1b[A".to_vec(),
                detached: false
            }
        );
        assert_eq!(
            feed_once("ctrl-[", b"\x1b[91;5:3u"),
            ParseOutput {
                forward: b"\x1b[91;5:3u".to_vec(),
                detached: false
            }
        );
        // Bare 0x1b timeout detaches ctrl-[, but forwards for ctrl-].
        let mut p_bracket = DetachParser::new(parse_detach_key("ctrl-[").unwrap());
        assert_eq!(p_bracket.feed(b"\x1b", now), ParseOutput::default());
        assert!(p_bracket.flush_timeout().detached);
        let mut p_none = DetachParser::new(parse_detach_key("none").unwrap());
        assert_eq!(
            p_none.feed(b"\x1d\x1b[93;5u\x1b[27;5;93~", now),
            ParseOutput {
                forward: b"\x1d\x1b[93;5u\x1b[27;5;93~".to_vec(),
                detached: false
            }
        );

        // 4. Split reads across arbitrary byte boundaries.
        for (p1, p2) in [
            (b"abc\x1b".as_slice(), b"[93;5udef".as_slice()),
            (b"abc\x1b[93".as_slice(), b";5udef".as_slice()),
            (b"abc\x1b[27;5".as_slice(), b";93~def".as_slice()),
        ] {
            let mut p = DetachParser::new(parse_detach_key("ctrl-]").unwrap());
            let o1 = p.feed(p1, now);
            assert!(!o1.detached);
            assert_eq!(o1.forward, b"abc");
            assert!(p.flush_deadline().is_some());
            let o2 = p.feed(p2, now);
            assert!(o2.detached);
            assert!(o2.forward.is_empty());
            assert!(p.flush_deadline().is_none());
        }

        // 5. Standalone Esc flushes on timeout without detaching; Esc+key flushes immediately.
        let mut p = DetachParser::new(parse_detach_key("ctrl-]").unwrap());
        assert_eq!(p.feed(b"\x1b", now), ParseOutput::default());
        assert_eq!(p.flush_deadline(), Some(now + ESC_SEQUENCE_TIMEOUT));
        assert_eq!(
            p.flush_timeout(),
            ParseOutput {
                forward: b"\x1b".to_vec(),
                detached: false
            }
        );
        assert_eq!(
            p.feed(b"\x1bj", now),
            ParseOutput {
                forward: b"\x1bj".to_vec(),
                detached: false
            }
        );
        assert_eq!(
            p.feed(b"\x1b[A", now),
            ParseOutput {
                forward: b"\x1b[A".to_vec(),
                detached: false
            }
        );

        // 6. Bracketed paste: normal paste passes through untouched; detach bytes inside
        //    paste preserve existing behavior (forward prefix before detach and detach).
        assert_eq!(
            feed_once("ctrl-]", b"\x1b[200~hello world\x1b[201~"),
            ParseOutput {
                forward: b"\x1b[200~hello world\x1b[201~".to_vec(),
                detached: false
            }
        );
        for pasted in [
            b"\x1b[200~hello\x1dworld\x1b[201~".as_slice(),
            b"\x1b[200~hello\x1b[93;5uworld\x1b[201~",
        ] {
            assert_eq!(
                feed_once("ctrl-]", pasted),
                ParseOutput {
                    forward: b"\x1b[200~hello".to_vec(),
                    detached: true
                }
            );
        }
    }

    #[test]
    fn ws_url_and_endpoint_debug_redacts_token() {
        assert_eq!(
            ws_term_url("https://node.ts.net:7420/").unwrap(),
            "wss://node.ts.net:7420/v1/ws/term"
        );
        assert_eq!(
            ws_term_url("http://127.0.0.1:7420").unwrap(),
            "ws://127.0.0.1:7420/v1/ws/term"
        );
        assert!(ws_term_url("ftp://example.com").is_err());

        let ep = AttachEndpoint::Remote {
            base_url: "https://node.ts.net:7420".into(),
            token: Some("super-secret".into()),
            quic_addr: None,
        };
        let dbg = format!("{ep:?}");
        assert!(!dbg.contains("super-secret"), "{dbg}");
        assert!(dbg.contains("has_token: true"), "{dbg}");
    }

    #[test]
    fn panic_restores_terminal_before_drop() {
        // Keep the process-wide panic hook and stdin changes private to this test.
        if !run_in_isolated_child("attach::tests::panic_restores_terminal_before_drop") {
            return;
        }

        let (_master, slave) = open_pty();
        let slave = slave.as_raw_fd();
        // SAFETY: the child owns stdin and holds both PTY ends open.
        unsafe {
            assert_eq!(libc::dup2(slave, libc::STDIN_FILENO), libc::STDIN_FILENO);
        }
        let attrs = || unsafe {
            // SAFETY: tcgetattr initializes this termios on success.
            let mut t: libc::termios = std::mem::zeroed();
            assert_eq!(libc::tcgetattr(slave, &mut t), 0);
            (
                t.c_lflag & !libc::PENDIN,
                t.c_iflag,
                t.c_oflag,
                t.c_cflag,
                t.c_cc,
            )
        };
        let before = attrs();
        let raw = RawTerminal::enter().unwrap();
        assert_ne!(attrs(), before);
        // Hold the guard outside catch_unwind so Drop cannot mask a missing hook.
        assert!(panic::catch_unwind(|| panic!("simulate attach failure")).is_err());
        assert_eq!(attrs(), before);
        drop(raw);
    }

    #[test]
    fn reconnect_rejects_mismatched_instance_id() {
        use axon_proto::term_frame::StreamState;
        use tokio::net::UnixListener;

        const CHILD: &str = "AXON_TEST_RECONNECT_CHILD";
        if env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = Command::new(env::current_exe().unwrap())
                .env_clear()
                .env("HOME", home.path())
                .env(CHILD, "1")
                .args([
                    "--exact",
                    "attach::tests::reconnect_rejects_mismatched_instance_id",
                ])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
            return;
        }

        let (_master, slave) = open_pty();
        let slave = slave.as_raw_fd();
        // SAFETY: the child owns stdin and holds both PTY ends open.
        unsafe {
            assert_eq!(libc::dup2(slave, libc::STDIN_FILENO), libc::STDIN_FILENO);
        }

        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("mock.sock");
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let listener = UnixListener::bind(&sock_path).unwrap();
            let key: PaneKey = "a:p-11111111".parse().unwrap();
            let server_key = key.clone();
            let server = tokio::spawn(async move {
                let id1 = InstanceId::new("inst-one").unwrap();
                let id2 = InstanceId::new("inst-two").unwrap();
                for (attempt, inst) in [id1, id2].into_iter().enumerate() {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut req = Vec::new();
                    while !req.ends_with(b"\r\n\r\n") {
                        req.push(stream.read_u8().await.unwrap());
                    }
                    stream
                        .write_all(
                            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: axon-term\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    // Read Subscribe frame.
                    let mut hdr = [0u8; HEADER_LEN];
                    stream.read_exact(&mut hdr).await.unwrap();
                    let h = TermFrame::decode_header(&hdr).unwrap();
                    let mut body = vec![0u8; h.payload_len as usize];
                    stream.read_exact(&mut body).await.unwrap();

                    let ack = TermFrame {
                        stream_id: STREAM,
                        flags: 0,
                        payload: Payload::StreamState(StreamState {
                            state: StreamStatus::Connected,
                            pane_key: Some(server_key.clone()),
                            instance_id: Some(inst),
                            lease_granted: Some(true),
                            lease_gen: Some((attempt + 1) as u64),
                            reason: None,
                            hears_shown: false,
                            confirms_input: false,
                        }),
                    };
                    stream.write_all(&ack.encode().unwrap()).await.unwrap();

                    if attempt == 0 {
                        let rec = TermFrame {
                            stream_id: STREAM,
                            flags: 0,
                            payload: Payload::StreamState(StreamState {
                                state: StreamStatus::Reconnecting,
                                pane_key: Some(server_key.clone()),
                                instance_id: None,
                                lease_granted: Some(false),
                                lease_gen: None,
                                reason: None,
                                hears_shown: false,
                                confirms_input: false,
                            }),
                        };
                        stream.write_all(&rec.encode().unwrap()).await.unwrap();
                        drop(stream);
                    } else {
                        // Client must send Unsubscribe and exit rather than attaching to inst-two.
                        let mut hdr = [0u8; HEADER_LEN];
                        stream.read_exact(&mut hdr).await.unwrap();
                        let h = TermFrame::decode_header(&hdr).unwrap();
                        let mut body = vec![0u8; h.payload_len as usize];
                        stream.read_exact(&mut body).await.unwrap();
                        let mut full = hdr.to_vec();
                        full.extend_from_slice(&body);
                        let frame = TermFrame::decode(&full).unwrap();
                        assert!(matches!(frame.payload, Payload::Unsubscribe), "{frame:?}");
                    }
                }
            });

            let endpoint = AttachEndpoint::Unix {
                socket: sock_path.to_str().unwrap().to_owned(),
            };
            let mut detaching = false;
            let end = session(&endpoint, key, None, false, &mut detaching)
                .await
                .unwrap();
            assert!(matches!(end, AttachEnd::Exited));
            server.await.unwrap();
        });
    }

    fn is_fd_raw(fd: RawFd) -> bool {
        let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: tcgetattr reads terminal attributes for an open PTY fd.
        if unsafe { libc::tcgetattr(fd, termios.as_mut_ptr()) } != 0 {
            return false;
        }
        // SAFETY: tcgetattr succeeded and initialized `termios`.
        let termios = unsafe { termios.assume_init() };
        (termios.c_lflag & libc::ICANON) == 0
    }

    fn wait_fd_raw(fd: RawFd, limit: Duration) {
        let deadline = std::time::Instant::now() + limit;
        while !is_fd_raw(fd) {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for PTY fd {fd} to leave canonical mode (ICANON=0)"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn extended_keys_detach_during_active_and_reconnect_sessions() {
        use axon_proto::term_frame::StreamState;
        use std::sync::mpsc;
        use tokio::net::UnixListener;

        const CHILD: &str = "AXON_TEST_EXTENDED_DETACH_CHILD";
        if env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = Command::new(env::current_exe().unwrap())
                .env_clear()
                .env("HOME", home.path())
                .env(CHILD, "1")
                .args([
                    "--exact",
                    "attach::tests::extended_keys_detach_during_active_and_reconnect_sessions",
                ])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}"
            );
            return;
        }

        let (mut master, slave) = open_pty();
        let slave = slave.as_raw_fd();
        // SAFETY: the child owns stdin and holds both PTY ends open.
        unsafe {
            assert_eq!(libc::dup2(slave, libc::STDIN_FILENO), libc::STDIN_FILENO);
        }

        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Case 1: Active session — standalone Esc forwards quickly (<500ms), then
            // split CSI u (`\x1b[` + `93;5u`) detaches cleanly without forwarding detach bytes.
            assert!(
                !is_fd_raw(libc::STDIN_FILENO),
                "stdin must start in canonical mode before active session"
            );
            let sock1 = dir.path().join("active.sock");
            let listener1 = UnixListener::bind(&sock1).unwrap();
            let key: PaneKey = "a:p-22222222".parse().unwrap();
            let server_key = key.clone();
            let (connected_tx, connected_rx) = mpsc::channel::<()>();
            let (esc_seen_tx, esc_seen_rx) = mpsc::channel::<()>();
            let server1 = tokio::spawn(async move {
                let (mut stream, _) = listener1.accept().await.unwrap();
                let mut req = Vec::new();
                while !req.ends_with(b"\r\n\r\n") {
                    req.push(stream.read_u8().await.unwrap());
                }
                stream
                    .write_all(
                        b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: axon-term\r\n\r\n",
                    )
                    .await
                    .unwrap();
                let mut hdr = [0u8; HEADER_LEN];
                stream.read_exact(&mut hdr).await.unwrap();
                let h = TermFrame::decode_header(&hdr).unwrap();
                let mut body = vec![0u8; h.payload_len as usize];
                stream.read_exact(&mut body).await.unwrap();
                let ack = TermFrame {
                    stream_id: STREAM,
                    flags: 0,
                    payload: Payload::StreamState(StreamState {
                        state: StreamStatus::Connected,
                        pane_key: Some(server_key.clone()),
                        instance_id: Some(InstanceId::new("inst-ext-1").unwrap()),
                        lease_granted: Some(true),
                        lease_gen: Some(1),
                        reason: None,
                        hears_shown: false,
                        confirms_input: false,
                    }),
                };
                stream.write_all(&ack.encode().unwrap()).await.unwrap();
                let _ = connected_tx.send(());

                let mut received = Vec::new();
                let mut notified_esc = false;
                loop {
                    let mut hdr = [0u8; HEADER_LEN];
                    if stream.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let h = TermFrame::decode_header(&hdr).unwrap();
                    let mut body = vec![0u8; h.payload_len as usize];
                    stream.read_exact(&mut body).await.unwrap();
                    let mut full = hdr.to_vec();
                    full.extend_from_slice(&body);
                    let frame = TermFrame::decode(&full).unwrap();
                    match frame.payload {
                        Payload::Input(bytes) => {
                            received.extend_from_slice(&bytes);
                            if !notified_esc && received.contains(&0x1b) {
                                notified_esc = true;
                                let _ = esc_seen_tx.send(());
                            }
                        }
                        Payload::Pause => {
                            let paused = TermFrame {
                                stream_id: STREAM,
                                flags: 0,
                                payload: Payload::StreamState(StreamState {
                                    state: StreamStatus::Connected,
                                    pane_key: Some(server_key.clone()),
                                    instance_id: Some(InstanceId::new("inst-ext-1").unwrap()),
                                    lease_granted: Some(false),
                                    lease_gen: None,
                                    reason: None,
                                    hears_shown: false,
                                    confirms_input: false,
                                }),
                            };
                            let _ = stream.write_all(&paused.encode().unwrap()).await;
                            break;
                        }
                        _ => {}
                    }
                }
                received
            });

            let writer = std::thread::spawn(move || {
                connected_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("server1 must send Connected ack");
                wait_fd_raw(libc::STDIN_FILENO, Duration::from_secs(2));
                // Standalone Esc must be forwarded without perceptible delay.
                master.write_all(b"\x1b").unwrap();
                master.flush().unwrap();
                esc_seen_rx
                    .recv_timeout(Duration::from_secs(1))
                    .expect("standalone Esc must be forwarded promptly");
                // Split CSI u Ctrl+]: two separate writes without a voluntary sleep that
                // could oversleep past ESC_SEQUENCE_TIMEOUT (20ms) on contended CI VMs.
                master.write_all(b"hi\x1b[").unwrap();
                master.flush().unwrap();
                master.write_all(b"93;5u").unwrap();
                master.flush().unwrap();
                master
            });

            let ep1 = AttachEndpoint::Unix {
                socket: sock1.to_str().unwrap().to_owned(),
            };
            let mut detaching = false;
            let end1 = timeout(
                Duration::from_secs(2),
                session(
                    &ep1,
                    key.clone(),
                    parse_detach_key("ctrl-]").unwrap(),
                    false,
                    &mut detaching,
                ),
            )
            .await
            .expect("split CSI u Ctrl+] must detach active session promptly")
            .unwrap();
            assert!(matches!(end1, AttachEnd::Detached));
            assert!(
                !is_fd_raw(libc::STDIN_FILENO),
                "RawTerminal must restore canonical mode after active session"
            );
            let received = server1.await.unwrap();
            assert_eq!(
                received, b"\x1bhi",
                "only standalone Esc and prefix before detach sequence may be forwarded"
            );
            let mut master = writer.join().unwrap();

            // Case 2: Reconnect waiting — split CSI u and xterm modifyOtherKeys detach cleanly.
            for (label, part1, part2) in [
                ("csi-u", b"\x1b[93" as &[u8], b";5u" as &[u8]),
                ("xterm", b"\x1b[27;5" as &[u8], b";93~" as &[u8]),
            ] {
                assert!(
                    !is_fd_raw(libc::STDIN_FILENO),
                    "stdin must be canonical before reconnect case {label}"
                );
                let sock = dir.path().join(format!("rec-{label}.sock"));
                let listener = UnixListener::bind(&sock).unwrap();
                let server_key = key.clone();
                let (reconnecting_tx, reconnecting_rx) = mpsc::channel::<()>();
                let server = tokio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut req = Vec::new();
                    while !req.ends_with(b"\r\n\r\n") {
                        req.push(stream.read_u8().await.unwrap());
                    }
                    stream
                        .write_all(
                            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: axon-term\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    let mut hdr = [0u8; HEADER_LEN];
                    stream.read_exact(&mut hdr).await.unwrap();
                    let h = TermFrame::decode_header(&hdr).unwrap();
                    let mut body = vec![0u8; h.payload_len as usize];
                    stream.read_exact(&mut body).await.unwrap();
                    let rec = TermFrame {
                        stream_id: STREAM,
                        flags: 0,
                        payload: Payload::StreamState(StreamState {
                            state: StreamStatus::Reconnecting,
                            pane_key: Some(server_key),
                            instance_id: None,
                            lease_granted: Some(false),
                            lease_gen: None,
                            reason: None,
                            hears_shown: false,
                            confirms_input: false,
                        }),
                    };
                    stream.write_all(&rec.encode().unwrap()).await.unwrap();
                    let _ = reconnecting_tx.send(());
                    drop(stream);
                    drop(listener);
                });

                let p1 = part1.to_vec();
                let p2 = part2.to_vec();
                let writer = std::thread::spawn(move || {
                    reconnecting_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("server must send Reconnecting state");
                    // RawTerminal was dropped and restored between cases; re-wait for ICANON=0.
                    wait_fd_raw(libc::STDIN_FILENO, Duration::from_secs(2));
                    master.write_all(&p1).unwrap();
                    master.flush().unwrap();
                    master.write_all(&p2).unwrap();
                    master.flush().unwrap();
                    master
                });
                let ep = AttachEndpoint::Unix {
                    socket: sock.to_str().unwrap().to_owned(),
                };
                let mut detaching = false;
                let end = timeout(
                    Duration::from_secs(2),
                    session(
                        &ep,
                        key.clone(),
                        parse_detach_key("ctrl-]").unwrap(),
                        false,
                        &mut detaching,
                    ),
                )
                .await
                .unwrap_or_else(|_| panic!("{label} must detach during reconnect wait"))
                .unwrap();
                assert!(matches!(end, AttachEnd::Detached), "{label}");
                assert!(
                    !is_fd_raw(libc::STDIN_FILENO),
                    "RawTerminal must restore canonical mode after reconnect case {label}"
                );
                server.await.unwrap();
                master = writer.join().unwrap();
            }
        });
    }
}
