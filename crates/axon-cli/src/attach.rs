//! Interactive attach over the daemon's private Unix socket, WSS, or QUIC.
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::{InstanceId, PaneKey},
    term_frame::{
        FrameHeader, HEADER_LEN, MAX_COLS, MAX_ROWS, Payload, StreamStatus, Subscribe, TermFrame,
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
    pub(crate) label: String,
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

async fn drain_keys_until<F, T>(
    stdin: &AsyncFd<OwnedFd>,
    resize: &mut Signal,
    detach_byte: Option<u8>,
    detaching: &mut bool,
    buf: &mut [u8],
    fut: F,
) -> Result<DrainOutcome<T>>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    loop {
        tokio::select! {
            out = &mut fut => return Ok(DrainOutcome::Done(out)),
            _ = resize.recv() => {
                // Fresh outer dimensions will be sent once reconnected.
            }
            count = read_keys(stdin, buf) => {
                if matches!(count, Ok(0))
                    || count.as_ref().is_err_and(|e| e.raw_os_error() == Some(libc::EIO))
                {
                    return Ok(DrainOutcome::HostClosed);
                }
                let bytes = &buf[..count?];
                if let Some(b) = detach_byte
                    && bytes.contains(&b)
                {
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
    let detach_byte = detach_key.as_ref().map(|d| d.byte);
    let detach_hint = format_detach_hint(&detach_key);
    let mode = if read_only { "read-only, " } else { "" };
    let mut buf = [0; 8192];
    let mut printed_attached = false;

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
                tokio::select! {
                    frame = transport.recv() => {
                        match frame {
                            Ok(Payload::HydrateSnapshot { raw_bytes, .. } | Payload::Output(raw_bytes)) => {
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
                    count = read_keys(&stdin, &mut buf) => {
                        if matches!(count, Ok(0)) || count.as_ref().is_err_and(|e| e.raw_os_error() == Some(libc::EIO)) {
                            let _ = timeout(Duration::from_millis(200), async {
                                let _ = transport.send(Payload::Pause).await;
                                let _ = transport.send(Payload::Unsubscribe).await;
                            }).await;
                            return Ok(AttachEnd::HostClosed);
                        }
                        let bytes = &buf[..count?];
                        let end = match detach_byte {
                            Some(b) => bytes.iter().position(|&c| c == b).unwrap_or(bytes.len()),
                            None => bytes.len(),
                        };
                        *detaching = end < bytes.len();
                        if !read_only && end != 0 && transport.send(Payload::Input(bytes[..end].to_vec())).await.is_err() {
                            if *detaching {
                                return Ok(AttachEnd::Detached);
                            }
                            break;
                        }
                        if *detaching {
                            // Pause is ordered after preceding input. Give the owner
                            // a chance to acknowledge it before dropping the socket.
                            let _ = timeout(Duration::from_secs(1), async {
                                if transport.send(Payload::Pause).await.is_err() {
                                    return;
                                }
                                loop {
                                    match transport.recv().await {
                                        Ok(Payload::StreamState(s))
                                            if s.state == StreamStatus::Exited
                                                || s.lease_granted != Some(true) =>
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
                detach_byte,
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
                detach_byte,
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

    #[test]
    fn pty_readability_is_not_a_hangup() {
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
        const CHILD: &str = "AXON_TEST_TERMINAL_CHILD";
        if env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            let output = Command::new(env::current_exe().unwrap())
                .env_clear()
                .env("HOME", home.path())
                .env(CHILD, "1")
                .args([
                    "--exact",
                    "attach::tests::panic_restores_terminal_before_drop",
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
}
