//! Interactive attach over the daemon's private Unix socket, WSS, or QUIC.
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::PaneKey,
    term_frame::{
        FrameHeader, HEADER_LEN, MAX_COLS, MAX_ROWS, Payload, StreamStatus, Subscribe, TermFrame,
    },
};
use std::{
    fmt,
    io::{self, IsTerminal, Write},
    os::fd::{AsFd, AsRawFd, OwnedFd},
    panic,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, unix::AsyncFd},
    net::UnixStream,
    signal::unix::{SignalKind, signal},
    time::timeout,
};

const STREAM: u32 = 1;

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
    Detached,
    Closed,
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
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut quit = signal(SignalKind::quit())?;
    tokio::select! {
        result = session(endpoint, key, detach_key, read_only) => result,
        _ = interrupt.recv() => Ok(AttachEnd::Closed),
        _ = terminate.recv() => Ok(AttachEnd::Closed),
        _ = hangup.recv() => Ok(AttachEnd::Closed),
        _ = quit.recv() => Ok(AttachEnd::Closed),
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

async fn session(
    endpoint: &AttachEndpoint,
    key: PaneKey,
    detach_key: Option<DetachKey>,
    read_only: bool,
) -> Result<AttachEnd> {
    let mut resize = signal(SignalKind::window_change())?;
    let _raw = RawTerminal::enter().context("attach requires a terminal on stdin")?;
    let fd = io::stdin().as_fd().try_clone_to_owned()?;
    // SAFETY: AsyncFd exclusively owns this duplicate until it unregisters it.
    let stdin = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE)? };
    let (cols, rows) = dimensions()?;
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
        Payload::StreamState(state) if state.state == StreamStatus::Reconnecting => {
            bail!(PaneUnavailable("terminal connection lost"));
        }
        Payload::Error(e) if e.code == "pane_not_found" => {
            bail!(PaneUnavailable("pane not found"));
        }
        Payload::StreamState(state) => {
            ensure!(
                state.state == StreamStatus::Connected,
                "terminal connection lost"
            );
            ensure!(
                state.pane_key.as_ref() == Some(&key) && state.instance_id.is_some(),
                "unexpected terminal identity"
            );
            ensure!(
                read_only || (state.lease_granted == Some(true) && state.lease_gen.is_some()),
                "another client owns the interactive lease"
            );
        }
        Payload::Error(e) => bail!("{}", e.message),
        _ => bail!("expected terminal subscription acknowledgement"),
    }

    if read_only || io::stderr().is_terminal() {
        let mut err = io::stderr().lock();
        let mode = if read_only { "read-only, " } else { "" };
        let hint = match &detach_key {
            Some(dk) => format!("Attached to {key} ({mode}detach: {})\r\n", dk.label),
            None => format!("Attached to {key} ({mode}detach key disabled)\r\n"),
        };
        let _ = err.write_all(hint.as_bytes());
        let _ = err.flush();
    }

    let detach_byte = detach_key.as_ref().map(|d| d.byte);
    let mut buf = [0; 8192];
    loop {
        tokio::select! {
            frame = transport.recv() => {
                match frame? {
                    Payload::HydrateSnapshot { raw_bytes, .. } | Payload::Output(raw_bytes) => {
                        let mut out = io::stdout().lock();
                        out.write_all(&raw_bytes)?;
                        out.flush()?;
                    }
                    Payload::StreamState(state) => match state.state {
                        StreamStatus::Exited => return Ok(AttachEnd::Closed),
                        StreamStatus::Reconnecting => bail!(PaneUnavailable("terminal connection lost")),
                        StreamStatus::Connected if !read_only && state.lease_granted != Some(true) => return Ok(AttachEnd::Closed),
                        StreamStatus::Connected => {}
                    },
                    Payload::Error(e) => bail!("{}", e.message),
                    _ => bail!("unexpected terminal frame"),
                }
            }
            _ = resize.recv(), if !read_only => {
                let (cols, rows) = dimensions()?;
                transport.send(Payload::Resize {cols, rows}).await?;
            }
            count = read_keys(&stdin, &mut buf) => {
                let bytes = &buf[..count?];
                let end = match detach_byte {
                    Some(b) => bytes.iter().position(|&c| c == b).unwrap_or(bytes.len()),
                    None => bytes.len(),
                };
                if !read_only && end != 0 {
                    transport.send(Payload::Input(bytes[..end].to_vec())).await?;
                }
                if bytes.is_empty() || end < bytes.len() {
                    // Pause is ordered after preceding input. Give the owner
                    // a chance to acknowledge it before dropping the socket.
                    transport.send(Payload::Pause).await?;
                    let _ = timeout(Duration::from_secs(1), async {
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
                    return Ok(if bytes.is_empty() {
                        AttachEnd::Closed
                    } else {
                        AttachEnd::Detached
                    });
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
    use std::{env, process::Command};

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

        let (mut master, mut slave) = (-1, -1);
        // SAFETY: openpty initializes both descriptors. The child owns stdin
        // and retains the master until the test process exits.
        unsafe {
            let null = std::ptr::null_mut();
            assert_eq!(
                libc::openpty(&mut master, &mut slave, null, null.cast(), null.cast()),
                0
            );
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
}
