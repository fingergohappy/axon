//! Interactive attach over the daemon's private Unix socket.
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::PaneKey,
    term_frame::{
        FrameHeader, HEADER_LEN, MAX_COLS, MAX_ROWS, Payload, StreamStatus, Subscribe, TermFrame,
    },
};
use std::{
    io::{self, Write},
    os::fd::{AsFd, AsRawFd, OwnedFd},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, unix::AsyncFd},
    net::UnixStream,
    signal::unix::{SignalKind, signal},
    time::timeout,
};

const STREAM: u32 = 1;
const DETACH: u8 = 0x1d;

pub async fn attach(socket: &str, key: PaneKey) -> Result<()> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    let mut quit = signal(SignalKind::quit())?;
    tokio::select! {
        result = session(socket, key) => result,
        _ = interrupt.recv() => Ok(()),
        _ = terminate.recv() => Ok(()),
        _ = hangup.recv() => Ok(()),
        _ = quit.recv() => Ok(()),
    }
}

async fn session(socket: &str, key: PaneKey) -> Result<()> {
    let mut resize = signal(SignalKind::window_change())?;
    let mut socket = timeout(Duration::from_secs(5), upgrade(socket)).await??;
    let _raw = RawTerminal::enter().context("attach requires a terminal on stdin")?;
    let fd = io::stdin().as_fd().try_clone_to_owned()?;
    // SAFETY: AsyncFd exclusively owns this duplicate until it unregisters it.
    let stdin = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE)? };
    let (cols, rows) = dimensions()?;
    let (mut rx, mut tx) = socket.split();
    send(
        &mut tx,
        Payload::Subscribe(Subscribe {
            pane_key: key.clone(),
            cols,
            rows,
            is_owner: true,
        }),
    )
    .await?;
    let ack = timeout(Duration::from_secs(10), receive(&mut rx)).await??;
    match ack {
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
                state.lease_granted == Some(true) && state.lease_gen.is_some(),
                "another client owns the interactive lease"
            );
        }
        Payload::Error(e) => bail!("{}", e.message),
        _ => bail!("expected terminal subscription acknowledgement"),
    }

    // A partial header/body read must survive concurrent keystrokes and resizes.
    let output = async {
        loop {
            match receive(&mut rx).await? {
                Payload::HydrateSnapshot { raw_bytes, .. } | Payload::Output(raw_bytes) => {
                    let mut out = io::stdout().lock();
                    out.write_all(&raw_bytes)?;
                    out.flush()?;
                }
                Payload::StreamState(state) => match state.state {
                    StreamStatus::Exited => break Ok(()),
                    StreamStatus::Reconnecting => bail!("terminal connection lost"),
                    StreamStatus::Connected if state.lease_granted != Some(true) => break Ok(()),
                    StreamStatus::Connected => {}
                },
                Payload::Error(e) => bail!("{}", e.message),
                _ => bail!("unexpected terminal frame"),
            }
        }
    };
    tokio::pin!(output);
    let mut buf = [0; 8192];
    loop {
        tokio::select! {
            result = &mut output => return result,
            _ = resize.recv() => {
                let (cols, rows) = dimensions()?;
                send(&mut tx, Payload::Resize {cols, rows}).await?;
            }
            count = read_keys(&stdin, &mut buf) => {
                let bytes = &buf[..count?];
                let end = bytes.iter().position(|&b| b == DETACH).unwrap_or(bytes.len());
                if end != 0 {
                    send(&mut tx, Payload::Input(bytes[..end].to_vec())).await?;
                }
                if bytes.is_empty() || end < bytes.len() {
                    // Pause is ordered after preceding input. Give the owner
                    // a chance to acknowledge it before dropping the socket.
                    send(&mut tx, Payload::Pause).await?;
                    let _ = timeout(Duration::from_secs(1), &mut output).await;
                    let _ = send(&mut tx, Payload::Unsubscribe).await;
                    return Ok(());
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

async fn send(tx: &mut tokio::net::unix::WriteHalf<'_>, payload: Payload) -> Result<()> {
    let frame = TermFrame {
        stream_id: STREAM,
        flags: 0,
        payload,
    };
    tx.write_all(&frame.encode()?).await?;
    Ok(())
}

async fn receive(rx: &mut tokio::net::unix::ReadHalf<'_>) -> Result<Payload> {
    let mut header = [0; HEADER_LEN];
    rx.read_exact(&mut header).await?;
    let FrameHeader {
        stream_id,
        payload_len,
        ..
    } = TermFrame::decode_header(&header)?;
    ensure!(stream_id == STREAM, "unexpected terminal stream");
    let mut frame = header.to_vec();
    frame.resize(HEADER_LEN + payload_len as usize, 0);
    rx.read_exact(&mut frame[HEADER_LEN..]).await?;
    Ok(TermFrame::decode(&frame)?.payload)
}

struct RawTerminal(libc::termios);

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
            if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(original))
        }
    }
}

impl Drop for RawTerminal {
    fn drop(&mut self) {
        // SAFETY: self.0 is the saved terminal state, still valid on unwind.
        while unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &self.0) } < 0 {
            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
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
