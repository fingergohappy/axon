mod launch;
mod stream;
pub use stream::{StreamFrame, StreamWriter, Subscription};

use crate::{
    DispatchWriteOutcome, Ending, GateObserver, InterruptKind, Mux, MuxError, ProcessInfo,
    ReapReport, Reconciliation, Result, ShimConfig, SpawnRequest, proc::TermModes, shim::file_id,
    wire::*,
};
use async_trait::async_trait;
#[cfg(target_os = "linux")]
use axon_proto::v2::SHIM_PROTOCOL_TERMINAL;
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey, validate_id, validate_node_name},
    term_frame::{CURSOR_VISIBLE, Payload, StreamStatus, Subscribe},
    v2::{
        GateObservation, GateState, SHIM_PROTOCOL_MULTILINE_PASTE, ShimExitRecord, ShimHandshake,
    },
};
use serde::de::DeserializeOwned;
use std::{
    collections::{HashMap, VecDeque},
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::{net::UnixStream, time::timeout};
use uuid::Uuid;

/// Explicit shutdown makes lease revocation independent of the last close.
/// A concurrently forked process can transiently hold a CLOEXEC duplicate.
struct Connection(UnixStream);
impl Drop for Connection {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        // SAFETY: the socket remains owned until this destructor returns.
        unsafe {
            libc::shutdown(self.0.as_raw_fd(), libc::SHUT_RDWR);
        }
    }
}

pub enum ForceCloseOutcome {
    Reaped(ReapReport),
    ExitRecorded(ShimExitRecord),
    ConfirmedAbsent(ReapReport),
}

/// A pane that should live, but no shim answers for it.
pub struct Unverified {
    pub id: String,
    pub instance: InstanceId,
    /// The process ID of its program, and when that started.
    pub child: (u32, u64),
}

/// So long the start of the daemon waits for a shim that is about to end.
const SHIM_ENDS: Duration = Duration::from_secs(3);
const LOOK_AGAIN: Duration = Duration::from_millis(200);

pub struct NativePtyBackend {
    dir: PathBuf,
    node: String,
    sock: PathBuf,
    program: PathBuf,
    pub ring_bytes: usize,
    controls: Mutex<HashMap<String, (Endpoint, Connection)>>,
    /// The last panes that have ended, as their records are removed.
    endings: Mutex<VecDeque<(InstanceId, Ending)>>,
}

#[derive(Clone)]
struct Endpoint {
    path: PathBuf,
    hello: ShimHandshake,
    token: Uuid,
    /// When the shim last said who it is and how much was printed.
    greeted: Instant,
}

async fn connect(path: &Path) -> Result<(UnixStream, ShimHandshake)> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_socket()
        || meta.mode() & 0o7777 != 0o600
        || meta.uid() != unsafe { libc::geteuid() }
    {
        return reject("unsafe shim socket");
    }
    let mut s = UnixStream::connect(path).await?;
    check_peer(&s)?;
    let h = receive::<ShimHandshake>(&mut s).await?;
    if !compatible(&h) || h.child_pid <= 1 || h.child_start_time == 0 {
        return reject("incompatible or unknown shim");
    }
    Ok((s, h))
}

impl Endpoint {
    async fn open_with_hello(&self, action: Action) -> Result<(UnixStream, ShimHandshake)> {
        let (mut s, h) = connect(&self.path).await?;
        if h.instance_id != self.hello.instance_id
            || h.control_gen != self.hello.control_gen
            || h.pane_id != self.hello.pane_id
        {
            return reject("stale shim control");
        }
        send(&mut s, &Request::Call(self.token, action)).await?;
        Ok((s, h))
    }
    async fn open(&self, action: Action) -> Result<UnixStream> {
        Ok(self.open_with_hello(action).await?.0)
    }
    async fn rpc<T: DeserializeOwned>(&self, action: Action) -> Result<T> {
        let budget = match &action {
            Action::Kill(_, grace) => grace.saturating_add(TIMEOUT),
            _ => TIMEOUT,
        };
        timeout(budget, async {
            let mut s = self.open(action).await?;
            receive(&mut s).await
        })
        .await?
    }
    /// A shim runs as long as its pane, so an old one goes on doing this in the
    /// way of its time, which can be to start `ps` for each question. What the
    /// system tells needs no shim. What only the terminal knows still does:
    /// one that is too old says nothing of it here, see `terminal_modes`.
    #[cfg(target_os = "linux")]
    async fn inspect(&self) -> Result<Vec<ProcessInfo>> {
        let (pid, start) = (self.hello.child_pid, self.hello.child_start_time);
        let tells = negotiated_protocol(&self.hello) >= SHIM_PROTOCOL_TERMINAL;
        let rows =
            tokio::task::spawn_blocking(move || crate::proc::inspect_program(pid, start, !tells));
        let mut rows = rows
            .await
            .map_err(|e| MuxError::Rejected(e.to_string()))??;
        if tells && let Some(root) = rows.first_mut() {
            let (raw, modes) = self.rpc(Action::Terminal).await?;
            root.tty_raw = raw;
            root.modes = Some(modes);
        }
        Ok(rows)
    }
    #[cfg(not(target_os = "linux"))]
    async fn inspect(&self) -> Result<Vec<ProcessInfo>> {
        self.rpc(Action::Inspect).await
    }
    async fn rpc_with_offset<T: DeserializeOwned>(&self, action: Action) -> Result<(T, u64)> {
        let budget = match &action {
            Action::Kill(_, grace) => grace.saturating_add(TIMEOUT),
            _ => TIMEOUT,
        };
        timeout(budget, async {
            let (mut s, h) = self.open_with_hello(action).await?;
            Ok((receive(&mut s).await?, h.output_offset))
        })
        .await?
    }
}

impl NativePtyBackend {
    /// program is an executable taking `shim` with a ShimConfig on stdin.
    pub fn new(
        node: impl Into<String>,
        dir: impl Into<PathBuf>,
        sock: impl Into<PathBuf>,
        program: impl Into<PathBuf>,
    ) -> Result<Self> {
        let node = node.into();
        validate_node_name(&node)?;
        let dir = dir.into();
        private_dir(&dir)?;
        Ok(Self {
            node,
            dir,
            sock: sock.into(),
            program: program.into(),
            ring_bytes: 2 * 1024 * 1024,
            controls: Mutex::default(),
            endings: Mutex::default(),
        })
    }
    fn endpoint(&self, pane: &str) -> Result<Endpoint> {
        validate_id(pane)?;
        self.controls
            .lock()
            .unwrap()
            .get(pane)
            .map(|(ep, _)| ep.clone())
            .ok_or_else(|| MuxError::Rejected("no controller for pane".into()))
    }

    /// True if the live shim for `pane` negotiated protocol >= 2 (preserves
    /// `\n` and `\t` inside bracketed paste). Legacy v1 shims return `false`.
    pub fn supports_multiline_paste(&self, pane: &str) -> bool {
        self.controls
            .lock()
            .unwrap()
            .get(pane)
            .is_some_and(|(ep, _)| ep.hello.max_protocol_version >= SHIM_PROTOCOL_MULTILINE_PASTE)
    }

    async fn probe_or_attach(
        &self,
        pane: &str,
        expected: Option<&InstanceId>,
    ) -> Result<ShimHandshake> {
        let path = socket_path(&self.dir, pane)?;
        let (mut s, mut h) = connect(&path).await?;
        if h.pane_id != pane
            || expected.is_some_and(|id| id != &h.instance_id)
            || !crate::proc::identity(h.child_pid).is_some_and(|info| {
                info.start == h.child_start_time
                    && info.pgid == h.child_pid
                    && s.peer_cred()
                        .ok()
                        .and_then(|p| p.pid())
                        .is_some_and(|peer| peer as u32 == info.ppid)
            })
        {
            return reject("unknown shim identity");
        }
        // The greeting alone gives us a fresh output watermark. Sending
        // Control on a healthy connection would revoke all its clients.
        if let Some((ep, control)) = self.controls.lock().unwrap().get_mut(pane)
            && ep.hello.instance_id == h.instance_id
            && ep.hello.control_gen == h.control_gen
            && connected(&control.0)
        {
            if ep.hello.child_pid != h.child_pid || ep.hello.child_start_time != h.child_start_time
            {
                return reject("changed child identity");
            }
            ep.hello.output_offset = h.output_offset;
            ep.greeted = Instant::now();
            return Ok(h);
        }
        h.control_gen = h
            .control_gen
            .checked_add(1)
            .ok_or_else(|| MuxError::Rejected("generation exhausted".into()))?;
        let proto = negotiated_protocol(&h);
        h.min_protocol_version = proto;
        h.max_protocol_version = proto;
        send(&mut s, &Request::Control(h.clone())).await?;
        let token = receive(&mut s).await?;
        let ep = Endpoint {
            path,
            hello: h.clone(),
            token,
            greeted: Instant::now(),
        };
        let mut controls = self.controls.lock().unwrap();
        if controls.get(pane).is_some_and(|(old, _)| {
            old.hello.instance_id == h.instance_id && old.hello.control_gen >= h.control_gen
        }) {
            return reject("stale handshake");
        }
        controls.insert(pane.to_owned(), (ep, Connection(s)));
        Ok(h)
    }

    /// How this pane has ended, if it did so a moment ago.
    pub fn ending(&self, pane: &str, instance: &InstanceId) -> Option<Ending> {
        // It is remembered before its record is removed.
        let path = exit_path(&self.dir, pane, instance).ok()?;
        read_ending(&path).ok().or_else(|| {
            let endings = self.endings.lock().unwrap();
            let found = endings.iter().find(|(key, _)| key == instance);
            found.map(|(_, ending)| ending.clone())
        })
    }

    fn exit(&self, path: &Path) -> Result<ShimExitRecord> {
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.len() > MAX_CONTROL as u64 {
            return reject("invalid exit record");
        }
        let record: ShimExitRecord = serde_json::from_slice(&fs::read(path)?)?;
        if exit_path(&self.dir, &record.pane_id, &record.instance_id)? != path {
            return reject("exit identity mismatch");
        }
        Ok(record)
    }

    /// Like `reconcile_shims`, but shims that are still connected are only asked
    /// again when their last answer is older than this. Until then the amount of
    /// output is that of the last answer. What ends is noticed at once.
    pub async fn reconcile_shims_within(&self, max_age: Duration) -> Result<Reconciliation> {
        private_dir(&self.dir)?;
        let mut report = Reconciliation::default();
        for entry in fs::read_dir(&self.dir)? {
            let path = entry?.path();
            let result = match path.file_name().and_then(|s| s.to_str()) {
                Some(name) if name.ends_with(".sock") => {
                    let pane = name.strip_suffix(".sock").unwrap();
                    match self.greeted_within(pane, max_age) {
                        Some(hello) => Ok(hello),
                        None => timeout(TIMEOUT, self.probe_or_attach(pane, None))
                            .await
                            .map_err(MuxError::from)
                            .and_then(|r| r),
                    }
                    .map(|h| report.live.push(h))
                }
                Some(name) if name.ends_with(".exit") => {
                    self.exit(&path).map(|r| report.exits.push(r))
                }
                _ => reject("unknown runtime entry"),
            };
            if let Err(e) = result {
                report.isolated.push((path, e.to_string()));
            }
        }
        // Check the actual path, not just the directory iteration: a new
        // spawn may have inserted a controller while probes were in flight.
        self.controls
            .lock()
            .unwrap()
            .retain(|_, (ep, _)| match fs::symlink_metadata(&ep.path) {
                Ok(meta) => meta.file_type().is_socket(),
                Err(e) => e.kind() != std::io::ErrorKind::NotFound,
            });
        Ok(report)
    }

    fn greeted_within(&self, pane: &str, max_age: Duration) -> Option<ShimHandshake> {
        let controls = self.controls.lock().unwrap();
        let (ep, control) = controls.get(pane)?;
        (ep.greeted.elapsed() < max_age && connected(&control.0)).then(|| ep.hello.clone())
    }

    /// Confirm whether the shim for `(pane, instance)` is demonstrably gone
    /// (missing socket or `ECONNREFUSED` dead socket, with no exit record and
    /// no active controller). Never infers death when connect succeeds, times
    /// out, or returns a permission error.
    pub async fn probe_shim_absent(&self, pane: &str, instance: &InstanceId) -> Result<bool> {
        validate_id(pane)?;
        if self
            .controls
            .lock()
            .unwrap()
            .get(pane)
            .is_some_and(|(ep, control)| &ep.hello.instance_id == instance && connected(&control.0))
        {
            return Ok(false);
        }
        let exit_file = exit_path(&self.dir, pane, instance)?;
        if self.exit(&exit_file).is_ok() {
            return Ok(false);
        }
        let path = socket_path(&self.dir, pane)?;
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(_) => return Ok(false),
            Ok(meta) if !meta.file_type().is_socket() => return Ok(false),
            Ok(_) => {}
        }
        match timeout(Duration::from_millis(500), UnixStream::connect(&path)).await {
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused => Ok(true),
            _ => Ok(false),
        }
    }

    /// Which of these panes have certainly ended without a record of it: nobody
    /// listens on the socket, and neither the program nor the shim exists any
    /// more. Their sockets go, too. Only before any new pane is started.
    ///
    /// A shim that writes its record has no program any more, and up to version
    /// 0.3.0 it does not listen any more either.
    pub async fn clear_lost(
        &self,
        panes: Vec<Unverified>,
        live: &[ShimHandshake],
    ) -> Vec<Unverified> {
        let is_gone = |pane: &Unverified| crate::proc::is_gone(pane.child.0, pane.child.1);
        let lost: Vec<_> = panes.into_iter().filter(is_gone).collect();
        if lost.is_empty() {
            return lost;
        }
        let ids: Vec<_> = lost.iter().map(|p| p.instance.to_string()).collect();
        let live: Vec<_> = live.iter().map(|hello| hello.child_pid).collect();
        let name = self.program.file_name().unwrap_or_default().to_owned();
        // No other shim can come: there is no new pane yet.
        let find = {
            let name = name.clone();
            move || crate::proc::shims(&name)
        };
        let Ok(Ok(shims)) = tokio::task::spawn_blocking(find).await else {
            return Vec::new();
        };
        let look = move || crate::proc::has_ending_shim(&shims, &name, &ids, &live);
        let until = Instant::now() + SHIM_ENDS;
        loop {
            let look = look.clone();
            match tokio::task::spawn_blocking(look).await {
                Ok(Ok(false)) => break,
                // Its record can still come. The next start looks again.
                _ if Instant::now() > until => return Vec::new(),
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
        // For a shim that could not be recognized.
        tokio::time::sleep(LOOK_AGAIN).await;
        let mut gone = Vec::new();
        for pane in lost {
            let path = socket_path(&self.dir, &pane.id).ok();
            let id = path.as_deref().and_then(file_id);
            let absent = self.probe_shim_absent(&pane.id, &pane.instance).await;
            if !matches!(absent, Ok(true)) {
                continue;
            }
            if let Some(path) = path.filter(|path| id.is_some() && file_id(path) == id) {
                let _ = fs::remove_file(path);
            }
            gone.push(pane);
        }
        gone
    }

    /// Capture the screen together with the shim's live monotonic `output_offset`
    /// without an extra socket round-trip.
    pub async fn capture_with_offset(
        &self,
        pane: &str,
        lines: usize,
        ansi: bool,
    ) -> Result<(String, u64)> {
        let ep = self.endpoint(pane)?;
        let (screen, offset) = ep.rpc_with_offset(Action::Capture(lines, ansi)).await?;
        if let Some((stored, _)) = self.controls.lock().unwrap().get_mut(pane)
            && stored.hello.instance_id == ep.hello.instance_id
        {
            stored.hello.output_offset = offset;
        }
        Ok((screen, offset))
    }

    /// What the program in this pane has set its terminal to, from a snapshot
    /// like the one that a client gets. Shims that do not report it with the
    /// processes tell it this way as well, back to the first version.
    pub async fn terminal_modes(&self, pane: &str) -> Result<TermModes> {
        let ep = self.endpoint(pane)?;
        let pane_key = PaneKey::new(&self.node, PaneBackend::Native, pane)
            .map_err(|e| MuxError::Rejected(e.to_string()))?;
        let request = Subscribe {
            pane_key,
            // It neither writes nor resizes.
            is_owner: false,
            tells_shown: false,
            cols: 80,
            rows: 24,
        };
        timeout(TIMEOUT, async {
            let mut stream = Subscription::open(ep, 1, request).await?;
            loop {
                let frame = stream.recv().await?.frame;
                match &frame.payload {
                    Payload::HydrateSnapshot { raw_bytes, .. } => {
                        return Ok(TermModes {
                            bracketed_paste: ends_with_paste_mode(raw_bytes),
                            cursor_shown: frame.flags & CURSOR_VISIBLE != 0,
                        });
                    }
                    Payload::StreamState(state) if state.state != StreamStatus::Connected => {
                        return reject("the pane has ended");
                    }
                    _ => {}
                }
            }
        })
        .await?
    }

    async fn probe_stale_socket(path: &Path) -> Result<bool> {
        match fs::symlink_metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
            Ok(meta) if !meta.file_type().is_socket() => reject("unsafe shim socket"),
            Ok(_) => match timeout(Duration::from_millis(500), UnixStream::connect(path)).await {
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::ConnectionRefused => Ok(true),
                Ok(Ok(_)) => reject("socket owned by another live shim"),
                Ok(Err(e)) => Err(e.into()),
                Err(elapsed) => Err(elapsed.into()),
            },
        }
    }

    /// Fallback close path when `kill_pane_tree` has no controller.
    /// Reattaches if the shim is actually alive; reaps any matching orphaned
    /// child tree and cleans stale dead sockets if the shim is confirmed gone.
    pub async fn force_close_without_controller(
        &self,
        pane: &str,
        instance: &InstanceId,
        boot_id: Option<&str>,
        child_pid: Option<u32>,
        child_start_time: Option<u64>,
        grace: Duration,
    ) -> Result<ForceCloseOutcome> {
        validate_id(pane)?;
        let exit_file = exit_path(&self.dir, pane, instance)?;
        if let Ok(record) = self.exit(&exit_file) {
            return Ok(ForceCloseOutcome::ExitRecorded(record));
        }
        if self.probe_or_attach(pane, Some(instance)).await.is_ok() {
            let report = self.kill_pane_tree(pane, instance, grace).await?;
            return Ok(ForceCloseOutcome::Reaped(report));
        }
        let path = socket_path(&self.dir, pane)?;
        let stale_socket = Self::probe_stale_socket(&path).await?;
        let mut report = ReapReport::default();
        if boot_id == Some(crate::boot_id().as_str())
            && let (Some(pid), Some(start)) = (child_pid, child_start_time)
            && crate::proc::identity(pid)
                .is_some_and(|p| p.start == start && p.pgid == pid && !p.zombie)
        {
            report = tokio::task::spawn_blocking(move || {
                crate::reap::reap_process_tree(pid, start, "", grace)
            })
            .await
            .map_err(|e| MuxError::Rejected(format!("reap task failed: {e}")))?;
        }
        if stale_socket {
            let _ = fs::remove_file(&path);
        }
        self.controls
            .lock()
            .unwrap()
            .retain(|key, (ep, _)| key != pane || &ep.hello.instance_id != instance);
        Ok(ForceCloseOutcome::ConfirmedAbsent(report))
    }
}

/// A snapshot sets the modes after it has drawn everything.
fn ends_with_paste_mode(snapshot: &[u8]) -> bool {
    let last = |mode: &[u8]| snapshot.windows(mode.len()).rposition(|w| w == mode);
    last(b"\x1b[?2004h") > last(b"\x1b[?2004l")
}

fn read_ending(path: &Path) -> Result<Ending> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

#[async_trait]
impl Mux for NativePtyBackend {
    async fn spawn_pane(&self, request: SpawnRequest) -> Result<ShimHandshake> {
        let sock_path = socket_path(&self.dir, &request.pane_id)?;
        crate::layout::size(request.cols, request.rows)?;
        if self
            .controls
            .lock()
            .unwrap()
            .get(&request.pane_id)
            .is_some_and(|(_, control)| connected(&control.0))
        {
            return reject("pane already has live controller");
        }
        if Self::probe_stale_socket(&sock_path).await? {
            let _ = fs::remove_file(&sock_path);
        }
        let config = ShimConfig {
            runtime_dir: self.dir.clone(),
            node_id: self.node.clone(),
            axon_sock: self.sock.clone(),
            request: request.clone(),
            ring_bytes: self.ring_bytes,
        };
        let h = timeout(TIMEOUT, launch::launch(&self.program, config)).await??;
        if h.pane_id != request.pane_id || h.instance_id != request.instance_id || !compatible(&h) {
            return reject("invalid startup handshake");
        }
        match timeout(
            TIMEOUT,
            self.probe_or_attach(&h.pane_id, Some(&h.instance_id)),
        )
        .await?
        {
            Ok(hello) => Ok(hello),
            Err(err) => {
                // A short-lived command may exit between stdout and accept.
                let path = exit_path(&self.dir, &h.pane_id, &h.instance_id)?;
                for _ in 0..100 {
                    if self.exit(&path).is_ok() {
                        return Ok(h);
                    }
                    if crate::proc::identity(h.child_pid)
                        .is_some_and(|p| !p.zombie && p.start == h.child_start_time)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(err)
            }
        }
    }

    async fn reconcile_shims(&self) -> Result<Reconciliation> {
        self.reconcile_shims_within(Duration::ZERO).await
    }

    async fn ack_exit_record(&self, pane: &str, id: &InstanceId) -> Result<()> {
        let path = exit_path(&self.dir, pane, id)?;
        self.exit(&path)?;
        if let Ok(ending) = read_ending(&path) {
            let mut endings = self.endings.lock().unwrap();
            endings.truncate(63);
            endings.push_front((id.clone(), ending));
        }
        fs::remove_file(path)?;
        self.controls
            .lock()
            .unwrap()
            .retain(|key, (ep, _)| key != pane || &ep.hello.instance_id != id);
        Ok(())
    }
    async fn kill_pane_tree(
        &self,
        pane: &str,
        id: &InstanceId,
        grace: Duration,
    ) -> Result<ReapReport> {
        let ep = self.endpoint(pane)?;
        if id != &ep.hello.instance_id {
            return reject("stale kill");
        }
        ep.rpc(Action::Kill(id.clone(), grace)).await
    }
    async fn inspect_pane_processes(&self, pane: &str) -> Result<Vec<ProcessInfo>> {
        self.endpoint(pane)?.inspect().await
    }
    async fn subscribe_stream(&self, stream_id: u32, request: Subscribe) -> Result<Subscription> {
        let ep = self.endpoint(request.pane_key.pane_id())?;
        timeout(TIMEOUT, Subscription::open(ep, stream_id, request)).await?
    }
    async fn send_interrupt(&self, pane: &str, kind: InterruptKind) -> Result<()> {
        self.endpoint(pane)?.rpc(Action::Interrupt(kind)).await
    }
    async fn write_control_input(&self, pane: &str, id: &InstanceId, bytes: &[u8]) -> Result<()> {
        check_control_input(bytes)?;
        let ep = self.endpoint(pane)?;
        if id != &ep.hello.instance_id {
            return reject("stale control input");
        }
        ep.rpc(Action::ControlInput(id.clone(), bytes.to_vec()))
            .await
    }
    async fn peek_capture(&self, pane: &str, lines: usize, ansi: bool) -> Result<String> {
        self.endpoint(pane)?.rpc(Action::Capture(lines, ansi)).await
    }
    async fn observe_gate(&self, pane: &str) -> Result<GateObservation> {
        let ep = self.endpoint(pane)?;
        Ok(GateObservation {
            instance_id: ep.hello.instance_id,
            state: GateState::Unknown,
            run_id: None,
            source: "pty".into(),
            observed_at: chrono::Utc::now(),
        })
    }

    async fn inject_dispatch(
        &self,
        pane: &str,
        id: &InstanceId,
        pointer: &str,
        delay: Duration,
        observer: &mut dyn GateObserver,
    ) -> Result<DispatchWriteOutcome> {
        let ep = self.endpoint(pane)?;
        let mut gate = self.observe_gate(pane).await?;
        let mut submitted = false;
        let exchange = async {
            let mut s = ep
                .open(Action::Dispatch(id.clone(), pointer.into(), delay))
                .await?;
            loop {
                let event: std::result::Result<DispatchWriteOutcome, Barrier> =
                    receive(&mut s).await?;
                match event {
                    Ok(outcome) => return Ok::<_, MuxError>(outcome),
                    Err(barrier) => {
                        if matches!(barrier, Barrier::Paste) == submitted {
                            return reject("unexpected write barrier");
                        }
                        gate = timeout(TIMEOUT, observer.observe()).await?;
                        // After granting permission, a lost reply cannot prove zero bytes.
                        submitted = true;
                        send(&mut s, &gate).await?;
                    }
                }
            }
        };
        // Include connect, both barriers and the receipt. Preserve the
        // uncertainty boundary even when the outer deadline wins.
        let result = timeout(delay.saturating_add(3 * TIMEOUT), exchange)
            .await
            .unwrap_or_else(|e| Err(e.into()));
        match result {
            Ok(outcome) => Ok(outcome),
            Err(err) if submitted => Ok(DispatchWriteOutcome::UnknownPartialWrite {
                reason: err.to_string(),
                gate,
            }),
            Err(err) => Ok(DispatchWriteOutcome::ZeroWritten {
                reason: err.to_string(),
                gate,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::{
        fd::{FromRawFd, OwnedFd},
        unix::{ffi::OsStrExt, net::UnixListener as StdUnixListener},
    };

    /// Bind an `AF_UNIX`/`SOCK_STREAM` socket without calling `listen()`.
    /// Even if a sibling test concurrently forks before the FD closes, the
    /// socket cannot accept connections and `connect()` deterministically
    /// returns `ECONNREFUSED` on both Linux and macOS.
    fn bind_stale_stream_socket(path: &Path) {
        let bytes = path.as_os_str().as_bytes();
        // SAFETY: `sockaddr_un` is a C POD struct zero-initialized before setting fields.
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        assert!(bytes.len() < addr.sun_path.len());
        // SAFETY: `bytes` fits within `sun_path` leaving a trailing NUL terminator.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr().cast(),
                addr.sun_path.as_mut_ptr(),
                bytes.len(),
            );
        }
        // SAFETY: creates a fresh unconnected Unix stream socket.
        let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0, "socket: {}", std::io::Error::last_os_error());
        // SAFETY: `fd` is a valid newly opened descriptor; wrap immediately so it closes on exit.
        let _guard = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: `addr` is initialized with a NUL-terminated path of `sun_path` size.
        let rc = unsafe {
            libc::bind(
                fd,
                (&addr as *const libc::sockaddr_un).cast(),
                std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "bind: {}", std::io::Error::last_os_error());
    }

    #[tokio::test]
    async fn probe_stale_socket_distinguishes_dead_live_and_non_socket() {
        let dir = tempfile::tempdir().unwrap();

        // 1. Missing path -> false.
        let missing = dir.path().join("missing.sock");
        assert!(
            !NativePtyBackend::probe_stale_socket(&missing)
                .await
                .unwrap()
        );

        // 2. Dead socket (bound non-listening socket -> ECONNREFUSED) -> true.
        let dead = dir.path().join("dead.sock");
        bind_stale_stream_socket(&dead);
        assert!(NativePtyBackend::probe_stale_socket(&dead).await.unwrap());

        // 3. Live socket -> rejected.
        let live = dir.path().join("live.sock");
        let _active = StdUnixListener::bind(&live).unwrap();
        assert!(NativePtyBackend::probe_stale_socket(&live).await.is_err());

        // 4. Regular file -> rejected.
        let regular = dir.path().join("regular.sock");
        fs::write(&regular, b"not a socket").unwrap();
        assert!(
            NativePtyBackend::probe_stale_socket(&regular)
                .await
                .is_err()
        );
    }
}
