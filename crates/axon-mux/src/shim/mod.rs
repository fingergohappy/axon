//! A current-thread reactor owns all per-pane state. A control takeover or
//! resize, a PTY read plus VT update, and a snapshot cut cannot interleave.
mod streams;
mod terminal;
mod write;

use crate::{InterruptKind, Lease, MuxError, Result, ShimConfig, proc, reap, wire::*};
use axon_proto::{
    address::{PaneBackend, PaneKey},
    v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake},
};
use chrono::Utc;
use portable_pty::{Child, CommandBuilder, ExitStatus, MasterPty};
use std::{
    cell::{Cell, RefCell},
    fs::{self, File},
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
        unix::{
            fs::{OpenOptionsExt, PermissionsExt},
            process::ExitStatusExt,
        },
    },
    path::{Path, PathBuf},
    rc::Rc,
    time::Duration,
};
use streams::{Clients, Ring};
use terminal::Terminal;
use tokio::{
    io::unix::AsyncFd,
    net::{UnixListener, UnixStream},
    signal::unix::{Signal, SignalKind, signal},
    sync::{Mutex, Notify, mpsc, watch},
    task::{LocalSet, spawn_blocking, spawn_local},
    time::{Instant, MissedTickBehavior, interval, timeout},
};
use uuid::Uuid;

/// These sockets are read-only on the client side after the handshake.
/// Check EOF synchronously at the write barrier as well as watching the
/// socket asynchronously. The disconnect task may not have run yet.
struct Peer(OwnedFd);
impl Peer {
    fn watch(s: &UnixStream) -> io::Result<Self> {
        Ok(Self(s.as_fd().try_clone_to_owned()?))
    }

    fn connected(&self) -> bool {
        connected(&self.0)
    }
}

struct Pane {
    hello: ShimHandshake,
    key: PaneKey,
    tty: String,
    master: Box<dyn MasterPty + Send>,
    fd: AsyncFd<File>,
    writer: Mutex<()>,
    term: RefCell<Terminal>,
    ring: RefCell<Ring>,
    geometry: Cell<u64>,
    last_query_at: Cell<Option<Instant>>,
    clients: RefCell<Clients>,
    controller: RefCell<Option<Peer>>,
    control: watch::Sender<Option<Uuid>>,
    generation: Cell<u64>,
    closing: Cell<bool>,
    exit: watch::Sender<Option<String>>,
    reaped: Cell<Option<crate::ReapReport>>,
    /// `reaped` or `closing` has changed, which no signal tells.
    reap_ended: Notify,
}

/// Of the shim itself. Another one can have the same path by the time this ends.
struct Socket(PathBuf, Option<(u64, u64)>);
impl Socket {
    fn new(path: PathBuf) -> Self {
        let id = file_id(&path);
        Self(path, id)
    }
}
impl Drop for Socket {
    fn drop(&mut self) {
        if self.1.is_some() && file_id(&self.0) == self.1 {
            let _ = fs::remove_file(&self.0);
        }
    }
}

/// Tells a file from another one that takes its place.
pub(crate) fn file_id(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path).ok()?;
    Some((meta.dev(), meta.ino()))
}

/// Entry point for a dedicated, single-threaded shim process. The launcher
/// closes inherited FDs on exec. Announce startup via stdout once, then rely
/// exclusively on the private socket, including after daemon restart.
pub fn run_shim(config: ShimConfig) -> Result<()> {
    if unsafe { libc::getsid(0) } != std::process::id() as i32 && unsafe { libc::setsid() } < 0 {
        return Err(io::Error::last_os_error().into());
    }
    #[cfg(target_os = "linux")]
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(LocalSet::new().run_until(run(config)))
}

async fn run(cfg: ShimConfig) -> Result<()> {
    let dir = &cfg.runtime_dir;
    let req = &cfg.request;
    let key = PaneKey::new(cfg.node_id, PaneBackend::Native, &req.pane_id)?;
    let path = socket_path(dir, key.pane_id())?;
    private_dir(dir)?;
    let exit = exit_path(dir, key.pane_id(), &req.instance_id)?;
    if req.argv.is_empty()
        || cfg.ring_bytes == 0
        || cfg.ring_bytes > 64 * 1024 * 1024
        || exit.try_exists()?
        || proc::boot_id().is_empty()
    {
        return reject("invalid shim config, reused instance or unknown boot");
    }
    // Bind before spawn. Never unlink an existing or unknown shim's socket.
    let listener = UnixListener::bind(&path)?;
    let socket = Socket::new(path.clone());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    let pty =
        portable_pty::native_pty_system().openpty(crate::layout::size(req.cols, req.rows)?)?;
    let fd = nonblocking(&*pty.master)?;
    let null = File::options().read(true).write(true).open("/dev/null")?;
    // Before there is a child, so that none can end unnoticed.
    let child_ended = signal(SignalKind::child())?;
    let mut cmd = CommandBuilder::new(&req.argv[0]);
    if std::env::var_os("TERM").is_none_or(|value| value.is_empty() || value == "dumb") {
        cmd.env("TERM", "xterm-256color");
    }
    cmd.args(&req.argv[1..]);
    if let Some(cwd) = &req.cwd {
        cmd.cwd(cwd);
    }
    for (k, _) in std::env::vars_os() {
        if k == "TMUX"
            || k == "TMUX_PANE"
            // A daemon started from a pane has the command of that pane.
            || k == proc::LAUNCH_COMMAND_ENV
            || k.as_encoded_bytes().starts_with(b"SILIGOD_")
        {
            cmd.env_remove(k);
        }
    }
    for (k, v) in &req.env {
        cmd.env(k, v);
    }
    cmd.env("AXON_PANE_ID", &req.pane_id);
    cmd.env("AXON_PANE_KEY", key.to_string());
    cmd.env("AXON_INSTANCE_ID", req.instance_id.as_str());
    cmd.env("AXON_SOCK", &cfg.axon_sock);
    let mut child = match pty.slave.spawn_command(cmd) {
        Ok(child) => child,
        Err(err) => {
            // The daemon looks for this socket as soon as it reads the error, and
            // takes one that does not answer for a shim that may still be alive.
            drop(socket);
            let mut stdout = io::stdout().lock();
            let _ = writeln!(
                stdout,
                "{}",
                serde_json::json!({ "shimError": why_not_started(req, &err) })
            );
            let _ = stdout.flush();
            return Err(err.into());
        }
    };
    drop(pty.slave);
    let pid = child.process_id().expect("Unix child pid");
    let Some(stamp) = proc::read_start_time(pid) else {
        // This exact, not yet waited Child is still owned by us.
        let _ = child.kill();
        let _ = child.wait();
        return reject("missing child start stamp");
    };
    let hello = ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
        boot_id: proc::boot_id(),
        pane_id: req.pane_id.clone(),
        instance_id: req.instance_id.clone(),
        child_pid: pid,
        child_start_time: stamp,
        output_offset: 0,
        control_gen: 0,
    };
    let tty = pty
        .master
        .tty_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let pane = Rc::new(Pane {
        hello,
        key,
        tty,
        master: pty.master,
        fd,
        writer: Mutex::new(()),
        term: RefCell::new(Terminal::new(req.cols, req.rows)),
        ring: RefCell::new(Ring::new(cfg.ring_bytes)),
        geometry: Cell::new(0),
        last_query_at: Cell::new(None),
        clients: RefCell::default(),
        controller: RefCell::default(),
        control: watch::channel(None).0,
        generation: Cell::new(0),
        closing: Cell::new(false),
        exit: watch::channel(None).0,
        reaped: Cell::new(None),
        reap_ended: Notify::new(),
    });
    // The launching daemon may have gone away already.
    {
        let mut stdout = io::stdout().lock();
        let _ = writeln!(stdout, "{}", serde_json::to_string(&pane.hello)?);
        let _ = stdout.flush();
    }
    // The dedicated shim no longer uses the launch pipes. In particular
    // readers of stdout must see EOF while the PTY is still running.
    for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO] {
        // SAFETY: replace only the startup streams with our open /dev/null.
        // A lost launch pipe must not tear down an already running pane.
        while unsafe { libc::dup2(null.as_raw_fd(), fd) } < 0
            && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
        {}
    }
    drop(null);
    let started = Instant::now();
    let (status, exit_reason) = pane.serve(&listener, &mut *child, child_ended).await?;
    // Whoever has just started it wants to know why it is not there.
    let failed_early = !status.success() && started.elapsed() < EARLY;
    let last_output = match failed_early {
        true => pane.term.borrow_mut().capture(LAST_LINES, false),
        false => String::new(),
    };
    let mut ring = pane.ring.borrow_mut();
    ring.release();
    // Until the record is there, `listener` shows that this shim is not lost.
    persist(
        dir,
        &exit,
        ShimExitRecord {
            pane_id: req.pane_id.clone(),
            instance_id: req.instance_id.clone(),
            exit_code: status
                .signal()
                .is_none()
                .then_some(status.exit_code() as i32),
            exit_reason,
            final_offset: ring.end,
            exited_at: Utc::now(),
        },
        &last_output,
    )
}

/// How often a shim looks for ended children that it was not told of.
const LOOK: Duration = Duration::from_secs(3);
/// A program that fails so soon has not been of any use.
const EARLY: Duration = Duration::from_secs(5);
const LAST_LINES: usize = 6;

fn why_not_started(req: &crate::SpawnRequest, error: &anyhow::Error) -> String {
    let program = &req.argv[0];
    let path = req.env.get("PATH").map(Into::into);
    let path = path
        .or_else(|| std::env::var_os("PATH"))
        .unwrap_or_default();
    let is_missing = match program.contains('/') {
        // As for the program itself, relative to where it was to start.
        true => !req.cwd.clone().unwrap_or_default().join(program).exists(),
        false => !std::env::split_paths(&path).any(|dir| dir.join(program).exists()),
    };
    match is_missing {
        true => format!("{program}: command not found"),
        // It can list the whole PATH.
        false => error.to_string().lines().next().unwrap_or_default().into(),
    }
}

fn persist(dir: &Path, exit: &Path, record: ShimExitRecord, last_output: &str) -> Result<()> {
    let tmp = dir.join(format!(".{}.tmp", Uuid::new_v4()));
    let mut f = File::options()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)?;
    let mut record = serde_json::to_value(&record)?;
    if !last_output.is_empty() {
        let kept: String = last_output.chars().take(2000).collect();
        record["lastOutput"] = kept.into();
    }
    serde_json::to_writer(&mut f, &record)?;
    f.sync_all()?;
    fs::rename(tmp, exit)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn nonblocking(pty: &dyn MasterPty) -> Result<AsyncFd<File>> {
    let Some(fd) = pty.as_raw_fd() else {
        return reject("missing PTY fd");
    };
    // The master still owns fd. AsyncFd owns only its duplicate.
    let file = File::from(unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?);
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: File owns a stable descriptor for the lifetime of this registration.
    Ok(unsafe { AsyncFd::register(file) }.map_err(io::Error::from)?)
}

#[cfg(target_os = "linux")]
fn reap_adopted_orphans(root_pid: u32) {
    let self_pid = std::process::id();
    let children_path = format!("/proc/{self_pid}/task/{self_pid}/children");
    let pids: Vec<u32> = match fs::read_to_string(&children_path) {
        Ok(text) => text
            .split_whitespace()
            .filter_map(|s| s.parse::<u32>().ok())
            .filter(|&pid| pid != root_pid)
            .collect(),
        Err(_) => fs::read_dir("/proc")
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
            .filter(|&pid| {
                pid != root_pid
                    && proc::identity(pid).is_some_and(|info| info.ppid == self_pid && info.zombie)
            })
            .collect(),
    };
    for pid in pids {
        let mut status = 0;
        // SAFETY: only non-root direct children are reaped non-blockingly.
        let _ = unsafe { libc::waitpid(pid as libc::pid_t, &mut status, libc::WNOHANG) };
    }
}

impl Pane {
    async fn serve(
        self: &Rc<Self>,
        listener: &UnixListener,
        child: &mut dyn Child,
        mut child_ended: Signal,
    ) -> Result<(ExitStatus, String)> {
        // Its first tick comes at once. The others are only for what no signal
        // tells, as the end of a program whose first thread has ended before.
        let mut look = interval(LOOK);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(8);
        let pane = self.clone();
        spawn_local(async move {
            while let Some(bytes) = rx.recv().await {
                pane.auto_reply(&bytes).await;
            }
        });
        let mut buf = [0; 16384];
        let mut eof = false;
        loop {
            tokio::select! {
                accepted=listener.accept()=>{
                    if let Ok((s,_))=accepted && check_peer(&s).is_ok(){
                        let pane=self.clone();
                        spawn_local(async move{let _=pane.handle(s).await;});
                    }
                }
                ready=self.fd.readable(),if !eof=>{
                    if let Ok(read)=ready?.try_io(|fd|fd.get_ref().read(&mut buf)){
                        match read{
                            Ok(0)|Err(_)=>eof=true,
                            Ok(n)=>{
                                let replies=self.output(&buf[..n]);
                                if !replies.is_empty() && self.clients.borrow().unattended(){let _=tx.try_send(replies);}
                            }
                        }
                    }
                }
                // Signals become one while they wait, so each look is for all.
                _=async{
                    tokio::select!{
                        _=child_ended.recv()=>{}
                        _=self.reap_ended.notified()=>{}
                        _=look.tick()=>{}
                    }
                }=>{
                    #[cfg(target_os = "linux")]
                    if !self.closing.get() {
                        reap_adopted_orphans(self.hello.child_pid);
                    }
                    if let Some((status,partial))=self.check_exit(child)?{
                        self.closing.set(true);
                        // A final read may still be pending when waitpid wins.
                        for _ in 0..256 {
                            let Ok(n)=self.fd.get_ref().read(&mut buf) else{break;};
                            if n==0{break;}
                            self.output(&buf[..n]);
                        }
                        let mut reason=status.signal().unwrap_or("exited").to_owned();
                        if partial {reason.push_str("; partial process cleanup");}
                        // The ring is immutable from here on. Each subscription
                        // holds a receiver until its last frame has flushed.
                        self.exit.send_replace(Some(reason.clone()));
                        let _=timeout(Duration::from_millis(200),self.exit.closed()).await;
                        return Ok((status,reason));
                    }
                }
            }
        }
    }

    // Keep a naturally exited session leader waitable until we've checked
    // its descendants. Otherwise a HUP-resistant job could outlive the pane.
    fn check_exit(self: &Rc<Self>, child: &mut dyn Child) -> Result<Option<(ExitStatus, bool)>> {
        if let Some(report) = self.reaped.take() {
            let status = match report.root_wait_status {
                Some(raw) => ExitStatus::from(std::process::ExitStatus::from_raw(raw)),
                None => child.wait()?,
            };
            return Ok(Some((status, report.partial)));
        }
        if !self.closing.get() {
            match proc::identity(self.hello.child_pid) {
                Some(info) if info.zombie => {
                    self.closing.set(true);
                    let pane = self.clone();
                    spawn_local(async move {
                        let report = pane.reap(Duration::from_millis(100)).await;
                        pane.reaped.set(Some(report));
                        pane.reap_ended.notify_one();
                    });
                }
                // Some kernels stop exposing metadata for zombies.
                None => return Ok(child.try_wait()?.map(|status| (status, true))),
                _ => {}
            }
        }
        Ok(None)
    }

    async fn reap(&self, grace: Duration) -> crate::ReapReport {
        let (pid, start, tty) = (
            self.hello.child_pid,
            self.hello.child_start_time,
            self.tty.clone(),
        );
        spawn_blocking(move || reap::reap_process_tree(pid, start, &tty, grace))
            .await
            .unwrap_or_else(|err| crate::ReapReport {
                partial: true,
                remaining: vec![pid],
                issues: vec![err.to_string()],
                root_wait_status: None,
            })
    }

    fn output(&self, bytes: &[u8]) -> Vec<u8> {
        let parsed = self.term.borrow_mut().process(bytes);
        if parsed.queried {
            self.last_query_at.set(Some(Instant::now()));
        }
        self.ring.borrow_mut().push(bytes, self.geometry.get());
        parsed.replies
    }
    fn current(&self, token: Uuid) -> bool {
        !self.closing.get()
            && *self.control.borrow() == Some(token)
            && self
                .controller
                .borrow()
                .as_ref()
                .is_some_and(Peer::connected)
    }
    async fn handle(&self, mut s: UnixStream) -> Result<()> {
        let mut hello = self.hello.clone();
        hello.control_gen = self.generation.get();
        hello.output_offset = self.ring.borrow().end;
        send(&mut s, &hello).await?;
        let request = timeout(TIMEOUT, receive(&mut s)).await??;
        match request {
            Request::Control(h) => {
                if !compatible(&h)
                    || h.pane_id != hello.pane_id
                    || h.instance_id != hello.instance_id
                    || h.child_pid != hello.child_pid
                    || h.child_start_time != hello.child_start_time
                    || h.control_gen <= self.generation.get()
                    || self.closing.get()
                {
                    return reject("invalid control handshake");
                }
                let token = Uuid::new_v4();
                self.controller.replace(Some(Peer::watch(&s)?));
                self.generation.set(h.control_gen);
                self.clients.borrow_mut().reset();
                self.control.send_replace(Some(token));
                let mut active = self.control.subscribe();
                if send(&mut s, &token).await.is_ok() {
                    let mut byte = [0];
                    tokio::select! {_=active.changed()=>{},_=tokio::io::AsyncReadExt::read(&mut s,&mut byte)=>{}}
                }
                if *self.control.borrow() == Some(token) {
                    self.clients.borrow_mut().reset();
                    self.controller.replace(None);
                    self.control.send_replace(None);
                }
                Ok(())
            }
            Request::Call(token, action) => {
                if !self.current(token) {
                    return reject("stale control");
                }
                // Once started, reclamation must finish even if the daemon goes away.
                if matches!(action, Action::Kill(..)) {
                    return self.call(s, token, action).await;
                }
                let mut active = self.control.subscribe();
                tokio::select! {
                    biased;
                    _=active.changed()=>reject("revoked"),
                    r=self.call(s,token,action)=>r
                }
            }
        }
    }

    async fn call(&self, mut s: UnixStream, token: Uuid, action: Action) -> Result<()> {
        match action {
            Action::Subscribe => self.subscribe(s, token).await,
            Action::SetPaused(id, value) => send(&mut s, &self.pause(id, value)?).await,
            Action::Interactive(id, lease) => {
                let frame = timeout(TIMEOUT, read_frame(&mut s)).await??;
                if frame.stream_id != lease.stream_id {
                    return reject("stream mismatch");
                }
                self.interactive(token, id, &lease, frame.payload).await?;
                send(&mut s, &()).await
            }
            Action::ControlInput(id, bytes) => {
                self.control_input(&s, token, &id, &bytes).await?;
                send(&mut s, &()).await
            }
            Action::Interrupt(kind) => {
                self.interrupt(
                    token,
                    match kind {
                        InterruptKind::Esc => 27,
                        InterruptKind::CtrlC => 3,
                    },
                )
                .await?;
                send(&mut s, &()).await
            }
            Action::Dispatch(id, text, delay) => {
                self.dispatch(&mut s, token, id, text, delay).await
            }
            Action::Capture(lines, ansi) => {
                let text = self.term.borrow_mut().capture(lines, ansi);
                send(&mut s, &text).await
            }
            Action::Inspect => {
                let pid = self.hello.child_pid;
                let tty = self.tty.clone();
                let raw = proc::is_pty_raw(self.fd.get_ref().as_raw_fd());
                let modes = self.term.borrow().modes();
                let mut rows = spawn_blocking(move || proc::inspect_pane_processes(pid, &tty))
                    .await
                    .map_err(|e| MuxError::Rejected(e.to_string()))??;
                if let Some(root) = rows.first_mut() {
                    root.tty_raw = raw;
                    root.modes = Some(modes);
                }
                send(&mut s, &rows).await
            }
            Action::Terminal => {
                let raw = proc::is_pty_raw(self.fd.get_ref().as_raw_fd());
                let modes = self.term.borrow().modes();
                send(&mut s, &(raw, modes)).await
            }
            Action::Kill(id, grace) => {
                if id != self.hello.instance_id
                    || grace > Duration::from_secs(60)
                    || self.closing.replace(true)
                {
                    return reject("invalid kill");
                }
                let report = self.reap(grace).await;
                if report.root_wait_status.is_none() {
                    self.closing.set(false);
                } else {
                    self.reaped.set(Some(report.clone()));
                }
                let told = timeout(TIMEOUT, send(&mut s, &report)).await;
                // The shim may end now. Even if the cleanup has failed: an end
                // in the meantime was passed over.
                self.reap_ended.notify_one();
                told?
            }
        }
    }
}

#[cfg(test)]
#[test]
fn a_shim_removes_only_its_own_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.sock");
    let _own = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let socket = Socket::new(path.clone());
    // The other one is there before the own one is gone, so the number differs.
    let other = dir.path().join("q.sock");
    let _other = std::os::unix::net::UnixListener::bind(&other).unwrap();
    fs::rename(other, &path).unwrap();
    drop(socket);
    assert!(path.exists());
    drop(Socket::new(path.clone()));
    assert!(!path.exists());
}
