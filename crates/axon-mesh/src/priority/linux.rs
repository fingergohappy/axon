use super::roles::{Process, is_waited_for};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::{io::unix::AsyncFd, sync::oneshot};

/// The least that the kernel takes. The usual slice is about 3 ms.
const SHORT: u64 = 100_000;
/// Shares of the CPU while there is not enough for all. 100 is the usual one.
const HIGH: u64 = 2000;
const LOW: u64 = 100;
/// To move a process takes 10 to 20 ms and stops every fork of the system for
/// some of that. Most commands of a shell or an agent have ended before this.
const SETTLE: Duration = Duration::from_millis(500);
/// For what no event tells: new threads, and a fork without an exec.
const SWEEP: Duration = Duration::from_secs(10);
const SWEEP_ALONE: Duration = Duration::from_secs(3);
/// Some threads of the daemon begin a little after this one.
const FIRST_SWEEP: Duration = Duration::from_secs(1);

static IS_ON: AtomicBool = AtomicBool::new(false);

/// For a runtime of the daemon, whose idle threads end and are replaced.
pub fn thread_started() {
    if IS_ON.load(Ordering::Relaxed) {
        set_slice(0, SHORT);
    }
}

#[repr(C)]
#[derive(Default)]
struct SchedAttr {
    size: u32,
    policy: u32,
    flags: u64,
    nice: i32,
    priority: u32,
    runtime: u64,
    deadline: u64,
    period: u64,
}
const SIZE: u32 = size_of::<SchedAttr>() as u32;
/// Children start with the usual slice. Can be set, but not taken back.
const RESET_ON_FORK: u64 = 1;

fn attributes(thread: u32) -> Option<SchedAttr> {
    let mut found = SchedAttr::default();
    // SAFETY: the kernel writes no more than SIZE bytes.
    let done = unsafe { libc::syscall(libc::SYS_sched_getattr, thread, &mut found, SIZE, 0u32) };
    (done == 0).then_some(found)
}

/// 0 stands for the usual slice. Leaves threads alone that somebody has given
/// another policy, and those that have it already.
fn set_slice(thread: u32, slice: u64) -> bool {
    let Some(now) = attributes(thread) else {
        return false;
    };
    if now.policy != libc::SCHED_OTHER as u32 || (now.runtime == SHORT) == (slice == SHORT) {
        return false;
    }
    let wanted = SchedAttr {
        size: SIZE,
        flags: RESET_ON_FORK,
        nice: now.nice,
        runtime: slice,
        ..Default::default()
    };
    // SAFETY: the kernel only reads the structure, whose size it is told.
    unsafe { libc::syscall(libc::SYS_sched_setattr, thread, &wanted, 0u32) == 0 }
}

fn set_slices(pid: u32, slice: u64) {
    for thread in numbers(&format!("/proc/{pid}/task")) {
        set_slice(thread, slice);
    }
}

fn numbers(dir: &str) -> Vec<u32> {
    let entries = fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .filter_map(|e| e.file_name().to_str()?.parse().ok())
        .collect()
}

fn read_process(pid: u32) -> Option<Process> {
    let stat = fs::read(format!("/proc/{pid}/stat")).ok()?;
    let stat = String::from_utf8_lossy(&stat);
    let (start, end) = (stat.find('(')?, stat.rfind(')')?);
    let parent = stat.get(end + 2..)?.split(' ').nth(1)?.parse().ok()?;
    let argv = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let argv = argv.split(|b| *b == 0).filter(|a| !a.is_empty());
    Some(Process {
        parent,
        name: stat.get(start + 1..end)?.to_owned(),
        // Enough to know a program, and some are given a whole prompt.
        argv: argv
            .take(16)
            .map(|a| String::from_utf8_lossy(&a[..a.len().min(4096)]).into_owned())
            .collect(),
    })
}

/// The path of a process below the root of the control groups, version 2.
fn group_of(pid: &str) -> Option<String> {
    let text = fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    let path = text.lines().find_map(|line| line.strip_prefix("0::"))?;
    Some(path.to_owned())
}

pub(super) struct Groups {
    root: PathBuf,
    /// Below the root: the unit of the daemon.
    high: String,
    unit: String,
    scope: String,
}

impl Groups {
    pub(super) fn find() -> Result<Self> {
        let root = Path::new("/sys/fs/cgroup");
        ensure!(
            root.join("cgroup.controllers").exists(),
            "no control groups of version 2"
        );
        // Whoever runs the daemon by hand, or a test, shares a unit with others.
        let main = std::env::var("SYSTEMD_EXEC_PID").ok();
        ensure!(
            main.is_some_and(|pid| pid == std::process::id().to_string()),
            "the daemon is not a service of systemd"
        );
        Self::of(root, &group_of("self").context("no control group")?)
    }

    pub(super) fn of(root: &Path, high: &str) -> Result<Self> {
        let unit = high.rsplit('/').next().unwrap_or_default();
        let name = unit.strip_suffix(".service").context("not in a service")?;
        Ok(Self {
            root: root.to_owned(),
            high: high.to_owned(),
            unit: unit.to_owned(),
            scope: format!("{name}-commands.scope"),
        })
    }

    fn high(&self) -> PathBuf {
        self.root.join(self.high.trim_start_matches('/'))
    }

    fn low(&self) -> PathBuf {
        self.high().with_file_name(&self.scope)
    }

    fn manager(&self, method: &str, signature: &str, args: &[&str]) -> Result<()> {
        const NAME: &str = "org.freedesktop.systemd1";
        let output = Command::new("busctl")
            .args(["--user", "--timeout=5", "--quiet", "call", NAME])
            .args(["/org/freedesktop/systemd1", &format!("{NAME}.Manager")])
            .args([method, signature])
            .args(args)
            .stdin(Stdio::null())
            .output()
            .context("cannot run busctl")?;
        ensure!(
            output.status.success(),
            "{method}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
        Ok(())
    }

    /// Until the next start of the machine. The unit file stays as it is.
    fn set_weight(&self, weight: u64) -> Result<()> {
        let weight = weight.to_string();
        let args = [&self.unit, "true", "1", "CPUWeight", "t", &weight];
        self.manager("SetUnitProperties", "sba(sv)", &args)
    }

    /// A scope begins with a process and ends with the last one. Whatever ends
    /// it, by hand, or because memory is short, must not take the others along.
    fn start_scope(&self, pid: u32) -> Result<()> {
        let (pid, weight) = (pid.to_string(), LOW.to_string());
        #[rustfmt::skip]
        let args = [
            &self.scope, "fail", "7",
            "PIDs", "au", "1", &pid,
            "Description", "s", "Commands started in Axon panes",
            "CPUWeight", "t", &weight,
            "KillMode", "s", "none",
            "SendSIGKILL", "b", "false",
            "OOMPolicy", "s", "continue",
            "ManagedOOMPreference", "s", "avoid",
            "0",
        ];
        self.manager("StartTransientUnit", "ssa(sv)a(sa(sv))", &args)?;
        for _ in 0..50 {
            if self.low().is_dir() {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        bail!("{} has not started", self.scope)
    }

    fn lower(&self, pid: u32) -> Result<()> {
        match move_to(&self.low(), pid) {
            // The last command has ended, and the scope with it.
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ENODEV)) => {
                self.start_scope(pid)
            }
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            other => other.context("cannot move a process"),
        }
    }

    /// Sorts these processes, or all of both groups. Whether a command has been
    /// moved.
    fn sort(&self, only: Option<&HashSet<u32>>) -> Result<bool> {
        let low = self.high.replace(&self.unit, &self.scope);
        let mut found = Vec::new();
        match only {
            // Of all programs on this machine, few are from a pane.
            Some(pids) => found.extend(pids.iter().filter_map(|pid| {
                let group = group_of(&pid.to_string())?;
                (group == self.high || group == low).then_some((*pid, group == low))
            })),
            None => {
                found.extend(members(&self.high())?.into_iter().map(|pid| (pid, false)));
                let commands = members(&self.low()).unwrap_or_default();
                found.extend(commands.into_iter().map(|pid| (pid, true)));
            }
        }
        let daemon = std::process::id();
        let mut processes = HashMap::new();
        for pid in found.iter().map(|(pid, _)| *pid).chain([daemon]) {
            let mut next = pid;
            while next > 1 && !processes.contains_key(&next) {
                let Some(process) = read_process(next) else {
                    break;
                };
                let parent = process.parent;
                processes.insert(next, process);
                next = parent;
            }
        }
        let mut commands = Vec::new();
        for (pid, is_low) in found {
            if !processes.contains_key(&pid) {
                continue;
            }
            if is_waited_for(pid, &processes, daemon) {
                set_slices(pid, SHORT);
                if is_low {
                    // An editor that a slow command has opened in the end.
                    let _ = move_to(&self.high(), pid);
                }
            } else if !is_low {
                set_slices(pid, 0);
                commands.push(pid);
            }
        }
        lower_all(&commands, |pid| self.lower(pid), is_alive)
    }

    /// Back to how it is without this, for when it has been switched off.
    fn undo(&self) -> Result<()> {
        let weight = fs::read_to_string(self.high().join("cpu.weight"))?;
        if weight.trim() != HIGH.to_string() {
            return Ok(());
        }
        for pid in members(&self.high()).unwrap_or_default() {
            set_slices(pid, 0);
        }
        for pid in members(&self.low()).unwrap_or_default() {
            let _ = move_to(&self.high(), pid);
        }
        self.set_weight(LOW)
    }
}

/// Not even a process that has ended and waits for its parent.
fn is_alive(pid: u32) -> bool {
    let stat = fs::read(format!("/proc/{pid}/stat")).unwrap_or_default();
    let state = stat.iter().rposition(|b| *b == b')').map(|end| end + 2);
    state
        .and_then(|at| stat.get(at))
        .is_some_and(|state| !matches!(state, b'Z' | b'X'))
}

/// Whether one has been moved. Many commands end before it is their turn, which
/// is no failure and must not keep the others where they are.
pub(super) fn lower_all(
    pids: &[u32],
    mut lower: impl FnMut(u32) -> Result<()>,
    is_alive: impl Fn(u32) -> bool,
) -> Result<bool> {
    let (mut has_moved, mut failures) = (false, Vec::new());
    for pid in pids {
        match lower(*pid) {
            Ok(()) => has_moved = true,
            Err(error) if is_alive(*pid) => failures.push(error),
            Err(_) => {}
        }
        // Each may have cost some seconds, and the next will not do better.
        if failures.len() == 3 {
            break;
        }
    }
    failures.pop().map_or(Ok(has_moved), Err)
}

fn members(group: &Path) -> Result<Vec<u32>> {
    let text = fs::read_to_string(group.join("cgroup.procs"))?;
    Ok(text.lines().filter_map(|l| l.parse().ok()).collect())
}

fn move_to(group: &Path, pid: u32) -> io::Result<()> {
    fs::write(group.join("cgroup.procs"), pid.to_string())
}

/// Tells which processes have begun to run another program. The kernel lets an
/// ordinary user listen since 6.6.
pub(super) struct Execs(AsyncFd<OwnedFd>);

const CONNECTOR: libc::c_int = 11;
const CN_IDX_PROC: u32 = 1;
const EVENT_EXEC: u32 = 2;
/// Before the event: a netlink header (16) and one of the connector (20).
const HEADERS: usize = 36;

impl Execs {
    pub(super) fn listen() -> io::Result<Self> {
        let kind = libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
        // SAFETY: a new descriptor, which nobody else has.
        let fd = unsafe {
            let fd = libc::socket(libc::AF_NETLINK, kind, CONNECTOR);
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            OwnedFd::from_raw_fd(fd)
        };
        // SAFETY: all zeros is an address, and its size is given.
        let bound = unsafe {
            let mut address: libc::sockaddr_nl = std::mem::zeroed();
            address.nl_family = libc::AF_NETLINK as u16;
            address.nl_groups = CN_IDX_PROC;
            let size = size_of_val(&address) as u32;
            libc::bind(fd.as_raw_fd(), (&raw const address).cast(), size)
        };
        if bound != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut message = Vec::with_capacity(HEADERS + 8);
        let length = HEADERS as u32 + 8;
        message.extend(length.to_ne_bytes());
        message.extend((libc::NLMSG_DONE as u16).to_ne_bytes());
        message.extend([0; 10]);
        for word in [CN_IDX_PROC, 1, 0, 0] {
            message.extend(word.to_ne_bytes());
        }
        message.extend(8u16.to_ne_bytes());
        message.extend([0; 2]);
        // Listen, and only to these.
        message.extend(1u32.to_ne_bytes());
        message.extend(EVENT_EXEC.to_ne_bytes());
        // SAFETY: the buffer is as long as it says.
        let sent = unsafe { libc::send(fd.as_raw_fd(), message.as_ptr().cast(), message.len(), 0) };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the descriptor is owned, and stays the same until the end.
        Ok(Self(unsafe { AsyncFd::register(fd) }?))
    }

    /// None if the kernel had more to tell than there was room for.
    pub(super) async fn next(&self) -> io::Result<Option<u32>> {
        loop {
            let mut guard = self.0.readable().await?;
            let mut buffer = [0u8; 512];
            let read = guard.try_io(|fd| {
                // SAFETY: the buffer is as long as it says.
                let n = unsafe {
                    libc::recv(fd.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len(), 0)
                };
                usize::try_from(n).map_err(|_| io::Error::last_os_error())
            });
            match read {
                Ok(Ok(n)) => {
                    if let Some(pid) = exec_in(&buffer[..n]) {
                        return Ok(Some(pid));
                    }
                }
                Ok(Err(e)) if e.raw_os_error() == Some(libc::ENOBUFS) => return Ok(None),
                Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => {}
                Ok(Err(e)) => return Err(e),
                Err(_) => {}
            }
        }
    }
}

/// What (4), CPU (4), time (8), and for an exec the thread and the process.
pub(super) fn exec_in(message: &[u8]) -> Option<u32> {
    let word = |at: usize| {
        let bytes = message.get(HEADERS + at..HEADERS + at + 4)?;
        Some(u32::from_ne_bytes(bytes.try_into().ok()?))
    };
    (word(0)? == EVENT_EXEC).then(|| word(20))?
}

/// Never ends. Has a thread of its own: while something is built there is news
/// twice a second, which would keep all threads for blocking work awake.
pub(crate) async fn watch(is_on: bool) {
    let (_guard, gone) = oneshot::channel::<()>();
    let run = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            tokio::select! {
                result = follow(is_on) => result,
                _ = gone => Ok(()),
            }
        })
    };
    let report = |error: anyhow::Error| {
        tracing::info!("commands in panes keep the usual CPU priority: {error:#}");
    };
    let thread = std::thread::Builder::new().name("priority".into());
    if let Err(error) = thread.spawn(move || run().unwrap_or_else(report)) {
        report(error.into());
    }
    std::future::pending().await
}

async fn follow(is_on: bool) -> Result<()> {
    let groups = Groups::find()?;
    if !is_on {
        return groups.undo();
    }
    groups.set_weight(HIGH)?;
    IS_ON.store(true, Ordering::Relaxed);
    let mut execs = Execs::listen()
        .inspect_err(|error| tracing::info!(%error, "no news of new programs, looking for them"))
        .ok();
    // The panes of the daemon before this one, too.
    let mut result = groups.sort(None);
    let mut failures = 0;
    // Goes on while there is news, which does not end during a build.
    let next_sweep = tokio::time::sleep(FIRST_SWEEP);
    tokio::pin!(next_sweep);
    loop {
        // One command that cannot be moved must not end it for all others.
        match result {
            Ok(true) => failures = 0,
            // That there was nothing to do says nothing.
            Ok(false) => {}
            Err(error) if failures >= 5 => {
                // Half of it is worse than nothing.
                IS_ON.store(false, Ordering::Relaxed);
                if let Err(error) = groups.undo() {
                    tracing::warn!("cannot give back the CPU priority: {error:#}");
                }
                return Err(error);
            }
            Err(error) => {
                tracing::debug!("cannot sort processes: {error:#}");
                failures += 1;
            }
        }
        let mut only = HashSet::new();
        let settle = tokio::time::sleep(SETTLE);
        tokio::pin!(settle);
        result = loop {
            let news = async {
                match &execs {
                    Some(execs) => execs.next().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = &mut next_sweep => {
                    let result = groups.sort(None);
                    let pause = if execs.is_some() { SWEEP } else { SWEEP_ALONE };
                    next_sweep.as_mut().reset(tokio::time::Instant::now() + pause);
                    break result;
                }
                () = &mut settle, if !only.is_empty() => break groups.sort(Some(&only)),
                pid = news => match pid {
                    Ok(Some(pid)) => {
                        if only.is_empty() {
                            settle.as_mut().reset(tokio::time::Instant::now() + SETTLE);
                        }
                        only.insert(pid);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        tracing::info!(%error, "no more news of new programs");
                        execs = None;
                    }
                },
            }
        };
    }
}
