//! Process discovery for pane inspection. Never use a ps row as an identity
//! when sending a signal. Its PID can already refer to a different process.

use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::process::Command;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

/// Cached per process. An empty value means the boot could not be identified.
pub fn boot_id() -> String {
    static BOOT: OnceLock<String> = OnceLock::new();
    BOOT.get_or_init(|| platform_boot_id().unwrap_or_default())
        .clone()
}

#[cfg(target_os = "linux")]
fn platform_boot_id() -> Option<String> {
    Some(
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()?
            .trim()
            .to_owned(),
    )
}

#[cfg(target_os = "macos")]
fn platform_boot_id() -> Option<String> {
    // Unlike kern.boottime, the session UUID survives wall-clock adjustments.
    let mut bytes = [0u8; 37]; // hyphenated UUID plus NUL
    let mut len = bytes.len();
    // SAFETY: bytes is writable for len bytes and no new value is supplied.
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            bytes.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc == 0
        && let Some(id) = bytes.get(..len).and_then(parse_boot_session)
    {
        return Some(id);
    }

    let mut boot = std::mem::MaybeUninit::<libc::timeval>::uninit();
    let size = size_of::<libc::timeval>();
    let mut len = size;
    // SAFETY: kern.boottime returns a timeval. Check the entire output size.
    unsafe {
        if libc::sysctlbyname(
            c"kern.boottime".as_ptr(),
            boot.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        ) != 0
            || len != size
        {
            return None;
        }
        Some(format!("darwin-{}", boot.assume_init().tv_sec))
    }
}

#[cfg(any(target_os = "macos", test))]
fn parse_boot_session(bytes: &[u8]) -> Option<String> {
    let id = std::ffi::CStr::from_bytes_with_nul(bytes).ok()?;
    Some(uuid::Uuid::try_parse_ascii(id.to_bytes()).ok()?.to_string())
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Identity {
    pub start: u64,
    pub ppid: u32,
    pub pgid: u32,
    pub zombie: bool,
}

/// Start stamp for one boot. Linux reports clock ticks, Darwin microseconds.
pub fn read_start_time(pid: u32) -> Option<u64> {
    identity(pid).map(|info| info.start)
}

/// The second of the start of the system by the wall clock, as `btime` in
/// `/proc/stat`. To read that file the kernel sums up all interrupts.
#[cfg(target_os = "linux")]
fn boot_time() -> Option<u64> {
    let nanos = |clock| {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: now is writable for the whole struct.
        let rc = unsafe { libc::clock_gettime(clock, &mut now) };
        (rc == 0).then(|| i128::from(now.tv_sec) * 1_000_000_000 + i128::from(now.tv_nsec))
    };
    let second = |apart: i128| u64::try_from(apart.div_euclid(1_000_000_000)).ok();
    // They cannot be read at the same time, which matters near a full second.
    let before = nanos(libc::CLOCK_REALTIME)?;
    let boot = nanos(libc::CLOCK_BOOTTIME)?;
    let after = nanos(libc::CLOCK_REALTIME)?;
    match second(before - boot) {
        sure if sure == second(after - boot) => sure,
        _ => {
            let stat = std::fs::read_to_string("/proc/stat").ok()?;
            let line = stat.lines().find_map(|l| l.strip_prefix("btime "))?;
            line.trim().parse().ok()
        }
    }
}

/// How long ago a process with this start stamp was started. Reads no file.
pub fn age(start: u64) -> Option<std::time::Duration> {
    #[cfg(target_os = "linux")]
    {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: now is writable for the whole struct.
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut now) };
        let now =
            std::time::Duration::new(now.tv_sec.try_into().ok()?, now.tv_nsec.try_into().ok()?);
        // SAFETY: sysconf only reads a constant.
        let ticks = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
        let start = std::time::Duration::from_millis(start * 1000 / ticks.max(1));
        (rc == 0).then(|| now.saturating_sub(start))
    }
    #[cfg(target_os = "macos")]
    {
        let start = std::time::UNIX_EPOCH + std::time::Duration::from_micros(start);
        start.elapsed().ok()
    }
}

/// When the process was started, by the wall clock.
pub fn started_at(pid: u32) -> Option<std::time::SystemTime> {
    let start = read_start_time(pid)?;
    #[cfg(target_os = "linux")]
    let since_epoch = {
        let boot = boot_time()?;
        // SAFETY: sysconf only reads a constant.
        let ticks = u64::try_from(unsafe { libc::sysconf(libc::_SC_CLK_TCK) }).ok()?;
        std::time::Duration::from_secs(boot)
            + std::time::Duration::from_millis(start * 1000 / ticks.max(1))
    };
    #[cfg(target_os = "macos")]
    let since_epoch = std::time::Duration::from_micros(start);
    Some(std::time::UNIX_EPOCH + since_epoch)
}

/// The program file that this process runs. None if it was replaced since.
pub fn program(pid: u32) -> Option<std::path::PathBuf> {
    #[cfg(target_os = "linux")]
    let path = std::fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    #[cfg(target_os = "macos")]
    let path = {
        use std::os::unix::ffi::OsStringExt;
        let mut buffer = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
        let pid = i32::try_from(pid).ok()?;
        // SAFETY: the buffer is as large as we say.
        let len =
            unsafe { libc::proc_pidpath(pid, buffer.as_mut_ptr().cast(), buffer.len() as u32) };
        buffer.truncate(usize::try_from(len).ok().filter(|len| *len > 0)?);
        std::path::PathBuf::from(std::ffi::OsString::from_vec(buffer))
    };
    path.is_file().then_some(path)
}

/// Whether this process certainly does not exist any more. What cannot be read
/// may still run.
pub fn is_gone(pid: u32, start_time: u64) -> bool {
    let Ok(raw) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 only asks whether there is such a process.
    let is_missing = unsafe { libc::kill(raw, 0) } != 0
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
    // Another one may have its number by now.
    is_missing || identity(pid).is_some_and(|info| info.start != start_time || info.zombie)
}

fn is_shim(info: &ProcessInfo, program: &std::ffi::OsStr) -> bool {
    let is_it = |argv: Vec<String>| {
        argv.len() == 2
            && argv[1] == "shim"
            && std::path::Path::new(&argv[0]).file_name() == Some(program)
    };
    // The name of the process does not tell: behind a link, a Mac gives the name
    // of the file that the link leads to.
    !info.stat.starts_with('Z') && argv(info.pid).is_some_and(is_it)
}

/// The shims of all panes. This asks every process for its command line: nothing
/// to repeat all the time while one waits.
pub(crate) fn shims(program: &std::ffi::OsStr) -> io::Result<Vec<u32>> {
    let all = ProcessSnapshot::capture()?;
    let shims = all.by_pid.values().filter(|info| is_shim(info, program));
    Ok(shims.map(|info| info.pid).collect())
}

/// Whether one of these shims may belong to one of these panes, although their
/// programs are gone. `live` are the programs of the panes that answer.
pub(crate) fn has_ending_shim(
    shims: &[u32],
    program: &std::ffi::OsStr,
    instances: &[String],
    live: &[u32],
) -> io::Result<bool> {
    let all = ProcessSnapshot::capture()?;
    let is_of_another = |pid: &u32| {
        let env = || read_process_env_keys(*pid, &["AXON_INSTANCE_ID"])?.remove("AXON_INSTANCE_ID");
        live.contains(pid)
            || match env() {
                // What a program has left behind belongs to the same shim.
                Some(instance) => !instances.contains(&instance),
                // Not to be read, as in a container. The program of a pane leads
                // the session of its terminal, and that one is gone here.
                None => all.get(*pid).is_some_and(|info| {
                    session_of(*pid) == Some(*pid) && !matches!(&*info.tty, "" | "-" | "?" | "??")
                }),
            }
    };
    Ok(shims.iter().filter_map(|pid| all.get(*pid)).any(|info| {
        let programs = || all.children.get(&info.pid).into_iter().flatten();
        is_shim(info, program) && !programs().any(is_of_another)
    }))
}

/// The command line of this process.
pub fn argv(pid: u32) -> Option<Vec<String>> {
    #[cfg(target_os = "linux")]
    return linux_proc_argv(pid);
    #[cfg(target_os = "macos")]
    return macos_proc_argv(pid);
}

/// False once the process has exited, even while it still waits to be reaped.
pub fn is_running(pid: u32, start_time: u64) -> bool {
    identity(pid).is_some_and(|info| info.start == start_time && !info.zombie)
}

pub(crate) fn identity(pid: u32) -> Option<Identity> {
    if !(2..=i32::MAX as u32).contains(&pid) {
        return None;
    }
    platform_identity(pid).filter(|info| info.start != 0)
}

#[cfg(target_os = "linux")]
fn platform_identity(pid: u32) -> Option<Identity> {
    parse_stat(&read_stat(pid)?)
}

/// In one call: `fs::read` makes eight for a file that does not tell its size.
#[cfg(target_os = "linux")]
fn read_stat(pid: u32) -> Option<Vec<u8>> {
    use std::io::Read;
    // About fifty numbers and a short name.
    let mut stat = vec![0; 2048];
    let mut file = std::fs::File::open(format!("/proc/{pid}/stat")).ok()?;
    let len = file.read(&mut stat).ok()?;
    stat.truncate(len);
    Some(stat)
}

#[cfg(target_os = "linux")]
fn parse_stat(stat: &[u8]) -> Option<Identity> {
    // Field 2 (comm) may contain spaces, ')' and non-UTF-8 bytes.
    let end = stat.iter().rposition(|&b| b == b')')?;
    let mut fields = std::str::from_utf8(&stat[end + 1..])
        .ok()?
        .split_ascii_whitespace();
    let zombie = fields.next()? == "Z"; // 3
    let ppid = fields.next()?.parse().ok()?; // 4
    let pgid = fields.next()?.parse().ok()?; // 5
    let start = fields.nth(16)?.parse().ok()?; // 22
    Some(Identity {
        start,
        ppid,
        pgid,
        zombie,
    })
}

/// What `ps` shows of a process, without its command line, and the device
/// number of its terminal, which is 0 if there is none.
#[cfg(target_os = "linux")]
fn parse_row(pid: u32, stat: &[u8]) -> Option<(u64, ProcessInfo)> {
    let begin = stat.iter().position(|&b| b == b'(')?;
    let end = stat.iter().rposition(|&b| b == b')')?;
    let comm = String::from_utf8_lossy(stat.get(begin + 1..end)?);
    let fields: Vec<&str> = std::str::from_utf8(&stat[end + 1..])
        .ok()?
        .split_ascii_whitespace()
        .collect();
    // They are numbered as in proc(5).
    let field = |n: usize| fields.get(n - 3)?.parse::<i64>().ok();
    // The kernel packs major and minor into 32 bits.
    let dev = field(7)? as u32;
    let (major, minor) = ((dev >> 8) & 0xfff, (dev & 0xff) | ((dev >> 12) & 0xfff00));
    let (pgid, nice) = (field(5)?, field(19)?);
    let mut state = fields.first()?.to_string();
    for (flag, is_set) in [
        ('<', nice < 0),
        ('N', nice > 0),
        ('s', field(6)? == i64::from(pid)),
        ('l', field(20)? > 1),
        ('+', field(8)? == pgid),
    ] {
        if is_set {
            state.push(flag);
        }
    }
    let info = ProcessInfo {
        pid,
        ppid: field(4)?.try_into().ok()?,
        pgid: pgid.try_into().ok()?,
        stat: state,
        tty: String::new(),
        comm: comm.rsplit('/').next().unwrap_or_default().to_owned(),
        args: String::new(),
        argv: Vec::new(),
        holds_tty: None,
        tty_raw: None,
        modes: None,
    };
    Some((libc::makedev(major, minor), info))
}

/// As in the `tty` column of `ps`.
#[cfg(target_os = "linux")]
fn terminal_name(device: u64) -> String {
    let (major, minor) = (libc::major(device), libc::minor(device));
    match major {
        0 => "?".into(),
        136..=143 => format!("pts/{}", (major - 136) * 256 + minor),
        // Consoles and serial lines are few, and hardly any has a pane.
        _ => std::fs::read_to_string(format!("/sys/dev/char/{major}:{minor}/uevent"))
            .ok()
            .and_then(|text| {
                Some(
                    text.lines()
                        .find_map(|l| l.strip_prefix("DEVNAME="))?
                        .into(),
                )
            })
            .unwrap_or_else(|| "?".into()),
    }
}

/// `ps` leaves no control characters either: a line of the terminal is made of
/// them, and nobody may write into it by the name of a process.
#[cfg(target_os = "linux")]
fn shown_args(comm: &str, argv: &[String]) -> String {
    match argv.is_empty() {
        true => format!("[{comm}]"),
        false => {
            let end = argv.iter().rposition(|word| !word.is_empty());
            let shown = argv[..end.map_or(0, |last| last + 1)].join(" ");
            shown.replace(char::is_control, "?")
        }
    }
}

/// The processes of a pane by its program, whose terminal is named by the
/// system. Nothing if the program has ended, or another one has its number.
#[cfg(target_os = "linux")]
pub(crate) fn inspect_program(
    pid: u32,
    start_time: u64,
    with_terminal: bool,
) -> io::Result<Vec<ProcessInfo>> {
    let is_it = || read_start_time(pid) == Some(start_time);
    let stat = read_stat(pid).unwrap_or_default();
    let Some((device, _)) = parse_row(pid, &stat).filter(|_| is_it()) else {
        return Ok(Vec::new());
    };
    let tty = terminal_name(device);
    let mut rows = inspect_pane_processes(pid, &tty)?;
    if !is_it() {
        return Ok(Vec::new());
    }
    if with_terminal && let Some(root) = rows.first_mut() {
        root.tty_raw = is_terminal_raw(&tty);
    }
    Ok(rows)
}

/// The same as `is_pty_raw` says of the other end.
#[cfg(target_os = "linux")]
fn is_terminal_raw(tty: &str) -> Option<bool> {
    use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
    // Only terminals of panes: opening a serial line can do something.
    let path = tty.starts_with("pts/").then(|| format!("/dev/{tty}"))?;
    let file = std::fs::File::options()
        .read(true)
        .custom_flags(libc::O_NOCTTY | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    is_pty_raw(file.as_raw_fd())
}

#[cfg(target_os = "macos")]
fn platform_identity(pid: u32) -> Option<Identity> {
    // The BSD process record retains microseconds lost in ps -o lstart.
    let mut buf = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: only read the matching full-size struct after a successful call.
    let rc = unsafe {
        libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTBSDINFO,
            0,
            buf.as_mut_ptr().cast(),
            size,
        )
    };
    if rc == size {
        let info = unsafe { buf.assume_init() };
        return (info.pbi_pid == pid).then_some(Identity {
            start: info
                .pbi_start_tvsec
                .checked_mul(1_000_000)?
                .checked_add(info.pbi_start_tvusec)?,
            ppid: info.pbi_ppid,
            pgid: info.pbi_pgid,
            zombie: info.pbi_status == libc::SZOMB,
        });
    }
    // Darwin's proc_pidinfo(PROC_PIDTBSDINFO) returns 0 for zombie processes.
    // Fall back to sysctl KERN_PROC_PID so natural exit still reaps descendants.
    platform_identity_sysctl(pid)
}

#[cfg(all(target_os = "macos", target_pointer_width = "64"))]
fn platform_identity_sysctl(pid: u32) -> Option<Identity> {
    #[repr(C, align(8))]
    struct RawKinfo([u8; 648]);

    let mut mib = [
        libc::CTL_KERN,
        libc::KERN_PROC,
        libc::KERN_PROC_PID,
        pid as libc::c_int,
    ];
    let mut raw = RawKinfo([0u8; 648]);
    let mut len = size_of::<RawKinfo>();
    // SAFETY: mib has 4 elements and raw is an aligned 648-byte buffer matching
    // Darwin's 64-bit struct kinfo_proc ABI.
    let rc = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            raw.0.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 || len != size_of::<RawKinfo>() {
        return None;
    }
    let ptr = raw.0.as_ptr();
    // SAFETY: verified offsets for 64-bit Darwin struct kinfo_proc (648 bytes):
    // kp_proc.p_starttime @ 0 (timeval), p_stat @ 36 (u8), p_pid @ 40 (pid_t),
    // kp_eproc.e_ppid @ 560 (pid_t), e_pgid @ 564 (pid_t).
    let (tv, p_stat, p_pid, e_ppid, e_pgid) = unsafe {
        (
            ptr.cast::<libc::timeval>().read_unaligned(),
            *ptr.add(36),
            ptr.add(40).cast::<libc::pid_t>().read_unaligned(),
            ptr.add(560).cast::<libc::pid_t>().read_unaligned(),
            ptr.add(564).cast::<libc::pid_t>().read_unaligned(),
        )
    };
    if p_pid != pid as libc::pid_t || tv.tv_sec < 0 || tv.tv_usec < 0 {
        return None;
    }
    let start = (tv.tv_sec as u64)
        .checked_mul(1_000_000)?
        .checked_add(tv.tv_usec as u64)?;
    Some(Identity {
        start,
        ppid: u32::try_from(e_ppid).ok()?,
        pgid: u32::try_from(e_pgid).ok()?,
        zombie: p_stat == libc::SZOMB as u8,
    })
}

#[cfg(all(target_os = "macos", not(target_pointer_width = "64")))]
fn platform_identity_sysctl(_pid: u32) -> Option<Identity> {
    None
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessInfo {
    pub pid: u32,
    pub ppid: u32,
    pub pgid: u32,
    pub stat: String,
    pub tty: String,
    pub comm: String,
    pub args: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holds_tty: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tty_raw: Option<bool>,
    /// Only for the root process, from a shim that reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modes: Option<TermModes>,
}

/// What a program has set up its terminal for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TermModes {
    /// It takes pasted text in one piece.
    pub bracketed_paste: bool,
    pub cursor_shown: bool,
}

#[derive(Debug, Default)]
pub struct ProcessSnapshot {
    by_pid: BTreeMap<u32, ProcessInfo>,
    children: BTreeMap<u32, Vec<u32>>,
    /// The processes of each session, in order. The snapshot is shared by all
    /// panes, and this asks for every process of the system.
    sessions: OnceLock<HashMap<u32, Vec<u32>>>,
}

#[cfg(any(target_os = "macos", test))]
fn parse_procargs2_argv(raw: &[u8]) -> Option<Vec<String>> {
    if raw.len() < 4 {
        return None;
    }
    let argc = i32::from_ne_bytes(raw[..4].try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let argc = argc as usize;
    let body = &raw[4..];
    if argc > body.len() {
        return None;
    }
    // Layout: exec_path\0 + NUL padding + argv[0]\0 + ... + argv[argc-1]\0 + env...
    let mut pos = body.iter().position(|&b| b == 0)?;
    if pos == 0 {
        return None;
    }
    while pos < body.len() && body[pos] == 0 {
        pos += 1;
    }
    let mut parts = Vec::with_capacity(argc.min(1024));
    for _ in 0..argc {
        if pos >= body.len() {
            return None;
        }
        let off = body[pos..].iter().position(|&b| b == 0)?;
        parts.push(String::from_utf8_lossy(&body[pos..pos + off]).into_owned());
        pos += off + 1;
    }
    (!parts.is_empty()).then_some(parts)
}

#[cfg(any(target_os = "macos", test))]
fn parse_procargs2_env(raw: &[u8], keys: &[&str]) -> Option<BTreeMap<String, String>> {
    if raw.len() < 4 {
        return None;
    }
    let argc = i32::from_ne_bytes(raw[..4].try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let argc = argc as usize;
    let body = &raw[4..];
    if argc > body.len() {
        return None;
    }
    let mut pos = body.iter().position(|&b| b == 0)?;
    if pos == 0 {
        return None;
    }
    while pos < body.len() && body[pos] == 0 {
        pos += 1;
    }
    for _ in 0..argc {
        if pos >= body.len() {
            return None;
        }
        let off = body[pos..].iter().position(|&b| b == 0)?;
        pos += off + 1;
    }
    while pos < body.len() && body[pos] == 0 {
        pos += 1;
    }
    let mut env = BTreeMap::new();
    while pos < body.len() {
        if body[pos] == 0 {
            break;
        }
        let off = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(body.len() - pos);
        if let Ok(entry) = std::str::from_utf8(&body[pos..pos + off])
            && let Some((k, v)) = entry.split_once('=')
            && keys.contains(&k)
        {
            env.insert(k.to_owned(), v.to_owned());
        }
        pos += off + 1;
    }
    Some(env)
}

#[cfg(target_os = "macos")]
fn macos_proc_env_keys(pid: u32, keys: &[&str]) -> Option<BTreeMap<String, String>> {
    let cap = macos_argmax();
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as libc::c_int];
    thread_local! {
        static ENV_BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    ENV_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() != cap {
            buf.resize(cap, 0);
        }
        let mut len = buf.len();
        // SAFETY: mib has 3 elements and buf is writable for len bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as libc::c_uint,
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 || len < 4 || len > buf.len() {
            return None;
        }
        parse_procargs2_env(&buf[..len], keys)
    })
}

fn read_proc_environ_file(
    pid: u32,
    keys: &[&str],
    proc_root: &std::path::Path,
) -> Option<BTreeMap<String, String>> {
    let raw = std::fs::read(proc_root.join(pid.to_string()).join("environ")).ok()?;
    let mut env = BTreeMap::new();
    for item in raw.split(|&b| b == 0) {
        if let Ok(entry) = std::str::from_utf8(item)
            && let Some((k, v)) = entry.split_once('=')
            && keys.contains(&k)
        {
            env.insert(k.to_owned(), v.to_owned());
        }
    }
    Some(env)
}

/// Set by the `axon shell-init` hook to the command name the user typed.
pub const LAUNCH_COMMAND_ENV: &str = "AXON_LAUNCH_COMMAND";

/// Reads ONLY the requested environment variable keys from a live process.
/// Returns `None` if the process cannot be inspected; non-requested variables
/// (such as API keys or tokens) are never materialized in memory.
pub fn read_process_env_keys(pid: u32, keys: &[&str]) -> Option<BTreeMap<String, String>> {
    read_process_env_keys_from_root(pid, keys, None)
}

/// Same as `read_process_env_keys`, with an optional procfs root override for tests.
pub fn read_process_env_keys_from_root(
    pid: u32,
    keys: &[&str],
    proc_root: Option<&std::path::Path>,
) -> Option<BTreeMap<String, String>> {
    if !(2..=i32::MAX as u32).contains(&pid) {
        return None;
    }
    if let Some(root) = proc_root {
        return read_proc_environ_file(pid, keys, root);
    }
    #[cfg(target_os = "macos")]
    {
        macos_proc_env_keys(pid, keys)
    }
    #[cfg(target_os = "linux")]
    {
        read_proc_environ_file(pid, keys, std::path::Path::new("/proc"))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = keys;
        None
    }
}

#[cfg(test)]
fn parse_procargs2(raw: &[u8]) -> Option<String> {
    parse_procargs2_argv(raw).map(|parts| parts.join(" "))
}

#[cfg(target_os = "macos")]
fn c_char_buf_to_string(buf: &[libc::c_char]) -> String {
    let bytes: Vec<u8> = buf
        .iter()
        .take_while(|&&b| b != 0)
        .map(|&b| b as u8)
        .collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Names of the character devices in `/dev`, keyed by device number.
///
/// Device number 0 is left out: it is `/dev/console`, but on a process it means
/// no terminal.
#[cfg(target_os = "macos")]
fn macos_device_names() -> HashMap<u32, String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let mut names = HashMap::new();
    for entry in std::fs::read_dir("/dev").into_iter().flatten().flatten() {
        if entry.file_type().is_ok_and(|kind| kind.is_char_device())
            && let Ok(meta) = entry.metadata()
            && let Ok(name) = entry.file_name().into_string()
        {
            names.entry(meta.rdev() as u32).or_insert(name);
        }
    }
    names.remove(&0);
    names
}

/// The names of terminals. Without a device database `devname_r` walks `/dev` on
/// each call and stats nodes until one matches. A number always means the same
/// device, so one walk serves until there is a number that it did not find.
#[cfg(any(target_os = "macos", test))]
#[derive(Default)]
struct Terminals {
    names: HashMap<u32, String>,
    /// Those that have no name, and when that was found.
    nameless: HashMap<u32, Instant>,
}

#[cfg(any(target_os = "macos", test))]
impl Terminals {
    fn name(&mut self, device: u32, walk: impl Fn() -> HashMap<u32, String>) -> Option<&str> {
        // Those of no terminal are by far the most.
        if device == 0 || device == u32::MAX {
            return None;
        }
        let is_nameless = |at: &Instant| at.elapsed() < Duration::from_secs(10);
        if !self.names.contains_key(&device) && !self.nameless.get(&device).is_some_and(is_nameless)
        {
            self.names.extend(walk());
            self.nameless.remove(&device);
            if !self.names.contains_key(&device) {
                self.nameless.insert(device, Instant::now());
            }
        }
        self.names.get(&device).map(String::as_str)
    }
}

/// Command lines that were read before. To read one, the system has to map the
/// memory of the process, which is most of the work of a snapshot.
#[cfg(any(target_os = "macos", test))]
#[derive(Default)]
struct CommandLines(HashMap<u32, CommandLine>);

#[cfg(any(target_os = "macos", test))]
struct CommandLine {
    version: ProgramVersion,
    /// A program may write its own one, mostly as it starts.
    first_seen: Instant,
    read_at: Instant,
    argv: Vec<String>,
}

/// The process, and a number that changes with each program that it runs.
#[cfg(any(target_os = "macos", test))]
type ProgramVersion = (u64, u32);

#[cfg(any(target_os = "macos", test))]
impl CommandLines {
    const SETTLED: Duration = Duration::from_secs(10);

    fn get(
        &mut self,
        pid: u32,
        version: Option<ProgramVersion>,
        read: impl FnOnce() -> Option<Vec<String>>,
    ) -> Option<Vec<String>> {
        let Some(version) = version else {
            return read();
        };
        let known = self.0.get(&pid).filter(|line| line.version == version);
        if let Some(line) = known
            && line.read_at.duration_since(line.first_seen) >= Self::SETTLED
            && line.read_at.elapsed() < Self::SETTLED * 3
        {
            return Some(line.argv.clone());
        }
        let now = Instant::now();
        let first_seen = known.map_or(now, |line| line.first_seen);
        let argv = read()?;
        let line = CommandLine {
            version,
            first_seen,
            read_at: now,
            argv: argv.clone(),
        };
        self.0.insert(pid, line);
        Some(argv)
    }
}

/// Another program in the same process has another version. None if it cannot be
/// told, and then nothing is kept.
#[cfg(target_os = "macos")]
fn macos_program_version(pid: libc::c_int) -> Option<ProgramVersion> {
    const PROC_PIDUNIQIDENTIFIERINFO: libc::c_int = 17;
    /// `struct proc_uniqidentifierinfo`.
    #[repr(C)]
    struct UniqueInfo {
        uuid: [u8; 16],
        unique_id: u64,
        parent_unique_id: u64,
        id_version: i32,
        rest: [u32; 5],
    }
    let size = size_of::<UniqueInfo>() as libc::c_int;
    let mut buf = std::mem::MaybeUninit::<UniqueInfo>::uninit();
    // SAFETY: the buffer is as large as we say, and read only if it was filled.
    let info = unsafe {
        let filled = libc::proc_pidinfo(
            pid,
            PROC_PIDUNIQIDENTIFIERINFO,
            0,
            buf.as_mut_ptr().cast(),
            size,
        );
        (filled == size).then(|| buf.assume_init())?
    };
    Some((info.unique_id, info.id_version as u32))
}

#[cfg(target_os = "macos")]
fn macos_argmax() -> usize {
    static ARGMAX: OnceLock<usize> = OnceLock::new();
    *ARGMAX.get_or_init(|| {
        let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
        let mut argmax: libc::c_int = 0;
        let mut len = size_of::<libc::c_int>();
        // SAFETY: mib has 2 elements and argmax is writable for len bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as libc::c_uint,
                (&mut argmax as *mut libc::c_int).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && argmax > 0 {
            (argmax as usize).clamp(4096, 4 * 1024 * 1024)
        } else {
            262_144
        }
    })
}

#[cfg(target_os = "macos")]
fn macos_proc_argv(pid: u32) -> Option<Vec<String>> {
    let cap = macos_argmax();
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid as libc::c_int];
    thread_local! {
        static BUF: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() != cap {
            buf.resize(cap, 0);
        }
        let mut len = buf.len();
        // SAFETY: mib has 3 elements and buf is writable for len bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as libc::c_uint,
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 || len < 4 || len > buf.len() {
            return None;
        }
        parse_procargs2_argv(&buf[..len])
    })
}

#[cfg(all(target_os = "macos", test))]
fn macos_proc_args(pid: u32) -> Option<String> {
    macos_proc_argv(pid).map(|parts| parts.join(" "))
}

#[cfg(target_os = "linux")]
fn linux_proc_argv(pid: u32) -> Option<Vec<String>> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    if raw.is_empty() {
        return None;
    }
    let mut parts: Vec<String> = raw
        .split(|&b| b == 0)
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect();
    // What comes after the last separator is no word, but the last word can be empty.
    parts.pop_if(|last| last.is_empty());
    parts.iter().any(|part| !part.is_empty()).then_some(parts)
}

#[cfg(target_os = "macos")]
fn capture_macos() -> io::Result<ProcessSnapshot> {
    // SAFETY: proc_listallpids with NULL returns the current PID count.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count <= 0 {
        return Err(io::Error::last_os_error());
    }
    let mut pids = vec![0 as libc::c_int; (count as usize) + 128];
    let bytes = (pids.len() * size_of::<libc::c_int>()) as libc::c_int;
    // SAFETY: pids has capacity for `bytes` bytes.
    let filled = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
    if filled < 0 {
        return Err(io::Error::last_os_error());
    }
    let n = (filled as usize).min(pids.len());
    static KEPT: Mutex<Option<(Terminals, CommandLines)>> = Mutex::new(None);
    let mut kept = KEPT.lock().unwrap_or_else(|e| e.into_inner());
    let (terminals, lines) = kept.get_or_insert_default();
    let mut snapshot = ProcessSnapshot::default();
    let bsd_size = size_of::<libc::proc_bsdinfo>() as libc::c_int;
    for &raw_pid in &pids[..n] {
        if raw_pid <= 0 {
            continue;
        }
        let pid = raw_pid as u32;
        let mut buf = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
        // SAFETY: buffer matches PROC_PIDTBSDINFO layout.
        let rc = unsafe {
            libc::proc_pidinfo(
                raw_pid,
                libc::PROC_PIDTBSDINFO,
                0,
                buf.as_mut_ptr().cast(),
                bsd_size,
            )
        };
        if rc == bsd_size {
            let info = unsafe { buf.assume_init() };
            let tty = terminals
                .name(info.e_tdev, macos_device_names)
                .unwrap_or("??")
                .to_owned();
            let has_tty = tty != "??";
            let mut stat = String::with_capacity(2);
            stat.push(match info.pbi_status {
                libc::SZOMB => 'Z',
                libc::SSTOP => 'T',
                libc::SRUN => 'R',
                _ => 'S',
            });
            if has_tty && info.e_tpgid != 0 && info.e_tpgid == info.pbi_pgid {
                stat.push('+');
            }
            let raw_name = c_char_buf_to_string(&info.pbi_name);
            let raw_comm = if raw_name.is_empty() {
                c_char_buf_to_string(&info.pbi_comm)
            } else {
                raw_name
            };
            let comm = raw_comm.rsplit('/').next().unwrap_or_default().to_owned();
            // Only query KERN_PROCARGS2 eagerly for TTY-attached processes.
            // Mapping VM stacks of hundreds of GUI/daemon processes is what
            // makes `/bin/ps -axww` slow on macOS; non-TTY pane descendants
            // populate `args` lazily in `pane_processes()`.
            let (argv, args) = if has_tty {
                let version = macos_program_version(raw_pid);
                match lines.get(pid, version, || macos_proc_argv(pid)) {
                    Some(parts) => {
                        let joined = parts.join(" ");
                        (parts, joined)
                    }
                    None => (Vec::new(), comm.clone()),
                }
            } else {
                (Vec::new(), String::new())
            };
            let ppid = info.pbi_ppid;
            let row = ProcessInfo {
                pid: info.pbi_pid,
                ppid,
                pgid: info.pbi_pgid,
                stat,
                tty,
                comm,
                args,
                argv,
                holds_tty: None,
                tty_raw: None,
                modes: None,
            };
            if snapshot.by_pid.insert(info.pbi_pid, row).is_none() {
                snapshot
                    .children
                    .entry(ppid)
                    .or_default()
                    .push(info.pbi_pid);
            }
        } else if let Some(id) = platform_identity_sysctl(pid) {
            let row = ProcessInfo {
                pid,
                ppid: id.ppid,
                pgid: id.pgid,
                stat: if id.zombie { "Z".into() } else { "S".into() },
                tty: "??".into(),
                comm: String::new(),
                args: String::new(),
                argv: Vec::new(),
                holds_tty: None,
                tty_raw: None,
                modes: None,
            };
            if snapshot.by_pid.insert(pid, row).is_none() {
                snapshot.children.entry(id.ppid).or_default().push(pid);
            }
        }
    }
    lines.0.retain(|pid, _| snapshot.by_pid.contains_key(pid));
    Ok(snapshot)
}

/// The processes of the panes, as they were at one time.
#[derive(Default)]
struct OfPanes {
    last: Option<(Instant, Arc<ProcessSnapshot>)>,
    /// The programs that `last` and `others` are for: those that were asked for as long
    /// as they run, as not every caller has the same panes in mind.
    roots: HashSet<u32>,
    others: Others,
    others_since: Option<Instant>,
}

/// Processes that are of no pane, each with the inode of its directory, which another
/// process with the same number does not have. They never become part of one: a process
/// that changes its parent gets one of the ancestors that it has already, and it can
/// leave a session but not join one. Numbers can be used again during a look though,
/// and namespaces have rules of their own, so all are read again after a while.
type Others = HashMap<u32, u64>;
const RECHECK_OTHERS: Duration = Duration::from_secs(10);

static OF_PANES: Mutex<Option<OfPanes>> = Mutex::new(None);

impl ProcessSnapshot {
    /// Only what belongs to panes, by the programs that these run, and not older than
    /// `max_age`. Those who ask at the same time share one look at the system.
    pub fn of_panes(roots: &[u32], max_age: Duration) -> io::Result<Arc<Self>> {
        let mut guard = OF_PANES.lock().unwrap_or_else(|e| e.into_inner());
        let kept = guard.get_or_insert_default();
        if !roots.iter().all(|pid| kept.roots.contains(pid)) {
            // Processes of a new pane may have been seen before it was known.
            *kept = OfPanes::default();
        } else if let Some((at, last)) = &kept.last
            && at.elapsed() < max_age
        {
            return Ok(Arc::clone(last));
        }
        kept.roots.extend(roots);
        if kept
            .others_since
            .is_none_or(|at| at.elapsed() >= RECHECK_OTHERS)
        {
            kept.others.clear();
            kept.others_since = Some(Instant::now());
        }
        #[cfg(target_os = "linux")]
        let fresh = Self::capture_panes(&kept.roots, &mut kept.others)?;
        #[cfg(target_os = "macos")]
        let fresh = Self::capture()?;
        let is_asked = |pid: &u32| roots.contains(pid) || fresh.get(*pid).is_some();
        kept.roots.retain(is_asked);
        let fresh = Arc::new(fresh);
        kept.last = Some((Instant::now(), Arc::clone(&fresh)));
        Ok(fresh)
    }

    /// The next caller sees panes that have just been opened.
    pub fn invalidate_cache() {
        let mut guard = OF_PANES.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(kept) = guard.as_mut() {
            kept.last = None;
        }
    }

    pub fn capture() -> io::Result<Self> {
        #[cfg(target_os = "macos")]
        {
            capture_macos()
        }
        #[cfg(target_os = "linux")]
        {
            Self::capture_linux()
        }
    }

    /// Command lines are read when a pane is asked for: most processes belong
    /// to none.
    #[cfg(target_os = "linux")]
    fn capture_linux() -> io::Result<Self> {
        let mut snapshot = Self::default();
        let mut names = HashMap::new();
        for entry in std::fs::read_dir("/proc")?.flatten() {
            let pid = (entry.file_name().to_str()).and_then(|name| name.parse().ok());
            let Some(pid) = pid else { continue };
            // It may have ended since.
            let row = read_stat(pid).and_then(|stat| parse_row(pid, &stat));
            let Some((device, mut info)) = row else {
                continue;
            };
            let name = names.entry(device).or_insert_with(|| terminal_name(device));
            info.tty.clone_from(name);
            snapshot.children.entry(info.ppid).or_default().push(pid);
            snapshot.by_pid.insert(pid, info);
        }
        match snapshot.by_pid.is_empty() {
            true => Err(io::Error::other("/proc lists no processes")),
            false => Ok(snapshot),
        }
    }

    /// Reads only those that are not known as `others`, and finds out which are.
    #[cfg(target_os = "linux")]
    fn capture_panes(roots: &HashSet<u32>, others: &mut Others) -> io::Result<Self> {
        use std::os::unix::fs::DirEntryExt;
        let mut snapshot = Self::default();
        let mut names = HashMap::new();
        let mut still = Others::new();
        let mut inodes = Vec::new();
        for entry in std::fs::read_dir("/proc")?.flatten() {
            let pid = (entry.file_name().to_str()).and_then(|name| name.parse().ok());
            let Some(pid) = pid else { continue };
            let inode = entry.ino();
            if others.get(&pid) == Some(&inode) {
                still.insert(pid, inode);
                continue;
            }
            // It may have ended since.
            let row = read_stat(pid).and_then(|stat| parse_row(pid, &stat));
            let Some((device, mut info)) = row else {
                continue;
            };
            let name = names.entry(device).or_insert_with(|| terminal_name(device));
            info.tty.clone_from(name);
            snapshot.by_pid.insert(pid, info);
            inodes.push((pid, inode));
        }
        if snapshot.by_pid.is_empty() && still.is_empty() {
            return Err(io::Error::other("/proc lists no processes"));
        }
        let is_other = |(pid, _): &(u32, u64)| !snapshot.may_be_of(*pid, roots, &still);
        let new: Vec<_> = inodes.into_iter().filter(is_other).collect();
        for (pid, _) in &new {
            snapshot.by_pid.remove(pid);
        }
        for (pid, info) in &snapshot.by_pid {
            snapshot.children.entry(info.ppid).or_default().push(*pid);
        }
        still.extend(new);
        *others = still;
        Ok(snapshot)
    }

    /// False only if it is sure: a parent that has begun or ended meanwhile is missing.
    #[cfg(target_os = "linux")]
    fn may_be_of(&self, pid: u32, roots: &HashSet<u32>, others: &Others) -> bool {
        if session_of(pid).is_some_and(|sid| roots.contains(&sid)) {
            return true;
        }
        let mut seen = HashSet::new();
        let mut next = pid;
        loop {
            if next == 0 || others.contains_key(&next) {
                return false;
            }
            if roots.contains(&next) || !seen.insert(next) {
                return true;
            }
            match self.get(next) {
                Some(row) => next = row.ppid,
                None => return true,
            }
        }
    }

    /// The processes of the session of `root` on its terminal, which belongs to
    /// one session only. None if the root is not what it should be.
    #[cfg(target_os = "linux")]
    fn capture_session(root: u32, short: &str) -> Option<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        if session_of(root) != Some(root) {
            return None;
        }
        let tty = std::fs::metadata(format!("/dev/{short}")).ok()?;
        let tty = tty.file_type().is_char_device().then(|| tty.rdev())?;
        let mut snapshot = Self::default();
        for entry in std::fs::read_dir("/proc").ok()?.flatten() {
            let pid = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse().ok());
            let Some(pid) = pid.filter(|&pid| session_of(pid) == Some(root)) else {
                continue;
            };
            let row = read_stat(pid).and_then(|stat| parse_row(pid, &stat));
            let Some((_, mut info)) = row.filter(|(device, _)| *device == tty) else {
                continue;
            };
            info.tty = short.to_owned();
            info.argv = linux_proc_argv(pid).unwrap_or_default();
            info.args = shown_args(&info.comm, &info.argv);
            snapshot.children.entry(info.ppid).or_default().push(pid);
            snapshot.by_pid.insert(pid, info);
        }
        snapshot.by_pid.contains_key(&root).then_some(snapshot)
    }

    #[cfg(test)]
    fn parse(raw: &str) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid ps output");
        let mut snapshot = Self::default();
        for mut line in raw.lines().filter(|line| !line.trim().is_empty()) {
            let mut field = || {
                line = line.trim_start();
                let (word, rest) =
                    line.split_at(line.find(char::is_whitespace).unwrap_or(line.len()));
                line = rest;
                word
            };
            let pid = field().parse().map_err(|_| invalid())?;
            let ppid = field().parse().map_err(|_| invalid())?;
            let pgid = field().parse().map_err(|_| invalid())?;
            let stat = field().to_owned();
            let tty = field().to_owned();
            let comm = field().rsplit('/').next().unwrap_or_default().to_owned();
            let args = line.trim_start().to_owned();
            let info = ProcessInfo {
                pid,
                ppid,
                pgid,
                stat,
                tty,
                comm,
                args,
                argv: Vec::new(),
                holds_tty: None,
                tty_raw: None,
                modes: None,
            };
            if info.tty.is_empty() || snapshot.by_pid.insert(pid, info).is_some() {
                return Err(invalid());
            }
            snapshot.children.entry(ppid).or_default().push(pid);
        }
        Ok(snapshot)
    }

    pub fn get(&self, pid: u32) -> Option<&ProcessInfo> {
        self.by_pid.get(&pid)
    }

    /// Breadth-first, root included. Cycle-safe even across a racy ps scan.
    pub fn subtree(&self, root_pid: u32) -> Vec<&ProcessInfo> {
        let mut seen = HashSet::new();
        let mut queue = VecDeque::from([root_pid]);
        let mut tree = Vec::new();
        while let Some(pid) = queue.pop_front() {
            if seen.insert(pid)
                && let Some(row) = self.get(pid)
            {
                tree.push(row);
                if let Some(children) = self.children.get(&pid) {
                    queue.extend(children);
                }
            }
        }
        tree
    }

    /// Includes the starting PID and the last known parent.
    pub fn ancestors(&self, mut pid: u32) -> Vec<u32> {
        let mut path = Vec::new();
        let mut seen = HashSet::new();
        while pid != 0 && seen.insert(pid) {
            path.push(pid);
            let Some(row) = self.get(pid) else { break };
            pid = row.ppid;
        }
        path
    }

    /// Return owned rows for one pane without taking another process snapshot.
    pub fn pane_processes(&self, root_pid: u32, tty: &str) -> Vec<ProcessInfo> {
        let mut rows: Vec<ProcessInfo> = self.pane(root_pid, tty).into_iter().cloned().collect();
        #[cfg(target_os = "macos")]
        for row in &mut rows {
            if row.argv.is_empty() && !row.stat.starts_with('Z') {
                if let Some(parts) = macos_proc_argv(row.pid) {
                    if row.args.is_empty() {
                        row.args = parts.join(" ");
                    }
                    row.argv = parts;
                } else if row.args.is_empty() {
                    row.args = row.comm.clone();
                }
            }
        }
        #[cfg(target_os = "linux")]
        for row in &mut rows {
            if row.argv.is_empty() && !row.stat.starts_with('Z') {
                row.argv = linux_proc_argv(row.pid).unwrap_or_default();
            }
            if row.args.is_empty() {
                row.args = shown_args(&row.comm, &row.argv);
            }
        }
        fill_foreground_tty_fds(&mut rows);
        rows
    }

    fn session(&self, sid: u32) -> &[u32] {
        let sessions = self.sessions.get_or_init(|| {
            let mut sessions = HashMap::<_, Vec<_>>::new();
            for &pid in self.by_pid.keys() {
                if let Some(sid) = session_of(pid) {
                    sessions.entry(sid).or_default().push(pid);
                }
            }
            sessions
        });
        sessions.get(&sid).map_or(&[], Vec::as_slice)
    }

    /// A terminal alone never establishes pane ownership. Only extend a rooted
    /// tree with reparented processes in the pane's own private session.
    pub(crate) fn pane(&self, root_pid: u32, tty: &str) -> Vec<&ProcessInfo> {
        let mut rows = self.subtree(root_pid);
        // On Darwin, getsid() fails once a session leader turns zombie even while
        // reparented descendants still report getsid(p.pid) == root_pid below.
        let private_session = in_session(root_pid, root_pid)
            || identity(root_pid).is_some_and(|info| info.zombie && info.pgid == root_pid);
        if let Some(root) = rows.first()
            && private_session
        {
            let name = tty_name(tty).or_else(|| tty_name(&root.tty));
            let members: HashSet<_> = rows.iter().map(|p| p.pid).collect();
            let session = self
                .session(root_pid)
                .iter()
                .filter_map(|&pid| self.get(pid));
            rows.extend(session.filter(|p| {
                !members.contains(&p.pid)
                    && (p.pgid == root_pid
                        || tty_name(&p.tty) == name
                        || tty_name(&p.tty).is_none())
            }));
        }
        rows
    }
}

fn tty_name(tty: &str) -> Option<&str> {
    let name = tty.trim().trim_start_matches("/dev/");
    (!matches!(name, "" | "?" | "??" | "-")).then_some(name)
}

#[cfg(any(target_os = "linux", test))]
fn safe_tty_arg(tty: &str) -> Option<&str> {
    let short = tty_name(tty)?;
    (!short.starts_with('-')
        && short
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-')))
    .then_some(short)
}

pub fn inspect_pane_processes(root_pid: u32, tty: &str) -> io::Result<Vec<ProcessInfo>> {
    #[cfg(target_os = "linux")]
    if let Some(short) = safe_tty_arg(tty)
        && let Some(snapshot) = ProcessSnapshot::capture_session(root_pid, short)
    {
        return Ok(snapshot.pane_processes(root_pid, tty));
    }
    Ok(ProcessSnapshot::capture()?.pane_processes(root_pid, tty))
}

/// Returns `Some(true)` when the open PTY descriptor is in non-canonical
/// (raw) mode (`ICANON == 0`), `Some(false)` when canonical, or `None` on error.
pub fn is_pty_raw(fd: std::os::fd::RawFd) -> Option<bool> {
    let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
    // SAFETY: tcgetattr reads terminal attributes for a valid open PTY fd.
    if unsafe { libc::tcgetattr(fd, termios.as_mut_ptr()) } != 0 {
        return None;
    }
    let termios = unsafe { termios.assume_init() };
    Some((termios.c_lflag & libc::ICANON) == 0)
}

/// Positively checks whether `pid` holds any open file descriptor pointing to
/// `/dev/<tty>` or `/dev/tty`. Returns `None` on any inspection error or
/// truncation so callers fail closed.
pub fn process_holds_tty(pid: u32, tty: &str) -> Option<bool> {
    if !(2..=i32::MAX as u32).contains(&pid) {
        return None;
    }
    let short = tty_name(tty)?;
    let expected = format!("/dev/{short}");
    platform_process_holds_tty(pid, &expected)
}

#[cfg(target_os = "linux")]
fn platform_process_holds_tty(pid: u32, expected: &str) -> Option<bool> {
    use std::path::Path;

    let expected_path = Path::new(expected);
    let dev_tty = Path::new("/dev/tty");
    let proc_dir = format!("/proc/{pid}");
    let entries = match std::fs::read_dir(format!("{proc_dir}/fd")) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Some(false),
        Err(_) => return None,
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if !Path::new(&proc_dir).exists() {
                    return Some(false);
                }
                continue;
            }
            Err(_) => return None,
        };
        match std::fs::read_link(entry.path()) {
            Ok(target) => {
                if target == expected_path || target == dev_tty {
                    return Some(true);
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if !Path::new(&proc_dir).exists() {
                    return Some(false);
                }
                continue;
            }
            Err(_) => return None,
        }
    }
    Some(false)
}

#[cfg(target_os = "macos")]
fn platform_process_holds_tty(pid: u32, expected: &str) -> Option<bool> {
    let is_tty = |path: &std::path::Path| path == expected || path == "/dev/tty";
    match any_open_file(pid, is_tty) {
        Ok(found) => Some(found),
        Err(err) if err.raw_os_error() == Some(libc::ESRCH) => Some(false),
        Err(_) => None,
    }
}

/// Paths of the files, directories and devices that `pid` has open. `None`
/// when the process is gone or cannot be inspected.
#[cfg(target_os = "macos")]
pub fn open_file_paths(pid: u32) -> Option<Vec<std::path::PathBuf>> {
    // One unreadable descriptor does not hide the others.
    let (paths, failure) = list_open_files(pid)?;
    (failure.is_none() || !paths.is_empty()).then_some(paths)
}

/// The same, but `None` if any descriptor could not be read.
#[cfg(target_os = "macos")]
pub fn all_open_file_paths(pid: u32) -> Option<Vec<std::path::PathBuf>> {
    let (paths, failure) = list_open_files(pid)?;
    failure.is_none().then_some(paths)
}

/// `None` when the process is gone.
#[cfg(target_os = "macos")]
fn list_open_files(pid: u32) -> Option<(Vec<std::path::PathBuf>, Option<io::Error>)> {
    if !(2..=i32::MAX as u32).contains(&pid) {
        return None;
    }
    let mut paths = Vec::new();
    let result = any_open_file(pid, |path| {
        paths.push(path.to_owned());
        false
    });
    match result {
        Err(err) if err.raw_os_error() == Some(libc::ESRCH) => None,
        result => Some((paths, result.err())),
    }
}

/// Whether `found` accepts the path of any open vnode of `pid`. Without a
/// match, the error of a descriptor that could not be read is returned.
#[cfg(target_os = "macos")]
fn any_open_file(pid: u32, mut found: impl FnMut(&std::path::Path) -> bool) -> io::Result<bool> {
    use std::os::unix::ffi::OsStrExt as _;

    const PROC_PIDFDVNODEPATHINFO: libc::c_int = 2;
    const VIP_PATH_OFFSET: usize = 176;

    #[repr(C, align(8))]
    struct RawVnodeFdInfoWithPath([u8; 1200]);

    let raw_size = size_of::<RawVnodeFdInfoWithPath>() as libc::c_int;
    let mut failure = None;
    for fd in open_fds(pid)? {
        if fd.proc_fdtype as libc::c_int != libc::PROX_FDTYPE_VNODE {
            continue;
        }
        let mut raw = RawVnodeFdInfoWithPath([0u8; 1200]);
        // SAFETY: raw matches Darwin's 1200-byte struct vnode_fdinfowithpath ABI.
        let rc = unsafe {
            libc::proc_pidfdinfo(
                pid as libc::c_int,
                fd.proc_fd,
                PROC_PIDFDVNODEPATHINFO,
                raw.0.as_mut_ptr().cast(),
                raw_size,
            )
        };
        if rc != raw_size {
            let err = if rc > 0 {
                io::Error::other("short descriptor info")
            } else {
                io::Error::last_os_error()
            };
            match err.raw_os_error() {
                Some(libc::ESRCH) => return Err(err),
                Some(libc::EBADF) => {} // Closed since it was listed.
                _ => failure = failure.or(Some(err)),
            }
            continue;
        }
        let tail = &raw.0[VIP_PATH_OFFSET..];
        let end = tail.iter().position(|&b| b == 0).unwrap_or(tail.len());
        // Deleted files can have no path.
        if end > 0 && found(std::ffi::OsStr::from_bytes(&tail[..end]).as_ref()) {
            return Ok(true);
        }
    }
    failure.map_or(Ok(false), Err)
}

#[cfg(target_os = "macos")]
fn open_fds(pid: u32) -> io::Result<Vec<libc::proc_fdinfo>> {
    let list = |fds: &mut [libc::proc_fdinfo]| {
        let bytes = i32::try_from(size_of_val(fds)).map_err(io::Error::other)?;
        let buffer = if bytes == 0 {
            std::ptr::null_mut()
        } else {
            fds.as_mut_ptr().cast()
        };
        // SAFETY: fds has room for the given number of bytes. Without a
        // buffer the call returns the size it needs. It returns 0 for an error
        // and for no descriptors, and sets errno only for an error.
        let got = unsafe {
            *libc::__error() = 0;
            libc::proc_pidinfo(pid as libc::c_int, libc::PROC_PIDLISTFDS, 0, buffer, bytes)
        };
        if got <= 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(0) => Ok(0),
                _ => Err(err),
            };
        }
        Ok(got as usize / size_of::<libc::proc_fdinfo>())
    };
    for _ in 0..3 {
        let capacity = list(&mut [])?.saturating_add(16);
        // SAFETY: proc_fdinfo is a plain C struct of integers.
        let mut fds = vec![unsafe { std::mem::zeroed::<libc::proc_fdinfo>() }; capacity];
        let count = list(&mut fds)?;
        // A full buffer may lack descriptors opened in the meantime.
        if count < capacity {
            fds.truncate(count);
            return Ok(fds);
        }
    }
    Err(io::Error::other("descriptors keep changing"))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn platform_process_holds_tty(_pid: u32, _expected: &str) -> Option<bool> {
    None
}

/// Populate `holds_tty` for non-root foreground (`+`) processes on the pane's
/// controlling TTY when multiple foreground processes share that TTY.
pub fn fill_foreground_tty_fds(rows: &mut [ProcessInfo]) {
    let Some(root) = rows.first() else {
        return;
    };
    let root_pid = root.pid;
    let Some(short) = tty_name(&root.tty).map(str::to_owned) else {
        return;
    };
    let fg_count = rows
        .iter()
        .filter(|p| {
            tty_name(&p.tty) == Some(short.as_str())
                && p.stat.contains('+')
                && !p.stat.starts_with('Z')
        })
        .count();
    if fg_count <= 1 {
        return;
    }
    for row in rows.iter_mut() {
        if row.pid != root_pid
            && row.holds_tty.is_none()
            && tty_name(&row.tty) == Some(short.as_str())
            && row.stat.contains('+')
            && !row.stat.starts_with('Z')
        {
            row.holds_tty = process_holds_tty(row.pid, &short);
        }
    }
}

pub(crate) fn in_session(pid: u32, sid: u32) -> bool {
    session_of(pid) == Some(sid)
}

fn session_of(pid: u32) -> Option<u32> {
    if !(2..=i32::MAX as u32).contains(&pid) {
        return None;
    }
    // SAFETY: only query positive pid_t values. getsid returns -1 on error.
    let sid = unsafe { libc::getsid(pid as i32) };
    u32::try_from(sid).ok().filter(|&sid| sid >= 2)
}

/// Walk parent PIDs directly via OS process metadata (no `/bin/ps` fork),
/// returning `(pid, start_time)` pairs starting from `pid` up to PID 1,
/// together with `getsid(pid)` when valid. Cycle-safe and capped at 256 hops.
pub fn process_ancestors(mut pid: u32) -> (Vec<(u32, u64)>, Option<u32>) {
    let mut chain = Vec::new();
    let mut seen = HashSet::new();
    // SAFETY: only query positive pid_t values; getsid returns -1 on error.
    let sid = (2..=i32::MAX as u32)
        .contains(&pid)
        .then(|| unsafe { libc::getsid(pid as i32) })
        .and_then(|s| u32::try_from(s).ok())
        .filter(|&s| s >= 2);
    while (2..=i32::MAX as u32).contains(&pid) && seen.insert(pid) && chain.len() < 256 {
        let Some(info) = identity(pid) else { break };
        chain.push((pid, info.start));
        if info.ppid == pid {
            break;
        }
        pid = info.ppid;
    }
    (chain, sid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boot_session_requires_a_complete_uuid() {
        let id = b"5F05B251-0141-411D-BD2C-9FE73B180EE9\0";
        assert_eq!(
            parse_boot_session(id).as_deref(),
            Some("5f05b251-0141-411d-bd2c-9fe73b180ee9")
        );
        assert!(parse_boot_session(&id[..35]).is_none());
        assert!(parse_boot_session(b"\0").is_none());
        assert!(parse_boot_session(b"invalid\0").is_none());
    }

    #[test]
    fn boot_and_process_stamps_are_stable() {
        let pid = std::process::id();
        assert!(!boot_id().is_empty());
        assert_eq!(boot_id(), boot_id());
        assert_eq!(read_start_time(pid).unwrap(), read_start_time(pid).unwrap());
        for invalid in [0, 1, u32::MAX] {
            assert!(read_start_time(invalid).is_none());
        }
        let rows = inspect_pane_processes(pid, "??").unwrap();
        assert_eq!(rows[0].pid, pid);
        assert_eq!(rows[0].ppid, identity(pid).unwrap().ppid);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_identity_detects_unreaped_zombie() {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "sleep 0.1; exit 7"])
            .spawn()
            .unwrap();
        let pid = child.id();
        let live = identity(pid).expect("live child identity");
        assert!(!live.zombie);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let zomb = loop {
            if let Some(info) = identity(pid)
                && info.zombie
            {
                break info;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "child never observed as zombie"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert_eq!(zomb.start, live.start);
        assert_eq!(zomb.ppid, std::process::id());
        let _ = child.wait();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stat_preserves_field_22_even_for_unusual_comm() {
        let info =
            parse_stat(b"9 (e) \xff )) Z 2 3 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 812 23")
                .unwrap();
        assert_eq!(
            (info.start, info.ppid, info.pgid, info.zombie),
            (812, 2, 3, true)
        );
        assert!(parse_stat(b"9 (bad) R 1").is_none());
    }

    #[test]
    fn pane_processes_reuses_snapshot_without_mixing_roots_on_the_same_tty() {
        let snapshot = ProcessSnapshot::parse(
            "30000001 1 30000001 Ss pts/1 sh sh\n\
             30000002 30000001 30000002 S+ pts/1 cli cli\n\
             30000003 1 30000003 Ss pts/1 bash bash",
        )
        .unwrap();
        let mut first = snapshot.pane_processes(30000001, "/dev/pts/1");
        assert_eq!(
            first.iter().map(|p| p.pid).collect::<Vec<_>>(),
            [30000001, 30000002]
        );
        first[0].comm.clear();
        assert_eq!(snapshot.get(30000001).unwrap().comm, "sh");
        let second = snapshot.pane_processes(30000003, "pts/1");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].comm, "bash");
        assert!(snapshot.pane_processes(30000004, "pts/1").is_empty());
    }

    #[test]
    fn process_tree_and_ancestors_terminate_on_cycles() {
        let raw = " 2 4 2 Ss pts/1 /bin/sh sh -c echo  ok\n3 2 2 S+ pts/1 a a\n4 2 2 S ? b b\n5 3 2 T ? c c";
        let snapshot = ProcessSnapshot::parse(raw).unwrap();
        let rows = snapshot.subtree(2);
        assert_eq!(rows.iter().map(|p| p.pid).collect::<Vec<_>>(), [2, 3, 4, 5]);
        assert_eq!(
            serde_json::to_value(rows[0]).unwrap(),
            serde_json::json!({
                "pid": 2, "ppid": 4, "pgid": 2, "stat": "Ss", "tty": "pts/1",
                "comm": "sh", "args": "sh -c echo  ok"
            })
        );
        assert_eq!(snapshot.ancestors(5), [5, 3, 2, 4]);
        assert!(ProcessSnapshot::parse("2 3").is_err());
        assert_eq!(tty_name("/dev/pts/1"), Some("pts/1"));
        assert_eq!(tty_name("??"), None);
    }

    #[test]
    fn process_ancestors_includes_self_and_parent() {
        let self_pid = std::process::id();
        let self_info = identity(self_pid).expect("self identity");
        let (chain, _sid) = process_ancestors(self_pid);
        assert_eq!(chain.first().copied(), Some((self_pid, self_info.start)));
        if let Some(parent_info) = identity(self_info.ppid) {
            assert!(
                chain.contains(&(self_info.ppid, parent_info.start)),
                "{chain:?}"
            );
        }
        assert!(process_ancestors(0).0.is_empty());
        assert!(process_ancestors(1).0.is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn snapshot_names_the_terminal_of_a_process() {
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let tty = pty.master.tty_name().expect("tty name");
        let mut cmd = portable_pty::CommandBuilder::new("/bin/sleep");
        cmd.arg("30");
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        let row = ProcessSnapshot::capture()
            .unwrap()
            .get(child.process_id().unwrap())
            .cloned();
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(
            Some(row.unwrap().tty.as_str()),
            tty_name(tty.to_str().unwrap())
        );
        // `/dev/console` must not become the terminal of a process without one.
        assert!(!macos_device_names().contains_key(&0));
    }

    #[test]
    fn is_pty_raw_tracks_icanon_on_real_pty() {
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let master_fd = pty.master.as_raw_fd().expect("master fd");
        assert_eq!(is_pty_raw(master_fd), Some(false));
        let mut termios = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: master_fd is a valid open PTY descriptor.
        assert_eq!(
            unsafe { libc::tcgetattr(master_fd, termios.as_mut_ptr()) },
            0
        );
        let mut termios = unsafe { termios.assume_init() };
        termios.c_lflag &= !libc::ICANON;
        // SAFETY: updating termios on our own test PTY master.
        assert_eq!(
            unsafe { libc::tcsetattr(master_fd, libc::TCSANOW, &termios) },
            0
        );
        assert_eq!(is_pty_raw(master_fd), Some(true));
    }

    #[test]
    fn process_holds_tty_distinguishes_pty_from_pipe_child() {
        use std::process::Stdio;

        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let tty = pty
            .master
            .tty_name()
            .expect("tty name")
            .to_string_lossy()
            .into_owned();
        let mut cmd = portable_pty::CommandBuilder::new("/bin/sleep");
        cmd.arg("5");
        let mut pty_child = pty.slave.spawn_command(cmd).unwrap();
        drop(pty.slave);
        let pty_pid = pty_child.process_id().expect("pty child pid");

        let mut pipe_child = Command::new("/bin/sleep")
            .arg("5")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let pipe_pid = pipe_child.id();

        let pty_result = process_holds_tty(pty_pid, &tty);
        let pipe_result = process_holds_tty(pipe_pid, &tty);

        let _ = pty_child.kill();
        let _ = pty_child.wait();
        let _ = pipe_child.kill();
        let _ = pipe_child.wait();

        assert_eq!(pty_result, Some(true), "tty={tty}");
        assert_eq!(pipe_result, Some(false), "tty={tty}");
        assert_eq!(process_holds_tty(pipe_pid, &tty), Some(false));
        assert_eq!(process_holds_tty(0, &tty), None);
        assert_eq!(process_holds_tty(1, &tty), None);
        assert_eq!(process_holds_tty(pty_pid, "??"), None);
    }

    #[test]
    fn inspect_pane_processes_uses_tty_fast_path_and_rejects_flag_like_tty() {
        assert_eq!(safe_tty_arg("/dev/pts/12"), Some("pts/12"));
        assert_eq!(safe_tty_arg("ttys003"), Some("ttys003"));
        assert_eq!(safe_tty_arg("-e"), None);
        assert_eq!(safe_tty_arg("??"), None);
        assert_eq!(safe_tty_arg("pts/1;id"), None);

        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let tty = pty
            .master
            .tty_name()
            .expect("tty name")
            .to_string_lossy()
            .into_owned();
        let mut cmd = portable_pty::CommandBuilder::new("/bin/sleep");
        cmd.arg("5");
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        drop(pty.slave);
        let pid = child.process_id().expect("child pid");

        // Wait briefly for the forked child to complete exec("/bin/sleep")
        // because native process capture can outrace fork->exec on macOS.
        let deadline = Instant::now() + Duration::from_secs(2);
        let rows = loop {
            let rows = inspect_pane_processes(pid, &tty).unwrap();
            if rows
                .first()
                .is_some_and(|r| r.pid == pid && r.comm == "sleep")
                || Instant::now() >= deadline
            {
                break rows;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let _ = child.kill();
        let _ = child.wait();

        assert_eq!(rows[0].pid, pid);
        assert_eq!(rows[0].comm, "sleep");
    }

    /// A shell with jobs in the foreground and the background, a stopped one,
    /// one that has left the session, and one that was given to another parent.
    #[cfg(target_os = "linux")]
    fn from_ps(which: &[&str]) -> ProcessSnapshot {
        let output = Command::new("/bin/ps")
            .arg("-ww")
            .args(which)
            .args(["-o", "pid=,ppid=,pgid=,stat=,tty=,comm=,args="])
            .env("LC_ALL", "C")
            .output()
            .unwrap();
        ProcessSnapshot::parse(&String::from_utf8_lossy(&output.stdout)).unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn all_processes_are_the_same_as_with_ps() {
        // Some begin and end in between, and some change their state.
        let look = || {
            let before = from_ps(&["-e"]);
            let ours = ProcessSnapshot::capture().unwrap();
            (before, ours, from_ps(&["-e"]))
        };
        // `ps` cuts the names of kernel threads, and one with a space does not
        // survive being read from its line.
        let name = |p: &ProcessInfo| {
            let first = p.comm.split(' ').next().map(str::to_owned);
            first.filter(|_| p.ppid != 2)
        };
        let same = |a: &ProcessInfo, b: &ProcessInfo| {
            (a.ppid, a.pgid, &a.tty, name(a)) == (b.ppid, b.pgid, &b.tty, name(b))
        };
        let flags = |p: &ProcessInfo| p.stat[1..].replace('L', "");
        let (before, ours, after) = look();
        let mut compared = 0;
        for (pid, first) in &before.by_pid {
            let Some(last) = after.get(*pid).filter(|last| same(first, last)) else {
                continue;
            };
            let row = ours
                .get(*pid)
                .expect("a process that was there all the time");
            assert!(same(first, row), "{first:?} {row:?}");
            if flags(first) == flags(last) {
                assert_eq!(flags(first), flags(row), "{first:?} {row:?}");
            }
            compared += 1;
        }
        assert!(compared > 5);
        let me = std::process::id();
        assert!(ours.children[&identity(me).unwrap().ppid].contains(&me));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_program_is_inspected_only_while_it_is_the_same() {
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let mut cmd = portable_pty::CommandBuilder::new("/bin/sh");
        cmd.args(["-c", "stty raw -echo; echo READY; exec sleep 41"]);
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        drop(pty.slave);
        let pid = child.process_id().unwrap();
        let start = read_start_time(pid).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut rows = inspect_program(pid, start, true).unwrap();
        // Its name is there a moment before its command.
        while rows[0].args != "sleep 41" && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
            rows = inspect_program(pid, start, true).unwrap();
        }
        let master = is_pty_raw(pty.master.as_raw_fd().unwrap());
        // Another process has the number.
        let other = inspect_program(pid, start + 1, true).unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!((rows[0].pid, &*rows[0].args), (pid, "sleep 41"));
        assert_eq!((rows[0].tty_raw, master), (Some(true), Some(true)));
        assert!(rows[0].modes.is_none(), "only a shim knows them");
        assert!(other.is_empty());
        assert!(inspect_program(pid, start, true).unwrap().is_empty());
        assert_eq!(is_terminal_raw("console"), None);
    }

    #[test]
    fn dev_is_walked_again_only_for_a_new_number() {
        let walks = std::cell::Cell::new(0);
        let found = std::cell::RefCell::new(HashMap::from([(7, "ttys001".to_owned())]));
        let walk = || {
            walks.set(walks.get() + 1);
            found.borrow().clone()
        };
        let mut terminals = Terminals::default();
        for none in [0, u32::MAX] {
            assert_eq!(terminals.name(none, walk), None);
        }
        assert_eq!(walks.get(), 0);
        for _ in 0..3 {
            assert_eq!(terminals.name(7, walk), Some("ttys001"));
        }
        assert_eq!(walks.get(), 1);
        found.borrow_mut().insert(8, "ttys002".into());
        assert_eq!(terminals.name(8, walk), Some("ttys002"));
        assert_eq!(walks.get(), 2);
        // One without a name does not make each snapshot walk again.
        for _ in 0..3 {
            assert_eq!(terminals.name(9, walk), None);
        }
        assert_eq!(walks.get(), 3);
        // It gets its name later.
        found.borrow_mut().insert(9, "ttys003".into());
        terminals.nameless.clear();
        assert_eq!(terminals.name(9, walk), Some("ttys003"));
    }

    #[test]
    fn a_command_line_is_read_again_for_another_program() {
        let mut lines = CommandLines::default();
        let line = |name: &str| Some(vec![name.to_owned()]);
        let never = || panic!("it is known");
        let v = |process, program| Some((process, program));
        let pass = |lines: &mut CommandLines, time| {
            let line = lines.0.get_mut(&5).unwrap();
            line.first_seen -= time;
            line.read_at -= time;
        };
        assert_eq!(lines.get(5, v(1, 1), || line("node")), line("node"));
        // A program that has just started may still give itself another name.
        assert_eq!(lines.get(5, v(1, 1), || line("claude")), line("claude"));
        pass(&mut lines, CommandLines::SETTLED);
        assert_eq!(lines.get(5, v(1, 1), || line("codex")), line("codex"));
        assert_eq!(lines.get(5, v(1, 1), never), line("codex"));
        pass(&mut lines, CommandLines::SETTLED * 3);
        assert_eq!(lines.get(5, v(1, 1), || line("agy")), line("agy"));
        assert_eq!(lines.get(5, v(1, 1), never), line("agy"));
        // It has become another program, however old the process is, and that
        // one starts now.
        assert_eq!(lines.get(5, v(1, 2), || line("sh")), line("sh"));
        assert_eq!(lines.get(5, v(1, 2), || line("pi")), line("pi"));
        // Another process with the same numbers.
        assert_eq!(lines.get(5, v(2, 2), || line("vim")), line("vim"));
        // What cannot be read or told apart is not kept.
        assert_eq!(lines.get(7, v(4, 4), || None), None);
        assert_eq!(lines.get(8, None, || line("vim")), line("vim"));
        assert_eq!(lines.0.len(), 1);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_snapshot_shows_the_program_that_a_process_has_become() {
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let mut cmd = portable_pty::CommandBuilder::new("/bin/sh");
        cmd.args(["-c", "read x; exec /bin/sleep 41"]);
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        let pid = child.process_id().unwrap();
        let args = || {
            let all = ProcessSnapshot::capture().unwrap();
            all.get(pid).map(|p| p.args.clone()).unwrap_or_default()
        };
        let wait = |text: &str| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !args().contains(text) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            args()
        };
        let before = wait("read x");
        let version = macos_program_version(pid as i32);
        use std::io::Write as _;
        pty.master.take_writer().unwrap().write_all(b"\n").unwrap();
        let after = wait("sleep 41");
        let later = macos_program_version(pid as i32);
        child.kill().unwrap();
        // It does not end as long as its terminal holds output that nobody reads.
        drop(pty);
        child.wait().unwrap();
        assert!(before.contains("read x"), "{before}");
        assert_eq!(after, "/bin/sleep 41");
        assert!(version.is_some() && later.is_some() && version != later);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_pane_is_read_without_ps_and_looks_the_same() {
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let tty = pty.master.tty_name().expect("tty name");
        let short = tty.strip_prefix("/dev").unwrap().to_str().unwrap();
        let mut cmd = portable_pty::CommandBuilder::new("/bin/bash");
        cmd.args([
            "--norc",
            "-c",
            "set -m; sleep 41 & nice sleep 42 & (sleep 43 &); setsid sleep 6 &
             sh -c 'kill -STOP $$; sleep 1' & exec -a 'odd  (name) x' sleep 45",
        ]);
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        drop(pty.slave);
        let pid = child.process_id().expect("child pid");
        let deadline = Instant::now() + Duration::from_secs(5);
        let (mut ours, mut theirs) = (Vec::new(), Vec::new());
        while Instant::now() < deadline {
            let rows = |s: ProcessSnapshot| {
                let mut rows = s.pane_processes(pid, short);
                // What has ended has no arguments, and `ps` puts a remark there.
                // It is here only as long as nobody has waited for it.
                rows.retain(|r| !r.stat.starts_with('Z'));
                rows.sort_by_key(|r| r.pid);
                rows
            };
            ours = ProcessSnapshot::capture_session(pid, short).map_or(Vec::new(), rows);
            theirs = rows(from_ps(&["-t", short.trim_start_matches('/')]));
            let args = |text| ours.iter().any(|r| r.args.contains(text));
            if ours.len() == 5 && ours == theirs && args("(name)") && args("sleep 43") {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        for row in &ours {
            // SAFETY: a plain signal to a process that this test has started.
            unsafe { libc::kill(row.pid as i32, libc::SIGKILL) };
        }
        let _ = child.wait();
        assert_eq!(ours, theirs);
        assert_eq!(ours.len(), 5, "{ours:?}");
        assert_eq!(ours[0].pid, pid);
        assert!(ours[0].stat.contains('+'), "{ours:?}");
        assert!(ours.iter().any(|r| r.stat.starts_with('T')), "{ours:?}");
        assert!(ours.iter().any(|r| r.stat.contains('N')), "{ours:?}");
        // It is over, so there is nothing to read.
        assert!(ProcessSnapshot::capture_session(pid, short).is_none());
    }

    #[test]
    fn an_empty_last_word_is_one() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "read line", "x", "a", ""])
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        // It is there as soon as the program has begun.
        let words = loop {
            match argv(child.id()) {
                Some(words) if words[0] == "sh" => break words,
                _ => std::thread::sleep(Duration::from_millis(5)),
            }
        };
        drop(child.stdin.take());
        child.wait().unwrap();
        assert_eq!(words, ["sh", "-c", "read line", "x", "a", ""]);
        // What is shown of it is as before.
        #[cfg(target_os = "linux")]
        assert_eq!(shown_args("pi", &["pi", "", ""].map(str::to_owned)), "pi");
    }

    #[test]
    fn parse_procargs2_extracts_argv_and_skips_exec_padding_and_env() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&3i32.to_ne_bytes());
        buf.extend_from_slice(b"/usr/local/bin/node\0\0\0");
        buf.extend_from_slice(b"node\0/opt/codex.js\0--model=o3\0HOME=/tmp\0");
        assert_eq!(
            parse_procargs2(&buf).as_deref(),
            Some("node /opt/codex.js --model=o3")
        );
        assert_eq!(
            parse_procargs2_argv(&buf),
            Some(vec![
                "node".to_owned(),
                "/opt/codex.js".to_owned(),
                "--model=o3".to_owned()
            ])
        );
        #[cfg(target_os = "linux")]
        {
            let self_argv = linux_proc_argv(std::process::id()).expect("self /proc/cmdline");
            assert!(!self_argv.is_empty());
        }
        assert_eq!(parse_procargs2(&[]), None);
        assert_eq!(parse_procargs2(&0i32.to_ne_bytes()), None);

        // Truncated before all argc arguments are present.
        let mut truncated_count = Vec::new();
        truncated_count.extend_from_slice(&3i32.to_ne_bytes());
        truncated_count.extend_from_slice(b"/usr/local/bin/node\0node\0only_one\0");
        assert_eq!(parse_procargs2(&truncated_count), None);

        // Last argument missing trailing NUL (buffer cut mid-string).
        let mut unterminated = Vec::new();
        unterminated.extend_from_slice(&2i32.to_ne_bytes());
        unterminated.extend_from_slice(b"/usr/local/bin/node\0node\0--cut");
        assert_eq!(parse_procargs2(&unterminated), None);

        // Empty exec_path (leading NULs / zeroed buffer).
        let mut empty_exec = Vec::new();
        empty_exec.extend_from_slice(&1i32.to_ne_bytes());
        empty_exec.extend_from_slice(b"\0\0node\0");
        assert_eq!(parse_procargs2(&empty_exec), None);

        // Impossibly large argc exceeding remaining body bytes.
        let mut huge_argc = Vec::new();
        huge_argc.extend_from_slice(&999i32.to_ne_bytes());
        huge_argc.extend_from_slice(b"/bin/a\0a\0");
        assert_eq!(parse_procargs2(&huge_argc), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    #[ignore]
    fn macos_proc_args_helper_sleep() {
        if std::env::var_os("AXON_PROCARGS2_HELPER").is_some() {
            std::thread::sleep(Duration::from_secs(5));
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_proc_args_handles_large_env_on_non_system_binary() {
        use std::process::Stdio;

        let exe = std::env::current_exe().expect("current_exe");
        let mut cmd = Command::new(&exe);
        cmd.args([
            "--ignored",
            "--exact",
            "proc::tests::macos_proc_args_helper_sleep",
            "--nocapture",
        ])
        .env("AXON_PROCARGS2_HELPER", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
        let val = "V".repeat(80);
        for i in 0..128 {
            cmd.env(format!("FAKEVAR_{i:03}"), &val);
        }
        let mut child = cmd.spawn().expect("spawn helper");
        let pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut last = None;
        while Instant::now() < deadline {
            last = macos_proc_args(pid);
            if last
                .as_deref()
                .is_some_and(|s| s.contains("macos_proc_args_helper_sleep"))
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        let _ = child.kill();
        let _ = child.wait();

        let args = last.expect("macos_proc_args returned None for large-env process");
        assert!(
            args.contains("macos_proc_args_helper_sleep") && args.contains("--exact"),
            "unexpected args: {args:?}"
        );
        assert!(
            !args.contains("FAKEVAR_"),
            "leaked environment variable into args: {args:?}"
        );
    }

    #[test]
    fn processes_of_panes_are_looked_at_again_when_they_have_to() {
        let _alone = ASKS_FOR_PANES.lock().unwrap_or_else(|e| e.into_inner());
        let me = std::process::id();
        let parent = identity(me).unwrap().ppid;
        let ask =
            |roots: &[u32]| ProcessSnapshot::of_panes(roots, Duration::from_secs(10)).unwrap();
        ProcessSnapshot::invalidate_cache();
        let a = ask(&[me]);
        assert!(Arc::ptr_eq(&a, &ask(&[me])));
        assert!(Arc::ptr_eq(&a, &ask(&[])), "it has all that is asked for");
        ProcessSnapshot::invalidate_cache();
        let b = ask(&[me]);
        assert!(!Arc::ptr_eq(&a, &b));
        // It was passed over as part of no pane, and now it is the program of one.
        let c = ask(&[me, parent]);
        assert!(c.get(parent).is_some() && c.get(me).is_some());
        assert!(Arc::ptr_eq(&c, &ask(&[me])));
    }

    /// There is one look for all, and so for all tests.
    static ASKS_FOR_PANES: Mutex<()> = Mutex::new(());

    #[cfg(target_os = "linux")]
    #[test]
    fn panes_look_the_same_without_reading_the_processes_of_others() {
        use std::io::Write as _;
        let _alone = ASKS_FOR_PANES.lock().unwrap_or_else(|e| e.into_inner());
        let pty = portable_pty::native_pty_system()
            .openpty(crate::layout::size(80, 24).unwrap())
            .unwrap();
        let mut stranger = Command::new("/bin/sleep").arg("43").spawn().unwrap();
        // One in another session, one that has lost its parent, and then more on request.
        let mut cmd = portable_pty::CommandBuilder::new("/bin/bash");
        cmd.args([
            "-c",
            "setsid sleep 41 & (sleep 42 &); while read x; do $x & done",
        ]);
        let mut child = pty.slave.spawn_command(cmd).unwrap();
        let pid = child.process_id().unwrap();
        let mut writer = pty.master.take_writer().unwrap();
        let look = |all: &ProcessSnapshot| {
            let tty = all.get(pid).map(|p| p.tty.clone()).unwrap_or_default();
            let mut args: Vec<_> = (all.pane_processes(pid, &tty).into_iter())
                .map(|p| (p.pid, p.ppid, p.args))
                .collect();
            args.sort();
            args
        };
        let ask = || ProcessSnapshot::of_panes(&[pid], Duration::ZERO).unwrap();
        let wait = |sleeps: &[&str]| {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let (ours, all) = (look(&ask()), look(&ProcessSnapshot::capture().unwrap()));
                let has = |name: &&str| ours.iter().any(|(.., args)| args == name);
                if ours == all && ours.len() == sleeps.len() + 1 && sleeps.iter().all(has) {
                    return;
                }
                assert!(Instant::now() < deadline, "{ours:?} {all:?}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        let first = ["sleep 41", "sleep 42"];
        wait(&first);
        let others = || OF_PANES.lock().unwrap().as_ref().unwrap().others.clone();
        let (known, me) = (others(), std::process::id());
        for other in [1, me, stranger.id()] {
            assert!(known.contains_key(&other) && ask().get(other).is_none());
        }
        assert!(!known.contains_key(&pid));
        // What begins later shows in the next look.
        writer.write_all(b"sleep 44\n").unwrap();
        wait(&[first[0], first[1], "sleep 44"]);
        // The same number for another process: it is looked at, and then known by its own.
        let is = known[&stranger.id()];
        let set = |inode| {
            let mut kept = OF_PANES.lock().unwrap();
            let others = &mut kept.as_mut().unwrap().others;
            others.insert(stranger.id(), inode);
        };
        set(is + 1);
        ask();
        assert_eq!(others()[&stranger.id()], is);
        // One that has ended is forgotten.
        stranger.kill().unwrap();
        stranger.wait().unwrap();
        ask();
        assert!(!others().contains_key(&stranger.id()));
        // One that was taken for another by mistake is not missing for long.
        let (lost, ..) = (look(&ask()).into_iter())
            .find(|p| p.2 == first[1])
            .unwrap();
        let inode = std::fs::metadata(format!("/proc/{lost}")).unwrap();
        let inode = std::os::unix::fs::MetadataExt::ino(&inode);
        let mistake = |age| {
            let mut kept = OF_PANES.lock().unwrap();
            let kept = kept.as_mut().unwrap();
            kept.others.insert(lost, inode);
            kept.others_since = Instant::now().checked_sub(age);
        };
        mistake(Duration::ZERO);
        assert!(ask().get(lost).is_none());
        mistake(RECHECK_OTHERS);
        assert!(ask().get(lost).is_some());
        // While the shell runs it can be told which are its own.
        for (pid, _, args) in look(&ProcessSnapshot::capture().unwrap()) {
            if args.starts_with("sleep 4") {
                // SAFETY: these are children of the shell of this test.
                unsafe { libc::kill(pid as i32, libc::SIGKILL) };
            }
        }
        child.kill().unwrap();
        drop(pty);
        child.wait().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_process_is_of_a_pane_as_long_as_it_is_not_clear() {
        let row = |ppid| ProcessInfo {
            ppid,
            ..parse_row(9, b"9 (x) S 1 9 9 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 5")
                .unwrap()
                .1
        };
        // Numbers that no process has.
        let n = |i: u32| 0x4000_0000 + i;
        let rows = [
            (1, 0),
            (n(2), 1),
            (n(3), n(2)),
            (n(4), n(9)),
            (n(5), n(6)),
            (n(6), n(5)),
        ];
        let snapshot = ProcessSnapshot {
            by_pid: rows.map(|(pid, ppid)| (pid, row(ppid))).into(),
            ..Default::default()
        };
        let known = Others::from([(n(9), 1)]);
        let is = |pid, roots: &[u32], known| {
            snapshot.may_be_of(pid, &roots.iter().copied().collect(), known)
        };
        let none = Others::new();
        assert!(is(n(3), &[n(2)], &none));
        assert!(!is(n(3), &[n(4)], &none));
        assert!(is(n(4), &[n(2)], &none), "its parent is missing");
        assert!(!is(n(4), &[n(2)], &known));
        assert!(is(n(5), &[n(2)], &none), "they are parents of each other");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_time_of_the_boot_is_that_of_the_kernel() {
        let stat = std::fs::read_to_string("/proc/stat").unwrap();
        let line = format!("btime {}", boot_time().unwrap());
        assert!(stat.lines().any(|l| l == line));
    }

    #[test]
    fn read_process_env_keys_filters_strictly_on_procfs_and_procargs2() {
        let dir = tempfile::tempdir().unwrap();
        let proc_dir = dir.path().join("4242");
        std::fs::create_dir_all(&proc_dir).unwrap();
        std::fs::write(
            proc_dir.join("environ"),
            b"HOME=/home/u\0CLAUDE_CONFIG_DIR=/home/u/.claude-work\0ANTHROPIC_API_KEY=secret\0",
        )
        .unwrap();
        let got =
            read_process_env_keys_from_root(4242, &["CLAUDE_CONFIG_DIR", "HOME"], Some(dir.path()))
                .unwrap();
        assert_eq!(
            got,
            BTreeMap::from([
                ("CLAUDE_CONFIG_DIR".into(), "/home/u/.claude-work".into()),
                ("HOME".into(), "/home/u".into()),
            ])
        );
        assert!(!got.contains_key("ANTHROPIC_API_KEY"));
        assert!(read_process_env_keys_from_root(1, &["HOME"], Some(dir.path())).is_none());
        assert!(read_process_env_keys_from_root(9999, &["HOME"], Some(dir.path())).is_none());

        let mut raw = Vec::new();
        raw.extend_from_slice(&2i32.to_ne_bytes());
        raw.extend_from_slice(b"/usr/local/bin/claude\0\0\0");
        raw.extend_from_slice(b"claude\0--resume\0\0");
        raw.extend_from_slice(b"HOME=/Users/u\0CLAUDE_CONFIG_DIR=/Users/u/my claude\0SECRET=nope\0\0executable_path=/usr/local/bin/claude\0");
        let parsed = parse_procargs2_env(&raw, &["CLAUDE_CONFIG_DIR", "HOME"]).unwrap();
        assert_eq!(
            parsed,
            BTreeMap::from([
                ("CLAUDE_CONFIG_DIR".into(), "/Users/u/my claude".into()),
                ("HOME".into(), "/Users/u".into()),
            ])
        );
        assert!(!parsed.contains_key("SECRET"));
    }
}
