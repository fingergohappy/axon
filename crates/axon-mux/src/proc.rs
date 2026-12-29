//! Process discovery for pane inspection. Never use a ps row as an identity
//! when sending a signal. Its PID can already refer to a different process.

use serde::{Deserialize, Serialize};
#[cfg(any(target_os = "linux", test))]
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

/// When the process was started, by the wall clock.
pub fn started_at(pid: u32) -> Option<std::time::SystemTime> {
    let start = read_start_time(pid)?;
    #[cfg(target_os = "linux")]
    let since_epoch = {
        let stat = std::fs::read_to_string("/proc/stat").ok()?;
        let boot: u64 = stat
            .lines()
            .find_map(|l| l.strip_prefix("btime "))?
            .trim()
            .parse()
            .ok()?;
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

/// Whether a process with this name can be this program. The system cuts long
/// names, and it does not tell every one.
fn may_run(comm: &str, program: &std::ffi::OsStr) -> bool {
    use std::os::unix::ffi::OsStrExt;
    program.as_bytes().starts_with(comm.as_bytes())
}

/// Whether there is a shim that may belong to one of these panes, although their
/// programs are gone. `live` are the programs of the panes that answer.
pub(crate) fn has_ending_shim(
    program: &std::ffi::OsStr,
    instances: &[String],
    live: &[u32],
) -> io::Result<bool> {
    let all = ProcessSnapshot::capture()?;
    let is_shim = |info: &ProcessInfo| {
        let is_it = |argv: Vec<String>| {
            argv.len() == 2
                && argv[1] == "shim"
                && std::path::Path::new(&argv[0]).file_name() == Some(program)
        };
        // Asking every process for its command line takes long on a Mac.
        may_run(&info.comm, program)
            && !info.stat.starts_with('Z')
            && argv(info.pid).is_some_and(is_it)
    };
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
    Ok(all.by_pid.values().any(|info| {
        let programs = || all.children.get(&info.pid).into_iter().flatten();
        is_shim(info) && !programs().any(is_of_another)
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
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    parse_stat(&stat)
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

/// What `ps` shows of a process, if this is its terminal.
#[cfg(target_os = "linux")]
fn parse_row(pid: u32, stat: &[u8], tty: u64) -> Option<ProcessInfo> {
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
    if libc::makedev(major, minor) != tty {
        return None;
    }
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
    Some(ProcessInfo {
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
    })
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
/// Without a device database `devname_r` walks `/dev` on each call and stats
/// nodes until one matches. One walk per snapshot serves all its processes.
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
    while parts.last().is_some_and(String::is_empty) {
        parts.pop();
    }
    (!parts.is_empty()).then_some(parts)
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
    let device_names = macos_device_names();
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
            let tty = device_names
                .get(&info.e_tdev)
                .cloned()
                .unwrap_or_else(|| "??".into());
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
                match macos_proc_argv(pid) {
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
    Ok(snapshot)
}

type CachedSnapshot = (Instant, Arc<ProcessSnapshot>);

static SNAPSHOT_CACHE: OnceLock<Mutex<Option<CachedSnapshot>>> = OnceLock::new();

fn snapshot_cache() -> &'static Mutex<Option<CachedSnapshot>> {
    SNAPSHOT_CACHE.get_or_init(|| Mutex::new(None))
}

impl ProcessSnapshot {
    /// Singleflight + short-TTL cached snapshot for periodic/topology reads.
    /// Prevents concurrent callers from piling up OS process scans.
    pub fn capture_cached(max_age: Duration) -> io::Result<Arc<Self>> {
        let mut guard = snapshot_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some((captured_at, cached)) = guard.as_ref()
            && captured_at.elapsed() <= max_age
        {
            return Ok(Arc::clone(cached));
        }
        let fresh = Arc::new(Self::capture()?);
        *guard = Some((Instant::now(), Arc::clone(&fresh)));
        Ok(fresh)
    }

    /// Clear the cached snapshot so the next caller observes newly spawned panes.
    pub fn invalidate_cache() {
        let mut guard = snapshot_cache().lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
    }

    pub fn capture() -> io::Result<Self> {
        #[cfg(target_os = "macos")]
        {
            capture_macos()
        }
        #[cfg(target_os = "linux")]
        {
            let args = ["-eww", "-o", "pid=,ppid=,pgid=,stat=,tty=,comm=,args="];
            Self::capture_args(&args)
        }
    }

    #[cfg(target_os = "linux")]
    pub fn capture_tty(tty: &str) -> io::Result<Self> {
        let short = safe_tty_arg(tty)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid tty"))?;
        let args = [
            "-ww",
            "-t",
            short,
            "-o",
            "pid=,ppid=,pgid=,stat=,tty=,comm=,args=",
        ];
        Self::capture_args(&args)
    }

    /// The processes of the session of `root` on its terminal, which belongs to
    /// one session only. `ps -t` finds the same ones, but reads all about every
    /// process of the system first. None if the root is not what it should be.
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
            let stat = std::fs::read(format!("/proc/{pid}/stat"));
            let Some(mut info) = stat.ok().and_then(|stat| parse_row(pid, &stat, tty)) else {
                continue;
            };
            info.tty = short.to_owned();
            info.argv = linux_proc_argv(pid).unwrap_or_default();
            info.args = match info.argv.is_empty() {
                true => format!("[{}]", info.comm),
                false => info.argv.join(" ").replace(char::is_control, "?"),
            };
            snapshot.children.entry(info.ppid).or_default().push(pid);
            snapshot.by_pid.insert(pid, info);
        }
        snapshot.by_pid.contains_key(&root).then_some(snapshot)
    }

    #[cfg(target_os = "linux")]
    fn capture_args(args: &[&str]) -> io::Result<Self> {
        let output = Command::new("/bin/ps")
            .args(args)
            .env_clear()
            .env("LC_ALL", "C")
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "ps failed with {}",
                output.status
            )));
        }
        Self::parse(&String::from_utf8_lossy(&output.stdout))
    }

    #[cfg(any(target_os = "linux", test))]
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
            if row.argv.is_empty()
                && !row.stat.starts_with('Z')
                && let Some(parts) = linux_proc_argv(row.pid)
            {
                if row.args.is_empty() {
                    row.args = parts.join(" ");
                }
                row.argv = parts;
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
    if let Some(short) = safe_tty_arg(tty) {
        if let Some(snapshot) = ProcessSnapshot::capture_session(root_pid, short) {
            return Ok(snapshot.pane_processes(root_pid, tty));
        }
        if let Ok(snapshot) = ProcessSnapshot::capture_tty(short) {
            let rows = snapshot.pane_processes(root_pid, tty);
            if !rows.is_empty() {
                return Ok(rows);
            }
        }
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
            "set -m; sleep 41 & nice sleep 42 & (sleep 43 &); setsid sleep 44 &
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
            theirs = ProcessSnapshot::capture_tty(short).map_or(Vec::new(), rows);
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
    fn capture_cached_reuses_snapshot_until_invalidated() {
        ProcessSnapshot::invalidate_cache();
        let a = ProcessSnapshot::capture_cached(Duration::from_secs(10)).unwrap();
        let b = ProcessSnapshot::capture_cached(Duration::from_secs(10)).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        ProcessSnapshot::invalidate_cache();
        let c = ProcessSnapshot::capture_cached(Duration::from_secs(10)).unwrap();
        assert!(!Arc::ptr_eq(&a, &c));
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

    #[test]
    fn only_a_name_that_cannot_be_the_program_is_passed_over() {
        let may = |comm| may_run(comm, "axon-of-tomorrow-morning".as_ref());
        assert!(may("axon-of-tomorrow-morning"));
        assert!(may("axon-of-tomorro"), "Linux keeps 15 bytes");
        assert!(may(""), "a Mac may not tell");
        assert!(!may("bash") && !may("axon-of-tomorrow-morning-2"));
    }
}
