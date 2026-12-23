//! Synchronous pane shutdown. The caller owns waitpid for the PTY child.
//! Run outside the PTY pump so output can drain during the TERM grace period.

use crate::proc::{self, ProcessSnapshot, identity, in_session};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    io, thread,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReapReport {
    pub partial: bool,
    /// PIDs still present or whose identity could not be confirmed.
    pub remaining: Vec<u32>,
    pub issues: Vec<String>,
    /// Raw waitpid result, including termination by signal, if we reaped root.
    pub root_wait_status: Option<i32>,
}

impl ReapReport {
    fn unresolved(&mut self, pid: u32, reason: impl std::fmt::Display) {
        self.partial = true;
        self.remaining.push(pid);
        self.issues.push(format!("pid {pid}: {reason}"));
    }
}

#[derive(Clone, Copy)]
struct Target {
    pid: u32,
    start: u64,
}

impl Target {
    fn matches(self) -> bool {
        proc::read_start_time(self.pid) == Some(self.start)
    }

    fn running(self) -> bool {
        identity(self.pid).is_some_and(|p| p.start == self.start && !p.zombie)
    }

    fn signal(self, sig: i32, report: &mut ReapReport) {
        if self.running()
            && let Err(err) = self.send(sig)
            && err.raw_os_error() != Some(libc::ESRCH)
        {
            report.partial = true;
            report
                .issues
                .push(format!("pid {}: signal {sig}: {err}", self.pid));
        }
    }

    #[cfg(target_os = "linux")]
    fn send(self, sig: i32) -> io::Result<()> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        // SAFETY: pidfd_open returns an owned fd on success. Check start time
        // *after* pinning the task, so PID reuse cannot redirect the signal.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, self.pid, 0u32) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
        if self.matches()
            && unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    fd.as_raw_fd(),
                    sig,
                    std::ptr::null::<libc::siginfo_t>(),
                    0u32,
                )
            } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn send(self, sig: i32) -> io::Result<()> {
        // Darwin has no pidfd. Check the microsecond stamp immediately before kill.
        if self.matches() && unsafe { libc::kill(self.pid as i32, sig) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn finished(self, root: Target, report: &mut ReapReport) -> bool {
        if proc::read_start_time(self.pid).is_some_and(|stamp| stamp != self.start) {
            report.unresolved(self.pid, "PID reused");
            return true;
        }
        let mut status = 0;
        // SAFETY: only wait for a specific validated PID. Linux shim may
        // also adopt grandchildren via PR_SET_CHILD_SUBREAPER.
        if unsafe { libc::waitpid(self.pid as i32, &mut status, libc::WNOHANG) } > 0 {
            if self.pid == root.pid {
                report.root_wait_status = Some(status);
            }
            return true;
        }
        gone(self.pid)
    }
}

fn gone(pid: u32) -> bool {
    // A permission error is not proof that the process no longer exists.
    (unsafe { libc::kill(pid as i32, 0) } < 0)
        && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

fn collect(root: Target, tty: &str, victims: &mut Vec<Target>, report: &mut ReapReport) -> bool {
    let snapshot = match ProcessSnapshot::capture() {
        Ok(snap) => snap,
        Err(e) => {
            report.unresolved(root.pid, e);
            return false;
        }
    };
    let ancestors = snapshot.ancestors(std::process::id());
    let complete = ancestors
        .last()
        .is_some_and(|&pid| pid == 1 || snapshot.get(pid).is_some_and(|p| p.ppid == 0));
    if !complete || ancestors.contains(&root.pid) {
        report.unresolved(root.pid, "protected root or incomplete ancestry");
        return false;
    }
    let rows = snapshot.pane(root.pid, tty);
    if rows.is_empty() || !root.matches() {
        report.unresolved(root.pid, "root identity changed during scan");
        return false;
    }

    // Verify live parent links in BFS order. A PID recycled between ps and
    // reading the kernel record must not pull an unrelated subtree into scope.
    let mut confirmed = HashMap::new();
    let known: HashMap<_, _> = victims.iter().map(|t| (t.pid, t.start)).collect();
    for p in rows {
        if p.pid <= 1 || ancestors.contains(&p.pid) {
            report.unresolved(p.pid, "protected process");
            continue;
        }
        let Some(info) = identity(p.pid) else {
            if !gone(p.pid) {
                report.unresolved(p.pid, "no start stamp");
            }
            continue;
        };
        if known.get(&p.pid).is_some_and(|&start| start != info.start) {
            report.unresolved(p.pid, "PID reused during scan");
            continue;
        }
        let verified_parent = info.ppid == p.ppid
            && confirmed
                .get(&p.ppid)
                .is_some_and(|&stamp| proc::read_start_time(p.ppid) == Some(stamp));
        if p.pid != root.pid && !verified_parent && !in_session(p.pid, root.pid) {
            report.unresolved(p.pid, "parent changed during scan");
            continue;
        }
        confirmed.insert(p.pid, info.start);
        if !known.contains_key(&p.pid) {
            victims.push(Target {
                pid: p.pid,
                start: info.start,
            });
        }
    }
    if confirmed.get(&root.pid) != Some(&root.start) || !root.matches() {
        report.unresolved(root.pid, "root identity changed during scan");
        return false;
    }
    true
}

/// Shut down a verified tree. A private PTY session leader remains unreaped
/// through the escalation scan to keep its PID and process group reserved.
pub fn reap_process_tree(
    root_pid: u32,
    root_start_time: u64,
    tty: &str,
    grace: Duration,
) -> ReapReport {
    let mut report = ReapReport::default();
    let root = Target {
        pid: root_pid,
        start: root_start_time,
    };
    if !root.matches() {
        report.unresolved(root_pid, "missing or mismatched root start stamp");
        return report;
    }
    let mut victims = Vec::new();
    if !collect(root, tty, &mut victims, &mut report) {
        return report;
    }

    // Only a session created by our own unreaped child can safely receive
    // killpg. Inherited/shared groups are always handled member by member.
    let private = in_session(root_pid, root_pid)
        && identity(root_pid).is_some_and(|p| {
            p.start == root.start && p.ppid == std::process::id() && p.pgid == root_pid
        });
    let group_sent = private && unsafe { libc::killpg(root_pid as i32, libc::SIGTERM) } == 0;
    for t in victims.iter().rev() {
        if !group_sent || identity(t.pid).is_none_or(|p| p.pgid != root_pid) {
            t.signal(libc::SIGTERM, &mut report);
        }
    }

    let begin = Instant::now();
    let poll = Duration::from_millis(10);
    while begin.elapsed() < grace && victims.iter().any(|t| t.running()) {
        thread::sleep(poll.min(grace.saturating_sub(begin.elapsed())));
    }

    // Include late forks from TERM handlers, but never refresh a saved stamp.
    if root.matches() {
        collect(root, tty, &mut victims, &mut report);
    }
    for t in victims.iter().rev() {
        t.signal(libc::SIGKILL, &mut report);
    }
    let begin = Instant::now();
    loop {
        victims.retain(|t| !t.finished(root, &mut report));
        if victims.is_empty() || begin.elapsed() >= Duration::from_secs(1) {
            break;
        }
        thread::sleep(poll);
    }
    for t in victims {
        report.unresolved(t.pid, "still present after shutdown");
    }
    report.remaining.sort_unstable();
    report.remaining.dedup();
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{BufRead, BufReader},
        os::unix::process::{CommandExt, ExitStatusExt},
        process::{Child, Command, ExitStatus, Stdio},
    };

    struct Session(Child);
    impl Session {
        fn spawn(script: &str) -> Self {
            let mut cmd = Command::new("/bin/sh");
            cmd.args(["-c", script])
                .stdin(Stdio::null())
                .stdout(Stdio::piped());
            // SAFETY: setsid is async-signal-safe, with no shared state.
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setsid() < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(())
                    }
                });
            }
            Self(cmd.spawn().unwrap())
        }

        fn ready(&mut self) -> String {
            BufReader::new(self.0.stdout.take().unwrap())
                .lines()
                .next()
                .unwrap()
                .unwrap()
        }
    }

    impl Drop for Session {
        fn drop(&mut self) {
            if let Ok(None) = self.0.try_wait() {
                let pid = self.0.id() as i32;
                // Only target a private group that we created for this test.
                if unsafe { libc::getpgid(pid) } == pid {
                    unsafe { libc::killpg(pid, libc::SIGKILL) };
                } else {
                    let _ = self.0.kill();
                }
                let _ = self.0.wait();
            }
        }
    }

    #[test]
    fn invalid_and_protected_pids_are_rejected_before_any_signals() {
        for pid in [0, 1, u32::MAX] {
            let report = reap_process_tree(pid, 0, "", Duration::ZERO);
            assert!(report.partial);
            assert_eq!(report.remaining, [pid]);
        }
        // Exercise only discovery on live ancestors, never the signaling phase.
        let me = std::process::id();
        for pid in [me, identity(me).unwrap().ppid] {
            let Some(start) = proc::read_start_time(pid) else {
                continue;
            };
            let mut victims = Vec::new();
            let mut report = ReapReport::default();
            assert!(!collect(
                Target { pid, start },
                "",
                &mut victims,
                &mut report
            ));
            assert!(victims.is_empty() && report.partial);
        }
    }

    #[test]
    fn shared_group_leader_does_not_authorize_signaling_its_sibling() {
        let spawn = |pgid| {
            Session(
                Command::new("/bin/sleep")
                    .arg("30")
                    .process_group(pgid)
                    .spawn()
                    .unwrap(),
            )
        };
        let leader = spawn(0);
        let pid = leader.0.id();
        let mut other = spawn(pid as i32);
        assert_eq!(identity(other.0.id()).unwrap().pgid, pid);
        let stamp = proc::read_start_time(pid).unwrap();
        let report = reap_process_tree(pid, stamp, "", Duration::from_millis(300));
        assert!(!report.partial, "{report:?}");
        assert_eq!(
            ExitStatus::from_raw(report.root_wait_status.unwrap()).signal(),
            Some(libc::SIGTERM)
        );
        assert!(other.0.try_wait().unwrap().is_none());
        other.0.kill().unwrap();
        other.0.wait().unwrap();
    }

    #[test]
    fn stale_stamp_blocks_term_and_escalation_and_preserves_real_exit() {
        let mut session = Session::spawn("trap 'exit 17' TERM; echo ready; while :; do :; done");
        assert_eq!(session.ready(), "ready");
        let pid = session.0.id();
        let start = proc::read_start_time(pid).unwrap();
        let report = reap_process_tree(pid, start + 1, "", Duration::ZERO);
        assert!(report.partial && !report.issues.is_empty());
        assert_eq!(report.remaining, [pid]);
        Target {
            pid,
            start: start + 1,
        }
        .signal(libc::SIGKILL, &mut ReapReport::default());
        assert_eq!(proc::read_start_time(pid), Some(start));
        let report = reap_process_tree(pid, start, "", Duration::from_millis(500));
        assert!(!report.partial, "{report:?}");
        let status = ExitStatus::from_raw(report.root_wait_status.unwrap());
        assert_eq!(status.code(), Some(17));
        assert!(gone(pid));
    }

    #[test]
    fn term_resistant_tree_is_killed_and_waited() {
        // Exercise adoption exactly as in a shim. Keep the subreaper flag
        // confined to this test subprocess, including under parallel cargo test.
        #[cfg(target_os = "linux")]
        {
            const FIXTURE: &str = "AXON_TEST_SUBREAPER";
            if std::env::var_os(FIXTURE).is_none() {
                let run = Command::new(std::env::current_exe().unwrap())
                    .env(FIXTURE, "1")
                    .args([
                        "--exact",
                        "reap::tests::term_resistant_tree_is_killed_and_waited",
                    ])
                    .output()
                    .unwrap();
                assert!(run.status.success(), "{run:?}");
                assert!(String::from_utf8_lossy(&run.stdout).contains("1 passed"));
                return;
            }
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
        }
        let mut session = Session::spawn("trap '' TERM HUP; sleep 30 & echo $!; wait");
        let grandchild = session.ready().parse::<u32>().unwrap();
        let pid = session.0.id();
        let tree = proc::inspect_pane_processes(pid, "").unwrap();
        assert!(tree.iter().any(|p| p.pid == grandchild && p.ppid == pid));
        let start = proc::read_start_time(pid).unwrap();
        let grace = Duration::from_millis(40);
        let begin = Instant::now();
        let report = reap_process_tree(pid, start, "", grace);
        assert!(!report.partial && report.remaining.is_empty(), "{report:?}");
        assert!(begin.elapsed() >= grace);
        let status = ExitStatus::from_raw(report.root_wait_status.unwrap());
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert!(gone(pid) && gone(grandchild));
    }
}
