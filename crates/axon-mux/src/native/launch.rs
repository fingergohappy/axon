use crate::{Result, ShimConfig, wire::reject};
use axon_proto::v2::ShimHandshake;
use std::{io, path::Path, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
};

fn scan_limit(open_max: libc::c_long, nofile: libc::rlim_t) -> io::Result<i32> {
    if open_max < 0 {
        return Err(io::Error::other("sysconf(_SC_OPEN_MAX) unavailable"));
    }
    Ok((open_max.clamp(3, 65_536) as i32).min(nofile.clamp(3, 65_536) as i32))
}

#[cfg(target_os = "linux")]
fn cloexec_from(first: u32) -> io::Result<()> {
    // SAFETY: scalar arguments only. Do not close the exec error pipe.
    if unsafe {
        libc::syscall(
            libc::SYS_close_range,
            first,
            u32::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn prepare_fds(cmd: &mut Command) -> io::Result<()> {
    // Probe an impossible descriptor so modern Linux skips the fallback scan.
    #[cfg(target_os = "linux")]
    if cloexec_from(u32::MAX).is_ok() {
        // SAFETY: only a raw syscall and errno handling after fork.
        unsafe { cmd.pre_exec(|| cloexec_from(3)) };
        return Ok(());
    }

    let mut limits = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: limits points to a writable rlimit. Query both limits before fork.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let limit = scan_limit(
        unsafe { libc::sysconf(libc::_SC_OPEN_MAX) },
        limits.rlim_cur,
    )?;
    prepare_fallback(cmd, limit)
}

fn prepare_fallback(cmd: &mut Command, limit: i32) -> io::Result<()> {
    // Include inherited descriptors above the cap or a subsequently lowered
    // soft limit without iterating up to a potentially enormous OPEN_MAX.
    let mut high = Vec::new();
    #[cfg(target_os = "linux")]
    let dir = "/proc/self/fd";
    #[cfg(target_os = "macos")]
    let dir = "/dev/fd";
    for entry in std::fs::read_dir(dir)? {
        if let Ok(fd) = entry?.file_name().to_string_lossy().parse::<i32>()
            && fd >= limit
        {
            high.push(fd);
        }
    }
    // SAFETY: no allocation after fork. All descriptors except stdio should
    // close on successful exec, including the library's exec error pipe.
    unsafe {
        cmd.pre_exec(move || {
            for fd in (3..limit).chain(high.iter().copied()) {
                libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }
            Ok(())
        });
    }
    Ok(())
}

pub(super) async fn launch(program: &Path, config: ShimConfig) -> Result<ShimHandshake> {
    let config = serde_json::to_vec(&config)?;
    let mut cmd = Command::new(program);
    cmd.arg("shim")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // SAFETY: only async-signal-safe calls between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    prepare_fds(&mut cmd)?;
    startup(cmd.spawn()?, &config).await
}

async fn startup(mut child: Child, config: &[u8]) -> Result<ShimHandshake> {
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    // Transfer ownership before the first await. Cancellation closes the
    // startup pipes, while a running shim survives and is eventually reaped.
    tokio::spawn(async move {
        let _ = child.wait().await;
    });
    input.write_all(config).await?;
    drop(input);
    let mut line = String::new();
    if BufReader::new(output).read_line(&mut line).await? == 0 {
        return reject("shim failed before startup handshake");
    }
    match serde_json::from_str::<ShimHandshake>(&line) {
        Ok(hello) => Ok(hello),
        Err(err) => {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&line)
                && let Some(msg) = val.get("shimError").and_then(serde_json::Value::as_str)
            {
                return Err(crate::MuxError::NotStarted(msg.to_owned()));
            }
            Err(err.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_startup_leaves_the_child_running_until_reaped() {
        use std::{os::fd::OwnedFd, time::Duration};
        use tokio::{
            io::AsyncReadExt,
            time::{sleep, timeout},
        };

        // The child uses a separate socket on stderr to prove it can still
        // respond after we cancel the blocked stdout handshake.
        let (parent, child) = std::os::unix::net::UnixStream::pair().unwrap();
        parent.set_nonblocking(true).unwrap();
        let mut peer = tokio::net::UnixStream::from_std(parent).unwrap();
        let child = Command::new("/bin/sh")
            .args([
                "-c",
                r#"read -r cfg && [ "$cfg" = ready ] && ! read -r more &&
                printf R >&2 && read -r done <&2 && printf A >&2"#,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(OwnedFd::from(child)))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = startup(child, b"ready\n") => panic!("unexpected startup: {result:?}"),
                ready = peer.read_u8() => assert_eq!(ready.unwrap(), b'R'),
            }
            peer.write_all(b"exit\n").await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), b'A');
            while crate::proc::identity(pid).is_some() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn fallback_scan_limits_are_checked_before_narrowing() {
        assert!(scan_limit(-1, 1024).is_err());
        assert_eq!(scan_limit(0, 0).unwrap(), 3);
        assert_eq!(scan_limit(1024, 256).unwrap(), 256);
        assert_eq!(scan_limit(512, 1024).unwrap(), 512);
        assert_eq!(
            scan_limit(libc::c_long::MAX, libc::RLIM_INFINITY).unwrap(),
            65_536
        );
    }

    #[tokio::test]
    async fn fallback_marks_inherited_fds_above_the_scan_limit() {
        use std::os::fd::AsRawFd;

        let file = std::fs::File::open("/dev/null").unwrap();
        let fd = file.as_raw_fd();
        assert!(fd >= 3);
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", &format!("test ! -e /dev/fd/{fd}")]);
        // SAFETY: clear CLOEXEC only in this child, before the launcher's
        // hook. The parent retains ownership of the file until spawn.
        unsafe {
            cmd.pre_exec(move || {
                if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        prepare_fallback(&mut cmd, 3).unwrap();
        assert!(cmd.status().await.unwrap().success());
    }
}
