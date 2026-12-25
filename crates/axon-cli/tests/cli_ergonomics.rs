//! End-to-end tests for CLI ergonomics, remote creation and global search.
//! Runs on isolated temp directories, ephemeral loopback ports, and self-signed TLS.
use axon_proto::{
    address::PaneKey,
    layout::{SplitAxis, SplitTree},
    topology::{HistorySessionsResponse, SearchHitKind, SearchResponse, TopologyResponse},
};
use rcgen::generate_simple_self_signed;
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{DirBuilderExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle, sleep},
    time::{Duration, Instant},
};

const AXON: &str = env!("CARGO_BIN_EXE_axon");
const TOKEN: &str = "cli-ergo-bearer-secret";
const SECRET: &str = "cli-ergo-cluster-secret";
const WAIT: Duration = Duration::from_secs(15);

struct Daemon {
    id: &'static str,
    addr: SocketAddr,
    dir: PathBuf,
    #[cfg(feature = "quic")]
    quic_addr: Option<SocketAddr>,
    ca_file: PathBuf,
    child: Option<Child>,
}

impl Daemon {
    fn start_node(
        root: &Path,
        id: &'static str,
        addr: SocketAddr,
        quic_port: Option<u16>,
        peers_toml: &str,
        tls: (&Path, &Path),
    ) -> Self {
        let (cert_path, key_path) = tls;
        let dir = root.join(id);
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        fs::write(dir.join("peers.toml"), peers_toml).unwrap();
        let quic_line = match quic_port {
            Some(p) => format!("quic_listen = \"127.0.0.1:{p}\"\n"),
            None => String::new(),
        };
        let cfg = format!(
            "node_id = \"{id}\"\n\
listen = \"{addr}\"\n\
{quic_line}\
auth_token = \"{TOKEN}\"\n\
cluster_secret = \"{SECRET}\"\n\
tls_cert = \"{}\"\n\
tls_key = \"{}\"\n\
allowed_workspaces = [\"{}\"]\n\
db_path = \"{}/axon.db\"\n\
unix_socket = \"{}/axon.sock\"\n",
            cert_path.display(),
            key_path.display(),
            dir.display(),
            dir.display(),
            dir.display(),
        );
        fs::write(dir.join("config.toml"), cfg).unwrap();
        let child = Command::new(AXON)
            .env_clear()
            .env("HOME", &dir)
            .env("PATH", "/usr/bin:/bin")
            .env("AXON_TLS_CA_FILE", cert_path)
            .args([
                "--config",
                dir.join("config.toml").to_str().unwrap(),
                "daemon",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let sock = dir.join("axon.sock");
        let node = Self {
            id,
            addr,
            dir,
            #[cfg(feature = "quic")]
            quic_addr: quic_port.map(|p| SocketAddr::from(([127, 0, 0, 1], p))),
            ca_file: cert_path.to_path_buf(),
            child: Some(child),
        };
        eventually("daemon unix socket", || sock.exists());
        node
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new(AXON);
        c.env_clear()
            .env("HOME", &self.dir)
            .env("PATH", "/usr/bin:/bin")
            .env("AXON_TLS_CA_FILE", &self.ca_file)
            .args(["--config", self.dir.join("config.toml").to_str().unwrap()]);
        c
    }

    fn cli(&self, args: &[&str]) -> String {
        let out = self.cmd().args(args).output().unwrap();
        assert!(out.status.success(), "{} {args:?}: {out:?}", self.id);
        String::from_utf8(out.stdout).unwrap()
    }

    fn stop(&mut self) {
        if let Some(mut c) = self.child.take() {
            unsafe {
                let _ = libc::kill(c.id() as i32, libc::SIGTERM);
            }
            let deadline = Instant::now() + WAIT;
            while Instant::now() < deadline {
                if c.try_wait().unwrap().is_some() {
                    return;
                }
                sleep(Duration::from_millis(20));
            }
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn restart(&mut self) {
        self.stop();
        let sock = self.dir.join("axon.sock");
        let _ = fs::remove_file(&sock);
        let child = Command::new(AXON)
            .env_clear()
            .env("HOME", &self.dir)
            .env("PATH", "/usr/bin:/bin")
            .env("AXON_TLS_CA_FILE", &self.ca_file)
            .args([
                "--config",
                self.dir.join("config.toml").to_str().unwrap(),
                "daemon",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        self.child = Some(child);
        eventually("restarted daemon unix socket", || sock.exists());
        eventually("restarted daemon ready", || {
            self.cmd()
                .args(["tree", "--json"])
                .output()
                .is_ok_and(|o| o.status.success())
        });
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop();
    }
}

fn eventually(label: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        sleep(Duration::from_millis(25));
    }
    panic!("timed out waiting for {label}");
}

/// Not one that the system chooses: it could give the same to somebody else
/// before the daemon takes it. Asks by connecting, because a process that
/// another test starts at that moment can inherit a listener and keep the port.
fn free_tcp() -> SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    loop {
        let n = std::process::id() * 100 + NEXT.fetch_add(1, Ordering::Relaxed);
        let addr = SocketAddr::from(([127, 0, 0, 1], 20_000 + (n % 12_000) as u16));
        if TcpStream::connect(addr).is_err() {
            return addr;
        }
    }
}

#[cfg(feature = "quic")]
fn free_udp_port() -> u16 {
    free_tcp().port()
}

fn open_pty() -> (fs::File, fs::File) {
    let (mut master, mut slave) = (-1, -1);
    // SAFETY: openpty initializes both descriptors.
    unsafe {
        let null = std::ptr::null_mut();
        assert_eq!(
            libc::openpty(&mut master, &mut slave, null, null.cast(), null.cast()),
            0
        );
        // openpty need not set CLOEXEC. An inherited master would suppress
        // the hangup when the test closes its copy.
        let master = fs::File::from_raw_fd(master);
        let slave = fs::File::from_raw_fd(slave);
        for fd in [master.as_raw_fd(), slave.as_raw_fd()] {
            let flags = libc::fcntl(fd, libc::F_GETFD);
            assert_ne!(flags, -1);
            assert_eq!(libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC), 0);
        }
        (master, slave)
    }
}

fn expect_pty<F: AsRawFd + Read>(master: &mut F, needle: &str) -> String {
    let mut output = Vec::new();
    eventually(needle, || {
        let mut p = libc::pollfd {
            fd: master.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd for borrowed master fd.
        if unsafe { libc::poll(&mut p, 1, 20) } > 0 {
            let mut buf = [0; 4096];
            if let Ok(n) = master.read(&mut buf)
                && n > 0
            {
                output.extend_from_slice(&buf[..n]);
            }
        }
        String::from_utf8_lossy(&output).contains(needle)
    });
    String::from_utf8_lossy(&output).into_owned()
}

struct Attached {
    child: Child,
    master: fs::File,
    err_buf: Arc<Mutex<Vec<u8>>>,
    err_reader: Option<JoinHandle<()>>,
}

impl Attached {
    fn start(cmd: &mut Command) -> Self {
        let (master, slave) = open_pty();
        let (mut err_master, err_slave) = open_pty();
        let child = cmd
            .stdin(slave.try_clone().unwrap())
            .stdout(slave)
            .stderr(err_slave)
            .spawn()
            .unwrap();
        let err_buf = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&err_buf);
        // Drain stderr continuously while the child runs: macOS BSD PTYs can
        // discard unread buffered bytes once the last slave descriptor closes.
        let err_reader = Some(thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match err_master.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => sink.lock().unwrap().extend_from_slice(&buf[..n]),
                }
            }
        }));
        Self {
            child,
            master,
            err_buf,
            err_reader,
        }
    }

    fn expect_stderr(&self, needle: &str) -> String {
        eventually(needle, || {
            let guard = self.err_buf.lock().unwrap();
            String::from_utf8_lossy(&guard).contains(needle)
        });
        let guard = self.err_buf.lock().unwrap();
        String::from_utf8_lossy(&guard).into_owned()
    }

    fn remaining_stderr(&mut self) -> String {
        if let Some(reader) = self.err_reader.take() {
            let _ = reader.join();
        }
        let guard = self.err_buf.lock().unwrap();
        String::from_utf8_lossy(&guard).into_owned()
    }

    fn wait(&mut self) {
        eventually("CLI clean exit", || {
            self.child.try_wait().unwrap().is_some()
        });
        assert!(
            self.child.wait().unwrap().success(),
            "{}",
            self.remaining_stderr()
        );
    }
    fn signal(&mut self, signal: i32) {
        // SAFETY: only this test's live CLI child is targeted.
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
        self.wait();
    }

    fn detach(&mut self) {
        self.master.write_all(b"\x1d").unwrap();
        self.wait();
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.err_reader.take() {
            let _ = reader.join();
        }
    }
}

fn single_daemon(root: &Path) -> Daemon {
    let cert = generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_path = root.join("cert.pem");
    let key_path = root.join("key.pem");
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();
    Daemon::start_node(root, "a", free_tcp(), None, "", (&cert_path, &key_path))
}

#[test]
fn wrap_and_shared_attach() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let a = single_daemon(root);
    let nested = a
        .cmd()
        .env("AXON_PANE_ID", "a:p-123")
        .arg("wrap")
        .output()
        .unwrap();
    assert!(!nested.status.success());
    assert!(
        String::from_utf8_lossy(&nested.stderr).contains("--force"),
        "{nested:?}"
    );

    for (flag, value) in [
        ("--window", "  "),
        ("--session", "bad\nname"),
        ("--name", &"中".repeat(129)),
    ] {
        let invalid = a
            .cmd()
            .args(["new", flag, value, "--cmd", "exit"])
            .output()
            .unwrap();
        assert!(!invalid.status.success());
        assert!(
            String::from_utf8_lossy(&invalid.stderr).contains("400"),
            "{invalid:?}"
        );
    }

    let first = a.cli(&[
        "new",
        "--session",
        "产品 dev.v2",
        "--window",
        "前端.1",
        "--name",
        "  接口 预览  ",
        "--cmd",
        "exec cat",
    ]);
    let first: PaneKey = first.trim().parse().unwrap();
    // Stand-in is the only executable on the probe PATH. Never query a real tmux server.
    let probe = root.join("tmux");
    fs::write(
        &probe,
        r#"#!/bin/sh
[ "$1 $2 $3 $4" = "display-message -p -t %12" ] || exit 1
printf '产品 dev.v2\t后端 api\t5\t2\t3\n'
"#,
    )
    .unwrap();
    fs::set_permissions(&probe, fs::Permissions::from_mode(0o700)).unwrap();
    let record = r#"stty raw -echo
printf WRAP_READY
while IFS= read -r line; do
    echo "$line" >> keys
    echo "seen-$line"
    stty size
done"#;
    let mut wrapped = Attached::start(
        a.cmd()
            .env("TMUX", "isolated")
            .env("TMUX_PANE", "%12")
            .env("PATH", root)
            .current_dir(&a.dir)
            .args(["wrap", "/bin/sh", "-c", record]),
    );
    expect_pty(&mut wrapped.master, "WRAP_READY");
    let topo: TopologyResponse = serde_json::from_str(&a.cli(&["tree", "--json"])).unwrap();
    assert_eq!(topo.sessions.len(), 1, "{topo:?}");
    let session = &topo.sessions[0];
    assert_eq!(session.name, "产品 dev.v2");
    assert!(session.session_id.is_ascii());
    assert_eq!(session.window_count, 2);
    assert!(
        topo.windows
            .iter()
            .all(|w| w.session_id == session.session_id)
    );
    let p = topo.panes.iter().find(|p| p.key == first).unwrap();
    assert_eq!(p.window_name, "前端.1");
    assert_eq!(p.display_name, "接口 预览");
    let pane = topo.panes.iter().find(|p| p.key != first).unwrap();
    assert_eq!(pane.window_name, "后端 api");
    assert_eq!(pane.display_name, "后端 api.2");
    let key = pane.key.to_string();
    let tree = a.cli(&["tree"]);
    assert!(
        tree.contains(&format!("{} (接口 预览)", first.pane_id())),
        "{tree}"
    );
    assert!(tree.contains("(后端 api.2)"), "{tree}");

    let mut second = Attached::start(a.cmd().args(["attach", &key]));
    expect_pty(&mut second.master, "WRAP_READY");
    let mut viewer = Attached::start(a.cmd().args(["attach", "--read-only", &key]));
    viewer.expect_stderr("(read-only, detach: Ctrl+])");
    expect_pty(&mut viewer.master, "WRAP_READY");
    let size = libc::winsize {
        ws_col: 109,
        ws_row: 35,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: only this test's PTY and child are targeted.
    unsafe {
        assert_eq!(
            libc::ioctl(viewer.master.as_raw_fd(), libc::TIOCSWINSZ, &size),
            0
        );
        assert_eq!(libc::kill(viewer.child.id() as i32, libc::SIGWINCH), 0);
    }
    viewer.master.write_all(b"forbidden\n").unwrap();
    wrapped.master.write_all(b"first\n").unwrap();
    expect_pty(&mut second.master, "seen-first");
    second.master.write_all(b"second\n").unwrap();
    expect_pty(&mut wrapped.master, "seen-second");
    let seen = expect_pty(&mut viewer.master, "seen-second");
    assert!(
        seen.contains("24 80") && !seen.contains("forbidden"),
        "{seen}"
    );
    viewer.detach();
    wrapped.detach();
    let hint = wrapped.expect_stderr("Detached from");
    assert!(
        hint.contains(&format!("Detached from {key} (reattach: axon attach ")),
        "{hint}"
    );
    second.master.write_all(b"after\n").unwrap();
    expect_pty(&mut second.master, "seen-after");
    second.detach();
    assert_eq!(
        fs::read_to_string(a.dir.join("keys")).unwrap(),
        "first\nsecond\nafter\n"
    );
    a.cli(&["kill", &first.to_string()]);
    a.cli(&["kill", &key]);

    // No trailing command uses the caller's shell. Natural exit must not print a reattach hint.
    let shell_path = root.join("my-shell");
    fs::write(&shell_path, "#!/bin/sh\necho SHELL_READY\nexec /bin/sh\n").unwrap();
    fs::set_permissions(&shell_path, fs::Permissions::from_mode(0o700)).unwrap();
    let mut shell = Attached::start(a.cmd().env("SHELL", shell_path).args(["wrap", "--no-name"]));
    expect_pty(&mut shell.master, "SHELL_READY");
    let topo: TopologyResponse = serde_json::from_str(&a.cli(&["tree", "--json"])).unwrap();
    assert_eq!(topo.panes.len(), 1);
    assert!(topo.panes[0].display_name.is_empty());
    shell.master.write_all(b"exit\n").unwrap();
    shell.wait();
    assert!(!shell.remaining_stderr().contains("Detached from"));

    let mut short = Attached::start(a.cmd().args(["wrap", "/usr/bin/true"]));
    short.wait();
    assert!(!short.remaining_stderr().contains("Detached from"));

    // `--fallback` must exec the command directly when the daemon socket is unavailable.
    let dead_cfg = root.join("dead-axon.toml");
    fs::write(
        &dead_cfg,
        format!(
            "node_id = \"dead\"\nlisten = \"127.0.0.1:0\"\ntoken = \"t\"\ncluster_secret = \"s\"\nunix_socket = \"{}\"\n",
            root.join("missing.sock").display()
        ),
    )
    .unwrap();
    let mut direct = Attached::start(Command::new(AXON).args([
        "--config",
        dead_cfg.to_str().unwrap(),
        "wrap",
        "--fallback",
        "--",
        "/bin/sh",
        "-c",
        "printf DIRECT_FALLBACK_OK",
    ]));
    expect_pty(&mut direct.master, "DIRECT_FALLBACK_OK");
    direct.wait();
    assert!(direct.remaining_stderr().contains("axon wrap fallback"));
}

// Only the stand-in is on PATH. Each simulated tmux pane owns a separate
// option file; list-panes reads the keys actually published by the wrappers.
fn fake_tmux(root: &Path) {
    let path = root.join("tmux");
    fs::write(
        &path,
        r#"#!/bin/sh
set -eu
pane() {
    key=
    if [ -f "$HOME/$1" ]; then read -r key < "$HOME/$1"; fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$@" "$key"
}
case "$1" in
    display-message)
        [ "$2 $3 $4" = "-p -t $TMUX_PANE" ]
        printf 'dev\tbackend\t0\t%s\t%s\n' "${TMUX_PANE#%}" "$COUNT" ;;
    list-panes)
        [ "$2 $3 $4" = "-t $TMUX_PANE -F" ]
        pane %0 0 0 60 41
        if [ "$COUNT" = 3 ]; then
            pane %1 61 0 60 20
            pane %2 61 21 60 20
        else
            pane %1 61 0 60 41
        fi ;;
    set-option)
        [ "$3 $4 $5" = "-t $TMUX_PANE @axon_pane" ]
        case "$2" in
            -p) echo "$6" > "$HOME/$4"
                if [ -n "${EARLY_HUP:-}" ]; then
                    echo "$6" > "$HOME/early"
                    kill -HUP "$PPID"
                    exec /bin/sleep 2
                fi ;;
            -pu) /bin/rm -f "$HOME/$4" ;;
            *) exit 1 ;;
        esac ;;
    *) exit 1 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn tmux_cmd(a: &Daemon, id: &str, count: &str) -> Command {
    let mut cmd = a.cmd();
    cmd.env("PATH", a.dir.parent().unwrap())
        .env("TMUX", "isolated")
        .env("TMUX_PANE", id)
        .env("COUNT", count)
        .current_dir(&a.dir);
    cmd
}

fn topology(a: &Daemon) -> TopologyResponse {
    serde_json::from_str(&a.cli(&["tree", "--json"])).unwrap()
}

#[test]
fn wrap_aligns_nested_splits_and_only_closes_its_own_pane() {
    let tmp = tempfile::tempdir().unwrap();
    let a = single_daemon(tmp.path());
    fake_tmux(tmp.path());
    let start = |id, count| {
        let mut client = Attached::start(tmux_cmd(&a, id, count).args([
            "wrap",
            "/bin/sh",
            "-c",
            "printf 'WRAP_READY'; exec /bin/sleep 45",
        ]));
        expect_pty(&mut client.master, "WRAP_READY");
        let key: PaneKey = fs::read_to_string(a.dir.join(id))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        (client, key)
    };
    let check = |tree: &SplitTree, keys: &[&PaneKey]| {
        let topo = topology(&a);
        assert_eq!(topo.windows.len(), 1, "{topo:?}");
        let window = &topo.windows[0];
        assert_eq!(
            (window.window_index, window.window_name.as_str()),
            (0, "backend")
        );
        assert_eq!(&window.split_tree.root, &tree.root);
        assert_eq!(topo.panes.len(), keys.len());
        for (index, key) in keys.iter().enumerate() {
            let p = topo.panes.iter().find(|p| &p.key == *key).unwrap();
            assert_eq!(p.window_id, window.window_id);
            assert_eq!(p.display_name, format!("backend.{index}"));
        }
    };
    let (mut left, k0) = start("%0", "2");
    let mut tree = SplitTree::new(k0.pane_id().to_owned());
    check(&tree, &[&k0]);
    let (mut top, k1) = start("%1", "2");
    assert!(tree.split(
        k0.pane_id(),
        k1.pane_id().into(),
        SplitAxis::Horizontal,
        0.5
    ));
    check(&tree, &[&k0, &k1]);
    let (mut bottom, k2) = start("%2", "3");
    assert!(tree.split(k1.pane_id(), k2.pane_id().into(), SplitAxis::Vertical, 0.5));
    check(&tree, &[&k0, &k1, &k2]);

    bottom.signal(libc::SIGHUP);
    assert!(!a.dir.join("%2").exists());
    assert!(!bottom.remaining_stderr().contains("Could not close"));
    assert!(tree.remove(k2.pane_id()));
    check(&tree, &[&k0, &k1]);

    top.detach();
    assert!(
        top.remaining_stderr()
            .contains(&format!("Detached from {k1}"))
    );
    assert!(!a.dir.join("%1").exists());
    check(&tree, &[&k0, &k1]);

    // A regular attach must neither kill the pane nor touch any tmux option.
    let mut attached = Attached::start(tmux_cmd(&a, "%0", "2").args(["attach", &k1.to_string()]));
    attached.expect_stderr("Attached to");
    attached.signal(libc::SIGHUP);
    check(&tree, &[&k0, &k1]);
    assert_eq!(
        fs::read_to_string(a.dir.join("%0")).unwrap().trim(),
        k0.to_string()
    );
    a.cli(&["kill", &k1.to_string()]);

    // No controlling terminal or explicit signal: exercise stdin EOF/EIO.
    left.master = fs::File::open("/dev/null").unwrap();
    left.wait();
    assert!(!a.dir.join("%0").exists());
    assert!(topology(&a).panes.is_empty());
}

#[test]
fn wrap_handles_hangup_before_attach_and_keeps_non_close_interrupts_alive() {
    let tmp = tempfile::tempdir().unwrap();
    let a = single_daemon(tmp.path());
    fake_tmux(tmp.path());
    let mut early = Attached::start(tmux_cmd(&a, "%0", "1").env("EARLY_HUP", "1").args([
        "wrap",
        "/bin/sleep",
        "45",
    ]));
    early.wait();
    assert!(a.dir.join("early").exists());
    assert!(!a.dir.join("%0").exists());
    assert!(topology(&a).panes.is_empty());

    for (command, signal) in [
        ("wrap", libc::SIGINT),
        ("wrap", libc::SIGQUIT),
        ("wrap", libc::SIGTERM),
        ("run", libc::SIGTERM),
    ] {
        let mut client =
            Attached::start(tmux_cmd(&a, "%0", "1").args([command, "/bin/sleep", "45"]));
        client.expect_stderr("Attached to");
        assert_eq!(a.dir.join("%0").exists(), command == "wrap");
        client.signal(signal);
        assert!(!a.dir.join("%0").exists());
        let topo = topology(&a);
        assert_eq!(topo.panes.len(), 1);
        a.cli(&["kill", &topo.panes[0].key.to_string()]);
    }

    let mut natural = Attached::start(tmux_cmd(&a, "%0", "1").args(["wrap", "/bin/sh"]));
    natural.expect_stderr("Attached to");
    assert!(a.dir.join("%0").exists());
    natural.master.write_all(b"exit\n").unwrap();
    natural.wait();
    assert!(!a.dir.join("%0").exists());
    assert!(!natural.remaining_stderr().contains("Detached from"));
}

fn daemon_pair(root: &Path) -> (Daemon, Daemon) {
    // Generate self-signed TLS cert valid for 127.0.0.1.
    let cert = generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_path = root.join("cert.pem");
    let key_path = root.join("key.pem");
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    // Keep A's port reserved while selecting B's so they are distinct.
    let reserved = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_a = reserved.local_addr().unwrap();
    let addr_b = free_tcp();
    #[cfg(feature = "quic")]
    let quic_b = Some(free_udp_port());
    #[cfg(not(feature = "quic"))]
    let quic_b: Option<u16> = None;

    let quic_entry = match quic_b {
        Some(p) => format!("quic_addr = \"127.0.0.1:{p}\"\n"),
        None => String::new(),
    };
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"https://{addr_a}\"\n\n\
[[peers]]\nid = \"b\"\nurl = \"https://{addr_b}\"\n{quic_entry}"
    );

    // Start B before A's first heartbeat. The next heartbeat is 15s later,
    // exactly the deadline for the online assertion below.
    let b = Daemon::start_node(root, "b", addr_b, quic_b, &peers, (&cert_path, &key_path));
    drop(reserved);
    let a = Daemon::start_node(root, "a", addr_a, None, &peers, (&cert_path, &key_path));
    (a, b)
}

#[test]
fn cli_six_ergonomics_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let (mut a, mut b) = daemon_pair(root);
    let cert_path = a.ca_file.clone();

    // Wait for peer heartbeat so `a` sees `b` online.
    eventually("peer b online", || {
        let out = a.cli(&["peers", "--json"]);
        let peers: Value = serde_json::from_str(&out).unwrap();
        peers
            .as_array()
            .is_some_and(|arr| arr.iter().any(|p| p["id"] == "b" && p["online"] == true))
    });

    // 1. Remote creation via `axon new --host b` + session reuse for second window.
    let key1_str = a
        .cli(&[
            "new",
            "--host",
            "b",
            "--session",
            "demo",
            "--window",
            "hi",
            "--cwd",
            "~",
            "--cmd",
            "stty raw -echo; printf 'REMOTE_HI_READY\\n'; exec /bin/cat",
        ])
        .trim()
        .to_owned();
    let key1: PaneKey = key1_str.parse().unwrap();
    assert_eq!(key1.node_id(), "b");

    let key2_str = a
        .cli(&[
            "new",
            "--host",
            "b",
            "--session",
            "demo",
            "--window",
            "two",
            "--name",
            "远程窗口",
            "--cmd",
            "printf 'WINDOW_TWO_READY\\n'; exec /bin/cat",
        ])
        .trim()
        .to_owned();
    let key2: PaneKey = key2_str.parse().unwrap();
    assert_eq!(key2.node_id(), "b");
    let topo: TopologyResponse = serde_json::from_str(&b.cli(&["tree", "--json"])).unwrap();
    assert!(
        topo.panes
            .iter()
            .any(|p| p.key == key2 && p.display_name == "远程窗口")
    );

    // 2. `axon panes` human-readable table + `--json` backward compatibility.
    let table = a.cli(&["panes"]);
    assert_eq!(
        table
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        [
            "HOST", "PANE", "SESSION", "WINDOW", "NAME", "AGENT", "STATE", "CWD"
        ],
        "{table}"
    );
    let check_row = |table: &str, key: &PaneKey, window: &str, name: &str| {
        let expected = ["b", key.pane_id(), "demo", window, name];
        assert!(
            table
                .lines()
                .any(|row| row.split_whitespace().take(5).eq(expected)),
            "missing {expected:?} in {table}"
        );
    };
    check_row(&table, &key1, "hi", "-");
    check_row(&table, &key2, "two", "远程窗口");

    let raw_json = a.cli(&["panes", "--json"]);
    let parsed_json: Value = serde_json::from_str(&raw_json).unwrap();
    assert!(parsed_json.as_array().unwrap().len() >= 2, "{raw_json}");

    // 3 & 4. Short target (`b:demo/hi` & bare prefix) with `peek`, `interrupt`, `rename-window`, `rename-session`.
    eventually("peek captures REMOTE_HI_READY", || {
        a.cli(&["peek", "b:demo/hi", "--lines", "20"])
            .contains("REMOTE_HI_READY")
    });
    let short_hex = &key1.pane_id().strip_prefix("p-").unwrap()[..6];
    let peek_by_prefix = a.cli(&["peek", short_hex, "--lines", "20"]);
    assert!(
        peek_by_prefix.contains("REMOTE_HI_READY"),
        "{peek_by_prefix}"
    );

    // Ambiguous prefix `p-` matches both panes on `b` -> must fail closed listing both.
    let ambig = a.cmd().args(["peek", "b:p-"]).output().unwrap();
    assert!(!ambig.status.success());
    let ambig_err = String::from_utf8_lossy(&ambig.stderr);
    assert!(
        ambig_err.contains(&key1_str) && ambig_err.contains(&key2_str),
        "{ambig_err}"
    );

    // `axon interrupt` (default esc + explicit ctrl_c) and `rename-window` / `rename-session`.
    a.cli(&["interrupt", "b:demo/hi"]);
    a.cli(&["interrupt", "b:demo/hi", "--kind", "ctrl_c"]);

    // Check the owner's stored names and the caller's WINDOW and NAME cells
    // independently. A successful PATCH response alone cannot verify either.
    let check_names = |window: &str, name: &str| {
        let topo: TopologyResponse = serde_json::from_str(&b.cli(&["tree", "--json"])).unwrap();
        let pane = topo.panes.iter().find(|p| p.key == key1).unwrap();
        assert_eq!(pane.window_name, window);
        assert_eq!(pane.display_name, name);

        let table = a.cli(&["panes", "--host", "b"]);
        let cell = if name.is_empty() { "-" } else { name };
        check_row(&table, &key1, window, cell);
        check_row(&table, &key2, "two", "远程窗口");
    };
    let renamed = a.cli(&["rename", "b:demo/hi", "  远程任务  "]);
    assert_eq!(renamed.trim_end_matches('\n'), "远程任务");
    check_names("远程任务", "远程任务");
    let alias = a.cli(&["rename-pane", &key1_str, "via-alias"]);
    assert_eq!(alias.trim_end_matches('\n'), "via-alias");
    check_names("via-alias", "via-alias");
    let cleared = a.cli(&["rename", &key1_str, "--clear"]);
    assert!(cleared.trim().is_empty(), "{cleared}");
    check_names("via-alias", "");

    let renamed_win = a.cli(&["rename-window", "b:demo/via-alias", "renamed-hi"]);
    assert_eq!(renamed_win.trim(), "renamed-hi");
    check_names("renamed-hi", "renamed-hi");

    let renamed_sess = a.cli(&["rename-session", "--host", "b", "demo", "demo-v2"]);
    assert_eq!(renamed_sess.trim(), "demo-v2");

    // Verify table reflects renamed session and window, and short target uses new names.
    let table2 = a.cli(&["panes", "--host", "b"]);
    assert!(
        table2.contains("demo-v2") && table2.contains("renamed-hi"),
        "{table2}"
    );
    let peek_renamed = a.cli(&["peek", "b:demo-v2/renamed-hi"]);
    assert!(peek_renamed.contains("REMOTE_HI_READY"), "{peek_renamed}");

    // Verify `axon tree`, `axon tree --host b`, and `axon tree --json`.
    let tree_all = a.cli(&["tree"]);
    assert!(
        tree_all.contains("a [online")
            && tree_all.contains("b [online")
            && tree_all.contains("demo-v2")
            && tree_all.contains("renamed-hi")
            && tree_all.contains("two")
            && (tree_all.contains("├── ") || tree_all.contains("└── ")),
        "{tree_all}"
    );
    let tree_b = a.cli(&["tree", "--host", "b"]);
    assert!(
        tree_b.contains("b [online") && tree_b.contains("demo-v2") && !tree_b.contains("a [online"),
        "{tree_b}"
    );
    let tree_json_raw = a.cli(&["tree", "--host", "b", "--json"]);
    let tree_json: Value = serde_json::from_str(&tree_json_raw).unwrap();
    assert_eq!(tree_json["hosts"].as_array().unwrap().len(), 1);
    assert!(!tree_json["sessions"].as_array().unwrap().is_empty());
    assert!(tree_json["windows"].as_array().unwrap().len() >= 2);
    assert!(tree_json["panes"].as_array().unwrap().len() >= 2);

    // Help covers both pane names and the existing SiliGo workbench command.
    let rename_help = a.cli(&["rename", "--help"]);
    for term in ["TARGET", "NEW_NAME", "--clear", "SiliGo"] {
        assert!(rename_help.contains(term), "{rename_help}");
    }

    let attach_help = String::from_utf8(
        Command::new(AXON)
            .args(["attach", "--help"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert!(
        attach_help.contains("Ctrl+]") && attach_help.contains("--detach-key"),
        "{attach_help}"
    );

    // 5. `axon attach --detach-key ctrl-q` forwards 0x1d (Ctrl+]) verbatim and detaches on 0x11 (Ctrl+Q),
    //    and prints TTY hint to stderr without polluting stdout.
    let key_detach = a
        .cli(&[
            "new",
            "--cmd",
            "stty raw -echo; printf 'DETACH_READY\\n'; exec /bin/sh -c 'od -An -tx1 -N1'",
        ])
        .trim()
        .to_owned();
    let (mut master, slave) = open_pty();
    let (mut err_master, err_slave) = open_pty();
    let mut attach_child = a
        .cmd()
        .args(["attach", &key_detach, "--detach-key", "ctrl-q"])
        .stdin(slave.try_clone().unwrap())
        .stdout(slave)
        .stderr(err_slave)
        .spawn()
        .unwrap();
    expect_pty(&mut master, "DETACH_READY");
    // Stderr is a TTY -> must receive the detach hint.
    let err_hint = expect_pty(&mut err_master, "Ctrl+Q");
    assert!(err_hint.contains("Attached to"), "{err_hint}");
    // Send 0x1d (default Ctrl+]): must be forwarded to `od`, NOT detach!
    master.write_all(b"\x1d").unwrap();
    expect_pty(&mut master, "1d");
    // Now send 0x11 (Ctrl+Q): must detach cleanly!
    master.write_all(b"\x11").unwrap();
    eventually("attach detach on ctrl-q", || {
        attach_child.try_wait().unwrap().is_some()
    });
    assert!(attach_child.wait().unwrap().success());

    // 6. Direct remote mode (`--url` / `--token`) without any local daemon or UDS.
    let direct_url = format!("https://{}", b.addr);
    let direct_cmd = || {
        let mut c = Command::new(AXON);
        c.env_clear()
            .env("HOME", root)
            .env("PATH", "/usr/bin:/bin")
            .env("AXON_SOCK", "/nonexistent/must-not-be-used.sock")
            .env("AXON_TLS_CA_FILE", &cert_path)
            .args(["--url", &direct_url, "--token", TOKEN]);
        c
    };

    let direct_panes = direct_cmd().args(["panes"]).output().unwrap();
    assert!(direct_panes.status.success(), "{direct_panes:?}");
    let direct_table = String::from_utf8(direct_panes.stdout).unwrap();
    assert!(direct_table.contains("demo-v2"), "{direct_table}");

    // Env fallback AXON_URL / AXON_TOKEN (without AXON_SOCK) also works.
    let env_direct = Command::new(AXON)
        .env_clear()
        .env("HOME", root)
        .env("PATH", "/usr/bin:/bin")
        .env("AXON_TLS_CA_FILE", &cert_path)
        .env("AXON_URL", &direct_url)
        .env("AXON_TOKEN", TOKEN)
        .args(["peek", "b:demo-v2/renamed-hi"])
        .output()
        .unwrap();
    assert!(env_direct.status.success(), "{env_direct:?}");
    assert!(
        String::from_utf8(env_direct.stdout)
            .unwrap()
            .contains("REMOTE_HI_READY")
    );

    // Direct remote attach over WSS (and QUIC when enabled) without any local UDS.
    let key_wss = String::from_utf8(
        direct_cmd()
            .args([
                "new",
                "--session",
                "direct",
                "--window",
                "ws",
                "--cmd",
                "stty raw -echo; printf 'DIRECT_ATTACH_OK\\n'; exec /bin/cat",
            ])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_owned();
    let (mut w_master, w_slave) = open_pty();
    let mut direct_attach_cmd = direct_cmd();
    #[cfg(feature = "quic")]
    if let Some(q) = b.quic_addr {
        direct_attach_cmd.args(["--quic-addr", &q.to_string()]);
    }
    let mut direct_attach = direct_attach_cmd
        .args(["attach", &key_wss])
        .stdin(w_slave.try_clone().unwrap())
        .stdout(w_slave)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    expect_pty(&mut w_master, "DIRECT_ATTACH_OK");
    w_master.write_all(b"PING_DIRECT").unwrap();
    expect_pty(&mut w_master, "PING_DIRECT");
    w_master.write_all(b"\x1d").unwrap();
    eventually("direct remote attach detach", || {
        direct_attach.try_wait().unwrap().is_some()
    });
    assert!(direct_attach.wait().unwrap().success());

    // Wrong token must fail and NEVER leak the token in stderr.
    let bad_tok = "super-secret-wrong-token-xyz";
    let rejected = Command::new(AXON)
        .env_clear()
        .env("HOME", root)
        .env("PATH", "/usr/bin:/bin")
        .env("AXON_TLS_CA_FILE", &cert_path)
        .args(["--url", &direct_url, "--token", bad_tok, "panes"])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    let rej_err = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        !rej_err.contains(bad_tok),
        "token leaked in stderr: {rej_err}"
    );

    let mut short = Attached::start(a.cmd().args(["wrap", "--host", "b", "/usr/bin/true"]));
    short.wait();
    assert!(!short.remaining_stderr().contains("Detached from"));

    // Cleanup panes via short target before stopping daemons.
    a.cli(&["kill", "b:demo-v2/renamed-hi"]);
    a.cli(&["kill", "b:demo-v2/two"]);
    a.cli(&["kill", &key_wss]);

    // Verify `?local=1` returns only the local host without peer fan-out.
    let local_only: TopologyResponse = reqwest::blocking::Client::builder()
        .add_root_certificate(
            reqwest::Certificate::from_pem(&fs::read(&cert_path).unwrap()).unwrap(),
        )
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("https://{}/v1/topology?local=1", a.addr))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(local_only.hosts.len(), 1);
    assert_eq!(local_only.hosts[0].id, "a");

    b.stop();
    a.stop();
}

// Keep the daemon alive for cleanup even if an assertion unwinds the test.
struct SearchPane<'a> {
    node: &'a Daemon,
    key: PaneKey,
}

impl Drop for SearchPane<'_> {
    fn drop(&mut self) {
        let result = self
            .node
            .cmd()
            .args(["kill", &self.key.to_string()])
            .output();
        if !std::thread::panicking() {
            let out = result.unwrap();
            assert!(out.status.success(), "kill {}: {out:?}", self.key);
        }
    }
}

impl<'a> SearchPane<'a> {
    fn start(node: &'a Daemon) -> Self {
        // A keeps the matching line visible. B pushes it into scrollback.
        let padding = if node.id == "b" {
            "\\n".repeat(80)
        } else {
            String::new()
        };
        let command = format!(
            "printf 'before-{0}\\n终端 Needle+7&x {0}\\nafter-{0}\\n{padding}ready-{0}\\n'; exec /bin/sleep 60",
            node.id
        );
        let key = node.cli(&[
            "new",
            "--session",
            "demo",
            "--window",
            "logs",
            "--name",
            "窗口 Needle+7&x",
            "--cmd",
            &command,
        ]);
        let pane = Self {
            node,
            key: key.trim().parse().unwrap(),
        };
        eventually("complete screen context", || {
            node.cli(&["peek", &pane.key.to_string()])
                .contains(&format!("ready-{}", node.id))
        });
        // The needle occurs inside the nested question, outside the hook summary.
        pane.hook(json!({
            "hook_event_name": "PreToolUse", "tool_name": "AskUserQuestion",
            "tool_input": {"questions": [{
                "question": format!("提问 Needle+7&x {}?", node.id), "options": ["yes", "no"]
            }]},
            "cwd": node.dir
        }));
        pane
    }

    fn hook(&self, payload: Value) {
        let pane = topology(self.node)
            .panes
            .into_iter()
            .find(|p| p.key == self.key)
            .unwrap();
        let result: Value = reqwest::blocking::Client::builder()
            .unix_socket(self.node.dir.join("axon.sock"))
            .no_proxy()
            .timeout(WAIT)
            .build()
            .unwrap()
            .post("http://localhost/internal/hook")
            .json(&json!({
                "provider": "claude", "paneId": pane.pane_id,
                "instanceId": pane.instance_id.unwrap(), "payload": payload
            }))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(result["accepted"], true, "{result}");
    }
}

#[test]
fn move_pane_between_windows_across_nodes() {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = daemon_pair(root.path());
    let cwd = b.dir.to_str().unwrap();
    let new = |window: &str| {
        a.cli(&[
            "new",
            "--host",
            "b",
            "--session",
            "mv",
            "--window",
            window,
            "--cwd",
            cwd,
            "--cmd",
            "exec /bin/cat",
        ]);
    };
    new("one");
    a.cli(&[
        "split",
        "b:mv/one",
        "--axis",
        "horizontal",
        "--cwd",
        cwd,
        "--cmd",
        "exec /bin/cat",
    ]);
    new("two");
    // Window name -> pane keys, as the node that owns them reports it.
    let layout = || -> Vec<(String, Vec<PaneKey>)> {
        let topo = topology(&b);
        topo.windows
            .iter()
            .map(|w| {
                let ids = w.split_tree.pane_ids();
                let key = |id: &str| topo.panes.iter().find(|p| p.key.pane_id() == id).unwrap();
                let keys = ids.iter().map(|id| key(id).key.clone()).collect();
                (w.window_name.clone(), keys)
            })
            .collect()
    };
    let before = layout();
    let keys = &before.iter().find(|w| w.0 == "one").unwrap().1;
    assert_eq!(keys.len(), 2);
    let (stays, moves) = (keys[0].clone(), keys[1].clone());
    let two = before.iter().find(|w| w.0 == "two").unwrap().1[0].clone();
    let target = moves.to_string();
    eventually("both panes on a", || topology(&a).panes.len() == 3);

    let named = a.cli(&["move-pane", &target, "--window", "three"]);
    assert_eq!(named.trim(), "three");
    let mut now = layout();
    now.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(
        now,
        [
            ("one".into(), vec![stays.clone()]),
            ("three".into(), vec![moves.clone()]),
            ("two".into(), vec![two.clone()]),
        ]
    );

    // It is alone now, so it cannot be moved out of a split.
    let alone = a.cmd().args(["move-pane", &target]).output().unwrap();
    assert!(!alone.status.success());

    a.cli(&[
        "split",
        &target,
        "--axis",
        "vertical",
        "--cwd",
        cwd,
        "--cmd",
        "exec /bin/cat",
    ]);
    assert_eq!(
        a.cli(&["move-pane", &target, "--to", &two.to_string()])
            .trim(),
        "two"
    );
    let now = layout();
    assert_eq!(now.iter().find(|w| w.0 == "two").unwrap().1, [two, moves]);
    assert_eq!(now.len(), 3);
    for pane in topology(&b).panes {
        a.cli(&["kill", &pane.key.to_string()]);
    }
}

#[test]
fn global_search_across_two_nodes() {
    use SearchHitKind::{Meta, Screen, Timeline};
    let tmp = tempfile::tempdir().unwrap();
    let (a, mut b) = daemon_pair(tmp.path());
    let local = SearchPane::start(&a);
    let remote = SearchPane::start(&b);
    let grep = |query: &str, flags: &[&str]| -> SearchResponse {
        let mut args = vec!["grep", query, "--json"];
        args.extend_from_slice(flags);
        serde_json::from_str(&a.cli(&args)).unwrap()
    };

    // '+' and '&' must survive both URL encodings and remain literal by default.
    let query = "needle+7&x";
    let all = grep(query, &[]);
    assert_eq!(all.query, query);
    assert!(!all.truncated);
    assert_eq!(all.hosts.len(), 2);
    assert_eq!(all.hits.len(), 8, "{all:?}");
    for pane in [&local, &remote] {
        let id = pane.node.id;
        assert!(all.hosts.iter().any(|h| h.host_id == id && h.online));
        let hits: Vec<_> = all.hits.iter().filter(|h| h.host_id == id).collect();
        assert_eq!(
            hits.iter().map(|h| h.kind).collect::<Vec<_>>(),
            [Meta, Screen, Timeline, Timeline]
        );
        // A same-second question sorts ahead of the session title (empty ID).
        let timeline = &hits[2..];
        let title = timeline.iter().find(|h| h.item_id.is_empty()).unwrap();
        assert!(title.snippet.contains("窗口 Needle+7&x"));
        let chat = *timeline.iter().find(|h| !h.item_id.is_empty()).unwrap();
        if chat.timestamp == title.timestamp {
            assert_eq!(timeline[0], chat);
        }
        assert!(chat.timestamp.is_some());
        assert_eq!(chat.item_type, "question");
        assert!(chat.snippet.contains(&format!("提问 Needle+7&x {id}?")));
        assert!(chat.session_id.starts_with(&format!("{id}:")));
        for hit in hits {
            assert!(hit.active);
            assert_eq!(hit.pane_key.as_ref(), Some(&pane.key));
            assert_eq!(hit.session_id, chat.session_id);
            assert_eq!(hit.workspace_session, "demo");
            assert_eq!(hit.window_name, "logs");
            assert_eq!(&hit.snippet[hit.match_start..hit.match_end], "Needle+7&x");
        }
    }

    // Check the public bearer-authenticated REST route independently of CLI UDS.
    let http = reqwest::blocking::Client::builder()
        .add_root_certificate(
            reqwest::Certificate::from_pem(&fs::read(&a.ca_file).unwrap()).unwrap(),
        )
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let endpoint = format!("https://{}/v1/search", a.addr);
    let public: SearchResponse = http
        .get(&endpoint)
        .bearer_auth(TOKEN)
        .query(&[("q", query)])
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(public, all);
    let invalid = http
        .get(&endpoint)
        .bearer_auth(TOKEN)
        .query(&[("q", "["), ("regex", "1")])
        .send()
        .unwrap();
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);

    let only_b = grep(query, &["--host", "b"]);
    assert_eq!(only_b.hosts.len(), 1);
    assert_eq!(only_b.hosts[0].host_id, "b");
    assert_eq!(only_b.hits.len(), 4);
    assert!(only_b.hits.iter().all(|h| h.host_id == "b"));
    let screens = grep(r"needle\+[0-9]&x", &["--scope", "screen", "-E", "-C", "1"]);
    assert_eq!(screens.hits.len(), 2, "{screens:?}");
    for hit in screens.hits {
        assert_eq!(hit.kind, Screen);
        assert!(hit.line_number > 0);
        assert_eq!(hit.before, [format!("before-{}", hit.host_id)]);
        assert_eq!(hit.after, [format!("after-{}", hit.host_id)]);
    }
    // Zero context must override the default on both the gateway and its peer.
    let direct: SearchResponse = serde_json::from_str(&a.cli(&[
        "--url",
        &format!("https://{}", a.addr),
        "--token",
        TOKEN,
        "search",
        query,
        "--scope",
        "screen",
        "-C",
        "0",
        "--json",
    ]))
    .unwrap();
    assert_eq!(direct.hits.len(), 2);
    assert!(
        direct
            .hits
            .iter()
            .all(|h| h.kind == Screen && h.before.is_empty() && h.after.is_empty())
    );
    let sensitive = grep(query, &["--case-sensitive"]);
    assert!(sensitive.hits.is_empty());
    assert_eq!(sensitive.hosts.len(), 2);
    assert!(sensitive.hosts.iter().all(|h| h.online));
    let limited = grep(query, &["-n", "1"]);
    assert!(limited.truncated);
    assert_eq!(limited.hits.len(), 1);

    remote.hook(json!({"hook_event_name": "SessionEnd"}));
    drop(remote);
    assert!(grep(query, &["--host", "b"]).hits.is_empty());
    let history = grep(
        query,
        &["--host", "b", "--scope", "timeline", "--include-closed"],
    );
    assert_eq!(history.hits.len(), 2, "{history:?}");
    for closed in &history.hits {
        assert!(!closed.active);
        assert_eq!(closed.kind, Timeline);
        assert!(only_b.hits.iter().any(|h| {
            h.kind == Timeline
                && h.item_id == closed.item_id
                && h.session_id == closed.session_id
                && h.snippet == closed.snippet
        }));
    }
    assert!(history.hits.iter().any(|h| h.item_id.is_empty()));
    assert!(history.hits.iter().any(|h| !h.item_id.is_empty()));

    b.stop();
    let offline = grep(query, &[]);
    assert_eq!(offline.hits.len(), 4, "{offline:?}");
    assert!(offline.hits.iter().all(|h| h.host_id == "a"));
    assert!(offline.hosts.iter().any(|h| h.host_id == "a" && h.online));
    assert!(
        offline
            .hosts
            .iter()
            .any(|h| h.host_id == "b" && !h.online && !h.error.is_empty())
    );
}

#[test]
fn session_history_across_two_nodes() {
    let tmp = tempfile::tempdir().unwrap();
    let (a, mut b) = daemon_pair(tmp.path());
    let claude = a.dir.join(".claude/projects/-work-local");
    fs::create_dir_all(&claude).unwrap();
    fs::write(
        claude.join("local-id.jsonl"),
        concat!(
            r#"{"type":"user","sessionId":"local-id","cwd":"/work/local","message":{"role":"user","content":"Local task"}}"#, "\n",
            r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"本地 Needle+7&x"}]}}"#, "\n"
        ),
    )
    .unwrap();
    let codex = b.dir.join(".codex/sessions/2026/01/01");
    fs::create_dir_all(&codex).unwrap();
    fs::write(
        codex.join("rollout-remote-id.jsonl"),
        concat!(
            r#"{"type":"session_meta","payload":{"id":"remote-id","cwd":"/work/remote"}}"#, "\n",
            r#"{"type":"event_msg","payload":{"type":"user_message","message":"Remote task"}}"#, "\n",
            r#"{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"远端 Needle+7&x"}]}}"#, "\n"
        ),
    )
    .unwrap();

    let history = |flags: &[&str]| -> HistorySessionsResponse {
        let mut args = vec!["history", "--json"];
        args.extend_from_slice(flags);
        serde_json::from_str(&a.cli(&args)).unwrap()
    };
    let all = history(&[]);
    assert_eq!(all.query, "");
    assert!(!all.truncated);
    assert_eq!(all.hosts.len(), 2);
    assert_eq!(all.sessions.len(), 2, "{all:?}");
    for (host, title, resume) in [
        ("a", "Local task", "claude --resume local-id"),
        ("b", "Remote task", "codex resume remote-id"),
    ] {
        assert!(all.hosts.iter().any(|h| h.host_id == host && h.online));
        let session = all.sessions.iter().find(|s| s.host_id == host).unwrap();
        assert_eq!(session.title, title);
        assert_eq!(session.resume_command, resume);
        assert_eq!(session.last_messages.len(), 2);
        assert!(session.match_snippet.is_empty());
    }

    // Only assistant messages contain this literal. Verify both URL encodings.
    let query = "needle+7&x";
    let found = history(&[query, "--tail", "1"]);
    assert_eq!(found.query, query);
    assert_eq!(found.sessions.len(), 2);
    for session in found.sessions {
        assert_eq!(session.last_messages.len(), 1);
        assert_eq!(session.last_messages[0].role, "assistant");
        assert_eq!(
            &session.match_snippet[session.match_start..session.match_end],
            "Needle+7&x"
        );
    }
    assert!(history(&["absent"]).sessions.is_empty());
    let remote = history(&["--host", " B ", "--tail", "0"]);
    assert_eq!(remote.hosts.len(), 1);
    assert_eq!(remote.sessions.len(), 1);
    assert_eq!(remote.sessions[0].host_id, "b");
    assert!(remote.sessions[0].last_messages.is_empty());
    let direct = a.cli(&[
        "--url",
        &format!("https://{}", a.addr),
        "--token",
        TOKEN,
        "history",
        query,
        "--provider",
        "CoDeX",
    ]);
    assert!(direct.contains("codex resume remote-id"), "{direct}");
    assert!(direct.contains("> 远端 Needle+7&x"), "{direct}");
    assert!(!direct.contains("local-id"));
    let limited = history(&["-n", "1"]);
    assert_eq!(limited.sessions.len(), 1);
    assert!(limited.truncated);

    b.stop();
    let offline = history(&[]);
    assert_eq!(offline.sessions.len(), 1);
    assert_eq!(offline.sessions[0].host_id, "a");
    assert!(offline.hosts.iter().any(|h| h.host_id == "b" && !h.online));
    let browse = a.cmd().arg("history").output().unwrap();
    assert!(browse.status.success(), "{browse:?}");
    assert!(String::from_utf8_lossy(&browse.stdout).contains("claude --resume local-id"));
    assert!(String::from_utf8_lossy(&browse.stderr).contains("Host b offline."));
}

#[test]
fn server_auto_identifies_caller_pane_without_env() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let root = root.as_path();

    let cert = generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_path = root.join("cert.pem");
    let key_path = root.join("key.pem");
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let addr_a = free_tcp();
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"https://{addr_a}\"\n");
    let mut a = Daemon::start_node(root, "a", addr_a, None, &peers, (&cert_path, &key_path));

    let chan_dir = a.dir.join("docs/axon-channel");
    fs::create_dir_all(&chan_dir).unwrap();
    let doc_path = chan_dir.join("auto-id.md");
    fs::write(
        &doc_path,
        "# Auto ID\n\n## Task\n\nVerify peer_cred PID detection.\n",
    )
    .unwrap();

    // Pane 1: passive receiver pane.
    let p1_key = a
        .cli(&[
            "new",
            "--session",
            "auto",
            "--window",
            "receiver",
            "--cmd",
            "sleep 30",
        ])
        .trim()
        .to_owned();

    let cfg_path = a.dir.join("config.toml");
    let self_out = a.dir.join("self_receipt.json");
    let cross_out = a.dir.join("cross_receipt.json");
    let join_err = a.dir.join("join_err.txt");
    let done_marker = a.dir.join("done.marker");

    // Pane 2: runs CLI commands with AXON_PANE_ID & AXON_INSTANCE_ID explicitly unset.
    let script = format!(
        "unset AXON_PANE_ID AXON_INSTANCE_ID; \
         '{AXON}' --config '{}' dispatch auto/caller '{}' self > '{}' 2>&1; \
         '{AXON}' --config '{}' dispatch '{p1_key}' '{}' cross > '{}' 2>&1; \
         '{AXON}' --config '{}' join --name auto-joined > /dev/null 2> '{}' || true; \
         touch '{}'; sleep 30",
        cfg_path.display(),
        doc_path.display(),
        self_out.display(),
        cfg_path.display(),
        doc_path.display(),
        cross_out.display(),
        cfg_path.display(),
        join_err.display(),
        done_marker.display(),
    );
    let p2_key = a
        .cli(&[
            "new",
            "--session",
            "auto",
            "--window",
            "caller",
            "--cmd",
            &script,
        ])
        .trim()
        .to_owned();

    eventually("pane2 commands finished", || done_marker.exists());

    // 1. Self-dispatch without AXON_PANE_ID must be rejected_self via server peer_cred PID detection.
    let self_receipt: Value =
        serde_json::from_str(&fs::read_to_string(&self_out).unwrap()).unwrap();
    assert_eq!(self_receipt["status"], "rejected_self", "{self_receipt}");

    // 2. Cross-pane dispatch without AXON_PANE_ID records p2_key as sender_pane_key in SQLite.
    let cross_receipt: Value =
        serde_json::from_str(&fs::read_to_string(&cross_out).unwrap()).unwrap();
    let cross_id = cross_receipt["dispatchId"].as_str().unwrap();
    let conn = rusqlite::Connection::open(a.dir.join("axon.db")).unwrap();
    let recorded_sender: Option<String> = conn
        .query_row(
            "SELECT sender_pane_key FROM dispatches WHERE dispatch_id = ?1",
            [cross_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(recorded_sender.as_deref(), Some(p2_key.as_str()));

    // 3. `axon join` inside pane2 without AXON_PANE_ID reached pane lookup (not "specify --pane").
    let join_stderr = fs::read_to_string(&join_err).unwrap();
    assert!(
        join_stderr.contains("no active agent in this pane"),
        "expected agent lookup inside auto-detected pane, got: {join_stderr}"
    );

    // 4. Outside any axon pane with AXON_PANE_ID unset, `axon join` cleanly asks for --pane.
    let outside_join = a
        .cmd()
        .env_remove("AXON_PANE_ID")
        .args(["join", "--name", "x"])
        .output()
        .unwrap();
    assert!(!outside_join.status.success());
    let outside_err = String::from_utf8_lossy(&outside_join.stderr);
    assert!(
        outside_err.contains("specify --pane outside an axon pane"),
        "{outside_err}"
    );

    a.cli(&["kill", &p2_key]);
    a.cli(&["kill", &p1_key]);
    a.stop();
}

#[test]
fn wrap_reconnects_across_daemon_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut a = single_daemon(root);
    let keys_path = a.dir.join("keys");
    let record = r#"stty raw -echo
printf 'WRAP_READY\n'
while IFS= read -r line; do
    echo "$line" >> keys
    if [ "$line" = "exit" ]; then
        printf 'BYE\n'
        exit 0
    fi
    echo "seen-$line"
    stty size
done"#;
    let mut wrapped = Attached::start(
        a.cmd()
            .current_dir(&a.dir)
            .args(["wrap", "/bin/sh", "-c", record]),
    );
    expect_pty(&mut wrapped.master, "WRAP_READY");
    wrapped.master.write_all(b"before\n").unwrap();
    expect_pty(&mut wrapped.master, "seen-before");

    // Stop daemon: wrap must stay alive, announce reconnecting, and discard keys.
    a.stop();
    wrapped.expect_stderr("reconnecting");
    assert!(
        wrapped.child.try_wait().unwrap().is_none(),
        "wrap exited when daemon stopped"
    );
    wrapped.master.write_all(b"dropped-while-down\n").unwrap();
    sleep(Duration::from_millis(100));

    // Resize outer PTY while disconnected: must sync fresh dimensions after reconnect.
    let size = libc::winsize {
        ws_col: 103,
        ws_row: 31,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: only this test's PTY and child are targeted.
    unsafe {
        assert_eq!(
            libc::ioctl(wrapped.master.as_raw_fd(), libc::TIOCSWINSZ, &size),
            0
        );
        assert_eq!(libc::kill(wrapped.child.id() as i32, libc::SIGWINCH), 0);
    }

    a.restart();
    assert!(
        wrapped.child.try_wait().unwrap().is_none(),
        "wrap exited before daemon restarted"
    );
    wrapped.expect_stderr("Reconnected to");

    wrapped.master.write_all(b"after\n").unwrap();
    let seen = expect_pty(&mut wrapped.master, "seen-after");
    assert!(
        seen.contains("31 103"),
        "expected resized dims 31 103 after reconnect, got: {seen}"
    );
    assert_eq!(fs::read_to_string(&keys_path).unwrap(), "before\nafter\n");

    wrapped.master.write_all(b"exit\n").unwrap();
    wrapped.wait();
    assert!(!wrapped.remaining_stderr().contains("Detached from"));
    a.stop();
}

#[test]
fn wrap_detaches_while_waiting_for_reconnect() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut a = single_daemon(root);
    let mut wrapped = Attached::start(a.cmd().current_dir(&a.dir).args([
        "wrap",
        "/bin/sh",
        "-c",
        "printf 'WRAP_READY\\n'; exec /bin/sleep 60",
    ]));
    expect_pty(&mut wrapped.master, "WRAP_READY");

    a.stop();
    wrapped.expect_stderr("reconnecting");
    assert!(
        wrapped.child.try_wait().unwrap().is_none(),
        "wrap exited when daemon stopped"
    );

    // While daemon is still down, Ctrl+] must detach cleanly without killing the pane.
    wrapped.detach();
    let stderr = wrapped.remaining_stderr();
    assert!(stderr.contains("Detached from"), "{stderr}");

    a.restart();
    let topo: TopologyResponse = serde_json::from_str(&a.cli(&["tree", "--json"])).unwrap();
    assert_eq!(topo.panes.len(), 1, "{topo:?}");
    let key = topo.panes[0].key.to_string();
    a.cli(&["kill", &key]);
    a.stop();
}

#[test]
fn wrap_survives_failed_initial_probe_after_daemon_restart_and_recovers() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut a = single_daemon(root);
    let record = r#"stty raw -echo
printf 'WRAP_READY\n'
while IFS= read -r line; do
    if [ "$line" = "exit" ]; then
        printf 'BYE\n'
        exit 0
    fi
    echo "seen-$line"
done"#;
    let mut wrapped = Attached::start(
        a.cmd()
            .current_dir(&a.dir)
            .args(["wrap", "/bin/sh", "-c", record]),
    );
    expect_pty(&mut wrapped.master, "WRAP_READY");
    wrapped.master.write_all(b"before\n").unwrap();
    expect_pty(&mut wrapped.master, "seen-before");

    let topo: TopologyResponse = serde_json::from_str(&a.cli(&["tree", "--json"])).unwrap();
    assert_eq!(topo.panes.len(), 1, "{topo:?}");
    let pane_id = topo.panes[0].pane_id.clone();

    // Stop daemon and temporarily hide the shim socket so startup reconciliation
    // leaves the pane `live` in DB without a controller (unverified).
    a.stop();
    wrapped.expect_stderr("reconnecting");
    let sock = a.dir.join("shims").join(format!("{pane_id}.sock"));
    let hidden = a.dir.join("shims").join(format!("{pane_id}.sock.hidden"));
    fs::rename(&sock, &hidden).unwrap();

    // Restart daemon: first reconnect probe sees Live-in-DB with no controller
    // and must return `reconnecting` (NOT `pane_not_found`), keeping wrap alive.
    a.restart();
    sleep(Duration::from_millis(600));
    assert!(
        wrapped.child.try_wait().unwrap().is_none(),
        "wrap must stay alive when pane is live in DB without controller"
    );

    // Restore the shim socket so runtime reconciliation attaches the controller.
    fs::rename(&hidden, &sock).unwrap();
    wrapped.expect_stderr("Reconnected to");

    wrapped.master.write_all(b"after-recover\n").unwrap();
    expect_pty(&mut wrapped.master, "seen-after-recover");

    wrapped.master.write_all(b"exit\n").unwrap();
    wrapped.wait();
    a.stop();
}

#[test]
fn nested_wrap_with_fallback_execs_local_command_instead_of_erroring() {
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .env("AXON_PANE_ID", "p-inherited")
        .env_remove("TMUX")
        .env_remove("TMUX_PANE")
        .args([
            "wrap",
            "--fallback",
            "--",
            "/bin/echo",
            "nested-fallback-ok",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "nested-fallback-ok"
    );
}

#[test]
fn wrap_fallback_handles_definite_create_error_and_uncertain_disconnect() {
    use std::io::{Read as _, Write as _};
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::net::UnixListener;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    let user_marker = root.join("user-cmd-ran");
    let user_cmd = root.join("user-cmd.sh");
    fs::write(
        &user_cmd,
        format!(
            "#!/bin/sh\ntouch '{}'\nprintf 'USER_CMD_RAN\\n'\nsleep 0.3\n",
            user_marker.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&user_cmd, fs::Permissions::from_mode(0o755)).unwrap();

    let recovery_shell = root.join("recovery-shell.sh");
    fs::write(
        &recovery_shell,
        "#!/bin/sh\nprintf 'RECOVERY_SHELL_ALIVE\\n'\nsleep 0.3\n",
    )
    .unwrap();
    fs::set_permissions(&recovery_shell, fs::Permissions::from_mode(0o755)).unwrap();

    #[derive(Clone, Copy)]
    enum MockMode {
        DefiniteNotCreated,
        SpawnTimeoutUncertain,
        LegacyBare400,
        Disconnect,
    }

    let spawn_mock = |sock_path: std::path::PathBuf, mode: MockMode| {
        let listener = UnixListener::bind(&sock_path).unwrap();
        let saw_create = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_create_bg = Arc::clone(&saw_create);
        let handle = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            listener.set_nonblocking(true).unwrap();
            while Instant::now() < deadline {
                let Ok((mut stream, _)) = listener.accept() else {
                    sleep(Duration::from_millis(10));
                    continue;
                };
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("GET /internal/node ") {
                    let body = "\"node\"";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes());
                } else if req.starts_with("POST /v1/panes ") {
                    saw_create_bg.store(true, std::sync::atomic::Ordering::SeqCst);
                    match mode {
                        MockMode::DefiniteNotCreated => {
                            let body = r#"{"error":"invalid working directory","createOutcome":"not_created"}"#;
                            let resp = format!(
                                "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        MockMode::SpawnTimeoutUncertain => {
                            let body = r#"{"error":"Gateway Timeout","createOutcome":"uncertain"}"#;
                            let resp = format!(
                                "HTTP/1.1 504 Gateway Timeout\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        MockMode::LegacyBare400 => {
                            let body = r#"{"error":"deadline has elapsed"}"#;
                            let resp = format!(
                                "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        MockMode::Disconnect => drop(stream),
                    }
                    break;
                }
            }
        });
        (handle, saw_create)
    };

    let run_in_pty = |sock: &Path| -> (String, String) {
        let (mut master, slave) = open_pty();
        let mut child = Command::new(AXON)
            .env("AXON_SOCK", sock)
            .env("SHELL", &recovery_shell)
            .env_remove("AXON_PANE_ID")
            .env_remove("AXON_CONFIG")
            .env_remove("AXON_URL")
            .env_remove("TMUX")
            .env_remove("TMUX_PANE")
            .args(["wrap", "--fallback", "--", user_cmd.to_str().unwrap()])
            .stdin(slave.try_clone().unwrap())
            .stdout(slave)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Drain while the child runs: macOS discards unread PTY output once the
        // last slave descriptor closes.
        let reader = thread::spawn(move || {
            let mut out = Vec::new();
            let mut buf = [0u8; 4096];
            // Linux reports EIO at the end, macOS reports EOF.
            while let Ok(n) = master.read(&mut buf)
                && n > 0
            {
                out.extend_from_slice(&buf[..n]);
            }
            out
        });
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        let status = child.wait().unwrap();
        assert!(status.success(), "status={status:?} stderr={stderr}");
        let out = reader.join().unwrap();
        (String::from_utf8_lossy(&out).into_owned(), stderr)
    };

    // Case 1: Explicit `createOutcome: "not_created"` -> falls back to running user command directly.
    let sock1 = root.join("mock-not-created.sock");
    let (srv1, saw1) = spawn_mock(sock1.clone(), MockMode::DefiniteNotCreated);
    let (out1, err1) = run_in_pty(&sock1);
    srv1.join().unwrap();
    assert!(
        saw1.load(std::sync::atomic::Ordering::SeqCst),
        "must have reached POST /v1/panes; stderr={err1}"
    );
    assert!(out1.contains("USER_CMD_RAN"), "out={out1:?} err={err1:?}");
    assert!(
        user_marker.exists(),
        "explicit not_created rejection must fall back to user cmd"
    );
    fs::remove_file(&user_marker).unwrap();

    // Cases 2-4 (#64): Spawn timeout (504 uncertain), bare 400 without createOutcome,
    // and disconnect MUST NOT re-run user command and MUST open recovery shell.
    for (name, mode) in [
        ("mock-timeout.sock", MockMode::SpawnTimeoutUncertain),
        ("mock-bare-400.sock", MockMode::LegacyBare400),
        ("mock-drop.sock", MockMode::Disconnect),
    ] {
        let sock = root.join(name);
        let (srv, saw) = spawn_mock(sock.clone(), mode);
        let (out, err) = run_in_pty(&sock);
        srv.join().unwrap();
        assert!(
            saw.load(std::sync::atomic::Ordering::SeqCst),
            "{name}: must have reached POST /v1/panes; stderr={err}"
        );
        assert!(
            err.contains("create status uncertain"),
            "{name}: expected warning in stderr: {err:?}"
        );
        assert!(
            out.contains("RECOVERY_SHELL_ALIVE"),
            "{name}: out={out:?} err={err:?}"
        );
        assert!(
            !user_marker.exists(),
            "{name}: uncertain create failure must NOT re-run user command"
        );
    }
}
