//! What somebody meets who has just installed Axon.
#[path = "common/config.rs"]
mod config;
#[path = "common/guard.rs"]
mod guard;

use std::{
    fs,
    net::{TcpListener, TcpStream},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

/// The usual place of macOS has a name that is too long for the sockets below it.
fn home() -> guard::TestDir {
    let home = tempfile::Builder::new().prefix("axf").tempdir_in("/tmp");
    guard::TestDir::new(home.unwrap())
}

fn axon(home: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon"));
    command
        .env_clear()
        .env("HOME", home)
        .env("SHELL", "/bin/sh")
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null())
        .args(args);
    command
}

fn run(home: &Path, args: &[&str]) -> Output {
    axon(home, args).output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

struct Daemon(Child);

impl Daemon {
    fn start(home: &Path) -> Self {
        // The very first start has none. It knows no phone either.
        let path = home.join(".config/axon/config.toml");
        if path.exists() {
            config::assert_push_is_off(&path);
        }
        let mut command = axon(home, &["daemon"]);
        command.stdout(Stdio::null());
        command.stderr(fs::File::create(home.join("log")).unwrap());
        let daemon = Self(command.spawn().unwrap());
        eventually("the daemon answers", || {
            run(home, &["panes"]).status.success()
        });
        daemon
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // SAFETY: this child has not been waited for.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
        let _ = self.0.wait();
    }
}

fn configure(home: &Path, text: &str) {
    let dir = home.join(".config/axon");
    fs::create_dir_all(&dir).unwrap();
    config::write(&dir.join("config.toml"), text);
}

#[test]
fn the_first_start_leaves_a_file_with_the_defaults() {
    let home = home();
    let path = home.path().join(".config/axon/config.toml");
    // The usual port may be taken by the Axon of whoever runs this test.
    let daemon = Daemon::start(home.path());
    let first = fs::read_to_string(&path).unwrap();
    assert!(first.contains("\nlisten = \"127.0.0.1:7420\"\n"));
    let name = first.lines().find_map(|l| l.strip_prefix("node_id = "));
    let tree = text(&run(home.path(), &["tree", "--json"]).stdout);
    assert!(tree.contains(name.unwrap()), "{name:?}: {tree}");
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    drop(daemon);

    let mine = "# mine\nlisten = '127.0.0.1:0'\npush_relay_url = 'off'\n";
    fs::write(&path, mine).unwrap();
    drop(Daemon::start(home.path()));
    assert_eq!(fs::read_to_string(&path).unwrap(), mine);

    // A wrong path stays an error.
    let wrong = home.path().join("wrong.toml");
    let out = run(
        home.path(),
        &["--config", wrong.to_str().unwrap(), "daemon"],
    );
    assert!(!out.status.success() && !wrong.exists());
    assert!(text(&out.stderr).contains("cannot read"), "{out:?}");
}

#[test]
fn a_new_file_keeps_the_name_of_the_database() {
    let home = home();
    configure(home.path(), "node_id = 'older'\nlisten = '127.0.0.1:0'\n");
    drop(Daemon::start(home.path()));
    let path = home.path().join(".config/axon/config.toml");
    fs::remove_file(&path).unwrap();
    drop(Daemon::start(home.path()));
    let new = fs::read_to_string(&path).unwrap();
    assert!(new.contains("\nnode_id = \"older\"\n"), "{new}");
}

#[test]
fn without_a_daemon_every_command_says_how_to_start_it() {
    let home = home();
    for args in [&["tree"][..], &["peers"], &["new"], &["grep", "x"]] {
        let out = run(home.path(), args);
        let error = text(&out.stderr);
        assert!(!out.status.success());
        assert!(
            error.contains("Axon is not running on this machine"),
            "{error}"
        );
        assert!(error.contains("axon service install") && error.contains("axon daemon"));
    }
}

#[test]
fn a_wrong_file_is_named_with_line_and_key() {
    let home = home();
    configure(home.path(), "liste = 'hunter2'");
    for args in [&["daemon"][..], &["peers"], &["pair"]] {
        let error = text(&run(home.path(), args).stderr);
        let expected =
            ".config/axon/config.toml, line 2: unknown key `liste`. Did you mean `listen`?";
        assert!(error.contains(expected), "{error}");
        assert!(!error.contains("hunter2"));
    }
}

#[test]
fn a_taken_port_does_not_keep_the_daemon_from_running() {
    let home = home();
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = other.local_addr().unwrap();
    configure(home.path(), &format!("listen = '{address}'"));
    let _daemon = Daemon::start(home.path());

    let out = run(home.path(), &["peers"]);
    let warning = text(&out.stderr);
    assert!(out.status.success() && out.stdout.is_empty());
    let expected = format!("Axon is not listening on {address}: another program uses that port");
    assert!(warning.contains(&expected), "{warning}");
    // Several tries make one line.
    std::thread::sleep(Duration::from_secs(4));
    let log = || fs::read_to_string(home.path().join("log")).unwrap();
    assert_eq!(log().matches("not listening on").count(), 1);

    drop(other);
    eventually("the daemon listens", || {
        log().contains("listening on") && { TcpStream::connect(address).is_ok() }
    });
    eventually("nothing to say any more", || {
        run(home.path(), &["peers"]).stderr.is_empty()
    });
}

#[test]
fn a_second_daemon_is_told_about_the_first() {
    let home = home();
    configure(home.path(), "listen = '127.0.0.1:0'");
    let _daemon = Daemon::start(home.path());
    let error = text(&run(home.path(), &["daemon"]).stderr);
    assert!(error.contains("another Axon runs already"), "{error}");
}

#[test]
fn an_uninstalled_service_tells_of_the_windows_and_can_end_them() {
    let home = home();
    configure(home.path(), "listen = '127.0.0.1:0'");
    let daemon = Daemon::start(home.path());
    for _ in 0..2 {
        let out = run(home.path(), &["new", "--cmd", "sleep 1000"]);
        assert!(out.status.success(), "{out:?}");
    }
    let uninstall = |args: &[&str]| {
        let out = run(home.path(), &[&["service", "uninstall"][..], args].concat());
        assert!(out.status.success(), "{out:?}");
        text(&out.stdout) + &text(&out.stderr)
    };
    // This one runs without the service, so its windows are not left alone.
    assert!(uninstall(&["--end-windows"]).contains("Another Axon still runs"));
    drop(daemon);

    let said = uninstall(&[]);
    assert!(said.contains("2 windows are still running"), "{said}");
    assert!(said.contains("--end-windows"), "{said}");
    let said = uninstall(&["--end-windows"]);
    assert!(said.contains("All of them have ended"), "{said}");
    assert_eq!(uninstall(&["--end-windows"]), "");
}
