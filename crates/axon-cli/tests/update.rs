//! A whole update: from releases on a server of the test, signed with a key of
//! the test, by a daemon that a stand-in for systemd or launchd looks after.
mod common;
#[path = "common/config.rs"]
mod config;

use base64::{Engine, engine::general_purpose::STANDARD};
use common::free_tcp;
use reqwest::blocking::Client;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    env, fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, Mutex, OnceLock},
    thread::sleep,
    time::{Duration, Instant},
};

const TOKEN: &str = "test-client-token";
const OLD: &str = env!("CARGO_PKG_VERSION");
const NEW: &str = "99.1.0";
const WAIT: Duration = Duration::from_secs(40);
/// For a version that does not start.
const LIMIT: &str = "4";

#[track_caller]
fn eventually<T>(what: &str, mut look: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(start.elapsed() < WAIT, "timeout waiting for {what}");
        sleep(Duration::from_millis(30));
    }
}

fn write_program(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// This program, without what a debugger wants, which says that it is `version`.
fn program(version: &str) -> Vec<u8> {
    static SMALL: OnceLock<Vec<u8>> = OnceLock::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("axon");
    let small = SMALL.get_or_init(|| {
        fs::copy(env!("CARGO_BIN_EXE_axon"), &path).unwrap();
        let done = Command::new("strip").arg("-S").arg(&path).output();
        assert!(done.unwrap().status.success());
        fs::read(&path).unwrap()
    });
    let mark = format!("AXON-TEST-VERSION={OLD}");
    let mut bytes = small.clone();
    let places: Vec<usize> = (0..bytes.len() - mark.len())
        .filter(|&at| bytes[at..].starts_with(mark.as_bytes()))
        .collect();
    assert!(!places.is_empty());
    let new = format!("{:<22}", version);
    for at in places {
        let at = at + "AXON-TEST-VERSION=".len();
        bytes[at..at + new.len()].copy_from_slice(new.as_bytes());
    }
    if cfg!(target_os = "macos") {
        write_program(&path, &bytes);
        let sign = ["--force", "--sign", "-"];
        let done = Command::new("codesign").args(sign).arg(&path).output();
        assert!(done.unwrap().status.success());
        return fs::read(&path).unwrap();
    }
    bytes
}

fn new_version() -> &'static [u8] {
    static NEW_PROGRAM: OnceLock<Vec<u8>> = OnceLock::new();
    NEW_PROGRAM.get_or_init(|| program(NEW))
}

fn package(version: &str, program: &[u8]) -> (String, Vec<u8>) {
    let system = match env::consts::OS {
        "macos" => "apple-darwin",
        _ => "unknown-linux-musl",
    };
    let name = format!("axon-v{version}-{}-{system}", env::consts::ARCH);
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join(&name)).unwrap();
    write_program(&dir.path().join(&name).join("axon"), program);
    let packed = Command::new("tar")
        .env("GZIP", "-1")
        .arg("-C")
        .arg(dir.path())
        .args(["-czf", "-", &name])
        .output()
        .unwrap();
    assert!(packed.status.success());
    (format!("{name}.tar.gz"), packed.stdout)
}

struct Releases {
    base: String,
    key: Ed25519KeyPair,
    files: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    /// Ends the connection after so many bytes of a package.
    cut: Arc<Mutex<Option<usize>>>,
}

impl Releases {
    fn new() -> Self {
        let random = ring::rand::SystemRandom::new();
        let key = Ed25519KeyPair::generate_pkcs8(&random).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let releases = Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            key,
            files: Arc::default(),
            cut: Arc::default(),
        };
        let (files, cut) = (releases.files.clone(), releases.cut.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
                let first = lines.next().unwrap().unwrap();
                let path = first.split(' ').nth(1).unwrap().to_owned();
                let _ = lines.find(|line| line.as_ref().is_ok_and(String::is_empty));
                let file = files.lock().unwrap().get(&path).cloned();
                let head = match &file {
                    Some(to) if path == "/releases/latest" => format!(
                        "302 Found\r\nLocation: {}\r\nContent-Length: 0",
                        String::from_utf8_lossy(to)
                    ),
                    Some(file) => format!("200 OK\r\nContent-Length: {}", file.len()),
                    None => "404 Not Found\r\nContent-Length: 0".into(),
                };
                let head = format!("HTTP/1.1 {head}\r\nConnection: close\r\n\r\n");
                let _ = stream.write_all(head.as_bytes());
                if let Some(file) = file.filter(|_| path != "/releases/latest") {
                    let is_package = path.ends_with(".tar.gz");
                    let end = cut.lock().unwrap().filter(|_| is_package);
                    let _ = stream.write_all(&file[..end.unwrap_or(file.len())]);
                }
            }
        });
        releases
    }

    fn put(&self, version: &str, name: &str, bytes: &[u8]) {
        let path = format!("/releases/download/v{version}/{name}");
        self.files.lock().unwrap().insert(path, bytes.into());
    }

    fn remove(&self, version: &str, name: &str) {
        let path = format!("/releases/download/v{version}/{name}");
        self.files.lock().unwrap().remove(&path).unwrap();
    }

    fn list(&self, version: &str, name: &str, package: &[u8]) {
        let sum = Sha256::digest(package);
        let sum: String = sum.iter().map(|b| format!("{b:02x}")).collect();
        let row = format!("{sum}  {name}\n");
        self.put(version, "SHA256SUMS.txt", row.as_bytes());
    }

    /// The name of its package.
    fn publish(&self, version: &str, program: &[u8]) -> String {
        let (name, package) = package(version, program);
        self.list(version, &name, &package);
        let signature = STANDARD.encode(self.key.sign(&package));
        self.put(version, &format!("{name}.sig"), signature.as_bytes());
        self.put(version, &name, &package);
        let latest = format!("/releases/tag/v{version}");
        let mut files = self.files.lock().unwrap();
        files.insert("/releases/latest".into(), latest.into());
        name
    }
}

/// What the service does with the daemon, without the one of this machine.
const MANAGER: &str = r#"#!/bin/sh
state=$HOME/service
start() {
    [ -e "$state/on" ] && return
    # The update dies just before the daemon would start.
    [ -e "$state/cut" ] && rm "$state/cut" && kill -9 $PPID && exit 1
    : > "$state/on"
    : > "$state/runs"
    nohup sh -c '
        while [ -e "$1/on" ]; do
            # A version that does not start.
            if [ -e "$1/broken" ] && "$HOME/.local/bin/axon" --version | grep -qf "$1/broken"; then
                sleep 0.2
                continue
            fi
            "$HOME/.local/bin/axon" daemon >> "$1/log" 2>&1 &
            echo $! > "$1/pid"
            wait
            rm "$1/pid"
            sleep 0.2
        done
        rm "$1/runs"' - "$state" > /dev/null 2>&1 &
    until [ -s "$state/pid" ] || [ -e "$state/broken" ]; do sleep 0.02; done
}
# Not before the last daemon has ended, also one that has only just begun.
stop() {
    rm -f "$state/on"
    while [ -e "$state/runs" ]; do
        [ -s "$state/pid" ] && kill "$(cat "$state/pid")"
        sleep 0.05
    done 2> /dev/null
}
echo "$*" >> "$state/calls"
case "$*" in *restart* | kickstart*) while [ -e "$state/hold" ]; do sleep 0.02; done ;; esac
case ${0##*/} in
loginctl) exit 1 ;;
systemctl)
    case $2 in
    start) start ;;
    stop | disable) stop ;;
    restart) stop; start ;;
    esac ;;
launchctl)
    case $1 in
    bootstrap) [ -e "$state/on" ] && exit 37; start ;;
    bootout) [ -e "$state/on" ] || exit 113; stop ;;
    print) [ -e "$state/on" ] || exit 113 ;;
    kickstart)
        [ -e "$state/on" ] || exit 113
        if [ "$2" = -k ]; then stop; start; fi ;;
    esac ;;
esac
exit 0
"#;

/// Ends whatever runs from the folder of a machine once nobody holds this any
/// more, also if the test was killed and nothing of it could be dropped.
struct Guard(Child);

impl Guard {
    fn of(home: &Path) -> Self {
        // It names the folder nowhere else, or it would find itself.
        let script = "read -r home; read -r end
            for n in 1 2 3 4 5 6 7 8 9; do pkill -KILL -f \"^([^ ]*sh .*)?$home/\" || exit 0; sleep 0.1; done";
        let mut guard = Command::new("sh")
            .args(["-c", script])
            .stdin(Stdio::piped())
            // Whoever kills the group of the test does not mean this one.
            .process_group(0)
            .spawn()
            .unwrap();
        writeln!(guard.stdin.as_mut().unwrap(), "{}", home.display()).unwrap();
        Self(guard)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        drop(self.0.stdin.take());
        let _ = self.0.wait();
    }
}

/// What still runs with this as its home.
fn processes_of(home: &Path) -> Vec<String> {
    if cfg!(not(target_os = "linux")) {
        let pattern = format!("{}/", home.display());
        let found = Command::new("pgrep").args(["-fl", &pattern]).output();
        let found = String::from_utf8(found.unwrap().stdout).unwrap();
        return found.lines().map(str::to_owned).collect();
    }
    let wanted = format!("HOME={}", home.display());
    let mut found = Vec::new();
    for process in fs::read_dir("/proc").unwrap().flatten() {
        let read = |name| fs::read(process.path().join(name)).unwrap_or_default();
        if read("environ")
            .split(|&b| b == 0)
            .any(|v| v == wanted.as_bytes())
        {
            let command = String::from_utf8_lossy(&read("cmdline")).replace('\0', " ");
            found.push(format!("{} {command}", process.file_name().display()));
        }
    }
    found
}

struct Machine {
    id: &'static str,
    guard: Option<Guard>,
    home: tempfile::TempDir,
    addr: SocketAddr,
    http: Client,
    releases: String,
    key: String,
}

impl Machine {
    /// With the old version, which runs as a service.
    fn new(id: &'static str, releases: &Releases) -> Self {
        Self::with_peers(id, free_tcp(), "", releases)
    }

    fn with_peers(id: &'static str, addr: SocketAddr, peers: &str, releases: &Releases) -> Self {
        // The usual place of macOS is too long for the sockets below it.
        let home = tempfile::Builder::new().prefix("axu").tempdir_in("/tmp");
        let home = home.unwrap();
        for dir in [".local/bin", ".config/axon", "service", "fake"] {
            fs::create_dir_all(home.path().join(dir)).unwrap();
        }
        for name in ["systemctl", "loginctl", "launchctl"] {
            write_program(&home.path().join("fake").join(name), MANAGER.as_bytes());
        }
        config::write(
            &home.path().join(".config/axon/config.toml"),
            &format!(
                "node_id = '{id}'\nlisten = '{addr}'\nauth_token = '{TOKEN}'\n\
                 cluster_secret = 'test-peer-secret'\nlanguage = 'en'\n"
            ),
        );
        fs::write(home.path().join(".config/axon/peers.toml"), peers).unwrap();
        let machine = Self {
            id,
            guard: Some(Guard::of(home.path())),
            home,
            addr,
            http: Client::builder().no_proxy().timeout(WAIT).build().unwrap(),
            releases: releases.base.clone(),
            key: STANDARD.encode(releases.key.public_key()),
        };
        write_program(&machine.program(), &program(OLD));
        config::assert_push_is_off(&machine.path(".config/axon/config.toml"));
        let out = machine.axon(&["service", "install"]);
        assert!(out.status.success(), "{out:?}");
        machine.answers(OLD);
        machine
    }

    fn path(&self, name: &str) -> PathBuf {
        self.home.path().join(name)
    }

    fn program(&self) -> PathBuf {
        self.path(".local/bin/axon")
    }

    fn command(&self, program: &str) -> Command {
        let mut command = Command::new(program);
        let path = format!("{}:/usr/bin:/bin", self.path("fake").display());
        command
            .env_clear()
            .env("HOME", self.home.path())
            .env("SHELL", "/bin/sh")
            .env("PATH", path)
            .env("AXON_TEST_UPDATE_URL", &self.releases)
            .env("AXON_TEST_UPDATE_KEY", &self.key)
            .env("AXON_TEST_UPDATE_LIMIT", LIMIT)
            .current_dir(self.home.path())
            .stdin(Stdio::null());
        command
    }

    fn axon(&self, args: &[&str]) -> Output {
        let mut command = self.command(self.program().to_str().unwrap());
        command.args(args).output().unwrap()
    }

    fn said(&self, args: &[&str]) -> String {
        let out = self.axon(args);
        assert!(out.status.success(), "{args:?}: {out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    fn version(&self) -> Option<String> {
        let url = format!("http://{}/v1/health", self.addr);
        let answer: Value = self.http.get(url).send().ok()?.json().ok()?;
        answer["version"].as_str().map(str::to_owned)
    }

    #[track_caller]
    fn answers(&self, version: &str) {
        eventually(&format!("{} to run {version}", self.id), || {
            self.version().filter(|v| v == version)
        });
    }

    fn update_of(&self, host: &str, begin: bool) -> Option<(u16, Value)> {
        let url = format!("http://{}/v1/machines/{host}/update", self.addr);
        let request = match begin {
            true => self.http.post(url).json(&json!({})),
            false => self.http.get(url),
        };
        let answer = request.bearer_auth(TOKEN).send().ok()?;
        Some((answer.status().as_u16(), answer.json().ok()?))
    }

    /// Of the update of `host`, started and seen from here.
    #[track_caller]
    fn update(&self, host: &str) -> Value {
        let (status, begun) = self.update_of(host, true).unwrap();
        assert_eq!(status, 200, "{begun}");
        self.end_of_update(host)
    }

    #[track_caller]
    fn end_of_update(&self, host: &str) -> Value {
        eventually("the end of the update", || {
            let (_, now) = self.update_of(host, false)?;
            let stage = now["update"]["stage"].as_str()?.to_owned();
            ["done", "failed"].contains(&stage.as_str()).then_some(now)
        })
    }

    fn pid(&self) -> i32 {
        let pid = fs::read_to_string(self.path("service/pid")).unwrap();
        pid.trim().parse().unwrap()
    }

    fn state(&self, name: &str) -> PathBuf {
        self.path(".local/state/axon").join(name)
    }

    fn db(&self) -> Connection {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY;
        Connection::open_with_flags(self.state("axon.db"), flags).unwrap()
    }

    fn epoch(&self) -> i64 {
        let sql = "SELECT log_epoch FROM meta";
        self.db().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    /// Nothing is left of an update, whether it went well or not.
    #[track_caller]
    fn is_tidy(&self) {
        let names = |dir: &Path| -> Vec<String> {
            let files = fs::read_dir(dir).unwrap().flatten();
            files
                .map(|file| file.file_name().into_string().unwrap())
                .collect()
        };
        assert_eq!(names(&self.path(".local/bin")), ["axon"]);
        assert!(!self.state(".axon-update-backup").exists());
    }

    /// An agent that echoes what it gets, and works on something.
    fn busy_agent(&self) -> Agent<'_> {
        write_program(&self.path("codex"), &fs::read("/bin/cat").unwrap());
        if cfg!(target_os = "macos") {
            let sign = ["--force", "--sign", "-"];
            let mut codesign = Command::new("codesign");
            let done = codesign.args(sign).arg(self.path("codex")).output();
            assert!(done.unwrap().status.success());
        }
        let command = "stty raw -echo; printf '› \\r\\n'; exec $HOME/codex";
        let agent = Agent {
            machine: self,
            key: self.said(&["new", "--name", "agent", "--cmd", command]),
        };
        eventually("the agent", || {
            agent.row().filter(|_| agent.is_foreground())
        });
        agent.hook("SessionStart");
        agent.hook("UserPromptSubmit");
        agent
    }

    fn document(&self, name: &str) -> PathBuf {
        self.path(&format!("docs/axon-channel/{name}.md"))
    }

    /// Its ID. The agent gets it as soon as it rests.
    fn dispatch(&self, agent: &Agent, name: &str) -> String {
        let document = self.document(name);
        fs::create_dir_all(document.parent().unwrap()).unwrap();
        fs::write(&document, format!("# {name}\n\n## Task\n\n{name}\n")).unwrap();
        let receipt = self.said(&["dispatch", &agent.key, document.to_str().unwrap(), name]);
        assert!(!receipt.contains("blocked"), "{receipt}");
        let sql = "SELECT dispatch_id FROM dispatches ORDER BY rowid DESC LIMIT 1";
        self.db().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    /// Whether its report is still to come, and how many alerts there were about it.
    fn is_open(&self, dispatch: &str) -> (bool, u32) {
        let sql = "SELECT watch_closed=0,(SELECT count(*) FROM watchdog_dedup AS alert
                                         WHERE alert.dispatch_id=task.dispatch_id)
                   FROM dispatches AS task WHERE dispatch_id=? AND status='delivered'";
        let row = |r: &rusqlite::Row| Ok((r.get(0)?, r.get(1)?));
        self.db().query_row(sql, [dispatch], row).unwrap()
    }

    fn status_of(&self, dispatch: &str) -> String {
        let sql = "SELECT status FROM dispatches WHERE dispatch_id=?";
        self.db()
            .query_row(sql, [dispatch], |r| r.get(0))
            .unwrap_or_default()
    }
}

struct Agent<'a> {
    machine: &'a Machine,
    key: String,
}

impl Agent<'_> {
    /// Of the process.
    fn row(&self) -> Option<(String, u32)> {
        let sql = "SELECT instance_id,child_pid FROM pane_instances
                   WHERE pane_key=? AND lifecycle_state='live'";
        let row = |r: &rusqlite::Row| Ok((r.get(0)?, r.get(1)?));
        self.machine.db().query_row(sql, [&self.key], row).ok()
    }

    fn is_foreground(&self) -> bool {
        let m = self.machine;
        let url = format!("http://{}/v1/panes/{}/processes", m.addr, self.key);
        let answer = m.http.get(url).bearer_auth(TOKEN).send().unwrap();
        let processes: Value = answer.json().unwrap_or_default();
        let mut rows = processes["processes"].as_array().into_iter().flatten();
        rows.any(|p| p["comm"] == "codex")
    }

    fn hook(&self, event: &str) {
        let payload = json!({"hook_event_name": event, "prompt": "work"});
        self.report("codex", payload);
    }

    fn report(&self, provider: &str, payload: Value) {
        let client = Client::builder().no_proxy().timeout(WAIT);
        let client = client.unix_socket(self.machine.socket()).build().unwrap();
        let body = json!({
            "provider": provider,
            "paneId": self.key.split_once(':').unwrap().1,
            "instanceId": self.row().unwrap().0,
            "payload": payload,
        });
        let answer = client.post("http://localhost/internal/hook").json(&body);
        let answer: Value = answer.send().unwrap().json().unwrap();
        assert_eq!(answer["accepted"], true, "{answer}");
    }
}

impl Machine {
    fn socket(&self) -> PathBuf {
        let usual = axon_proto::config::NodeConfig::default().unix_socket;
        self.path(usual.strip_prefix("~/").unwrap())
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        if std::thread::panicking() {
            for name in [
                "service/log",
                "service/calls",
                ".local/state/axon/update.log",
            ] {
                let text = fs::read_to_string(self.path(name)).unwrap_or_default();
                let from = text.len().saturating_sub(4000);
                eprintln!(
                    "== {} {name}\n{}",
                    self.id,
                    text.get(from..).unwrap_or(&text)
                );
            }
        }
        let _ = self.axon(&["service", "uninstall", "--end-windows"]);
        let start = Instant::now();
        let mut left = processes_of(self.home.path());
        while !left.is_empty() && start.elapsed() < Duration::from_secs(5) {
            sleep(Duration::from_millis(50));
            left = processes_of(self.home.path());
        }
        drop(self.guard.take());
        if !std::thread::panicking() {
            assert!(left.is_empty(), "{} has left {left:#?}", self.id);
        }
    }
}

/// As at a time limit: nothing in it can clean up.
#[test]
fn a_test_that_is_killed_leaves_nothing_behind() {
    const TELL: &str = "AXON_TEST_TELL_HOME";
    if let Some(file) = env::var_os(TELL) {
        let machine = Machine::new("studio", &Releases::new());
        let _agent = machine.busy_agent();
        fs::write(file, machine.home.path().to_str().unwrap()).unwrap();
        sleep(WAIT);
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("home");
    let mut test = Command::new(env::current_exe().unwrap())
        .args(["--exact", "a_test_that_is_killed_leaves_nothing_behind"])
        .env(TELL, &file)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let home = eventually("the home of the other test", || {
        fs::read_to_string(&file)
            .ok()
            .filter(|home| !home.is_empty())
    });
    let home = PathBuf::from(home);
    // The service, the daemon, the window and the agent in it.
    assert!(processes_of(&home).len() >= 4, "{:?}", processes_of(&home));
    test.kill().unwrap();
    test.wait().unwrap();
    eventually("the end of all", || {
        processes_of(&home).is_empty().then_some(())
    });
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn an_update_keeps_the_windows_and_the_messages() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let agent = machine.busy_agent();
    let before = agent.row().unwrap();
    // It works on one task, and another one waits for the end of that.
    agent.hook("Stop");
    let task = machine.dispatch(&agent, "under-way");
    eventually("the task", || {
        (machine.status_of(&task) == "delivered").then_some(())
    });
    agent.hook("UserPromptSubmit");
    let message = machine.dispatch(&agent, "before-the-update");
    assert_eq!(machine.status_of(&message), "queued");
    assert_eq!(machine.is_open(&task), (true, 0));
    // Of somebody else, whatever it is called.
    fs::create_dir(machine.state("update-backup")).unwrap();
    fs::write(machine.state("update-backup/file"), "mine").unwrap();

    let (_, now) = machine.update_of("studio", false).unwrap();
    assert_eq!(now, json!({"version": OLD, "kind": "own"}));
    // Whoever clicks twice or comes from elsewhere gets the same update. It
    // waits for the server meanwhile.
    let held = releases.files.lock().unwrap();
    for _ in 0..3 {
        let (status, begun) = machine.update_of("studio", true).unwrap();
        assert_eq!(status, 200, "{begun}");
        assert_eq!(begun["update"]["stage"], "downloading", "{begun}");
    }
    for args in [
        &["update"][..],
        &["service", "restart"],
        &["service", "stop"],
    ] {
        let out = machine.axon(args);
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?}: {said}");
        assert!(
            said.contains("`axon service` runs") || said.contains("is being updated"),
            "{said}"
        );
    }
    drop(held);
    let done = machine.end_of_update("studio");
    assert_eq!(done["version"], NEW, "{done}");
    assert_eq!(done["update"], json!({"stage": "done", "version": NEW}));
    machine.answers(NEW);
    assert_eq!(fs::read(machine.program()).unwrap(), new_version());
    machine.is_tidy();
    assert!(!machine.state(".axon-update-undone").exists());
    let other = fs::read(machine.state("update-backup/file")).unwrap();
    assert_eq!(other, b"mine");

    // The same process in the same window, and the message arrives.
    assert_eq!(agent.row().unwrap(), before);
    assert_eq!(machine.status_of(&message), "queued");
    // Its report is still awaited, and the update was no sign that something is wrong.
    assert_eq!(machine.is_open(&task), (true, 0));
    let document = machine.document("under-way");
    let report = ["reply", "-", document.to_str().unwrap(), "DONE: it goes on"];
    machine.said(&[&report[..], &["--dispatch-id", &task]].concat());
    assert_eq!(machine.is_open(&task), (false, 0));
    agent.hook("Stop");
    eventually("the message", || {
        let shown = machine.said(&["peek", &agent.key]);
        shown.contains("before-the-update").then_some(())
    });

    // Its process ends with it, although an older version has started it.
    let shims = || {
        let mut all = processes_of(machine.home.path());
        all.retain(|process| process.contains("axon shim"));
        all.len()
    };
    assert_eq!(shims(), 1);
    machine.said(&["kill", &agent.key]);
    eventually("the end of the window", || (shims() == 0).then_some(()));

    // There is nothing newer now.
    let pid = machine.pid();
    assert_eq!(machine.update("studio")["update"]["stage"], "done");
    let said = machine.said(&["update"]);
    assert!(said.contains("is the newest version"), "{said}");
    assert_eq!(machine.pid(), pid);
}

/// It says who it is, ruins the database and ends.
fn ruin() -> String {
    format!(
        "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo axon {NEW}; exit; }}\n\
         cd \"$HOME/.local/state/axon\" || exit\n\
         rm -f axon.db-shm\necho ruined > axon.db\necho ruined > axon.db-wal\n\
         echo ran >> \"$HOME/ran\"\nexit 1\n"
    )
}

#[test]
fn a_version_that_does_not_start_goes_and_takes_nothing_with_it() {
    let releases = Releases::new();
    releases.publish(NEW, ruin().as_bytes());
    let machine = Machine::new("studio", &releases);
    let agent = machine.busy_agent();
    let before = agent.row().unwrap();
    let messages: Vec<String> = (0..20)
        .map(|n| machine.dispatch(&agent, &format!("message-{n}")))
        .collect();
    let epoch = machine.epoch();
    let inode = fs::metadata(machine.program()).unwrap().ino();

    let end = machine.update("studio");
    assert!(machine.path("ran").exists());
    assert_eq!(end["version"], OLD, "{end}");
    assert_eq!(end["update"]["stage"], "failed", "{end}");
    assert_eq!(end["update"]["reason"], "start", "{end}");
    assert_eq!(end["update"]["version"], NEW, "{end}");
    machine.answers(OLD);
    assert_eq!(fs::metadata(machine.program()).unwrap().ino(), inode);
    machine.is_tidy();
    let ruined = fs::read(machine.state(".axon-update-undone/db")).unwrap();
    assert_eq!(ruined, b"ruined\n");
    let check = "PRAGMA integrity_check";
    let check: String = machine.db().query_row(check, [], |r| r.get(0)).unwrap();
    assert_eq!(check, "ok");
    // Events that others have seen of the new version keep their numbers.
    assert!(machine.epoch() > epoch);

    assert_eq!(agent.row().unwrap(), before);
    for message in &messages {
        assert_eq!(machine.status_of(message), "queued");
    }
    agent.hook("Stop");
    eventually("the first message", || {
        let shown = machine.said(&["peek", &agent.key]);
        shown.contains("message-0").then_some(())
    });
}

/// An agent that is put to sleep, and what tells of it.
struct Sleeper<'a>(Agent<'a>);

impl<'a> Sleeper<'a> {
    fn new(machine: &'a Machine) -> Self {
        let pi = machine.path("pi");
        write_program(&pi, &fs::read("/bin/cat").unwrap());
        if cfg!(target_os = "macos") {
            let sign = ["--force", "--sign", "-"];
            let done = Command::new("codesign").args(sign).arg(&pi).output();
            assert!(done.unwrap().status.success());
        }
        fs::write(machine.path("talk.jsonl"), "{}\n").unwrap();
        let command = "stty raw -echo; exec $HOME/pi";
        let agent = Agent {
            machine,
            key: machine.said(&["new", "--name", "sleeper", "--cmd", command]),
        };
        let sleeper = Self(agent);
        eventually("the agent", || {
            sleeper.0.row().filter(|_| sleeper.runs() == 1)
        });
        sleeper.tells();
        // The next launch finds this one, which does not take the options for files.
        fs::create_dir(machine.path("real")).unwrap();
        fs::rename(&pi, machine.path("real/pi")).unwrap();
        let next = "#!/bin/sh\nstty raw -echo; printf '\\033[?2004h'; exec \"$HOME/real/pi\"\n";
        write_program(&pi, next.as_bytes());
        eventually("sleep", || {
            let out = machine.axon(&["sleep", &sleeper.0.key]);
            out.status.success().then_some(())
        });
        assert_eq!(sleeper.runs(), 0);
        sleeper.sleeps();
        sleeper
    }

    /// How many processes of the agent there are.
    fn runs(&self) -> usize {
        let mut all = processes_of(self.0.machine.home.path());
        // Not whoever starts it.
        all.retain(|process| {
            let words: Vec<_> = process.split_whitespace().collect();
            matches!(words[..], [_, program] if program.ends_with("/pi"))
        });
        all.len()
    }

    fn state(&self) -> Option<String> {
        let sql = "SELECT state FROM sleeping_agents WHERE pane_key=?";
        let db = self.0.machine.db();
        db.query_row(sql, [&self.0.key], |r| r.get(0)).ok()
    }

    #[track_caller]
    fn sleeps(&self) {
        assert_eq!(self.state().as_deref(), Some("asleep"));
        let sql = "PRAGMA user_version";
        let version = |r: &rusqlite::Row| r.get::<_, u32>(0);
        let version = self.0.machine.db().query_row(sql, [], version);
        // Older versions stay out.
        assert!(version.unwrap() > 1000);
    }

    fn tells(&self) {
        let talk = self.0.machine.path("talk.jsonl");
        self.0.report(
            "pi",
            json!({"hook_event_name": "session_start", "sessionId": "talk", "transcript_path": talk}),
        );
    }

    /// A message arrives in the same conversation, and only one process has it.
    #[track_caller]
    fn wakes_up(&self) {
        let machine = self.0.machine;
        let message = machine.dispatch(&self.0, "good-morning");
        eventually("the next launch", || (self.runs() == 1).then_some(()));
        self.tells();
        eventually("the agent to be awake", || {
            self.state().is_none().then_some(())
        });
        eventually("the message", || {
            let shown = machine.said(&["peek", &self.0.key]);
            shown.contains("good-morning").then_some(())
        });
        // Its text is there a moment before Return.
        eventually("its delivery", || {
            (machine.status_of(&message) == "delivered").then_some(())
        });
        assert_eq!(self.runs(), 1);
    }
}

#[test]
fn who_sleeps_still_does_after_an_update_and_wakes_up() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let sleeper = Sleeper::new(&machine);
    assert_eq!(machine.update("studio")["update"]["stage"], "done");
    machine.answers(NEW);
    machine.is_tidy();
    sleeper.sleeps();
    sleeper.wakes_up();
}

#[test]
fn who_sleeps_still_does_after_the_old_version_is_back() {
    let releases = Releases::new();
    releases.publish(NEW, ruin().as_bytes());
    let machine = Machine::new("studio", &releases);
    let sleeper = Sleeper::new(&machine);
    let end = machine.update("studio");
    assert!(machine.path("ran").exists());
    assert_eq!(end["update"]["reason"], "start", "{end}");
    machine.answers(OLD);
    sleeper.sleeps();
    sleeper.wakes_up();
}

/// The new version works for a while on the same database, but is not taken for what
/// it should be. Somebody wants the agent just then.
#[test]
fn nobody_wakes_up_for_a_version_that_goes_again() {
    const OTHER: &str = "98.0.0";
    let releases = Releases::new();
    let odd = format!(
        "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo axon {NEW}; exit; }}\nexec \"$HOME/other/axon\" \"$@\"\n"
    );
    releases.publish(NEW, odd.as_bytes());
    let machine = Machine::new("studio", &releases);
    fs::create_dir(machine.path("other")).unwrap();
    write_program(&machine.path("other/axon"), &program(OTHER));
    let sleeper = Sleeper::new(&machine);
    let (status, begun) = machine.update_of("studio", true).unwrap();
    assert_eq!(status, 200, "{begun}");
    machine.answers(OTHER);
    let url = format!("http://{}/v1/panes/{}/wake", machine.addr, sleeper.0.key);
    let wake = machine.http.post(url).bearer_auth(TOKEN).json(&json!({}));
    let asked = std::thread::spawn(move || wake.send().is_ok_and(|a| a.status().is_success()));
    let end = eventually("the old version", || {
        assert_eq!(
            sleeper.runs(),
            0,
            "it runs without the old version knowing of it"
        );
        let (_, now) = machine.update_of("studio", false)?;
        (now["update"]["stage"] == "failed").then_some(now)
    });
    assert_eq!(end["update"]["reason"], "start", "{end}");
    machine.answers(OLD);
    assert!(!asked.join().unwrap());
    sleeper.sleeps();
    sleeper.wakes_up();
}

/// The new program is there, but nothing has started it.
fn cut_off(machine: &Machine) {
    fs::write(machine.path("service/cut"), "").unwrap();
    let out = machine.axon(&["update"]);
    assert!(!out.status.success(), "{out:?}");
    assert_eq!(fs::read(machine.program()).unwrap(), new_version());
    assert!(!machine.path("service/on").exists());
    assert_eq!(machine.version(), None);
}

#[test]
fn after_an_update_that_was_cut_off_the_next_one_starts_the_service() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let agent = machine.busy_agent();
    let before = agent.row().unwrap();
    let message = machine.dispatch(&agent, "before-the-update");
    cut_off(&machine);

    let said = machine.said(&["update"]);
    assert!(said.contains("was cut off"), "{said}");
    machine.answers(NEW);
    machine.is_tidy();
    assert_eq!(agent.row().unwrap(), before);
    assert_eq!(machine.status_of(&message), "queued");

    // The user has stopped this one, so it stays off.
    machine.said(&["service", "stop"]);
    machine.said(&["update"]);
    assert!(!machine.path("service/on").exists());
    assert_eq!(machine.version(), None);
}

#[test]
fn after_an_update_that_was_cut_off_a_version_that_does_not_start_goes() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let agent = machine.busy_agent();
    let message = machine.dispatch(&agent, "before-the-update");
    cut_off(&machine);
    fs::write(machine.path("service/broken"), NEW).unwrap();

    let out = machine.axon(&["update"]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{said}");
    assert!(said.contains("The old version comes back"), "{said}");
    assert!(!said.contains("NOT BACK"), "{said}");
    machine.answers(OLD);
    machine.is_tidy();
    fs::remove_file(machine.path("service/broken")).unwrap();
    assert!(machine.state(".axon-update-undone/db").exists());
    let (_, now) = machine.update_of("studio", false).unwrap();
    assert_eq!(now["update"]["reason"], "start", "{now}");
    assert_eq!(machine.status_of(&message), "queued");

    // Cut off on its way back, as by a loss of power: the new version, which
    // comes with the machine, leaves the database alone.
    cut_off(&machine);
    let new = machine.state(".axon-update-backup/new");
    fs::create_dir(&new).unwrap();
    fs::rename(machine.state("axon.db"), new.join("db")).unwrap();
    let _ = fs::rename(machine.state("axon.db-wal"), new.join("db-wal"));
    fs::rename(
        machine.state(".axon-update-backup/db"),
        machine.state("axon.db"),
    )
    .unwrap();
    let old = fs::read(machine.state("axon.db")).unwrap();
    machine.said(&["service", "start"]);
    eventually("the daemon to refuse", || {
        let log = fs::read_to_string(machine.path("service/log")).unwrap();
        log.contains("cut off while the old version came back")
            .then_some(())
    });
    assert_eq!(machine.version(), None);
    assert_eq!(fs::read(machine.state("axon.db")).unwrap(), old);
    let out = machine.axon(&["update"]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("cut off on its way back"), "{said}");
    assert!(!said.contains("NOT BACK"), "{said}");
    machine.answers(OLD);
    machine.is_tidy();
    assert_eq!(machine.status_of(&message), "queued");
}

#[test]
fn no_update_begins_while_the_service_restarts() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    // One that was killed says for ever that it runs.
    let stale = json!({"stage": "installing", "version": NEW}).to_string();
    fs::write(machine.state("update.json"), stale).unwrap();
    let hold = machine.path("service/hold");
    fs::write(&hold, "").unwrap();
    let mut restart = machine.command(machine.program().to_str().unwrap());
    let mut restart = restart.args(["service", "restart"]).spawn().unwrap();
    eventually("the restart", || {
        let calls = fs::read_to_string(machine.path("service/calls")).unwrap();
        let mut calls = calls.lines();
        let is_there = calls.any(|call| call.contains("restart") || call.starts_with("kickstart"));
        is_there.then_some(())
    });
    let out = machine.axon(&["update"]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{said}");
    assert!(said.contains("`axon service` runs"), "{said}");
    assert_eq!(machine.update_of("studio", true).unwrap().0, 409);
    let (_, now) = machine.update_of("studio", false).unwrap();
    assert_eq!(now["update"]["reason"], "interrupted", "{now}");
    fs::remove_file(&hold).unwrap();
    assert!(restart.wait().unwrap().success());
    machine.answers(OLD);
    assert_eq!(machine.update("studio")["version"], NEW);
}

/// Whatever is wrong with a package, the daemon does not even notice.
#[test]
fn nothing_changes_for_a_package_that_is_not_right() {
    let releases = Releases::new();
    let machine = Machine::new("studio", &releases);
    let pid = machine.pid();
    let inode = fs::metadata(machine.program()).unwrap().ino();
    let refused = |case: &str, reason: &str| {
        let end = machine.update("studio");
        assert_eq!(end["update"]["stage"], "failed", "{case}: {end}");
        assert_eq!(end["update"]["reason"], reason, "{case}: {end}");
        // Neither the daemon nor its file, and also not from a terminal.
        assert!(!machine.axon(&["update"]).status.success(), "{case}");
        assert_eq!(machine.pid(), pid, "{case}");
        assert_eq!(machine.version().as_deref(), Some(OLD), "{case}");
        let now = fs::metadata(machine.program()).unwrap().ino();
        assert_eq!(now, inode, "{case}");
        machine.is_tidy();
    };
    refused("no release", "network");

    let name = releases.publish(NEW, new_version());
    let signature = format!("{name}.sig");
    releases.remove(NEW, &signature);
    refused("no signature", "network");
    releases.put(NEW, &signature, b"");
    refused("an empty signature", "signature");
    let (_, package) = package(NEW, new_version());
    let foreign = Releases::new().key.sign(&package);
    releases.put(NEW, &signature, STANDARD.encode(foreign).as_bytes());
    refused("the signature of somebody else", "signature");

    releases.publish(NEW, new_version());
    let mut changed = package.clone();
    *changed.last_mut().unwrap() ^= 1;
    releases.put(NEW, &name, &changed);
    refused("a changed package", "signature");
    releases.list(NEW, &name, &changed);
    refused("a changed package with a new list", "signature");

    releases.publish(NEW, new_version());
    *releases.cut.lock().unwrap() = Some(100_000);
    refused("a download that ends too early", "network");
    *releases.cut.lock().unwrap() = None;

    // An old version, signed long ago, under the name of a new one.
    releases.publish(NEW, &program("0.0.1"));
    refused("another version", "other");
    releases.publish(NEW, b"no program");
    refused("no program", "other");

    // Root can write everywhere.
    // SAFETY: geteuid takes no arguments and has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        releases.publish(NEW, new_version());
        let bin = machine.path(".local/bin");
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o555)).unwrap();
        refused("a folder that is read-only", "noPermission");
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

#[test]
fn an_older_version_is_not_installed() {
    let releases = Releases::new();
    releases.publish("0.0.1", &program("0.0.1"));
    let machine = Machine::new("studio", &releases);
    let pid = machine.pid();
    let end = machine.update("studio");
    assert_eq!(end["update"], json!({"stage": "done", "version": OLD}));
    assert_eq!(machine.pid(), pid);
    machine.answers(OLD);
}

/// The daemon has to end first, so it must come back.
#[test]
fn without_a_backup_the_old_version_goes_on() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    fs::write(machine.state(".axon-update-backup"), "in the way").unwrap();
    let end = machine.update("studio");
    assert_eq!(end["update"]["stage"], "failed", "{end}");
    let error = end["update"]["error"].as_str().unwrap();
    assert!(error.contains("cannot keep the old version"), "{error}");
    machine.answers(OLD);
    let names = fs::read_dir(machine.path(".local/bin")).unwrap().count();
    assert_eq!(names, 1);

    fs::remove_file(machine.state(".axon-update-backup")).unwrap();
    assert_eq!(machine.update("studio")["update"]["stage"], "done");
    machine.answers(NEW);
}

/// In a small file system of its own, which only this command sees.
#[cfg(target_os = "linux")]
#[test]
fn a_full_disk_changes_nothing() {
    let can_mount = Command::new("unshare").args(["-rm", "true"]).status();
    if !can_mount.is_ok_and(|status| status.success()) {
        eprintln!("skipped: no namespaces here");
        return;
    }
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let pid = machine.pid();
    let size = new_version().len() * 3 / 2;
    let script = format!(
        "cd / && cp $HOME/.local/bin/axon $HOME/copy
         mount -t tmpfs -o size={size} none $HOME/.local/bin
         cp $HOME/copy $HOME/.local/bin/axon
         $HOME/.local/bin/axon update; echo status $?
         ls -A $HOME/.local/bin; cmp $HOME/copy $HOME/.local/bin/axon && echo same"
    );
    let mut command = machine.command("unshare");
    let out = command.args(["-rm", "sh", "-c", &script]).output().unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(said.ends_with("status 1\naxon\nsame\n"), "{out:?}");
    let (_, now) = machine.update_of("studio", false).unwrap();
    assert_eq!(now["update"]["reason"], "noSpace", "{now}");
    assert_eq!(machine.pid(), pid);
    machine.answers(OLD);
}

#[test]
fn another_machine_can_be_updated_from_here_but_not_through_it() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let (here, there) = (free_tcp(), free_tcp());
    let peer =
        |id: &str, addr: SocketAddr| format!("[[peers]]\nid = '{id}'\nurl = 'http://{addr}'\n");
    let studio = Machine::with_peers("studio", here, &peer("server", there), &releases);
    let server = Machine::with_peers("server", there, &peer("studio", here), &releases);
    let knows_server = |online: bool, version: &str| {
        eventually("the version of the server", || {
            let peers = studio.said(&["peers", "--json"]);
            let peers: Value = serde_json::from_str(&peers).unwrap();
            (peers[0]["online"] == online && peers[0]["version"] == version).then_some(())
        })
    };
    knows_server(true, OLD);
    let done = studio.update("server");
    assert_eq!(done["version"], NEW, "{done}");
    server.answers(NEW);
    studio.answers(OLD);

    // Nobody without the token, and nobody for a machine that is not known.
    let url = format!("http://{here}/v1/machines/studio/update");
    for request in [studio.http.get(&url), studio.http.post(&url)] {
        assert_eq!(request.json(&json!({})).send().unwrap().status(), 401);
    }
    // A form of a web page, if it knew the token.
    let form = studio.http.post(&url).bearer_auth(TOKEN);
    let form = form.header("content-type", "text/plain").body("{}");
    assert_eq!(form.send().unwrap().status(), 415);
    let (status, _) = studio.update_of("laptop", true).unwrap();
    assert_ne!(status, 200);
    studio.answers(OLD);

    // What it was is still known when it is gone.
    knows_server(true, NEW);
    let stopped = server.axon(&["service", "stop"]);
    assert!(stopped.status.success());
    knows_server(false, NEW);
}

/// The setting of a machine that nobody has paired with a phone.
#[test]
fn without_a_token_only_the_private_socket_begins_an_update() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let config = machine.path(".config/axon/config.toml");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(&config, text.replace(TOKEN, "")).unwrap();
    machine.said(&["service", "restart"]);
    machine.answers(OLD);

    let (status, answer) = machine.update_of("studio", true).unwrap();
    assert_eq!(status, 403, "{answer}");
    let client = Client::builder().no_proxy().timeout(WAIT);
    let client = client.unix_socket(machine.socket()).build().unwrap();
    let url = "http://localhost/internal/cli/machines/studio/update";
    let begun = client.post(url).json(&json!({})).send().unwrap();
    assert_eq!(begun.status(), 200);
    assert_eq!(machine.end_of_update("studio")["version"], NEW);
}

#[test]
fn a_program_in_another_place_is_left_alone() {
    let releases = Releases::new();
    releases.publish(NEW, new_version());
    let machine = Machine::new("studio", &releases);
    let other = machine.path("axon");
    fs::copy(machine.program(), &other).unwrap();
    let out = machine
        .command(other.to_str().unwrap())
        .arg("update")
        .output();
    let out = out.unwrap();
    assert!(!out.status.success(), "{out:?}");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("the way it was installed"), "{said}");
    machine.answers(OLD);

    // Nor does a worker update what it runs in.
    let mut command = machine.command(machine.program().to_str().unwrap());
    let out = command
        .arg("update")
        .env("AXON_PANE_KEY", "studio:w-0123456789abcdef");
    let out = out.output().unwrap();
    assert!(!out.status.success(), "{out:?}");
    machine.answers(OLD);
}
