//! Exercise the CLI protocol, real shim/PTY and the two mesh listeners.
//! SQL is read-only evidence of durable state, never a way to drive the workers.
mod common;
#[path = "common/config.rs"]
mod config;
#[path = "mesh/control.rs"]
mod control;
#[path = "mesh/files.rs"]
mod files;
#[path = "common/guard.rs"]
mod guard;
#[path = "mesh/headless.rs"]
mod headless;
#[path = "mesh/interaction.rs"]
mod interaction;
#[path = "mesh/invoke.rs"]
mod invoke;
#[path = "mesh/language.rs"]
mod language;
#[path = "mesh/leads.rs"]
mod leads;
#[path = "mesh/nekox.rs"]
mod nekox;
#[cfg(target_os = "linux")]
#[path = "mesh/priority.rs"]
mod priority;
#[path = "mesh/retention.rs"]
mod retention;
#[path = "mesh/sessions.rs"]
mod sessions;
#[path = "mesh/shutdown.rs"]
mod shutdown;
#[path = "mesh/templates.rs"]
mod templates;
#[path = "mesh/terminal.rs"]
mod terminal;
#[path = "mesh/text_files.rs"]
mod text_files;
#[path = "mesh/typing.rs"]
mod typing;

use std::{
    env, fs,
    net::{SocketAddr, TcpStream},
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use axon_mux::{Mux, NativePtyBackend, proc::read_start_time};
use axon_proto::{
    address::PaneKey,
    auth::{self, canonical_peer_message, compute_hmac, sha256_hex},
    term_frame::{Payload, StreamStatus, Subscribe, TermFrame},
    v2::{DispatchReceipt, DispatchRequest, DispatchStatus},
};
use common::free_tcp;
use reqwest::{StatusCode, blocking::Client};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::{Message, WebSocket, client};
use uuid::Uuid;

#[path = "mesh/streams.rs"]
mod streams;

const AXON: &str = env!("CARGO_BIN_EXE_axon");
const WAIT: Duration = Duration::from_secs(8);
const POLL: Duration = Duration::from_millis(25);
const TOKEN: &str = "test-client-token";
const SECRET: &str = "test-peer-secret";

#[track_caller]
fn eventually(reason: &str, mut check: impl FnMut() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < WAIT, "timeout waiting for {reason}");
        sleep(POLL);
    }
}

struct Node {
    id: &'static str,
    dir: PathBuf,
    addr: SocketAddr,
    http: Client,
    daemon: Option<Child>,
}

fn copy_cat(dst: &Path) {
    copy_program("/bin/cat", dst);
}

/// macOS kills an unmodified copy of a system binary, so sign the copy again.
/// `fs::copy` would clone it there, and a clone of a compressed system file
/// sometimes misses the attribute with its data. codesign then refuses it.
fn copy_program(src: &str, dst: &Path) {
    fs::write(dst, fs::read(src).unwrap()).unwrap();
    fs::set_permissions(dst, fs::Permissions::from_mode(0o755)).unwrap();
    #[cfg(target_os = "macos")]
    {
        let status = Command::new("/usr/bin/codesign")
            .args(["--force", "--sign", "-"])
            .arg(dst)
            .status()
            .unwrap();
        assert!(status.success(), "codesign failed for {}", dst.display());
        let warm = Command::new(dst)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(warm.success(), "warm-exec failed for {}", dst.display());
    }
}

impl Node {
    fn configure(root: &Path, id: &'static str, addr: SocketAddr, peers: &str) -> Self {
        let dir = root.join(id);
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        // The real gate checks the executable name. Keep the harmless echo
        // agent private to this fixture, with no production exception for cat.
        copy_cat(&dir.join("codex"));
        fs::create_dir_all(dir.join("docs/axon-channel")).unwrap();
        fs::write(dir.join("peers.toml"), peers).unwrap();
        config::write(
            &dir.join("config.toml"),
            &format!(
                r#"node_id = "{id}"
listen = "{addr}"
auth_token = "{TOKEN}"
cluster_secret = "{SECRET}"
allowed_workspaces = [{dir:?}]
db_path = "{}/axon.db"
unix_socket = "{}/axon.sock"
language = "en"
"#,
                dir.display(),
                dir.display()
            ),
        );
        Self {
            id,
            dir,
            addr,
            daemon: None,
            http: Client::builder().no_proxy().timeout(WAIT).build().unwrap(),
        }
    }

    fn command(&self) -> Command {
        config::assert_push_is_off(&self.dir.join("config.toml"));
        let mut cmd = Command::new(AXON);
        cmd.current_dir(&self.dir)
            .stdin(Stdio::null())
            .env("HOME", &self.dir)
            .env("SHELL", "/bin/sh")
            .env("AXON_CONFIG", self.dir.join("config.toml"))
            .env_remove("CODEX_HOME")
            .env_remove("CLAUDE_CONFIG_DIR")
            .env_remove("PI_CODING_AGENT_DIR")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_DATA_HOME")
            .env_remove("TMUX")
            .env_remove("TMUX_PANE")
            .env_remove("AXON_SOCK")
            .env_remove("AXON_PANE_ID")
            .env_remove("AXON_PANE_KEY")
            .env_remove("AXON_INSTANCE_ID");
        cmd
    }

    fn start(&mut self) {
        self.start_with(&[]);
    }

    fn start_with(&mut self, env: &[(&str, &str)]) {
        assert!(self.daemon.is_none());
        self.daemon = Some(
            self.command()
                .args(["daemon", "--config", "config.toml"])
                // As if started from a pane whose shell runs the shell-init hook.
                .env("AXON_LAUNCH_COMMAND", "axon")
                .envs(env.iter().copied())
                .spawn()
                .unwrap(),
        );
        eventually("daemon HTTP and UDS", || {
            let exited = self.daemon.as_mut().unwrap().try_wait().unwrap();
            assert!(exited.is_none(), "{} daemon exited: {exited:?}", self.id);
            self.dir.join("axon.sock").exists()
                && self
                    .http
                    .get(format!("http://{}/v1/health", self.addr))
                    .send()
                    .is_ok_and(|r| r.status().is_success())
        });
    }

    fn stop(&mut self, force: bool) {
        let child = self.daemon.as_mut().unwrap();
        if force {
            child.kill().unwrap();
        } else {
            // SAFETY: this unreaped child is the daemon started by this node.
            assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
        }
        eventually("daemon shutdown", || child.try_wait().unwrap().is_some());
        assert_eq!(child.wait().unwrap().success(), !force);
        self.daemon = None;
    }

    fn cli(&self, sender: Option<&PaneKey>, args: &[&str]) -> String {
        let mut cmd = self.command();
        if let Some(key) = sender {
            assert_eq!(key.node_id(), self.id);
            cmd.env("AXON_PANE_ID", key.pane_id());
        } else {
            cmd.env("AXON_PANE_ID", "");
        }
        let output = cmd.args(args).output().unwrap();
        assert!(output.status.success(), "{} {args:?}: {output:?}", self.id);
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn agent(&self) -> PaneKey {
        self.agent_named("codex")
    }

    /// The program must have the name of the provider that its hooks report.
    /// Otherwise the daemon starts another session for it after a restart.
    fn agent_named(&self, name: &str) -> PaneKey {
        if name != "codex" {
            copy_cat(&self.dir.join(name));
        }
        let command = format!("stty raw -echo; printf '› \\r\\n'; exec ./{name}");
        let key: PaneKey = self.cli(None, &["new", "--cmd", &command]).parse().unwrap();
        assert_eq!(key.node_id(), self.id);
        self.started(&key, name);
        key
    }

    /// Wait for the agent, and let it report its start.
    fn started(&self, key: &PaneKey, name: &str) {
        let url = format!("http://{}/v1/panes/{key}/processes", self.addr);
        eventually("agent foreground", || {
            self.http
                .get(&url)
                .bearer_auth(TOKEN)
                .send()
                .ok()
                .and_then(|r| r.json::<Value>().ok())
                .is_some_and(|v| {
                    v["processes"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|p| p["comm"] == name))
                })
        });
        self.hook(key, name, json!({"hook_event_name": "SessionStart"}));
    }

    /// The agent in this pane reports something, as its installed hook would.
    fn hook(&self, pane: &PaneKey, provider: &str, payload: Value) {
        let hook = Client::builder()
            .unix_socket(self.dir.join("axon.sock"))
            .timeout(WAIT)
            .no_proxy()
            .build()
            .unwrap()
            .post("http://localhost/internal/hook")
            .json(&json!({
                "provider": provider,
                "paneId": pane.pane_id(),
                "instanceId": self.pane(pane).0,
                "payload": payload,
            }))
            .send()
            .unwrap()
            .json::<Value>()
            .unwrap();
        assert_eq!(hook["accepted"], true, "{payload}");
    }

    fn db(&self) -> Connection {
        Connection::open_with_flags(self.dir.join("axon.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
    }

    /// Whether the event log, which is not in the database, has such an event.
    fn logged(&self, kind: &str, check: impl Fn(&Value) -> bool) -> bool {
        let mut after = 0;
        loop {
            let page: Value = self
                .http
                .get(format!(
                    "http://{}/v1/events?after_seq={after}&limit=1000",
                    self.addr
                ))
                .bearer_auth(TOKEN)
                .send()
                .unwrap()
                .json()
                .unwrap();
            if page["resyncRequired"] == true {
                // Events from before a restart are gone.
                let min = page["minRetainedSeq"].as_i64().unwrap();
                if min <= after + 1 {
                    return false;
                }
                after = min - 1;
                continue;
            }
            let events = page["events"].as_array().unwrap();
            if events.iter().any(|e| e["type"] == kind && check(e)) {
                return true;
            }
            if page["hasMore"] != true {
                return false;
            }
            after = events.last().unwrap()["seq"].as_i64().unwrap();
        }
    }

    fn exists(&self, query: &str, id: &str) -> bool {
        self.db()
            .query_row(&format!("SELECT EXISTS({query})"), [id], |row| row.get(0))
            .unwrap()
    }

    fn pane(&self, key: &PaneKey) -> (String, u32, u64, u64) {
        self.db()
            .query_row(
                "SELECT instance_id,child_pid,child_start_time,control_gen FROM pane_instances
             WHERE pane_key=? AND lifecycle_state='live'",
                [key.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
    }

    fn host(&self, id: &str) -> Value {
        let hosts: Vec<Value> = self
            .http
            .get(format!("http://{}/v1/panes", self.addr))
            .bearer_auth(TOKEN)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        hosts.into_iter().find(|host| host["nodeId"] == id).unwrap()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut daemon) = self.daemon.take() {
            let _ = daemon.kill();
            let _ = daemon.wait();
        }
        // A panic may occur after spawn, before the CLI returns a pane key, or
        // while this daemon is offline. Reconcile only this test's shim directory.
        let shims = self.dir.join("shims");
        if !shims.is_dir() {
            return;
        }
        let backend =
            NativePtyBackend::new(self.id, &shims, self.dir.join("axon.sock"), AXON).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for _ in 0..80 {
                    if !fs::read_dir(&shims)
                        .unwrap()
                        .flatten()
                        .any(|entry| entry.path().extension().is_some_and(|ext| ext == "sock"))
                    {
                        return;
                    }
                    if let Ok(found) = backend.reconcile_shims().await {
                        for pane in found.live {
                            let _ = backend
                                .kill_pane_tree(&pane.pane_id, &pane.instance_id, POLL)
                                .await;
                        }
                    }
                    tokio::time::sleep(POLL).await;
                }
                assert!(std::thread::panicking(), "unreaped shim in {shims:?}");
            });
    }
}

// The integration executable contains only this test. Adopt detached shims on
// Linux so daemon restarts don't leave zombies behind even under a minimal PID 1.
#[cfg(target_os = "linux")]
struct Reaper;

#[cfg(target_os = "linux")]
impl Drop for Reaper {
    fn drop(&mut self) {
        let start = Instant::now();
        loop {
            // SAFETY: only this executable's children, no status pointer.
            let pid = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
            if pid < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD) {
                return;
            }
            if start.elapsed() > WAIT {
                assert!(std::thread::panicking(), "children survived mesh shutdown");
                return;
            }
            if pid == 0 {
                sleep(POLL);
            }
        }
    }
}

struct Terminal(WebSocket<TcpStream>);

impl Terminal {
    fn open(gateway: &Node, key: &PaneKey) -> (Self, String) {
        Self::subscribe(gateway, key, true, 160)
    }

    fn subscribe(gateway: &Node, key: &PaneKey, is_owner: bool, cols: u16) -> (Self, String) {
        let tcp = TcpStream::connect_timeout(&gateway.addr, WAIT).unwrap();
        tcp.set_read_timeout(Some(WAIT)).unwrap();
        tcp.set_write_timeout(Some(WAIT)).unwrap();
        let url = format!("ws://{}/v1/ws/term?token={TOKEN}", gateway.addr);
        let mut term = Self(client(url.as_str(), tcp).unwrap().0);
        term.send(Payload::Subscribe(Subscribe {
            pane_key: key.clone(),
            cols,
            rows: 24,
            is_owner,
            hidden: false,
        }));
        let Payload::StreamState(ack) = term.read() else {
            panic!("missing lease ACK")
        };
        assert_eq!(ack.state, StreamStatus::Connected);
        assert_eq!(ack.pane_key.as_ref(), Some(key));
        assert_eq!(ack.lease_granted, Some(is_owner));
        assert_eq!(ack.lease_gen.is_some(), is_owner);
        let Payload::HydrateSnapshot {
            raw_bytes,
            cols,
            rows,
            ..
        } = term.read()
        else {
            panic!("missing hydration")
        };
        assert_eq!((cols, rows), (160, 24));
        (term, String::from_utf8(raw_bytes).unwrap())
    }

    fn send(&mut self, payload: Payload) {
        let bytes = TermFrame {
            flags: 0,
            stream_id: 1,
            payload,
        }
        .encode()
        .unwrap();
        self.0.send(Message::Binary(bytes.into())).unwrap();
    }

    fn read(&mut self) -> Payload {
        loop {
            match self.0.read().unwrap() {
                Message::Binary(bytes) => {
                    let frame = TermFrame::decode(&bytes).unwrap();
                    assert_eq!(frame.stream_id, 1);
                    return frame.payload;
                }
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("unexpected WS message {other:?}"),
            }
        }
    }

    fn expect(&mut self, needle: &str) -> String {
        let mut output = Vec::new();
        let start = Instant::now();
        loop {
            let payload = self.read();
            let Payload::Output(bytes) = payload else {
                panic!("unexpected frame {payload:?}")
            };
            output.extend(bytes);
            if String::from_utf8_lossy(&output).contains(needle) {
                return String::from_utf8_lossy(&output).into_owned();
            }
            assert!(start.elapsed() < WAIT, "missing {needle:?} in PTY stream");
        }
    }

    fn reconnecting(&mut self, key: &PaneKey) {
        // There can still be output in flight when a daemon stops.
        let start = Instant::now();
        loop {
            match self.read() {
                Payload::Output(_) if start.elapsed() < WAIT => continue,
                Payload::StreamState(state) => {
                    assert_eq!(state.state, StreamStatus::Reconnecting);
                    assert_eq!(state.pane_key.as_ref(), Some(key));
                    assert_eq!(state.lease_granted, Some(false));
                    assert_eq!(state.lease_gen, None);
                    return;
                }
                other => panic!("expected reconnecting, got {other:?}"),
            }
        }
    }

    fn assert_denied(&mut self, payload: Payload) {
        self.send(payload);
        let Payload::Error(error) = self.read() else {
            panic!("missing lease rejection")
        };
        assert_eq!(error.code, "lease_required");
    }
}

fn check_auth(a: &Node) {
    let base = format!("http://{}", a.addr);
    assert_eq!(
        a.http
            .get(format!("{base}/v1/panes"))
            .bearer_auth("invalid")
            .send()
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let health = "/peer/v1/health";
    let ts = chrono::Utc::now().timestamp().to_string();
    let send = |path: &str, body: &'static str, nonce: Uuid| {
        let nonce = nonce.to_string();
        let canonical = canonical_peer_message(
            auth::PEER_AUTH_VERSION,
            auth::PEER_AUTH_PURPOSE_RPC,
            "b",
            a.id,
            "GET",
            health,
            &sha256_hex([]),
            &ts,
            &nonce,
        );
        a.http
            .get(format!("{base}{path}"))
            .header(auth::HEADER_NODE_ID, "b")
            .header(auth::HEADER_TIMESTAMP, &ts)
            .header(auth::HEADER_NONCE, nonce)
            .header(auth::HEADER_SIGNATURE, compute_hmac(SECRET, canonical))
            .body(body)
            .send()
            .unwrap()
            .status()
    };
    // Use independent nonces so replay protection cannot mask a bad signature check.
    assert_eq!(
        send("/peer/v1/snapshot", "", Uuid::new_v4()),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(health, "changed", Uuid::new_v4()),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send("/peer/v1/health?after_seq=2", "", Uuid::new_v4()),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        a.http
            .get(format!("{base}/v1/panes?token={TOKEN}"))
            .send()
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let nonce = Uuid::new_v4();
    assert_eq!(send(health, "", nonce), StatusCode::OK);
    assert_eq!(send(health, "", nonce), StatusCode::UNAUTHORIZED);
}

fn adapter(a: &Node) -> WebSocket<UnixStream> {
    let stream = UnixStream::connect(a.dir.join("axon.sock")).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.set_write_timeout(Some(WAIT)).unwrap();
    client("ws://localhost/internal/adapter", stream).unwrap().0
}

fn register(ws: &mut WebSocket<UnixStream>, request: &Value) {
    ws.send(Message::Text(request.to_string().into())).unwrap();
    let ack = ws.read().unwrap();
    let ack: Value = serde_json::from_str(ack.to_text().unwrap()).unwrap();
    assert_eq!(ack, json!({"ok":true,"leaseGen":request["leaseGen"]}));
}

fn assert_disconnected(ws: &mut WebSocket<UnixStream>) {
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
    match ws.read() {
        Ok(Message::Close(_))
        | Err(
            Error::ConnectionClosed | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake),
        ) => {}
        Err(Error::Io(e))
            if matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::UnexpectedEof
            ) => {}
        other => panic!("expected adapter disconnect, got {other:?}"),
    }
}

fn check_adapter(a: &Node) {
    let path = a.dir.join("axon.sock");
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&a.dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        a.http
            .get(format!("http://{}/internal/adapter", a.addr))
            .bearer_auth(TOKEN)
            .send()
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    let mut ws = adapter(a);
    let mut request = json!({
        "adapterId":"desktop", "leaseGen":1,
        "surfaces":[{"surfaceId":"tab1","title":"test","cwd":"/","provider":"shell","state":"idle",
                    "capabilities":{"canInput":true,"canPeek":false,"canResize":true}}]
    });
    register(&mut ws, &request);
    assert_eq!(a.host(a.id)["surfaces"], request["surfaces"]);
    let mut replacement = adapter(a);
    request["leaseGen"] = json!(2);
    request["surfaces"][0]["title"] = json!("replacement");
    register(&mut replacement, &request);
    assert_disconnected(&mut ws);
    assert_eq!(a.host(a.id)["surfaces"], request["surfaces"]);
    drop(replacement); // ungraceful disconnect, no explicit unregister
    eventually("adapter revocation", || {
        a.host(a.id)["surfaces"] == json!([])
    });
    let mut stale = adapter(a);
    request["leaseGen"] = json!(1);
    stale
        .send(Message::Text(request.to_string().into()))
        .unwrap();
    assert_disconnected(&mut stale);
    let mut current = adapter(a);
    request["leaseGen"] = json!(3);
    register(&mut current, &request);
    request["adapterId"] = json!("other");
    // A distinct surface avoids masking an adapter ID switch with an ID collision.
    request["surfaces"][0]["surfaceId"] = json!("tab2");
    current
        .send(Message::Text(request.to_string().into()))
        .unwrap();
    assert_disconnected(&mut current);
    eventually("adapter identity violation revokes lease", || {
        a.host(a.id)["surfaces"] == json!([])
    });
}

/// The agent waits for the user to allow a command.
fn asks() -> Value {
    json!({
        "hook_event_name": "PermissionRequest",
        "tool_name": "shell",
        "tool_input": {"command": "ls"},
    })
}

struct Task {
    id: String,
    channel: String,
    path: PathBuf,
}

impl Task {
    fn dispatch(a: &Node, b: &Node, from: &PaneKey, to: &PaneKey, title: &str) -> Self {
        let path = a.dir.join(format!("docs/axon-channel/{title}.md"));
        fs::write(&path, format!("## Task\n\nMarker for {title}\n")).unwrap();
        Self::send(a, b, Some(from), to, title, path)
    }

    fn send(
        a: &Node,
        b: &Node,
        from: Option<&PaneKey>,
        to: &PaneKey,
        title: &str,
        path: PathBuf,
    ) -> Self {
        let document = fs::read_to_string(&path).unwrap();
        let output = a.cli(
            from,
            &["dispatch", &to.to_string(), path.to_str().unwrap(), title],
        );
        let receipt: DispatchReceipt = serde_json::from_str(&output).unwrap();
        assert!(
            matches!(
                receipt.status,
                DispatchStatus::Queued | DispatchStatus::Delivered
            ),
            "{receipt:?}"
        );
        let id = receipt.dispatch_id;
        Uuid::parse_str(&id).unwrap();
        eventually("remote delivery", || {
            b.exists(
                "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='delivered'",
                &id,
            )
        });
        let request: String = b
            .db()
            .query_row(
                "SELECT request_json FROM dispatches WHERE dispatch_id=?",
                [&id],
                |row| row.get(0),
            )
            .unwrap();
        let request: DispatchRequest = serde_json::from_str(&request).unwrap();
        request.validate_for_peer().unwrap();
        assert_eq!(request.sender_pane_key.as_ref(), from);
        assert_eq!(&request.target, to);
        let channel = request.channel_id.unwrap();
        assert_eq!(channel.owner_node_id(), a.id);
        let channel = channel.to_string();
        assert_eq!(b.cli(None, &["channel", "read", &channel]), document.trim());
        Self { id, channel, path }
    }

    fn reply(&self, b: &Node, from: &PaneKey, to: &PaneKey, status: &str) -> DispatchStatus {
        let output = b.cli(
            Some(from),
            &[
                "reply",
                &to.to_string(),
                &self.channel,
                status,
                "--body",
                "Evidence from the agent",
            ],
        );
        let receipt = serde_json::from_str::<DispatchReceipt>(&output).unwrap();
        assert_eq!(receipt.dispatch_id, self.id);
        receipt.status
    }

    fn assert_report(&self, b: &Node, status: &str) {
        let markdown = fs::read_to_string(&self.path).unwrap();
        assert_eq!(markdown.matches("## Report").count(), 1);
        assert!(markdown.contains(status));
        assert_eq!(
            b.cli(None, &["channel", "read", &self.channel]),
            markdown.trim()
        );
    }
}

fn check_reply_rounds(
    a: &Node,
    b: &Node,
    sender: &PaneKey,
    target: &PaneKey,
    local: &mut Terminal,
    remote: &mut Terminal,
) {
    let first = Task::dispatch(a, b, sender, target, "online");
    remote.expect(&format!("--dispatch-id {}", first.id));
    for _ in 0..2 {
        assert_eq!(
            first.reply(b, target, sender, "DONE: online"),
            DispatchStatus::Delivered
        );
    }
    local.expect("DONE: online");
    first.assert_report(b, "DONE: online");
    a.cli(
        None,
        &[
            "channel",
            "append",
            &first.channel,
            "Second round",
            "--section-id",
            "follow-up",
        ],
    );
    let second = Task::send(a, b, Some(sender), target, "second", first.path.clone());
    assert_eq!(second.channel, first.channel);
    assert_ne!(second.id, first.id);
    remote.expect(&format!("--dispatch-id {}", second.id));
    assert_eq!(
        second.reply(b, target, sender, "DONE: online"),
        DispatchStatus::Delivered
    );
    for id in [&first.id, &second.id] {
        assert!(b.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND watch_closed=1",
            id
        ));
    }
    let markdown = b.cli(None, &["channel", "read", &second.channel]);
    for text in ["## Report", "DONE: online", "Evidence from the agent"] {
        assert_eq!(markdown.matches(text).count(), 2, "{markdown}");
    }
}

fn check_external_reply(a: &Node, b: &Node, target: &PaneKey) {
    let path = a.dir.join("docs/axon-channel/external.md");
    fs::write(&path, "## Task\n\nExternal sender").unwrap();
    let task = Task::send(a, b, None, target, "external", path);
    let output = b.cli(
        Some(target),
        &[
            "reply",
            "-",
            &task.channel,
            "DONE: external",
            "--dispatch-id",
            &task.id,
            "--section-id",
            "explicit",
        ],
    );
    let receipt: DispatchReceipt = serde_json::from_str(&output).unwrap();
    assert_eq!(receipt.dispatch_id, task.id);
    assert_eq!(receipt.status, DispatchStatus::Delivered);
    task.assert_report(b, "DONE: external");
    assert!(b.exists(
        "SELECT 1 FROM reply_outbox WHERE channel_id=?
            AND section_id='explicit' AND status='acked'",
        &task.channel,
    ));
    for node in [a, b] {
        eventually("external dispatch watch closed", || {
            node.exists(
                "SELECT 1 FROM dispatches WHERE dispatch_id=? AND watch_closed=1",
                &task.id,
            )
        });
    }
}

fn check_waiting_reply(
    a: &Node,
    b: &Node,
    sender: &PaneKey,
    target: &PaneKey,
    local: &mut Terminal,
) {
    let task = Task::dispatch(a, b, sender, target, "approval");
    a.hook(sender, "codex", asks());
    assert_eq!(
        task.reply(b, target, sender, "DONE: deferred"),
        DispatchStatus::PendingOwner
    );
    task.assert_report(b, "DONE: deferred");
    assert!(b.exists(
        "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='pending_owner' AND attempts>0",
        &task.channel
    ));
    assert!(a.exists("SELECT 1 FROM dispatches WHERE channel_id=? AND dispatch_id LIKE 'reply-%' AND status='queued'",&task.channel));
    local.send(Payload::Input(b"still-waiting\r".to_vec()));
    assert!(!local.expect("still-waiting").contains("DONE: deferred"));
    a.hook(sender, "codex", json!({"hook_event_name": "Stop"}));
    local.expect("DONE: deferred");
    eventually("waiting reply acknowledged", || {
        b.exists(
            "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='acked'",
            &task.channel,
        )
    });
    task.assert_report(b, "DONE: deferred");
}

fn check_sender_gone(a: &Node, b: &Node, target: &PaneKey) {
    let sender = a.agent();
    let task = Task::dispatch(a, b, &sender, target, "sender-gone");
    a.cli(None, &["kill", &sender.to_string()]);
    for _ in 0..2 {
        let output = b
            .command()
            .env("AXON_PANE_ID", target.pane_id())
            .args([
                "reply",
                &sender.to_string(),
                &task.channel,
                "DONE: sender gone",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{output:?}");
        task.assert_report(b, "DONE: sender gone");
        assert!(b.exists(
            "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='failed'
                AND attempts=1
                AND lower(replace(replace(last_error,'_',''),' ','')) LIKE '%panenotfound%'",
            &task.channel,
        ));
    }
}

fn check_back_to_shell(a: &Node, b: &Node, sender: &PaneKey, local: &mut Terminal) {
    // Keep the shell as the root launch, with a direct agent child. Ctrl+C ends
    // only the agent. The shell inherits the same screen and foreground PTY.
    let target: PaneKey = b
        .cli(
            None,
            &[
                "new",
                "--cmd",
                "trap : INT; stty raw isig -echo; printf '› \\r\\n'; ./codex; stty sane; echo shell-resumed; exec /bin/sh",
            ],
        )
        .parse()
        .unwrap();
    b.started(&target, "codex");
    let (mut term, _) = Terminal::open(a, &target);
    let task = Task::dispatch(a, b, sender, &target, "shell");
    b.hook(&target, "codex", asks());
    eventually("approval gate before Ctrl+C", || {
        b.exists(
            "SELECT 1 FROM watchdog_state WHERE dispatch_id=?
                AND json_extract(state_json,'$.waiting_since') IS NOT NULL",
            &task.id,
        )
    });
    term.send(Payload::Input(vec![3]));
    term.expect("shell-resumed");
    local.expect(&format!(
        "BLOCKED: [watchdog] backToShell dispatch={}",
        task.id
    ));
    eventually("BackToShell delivered to the original sender", || {
        a.exists(
            "SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?
            AND alert_kind='backToShell' AND push_seq>0 AND delivery_status='acked'",
            &task.id,
        )
    });
    // Close the watch before teardown to keep a second ProcessExited alert
    // from racing the next crash scenario on this sender.
    assert_eq!(
        task.reply(b, &target, sender, "DONE: shell returned"),
        DispatchStatus::Delivered
    );
    task.assert_report(b, "DONE: shell returned");
    drop(term);
    b.cli(None, &["kill", &target.to_string()]);
}

fn crash_while_waiting(
    a: &Node,
    b: &Node,
    sender: &PaneKey,
    target: &PaneKey,
    term: &mut Terminal,
) {
    let task = Task::dispatch(a, b, sender, target, "crash");
    let dispatch_count = || {
        a.db()
            .query_row("SELECT count(*) FROM dispatches", [], |row| {
                row.get::<_, u64>(0)
            })
            .unwrap()
    };
    let before = dispatch_count();
    a.hook(sender, "codex", asks());

    let (_, pid, stamp, _) = b.pane(target);
    assert_eq!(read_start_time(pid), Some(stamp));
    let start = Instant::now();
    // SAFETY: the verified launch is the test's isolated echo agent.
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    let pending = || {
        a.exists(
            "SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind='processExited'
                AND push_seq>0 AND delivery_status='pending_inbox' AND attempts=0 AND in_flight=0",
            &task.id,
        )
    };
    let mut logged = false;
    eventually("watchdog push into waiting inbox", || {
        if !logged && start.elapsed() > Duration::from_secs(2) {
            logged = true;
            for node in [a, b] {
                let state=node.db().query_row(
                    "SELECT json_array(status,watch_closed,state_json,alert_kind,delivery_status,attempts,in_flight)
                    FROM dispatches LEFT JOIN watchdog_state USING(dispatch_id)
                    LEFT JOIN watchdog_dedup USING(dispatch_id) WHERE dispatch_id=?",
                    [&task.id],|row|row.get::<_,String>(0));
                eprintln!("{} {} state {state:?}", node.id, task.id);
            }
        }
        pending()
    });
    eventually(
        "target pushed processExited, got ACK, and pruned closed dispatch",
        || {
            !b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &task.id)
                && !b.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &task.id)
        },
    );
    eprintln!(
        "watchdog crash to pending inbox and push ACK: {:?}",
        start.elapsed()
    );
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "push must precede the 15s heartbeat"
    );

    // Hold the gate across multiple delivery scans. Pending on first receipt
    // alone would also pass if the next worker tick immediately injected into
    // the approval prompt. The echo still holds messages of earlier scenarios.
    sleep(Duration::from_millis(750));
    term.send(Payload::Input(b"still-here\r".to_vec()));
    assert!(!term.expect("still-here").contains(&task.id));
    assert!(pending());
    a.hook(sender, "codex", json!({"hook_event_name": "Stop"}));
    term.expect(&format!(
        "BLOCKED: [watchdog] processExited dispatch={}",
        task.id
    ));
    eventually(
        "safe inbox delivery and closed dispatch pruned on sender",
        || {
            !a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &task.id)
                && !a.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &task.id)
        },
    );
    assert!(
        dispatch_count() <= before,
        "watchdog recursively dispatched"
    );
}

fn short_temp_dir() -> PathBuf {
    let dir = std::env::temp_dir();
    let len = dir
        .canonicalize()
        .unwrap_or_else(|_| dir.clone())
        .as_os_str()
        .len();
    if len <= 48 {
        dir
    } else {
        let tmp = PathBuf::from("/tmp");
        if tmp.is_dir() { tmp } else { dir }
    }
}

#[test]
fn three_node_mesh() {
    #[cfg(target_os = "linux")]
    let _reaper = {
        // SAFETY: scalar prctl flag, scoped to this integration executable.
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        Reaper
    };
    let tmp = guard::TestDir::new(
        tempfile::Builder::new()
            .prefix("a")
            .rand_bytes(5)
            .tempdir_in(short_temp_dir())
            .unwrap(),
    );
    let root = tmp.path().canonicalize().unwrap();
    files::exercise(&root);
    streams::exercise(&root);
    let ids = ["a", "b", "c"];
    let ports = ids.map(|_| free_tcp());
    let peers: String = ids
        .iter()
        .zip(&ports)
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let [mut a, mut b, mut c] =
        std::array::from_fn(|i| Node::configure(&root, ids[i], ports[i], &peers));
    // A's first heartbeat should see both peers before the isolation check.
    c.start();
    b.start();
    a.start();
    check_auth(&a);
    check_adapter(&a);
    check_run(&a);
    let response = a
        .http
        .post(format!("http://{}/v1/panes", a.addr))
        .bearer_auth(TOKEN)
        .json(&json!({"argv":["/nonexistent/axon-test-command"]}))
        .send()
        .unwrap();
    assert!(!response.status().is_success());
    assert!(!a.exists(
        "SELECT 1 FROM pane_instances WHERE lifecycle_state=?",
        "creating"
    ));
    let doc = a.dir.join("docs/axon-channel/cli.md");
    let id = a.cli(
        None,
        &[
            "channel",
            "create",
            doc.to_str().unwrap(),
            "--task",
            "## Task\n\nCreate",
        ],
    );
    b.cli(
        None,
        &[
            "channel",
            "append",
            &id,
            "Added remotely",
            "--section-id",
            "follow",
        ],
    );
    b.cli(
        None,
        &[
            "channel",
            "append",
            &id,
            "Added remotely",
            "--section-id",
            "follow",
        ],
    );
    assert_eq!(
        b.cli(None, &["channel", "read", &id])
            .matches("## Follow-up")
            .count(),
        1
    );
    let invalid = b
        .command()
        .args([
            "channel",
            "append",
            &id,
            "Invalid",
            "--status",
            "INCOMPLETE",
        ])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    assert!(!fs::read_to_string(&doc).unwrap().contains("## Report"));
    let cached = c.agent();
    eventually("a sees c online", || a.host("c")["online"] == true);
    let visible = a.host("c");
    assert_eq!(
        visible["snapshot"]["workspace"]["paneInstances"][0]["paneKey"],
        cached.to_string()
    );
    let (mut live, _) = Terminal::open(&c, &cached);
    let mut attached = adapter(&c);
    register(
        &mut attached,
        &json!({"adapterId":"desktop","leaseGen":1,"surfaces":[]}),
    );
    let shutdown = Instant::now();
    c.stop(false);
    assert!(shutdown.elapsed() < Duration::from_secs(4));
    live.reconnecting(&cached);
    assert_disconnected(&mut attached);
    drop((live, attached));
    let stale = a.host("c");
    assert_eq!(stale["online"], false);
    assert_eq!(stale["snapshotComplete"], false);
    assert_eq!(stale["snapshot"], visible["snapshot"]);

    let sender = a.agent();
    let target = b.agent();
    for path in ["docs/axon-channel/cli.md", doc.to_str().unwrap()] {
        let reply = a.cli(
            None,
            &["reply", &sender.to_string(), path, "DONE: local retry"],
        );
        assert_eq!(
            serde_json::from_str::<DispatchReceipt>(&reply)
                .unwrap()
                .status,
            DispatchStatus::Delivered
        );
    }
    assert_eq!(
        fs::read_to_string(&doc)
            .unwrap()
            .matches("## Report")
            .count(),
        1
    );
    let split = a.cli(
        None,
        &[
            "split",
            &target.to_string(),
            "--axis",
            "vertical",
            "--cwd",
            "~",
            "--cmd",
            "pwd; exec /bin/cat",
        ],
    );
    let split_key: PaneKey = split.parse().unwrap();
    assert_eq!(split_key.node_id(), b.id);
    let (mut split_term, snapshot) = Terminal::open(&a, &split_key);
    let expected = b.dir.to_str().unwrap();
    if !snapshot.contains(expected) {
        split_term.expect(expected);
    }
    drop(split_term);
    let read = a
        .http
        .post(format!("http://{}/v1/panes/{split}/read", a.addr))
        .bearer_auth(TOKEN)
        .json(&json!({}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .unwrap();
    assert_eq!(read["unreadDone"], false);
    a.cli(None, &["kill", &split]);
    let path = a.dir.join("docs/axon-channel/missing.md");
    fs::write(&path, "## Task\n\nMissing pane").unwrap();
    let missing = a.cli(None, &["dispatch", "b:missing", path.to_str().unwrap()]);
    assert_eq!(
        serde_json::from_str::<DispatchReceipt>(&missing)
            .unwrap()
            .status,
        DispatchStatus::PaneNotFound
    );
    let (mut local, _) = Terminal::open(&a, &sender);
    let (mut remote, _) = Terminal::open(&a, &target);
    let (mut other, _) = Terminal::subscribe(&a, &target, false, 60);
    other.assert_denied(Payload::Input(b"forbidden-input\r".to_vec()));
    other.assert_denied(Payload::Resize { cols: 60, rows: 10 });
    drop(other);
    // Same pane via two gateways. The second viewport must not reset the first.
    let (mut second, _) = Terminal::subscribe(&b, &target, true, 72);
    second.send(Payload::Resize { cols: 72, rows: 24 });
    second.send(Payload::Input(b"second-input\r".to_vec()));
    remote.expect("second-input");
    // The receipt for what is typed comes from the other computer.
    let bytes = b"confirmed-input\r".to_vec();
    remote.send(Payload::ConfirmedInput { number: 5, bytes });
    loop {
        match remote.read() {
            Payload::Output(_) => continue,
            answer => break assert_eq!(answer, Payload::InputWritten(5)),
        }
    }
    remote.send(Payload::Input(b"owner-input\r".to_vec()));
    assert!(!remote.expect("owner-input").contains("forbidden-input"));
    second.expect("owner-input");
    drop(second);
    b.stop(true);
    remote.reconnecting(&target);
    remote.assert_denied(Payload::Input(b"disconnected-input\r".to_vec()));
    b.start();
    remote.assert_denied(Payload::Input(b"stale-input\r".to_vec()));
    drop(remote);
    let (mut remote, snapshot) = Terminal::open(&a, &target);
    assert!(snapshot.contains("owner-input"));
    for forbidden in ["forbidden-input", "disconnected-input", "stale-input"] {
        assert!(!snapshot.contains(forbidden), "{snapshot}");
    }
    check_reply_rounds(&a, &b, &sender, &target, &mut local, &mut remote);
    check_external_reply(&a, &b, &target);
    check_waiting_reply(&a, &b, &sender, &target, &mut local);
    check_sender_gone(&a, &b, &target);
    remote.send(Payload::Input(b"survival-marker\r".to_vec()));
    remote.expect("survival-marker");

    let offline = Task::dispatch(&a, &b, &sender, &target, "offline");
    remote.expect(&offline.channel);
    // Service restart signals only the daemon. Check the shim itself as
    // well as its PTY child, even while the daemon is offline.
    let (old_id, old_pid, old_start, old_gen) = a.pane(&sender);
    let shim_pid = || {
        let processes = axon_mux::proc::ProcessSnapshot::capture().unwrap();
        processes.get(old_pid).unwrap().ppid
    };
    let shim = shim_pid();
    let shim_start = read_start_time(shim).unwrap();
    a.stop(false);
    assert_eq!(shim_pid(), shim);
    assert_eq!(read_start_time(shim), Some(shim_start));
    remote.reconnecting(&target);
    local.reconnecting(&sender);
    drop((remote, local));
    assert_eq!(
        offline.reply(&b, &target, &sender, "DONE: recovered"),
        DispatchStatus::PendingOwner
    );
    eventually("durable retry after failed RPC", || {
        b.exists(
            "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='pending_owner' AND attempts>0",
            &offline.channel,
        )
    });
    assert!(
        !fs::read_to_string(&offline.path)
            .unwrap()
            .contains("## Report")
    );

    let (instance, pid, stamp, generation) = b.pane(&target);
    b.stop(true);
    assert_eq!(read_start_time(pid), Some(stamp));
    a.start();
    let (id, child, start, next) = a.pane(&sender);
    assert_eq!((id, child, start), (old_id, old_pid, old_start));
    assert_eq!(shim_pid(), shim);
    assert_eq!(read_start_time(shim), Some(shim_start));
    assert!(next > old_gen);
    eprintln!("SIGTERM restart retained shim {shim}, control_gen {old_gen} -> {next}");
    let (mut local, _) = Terminal::open(&a, &sender);
    b.start();
    let (resumed, child, start, next) = b.pane(&target);
    assert_eq!((resumed, child, start), (instance, pid, stamp));
    assert!(next > generation);
    eprintln!("same shim child PID {pid}, control_gen {generation} -> {next}");
    let (mut remote, screen) = Terminal::open(&a, &target);
    assert!(screen.contains(&offline.id), "{screen:?}");
    remote.send(Payload::Input(b"after-restart\r".to_vec()));
    remote.expect("after-restart");
    local.expect("DONE: recovered");
    eventually("outbox ACK", || {
        b.exists(
            "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='acked'",
            &offline.channel,
        )
    });
    offline.assert_report(&b, "DONE: recovered");

    check_back_to_shell(&a, &b, &sender, &mut local);
    crash_while_waiting(&a, &b, &sender, &target, &mut local);
    drop((local, remote));
    offline.assert_report(&b, "DONE: recovered");
    a.cli(None, &["kill", &sender.to_string()]);
    // Kill returns the shim's reap report. A's topology stays incomplete until
    // the supervisor commits the exit, which can now lag B's first live delta.
    eventually("sender exit committed before topology checks", || {
        a.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            &sender.to_string(),
        )
    });
    control::exercise(&a, &mut b);
    terminal::exercise(&a, &b);
    templates::exercise(&a, &b);
    nekox::exercise(&a, &mut b);
    interaction::run(&b, &a);
    a.stop(false);
    b.stop(false);
}

// Exercise the actual CLI against an outer terminal independent of the shim PTY.
fn check_run(node: &Node) {
    use std::io::{Read, Write};
    use std::os::fd::{AsRawFd, FromRawFd};
    struct CommandGuard(Child);
    impl Drop for CommandGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let (mut master, slave) = unsafe {
        let mut master = -1;
        let mut slave = -1;
        // SAFETY: openpty initializes both descriptors. No name buffer is requested.
        assert_eq!(
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut()
            ),
            0
        );
        for fd in [master, slave] {
            assert_eq!(libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC), 0);
        }
        (fs::File::from_raw_fd(master), fs::File::from_raw_fd(slave))
    };
    let attrs = || unsafe {
        let mut t = std::mem::zeroed();
        assert_eq!(libc::tcgetattr(slave.as_raw_fd(), &mut t), 0);
        (
            t.c_lflag & !libc::PENDIN,
            t.c_iflag,
            t.c_oflag,
            t.c_cflag,
            t.c_cc,
        )
    };
    let before = attrs();
    let mut start = node.command();
    start.args([
        "run",
        "--",
        "/bin/sh",
        "-c",
        r#"stty raw -echo; printf 'probe-ready'
           until [ "$(stty size)" = '37 97' ]; do sleep 0.05; done
           printf 'resize-ok'; od -An -tx1 -N1; exec /bin/cat"#,
    ]);
    let mut child = CommandGuard(
        start
            .stdin(slave.try_clone().unwrap())
            .stdout(slave.try_clone().unwrap())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    fn expect(master: &mut fs::File, needle: &str) {
        let mut output = Vec::new();
        eventually(needle, || {
            let mut p = libc::pollfd {
                fd: master.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one initialized pollfd for the borrowed master descriptor.
            if unsafe { libc::poll(&mut p, 1, 10) } > 0 {
                let mut buf = [0; 4096];
                let n = master.read(&mut buf).unwrap();
                output.extend_from_slice(&buf[..n]);
            }
            String::from_utf8_lossy(&output).contains(needle)
        });
    }
    expect(&mut master, "probe-ready");
    assert_eq!(attrs().0 & (libc::ICANON | libc::ECHO), 0);
    let size = libc::winsize {
        ws_col: 97,
        ws_row: 37,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: update this test's outer terminal and notify its own CLI process.
    unsafe {
        assert_eq!(libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &size), 0);
        assert_eq!(libc::kill(child.0.id() as i32, libc::SIGWINCH), 0);
    }
    expect(&mut master, "resize-ok");
    master.write_all(b"\x1b").unwrap();
    expect(&mut master, "1b");
    master.write_all(b"\x1d").unwrap();
    eventually("detach", || child.0.try_wait().unwrap().is_some());
    assert!(child.0.wait().unwrap().success());
    assert_eq!(attrs(), before);
    let mut stderr = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    let key: PaneKey = stderr.trim().parse().unwrap();
    let (mut term, _) = Terminal::open(node, &key);
    term.send(Payload::Input(b"still-running".to_vec()));
    term.expect("still-running");
    drop(term);
    node.cli(None, &["kill", key.pane_id()]);
}
