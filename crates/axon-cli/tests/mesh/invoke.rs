//! `axon mac` from an agent on A to a stand-in for the Nekox app on B.
use super::*;
use axon_proto::auth::PEER_AUTH_PURPOSE_RPC;
use base64::{Engine, prelude::BASE64_STANDARD};

/// A command that runs in a pane of its own, as an agent would run it.
struct Asked {
    key: PaneKey,
    dir: PathBuf,
}

impl Asked {
    /// `args` go through a file outside the directory of the node, which must
    /// not get to know them.
    fn new(node: &Node, args: &str) -> Self {
        let dir = node.dir.parent().unwrap().join(Uuid::new_v4().to_string());
        fs::create_dir(&dir).unwrap();
        let script = dir.join("ask.sh");
        fs::write(
            &script,
            format!(
                "cd {dir:?}\n{AXON} mac {args} >out 2>err\necho $? >code.new\nmv code.new code\n"
            ),
        )
        .unwrap();
        let command = format!("exec sh {}", script.display());
        let key = node.cli(None, &["new", "--window", "asker", "--cmd", &command]);
        Self {
            key: key.parse().unwrap(),
            dir,
        }
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.join(name)).unwrap()
    }

    /// The exit code, stdout and stderr.
    #[track_caller]
    fn end(&self) -> (i32, String, String) {
        eventually("end of axon mac", || self.dir.join("code").exists());
        let code = self.read("code").trim().parse().unwrap();
        (code, self.read("out"), self.read("err"))
    }

    #[track_caller]
    fn fails_with(&self, code: &str) -> String {
        let (status, out, err) = self.end();
        assert_eq!((status, out.as_str()), (1, ""), "{err}");
        assert!(err.contains(&format!("{code}: ")), "{err}");
        err
    }
}

/// A test that waits for the app in vain needs what the command said.
impl Drop for Asked {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let read = |name| fs::read_to_string(self.dir.join(name));
            eprintln!("axon mac: {:?} {:?}", read("code"), read("err"));
        }
    }
}

type App = WebSocket<UnixStream>;

fn app(node: &Node, generation: u64) -> App {
    let mut ws = adapter(node);
    register(
        &mut ws,
        &json!({"adapterId":"nekox-desktop","leaseGen":generation,"surfaces":[],
            "capabilities":["desktop"]}),
    );
    ws
}

#[track_caller]
fn receive(app: &mut App) -> Value {
    serde_json::from_str(app.read().unwrap().to_text().unwrap()).unwrap()
}

fn answer(app: &mut App, call: &Value, key: &str, value: Value) {
    let id = &call["invoke"]["id"];
    let text = json!({"result":{"id":id, key:value}}).to_string();
    app.send(Message::Text(text.into())).unwrap();
}

/// Nothing arrives for a while.
fn assert_silent(app: &mut App) {
    let limit = |ws: &App, time| ws.get_ref().set_read_timeout(Some(time)).unwrap();
    limit(app, Duration::from_millis(300));
    let got = app.read();
    assert!(got.is_err(), "{got:?}");
    limit(app, WAIT);
}

fn post(to: &Node, from: &str, body: &Value) -> reqwest::blocking::Response {
    let path = "/peer/v1/invoke";
    let body = body.to_string();
    let ts = chrono::Utc::now().timestamp().to_string();
    let nonce = Uuid::new_v4().to_string();
    let canonical = canonical_peer_message(
        auth::PEER_AUTH_VERSION,
        PEER_AUTH_PURPOSE_RPC,
        from,
        to.id,
        "POST",
        path,
        &sha256_hex(&body),
        &ts,
        &nonce,
    );
    to.http
        .post(format!("http://{}{path}", to.addr))
        .header(auth::HEADER_NODE_ID, from)
        .header(auth::HEADER_TIMESTAMP, ts)
        .header(auth::HEADER_NONCE, nonce)
        .header(auth::HEADER_SIGNATURE, compute_hmac(SECRET, canonical))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .unwrap()
}

/// Node "b", with a peer "a" that only the test speaks for.
fn single(root: &Path) -> Node {
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"http://{}\"\n", free_tcp());
    Node::configure(root, "b", free_tcp(), &peers)
}

fn root() -> crate::guard::TestDir {
    crate::guard::TestDir::new(
        tempfile::Builder::new()
            .prefix("i")
            .tempdir_in(short_temp_dir().canonicalize().unwrap())
            .unwrap(),
    )
}

/// Its log goes to a file.
fn start_logged(node: &mut Node) {
    let log = fs::File::create(node.dir.join("daemon.log")).unwrap();
    node.daemon = Some(
        node.command()
            .args(["daemon", "--config", "config.toml"])
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    eventually("daemon", || {
        node.dir.join("axon.sock").exists()
            && node
                .http
                .get(format!("http://{}/v1/health", node.addr))
                .send()
                .is_ok_and(|r| r.status().is_success())
    });
}

/// No file of the node, such as its log or database, has this text.
fn assert_not_kept(node: &Node, text: &str) {
    let mut dirs = vec![node.dir.clone()];
    let mut files = 0;
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap().flatten() {
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file()
                && let Ok(data) = fs::read(entry.path())
            {
                files += 1;
                let found = data.windows(text.len()).any(|part| part == text.as_bytes());
                assert!(!found, "{text} is in {:?}", entry.path());
            }
        }
    }
    assert!(files > 3);
}

#[test]
fn agents_use_the_desktop_of_another_node() {
    let tmp = root();
    let root = tmp.path();
    let ports = [free_tcp(), free_tcp()];
    let peers: String = ["a", "b"]
        .iter()
        .zip(&ports)
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let mut a = Node::configure(root, "a", ports[0], &peers);
    let mut b = Node::configure(root, "b", ports[1], &peers);
    start_logged(&mut b);
    start_logged(&mut a);
    eventually("both nodes online", || a.host("b")["online"] == true);

    let health = format!("http://{}/v1/health", b.addr);
    let health: Value = b.http.get(health).send().unwrap().json().unwrap();
    assert_eq!(health["adapterCapabilities"], json!(["desktop"]));

    // Nothing is connected yet.
    let err = Asked::new(&a, "status --host b").fails_with("unavailable");
    assert!(err.contains("on b"), "{err}");

    // An adapter without capabilities may not send as much, and gets no calls.
    let mut old = adapter(&b);
    register(
        &mut old,
        &json!({"adapterId":"tabs","leaseGen":1,"surfaces":[]}),
    );
    Asked::new(&b, "status").fails_with("unavailable");
    let long = json!({"adapterId":"tabs","leaseGen":1,"surfaces":[],"x":"x".repeat(2 << 20)});
    let _ = old.send(Message::Text(long.to_string().into()));
    assert_disconnected(&mut old);

    let mut nekox = app(&b, 1);

    // From an agent on the same machine.
    let asked = Asked::new(&b, "windows --json");
    let call = receive(&mut nekox);
    let id = call["invoke"]["id"].as_str().unwrap();
    assert_eq!(
        call,
        json!({"invoke":{"id":id,"capability":"desktop","action":"windows","params":{},
            "caller":{"node":"b","paneKey":asked.key,"name":"asker","provider":"shell"},
            "timeoutMs":90000}})
    );
    answer(&mut nekox, &call, "value", json!([{"windowId":7}]));
    assert_eq!(
        asked.end(),
        (0, "[{\"windowId\":7}]\n".into(), String::new())
    );

    // From another one, with a picture that is as big as they get.
    let picture: Vec<u8> = (0..8 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let asked = Asked::new(&a, "shot --host b --window 7");
    let call = receive(&mut nekox);
    assert_eq!(call["invoke"]["action"], "screenshot");
    assert_eq!(call["invoke"]["params"], json!({"windowId":7}));
    assert_eq!(call["invoke"]["caller"]["node"], "a");
    assert_eq!(call["invoke"]["caller"]["paneKey"], json!(asked.key));
    let data = BASE64_STANDARD.encode(&picture);
    let value = json!({"mimeType":"image/png","data":data,"width":2000,"height":1000,"scale":2});
    answer(&mut nekox, &call, "value", value);
    let (code, out, err) = asked.end();
    assert_eq!(code, 0, "{err}");
    let path = Path::new(out.trim_end());
    assert!(path.is_absolute() && out.ends_with(".png\n"), "{out}");
    assert!(fs::read(path).unwrap() == picture);
    fs::remove_file(path).unwrap();

    // The user refuses. Neither the text nor the answer is kept anywhere.
    let asked = Asked::new(&a, "type --host b my-typed-secret");
    let call = receive(&mut nekox);
    assert_eq!(call["invoke"]["params"], json!({"text":"my-typed-secret"}));
    let error = json!({"code":"denied","message":"my-answered-secret"});
    answer(&mut nekox, &call, "error", error);
    let err = asked.fails_with("denied");
    assert!(err.contains("my-answered-secret"), "{err}");

    // As much as an agent can say here also gets there.
    let request = json!({"host":"b","capability":"desktop","action":"script",
        "params":{"source":""},"timeoutMs":90000});
    let source = "x".repeat((1 << 20) - request.to_string().len());
    let file = root.join("source");
    fs::write(&file, &source).unwrap();
    let asked = Asked::new(&a, &format!("script --host b - <{}", file.display()));
    let call = receive(&mut nekox);
    assert!(call["invoke"]["params"]["source"] == source.as_str());
    answer(&mut nekox, &call, "value", json!({"output":""}));
    assert_eq!(asked.end().0, 0);

    // The app goes on without the desktop. Its late answer, too long for a
    // connection that never had it, does not end the connection.
    let asked = Asked::new(&a, "status --host b");
    let call = receive(&mut nekox);
    let mut registration =
        json!({"adapterId":"nekox-desktop","leaseGen":1,"surfaces":[],"capabilities":[]});
    let text = registration.to_string();
    nekox.send(Message::Text(text.into())).unwrap();
    assert_eq!(receive(&mut nekox)["cancel"]["id"], call["invoke"]["id"]);
    assert_eq!(receive(&mut nekox)["ok"], true);
    asked.fails_with("disabled");
    answer(&mut nekox, &call, "value", json!("x".repeat(2 << 20)));
    Asked::new(&a, "status --host b").fails_with("unavailable");
    registration["capabilities"] = json!(["desktop"]);
    register(&mut nekox, &registration);

    // The agent stops waiting, by Ctrl-C and by its end.
    for (node, args) in [(&a, "status --host b"), (&b, "status")] {
        let asked = Asked::new(node, args);
        let call = receive(&mut nekox);
        node.cli(
            None,
            &["interrupt", &asked.key.to_string(), "--kind", "ctrl_c"],
        );
        let cancel = json!({"cancel":{"id":call["invoke"]["id"]}});
        assert_eq!(receive(&mut nekox), cancel);
        // It comes too late, and does no harm.
        answer(&mut nekox, &call, "value", json!({}));
    }

    let asked = Asked::new(&a, "status --host b --timeout 1");
    let call = receive(&mut nekox);
    assert_eq!(call["invoke"]["timeoutMs"], 1000);
    assert_eq!(receive(&mut nekox)["cancel"]["id"], call["invoke"]["id"]);
    let err = asked.fails_with("unknown");
    assert!(err.contains("no answer within 1 s"), "{err}");

    // Another app takes over. What the old one still says does not count.
    let asked = Asked::new(&a, "status --host b");
    let call = receive(&mut nekox);
    let mut newer = app(&b, 2);
    let late = json!({"result":{"id":call["invoke"]["id"],"value":{}}});
    let _ = nekox.send(Message::Text(late.to_string().into()));
    assert_disconnected(&mut nekox);
    asked.fails_with("unknown");

    // The connection ends.
    let asked = Asked::new(&a, "status --host b");
    receive(&mut newer);
    drop(newer);
    asked.fails_with("unknown");

    let mut nekox = app(&b, 3);
    // Not from a pane, not with the token of a client, not for somebody else.
    let request = json!({"capability":"desktop","action":"status"});
    let local = Client::builder()
        .unix_socket(b.dir.join("axon.sock"))
        .no_proxy()
        .build()
        .unwrap();
    let refused = local
        .post("http://localhost/internal/invoke")
        .json(&request)
        .send()
        .unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    for path in ["/internal/invoke", "/v1/invoke", "/internal/cli/invoke"] {
        let refused = b
            .http
            .post(format!("http://{}{path}", b.addr))
            .bearer_auth(TOKEN)
            .json(&request)
            .send()
            .unwrap();
        assert_eq!(refused.status(), StatusCode::NOT_FOUND, "{path}");
    }
    let mut call = json!({
        "id":"once","capability":"desktop","action":"status","params":{},"timeoutMs":5000,
        "caller":{"node":"b","paneKey":"b:p1","name":"x","provider":"claude"}
    });
    assert_eq!(post(&b, "a", &call).status(), StatusCode::FORBIDDEN);
    call["caller"]["node"] = json!("a");
    assert_eq!(post(&b, "a", &call).status(), StatusCode::FORBIDDEN);
    assert_silent(&mut nekox);

    // The same call again is not made again.
    call["caller"]["paneKey"] = json!("a:p1");
    let results: Vec<Value> = std::thread::scope(|scope| {
        let first = scope.spawn(|| post(&b, "a", &call).json().unwrap());
        let got = receive(&mut nekox);
        assert_eq!(got["invoke"]["id"], "once");
        let second = post(&b, "a", &call).json().unwrap();
        answer(&mut nekox, &got, "value", json!({"done":true}));
        vec![first.join().unwrap(), second]
    });
    assert_eq!(results[0], json!({"value":{"done":true}}));
    assert_eq!(results[1]["error"]["code"], "unknown");
    assert_silent(&mut nekox);

    // The node of the app goes away during a call.
    let asked = Asked::new(&a, "status --host b");
    receive(&mut nekox);
    b.stop(true);
    asked.fails_with("unknown");

    for node in [&a, &b] {
        assert_not_kept(node, "my-typed-secret");
        assert_not_kept(node, "my-answered-secret");
    }
    let log = fs::read_to_string(b.dir.join("daemon.log")).unwrap();
    let line = log.lines().find(|l| l.contains("denied")).unwrap();
    assert!(line.contains("type") && line.contains("a:p-"), "{line}");
}

/// What a program gets that wants to be an adapter. 101 means that it is one.
const ADAPT: &str = "curl -s -o body -w '%{http_code}' --max-time 2 --unix-socket \"$SOCK\" \
    -H 'Connection: Upgrade' -H 'Upgrade: websocket' -H 'Sec-WebSocket-Version: 13' \
    -H 'Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==' http://localhost/internal/adapter >code.new
mv code.new code";

#[test]
fn an_agent_cannot_take_the_place_of_the_app() {
    let tmp = root();
    let mut b = single(tmp.path());
    b.start();
    // In a session of its own and without its parent, as an app is that `open`
    // starts on macOS.
    let apart = "exec perl -MPOSIX -e \
        'fork and exit; POSIX::setsid(); select undef, undef, undef, 0.5; exec @ARGV' sh adapt.sh";
    for (name, command, expected) in [
        ("pane", "sh adapt.sh; exec cat", "403"),
        ("apart", &format!("({apart}); exec cat"), "101"),
    ] {
        let dir = tmp.path().join(name);
        fs::create_dir(&dir).unwrap();
        let sock = b.dir.join("axon.sock");
        fs::write(dir.join("adapt.sh"), format!("SOCK={sock:?}\n{ADAPT}\n")).unwrap();
        fs::write(dir.join("run.sh"), format!("cd {dir:?}\n{command}\n")).unwrap();
        let command = format!("exec sh {}", dir.join("run.sh").display());
        b.cli(None, &["new", "--cmd", &command]);
        eventually("an answer of the daemon", || dir.join("code").exists());
        let code = fs::read_to_string(dir.join("code")).unwrap();
        assert_eq!(code, expected, "{name}");
    }
}

#[test]
fn an_app_that_does_not_read_is_disconnected() {
    let tmp = root();
    let mut b = single(tmp.path());
    b.start();
    // Longer than the daemon waits, shorter than the call may take.
    let limit = Duration::from_secs(30);
    b.http = Client::builder().no_proxy().timeout(limit).build().unwrap();
    let mut stuck = app(&b, 1);
    // More than fits into the socket. The user would have a minute to allow it.
    let call = |id: &str, text: &str| {
        json!({
            "id":id,"capability":"desktop","action":"type","params":{"text":text},
            "timeoutMs":60000,
            "caller":{"node":"a","paneKey":"a:p1","name":"x","provider":"claude"}
        })
    };
    let lost: Value = post(&b, "a", &call("1", &"x".repeat(1_000_000)))
        .json()
        .unwrap();
    assert_eq!(lost["error"]["code"], "unknown", "{lost}");
    let gone: Value = post(&b, "a", &call("2", "")).json().unwrap();
    assert_eq!(gone["error"]["code"], "unavailable");
    // It may come back at once.
    let mut nekox = app(&b, 2);
    assert!(std::iter::from_fn(|| stuck.read().ok()).count() < 2);
    std::thread::scope(|scope| {
        let sent = scope.spawn(|| post(&b, "a", &call("3", "")).json::<Value>().unwrap());
        let got = receive(&mut nekox);
        answer(&mut nekox, &got, "value", json!(1));
        assert_eq!(sent.join().unwrap(), json!({"value":1}));
    });
}

#[test]
fn a_call_that_is_too_large_is_refused_before_its_signature_is_checked() {
    use std::io::{Read, Write};
    let tmp = root();
    let mut b = single(tmp.path());
    b.start();
    // No body follows, so the daemon cannot wait for it.
    let status = |length: usize| {
        let mut stream = std::net::TcpStream::connect(b.addr).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        let head = [
            "POST /peer/v1/invoke HTTP/1.1".to_owned(),
            "host: b".into(),
            "content-type: application/json".into(),
            format!("content-length: {length}"),
            format!("{}: a", auth::HEADER_NODE_ID),
            format!(
                "{}: {}",
                auth::HEADER_TIMESTAMP,
                chrono::Utc::now().timestamp()
            ),
            format!("{}: {}", auth::HEADER_NONCE, Uuid::new_v4()),
            format!("{}: sha256={}", auth::HEADER_SIGNATURE, "0".repeat(64)),
        ];
        write!(stream, "{}\r\n\r\n", head.join("\r\n")).unwrap();
        let mut line = [0; 12];
        stream.read_exact(&mut line).unwrap();
        String::from_utf8(line.to_vec()).unwrap()
    };
    assert_eq!(status(0), "HTTP/1.1 401");
    assert_eq!(status(2 << 20), "HTTP/1.1 413");
}
