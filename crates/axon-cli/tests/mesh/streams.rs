//! Run under the mesh fixture's process reaper, on a separate private node.
use super::*;
use axon_dispatch::Store;
use axon_proto::term_frame::{HEADER_LEN, SYNC_FRAME};
use std::io::{Read, Write};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub(super) fn exercise(root: &Path) {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut node = Node::configure(root, "one", addr, "");
    // Events from before the daemon started are gone, only their number stays.
    let db = Store::open(node.dir.join("axon.db"), node.id).unwrap();
    for n in 1..=420 {
        db.append_event("test.event", None, json!({"n":n})).unwrap();
    }
    drop(db);
    node.start();
    idle_ping(&node);
    replay(&node);
    let pane: PaneKey = node
        .cli(None, &["new", "--cmd", "exec /bin/cat"])
        .parse()
        .unwrap();
    hooks(&node, &pane);
    unterminated_hook(&node, &pane);
    let other = node.agent();
    multiplex(&node, &pane, &other);
    node.cli(None, &["kill", &pane.to_string()]);
    node.cli(None, &["kill", &other.to_string()]);
    let mut events = connect(&node, "/v1/ws", true);
    node.stop(false);
    while !matches!(events.read().unwrap(), Message::Close(_)) {}
    let start = Instant::now();
    run_hook(&node, &pane, "missing", json!({"hook_event_name":"Stop"}));
    assert!(start.elapsed() < Duration::from_secs(1));
}

pub(super) fn connect(node: &Node, route: &str, header: bool) -> WebSocket<TcpStream> {
    let tcp = TcpStream::connect_timeout(&node.addr, WAIT).unwrap();
    tcp.set_read_timeout(Some(WAIT)).unwrap();
    tcp.set_write_timeout(Some(WAIT)).unwrap();
    let mut req = format!("ws://{}{route}", node.addr)
        .into_client_request()
        .unwrap();
    if header {
        req.headers_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    }
    client(req, tcp).unwrap().0
}

pub(super) fn event(ws: &mut WebSocket<TcpStream>) -> Value {
    loop {
        match ws.read().unwrap() {
            Message::Text(t) => return serde_json::from_str(&t).unwrap(),
            Message::Ping(_) | Message::Pong(_) => continue,
            m => panic!("unexpected event frame {m:?}"),
        }
    }
}

fn idle_ping(n: &Node) {
    let mut ws = connect(n, "/v1/ws", true);
    ws.get_mut()
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let ping = b"client ping".to_vec();
    ws.send(Message::Ping(ping.clone().into())).unwrap();
    assert_eq!(ws.read().unwrap(), Message::Pong(ping.into()));
}

fn replay(n: &Node) {
    let base = format!("http://{}", n.addr);
    for path in ["/v1/ws?token=invalid", "/v1/events", "/v1/topology"] {
        assert_eq!(
            n.http.get(format!("{base}{path}")).send().unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let get = |after| {
        n.http
            .get(format!("{base}/v1/events?after_seq={after}&limit=5"))
            .bearer_auth(TOKEN)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .unwrap()
    };
    let page = get(10);
    assert_eq!(page["resyncRequired"], true);
    assert_eq!(page["events"], json!([]));
    let mut stale = connect(n, &format!("/v1/ws?after_seq=10&token={TOKEN}"), false);
    let v = event(&mut stale);
    assert_eq!(v["seq"], 0);
    assert_eq!(v["type"], "resync.required");

    let key = n.cli(None, &["new", "--cmd", "exec /bin/cat"]);
    let rename = |name: &str| {
        n.http
            .patch(format!("{base}/v1/panes/{key}"))
            .bearer_auth(TOKEN)
            .json(&json!({"displayName": name}))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap();
    };
    rename("first");
    let mut seq = get(0)["latestSeq"].as_i64().unwrap();
    assert!(seq > 420);
    // Three events for each: the layout, the window and the pane.
    let (from, count) = (seq, 140);
    for i in 0..count {
        rename(&format!("n{i}"));
    }
    let page = get(from);
    assert_eq!(page["hasMore"], true);
    assert_eq!(page["events"][0]["seq"], from + 1);
    let mut live = connect(n, &format!("/v1/ws?after_seq={from}&device_id=test"), true);
    // Trigger a live mutation before draining the >2-page replay.
    rename("last");
    loop {
        let e = event(&mut live);
        seq += 1;
        assert_eq!(e["seq"], seq);
        if e["type"] == "pane.meta" && e["payload"]["displayName"] == "last" {
            break;
        }
        assert!(seq < from + 4 * count);
    }
    assert!(seq > from + 2 * 200);
    for msg in [
        json!({"type":"client.state","state":"background"}),
        json!({"type":"ping"}),
    ] {
        live.send(Message::Text(msg.to_string().into())).unwrap();
    }
    loop {
        let v = event(&mut live);
        if v["type"] == "pong" {
            assert_eq!(v["seq"], 0);
            assert!(v["payload"]["latestSeq"].as_i64().unwrap() >= seq);
            break;
        }
        seq += 1;
        assert_eq!(v["seq"], seq);
    }
    n.cli(None, &["kill", &key]);
}

fn run_hook(n: &Node, key: &PaneKey, instance: &str, payload: Value) {
    let mut child = Command::new(n.dir.join("axon-hook.sh"))
        .env_clear()
        .env("HOME", &n.dir)
        .env("PATH", Path::new(AXON).parent().unwrap())
        .env("AXON_SOCK", n.dir.join("axon.sock"))
        .env("AXON_PANE_ID", key.pane_id())
        .env("AXON_INSTANCE_ID", instance)
        .args(["--provider", "claude"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{payload}").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success() && output.stdout.is_empty() && output.stderr.is_empty(),
        "{output:?}"
    );
}
fn unterminated_hook(n: &Node, key: &PaneKey) {
    let mut cmd = n.command();
    cmd.env("AXON_SOCK", n.dir.join("axon.sock"))
        .env("AXON_PANE_ID", key.pane_id())
        .env("AXON_INSTANCE_ID", n.pane(key).0)
        .args(["hook", "--provider", "claude"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let start = Instant::now();
    let mut child = cmd.spawn().unwrap();
    // Keep the writer alive even while waiting. wait_with_output alone
    // would close the child's stdin and silently bypass the deadline.
    let mut writer = child.stdin.take().unwrap();
    writer.write_all(b"{").unwrap();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(2) {
            let _ = child.kill();
            child.wait().unwrap();
            panic!("hook blocked on stdin for over two seconds");
        }
        sleep(Duration::from_millis(5));
    }
    let elapsed = start.elapsed();
    let output = child.wait_with_output().unwrap();
    drop(writer);
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    assert!(
        output.status.success() && output.stdout.is_empty() && output.stderr.is_empty(),
        "{output:?}"
    );
}

fn hooks(n: &Node, key: &PaneKey) {
    let setup = n
        .command()
        .env("AXON_STATE_DIR", &n.dir)
        .env("CLAUDE_CONFIG_DIR", n.dir.join(".claude"))
        .args(["setup", "--provider", "claude"])
        .output()
        .unwrap();
    assert!(setup.status.success(), "{setup:?}");
    let transcript = n.dir.join("demo.jsonl");
    fs::write(&transcript, "").unwrap();
    let start = json!({"hook_event_name":"SessionStart","session_id":"demo","transcript_path":transcript,"cwd":n.dir});
    assert_eq!(
        n.http
            .post(format!("http://{}/internal/hook", n.addr))
            .bearer_auth(TOKEN)
            .json(&start)
            .send()
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let mut ws = connect(n, "/v1/ws", true);
    let instance = n.pane(key).0;
    run_hook(n, key, "stale", start.clone());
    assert!(!n.exists("SELECT 1 FROM sessions WHERE pane_key=?", &key.to_string()));
    run_hook(n, key, &instance, start);
    assert!(n.exists(
        "SELECT 1 FROM sessions WHERE provider='claude' AND status='idle' AND instance_id=?",
        &instance
    ));
    run_hook(
        n,
        key,
        &instance,
        json!({"hook_event_name":"UserPromptSubmit","session_id":"demo"}),
    );
    assert!(n.exists(
        "SELECT 1 FROM sessions WHERE status='running' AND instance_id=?",
        &instance
    ));
    fs::write(&transcript,concat!(r#"{"type":"assistant","message":{"stop_reason":"end_turn","content":"answer from file"}}"#,"\n")).unwrap();
    let mut flags = [false; 3];
    let mut live_item_id = String::new();
    let since = Instant::now();
    while flags.contains(&false) {
        let e = event(&mut ws);
        match e["type"].as_str().unwrap() {
            "pane.state"
                if e["payload"]["paneKey"] == key.to_string()
                    && e["payload"]["state"] == "running" =>
            {
                flags[0] = true
            }
            "session.upsert" if e["payload"]["session"]["provider"] == "claude" => flags[1] = true,
            "timeline.append" if e["payload"].to_string().contains("answer from file") => {
                live_item_id = e["payload"]["item"]["id"].as_str().unwrap_or("").to_owned();
                flags[2] = true
            }
            _ => {}
        }
        assert!(since.elapsed() < WAIT, "missing hook events {flags:?}");
    }
    assert!(
        !live_item_id.is_empty(),
        "live timeline.append must carry deterministic id"
    );
    assert!(
        !n.exists(
            "SELECT 1 FROM timeline_items WHERE item_json LIKE ?",
            "%answer from file%"
        ),
        "JSONL transcript entries must not be persisted to timeline_items"
    );
    let session_id: String = n
        .db()
        .query_row(
            "SELECT id FROM sessions WHERE active=1 AND instance_id=?",
            [&instance],
            |r| r.get(0),
        )
        .unwrap();
    let timeline: Value = n
        .http
        .get(format!(
            "http://{}/v1/sessions/{session_id}/timeline",
            n.addr
        ))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .json()
        .unwrap();
    let history_item = timeline["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["markdown"] == "answer from file")
        .expect("timeline must return JSONL entry directly from file");
    assert_eq!(
        history_item["id"].as_str().unwrap(),
        live_item_id,
        "live timeline.append and GET /timeline must produce identical deterministic IDs"
    );
    run_hook(
        n,
        key,
        &instance,
        json!({"hook_event_name":"Notification","notification_type":"permission_prompt","permission_id":"permission1"}),
    );
    assert!(n.exists(
        "SELECT 1 FROM approvals WHERE status='pending' AND permission_id=?",
        "permission1"
    ));
    run_hook(
        n,
        key,
        &instance,
        json!({"hook_event_name":"PreToolUse","tool_name":"AskUserQuestion","tool_use_id":"ask1","tool_input":{"questions":[{"question":"Mode?","options":["yes","no"]}]}}),
    );
    assert!(n.exists(
        "SELECT 1 FROM questions WHERE status='pending' AND ask_id=?",
        "ask1"
    ));
    run_hook(n, key, &instance, json!({"hook_event_name":"Stop"}));
    assert!(n.exists(
        "SELECT 1 FROM sessions WHERE status='idle' AND instance_id=?",
        &instance
    ));
    assert!(n.exists(
        "SELECT 1 FROM approvals WHERE status='expired' AND permission_id=?",
        "permission1"
    ));
}

fn subscribe(key: &PaneKey) -> Payload {
    Payload::Subscribe(Subscribe {
        pane_key: key.clone(),
        cols: 82,
        rows: 27,
        is_owner: true,
    })
}
fn frame(id: u32, payload: Payload) -> Vec<u8> {
    TermFrame {
        stream_id: id,
        payload,
        flags: 0,
    }
    .encode()
    .unwrap()
}
fn hydration(f: TermFrame) {
    assert_eq!(f.flags & SYNC_FRAME, SYNC_FRAME);
    let Payload::HydrateSnapshot { raw_bytes, .. } = f.payload else {
        panic!("missing hydration")
    };
    assert!(raw_bytes.starts_with(b"\x1b[?2026h"));
    assert!(raw_bytes.ends_with(b"\x1b[?2026l"));
    assert_eq!(
        raw_bytes.windows(7).filter(|v| *v == b"\x1b[?2026").count(),
        2
    );
}
fn multiplex(n: &Node, a: &PaneKey, b: &PaneKey) {
    // First exercise the raw UDS upgrade and length-delimited binary framing.
    let mut uds = UnixStream::connect(n.dir.join("axon.sock")).unwrap();
    uds.set_read_timeout(Some(WAIT)).unwrap();
    uds.write_all(b"GET /v1/ws/term HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: axon-term\r\n\r\n").unwrap();
    let mut response = vec![];
    while !response.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        uds.read_exact(&mut byte).unwrap();
        response.push(byte[0]);
        assert!(response.len() < 4096);
    }
    assert!(response.starts_with(b"HTTP/1.1 101 "));
    let mut sub = subscribe(a);
    if let Payload::Subscribe(s) = &mut sub {
        s.is_owner = false;
    }
    uds.write_all(&frame(1, sub)).unwrap();
    let mut read = || {
        let mut bytes = [0; HEADER_LEN];
        uds.read_exact(&mut bytes).unwrap();
        let len = TermFrame::decode_header(&bytes).unwrap().payload_len;
        let mut bytes = bytes.to_vec();
        bytes.resize(HEADER_LEN + len as usize, 0);
        uds.read_exact(&mut bytes[HEADER_LEN..]).unwrap();
        TermFrame::decode(&bytes).unwrap()
    };
    let Payload::StreamState(ack) = read().payload else {
        panic!("no state")
    };
    assert_eq!(ack.lease_granted, Some(false));
    hydration(read());
    drop(uds);

    let mut ws = connect(n, "/v1/ws/term", true);
    let send = |ws: &mut WebSocket<TcpStream>, id, p| {
        ws.send(Message::Binary(frame(id, p).into())).unwrap()
    };
    let recv = |ws: &mut WebSocket<TcpStream>, id| loop {
        if let Message::Binary(bytes) = ws.read().unwrap() {
            let f = TermFrame::decode(&bytes).unwrap();
            assert_eq!(f.stream_id, id);
            break f;
        }
    };
    let mut old = 0;
    for (id, key) in [(1, a), (2, b)] {
        send(&mut ws, id, subscribe(key));
        let Payload::StreamState(s) = recv(&mut ws, id).payload else {
            panic!("missing state")
        };
        assert_eq!(s.lease_granted, Some(true));
        if id == 1 {
            old = s.lease_gen.unwrap();
        }
        hydration(recv(&mut ws, id));
    }
    send(&mut ws, 1, Payload::Pause);
    let Payload::StreamState(s) = recv(&mut ws, 1).payload else {
        panic!("no pause ack")
    };
    assert_eq!(s.lease_granted, Some(false));
    for p in [
        Payload::Input(b"denied".to_vec()),
        Payload::Resize { cols: 10, rows: 10 },
    ] {
        send(&mut ws, 1, p);
        assert!(matches!(recv(&mut ws,1).payload,Payload::Error(e) if e.code=="lease_required"));
    }
    send(&mut ws, 2, Payload::Input(b"sibling".to_vec()));
    let mut output = Vec::new();
    while !output.ends_with(b"sibling") {
        let Payload::Output(bytes) = recv(&mut ws, 2).payload else {
            panic!("missing sibling")
        };
        output.extend(bytes);
    }
    send(&mut ws, 1, Payload::Resume);
    let Payload::StreamState(s) = recv(&mut ws, 1).payload else {
        panic!("no resume ack")
    };
    assert!(s.lease_gen.unwrap() > old && s.lease_granted == Some(true));
    hydration(recv(&mut ws, 1));
}
