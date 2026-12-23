//! Exercise legacy REST and JSON terminal clients against the same native PTY.
use super::*;
use reqwest::Method;

fn request(node: &Node, method: Method, path: &str, body: Value) -> reqwest::blocking::Response {
    let req = node
        .http
        .request(method, format!("http://{}/v1{path}", node.addr))
        .bearer_auth(TOKEN);
    let req = if body.is_null() { req } else { req.json(&body) };
    req.send().unwrap()
}

#[track_caller]
fn rpc(node: &Node, method: Method, path: &str, body: Value) -> Value {
    let resp = request(node, method, path, body);
    let code = resp.status();
    let val: Value = resp.json().unwrap();
    let expected = if path.ends_with("/sessions") || path.ends_with("/windows") {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    assert_eq!(code, expected, "{path} {val}");
    val
}

fn send(ws: &mut WebSocket<TcpStream>, msg: Value) {
    ws.send(Message::Text(msg.to_string().into())).unwrap();
}

fn receive(ws: &mut WebSocket<TcpStream>, kind: &str, id: &str) -> Value {
    let start = Instant::now();
    loop {
        let e = streams::event(ws);
        assert!(start.elapsed() < WAIT, "waiting for {kind}");
        if e["type"] == kind {
            assert_eq!(e["seq"], 0);
            if !id.is_empty() {
                assert_eq!(e["sessionId"], id);
            }
            return e["payload"].clone();
        }
        assert_ne!(e["type"], "terminal.closed", "unexpected close {e}");
    }
}

fn output(ws: &mut WebSocket<TcpStream>, id: &str, needle: &str) {
    let start = Instant::now();
    let mut data = String::new();
    while !data.contains(needle) {
        assert!(start.elapsed() < WAIT, "waiting for {needle}");
        let p = receive(ws, "terminal.output", id);
        assert_eq!(p["snapshot"], false);
        assert!(p["dataBase64"].as_str().is_some_and(|s| !s.is_empty()));
        data.push_str(p["data"].as_str().unwrap());
    }
}

fn detached(owner: &Node, key: &str) {
    eventually("release of legacy subscription", || {
        rpc(owner, Method::GET, "/topology", Value::Null)["panes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["key"] == key && p["attached"] == false)
    });
}

pub(super) fn exercise(a: &Node, b: &Node) {
    let root = format!("/machines/{}/tmux", b.id);
    let list = || rpc(a, Method::GET, &format!("{root}/panes"), Value::Null);
    let created = rpc(
        a,
        Method::POST,
        &format!("{root}/sessions"),
        json!({"name":"legacy","windowName":"first","cwd":b.dir,"command":"printf '%s%s\\n' one two","waitMs":300}),
    );
    assert!(
        created["screenTail"].as_str().unwrap().contains("onetwo"),
        "{created}"
    );
    let pane = &created["pane"];
    assert_eq!(pane["machineId"], b.id);
    assert_eq!(pane["windowName"], "first");
    let id = pane["paneId"].as_str().unwrap();
    let key: PaneKey = pane["id"].as_str().unwrap().parse().unwrap();
    assert_eq!(key.node_id(), b.id);
    assert!(b.pane(&key).1 > 0);
    eventually("shell is launchable in bootstrap", || {
        rpc(b, Method::GET, "/bootstrap", Value::Null)["barePanes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["paneId"] == id && p["canLaunch"] == true)
    });
    assert!(!a.exists("SELECT 1 FROM pane_instances WHERE pane_id=?", id));
    let duplicate = request(
        a,
        Method::POST,
        &format!("{root}/sessions"),
        json!({"name":"legacy"}),
    );
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);

    for target in ["%2512", "local%3Asurface"] {
        let rejected = request(
            a,
            Method::DELETE,
            &format!("{root}/panes/{target}"),
            Value::Null,
        );
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            rejected.json::<Value>().unwrap()["error"]["code"],
            "bad_request"
        );
    }
    let other = rpc(
        a,
        Method::POST,
        &format!("{root}/windows"),
        json!({"session":"legacy","windowName":"second"}),
    );
    assert_eq!(other["pane"]["session"], "legacy");
    assert_eq!(
        list()["panes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| p["session"] == "legacy")
            .count(),
        2
    );
    let path = format!("{root}/panes/{id}");
    let keys = rpc(
        a,
        Method::POST,
        &format!("{path}/keys"),
        json!({"text":"printf '%s%s\\n' test keys","keys":["Enter"]}),
    );
    assert_eq!(keys["ok"], true);
    eventually("shell result in screen capture", || {
        let screen = rpc(
            a,
            Method::GET,
            &format!("{path}/screen?lines=32&ansi=1"),
            Value::Null,
        );
        assert_eq!(screen["ansi"], true);
        screen["text"].as_str().unwrap().contains("testkeys")
    });
    rpc(
        a,
        Method::POST,
        &format!("{path}/run"),
        json!({"command":"exec ./codex","waitMs":100}),
    );
    b.cli(Some(&key), &["join"]);
    let panes = list();
    let tracked = panes["panes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["paneId"] == id)
        .unwrap();
    let session = tracked["trackedSessionId"].as_str().unwrap();
    let subscribe = json!({"type":"terminal.subscribe","sessionId":session});
    let mut ws = streams::connect(a, "/v1/ws", true);
    send(&mut ws, subscribe.clone());
    let snapshot = receive(&mut ws, "terminal.snapshot", session);
    assert_eq!(snapshot["snapshot"], true);
    assert_eq!(snapshot["leaseGranted"], true);
    send(
        &mut ws,
        json!({"type":"terminal.resize","sessionId":session,"cols":103,"rows":30}),
    );
    let resized = receive(&mut ws, "terminal.snapshot", session);
    assert_eq!(resized["cols"], 103);
    assert_eq!(resized["rows"], 30);
    let via_rest = rpc(
        a,
        Method::POST,
        &format!("{path}/keys"),
        json!({"text":"through-controller","keys":["Enter"]}),
    );
    assert_eq!(via_rest["ok"], true);
    output(&mut ws, session, "through-controller");
    send(
        &mut ws,
        json!({"type":"terminal.input","sessionId":session,"text":"hello-legacy","keys":["Enter"]}),
    );
    output(&mut ws, session, "hello-legacy");
    send(
        &mut ws,
        json!({"type":"terminal.input","sessionId":session,"dataBase64":"cmF3LWRhdGEN"}),
    );
    output(&mut ws, session, "raw-data");
    send(
        &mut ws,
        json!({"type":"terminal.unsubscribe","sessionId":session}),
    );
    assert_eq!(
        receive(&mut ws, "terminal.closed", session)["reason"],
        "unsubscribed"
    );
    send(&mut ws, json!({"type":"ping"}));
    receive(&mut ws, "pong", "");
    detached(b, &key.to_string());

    // A local subscription must now obtain the lease. Disconnect without
    // unsubscribe, then verify a remote subscription can acquire it again.
    let mut local = streams::connect(b, "/v1/ws", true);
    send(&mut local, subscribe.clone());
    assert_eq!(
        receive(&mut local, "terminal.snapshot", session)["leaseGranted"],
        true
    );
    drop(local);
    detached(b, &key.to_string());
    send(&mut ws, subscribe);
    assert_eq!(
        receive(&mut ws, "terminal.snapshot", session)["leaseGranted"],
        true
    );
    let removed = rpc(a, Method::DELETE, &path, Value::Null);
    assert_eq!(removed["target"], id);
    receive(&mut ws, "terminal.closed", session);
    send(&mut ws, json!({"type":"ping"}));
    receive(&mut ws, "pong", "");
    let closed = rpc(
        a,
        Method::DELETE,
        &format!("{root}/sessions/legacy"),
        Value::Null,
    );
    assert_eq!(closed["target"], "legacy");
    assert!(
        list()["panes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["session"] != "legacy")
    );
}
