//! Control operations go through A, against native PTYs on B. C stays offline.
use super::*;
use axon_proto::topology::{
    HostStatusEvent, PaneExitedEvent, PaneLayoutEvent, PaneMetaEvent, PaneReadEvent, PaneStateEvent,
};
use reqwest::Method;
use serde_json::from_value;

pub(super) fn request(
    node: &Node,
    method: Method,
    path: &str,
    body: Value,
) -> reqwest::blocking::Response {
    let req = node
        .http
        .request(method, format!("http://{}/v1{path}", node.addr))
        .bearer_auth(TOKEN);
    let req = if body.is_null() { req } else { req.json(&body) };
    req.send().unwrap()
}

#[track_caller]
pub(super) fn rpc(node: &Node, method: Method, path: &str, body: Value) -> Value {
    let response = request(node, method, path, body);
    let code = response.status();
    let text = response.text().unwrap();
    assert!(code.is_success(), "{path}: {code}: {text}");
    serde_json::from_str(&text).unwrap()
}

fn ws(node: &Node) -> WebSocket<TcpStream> {
    let stream = TcpStream::connect_timeout(&node.addr, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let url = format!("ws://{}/v1/ws?token={TOKEN}", node.addr);
    client(url.as_str(), stream).unwrap().0
}

fn event(socket: &mut WebSocket<TcpStream>, kind: &str, check: impl Fn(&Value) -> bool) -> Value {
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < WAIT, "missing {kind}");
        if let Message::Text(text) = socket.read().unwrap() {
            let e: Value = serde_json::from_str(&text).unwrap();
            if e["type"] == kind && check(&e["payload"]) {
                return e["payload"].clone();
            }
        }
    }
}

fn find<'a>(array: &'a Value, field: &str, want: &str) -> &'a Value {
    array
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v[field] == want)
        .unwrap_or_else(|| panic!("missing {field}={want} in {array}"))
}

fn read_receipt(a: &Node, b: &Node, key: &str, instance: &Value) {
    let mut gateway = ws(a);
    let mut owner = ws(b);
    let uds = Client::builder()
        .unix_socket(b.dir.join("axon.sock"))
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    assert_eq!(
        uds.get("http://localhost/v1/topology")
            .send()
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let hook=uds.post("http://localhost/internal/hook")
        .json(&json!({"provider":"claude","paneId":key.split_once(':').unwrap().1,"instanceId":instance,
            "payload":{"hook_event_name":"Stop","session_id":"read-test"}}))
        .send().unwrap().error_for_status().unwrap().json::<Value>().unwrap();
    assert_eq!(hook["accepted"], true);
    let before = rpc(a, Method::GET, "/topology", Value::Null);
    let pane = find(&before["panes"], "key", key);
    assert_eq!(pane["unreadDone"], true);
    assert_eq!(pane["provider"], "claude");
    assert_eq!(pane["state"], "done");
    let receipt = rpc(a, Method::POST, &format!("/panes/{key}/read"), Value::Null);
    assert_eq!(receipt["unreadDone"], false);
    assert_eq!(receipt["readThrough"], pane["doneRev"]);
    for socket in [&mut owner, &mut gateway] {
        let upsert = event(socket, "session.upsert", |p| {
            p["session"]["provider"] == "claude"
        });
        assert_eq!(upsert["session"]["machineId"], "b");
        let state: PaneStateEvent = from_value(event(socket, "pane.state", |p| {
            p["paneKey"] == key && p["state"] == "done"
        }))
        .unwrap();
        assert!(state.unread_done);
        let read = event(socket, "pane.read", |payload| payload["paneKey"] == key);
        let receipt_event: PaneReadEvent = from_value(read.clone()).unwrap();
        assert!(!receipt_event.unread_done);
        assert_eq!(read["readThrough"], receipt["readThrough"]);
        assert!(read["readAt"].as_str().unwrap().ends_with('Z'));
    }
}

pub(super) fn exercise(a: &Node, b: &mut Node) {
    let machines = "/machines/b/sessions";
    let created = rpc(
        a,
        Method::POST,
        machines,
        json!({"name":"Project A","windowName":"Main","cwd":"~",
        "command":"stty raw -echo; printf control-ready; exec /bin/cat"}),
    );
    let session = created["sessionId"].as_str().unwrap();
    let window = created["windowId"].as_str().unwrap();
    let key = created["paneKey"].as_str().unwrap();
    assert!(key.starts_with("b:"));
    let pane = format!("/panes/{key}");
    let second = rpc(
        a,
        Method::POST,
        &format!("{machines}/{session}/windows"),
        json!({"name":"Logs","command":"exec /bin/cat"}),
    );
    assert_eq!(second["sessionId"], session);
    assert_ne!(second["windowId"], window);
    rpc(
        a,
        Method::PATCH,
        &format!("{machines}/{session}"),
        json!({"name":"Renamed"}),
    );
    let mut live = ws(a);
    rpc(
        a,
        Method::PATCH,
        &pane,
        json!({"windowName":"Tools","displayName":"Inspect","pinned":true}),
    );
    let renamed = event(&mut live, "window.renamed", |p| p["windowId"] == window);
    assert_eq!(renamed["hostId"], "b");
    assert_eq!(renamed["windowName"], "Tools");
    let patch: PaneMetaEvent =
        from_value(event(&mut live, "pane.meta", |p| p["paneKey"] == key)).unwrap();
    assert_eq!(patch.display_name, "Inspect");
    assert_eq!(patch.window_name, "Tools");
    assert_eq!(patch.session, "Renamed");
    assert!(patch.pinned);
    eventually("PTY preview", || {
        rpc(
            a,
            Method::GET,
            &format!("{pane}/peek?lines=40&ansi=1"),
            Value::Null,
        )["text"]
            .as_str()
            .is_some_and(|text| text.contains("control-ready"))
    });
    let processes = rpc(a, Method::GET, &format!("{pane}/processes"), Value::Null);
    assert_eq!(processes["panePid"], created["childPid"]);
    assert!(!processes["paneTty"].as_str().unwrap().is_empty());
    assert_eq!(processes["processes"][0]["pid"], created["childPid"]);
    for kind in ["esc", "ctrl_c"] {
        rpc(
            a,
            Method::POST,
            &format!("{pane}/interrupt"),
            json!({"kind":kind}),
        );
    }
    read_receipt(a, b, key, &created["instanceId"]);
    let after = rpc(a, Method::GET, "/topology", Value::Null)["latestSeq"]
        .as_i64()
        .unwrap();
    let child = rpc(
        a,
        Method::POST,
        &format!("{pane}/split"),
        json!({"axis":"vertical","command":"exec /bin/cat"}),
    );
    let split = child["paneKey"].as_str().unwrap();
    let layout: PaneLayoutEvent = from_value(event(&mut live, "pane.layout", |p| {
        p["windowId"] == window && p["paneRects"].as_array().is_some_and(|r| r.len() == 2)
    }))
    .unwrap();
    assert_eq!(layout.host_id, "b");
    event(&mut live, "topology.delta", |p| {
        p["upsertedPanes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["key"] == split)
    });
    let focused = rpc(a, Method::POST, &format!("{pane}/focus"), Value::Null);
    assert_eq!(focused["activePaneId"], key.split_once(':').unwrap().1);
    let view = rpc(a, Method::GET, "/topology", Value::Null);
    let _: axon_proto::topology::TopologyResponse = serde_json::from_value(view.clone()).unwrap();
    assert_eq!(view["hosts"].as_array().unwrap().len(), 3);
    for id in ["a", "b"] {
        let host = find(&view["hosts"], "id", id);
        assert_eq!(host["snapshotComplete"], true);
        assert_eq!(host["latestSeq"], view["cursors"][id]["seq"]);
        assert_eq!(host["logEpoch"], view["cursors"][id]["logEpoch"]);
    }
    assert_eq!(find(&view["hosts"], "id", "c")["online"], false);
    assert_eq!(
        find(&view["sessions"], "sessionId", session)["windowCount"],
        2
    );
    let w = find(&view["windows"], "windowId", window);
    assert_eq!(w["activePaneId"], focused["activePaneId"]);
    assert_eq!(w["paneRects"].as_array().unwrap().len(), 2);
    assert_eq!(w["splitTree"]["root"]["axis"], "vertical");
    let tab = find(&view["panes"], "key", key);
    assert_eq!(tab["readThrough"], tab["doneRev"]);
    assert_eq!(tab["windowPaneCount"], 2);
    assert_eq!(tab["displayName"], "Inspect");
    assert_eq!(tab["pinned"], true);
    // Through a peer: the pane moves, its process does not.
    let moved = rpc(
        a,
        Method::POST,
        &format!("/panes/{split}/window"),
        json!({"windowName":"Moved"}),
    );
    let own = moved["windowId"].as_str().unwrap();
    assert_ne!(own, window);
    assert_eq!(moved["sessionId"], session);
    assert_eq!(moved["windowName"], "Moved");
    event(&mut live, "topology.delta", |p| {
        p["upsertedPanes"].as_array().is_some_and(|panes| {
            panes
                .iter()
                .any(|s| s["key"] == split && s["windowId"] == own)
        })
    });
    let after_move = rpc(
        a,
        Method::GET,
        &format!("/panes/{split}/processes"),
        Value::Null,
    );
    assert_eq!(after_move["panePid"], child["childPid"]);
    let view = rpc(a, Method::GET, "/topology", Value::Null);
    assert_eq!(find(&view["panes"], "key", key)["windowPaneCount"], 1);
    assert_eq!(find(&view["panes"], "key", split)["windowPaneCount"], 1);
    assert_eq!(
        request(
            a,
            Method::POST,
            &format!("/panes/{split}/window"),
            json!({})
        )
        .status(),
        StatusCode::CONFLICT
    );
    // And back beside the pane it left.
    let split_again = rpc(
        a,
        Method::POST,
        &format!("/panes/{split}/split"),
        json!({"axis":"vertical","command":"exec /bin/cat"}),
    );
    let sibling = split_again["paneKey"].as_str().unwrap();
    let into = format!("/panes/{split}/window");
    for (body, status) in [
        (json!({"windowId":own}), StatusCode::CONFLICT),
        (
            json!({"windowId":window,"windowName":"x"}),
            StatusCode::CONFLICT,
        ),
        (json!({"windowId":"missing"}), StatusCode::NOT_FOUND),
    ] {
        assert_eq!(request(a, Method::POST, &into, body).status(), status);
    }
    let back = rpc(a, Method::POST, &into, json!({"windowId":window}));
    assert_eq!(back["windowId"], window);
    assert_eq!(back["activePaneId"], split.split_once(':').unwrap().1);
    let after_move = rpc(
        a,
        Method::GET,
        &format!("/panes/{split}/processes"),
        Value::Null,
    );
    assert_eq!(after_move["panePid"], child["childPid"]);
    rpc(
        a,
        Method::DELETE,
        &format!("/panes/{sibling}"),
        json!({"killTree":true}),
    );
    rpc(
        a,
        Method::DELETE,
        &format!("/panes/{split}/split"),
        Value::Null,
    );
    let removed = |p: &Value| {
        p["removedPaneKeys"]
            .as_array()
            .is_some_and(|keys| keys.iter().any(|k| k == split))
    };
    event(&mut live, "topology.delta", removed);
    let replay = || {
        rpc(
            a,
            Method::GET,
            &format!("/events?after_seq={after}"),
            Value::Null,
        )
    };
    assert!(
        replay()["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| removed(&e["payload"]))
    );
    assert_eq!(
        request(a, Method::DELETE, &format!("{pane}/split"), Value::Null).status(),
        StatusCode::CONFLICT
    );
    assert!(
        request(a, Method::DELETE, &pane, json!({"killTree":false}))
            .status()
            .is_client_error()
    );
    assert!(
        request(
            a,
            Method::DELETE,
            "/panes/b:bad%2Fid",
            json!({"killTree":true})
        )
        .status()
        .is_client_error()
    );
    let target = key.parse().unwrap();
    let (mut terminal, _) = Terminal::open(a, &target);
    b.stop(false);
    terminal.reconnecting(&target);
    terminal.assert_denied(Payload::Input(b"disconnected".to_vec()));
    let status: HostStatusEvent = from_value(event(&mut live, "host.status", |p| {
        p["hostId"] == "b" && p["online"] == false
    }))
    .unwrap();
    assert!(!status.snapshot_complete);
    // Replay immediately after the offline notification. A /topology
    // request here would mask a stale heartbeat cache.
    let page = replay();
    assert!(
        page["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "topology.delta")
    );
    for e in page["events"].as_array().unwrap() {
        if e["type"] == "topology.delta" {
            assert!(
                e["payload"]["removedPaneKeys"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|k| !k.as_str().unwrap().starts_with("b:"))
            );
        }
    }
    // Replay the same durable removal over WS while B is unavailable.
    let mut replay_ws = super::streams::connect(a, &format!("/v1/ws?after_seq={after}"), true);
    let mut seq = after;
    while seq < page["latestSeq"].as_i64().unwrap() {
        let e = super::streams::event(&mut replay_ws);
        seq += 1;
        assert_eq!(e["seq"], seq);
        if e["type"] == "topology.delta" {
            assert!(!removed(&e["payload"]));
        }
    }
    let stale = rpc(a, Method::GET, "/topology", Value::Null);
    let offline = find(&stale["hosts"], "id", "b");
    assert_eq!(offline["online"], false);
    assert_eq!(offline["snapshotComplete"], false);
    assert_eq!(
        find(&stale["panes"], "key", key)["instanceId"],
        created["instanceId"]
    );
    b.start();
    // What happens before the gateway has caught up is only in the new state.
    event(&mut live, "resync.required", |_| true);
    terminal.assert_denied(Payload::Input(b"stale".to_vec()));
    drop(terminal);
    for target in [key, second["paneKey"].as_str().unwrap()] {
        let report = rpc(
            a,
            Method::DELETE,
            &format!("/panes/{target}"),
            json!({"killTree":true}),
        );
        assert_eq!(report["partial"], false);
    }
    let exited: PaneExitedEvent =
        from_value(event(&mut live, "pane.exited", |p| p["paneKey"] == key)).unwrap();
    assert_eq!(exited.pane_key, target);
    eventually("both windows closed, and the session with them", || {
        let done = rpc(a, Method::GET, "/topology", Value::Null);
        find(&done["hosts"], "id", "b")["snapshotComplete"] == true
            && !done["sessions"].to_string().contains(session)
    });
    rebuild_offline_peer(a, b);
}

fn rebuild_offline_peer(a: &Node, b: &mut Node) {
    // A volatile adapter will not survive a crash. Its old tab cannot
    // appear in the new log, even as a pane.exited event.
    let key = "b:local:oldtab";
    let mut live = ws(a);
    let mut surface = adapter(b);
    register(
        &mut surface,
        &json!({
            "adapterId":"desktop", "leaseGen":1,
            "surfaces":[{"surfaceId":"oldtab","title":"volatile","cwd":"/","provider":"shell","state":"idle",
                        "capabilities":{"canInput":true,"canPeek":false,"canResize":true}}]
        }),
    );
    event(&mut live, "topology.delta", |p| {
        p["upsertedPanes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|pane| pane["key"] == key)
    });
    let before = rpc(a, Method::GET, "/topology", Value::Null);
    let old_epoch = before["cursors"]["b"]["logEpoch"].as_u64().unwrap();
    assert_eq!(find(&before["panes"], "key", key)["title"], "volatile");
    b.stop(true);
    drop(surface);
    event(&mut live, "host.status", |p| {
        p["hostId"] == "b" && p["online"] == false
    });

    let db = axon_dispatch::Store::open(b.dir.join("axon.db"), b.id).unwrap();
    let empty = db.rebuild_log().unwrap();
    assert!(empty.log_epoch > old_epoch);
    db.append_event("test.event", None, json!({})).unwrap();
    let new = db.cursor().unwrap();
    drop(db);
    b.start();
    // A REST caller can refresh the cache before the projection loop.
    let after = rpc(a, Method::GET, "/topology", Value::Null);
    assert_eq!(after["cursors"]["b"]["logEpoch"], new.log_epoch);
    event(&mut live, "resync.required", |_| true);
    let after = rpc(a, Method::GET, "/topology", Value::Null);
    let panes = after["panes"].as_array().unwrap();
    assert!(panes.iter().all(|pane| pane["key"] != key));
    let checkpoint: (u64, i64) = a
        .db()
        .query_row(
            "SELECT epoch, seq FROM projection_cursors WHERE node='b'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(checkpoint.0, new.log_epoch);
    assert!(checkpoint.1 >= new.seq);

    // The events of the time before a restart are gone, so clients of the
    // other nodes have to read the state again as well.
    b.stop(true);
    b.start();
    event(&mut live, "resync.required", |_| true);
}

#[test]
fn a_machine_takes_another_name_until_it_has_a_window() {
    let root = tempfile::tempdir().unwrap();
    let peers = format!("[[peers]]\nid = \"b\"\nurl = \"http://{}\"\n", free_tcp());
    let mut node = Node::configure(root.path(), "a", free_tcp(), &peers);
    let config = node.dir.join("config.toml");
    let rename = |node: &mut Node, name: &'static str| {
        let text = fs::read_to_string(&config).unwrap();
        let line = |name: &str| format!("node_id = \"{name}\"");
        fs::write(&config, text.replace(&line(node.id), &line(name))).unwrap();
        node.id = name;
    };
    node.start();
    eventually("it has looked for the other machine", || {
        node.exists("SELECT 1 FROM peers_cache WHERE node_id=?", "b")
    });
    node.stop(false);
    rename(&mut node, "gamma");
    node.start();
    let key: PaneKey = node
        .cli(None, &["new", "--cmd", "exec cat"])
        .parse()
        .unwrap();
    assert_eq!(key.node_id(), "gamma");
    node.cli(None, &["kill", &key.to_string()]);
    node.stop(false);

    rename(&mut node, "delta");
    let daemon = node.command().args(["daemon"]).output().unwrap();
    let said = String::from_utf8_lossy(&daemon.stderr);
    assert!(!daemon.status.success());
    assert!(said.contains("belongs to the machine name gamma"), "{said}");
}
