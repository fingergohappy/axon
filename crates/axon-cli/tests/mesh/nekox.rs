//! v1 via a gateway, private CLI via UDS, and device replication.
use super::*;
use reqwest::Method;

#[track_caller]
fn rpc(node: &Node, method: Method, path: &str, body: Value, expected: StatusCode) -> Value {
    let req = node
        .http
        .request(method, format!("http://{}/v1/{path}", node.addr))
        .bearer_auth(TOKEN);
    let response = if body.is_null() { req } else { req.json(&body) }
        .send()
        .unwrap();
    let status = response.status();
    let text = response.text().unwrap();
    assert_eq!(status, expected, "{path} {text}");
    serde_json::from_str(&text).unwrap()
}

fn device(n: &Node) -> Value {
    let s: String = n
        .db()
        .query_row(
            "SELECT data_json FROM devices WHERE device_id='iphone'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&s).unwrap()
}

fn devices(a: &Node, b: &Node) {
    let good = axon_proto::v1::DeviceRecord {
        device_id: "batch-prefix".into(),
        ..Default::default()
    };
    for (id, token) in [
        (" ".into(), String::new()),
        ("x".repeat(257), String::new()),
        ("x".into(), "x".repeat(16385)),
    ] {
        let bad = axon_proto::v1::DeviceRecord {
            device_id: id,
            apns_token: token,
            ..Default::default()
        };
        let batch = serde_json::to_vec(&[&good, &bad]).unwrap();
        let response = signed(a, b, Method::POST, "/peer/v1/devices/sync", batch);
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!a.exists("SELECT 1 FROM devices WHERE device_id=?", &good.device_id));
    }
    let register = |node: &Node, patch: Value| {
        let v = rpc(node, Method::POST, "devices/apns", patch, StatusCode::OK);
        assert_eq!(v["ok"], true);
        assert_eq!(v["deviceId"], "iphone");
        assert!(v.get("apnsToken").is_none());
    };
    register(
        a,
        json!({"deviceId":"iphone","apnsToken":"tok","environment":"sandbox","fieldVersions":{"apnsToken":5,"environment":5}}),
    );
    eventually("peer received device registration", || {
        b.exists("SELECT 1 FROM devices WHERE device_id=?", "iphone")
    });
    assert_eq!(device(b)["apnsToken"], "tok");
    register(
        b,
        json!({"deviceId":"iphone","apnsToken":"old","environment":"production","fieldVersions":{"apnsToken":4,"environment":6}}),
    );
    assert_eq!(device(a)["apnsToken"], "tok");
    eventually("peer received new field", || {
        device(a)["environment"] == "production"
    });
    register(a, json!({"deviceId":"iphone","revokedVersion":7}));
    register(
        b,
        json!({"deviceId":"iphone","apnsToken":"stale","fieldVersions":{"apnsToken":6}}),
    );
    eventually("peer received tombstone", || {
        device(b)["revokedVersion"] == 7
    });
    for n in [a, b] {
        assert_eq!(device(n)["revokedVersion"], 7);
        assert!(device(n).get("apnsToken").is_none());
    }
    register(b, json!({"deviceId":"iphone","apnsToken":"fresh"}));
    eventually("newer registration won", || {
        device(a)["apnsToken"] == "fresh"
    });
}

pub(super) fn exercise(a: &Node, b: &mut Node) {
    for path in ["internal/session", "internal/send", "v1/devices/sync"] {
        assert_eq!(
            a.http
                .post(format!("http://{}/{path}", a.addr))
                .bearer_auth(TOKEN)
                .send()
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    let unauthorized = a
        .http
        .get(format!("http://{}/v1/bootstrap?token={TOKEN}", a.addr))
        .send()
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauthorized.json::<Value>().unwrap()["error"]["code"],
        "unauthorized"
    );
    devices(a, b);
    cold_history(a, b);
    for invalid in [
        "events?limit=0",
        "events?after_seq=-1",
        "sessions/%FF/timeline",
    ] {
        assert_eq!(
            rpc(
                a,
                Method::GET,
                invalid,
                Value::Null,
                StatusCode::BAD_REQUEST
            )["error"]["code"],
            "bad_request"
        );
    }
    let created = rpc(
        a,
        Method::POST,
        "sessions",
        json!({"machineId":b.id,"provider":"codex","cwd":b.dir,"command":"stty raw -echo; printf '› \\r\\n'; exec ./codex","title":"original","initialPrompt":"first"}),
        StatusCode::CREATED,
    );
    let s = &created["session"];
    assert_eq!(s["title"], "original");
    let id = s["id"].as_str().unwrap();
    let key: PaneKey = format!("{}:{}", b.id, s["paneId"].as_str().unwrap())
        .parse()
        .unwrap();
    b.started(&key, "codex");
    eventually("initial prompt passed the foreground gate", || {
        b.exists(
            "SELECT 1 FROM timeline_items WHERE session_id=? AND item_json ->> 'text'='first'",
            id,
        )
    });
    single_hop(a, b, id);
    let header_target = a
        .http
        .post(format!("http://{}/v1/agent/session", a.addr))
        .bearer_auth(TOKEN)
        .header("X-SiliGo-Session-ID", id)
        .json(&json!({"action":"rename","name":"header"}))
        .send()
        .unwrap();
    assert_eq!(
        header_target.json::<Value>().unwrap()["session"]["shortTitle"],
        "header"
    );
    let path = format!("sessions/{id}");
    let patched = rpc(
        a,
        Method::PATCH,
        &path,
        json!({"title":"updated","taskTitle":"v1","attached":false,"muted":true,"pinned":true,"unreadCount":0}),
        StatusCode::OK,
    );
    assert_eq!(patched["session"]["muted"], true);
    assert_eq!(patched["session"]["pinned"], true);
    assert_eq!(patched["session"]["attached"], false);
    assert_eq!(patched["session"]["title"], "updated");
    assert!(b.exists(
        "SELECT 1 FROM pane_meta WHERE pane_key=? AND custom_name='updated' AND pinned=1",
        &key.to_string()
    ));
    let cli = |n: &Node, from: Option<&PaneKey>, args: &[&str]| {
        serde_json::from_str::<Value>(&n.cli(from, args)).unwrap()
    };
    let joined = cli(
        b,
        Some(&key),
        &["join", "--name", "build", "--task", "v1", "--json"],
    );
    assert_eq!(joined["session"]["attached"], true);
    assert_eq!(joined["session"]["title"], "build · v1");
    let renamed = cli(
        a,
        None,
        &[
            "rename",
            "ship",
            "--task",
            "v2",
            "--pane",
            &key.to_string(),
            "--json",
        ],
    );
    assert_eq!(renamed["session"]["title"], "ship · v2");
    assert!(b.exists(
        "SELECT 1 FROM pane_meta WHERE pane_key=? AND custom_name='ship · v2'",
        &key.to_string()
    ));
    let large = a.dir.join("sparse");
    fs::File::create(&large).unwrap().set_len(17 << 20).unwrap();
    let rejected = a
        .command()
        .args([
            "send",
            "sparse",
            "sparse",
            "sparse",
            "sparse",
            "--pane",
            &key.to_string(),
        ])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(
        String::from_utf8_lossy(&rejected.stderr).contains("attachments exceed 64 MiB"),
        "{rejected:?}"
    );
    fs::remove_file(large).unwrap();
    fs::write(a.dir.join("a.txt"), "private file").unwrap();
    let sent = cli(
        a,
        None,
        &[
            "send",
            "a.txt",
            "--silent",
            "--text",
            "ready",
            "--pane",
            &key.to_string(),
            "--json",
        ],
    );
    assert_eq!(sent["item"]["markdown"], "ready");
    let att = &sent["attachments"][0];
    assert!(att["id"].as_str().unwrap().starts_with("b:"));
    assert_eq!(
        fs::read(att["localPath"].as_str().unwrap()).unwrap(),
        b"private file"
    );
    assert_eq!(
        cli(b, Some(&key), &["leave", "--json"])["session"]["attached"],
        false
    );
    assert!(b.pane(&key).1 > 0);
    let last = cli(
        b,
        Some(&key),
        &["send", "--text", "again", "--no-attach", "--json"],
    );
    assert_eq!(last["session"]["attached"], false);
    let get = |path: &str| rpc(a, Method::GET, path, Value::Null, StatusCode::OK);
    let timeline = get(&format!("{path}/timeline?limit=1"));
    assert_eq!(timeline["hasMore"], true);
    assert_eq!(timeline["items"][0]["id"], last["item"]["id"]);
    assert_eq!(
        get(&format!(
            "{path}/timeline?limit=1&before={}",
            last["item"]["id"].as_str().unwrap()
        ))["items"][0]["id"],
        sent["item"]["id"]
    );
    // On a busy machine its answer can come too late for the first one. Then it
    // must not look as if there were nothing.
    eventually("the other machine in the bootstrap", || {
        let boot = get("bootstrap");
        let has = |list: &str, what: &dyn Fn(&Value) -> bool| {
            boot[list].as_array().unwrap().iter().any(what)
        };
        let is_there = has("sessions", &|s| s["id"] == id);
        let is_online = has("machines", &|m| m["id"] == b.id && m["online"] == true);
        assert!(is_there || !is_online, "{boot}");
        is_there
    });
    b.stop(false);
    let stale = get("bootstrap");
    assert!(
        stale["machines"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["id"] == "b" && v["online"] == false)
    );
    assert!(
        stale["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["id"] == id)
    );
    b.start();
    let removed = rpc(a, Method::DELETE, &path, Value::Null, StatusCode::OK);
    assert_eq!(removed["sessionId"], id);
    assert_eq!(
        rpc(
            a,
            Method::GET,
            &format!("{path}/timeline"),
            Value::Null,
            StatusCode::NOT_FOUND
        )["error"]["code"],
        "session_not_found"
    );
    assert!(b.logged("session.remove", |e| e["sessionId"] == *id));
    // Once the gateway has caught up, by the event or by a new snapshot, a
    // subsequent peer outage must not resurrect the closed session from the
    // cached bootstrap snapshot.
    let seq = |node: &Node, query: &str| -> i64 {
        node.db().query_row(query, [], |row| row.get(0)).unwrap()
    };
    let removed = seq(b, "SELECT latest_seq FROM meta");
    eventually("gateway caught up with the removal", || {
        seq(a, "SELECT seq FROM projection_cursors WHERE node='b'") >= removed
    });
    b.stop(false);
    let offline = rpc(a, Method::GET, "bootstrap", Value::Null, StatusCode::OK);
    assert!(
        offline["machines"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == b.id && m["online"] == false)
    );
    assert!(
        !offline["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["id"] == id),
        "closed session resurrected from stale bootstrap cache: {offline}"
    );
    b.start();
}

fn signed(
    a: &Node,
    b: &Node,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> reqwest::blocking::Response {
    let ts = chrono::Utc::now().timestamp().to_string();
    let nonce = Uuid::new_v4().to_string();
    let message = canonical_peer_message(
        auth::PEER_AUTH_VERSION,
        auth::PEER_AUTH_PURPOSE_RPC,
        b.id,
        a.id,
        method.as_str(),
        path,
        &sha256_hex(&body),
        &ts,
        &nonce,
    );
    a.http
        .request(method, format!("http://{}{path}", a.addr))
        .header("content-type", "application/json")
        .body(body)
        .header(auth::HEADER_NODE_ID, b.id)
        .header(auth::HEADER_TIMESTAMP, ts)
        .header(auth::HEADER_NONCE, nonce)
        .header(auth::HEADER_SIGNATURE, compute_hmac(SECRET, message))
        .send()
        .unwrap()
}

fn single_hop(a: &Node, b: &Node, id: &str) {
    // A signed request to the wrong owner must not proxy back to the sender.
    let path = format!("/peer/v1/sessions/{id}/timeline");
    let resp = signed(a, b, Method::GET, &path, vec![]);
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        resp.json::<Value>().unwrap()["error"]["code"],
        "bad_request"
    );
}

fn cold_history(a: &Node, b: &Node) {
    let pane: PaneKey = b
        .cli(None, &["new", "--cmd", "exec /bin/cat"])
        .parse()
        .unwrap();
    eventually("cat is not a launchable shell", || {
        rpc(b, Method::GET, "bootstrap", Value::Null, StatusCode::OK)["barePanes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["paneId"] == pane.pane_id() && p["proc"] == "cat" && p["canLaunch"] == false)
    });
    let file = b.dir.join("before-hook.jsonl");
    fs::write(
        &file,
        concat!(
            r#"{"type":"assistant","message":{"stop_reason":"end_turn","content":"older answer"}}"#,
            "\n"
        ),
    )
    .unwrap();
    let uds = Client::builder()
        .unix_socket(b.dir.join("axon.sock"))
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();
    let hook=uds.post("http://localhost/internal/hook").json(&json!({
        "provider":"claude","paneId":pane.pane_id(),"instanceId":b.pane(&pane).0,
        "payload":{"hook_event_name":"SessionStart","session_id":"cold","transcript_path":file,"cwd":b.dir}
    })).send().unwrap();
    assert_eq!(hook.json::<Value>().unwrap()["accepted"], true);
    let id: String = b
        .db()
        .query_row(
            "SELECT id FROM sessions WHERE active=1 AND pane_key=?",
            [pane.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!b.exists("SELECT 1 FROM timeline_items WHERE session_id=?", &id));
    let history = || {
        rpc(
            a,
            Method::GET,
            &format!("sessions/{id}/timeline"),
            Value::Null,
            StatusCode::OK,
        )
    };
    let first = history();
    assert_eq!(first["items"][0]["markdown"], "older answer");
    assert_eq!(history(), first);
    assert!(!b.logged("timeline.append", |e| e["sessionId"] == *id));
    b.cli(None, &["kill", &pane.to_string()]);
}
