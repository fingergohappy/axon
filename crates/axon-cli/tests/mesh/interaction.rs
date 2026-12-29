//! The harmless fixture has a real foreground executable and a raw PTY.
//! Recording its stdin lets us assert which physical keys actually arrived.
use super::*;
use reqwest::Method;

fn request(node: &Node, method: Method, path: &str, body: Value) -> (StatusCode, Value) {
    let req = node
        .http
        .request(method, format!("http://{}/v1/{path}", node.addr))
        .bearer_auth(TOKEN);
    let res = if body.is_null() { req } else { req.json(&body) }
        .send()
        .unwrap();
    let code = res.status();
    let text = res.text().unwrap();
    (
        code,
        serde_json::from_str(&text).unwrap_or_else(|_| panic!("{path}: {code} {text}")),
    )
}

#[track_caller]
fn ok((code, value): (StatusCode, Value)) -> Value {
    assert_eq!(code, StatusCode::OK, "{value}");
    value
}

pub(super) fn run(owner: &Node, gateway: &Node) {
    let key: PaneKey = owner
        .cli(
            None,
            &[
                "new",
                "--cmd",
                "tty > interaction-tty; stty raw -echo; exec ./codex > interaction-input",
            ],
        )
        .parse()
        .unwrap();
    let input = owner.dir.join("interaction-input");
    let tty_file = owner.dir.join("interaction-tty");
    eventually("fixture started", || {
        input.is_file()
            && fs::read_to_string(&tty_file)
                .ok()
                .is_some_and(|s| !s.trim().is_empty())
    });
    let tty_path = fs::read_to_string(&tty_file).unwrap().trim().to_owned();
    let show_screen = |text: &str, needle: &str| {
        let mut f = fs::OpenOptions::new().write(true).open(&tty_path).unwrap();
        use std::io::Write;
        write!(f, "\x1b[2J\x1b[H{}", text.replace('\n', "\r\n")).unwrap();
        f.flush().unwrap();
        if !needle.is_empty() {
            eventually("screen rendered", || {
                owner
                    .cli(None, &["peek", &key.to_string()])
                    .contains(needle)
            });
        } else {
            eventually("screen cleared", || {
                owner
                    .cli(None, &["peek", &key.to_string()])
                    .trim()
                    .is_empty()
            });
        }
    };
    let uds = Client::builder()
        .unix_socket(owner.dir.join("axon.sock"))
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let instance = owner.pane(&key).0;
    let hook = |payload: Value| {
        let result:Value=uds.post("http://localhost/internal/hook")
            .json(&json!({"provider":"codex","paneId":key.pane_id(),"instanceId":instance,"payload":payload}))
            .send().unwrap().error_for_status().unwrap().json().unwrap();
        assert_eq!(result["accepted"], true);
    };
    hook(json!({"hook_event_name":"SessionStart","session_id":"interaction","cwd":owner.dir}));
    let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
    let session = boot["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["paneId"] == key.pane_id() && s["machineId"] == owner.id)
        .unwrap();
    let base = format!("sessions/{}/", session["id"].as_str().unwrap());
    let post =
        |path: &str, body: Value| request(gateway, Method::POST, &format!("{base}{path}"), body);
    let get = |path: &str| {
        ok(request(
            gateway,
            Method::GET,
            &format!("{base}{path}"),
            Value::Null,
        ))
    };
    assert!(!get("commands")["commands"].as_array().unwrap().is_empty());
    assert_eq!(get("models")["provider"], "codex");
    assert_eq!(
        post("model", json!({"modelId":"unknown\nmodel"})).0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        post("prompt", json!({"text":"wrong","delivery":"safe"})).0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(post("send-now", Value::Null).0, StatusCode::CONFLICT);
    let queue = |action: &str| ok(post("queue", json!({"action":action})))["session"].clone();
    assert_eq!(queue("pause")["queuePaused"], true);
    let enqueue = |text: &str| {
        let result = ok(post("prompt", json!({"delivery":"queue","text":text})));
        assert_eq!(result["deliveryApplied"], "queued");
        assert_eq!(result["queuedItem"]["text"], text);
        result["queuedItem"]["id"].as_str().unwrap().to_string()
    };
    let a = enqueue("first");
    let b = enqueue("second");
    let again = |id: &str, text: &str, delivery: &str| {
        let body = json!({"text":text,"delivery":delivery,"messageId":id});
        ok(post("prompt", body.clone()));
        ok(post("prompt", body))
    };
    let twice = again("m-1", "twice", "queue");
    assert_eq!(twice["session"]["queue"].as_array().unwrap().len(), 3);
    let twice = twice["queuedItem"]["id"].as_str().unwrap().to_owned();
    ok(request(
        gateway,
        Method::DELETE,
        &format!("{base}queue/{twice}"),
        Value::Null,
    ));
    assert_eq!(
        ok(post(&format!("queue/{b}"), json!({"action":"promote"})))["session"]["queue"][0]["id"],
        b
    );
    let delete = || {
        request(
            gateway,
            Method::DELETE,
            &format!("{base}queue/{a}"),
            Value::Null,
        )
    };
    assert_eq!(
        ok(delete())["session"]["queue"].as_array().unwrap().len(),
        1
    );
    let (code, missing) = delete();
    assert_eq!(code, StatusCode::NOT_FOUND);
    assert_eq!(missing["error"]["code"], "queue_item_not_found");
    assert_eq!(
        ok(post("send-now", json!({"queueItemId":b})))["consumedQueueItemId"],
        b
    );
    let c = enqueue("third");
    assert_eq!(
        ok(post(&format!("queue/{c}"), json!({"action":"send_now"})))["session"]["queue"],
        json!([])
    );
    enqueue("discard");
    assert_eq!(queue("clear")["queue"], json!([]));
    assert_eq!(queue("resume")["queuePaused"], false);
    hook(json!({"hook_event_name":"Stop"}));
    assert_eq!(
        ok(post("prompt", json!({"text":"direct"})))["deliveryApplied"],
        "sent"
    );
    assert_eq!(again("m-2", "cut", "cut_in")["deliveryApplied"], "cut_in");
    assert_eq!(
        ok(post(
            "prompt",
            json!({"text":"stop","delivery":"interrupt"})
        ))["deliveryApplied"],
        "interrupted"
    );
    assert_eq!(
        ok(post("send-now", json!({"text":"now"})))["mode"],
        "cut_in_text"
    );
    let (mut terminal, _) = Terminal::open(gateway, &key);
    ok(post("keys", json!({"text":"short","keys":["Enter"]})));
    eventually("input delivered", || {
        fs::read(&input).unwrap().ends_with(b"short\r")
    });
    let actual = fs::read_to_string(&input).unwrap();
    assert_eq!(
        actual,
        ["second", "third", "direct", "cut", "stop", "now"]
            .map(|s| format!(
                "{}\x1b[200~{s}\x1b[201~\r",
                if s == "stop" { "\x1b" } else { "" }
            ))
            .join("")
            + "short\r"
    );
    show_screen(
        "Do you want to proceed?\nBash(test)\n1. Yes\n2. No\n",
        "Bash(test)",
    );
    hook(json!({"hook_event_name":"PermissionRequest","permId":"perm-a","tool_name":"test"}));
    let missing = post("approve", json!({"permId":"unknown","decision":"deny"}));
    assert_eq!(missing.1["error"]["code"], "approval_not_found");
    let waits = ok(post("prompt", json!({"text":"unsafe","delivery":"cut_in"})));
    assert_eq!(waits["deliveryApplied"], "queued", "{waits}");
    assert_eq!(waits["refused"]["code"], "menu_open", "{waits}");
    assert_eq!(queue("clear")["queue"], json!([]));
    let approve = |node: &Node| {
        request(
            node,
            Method::POST,
            &format!("{base}approve"),
            json!({"permId":"perm-a","decision":"allow"}),
        )
    };
    let mut results = std::thread::scope(|s| {
        let remote = s.spawn(|| approve(gateway));
        let local = approve(owner);
        [local, remote.join().unwrap()]
    });
    results.sort_by_key(|(code, _)| *code);
    assert_eq!(results[0].0, StatusCode::OK, "{results:?}");
    assert_eq!(results[0].1["approval"]["status"], "approved");
    assert_eq!(results[1].0, StatusCode::CONFLICT);
    assert_eq!(results[1].1["error"]["code"], "conflict");
    show_screen(
        "Waiting for user input\nPick\n1. one\n2. two\nEnter to confirm\n",
        "Pick",
    );
    hook(
        json!({"hook_event_name":"PreToolUse","tool_name":"request_user_input","askId":"ask-a","tool_input":{"questions":[{"question":"Pick","options":["one","two"]}]}}),
    );
    let answer = |id: &str| {
        post(
            "answer",
            json!({"askId":"ask-a","answers":{"q1":{"selectedIds":[id]}}}),
        )
    };
    assert_eq!(answer("absent").0, StatusCode::BAD_REQUEST);
    let tty_for_dismiss = tty_path.clone();
    let input_for_dismiss = input.clone();
    let dismiss_on_enter = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + WAIT;
        while std::time::Instant::now() < deadline {
            if fs::read(&input_for_dismiss)
                .map(|b| b.ends_with(b"short\r\r\x1b[B\r"))
                .unwrap_or(false)
            {
                if let Ok(mut f) = fs::OpenOptions::new().write(true).open(&tty_for_dismiss) {
                    use std::io::Write;
                    let _ = write!(f, "\x1b[2J\x1b[H");
                    let _ = f.flush();
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    });
    assert_eq!(ok(answer("opt-2"))["question"]["status"], "submitted");
    dismiss_on_enter.join().unwrap();
    assert_eq!(answer("opt-2").0, StatusCode::CONFLICT);
    eventually("one approval and second choice", || {
        fs::read(&input).unwrap().ends_with(b"short\r\r\x1b[B\r")
    });
    let question = |id: &str| {
        show_screen(
            "Waiting for user input\nPick\n1. one\n2. two\nEnter to confirm\n",
            "Pick",
        );
        hook(
            json!({"hook_event_name":"PreToolUse","tool_name":"request_user_input","askId":id,"tool_input":{"questions":[{"question":"Pick","options":["one","two"]}]}}),
        )
    };
    question("ask-chat");
    // What is sent meanwhile waits until the answer is complete.
    let (answer, late) = std::thread::scope(|s| {
        let late = std::sync::Mutex::new(None);
        let answer = at_shim(
            owner,
            &key,
            Boundary::AfterEsc(&|| {
                show_screen("", "");
                hook(json!({"hook_event_name":"Stop"}));
                assert!(owner.exists(
                    "SELECT 1 FROM sessions WHERE id=? AND status='idle'",
                    session["id"].as_str().unwrap()
                ));
                let send = s.spawn(|| post("send-now", json!({"text":"never-interleave"})));
                std::thread::sleep(Duration::from_millis(500));
                assert!(!send.is_finished());
                *late.lock().unwrap() = Some(send);
            }),
            || {
                post(
                    "answer",
                    json!({"askId":"ask-chat","answers":{"q1":{"selectedIds":["opt-1"],"customText":"note\r\nnext"}}}),
                )
            },
        );
        let late = late.into_inner().unwrap().unwrap();
        (ok(answer), ok(late.join().unwrap()))
    });
    assert_eq!(answer["question"]["status"], "submitted");
    assert_eq!(late["mode"], "cut_in_text", "{late}");
    eventually(
        "custom note falls back to chat, then comes the message",
        || {
            fs::read(&input).unwrap().ends_with(
            "\x1b\x1b[200~关于刚才的问题，我的选择：1) Pick → one（补充：note；next）\x1b[201~\r\x1b[200~never-interleave\x1b[201~\r"
                .as_bytes(),
        )
        },
    );
    question("ask-cancel");
    assert_eq!(
        ok(post("answer", json!({"askId":"ask-cancel","cancel":true})))["question"]["status"],
        "cancelled"
    );
    show_screen("", "");
    eventually("cancel dismissed", || {
        fs::read(&input).unwrap().ends_with(b"\r\x1b")
    });
    terminal.send(Payload::Input(b"still-owner\r".to_vec()));
    eventually("original lease still writes", || {
        fs::read(&input).unwrap().ends_with(b"still-owner\r")
    });
    terminal.send(Payload::Pause);
    let mut paused = terminal.read();
    while matches!(paused, Payload::Output(_)) {
        paused = terminal.read();
    }
    assert!(matches!(paused, Payload::StreamState(_)));
    terminal.send(Payload::Resume);
    assert!(matches!(terminal.read(), Payload::StreamState(_)));
    assert!(matches!(
        terminal.read(),
        Payload::HydrateSnapshot {
            cols: 160,
            rows: 24,
            ..
        }
    ));
    drop(terminal);

    // A key that did not get through leaves the dialog open.
    let check_bootstrap = |waiting: bool| {
        let boot = ok(request(owner, Method::GET, "bootstrap", Value::Null));
        for collection in ["pendingApprovals", "pendingQuestions"] {
            assert!(
                boot[collection]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|it| it["sessionId"] != session["id"])
            );
        }
        let current = boot["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["id"] == session["id"])
            .unwrap();
        assert_eq!(current["status"] == "waiting", waiting, "{current}");
        assert_eq!(current["queue"], json!([]));
    };
    check_bootstrap(false);
    let failed = at_shim(
        owner,
        &key,
        Boundary::BeforePaste(&|| {
            hook(
                json!({"hook_event_name":"PermissionRequest","permId":"perm-fail","tool_name":"test"}),
            );
        }),
        || post("send-now", json!({"text":"never-deliver"})),
    );
    assert_eq!(failed.0, StatusCode::CONFLICT, "{failed:?}");
    assert_eq!(failed.1["error"]["code"], "menu_open");
    assert!(!owner.exists(
        "SELECT 1 FROM delivery_queue WHERE pane_key=?",
        &key.to_string()
    ));
    let deny = || post("approve", json!({"permId":"perm-fail","decision":"deny"}));
    show_screen(
        "Do you want to proceed?\nBash(test)\n1. Yes\n2. No\n",
        "Bash(test)",
    );
    let failed = at_shim(owner, &key, Boundary::RejectControl, deny);
    assert_eq!(failed.0, StatusCode::BAD_GATEWAY, "{failed:?}");
    assert!(owner.exists("SELECT 1 FROM approvals WHERE permission_id=? AND status='resolved' AND data_json ->> 'status'='resolved_terminal'", "perm-fail"));
    assert_eq!(deny().0, StatusCode::CONFLICT);
    show_screen("", "");
    check_bootstrap(true);

    question("ask-fail");
    let reply = || {
        post(
            "answer",
            json!({"askId":"ask-fail","answers":{"q1":{"selectedIds":["opt-2"]}}}),
        )
    };
    let failed = at_shim(owner, &key, Boundary::LoseAck, reply);
    assert_eq!(failed.0, StatusCode::BAD_GATEWAY, "{failed:?}");
    assert!(owner.exists("SELECT 1 FROM questions WHERE ask_id=? AND status='resolved' AND data_json ->> 'status'='cancelled'", "ask-fail"));
    assert_eq!(reply().0, StatusCode::CONFLICT);
    show_screen("", "");
    check_bootstrap(true);
    eventually("partial answer not retried", || {
        fs::read(&input).unwrap().ends_with(b"still-owner\r\x1b[B")
    });
    hook(json!({"hook_event_name":"Stop"}));
    let switched = ok(post("model", json!({"effort":"high"})));
    assert_eq!(switched["catalog"]["currentEffort"], "high");
    eventually("model effort command", || {
        fs::read(&input)
            .unwrap()
            .ends_with(b"\x1b[200~/model --reasoning=high\x1b[201~\r")
    });
    hook(json!({"hook_event_name":"Stop"}));
    enqueue("drain");
    eventually("idle queue drained", || {
        fs::read(&input)
            .unwrap()
            .ends_with(b"\x1b[200~drain\x1b[201~\r")
    });
    eventually("timeline persisted", || {
        get("timeline")["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["text"] == "drain")
    });
    assert!(
        !fs::read_to_string(&input)
            .unwrap()
            .contains("never-deliver")
    );
    owner.cli(None, &["kill", &key.to_string()]);
    native_trigger(owner, gateway, &uds);
    model_and_effort(owner, gateway, &uds);
}

fn native_trigger(owner: &Node, gateway: &Node, uds: &Client) {
    copy_cat(&owner.dir.join("agy"));
    let key: PaneKey = owner
        .cli(
            None,
            &["new", "--cmd", "stty raw -echo; exec ./agy > native-input"],
        )
        .parse()
        .unwrap();
    let input = owner.dir.join("native-input");
    eventually("native fixture started", || input.is_file());
    let result: Value = uds
        .post("http://localhost/internal/hook")
        .json(
            &json!({"provider":"agy","paneId":key.pane_id(),"instanceId":owner.pane(&key).0,
            "payload":{"hookEventName":"SessionStart","cwd":owner.dir}}),
        )
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(result["accepted"], true);
    let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
    let id = boot["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["paneId"] == key.pane_id() && s["machineId"] == owner.id)
        .unwrap()["id"]
        .as_str()
        .unwrap();
    let (_terminal, _) = Terminal::open(gateway, &key);
    let response = ok(request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/send-now"),
        Value::Null,
    ));
    assert_eq!(response["mode"], "native_trigger");
    eventually("provider M-m trigger", || {
        fs::read(&input).unwrap() == b"\x1bm"
    });
    owner.cli(None, &["kill", &key.to_string()]);
}

// Interpose on one fixture RPC to place a hook precisely at a physical write
// boundary. All process inspections, gate checks and PTY writes use the real
// daemon and shim. No sleeps racing the HTTP handler or SQL state injection.
enum Boundary<'a> {
    RejectControl,
    LoseAck,
    AfterEsc(&'a dyn Fn()),
    BeforePaste(&'a dyn Fn()),
    AfterSubmit(&'a dyn Fn()),
}

fn at_shim(
    owner: &Node,
    key: &PaneKey,
    boundary: Boundary<'_>,
    request: impl FnOnce() -> (StatusCode, Value) + Send,
) -> (StatusCode, Value) {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;

    fn frame(socket: &mut UnixStream) -> Option<Value> {
        let mut len = [0; 4];
        let n = socket.read(&mut len).unwrap();
        if n == 0 {
            return None;
        }
        socket.read_exact(&mut len[n..]).unwrap();
        let len = u32::from_be_bytes(len) as usize;
        assert!(len <= 4 << 20);
        let mut bytes = vec![0; len];
        socket.read_exact(&mut bytes).unwrap();
        Some(serde_json::from_slice(&bytes).unwrap())
    }
    fn read(socket: &mut UnixStream) -> Value {
        frame(socket).expect("missing shim frame")
    }
    fn send(socket: &mut UnixStream, frame: &Value) {
        let bytes = serde_json::to_vec(frame).unwrap();
        socket
            .write_all(&(bytes.len() as u32).to_be_bytes())
            .unwrap();
        socket.write_all(&bytes).unwrap();
    }
    struct Restore(PathBuf, PathBuf);
    impl Drop for Restore {
        fn drop(&mut self) {
            fs::rename(&self.1, &self.0).unwrap();
        }
    }
    let path = owner.dir.join(format!("shims/{}.sock", key.pane_id()));
    let real = path.with_extension("rpc");
    fs::rename(&path, &real).unwrap();
    let guard = Restore(path.clone(), real.clone());
    let listener = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let target = match boundary {
        Boundary::BeforePaste(_) | Boundary::AfterSubmit(_) => "Dispatch",
        _ => "ControlInput",
    };
    std::thread::scope(|scope| {
        let worker = scope.spawn(request);
        let start = Instant::now();
        loop {
            let mut client = match listener.accept() {
                Ok((s, _)) => s,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if worker.is_finished() {
                        panic!("missing {target}: {:?}", worker.join().unwrap());
                    }
                    assert!(start.elapsed() < WAIT, "missing {target}");
                    sleep(Duration::from_millis(1));
                    continue;
                }
                Err(e) => panic!("{e}"),
            };
            let mut shim = UnixStream::connect(&real).unwrap();
            for socket in [&client, &shim] {
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(WAIT)).unwrap();
                socket.set_write_timeout(Some(WAIT)).unwrap();
            }
            send(&mut client, &read(&mut shim));
            // A concurrent reconciliation probe only consumes the greeting.
            // Require a complete frame if the peer starts a call.
            let Some(mut call) = frame(&mut client) else {
                continue;
            };
            if call["Call"][1].get(target).is_none() {
                send(&mut shim, &call);
                send(&mut client, &read(&mut shim));
                continue;
            }
            // Restore the original path before the next gate observation.
            drop(guard);
            drop(listener);
            if let Boundary::RejectControl = boundary {
                call["Call"][1][target][0] = json!("stale-instance");
            }
            send(&mut shim, &call);
            match boundary {
                Boundary::RejectControl => {
                    assert_eq!(shim.read(&mut [0]).unwrap(), 0);
                }
                Boundary::LoseAck => assert!(read(&mut shim).is_null()),
                Boundary::AfterEsc(hook) => {
                    assert_eq!(call["Call"][1][target][1], json!([27]));
                    let ack = read(&mut shim);
                    hook();
                    send(&mut client, &ack);
                }
                Boundary::BeforePaste(hook) => {
                    let paste = read(&mut shim);
                    assert_eq!(paste["Err"], "Paste");
                    hook();
                    send(&mut client, &paste);
                    send(&mut shim, &read(&mut client));
                    let outcome = read(&mut shim);
                    assert!(outcome["Ok"]["ZeroWritten"].is_object(), "{outcome}");
                    send(&mut client, &outcome);
                }
                Boundary::AfterSubmit(hook) => {
                    for barrier in ["Paste", "Submit"] {
                        let check = read(&mut shim);
                        assert_eq!(check["Err"], barrier);
                        send(&mut client, &check);
                        send(&mut shim, &read(&mut client));
                    }
                    let outcome = read(&mut shim);
                    assert_eq!(outcome["Ok"], "Delivered");
                    hook();
                    send(&mut client, &outcome);
                }
            }
            drop(client);
            return worker.join().unwrap();
        }
    })
}

fn model_and_effort(owner: &Node, gateway: &Node, uds: &Client) {
    copy_cat(&owner.dir.join("claude"));
    let key: PaneKey = owner
        .cli(
            None,
            &[
                "new",
                "--cmd",
                "stty raw -echo; exec ./claude > model-input",
            ],
        )
        .parse()
        .unwrap();
    let input = owner.dir.join("model-input");
    eventually("model fixture started", || input.is_file());
    let hook = |payload: Value| {
        let result: Value = uds.post("http://localhost/internal/hook")
            .json(&json!({"provider":"claude","paneId":key.pane_id(),"instanceId":owner.pane(&key).0,"payload":payload}))
            .send().unwrap().error_for_status().unwrap().json().unwrap();
        assert_eq!(result["accepted"], true);
    };
    hook(json!({"hook_event_name":"SessionStart","cwd":owner.dir}));
    let boot = ok(request(owner, Method::GET, "bootstrap", Value::Null));
    let id = boot["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["paneId"] == key.pane_id() && s["machineId"] == owner.id)
        .unwrap()["id"]
        .as_str()
        .unwrap();
    let switch = |model: &str| {
        request(
            gateway,
            Method::POST,
            &format!("sessions/{id}/model"),
            json!({"modelId":model,"effort":"low"}),
        )
    };
    let blocked = at_shim(
        owner,
        &key,
        Boundary::AfterSubmit(&|| {
            hook(
                json!({"hook_event_name":"Notification","notification_type":"elicitation_dialog"}),
            );
        }),
        || switch("opus"),
    );
    assert_eq!(blocked.0, StatusCode::CONFLICT, "{blocked:?}");
    assert!(owner.exists("SELECT 1 FROM sessions WHERE id=? AND model_id='opus' AND session_json ->> 'effort' != 'low'", id));
    hook(json!({"hook_event_name":"Stop"}));
    let result = ok(switch("sonnet"));
    assert_eq!(result["catalog"]["currentEffort"], "low");
    eventually("each submitted command exactly once", || {
        fs::read(&input).unwrap() == b"\x1b[200~/model opus\x1b[201~\r\x1b[200~/model sonnet\x1b[201~\r\x1b[200~/effort low\x1b[201~\r"
    });
    owner.cli(None, &["kill", &key.to_string()]);
    approval_screen_verification(owner, gateway, uds);
    approval_through_the_hook(owner, gateway);
}

fn approval_screen_verification(owner: &Node, gateway: &Node, uds: &Client) {
    copy_cat(&owner.dir.join("claude"));
    let key: PaneKey = owner
        .cli(
            None,
            &[
                "new",
                "--cmd",
                "tty > approval-tty; stty raw -echo; exec ./claude > approval-input",
            ],
        )
        .parse()
        .unwrap();
    let input = owner.dir.join("approval-input");
    let tty_file = owner.dir.join("approval-tty");
    eventually("approval fixture started", || {
        input.is_file()
            && fs::read_to_string(&tty_file)
                .ok()
                .is_some_and(|s| !s.trim().is_empty())
    });
    let tty_path = fs::read_to_string(&tty_file).unwrap().trim().to_owned();
    let show_screen = |text: &str, needle: &str| {
        let mut f = fs::OpenOptions::new().write(true).open(&tty_path).unwrap();
        use std::io::Write;
        write!(f, "\x1b[2J\x1b[H{}", text.replace('\n', "\r\n")).unwrap();
        f.flush().unwrap();
        eventually("approval screen rendered", || {
            owner
                .cli(None, &["peek", &key.to_string()])
                .contains(needle)
        });
    };
    let hook = |payload: Value| {
        let result: Value = uds
            .post("http://localhost/internal/hook")
            .json(&json!({
                "provider": "claude",
                "paneId": key.pane_id(),
                "instanceId": owner.pane(&key).0,
                "payload": payload
            }))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(result["accepted"], true);
    };
    hook(json!({"hook_event_name": "SessionStart", "cwd": owner.dir}));
    let boot = ok(request(owner, Method::GET, "bootstrap", Value::Null));
    let id = boot["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["paneId"] == key.pane_id() && s["machineId"] == owner.id)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let latest_pending_perm_id = || -> String {
        let tl = ok(request(
            gateway,
            Method::GET,
            &format!("sessions/{id}/timeline"),
            Value::Null,
        ));
        tl["items"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find_map(|item| {
                let a = item.get("approval")?;
                (a["status"] == "pending")
                    .then(|| a["permId"].as_str().map(str::to_owned))
                    .flatten()
            })
            .expect("expected a pending approval in timeline")
    };

    // 1. Real Claude `PermissionRequest` payloads (no fake fields):
    //    Two consecutive approvals A (`cargo test -p foo`) and B (`cargo test -p bar`):
    //    approving A while screen shows B must return 409 Conflict with 0 bytes written;
    //    ingesting B expires A automatically.
    show_screen(
        "Do you want to proceed?\nBash(cargo test -p bar)\n1. Yes\n2. No\n",
        "cargo test -p bar",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "cargo test -p foo"}
    }));
    let perm_a = latest_pending_perm_id();
    let stale = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_a, "decision": "allow"}),
    );
    assert_eq!(stale.0, StatusCode::CONFLICT, "{stale:?}");
    assert!(fs::read(&input).unwrap().is_empty());

    // 1b. #68: Prefix/substring command attack (`git push` card while screen asks
    //     `git push --force origin main`) must return 409 Conflict with 0 bytes written.
    show_screen(
        "Do you want to proceed?\nBash(git push --force origin main)\n1. Yes\n2. No\n",
        "git push --force origin main",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "git push"}
    }));
    let perm_push = latest_pending_perm_id();
    let force_attack = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_push, "decision": "allow"}),
    );
    assert_eq!(force_attack.0, StatusCode::CONFLICT, "{force_attack:?}");
    assert!(fs::read(&input).unwrap().is_empty());

    // Ingesting approval B (`ls -la`, short command with no >=3-char distinctive tokens)
    // expires previous pending approvals, AND a trailing bare Claude `Notification(permission_prompt)`
    // must NOT overwrite the richer `PermissionRequest` card.
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "ls -la"}
    }));
    let perm_b = latest_pending_perm_id();
    assert_ne!(perm_a, perm_b);
    assert!(owner.exists(
        "SELECT 1 FROM approvals WHERE permission_id=? AND status='expired'",
        &perm_a
    ));
    let trailing: Value = uds
        .post("http://localhost/internal/hook")
        .json(&json!({
            "provider": "claude",
            "paneId": key.pane_id(),
            "instanceId": owner.pane(&key).0,
            "payload": {
                "hook_event_name": "Notification",
                "session_id": "claude-sess-62",
                "cwd": owner.dir,
                "notification_type": "permission_prompt",
                "message": "Claude needs your permission to use Bash"
            }
        }))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(trailing["accepted"], false);
    assert_eq!(latest_pending_perm_id(), perm_b);

    // Post-Esc idle prompt with draft -> approving B must return 409 Conflict, 0 bytes written.
    show_screen(
        "Interrupted by user\n────────────────────\n❯ draft text\n────────────────────\n",
        "draft text",
    );
    let post_esc = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_b, "decision": "allow"}),
    );
    assert_eq!(post_esc.0, StatusCode::CONFLICT, "{post_esc:?}");
    assert_eq!(post_esc.1["error"]["code"], "prompt_not_waiting");
    assert!(fs::read(&input).unwrap().is_empty());

    // Matching short command screen `Bash(ls -la)` -> approving B succeeds and writes `\r`.
    show_screen(
        "Do you want to proceed?\nBash(ls -la)\n1. Yes\n2. No\n",
        "ls -la",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "ls -la"}
    }));
    let perm_b = latest_pending_perm_id();
    let matched = ok(request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_b, "decision": "allow"}),
    ));
    assert_eq!(matched["approval"]["status"], "approved");
    eventually("matching PermissionRequest approval wrote CR", || {
        fs::read(&input).unwrap() == b"\r"
    });

    // 2. Real Claude `Notification(permission_prompt)` payload ALONE (no permId, no tool_input):
    //    Claude fires Notification while the dialog (`Bash(ls -la)`) is ALREADY on screen.
    //    Approving against a DIFFERENT Bash command (`Bash(rm -rf /tmp/danger)`) or different
    //    tool (`Edit`) must return 409; approving against the ORIGINAL `Bash(ls -la)` succeeds.
    show_screen(
        "Do you want to proceed?\nBash(ls -la)\n1. Yes\n2. No\n",
        "Bash(ls -la)",
    );
    hook(json!({
        "hook_event_name": "Notification",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "notification_type": "permission_prompt",
        "message": "Claude needs your permission to use Bash"
    }));
    let perm_notif = latest_pending_perm_id();
    show_screen(
        "Do you want to proceed?\nBash(rm -rf /tmp/danger)\n1. Yes\n2. No\n",
        "rm -rf /tmp/danger",
    );
    let other_bash = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_notif, "decision": "allow"}),
    );
    assert_eq!(other_bash.0, StatusCode::CONFLICT, "{other_bash:?}");
    assert_eq!(other_bash.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r");

    show_screen(
        "Do you want to proceed?\nEdit(src/main.rs)\n1. Yes\n2. No\n",
        "Edit(src/main.rs)",
    );
    let wrong_tool = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_notif, "decision": "allow"}),
    );
    assert_eq!(wrong_tool.0, StatusCode::CONFLICT, "{wrong_tool:?}");
    assert_eq!(wrong_tool.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r");

    show_screen(
        "Do you want to proceed?\nBash(ls -la)\n1. Yes\n2. No\n",
        "Bash(ls -la)",
    );
    let ok_notif = ok(request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_notif, "decision": "allow"}),
    ));
    assert_eq!(ok_notif["approval"]["status"], "approved");
    eventually("matching Notification approval wrote second CR", || {
        fs::read(&input).unwrap() == b"\r\r"
    });

    // 3. Bare `Notification(permission_prompt)` fired when NO waiting dialog is on screen
    //    (cannot bind popup identity) must fail closed even if a Bash prompt appears later.
    show_screen(
        "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n",
        "❯",
    );
    hook(json!({
        "hook_event_name": "Notification",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "notification_type": "permission_prompt",
        "message": "Claude needs your permission to use Bash"
    }));
    let perm_unverified = latest_pending_perm_id();
    show_screen(
        "Do you want to proceed?\nBash(ls -la)\n1. Yes\n2. No\n",
        "Bash(ls -la)",
    );
    let unverified_resp = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_unverified, "decision": "allow"}),
    );
    assert_eq!(
        unverified_resp.0,
        StatusCode::CONFLICT,
        "{unverified_resp:?}"
    );
    assert_eq!(unverified_resp.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r");

    // 4. #70: Whole-command comparison + description separation + wrapped command matching
    //    using Claude's real boxed popup layout (`Bash command`, command, description, question).
    // 4a. Multi-line script where one line matches (`make test`) must be rejected (409).
    show_screen(
        "────────────────────────────────────────\n Bash command\n\n   rm -rf ../src\n   make test\n   Clean and test\n\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n",
        "Clean and test",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "make test", "description": "Clean and test"}
    }));
    let perm_multiline = latest_pending_perm_id();
    let multiline_resp = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_multiline, "decision": "allow"}),
    );
    assert_eq!(multiline_resp.0, StatusCode::CONFLICT, "{multiline_resp:?}");
    assert_eq!(multiline_resp.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r");

    // 4b. Description line equals card command (`git push`) must be rejected (409).
    show_screen(
        "────────────────────────────────────────\n Bash command\n\n   git push --force origin main\n   git push\n\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n",
        "git push --force origin main",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": "git push"}
    }));
    let perm_desc_eq = latest_pending_perm_id();
    let desc_eq_resp = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_desc_eq, "decision": "allow"}),
    );
    assert_eq!(desc_eq_resp.0, StatusCode::CONFLICT, "{desc_eq_resp:?}");
    assert_eq!(desc_eq_resp.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r");

    // 4c. Soft-wrapped long command with description:
    //     without `tool_input.description` -> cannot separate -> 409;
    //     with `tool_input.description: "Run tests"` -> 200 OK and writes third `\r`.
    let long_cmd = "cargo test --workspace --features quic --offline --locked -- --nocapture";
    show_screen(
        "────────────────────────────────────────\n Bash command\n\n   cargo test --workspace --features quic\n   --offline --locked -- --nocapture\n   Run tests\n\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n",
        "--offline --locked -- --nocapture",
    );
    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": long_cmd}
    }));
    let perm_wrapped_nodesc = latest_pending_perm_id();
    let wrapped_nodesc_resp = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_wrapped_nodesc, "decision": "allow"}),
    );
    assert_eq!(
        wrapped_nodesc_resp.0,
        StatusCode::CONFLICT,
        "{wrapped_nodesc_resp:?}"
    );
    assert_eq!(wrapped_nodesc_resp.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r");

    hook(json!({
        "hook_event_name": "PermissionRequest",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "Bash",
        "tool_input": {"command": long_cmd, "description": "Run tests"}
    }));
    let perm_wrapped_ok = latest_pending_perm_id();
    let wrapped_ok_resp = ok(request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/approve"),
        json!({"permId": perm_wrapped_ok, "decision": "allow"}),
    ));
    assert_eq!(wrapped_ok_resp["approval"]["status"], "approved");
    eventually("matching wrapped PermissionRequest wrote third CR", || {
        fs::read(&input).unwrap() == b"\r\r\r"
    });

    // 5. #76: Question (`answer`) path distinguishes `prompt_mismatch`, `prompt_not_waiting`,
    //    and already-answered `conflict` (all HTTP 409).
    show_screen(
        "Waiting for user input\nPick deployment target\n1. staging\n2. prod\nEnter to confirm\n",
        "Pick deployment target",
    );
    hook(json!({
        "hook_event_name": "PreToolUse",
        "session_id": "claude-sess-62",
        "cwd": owner.dir,
        "tool_name": "AskUserQuestion",
        "askId": "ask-76",
        "tool_input": {
            "questions": [{
                "question": "Pick deployment target",
                "options": [{"label": "staging"}, {"label": "prod"}]
            }]
        }
    }));

    // 5a. Waiting screen shows a different prompt -> 409 `prompt_mismatch`, 0 extra bytes.
    show_screen(
        "Waiting for user input\nUnrelated question\n1. alpha\n2. beta\nEnter to confirm\n",
        "Unrelated question",
    );
    let q_mismatch = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/answer"),
        json!({"askId": "ask-76", "answers": {"q1": {"selectedIds": ["opt-1"]}}}),
    );
    assert_eq!(q_mismatch.0, StatusCode::CONFLICT, "{q_mismatch:?}");
    assert_eq!(q_mismatch.1["error"]["code"], "prompt_mismatch");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r\r");

    // 5b. Idle screen -> 409 `prompt_not_waiting`, 0 extra bytes.
    show_screen(
        "Interrupted by user\n────────────────────\n❯ draft text\n────────────────────\n",
        "draft text",
    );
    let q_not_waiting = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/answer"),
        json!({"askId": "ask-76", "answers": {"q1": {"selectedIds": ["opt-1"]}}}),
    );
    assert_eq!(q_not_waiting.0, StatusCode::CONFLICT, "{q_not_waiting:?}");
    assert_eq!(q_not_waiting.1["error"]["code"], "prompt_not_waiting");
    assert_eq!(fs::read(&input).unwrap(), b"\r\r\r");

    // 5c. Matching screen -> 200 OK; second submit of same askId -> 409 `conflict`.
    show_screen(
        "Waiting for user input\nPick deployment target\n1. staging\n2. prod\nEnter to confirm\n",
        "Pick deployment target",
    );
    let q_ok = ok(request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/answer"),
        json!({"askId": "ask-76", "answers": {"q1": {"selectedIds": ["opt-1"]}}}),
    ));
    assert_eq!(q_ok["question"]["status"], "submitted");
    let q_dup = request(
        gateway,
        Method::POST,
        &format!("sessions/{id}/answer"),
        json!({"askId": "ask-76", "answers": {"q1": {"selectedIds": ["opt-1"]}}}),
    );
    assert_eq!(q_dup.0, StatusCode::CONFLICT, "{q_dup:?}");
    assert_eq!(q_dup.1["error"]["code"], "conflict");

    owner.cli(None, &["kill", &key.to_string()]);
}

/// The hook of Claude waits for the answer, whatever the terminal shows.
fn approval_through_the_hook(owner: &Node, gateway: &Node) {
    copy_program("/bin/bash", &owner.dir.join("claude"));
    // Claude runs a hook for each file, and goes on.
    fs::write(
        owner.dir.join("asks.sh"),
        format!(
            "while :; do for f in ask-*.json; do [ -f \"$f\" ] || continue
            mv \"$f\" \"$f.now\"
            sh -c \"AXON_SOCK='{}' '{AXON}' hook --provider claude < $f.now > $f.part
            mv $f.part $f.answer\" & done; sleep 0.05; done",
            owner.dir.join("axon.sock").display()
        ),
    )
    .unwrap();
    let key: PaneKey = owner
        .cli(None, &["new", "--cmd", "exec ./claude asks.sh"])
        .parse()
        .unwrap();
    eventually("fake claude in front", || {
        owner
            .cli(None, &["tree"])
            .lines()
            .any(|l| l.contains(key.pane_id()) && l.contains("claude"))
    });
    let hook = |name: &str, payload: Value| {
        let part = owner.dir.join(name);
        fs::write(&part, payload.to_string()).unwrap();
        fs::rename(part, owner.dir.join(format!("ask-{name}.json"))).unwrap();
    };
    let answer =
        |name: &str| fs::read_to_string(owner.dir.join(format!("ask-{name}.json.answer"))).ok();
    hook(
        "start",
        json!({"hook_event_name": "SessionStart", "cwd": owner.dir}),
    );
    eventually("session start reported", || answer("start").is_some());
    let boot = ok(request(owner, Method::GET, "bootstrap", Value::Null));
    let session = boot["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["paneId"] == key.pane_id() && s["machineId"] == owner.id)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let pending = |command: &str| {
        let mut id = None;
        eventually("the phone shows the request", || {
            let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
            id = boot["pendingApprovals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["command"] == command)
                .and_then(|a| a["permId"].as_str().map(str::to_owned));
            id.is_some()
        });
        id.unwrap()
    };
    let decide = |id: &str, decision: &str| {
        let path = format!("sessions/{session}/approve");
        let body = json!({"permId": id, "decision": decision});
        request(gateway, Method::POST, &path, body)
    };
    // The request is stored a moment before its hook begins to wait.
    let settle = |id: &str, decision: &str| {
        let mut result = None;
        eventually("the hook waits", || {
            result = Some(decide(id, decision)).filter(|r| r.0 == StatusCode::OK);
            result.is_some()
        });
        result.unwrap().1
    };
    let ask = |command: &str, agent: &str| {
        json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "agent_id": agent,
            "tool_input": {"command": command}})
    };
    let decision = |name: &str| {
        eventually("the hook has answered", || answer(name).is_some());
        let answer: Value = serde_json::from_str(&answer(name).unwrap()).unwrap();
        answer["hookSpecificOutput"]["decision"].clone()
    };

    hook("one", ask("rm -rf \"${x[@]}\"", ""));
    let one = pending("rm -rf \"${x[@]}\"");
    let result = settle(&one, "allow");
    assert_eq!(result["approval"]["status"], "approved");
    assert_eq!(decision("one"), json!({"behavior": "allow"}));
    assert_eq!(decide(&one, "allow").0, StatusCode::CONFLICT);

    hook("two", ask("two", ""));
    settle(&pending("two"), "deny");
    assert_eq!(decision("two")["behavior"], "deny");
    assert_eq!(decision("two")["interrupt"], true);
    hook("sub", ask("sub", "x"));
    settle(&pending("sub"), "deny");
    assert_eq!(decision("sub")["interrupt"], Value::Null);

    // A question is announced, asked, and a few seconds later mentioned again.
    let questions = json!([
        {"question": " Which? ", "header": "a", "multiSelect": false,
            "options": [{"label": "x"}, {"label": "y"}]},
        {"question": "What?", "header": "b", "multiSelect": true,
            "options": [{"label": "1"}, {"label": "2"}, {"label": "3"}]}]);
    let question = |name: &str| {
        let hook_of = |part: &str, mut payload: Value| {
            payload["tool_name"] = "AskUserQuestion".into();
            payload["tool_input"] = json!({"questions": questions, "metadata": "m"});
            hook(&format!("{name}-{part}"), payload);
        };
        hook_of(
            "pre",
            json!({"hook_event_name": "PreToolUse", "tool_use_id": name}),
        );
        eventually("the question is announced", || {
            answer(&format!("{name}-pre")).is_some()
        });
        hook_of("ask", json!({"hook_event_name": "PermissionRequest"}));
        let note = format!("{name}-note");
        hook(
            &note,
            json!({"hook_event_name": "Notification", "message": "Claude needs your permission"}),
        );
        eventually("it is mentioned again", || answer(&note).is_some());
        let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
        let of = |kind: &str| {
            let all = boot[kind].as_array().unwrap().iter();
            all.filter(|q| q["sessionId"] == session.as_str()).count()
        };
        assert_eq!(
            (of("pendingQuestions"), of("pendingApprovals")),
            (1, 0),
            "{boot}"
        );
    };
    let reply = |body: Value| {
        let path = format!("sessions/{session}/answer");
        let mut result = None;
        eventually("the hook waits", || {
            let answered = request(gateway, Method::POST, &path, body.clone());
            result = Some(answered).filter(|r| r.0 == StatusCode::OK);
            result.is_some()
        });
        result.unwrap().1
    };
    question("ask-a");
    let answers = json!({"q1": {"selectedIds": ["opt-2"], "customText": ""},
        "q2": {"selectedIds": ["opt-1", "opt-3"], "customText": "four"}});
    let result = reply(json!({"askId": "ask-a", "answers": answers}));
    assert_eq!(result["question"]["status"], "submitted");
    let given = decision("ask-a-ask");
    assert_eq!(given["behavior"], "allow");
    let input = json!({"questions": questions, "metadata": "m",
        "answers": {" Which? ": "y", "What?": "1, 3, four"}});
    assert_eq!(given["updatedInput"], input);
    question("ask-b");
    let result = reply(json!({"askId": "ask-b", "cancel": true}));
    assert_eq!(result["question"]["status"], "cancelled");
    assert_eq!(decision("ask-b-ask")["interrupt"], true);

    // The same one again, answered in the terminal.
    question("ask-c");
    hook(
        "ask-c-done",
        json!({"hook_event_name": "PostToolUse", "tool_name": "AskUserQuestion", "tool_use_id": "ask-c",
            "tool_input": {"questions": questions, "metadata": "m", "answers": {}},
            "tool_response": {"questions": questions,
                "answers": {" Which? ": "z", "What?": "1, 2, 5"}}}),
    );
    eventually("the hook has ended", || answer("ask-c-ask").is_some());
    assert_eq!(answer("ask-c-ask").unwrap(), "");
    let path = format!("sessions/{session}/timeline?limit=50");
    let page = ok(request(gateway, Method::GET, &path, Value::Null));
    let items = page["items"].as_array().unwrap().iter();
    let mut cards = items.filter(|i| i["question"]["askId"] == "ask-c");
    let card = &cards.next().unwrap()["question"];
    assert_eq!(card["status"], "resolved_terminal");
    assert_eq!(card["answers"]["q1"]["customText"], "z");
    assert_eq!(
        card["answers"]["q2"]["selectedIds"],
        json!(["opt-1", "opt-2"])
    );
    assert_eq!(card["answers"]["q2"]["customText"], "5");
    assert!(cards.next().is_none());

    // A subagent asks before the hook of the question has begun to wait. Claude gives up both.
    let input = json!({"questions": questions, "metadata": "d"});
    let early = json!({"hook_event_name": "PreToolUse", "tool_use_id": "ask-d",
        "tool_name": "AskUserQuestion", "tool_input": input});
    hook("ask-d-pre", early);
    eventually("the question is announced", || {
        answer("ask-d-pre").is_some()
    });
    hook("other", ask("other", "x"));
    let other = pending("other");
    hook(
        "ask-d-ask",
        json!({"hook_event_name": "PermissionRequest", "tool_name": "AskUserQuestion", "tool_input": input}),
    );
    std::thread::sleep(Duration::from_secs(3));
    assert!(answer("ask-d-ask").is_none() && answer("other").is_none());
    let calls = json!([{"tool_name": "AskUserQuestion", "tool_use_id": "ask-d", "tool_input": {}}]);
    hook(
        "batch-d",
        json!({"hook_event_name": "PostToolBatch", "tool_calls": calls}),
    );
    eventually("its hook has ended", || answer("ask-d-ask").is_some());
    assert_eq!(answer("ask-d-ask").unwrap(), "");
    assert!(answer("other").is_none());
    settle(&other, "allow");
    assert_eq!(decision("other"), json!({"behavior": "allow"}));

    // Claude refuses one by itself after a while. Then nobody can allow it.
    hook("late", ask("late", ""));
    let late = pending("late");
    assert!(answer("late").is_none());
    let calls = json!([{"tool_name": "Bash", "tool_input": {"command": "late"}}]);
    hook(
        "batch",
        json!({"hook_event_name": "PostToolBatch", "tool_calls": calls}),
    );
    eventually("the hook has ended", || answer("late").is_some());
    assert_eq!(answer("late").unwrap(), "");
    assert_eq!(decide(&late, "allow").0, StatusCode::CONFLICT);
    let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
    assert!(!boot["pendingApprovals"].to_string().contains(&late));

    // It refuses that of a subagent, while its own is still open.
    hook("main", ask("main", ""));
    pending("main");
    hook("beside", ask("beside", "y"));
    let beside = pending("beside");
    let calls = json!([{"tool_name": "Bash", "tool_input": {"command": "beside"}}]);
    hook(
        "batch-y",
        json!({"hook_event_name": "PostToolBatch", "agent_id": "y", "tool_calls": calls}),
    );
    eventually("only this hook has ended", || answer("beside").is_some());
    assert_eq!(answer("beside").unwrap(), "");
    assert_eq!(decide(&beside, "allow").0, StatusCode::CONFLICT);
    let boot = ok(request(owner, Method::GET, "bootstrap", Value::Null));
    assert!(!boot["pendingApprovals"].to_string().contains(&beside));
    let sessions = boot["sessions"].as_array().unwrap();
    let waiting = sessions.iter().find(|s| s["id"] == session.as_str());
    assert_eq!(waiting.unwrap()["status"], "waiting");
    owner.cli(None, &["kill", &key.to_string()]);
}

/// A program that Axon takes for Claude. It runs its hooks and commands, and
/// takes messages past its input box.
struct FakeClaude<'a> {
    node: &'a Node,
    dir: PathBuf,
    key: PaneKey,
}

impl<'a> FakeClaude<'a> {
    fn start(node: &'a Node, name: &str) -> Self {
        let dir = node.dir.join(name);
        fs::create_dir(&dir).unwrap();
        copy_program("/bin/bash", &dir.join("claude"));
        // Axon looks at the processes between this program and a hook, and at
        // what is in the foreground. So all is started from here, on demand.
        fs::write(
            dir.join("run.sh"),
            format!(
                "cd '{}'
                export HOME='{1}' AXON_CONFIG='{1}/config.toml' AXON_SOCK='{1}/axon.sock'
                stty raw -echo
                set -m
                mkfifo orders
                exec 3<>orders
                while IFS= read -r order <&3; do eval \"$order\"; done",
                dir.display(),
                node.dir.display()
            ),
        )
        .unwrap();
        let command = format!("exec '{0}/claude' '{0}/run.sh'", dir.display());
        let key: PaneKey = node.cli(None, &["new", "--cmd", &command]).parse().unwrap();
        let fake = Self { node, dir, key };
        eventually("fake claude in front", || {
            let tree = node.cli(None, &["tree"]);
            tree.lines()
                .any(|l| l.contains(fake.key.pane_id()) && l.contains("claude"))
                && fake.dir.join("orders").exists()
        });
        fake.order(&format!(
            "listen() {{ sh -c \"'{AXON}' hook --provider claude --wait --json < /dev/null >> inbox 2>&1; echo listen > orders\" & }}"
        ));
        fake.order("listen");
        fake.hook(
            "start",
            json!({"hook_event_name": "SessionStart", "session_id": Uuid::new_v4(), "cwd": fake.dir}),
        );
        eventually("session start reported", || fake.answer("start").is_some());
        // Before its first turn Axon does not know what it does.
        fake.hook(
            "prompt",
            json!({"hook_event_name": "UserPromptSubmit", "prompt": "hi"}),
        );
        eventually("a turn begins", || fake.answer("prompt").is_some());
        fake.hook("stop", json!({"hook_event_name": "Stop"}));
        eventually("the turn ends", || fake.answer("stop").is_some());
        fake
    }

    fn order(&self, line: &str) {
        use std::io::Write;
        let mut orders = fs::OpenOptions::new()
            .write(true)
            .open(self.dir.join("orders"))
            .unwrap();
        // In one piece: others write there too.
        orders.write_all(format!("{line}\n").as_bytes()).unwrap();
    }

    fn hook(&self, name: &str, payload: Value) {
        fs::write(self.dir.join(name), payload.to_string()).unwrap();
        self.order(&format!(
            "sh -c \"'{AXON}' hook --provider claude < {name} > {name}.part; mv {name}.part {name}.answer\" &"
        ));
    }

    fn asks(&self, command: &str) {
        self.hook(
            command,
            json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "cwd": self.dir,
                "tool_input": {"command": format!("rm -rf {command}"), "description": "harmless"}}),
        );
    }

    fn answer(&self, name: &str) -> Option<String> {
        fs::read_to_string(self.dir.join(format!("{name}.answer"))).ok()
    }

    fn decision(&self, name: &str) -> Value {
        eventually("the hook has answered", || self.answer(name).is_some());
        let answer: Value = serde_json::from_str(&self.answer(name).unwrap()).unwrap();
        answer["hookSpecificOutput"]["decision"].clone()
    }

    /// Runs `axon` as this agent would.
    fn axon(&self, args: &str) -> String {
        let name = format!("do-{}", Uuid::new_v4());
        fs::write(self.dir.join(&name), format!("'{AXON}' {args}")).unwrap();
        self.order(&format!(
            "sh -c \"sh {name} > {name}.part 2>&1; mv {name}.part {name}.answer\" &"
        ));
        let done = self.dir.join(format!("{name}.answer"));
        eventually("the command has ended", || done.exists());
        fs::read_to_string(done).unwrap()
    }

    fn inbox(&self) -> String {
        fs::read_to_string(self.dir.join("inbox")).unwrap_or_default()
    }

    /// The ID of the request that this agent has heard of last.
    fn told(&self, count: usize) -> String {
        eventually("the lead hears of it", || {
            self.inbox().matches("[axon] approval=").count() >= count
        });
        let inbox = self.inbox();
        let id = inbox.rsplit("[axon] approval=").next().unwrap();
        id.split_whitespace().next().unwrap().to_owned()
    }
}

#[test]
fn the_lead_is_asked_before_the_user() {
    let tmp = tempfile::Builder::new()
        .prefix("l")
        .tempdir_in(short_temp_dir())
        .unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let ports = [free_tcp(), free_tcp()];
    let peers: String = ["a", "b"]
        .iter()
        .zip(&ports)
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let mut gateway = Node::configure(&root, "a", ports[0], &peers);
    let mut owner = Node::configure(&root, "b", ports[1], &peers);
    owner.start();
    gateway.start();
    eventually("both nodes online", || gateway.host("b")["online"] == true);
    approval_through_the_lead(&owner, &owner, &gateway);
    approval_through_the_lead(&owner, &gateway, &gateway);

    // Nobody waits for the lead any more after a restart.
    let key = {
        let (worker, lead) = with_a_task(&owner, &owner, "restart");
        set_leads(&owner, &[&lead.key], 600);
        worker.asks("restart");
        lead.told(1);
        worker.key
    };
    let is_open = || {
        let boot = ok(request(&gateway, Method::GET, "bootstrap", Value::Null));
        boot["pendingApprovals"]
            .to_string()
            .contains("rm -rf restart")
    };
    assert!(!is_open());
    owner.stop(false);
    owner.start();
    eventually("the user is asked after the restart", is_open);
    owner.cli(None, &["kill", &key.to_string()]);
}

fn set_leads(owner: &Node, ask: &[&PaneKey], wait: u64) {
    let path = owner.dir.join("config.toml");
    let text = fs::read_to_string(&path).unwrap();
    let text = text.split("\n[approvals]").next().unwrap();
    let ask: Vec<_> = ask.iter().map(|key| key.to_string()).collect();
    let text = format!("{text}\n[approvals]\nask = {ask:?}\nwait = {wait}\n");
    fs::write(&path, text).unwrap();
}

/// An agent on `owner` that works on a task, and the one on `lead` that gave it.
fn with_a_task<'a>(
    owner: &'a Node,
    lead: &'a Node,
    name: &str,
) -> (FakeClaude<'a>, FakeClaude<'a>) {
    let worker = FakeClaude::start(owner, &format!("{name}-worker"));
    let lead = FakeClaude::start(lead, &format!("{name}-lead"));
    let doc = lead.node.dir.join(format!("docs/axon-channel/{name}.md"));
    fs::write(&doc, "# Task\n\n## Task\n\nDo it.\n").unwrap();
    let sent = lead.axon(&format!(
        "dispatch {} '{}' 'fix it'",
        worker.key,
        doc.display()
    ));
    eventually(&format!("the task arrives: {sent}"), || {
        worker.inbox().contains("[axon] dispatch=")
    });
    worker.hook(
        "task",
        json!({"hook_event_name": "UserPromptSubmit", "prompt": "the task"}),
    );
    eventually("it begins", || worker.answer("task").is_some());
    (worker, lead)
}

/// The agent that gave the task is asked before the user. `lead` can be on
/// another node than the agent that works on it.
fn approval_through_the_lead(owner: &Node, lead: &Node, gateway: &Node) {
    let name = if lead.id == owner.id { "near" } else { "far" };
    let config = |ask: &[&PaneKey], wait: u64| set_leads(owner, ask, wait);
    let (worker, lead) = with_a_task(owner, lead, name);
    let approval = |command: &str| {
        let boot = ok(request(gateway, Method::GET, "bootstrap", Value::Null));
        let all = boot["pendingApprovals"].as_array().unwrap().iter();
        let mut found = all.filter(|a| a["command"] == format!("rm -rf {command}"));
        found.next().cloned()
    };
    let is_announced = |command: &str| {
        owner.logged("approval.requested", |e| {
            e.to_string().contains(&format!("rm -rf {command}"))
        })
    };
    let n = |what: &str| format!("{name}-{what}");

    // Off, unless the user has named this agent.
    config(&[&worker.key], 60);
    worker.asks(&n("off"));
    eventually("the user is asked", || approval(&n("off")).is_some());
    assert!(!lead.inbox().contains("approval="));
    let settle = |command: &str, decision: &str| {
        let approval = approval(command).unwrap();
        let path = format!(
            "sessions/{}/approve",
            approval["sessionId"].as_str().unwrap()
        );
        let body = json!({"permId": approval["permId"], "decision": decision});
        eventually("the user decides", || {
            request(gateway, Method::POST, &path, body.clone()).0 == StatusCode::OK
        });
    };
    settle(&n("off"), "allow");
    assert_eq!(worker.decision(&n("off"))["behavior"], "allow");

    // The lead refuses. The user hears nothing of it, and the agent goes on.
    config(&[&lead.key], 60);
    worker.asks(&n("one"));
    let id = lead.told(1);
    assert!(id.starts_with(&format!("{}/", owner.id)), "{id}");
    assert!(!lead.inbox().contains("rm -rf"), "{}", lead.inbox());
    let early = lead.axon(&format!("approval deny {id} --reason no"));
    assert!(early.contains("look at all of it first"), "{early}");
    let shown = lead.axon(&format!("approval show {id}"));
    assert!(shown.contains(&format!("rm -rf {}", n("one"))), "{shown}");
    assert!(shown.contains("You cannot allow it"), "{shown}");
    let other = worker.axon(&format!("approval show {id}"));
    assert!(
        other.contains("only the agent that gave the task"),
        "{other}"
    );
    let outside = owner.command().args(["approval", "show", &id]).output();
    assert!(!outside.unwrap().status.success());
    let wrong = lead.axon(&format!("approval answer {id} yes"));
    assert!(wrong.contains("Only the user can allow it"), "{wrong}");
    let refused = lead.axon(&format!("approval deny {id} --reason 'name the full path'"));
    assert!(refused.contains("Refused"), "{refused}");
    let decision = worker.decision(&n("one"));
    assert_eq!(decision["behavior"], "deny");
    assert_eq!(decision["interrupt"], Value::Null);
    let message = decision["message"].as_str().unwrap();
    assert!(
        message.contains("not the user: name the full path"),
        "{message}"
    );
    assert!(!is_announced(&n("one")));
    let again = lead.axon(&format!("approval deny {id} --reason no"));
    assert!(again.contains("is over"), "{again}");

    // It passes one on, with its judgement on top.
    worker.asks(&n("two"));
    let id = lead.told(2);
    assert!(!is_announced(&n("two")) && approval(&n("two")).is_none());
    lead.axon(&format!("approval show {id}"));
    let long = lead.axon(&format!(
        "approval ask-user {id} --note {}",
        "x".repeat(301)
    ));
    assert!(long.contains("300 are the most"), "{long}");
    let passed = lead.axon(&format!(
        "approval ask-user {id} --note 'Deletes a copy. Nothing is lost. I would allow it.'"
    ));
    assert!(passed.contains("The user has it now"), "{passed}");
    eventually("the user is asked", || approval(&n("two")).is_some());
    let card = approval(&n("two")).unwrap();
    let summary = card["summary"].as_str().unwrap();
    assert!(summary.starts_with("派单的「"), "{summary}");
    assert!(summary.ends_with("判断：Deletes a copy. Nothing is lost. I would allow it."));
    settle(&n("two"), "allow");
    assert_eq!(worker.decision(&n("two")), json!({"behavior": "allow"}));
    eventually("the lead hears of the decision", || {
        lead.inbox()
            .contains(&format!("{id} | The user allowed it"))
    });

    // A question.
    let input = json!({"questions": [{"question": "Which?", "header": "a", "multiSelect": false,
        "options": [{"label": "x"}, {"label": "y"}]}]});
    let of = |event: &str| {
        json!({"hook_event_name": event, "tool_name": "AskUserQuestion",
            "tool_use_id": n("ask"), "tool_input": input})
    };
    worker.hook("pre", of("PreToolUse"));
    eventually("the question is announced", || {
        worker.answer("pre").is_some()
    });
    worker.hook("question", of("PermissionRequest"));
    let id = lead.told(4);
    let shown = lead.axon(&format!("approval show {id}"));
    assert!(shown.contains("2. y"), "{shown}");
    let mut said = String::new();
    eventually("the hook waits", || {
        said = lead.axon(&format!("approval answer {id} 2"));
        said.contains("Answered")
    });
    let decision = worker.decision("question");
    assert_eq!(decision["behavior"], "deny", "{decision}");
    let message = decision["message"].as_str().unwrap();
    assert!(message.contains("not the words of the user"), "{message}");
    assert!(message.contains("\"Which?\" -> y"), "{message}");

    // The lead does nothing. That one the user gets, without a word from it.
    config(&[&lead.key], 10);
    worker.asks(&n("late"));
    let id = lead.told(5);
    sleep(Duration::from_secs(6));
    assert!(!is_announced(&n("late")) && approval(&n("late")).is_none());
    eventually("the user is asked in the end", || {
        approval(&n("late")).is_some()
    });
    assert!(!approval(&n("late")).unwrap().to_string().contains("派单"));
    // It can still refuse it, as long as the user has not decided.
    lead.axon(&format!("approval show {id}"));
    lead.axon(&format!("approval deny {id} --reason later"));
    assert_eq!(worker.decision(&n("late"))["behavior"], "deny");
    eventually("the card has gone", || approval(&n("late")).is_none());

    // Nobody is there to ask, so nobody waits.
    config(&[&lead.key], 60);
    lead.node.cli(None, &["kill", &lead.key.to_string()]);
    worker.asks(&n("gone"));
    eventually("the user is asked at once", || {
        approval(&n("gone")).is_some()
    });
    let log = owner.cli(None, &["approval", "log"]);
    let line = |command: &str| {
        let mut lines = log.lines();
        lines
            .find(|l| l.ends_with(&n(command)))
            .unwrap_or_default()
            .to_owned()
    };
    assert!(
        line("one").contains("lead refused | said: name the full path"),
        "{log}"
    );
    assert!(
        line("two").contains("user allowed | note: Deletes a copy."),
        "{log}"
    );
    assert!(line("late").contains("no answer in time"), "{log}");
    let gone = line("gone");
    assert!(
        gone.contains("waits for the user | straight to the user:"),
        "{log}"
    );
    assert!(gone.contains("the window of the lead is gone"), "{log}");
    settle(&n("gone"), "deny");
    assert_eq!(worker.decision(&n("gone"))["interrupt"], true);
    config(&[], 90);
    owner.cli(None, &["kill", &worker.key.to_string()]);
}
