//! A session goes with its last window. All calls go through A, the windows are on B.
use super::control::{request, rpc};
use super::*;
use reqwest::Method;

fn sessions(node: &Node) -> Vec<(String, String)> {
    let topology = rpc(node, Method::GET, "/topology", Value::Null);
    let all = topology["sessions"].as_array().unwrap();
    let text = |s: &Value, field: &str| s[field].as_str().unwrap().to_owned();
    all.iter()
        .map(|s| (text(s, "hostId"), text(s, "name")))
        .collect()
}

#[test]
fn a_session_goes_with_its_last_window_on_every_machine() {
    let root = tempfile::Builder::new().prefix("ax").tempdir();
    let root = crate::guard::TestDir::new(root.unwrap());
    let root_path = root.path().canonicalize().unwrap();
    let ports = [free_tcp(), free_tcp()];
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{}\"\n",
        ports[0], ports[1]
    );
    let mut a = Node::configure(&root_path, "a", ports[0], &peers);
    let mut b = Node::configure(&root_path, "b", ports[1], &peers);
    // A looks for B at once, and then only now and then.
    b.start();
    a.start();
    eventually("B online", || a.host("b")["online"] == true);

    let work = ("b".to_owned(), "Work".to_owned());
    let only = std::slice::from_ref(&work);
    let open = |path: &str, mut body: Value| {
        body["cwd"] = json!(b.dir);
        let pane = rpc(&a, Method::POST, path, body);
        let text = |field: &str| pane[field].as_str().unwrap().to_owned();
        (text("paneKey"), text("sessionId"))
    };
    let kill = |key: &str| {
        let body = json!({"killTree":true});
        rpc(&a, Method::DELETE, &format!("/panes/{key}"), body);
    };
    let gone = |way: &str| {
        eventually(way, || !sessions(&a).contains(&work));
        assert_eq!(sessions(&b), [], "{way}");
        assert!(!b.cli(None, &["tree"]).contains("Work"), "{way}");
    };

    // Somebody closes one window, and the program in the other one ends.
    let named = json!({"name":"Work","command":"exec sleep 60"});
    let (first, id) = open("/machines/b/sessions", named.clone());
    let windows = format!("/machines/b/sessions/{id}/windows");
    let until = json!({"command":"until [ -e go ]; do sleep 0.1; done"});
    assert_eq!(open(&windows, until).1, id);
    kill(&first);
    eventually("the first window is gone", || {
        !b.cli(None, &["tree"])
            .contains(first.split_once(':').unwrap().1)
    });
    assert_eq!(sessions(&b), only);
    fs::write(b.dir.join("go"), "").unwrap();
    gone("the program has ended");
    eventually("clients of A are told", || {
        a.logged("session.closed", |e| {
            e["payload"] == json!({"hostId":"b","sessionId":id,"name":"Work"})
        })
    });

    // A client that still has the old ID gets its window, and the others the session.
    let sleep = json!({"command":"exec sleep 60"});
    let (back, _) = open(&windows, sleep.clone());
    eventually("it is there again", || sessions(&a).contains(&work));
    eventually("clients of A are told of that too", || {
        a.logged("session.created", |e| e["payload"]["sessionId"] == *id)
    });
    kill(&back);
    gone("closed with axon kill");
    let args = [
        "new",
        "--host",
        "b",
        "--session",
        &id,
        "--cmd",
        "exec sleep 60",
    ];
    let back = a.cli(None, &args);
    assert_eq!(sessions(&b), only);
    kill(back.trim());
    gone("closed again");
    // Meanwhile the name has a session of its own, and there is still only one.
    let (again, _) = open("/machines/b/sessions", named.clone());
    open(&windows, sleep);
    assert_eq!(sessions(&b), only);
    let response = request(
        &a,
        Method::POST,
        "/machines/b/sessions/never/windows",
        json!({}),
    );
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // A restart of the daemon is no end of anything.
    b.stop(true);
    b.start();
    assert_eq!(sessions(&b), only);
    assert!(
        b.cli(None, &["tree"])
            .contains(again.split_once(':').unwrap().1)
    );

    // The phone closes a whole session by its name.
    eventually("B is back", || a.host("b")["online"] == true);
    let path = "/machines/b/tmux/sessions/Work";
    rpc(&a, Method::DELETE, path, Value::Null);
    eventually("closed by the phone", || !sessions(&a).contains(&work));
    assert_eq!(sessions(&b), []);
    let body = json!({"name":"Work","cwd":b.dir});
    rpc(&a, Method::POST, "/machines/b/tmux/sessions", body);
    assert_eq!(sessions(&b), only);
    rpc(&a, Method::DELETE, path, Value::Null);

    // It leaves nothing behind if its program is not there.
    let none = json!({"name":"Work","command":"exec /no/such/program"});
    request(&a, Method::POST, "/machines/b/sessions", none);
    eventually("nothing has started", || sessions(&b).is_empty());
    a.stop(false);
    b.stop(false);
}
