//! Templates are kept and started by their own host, B. All calls go through A.
use super::control::{request, rpc};
use super::*;
use reqwest::Method;

fn text(node: &Node, key: &str) -> String {
    let path = format!("/panes/{key}/peek?lines=40");
    rpc(node, Method::GET, &path, Value::Null)["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

pub(super) fn exercise(a: &Node, b: &Node) {
    let root = "/machines/b/templates";
    let refused = |method: Method, path: &str, body: Value| {
        let response = request(a, method, path, body);
        let status = response.status();
        (
            status,
            response.json::<Value>().unwrap()["error"].to_string(),
        )
    };
    let window = rpc(
        a,
        Method::POST,
        "/machines/b/sessions",
        json!({"name":"Work","command":"exec /bin/cat"}),
    );
    let session = window["sessionId"].as_str().unwrap();

    let review = rpc(
        a,
        Method::POST,
        root,
        json!({"name":"Review PR","command":"true"}),
    );
    let id = review["id"].as_str().unwrap();
    let path = format!("{root}/{id}");
    // `cat` keeps the window open, and the prompt must not be run.
    let command = "show() { printf '<%s>' \"$1\"; pwd; exec cat; }; show";
    let review = rpc(
        a,
        Method::PUT,
        &path,
        json!({"name":"Review PR","command":command,"prompt":"/review-pr {pr} $(id)"}),
    );
    assert_eq!(review["params"], json!(["pr"]));
    let (status, error) = refused(
        Method::POST,
        root,
        json!({"name":"Review PR","command":"x"}),
    );
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(error.contains("exists already"), "{error}");

    // B has it, A does not.
    let names = |node: &Node, host: &str| {
        rpc(
            node,
            Method::GET,
            &format!("/machines/{host}/templates"),
            Value::Null,
        )["templates"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!((names(a, "b"), names(b, "b"), names(a, "a")), (1, 1, 0));

    let start = format!("{path}/start");
    let (status, error) = refused(Method::POST, &start, json!({"sessionId":session}));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("missing parameter"), "{error}");
    let (_, error) = refused(Method::POST, &start, json!({"params":{"pr":"480"}}));
    assert!(error.contains("needs a session"), "{error}");
    let (_, error) = refused(
        Method::POST,
        &start,
        json!({"params":{"pr":"480"},"sessionId":session,"cwd":"docs"}),
    );
    assert!(error.contains("absolute path"), "{error}");
    let cwd = b.dir.join("docs");
    let started = rpc(
        a,
        Method::POST,
        &start,
        json!({"params":{"pr":"480"},"sessionId":session,"cwd":cwd}),
    );
    assert_eq!(started["sessionId"], session);
    assert_eq!(started["windowName"], "Review PR 480");
    let key = started["paneKey"].as_str().unwrap();
    eventually("prompt as one argument, in the directory", || {
        let text = text(a, key).replace('\n', "");
        text.contains("</review-pr 480 $(id)>") && text.contains("/b/docs")
    });
    let topology = rpc(a, Method::GET, "/topology", Value::Null);
    let window_name = |key: &str| {
        topology["panes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["key"] == key)
            .unwrap()["windowName"]
            .clone()
    };
    assert_eq!(window_name(key), "Review PR 480");

    // A fixed place survives the end of its session.
    let place = json!({"sessionId":"gone","sessionName":"Reviews","cwd":b.dir});
    let fixed = rpc(
        a,
        Method::POST,
        root,
        json!({"name":"Fixed","command":"no-such-command-here","place":place}),
    );
    let start = format!("{root}/{}/start", fixed["id"].as_str().unwrap());
    let first = rpc(a, Method::POST, &start, json!({}));
    let second = rpc(a, Method::POST, &start, json!({}));
    assert_eq!(first["sessionId"], second["sessionId"]);
    assert_ne!(first["windowId"], second["windowId"]);
    eventually("a shell that shows what was wrong", || {
        text(a, first["paneKey"].as_str().unwrap()).contains("no-such-command-here")
    });

    let listed = a.cli(None, &["template", "list", "--host", "b"]);
    assert!(
        listed.contains("Review PR") && listed.contains("[Reviews · "),
        "{listed}"
    );
    // A shows an older view of B if B is slow to answer.
    eventually("the session in the topology of A", || {
        rpc(a, Method::GET, "/topology", Value::Null)["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["sessionId"] == session)
    });
    let by_cli = a.cli(
        None,
        &[
            "start",
            "Review PR",
            "7",
            "--host",
            "b",
            "--session",
            "Work",
            "--cwd",
            "~",
        ],
    );
    let by_cli = by_cli.trim();
    assert!(by_cli.starts_with("b:"), "{by_cli}");
    eventually("start by the CLI", || {
        text(a, by_cli).contains("</review-pr 7 ")
    });
    a.cli(
        None,
        &[
            "template", "edit", "Fixed", "--follow", "--rename", "Free", "--host", "b",
        ],
    );
    a.cli(None, &["template", "rm", "Review PR", "--host", "b"]);
    let left = rpc(a, Method::GET, root, Value::Null);
    assert_eq!(left["templates"].as_array().unwrap().len(), 1);
    assert_eq!(left["templates"][0]["name"], "Free");
    assert!(left["templates"][0].get("place").is_none());
    assert_eq!(
        refused(Method::DELETE, &path, Value::Null).0,
        StatusCode::NOT_FOUND
    );

    for pane in [&window, &started, &first, &second] {
        let key = pane["paneKey"].as_str().unwrap();
        rpc(
            a,
            Method::DELETE,
            &format!("/panes/{key}"),
            json!({"killTree":true}),
        );
    }
    rpc(
        a,
        Method::DELETE,
        &format!("/panes/{by_cli}"),
        json!({"killTree":true}),
    );
}
