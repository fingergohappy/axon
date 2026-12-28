//! Text files of one node, for a client of another one.
use super::*;
use axon_proto::auth::sha256_hex;
use reqwest::blocking::{RequestBuilder, Response};
use std::{
    io::{Read, Write},
    net::TcpListener,
    os::unix::fs::symlink,
};

pub(super) const OLD: &str = "fx";

/// Answers as a node of an older version, which has no such route.
pub(super) fn old_node() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = stream.read(&mut [0; 4096]);
            let _ = stream.write_all(
                b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            );
        }
    });
    addr
}

fn check(response: Response, status: u16, code: &str) -> Value {
    let actual = response.status();
    let body = response.text().unwrap();
    assert_eq!(actual.as_u16(), status, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    if !code.is_empty() {
        assert_eq!(body["error"]["code"], code);
    }
    body
}

pub(super) fn exercise(gateway: &Node, owner: &Node, folder: &Path) {
    fs::create_dir(folder).unwrap();
    let path = folder.join("计划 a.md");
    let path = path.to_str().unwrap();
    let send = |request: RequestBuilder| request.bearer_auth(TOKEN).send().unwrap();
    for node in [gateway, owner] {
        let url = format!("http://{}/v1/machines/{}/files", node.addr, owner.id);
        let get = |query: &[(&str, &str)]| send(node.http.get(&url).query(query));
        let patch = |base: &str, edits: Value, new: &str| {
            let base = if base.is_empty() {
                String::new()
            } else {
                sha256_hex(base)
            };
            let patch = json!({
                "path": path, "baseSha256": base, "edits": edits, "sha256": sha256_hex(new),
            });
            send(node.http.patch(&url).json(&patch))
        };
        let put = |body: Vec<u8>| send(node.http.put(&url).query(&[("path", path)]).body(body));

        let old = format!("\u{feff}# 旧\r\n{}\r\n", "长".repeat(5000));
        let made = json!([{"offset": 0, "length": 0, "text": old}]);
        let made = check(patch("", made, &old), 200, "");
        assert_eq!(made["hostId"], owner.id);
        assert_eq!(made["sha256"], sha256_hex(&old));
        let mut joined = Vec::new();
        while joined.len() < old.len() {
            let (offset, hash) = (joined.len().to_string(), sha256_hex(&old));
            let query = [
                ("path", path),
                ("offset", &offset),
                ("limit", "4000"),
                ("sha256", &hash),
            ];
            let part = get(&query);
            assert_eq!(part.status(), 200);
            assert_eq!(part.headers()["x-axon-sha256"], hash);
            assert_eq!(part.headers()["x-axon-size"], old.len().to_string());
            assert_eq!(part.headers()["x-axon-offset"], offset);
            joined.extend(part.bytes().unwrap());
        }
        assert_eq!(joined, old.as_bytes());

        let new = old.replacen('旧', "新", 1);
        let edits = json!([{"offset": 5, "length": 3, "text": "新"}]);
        check(patch(&old, edits.clone(), &new), 200, "");
        assert_eq!(fs::read_to_string(path).unwrap(), new);
        let refused = check(patch("x", edits.clone(), "y"), 409, "conflict");
        assert_eq!(refused["error"]["details"]["sha256"], sha256_hex(&new));
        let stale = sha256_hex(&old);
        check(get(&[("path", path), ("sha256", &stale)]), 409, "conflict");
        check(patch(&new, edits, "y"), 422, "hash_mismatch");
        assert_eq!(fs::read_to_string(path).unwrap(), new);

        // The largest one, both ways, and as a patch with much to escape.
        let whole = vec![b'\n'; 20 << 20];
        check(put(whole.clone()), 200, "");
        assert!(get(&[("path", path)]).bytes().unwrap() == whole);
        let text = String::from_utf8(whole.clone()).unwrap();
        let small = json!([{"offset": 0, "length": whole.len(), "text": "x"}]);
        check(patch(&text, small, "x"), 200, "");
        let large = json!([{"offset": 0, "length": 1, "text": text}]);
        check(patch("x", large, &text), 200, "");
        assert!(fs::read(path).unwrap() == whole);
        check(put([&whole[..], b"x"].concat()), 413, "payload_too_large");

        symlink(gateway.dir.join("config.toml"), folder.join("link.md")).unwrap();
        fs::write(folder.join(".hidden"), "x").unwrap();
        let at = |name: &str| folder.join(name).to_str().unwrap().to_owned();
        for (path, status, code) in [
            (at("link.md"), 403, "symbolic_link"),
            (at("none.md"), 404, "file_not_found"),
            (at("../../a.md"), 400, "bad_request"),
            (at(""), 415, "not_a_file"),
            ("/etc/passwd".into(), 403, "outside_workspace"),
        ] {
            check(get(&[("path", &path)]), status, code);
        }
        let hidden = [("path", at(".hidden"))];
        assert_eq!(
            send(node.http.get(&url).query(&hidden)).text().unwrap(),
            "x"
        );
        let refused = send(node.http.put(&url).query(&hidden).body("y"));
        check(refused, 403, "hidden_path");
        let query = [("path", folder.to_str().unwrap())];
        let list = check(
            send(node.http.get(format!("{url}/list")).query(&query)),
            200,
            "",
        );
        assert_eq!(list["entries"].as_array().unwrap().len(), 1, "{list}");
        assert_eq!(list["entries"][0]["path"], path);
        // The text of a broken request does not come back.
        let secret = r#"{"path": 1, "secret": "secret"}"#;
        let refused = check(send(node.http.patch(&url).body(secret)), 400, "bad_request");
        assert!(!refused.to_string().contains("secret"));

        for request in [
            node.http.get(&url).query(&[("path", path)]),
            node.http.put(&url).query(&[("path", path)]).body("x"),
            node.http.patch(&url).body("{}"),
            node.http.get(format!("{url}/list")),
        ] {
            let wrong = request.try_clone().unwrap().bearer_auth("wrong");
            check(request.send().unwrap(), 401, "unauthorized");
            check(wrong.send().unwrap(), 401, "unauthorized");
        }
        assert!(fs::read(path).unwrap() == whole);
        for name in ["link.md", ".hidden"] {
            fs::remove_file(folder.join(name)).unwrap();
        }
        fs::remove_file(path).unwrap();
        assert_eq!(fs::read_dir(folder).unwrap().count(), 0, "a draft is left");
    }

    // Not to be taken for a missing file.
    let url = format!("http://{}/v1/machines/{OLD}/files", gateway.addr);
    let query = [("path", path)];
    check(
        send(gateway.http.get(&url).query(&query)),
        501,
        "peer_too_old",
    );
    let list = gateway.http.get(format!("{url}/list")).query(&query);
    check(send(list), 501, "peer_too_old");
    // It does not read the whole body, so its answer to the large one gets lost.
    for size in [1, 20 << 20] {
        let put = gateway.http.put(&url).query(&query).body(vec![b'x'; size]);
        check(send(put), 501, "peer_too_old");
    }
    fs::remove_dir(folder).unwrap();
}
