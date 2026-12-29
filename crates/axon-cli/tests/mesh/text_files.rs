//! Text files of one node, for a client of another one.
use super::*;
use axon_proto::auth::sha256_hex;
use reqwest::blocking::{RequestBuilder, Response};
use std::{
    io::{Read, Write},
    net::TcpListener,
    os::unix::fs::symlink,
    sync::atomic::{AtomicBool, Ordering},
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

/// Reads a whole request and hangs up, as a node that dies while it writes. To a
/// request without a file it answers as a node that has the route.
fn dying_node() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut request = Vec::new();
            let mut part = [0; 4096];
            loop {
                let size = stream.read(&mut part).unwrap_or(0);
                request.extend(&part[..size]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, body)) = text.split_once("\r\n\r\n") else {
                    assert_ne!(size, 0);
                    continue;
                };
                if !head.contains("path=") && head.starts_with("GET") {
                    let _ = stream.write_all(
                        b"HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                    );
                }
                if size == 0 || head.starts_with("GET") || body.len() == 5 {
                    break;
                }
            }
        }
    });
    addr
}

/// A form writes a space as a plus, but here that is a plus.
fn at(url: &str, query: &[(&str, &str)]) -> String {
    let url = reqwest::Url::parse_with_params(url, query).unwrap();
    url.as_str().replace('+', "%20")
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
    let path = folder.join("计划 a+b.md");
    let path = path.to_str().unwrap();
    let send = |request: RequestBuilder| request.bearer_auth(TOKEN).send().unwrap();
    for node in [gateway, owner] {
        let url = format!("http://{}/v1/machines/{}/files", node.addr, owner.id);
        let get = |query: &[(&str, &str)]| send(node.http.get(at(&url, query)));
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
        let put = |body: Vec<u8>| send(node.http.put(at(&url, &[("path", path)])).body(body));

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
        let in_folder = |name: &str| folder.join(name).to_str().unwrap().to_owned();
        for (path, status, code) in [
            (in_folder("link.md"), 403, "symbolic_link"),
            (in_folder("none.md"), 404, "file_not_found"),
            (in_folder("../../a.md"), 400, "bad_request"),
            (in_folder(""), 415, "not_a_file"),
            ("/etc/passwd".into(), 403, "outside_workspace"),
            (in_folder("../config.toml"), 400, "bad_request"),
        ] {
            check(get(&[("path", &path)]), status, code);
        }
        // The configuration has the keys, and the database is in this folder.
        let root = folder.parent().unwrap().to_str().unwrap();
        for name in ["config.toml", "peers.toml", "axon.db"] {
            let path = format!("{root}/{name}");
            check(get(&[("path", &path)]), 403, "protected_path");
            let refused = send(node.http.put(at(&url, &[("path", &path)])).body("x"));
            check(refused, 403, "protected_path");
        }
        // A plus that is not escaped.
        let plus = folder.join("c++ d.md").to_str().unwrap().to_owned();
        let raw = format!("{url}?path={}", plus.replace(' ', "%20"));
        check(send(node.http.put(&raw).body("plus")), 200, "");
        assert_eq!(fs::read_to_string(&plus).unwrap(), "plus");
        assert_eq!(send(node.http.get(&raw)).text().unwrap(), "plus");
        fs::remove_file(&plus).unwrap();
        // Empty ones are none.
        let empty = [
            ("path", path),
            ("offset", ""),
            ("limit", ""),
            ("sha256", ""),
        ];
        assert_eq!(get(&empty).status(), 200);

        let hidden = in_folder(".hidden");
        let hidden = [("path", hidden.as_str())];
        assert_eq!(send(node.http.get(at(&url, &hidden))).text().unwrap(), "x");
        let refused = send(node.http.put(at(&url, &hidden)).body("y"));
        check(refused, 403, "hidden_path");
        let query = [("path", folder.to_str().unwrap())];
        let list = check(
            send(node.http.get(at(&format!("{url}/list"), &query))),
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
            node.http.get(at(&url, &[("path", path)])),
            node.http.put(at(&url, &[("path", path)])).body("x"),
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
        send(gateway.http.get(at(&url, &query))),
        501,
        "peer_too_old",
    );
    let list = gateway.http.get(at(&format!("{url}/list"), &query));
    check(send(list), 501, "peer_too_old");
    // It does not read the whole body, so its answer to the large one gets lost.
    for size in [1, 20 << 20] {
        let put = gateway.http.put(at(&url, &query)).body(vec![b'x'; size]);
        check(send(put), 501, "peer_too_old");
    }
    fs::remove_dir(folder).unwrap();
}

fn node_with(root: &Path, id: &'static str, peers: &[(&str, SocketAddr)]) -> Node {
    let peers = peers
        .iter()
        .map(|(id, addr)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{addr}\"\n"));
    Node::configure(root, id, free_tcp(), &peers.collect::<String>())
}

/// The client has to know whether it may just try again.
#[test]
fn a_write_without_an_answer_is_not_called_offline() {
    let root = tempfile::tempdir().unwrap();
    // Nobody is there.
    let gone = free_tcp();
    let mut node = node_with(
        root.path(),
        "alpha",
        &[("dying", dying_node()), ("gone", gone)],
    );
    node.start();
    let send = |id: &str, method: reqwest::Method| {
        let url = format!("http://{}/v1/machines/{id}/files?path=/a.md", node.addr);
        let is_write = method != reqwest::Method::GET;
        let request = node.http.request(method, url).bearer_auth(TOKEN);
        let request = if is_write {
            request.body("12345")
        } else {
            request
        };
        request.send().unwrap()
    };
    use reqwest::Method;
    for method in [Method::PUT, Method::PATCH] {
        check(send("dying", method.clone()), 504, "write_uncertain");
        check(send("gone", method), 503, "machine_offline");
    }
    check(send("dying", Method::GET), 503, "machine_offline");
    check(send("gone", Method::GET), 503, "machine_offline");
}

/// Whoever is no node does not get as far as to fill the memory.
#[test]
fn a_peer_shows_who_it_is_before_its_body_is_read() {
    let root = tempfile::tempdir().unwrap();
    let mut node = node_with(root.path(), "alpha", &[("beta", free_tcp())]);
    node.start();
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let hash = "0".repeat(64);
    for method in ["PUT", "PATCH", "GET"] {
        let mut stream = TcpStream::connect(node.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        // The body does not come.
        let head = format!(
            "{method} /peer/v1/machines/alpha/files?path=/a.md HTTP/1.1\r\nhost: a\r\n\
             content-length: 20000000\r\nx-axon-node-id: beta\r\nx-axon-timestamp: {time}\r\n\
             x-axon-nonce: {method}\r\nx-axon-signature: sha256={hash}\r\n\
             x-axon-body-sha256: {hash}\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).unwrap();
        let mut answer = [0; 12];
        stream
            .read_exact(&mut answer)
            .expect("it waits for the body");
        assert_eq!(&answer, b"HTTP/1.1 401");
    }
    // A known client that asks for a file does not send one.
    let mut stream = TcpStream::connect(node.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let head = format!(
        "GET /v1/machines/alpha/files?path={}/none.md HTTP/1.1\r\nhost: a\r\n\
         authorization: Bearer {TOKEN}\r\ncontent-length: 20000000\r\n\r\n",
        node.dir.display()
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut answer = [0; 12];
    stream
        .read_exact(&mut answer)
        .expect("it waits for the body");
    assert_eq!(&answer, b"HTTP/1.1 404");
}

/// When launchd kills it.
const KILLED: Duration = Duration::from_secs(if cfg!(target_os = "macos") { 5 } else { 45 });

/// Asked to stop or killed at any moment of a write, the file is whole, and after
/// the next start nothing else is left.
#[test]
fn an_end_during_a_write_leaves_a_whole_file() {
    let root = tempfile::tempdir().unwrap();
    let mut node = node_with(root.path(), "alpha", &[]);
    let folder = node.dir.join("texts");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("a.md");
    let texts: Vec<_> = ["a", "b"].iter().map(|t| t.repeat(20 << 20)).collect();
    fs::write(&path, &texts[0]).unwrap();
    let rounds = env::var("AXON_TEST_ROUNDS").map_or(6, |n| n.parse().unwrap());
    let mut written = 0;
    for round in 0..rounds {
        node.start();
        let left = || fs::read_dir(node.dir.join("file-writes")).unwrap().count();
        eventually("the clearing", || left() == 0);
        let names = fs::read_dir(&folder).unwrap();
        let names: Vec<_> = names.map(|e| e.unwrap().file_name()).collect();
        assert_eq!(names, ["a.md"], "round {round}");

        let url = format!("http://{}/v1/machines/alpha/files", node.addr);
        let url = at(&url, &[("path", path.to_str().unwrap())]);
        let has_ended = AtomicBool::new(false);
        let mut child = node.daemon.take().unwrap();
        let force = round % 2 == 1;
        written += std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut written = 0;
                while !has_ended.load(Ordering::Relaxed) {
                    let text = texts[written % 2].clone();
                    let request = node.http.put(&url).bearer_auth(TOKEN).body(text);
                    match request.send() {
                        Ok(answer) if answer.status() == 200 => written += 1,
                        // Axon stops, or is gone.
                        Ok(answer) => assert_eq!(answer.status(), 503),
                        Err(_) => (),
                    }
                }
                written
            });
            // Always at another moment.
            sleep(Duration::from_millis(1500 + 137 * round % 1000));
            let start = Instant::now();
            if force {
                child.kill().unwrap();
            } else {
                // SAFETY: this unreaped child is the daemon started by this node.
                assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
            }
            let status = child.wait().unwrap();
            has_ended.store(true, Ordering::Relaxed);
            assert!(force || status.success(), "{status}");
            assert!(start.elapsed() < KILLED);
            writer.join().unwrap()
        });
        let text = fs::read_to_string(&path).unwrap();
        assert!(texts.contains(&text), "round {round}: {}", text.len());
    }
    assert!(written > 0, "nothing was written");
}
