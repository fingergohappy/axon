//! Run under the single mesh fixture reaper. All paths, provider executables,
//! git configuration, sockets and databases are private to this invocation.
use super::*;
use reqwest::blocking::{
    Response,
    multipart::{Form, Part},
};
use std::os::unix::fs::symlink;

fn expect(response: Response, status: StatusCode) -> Value {
    let actual = response.status();
    let body = response.text().unwrap();
    assert_eq!(actual, status, "{body}");
    serde_json::from_str(&body).unwrap()
}

fn reject_before_body(addr: SocketAddr, id: &str) {
    use std::io::{Read, Write};
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    // A 100 Continue would authorize the 64 MiB body and expose a premature
    // body read. Wait for the final response without sending any body bytes.
    write!(
        stream,
        "POST /v1/sessions/{id}/attachments HTTP/1.1\r\nHost: {addr}\r\n\
        Content-Type: multipart/form-data; boundary=test\r\nContent-Length: {}\r\n\
        Expect: 100-continue\r\nConnection: close\r\n\r\n",
        64 << 20
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 401 "), "{response}");
    assert!(response.contains(r#""code":"unauthorized""#), "{response}");
}

fn check_git_drivers(repo: &Path, diff: impl Fn() -> Response) {
    let config = repo.join(".git/config");
    let original = fs::read_to_string(&config).unwrap();
    let marker = repo.join("driver-executed");
    let hooks = repo.join(".git/sentinel-hooks");
    fs::create_dir(&hooks).unwrap();
    for name in ["driver", "post-index-change", "fsmonitor-watchman"] {
        let script = hooks.join(name);
        fs::write(&script, format!("#!/bin/sh\n: > '{}'\n", marker.display())).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let driver = hooks.join("driver");
    // Exercise the diff itself before the clean/process rejection cases.
    let configured = format!(
        "{original}\n[core]\nfsmonitor = {driver:?}\nhooksPath = {hooks:?}\n[diff]\nexternal = {driver:?}\n"
    );
    fs::write(&config, &configured).unwrap();
    let body = expect(diff(), StatusCode::OK);
    assert_eq!(body["additions"], 5, "{body}");
    assert!(!marker.exists());
    fs::write(repo.join(".gitattributes"), "*.rs filter=sentinel\n").unwrap();
    for key in ["clean", "process"] {
        fs::write(
            &config,
            format!("{configured}[filter \"sentinel\"]\n{key} = {driver:?}\n"),
        )
        .unwrap();
        assert_eq!(
            expect(diff(), StatusCode::BAD_GATEWAY)["error"]["code"],
            "provider_error"
        );
        assert!(!marker.exists(), "{key} executed");
    }
    fs::write(config, original).unwrap();
    fs::remove_file(repo.join(".gitattributes")).unwrap();
}

/// Through the gateway, and only the version the client knows.
fn write_document(gateway: &Node, owner: &Node, repo: &Path, plan: &Path, machine: &str) {
    let put = |path: &Path, version: &str, text: &str| {
        let query = [("path", path.to_str().unwrap()), ("version", version)];
        let request = gateway.http.put(format!("{machine}/doc")).query(&query);
        let request = request.bearer_auth(TOKEN).body(text.to_owned());
        request.send().unwrap()
    };
    let version = |text: &str| axon_proto::auth::sha256_hex(text);
    fs::write(plan, "# 旧\r\n").unwrap();
    let saved = expect(put(plan, &version("# 旧\r\n"), "# 新\r\n"), StatusCode::OK);
    assert_eq!(saved["version"], version("# 新\r\n"));
    assert_eq!(saved["path"], plan.to_str().unwrap());
    assert_eq!(fs::read_to_string(plan).unwrap(), "# 新\r\n");
    let refused = expect(put(plan, &version("# 旧\r\n"), "x"), StatusCode::CONFLICT);
    assert_eq!(refused["error"]["code"], "conflict");
    assert_eq!(refused["error"]["details"]["version"], version("# 新\r\n"));

    // Clients of both nodes at once: each version is replaced once.
    let known = version("# 新\r\n");
    let codes: Vec<_> = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..6)
            .map(|n| {
                let node = [gateway, owner][n % 2];
                let known = &known;
                scope.spawn(move || {
                    let url = format!("http://{}/v1/machines/{}/doc", node.addr, owner.id);
                    let query = [("path", plan.to_str().unwrap()), ("version", known)];
                    let request = node.http.put(url).query(&query).bearer_auth(TOKEN);
                    let response = request.body(format!("writer {n}\n")).send().unwrap();
                    (response.status(), format!("writer {n}\n"))
                })
            })
            .collect();
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let won: Vec<_> = codes.iter().filter(|(c, _)| *c == StatusCode::OK).collect();
    assert_eq!(won.len(), 1, "{codes:?}");
    assert_eq!(fs::read_to_string(plan).unwrap(), won[0].1);

    for (path, status, code) in [
        ("docs/new.md", StatusCode::NOT_FOUND, "document_not_found"),
        ("docs/config.md", StatusCode::BAD_REQUEST, "bad_request"),
        ("docs/outside.md", StatusCode::BAD_REQUEST, "bad_request"),
        ("work/extra", StatusCode::BAD_REQUEST, "bad_request"),
    ] {
        let refused = expect(put(&repo.join(path), &version("outside"), "x"), status);
        assert_eq!(refused["error"]["code"], code, "{path}");
    }
    let big = "a".repeat((4 << 20) + 1);
    let current = version(&won[0].1);
    let refused = expect(put(plan, &current, &big), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(refused["error"]["code"], "payload_too_large");
    let whole = "é".repeat(2 << 20);
    expect(put(plan, &current, &whole), StatusCode::OK);
    assert!(!repo.join("docs/new.md").exists());
    assert_eq!(
        fs::read_to_string(gateway.dir.join("outside.md")).unwrap(),
        "outside"
    );
    let url = format!("{machine}/doc?path=/a.md&version=x");
    assert_eq!(
        gateway.http.put(&url).send().unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    fs::write(plan, "# 方案二\n").unwrap();
}

fn show_picture(owner: &Node, repo: &Path, get: &impl Fn(&str, &[(&str, &str)]) -> Response) {
    let doc = repo.join("docs/pictures.md");
    let png = b"\x89PNG\r\n\x1a\n rest";
    fs::write(&doc, "![a](%E5%9B%BE.png) ![b](../../config.toml)").unwrap();
    fs::write(repo.join("docs/图.png"), png).unwrap();
    fs::write(repo.join("docs/other.png"), png).unwrap();
    let picture = |source| {
        let path = ("path", doc.to_str().unwrap());
        get("doc/picture", &[path, ("src", source)])
    };
    let shown = picture("%E5%9B%BE.png");
    assert_eq!(shown.status(), StatusCode::OK, "{}", owner.id);
    assert_eq!(shown.headers()["content-type"], "image/png");
    assert_eq!(shown.headers()["x-content-type-options"], "nosniff");
    assert_eq!(&shown.bytes().unwrap()[..], png);
    for source in ["other.png", "../../config.toml"] {
        assert_eq!(
            picture(source).status(),
            StatusCode::BAD_REQUEST,
            "{source}"
        );
    }
}

/// A stand-in that writes down its arguments and then ends.
fn start_nvim(gateway: &Node, owner: &Node, repo: &Path, plan: &Path, machine: &str) {
    let start = |path: &Path| {
        let request = gateway.http.post(format!("{machine}/doc/nvim"));
        let request = request.query(&[("path", path.to_str().unwrap())]);
        request.bearer_auth(TOKEN).json(&json!({})).send().unwrap()
    };
    let program = owner.dir.join("bin/nvim");
    let missing = expect(start(plan), StatusCode::NOT_FOUND);
    assert_eq!(missing["error"]["code"], "editor_not_found");
    fs::create_dir_all(program.parent().unwrap()).unwrap();
    let out = owner.dir.join("nvim-args");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$PWD\" \"$@\" > '{0}.new'\nmv '{0}.new' '{0}'\nwhile [ -e '{0}' ]; do sleep 0.05; done\n",
        out.display()
    );
    fs::write(&program, script).unwrap();
    fs::set_permissions(
        &program,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let refused = expect(start(&repo.join("docs/config.md")), StatusCode::BAD_REQUEST);
    assert_eq!(refused["error"]["code"], "bad_request");
    // The name of an agent in the path does not make it one.
    let doc = repo.join("docs/claude plan's $(id).md");
    fs::write(&doc, "x").unwrap();
    let folder = repo.join("docs").canonicalize().unwrap();
    let started = expect(start(&doc), StatusCode::OK);
    assert_eq!(started["windowName"], "claude plan's $(id).md");
    let key: PaneKey = started["paneKey"].as_str().unwrap().parse().unwrap();
    super::eventually("nvim runs", || out.exists());
    assert_eq!(
        fs::read_to_string(&out).unwrap(),
        format!("{}\n--\n{}\n", folder.display(), doc.display())
    );
    let panes = || owner.cli(None, &["panes", "--json"]);
    fn pane<'a>(value: &'a Value, id: &str) -> Option<&'a Value> {
        match value {
            Value::Object(map) if map.contains_key("provider") && map.values().any(|v| v == id) => {
                Some(value)
            }
            Value::Object(map) => map.values().find_map(|v| pane(v, id)),
            Value::Array(list) => list.iter().find_map(|v| pane(v, id)),
            _ => None,
        }
    }
    // Long enough for the search for agents to come by.
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let tree: Value = serde_json::from_str(&owner.cli(None, &["tree", "--json"])).unwrap();
    let found = pane(&tree, key.pane_id()).or_else(|| pane(&tree, &key.to_string()));
    let found = found.unwrap_or_else(|| panic!("no pane in {tree}"));
    assert_eq!(found["provider"], "shell", "{found}");
    fs::remove_file(&out).unwrap();
    super::eventually("the window closes with nvim", || {
        !panes().contains(key.pane_id())
    });
}

/// Read through the gateway. Returns the address of a document on the owner.
fn documents(gateway: &Node, owner: &Node, repo: &Path, session: &str) -> String {
    let machine = format!("http://{}/v1/machines/{}", gateway.addr, owner.id);
    let get = |action: &str, pairs: &[(&str, &str)]| {
        let request = gateway.http.get(format!("{machine}/{action}"));
        request.query(pairs).bearer_auth(TOKEN).send().unwrap()
    };
    let doc = |path: &Path| get("doc", &[("path", path.to_str().unwrap())]);
    let plan = repo.join("docs/方案 a.md");
    fs::create_dir(repo.join("docs")).unwrap();
    fs::write(&plan, "# 方案\n").unwrap();
    let read = expect(doc(&plan), StatusCode::OK);
    assert_eq!(read["hostId"], owner.id);
    assert_eq!(read["path"], plan.to_str().unwrap());
    assert_eq!(read["content"], "# 方案\n");
    let known = [
        ("path", plan.to_str().unwrap()),
        ("known", read["version"].as_str().unwrap()),
    ];
    assert_eq!(
        expect(get("doc", &known), StatusCode::OK).get("content"),
        None
    );
    fs::write(&plan, "# 方案二\n").unwrap();
    let changed = expect(get("doc", &known), StatusCode::OK);
    assert_eq!(changed["content"], "# 方案二\n");
    assert_ne!(changed["version"], read["version"]);

    fs::write(repo.join("docs/big.md"), vec![b'a'; (4 << 20) + 1]).unwrap();
    symlink(owner.dir.join("config.toml"), repo.join("docs/config.md")).unwrap();
    fs::write(gateway.dir.join("outside.md"), "outside").unwrap();
    symlink(gateway.dir.join("outside.md"), repo.join("docs/outside.md")).unwrap();
    for (path, status, code) in [
        ("docs/none.md", StatusCode::NOT_FOUND, "document_not_found"),
        (
            "docs/big.md",
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
        ),
        ("docs/config.md", StatusCode::BAD_REQUEST, "bad_request"),
        ("docs/outside.md", StatusCode::BAD_REQUEST, "bad_request"),
        ("../config.toml", StatusCode::BAD_REQUEST, "bad_request"),
        ("escape/outside.md", StatusCode::BAD_REQUEST, "bad_request"),
    ] {
        assert_eq!(
            expect(doc(&repo.join(path)), status)["error"]["code"],
            code,
            "{path}"
        );
    }
    let listed = expect(
        get("docs", &[("dir", repo.to_str().unwrap())]),
        StatusCode::OK,
    );
    let paths: Vec<_> = listed["entries"].as_array().unwrap().iter().collect();
    assert!(
        paths.iter().any(|e| e["path"] == "docs/方案 a.md"),
        "{listed}"
    );
    assert_eq!(
        get("docs", &[("dir", gateway.dir.to_str().unwrap())]).status(),
        StatusCode::BAD_REQUEST
    );
    let url = format!("{machine}/doc?path=/a.md");
    assert_eq!(
        gateway.http.get(&url).send().unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    write_document(gateway, owner, repo, &plan, &machine);
    show_picture(owner, repo, &get);
    start_nvim(gateway, owner, repo, &plan, &machine);
    assert_eq!(
        gateway
            .http
            .post(&url)
            .bearer_auth(TOKEN)
            .send()
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );

    // What an agent sends keeps the way back to the file itself.
    let pane: Value = expect(
        gateway
            .http
            .get(format!("http://{}/v1/bootstrap", gateway.addr))
            .bearer_auth(TOKEN)
            .send()
            .unwrap(),
        StatusCode::OK,
    )["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == session)
        .unwrap()["paneId"]
        .clone();
    let pane = PaneKey::new(
        owner.id,
        axon_proto::address::PaneBackend::Native,
        pane.as_str().unwrap(),
    )
    .unwrap();
    let args = [
        "send",
        plan.to_str().unwrap(),
        "work/extra",
        "--silent",
        "--json",
    ];
    let sent: Value = serde_json::from_str(&owner.cli(Some(&pane), &args)).unwrap();
    assert_eq!(
        sent["attachments"][0]["source"],
        json!({"hostId": owner.id, "path": plan})
    );
    assert_eq!(sent["attachments"][1].get("source"), None, "{sent}");
    assert!(owner.logged("timeline.append", |e| {
        e["payload"]["item"]["attachments"][0]["source"]["path"] == plan.to_str().unwrap()
    }));
    format!("{machine}/doc?path={}", repo.join("docs/none.md").display())
}

pub(super) fn exercise(root: &Path) {
    let ids = ["fg", "fo"];
    let ports = ids.map(|_| free_tcp());
    let old = text_files::old_node();
    let peers: String = ids
        .iter()
        .zip(&ports)
        .chain([(&text_files::OLD, &old)])
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let [mut gateway, mut owner] =
        std::array::from_fn(|i| Node::configure(root, ids[i], ports[i], &peers));
    let alias = root.join("fo-link");
    symlink(&owner.dir, &alias).unwrap();
    let config = owner.dir.join("config.toml");
    let content = fs::read_to_string(&config)
        .unwrap()
        .replace(
            &format!("allowed_workspaces = [{:?}]", owner.dir),
            &format!("allowed_workspaces = [{alias:?}]"),
        )
        .replace(
            &format!("{}/axon.db", owner.dir.display()),
            &format!("{}/axon.db", alias.display()),
        );
    fs::write(config, content).unwrap();
    // Without nvim at first, whatever this machine has.
    let tools = owner.dir.join("tools");
    fs::create_dir(&tools).unwrap();
    for name in ["cat", "git", "mv", "ps", "sleep", "stty"] {
        let folders = ["/usr/bin", "/bin"].map(|folder| Path::new(folder).join(name));
        let program = folders.iter().find(|path| path.exists()).unwrap();
        symlink(program, tools.join(name)).unwrap();
    }
    let path = format!("{}:{}", owner.dir.join("bin").display(), tools.display());
    owner.start_with(&[("PATH", &path)]);
    gateway.start();
    let base = format!("http://{}/v1", gateway.addr);
    let repo = alias.join("work");
    text_files::exercise(&gateway, &owner, &alias.join("texts"));
    let dirs = format!("{base}/machines/{}/dirs", owner.id);
    let http = &gateway.http;
    let mkdir = |path: &Path| {
        http.post(&dirs)
            .bearer_auth(TOKEN)
            .json(&json!({"path":path}))
            .send()
            .unwrap()
    };
    assert_eq!(expect(mkdir(&repo.join("src")), StatusCode::OK)["ok"], true);
    assert!(repo.join("src").is_dir());
    assert!(!gateway.dir.join("work").exists());
    symlink(&gateway.dir, repo.join("escape")).unwrap();
    assert_eq!(
        expect(mkdir(&repo.join("escape/oops")), StatusCode::BAD_REQUEST)["error"]["code"],
        "bad_request"
    );
    assert_eq!(
        mkdir(Path::new("../oops")).status(),
        StatusCode::BAD_REQUEST
    );
    assert!(!gateway.dir.join("oops").exists());
    assert!(!root.join("oops").exists());
    let get = |url: &str| http.get(url).bearer_auth(TOKEN).send().unwrap();
    let listed = expect(get(&format!("{dirs}?path=work")), StatusCode::OK);
    assert_eq!(listed["machineId"], owner.id);
    assert_eq!(listed["entries"].as_array().unwrap().len(), 1);
    assert_eq!(listed["entries"][0]["name"], "src");
    assert_eq!(
        get(&format!("{dirs}?path=work/escape")).status(),
        StatusCode::BAD_REQUEST
    );
    fs::write(repo.join("src/test.rs"), "one\ntwo\nthree\nfour\n").unwrap();
    for args in [&["init", "-q"][..], &["add", "--", "src/test.rs"][..]] {
        let result = Command::new("git")
            .env_clear()
            .env("HOME", &owner.dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .current_dir(&repo)
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
    }
    fs::write(repo.join("src/test.dat"), b"a\0b").unwrap();
    fs::write(repo.join("extra"), "untracked\n").unwrap();
    symlink(owner.dir.join("config.toml"), repo.join("linked")).unwrap();
    let create = |cwd: &Path| {
        http.post(format!("{base}/sessions")).bearer_auth(TOKEN)
        .json(&json!({"provider":"codex","machineId":owner.id,"cwd":cwd,"command":"exec ../codex"}))
        .send().unwrap()
    };
    assert_eq!(
        create(&repo.join("escape")).status(),
        StatusCode::BAD_REQUEST
    );
    let session = expect(create(&repo), StatusCode::CREATED);
    let id = session["session"]["id"].as_str().unwrap();
    let api = format!("{base}/sessions/{id}");
    let diff = expect(get(&format!("{api}/diff")), StatusCode::OK);
    assert_eq!(diff["isGitRepo"], true, "{diff}");
    assert_eq!(diff["additions"], 5, "{diff}");
    assert_eq!(diff["files"][0]["path"], "src/test.rs");
    assert_eq!(diff["files"][0]["hunks"][0]["lines"][1]["newLine"], 2);
    assert_eq!(diff["files"][1]["path"], "extra");
    assert_eq!(diff["files"].as_array().unwrap().len(), 2);
    check_git_drivers(&repo, || get(&format!("{api}/diff")));
    let preview = |query: &str| get(&format!("{api}/file?path={query}"));
    let file = expect(preview("src/test.rs&startLine=2&limit=2"), StatusCode::OK);
    assert_eq!(file["content"], "two\nthree");
    assert_eq!(file["language"], "rust");
    assert_eq!(file["totalLines"], 4);
    assert_eq!(file["hasMoreBefore"], true);
    assert_eq!(file["hasMoreAfter"], true);
    assert_eq!(
        expect(preview("test.rs&mode=tail&limit=1"), StatusCode::OK)["content"],
        "four"
    );
    assert_eq!(
        expect(preview("src/test.dat"), StatusCode::OK)["kind"],
        "binary"
    );
    for path in ["../config.toml", "linked", "escape/config.toml"] {
        assert_eq!(
            expect(preview(path), StatusCode::BAD_REQUEST)["error"]["code"],
            "bad_request"
        );
    }
    reject_before_body(gateway.addr, id);
    let too_large = http
        .post(format!("{api}/attachments"))
        .timeout(Duration::from_secs(60))
        .bearer_auth(TOKEN)
        .multipart(Form::new().part(
            "file",
            Part::bytes(vec![0; (20 << 20) + 1]).file_name("large.bin"),
        ))
        .send()
        .unwrap();
    assert_eq!(
        expect(too_large, StatusCode::PAYLOAD_TOO_LARGE)["error"]["code"],
        "payload_too_large"
    );
    let upload = |count: usize| {
        let mut form = Form::new().text("inject", "false");
        for _ in 0..count {
            form = form.part(
                "files",
                Part::bytes(b"abcdefgh".to_vec())
                    .file_name("../note.txt")
                    .mime_str("text/plain")
                    .unwrap(),
            );
        }
        http.post(format!("{api}/attachments"))
            .bearer_auth(TOKEN)
            .multipart(form)
            .send()
            .unwrap()
    };
    assert_eq!(
        expect(upload(11), StatusCode::BAD_REQUEST)["error"]["code"],
        "bad_request"
    );
    assert!(!owner.dir.join("media").exists());
    let body = expect(upload(1), StatusCode::CREATED);
    assert_eq!(body["deliveryApplied"], "uploaded_only");
    let att = &body["attachments"][0];
    let media_id = att["id"].as_str().unwrap();
    assert!(media_id.starts_with("fo:"));
    assert_eq!(att["name"], "note.txt");
    let local = Path::new(att["localPath"].as_str().unwrap());
    assert!(
        local
            .canonicalize()
            .unwrap()
            .starts_with(owner.dir.canonicalize().unwrap().join("media/inbox"))
    );
    assert_eq!(fs::read(local).unwrap(), b"abcdefgh");
    let media = format!("{base}/media/{media_id}");
    let response = http
        .get(format!("{media}?token={TOKEN}"))
        .header("Range", "bytes=0-3")
        .send()
        .unwrap();
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    let headers = response.headers();
    assert_eq!(headers["accept-ranges"], "bytes");
    assert_eq!(headers["content-range"], "bytes 0-3/8");
    assert_eq!(headers["content-type"], "text/plain");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(response.bytes().unwrap().as_ref(), b"abcd");
    assert_eq!(get(&media).bytes().unwrap().as_ref(), b"abcdefgh");
    let invalid = http
        .get(&media)
        .bearer_auth(TOKEN)
        .header("Range", "bytes=8-")
        .send()
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(invalid.headers()["content-range"], "bytes */8");
    assert!(!gateway.dir.join("media").exists());
    let normal = owner.dir.join("media");
    let moved = owner.dir.join("moved");
    fs::rename(&normal, &moved).unwrap();
    symlink(&moved, &normal).unwrap();
    assert_eq!(get(&media).status(), StatusCode::NOT_FOUND);
    assert!(!upload(1).status().is_success());
    assert_eq!(fs::read_dir(moved.join("inbox")).unwrap().count(), 1);
    fs::remove_file(&normal).unwrap();
    fs::rename(moved, normal).unwrap();

    // The files of a message that comes again are not kept twice.
    let again = || {
        let file = Part::bytes(b"abc".to_vec()).file_name("again.txt");
        let form = Form::new()
            .text("text", "look")
            .text("delivery", "queue")
            .text("messageId", "m-1")
            .part("files", file);
        let url = format!("{api}/attachments");
        let sent = http.post(url).bearer_auth(TOKEN).multipart(form).send();
        expect(sent.unwrap(), StatusCode::CREATED)
    };
    let (first, second) = (again(), again());
    assert_eq!(first["attachments"][0]["name"], "again.txt", "{first}");
    assert_eq!(first["attachments"], second["attachments"]);
    assert_eq!(first["queuedItem"]["id"], second["queuedItem"]["id"]);
    assert_eq!(second["session"]["queue"].as_array().unwrap().len(), 1);

    expect(
        http.patch(&api)
            .bearer_auth(TOKEN)
            .json(&json!({"attached":false}))
            .send()
            .unwrap(),
        StatusCode::OK,
    );
    // The routing fields follow the file, crossing several parser chunks.
    let form = Form::new()
        .part(
            "file",
            Part::bytes(vec![42; 256 << 10]).file_name("sent.bin"),
        )
        .text("sessionId", id.to_owned())
        .text("autoAttach", " FaLSe ")
        .text("notify", "  OFF ");
    let sent = expect(
        http.post(format!("{base}/agent/send"))
            .bearer_auth(TOKEN)
            .multipart(form)
            .send()
            .unwrap(),
        StatusCode::CREATED,
    );
    assert_eq!(sent["session"]["attached"], false, "{sent}");
    assert_eq!(sent["attachments"][0]["size"], 256 << 10);
    assert!(
        sent["attachments"][0]["id"]
            .as_str()
            .unwrap()
            .starts_with("fo:")
    );
    assert!(owner.logged("timeline.append", |e| {
        e["payload"]["notify"] == false && e["payload"]["item"]["id"] == sent["item"]["id"]
    }));
    assert!(!gateway.dir.join("media").exists());

    let doc = documents(&gateway, &owner, &repo, id);

    // A bare shell pane has no session, but still takes files from another host.
    let pane = owner.cli(None, &["new", "--cmd", "exec /bin/cat"]);
    let pane_upload = |key: &str, name: &'static str| {
        http.post(format!("{base}/panes/{key}/attachments"))
            .bearer_auth(TOKEN)
            .multipart(Form::new().part("files", Part::bytes(b"\x89PNG".to_vec()).file_name(name)))
            .send()
            .unwrap()
    };
    let body = expect(pane_upload(&pane, "../a b.png"), StatusCode::CREATED);
    let local = Path::new(body["localPaths"][0].as_str().unwrap());
    assert!(local.is_absolute() && local.to_str().unwrap().ends_with("_a b.png"));
    let pane_id = pane.split_once(':').unwrap().1;
    let dir = owner
        .dir
        .canonicalize()
        .unwrap()
        .join("media/panes")
        .join(pane_id);
    assert!(local.canonicalize().unwrap().starts_with(&dir));
    assert_eq!(fs::read(local).unwrap(), b"\x89PNG");
    assert!(!gateway.dir.join("media").exists());
    let missing = format!("{}:p-missing", owner.id);
    assert_eq!(
        expect(pane_upload(&missing, "a.png"), StatusCode::NOT_FOUND)["error"]["message"],
        "pane not found"
    );
    assert_eq!(
        http.post(format!("{base}/panes/{pane}/attachments"))
            .multipart(Form::new().part("files", Part::bytes(vec![1]).file_name("a")))
            .send()
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    owner.cli(None, &["kill", &pane]);
    eventually("files gone with the shell", || !dir.exists());
    let stored = || {
        let url = format!("{media}?token={TOKEN}");
        http.get(url).send().unwrap().status()
    };
    assert_eq!(stored(), StatusCode::OK);
    let agent = session["session"]["paneId"].as_str().unwrap();
    owner.cli(None, &["kill", agent]);
    eventually("files gone with the agent", || {
        fs::read_dir(owner.dir.join("media/inbox")).unwrap().count() == 0
    });
    eventually("rows gone too", || {
        !owner.exists("SELECT 1 FROM media WHERE session_id=?", id)
    });
    assert_eq!(stored(), StatusCode::NOT_FOUND);
    owner.stop(false);
    assert_eq!(
        expect(upload(1), StatusCode::SERVICE_UNAVAILABLE)["error"]["code"],
        "machine_offline"
    );
    assert_eq!(
        expect(get(&doc), StatusCode::SERVICE_UNAVAILABLE)["error"]["code"],
        "machine_offline"
    );
    assert!(!gateway.dir.join("media").exists());
    assert!(!gateway.exists("SELECT 1 FROM media WHERE session_id=?", id));
    gateway.stop(false);
}
