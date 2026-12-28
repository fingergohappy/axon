use super::*;
use axon_proto::config::NodeConfig;
use axum::http::StatusCode;
use serde_json::{Value, json};
use std::os::unix::fs::{PermissionsExt, symlink};

/// A workspace. The second path in the folder is outside of it.
struct Fixture {
    _folder: tempfile::TempDir,
    root: PathBuf,
    outside: PathBuf,
    scope: Scope,
}

fn fixture() -> Fixture {
    // Temporary folders are hidden by default.
    let folder = tempfile::Builder::new().prefix("axon").tempdir().unwrap();
    let base = folder.path().canonicalize().unwrap();
    let [root, outside] = ["work", "other"].map(|name| base.join(name));
    for path in [&root, &outside] {
        std::fs::create_dir(path).unwrap();
    }
    let scope = Scope {
        roots: vec![root.clone()],
        is_chosen: true,
        closed: Vec::new(),
        read_only: Vec::new(),
    };
    Fixture {
        _folder: folder,
        root,
        outside,
        scope,
    }
}

fn put(scope: &Scope, path: &str, text: &[u8]) -> Result<Outcome> {
    overwrite(scope, path, None, &sha256_hex(text), text)
}

impl Fixture {
    fn write(&self, name: &str, text: impl AsRef<[u8]>) -> PathBuf {
        let path = self.root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        path
    }

    fn at(&self, name: &str) -> String {
        format!("{}/{name}", self.root.display())
    }

    fn read(&self, name: &str) -> (StatusCode, Value) {
        done(read(&self.scope, &self.at(name), 0, None, None))
    }

    fn patch(&self, name: &str, base: &str, new: &str, edits: Value) -> (StatusCode, Value) {
        let patch = json!({
            "path": self.at(name),
            "baseSha256": if base.is_empty() { String::new() } else { sha256_hex(base) },
            "edits": edits,
            "sha256": sha256_hex(new),
        });
        let patch = serde_json::from_value(patch).unwrap();
        done(edit(&self.scope, patch).and_then(|o| answer("n".into(), o)))
    }

    /// All of it in one edit.
    fn change(&self, name: &str, old: &str, new: &str) -> (StatusCode, Value) {
        let edits = json!([{"offset": 0, "length": old.len(), "text": new}]);
        self.patch(name, old, new, edits)
    }

    fn overwrite(&self, name: &str, text: &[u8]) -> (StatusCode, Value) {
        let outcome = put(&self.scope, &self.at(name), text);
        done(outcome.and_then(|o| answer("n".into(), o)))
    }

    /// Everything, so that no draft stays unnoticed.
    fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(&self.root)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }
}

fn body(response: Response) -> Vec<u8> {
    let body = to_bytes(response.into_body(), usize::MAX);
    futures_util::FutureExt::now_or_never(body)
        .unwrap()
        .unwrap()
        .into()
}

/// As the client gets it.
fn done(result: Result<Response>) -> (StatusCode, Value) {
    let response = result.unwrap_or_else(crate::rest::failure);
    let status = response.status();
    let body = body(response);
    let json = serde_json::from_slice(&body);
    (
        status,
        json.unwrap_or_else(|_| String::from_utf8_lossy(&body).into()),
    )
}

fn assert_refused((status, body): (StatusCode, Value), expected: u16, code: &str) {
    assert_eq!(
        (status.as_u16(), &body["error"]["code"]),
        (expected, &json!(code)),
        "{body}"
    );
}

#[test]
fn parts_join_to_the_same_bytes() {
    let f = fixture();
    let text = format!(
        "\u{feff}# 标题\r\n{}\r\nlf\ncr\r{}",
        "长行 ".repeat(3000),
        "没有换行结尾"
    );
    let path = f.write("a.md", &text);
    let path = path.to_str().unwrap();
    let hash = sha256_hex(&text);
    // 1000 bytes end within a character.
    for limit in [1000, 4096, 1 << 30] {
        let mut joined = Vec::new();
        let mut known = None;
        while joined.len() < text.len() {
            let offset = joined.len() as u64;
            let part = read(&f.scope, path, offset, Some(limit), known.as_deref()).unwrap();
            assert_eq!(part.status(), 200);
            assert_eq!(part.headers()[SHA256], hash);
            assert_eq!(part.headers()[SIZE], text.len().to_string());
            assert_eq!(part.headers()[OFFSET], offset.to_string());
            known = Some(hash.clone());
            joined.extend(body(part));
        }
        assert_eq!(joined, text.as_bytes());
    }
    assert_eq!(
        body(read(&f.scope, path, 0, None, None).unwrap()),
        text.as_bytes()
    );
    let end = read(&f.scope, path, text.len() as u64, None, None).unwrap();
    assert!(body(end).is_empty());

    // It changes between two parts.
    f.write("a.md", "new");
    let refused = done(read(&f.scope, path, 1000, Some(1000), Some(&hash)));
    assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex("new"));
    assert_refused(refused, 409, "conflict");
    for (offset, limit, known) in [(4, None, None), (0, Some(0), None), (0, None, Some("x"))] {
        assert_refused(
            done(read(&f.scope, path, offset, limit, known)),
            400,
            "bad_request",
        );
    }
    f.write("empty", "");
    assert_eq!(f.read("empty"), (StatusCode::OK, json!("")));
}

#[test]
fn edits_give_exactly_the_new_text() {
    let f = fixture();
    let old = "\u{feff}一二三\r\nfour\r\nfive";
    let new = "\u{feff}〇一3三\r\nfour\r\nfive\r\n六";
    let path = f.write("a.md", old);
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o640)).unwrap();
    let edits = json!([
        {"offset": 3, "length": 0, "text": "〇"},
        {"offset": 6, "length": 3, "text": "3"},
        {"offset": old.len(), "length": 0, "text": "\r\n六"},
    ]);
    let (status, written) = f.patch("a.md", old, new, edits.clone());
    assert_eq!(status, 200, "{written}");
    assert_eq!(std::fs::read(&path).unwrap(), new.as_bytes());
    assert_eq!(written["sha256"], sha256_hex(new));
    assert_eq!(written["size"], new.len());
    assert_eq!(written["path"], path.to_str().unwrap());
    assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o640);
    // Once more, as after an answer that got lost.
    let inode = path.metadata().unwrap().ino();
    assert_eq!(f.patch("a.md", old, new, edits), (status, written));
    assert_eq!(path.metadata().unwrap().ino(), inode);

    let refused = f.change("a.md", old, "x");
    assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex(new));
    assert_refused(refused, 409, "conflict");
    // The edits do not lead to the text that the client expects.
    let edits = json!([{"offset": 0, "length": 0, "text": "y"}]);
    assert_refused(f.patch("a.md", new, "x", edits), 422, "hash_mismatch");
    // Half a character is left.
    let half = [&new.as_bytes()[..4], &new.as_bytes()[5..]].concat();
    let patch = Patch {
        path: f.at("a.md"),
        base_sha256: sha256_hex(new),
        edits: serde_json::from_value(json!([{"offset": 4, "length": 1, "text": ""}])).unwrap(),
        sha256: sha256_hex(half),
    };
    let refused = done(edit(&f.scope, patch).and_then(|o| answer("n".into(), o)));
    assert_refused(refused, 415, "not_text");
    for edits in [
        json!([{"offset": 9, "length": 3, "text": ""}, {"offset": 3, "length": 3, "text": ""}]),
        json!([{"offset": 3, "length": 6, "text": ""}, {"offset": 6, "length": 3, "text": ""}]),
        json!([{"offset": 3, "length": 0, "text": "a"}, {"offset": 3, "length": 0, "text": "b"}]),
        json!([{"offset": 3, "length": 1000, "text": ""}]),
        json!([{"offset": 1000, "length": 0, "text": ""}]),
        json!([{"offset": 1, "length": u64::MAX, "text": ""}]),
    ] {
        assert_refused(f.patch("a.md", new, "x", edits), 400, "invalid_edits");
    }
    assert_eq!(std::fs::read(&path).unwrap(), new.as_bytes());
    assert_eq!(f.names(), ["a.md"]);
}

#[test]
fn new_files_do_not_replace_others() {
    let f = fixture();
    assert_eq!(f.change("new.md", "", "一").0, 200);
    assert_eq!(
        std::fs::read_to_string(f.root.join("new.md")).unwrap(),
        "一"
    );
    // With the permissions that any program would give it.
    let other = f.write("other", "");
    let mode = |name: &Path| name.metadata().unwrap().mode();
    assert_eq!(mode(&f.root.join("new.md")), mode(&other));

    let refused = f.change("new.md", "", "two");
    assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex("一"));
    assert_refused(refused, 409, "conflict");
    let refused = f.change("gone.md", "old", "new");
    assert_eq!(refused.1["error"]["details"]["sha256"], "");
    assert_refused(refused, 409, "conflict");
    assert_refused(f.change("none/a.md", "", "x"), 404, "folder_not_found");
    assert_refused(f.change("other/a.md", "", "x"), 415, "not_a_folder");
    assert_eq!(f.names(), ["new.md", "other"]);
}

#[test]
fn overwriting_does_not_ask_what_was_there() {
    let f = fixture();
    assert_eq!(f.overwrite("a.md", b"one").0, 200);
    let path = f.root.join("a.md");
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
    for theirs in [&b"theirs"[..], b"\xff", &vec![b'x'; MAX_SIZE as usize + 1]] {
        std::fs::write(&path, theirs).unwrap();
        assert_eq!(f.overwrite("a.md", "二\r\n".as_bytes()).0, 200);
        assert_eq!(std::fs::read(&path).unwrap(), "二\r\n".as_bytes());
    }
    assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o600);
    assert_refused(f.overwrite("a.md", b"\xff"), 415, "not_text");
    let wrong = overwrite(
        &f.scope,
        &f.at("a.md"),
        Some(&sha256_hex("x")),
        &sha256_hex("y"),
        b"y",
    );
    assert_refused(done(Err(wrong.err().unwrap())), 422, "hash_mismatch");
    assert_eq!(std::fs::read(&path).unwrap(), "二\r\n".as_bytes());
    assert_eq!(f.names(), ["a.md"]);
}

#[test]
fn nothing_but_plain_text_files_in_the_workspace() {
    let f = fixture();
    f.write("real.md", "x");
    f.write("folder/a.md", "x");
    f.write("latin.txt", b"caf\xe9");
    std::fs::write(f.outside.join("a.md"), "x").unwrap();
    symlink("real.md", f.root.join("link.md")).unwrap();
    symlink("gone.md", f.root.join("dangling.md")).unwrap();
    symlink(&f.outside, f.root.join("escape")).unwrap();
    symlink("folder", f.root.join("near")).unwrap();
    let status = std::process::Command::new("mkfifo")
        .arg(f.root.join("pipe"))
        .status();
    assert!(status.unwrap().success());
    let _socket = std::os::unix::net::UnixListener::bind(f.root.join("socket")).unwrap();
    for (name, status, code) in [
        ("link.md", 403, "symbolic_link"),
        ("dangling.md", 403, "symbolic_link"),
        ("escape/a.md", 403, "symbolic_link"),
        ("near/a.md", 403, "symbolic_link"),
        ("folder", 415, "not_a_file"),
        ("", 415, "not_a_file"),
        ("pipe", 415, "not_a_file"),
        ("socket", 415, "not_a_file"),
        ("latin.txt", 415, "not_text"),
        ("../other/a.md", 400, "bad_request"),
        ("folder/../real.md", 400, "bad_request"),
        ("a\n.md", 400, "bad_request"),
    ] {
        assert_refused(f.read(name), status, code);
        if name != "latin.txt" {
            assert_refused(f.change(name, "x", "y"), status, code);
            assert_refused(f.overwrite(name, b"y"), status, code);
        }
    }
    assert_refused(f.read("none.md"), 404, "file_not_found");
    assert_refused(f.read("none/a.md"), 404, "folder_not_found");
    let latin = Patch {
        path: f.at("latin.txt"),
        base_sha256: sha256_hex(b"caf\xe9"),
        edits: Vec::new(),
        sha256: sha256_hex("x"),
    };
    assert_refused(
        done(Err(edit(&f.scope, latin).err().unwrap())),
        415,
        "not_text",
    );
    let outside = f.outside.join("a.md");
    let outside = outside.to_str().unwrap();
    for path in [outside, "/etc/passwd"] {
        let refused = done(read(&f.scope, path, 0, None, None));
        assert_refused(refused, 403, "outside_workspace");
        let refused = put(&f.scope, path, b"y").err().unwrap();
        assert_refused(done(Err(refused)), 403, "outside_workspace");
    }
    for path in ["", "real.md", "~x/a.md"] {
        assert_refused(
            done(read(&f.scope, path, 0, None, None)),
            400,
            "bad_request",
        );
    }
    assert_eq!(std::fs::read(outside).unwrap(), b"x");
    assert_eq!(std::fs::read(f.root.join("real.md")).unwrap(), b"x");
    assert!(f.root.join("link.md").is_symlink());
}

#[test]
fn hidden_files_are_read_but_not_written() {
    let f = fixture();
    for name in [".env", ".config/a.md", "a/.b/c.md"] {
        f.write(name, "x");
        assert_eq!(f.read(name), (StatusCode::OK, json!("x")));
        assert_refused(f.change(name, "x", "y"), 403, "hidden_path");
        assert_refused(f.overwrite(name, b"y"), 403, "hidden_path");
        assert_eq!(std::fs::read(f.root.join(name)).unwrap(), b"x");
    }
    assert_refused(f.overwrite(".new", b"y"), 403, "hidden_path");
    assert_refused(f.overwrite("\u{200c}.ssh/a", b"y"), 403, "hidden_path");
    assert_eq!(f.names(), [".config", ".env", "a"]);
}

#[test]
fn what_cannot_be_kept_is_not_replaced() {
    let f = fixture();
    let path = f.write("a.md", "x");
    std::fs::hard_link(&path, f.root.join("b.md")).unwrap();
    assert_refused(f.change("a.md", "x", "y"), 403, "file_not_writable");
    assert_refused(f.overwrite("a.md", b"y"), 403, "file_not_writable");
    std::fs::remove_file(f.root.join("b.md")).unwrap();
    // Root may do everything.
    // SAFETY: it only returns a number.
    if unsafe { libc::geteuid() } != 0 {
        let mode = |path: &Path, mode| {
            std::fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
        };
        mode(&path, 0o444);
        assert_refused(f.change("a.md", "x", "y"), 403, "file_not_writable");
        assert_refused(f.overwrite("a.md", b"y"), 403, "file_not_writable");
        mode(&path, 0o000);
        assert_refused(f.read("a.md"), 403, "file_not_readable");
        mode(&path, 0o644);
        mode(&f.root, 0o555);
        let refused = [f.change("a.md", "x", "y"), f.change("new.md", "", "y")];
        mode(&f.root, 0o755);
        for refused in refused {
            assert_refused(refused, 403, "file_not_writable");
        }
    }
    assert_eq!(std::fs::read(&path).unwrap(), b"x");
    assert_eq!(f.names(), ["a.md"]);
}

#[test]
fn size_is_limited() {
    let f = fixture();
    let whole = "a".repeat(MAX_SIZE as usize);
    f.write("a.txt", &whole);
    assert_eq!(f.read("a.txt").0, 200);
    let edits = json!([{"offset": 0, "length": 0, "text": "b"}]);
    let refused = f.patch("a.txt", &whole, &format!("b{whole}"), edits);
    assert_refused(refused, 413, "payload_too_large");
    f.write("a.txt", format!("{whole}b"));
    assert_refused(f.read("a.txt"), 413, "payload_too_large");
    assert_refused(f.change("a.txt", "x", "y"), 413, "payload_too_large");
}

#[test]
fn of_many_writers_one_wins_each_round() {
    let f = fixture();
    let path = f.write("a.md", "0");
    for round in 0..20 {
        let known = std::fs::read_to_string(&path).unwrap();
        let results: Vec<_> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..8)
                .map(|n| {
                    let (f, known) = (&f, &known);
                    scope.spawn(move || {
                        let text = format!("{round}/{n} ").repeat(2000);
                        (f.change("a.md", known, &text).0, text)
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let won: Vec<_> = results.iter().filter(|(code, _)| *code == 200).collect();
        assert_eq!(won.len(), 1);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), won[0].1);
    }
    assert_eq!(f.names(), ["a.md"]);
}

#[test]
fn lists_folders_first_and_only_text() {
    let f = fixture();
    for name in [
        "b.MD", "A.txt", "Makefile", "x.png", "x.rs", ".env", "z/a.md", ".git/a",
    ] {
        f.write(name, "x");
    }
    f.write("program", b"\x7fELF\0\0");
    f.write("latin", b"caf\xe9 au lait");
    f.write("long", "中".repeat(1000));
    symlink("A.txt", f.root.join("link.txt")).unwrap();
    let names = |hidden, limits| {
        let list = list("n".into(), &f.scope, &f.at(""), hidden, limits).unwrap();
        let names: Vec<_> = list.entries.into_iter().map(|e| e.name).collect();
        (names, list.truncated)
    };
    let plain = ["z", "A.txt", "b.MD", "long", "Makefile"].map(String::from);
    assert_eq!(names(false, far()), (plain.to_vec(), false));
    let hidden = [".git", "z", ".env", "A.txt", "b.MD", "long", "Makefile"].map(String::from);
    assert_eq!(names(true, far()), (hidden.to_vec(), false));
    // There was no time to look into those without an extension.
    let known = ["z", "A.txt", "b.MD"].map(String::from);
    assert_eq!(
        names(false, late(Duration::from_secs(1))),
        (known.to_vec(), true)
    );

    let list_of = |path: &str| {
        done(list("n".into(), &f.scope, path, false, far()).map(|l| Json(l).into_response()))
    };
    let (_, top) = list_of("");
    assert_eq!(top["path"], f.root.to_str().unwrap());
    assert_eq!(top["entries"][0]["type"], "folder");
    assert_eq!(top["entries"][0].get("size"), None);
    assert_eq!(top["entries"][1]["type"], "file");
    assert_eq!(top["entries"][1]["size"], 1);
    assert_eq!(top["entries"][1]["path"], f.at("A.txt"));
    // As the answer to a write has it.
    let modified = f.root.join("A.txt").metadata().unwrap().modified().unwrap();
    assert_eq!(top["entries"][1]["modifiedAt"], time(modified));
    assert_refused(list_of(&f.at("none")), 404, "folder_not_found");
    assert_refused(list_of(&f.at("A.txt")), 415, "not_a_folder");
    assert_refused(
        list_of(f.outside.to_str().unwrap()),
        403,
        "outside_workspace",
    );

    for n in 0..=MAX_LISTED {
        f.write(&format!("z/{n:04}.txt"), "");
    }
    let many = list("n".into(), &f.scope, &f.at("z"), false, far()).unwrap();
    assert!(many.truncated);
    assert_eq!(many.entries.len(), MAX_LISTED);
    assert_eq!(many.entries[0].name, "0000.txt");
}

fn far() -> Limits {
    Limits::from(Instant::now() + Duration::from_secs(60))
}

/// It began so long ago.
fn late(by: Duration) -> Limits {
    Limits::from(Instant::now() - by)
}

#[test]
fn a_huge_folder_ends_the_search() {
    let f = fixture();
    f.write("a.md", "x");
    let list = list(
        "n".into(),
        &f.scope,
        &f.at(""),
        false,
        late(Duration::from_secs(5)),
    )
    .unwrap();
    assert!(list.entries.is_empty() && list.truncated);
}

/// Those without an extension have to show first that they are texts.
#[test]
fn programs_take_no_place_of_a_text() {
    let f = fixture();
    for n in 0..MAX_LISTED + 5 {
        f.write(&format!("bin/{n:04}"), b"\x7fELF\0");
    }
    f.write("bin/z.md", "x");
    let list = |hidden| list("n".into(), &f.scope, &f.at("bin"), hidden, far()).unwrap();
    let found = list(false);
    let names: Vec<_> = found.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!((names, found.truncated), (vec!["z.md"], false));

    let f = fixture();
    for name in [".bashrc", ".gitignore", "notes.", ".env", ".x.png", ".a.md"] {
        f.write(name, "x");
    }
    f.write(".DS_Store", b"\0\0\0\x01Bud1");
    let list = super::list("n".into(), &f.scope, &f.at(""), true, far()).unwrap();
    let names: Vec<_> = list.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, [".a.md", ".bashrc", ".env", ".gitignore", "notes."]);
}

#[test]
fn a_folder_without_the_right_to_search_it_says_so() {
    // Root may do everything.
    // SAFETY: it only returns a number.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let f = fixture();
    f.write("folder/sub/a.md", "x");
    f.write("folder/a.md", "x");
    let folder = f.root.join("folder");
    let mode = |path: &Path, mode| {
        std::fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
    };
    let list_of = |path: &str| {
        done(list("n".into(), &f.scope, path, false, far()).map(|l| Json(l).into_response()))
    };
    for rights in [0o444, 0o000] {
        mode(&folder, rights);
        let refused = [
            list_of(&f.at("folder")),
            f.read("folder/a.md"),
            f.read("folder/sub/a.md"),
            f.change("folder/a.md", "x", "y"),
        ];
        mode(&folder, 0o755);
        for refused in refused {
            assert_refused(refused, 403, "file_not_readable");
        }
    }
    // Also if there is nothing in it that would have to be looked at.
    std::fs::create_dir(f.root.join("empty")).unwrap();
    f.write("programs/make", "x");
    for name in ["empty", "programs"] {
        mode(&f.root.join(name), 0o444);
        let refused = list_of(&f.at(name));
        mode(&f.root.join(name), 0o755);
        assert_refused(refused, 403, "file_not_readable");
    }
    mode(&f.root, 0o000);
    let refused = [f.read("a.md"), list_of("")];
    mode(&f.root, 0o755);
    for refused in refused {
        assert_refused(refused, 403, "file_not_readable");
    }
    let mut f = f;
    f.scope.roots = vec![f.root.join("gone")];
    f.root = f.root.join("gone");
    assert_refused(f.read("a.md"), 404, "folder_not_found");
}

/// A workspace that the user has chosen can be in a hidden folder.
#[test]
fn hidden_is_meant_within_the_workspace() {
    let mut f = fixture();
    f.root = f.root.join(".notes/vault");
    std::fs::create_dir_all(&f.root).unwrap();
    f.scope.roots = vec![f.root.clone()];
    assert_eq!(f.change("a.md", "", "x").0, 200);
    assert_eq!(f.overwrite("a.md", b"y").0, 200);
    assert_refused(f.overwrite(".obsidian/a.md", b"y"), 403, "hidden_path");
}

#[test]
fn keys_and_the_state_of_axon_are_closed() {
    let mut f = fixture();
    for name in [
        "keys/id",
        "state/axon.db",
        "state/media/a.md",
        "config.toml",
        "lib/a.md",
    ] {
        f.write(name, "x");
    }
    f.scope.closed = ["keys", "state", "config.toml", "gone"]
        .map(|n| f.root.join(n))
        .into();
    f.scope.read_only = vec![f.root.join("lib")];
    for name in [
        "keys/id",
        "state/axon.db",
        "state/media/a.md",
        "config.toml",
    ] {
        assert_refused(f.read(name), 403, "protected_path");
        assert_refused(f.change(name, "x", "y"), 403, "protected_path");
        assert_refused(f.overwrite(name, b"y"), 403, "protected_path");
    }
    assert_refused(f.overwrite("keys/new", b"y"), 403, "protected_path");
    let list_of = |path: &str| {
        done(list("n".into(), &f.scope, path, false, far()).map(|l| Json(l).into_response()))
    };
    assert_refused(list_of(&f.at("state/media")), 403, "protected_path");
    assert_eq!(f.read("lib/a.md").0, 200);
    assert_refused(f.overwrite("lib/a.md", b"y"), 403, "protected_path");
    assert_refused(f.change("lib/b.md", "", "y"), 403, "protected_path");
    // By another name for the same folder.
    std::fs::rename(f.root.join("keys"), f.root.join("other")).unwrap();
    symlink("other", f.root.join("keys")).unwrap();
    assert_refused(f.read("other/id"), 403, "protected_path");
    // The workspace itself is open, whatever else is in it.
    f.scope.closed = vec![f.root.clone(), f.root.join("config.toml")];
    assert_eq!(f.read("lib/a.md").0, 200);
    assert_refused(f.read("config.toml"), 403, "protected_path");
}

#[test]
fn the_daemon_closes_what_its_configuration_names() {
    let config = NodeConfig {
        db_path: "/state/axon.db".into(),
        tls_key: "/keys/tls.pem".into(),
        // As it is read, with the home directory and without the spaces.
        apns_key_path: " ~/keys/a.p8 ".into(),
        ..Default::default()
    };
    let scope = Scope::new(&config).unwrap();
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let is_closed = |path: &Path| scope.closed.iter().any(|p| p == path);
    for name in [".ssh", ".gnupg", ".config/axon", ".local/state/axon"] {
        assert!(is_closed(&home.join(name)), "{name}");
    }
    for path in [
        "/state",
        "/state/axon.db-wal",
        "/state/file-writes",
        "/keys/tls.pem",
    ] {
        assert!(is_closed(Path::new(path)), "{path}");
    }
    assert!(is_closed(&home.join("keys/a.p8")));
    let config = NodeConfig {
        tls_key: "~/keys/tls.pem".into(),
        ..config
    };
    let scope = Scope::new(&config).unwrap();
    assert!(scope.closed.contains(&home.join("keys/tls.pem")));
    let library = scope.read_only.contains(&home.join("Library"));
    assert_eq!(library, cfg!(target_os = "macos"));
}

/// What is closed cannot be made either, and nothing is open because of an error.
#[test]
fn what_is_closed_but_not_found_stays_closed() {
    let mut f = fixture();
    f.write("a.md", "x");
    f.scope.closed = vec![f.root.join("peers.toml"), f.root.join("none/key.pem")];
    assert_refused(f.overwrite("peers.toml", b"x"), 403, "protected_path");
    assert_refused(f.change("PEERS.toml", "", "x"), 403, "protected_path");
    assert_eq!(f.names(), ["a.md"]);
    assert_eq!(f.overwrite("a.md", b"y").0, 200);
    // SAFETY: it only returns a number.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let locked = f.root.join("locked");
    f.write("locked/key.pem", "x");
    f.scope.closed = vec![locked.join("key.pem")];
    std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o000)).unwrap();
    let found = (f.read("a.md"), f.overwrite("a.md", b"z"));
    std::fs::set_permissions(&locked, PermissionsExt::from_mode(0o700)).unwrap();
    assert_refused(found.0, 403, "protected_path");
    assert_refused(found.1, 403, "protected_path");
}

/// A link that takes the place of a workspace opens no folder that is closed.
#[test]
fn a_closed_folder_is_a_workspace_only_by_its_own_name() {
    let mut f = fixture();
    std::fs::write(f.outside.join("id"), "x").unwrap();
    let link = f.root.join("link");
    symlink(&f.outside, &link).unwrap();
    f.scope.closed = vec![f.outside.clone()];
    f.scope.roots = vec![link.clone()];
    for path in [&link, &f.outside] {
        let path = path.join("id");
        let refused = done(read(&f.scope, path.to_str().unwrap(), 0, None, None));
        assert_refused(refused, 403, "protected_path");
    }
    // That is what the user has chosen.
    f.scope.roots = vec![f.outside.clone()];
    let path = f.outside.join("id");
    let open = done(read(&f.scope, path.to_str().unwrap(), 0, None, None));
    assert_eq!(open.0, 200);
    // And not the home directory, which nobody has written down.
    f.scope.is_chosen = false;
    let refused = done(read(&f.scope, path.to_str().unwrap(), 0, None, None));
    assert_refused(refused, 403, "protected_path");
}

/// The text is there already, but the request was never right.
#[test]
fn a_wrong_request_is_not_taken_for_a_second_one() {
    let f = fixture();
    let path = f.write("a.md", "new");
    let edits = json!([{"offset": 0, "length": 3, "text": "new"}]);
    assert_eq!(f.patch("a.md", "old", "new", edits.clone()).0, 200);
    for wrong in [
        json!([{"offset": 2, "length": 1, "text": "w"}, {"offset": 0, "length": 1, "text": "n"}]),
        json!([{"offset": 9, "length": 0, "text": "new"}]),
        json!([{"offset": 0, "length": 0, "text": "more than there is"}]),
        json!([{"offset": 0, "length": u64::MAX, "text": "new"}]),
    ] {
        assert_refused(f.patch("a.md", "old", "new", wrong), 400, "invalid_edits");
    }
    // The base is there too, so the edits can be tried.
    let other = json!([{"offset": 0, "length": 3, "text": "abc"}]);
    assert_refused(f.patch("a.md", "new", "new", other), 422, "hash_mismatch");
    assert_eq!(f.patch("a.md", "new", "new", edits.clone()).0, 200);
    std::fs::hard_link(&path, f.root.join("b.md")).unwrap();
    let refused = f.patch("a.md", "old", "new", edits.clone());
    assert_refused(refused, 403, "file_not_writable");
    std::fs::remove_file(f.root.join("b.md")).unwrap();
    // SAFETY: it only returns a number.
    if unsafe { libc::geteuid() } != 0 {
        std::fs::set_permissions(&path, PermissionsExt::from_mode(0o444)).unwrap();
        let refused = f.patch("a.md", "old", "new", edits);
        assert_refused(refused, 403, "file_not_writable");
        std::fs::set_permissions(&path, PermissionsExt::from_mode(0o644)).unwrap();
    }
    f.write("latin.txt", b"caf\xe9");
    let patch = Patch {
        path: f.at("latin.txt"),
        base_sha256: sha256_hex("old"),
        edits: Vec::new(),
        sha256: sha256_hex(b"caf\xe9"),
    };
    let refused = done(Err(edit(&f.scope, patch).err().unwrap()));
    assert_refused(refused, 415, "not_text");
}

/// The texts of a patch can be much larger than what may come of it.
#[test]
fn a_result_that_is_too_large_is_not_even_made() {
    let edit = |offset| Edit {
        offset,
        length: 0,
        text: "x".repeat(MAX_SIZE as usize / 2),
    };
    let patch = Patch {
        path: String::new(),
        base_sha256: String::new(),
        edits: (0..3).map(edit).collect(),
        // The size is looked at first.
        sha256: String::new(),
    };
    assert_eq!(
        apply(b"abc", &patch).unwrap_err().to_string(),
        too_large().to_string()
    );
}

#[test]
fn a_plus_is_a_plus() {
    let pairs: Vec<_> = pairs("path=/c++/a+b%20c%2Bd.md&sha256=").collect();
    let expected = [("path", "/c++/a+b c+d.md"), ("sha256", "")];
    assert_eq!(pairs, expected.map(|(k, v)| (k.to_owned(), v.to_owned())));
}

/// macOS ignores case, and how an accent is written.
#[test]
#[cfg(target_os = "macos")]
fn a_workspace_can_be_spelled_in_another_way() {
    let mut f = fixture();
    let root = f.root.join("Caf\u{e9} Notes");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("a.md"), "x").unwrap();
    f.scope.roots = vec![root.clone()];
    for name in ["cafe\u{301} notes", "CAF\u{c9} NOTES", "Caf\u{e9} Notes"] {
        assert_eq!(f.read(&format!("{name}/a.md")).0, 200, "{name}");
        assert_eq!(f.overwrite(&format!("{name}/b.md"), b"y").0, 200, "{name}");
        assert_refused(f.read(&format!("{name}/../a.md")), 400, "bad_request");
    }
    assert_refused(f.read("a.md"), 403, "outside_workspace");
}

#[test]
fn a_link_to_the_workspace_is_outside_of_it() {
    let f = fixture();
    f.write("a.md", "x");
    symlink(&f.root, f.outside.join("link")).unwrap();
    // Also above it: the link can lead elsewhere a moment later.
    symlink(f.root.parent().unwrap(), f.outside.join("up")).unwrap();
    for path in ["link/a.md", "up/work/a.md"] {
        let path = f.outside.join(path);
        let refused = done(read(&f.scope, path.to_str().unwrap(), 0, None, None));
        assert_refused(refused, 403, "outside_workspace");
    }
}
