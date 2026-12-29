use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use std::{
    fs,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    process::Command,
};

fn pair(config: &str, args: &[&str], ok: bool) -> String {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.toml");
    fs::write(&path, config).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .env_clear()
        .env("HOME", home.path())
        .arg("--config")
        .arg(path)
        .arg("pair")
        .args(args)
        .output()
        .unwrap();
    assert_eq!(out.status.success(), ok, "{out:?}");
    assert!(!String::from_utf8_lossy(&out.stderr).contains("test-secret"));
    if ok {
        String::from_utf8(out.stdout).unwrap().trim().into()
    } else {
        assert!(out.stdout.is_empty());
        String::from_utf8(out.stderr).unwrap()
    }
}

#[test]
fn pairing_requires_explicit_public_url_and_auth_token() {
    assert!(pair("auth_token='test-secret'", &[], false).contains("public_url"));
    let error = pair("", &["--url", "https://sample.example"], false);
    assert!(error.contains("auth_token") && error.contains("config.toml"));
    assert!(error.contains("axon pair --address"), "{error}");
    // The daemon refuses this file, and pairing says what is missing, too.
    let error = pair("listen='192.0.2.1:7420'", &[], false);
    assert!(error.contains("axon pair --address"), "{error}");
    assert!(pair("auth_token='test-secret'", &["--url", "file:///tmp"], false).contains("--url"));
}

#[test]
fn empty_config_env_uses_default_file() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".config/axon");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("config.toml"),
        "node_id='host'\nauth_token='test-secret'\npublic_url='https://host.example'",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .env_clear()
        .env("HOME", home.path())
        .env("AXON_CONFIG", "")
        .arg("pair")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        String::from_utf8(out.stdout).unwrap().trim(),
        "nekox://pair?url=https%3A%2F%2Fhost.example&token=test-secret&name=host"
    );
}

#[test]
fn pairing_uses_config_or_overrides_without_contacting_daemon() {
    let config = "node_id='host'\nauth_token='test-secret&+'\npublic_url='https://one.example/'";
    assert_eq!(
        pair(config, &[], true),
        "nekox://pair?url=https%3A%2F%2Fone.example&token=test-secret%26%2B&name=host"
    );
    let json = pair(
        config,
        &[
            "--url",
            "https://two.example:7420",
            "--name",
            "  Two & me\t ",
            "--json",
        ],
        true,
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap(),
        serde_json::json!({
            "url": "https://two.example:7420",
            "name": "Two & me",
            "uri": "nekox://pair?url=https%3A%2F%2Ftwo.example%3A7420&token=test-secret%26%2B&name=Two+%26+me",
        })
    );
}

#[test]
fn a_listener_that_a_phone_reaches_needs_no_public_url() {
    let config = "node_id='h'\nauth_token='test-secret'\nlisten='host.example:7420'";
    assert_eq!(
        pair(config, &[], true),
        "nekox://pair?url=http%3A%2F%2Fhost.example%3A7420&token=test-secret&name=h"
    );
    // A certificate has a name, which nobody here knows.
    let tls = format!("{config}\ntls_cert='c'\ntls_key='k'");
    assert!(pair(&tls, &[], false).contains("certificate"));
}

#[test]
fn a_public_address_is_refused_and_nothing_saved() {
    let error = pair("", &["--address", "8.8.8.8"], false);
    assert!(error.contains("no LAN or Tailscale"), "{error}");
}

/// Runs `axon pair` in a terminal. The answers go in at once.
fn in_terminal(home: &Path, columns: u16, answers: &str) -> (bool, String) {
    let size = PtySize {
        rows: 50,
        cols: columns,
        ..Default::default()
    };
    let pty = native_pty_system().openpty(size).unwrap();
    let mut command = CommandBuilder::new(env!("CARGO_BIN_EXE_axon"));
    command.env_clear();
    command.env("HOME", home);
    command.arg("pair");
    let mut child = pty.slave.spawn_command(command).unwrap();
    drop(pty.slave);
    let mut reader = pty.master.try_clone_reader().unwrap();
    let mut writer = pty.master.take_writer().unwrap();
    writer.write_all(answers.as_bytes()).unwrap();
    let mut out = Vec::new();
    let mut part = [0; 4096];
    // Linux reports the end of a terminal as an error.
    while let Ok(count @ 1..) = reader.read(&mut part) {
        out.extend_from_slice(&part[..count]);
    }
    let ok = child.wait().unwrap().success();
    (ok, String::from_utf8_lossy(&out).replace("\r\n", "\n"))
}

#[test]
fn a_terminal_gets_a_token_and_the_qr_code_after_one_yes() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".config/axon");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.toml");
    let before = "# mine\nnode_id = 'h'\npublic_url = 'https://h.example'\n";
    fs::write(&path, before).unwrap();

    let (ok, out) = in_terminal(home.path(), 100, "n\n");
    assert!(!ok && out.contains("nothing has changed"), "{out}");
    assert_eq!(fs::read_to_string(&path).unwrap(), before);

    let (ok, out) = in_terminal(home.path(), 100, "y\n");
    assert!(ok, "{out}");
    let after = fs::read_to_string(&path).unwrap();
    let token = after.strip_prefix(before).unwrap();
    let token = token.trim().strip_prefix("auth_token = \"").unwrap();
    let token = token.strip_suffix('"').unwrap();
    assert_eq!(token.len(), 32);
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    let link = format!("nekox://pair?url=https%3A%2F%2Fh.example&token={token}&name=h");
    assert!(out.lines().any(|line| line == link), "{out}");
    assert!(out.contains('▀') && out.contains("listens on 127.0.0.1:7420 only"));

    // Nothing to ask any more, and no code that would break into pieces.
    let (ok, out) = in_terminal(home.path(), 30, "");
    assert!(
        ok && !out.contains('▀') && out.contains("make it wider"),
        "{out}"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), after);
}

#[test]
fn a_new_user_chooses_an_address_once() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(".config/axon/config.toml");
    let (ok, out) = in_terminal(home.path(), 200, "\n");
    if out.contains("no LAN or Tailscale address") {
        return;
    }
    assert!(!ok && out.contains("nothing has changed"), "{out}");
    assert!(!path.exists());

    // What is not in the list is asked again.
    let (ok, out) = in_terminal(home.path(), 200, "0\n1\n");
    assert!(ok, "{out}");
    let saved = fs::read_to_string(&path).unwrap();
    let value = |key: &str| {
        let line = saved.lines().find_map(|line| line.strip_prefix(key));
        line.unwrap().trim_matches([' ', '=', '"']).to_owned()
    };
    let listen = value("listen");
    assert!(!listen.starts_with("127.") && !listen.starts_with("0."));
    let url = format!("url=http%3A%2F%2F{}&", listen.replace(':', "%3A"));
    assert!(out.contains(&url) && out.contains(&value("auth_token")));
    assert!(out.contains("1  ") && out.contains("axon daemon"), "{out}");
}

fn configured(text: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".config/axon");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.toml");
    fs::write(&path, text).unwrap();
    (home, path)
}

const TLS: &str = "node_id='h'\nauth_token='test-secret'\ntls_cert='c'\ntls_key='k'\n";

#[test]
fn without_a_network_the_link_of_a_certificate_stays() {
    // TEST-NET-1, which no machine has.
    let text = format!("{TLS}listen='192.0.2.1:7420'\npublic_url='https://h.example:7420'\n");
    let link = "nekox://pair?url=https%3A%2F%2Fh.example%3A7420&token=test-secret&name=h";
    assert_eq!(pair(&text, &[], true), link);
    let (home, path) = configured(&text);
    let (ok, out) = in_terminal(home.path(), 100, "");
    assert!(ok && out.lines().any(|line| line == link), "{out}");
    assert_eq!(fs::read_to_string(&path).unwrap(), text);
}

#[test]
fn a_canceled_question_leaves_no_token_behind() {
    let text = "listen='192.0.2.1:7420'\n";
    let (home, path) = configured(text);
    let (ok, out) = in_terminal(home.path(), 200, "y\n\n");
    // Without any network there is no other address to choose.
    if out.contains("Number (Enter to cancel)") {
        assert!(!ok && out.contains("nothing has changed"), "{out}");
        assert_eq!(fs::read_to_string(&path).unwrap(), text);
    }
}

#[test]
fn a_machine_with_a_certificate_gets_no_link_without_encryption() {
    let (home, _) = configured("");
    let (_, out) = in_terminal(home.path(), 200, "\n");
    let line = out.lines().find_map(|line| line.strip_prefix("  1  "));
    let Some(ip) = line.and_then(|line| line.split_whitespace().next()) else {
        return;
    };
    let run = |text: &str| {
        let (home, path) = configured(text);
        let out = Command::new(env!("CARGO_BIN_EXE_axon"))
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .args(["pair", "--address", ip])
            .output()
            .unwrap();
        (out.status.success(), fs::read_to_string(path).unwrap())
    };
    for text in [
        TLS.to_owned(),
        format!("{TLS}listen='0.0.0.0:7420'\n"),
        format!("{TLS}listen='0.0.0.0:7420'\npublic_url='https://192.0.2.1:7420'\n"),
        format!("{TLS}listen='192.0.2.1:7420'\npublic_url='https://192.0.2.1:7420'\n"),
    ] {
        assert_eq!(run(&text), (false, text.clone()));
    }
    let name = "public_url='https://h.example:7420'\n";
    let (ok, saved) = run(&format!("{TLS}listen='192.0.2.1:7420'\n{name}"));
    let expected = format!("{TLS}listen=\"{ip}:7420\"\n{name}");
    assert_eq!((ok, saved), (true, expected));
}
