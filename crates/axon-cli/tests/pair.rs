use std::{fs, process::Command};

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
    assert!(pair("", &["--url", "https://sample.example"], false).contains("auth_token"));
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
        "siligo://pair?url=https%3A%2F%2Fhost.example&token=test-secret&name=host"
    );
}

#[test]
fn pairing_uses_config_or_overrides_without_contacting_daemon() {
    let config = "node_id='host'\nauth_token='test-secret&+'\npublic_url='https://one.example/'";
    assert_eq!(
        pair(config, &[], true),
        "siligo://pair?url=https%3A%2F%2Fone.example&token=test-secret%26%2B&name=host"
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
            "uri": "siligo://pair?url=https%3A%2F%2Ftwo.example%3A7420&token=test-secret%26%2B&name=Two+%26+me",
        })
    );
}
