use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::Command,
};

fn setup(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
    cmd.env_clear()
        .env("HOME", root)
        .env("AXON_STATE_DIR", root.join("state"))
        .env("XDG_STATE_HOME", root.join("xdg"))
        .arg("setup");
    cmd
}
fn run(cmd: &mut Command) -> Vec<Value> {
    let result = cmd.output().unwrap();
    assert!(result.status.success(), "{result:?}");
    String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[test]
fn install_idempotent_and_uninstall_all() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let wrapper = root.join("state/axon-hook.sh");
    let reports = run(&mut setup(root));
    assert_eq!(reports.len(), 5);
    for name in ["agy", "claude", "codex", "pi", "opencode"] {
        let r = reports.iter().find(|r| r["provider"] == name).unwrap();
        if matches!(name, "agy" | "claude") {
            assert_eq!(r["action"], "created");
            assert!(Path::new(r["path"].as_str().unwrap()).starts_with(root));
        } else {
            assert_eq!(r["action"], "skipped");
            assert!(r["note"].as_str().unwrap().contains("M6"));
        }
    }
    assert_eq!(
        wrapper.metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert!(!root.join("xdg").exists());
    assert_eq!(
        run(&mut setup(root))
            .iter()
            .filter(|r| r["action"] == "unchanged")
            .count(),
        2
    );
    let reports = run(setup(root).arg("--uninstall"));
    assert_eq!(
        reports.iter().filter(|r| r["action"] == "removed").count(),
        2
    );
    for path in [".claude/settings.json", ".gemini/config/hooks.json"] {
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(root.join(path)).unwrap()).unwrap(),
            json!({})
        );
    }
    assert!(!wrapper.exists());
    run(setup(root).arg("--uninstall"));
    assert!(!wrapper.exists());
}

#[test]
fn custom_script_executes_quoted_path_and_survives_partial_uninstall() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let script = "~/hooks/a 'test' $PATH;echo unsafe";
    let hook = root.join(&script[2..]);
    let fake = root.join("axon");
    fs::write(&fake, "#!/bin/sh\nprintf '%s\\n' \"$@\"\n/bin/cat\n").unwrap();
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o700)).unwrap();
    let reports = run(setup(root).args(["--hook-script", script]));
    assert!(hook.exists());
    assert!(!root.join("state").exists());
    for r in reports.iter().filter(|r| r["action"] == "created") {
        let doc: Value =
            serde_json::from_slice(&fs::read(r["path"].as_str().unwrap()).unwrap()).unwrap();
        let name = r["provider"].as_str().unwrap();
        let handler = if name == "agy" {
            &doc["axon"]["Stop"][0]
        } else {
            &doc["hooks"]["Stop"][0]["hooks"][0]
        };
        let cmd = handler["command"].as_str().unwrap();
        let result = Command::new("/bin/sh")
            .env_clear()
            .env("HOME", root)
            .env("PATH", root)
            .args(["-c", &format!("echo '{{}}' | {cmd}")])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        assert_eq!(
            String::from_utf8(result.stdout).unwrap(),
            format!("hook\n--provider\n{name}\n{{}}\n")
        );
    }
    for name in ["agy", "claude"] {
        run(setup(root).args(["--provider", name, "--hook-script", script, "--uninstall"]));
        assert_eq!(hook.exists(), name == "agy");
    }
}

#[test]
fn state_fallback_and_unmanaged_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    for name in ["codex", "pi", "opencode"] {
        let result = setup(root).args(["--provider", name]).output().unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8(result.stderr).unwrap().contains("M6"));
    }
    assert_eq!(root.read_dir().unwrap().count(), 0);
    let mut cmd = setup(root);
    cmd.env_remove("AXON_STATE_DIR").args(["--provider", "agy"]);
    run(&mut cmd);
    let xdg = root.join("xdg/axon/axon-hook.sh");
    assert!(xdg.exists());
    fs::write(&xdg, "user script").unwrap();
    assert!(!cmd.output().unwrap().status.success());
    run(cmd.arg("--uninstall"));
    assert_eq!(fs::read_to_string(&xdg).unwrap(), "user script");
    let run_default = || {
        setup(root)
            .env_remove("AXON_STATE_DIR")
            .env_remove("XDG_STATE_HOME")
            .args(["--provider", "claude"])
            .output()
            .unwrap()
    };
    let default = root.join(".local/state/axon/axon-hook.sh");
    fs::create_dir_all(default.parent().unwrap()).unwrap();
    symlink(&xdg, &default).unwrap();
    assert!(!run_default().status.success());
    assert!(default.is_symlink());
    fs::remove_file(&default).unwrap();
    assert!(run_default().status.success());
    assert!(default.is_file());
}

#[test]
fn damaged_profile_does_not_block_healthy_profiles_or_remove_wrapper() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    run(&mut setup(root));
    let path = root.join(".claude/settings.json");
    fs::write(&path, "invalid").unwrap();
    let result = setup(root).arg("--uninstall").output().unwrap();
    assert!(!result.status.success());
    let reports = String::from_utf8(result.stdout).unwrap();
    assert!(reports.contains("invalid JSON") && reports.contains("removed"));
    assert_eq!(fs::read_to_string(path).unwrap(), "invalid");
    assert!(root.join("state/axon-hook.sh").exists());
}

#[test]
fn claude_installs_once_per_real_profile() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let team = root.join(".claude-team");
    let custom = root.join("profile");
    fs::create_dir(&team).unwrap();
    fs::create_dir(&custom).unwrap();
    fs::write(custom.join(".claude.json"), "{}").unwrap();
    symlink(&custom, root.join(".claude-alias")).unwrap();
    let original =
        json!({"x":7,"hooks":{"PreToolUse":[{"hooks":[{"type":"command","command":"external"}]}]}});
    let settings = team.join("settings.json");
    fs::write(&settings, original.to_string()).unwrap();
    let mut cmd = setup(root);
    cmd.env("CLAUDE_CONFIG_DIR", "~/profile")
        .args(["--provider", "claude"]);
    let installed = run(&mut cmd);
    assert_eq!(installed.len(), 3);
    assert!(installed.iter().all(|r| r["provider"] == "claude"));
    let merged: Value = serde_json::from_slice(&fs::read(&settings).unwrap()).unwrap();
    let groups = &merged["hooks"]["PreToolUse"];
    assert_eq!(groups[0], original["hooks"]["PreToolUse"][0]);
    assert_eq!(groups[1]["matcher"], "AskUserQuestion");
    assert!(run(&mut cmd).iter().all(|r| r["action"] == "unchanged"));
    let removed = run(cmd.arg("--uninstall"));
    assert_eq!(removed.len(), 3);
    assert!(removed.iter().all(|r| r["action"] == "removed"));
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(settings).unwrap()).unwrap(),
        original
    );
    assert!(!root.join("state/axon-hook.sh").exists());
}
