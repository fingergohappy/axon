#[path = "common/config.rs"]
mod config;

use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Stdio},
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
/// What it says about the hooks, and about the skills.
fn run_all(cmd: &mut Command) -> (Vec<Value>, Vec<Value>) {
    let result = cmd.output().unwrap();
    assert!(result.status.success(), "{result:?}");
    String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).unwrap())
        .partition(|r| r.get("skill").is_none())
}
fn run(cmd: &mut Command) -> Vec<Value> {
    run_all(cmd).0
}

#[test]
fn install_idempotent_and_uninstall_all() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let wrapper = root.join("state/axon-hook.sh");
    let reports = run(&mut setup(root));
    // Claude also gets a plugin.
    assert_eq!(reports.len(), 6);
    let module = root.join(".claude/skills/axon-inbox/hooks/register.ts");
    let source = fs::read_to_string(&module).unwrap();
    assert!(source.contains(wrapper.to_str().unwrap()));
    for name in ["agy", "claude", "codex", "pi", "opencode"] {
        let r = reports.iter().find(|r| r["provider"] == name).unwrap();
        if name != "opencode" {
            assert_eq!(r["action"], "created");
            assert!(Path::new(r["path"].as_str().unwrap()).starts_with(root));
        } else {
            assert_eq!(r["action"], "unchanged");
            assert!(r["note"].as_str().unwrap().contains("passive"));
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
        6
    );
    let reports = run(setup(root).arg("--uninstall"));
    assert_eq!(
        reports.iter().filter(|r| r["action"] == "removed").count(),
        5
    );
    assert!(!root.join(".pi/agent/extensions/axon-hook.ts").exists());
    assert!(!root.join(".claude/skills/axon-inbox").exists());
    for path in [
        ".claude/settings.json",
        ".gemini/config/hooks.json",
        ".codex/hooks.json",
    ] {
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
fn skills_come_and_go_with_the_hooks() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let count = |reports: &[Value], action: &str| {
        let all = reports.iter().filter(|r| r["action"] == action).count();
        assert_eq!(all, reports.len(), "{reports:?}");
        all
    };
    assert_eq!(count(&run_all(&mut setup(root)).1, "created"), 14);
    assert_eq!(count(&run_all(&mut setup(root)).1, "unchanged"), 14);
    for folder in [".claude/skills", ".agents/skills"] {
        let script = root.join(folder).join("agent-crew/scripts/crew-models.py");
        assert_eq!(
            script.metadata().unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(root.join(folder).join("lane-lead/SKILL.md").exists());
    }
    // Codex and agy still use the folder that pi shares with them.
    fs::create_dir_all(root.join(".gemini/antigravity-cli")).unwrap();
    let (_, skills) = run_all(setup(root).args(["--uninstall", "--provider", "pi"]));
    assert!(skills.is_empty());
    let (_, skills) = run_all(setup(root).args(["--uninstall", "--provider", "claude"]));
    assert_eq!(count(&skills, "removed"), 7);
    assert!(root.join(".agents/skills/axon/SKILL.md").exists());
    assert_eq!(
        count(&run_all(setup(root).arg("--uninstall")).1, "removed"),
        7
    );
    for folder in [".claude/skills", ".agents/skills"] {
        assert_eq!(fs::read_dir(root.join(folder)).unwrap().count(), 0);
    }
    assert!(!root.join(".local/state/axon/skills.json").exists());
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
    for r in reports
        .iter()
        .filter(|r| r["action"] == "created" && r["path"].as_str().unwrap().ends_with(".json"))
    {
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
    for name in ["agy", "claude", "codex", "pi"] {
        run(setup(root).args(["--provider", name, "--hook-script", script, "--uninstall"]));
        assert_eq!(hook.exists(), name != "pi");
    }
}

#[test]
fn state_fallback_and_unmanaged_files() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut passive = setup(root);
    passive.env_remove("HOME").args(["--provider", "opencode"]);
    for report in [run(&mut passive), run(passive.arg("--uninstall"))] {
        assert_eq!(report[0]["action"], "unchanged");
        assert!(report[0]["note"].as_str().unwrap().contains("passive"));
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
    assert_eq!(installed.len(), 6);
    assert!(installed.iter().all(|r| r["provider"] == "claude"));
    let merged: Value = serde_json::from_slice(&fs::read(&settings).unwrap()).unwrap();
    let groups = &merged["hooks"]["PreToolUse"];
    assert_eq!(groups[0], original["hooks"]["PreToolUse"][0]);
    assert_eq!(groups[1]["matcher"], "AskUserQuestion");
    assert!(run(&mut cmd).iter().all(|r| r["action"] == "unchanged"));
    let removed = run(cmd.arg("--uninstall"));
    assert_eq!(removed.len(), 6);
    assert!(removed.iter().all(|r| r["action"] == "removed"));
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(settings).unwrap()).unwrap(),
        original
    );
    assert!(!root.join("state/axon-hook.sh").exists());
}

#[test]
fn isolated_profiles_keep_shared_wrapper_until_last_reference() {
    for (first, last) in [("pi", "codex"), ("codex", "pi")] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let run_setup = |provider: &str, remove: bool| {
            let mut cmd = setup(root);
            cmd.env("CODEX_HOME", "~/custom code")
                .env("PI_CODING_AGENT_DIR", root.join("custom pi"))
                .args(["--provider", provider]);
            if remove {
                cmd.arg("--uninstall");
            }
            run(&mut cmd)
        };
        let wrapper = root.join("state/axon-hook.sh");
        for name in [first, last] {
            assert_eq!(run_setup(name, false)[0]["action"], "created");
            assert_eq!(run_setup(name, false)[0]["action"], "unchanged");
        }
        assert!(!root.join(".pi").exists() && !root.join(".codex").exists());
        let pi = root.join("custom pi/extensions/axon-hook.ts");
        let source = fs::read_to_string(&pi).unwrap();
        assert!(source.starts_with("// axon managed pi extension"));
        assert!(source.contains(wrapper.to_str().unwrap()));
        let codex = root.join("custom code/hooks.json");
        let doc: Value = serde_json::from_slice(&fs::read(&codex).unwrap()).unwrap();
        assert_eq!(
            doc["hooks"]["PreToolUse"][0]["matcher"],
            "request_user_input|request_user_input_async"
        );
        assert_eq!(run_setup(first, true)[0]["action"], "removed");
        assert!(wrapper.is_file());
        assert_eq!(run_setup(last, true)[0]["action"], "removed");
        assert!(!wrapper.exists() && !pi.exists());
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(codex).unwrap()).unwrap(),
            json!({})
        );
    }
}

#[test]
fn uninstall_from_another_environment_keeps_custom_profile_references() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let wrapper = root.join("state/axon-hook.sh");
    let custom = || {
        let mut cmd = setup(root);
        cmd.env("CODEX_HOME", root.join("elsewhere"))
            .args(["--provider", "codex"]);
        cmd
    };
    run(&mut custom());
    run(setup(root).args(["--provider", "pi"]));
    run(setup(root).args(["--provider", "pi", "--uninstall"]));
    assert!(wrapper.is_file());
    run(custom().arg("--uninstall"));
    assert!(!wrapper.exists());
}

#[test]
fn unsafe_custom_profile_index_preserves_wrapper_and_user_file() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut cmd = setup(root);
    cmd.env("PI_CODING_AGENT_DIR", root.join("team"))
        .args(["--provider", "pi"]);
    run(&mut cmd);
    let index = root.join("state/axon-hook.sh.axon-profiles.json");
    assert_eq!(
        index.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let user = root.join("other");
    fs::rename(&index, &user).unwrap();
    let original = fs::read(&user).unwrap();
    symlink(&user, &index).unwrap();
    let result = cmd.arg("--uninstall").output().unwrap();
    assert!(!result.status.success());
    assert!(index.is_symlink());
    assert_eq!(fs::read(user).unwrap(), original);
    assert!(root.join("state/axon-hook.sh").is_file());
}

#[test]
fn custom_claude_survives_partial_and_full_uninstall_from_another_environment() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let wrapper = root.join("state/axon-hook.sh");
    let index = root.join("state/axon-hook.sh.axon-profiles.json");
    let settings = root.join("my-claude/settings.json");
    let mut custom = setup(root);
    custom
        .env("CLAUDE_CONFIG_DIR", "~/my-claude")
        .args(["--provider", "claude"]);
    run(&mut custom);
    let original = fs::read(&settings).unwrap();
    run(setup(root).args(["--provider", "pi"]));
    run(setup(root).args(["--provider", "pi", "--uninstall"]));
    assert!(wrapper.is_file());
    run(setup(root).arg("--uninstall"));
    assert!(wrapper.is_file());
    assert_eq!(fs::read(&settings).unwrap(), original);
    let refs: Value = serde_json::from_slice(&fs::read(&index).unwrap()).unwrap();
    assert_eq!(refs["axon_managed_hook_profiles"], json!([settings]));
    run(custom.arg("--uninstall"));
    assert!(!wrapper.exists() && !index.exists());
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(settings).unwrap()).unwrap(),
        json!({})
    );
}

#[test]
fn claude_profile_alias_releases_reference_after_uninstall() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir(root.join("team")).unwrap();
    symlink(root.join("team"), root.join("alias")).unwrap();
    let mut cmd = setup(root);
    cmd.env("CLAUDE_CONFIG_DIR", "~/alias")
        .args(["--provider", "claude"]);
    run(&mut cmd);
    assert!(root.join("state/axon-hook.sh.axon-profiles.json").is_file());
    run(cmd.arg("--uninstall"));
    assert!(!root.join("state/axon-hook.sh").exists());
    assert!(!root.join("state/axon-hook.sh.axon-profiles.json").exists());
}

#[test]
fn closed_stdout_pipe_does_not_cut_the_changes_short() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let wrapper = root.join("state/axon-hook.sh");
    let unread = |cmd: &mut Command| {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let result = cmd.stdout(writer).stderr(Stdio::piped()).output().unwrap();
        assert_eq!(result.status.code(), Some(141), "{result:?}");
        assert!(result.stderr.is_empty(), "{result:?}");
    };
    unread(&mut setup(root));
    assert!(wrapper.exists());
    let reports = run(&mut setup(root));
    assert!(reports.iter().all(|r| r["action"] == "unchanged"));
    unread(setup(root).arg("--uninstall"));
    assert!(!wrapper.exists());
    let reports = run(setup(root).arg("--uninstall"));
    assert!(reports.iter().all(|r| r["action"] != "removed"));
}

#[test]
fn daemon_adds_hooks_to_a_new_account_until_they_are_uninstalled() {
    struct Daemon(std::process::Child);
    impl Drop for Daemon {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let tmp = tempfile::Builder::new()
        .prefix("axh")
        .tempdir_in("/tmp")
        .unwrap();
    let root = tmp.path();
    let state = root.join(".local/state/axon");
    let config = root.join("config.toml");
    config::write(
        &config,
        &format!(
            "node_id = \"n\"\nlisten = \"127.0.0.1:0\"\nunix_socket = \"{0}/axon.sock\"\ndb_path = \"{0}/axon.db\"\n",
            state.display()
        ),
    );
    let axon = |args: &[&str]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
        cmd.env_clear()
            .env("HOME", root)
            .env("PATH", "/usr/bin:/bin")
            .args(args);
        cmd
    };
    let daemon = || {
        config::assert_push_is_off(&config);
        Daemon(
            axon(&["--config", config.to_str().unwrap(), "daemon"])
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    };
    let settings = root.join(".claude-new/settings.json");
    let hooked = || {
        fs::read_to_string(&settings)
            .unwrap()
            .contains("AXON_MANAGED_HOOK")
    };
    run(&mut axon(&["setup"]));
    fs::create_dir(root.join(".claude-new")).unwrap();
    fs::write(&settings, "{}").unwrap();
    {
        let _daemon = daemon();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !hooked() {
            assert!(std::time::Instant::now() < until, "no hooks");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    run(&mut axon(&["setup", "--uninstall", "--provider", "claude"]));
    assert!(!hooked());
    fs::remove_file(root.join(".codex/hooks.json")).unwrap();
    let _daemon = daemon();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
    // Codex comes after Claude.
    while !root.join(".codex/hooks.json").exists() {
        assert!(std::time::Instant::now() < until, "no hooks");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(!hooked());
}
