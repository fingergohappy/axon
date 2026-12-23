use std::{
    fs,
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::Path,
    process::Command,
};

#[test]
fn dispatch_compat_routes_only_to_the_expected_backend() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = manifest.join("../../scripts/dispatch-compat.sh");
    let dir = tempfile::tempdir_in(manifest).unwrap();
    let root = dir.path();
    let socket = root.join("s");

    // Neither PATH nor the fallback skill directories can reach a real dispatcher.
    symlink("/bin/bash", root.join("bash")).unwrap();
    for name in ["axon", "tmux-dispatch", "remote-dispatch"] {
        let path = root.join(name);
        fs::write(
            &path,
            r#"#!/bin/sh
printf '%s\n' "${0##*/}" "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let run = |args: &[&str]| {
        Command::new(&script)
            .env_clear()
            .env("HOME", root)
            .env("PATH", root)
            .env("AXON_SOCK", &socket)
            .args(args)
            .output()
            .unwrap()
    };
    let check = |target: &str, route: &str| {
        let out = run(&[target, "task file.md", "headline *"]);
        assert!(out.status.success(), "{target}: {out:?}");
        assert_eq!(
            String::from_utf8(out.stdout).unwrap(),
            format!("{route}\ntask file.md\nheadline *\n"),
            "{target}"
        );
    };
    let legacy = || {
        for (target, route) in [
            ("%12", "tmux-dispatch\n%12"),
            ("12", "tmux-dispatch\n12"),
            ("dev:0.1", "tmux-dispatch\ndev:0.1"),
            ("mini:%5", "remote-dispatch\nmini\n%5"),
            ("mini@%5", "remote-dispatch\nmini\n%5"),
            ("mini:dev:0.1", "remote-dispatch\nmini\ndev:0.1"),
        ] {
            check(target, route);
        }
    };
    legacy();
    check("mini:5", "remote-dispatch\nmini\n5");
    check("p1", "tmux-dispatch\np1");
    for target in ["native:p1", "local:5", "mini:p1", "mini:local:tab1"] {
        let out = run(&[target, "task.md"]);
        assert_eq!(out.status.code(), Some(1), "{target}");
        assert_eq!(out.stderr, b"axon daemon not running\n");
        assert!(out.stdout.is_empty());
    }

    let _listener = UnixListener::bind(&socket).unwrap();
    legacy();
    for target in [
        "p1",
        "mini:5",
        "native:p1",
        "local:5",
        "mini:p1",
        "mini:local:tab1",
    ] {
        check(target, &format!("axon\ndispatch\n{target}"));
    }
    let out = run(&["native:p1", "task.md", "--mode", "safe"]);
    assert!(out.status.success());
    assert_eq!(
        out.stdout,
        b"axon\ndispatch\nnative:p1\ntask.md\n--mode\nsafe\n"
    );
    for args in [
        &["--mode", "safe", "%12", "task.md"][..],
        &["%12", "task.md", "--mode", "safe"],
        &["mini:%5", "task.md", "--no-check-return"],
    ] {
        let out = run(args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty());
    }
    // Probe the configured and per-tool skill roots in priority order
    // with PATH unavailable for the dispatcher itself.
    let roots = [
        "configured",
        "code/skills",
        ".codex/skills",
        ".gemini/config/skills",
        ".claude/skills",
    ];
    let mut paths = Vec::new();
    for dir in roots {
        let path = root.join(dir).join("tmux-dispatch/scripts/dispatch.sh");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, format!("echo {dir}")).unwrap();
        paths.push(path);
    }
    fs::remove_file(root.join("tmux-dispatch")).unwrap();
    for (dir, path) in roots.into_iter().zip(paths) {
        let out = Command::new(&script)
            .env_clear()
            .env("PATH", root)
            .env("HOME", root)
            .env("AXON_LEGACY_SKILLS_DIR", root.join("configured"))
            .env("CODEX_HOME", root.join("code"))
            .args(["%12", "task.md"])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), dir);
        fs::remove_file(path).unwrap();
    }
}
