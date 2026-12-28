use super::roles::*;
use std::collections::HashMap;

/// Rows of pid, parent, name and arguments.
fn table(rows: &[(u32, u32, &str, &str)]) -> HashMap<u32, Process> {
    let rows = rows.iter().map(|(pid, parent, name, args)| {
        let process = Process {
            parent: *parent,
            name: (*name).into(),
            argv: args.split(' ').map(str::to_owned).collect(),
        };
        (*pid, process)
    });
    rows.collect()
}

#[test]
fn only_what_the_user_waits_for_keeps_its_priority() {
    let processes = table(&[
        (1, 0, "systemd", "systemd --user"),
        (10, 1, "axon", "/bin/axon daemon --config x"),
        // A shell with its commands, and an editor behind one of them.
        (20, 10, "axon", "/bin/axon shim"),
        (21, 20, "zsh", "-zsh"),
        (22, 21, "cargo", "cargo build"),
        (23, 22, "rustc", "rustc main.rs"),
        (24, 21, "bash", "bash build.sh"),
        (25, 21, "sh", "sh -c while"),
        (26, 21, "git", "git commit"),
        (27, 26, "sh", "sh -c nvim"),
        (28, 27, "nvim", "nvim COMMIT_EDITMSG"),
        (29, 21, "tmux: server", "tmux"),
        (30, 29, "bash", "bash -i"),
        (31, 21, "ssh", "ssh mini"),
        // The shim of the daemon before this one, and an agent with its tools.
        (40, 1, "axon", "/bin/axon shim"),
        (41, 40, "zsh", "/bin/zsh -lc claude"),
        (42, 41, "claude", "claude --resume x"),
        (43, 42, "zsh", "/bin/zsh -c cargo test"),
        (44, 43, "cargo", "cargo test"),
        (45, 42, "claude", "claude -p review"),
        (46, 42, "bash", "bash"),
        (47, 40, "cargo", "cargo run"),
        // An agent that is a script of node.
        (50, 40, "MainThread", "node /opt/bin/codex"),
        (51, 50, "codex", "/opt/vendor/codex"),
        (52, 51, "codex", "/opt/vendor/codex exec"),
        // Without a terminal, before and after a restart of the daemon.
        (60, 10, "claude", "claude -p"),
        (61, 60, "node", "node server.js"),
        (62, 10, "git", "git diff"),
        (63, 1, "claude", "claude -p"),
        // A table that has been read while processes ended.
        (70, 71, "zsh", "zsh"),
        (72, 73, "zsh", "zsh"),
        (73, 72, "zsh", "zsh"),
    ]);
    let mut kept: Vec<_> = processes.keys().copied().collect();
    kept.retain(|pid| is_waited_for(*pid, &processes));
    kept.sort();
    assert_eq!(
        kept,
        [10, 20, 21, 28, 29, 30, 31, 40, 41, 42, 50, 51, 62],
        "what else is a command"
    );
    assert!(!is_waited_for(999, &processes));
}

#[cfg(target_os = "linux")]
mod linux {
    use super::super::linux::{Execs, Groups, exec_in};
    use std::{path::Path, time::Duration};

    #[test]
    fn a_daemon_that_is_no_service_leaves_everything_alone() {
        // As every test does, and whoever starts it in a terminal.
        assert!(Groups::find().is_err());
        for group in ["/", "/user.slice/session-3.scope", "/app.slice"] {
            assert!(Groups::of(Path::new("/sys/fs/cgroup"), group).is_err());
        }
        assert!(Groups::of(Path::new("/sys/fs/cgroup"), "/app.slice/axon.service").is_ok());
    }

    #[test]
    fn an_exec_names_its_process() {
        let mut message = vec![0; 76];
        assert_eq!(exec_in(&message), None);
        message[36] = 2;
        message[52..56].copy_from_slice(&7u32.to_ne_bytes());
        message[56..60].copy_from_slice(&5u32.to_ne_bytes());
        assert_eq!(exec_in(&message), Some(5));
        assert_eq!(exec_in(&message[..50]), None);
    }

    #[tokio::test]
    async fn new_programs_are_heard_of() {
        let Ok(execs) = Execs::listen() else {
            eprintln!("this kernel does not tell an ordinary user, skipping");
            return;
        };
        let mut child = std::process::Command::new("sleep")
            .arg("0.1")
            .spawn()
            .unwrap();
        let heard = async { while execs.next().await.unwrap() != Some(child.id()) {} };
        let heard = tokio::time::timeout(Duration::from_secs(5), heard).await;
        child.wait().unwrap();
        heard.unwrap();
    }
}
