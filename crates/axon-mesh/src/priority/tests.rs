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
        // What the user writes in, opened by an agent, and by its command.
        (53, 42, "vim.basic", "vim /tmp/prompt.md"),
        (54, 42, "sh", "sh -c nvim /tmp/prompt.md"),
        (55, 54, ".nvim-wrapped", "nvim /tmp/prompt.md"),
        (56, 42, "less", "less README.md"),
        (57, 60, "nvim", "nvim -es"),
        // Only words.
        (80, 21, "rg", "rg -n claude"),
        (81, 21, "rm", "rm -rf agy"),
        (82, 21, "emacs-gtk", "emacs notes"),
        (83, 29, "bash", "bash --rcfile /etc/profile"),
        (84, 29, "bash", "bash --rcfile /etc/profile build.sh"),
        (85, 21, "axon", "/bin/axon --config shim attach x"),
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
    kept.retain(|pid| is_waited_for(*pid, &processes, 10));
    kept.sort();
    assert_eq!(
        kept,
        [
            10, 20, 21, 28, 29, 30, 31, 40, 41, 42, 50, 51, 53, 55, 62, 82, 83, 85
        ],
        "what else is a command"
    );
    assert!(!is_waited_for(999, &processes, 10));
}

/// As `axon service install` writes it, and with a program of another name.
#[test]
fn the_daemon_knows_itself_and_its_shims_however_they_are_called() {
    for (name, daemon, shim) in [
        ("axon", "/bin/axon --config /c daemon", "/bin/axon shim"),
        ("axon-0.3", "/bin/axon-0.3 daemon", "/bin/axon-0.3 shim"),
        ("mesh", "/bin/mesh", "/bin/mesh shim"),
        ("axon", "/bin/axon", "/bin/axon --config=/c --url x shim"),
    ] {
        let processes = table(&[
            (1, 0, "systemd", "systemd --user"),
            (10, 1, name, daemon),
            (11, 10, "git", "git diff"),
            (20, 10, name, shim),
            (21, 20, "zsh", "-zsh"),
            (22, 21, "cargo", "cargo build"),
            // The shim of the daemon before the update.
            (30, 1, "axon", "/bin/axon shim"),
            (31, 30, "claude", "claude"),
        ]);
        let mut kept: Vec<_> = processes.keys().copied().collect();
        kept.retain(|pid| is_waited_for(*pid, &processes, 10));
        kept.sort();
        assert_eq!(kept, [10, 11, 20, 21, 30, 31], "{daemon}");
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::super::linux::{Execs, Groups, exec_in, lower_all};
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
    fn a_command_that_has_ended_does_not_keep_the_others_up() {
        let run = |dead: &[u32], stuck: &[u32]| {
            let mut asked = Vec::new();
            let lower = |pid| {
                asked.push(pid);
                let fails = dead.contains(&pid) || stuck.contains(&pid);
                anyhow::ensure!(!fails, "cannot move {pid}");
                Ok(())
            };
            let result = lower_all(&[1, 2, 3, 4, 5], lower, |pid| !dead.contains(&pid));
            (asked.len(), result.ok())
        };
        assert_eq!(run(&[], &[]), (5, Some(true)));
        assert_eq!(run(&[1, 3], &[]), (5, Some(true)));
        assert_eq!(run(&[1, 2, 3, 4, 5], &[]), (5, Some(false)));
        // One that cannot be moved is told, but only after the others.
        assert_eq!(run(&[2], &[1]), (5, None));
        assert_eq!(run(&[], &[1, 2, 3, 4, 5]), (3, None));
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
