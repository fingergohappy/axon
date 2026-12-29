//! What a process in a pane is to the user.
use axon_providers::ProviderId;
use std::collections::HashMap;

#[derive(Debug, Clone, Default)]
pub(super) struct Process {
    pub(super) parent: u32,
    pub(super) name: String,
    pub(super) argv: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Daemon,
    Shim,
    Agent(ProviderId),
    /// Waits for the user.
    Interactive,
    /// The same, and agents open it as well, for the user to write in.
    Editor,
    /// Starts something else and waits for that, such as `sh -c` or `sudo`.
    Launcher,
    Other,
}

const SHELLS: [&str; 7] = ["zsh", "bash", "sh", "fish", "dash", "ksh", "nu"];
const LAUNCHERS: [&str; 4] = ["env", "sudo", "doas", "script"];
const EDITORS: [&str; 10] = [
    "nvim",
    "vim",
    "vi",
    "nano",
    "emacs",
    "emacsclient",
    "hx",
    "helix",
    "micro",
    "kak",
];
const INTERACTIVE: [&str; 20] = [
    "tmux",
    "tmux: server",
    "tmux: client",
    "screen",
    "zellij",
    "ssh",
    "mosh-client",
    "less",
    "man",
    "tig",
    "lazygit",
    "yazi",
    "ranger",
    "fzf",
    "htop",
    "btop",
    "top",
    "k9s",
    "mutt",
    "gitstatusd",
];

/// Options of `axon` that take a value and can come before the command.
const WITH_VALUE: [&str; 4] = ["--config", "--url", "--token", "--quic-addr"];
/// The same for shells. They leave it to the user, as all options do.
const SHELL_WITH_VALUE: [&str; 6] = ["--rcfile", "--init-file", "-o", "+o", "-O", "+O"];

/// The arguments without these options and their values.
fn without<'a>(argv: &'a [String], with_value: &'a [&str]) -> impl Iterator<Item = &'a str> {
    let mut args = argv.iter().skip(1).map(String::as_str);
    std::iter::from_fn(move || {
        loop {
            let arg = args.next()?;
            if !with_value.contains(&arg) {
                return Some(arg);
            }
            args.next();
        }
    })
}

/// Debian has `vim.basic` and `emacs-gtk`, and Nix `.nvim-wrapped`.
fn is_editor(name: &str) -> bool {
    let base = name.split(['.', '-']).find(|part| !part.is_empty());
    base.is_some_and(|base| EDITORS.contains(&base))
}

impl Process {
    /// `axon` is the name that the daemon runs under.
    fn role(&self, axon: &str) -> Role {
        let name = self.name.trim_start_matches('-');
        if name == axon || name.starts_with("axon") {
            let mut args = without(&self.argv, &WITH_VALUE);
            return match args.find(|arg| !arg.starts_with('-')) {
                Some("daemon") => Role::Daemon,
                Some("shim") => Role::Shim,
                _ => Role::Interactive,
            };
        }
        if SHELLS.contains(&name) {
            // Options alone leave it to the user, a script or `-c` does not.
            let mut args = without(&self.argv, &SHELL_WITH_VALUE);
            let is_script = args
                .any(|a| !a.starts_with(['-', '+']) || (!a.starts_with("--") && a.contains('c')));
            return match is_script {
                true => Role::Launcher,
                false => Role::Interactive,
            };
        }
        if LAUNCHERS.contains(&name) {
            return Role::Launcher;
        }
        if is_editor(name) {
            return Role::Editor;
        }
        if INTERACTIVE.contains(&name) {
            return Role::Interactive;
        }
        crate::runtime::agent_of(&self.name, self.argv.iter().map(String::as_str))
            .map_or(Role::Other, Role::Agent)
    }
}

/// Whether the user waits for this process while typing. Needs its ancestors, and
/// the daemon that asks.
pub(super) fn is_waited_for(pid: u32, processes: &HashMap<u32, Process>, daemon: u32) -> bool {
    let axon = processes.get(&daemon).map_or("axon", |p| &p.name);
    // However it has been started, and whatever it is called.
    let role_of = |pid: u32, process: &Process| match pid == daemon {
        true => Role::Daemon,
        false => process.role(axon),
    };
    let Some(process) = processes.get(&pid) else {
        return false;
    };
    let role = role_of(pid, process);
    if matches!(role, Role::Daemon | Role::Shim) {
        return true;
    }
    let mut has_agent = matches!(role, Role::Agent(_));
    let (mut child, mut child_role) = (process, role);
    // Deeper than anything real, and an end should the table have a loop.
    for depth in 0..64 {
        // Without a parent it was left behind by an agent that has no terminal.
        // Under a shim it would belong to that now.
        let Some(above) = processes.get(&child.parent) else {
            return false;
        };
        let above_role = role_of(child.parent, above);
        match (above_role, child_role) {
            // An editor that git has opened counts, but git itself does not.
            (Role::Shim, _) => {
                return match role {
                    Role::Agent(_) | Role::Interactive | Role::Editor => true,
                    Role::Launcher => depth == 0,
                    _ => false,
                };
            }
            // Helpers for the user, and agents without a terminal.
            (Role::Daemon, _) => return !has_agent,
            // Some agents are a script that runs the real program.
            (Role::Agent(outer), Role::Agent(inner))
                if outer == inner && above.name != child.name => {}
            (Role::Agent(_), _) if role == Role::Editor => has_agent = true,
            (Role::Agent(_), _) => return false,
            _ => {}
        }
        (child, child_role) = (above, above_role);
    }
    false
}
