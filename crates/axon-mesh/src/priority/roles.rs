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
    /// Starts something else and waits for that, such as `sh -c` or `sudo`.
    Launcher,
    Other,
}

const SHELLS: [&str; 7] = ["zsh", "bash", "sh", "fish", "dash", "ksh", "nu"];
const LAUNCHERS: [&str; 4] = ["env", "sudo", "doas", "script"];
const INTERACTIVE: [&str; 28] = [
    "tmux",
    "tmux: server",
    "tmux: client",
    "screen",
    "zellij",
    "nvim",
    "vim",
    "vi",
    "nano",
    "emacs",
    "hx",
    "helix",
    "micro",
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

impl Process {
    fn role(&self) -> Role {
        let name = self.name.trim_start_matches('-');
        if name == "axon" {
            return match self.argv.get(1).map(String::as_str) {
                Some("daemon") => Role::Daemon,
                Some("shim") => Role::Shim,
                _ => Role::Interactive,
            };
        }
        if SHELLS.contains(&name) {
            // Options alone leave it to the user, a script or `-c` does not.
            let mut args = self.argv.iter().skip(1);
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
        if INTERACTIVE.contains(&name) {
            return Role::Interactive;
        }
        crate::runtime::agent_of(&self.name, self.argv.iter().map(String::as_str))
            .map_or(Role::Other, Role::Agent)
    }
}

/// Whether the user waits for this process while typing. Needs its ancestors.
pub(super) fn is_waited_for(pid: u32, processes: &HashMap<u32, Process>) -> bool {
    let Some(process) = processes.get(&pid) else {
        return false;
    };
    let role = process.role();
    if matches!(role, Role::Daemon | Role::Shim) {
        return true;
    }
    let has_agent = matches!(role, Role::Agent(_));
    let (mut child, mut child_role) = (process, role);
    // Deeper than anything real, and an end should the table have a loop.
    for depth in 0..64 {
        // Without a parent it was left behind by an agent that has no terminal.
        // Under a shim it would belong to that now.
        let Some(above) = processes.get(&child.parent) else {
            return false;
        };
        let above_role = above.role();
        match (above_role, child_role) {
            // An editor that git has opened counts, but git itself does not.
            (Role::Shim, _) => {
                return match role {
                    Role::Agent(_) | Role::Interactive => true,
                    Role::Launcher => depth == 0,
                    _ => false,
                };
            }
            // Helpers for the user, and agents without a terminal.
            (Role::Daemon, _) => return !has_agent,
            // Some agents are a script that runs the real program.
            (Role::Agent(outer), Role::Agent(inner))
                if outer == inner && above.name != child.name => {}
            (Role::Agent(_), _) => return false,
            _ => {}
        }
        (child, child_role) = (above, above_role);
    }
    false
}
