use std::path::Path;

use super::session::{config_for, sorted_paths};
use crate::{
    EnvMap, Shortcut, SlashCommand,
    commands::CommandList,
    shortcuts::{primary, with_controls},
};
use axon_proto::words;

pub(super) fn shortcuts() -> Vec<Shortcut> {
    with_controls([
        primary(
            "shift_tab",
            "S-Tab",
            words::KEY_PERMISSION_MODE,
            "BTab",
            "shift-tab shift+tab s-tab btab mode",
        ),
        primary(
            "ctrl_o",
            "Ctrl+O",
            words::KEY_DETAILS,
            "C-o",
            "ctrl-o ctrl+o c-o",
        ),
    ])
}

pub(super) fn builtins() -> Vec<SlashCommand> {
    crate::commands::builtins(words::CLAUDE_COMMANDS)
}

fn scan(root: &Path, prefix: &str, depth: usize, list: &mut CommandList) {
    for path in sorted_paths(root) {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') || name.contains(char::is_control) {
            continue;
        }
        if path.is_dir() && !path.is_symlink() && depth < 3 {
            scan(&path, &format!("{prefix}{name}:"), depth + 1, list)
        } else if let Some(stem) = name.strip_suffix(".md")
            && !stem.eq_ignore_ascii_case("readme")
            && path.is_file()
        {
            list.add(
                format!("{prefix}{stem}"),
                &path,
                "prompt",
                words::CUSTOM_COMMAND.get(),
            )
        }
    }
}

pub(super) fn discover(cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
    let mut list = CommandList::default();
    let local = (!cwd.trim().is_empty()).then(|| Path::new(cwd).join(".claude"));
    for dir in local.into_iter().chain(config_for(transcript, env)) {
        scan(&dir.join("commands"), "/", 0, &mut list);
        list.skills(&dir.join("skills"));
    }
    list.finish()
}
