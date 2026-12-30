use crate::Shortcut;
use axon_proto::words::{self, Word};

fn shortcut(
    group: &str,
    id: &str,
    label: &str,
    description: Word,
    key: &str,
    aliases: &str,
) -> Shortcut {
    Shortcut {
        id: id.into(),
        label: label.into(),
        description: description.into(),
        group: group.into(),
        tmux_keys: vec![key.into()],
        aliases: aliases.split_whitespace().map(str::to_owned).collect(),
    }
}

fn common_nav() -> [Shortcut; 3] {
    [
        shortcut("nav", "up", "↑", words::KEY_UP, "Up", "up"),
        shortcut("nav", "down", "↓", words::KEY_DOWN, "Down", "down"),
        shortcut(
            "nav",
            "enter",
            "↵",
            words::KEY_CONFIRM,
            "Enter",
            "enter return ret cr",
        ),
    ]
}

pub(crate) fn primary(
    id: &str,
    label: &str,
    description: Word,
    key: &str,
    aliases: &str,
) -> Shortcut {
    shortcut("primary", id, label, description, key, aliases)
}

pub(crate) fn with_controls(middle: impl IntoIterator<Item = Shortcut>) -> Vec<Shortcut> {
    let mut shortcuts = vec![primary(
        "esc",
        "Esc",
        words::KEY_STOP,
        "Escape",
        "esc escape stop",
    )];
    shortcuts.extend(middle);
    shortcuts.push(primary(
        "ctrl_c",
        "Ctrl+C",
        words::KEY_FORCE_STOP,
        "C-c",
        "ctrl-c ctrl+c c-c",
    ));
    shortcuts.extend(common_nav());
    shortcuts
}

/// Baseline terminal shortcuts shared across providers (`Esc`, `Ctrl+C`, `↑`, `↓`, `↵`).
pub fn default_shortcuts() -> Vec<Shortcut> {
    with_controls([])
}
