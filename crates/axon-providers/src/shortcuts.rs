use crate::Shortcut;
use std::sync::LazyLock;

fn shortcut(
    group: &str,
    id: &str,
    label: &str,
    description: &str,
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

pub static COMMON_NAV_SHORTCUTS: LazyLock<Vec<Shortcut>> = LazyLock::new(|| {
    vec![
        shortcut("nav", "up", "↑", "上移选项", "Up", "up"),
        shortcut("nav", "down", "↓", "下移选项", "Down", "down"),
        shortcut("nav", "enter", "↵", "确认", "Enter", "enter return ret cr"),
    ]
});

pub(crate) fn primary(
    id: &str,
    label: &str,
    description: &str,
    key: &str,
    aliases: &str,
) -> Shortcut {
    shortcut("primary", id, label, description, key, aliases)
}

pub(crate) fn with_controls(middle: impl IntoIterator<Item = Shortcut>) -> Vec<Shortcut> {
    let mut shortcuts = vec![primary(
        "esc",
        "Esc",
        "中断生成",
        "Escape",
        "esc escape stop",
    )];
    shortcuts.extend(middle);
    shortcuts.push(primary(
        "ctrl_c",
        "Ctrl+C",
        "强制中断",
        "C-c",
        "ctrl-c ctrl+c c-c",
    ));
    shortcuts.extend(COMMON_NAV_SHORTCUTS.iter().cloned());
    shortcuts
}

/// Baseline terminal shortcuts shared across providers (`Esc`, `Ctrl+C`, `↑`, `↓`, `↵`).
pub fn default_shortcuts() -> Vec<Shortcut> {
    with_controls([])
}
