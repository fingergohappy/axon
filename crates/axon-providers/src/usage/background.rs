use super::{input_prompt, strip_ansi, tail_lines};
use regex::Regex;
use std::sync::LazyLock;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScreenBackgroundShell {
    pub clock: String,
    pub command: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScreenBackgroundSnapshot {
    pub has_screen: bool,
    pub has_prompt_chrome: bool,
    pub explicit_zero: bool,
    pub shell_count: usize,
    pub subagent_count: usize,
    pub total_count: usize,
    pub shell_lines: Vec<ScreenBackgroundShell>,
}

static SHELL_ROW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[●•◉]\s*\[([0-9]{2}:[0-9]{2}:[0-9]{2})\]\s+(.+?)\s+running$").unwrap()
});
static COUNT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)\b([0-9]+)\s+(?:",
        r"(?P<tasks>(?:background|running)\s+tasks?)|",
        r"(?:(?:background|running|active|local)\s+)?",
        r"(?:(?P<shell>shells?|bash(?:es)?)|(?:sub-?)?agents?))\b"
    ))
    .unwrap()
});

fn inactive_or_quoted(before: &str, after: &str) -> bool {
    let before = before.trim_end();
    if before.contains('`')
        || after.contains('`')
        || ["←", "→", "↔", "<-", "->", "⟵", "⟶"]
            .iter()
            .any(|arrow| before.ends_with(arrow))
    {
        return true;
    }
    let word = |s: &str| {
        s.trim_matches(|c: char| !c.is_alphabetic())
            .to_ascii_lowercase()
    };
    matches!(
        word(before.split_whitespace().next_back().unwrap_or_default()).as_str(),
        "past"
            | "recent"
            | "previous"
            | "total"
            | "of"
            | "stopped"
            | "completed"
            | "finished"
            | "exited"
            | "killed"
            | "idle"
            | "view"
            | "switch"
            | "manage"
            | "show"
            | "open"
            | "from"
            | "no"
            | "all"
    ) || matches!(
        word(after.split_whitespace().next().unwrap_or_default()).as_str(),
        "finished"
            | "completed"
            | "exited"
            | "stopped"
            | "done"
            | "idle"
            | "earlier"
            | "ago"
            | "ended"
            | "terminated"
            | "failed"
    )
}

/// Only the footer below the latest input marker is authoritative. A capture
/// without a prompt must not create tasks or supply evidence for reaping them.
pub fn detect_screen_background_tasks(screen: &str, _provider: &str) -> ScreenBackgroundSnapshot {
    let clean = strip_ansi(screen);
    let lines = tail_lines(&clean, 16);
    let mut snap = ScreenBackgroundSnapshot {
        has_screen: !lines.is_empty(),
        ..Default::default()
    };
    let Some(prompt) = input_prompt(&lines) else {
        return snap;
    };
    snap.has_prompt_chrome = true;
    for line in &lines[prompt + 1..] {
        if let Some(row) = SHELL_ROW.captures(line) {
            let command = row[2].trim();
            if !command.is_empty() {
                snap.shell_lines.push(ScreenBackgroundShell {
                    clock: row[1].into(),
                    command: command.into(),
                });
            }
            continue;
        }
        for count in COUNT.captures_iter(line) {
            let span = count.get(0).unwrap();
            if inactive_or_quoted(&line[..span.start()], &line[span.end()..]) {
                continue;
            }
            let Ok(n) = count[1].parse::<usize>() else {
                continue;
            };
            snap.explicit_zero |= n == 0;
            let target = if count.name("tasks").is_some() {
                &mut snap.total_count
            } else if count.name("shell").is_some() {
                &mut snap.shell_count
            } else {
                &mut snap.subagent_count
            };
            *target = (*target).max(n);
        }
    }
    snap.shell_count = snap.shell_count.max(snap.shell_lines.len());
    snap
}
