//! Read-only interpretation of captured terminal screens.
mod activity;
mod ansi;
mod background;
mod quota;

use regex::Regex;
use std::sync::LazyLock;

pub use activity::{
    InputBoxState, ScreenActivity, WorkingSignal, detect_screen_activity,
    detect_screen_activity_detail, has_uncommitted_input, inspect_input_box,
};
pub use ansi::strip_ansi;
pub use background::{
    ScreenBackgroundShell, ScreenBackgroundSnapshot, detect_screen_background_tasks,
};
pub use quota::{
    ParseOptions, Polarity, Snapshot, WindowSnapshot, format_quota_text, format_quota_windows,
    parse_from_screen,
};

fn tail_lines(screen: &str, limit: usize) -> Vec<&str> {
    let mut lines: Vec<_> = screen
        .rsplit(['\r', '\n'])
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(limit)
        .collect();
    lines.reverse();
    lines
}

fn is_prompt(line: &str) -> bool {
    line.strip_prefix(['>', '❯', '›'])
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
}

static DIVIDER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[─━═-]{10,}$").unwrap());
static MENU_OPTION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[>❯›]\s+[0-9]+[.)](?:\s|$)").unwrap());
static STATUS_HINT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:ctx|context)\s+[█▓▒░\s]*[0-9]{1,3}%|\? for shortcuts|\bshift\+tab\b")
        .unwrap()
});

/// Validate the last marker only. Falling back to an earlier prompt could
/// turn the entire next response into a footer.
fn input_prompt(lines: &[&str]) -> Option<usize> {
    let i = lines.iter().rposition(|line| is_prompt(line))?;
    let line = lines[i];
    if MENU_OPTION.is_match(line) {
        return None;
    }
    // ASCII text prompts also look like Markdown quotations. Require a
    // neighboring UI line near the bottom, independent of any task counts.
    if line.starts_with('>') && line != ">" {
        let chrome = |line: &&str| DIVIDER.is_match(line) || STATUS_HINT.is_match(line);
        if lines.len() - i > 6
            || !(lines[..i].last().is_some_and(chrome) || lines.get(i + 1).is_some_and(chrome))
        {
            return None;
        }
    }
    Some(i)
}

pub fn has_input_prompt(screen: &str, provider: &str) -> bool {
    let clean = strip_ansi(screen);
    if clean.trim().is_empty() {
        return false;
    }
    matches!(
        inspect_input_box(screen, provider),
        InputBoxState::Empty | InputBoxState::Draft
    )
}

#[cfg(test)]
mod tests;
