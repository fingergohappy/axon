use super::{DIVIDER, input_prompt, is_prompt, strip_ansi, tail_lines};
use regex::Regex;
use std::sync::LazyLock;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScreenActivity {
    Working,
    Waiting,
    Interrupted,
    #[default]
    Idle,
}

static WORKING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^[\u2801-\u28ff]|",
        r"\b(?:esc\s+to\s+(?:interrupt|cancel|abort|stop)|ctrl\+c\s+to\s+(?:interrupt|cancel|stop))\b|",
        r"^[✻✳✽✢✶✹•]\s+(?:working|thinking|planning|generating|executing|running|searching|",
        r"reading|writing|evaluating|compacting|brewing|hatching|pondering)\b.*(?:…|\.\.\.|\(\s*[0-9]+[smh])"
    )).unwrap()
});

static WAITING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^(?:[●•⚠›❯>]\s*)?(?:",
        r"(?:waiting\s+for|awaiting)\s+(?:(?:user|your)\s+)?(?:input|approval|confirmation|permission)\b|",
        r"(?:do|would)\s+you\s+(?:want|like)\s+to\s+(?:proceed|allow|run|approve|continue|make\s+(?:this\s+edit|the\s+following\s+edits))\b|",
        r"allow\s+this\s+action\b|",
        r"1\.\s+(?:yes,\s+proceed|allow\s+once)\b|",
        r"(?:permission|approval)\s+(?:required|needed|requested)\b)|",
        r"\benter\s+to\s+(?:confirm|select|approve|continue)\b|",
        r"(?:\[y/n\]|\(y/n\))\s*[:?]?$"
    ))
    .unwrap()
});

static INTERRUPTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^(?:\[\s*)?(?:[✕✗✖×!•●⚠]\s*)?(?:",
        r"(?:(?:request|execution|turn)\s+)?interrupted|",
        r"(?:(?:request|operation|generation)\s+)?cancel(?:l)?ed|aborted",
        r")(?:\s+by\s+user)?(?:\s*\])?[.!。]*$"
    ))
    .unwrap()
});

static STARTUP_WAITING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)\b(?:",
        r"you\s+are\s+currently\s+not\s+signed\s+in|",
        r"not\s+signed\s+in|",
        r"please\s+sign\s+in|",
        r"sign\s+in\s+to\s+continue|",
        r"login\s+required|",
        r"select\s+login\s+method|",
        r"choose\s+a\s+(?:theme|text\s+style)|",
        r"do\s+you\s+trust\s+(?:the\s+files\s+in\s+)?this\s+(?:folder|directory|workspace)|",
        r"trust\s+this\s+(?:folder|directory|workspace|project)|",
        r"yes,\s+i\s+trust\s+this|",
        r"press\s+enter\s+to\s+(?:continue|sign\s+in|log\s*in)",
        r")\b"
    ))
    .unwrap()
});

static STARTUP_LOADING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^(?:[●•◦○▸▹⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏]\s*)?(?:",
        r"(?:loading|initializing|starting|connecting|authenticating|signing\s+in|",
        r"restoring|booting|fetching|updating|checking\s+for\s+updates)\b|",
        r".*\b(?:antigravity\s+cli|claude\s+code|openai\s+codex)\b)"
    ))
    .unwrap()
});

/// A permission prompt can overlay an existing spinner. A cancellation marker
/// only applies immediately above the input box and before new work begins.
pub fn detect_screen_activity(screen: &str, _provider: &str) -> ScreenActivity {
    let clean = strip_ansi(screen);
    let lines = tail_lines(&clean, 18);
    let recent = &lines[lines.len().saturating_sub(12)..];
    let prompt_idx = input_prompt(recent);
    // Approval wording in a completed answer is stale once input returns.
    // A spinner, however, can still be active above the prompt.
    let waiting_area = &recent[prompt_idx.unwrap_or(0)..];
    if waiting_area.iter().any(|line| WAITING.is_match(line)) {
        return ScreenActivity::Waiting;
    }
    if recent.iter().any(|line| WORKING.is_match(line)) {
        return ScreenActivity::Working;
    }
    if prompt_idx.is_none() && recent.iter().any(|line| STARTUP_WAITING.is_match(line)) {
        return ScreenActivity::Waiting;
    }
    if prompt_idx.is_none() && recent.iter().any(|line| STARTUP_LOADING.is_match(line)) {
        return ScreenActivity::Working;
    }
    let mut top = lines
        .iter()
        .rposition(|line| is_prompt(line) || DIVIDER.is_match(line))
        .unwrap_or(lines.len());
    if top < lines.len() && DIVIDER.is_match(lines[top]) {
        let start = top.saturating_sub(3);
        if let Some(i) = lines[start..top]
            .iter()
            .position(|line| DIVIDER.is_match(line))
        {
            top = start + i;
        }
    } else if top > 0 && top < lines.len() && DIVIDER.is_match(lines[top - 1]) {
        top -= 1;
    }
    if lines[top.saturating_sub(4)..top]
        .iter()
        .any(|line| line.len() <= 120 && INTERRUPTED.is_match(line))
    {
        return ScreenActivity::Interrupted;
    }
    ScreenActivity::Idle
}
