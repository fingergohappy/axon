use super::{DIVIDER, MENU_OPTION, STATUS_HINT, input_prompt, is_prompt, strip_ansi, tail_lines};
use regex::Regex;
use std::sync::LazyLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputBoxState {
    /// Prompt marker found (or blank screen) with no user-typed draft text.
    Empty,
    /// Prompt marker found and input box contains user-typed draft text.
    Draft,
    /// Non-empty screen with no recognizable prompt line — cannot assume empty.
    PromptNotFound,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScreenActivity {
    Working,
    Waiting,
    Interrupted,
    #[default]
    Idle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkingSignal {
    /// Active cancel hint (`esc to interrupt` / `ctrl+c to stop`) or startup loading banner without prompt.
    Strong,
    /// Only a spinner glyph line (braille `[\u2801-\u28ff]` or `✻/• Working…`) with no cancel hint.
    SpinnerOnly,
}

static BRAILLE_SPINNER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[\u2801-\u28ff]").unwrap());

static CANCEL_HINT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?ix)\b(?:esc\s+to\s+(?:interrupt|cancel|abort|stop)|ctrl\+c\s+to\s+(?:interrupt|cancel|stop))\b")
        .unwrap()
});

static STATUS_SPINNER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^[✻✳✽✢✶✹•]\s+(?:working|thinking|planning|generating|executing|running|searching|",
        r"reading|writing|evaluating|compacting|brewing|hatching|pondering)\b.*(?:…|\.\.\.|\(\s*[0-9]+[smh])"
    ))
    .unwrap()
});

static WAITING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)^(?:[●•⚠›❯>]\s*)?(?:",
        r"(?:waiting\s+for|awaiting)\s+(?:(?:user|your)\s+)?(?:input|approval|confirmation|permission)\b|",
        r"(?:do|would)\s+you\s+(?:want|like)\s+to\s+(?:proceed|allow|run|approve|continue|create|write|edit|overwrite|delete|remove|read|fetch|use|execute|make\s+(?:this\s+edit|the\s+following\s+edits))\b|",
        r"allow\s+this\s+action\b|",
        r"1\.\s+(?:yes,\s+proceed|allow\s+once)\b|",
        r"(?:permission|approval)\s+(?:required|needed|requested)\b)|",
        r"\benter\s+to\s+(?:confirm|select|approve|continue)\b|",
        r"(?:\[y/n\]|\(y/n\))\s*[:?]?$"
    ))
    .unwrap()
});

static MODAL_WITHOUT_PROMPT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?ix)\besc\s+to\s+cancel\b|",
        r"^(?:[●•⚠›❯>]\s*)?1\.\s+yes\b"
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
pub fn detect_screen_activity(screen: &str, provider: &str) -> ScreenActivity {
    detect_screen_activity_detail(screen, provider).0
}

/// Like [`detect_screen_activity`], and when returning [`ScreenActivity::Working`]
/// also reports whether the screen carries a strong working indicator (cancel hint
/// or startup loading banner) versus a spinner glyph alone.
pub fn detect_screen_activity_detail(
    screen: &str,
    provider: &str,
) -> (ScreenActivity, Option<WorkingSignal>) {
    let clean = strip_ansi(screen);
    let lines = tail_lines(&clean, 18);
    let recent = &lines[lines.len().saturating_sub(12)..];
    let prompt_idx = prompt_anchor(recent, parse_input_provider(provider));
    // Approval wording in a completed answer is stale once input returns.
    // A spinner, however, can still be active above the prompt.
    let waiting_area = &recent[prompt_idx.unwrap_or(0)..];
    if waiting_area.iter().any(|line| WAITING.is_match(line)) {
        return (ScreenActivity::Waiting, None);
    }
    if prompt_idx.is_none()
        && recent
            .iter()
            .any(|line| MODAL_WITHOUT_PROMPT.is_match(line))
    {
        return (ScreenActivity::Waiting, None);
    }
    if recent.iter().any(|line| CANCEL_HINT.is_match(line)) {
        return (ScreenActivity::Working, Some(WorkingSignal::Strong));
    }
    if recent
        .iter()
        .any(|line| BRAILLE_SPINNER.is_match(line) || STATUS_SPINNER.is_match(line))
    {
        return (ScreenActivity::Working, Some(WorkingSignal::SpinnerOnly));
    }
    if prompt_idx.is_none() && recent.iter().any(|line| STARTUP_WAITING.is_match(line)) {
        return (ScreenActivity::Waiting, None);
    }
    if prompt_idx.is_none() && recent.iter().any(|line| STARTUP_LOADING.is_match(line)) {
        return (ScreenActivity::Working, Some(WorkingSignal::Strong));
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
        return (ScreenActivity::Interrupted, None);
    }
    (ScreenActivity::Idle, None)
}

fn is_known_placeholder(text: &str) -> bool {
    let lower = text.trim().to_ascii_lowercase();
    lower.is_empty()
        || lower == "ask anything"
        || lower == "ask anything..."
        || lower.starts_with("ask anything...")
        || lower == "ask codex"
        || lower == "ask codex..."
        || lower.starts_with("try \"")
        || lower == "auto mode"
        || lower.starts_with("auto mode:")
        || lower.starts_with("type a message")
        || lower.starts_with("type your message")
        || lower.starts_with("write a message")
        || lower.starts_with("send a message")
        || lower.starts_with("ask anything ")
        || lower.starts_with("use @ to")
        || lower.starts_with("message ")
}

#[derive(Clone, Copy, Default)]
struct SgrStyle {
    dim: bool,
    muted_fg: bool,
    inverse: bool,
}

impl SgrStyle {
    fn apply(&mut self, params: &str) {
        let nums: Vec<u16> = if params.is_empty() {
            vec![0]
        } else {
            params
                .split(';')
                .map(|p| p.parse::<u16>().unwrap_or(0))
                .collect()
        };
        let mut i = 0;
        while i < nums.len() {
            match nums[i] {
                0 => *self = Self::default(),
                2 => self.dim = true,
                7 => self.inverse = true,
                22 => self.dim = false,
                27 => self.inverse = false,
                39 => self.muted_fg = false,
                90 => self.muted_fg = true,
                30..=37 | 91..=97 => self.muted_fg = false,
                38 if i + 2 < nums.len() && nums[i + 1] == 5 => {
                    let idx = nums[i + 2];
                    // 256-color grayscale ramp (232..=248) and dark gray (8) are muted placeholder colors.
                    self.muted_fg = idx == 8 || (232..=248).contains(&idx);
                    i += 2;
                }
                38 if i + 4 < nums.len() && nums[i + 1] == 2 => {
                    let (r, g, b) = (nums[i + 2], nums[i + 3], nums[i + 4]);
                    let max = r.max(g).max(b);
                    let min = r.min(g).min(b);
                    self.muted_fg = max.saturating_sub(min) <= 24 && max <= 175;
                    i += 4;
                }
                48 | 58 if i + 2 < nums.len() && nums[i + 1] == 5 => {
                    i += 2;
                }
                48 | 58 if i + 4 < nums.len() && nums[i + 1] == 2 => {
                    i += 4;
                }
                _ => {}
            }
            i += 1;
        }
    }

    fn is_muted(self) -> bool {
        self.dim || self.muted_fg
    }
}

#[derive(Clone, Copy)]
enum PromptPrefix {
    None,
    Marker,
    VerticalBar,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InputProvider {
    PromptMarker,
    Pi,
    OpenCode,
}

fn parse_input_provider(provider: &str) -> InputProvider {
    match provider.trim().to_ascii_lowercase().as_str() {
        "pi" => InputProvider::Pi,
        "opencode" | "open_code" | "open-code" => InputProvider::OpenCode,
        _ => InputProvider::PromptMarker,
    }
}

static PI_SCROLL_DIVIDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[─━═]{2,}\s*[↑↓]\s*\d+\s+more\s*[─━═]{10,}$").unwrap());

static OPENCODE_BOTTOM_BORDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^╹▀{10,}$").unwrap());

fn is_pi_divider(line: &str) -> bool {
    DIVIDER.is_match(line) || PI_SCROLL_DIVIDER.is_match(line)
}

fn prompt_anchor(lines: &[&str], provider: InputProvider) -> Option<usize> {
    match provider {
        InputProvider::PromptMarker => input_prompt(lines),
        InputProvider::Pi => {
            let bottom_idx = lines.iter().rposition(|l| is_pi_divider(l))?;
            if lines.len().saturating_sub(1 + bottom_idx) > 6 {
                return None;
            }
            lines[..bottom_idx].iter().rposition(|l| is_pi_divider(l))
        }
        InputProvider::OpenCode => {
            let bottom_idx = lines
                .iter()
                .rposition(|l| OPENCODE_BOTTOM_BORDER.is_match(l))?;
            if lines.len().saturating_sub(1 + bottom_idx) > 8 {
                return None;
            }
            let mut top_bar = bottom_idx;
            while top_bar > 0 && lines[top_bar - 1].starts_with('┃') {
                top_bar -= 1;
            }
            (bottom_idx - top_bar >= 2).then_some(top_bar)
        }
    }
}

fn line_has_user_text(raw_line: &str, prefix: PromptPrefix) -> bool {
    let bytes = raw_line.as_bytes();
    let mut i = 0;
    let mut style = SgrStyle::default();
    let mut chars: Vec<(char, SgrStyle)> = Vec::new();
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            if i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                let start = i + 2;
                let mut end = start;
                while end < bytes.len() && !(0x40..=0x7e).contains(&bytes[end]) {
                    end += 1;
                }
                if end < bytes.len() {
                    let final_byte = bytes[end];
                    let params = &raw_line[start..end];
                    if final_byte == b'm' {
                        style.apply(params);
                    } else if final_byte == b'C' {
                        let count = params.parse::<usize>().unwrap_or(1).clamp(1, 8);
                        for _ in 0..count {
                            chars.push((' ', style));
                        }
                    }
                    i = end + 1;
                    continue;
                }
            } else if i + 1 < bytes.len() && bytes[i + 1] == b']' {
                i += 2;
                while i < bytes.len() {
                    if bytes[i] == 0x07 {
                        i += 1;
                        break;
                    }
                    if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            i += 1;
            continue;
        }
        let ch = raw_line[i..].chars().next().unwrap();
        i += ch.len_utf8();
        if !ch.is_control() {
            chars.push((ch, style));
        }
    }

    let mut slice = chars.as_slice();
    while let Some(&(c, _)) = slice.first() {
        if c.is_whitespace() || c == '\u{a0}' {
            slice = &slice[1..];
        } else {
            break;
        }
    }
    match prefix {
        PromptPrefix::None => {}
        PromptPrefix::Marker => {
            let Some(&(marker, _)) = slice.first() else {
                return false;
            };
            if !matches!(marker, '>' | '❯' | '›') {
                return false;
            }
            slice = &slice[1..];
            while let Some(&(c, _)) = slice.first() {
                if c.is_whitespace() || c == '\u{a0}' {
                    slice = &slice[1..];
                } else {
                    break;
                }
            }
        }
        PromptPrefix::VerticalBar => {
            let Some(&(marker, _)) = slice.first() else {
                return false;
            };
            if marker != '┃' {
                return false;
            }
            slice = &slice[1..];
            while let Some(&(c, _)) = slice.first() {
                if c.is_whitespace() || c == '\u{a0}' {
                    slice = &slice[1..];
                } else {
                    break;
                }
            }
        }
    }
    while let Some(&(c, _)) = slice.last() {
        if c.is_whitespace() || c == '\u{a0}' {
            slice = &slice[..slice.len() - 1];
        } else {
            break;
        }
    }
    if slice.is_empty() {
        return false;
    }

    let plain: String = slice.iter().map(|(c, _)| *c).collect();
    if is_known_placeholder(&plain) {
        return false;
    }

    let mut normal_non_ws = 0usize;
    let mut muted_non_ws = 0usize;
    let mut inverse_non_ws = 0usize;
    for &(c, st) in slice {
        if c.is_whitespace() || c == '\u{a0}' {
            continue;
        }
        if st.inverse {
            inverse_non_ws += 1;
        } else if st.is_muted() {
            muted_non_ws += 1;
        } else {
            normal_non_ws += 1;
        }
    }
    normal_non_ws > 0 || inverse_non_ws > 1 || (inverse_non_ws == 1 && muted_non_ws == 0)
}

fn draft_input_prompt(lines: &[&str]) -> Option<usize> {
    let i = lines.iter().rposition(|line| is_prompt(line))?;
    let line = lines[i];
    if MENU_OPTION.is_match(line) {
        return None;
    }
    if line.starts_with('>') && line != ">" {
        let chrome = |l: &&str| DIVIDER.is_match(l) || STATUS_HINT.is_match(l);
        if !(lines[..i].last().is_some_and(chrome) || lines[i + 1..].iter().any(chrome)) {
            return None;
        }
    }
    Some(i)
}

fn pi_input_box(pairs: &[(&str, String)], stripped: &[&str]) -> InputBoxState {
    let Some(bottom_idx) = stripped.iter().rposition(|l| is_pi_divider(l)) else {
        return InputBoxState::PromptNotFound;
    };
    if stripped.len().saturating_sub(1 + bottom_idx) > 6 {
        return InputBoxState::PromptNotFound;
    }
    let Some(top_idx) = stripped[..bottom_idx]
        .iter()
        .rposition(|l| is_pi_divider(l))
    else {
        return InputBoxState::PromptNotFound;
    };
    if PI_SCROLL_DIVIDER.is_match(stripped[top_idx])
        || PI_SCROLL_DIVIDER.is_match(stripped[bottom_idx])
    {
        return InputBoxState::Draft;
    }
    for (raw, _) in &pairs[top_idx + 1..bottom_idx] {
        if line_has_user_text(raw, PromptPrefix::None) {
            return InputBoxState::Draft;
        }
    }
    InputBoxState::Empty
}

fn opencode_input_box(pairs: &[(&str, String)], stripped: &[&str]) -> InputBoxState {
    let Some(bottom_idx) = stripped
        .iter()
        .rposition(|l| OPENCODE_BOTTOM_BORDER.is_match(l))
    else {
        return InputBoxState::PromptNotFound;
    };
    if stripped.len().saturating_sub(1 + bottom_idx) > 8 {
        return InputBoxState::PromptNotFound;
    }
    let mut top_bar = bottom_idx;
    while top_bar > 0 && stripped[top_bar - 1].starts_with('┃') {
        top_bar -= 1;
    }
    if bottom_idx - top_bar < 2 {
        return InputBoxState::PromptNotFound;
    }
    let content_end = if stripped[bottom_idx - 1]
        .trim_start_matches('┃')
        .trim()
        .contains('·')
    {
        bottom_idx - 1
    } else {
        bottom_idx
    };
    if content_end <= top_bar {
        return InputBoxState::PromptNotFound;
    }
    for (raw, _) in &pairs[top_bar..content_end] {
        if line_has_user_text(raw, PromptPrefix::VerticalBar) {
            return InputBoxState::Draft;
        }
    }
    InputBoxState::Empty
}

/// Inspect the agent's input box across up to 64 trailing non-empty lines so
/// long multiline drafts do not scroll the prompt marker out of view.
/// Uses provider-specific box recognition (Pi divider box, OpenCode `┃`/`╹▀`
/// box, and `>`/`❯`/`›` prompt markers for Claude/Codex/Agy). When a non-empty
/// screen has no recognizable input box, returns `PromptNotFound` instead of
/// falsely reporting `Empty`.
pub fn inspect_input_box(ansi_screen: &str, provider: &str) -> InputBoxState {
    let mut pairs: Vec<(&str, String)> = ansi_screen
        .rsplit(['\r', '\n'])
        .filter_map(|raw| {
            let clean = strip_ansi(raw);
            let trimmed = clean.trim();
            (!trimmed.is_empty()).then(|| (raw, trimmed.to_owned()))
        })
        .take(64)
        .collect();
    if pairs.is_empty() {
        return InputBoxState::Empty;
    }
    pairs.reverse();
    let stripped: Vec<&str> = pairs.iter().map(|(_, s)| s.as_str()).collect();
    match parse_input_provider(provider) {
        InputProvider::Pi => return pi_input_box(&pairs, &stripped),
        InputProvider::OpenCode => return opencode_input_box(&pairs, &stripped),
        InputProvider::PromptMarker => {}
    }
    let Some(prompt_idx) = draft_input_prompt(&stripped) else {
        return InputBoxState::PromptNotFound;
    };
    if line_has_user_text(pairs[prompt_idx].0, PromptPrefix::Marker) {
        return InputBoxState::Draft;
    }
    if let Some(rel_end) = stripped[prompt_idx + 1..]
        .iter()
        .position(|line| DIVIDER.is_match(line))
    {
        for (raw, _) in &pairs[prompt_idx + 1..prompt_idx + 1 + rel_end] {
            if line_has_user_text(raw, PromptPrefix::None) {
                return InputBoxState::Draft;
            }
        }
    }
    InputBoxState::Empty
}

/// Detect whether the user has typed uncommitted draft text into the agent's
/// input box (or whether a non-empty screen has no visible prompt line, e.g.
/// when a long draft scrolled the prompt off the top of the viewport).
pub fn has_uncommitted_input(ansi_screen: &str, provider: &str) -> bool {
    matches!(
        inspect_input_box(ansi_screen, provider),
        InputBoxState::Draft | InputBoxState::PromptNotFound
    )
}
