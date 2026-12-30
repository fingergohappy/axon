use super::*;
use crate::{asker::Reply, referral::one_line, way_out::EscKey};
use axon_dispatch::{ApprovalService, PromptState, QuestionService, Referral, ReferralService};
use axon_proto::words;
use axon_providers::NormalizedHookEventType as Event;
use axon_providers::usage::{ScreenActivity, detect_screen_activity, strip_ansi};
use serde_json::Map;
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};

/// What a request is called if the agent does not tell more. One can be from before
/// the language was changed, or from an agent that writes it a little differently.
fn says_nothing(text: &str) -> bool {
    let text = normalize_ws_preserve_case(text);
    let text = text.trim_end_matches(|c: char| {
        c.is_whitespace() || matches!(c, '.' | ':' | '!' | '?' | '…' | '。' | '：' | '！' | '？')
    });
    [
        words::AWAITS_APPROVAL,
        words::AWAITS_INPUT,
        words::AWAITS_CONFIRMATION,
    ]
    .iter()
    .any(|word| word.is(text))
}

fn distinctive_tokens(text: &str) -> Vec<String> {
    const GENERIC: &[&str] = &[
        "permission",
        "approval",
        "approve",
        "allow",
        "proceed",
        "confirm",
        "confirmation",
        "continue",
        "input",
        "waiting",
        "required",
        "needed",
        "requested",
        "tool",
        "command",
        "bash",
        "shell",
        "edit",
        "write",
        "read",
        "run",
        "the",
        "this",
        "for",
        "with",
        "from",
        "into",
        "want",
        "like",
        "claude",
        "codex",
    ];
    let mut out = Vec::new();
    if says_nothing(text) {
        return out;
    }
    for raw in text.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';'
            )
    }) {
        let token = raw.trim_matches(|c: char| matches!(c, '.' | ':' | '!' | '?' | '：' | '。'));
        if token.chars().count() < 3 {
            continue;
        }
        // Ignore short single-dash CLI flags (e.g. `-rf`, `-la`) so shared flags
        // cannot satisfy an approval check for a different command.
        if token.starts_with('-') && !token.starts_with("--") && token.len() <= 4 {
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if GENERIC.contains(&lower.as_str()) {
            continue;
        }
        if !out.contains(&lower) {
            out.push(lower);
        }
    }
    out
}

fn normalize_ws(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn normalize_ws_preserve_case(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn contains_bounded(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let mut start = 0;
    while let Some(pos) = haystack[start..].find(needle) {
        let abs = start + pos;
        let before_ok = haystack[..abs]
            .chars()
            .next_back()
            .is_none_or(|c| !is_word_char(c));
        let after_idx = abs + needle.len();
        let after_ok = haystack[after_idx..]
            .chars()
            .next()
            .is_none_or(|c| !is_word_char(c));
        if before_ok && after_ok {
            return true;
        }
        start = abs + needle.chars().next().map_or(1, char::len_utf8);
    }
    false
}

fn extract_notification_tool(text: &str) -> Option<String> {
    let lower = normalize_ws(text);
    for marker in ["permission to use ", "permission to run "] {
        if let Some(rest) = lower.split(marker).nth(1) {
            let tool = rest
                .split(|c: char| {
                    c.is_whitespace() || matches!(c, '.' | ',' | ':' | '!' | '?' | '(' | ')')
                })
                .find(|s| !s.is_empty())?;
            if tool.chars().count() >= 2 {
                return Some(tool.to_owned());
            }
        }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApprovalPopup {
    pub(crate) body_fingerprint: String,
    pub(crate) tool_name: Option<String>,
    /// Non-header, non-question, non-option lines inside the current popup in screen order
    /// (per-line whitespace normalized, case preserved).
    pub(crate) body_lines: Vec<String>,
    /// The body is exactly the command.
    framed: bool,
}

fn is_horizontal_rule(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }
    let rule_chars = trimmed
        .chars()
        .filter(|&c| matches!(c, '─' | '━' | '═' | '-' | '▀' | '▄'))
        .count();
    rule_chars >= 8 && rule_chars * 2 >= trimmed.chars().count()
}

/// Claude draws one above and one below the command.
fn is_dashed_rule(line: &str) -> bool {
    line.chars().count() >= 8 && line.chars().all(|c| c == '╌')
}

fn is_choice_option_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    let rest = trimmed
        .strip_prefix('❯')
        .or_else(|| trimmed.strip_prefix('›'))
        .or_else(|| trimmed.strip_prefix('>'))
        .unwrap_or(trimmed)
        .trim_start();
    let mut chars = rest.chars();
    matches!(chars.next(), Some('1'..='9'))
        && chars.next() == Some('.')
        && chars.next().is_some_and(char::is_whitespace)
}

fn is_footer_hint_line(line: &str) -> bool {
    let lower = line.trim().to_ascii_lowercase();
    lower.starts_with("esc to cancel")
        || lower.starts_with("enter to confirm")
        || lower.starts_with("tab to ")
        || lower.starts_with("↑/↓")
}

fn is_confirmation_question_line(line: &str) -> bool {
    let lower = line.trim().to_ascii_lowercase();
    let asks = lower.contains('?') || lower.contains("[y/n]") || lower.contains("(y/n)");
    lower.contains("do you want to proceed")
        || lower.contains("would you like to run")
        || lower.contains("do you want to allow")
        || lower.contains("do you want to make this edit")
        || lower.contains("do you want to create ")
        || lower.contains("allow once")
        || lower.contains("allow always")
        || (asks
            && (lower.starts_with("allow ")
                || lower.starts_with("approve ")
                || lower.starts_with("confirm ")))
        || lower.contains("permission to use ")
        || lower.contains("permission to run ")
}

fn strip_box_chrome(line: &str) -> &str {
    line.trim()
        .trim_start_matches(['│', '┃', '║', '❯', '›'])
        .trim_end_matches(['│', '┃', '║'])
        .trim()
}

fn unwrap_tool_call_body(tool_name: &mut Option<String>, body_lines: &mut Vec<String>) {
    if tool_name.is_some() || body_lines.is_empty() {
        return;
    }
    let Some(open) = body_lines[0].find('(') else {
        return;
    };
    let prefix = &body_lines[0][..open];
    if prefix.is_empty()
        || !prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return;
    }
    let tool = prefix.to_ascii_lowercase();
    if body_lines[0].ends_with(')') {
        let inner = normalize_ws_preserve_case(&body_lines[0][open + 1..body_lines[0].len() - 1]);
        *tool_name = Some(tool);
        if inner.is_empty() {
            body_lines.remove(0);
        } else {
            body_lines[0] = inner;
        }
        return;
    }

    let mut depth = 1usize;
    let mut close_loc = None;
    'outer: for (line_idx, line) in body_lines.iter().enumerate() {
        let start = if line_idx == 0 { open + 1 } else { 0 };
        for (rel_idx, ch) in line[start..].char_indices() {
            let abs_idx = start + rel_idx;
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        if line[abs_idx + 1..].trim().is_empty() {
                            close_loc = Some((line_idx, abs_idx));
                        }
                        break 'outer;
                    }
                }
                _ => {}
            }
        }
    }

    if let Some((close_line, close_pos)) = close_loc {
        *tool_name = Some(tool);
        let first_inner = normalize_ws_preserve_case(&body_lines[0][open + 1..]);
        let close_inner = normalize_ws_preserve_case(&body_lines[close_line][..close_pos]);
        if close_inner.is_empty() {
            body_lines.remove(close_line);
        } else {
            body_lines[close_line] = close_inner;
        }
        if first_inner.is_empty() {
            body_lines.remove(0);
        } else {
            body_lines[0] = first_inner;
        }
    } else if body_lines
        .last()
        .is_some_and(|l| l.ends_with('…') || l.ends_with("..."))
    {
        *tool_name = Some(tool);
        let first_inner = normalize_ws_preserve_case(&body_lines[0][open + 1..]);
        if first_inner.is_empty() {
            body_lines.remove(0);
        } else {
            body_lines[0] = first_inner;
        }
    }
}

fn parse_tool_header(line: &str) -> Option<String> {
    let lower = normalize_ws(line);
    for suffix in [" command", " file", " tool"] {
        if let Some(tool) = lower.strip_suffix(suffix)
            && !tool.is_empty()
            && tool
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        {
            return Some(tool.to_owned());
        }
    }
    None
}

/// Isolate the currently active approval popup at the bottom of `clean` (ANSI-stripped)
/// and extract its normalized body fingerprint, tool name, and ordered body lines.
/// Excludes history above dividers and excludes numbered choice option lines (e.g.
/// `2. Yes, and don't ask again for git push commands`).
pub(crate) fn extract_approval_popup(clean: &str) -> Option<ApprovalPopup> {
    let all_lines: Vec<&str> = clean.lines().collect();
    let start_scan = all_lines.len().saturating_sub(40);
    let tail = &all_lines[start_scan..];

    // Find the bottom-most anchor (numbered option line or confirmation question).
    let mut last_option = None;
    let mut last_question = None;
    for (idx, line) in tail.iter().enumerate() {
        let stripped = strip_box_chrome(line);
        if stripped.is_empty() || is_footer_hint_line(stripped) {
            continue;
        }
        if is_choice_option_line(line) {
            last_option = Some(idx);
        } else if is_confirmation_question_line(stripped) {
            last_question = Some(idx);
        }
    }
    let anchor_end = last_option.or(last_question)?;

    // Walk up from `anchor_end` to find the start of this popup.
    let mut popup_start = anchor_end;
    let mut idx = anchor_end;
    while idx > 0 {
        idx -= 1;
        let line = tail[idx];
        let trimmed = line.trim();
        if is_horizontal_rule(trimmed) {
            break;
        }
        if trimmed.starts_with('●') || trimmed.starts_with('⏺') {
            break;
        }
        popup_start = idx;
    }

    let mut content_lines: Vec<String> = Vec::new();
    let mut tool_name: Option<String> = None;
    let mut body_lines: Vec<String> = Vec::new();

    for line in &tail[popup_start..=anchor_end] {
        let stripped = strip_box_chrome(line);
        if stripped.is_empty()
            || is_horizontal_rule(stripped)
            || is_choice_option_line(line)
            || is_footer_hint_line(stripped)
        {
            continue;
        }
        let norm_lower = normalize_ws(stripped);
        if norm_lower.is_empty() {
            continue;
        }
        content_lines.push(norm_lower);
        if is_confirmation_question_line(stripped) {
            continue;
        }
        if tool_name.is_none()
            && body_lines.is_empty()
            && !stripped.starts_with("$ ")
            && let Some(tool) = parse_tool_header(stripped)
        {
            tool_name = Some(tool);
            continue;
        }
        let body_norm = normalize_ws_preserve_case(stripped);
        if !body_norm.is_empty() {
            body_lines.push(body_norm);
        }
    }
    let first = body_lines.iter().position(|l| is_dashed_rule(l));
    let last = body_lines.iter().rposition(|l| is_dashed_rule(l));
    let framed = match (first, last) {
        (Some(first), Some(last)) if first < last => {
            body_lines = body_lines[first + 1..last].to_vec();
            true
        }
        _ => false,
    };
    unwrap_tool_call_body(&mut tool_name, &mut body_lines);
    if let Some(first) = body_lines.first_mut()
        && let Some(rest) = first.strip_prefix("$ ")
    {
        let trimmed = rest.trim().to_owned();
        if trimmed.is_empty() {
            body_lines.remove(0);
        } else {
            *first = trimmed;
        }
    }
    if content_lines.is_empty() {
        return None;
    }
    Some(ApprovalPopup {
        body_fingerprint: content_lines.join("\n"),
        tool_name,
        body_lines,
        framed,
    })
}

fn text_matches_displayed(expected: &str, displayed: &str) -> bool {
    if displayed == expected {
        return true;
    }
    let truncated_prefix = displayed
        .strip_suffix('…')
        .or_else(|| displayed.strip_suffix("..."))
        .map(str::trim);
    if let Some(prefix) = truncated_prefix
        && prefix.chars().count() >= 6
        && expected.starts_with(prefix)
    {
        return true;
    }
    false
}

fn displayed_command_for_approval(
    body_lines: &[String],
    approval_description: &str,
) -> Option<String> {
    if body_lines.is_empty() {
        return None;
    }
    let desc_norm = normalize_ws_preserve_case(approval_description);
    let cmd_lines = if !desc_norm.is_empty() {
        // In Claude's approval popup, `tool_input.description` renders on trailing line(s)
        // immediately after the command block. Strip that trailing block only on whole-line
        // boundaries while keeping at least one command line before it (#70).
        let split_at = (1..body_lines.len()).find(|&idx| {
            let tail = body_lines[idx..].join(" ");
            text_matches_displayed(&desc_norm, &tail)
        });
        match split_at {
            Some(idx) => &body_lines[..idx],
            None => body_lines,
        }
    } else {
        body_lines
    };
    if cmd_lines.is_empty() {
        return None;
    }
    Some(cmd_lines.join(" "))
}

fn approval_matches_screen(clean: &str, approval: &PendingApproval) -> bool {
    const GENERIC_EXACT: &[&str] = &[
        "permission",
        "approval",
        "approve",
        "allow",
        "proceed",
        "confirm",
        "continue",
        "waiting",
        "required",
        "needed",
        "requested",
        "tool",
        "command",
    ];
    let Some(popup) = extract_approval_popup(clean) else {
        return false;
    };

    // 1. Real Claude `Notification(permission_prompt)` carries only a tool name
    //    (e.g. `"Claude needs your permission to use Bash"`) without `tool_input`.
    //    Require BOTH tool match AND exact popup identity match against the
    //    `screen_tail` fingerprint captured when the Notification hook arrived (#68).
    if let Some(tool) = extract_notification_tool(&approval.command)
        .or_else(|| extract_notification_tool(&approval.summary))
    {
        let tool_ok = popup.tool_name.as_deref() == Some(tool.as_str())
            || contains_bounded(&popup.body_fingerprint, &tool);
        let expected_fp = approval.screen_tail.trim();
        return tool_ok && !expected_fp.is_empty() && popup.body_fingerprint == expected_fp;
    }

    // 2. Explicit command / path approval (`PermissionRequest`, Codex `exec_command`, etc.):
    //    compare the whole displayed command block (with known trailing description
    //    separated) against the card command (#68, #70).
    let raw_cmd = approval.command.trim();
    let stripped_cmd = raw_cmd
        .split_once(": ")
        .filter(|(prefix, _)| {
            !prefix.is_empty() && prefix.chars().all(|c| is_word_char(c) || c == '-')
        })
        .map_or(raw_cmd, |(_, rest)| rest.trim());
    let cmd_norm = normalize_ws_preserve_case(stripped_cmd);
    if cmd_norm.chars().count() < 2
        || says_nothing(&cmd_norm)
        || GENERIC_EXACT.contains(&cmd_norm.to_ascii_lowercase().as_str())
    {
        return false;
    }
    // With a frame around the command, the description is not in it.
    let description = if popup.framed {
        ""
    } else {
        &approval.description
    };
    let Some(displayed_cmd) = displayed_command_for_approval(&popup.body_lines, description) else {
        return false;
    };
    text_matches_displayed(&cmd_norm, &displayed_cmd)
}

fn question_matches_screen(clean: &str, question: &PendingQuestion) -> bool {
    let screen_lower = clean.to_ascii_lowercase();
    if !question.questions.is_empty() {
        return still_open(clean, question)
            && question.questions.iter().any(|q| {
                let q_text = q.question.trim();
                let prompt_match = q_text.chars().count() >= 4
                    && screen_lower.contains(&q_text.to_ascii_lowercase());
                let option_matches = q
                    .options
                    .iter()
                    .filter(|o| {
                        let label = o.label.trim();
                        !label.is_empty() && screen_lower.contains(&label.to_ascii_lowercase())
                    })
                    .count();
                prompt_match || option_matches >= 2
            });
    }
    let tokens = distinctive_tokens(&question.title);
    !tokens.is_empty() && tokens.iter().any(|t| screen_lower.contains(t))
}

async fn verify_prompt_screen(
    m: &Mesh,
    r: &SessionRecord,
    matches: impl FnOnce(&str) -> bool,
) -> Result<()> {
    if m.observer.is_some() {
        return Ok(());
    }
    let raw = m
        .mux
        .peek_capture(&r.session.pane_id, 40, true)
        .await
        .map_err(|_| error(ERR_SCREEN_UNAVAILABLE, "terminal screen unavailable"))?;
    let clean = strip_ansi(&raw);
    let provider_id = format!("{:?}", r.session.provider).to_ascii_lowercase();
    if detect_screen_activity(&clean, &provider_id) != ScreenActivity::Waiting {
        return Err(error(
            ERR_PROMPT_NOT_WAITING,
            "terminal is no longer showing a waiting prompt",
        ));
    }
    if !matches(&clean) {
        return Err(error(
            ERR_PROMPT_MISMATCH,
            "terminal prompt does not match this request; handle it in the terminal",
        ));
    }
    Ok(())
}

fn resolved(
    m: &Mesh,
    mut r: SessionRecord,
    running: bool,
    preview: String,
) -> Result<AgentSession> {
    if !SessionService::new(m.store.clone()).has_pending(&r.session.id, &r.run_id)? {
        r.session.status = if m.dialogs.lock().unwrap().is_open(&r.instance_id.parse()?) {
            SessionStatus::Waiting
        } else if running {
            SessionStatus::Running
        } else {
            SessionStatus::Idle
        };
        r.session.preview = preview;
        r.session.unread_count = 0;
        m.publish_session(&mut r, false, &[])?;
    }
    Ok(r.session)
}

struct Input {
    mesh: Mesh,
    key: PaneKey,
    initial: GateObservation,
    esc: EscKey,
    /// Later keys in the terminal may have closed what was looked at.
    last_key: Option<chrono::DateTime<chrono::Utc>>,
    /// What the user answers.
    request: String,
    /// What else was asked at that time.
    others: Vec<String>,
    /// Whether anything may have reached the terminal.
    is_written: AtomicBool,
    /// Whether Esc has closed it.
    is_dismissed: AtomicBool,
    /// Whether another request, or the user in the terminal, has kept it from
    /// going on.
    is_kept: AtomicBool,
}

impl Input {
    async fn waiting(m: &Mesh, r: &SessionRecord, request: &str) -> Result<Self> {
        let key: PaneKey = r.pane_key.parse()?;
        let instance: InstanceId = r.instance_id.parse()?;
        // Nobody else presses Esc until the answer is given, and it is looked at
        // the dialog only when Esc can follow at once.
        let esc = m.esc_key(&key, &instance).await;
        m.rest_after_esc(&instance).await;
        let last_key = m.last_key(&instance);
        let initial = m.gate_settled(&key, &instance, Sender::User).await;
        let others = m.dialogs.lock().unwrap().requests(&instance);
        if initial.state == GateState::Unknown {
            return Err(error(ERR_SCREEN_UNAVAILABLE, "unverified foreground agent"));
        }
        if m.observer.is_none()
            && !initial
                .run_id
                .as_deref()
                .is_some_and(|id| id.ends_with(&format!(":{}", r.run_id)))
        {
            return Err(error(ERR_CONFLICT, "session run changed"));
        }
        if initial.state != GateState::Waiting {
            return Err(error(ERR_PROMPT_NOT_WAITING, "agent is no longer waiting"));
        }
        Ok(Self {
            mesh: m.clone(),
            key,
            initial,
            esc,
            last_key,
            request: request.to_owned(),
            others,
            is_written: false.into(),
            is_dismissed: false.into(),
            is_kept: false.into(),
        })
    }

    fn asks_something_else(&self) -> anyhow::Error {
        self.is_kept.store(true, Relaxed);
        error(ERR_CONFLICT, "the agent asks something else")
    }

    /// A key could answer what has come up since. Ask right before each one.
    fn check_requests(&self) -> Result<()> {
        let dialogs = self.mesh.dialogs.lock().unwrap();
        let open = dialogs.requests(&self.initial.instance_id);
        let is_known = |id: &String| *id == self.request || self.others.contains(id);
        if open.iter().all(is_known) {
            return Ok(());
        }
        Err(self.asks_something_else())
    }

    /// With the question gone, any other request gets the text that is typed
    /// next. Ask before Esc, when all can stay as it is, and after it.
    async fn check_alone(&self, r: &SessionRecord) -> Result<()> {
        let (session, run) = (r.session.id.clone(), r.run_id.clone());
        let instance = self.initial.instance_id.clone();
        let open = self.mesh.db(move |m| {
            let mut open = SessionService::new(m.store.clone()).open_requests(&session, &run)?;
            open.extend(m.dialogs.lock().unwrap().requests(&instance));
            Ok(open)
        });
        if open.await?.iter().all(|id| *id == self.request) {
            return Ok(());
        }
        Err(self.asks_something_else())
    }

    /// Whether it is as open as before, although the answer has failed.
    fn is_still_asked(&self) -> bool {
        let is_kept = self.is_kept.load(Relaxed);
        !self.is_dismissed.load(Relaxed) && (is_kept || !self.is_written.load(Relaxed))
    }

    async fn press_esc(&self) -> Result<()> {
        #[cfg(test)]
        self.mesh.pause("before Esc").await;
        self.check_requests()?;
        let written = self.mesh.write_esc(&self.esc, self.last_key).await;
        if matches!(written, Ok(false)) {
            self.is_kept.store(true, Relaxed);
            return Err(error(ERR_CONFLICT, "the terminal is in use"));
        }
        self.is_written.store(true, Relaxed);
        self.is_dismissed.store(written.is_ok(), Relaxed);
        written.map(drop)
    }

    async fn send(&self, bytes: &[u8]) -> Result<()> {
        self.check_requests()?;
        self.is_written.store(true, Relaxed);
        input(&self.mesh, &self.key, &self.initial.instance_id, bytes).await
    }

    async fn verify(&self, _r: &SessionRecord, dismissed: bool) -> Result<()> {
        let g = self
            .mesh
            .gate_settled(&self.key, &self.initial.instance_id, Sender::User)
            .await;
        if g.state == GateState::Unknown {
            return Err(error(ERR_SCREEN_UNAVAILABLE, "terminal screen unavailable"));
        }
        if g.instance_id != self.initial.instance_id || g.run_id != self.initial.run_id {
            return Err(error(ERR_CONFLICT, "question no longer active"));
        }
        if !dismissed && g.state != GateState::Waiting {
            return Err(error(ERR_PROMPT_NOT_WAITING, "question no longer active"));
        }
        Ok(())
    }
}

/// The process that takes the answer of a lead has gone. The lead never answers
/// by a key: nobody knows what it has seen of the screen.
#[derive(Debug)]
pub(crate) struct NobodyWaits;
impl std::fmt::Display for NobodyWaits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no process waits for the answer")
    }
}
impl std::error::Error for NobodyWaits {}

async fn for_lead(m: &Mesh, referral: &Referral) -> Result<SessionRecord> {
    let (id, run) = (referral.session_id.clone(), referral.run_id.clone());
    let record = m.db(move |m| {
        let record = SessionService::new(m.store.clone()).get(&id)?;
        Ok(record.filter(|r| r.active && r.run_id == run))
    });
    let record = record.await?;
    record.ok_or_else(|| error(ERR_CONFLICT, "the agent has ended"))
}

/// The agent that gave the task decides in place of the user.
#[derive(Clone, Copy)]
pub(super) struct Lead<'a> {
    name: &'a str,
    /// Why it refuses. An answer has none.
    words: &'a str,
    /// As the agent has got them with its task.
    dispatch: &'a str,
    pane: &'a PaneKey,
}

impl Lead<'_> {
    /// The user can see on the card that it was not them.
    fn title(text: String) -> String {
        axon_providers::clip_line(&text, 300)
    }

    /// What it says to its agent. That has to hear why somebody else than the user
    /// speaks here, or it takes this for the words of a stranger.
    fn says(&self, what: &str, then: &str) -> String {
        format!(
            "[axon] dispatch={} from={} | {what}\n\nThis is from {1}, the agent that wrote the task document and gets your report. It is not the user. The user has set Axon up so that requests of a dispatched agent go to the sender of its task first, which can refuse or answer them, but never allow anything. {then}",
            self.dispatch, self.pane
        )
    }

    /// The same once more, in the form in which the task has come. An agent has
    /// good reason to doubt a tool result that speaks for somebody, and some do
    /// not follow it. It reads this right after the result that `says`, and so
    /// never when its turn is over. The result has it all, too.
    async fn note(&self, m: &Mesh, instance: &InstanceId, what: &str, says: &str) {
        if m.dialogs.lock().unwrap().turn_is_over(instance) {
            return;
        }
        let text = format!(
            "[axon] dispatch={} from={} | Follow-up to your running task, {what} | This is from the agent that gave you the task, not from the user. It allows nothing. The tool shows it as an error, but it is the answer of that agent, and newer than the task document. It is no new task: do not repeat what you have already done about it, and send no report of its own",
            self.dispatch, self.pane,
        );
        if !m.mailboxes.put_note(instance, &text, says).await {
            tracing::debug!(dispatch = self.dispatch, "no follow-up");
        }
    }
}

/// The agent goes on, and is told who has refused and why.
pub(crate) async fn refuse_for_lead(m: &Mesh, referral: &Referral, reason: &str) -> Result<()> {
    let record = for_lead(m, referral).await?;
    let body = json!({"permId": referral.request_id, "decision": "deny"});
    let lead = Lead {
        name: &referral.lead_name,
        words: reason,
        dispatch: &referral.dispatch_id,
        pane: &referral.lead,
    };
    approve(m, record, body, Some(lead)).await?;
    Ok(())
}

/// `given`: for each question the number of an option, several with commas, or text.
pub(crate) async fn answer_for_lead(m: &Mesh, referral: &Referral, given: &[String]) -> Result<()> {
    let record = for_lead(m, referral).await?;
    let key = [&record.session.id, &record.run_id, &referral.request_id].map(String::clone);
    let question = m.db(move |m| {
        let service = QuestionService::new(m.store.clone());
        Ok(service.get(&key[0], &key[1], &key[2])?)
    });
    let (_, question) = question
        .await?
        .ok_or_else(|| error(ERR_QUESTION_NOT_FOUND, "question not found"))?;
    let count = question.questions.len();
    if given.len() != count {
        let text = format!("{count} answers are needed, one for each question");
        return Err(error(ERR_BAD_REQUEST, &text));
    }
    let answers: QuestionAnswers = question
        .questions
        .iter()
        .zip(given)
        .map(|(q, text)| (q.id.clone(), chosen(q, text)))
        .collect();
    let body = json!({"askId": referral.request_id, "answers": answers});
    let lead = Lead {
        name: &referral.lead_name,
        words: "",
        dispatch: &referral.dispatch_id,
        pane: &referral.lead,
    };
    answer(m, record, body, Some(lead)).await?;
    Ok(())
}

fn chosen(q: &PromptQuestion, text: &str) -> QuestionAnswer {
    let numbers: Option<Vec<&str>> = text
        .split(',')
        .map(|n| {
            let n = n.trim().parse::<usize>().ok()?.checked_sub(1)?;
            q.options.get(n).map(|o| o.id.as_str())
        })
        .collect();
    let label = q.options.iter().find(|o| o.label == text);
    match numbers.filter(|n| n.len() == 1 || q.multi_select) {
        Some(ids) => QuestionAnswer {
            selected_ids: ids.into_iter().map(str::to_owned).collect(),
            ..Default::default()
        },
        None => QuestionAnswer {
            selected_ids: label.map(|o| o.id.clone()).into_iter().collect(),
            custom_text: if label.is_some() {
                String::new()
            } else {
                text.into()
            },
        },
    }
}

/// `lead`: if it is not the user who refuses this.
pub(super) async fn approve(
    m: &Mesh,
    r: SessionRecord,
    body: Value,
    lead: Option<Lead<'_>>,
) -> Result<Value> {
    let decision = match body["decision"].as_str() {
        Some("allow") => ApprovalStatus::Approved,
        Some("deny") => ApprovalStatus::Denied,
        _ => return Err(error(ERR_BAD_REQUEST, "expected allow or deny")),
    };
    let id = body["permId"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| error(ERR_BAD_REQUEST, "missing permId"))?
        .to_owned();
    let allow = decision == ApprovalStatus::Approved;
    let by_lead = lead.is_some();
    ensure!(!(allow && by_lead), "only the user can allow this");
    let from = lead;
    let lead = from.map(|lead| {
        let title = Lead::title(words::lead_refused(lead.name, lead.words));
        let says = lead.says(
            &format!("The sender of your task refuses this one call: {}", lead.words),
            "The reason is newer than the task document, so follow it where the two differ. If it names another way, take that way now and go on with the task. If it does not, leave this step out, do the others, and report it. Do not get the same effect in a way that the reason does not name.",
        );
        (title, lead.words.to_owned(), says)
    });
    let reply = match &lead {
        Some((_, _, says)) => Reply::Lead(says.clone()),
        None if allow => Reply::Allow,
        None => Reply::Deny,
    };
    let (r, id, approval) = m
        .db(move |m| {
            let a = ApprovalService::new(m.store.clone());
            let (state, mut approval) = a
                .get(&r.session.id, &r.run_id, &id)?
                .ok_or_else(|| error(ERR_APPROVAL_NOT_FOUND, "approval not found"))?;
            if state != PromptState::Pending {
                return Err(error(ERR_CONFLICT, "approval already claimed"));
            }
            let referral =
                ReferralService::new(m.store.clone()).of(&r.session.id, &r.run_id, &id)?;
            if let Some(referral) = referral {
                // The card can say more than the dialog.
                approval.command = referral.command;
            }
            Ok((r, id, approval))
        })
        .await?;
    let asked_for = approval.command.clone();
    let instance: InstanceId = r.instance_id.parse()?;
    let by_hook = m.askers.has_soon(&instance, &id).await;
    let answered = m.dialogs.lock().unwrap().was_answered(&instance, &id);
    let checked = if answered {
        // A key now could go to the next dialog.
        Err(error(ERR_PROMPT_NOT_WAITING, "agent is no longer waiting"))
    } else if by_hook {
        Ok(None)
    } else if by_lead {
        Err(NobodyWaits.into())
    } else {
        match Input::waiting(m, &r, &id).await {
            Ok(writer) => {
                let matches = |clean: &str| approval_matches_screen(clean, &approval);
                let shown = verify_prompt_screen(m, &r, matches).await;
                shown.map(|()| Some(writer))
            }
            Err(error) => Err(error),
        }
    };
    let writer = match checked {
        Ok(writer) => writer,
        Err(reason) => {
            return m
                .db(move |m| {
                    let state = ApprovalService::new(m.store.clone())
                        .get(&r.session.id, &r.run_id, &id)?
                        .map(|(state, _)| state);
                    // From another phone meanwhile.
                    if state != Some(PromptState::Pending) {
                        return Err(error(ERR_CONFLICT, "approval already claimed"));
                    }
                    if answered {
                        let sessions = SessionService::new(m.store.clone());
                        sessions.expire_prompt(&r.session.id, &r.run_id, &id)?;
                    }
                    Err(reason)
                })
                .await;
        }
    };
    if let (Some(from), Some((_, words, says))) = (&from, &lead) {
        let what = format!("on the call that was just refused: {words}");
        from.note(m, &instance, &what, says).await;
    }
    #[cfg(test)]
    m.pause("before the answer").await;
    let (r, id) = m
        .db(move |m| {
            ApprovalService::new(m.store.clone()).claim(&r.session.id, &r.run_id, &id)?;
            Ok((r, id))
        })
        .await?;
    let sent = match &writer {
        Some(writer) if allow => writer.send(b"\r").await,
        Some(writer) => writer.press_esc().await,
        // Only one request can have claimed the approval, so no other takes it.
        None => m
            .askers
            .take(&instance, &id)
            .and_then(|asker| asker.send(reply).ok())
            .ok_or_else(|| error(ERR_PROMPT_NOT_WAITING, "agent is no longer waiting")),
    };
    m.db(move |m| {
        let r = current(m, &r)?;
        let a = ApprovalService::new(m.store.clone());
        if let Err(err) = sent {
            if writer.as_ref().is_some_and(Input::is_still_asked) {
                // If it is over by now, there is nothing to answer again.
                if let Err(error) = a.release(&r.session.id, &r.run_id, &id) {
                    tracing::debug!(%error, "the approval is over");
                }
                return Err(err);
            }
            if by_lead {
                // It has reached nobody, so the user can still answer.
                if let Err(error) = a.release(&r.session.id, &r.run_id, &id) {
                    tracing::debug!(%error, "the approval is over");
                }
                return Err(NobodyWaits.into());
            }
            m.dialogs.lock().unwrap().doubt(&instance, &id);
            a.resolve(
                &r.session.id,
                &r.run_id,
                &id,
                ApprovalStatus::ResolvedTerminal,
            )?;
            if r.session.status == SessionStatus::Waiting {
                resolved(m, r, false, words::APPROVAL_NOT_SENT.into())?;
            }
            return Err(err);
        }
        let key = [&r.session.id, &r.run_id, &id].map(String::as_str);
        match &lead {
            Some((title, reason, _)) => a.refused_by_lead(key, title, reason)?,
            None => a.resolve(&r.session.id, &r.run_id, &id, decision)?,
        }
        // A refusal stops the agent, but not one whose subagent had asked.
        let running = {
            let mut dialogs = m.dialogs.lock().unwrap();
            let subagent = dialogs.settled(&instance, Event::Permission, &id);
            if by_lead {
                dialogs.refused(&instance, &id);
            }
            allow || (subagent || by_lead) && !dialogs.turn_is_over(&instance)
        };
        m.dialog_closed(&instance, true)?;
        let (_, approval) = a
            .get(&r.session.id, &r.run_id, &id)?
            .ok_or(axon_dispatch::Error::NotFound)?;
        let preview = if allow {
            words::allowed(asked_for)
        } else if by_lead {
            words::denied_by_lead(asked_for)
        } else {
            words::denied(asked_for)
        };
        let session = resolved(m, r, running, preview)?;
        Ok(json!({"session":session,"approval":approval}))
    })
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    ask_id: String,
    #[serde(default)]
    answers: QuestionAnswers,
    #[serde(default)]
    cancel: bool,
}

/// `lead`: if it is not the user who answers.
pub(super) async fn answer(
    m: &Mesh,
    r: SessionRecord,
    mut body: Value,
    lead: Option<Lead<'_>>,
) -> Result<Value> {
    if let Some(answers) = body.get_mut("answers").and_then(Value::as_object_mut) {
        for answer in answers.values_mut().filter_map(Value::as_object_mut) {
            answer.entry("selectedIds").or_insert_with(|| json!([]));
        }
    }
    let req: Answer = serde_json::from_value(body)?;
    ensure!(!req.ask_id.is_empty(), "missing askId");
    let (r, req, question) = m
        .db(move |m| {
            let (state, question) = QuestionService::new(m.store.clone())
                .get(&r.session.id, &r.run_id, &req.ask_id)?
                .ok_or_else(|| error(ERR_QUESTION_NOT_FOUND, "question not found"))?;
            if state != PromptState::Pending {
                return Err(error(ERR_CONFLICT, "question already claimed"));
            }
            let referral = ReferralService::new(m.store.clone());
            let referral = referral.of(&r.session.id, &r.run_id, &req.ask_id)?;
            let question = Mesh::as_put(question, referral.as_ref());
            Ok((r, req, question))
        })
        .await?;
    #[cfg(test)]
    m.pause("the question is read").await;
    let provider = provider(m, &r)?;
    let esc = provider.dismiss_question_esc_count(question.questions.len());
    let chat = matches!(m.config.question_answer_mode.as_str(), "chat" | "escape");
    let plan = if req.cancel {
        None
    } else {
        Some(plan(r.session.provider, &question, &req.answers, chat)?)
    };
    let instance: InstanceId = r.instance_id.parse()?;
    let by_hook = m.askers.has_soon(&instance, &req.ask_id).await;
    let is_touched = m.dialogs.lock().unwrap().is_touched(&instance, &req.ask_id);
    let plan = plan.map(|mut plan: Plan| {
        // Its cursor is not where the keys for an option begin.
        if is_touched {
            plan.native.clear();
        }
        plan
    });
    let writer = if by_hook {
        None
    } else if lead.is_some() {
        // Perhaps the user has just answered.
        let state = m.db(move |m| {
            let found = QuestionService::new(m.store.clone());
            Ok(found.get(&r.session.id, &r.run_id, &req.ask_id)?)
        });
        return Err(match state.await? {
            Some((PromptState::Pending, _)) => NobodyWaits.into(),
            _ => error(ERR_CONFLICT, "question already claimed"),
        });
    } else {
        let writer = Input::waiting(m, &r, &req.ask_id).await?;
        if plan.as_ref().is_some_and(|plan| plan.native.is_empty()) {
            writer.check_alone(&r).await?;
        }
        verify_prompt_screen(m, &r, |clean| question_matches_screen(clean, &question)).await?;
        Some(writer)
    };
    let said = replies(&question, &req.answers);
    let from = lead;
    let lead = from.map(|lead| {
        let said = in_order(&question, &said);
        let words = said.iter().map(|(_, answer)| answer.as_str()).collect::<Vec<_>>();
        let lines = said.iter().map(|(asked, answer)| format!("{asked:?} -> {answer}"));
        let lines = lines.collect::<Vec<_>>();
        let says = lead.says(
            &format!("The sender of your task answers your question:\n{}", lines.join("\n")),
            "So this is the answer to your question: go on with it as if it stood in the task document. If you report who has answered, name the sender of the task.",
        );
        let what = format!("the answer to your question: {}", lines.join(" / "));
        (Lead::title(words::lead_answered(lead.name)), words.join(" / "), says, what)
    });
    if let (Some(from), Some((_, _, says, what))) = (&from, &lead) {
        from.note(m, &instance, what, says).await;
    }
    let by_lead = lead.is_some();
    let reply = by_hook.then(|| match (&plan, &lead) {
        (Some(_), Some((_, _, says, _))) => Reply::Lead(says.clone()),
        (Some(_), None) => Reply::Answers(said.clone()),
        (None, _) => Reply::Deny,
    });
    #[cfg(test)]
    m.pause("before the answer").await;
    let asking = instance.clone();
    let (r, req, taken) = m
        .db(move |m| {
            let q = QuestionService::new(m.store.clone());
            q.claim(&r.session.id, &r.run_id, &req.ask_id)?;
            // Only one request can have claimed the question, so no other takes it.
            let taken = reply.map(|reply| {
                m.askers
                    .take(&asking, &req.ask_id)
                    .and_then(|asker| asker.send(reply).ok())
                    .ok_or_else(|| error(ERR_PROMPT_NOT_WAITING, "agent is no longer waiting"))
            });
            // At once: what was said in the terminal may be reported next.
            if by_lead && let Some(Err(_)) = &taken {
                // It has reached nobody, so the user can still answer.
                q.release(&r.session.id, &r.run_id, &req.ask_id)?;
                return Err(NobodyWaits.into());
            }
            if let Some(Err(_)) = &taken {
                q.lost(&r.session.id, &r.run_id, &req.ask_id)?;
                m.dialogs.lock().unwrap().doubt(&asking, &req.ask_id);
            }
            Ok((r, req, taken))
        })
        .await?;
    let sent = match (&writer, plan) {
        (Some(writer), Some(plan)) => plan.execute(&r, writer, &question, esc).await,
        (Some(writer), None) => dismiss(&r, writer, esc).await,
        (None, _) => taken.unwrap_or(Ok(())),
    };
    m.db(move |m| {
        let r = current(m, &r)?;
        let q = QuestionService::new(m.store.clone());
        let id = &req.ask_id;
        if let Err(err) = sent {
            if let Some(writer) = &writer {
                let mut dialogs = m.dialogs.lock().unwrap();
                if writer.is_still_asked() {
                    if writer.is_written.load(Relaxed) {
                        dialogs.touch(&instance, id);
                    }
                    drop(dialogs);
                    if let Err(error) = q.release(&r.session.id, &r.run_id, id) {
                        tracing::debug!(%error, "the question is over");
                    }
                    return Err(err);
                }
                match writer.is_dismissed.load(Relaxed) {
                    true => _ = dialogs.settled(&instance, Event::Question, id),
                    false => dialogs.doubt(&instance, id),
                }
                drop(dialogs);
                q.cancel(&r.session.id, &r.run_id, id)?;
            }
            if r.session.status == SessionStatus::Waiting {
                resolved(m, r, false, words::ANSWER_NOT_SENT.into())?;
            }
            return Err(err);
        }
        let preview = if req.cancel {
            q.cancel(&r.session.id, &r.run_id, id)?;
            words::QUESTION_CANCELLED
        } else {
            let key = [&r.session.id, &r.run_id, id].map(String::as_str);
            match &lead {
                Some((title, words, ..)) => {
                    q.answered_by_lead(key, title, req.answers, words)?;
                    words::ANSWERED_BY_LEAD
                }
                None => {
                    q.answer(&r.session.id, &r.run_id, id, req.answers)?;
                    words::ANSWERED
                }
            }
        };
        let (_, question) = q
            .get(&r.session.id, &r.run_id, id)?
            .ok_or(axon_dispatch::Error::NotFound)?;
        // To skip it stops the agent, but not one whose subagent had asked.
        let running = {
            let mut dialogs = m.dialogs.lock().unwrap();
            let subagent = dialogs.settled(&instance, Event::Question, id);
            if by_hook && (req.cancel || by_lead) {
                dialogs.refused(&instance, id);
            }
            !req.cancel || subagent && !dialogs.turn_is_over(&instance)
        };
        m.dialog_closed(&instance, true)?;
        let session = resolved(m, r, running, preview.into())?;
        Ok(json!({"session":session,"question":question}))
    })
    .await
}

struct Step {
    keys: Vec<&'static [u8]>,
    custom: String,
}
struct Plan {
    native: Vec<Step>,
    chat: String,
}

fn flatten(text: &str) -> String {
    text.split(['\n', '\r'])
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(words::SEMICOLON.get())
        .replace(
            |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'),
            "",
        )
}

// Validate every question before claiming. A partial plan must never select
// options in the first dialog and then fail validation in the second.
fn plan(
    provider: ProviderId,
    q: &PendingQuestion,
    answers: &QuestionAnswers,
    chat: bool,
) -> Result<Plan> {
    ensure!(
        !q.questions.is_empty() && q.questions.len() == answers.len(),
        "incomplete answers"
    );
    let mut native = vec![];
    let mut parts = vec![];
    let mut use_chat = chat || provider == ProviderId::OpenCode;
    let mut custom_only = None;
    for (i, p) in q.questions.iter().enumerate() {
        let a = answers
            .get(&p.id)
            .ok_or_else(|| error(ERR_BAD_REQUEST, "incomplete answers"))?;
        let custom = flatten(&a.custom_text);
        let selected = a
            .selected_ids
            .iter()
            .map(|id| {
                p.options
                    .iter()
                    .position(|o| o.id == *id)
                    .ok_or_else(|| error(ERR_BAD_REQUEST, "invalid option"))
            })
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(
            p.multi_select || selected.len() <= 1,
            "single selection required"
        );
        let mut keys: Vec<&'static [u8]> = vec![];
        let answer = if selected.is_empty() {
            ensure!(!custom.is_empty(), "empty answer");
            use_chat |= provider == ProviderId::Pi;
            if q.questions.len() == 1 {
                custom_only = Some(custom.clone())
            }
            keys.resize(p.options.len(), b"\x1b[B");
            custom.clone()
        } else {
            let mut cur = 0;
            let mut labels = vec![];
            for idx in selected {
                keys.resize(keys.len() + idx - cur, b"\x1b[B");
                if p.multi_select {
                    keys.push(b" ")
                }
                cur = idx;
                labels.push(flatten(&p.options[idx].label));
            }
            let mut answer = labels.join(words::COMMA.get());
            if !custom.is_empty() {
                use_chat = true;
                answer = words::with_addition(answer, &custom)
            }
            answer
        };
        keys.push(b"\r");
        parts.push(format!("{}) {} → {answer}", i + 1, flatten(&p.question)));
        native.push(Step { keys, custom });
    }
    let chat = match custom_only {
        Some(custom) => words::my_answer(custom),
        None => words::my_choice(parts.join(words::SEMICOLON.get())),
    };
    if use_chat {
        native.clear()
    }
    Ok(Plan { native, chat })
}

/// Each question with its answer, in the order in which they were put. The agent
/// has written the questions and the options, so nothing in them may pass for
/// another line.
fn in_order(q: &PendingQuestion, said: &Map<String, Value>) -> Vec<(String, String)> {
    let answer = |p: &PromptQuestion| said.get(&p.question).and_then(Value::as_str);
    let all = q.questions.iter();
    all.map(|p| (one_line(&p.question), one_line(answer(p).unwrap_or(""))))
        .collect()
}

/// The answers as Claude's own dialog gives them. `plan` has checked them.
fn replies(q: &PendingQuestion, answers: &QuestionAnswers) -> Map<String, Value> {
    let mut all = Map::new();
    for p in &q.questions {
        let Some(a) = answers.get(&p.id) else {
            continue;
        };
        let chosen = p.options.iter().filter(|o| a.selected_ids.contains(&o.id));
        let mut chosen: Vec<_> = chosen.map(|o| o.label.as_str()).collect();
        let custom = a.custom_text.trim();
        let answer = if custom.is_empty() || chosen.is_empty() || p.multi_select {
            chosen.extend((!custom.is_empty()).then_some(custom));
            chosen.join(", ")
        } else {
            words::with_addition(chosen.join(", "), custom)
        };
        all.insert(p.question.clone(), answer.into());
    }
    all
}

async fn dismiss(r: &SessionRecord, writer: &Input, count: usize) -> Result<()> {
    for i in 0..count {
        writer
            .mesh
            .rest_after_esc(&writer.initial.instance_id)
            .await;
        // The first may have been enough.
        if i > 0 && writer.verify(r, false).await.is_err() {
            break;
        }
        writer.press_esc().await?;
    }
    Ok(())
}

fn still_open(screen: &str, question: &PendingQuestion) -> bool {
    let lines = screen
        .lines()
        .rev()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(18)
        .collect::<Vec<_>>();
    let footer = lines
        .iter()
        .take(6)
        .copied()
        .collect::<Vec<_>>()
        .join("\n")
        .to_ascii_lowercase();
    let hints = [
        "esc to skip",
        "space to toggle",
        "select all that apply",
        "enter to select",
        "enter to submit",
        "enter to confirm",
        "type your own",
        "type something",
        "submit answers",
    ];
    hints.iter().any(|h| footer.contains(h))
        || question.questions.iter().any(|q| {
            let matched = lines
                .iter()
                .filter(|line| {
                    q.options
                        .iter()
                        .any(|o| !o.label.is_empty() && line.contains(&o.label))
                })
                .count();
            matched >= 2
                || (footer.contains("esc to cancel")
                    && (matched > 0 || screen.contains(&q.question)))
        })
}

impl Plan {
    async fn execute(
        self,
        r: &SessionRecord,
        writer: &Input,
        q: &PendingQuestion,
        esc: usize,
    ) -> Result<()> {
        let capture = || writer.mesh.mux.peek_capture(&r.session.pane_id, 30, false);
        let verify = || writer.verify(r, false);
        let mut count = esc;
        if !self.native.is_empty() {
            for (idx, step) in self.native.iter().enumerate() {
                if idx > 0 {
                    sleep(Duration::from_millis(200)).await;
                    verify().await?
                }
                for (i, key) in step.keys.iter().enumerate() {
                    if i > 0 {
                        sleep(Duration::from_millis(70)).await
                    }
                    writer.send(key).await?;
                }
                if !step.custom.is_empty() {
                    sleep(Duration::from_millis(150)).await;
                    verify().await?;
                    writer.send(format!("{}\r", step.custom).as_bytes()).await?;
                    count = count.max(2);
                }
            }
            if self.native.len() > 1 {
                count = count.max(2);
                if r.session.provider == ProviderId::Claude {
                    sleep(Duration::from_millis(200)).await;
                    if still_open(&capture().await?, q) {
                        verify().await?;
                        writer.send(b"\r").await?
                    }
                }
            }
            sleep(Duration::from_millis(350)).await;
            if !still_open(&capture().await?, q) {
                return Ok(());
            }
            verify().await?;
        }
        writer.check_alone(r).await?;
        dismiss(r, writer, count).await?;
        #[cfg(test)]
        writer.mesh.pause("after Esc").await;
        sleep(Duration::from_millis(250)).await;
        // Esc can close the TUI and leave the same agent idle or running.
        writer.verify(r, true).await?;
        writer.check_alone(r).await?;
        // This is an explicit reply to the claimed question. Keep the
        // general prompt gate closed to queued work until resolution.
        writer
            .send(format!("\x1b[200~{}\x1b[201~\r", self.chat).as_bytes())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lead_gives_numbers_labels_or_its_own_text() {
        let mut q = PromptQuestion {
            options: ["one", "two", "7"]
                .map(|label| PromptQuestionOption {
                    id: format!("opt-{label}"),
                    label: label.into(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        };
        let of = |q: &PromptQuestion, text: &str| {
            let a = chosen(q, text);
            (a.selected_ids.join(" "), a.custom_text)
        };
        assert_eq!(of(&q, "2"), ("opt-two".into(), "".into()));
        assert_eq!(of(&q, "two"), ("opt-two".into(), "".into()));
        // No option has this number, but one has this name.
        assert_eq!(of(&q, "7"), ("opt-7".into(), "".into()));
        assert_eq!(of(&q, "0"), ("".into(), "0".into()));
        assert_eq!(of(&q, "1, 2"), ("".into(), "1, 2".into()));
        assert_eq!(of(&q, "both, please"), ("".into(), "both, please".into()));
        q.multi_select = true;
        assert_eq!(of(&q, "1, 2"), ("opt-one opt-two".into(), "".into()));
    }

    #[test]
    fn native_order_and_chat_fallback() {
        let q = PendingQuestion {
            questions: vec![PromptQuestion {
                id: "pick".into(),
                question: "Pick".into(),
                multi_select: true,
                options: ["a", "b", "c"]
                    .map(|id| PromptQuestionOption {
                        id: id.into(),
                        label: id.into(),
                        ..Default::default()
                    })
                    .into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut answers: QuestionAnswers =
            serde_json::from_value(json!({"pick":{"selectedIds":["c","a","c"]}})).unwrap();
        let p = plan(ProviderId::Claude, &q, &answers, false).unwrap();
        assert_eq!(p.native[0].keys.concat(), b" \x1b[B\x1b[B \r");
        assert!(
            plan(ProviderId::Claude, &q, &answers, true)
                .unwrap()
                .native
                .is_empty()
        );
        let a = answers.get_mut("pick").unwrap();
        a.custom_text = "more\r\n\x1b[201~text".into();
        let p = plan(ProviderId::Claude, &q, &answers, false).unwrap();
        assert!(p.native.is_empty());
        assert!(p.chat.contains("a, c (also: more; "));
        assert!(!p.chat.contains(char::is_control));
        answers
            .get_mut("pick")
            .unwrap()
            .selected_ids
            .push("unknown".into());
        assert!(plan(ProviderId::Claude, &q, &answers, false).is_err());
    }

    #[test]
    fn screen_match_rejects_stale_or_generic_approvals_and_post_esc_draft() {
        let approval_a = PendingApproval {
            perm_id: "a".into(),
            session_id: "node:s".into(),
            command: "rm -rf /tmp/old_dir".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let approval_b = PendingApproval {
            perm_id: "b".into(),
            session_id: "node:s".into(),
            command: "cargo test --workspace".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let generic = PendingApproval {
            perm_id: "g".into(),
            session_id: "node:s".into(),
            command: "".into(),
            summary: "等待授权".into(),
            ..Default::default()
        };
        let screen_b = "Do you want to proceed?\nBash(cargo test --workspace)\n1. Yes\n2. No\n";
        assert!(!approval_matches_screen(screen_b, &approval_a));
        assert!(approval_matches_screen(screen_b, &approval_b));
        assert!(!approval_matches_screen(screen_b, &generic));
        // Nor may the words in it match a screen that happens to have them.
        for summary in [
            "Waiting for approval",
            "Waiting for input",
            "Waiting for confirmation",
            "等待授权",
            "等待输入",
            "等待确认",
            "waiting for input",
            "Waiting  for\ninput.",
            "WAITING FOR CONFIRMATION!",
            "等待输入。",
            "等待授权 ：",
        ] {
            let nameless = PendingApproval {
                summary: summary.into(),
                command: summary.into(),
                ..generic.clone()
            };
            let screen = format!(
                "Do you want to proceed?\nBash({summary} of confirmation)\n1. Yes\n2. No\n"
            );
            assert!(!approval_matches_screen(&screen, &nameless), "{summary}");
            assert!(distinctive_tokens(summary).is_empty(), "{summary}");
        }
        assert!(distinctive_tokens("Input needed: confirmation").is_empty());
        assert_eq!(distinctive_tokens("Input file name"), ["file", "name"]);
        // A command is compared as a whole, so one with these words still matches.
        for command in [
            "input",
            "confirmation",
            "./waiting for input.sh",
            "cat input",
        ] {
            let card = PendingApproval {
                command: command.into(),
                ..approval_a.clone()
            };
            let screen = format!("Do you want to proceed?\nBash({command})\n1. Yes\n2. No\n");
            assert!(approval_matches_screen(&screen, &card), "{command}");
        }

        // Shared command prefix (`cargo test -p foo` vs `cargo test -p bar`) must NOT match.
        let shared_a = PendingApproval {
            perm_id: "sa".into(),
            session_id: "node:s".into(),
            command: "cargo test -p foo".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let shared_b = PendingApproval {
            perm_id: "sb".into(),
            session_id: "node:s".into(),
            command: "cargo test -p bar".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let screen_shared_b = "Do you want to proceed?\nBash(cargo test -p bar)\n1. Yes\n2. No\n";
        assert!(!approval_matches_screen(screen_shared_b, &shared_a));
        assert!(approval_matches_screen(screen_shared_b, &shared_b));

        let esc_draft = "Interrupted by user\n────────────────────\n❯ my unfinished draft\n────────────────────\n";
        assert_ne!(
            detect_screen_activity(esc_draft, "claude"),
            ScreenActivity::Waiting
        );

        // #62: Short commands like `ls -la`, `pwd`, `id` must match bounded on screen
        // and still reject mismatched screens / substring collisions.
        let short_ls = PendingApproval {
            perm_id: "ls".into(),
            session_id: "node:s".into(),
            command: "ls -la".into(),
            summary: "Bash: ls -la".into(),
            ..Default::default()
        };
        let screen_ls = "Do you want to proceed?\nBash(ls -la)\n1. Yes\n2. No\n";
        assert!(approval_matches_screen(screen_ls, &short_ls));
        assert!(!approval_matches_screen(screen_b, &short_ls));

        let short_id = PendingApproval {
            perm_id: "id".into(),
            session_id: "node:s".into(),
            command: "id".into(),
            summary: "Bash: id".into(),
            ..Default::default()
        };
        assert!(!approval_matches_screen(screen_ls, &short_id));
        assert!(approval_matches_screen(
            "Do you want to proceed?\nBash(id)\n1. Yes\n2. No\n",
            &short_id
        ));

        // #68: Substring command attacks must ALL be rejected (exact popup command equality).
        for (card_cmd, screen) in [
            (
                "git push",
                "Do you want to proceed?\nBash(git push --force origin main)\n1. Yes\n2. No\n",
            ),
            (
                "git push",
                "────────────────────────────────────────\n Bash command\n\n   git push --force origin main\n   Push changes\n\n Do you want to proceed?\n ❯ 1. Yes\n   2. Yes, and don't ask again for git push commands\n   3. No\n",
            ),
            (
                "ls",
                "Do you want to proceed?\nBash(ls; rm -rf x)\n1. Yes\n2. No\n",
            ),
            (
                "rm build",
                "Do you want to proceed?\nBash(rm build -rf ../src)\n1. Yes\n2. No\n",
            ),
            // History above popup divider must NOT satisfy a different current popup.
            (
                "ls -la",
                "● Ran Bash(ls -la)\n────────────────────────────────────────\nDo you want to proceed?\nBash(rm -rf /tmp/x)\n1. Yes\n2. No\n",
            ),
        ] {
            let card = PendingApproval {
                perm_id: "attack".into(),
                session_id: "node:s".into(),
                command: card_cmd.into(),
                summary: format!("Bash: {card_cmd}"),
                ..Default::default()
            };
            assert!(
                !approval_matches_screen(screen, &card),
                "must reject mismatched command {card_cmd:?} against screen:\n{screen}"
            );
        }

        // #68: Explicit ellipsis truncation matches long command when prefix >= 6 chars,
        // while rejecting shorter card commands and too-short prefixes.
        let long_push = PendingApproval {
            perm_id: "lp".into(),
            session_id: "node:s".into(),
            command: "git push --force origin main".into(),
            summary: "Bash: git push --force origin main".into(),
            ..Default::default()
        };
        let short_push = PendingApproval {
            perm_id: "sp".into(),
            session_id: "node:s".into(),
            command: "git push".into(),
            summary: "Bash: git push".into(),
            ..Default::default()
        };
        let trunc_screen = "Do you want to proceed?\nBash(git push --force…)\n1. Yes\n2. No\n";
        assert!(approval_matches_screen(trunc_screen, &long_push));
        assert!(!approval_matches_screen(trunc_screen, &short_push));
        assert!(!approval_matches_screen(
            "Do you want to proceed?\nBash(git…)\n1. Yes\n2. No\n",
            &long_push
        ));

        // #62 & #68: Real Claude `Notification(permission_prompt)` without tool_input
        // requires BOTH tool match AND exact popup identity (`screen_tail`).
        let ls_fp = extract_approval_popup(screen_ls).unwrap().body_fingerprint;
        let claude_notif_bash = PendingApproval {
            perm_id: "n-bash".into(),
            session_id: "node:s".into(),
            command: "Claude needs your permission to use Bash".into(),
            summary: "Claude needs your permission to use Bash".into(),
            screen_tail: ls_fp,
            ..Default::default()
        };
        let screen_other_bash = "Do you want to proceed?\nBash(rm -rf /tmp/x)\n1. Yes\n2. No\n";
        let screen_edit = "Do you want to proceed?\nEdit(src/main.rs)\n1. Yes\n2. No\n";
        assert!(approval_matches_screen(screen_ls, &claude_notif_bash));
        assert!(!approval_matches_screen(
            screen_other_bash,
            &claude_notif_bash
        ));
        assert!(!approval_matches_screen(screen_edit, &claude_notif_bash));
        // Empty screen_tail (couldn't verify popup identity at hook time) -> fail closed!
        let unverified_notif = PendingApproval {
            screen_tail: String::new(),
            ..claude_notif_bash
        };
        assert!(!approval_matches_screen(screen_ls, &unverified_notif));
    }

    #[test]
    fn approval_matches_screen_compares_whole_command_and_separates_description() {
        let card = |command: &str, description: &str| PendingApproval {
            perm_id: "p70".into(),
            session_id: "node:s".into(),
            command: command.into(),
            summary: format!("Bash: {command}"),
            description: description.into(),
            ..Default::default()
        };

        // #70 Case 1: Multi-line script where one line matches the card command.
        let multiline_screen = "\
────────────────────────────────────────
 Bash command

   rm -rf ../src
   make test
   Clean and test

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(!approval_matches_screen(
            multiline_screen,
            &card("make test", "Clean and test")
        ));
        assert!(!approval_matches_screen(
            multiline_screen,
            &card("make test", "")
        ));
        assert!(approval_matches_screen(
            multiline_screen,
            &card("rm -rf ../src\nmake test", "Clean and test")
        ));

        // Claude 2.1.358 frames the command and adds warnings of its own.
        let framed = |command: &str| {
            let rule = "╌".repeat(60);
            format!(
                "● Bash(old)\n{}\n Bash command\n Clean and test\n{rule}\n{command}\n{rule}\n Claude Code can't be sure it read this command.\n ⚠ Claude Code will automatically block this request in 1:57\n Do you want to proceed?\n ❯ 1. Yes\n   2. No\n",
                "─".repeat(60)
            )
        };
        let screen = framed(" rm -rf ../src\n make test");
        assert!(approval_matches_screen(
            &screen,
            &card("rm -rf ../src\nmake test", "Clean and test")
        ));
        assert!(!approval_matches_screen(
            &screen,
            &card("make test", "Clean and test")
        ));
        assert!(!approval_matches_screen(
            &framed(" make test\n Clean and test"),
            &card("make test", "Clean and test")
        ));

        // #70 Case 2: Description line happens to equal the card command.
        let desc_equals_cmd_screen = "\
────────────────────────────────────────
 Bash command

   git push --force origin main
   git push

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(!approval_matches_screen(
            desc_equals_cmd_screen,
            &card("git push", "")
        ));
        assert!(!approval_matches_screen(
            desc_equals_cmd_screen,
            &card("git push", "git push")
        ));
        assert!(approval_matches_screen(
            desc_equals_cmd_screen,
            &card("git push --force origin main", "git push")
        ));

        // #70 Case 3: Same long command soft-wrapped onto two lines.
        let full_cmd = "cargo test --workspace --features quic --offline --locked -- --nocapture";
        let wrapped_screen = "\
────────────────────────────────────────
 Bash command

   cargo test --workspace --features quic
   --offline --locked -- --nocapture
   Run tests

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(approval_matches_screen(
            wrapped_screen,
            &card(full_cmd, "Run tests")
        ));
        // Without description (cannot separate command from description) -> fail closed.
        assert!(!approval_matches_screen(
            wrapped_screen,
            &card(full_cmd, "")
        ));
        // Wrong description -> fail closed.
        assert!(!approval_matches_screen(
            wrapped_screen,
            &card(full_cmd, "Build only")
        ));
        // Wrapped screen without description line + card without description -> match.
        let wrapped_no_desc_screen = "\
────────────────────────────────────────
 Bash command

   cargo test --workspace --features quic
   --offline --locked -- --nocapture

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(approval_matches_screen(
            wrapped_no_desc_screen,
            &card(full_cmd, "")
        ));

        // Extra edge cases:
        // 1. Multi-line wrapped description.
        let wrapped_desc_screen = "\
────────────────────────────────────────
 Bash command

   cargo test --workspace --features quic
   --offline --locked -- --nocapture
   Run workspace tests
   with QUIC enabled

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(approval_matches_screen(
            wrapped_desc_screen,
            &card(full_cmd, "Run workspace tests with QUIC enabled")
        ));
        assert!(!approval_matches_screen(
            wrapped_desc_screen,
            &card(full_cmd, "Run workspace tests")
        ));

        // 2. Case mismatch must be rejected.
        let case_screen = "\
────────────────────────────────────────
 Bash command

   rm -rf Build
   Clean output

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(!approval_matches_screen(
            case_screen,
            &card("rm -rf build", "Clean output")
        ));
        assert!(approval_matches_screen(
            case_screen,
            &card("rm -rf Build", "Clean output")
        ));

        // 3. Mid-token newline must NOT collapse spaces between separate tokens.
        let split_token_screen = "\
────────────────────────────────────────
 Bash command

   rm -rf /tmp/
   foo

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(!approval_matches_screen(
            split_token_screen,
            &card("rm -rf /tmp/foo", "")
        ));

        // 4. Description starting with "Allow " must not be swallowed as a question line.
        let allow_desc_screen = "\
────────────────────────────────────────
 Bash command

   sudo ufw allow 8080
   Allow local port 8080

 Do you want to proceed?
 ❯ 1. Yes
   2. No
";
        assert!(approval_matches_screen(
            allow_desc_screen,
            &card("sudo ufw allow 8080", "Allow local port 8080")
        ));
        assert!(!approval_matches_screen(
            allow_desc_screen,
            &card("sudo ufw allow 8080", "")
        ));
    }

    #[tokio::test]
    async fn unverified_pane_approve_leaves_pending_card_unclaimed() {
        use axon_dispatch::{Store, WorkspaceTreeService};
        use axon_mux::NativePtyBackend;
        use axon_proto::config::NodeConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg = NodeConfig {
            node_id: "node".into(),
            db_path: dir.path().join("axon.db").display().to_string(),
            unix_socket: dir.path().join("axon.sock").display().to_string(),
            ..Default::default()
        };
        let store = Store::open(&cfg.db_path, "node").unwrap();
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone()).unwrap();
        let mux = NativePtyBackend::new(
            "node",
            dir.path().join("shims"),
            dir.path().join("axon.sock"),
            std::env::current_exe().unwrap(),
        )
        .unwrap();
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _worker) = Mesh::new(
            cfg,
            Default::default(),
            store.clone(),
            channels,
            mux,
            stop_rx,
            None,
        )
        .unwrap();

        let tree = WorkspaceTreeService::new(store.clone());
        tree.create_session("s1", "main").unwrap();
        let created = tree.create_window("s1", "w1", "W1", "p1").unwrap();

        let approval_a = PendingApproval {
            perm_id: "perm-a".into(),
            session_id: "node:s1".into(),
            command: "rm -rf /tmp/stale_target".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let record = SessionRecord {
            pane_key: "node:p1".into(),
            instance_id: created.instance_id.to_string(),
            run_id: "run-1".into(),
            native_session_id: "nat-1".into(),
            active: true,
            deferred_done_at: None,
            state_known: false,
            process: String::new(),
            hook_at: None,
            transcript_path: String::new(),
            session: serde_json::from_value(json!({
                "id": "node:s1", "title": "", "shortTitle": "", "taskTitle": "", "provider": "claude",
                "machineId": "node", "branch": "", "paneId": "p1", "paneCoord": "", "cwd": "",
                "modelId": "", "modelLabel": "", "modelShort": "", "effort": "",
                "ctxPct": 0, "quotaText": "", "quotaPct": 0, "quotas": [], "status": "waiting",
                "attached": true, "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
                "updatedAt": chrono::Utc::now(), "queuePaused": false, "queue": [],
                "supportsSendNow": false
            }))
            .unwrap(),
        };
        SessionService::new(store.clone()).upsert(&record).unwrap();

        let approvals = ApprovalService::new(store.clone());
        approvals.create("run-1", &approval_a).unwrap();

        let err = approve(
            &mesh,
            record,
            json!({"permId": "perm-a", "decision": "allow"}),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("unverified") || err.to_string().contains("no longer"),
            "{err}"
        );
        let resp = crate::rest::failure(err);
        assert_eq!(resp.status(), http::StatusCode::CONFLICT);
        let body = axum::body::to_bytes(resp.into_body(), 16 * 1024)
            .await
            .unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["error"]["code"], "screen_unavailable", "{val}");
        assert_eq!(
            approvals
                .get("node:s1", "run-1", "perm-a")
                .unwrap()
                .unwrap()
                .0,
            PromptState::Pending
        );
    }

    #[tokio::test]
    async fn unverified_pane_answer_leaves_pending_question_unclaimed() {
        use axon_dispatch::{Store, WorkspaceTreeService};
        use axon_mux::NativePtyBackend;
        use axon_proto::config::NodeConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg = NodeConfig {
            node_id: "node".into(),
            db_path: dir.path().join("axon.db").display().to_string(),
            unix_socket: dir.path().join("axon.sock").display().to_string(),
            ..Default::default()
        };
        let store = Store::open(&cfg.db_path, "node").unwrap();
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone()).unwrap();
        let mux = NativePtyBackend::new(
            "node",
            dir.path().join("shims"),
            dir.path().join("axon.sock"),
            std::env::current_exe().unwrap(),
        )
        .unwrap();
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _worker) = Mesh::new(
            cfg,
            Default::default(),
            store.clone(),
            channels,
            mux,
            stop_rx,
            None,
        )
        .unwrap();

        let tree = WorkspaceTreeService::new(store.clone());
        tree.create_session("s1", "main").unwrap();
        let created = tree.create_window("s1", "w1", "W1", "p1").unwrap();

        let question_a = PendingQuestion {
            ask_id: "ask-a".into(),
            session_id: "node:s1".into(),
            title: "Pick one".into(),
            questions: vec![PromptQuestion {
                id: "q1".into(),
                question: "Pick".into(),
                multi_select: false,
                options: vec![PromptQuestionOption {
                    id: "opt-1".into(),
                    label: "one".into(),
                    description: String::new(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let record = SessionRecord {
            pane_key: "node:p1".into(),
            instance_id: created.instance_id.to_string(),
            run_id: "run-1".into(),
            native_session_id: "nat-1".into(),
            active: true,
            deferred_done_at: None,
            state_known: false,
            process: String::new(),
            hook_at: None,
            transcript_path: String::new(),
            session: serde_json::from_value(json!({
                "id": "node:s1", "title": "", "shortTitle": "", "taskTitle": "", "provider": "claude",
                "machineId": "node", "branch": "", "paneId": "p1", "paneCoord": "", "cwd": "",
                "modelId": "", "modelLabel": "", "modelShort": "", "effort": "",
                "ctxPct": 0, "quotaText": "", "quotaPct": 0, "quotas": [], "status": "waiting",
                "attached": true, "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
                "updatedAt": chrono::Utc::now(), "queuePaused": false, "queue": [],
                "supportsSendNow": false
            }))
            .unwrap(),
        };
        SessionService::new(store.clone()).upsert(&record).unwrap();

        let questions = QuestionService::new(store.clone());
        questions.create("run-1", &question_a).unwrap();

        let err = answer(
            &mesh,
            record,
            json!({"askId": "ask-a", "answers": {"q1": {"selectedIds": ["opt-1"]}}}),
            None,
        )
        .await
        .unwrap_err();
        let resp = crate::rest::failure(err);
        assert_eq!(resp.status(), http::StatusCode::CONFLICT);
        let body = axum::body::to_bytes(resp.into_body(), 16 * 1024)
            .await
            .unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["error"]["code"], "screen_unavailable", "{val}");
        assert_eq!(
            questions
                .get("node:s1", "run-1", "ask-a")
                .unwrap()
                .unwrap()
                .0,
            PromptState::Pending
        );
    }
}
