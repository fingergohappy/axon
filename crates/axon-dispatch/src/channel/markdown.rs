use axon_proto::{
    address::validate_id,
    v2::{ChannelAppendKind, ChannelAppendRequest},
};

use super::check_size;
use crate::{Error, Result};

fn heading(line: &str, tag: &str) -> bool {
    line.strip_prefix(tag)
        .is_some_and(|tail| tail.is_empty() || tail.starts_with(' '))
        && !line
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
}

fn is_report(line: &str) -> bool {
    heading(line, "## Report") || heading(line, "## 回报")
}

fn headline(status: &str) -> Result<String> {
    let value: String = status
        .split(|c: char| c.is_control() || c.is_whitespace())
        .filter(|word| !word.is_empty())
        .flat_map(|word| std::iter::once(' ').chain(word.chars()))
        .skip(1)
        .take(160)
        .collect();
    if !["DONE:", "BLOCKED:", "QUESTION:"].iter().any(|tag| {
        value
            .strip_prefix(tag)
            .is_some_and(|tail| !tail.trim().is_empty())
    }) {
        return Err(Error::Invalid("expected a report status and summary"));
    }
    Ok(value)
}

// The channel grammar reserves ATX level-two headings for section boundaries.
// Examples inside fenced code must neither open a section nor hide later appends.
fn validate_text(text: &str, initial: bool) -> Result<()> {
    let mut fence: Option<(char, usize)> = None;
    let mut has_task = false;
    let mut needs_status = false;
    for raw in text.split(['\n', '\r']) {
        let line = raw.trim_start_matches(' ');
        if line.trim().is_empty() {
            continue;
        }
        if needs_status {
            headline(raw)?;
            needs_status = false;
            continue;
        }
        if let Some((marker, width)) = fence {
            let rest = line.trim_start_matches(marker);
            if raw.len() - line.len() <= 3
                && line.len() - rest.len() >= width
                && rest.trim().is_empty()
            {
                fence = None;
            }
            continue;
        }
        if raw.len() - line.len() <= 3 && (line.starts_with("```") || line.starts_with("~~~")) {
            let marker = if line.starts_with('~') { '~' } else { '`' };
            let rest = line.trim_start_matches(marker);
            if marker != '`' || !rest.contains('`') {
                fence = Some((marker, line.len() - rest.len()));
            }
            continue;
        }
        let line = line.trim_start();
        if line == "##" || line.starts_with("## ") || line.starts_with("##\t") {
            if !initial {
                return Err(Error::Invalid("unexpected channel section in body"));
            }
            if !has_task && heading(line, "## Task") {
                has_task = true;
            } else if has_task && is_report(line) {
                needs_status = true;
            } else if !has_task || !heading(line, "## Follow-up") {
                return Err(Error::Invalid("unexpected channel heading"));
            }
        }
    }
    if fence.is_some() || needs_status || (initial && !has_task) {
        return Err(Error::Invalid("incomplete channel document"));
    }
    Ok(())
}

pub(super) fn validate_initial(text: &str) -> Result<()> {
    validate_text(text, true)
}

fn validate_request(req: &ChannelAppendRequest) -> Result<()> {
    validate_id(&req.section_id)?;
    check_size(req.heading.len() + req.body.len())?;
    if let Some(status) = &req.status_line {
        check_size(status.len())?;
    }
    if let Some(id) = &req.dispatch_id {
        validate_id(id)?;
    }
    validate_text(&req.body, false)
}

/// Also used by the offline outbox so an undeliverable report is never queued.
pub(crate) fn validate_report(req: &ChannelAppendRequest) -> Result<String> {
    if req.kind != ChannelAppendKind::Report || !is_report(&req.heading) {
        return Err(Error::Invalid("expected ## Report or ## 回报"));
    }
    validate_request(req)?;
    headline(
        req.status_line
            .as_deref()
            .ok_or(Error::Invalid("missing status line"))?,
    )
}

pub(super) fn section(req: &ChannelAppendRequest) -> Result<String> {
    let status = match req.kind {
        ChannelAppendKind::Report => Some(validate_report(req)?),
        ChannelAppendKind::FollowUp => {
            validate_request(req)?;
            if !heading(&req.heading, "## Follow-up") || req.status_line.is_some() {
                return Err(Error::Invalid("invalid follow-up"));
            }
            None
        }
    };
    let mut section = format!("{}\n\n", req.heading);
    if let Some(status) = status {
        section.push_str(&status);
        section.push('\n');
    }
    section.push_str(&req.body);
    if !section.ends_with('\n') {
        section.push('\n');
    }
    Ok(section)
}
