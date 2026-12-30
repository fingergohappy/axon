use axon_proto::{
    address::validate_id,
    v2::{ChannelAppendKind, ChannelAppendRequest},
    words::known::REPORT_HEADINGS,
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
    REPORT_HEADINGS.iter().any(|tag| heading(line, tag))
}

fn one_line(text: &str) -> String {
    text.split(|c: char| c.is_control() || c.is_whitespace())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// All of a status that is too long for the headline, unless the body has it.
fn rest_of(status: &str, headline: &str, body: &str) -> Option<String> {
    let line = one_line(status);
    let said = line.split_once(':').map_or("", |(_, said)| said.trim());
    if line == headline || one_line(body).contains(said) {
        return None;
    }
    let is_hidden = |c: char| c.is_control() && !matches!(c, '\n' | '\r' | '\t');
    Some(embed(&status.trim().replace(is_hidden, " ")))
}

fn headline(status: &str) -> Result<String> {
    let value: String = one_line(status).chars().take(160).collect();
    if !["DONE:", "BLOCKED:", "QUESTION:"].iter().any(|tag| {
        value
            .strip_prefix(tag)
            .is_some_and(|tail| !tail.trim().is_empty())
    }) {
        return Err(Error::Invalid("expected a report status and summary"));
    }
    Ok(value)
}

/// Fence state while walking lines, shared by everything that has to tell a
/// real heading from an example inside a code block.
#[derive(Default)]
struct Fences(Option<(char, usize)>);

impl Fences {
    /// True for a line that opens, closes or lies inside a fenced block.
    fn covers(&mut self, raw: &str) -> bool {
        let line = raw.trim_start_matches(' ');
        let shallow = raw.len() - line.len() <= 3;
        if let Some((marker, width)) = self.0 {
            let rest = line.trim_start_matches(marker);
            if shallow && line.len() - rest.len() >= width && rest.trim().is_empty() {
                self.0 = None;
            }
            return true;
        }
        if shallow && (line.starts_with("```") || line.starts_with("~~~")) {
            let marker = if line.starts_with('~') { '~' } else { '`' };
            let rest = line.trim_start_matches(marker);
            if marker != '`' || !rest.contains('`') {
                self.0 = Some((marker, line.len() - rest.len()));
            }
            return true;
        }
        false
    }
}

fn level_two(line: &str) -> bool {
    let line = line.trim_start();
    line == "##" || line.starts_with("## ") || line.starts_with("##\t")
}

/// Lines outside fenced code, for looking up a status marker.
pub fn prose_lines(text: &str) -> Vec<&str> {
    let mut fences = Fences::default();
    text.split(['\n', '\r'])
        .filter(|line| !fences.covers(line))
        .collect()
}

/// Rewrite arbitrary Markdown so that it is accepted as the body of a section:
/// demote reserved headings and close a block that was left open.
pub fn embed(text: &str) -> String {
    let mut fences = Fences::default();
    let mut out = String::with_capacity(text.len());
    for line in text.replace("\r\n", "\n").replace('\r', "\n").split('\n') {
        if !fences.covers(line) && level_two(line) {
            let indent = line.len() - line.trim_start().len();
            out.push_str(&line[..indent]);
            out.push('#');
            out.push_str(&line[indent..]);
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    if let Some((marker, width)) = fences.0 {
        out.extend(std::iter::repeat_n(marker, width));
        out.push('\n');
    }
    out
}

/// Split a channel document at its section headings. The first part also holds
/// everything above the first heading, so the parts concatenate to the input.
pub fn sections(document: &str) -> Vec<&str> {
    let mut fences = Fences::default();
    let mut starts = vec![0];
    let mut at = 0;
    let mut first = true;
    for line in document.split_inclusive('\n') {
        if !fences.covers(line.trim_end_matches(['\n', '\r'])) && level_two(line) {
            if !first {
                starts.push(at);
            }
            first = false;
        }
        at += line.len();
    }
    starts
        .iter()
        .enumerate()
        .map(|(i, &start)| &document[start..starts.get(i + 1).copied().unwrap_or(at)])
        .collect()
}

pub fn is_report_section(section: &str) -> bool {
    section.lines().next().is_some_and(is_report)
}

// The channel grammar reserves ATX level-two headings for section boundaries.
// Examples inside fenced code must neither open a section nor hide later appends.
fn validate_text(text: &str, initial: bool) -> Result<()> {
    let mut fences = Fences::default();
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
        if fences.covers(raw) {
            continue;
        }
        let line = line.trim_start();
        if level_two(line) {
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
    if fences.0.is_some() || needs_status || (initial && !has_task) {
        return Err(Error::Invalid("incomplete channel document"));
    }
    Ok(())
}

pub(super) fn validate_initial(text: &str) -> Result<()> {
    validate_text(text, true)
}

fn validate_request(req: &ChannelAppendRequest) -> Result<()> {
    validate_id(&req.section_id)?;
    // All of it goes into the document.
    let status = req.status_line.as_ref().map_or(0, String::len);
    check_size(req.heading.len() + req.body.len() + status)?;
    if let Some(id) = &req.dispatch_id {
        validate_id(id)?;
    }
    validate_text(&req.body, false)
}

/// Also used by the offline outbox so an undeliverable report is never queued.
pub(crate) fn validate_report(req: &ChannelAppendRequest) -> Result<String> {
    if req.kind != ChannelAppendKind::Report || !is_report(&req.heading) {
        return Err(Error::Invalid("expected ## Report"));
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
        let all = req.status_line.as_deref().unwrap_or_default();
        if let Some(all) = rest_of(all, &status, &req.body) {
            section.push_str(&format!("\n{all}\n"));
        }
    }
    section.push_str(&req.body);
    if !section.ends_with('\n') {
        section.push('\n');
    }
    Ok(section)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_text_is_always_a_valid_body() {
        let text = "## Summary\r\nok\n  ## Indented\n```md\n## kept\n```\n##\n### fine\n#hash\n~~~sh\n## open";
        assert!(validate_text(text, false).is_err());
        let body = embed(text);
        validate_text(&body, false).unwrap();
        assert_eq!(
            body,
            "### Summary\nok\n  ### Indented\n```md\n## kept\n```\n###\n### fine\n#hash\n~~~sh\n## open\n~~~\n"
        );
        assert_eq!(prose_lines("a\n```\nDONE: x\n```\nb"), ["a", "b"]);
    }

    #[test]
    fn a_long_status_is_kept_in_full() {
        let report = |status: &str, body: &str| ChannelAppendRequest {
            dispatch_id: None,
            round: None,
            section_id: "s".into(),
            kind: ChannelAppendKind::Report,
            heading: "## Report".into(),
            body: body.into(),
            status_line: Some(status.into()),
        };
        let write = |status: &str, body: &str| section(&report(status, body)).unwrap();
        let short = "DONE: 好";
        assert_eq!(write(short, "why"), "## Report\n\nDONE: 好\nwhy\n");

        // An agent has put its whole report there.
        let long = format!(
            "DONE: all steps\n\n## Step 1\n{}\x1b[2J\n```\nlast words",
            "测".repeat(200)
        );
        let cut = validate_report(&report(&long, "")).unwrap();
        assert_eq!(cut.chars().count(), 160);
        let text = write(&long, "evidence");
        assert!(text.starts_with(&format!(
            "## Report\n\n{cut}\n\nDONE: all steps\n\n### Step 1\n"
        )));
        assert!(text.contains(&"测".repeat(200)) && text.contains("last words"));
        assert!(!text.contains('\x1b'));
        let document = format!("## Task\nx\n\n{text}");
        validate_initial(&document).unwrap();
        assert_eq!(sections(&document).len(), 2);

        // Refused before it is queued, not when it is written.
        let half = "x".repeat(super::super::MAX_DOCUMENT_BYTES / 2);
        assert!(validate_report(&report(&format!("DONE: {half}"), &half)).is_err());

        // A worker's report has the line in its body already.
        let line = "word ".repeat(60);
        let text = write(&format!("DONE: {line}"), &format!("**DONE:** {line}\nmore"));
        assert_eq!(text.matches(line.trim()).count(), 1, "{text}");
    }

    #[test]
    fn sections_split_at_real_headings_only() {
        let doc = "# T\n\n## Task — a\nx\n```\n## Report\n```\n\n## Follow-up\ny\n\n## Report\n\nDONE: z\n";
        let parts = sections(doc);
        assert_eq!(parts.concat(), doc);
        assert_eq!(parts.len(), 3);
        assert!(parts[0].starts_with("# T") && parts[0].contains("```\n\n"));
        assert_eq!(parts[1], "## Follow-up\ny\n\n");
        assert!(is_report_section(parts[2]) && !is_report_section(parts[1]));
        assert_eq!(sections("plain"), ["plain"]);
    }
}
