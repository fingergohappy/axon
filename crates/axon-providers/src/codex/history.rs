use super::{field, first, tools};
use crate::{ChatEntry, INTERRUPT, clip_line};
use serde_json::Value;

fn images(mut text: String, n: usize) -> String {
    if n > 0 {
        if !text.is_empty() {
            text.push('\n')
        }
        if n == 1 {
            text.push_str("[图片]")
        } else {
            text.push_str(&format!("[图片 ×{n}]"))
        }
    }
    text
}

fn content(v: &Value, user: bool) -> String {
    if let Some(s) = v.as_str() {
        return s.trim().into();
    }
    let mut count = 0;
    let mut parts = Vec::new();
    for part in v.as_array().into_iter().flatten() {
        match field(part, "type").to_ascii_lowercase().as_str() {
            "text" | "input_text" | "output_text" => {
                let text = field(part, "text");
                if !text.is_empty() {
                    parts.push(text)
                }
            }
            "image" | "local_image" | "input_image" if user => count += 1,
            _ => {}
        }
    }
    images(parts.join("\n"), count)
}

pub(super) fn text_parts(v: &Value, sep: &str) -> String {
    if let Some(s) = v.as_str() {
        return s.trim().into();
    }
    v.as_array()
        .into_iter()
        .flatten()
        .map(|part| part.as_str().unwrap_or_else(|| field(part, "text")).trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(sep)
}

fn record(rec: &Value) -> Option<ChatEntry> {
    let p = &rec["payload"];
    let ts = field(rec, "timestamp");
    let mut entry = ChatEntry {
        ts: ts.into(),
        ..Default::default()
    };
    if field(rec, "type") == "event_msg"
        && field(p, "type") == "turn_aborted"
        && field(p, "reason") == "interrupted"
    {
        entry.role = INTERRUPT.into();
        return Some(entry);
    }
    // event_msg is the user-visible input. The response_item copy can also
    // contain synthetic instructions and embedded image data.
    let (role, text) = match (field(rec, "type"), field(p, "type")) {
        ("event_msg", "item_completed") if p["item"]["type"] == "UserMessage" => {
            ("user", content(&p["item"]["content"], true))
        }
        ("event_msg", "item_completed") if p["item"]["type"] == "FileChange" => {
            return tools::file_change(&p["item"], ts);
        }
        ("event_msg", "item_completed") if p["item"]["type"] == "SubAgentActivity" => {
            return tools::subagent_activity(&p["item"], ts);
        }
        ("event_msg", "user_message") => {
            let count = ["images", "local_images"]
                .iter()
                .map(|&k| p[k].as_array().map_or(0, Vec::len))
                .sum();
            ("user", images(field(p, "message").into(), count))
        }
        ("event_msg", "error") => {
            let message = first(p, &["message", "error"]);
            if message.is_empty() {
                return None;
            }
            entry.is_final = Some(true);
            entry.is_error = true;
            ("assistant", format!("⚠️ {message}"))
        }
        ("response_item", "message") if p["role"] == "assistant" => {
            entry.is_final = Some(!field(p, "phase").eq_ignore_ascii_case("commentary"));
            ("assistant", content(&p["content"], false))
        }
        ("response_item", "reasoning") => {
            ("thinking", clip_line(&text_parts(&p["summary"], " "), 140))
        }
        ("response_item", "function_call" | "custom_tool_call") => return tools::call(p, ts),
        ("response_item", "function_call_output" | "custom_tool_call_output") => {
            return tools::result(p, ts);
        }
        _ => return None,
    };
    entry.role = role.into();
    entry.text = text;
    (!entry.text.is_empty()).then_some(entry)
}

pub(super) fn parse_indexed(lines: &[crate::transcript_io::RawLine]) -> Vec<ChatEntry> {
    let mut entries = parse_live(lines);
    entries.retain(|e| e.role != INTERRUPT);
    entries
}

/// Like `parse_indexed`, plus an `INTERRUPT` entry where the user stopped the
/// turn. Codex writes nothing at all if it puts the prompt back into the box.
pub(super) fn parse_live(lines: &[crate::transcript_io::RawLine]) -> Vec<ChatEntry> {
    let mut entries: Vec<ChatEntry> = Vec::new();
    for line in lines {
        let Ok(rec) = serde_json::from_str::<Value>(&line.text) else {
            continue;
        };
        let Some(mut entry) = record(&rec) else {
            continue;
        };
        if entry.role == "question"
            && entries
                .last()
                .is_some_and(|e| e.role == "assistant" && e.is_final == Some(false))
            && let Some(previous) = entries.pop()
        {
            entry.text = previous.text;
        }
        entry.source_id = format!("o{}:0", line.offset);
        entries.push(entry);
    }
    entries
}
