use std::sync::LazyLock;

use super::{field, first_line, tools};
use crate::{
    COMMAND_DONE, ChatEntry, INTERRUPT, clip_line, commands::picture_mark, parse_ask_questions,
};
use axon_proto::words;
use regex::Regex;
use serde_json::Value;

static REMINDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)<system-reminder>.*?</system-reminder>").unwrap());

pub(super) fn synthetic(text: &str) -> bool {
    static SYNTHETIC: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)^(?:<(?:command-name|command-message|command-args|local-command-stdout|local-command-stderr|local-command-caveat|system-reminder|task-notification|bash-stdout|bash-stderr|user-prompt-submit-hook)\b|\[Request interrupted by user[^\]]*\]$)").unwrap()
    });
    SYNTHETIC.is_match(text)
}

pub(crate) fn clean_user(text: &str) -> Option<String> {
    static PASTE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)</?pasted_content\b[^>]*>").unwrap());
    static BASH: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?is)^<bash-input>(.*?)</bash-input>$").unwrap());
    let text = REMINDER.replace_all(text, "");
    let text = PASTE.replace_all(&text, "");
    let text = text.trim();
    if let Some(cap) = BASH.captures(text) {
        return Some(format!("! {}", cap[1].trim()));
    }
    (!text.is_empty() && !synthetic(text)).then(|| text.into())
}

pub(super) fn entry(role: &str, text: String, ts: &str) -> ChatEntry {
    ChatEntry {
        role: role.into(),
        text,
        ts: ts.into(),
        ..Default::default()
    }
}

fn blocks(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or_default()
}

pub(super) fn content_text(v: &Value) -> String {
    if let Some(text) = v.as_str() {
        return text.trim().into();
    }
    blocks(v)
        .iter()
        .map(|b| field(b, "text"))
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// What the user answered to `AskUserQuestion`, without what Claude puts around it.
fn given_answers(result: &Value) -> Option<String> {
    let questions = result["questions"].as_array()?.iter();
    let answer = |q: &Value| result["answers"][q["question"].as_str()?].as_str();
    let answers: Vec<_> = questions.filter_map(answer).collect();
    (!answers.is_empty()).then(|| clip_line(&answers.join(words::SEMICOLON.get()), 100))
}

fn user(rec: &Value, content: &Value, ts: &str, out: &mut Vec<ChatEntry>) {
    let mut images = 0;
    let mut texts: Vec<&str> = content.as_str().into_iter().collect();
    for block in blocks(content) {
        match field(block, "type") {
            "image" => images += 1,
            "text" => texts.push(field(block, "text")),
            "tool_result" => out.extend(match given_answers(&rec["toolUseResult"]) {
                Some(answers) => Some(entry("tool_result", answers, ts)),
                None => tools::result(block, ts),
            }),
            _ => {}
        }
    }
    let origin = field(&rec["origin"], "kind");
    // Axon has handed it on. Claude puts a remark around what is not the user's.
    if origin == "plugin" && rec["origin"]["name"] == super::plugin::NAME {
        let text = rec["pluginPrompt"]["text"].as_str();
        let text = text.map_or_else(|| texts.join("\n"), str::to_owned);
        if let Some(text) = clean_user(&text) {
            out.push(entry("user", text, ts));
        }
        return;
    }
    let turn = field(rec, "turnOrigin");
    if turn == "scheduled" {
        let line = first_line(&REMINDER.replace_all(&texts.join("\n"), ""), 140);
        let text = if line.is_empty() {
            words::SCHEDULED_TASK.into()
        } else {
            words::with_detail(words::SCHEDULED_TASK, line)
        };
        out.push(ChatEntry {
            tool_label: text.clone(),
            ..entry("background", text, ts)
        });
        return;
    }
    if rec["isMeta"] == true {
        return;
    }
    if origin == "task-notification"
        || turn == "task_notification"
        || texts.first().is_some_and(|t| {
            t.trim_start()
                .get(..18)
                .is_some_and(|s| s.eq_ignore_ascii_case("<task-notification"))
        })
    {
        out.push(tools::notification(&texts.join("\n"), ts));
        return;
    }
    if rec["promptSource"] == "system"
        || !matches!(turn, "" | "human" | "user")
        || !matches!(origin, "" | "human")
    {
        return;
    }
    let mut clean: Vec<_> = texts.into_iter().filter_map(clean_user).collect();
    clean.extend(picture_mark(images));
    if !clean.is_empty() {
        out.push(entry("user", clean.join("\n"), ts))
    }
}

fn assistant(rec: &Value, ts: &str, out: &mut Vec<ChatEntry>, previous: &str) -> String {
    let msg = &rec["message"];
    let content = &msg["content"];
    let id = field(msg, "id");
    if rec["isApiErrorMessage"] == true {
        let mut detail = content_text(content);
        if detail.is_empty() {
            detail = match field(rec, "error") {
                "" => "API Error".into(),
                e => format!("API Error: {e}"),
            }
        }
        out.push(ChatEntry {
            is_final: Some(true),
            ..entry("assistant", format!("⚠️ {detail}"), ts)
        });
        return String::new();
    }
    let mut tools = Vec::new();
    let mut questions = Vec::new();
    let mut texts: Vec<_> = content
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .into_iter()
        .collect();
    for block in blocks(content) {
        match field(block, "type") {
            "thinking" if !field(block, "thinking").is_empty() => out.push(entry(
                "thinking",
                clip_line(field(block, "thinking"), 140),
                ts,
            )),
            "text" if !field(block, "text").is_empty() => texts.push(field(block, "text")),
            "tool_use" if !field(block, "name").is_empty() => {
                if block["name"] == "AskUserQuestion" {
                    let parsed = parse_ask_questions(&block["input"]);
                    if !parsed.is_empty() {
                        questions.extend(parsed);
                        continue;
                    }
                }
                tools.push(tools::call(block, ts))
            }
            _ => {}
        }
    }
    let mut text = texts.join("\n");
    let mut lead = String::new();
    if !questions.is_empty() {
        // Claude can split the lead-in and the question into consecutive records.
        if text.is_empty()
            && !id.is_empty()
            && previous == id
            && out
                .last()
                .is_some_and(|e| e.role == "assistant" && e.is_final == Some(false))
        {
            text = out.pop().unwrap().text;
        }
        out.push(ChatEntry {
            questions,
            ..entry("question", text, ts)
        });
    } else if !text.is_empty() {
        let is_final = tools.is_empty() && field(msg, "stop_reason") != "tool_use";
        if !is_final && tools.is_empty() {
            lead = id.to_owned()
        }
        out.push(ChatEntry {
            is_final: Some(is_final),
            ..entry("assistant", text, ts)
        });
    }
    out.extend(tools);
    lead
}

pub(super) fn parse_indexed(lines: &[crate::transcript_io::RawLine]) -> Vec<ChatEntry> {
    let mut entries = parse_live(lines);
    entries.retain(|e| e.role != INTERRUPT && e.role != COMMAND_DONE);
    entries
}

/// The command that a record of one is about, as it was typed.
pub(crate) fn command_of(content: &str) -> String {
    let part = |tag: &str| {
        let (_, rest) = content.split_once(&format!("<{tag}>"))?;
        Some(rest.split_once(&format!("</{tag}>"))?.0.trim())
    };
    match part("command-name") {
        Some(name) if content.starts_with("<command-name>") => {
            format!("{name} {}", part("command-args").unwrap_or_default())
                .trim_end()
                .to_owned()
        }
        _ => String::new(),
    }
}

/// Like `parse_indexed`, plus an `INTERRUPT` entry where the user stopped the
/// turn, and a `COMMAND_DONE` entry with the command after each. They change the
/// session state and are never shown.
pub(super) fn parse_live(lines: &[crate::transcript_io::RawLine]) -> Vec<ChatEntry> {
    let mut out = Vec::new();
    let mut previous = String::new();
    // Claude notes it just before what it has answered.
    let mut command = String::new();
    for line in lines {
        let Ok(rec) = serde_json::from_str::<Value>(&line.text) else {
            continue;
        };
        if [
            "isCompactSummary",
            "isVisibleInTranscriptOnly",
            "isSidechain",
        ]
        .iter()
        .any(|&key| rec[key] == true)
        {
            continue;
        }
        let ts = field(&rec, "timestamp");
        let mut line_out: Vec<ChatEntry> = Vec::new();
        if field(&rec, "type") == "attachment" {
            let att = &rec["attachment"];
            if field(att, "type") == "queued_command" {
                let prompt = field(att, "prompt");
                match field(att, "commandMode") {
                    "prompt" => {
                        previous.clear();
                        if let Some(text) = clean_user(prompt) {
                            line_out.push(entry("user", text, ts));
                        }
                    }
                    "task-notification" if !prompt.is_empty() => {
                        line_out.push(tools::notification(prompt, ts));
                    }
                    _ => {}
                }
            }
            for (sub, mut item) in line_out.into_iter().enumerate() {
                item.source_id = format!("o{}:{sub}", line.offset);
                out.push(item);
            }
            continue;
        }
        if !rec["message"].is_object() {
            continue;
        }
        match field(&rec, "type") {
            "user" if rec["interruptedMessageId"].is_string() => {
                previous.clear();
                line_out.push(entry(INTERRUPT, String::new(), ts));
            }
            "user"
                if rec["message"]["content"].as_str().is_some_and(|t| {
                    let t = t.trim_start();
                    t.starts_with("<local-command-std") || t.starts_with("<bash-std")
                }) =>
            {
                let is_shell = (rec["message"]["content"].as_str())
                    .is_some_and(|t| t.trim_start().starts_with("<bash-std"));
                let done = std::mem::take(&mut command);
                let done = if is_shell { String::new() } else { done };
                line_out.push(entry(COMMAND_DONE, done, ts));
            }
            "user" => {
                previous.clear();
                command = command_of(field(&rec["message"], "content"));
                user(&rec, &rec["message"]["content"], ts, &mut line_out);
            }
            "assistant" if rec["isMeta"] != true => {
                // Temporarily merge into `out` if lead-in pop is needed, then tag
                // entries emitted by this line with `o{offset}:{sub}`.
                let mut popped_lead = None;
                let msg = &rec["message"];
                let id = field(msg, "id");
                if !id.is_empty()
                    && previous == id
                    && out.last().is_some_and(|e: &ChatEntry| {
                        e.role == "assistant" && e.is_final == Some(false)
                    })
                {
                    popped_lead = out.pop();
                }
                if let Some(lead) = popped_lead {
                    line_out.push(lead);
                    let before_merge = line_out.len();
                    previous = assistant(&rec, ts, &mut line_out, &previous);
                    if line_out
                        .first()
                        .is_some_and(|e| e.role == "assistant" && e.is_final == Some(false))
                        && line_out.len() >= before_merge
                    {
                        // Lead-in was NOT consumed by a question; put it back in `out`.
                        out.push(line_out.remove(0));
                    }
                } else {
                    previous = assistant(&rec, ts, &mut line_out, &previous);
                }
            }
            _ => {}
        }
        for (sub, entry) in line_out.iter_mut().enumerate() {
            entry.source_id = format!("o{}:{sub}", line.offset);
        }
        out.extend(line_out);
    }
    out
}

#[test]
fn answers_are_in_the_order_of_the_questions() {
    let result = serde_json::json!({
        "questions": [{"question": "Which?"}, {"question": "What?"}, {"question": "Skipped?"}],
        "answers": {"What?": "b", "Which?": "a"},
    });
    assert_eq!(given_answers(&result).unwrap(), "a; b");
    assert_eq!(
        given_answers(&serde_json::json!({"questions": [], "answers": {}})),
        None
    );
}
