use super::{
    field, first_line,
    history::{content_text, entry, synthetic},
};
use crate::{
    BackgroundTaskEvent as Event, BackgroundTaskKind as Kind, BackgroundTaskStatus as Status,
    ChatEntry, DiffFile, clip_line,
    turn_diff::{EditReplacement, build_edit_diff_file, build_write_diff_file},
};
use axon_proto::words;
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

fn label(name: &str, input: &Value) -> String {
    let key = match name {
        "Bash" => "command",
        "Read" | "Write" | "Edit" | "MultiEdit" => "file_path",
        "NotebookEdit" => "notebook_path",
        "Glob" | "Grep" => "pattern",
        "WebSearch" | "ToolSearch" => "query",
        "WebFetch" => "url",
        "Skill" => "skill",
        "Task" | "Agent" => "description",
        _ => "",
    };
    let mut arg = field(input, key);
    if arg.is_empty()
        && let Some(obj) = input.as_object()
    {
        arg = obj
            .values()
            .filter_map(Value::as_str)
            .map(str::trim)
            .find(|s| !s.is_empty())
            .unwrap_or_default()
    }
    if arg.is_empty() {
        name.into()
    } else {
        format!("{name}({})", clip_line(arg, 80))
    }
}

// A tool call describes the requested replacement, not proof the edit ran.
// Keep line numbers local to the snippet and bound the preview to 120 lines.
fn diff(name: &str, input: &Value) -> Option<DiffFile> {
    let path = ["file_path", "path"]
        .iter()
        .map(|key| field(input, key))
        .find(|s| !s.is_empty())?;
    match name {
        "Edit" | "MultiEdit" => {
            let edits = input["edits"]
                .as_array()
                .filter(|v| !v.is_empty())
                .map(Vec::as_slice)
                .unwrap_or_else(|| std::slice::from_ref(input));
            let changes = edits
                .iter()
                .filter_map(|edit| {
                    Some(EditReplacement {
                        old_text: edit["old_string"].as_str()?,
                        new_text: edit["new_string"].as_str().unwrap_or_default(),
                    })
                })
                .collect::<Vec<_>>();
            build_edit_diff_file(path, &changes)
        }
        "Write" => build_write_diff_file(path, input["content"].as_str()?, false),
        _ => None,
    }
}

pub(super) fn call(block: &Value, ts: &str) -> ChatEntry {
    let name = field(block, "name");
    let decoded = block["input"]
        .as_str()
        .and_then(|s| serde_json::from_str(s).ok());
    let input = decoded.as_ref().unwrap_or(&block["input"]);
    let label = label(name, input);
    let mut item = ChatEntry {
        tool_label: label.clone(),
        tool_diffs: diff(name, input).into_iter().collect(),
        ..entry("tool", label, ts)
    };
    let id = field(block, "id");
    if !id.is_empty() && matches!(name, "Bash" | "Agent" | "Task") {
        let shell = name == "Bash";
        let mut title = first_line(field(input, "description"), 80);
        if title.is_empty() {
            title = first_line(field(input, if shell { "command" } else { "prompt" }), 80)
        }
        if title.is_empty() {
            title = if shell {
                words::BACKGROUND_SHELL
            } else {
                words::SUBAGENT
            }
            .into()
        }
        let mut subtitle = first_line(
            field(input, if shell { "command" } else { "subagent_type" }),
            120,
        );
        if shell && subtitle == title {
            subtitle.clear()
        }
        item.background_events.push(Event {
            action: "pending_call".into(),
            alias_id: id.into(),
            kind: Some(if shell { Kind::Shell } else { Kind::Subagent }),
            title,
            subtitle,
            ts: ts.into(),
            immediate: !shell || input["run_in_background"] == true,
            ..Default::default()
        })
    }
    item
}

fn capture<'a>(re: &Regex, raw: &'a str) -> Option<&'a str> {
    Some(re.captures(raw)?.get(1)?.as_str().trim())
}

fn result_event(alias: &str, raw: &str, is_error: bool, ts: &str) -> Option<Event> {
    static BASH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)command running in background with ID:\s*([A-Za-z0-9_-]+)").unwrap()
    });
    static AGENT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?is)async agent launched.*?agentId:\s*([A-Za-z0-9_-]+)").unwrap()
    });
    static LOG: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:output is being written to|output[_\s-]*file|transcript):\s*(\S+)")
            .unwrap()
    });
    static PATH: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"(/[^\s"'<>]+\.(?:output|jsonl))"#).unwrap());
    let mut ev = Event {
        alias_id: alias.into(),
        ts: ts.into(),
        ..Default::default()
    };
    if let Some((kind, id)) = capture(&BASH, raw)
        .map(|id| (Kind::Shell, id))
        .or_else(|| capture(&AGENT, raw).map(|id| (Kind::Subagent, id)))
    {
        ev.action = "start".into();
        ev.id = id.into();
        ev.kind = Some(kind);
        ev.status = Some(Status::Running);
        ev.log_path = capture(&LOG, raw)
            .or_else(|| capture(&PATH, raw))
            .unwrap_or_default()
            .trim_end_matches(['.', ',', ';', ')'])
            .into();
    } else if !alias.is_empty() {
        ev.action = "tool_result".into();
        ev.status = Some(if is_error {
            Status::Error
        } else {
            Status::Done
        });
        ev.detail = first_line(raw, 100);
    } else {
        return None;
    }
    Some(ev)
}

pub(super) fn result(block: &Value, ts: &str) -> Option<ChatEntry> {
    static ERROR: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)</?tool_use_error>").unwrap());
    let is_error = block["is_error"] == true;
    let raw = content_text(&block["content"]);
    let raw = ERROR.replace_all(&raw, "");
    let event = result_event(field(block, "tool_use_id"), &raw, is_error, ts);
    let text = match raw
        .lines()
        .map(str::trim)
        .find(|s| !s.is_empty() && !synthetic(s))
    {
        Some(s) => clip_line(s, 100),
        None if is_error => words::TOOL_FAILED.into(),
        None if event.is_some() => String::new(),
        None => return None,
    };
    let role = if text.is_empty() {
        "bg_event"
    } else {
        "tool_result"
    };
    Some(ChatEntry {
        is_error,
        background_events: event.into_iter().collect(),
        ..entry(role, text, ts)
    })
}

pub(super) fn notification(raw: &str, ts: &str) -> ChatEntry {
    static BLOCK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?is)<task-notification\b[^>]*>(.*?)</task-notification>").unwrap()
    });
    static TASK: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)<task-id>([^<]+)</task-id>").unwrap());
    static TOOL: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)<tool-use-id>([^<]+)</tool-use-id>").unwrap());
    static OUTPUT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)<output-file>([^<]+)</output-file>").unwrap());
    static STATE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)<status>([^<]+)</status>").unwrap());
    static SUMMARY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?is)<summary>(.*?)</summary>").unwrap());
    let mut blocks: Vec<_> = BLOCK
        .captures_iter(raw)
        .map(|cap| cap.get(1).unwrap().as_str())
        .collect();
    if blocks.is_empty() {
        blocks.push(raw)
    }
    let mut item = entry("background", String::new(), ts);
    let mut summaries = Vec::new();
    for block in blocks {
        let id = capture(&TASK, block).unwrap_or_default();
        let alias = capture(&TOOL, block).unwrap_or_default();
        let state = capture(&STATE, block)
            .unwrap_or_default()
            .to_ascii_lowercase();
        let summary = capture(&SUMMARY, block)
            .unwrap_or_default()
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&#39;", "'")
            .replace("&amp;", "&");
        let title = clip_line(&summary, 120);
        if !title.is_empty() && !summaries.contains(&title) {
            summaries.push(title.clone())
        }
        if id.is_empty() && alias.is_empty() {
            continue;
        }
        let lower = title.to_ascii_lowercase();
        let sub = lower.starts_with("agent ") || lower.starts_with("subagent ");
        let detail = match state.as_str() {
            _ if !title.is_empty() => title.clone(),
            "killed" | "stopped" | "cancelled" | "canceled" => words::STOPPED.into(),
            _ => state.clone(),
        };
        item.background_events.push(Event {
            action: "finish".into(),
            id: id.into(),
            alias_id: alias.into(),
            kind: Some(if sub { Kind::Subagent } else { Kind::Shell }),
            title,
            detail,
            ts: ts.into(),
            log_path: capture(&OUTPUT, block).unwrap_or_default().into(),
            status: Some(if matches!(state.as_str(), "error" | "failed") {
                Status::Error
            } else {
                Status::Done
            }),
            ..Default::default()
        })
    }
    item.text = if summaries.is_empty() {
        item.tool_label = match (capture(&TASK, raw), capture(&STATE, raw)) {
            (Some(id), Some(state)) => words::background_task_is(id, state),
            (Some(id), None) => words::background_task(id),
            (None, Some(state)) => format!("{} ({state})", words::BACKGROUND_TASK),
            _ => words::BACKGROUND_TASK_NEWS.into(),
        };
        item.tool_label.clone()
    } else {
        clip_line(&summaries.join(words::SEMICOLON.get()), 180)
    };
    item
}
