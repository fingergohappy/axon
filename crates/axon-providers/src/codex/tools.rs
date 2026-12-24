use regex::Regex;
use serde_json::Value;
use std::{borrow::Cow, sync::LazyLock};

use super::{field, first, history::text_parts};
use crate::{
    BackgroundTaskEvent as Event, BackgroundTaskKind as Kind, BackgroundTaskStatus as Status,
    ChatEntry, DiffFile, PromptQuestion, clip_line, parse_ask_questions,
    turn_diff::{EditReplacement, build_edit_diff_file, build_write_diff_file, parse_apply_patch},
};

pub(super) fn decoded(v: &Value) -> Cow<'_, Value> {
    if let Some(s) = v.as_str()
        && let Ok(parsed) = serde_json::from_str(s)
    {
        Cow::Owned(parsed)
    } else {
        Cow::Borrowed(v)
    }
}

pub(super) fn questions(name: &str, input: &Value) -> Vec<PromptQuestion> {
    match name {
        "request_user_input" | "request_user_input_async" => parse_ask_questions(input),
        _ => Vec::new(),
    }
}

fn patch_text(args: &Value) -> &str {
    args.as_str()
        .unwrap_or_else(|| first(args, &["input", "patch"]))
}

pub(super) fn label(name: &str, args: &Value) -> String {
    let keys: &[&str] = match name {
        "exec_command" => &["cmd", "command"],
        "shell" | "shell_command" => &["command", "cmd"],
        "web_search" => &["query", "q"],
        "spawn_agent" => &["message", "prompt", "target"],
        "send_message" => &["target", "message"],
        _ => &["path", "file_path", "filePath", "filename"],
    };
    let detail = if name == "apply_patch" {
        patch_text(args)
            .lines()
            .find_map(|line| {
                ["*** Update File:", "*** Add File:", "*** Delete File:"]
                    .into_iter()
                    .find_map(|key| line.strip_prefix(key))
            })
            .unwrap_or_default()
            .to_owned()
    } else if let Some(s) = args.as_str() {
        s.into()
    } else {
        keys.iter()
            .map(|&key| &args[key])
            .chain(args.as_object().into_iter().flat_map(|obj| obj.values()))
            .map(|v| text_parts(v, " "))
            .find(|s| !s.is_empty())
            .unwrap_or_default()
    };
    if detail.trim().is_empty() {
        name.into()
    } else {
        format!("{name}({})", clip_line(&detail, 80))
    }
}

fn raw<'a>(args: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|&k| args[k].as_str())
}

fn diffs(name: &str, args: &Value) -> Vec<DiffFile> {
    let path = first(args, &["path", "file_path", "filePath", "filename"]);
    let diff = match name {
        "apply_patch" => return parse_apply_patch(patch_text(args)),
        "edit_file" | "edit" | "Edit" | "MultiEdit" | "replace" | "str_replace" => {
            let edits = args["edits"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_else(|| std::slice::from_ref(args));
            let edits = edits
                .iter()
                .filter_map(|e| {
                    Some(EditReplacement {
                        old_text: raw(
                            e,
                            &["old_string", "old_text", "oldText", "oldString", "old_str"],
                        )?,
                        new_text: raw(
                            e,
                            &["new_string", "new_text", "newText", "newString", "new_str"],
                        )?,
                    })
                })
                .collect::<Vec<_>>();
            build_edit_diff_file(path, &edits)
        }
        "write_file" | "write" | "Write" => raw(args, &["content", "text", "file_text"])
            .and_then(|text| build_write_diff_file(path, text, args["append"] == true)),
        _ => None,
    };
    diff.into_iter().collect()
}

pub(super) fn call(p: &Value, ts: &str) -> Option<ChatEntry> {
    let name = field(p, "name");
    if name.is_empty() {
        return None;
    }
    let args = decoded(p.get("arguments").unwrap_or(&p["input"]));
    let questions = questions(name, &args);
    if !questions.is_empty() {
        return Some(ChatEntry {
            role: "question".into(),
            questions,
            ts: ts.into(),
            ..Default::default()
        });
    }
    let tool_label = label(name, &args);
    let mut entry = ChatEntry {
        role: "tool".into(),
        text: tool_label.clone(),
        tool_label,
        tool_diffs: diffs(name, &args),
        ts: ts.into(),
        ..Default::default()
    };
    let alias = field(p, "call_id");
    if name == "spawn_agent" && !alias.is_empty() {
        entry.background_events.push(Event {
            action: "pending_call".into(),
            alias_id: alias.into(),
            kind: Some(Kind::Subagent),
            title: clip_line(first(&args, &["task_name", "message", "prompt"]), 80),
            ts: ts.into(),
            ..Default::default()
        });
    }
    Some(entry)
}

// Codex returns a JSON object for spawn_agent and a status map for wait_agent.
// Require an earlier spawn call with this alias, even across incremental read
// boundaries. A different tool could also return a JSON object with agent_id.
fn agent_events(output: &Value, alias: &str, ts: &str) -> Vec<Event> {
    if alias.is_empty() {
        return vec![];
    }
    let event = |action: &str, id: &str| Event {
        action: action.into(),
        id: id.into(),
        kind: Some(Kind::Subagent),
        ts: ts.into(),
        ..Default::default()
    };
    let id = field(output, "agent_id");
    if !id.is_empty() {
        return vec![Event {
            alias_id: alias.into(),
            only_known: true,
            title: field(output, "nickname").into(),
            ..event("start", id)
        }];
    }
    let mut events = Vec::new();
    if let Some(statuses) = output["status"].as_object() {
        for (id, details) in statuses {
            let status = if details.get("completed").is_some()
                || details == "completed"
                || details == "shutdown"
            {
                Status::Done
            } else if details.get("errored").is_some()
                || details == "errored"
                || details == "not_found"
            {
                Status::Error
            } else {
                continue;
            };
            events.push(Event {
                status: Some(status),
                only_known: true,
                detail: clip_line(first(details, &["completed", "errored"]), 100),
                ..event("finish", id)
            });
        }
    }
    events
}

pub(super) fn result(p: &Value, ts: &str) -> Option<ChatEntry> {
    static EXIT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:Process exited with code|Exit code:?)\s*(-?\d+)").unwrap()
    });
    static ERROR: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(?:Script failed|Traceback \(most recent call last\)|FAIL\b|Error:|TypeError:|SyntaxError:)").unwrap()
    });
    static NOISE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)^(?:Script completed$|Wall time\b|Chunk ID:|Original token count:|Output:$)",
        )
        .unwrap()
    });
    let output = &p["output"];
    let parsed = decoded(output);
    if parsed["accepted"] == true && parsed.as_object().is_some_and(|o| o.len() == 1) {
        return None;
    }
    let events = agent_events(&parsed, field(p, "call_id"), ts);
    let raw = text_parts(output, "\n");
    let exit = EXIT.captures(&raw).and_then(|c| c[1].parse::<i32>().ok());
    let detail = raw
        .lines()
        .map(str::trim)
        .find(|s| !s.is_empty() && !NOISE.is_match(s) && !EXIT.is_match(s));
    let text = match (exit, detail) {
        (Some(code), Some(s)) => format!("exit {code} · {s}"),
        (Some(code), None) => format!("exit {code}"),
        (_, Some(s)) => s.into(),
        _ if !events.is_empty() => output.to_string(),
        _ => return None,
    };
    Some(ChatEntry {
        role: "tool_result".into(),
        text: clip_line(&text, 100),
        ts: ts.into(),
        is_error: exit.is_some_and(|n| n != 0)
            || ERROR.is_match(&raw.chars().take(400).collect::<String>()),
        background_events: events,
        ..Default::default()
    })
}

pub(super) fn file_change(item: &Value, ts: &str) -> Option<ChatEntry> {
    let changes = item["changes"].as_object()?;
    if changes.is_empty() {
        return None;
    }
    let mut keys: Vec<&String> = changes.keys().collect();
    keys.sort();
    let mut diffs = Vec::new();
    for path in &keys {
        let ch = &changes[*path];
        match field(ch, "type") {
            "add" => {
                if let Some(content) = ch["content"].as_str() {
                    if let Some(diff) = build_write_diff_file(path, content, false) {
                        diffs.push(diff);
                    }
                } else if let Some(unified) = ch["unified_diff"].as_str() {
                    let patch = format!("--- /dev/null\n+++ b/{path}\n{unified}");
                    diffs.extend(parse_apply_patch(&patch));
                }
            }
            "delete" => {
                if let Some(unified) = ch["unified_diff"].as_str() {
                    let patch = format!("--- a/{path}\n+++ /dev/null\n{unified}");
                    diffs.extend(parse_apply_patch(&patch));
                } else {
                    let deletions = ch["content"]
                        .as_str()
                        .map_or(0, |s| if s.is_empty() { 0 } else { s.lines().count() });
                    diffs.push(DiffFile {
                        path: (*path).clone(),
                        status: "deleted".into(),
                        deletions,
                        ..Default::default()
                    });
                }
            }
            _ => {
                let move_path = field(ch, "move_path");
                let dest = if move_path.is_empty() {
                    path.as_str()
                } else {
                    move_path
                };
                if let Some(unified) = ch["unified_diff"].as_str() {
                    let patch = if !move_path.is_empty() {
                        format!(
                            "diff --git a/{path} b/{dest}\nrename to {dest}\n--- a/{path}\n+++ b/{dest}\n{unified}"
                        )
                    } else {
                        format!("--- a/{path}\n+++ b/{dest}\n{unified}")
                    };
                    diffs.extend(parse_apply_patch(&patch));
                } else if !move_path.is_empty() {
                    diffs.push(DiffFile {
                        path: dest.to_owned(),
                        status: "renamed".into(),
                        ..Default::default()
                    });
                }
            }
        }
    }
    if diffs.is_empty() {
        return None;
    }
    let first_path = diffs[0].path.as_str();
    let text = if diffs.len() == 1 {
        format!("FileChange({})", clip_line(first_path, 80))
    } else {
        format!(
            "FileChange({} +{} files)",
            clip_line(first_path, 60),
            diffs.len() - 1
        )
    };
    Some(ChatEntry {
        role: "tool".into(),
        text,
        ts: ts.into(),
        tool_diffs: diffs,
        ..Default::default()
    })
}

pub(super) fn subagent_activity(item: &Value, ts: &str) -> Option<ChatEntry> {
    let id = field(item, "agent_thread_id");
    if id.is_empty() {
        return None;
    }
    let kind = field(item, "kind");
    let raw_path = field(item, "agent_path");
    let title = raw_path.strip_prefix("/root/").unwrap_or(raw_path).trim();
    let title = if title.is_empty() {
        id.to_owned()
    } else {
        clip_line(title, 80)
    };
    let ev = match kind {
        "started" | "interacted" => Event {
            action: "start".into(),
            id: id.into(),
            kind: Some(Kind::Subagent),
            title,
            ts: ts.into(),
            ..Default::default()
        },
        "completed" | "shutdown" => Event {
            action: "finish".into(),
            id: id.into(),
            kind: Some(Kind::Subagent),
            status: Some(Status::Done),
            title,
            ts: ts.into(),
            ..Default::default()
        },
        "interrupted" | "errored" | "failed" => Event {
            action: "finish".into(),
            id: id.into(),
            kind: Some(Kind::Subagent),
            status: Some(Status::Error),
            title,
            detail: kind.into(),
            ts: ts.into(),
            ..Default::default()
        },
        _ => return None,
    };
    Some(ChatEntry {
        role: "bg_event".into(),
        ts: ts.into(),
        background_events: vec![ev],
        ..Default::default()
    })
}
