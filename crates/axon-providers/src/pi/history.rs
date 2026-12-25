use chrono::{DateTime, SecondsFormat};
use serde_json::Value;

use super::{first, question_tool, sessions, string};
use crate::{
    BackgroundTaskEvent, BackgroundTaskKind, BackgroundTaskStatus, ChatEntry, DiffFile, EnvMap,
    StreamCursor, TranscriptPollResult, TranscriptRef, clip_line, parse_ask_questions,
    transcript_io,
    turn_diff::{EditReplacement, build_edit_diff_file, build_write_diff_file},
};

pub(super) fn poll(
    t: &TranscriptRef,
    cursor: Option<&StreamCursor>,
    env: &EnvMap,
) -> anyhow::Result<TranscriptPollResult> {
    let Some(path) = sessions::transcript(t, env, false) else {
        // Pi may wait until the first assistant response to create its JSONL.
        // Keep a zero anchor so the initial flush is replayed, without watching a missing file.
        let lazy = t.transcript_path.ends_with(".jsonl")
            && !cursor.is_some_and(|c| c.file == t.transcript_path && c.offset > 0);
        return Ok(TranscriptPollResult {
            next_cursor: lazy.then(|| StreamCursor {
                file: t.transcript_path.clone(),
                ..Default::default()
            }),
            ..Default::default()
        });
    };
    let (lines, next) = if cursor.is_none() {
        (vec![], transcript_io::anchor(&path)?)
    } else {
        transcript_io::read_incremental_indexed(&path, cursor)?
    };
    Ok(TranscriptPollResult {
        next_cursor: Some(next),
        entries: parse_indexed(&lines),
        source: path.display().to_string(),
    })
}

pub(super) fn fetch_page(
    t: &TranscriptRef,
    before: Option<&crate::HistoryCursor>,
    limit: usize,
    env: &EnvMap,
) -> anyhow::Result<crate::HistoryPage> {
    let Some(path) = sessions::transcript(t, env, true) else {
        return Ok(Default::default());
    };
    Ok(transcript_io::paged_history(
        &path,
        before,
        limit,
        &t.cwd,
        parse_indexed,
    )?)
}

fn blocks(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}

fn text(content: &Value, images: bool) -> String {
    if let Some(s) = content.as_str() {
        return s.trim().into();
    }
    let parts = blocks(content);
    let mut text = parts
        .iter()
        .filter(|v| v["type"] == "text")
        .map(|v| string(&v["text"]))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if images {
        let count = parts.iter().filter(|v| v["type"] == "image").count();
        if count > 0 {
            if !text.is_empty() {
                text.push('\n')
            }
            if count == 1 {
                text.push_str("[图片]")
            } else {
                text.push_str(&format!("[图片 ×{count}]"))
            }
        }
    }
    text
}

fn entry(role: &str, text: String, ts: &str) -> ChatEntry {
    ChatEntry {
        role: role.into(),
        text,
        ts: ts.into(),
        ..Default::default()
    }
}

fn parse_indexed(lines: &[transcript_io::RawLine]) -> Vec<ChatEntry> {
    let mut out = Vec::new();
    for line in lines {
        let Ok(rec) = serde_json::from_str::<Value>(&line.text) else {
            continue;
        };
        if rec["type"] != "message" {
            continue;
        }
        let msg = &rec["message"];
        let ts = match string(&rec["timestamp"]) {
            "" => msg["timestamp"]
                .as_i64()
                .filter(|n| *n > 0)
                .and_then(DateTime::from_timestamp_millis)
                .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
                .unwrap_or_default(),
            s => s.to_owned(),
        };
        let mut line_out = Vec::new();
        match string(&msg["role"]) {
            "user" => {
                let text = text(&msg["content"], true);
                if !text.is_empty() {
                    line_out.push(entry("user", text, &ts))
                }
            }
            "assistant" => assistant(msg, &ts, &mut line_out),
            "bashExecution" => {
                let cmd = string(&msg["command"]);
                if !cmd.is_empty() {
                    line_out.push(entry("user", format!("! {cmd}"), &ts))
                }
                let output = string(&msg["output"]).lines().next().unwrap_or_default();
                let exit = msg["exitCode"].as_i64();
                let cancelled = msg["cancelled"] == true;
                let is_error = cancelled || exit.is_some_and(|n| n != 0);
                if is_error || !output.is_empty() {
                    let detail = match exit {
                        Some(n) if !output.is_empty() => format!("exit {n} · {output}"),
                        Some(n) => format!("exit {n}"),
                        None if cancelled => "已取消".into(),
                        None => output.into(),
                    };
                    line_out.push(ChatEntry {
                        is_error,
                        ..entry("tool_result", clip_line(&detail, 100), &ts)
                    })
                }
            }
            "toolResult" => {
                let is_error = msg["isError"] == true;
                let content = text(&msg["content"], true);
                let detail =
                    content
                        .lines()
                        .next()
                        .unwrap_or(if is_error { "执行失败" } else { "" });
                let alias = string(&msg["toolCallId"]);
                let role = if detail.is_empty() {
                    if alias.is_empty() {
                        continue;
                    }
                    "bg_event"
                } else {
                    "tool_result"
                };
                let mut result = ChatEntry {
                    is_error,
                    ..entry(role, clip_line(detail, 100), &ts)
                };
                if !alias.is_empty() {
                    result.background_events.push(BackgroundTaskEvent {
                        action: "tool_result".into(),
                        alias_id: alias.into(),
                        ts: ts.clone(),
                        status: Some(if is_error {
                            BackgroundTaskStatus::Error
                        } else {
                            BackgroundTaskStatus::Done
                        }),
                        detail: result.text.clone(),
                        ..Default::default()
                    });
                }
                line_out.push(result);
            }
            _ => {}
        }
        for (sub, item) in line_out.iter_mut().enumerate() {
            item.source_id = format!("o{}:{sub}", line.offset);
        }
        out.extend(line_out);
    }
    out
}

fn assistant(msg: &Value, ts: &str, out: &mut Vec<ChatEntry>) {
    let content = &msg["content"];
    let mut questions = vec![];
    let mut tools = vec![];
    for item in blocks(content) {
        match string(&item["type"]) {
            "thinking" => {
                let thought = string(&item["thinking"]);
                if !thought.is_empty() {
                    out.push(entry("thinking", clip_line(thought, 140), ts))
                }
            }
            "toolCall" => {
                let name = string(&item["name"]);
                if name.is_empty() {
                    continue;
                }
                let raw = &item["arguments"];
                if question_tool(name) {
                    let parsed = parse_ask_questions(raw);
                    if !parsed.is_empty() {
                        questions.extend(parsed);
                        continue;
                    }
                }
                let decoded = raw
                    .as_str()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                let args = decoded.as_ref().unwrap_or(raw);
                let label = summarize(name, args);
                let mut tool = ChatEntry {
                    tool_label: label.clone(),
                    tool_diffs: diff(name, args).into_iter().collect(),
                    ..entry("tool", label, ts)
                };
                let id = string(&item["id"]);
                if !id.is_empty()
                    && matches!(name, "bash" | "powershell" | "subagent")
                    && (args["background"] == true || args["run_in_background"] == true)
                {
                    tool.background_events.push(BackgroundTaskEvent {
                        action: "start".into(),
                        id: id.into(),
                        alias_id: id.into(),
                        kind: Some(if name == "subagent" {
                            BackgroundTaskKind::Subagent
                        } else {
                            BackgroundTaskKind::Shell
                        }),
                        ts: ts.into(),
                        title: tool.tool_label.clone(),
                        ..Default::default()
                    })
                }
                tools.push(tool);
            }
            _ => {}
        }
    }
    let message = text(content, false);
    let reason = string(&msg["stopReason"]);
    let error = string(&msg["errorMessage"]);
    let report_error = reason == "error" && (!error.is_empty() || message.is_empty());
    if !questions.is_empty() && reason != "error" {
        out.push(ChatEntry {
            questions,
            ..entry("question", message, ts)
        })
    } else if !message.is_empty() {
        out.push(ChatEntry {
            is_final: Some(tools.is_empty() && reason != "toolUse" && !report_error),
            ..entry("assistant", message, ts)
        })
    }
    if report_error {
        let detail = if error.is_empty() {
            "请求出错"
        } else {
            error
        };
        // Pi may automatically retry after an error; do not mark the turn final
        // here (completion relies on `agent_settled` hook or screen activity).
        out.push(ChatEntry {
            is_final: Some(false),
            is_error: true,
            ..entry("assistant", format!("⚠️ {detail}"), ts)
        })
    }
    out.extend(tools);
}

fn summarize(name: &str, args: &Value) -> String {
    let keys: &[&str] = match name {
        "bash" | "powershell" => &["command", "cmd"],
        "read" | "write" | "edit" | "ls" => &["path", "file_path"],
        "grep" | "ffgrep" | "find" | "fffind" => &["pattern", "query", "path"],
        "web_search" => &["query", "queries"],
        "fetch_content" => &["url", "urls"],
        "mcp" => &["tool", "search", "server"],
        "todo" => &["action", "subject"],
        "subagent" => &["agent", "task"],
        "codemode" => &["code", "script"],
        _ => &[],
    };
    let arg = args.as_str().unwrap_or_else(|| first(args, keys));
    if arg.trim().is_empty() {
        name.into()
    } else {
        format!("{name}({})", clip_line(arg, 80))
    }
}

// Replacement payloads preserve whitespace, including deletion-only edits.
fn replacement(v: &Value) -> EditReplacement<'_> {
    let raw = |keys: &[&str]| {
        keys.iter()
            .filter_map(|k| v[k].as_str())
            .find(|s| !s.is_empty())
            .unwrap_or_default()
    };
    EditReplacement {
        old_text: raw(&["oldText", "old_text", "old_string", "target"]),
        new_text: raw(&["newText", "new_text", "new_string", "replacement"]),
    }
}

fn diff(name: &str, args: &Value) -> Option<DiffFile> {
    let path = first(args, &["path", "file_path"]);
    match name.to_ascii_lowercase().as_str() {
        "edit" => {
            let edits = blocks(&args["edits"]);
            if edits.is_empty() {
                build_edit_diff_file(path, &[replacement(args)])
            } else {
                build_edit_diff_file(path, &edits.iter().map(replacement).collect::<Vec<_>>())
            }
        }
        "write" => build_write_diff_file(path, args["content"].as_str()?, false),
        _ => None,
    }
}
