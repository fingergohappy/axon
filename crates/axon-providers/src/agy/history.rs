use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

use regex::Regex;
use serde_json::Value;

use super::{background, string};
use crate::{
    BackgroundTaskEvent, ChatEntry, StreamCursor, TranscriptPollResult, clip_line,
    parse_ask_questions,
    transcript_io::{MAX_LINE, anchor_until_indexed, paged_history, read_batch_until_indexed},
};

static EXIT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)Command exited with code (\d+)").unwrap());

pub(super) fn pending(line: &str, has_later: bool) -> bool {
    let Ok(r) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    let status = string(&r["status"]).to_ascii_uppercase();
    let terminal = matches!(
        status.as_str(),
        "" | "DONE" | "ERROR" | "CANCELED" | "CANCELLED" | "INVALID"
    );
    match string(&r["type"]) {
        // Even newline-terminated planner rows are rewritten in place while streaming.
        "PLANNER_RESPONSE" => {
            !terminal
                || (!has_later
                    && matches!(status.as_str(), "" | "DONE")
                    && string(&r["content"]).is_empty()
                    && array(&r["tool_calls"]).is_empty()
                    && array(&r["truncated_fields"]).is_empty())
        }
        "GENERIC" if !terminal && !has_later => {
            let text = string(&r["content"]).to_ascii_lowercase();
            !text.contains("running as a background task")
                && !text.contains("created the following subagent:")
        }
        _ => !terminal && !has_later,
    }
}

pub(super) fn poll(
    file: &Path,
    cursor: Option<&StreamCursor>,
) -> anyhow::Result<TranscriptPollResult> {
    let source = file.to_string_lossy().into_owned();
    let (lines, mut next, check_restart) = if let Some(prev) = cursor {
        let batch = read_batch_until_indexed(file, Some(prev), pending)?;
        // O_TRUNC can briefly expose an empty file between two snapshots.
        if prev.offset > 0 && batch.file_len == 0 {
            return Ok(TranscriptPollResult {
                next_cursor: Some(prev.clone()),
                entries: vec![],
                source,
            });
        }
        let mut next = batch.next;
        // The byte cursor follows the inode. agy step numbers belong to the
        // session path and survive an atomic replacement of the same log.
        let replaced = next.inode != prev.inode || next.device != prev.device;
        if next.file == prev.file {
            next.last_step_index = prev.last_step_index;
        }
        let check_restart = batch.complete_from_start && (replaced || batch.file_len < prev.offset);
        (batch.lines, next, check_restart)
    } else {
        let (lines, next) = anchor_until_indexed(file, pending)?;
        (lines, next, false)
    };
    let mut records: Vec<(u64, Value)> = lines
        .into_iter()
        .filter_map(|line| Some((line.offset, serde_json::from_str(&line.text).ok()?)))
        .collect();
    if check_restart && let Some(last) = next.last_step_index {
        let mut steps = records
            .iter()
            .filter_map(|(_, v)| v["step_index"].as_i64())
            .peekable();
        if steps.peek().is_some_and(|&first| first <= 1) && steps.all(|step| step < last) {
            next.last_step_index = None;
        }
    }
    records.retain(|(_, record)| {
        if let Some(step) = record["step_index"].as_i64() {
            if next.last_step_index.is_some_and(|prev| step <= prev) {
                return false;
            }
            next.last_step_index = Some(step);
        }
        cursor.is_some()
    });
    Ok(TranscriptPollResult {
        next_cursor: Some(next),
        entries: parse_records(records, file),
        source,
    })
}

/// What the whole log tells about background tasks, in one pass. Ends early if
/// `stop` is set, for a log can be large.
pub(super) fn background_events(
    file: &Path,
    stop: &AtomicBool,
) -> anyhow::Result<Vec<BackgroundTaskEvent>> {
    // Most of the log is about something else.
    static SIGNS: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
        regex::bytes::Regex::new("run_command|manage_task|ackground task|Task id|cancel").unwrap()
    });
    // It holds in full what the short one leaves out.
    let full = file.with_file_name("transcript_full.jsonl");
    let file = if full.is_file() { &full } else { file };
    let mut reader = BufReader::new(File::open(file)?);
    let (mut line, mut events) = (vec![], vec![]);
    let mut is_rest = false;
    while !stop.load(Ordering::Relaxed) {
        line.clear();
        if (reader.by_ref().take(MAX_LINE)).read_until(b'\n', &mut line)? == 0 {
            break;
        }
        let is_end = line.ends_with(b"\n");
        if is_end
            && !is_rest
            && SIGNS.is_match(&line)
            && let Ok(record) = serde_json::from_slice::<Value>(&line)
        {
            let ts = string(&record["created_at"]);
            match (string(&record["type"]), string(&record["source"])) {
                ("PLANNER_RESPONSE", "MODEL") => {
                    for (n, call) in array(&record["tool_calls"]).iter().enumerate() {
                        events.extend(called(&record, n, call, ts));
                    }
                }
                ("GENERIC", "MODEL") => events.extend(went_on(&record, ts, file)),
                ("SYSTEM_MESSAGE", _) => {
                    events.extend(background::system(string(&record["content"]), ts, &EXIT));
                }
                _ => {}
            }
        }
        is_rest = !is_end;
    }
    Ok(events)
}

fn called(r: &Value, n: usize, call: &Value, ts: &str) -> Vec<BackgroundTaskEvent> {
    // The results follow in the order of the calls.
    let at = r["step_index"].as_i64().map(|step| step + 1 + n as i64);
    background::call(string(&call["name"]), &call["args"], ts, at)
}

fn went_on(r: &Value, ts: &str, file: &Path) -> Vec<BackgroundTaskEvent> {
    let (text, step) = (string(&r["content"]), r["step_index"].as_i64());
    background::generic(text, ts, file, step, is_cut(r, "content"))
}

#[cfg(test)]
pub(super) fn fetch(
    file: &Path,
    limit: usize,
    cwd: &str,
) -> anyhow::Result<(Vec<ChatEntry>, bool)> {
    let page = fetch_page(file, None, limit, cwd)?;
    Ok((page.entries, page.has_more))
}

pub(super) fn fetch_page(
    file: &Path,
    before: Option<&crate::HistoryCursor>,
    limit: usize,
    cwd: &str,
) -> anyhow::Result<crate::HistoryPage> {
    Ok(paged_history(file, before, limit, cwd, |lines| {
        let records: Vec<(u64, Value)> = lines
            .iter()
            .filter_map(|line| Some((line.offset, serde_json::from_str(&line.text).ok()?)))
            .collect();
        parse_records(records, file)
    })?)
}

fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}

fn is_cut(record: &Value, key: &str) -> bool {
    array(&record["truncated_fields"])
        .iter()
        .any(|field| field == key)
}

fn restore_field(record: &Value, key: &str) -> bool {
    match string(&record["type"]) {
        "PLANNER_RESPONSE" | "USER_INPUT" => is_cut(record, key),
        "SYSTEM_MESSAGE" if key == "content" => {
            let text = string(&record["content"]);
            text.contains("finished with result:") && !EXIT.is_match(text)
        }
        _ => false,
    }
}

// Match step numbers before building a DOM. The JSON check below verifies
// the top-level field even if the prefilter matched a nested tool argument.
fn restore(records: &mut [Value], file: &Path) {
    const FIELDS: [&str; 3] = ["content", "thinking", "tool_calls"];
    static STEP: LazyLock<regex::bytes::Regex> =
        LazyLock::new(|| regex::bytes::Regex::new(r#""step_index"\s*:\s*(-?[0-9]+)"#).unwrap());
    let full = file.with_file_name("transcript_full.jsonl");
    if full == file {
        return;
    }
    let mut missing: HashMap<i64, &mut Value> = records
        .iter_mut()
        .filter(|r| FIELDS.iter().any(|key| restore_field(r, key)))
        .filter_map(|r| Some((r["step_index"].as_i64()?, r)))
        .collect();
    if missing.is_empty() || !full.is_file() {
        return;
    }
    let Ok(file) = File::open(full) else { return };
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    while !missing.is_empty() {
        line.clear();
        let Ok(n) = reader.by_ref().take(MAX_LINE).read_until(b'\n', &mut line) else {
            break;
        };
        if !line.ends_with(b"\n") {
            if n as u64 == MAX_LINE && reader.skip_until(b'\n').is_ok() {
                continue;
            }
            break;
        }
        if !STEP.captures_iter(&line).any(|m| {
            std::str::from_utf8(&m[1])
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .is_some_and(|i| missing.contains_key(&i))
        }) {
            continue;
        }
        let Ok(mut full_record) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        let Some(record) = full_record["step_index"]
            .as_i64()
            .and_then(|i| missing.remove(&i))
        else {
            continue;
        };
        for key in FIELDS {
            let value = &mut full_record[key];
            let valid = if key == "tool_calls" {
                value.is_array()
            } else {
                value.is_string()
            };
            if valid && restore_field(record, key) {
                record[key] = value.take();
            }
        }
    }
}

fn entry(role: &str, text: &str, ts: &str) -> ChatEntry {
    ChatEntry {
        role: role.into(),
        text: text.into(),
        ts: ts.into(),
        ..Default::default()
    }
}

static SYSTEM: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^<SYSTEM_MESSAGE>").unwrap());

/// What other agents have sent through Axon, if it did not go into the input
/// box. The user cannot write such an entry.
fn from_axon(text: &str) -> impl Iterator<Item = &str> {
    static FORM: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^\[axon\] dispatch=|^(BLOCKED|WAIT): \[\w+\] |\| axon channel read \S+$")
            .unwrap()
    });
    text.split("[Message]").skip(1).filter_map(|block| {
        let (head, body) = block.split_once("content=")?;
        let body = body.trim().trim_end_matches("</SYSTEM_MESSAGE>").trim();
        (head.contains("sender=system") && FORM.is_match(body)).then_some(body)
    })
}

pub(crate) fn requests(text: &str) -> Vec<&str> {
    static REQUEST: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?s)<USER_REQUEST>(.*?)</USER_REQUEST>").unwrap());
    if REQUEST.is_match(text) {
        REQUEST
            .captures_iter(text)
            .map(|cap| cap.get(1).unwrap().as_str().trim())
            .filter(|s| !s.is_empty())
            .collect()
    } else if !SYSTEM.is_match(text) && !text.is_empty() {
        vec![text]
    } else {
        vec![]
    }
}

fn parse_records(mut records: Vec<(u64, Value)>, file: &Path) -> Vec<ChatEntry> {
    let mut values: Vec<Value> = records.iter_mut().map(|(_, v)| std::mem::take(v)).collect();
    restore(&mut values, file);
    let mut out = vec![];
    for ((offset, _), r) in records.into_iter().zip(values) {
        let step_index = r["step_index"].as_i64();
        let ts = string(&r["created_at"]);
        let text = string(&r["content"]);
        let mut line_out = vec![];
        match (string(&r["type"]), string(&r["source"])) {
            ("USER_INPUT", "USER_EXPLICIT") | ("SYSTEM_MESSAGE", _) => {
                let system = r["type"] == "SYSTEM_MESSAGE" || SYSTEM.is_match(text);
                if r["type"] == "SYSTEM_MESSAGE" {
                    line_out.extend(from_axon(text).map(|s| entry("user", s, ts)));
                }
                if r["type"] == "USER_INPUT" {
                    line_out.extend(requests(text).into_iter().map(|s| entry("user", s, ts)));
                }
                if system || text.contains("finished with result:") {
                    let events = background::system(text, ts, &EXIT);
                    if !events.is_empty() {
                        line_out.push(ChatEntry {
                            background_events: events,
                            ..entry("bg_event", "", ts)
                        });
                    }
                }
            }
            ("PLANNER_RESPONSE", "MODEL") => planner(&r, text, ts, &mut line_out),
            ("GENERIC", "MODEL") if !text.is_empty() => {
                let events = went_on(&r, ts, file);
                if let Some((summary, is_error)) = result(text) {
                    line_out.push(ChatEntry {
                        is_error,
                        background_events: events,
                        ..entry("tool_result", &summary, ts)
                    });
                } else if !events.is_empty() {
                    line_out.push(ChatEntry {
                        background_events: events,
                        ..entry("bg_event", "", ts)
                    });
                }
            }
            _ => {}
        }
        for (sub, item) in line_out.iter_mut().enumerate() {
            item.source_id = match step_index {
                Some(step) => format!("s{step}:{sub}"),
                None => format!("o{offset}:{sub}"),
            };
        }
        out.extend(line_out);
    }
    out
}

fn planner(r: &Value, text: &str, ts: &str, out: &mut Vec<ChatEntry>) {
    let thinking = string(&r["thinking"]);
    if !thinking.is_empty() {
        out.push(entry("thinking", &clip_line(thinking, 140), ts));
    }
    let calls = array(&r["tool_calls"]);
    let mut tools = vec![];
    let mut asked = false;
    for (n, call) in calls.iter().enumerate() {
        let name = string(&call["name"]);
        let args = &call["args"];
        if name == "ask_question" {
            let questions = parse_ask_questions(args);
            if !questions.is_empty() {
                asked = true;
                tools.push(ChatEntry {
                    questions,
                    ..entry("question", text, ts)
                });
                continue;
            }
        }
        let label = tool_label(name, args);
        tools.push(ChatEntry {
            tool_label: label.clone(),
            tool_diffs: tool_diff(name, args).into_iter().collect(),
            background_events: called(r, n, call, ts),
            ..entry("tool", &label, ts)
        });
    }
    if !asked && !text.is_empty() {
        out.push(ChatEntry {
            is_final: Some(calls.is_empty()),
            ..entry("assistant", text, ts)
        });
    }
    out.extend(tools);
}

fn tool_label(name: &str, args: &Value) -> String {
    let name = if name.is_empty() { "tool" } else { name };
    let key = match name {
        "run_command" => "CommandLine",
        "read_file" | "write_file" | "edit_file" => "Path",
        "search_web" => "query",
        _ => "",
    };
    let mut arg = string(&args[key]);
    if arg.is_empty()
        && let Some(map) = args.as_object()
    {
        arg = map
            .iter()
            .filter(|(_, v)| !string(v).is_empty())
            .min_by_key(|(k, _)| *k)
            .map_or("", |(_, v)| string(v));
    }
    if arg.is_empty() {
        name.into()
    } else {
        format!("{name}({})", clip_line(arg, 80))
    }
}

fn result(text: &str) -> Option<(String, bool)> {
    static META: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)^(Created At|Completed At|Log output):").unwrap());
    static ERROR: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)Encountered error|Error:|FAIL\b").unwrap());
    let mut lines = text
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !META.is_match(s));
    let first = lines.clone().next()?;
    let mut error = ERROR.is_match(first);
    let Some(exit) = EXIT.captures(text) else {
        return Some((clip_line(first, 100), error));
    };
    error |= &exit[1] != "0";
    let mut label = format!("exit {}", &exit[1]);
    if lines.any(|s| s.to_ascii_lowercase().starts_with("command output:"))
        && let Some(detail) = lines.find(|s| !s.starts_with('>') && !EXIT.is_match(s))
    {
        label.push_str(" · ");
        label.push_str(detail);
    }
    Some((clip_line(&label, 100), error))
}

fn tool_diff(name: &str, args: &Value) -> Option<crate::DiffFile> {
    use crate::turn_diff::{EditReplacement, build_edit_diff_file, build_write_diff_file};
    use std::borrow::Cow;

    if !matches!(name, "write_file" | "edit_file") {
        return None;
    }
    // In compact calls the top-level arguments are JSON-encoded individually.
    // Use the path as evidence of that format. Literal quotes in full records
    // and inside an already decoded Edits array are part of the file text.
    let path = args["Path"].as_str()?;
    let decoded_path = serde_json::from_str::<String>(path).ok();
    let compact = decoded_path.is_some();
    let path = decoded_path.as_deref().unwrap_or(path);
    fn scalar(raw: &str, compact: bool) -> Cow<'_, str> {
        if compact && let Ok(value) = serde_json::from_str::<String>(raw) {
            return Cow::Owned(value);
        }
        Cow::Borrowed(raw)
    }
    if name == "write_file" {
        return build_write_diff_file(
            path,
            &scalar(args["Content"].as_str()?, compact),
            args["Append"] == true || string(&args["Append"]).eq_ignore_ascii_case("true"),
        );
    }
    let decoded = args["Edits"]
        .as_str()
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let edits = array(decoded.as_ref().unwrap_or(&args["Edits"]));
    if edits.is_empty() {
        let old = scalar(args["Target"].as_str()?, compact);
        let new = scalar(args["Replacement"].as_str().unwrap_or_default(), compact);
        return build_edit_diff_file(
            path,
            &[EditReplacement {
                old_text: &old,
                new_text: &new,
            }],
        );
    }
    let replacements: Vec<_> = edits
        .iter()
        .filter_map(|e| {
            Some(EditReplacement {
                old_text: e["Target"].as_str()?,
                new_text: e["Replacement"].as_str().unwrap_or_default(),
            })
        })
        .collect();
    build_edit_diff_file(path, &replacements)
}
