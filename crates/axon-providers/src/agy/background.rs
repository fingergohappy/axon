//! Background tasks are signalled by a tool call, tool output, then a system message.
use std::path::Path;
use std::sync::LazyLock;

use super::string;
use crate::{
    BackgroundTaskEvent as Event, BackgroundTaskItem,
    BackgroundTaskKind::{self as Kind, Shell, Subagent},
    BackgroundTaskStatus::{Done, Error, Running},
    clip_line,
};
use axon_proto::words;
use regex::Regex;
use serde_json::Value;

static UUID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$").unwrap()
});

fn event(action: &str, kind: Kind, id: &str, ts: &str) -> Event {
    Event {
        action: action.into(),
        kind: Some(kind),
        id: id.into(),
        ts: ts.into(),
        ..Default::default()
    }
}

/// Whether this hook is of a conversation that a subagent has. After `/new` and `/fork` a conversation
/// is its own root.
pub(super) fn is_of_subagent(hook: &Value) -> bool {
    let root = string(&hook["rootConversationId"]);
    !root.is_empty() && root != string(&hook["conversationId"])
}

/// See `AgentProvider::subagent_report`.
pub(super) fn report(hook: &Value) -> Option<crate::SubagentReport> {
    let id = string(&hook["conversationId"]);
    if !is_of_subagent(hook) || id.is_empty() {
        return None;
    }
    let reason = string(&hook["terminationReason"]);
    let is = |reasons: &[&str]| reasons.iter().any(|r| reason.eq_ignore_ascii_case(r));
    let ended = match string(&hook["hookEventName"]) {
        "Stop" if !string(&hook["error"]).is_empty() || is(&["ERROR"]) => Some(Error),
        "Stop" if is(&["USER_CANCELED", "USER_CANCELLED"]) => Some(Done),
        // It also ends its turn to wait for a command of its own.
        "Stop" if hook["fullyIdle"] == false => None,
        "Stop" => Some(Done),
        _ => None,
    };
    Some(crate::SubagentReport {
        id: id.into(),
        root: string(&hook["rootConversationId"]).into(),
        ended,
    })
}

fn unquote(v: &Value) -> String {
    let s = string(v);
    serde_json::from_str::<String>(s).unwrap_or_else(|_| s.into())
}

/// `at` is the step that the result of this call gets.
pub(super) fn call(name: &str, args: &Value, ts: &str, at: Option<i64>) -> Vec<Event> {
    let mut out = vec![];
    match name {
        "run_command" | "invoke_subagent" => {
            let (kind, title, subtitle) = if name == "run_command" {
                (Shell, "toolSummary", "CommandLine")
            } else {
                (Subagent, "Role", "TypeName")
            };
            let title = clip_line(&unquote(&args[title]), 80);
            let subtitle = clip_line(
                &unquote(&args[subtitle]),
                if kind == Shell { 120 } else { 80 },
            );
            if kind == Subagent || !title.is_empty() || !subtitle.is_empty() {
                out.push(Event {
                    title,
                    subtitle,
                    alias_id: alias(at),
                    ..event("pending_call", kind, "", ts)
                });
            }
        }
        "manage_subagents" => match unquote(&args["Action"]).to_ascii_lowercase().as_str() {
            "kill_all" => out.push(Event {
                detail: words::STOPPED.into(),
                ..event("kill_all_subagents", Subagent, "", ts)
            }),
            "kill" => {
                let ids = &args["ConversationIds"];
                let decoded = serde_json::from_str::<Value>(string(ids)).ok();
                if let Some(ids) = decoded.as_ref().unwrap_or(ids).as_array() {
                    for id in ids.iter().map(unquote).filter(|s| !s.is_empty()) {
                        out.push(Event {
                            status: Some(Done),
                            detail: words::STOPPED.into(),
                            only_known: true,
                            ..event("finish", Subagent, &id, ts)
                        });
                    }
                }
            }
            _ => {}
        },
        "manage_task" if unquote(&args["Action"]).eq_ignore_ascii_case("list") => {
            out.push(event("list_shells", Shell, "", ts));
        }
        "send_message" => {
            let id = unquote(&args["Recipient"]);
            if UUID.is_match(&id) {
                out.push(event("resume_subagent", Subagent, &id, ts));
            }
        }
        _ => {}
    }
    out
}

fn field<'a>(text: &'a str, key: &str) -> &'a str {
    text.lines()
        .map(str::trim)
        .find_map(|line| {
            line.get(..key.len())
                .filter(|s| s.eq_ignore_ascii_case(key))
                .map(|_| line[key.len()..].trim())
        })
        .unwrap_or_default()
}

fn log_path(text: &str) -> String {
    text.trim_start_matches("file://")
        .trim_end_matches(['.', ',', ';', ')'])
        .into()
}

fn subagent(value: &Value, file: &Path) -> Option<BackgroundTaskItem> {
    let id = string(&value["conversationId"]);
    if id.is_empty() {
        return None;
    }
    let mut log = log_path(string(&value["logAbsoluteUri"]));
    if log.is_empty() {
        log = log_path(string(&value["transcript"]));
    }
    if log.is_empty()
        && UUID.is_match(id)
        && let Some(root) = file
            .ancestors()
            .find(|p| p.ends_with("antigravity-cli/brain"))
    {
        log = root
            .join(id)
            .join(".system_generated/logs/transcript.jsonl")
            .to_string_lossy()
            .into_owned();
    }
    let status = match string(&value["state"]).to_ascii_lowercase().as_str() {
        "done" | "completed" | "stopped" | "idle" | "killed" => Done,
        "error" | "failed" => Error,
        _ => Running,
    };
    let optional = |s: &str| (!s.is_empty()).then(|| clip_line(s, 80));
    Some(BackgroundTaskItem {
        id: id.into(),
        kind: Subagent,
        title: clip_line(string(&value["role"]), 80),
        subtitle: optional(string(&value["type"])),
        status,
        started_at: None,
        finished_at: None,
        log_path: (!log.is_empty()).then_some(log),
        detail: optional(string(&value["stateDetail"])),
    })
}

/// The lines before the text of a result. What is said about tasks counts only
/// right after them, as a command can print the same.
const HEAD: &str = r"(?i)\A(?:\s*(?:Created|Completed) At:.*\n)*\s*";

/// Told as the result of the call and once more as a message.
fn cancelled(id: &str, ts: &str) -> Event {
    Event {
        status: Some(Done),
        detail: words::STOPPED.into(),
        only_known: true,
        ..event("finish", Shell, id, ts)
    }
}

fn listed(tasks: &Value) -> Option<Vec<BackgroundTaskItem>> {
    let item = |task: &Value| {
        Some(BackgroundTaskItem {
            id: task["taskId"].as_str()?.into(),
            kind: Shell,
            title: clip_line(string(&task["toolSummary"]), 80),
            subtitle: None,
            status: Running,
            started_at: None,
            finished_at: None,
            log_path: None,
            detail: None,
        })
    };
    tasks.as_array()?.iter().map(item).collect()
}

fn payload(rest: &str, start: char) -> Option<Value> {
    serde_json::Deserializer::from_str(&rest[rest.find(start)?..])
        .into_iter()
        .next()?
        .ok()
}

/// Joins a call to its result: only that tells which of several calls went on in
/// the background.
fn alias(step: Option<i64>) -> String {
    step.map(|n| format!("step-{n}")).unwrap_or_default()
}

/// `is_cut` if the log has only a part of the text.
pub(super) fn generic(
    text: &str,
    ts: &str,
    file: &Path,
    step: Option<i64>,
    is_cut: bool,
) -> Vec<Event> {
    static START: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"{HEAD}Tool is running as a background task with task id:\s*(\S+)"
        ))
        .unwrap()
    });
    static ACTIVE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)active subagent\(s\):").unwrap());
    static CANCELLED: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(&format!(r#"{HEAD}Task "([^"]+)" cancell?ed\b"#)).unwrap());
    static LIST: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"{HEAD}(?:No background tasks are|You have (\d+) background task\(s\)) currently running"
        ))
        .unwrap()
    });
    let mut out = vec![];
    if let Some(c) = CANCELLED.captures(text) {
        out.push(cancelled(&c[1], ts));
    }
    if !is_cut
        && let Some(c) = LIST.captures(text)
        && let Some(tasks) = match c.get(1) {
            None => Some(vec![]),
            // A list that is not understood would end tasks that still run.
            Some(count) => payload(&text[c.get(0).unwrap().end()..], '[')
                .and_then(|v| listed(&v))
                .filter(|tasks| count.as_str().parse() == Ok(tasks.len())),
        }
    {
        out.push(Event {
            snapshot: tasks,
            ..event("snapshot_shells", Shell, "", ts)
        });
    }
    if let Some(c) = START.captures(text) {
        out.push(Event {
            status: Some(Running),
            title: clip_line(field(text, "Task Description:"), 80),
            log_path: log_path(field(text, "Task logs are available at:")),
            alias_id: alias(step),
            ..event("start", Shell, &c[1], ts)
        });
    }
    if let Some((_, rest)) = text.split_once("Created the following subagent:")
        && let Some(v) = payload(rest, '{')
        && let Some(task) = subagent(&v, file)
    {
        out.push(Event {
            status: Some(Running),
            title: task.title,
            subtitle: task.subtitle.unwrap_or_default(),
            log_path: task.log_path.unwrap_or_default(),
            alias_id: alias(step),
            ..event("start", Subagent, &task.id, ts)
        });
    }
    if let Some(marker) = ACTIVE.find(text)
        && let Some(Value::Array(items)) = payload(&text[marker.end()..], '[')
    {
        out.push(Event {
            snapshot: items.iter().filter_map(|v| subagent(v, file)).collect(),
            ..event("snapshot_subagents", Subagent, "", ts)
        });
    }
    out
}

pub(super) fn system(text: &str, ts: &str, exit: &Regex) -> Vec<Event> {
    static MESSAGE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?m)^(?:<SYSTEM_MESSAGE>)?\[Message\]").unwrap());
    // The output of the task follows, and can contain anything.
    static END: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?i)\A\s*(?:[a-z]+=\S+\s+)*(?:content=\s*)?Task id "([^"]+)" (?:finished with result:|was (cancell?ed)\b)"#,
        )
        .unwrap()
    });
    static FAILURE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)timed?\s*out|killed|terminated|failed|error:").unwrap());
    let mut out = vec![];
    for block in MESSAGE.split(text) {
        if let Some(task) = END.captures(block) {
            if task.get(2).is_some() {
                out.push(Event {
                    log_path: log_path(field(block, "Log:")),
                    ..cancelled(&task[1], ts)
                });
                break;
            }
            let duration = field(block, "Duration:");
            let (failed, detail) = match exit.captures(block) {
                Some(c) => (
                    &c[1] != "0",
                    if duration.is_empty() {
                        format!("exit {}", &c[1])
                    } else {
                        format!("exit {} · {duration}", &c[1])
                    },
                ),
                None => (FAILURE.is_match(block), duration.into()),
            };
            out.push(Event {
                status: Some(if failed { Error } else { Done }),
                log_path: log_path(field(block, "Log:")),
                detail,
                ..event("finish", Shell, &task[1], ts)
            });
            // agy sends each of these alone, so what follows is still output.
            break;
        } else if let Some(id) = block
            .split_whitespace()
            .find_map(|s| s.strip_prefix("sender="))
            .filter(|s| UUID.is_match(s))
        {
            let detail = block
                .split_once("content=")
                .and_then(|(_, body)| {
                    body.trim()
                        .trim_end_matches("</SYSTEM_MESSAGE>")
                        .trim()
                        .lines()
                        .find(|line| !line.trim().is_empty())
                })
                .unwrap_or(words::DONE.get());
            out.push(Event {
                status: Some(Done),
                detail: clip_line(detail, 80),
                only_known: true,
                is_guess: true,
                ..event("finish", Subagent, id, ts)
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EnvMap, user_home};
    use tempfile::TempDir;

    const ID: &str = "00000000-0000-4000-8000-000000000001";

    #[test]
    fn snapshot_marker_accepts_mixed_case_and_preserves_payload_case() {
        let dir = TempDir::new().unwrap();
        let env = EnvMap::from([("HOME".into(), dir.path().to_str().unwrap().to_owned())]);
        let file = Path::new(user_home(&env)).join("transcript.jsonl");
        let list = serde_json::json!([{"conversationId":ID,"role":"Check API"}]);
        let events = generic(
            &format!("有 1 个 AcTiVe Subagent(S):\n{list}"),
            "",
            &file,
            None,
            false,
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].action, "snapshot_subagents");
        assert_eq!(events[0].snapshot[0].id, ID);
        assert_eq!(events[0].snapshot[0].title, "Check API");
    }

    #[test]
    fn completion_strips_closing_tag_before_trailing_whitespace() {
        let exit = Regex::new(r"Command exited with code (\d+)").unwrap();
        for (content, expected) in [("All done", "All done"), ("  ", "Done")] {
            let message = format!(
                "<SYSTEM_MESSAGE>[Message] sender={ID} content=\n \n{content}</SYSTEM_MESSAGE> \r\n"
            );
            let events = system(&message, "", &exit);
            assert_eq!(events[0].detail, expected);
        }
    }
}
