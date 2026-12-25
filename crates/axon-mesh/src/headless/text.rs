//! What goes into a turn and what is made of its end. No I/O.
use std::fmt::Write;

use axon_dispatch::{
    channel::{embed, is_report_section, prose_lines, sections},
    headless::{Turn, Worker},
    watchdog::redact,
};
use axon_proto::headless::WorkerState;
use axon_providers::headless::{TurnResult, provider_name};

const MAX_BODY: usize = 200_000;

const RULES: &str = "\
You are a headless worker started by Axon. Nobody watches this run and nobody can answer a prompt.
- Do the task inside the boundaries it sets, then end this turn with one final message. Axon stores that message as your report and notifies the lead. Do not run `axon reply` and do not edit the channel document.
- The first line of the final message must be one of:
  DONE: <one-line result>
  BLOCKED: <what stopped you>
  QUESTION: <the exact decision you need, with the options>
  Below it give the evidence: absolute paths of the files you changed, the commands you ran and what they really printed, and what you left out. Write it in the language of the task.
- Never call an interactive question or permission tool. If you need a decision from the lead, end the turn with QUESTION. You will be resumed with the answer.
- Your process ends together with this turn, so wait for the commands you start instead of leaving them in the background.
- You cannot hand work to others: `axon dispatch` and `axon worker spawn` are refused here.
- Never put passwords, tokens or login codes into the final message.
";

const REMINDER: &str = "\
You are still a headless worker with the same rules: finish in this turn and end with one final message whose first line starts with DONE:, BLOCKED: or QUESTION:.
";

pub(super) struct Prompt {
    pub text: String,
    /// For a provider that cannot take the document inline.
    pub long: String,
}

/// The first turn gets the whole document. A resumed one gets everything that
/// was added since, not only the last section.
pub(super) fn prompt(worker: &Worker, turn: &Turn) -> Prompt {
    let info = &worker.summary;
    let channel = &info.channel_id;
    let headline = turn.request.headline.trim();
    let parts = sections(&turn.document);
    let resumed = info.provider_session_id.is_some() && worker.fed_sections <= parts.len();
    let (rules, what, document) = if resumed {
        let key = info.worker_key.to_string();
        let new: String = parts[worker.fed_sections..]
            .iter()
            .filter(|part| !(is_report_section(part) && part.contains(&key)))
            .copied()
            .collect();
        (
            REMINDER,
            "New text in the task document since your last turn",
            new,
        )
    } else {
        (RULES, "The task document", turn.document.clone())
    };
    let mut head = rules.to_owned();
    if !headline.is_empty() {
        let _ = write!(head, "\nInstruction from the lead: {headline}\n");
    }
    let text = if document.trim().is_empty() {
        format!(
            "{head}\nNothing was added to the task document ({channel}) since your last turn.\n"
        )
    } else {
        format!("{head}\n{what} (channel {channel}):\n\n{document}")
    };
    let long = format!(
        "{head}\n{what} is too long to include. Read it with `axon channel read {channel}` before you start.\n"
    );
    Prompt { text, long }
}

/// Why the process is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Ended {
    Exited(String),
    TimedOut(u64),
    Stopped,
    NotStarted(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Verdict {
    pub status: String,
    pub body: String,
    pub state: WorkerState,
    pub error: String,
}

/// A result printed by the CLI decides. The exit code cannot: pi exits with 0
/// after a failed request.
pub(super) fn verdict(
    result: Option<&TurnResult>,
    ended: &Ended,
    hint: &str,
    stderr: &str,
) -> Verdict {
    if let Some(result) = result.filter(|result| result.ok) {
        if !result.final_text.trim().is_empty() {
            return answered(&result.final_text);
        }
        return failed("这一轮正常结束，但没有任何输出", &[], "");
    }
    let reason = match (result, ended) {
        (Some(result), _) => format!("运行出错：{}", result.error),
        (None, Ended::Exited(how)) => format!("进程没有给出结果就退出了（{how}）"),
        (None, Ended::TimedOut(secs)) => format!("超过 --timeout {secs} 秒，进程已结束"),
        (None, Ended::Stopped) => "worker 已被 axon kill 停止".into(),
        (None, Ended::NotStarted(why)) => format!("没能启动：{why}"),
    };
    let mut lines: Vec<String> = Vec::new();
    for text in [hint, stderr] {
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            if !lines.iter().any(|seen| seen == line) {
                lines.push(line.to_owned());
            }
        }
    }
    let partial = result.map_or("", |result| result.final_text.as_str());
    failed(&reason, &redact(&lines), partial)
}

fn failed(reason: &str, lines: &[String], partial: &str) -> Verdict {
    let reason = redact(&[one_line(reason)]).concat();
    let mut body = format!("{reason}\n");
    if !lines.is_empty() {
        // Four backticks, so that a fence in the output cannot end the block.
        let _ = write!(body, "\n最后的报错输出：\n\n````text\n{}\n````\n", {
            lines.join("\n").replace("````", "'```")
        });
    }
    if !partial.trim().is_empty() {
        let _ = write!(body, "\n出错前的输出：\n\n{}", embed(clip(partial)));
    }
    Verdict {
        status: format!("BLOCKED: [worker] {reason}"),
        body,
        state: WorkerState::Failed,
        error: reason,
    }
}

fn answered(text: &str) -> Verdict {
    let text = clip(text.trim());
    let Some((kind, status, line)) = marker(text) else {
        let first = prose_lines(text)
            .into_iter()
            .map(one_line)
            .find(|line| !line.is_empty())
            .unwrap_or_else(|| "已结束".into());
        return Verdict {
            status: format!("DONE: {}", first.trim_start_matches(['#', ' '])),
            body: format!(
                "{}\n（最终输出没有写 DONE/BLOCKED/QUESTION，按 DONE 处理，请自行确认。）\n",
                embed(text)
            ),
            state: WorkerState::IdleCold,
            error: String::new(),
        };
    };
    // The section already shows the status line above the body.
    let body = text
        .strip_prefix(line)
        .map_or(text, |rest| rest.trim_start_matches(['\r', '\n']));
    Verdict {
        status,
        body: embed(body),
        state: if kind == "DONE" {
            WorkerState::IdleCold
        } else {
            WorkerState::WaitingLead
        },
        error: String::new(),
    }
}

/// Find the status anywhere in the text, because models like to write a
/// sentence first. A request for the lead outranks DONE: overlooking one
/// leaves the task hanging.
fn marker(text: &str) -> Option<(&'static str, String, &str)> {
    let lines = prose_lines(text);
    ["QUESTION", "BLOCKED", "DONE"]
        .into_iter()
        .find_map(|kind| {
            lines.iter().enumerate().find_map(|(at, line)| {
                let decorated = |c: char| c.is_whitespace() || "*_#>".contains(c);
                let rest = line
                    .trim_start_matches(decorated)
                    .strip_prefix(kind)?
                    .trim_start_matches(['*', '_']);
                let rest = rest
                    .strip_prefix(':')
                    .or_else(|| rest.strip_prefix('：'))?
                    .trim_start_matches(decorated);
                let mut summary = one_line(rest);
                if line.trim_start().starts_with("**") {
                    summary = summary.trim_end_matches("**").to_owned();
                }
                if summary.is_empty() {
                    summary = lines[at + 1..]
                        .iter()
                        .map(|line| one_line(line))
                        .find(|line| !line.is_empty())
                        .unwrap_or_else(|| "（没有说明）".into());
                }
                Some((kind, format!("{kind}: {summary}"), *line))
            })
        })
}

pub(super) fn state_of(status: &str) -> WorkerState {
    if status.starts_with("DONE:") {
        WorkerState::IdleCold
    } else {
        WorkerState::WaitingLead
    }
}

/// Tells the lead who ran and how to go on. It also marks the section as this
/// worker's own, which is then not fed back to it.
pub(super) fn footer(worker: &Worker, usage: &str, seconds: i64) -> String {
    let info = &worker.summary;
    let mut facts = vec![
        format!("worker `{}`", info.worker_key),
        provider_name(info.provider).to_owned(),
    ];
    facts.extend(
        info.profile
            .as_ref()
            .map(|name| format!("profile `{name}`")),
    );
    facts.push(format!("{}m{:02}s", seconds / 60, seconds % 60));
    if !usage.is_empty() {
        facts.push(usage.to_owned());
    }
    format!(
        "\n---\n{}。继续：`axon channel append {} \"...\"`，再 `axon dispatch {} <文档路径> \"...\"`。\n",
        facts.join(" · "),
        info.channel_id,
        info.worker_key
    )
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clip(text: &str) -> &str {
    let mut end = text.len().min(MAX_BODY);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
