//! The readable trace of a worker, shown by `axon peek`. Kept to a small ring:
//! the full stream stays in the output file of the turn.
use std::collections::VecDeque;

use axon_dispatch::{headless::Worker, watchdog::redact_line};
use axon_proto::headless::WorkerState;
use axon_providers::headless::{WorkerEvent, provider_name};
use chrono::{DateTime, Local, Utc};
use serde::{Deserialize, Serialize};

const MAX_STEPS: usize = 80;
const MAX_TEXT: usize = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Turn,
    Tool,
    ToolDone,
    ToolFailed,
    Text,
    End,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Step {
    at: i64,
    kind: Kind,
    text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    id: String,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Steps(VecDeque<Step>);

impl Steps {
    pub fn decode(json: &str) -> Self {
        Self(serde_json::from_str(json).unwrap_or_default())
    }

    /// What is stored or shown is masked here and not in `push`: a credential
    /// can arrive in two pieces.
    pub fn encode(&self) -> String {
        let steps: Vec<_> = self
            .0
            .iter()
            .map(|step| Step {
                text: redact_line(&step.text),
                ..step.clone()
            })
            .collect();
        serde_json::to_string(&steps).unwrap_or_else(|_| "[]".into())
    }

    fn push(&mut self, kind: Kind, id: &str, text: &str) {
        if self.0.len() == MAX_STEPS {
            self.0.pop_front();
        }
        self.0.push_back(Step {
            at: Utc::now().timestamp(),
            kind,
            text: text.chars().take(MAX_TEXT).collect(),
            id: id.into(),
        });
    }

    pub fn turn(&mut self, headline: &str) {
        self.push(Kind::Turn, "", headline);
    }

    pub fn end(&mut self, status: &str) {
        self.push(Kind::End, "", status);
    }

    pub fn event(&mut self, event: &WorkerEvent) {
        match event {
            WorkerEvent::ToolActivity {
                id,
                tool,
                summary,
                done: false,
                ..
            } => {
                let text = if summary.is_empty() {
                    tool.clone()
                } else {
                    format!("{tool}: {summary}")
                };
                self.push(Kind::Tool, id, &text);
            }
            WorkerEvent::ToolActivity { id, is_error, .. } => {
                if let Some(step) = self
                    .0
                    .iter_mut()
                    .rev()
                    .find(|step| step.kind == Kind::Tool && step.id == *id)
                {
                    step.kind = if *is_error {
                        Kind::ToolFailed
                    } else {
                        Kind::ToolDone
                    };
                }
            }
            WorkerEvent::AssistantOutput { text, is_delta } => match self.0.back_mut() {
                // Only deltas carry an ID, so whole messages never merge.
                Some(step) if *is_delta && step.kind == Kind::Text && step.id == "delta" => {
                    let room = MAX_TEXT.saturating_sub(step.text.chars().count());
                    step.text.extend(text.chars().take(room));
                }
                _ => self.push(Kind::Text, if *is_delta { "delta" } else { "" }, text),
            },
            _ => {}
        }
    }

    pub fn render(&self, worker: &Worker, lines: usize) -> String {
        let info = &worker.summary;
        let mut head = vec![provider_name(info.provider).to_owned()];
        head.extend(info.profile.as_ref().map(|name| format!("profile {name}")));
        head.push(state_label(info.state).into());
        if info.queued > 0 {
            head.push(format!("{} queued", info.queued));
        }
        head.push(info.cwd.clone());
        let mut out = vec![head.join(" · "), format!("channel {}", info.channel_id)];
        if let Some(session) = &info.provider_session_id {
            out.push(format!("session {session}"));
        }
        out.push(String::new());
        out.extend(self.0.iter().map(|step| {
            let mark = match step.kind {
                Kind::Turn => "▶",
                Kind::Tool => "…",
                Kind::ToolDone => "✓",
                Kind::ToolFailed => "✗",
                Kind::Text => " ",
                Kind::End => "■",
            };
            let text = redact_line(&step.text);
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            format!("{} {mark} {text}", clock(step.at))
        }));
        // Keep the header: without it a short tail does not say what it is.
        let header = out.len() - self.0.len();
        let skip = out.len().saturating_sub(lines.max(header + 1));
        out.drain(header..(header + skip).min(out.len()));
        out.join("\n")
    }
}

fn clock(at: i64) -> String {
    DateTime::from_timestamp(at, 0)
        .map(|time| time.with_timezone(&Local).format("%H:%M:%S").to_string())
        .unwrap_or_default()
}

fn state_label(state: WorkerState) -> &'static str {
    match state {
        WorkerState::IdleCold => "idle",
        WorkerState::WaitingLead => "waiting for the lead",
        other => other.as_str(),
    }
}
