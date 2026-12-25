//! The dialogs an agent has open. It reports when it opens one, but not when
//! the user answers: only that some tool has finished. That tool may belong to
//! another dialog, or to a subagent, while this one still waits for a choice.
use std::collections::HashMap;

use axon_proto::address::InstanceId;
use axon_providers::NormalizedHookEventType as Event;
use serde_json::Value;

#[derive(Debug, PartialEq)]
struct Dialog {
    question: bool,
    tool: String,
    input: Value,
}

#[derive(Default)]
pub(crate) struct Dialogs(HashMap<InstanceId, Vec<Dialog>>);

impl Dialogs {
    /// Note what a hook says. True if a dialog is still open after it.
    pub fn report(&mut self, instance: &InstanceId, kind: Event, payload: &Value) -> bool {
        let open = self.0.entry(instance.clone()).or_default();
        let tool = payload["tool_name"].as_str().unwrap_or_default();
        let input = &payload["tool_input"];
        match kind {
            // A notification repeats a dialog without naming it.
            Event::Permission | Event::Question if !tool.is_empty() => {
                let dialog = Dialog {
                    question: kind == Event::Question,
                    tool: tool.into(),
                    input: input.clone(),
                };
                if !open.contains(&dialog) {
                    open.push(dialog);
                }
            }
            Event::Permission | Event::Question | Event::Waiting => {}
            Event::ToolUse => {
                // The input may have been changed on the way, as by answers.
                let same = |d: &Dialog| d.tool == tool;
                let index = open
                    .iter()
                    .position(|d| same(d) && d.input == *input)
                    .or_else(|| {
                        (open.iter().filter(|d| same(d)).count() == 1)
                            .then(|| open.iter().position(same))?
                    });
                if let Some(index) = index {
                    open.remove(index);
                }
            }
            _ => open.clear(),
        }
        !open.is_empty()
    }

    /// The user chose something in the first dialog. True if this was a
    /// request for permission and no other dialog is left.
    pub fn answered(&mut self, instance: &InstanceId) -> bool {
        let Some(open) = self.0.get_mut(instance) else {
            return false;
        };
        // A question can have several pages.
        if open.first().is_none_or(|d| d.question) {
            return false;
        }
        open.remove(0);
        open.is_empty()
    }

    pub fn clear(&mut self, instance: &InstanceId) {
        self.0.remove(instance);
    }

    pub fn retain(&mut self, live: impl Fn(&InstanceId) -> bool) {
        self.0.retain(|id, _| live(id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tool(name: &str, command: &str) -> Value {
        json!({"tool_name": name, "tool_input": {"command": command}})
    }

    #[test]
    fn a_dialog_is_open_until_its_own_tool_has_run() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        let (a, b) = (tool("Bash", "a"), tool("Bash", "b"));
        assert!(d.report(&id, Event::Permission, &a));
        assert!(d.report(&id, Event::Permission, &b));
        // The same dialog again, without a name and with one.
        assert!(d.report(&id, Event::Permission, &json!({})));
        assert!(d.report(&id, Event::Permission, &b));
        // A subagent's tool, then the tool of the first dialog.
        assert!(d.report(&id, Event::ToolUse, &tool("Read", "x")));
        assert!(d.report(&id, Event::ToolUse, &a));
        assert!(!d.report(&id, Event::ToolUse, &b));

        // Answers are added to the input of a question.
        let ask = json!({"tool_name": "AskUserQuestion", "tool_input": {"questions": []}});
        assert!(d.report(&id, Event::Question, &ask));
        assert!(!d.answered(&id));
        let done = json!({"tool_name": "AskUserQuestion", "tool_input": {"answers": {}}});
        assert!(!d.report(&id, Event::ToolUse, &done));

        assert!(d.report(&id, Event::Permission, &a));
        assert!(d.report(&id, Event::Permission, &b));
        assert!(!d.answered(&id));
        assert!(d.answered(&id));
        assert!(!d.answered(&id));

        assert!(d.report(&id, Event::Permission, &a));
        assert!(!d.report(&id, Event::TurnDone, &json!({})));
    }
}
