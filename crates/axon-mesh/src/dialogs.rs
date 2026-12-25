//! The dialogs an agent has open. It reports when it opens one, but not when
//! the user answers: only that some tool has finished. That tool may belong to
//! another dialog, or to a subagent, while this one still waits for a choice.
use std::collections::HashMap;

use axon_proto::address::InstanceId;
use axon_providers::NormalizedHookEventType as Event;
use serde_json::Value;

#[derive(Debug, PartialEq)]
struct Dialog {
    /// The subagent that asks. Empty for the agent itself.
    agent: String,
    question: bool,
    /// Empty if the agent did not say what it asks about.
    tool: String,
    input: Value,
}

#[derive(Default)]
pub(crate) struct Dialogs(HashMap<InstanceId, Vec<Dialog>>);

/// The tool in a hook and its input, under the names that each agent uses.
fn tool(payload: &Value) -> (&str, &Value) {
    let call = &payload["toolCall"];
    let name = [&payload["tool_name"], &call["name"], &payload["toolName"]];
    let input = [&payload["tool_input"], &call["args"], &payload["input"]];
    (
        name.iter().find_map(|v| v.as_str()).unwrap_or_default(),
        input.iter().find(|v| !v.is_null()).unwrap_or(&&Value::Null),
    )
}

fn agent(payload: &Value) -> &str {
    payload["agent_id"].as_str().unwrap_or_default()
}

impl Dialogs {
    /// Note what a hook says. True if a dialog is still open after it.
    pub fn report(&mut self, instance: &InstanceId, kind: Event, payload: &Value) -> bool {
        let open = self.0.entry(instance.clone()).or_default();
        let (tool, input) = tool(payload);
        let agent = agent(payload);
        match kind {
            Event::Permission | Event::Question if !tool.is_empty() => {
                let dialog = Dialog {
                    agent: agent.into(),
                    question: kind == Event::Question,
                    tool: tool.into(),
                    input: input.clone(),
                };
                if !open.contains(&dialog) {
                    open.push(dialog);
                }
            }
            // A notification repeats a dialog without naming it.
            Event::Permission | Event::Question | Event::Waiting if !open.is_empty() => {}
            Event::Permission | Event::Question | Event::Waiting => open.push(Dialog {
                agent: String::new(),
                question: true,
                tool: String::new(),
                input: Value::Null,
            }),
            Event::ToolUse => {
                open.retain(|d| !d.tool.is_empty());
                // The input may have been changed on the way, as by answers.
                let same = |d: &Dialog| d.tool == tool && d.agent == agent;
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
            // A subagent in the background can still ask while the agent itself
            // ends its turn or begins another one.
            Event::UserPrompt | Event::TurnDone | Event::Error
                if payload["hook_event_name"] != "Interrupt" =>
            {
                open.retain(|d| !d.agent.is_empty())
            }
            _ => open.clear(),
        }
        !open.is_empty()
    }

    /// A subagent has ended. True if that closed a dialog.
    pub fn agent_ended(&mut self, instance: &InstanceId, payload: &Value) -> bool {
        let Some(open) = self.0.get_mut(instance) else {
            return false;
        };
        let (before, agent) = (open.len(), agent(payload));
        open.retain(|d| d.agent.is_empty() || d.agent != agent);
        open.len() < before
    }

    pub fn is_open(&self, instance: &InstanceId) -> bool {
        self.0.get(instance).is_some_and(|open| !open.is_empty())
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

        // Without a name it lasts until anything goes on.
        assert!(d.report(&id, Event::Waiting, &json!({})));
        assert!(!d.report(&id, Event::ToolUse, &a));
        let ask = json!({"toolCall": {"name": "ask_question", "args": {"questions": []}}});
        assert!(d.report(&id, Event::Question, &ask));
        assert!(d.is_open(&id));
        assert!(!d.report(&id, Event::ToolUse, &ask));
    }

    #[test]
    fn a_subagent_can_ask_after_the_end_of_the_turn() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        let by = |agent: &str| {
            let mut payload = tool("Bash", "a");
            payload["agent_id"] = agent.into();
            payload
        };
        assert!(d.report(&id, Event::Permission, &by("x")));
        assert!(d.report(&id, Event::TurnDone, &json!({"hook_event_name": "Stop"})));
        assert!(d.report(&id, Event::UserPrompt, &json!({})));
        // The same command in the agent itself is another one.
        assert!(d.report(&id, Event::ToolUse, &tool("Bash", "a")));
        assert!(!d.agent_ended(&id, &by("y")));
        assert!(d.agent_ended(&id, &by("x")));
        assert!(!d.is_open(&id));

        assert!(d.report(&id, Event::Permission, &by("x")));
        assert!(!d.report(
            &id,
            Event::TurnDone,
            &json!({"hook_event_name": "Interrupt"})
        ));
    }
}
