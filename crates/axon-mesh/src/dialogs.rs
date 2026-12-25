//! The dialogs an agent has open. It reports when it opens one, but not when
//! the user answers: only that some tool has finished. That tool may belong to
//! another dialog, or to a subagent, while this one still waits for a choice.
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use axon_proto::address::InstanceId;
use axon_providers::NormalizedHookEventType as Event;
use serde_json::Value;

#[derive(Debug, PartialEq)]
struct Dialog {
    /// The subagent that asks. Empty for the agent itself.
    agent: String,
    kind: Event,
    /// Empty if the agent did not say what it asks about.
    tool: String,
    input: Value,
    /// Answered from the phone, which had checked that it was in front. An
    /// agent need not report that a tool will not run.
    settled: Option<Instant>,
}

/// How long an agent may take to close a dialog that the phone has answered.
const CLOSING: Duration = Duration::from_secs(3);

#[derive(Default)]
struct State {
    open: Vec<Dialog>,
    /// The user allowed these. The agent will report that their tools have run.
    /// Until then nothing proves that the key has closed the dialog.
    answered: Vec<Dialog>,
    /// The agent itself has ended its turn. Its subagents may go on.
    turn_over: bool,
}

#[derive(Default)]
pub(crate) struct Dialogs(HashMap<InstanceId, State>);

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

impl Dialog {
    /// A notification without a name that came after the dialog of a subagent
    /// was closed: an agent whose turn is over does not ask.
    fn is_stray(&self, turn_over: bool) -> bool {
        turn_over && self.kind == Event::Permission && self.agent.is_empty() && self.tool.is_empty()
    }
}

impl Dialogs {
    /// Note what a hook says. True if a dialog is still open after it.
    pub fn report(&mut self, instance: &InstanceId, kind: Event, payload: &Value) -> bool {
        let state = self.0.entry(instance.clone()).or_default();
        let (tool, input) = tool(payload);
        let agent = agent(payload);
        let dialog = Dialog {
            agent: agent.into(),
            kind,
            tool: tool.into(),
            input: input.clone(),
            settled: None,
        };
        let same_agent = |d: &Dialog| d.agent == agent;
        match kind {
            Event::Permission | Event::Question if !tool.is_empty() => {
                // The same one may have been announced without a name.
                state
                    .open
                    .retain(|d| !d.tool.is_empty() || d.kind == Event::Waiting || !same_agent(d));
                if !state.open.contains(&dialog) {
                    state.open.push(dialog);
                }
            }
            // A notification repeats a dialog without naming it.
            Event::Permission | Event::Question if !state.open.is_empty() => {}
            Event::Waiting if state.open.contains(&dialog) => {}
            Event::Permission | Event::Question | Event::Waiting => state.open.push(dialog),
            Event::ToolUse => {
                state.turn_over &= !agent.is_empty();
                let over = state.turn_over;
                for list in [&mut state.answered, &mut state.open] {
                    list.retain(|d| !d.tool.is_empty() || d.agent != agent && !d.is_stray(over));
                }
                close(&mut state.answered, &mut state.open, &dialog);
            }
            // A subagent in the background can still ask while the agent itself
            // ends its turn or begins another one.
            Event::UserPrompt | Event::TurnDone | Event::Error
                if payload["hook_event_name"] != "Interrupt" =>
            {
                state.turn_over = kind != Event::UserPrompt;
                state.open.retain(|d| !d.agent.is_empty());
                state.answered.retain(|d| !d.agent.is_empty());
            }
            _ => *state = State::default(),
        }
        !state.open.is_empty()
    }

    /// A subagent has ended, and its dialogs with it.
    pub fn agent_ended(&mut self, instance: &InstanceId, payload: &Value) {
        let Some(state) = self.0.get_mut(instance) else {
            return;
        };
        let agent = agent(payload);
        let over = state.turn_over;
        for list in [&mut state.open, &mut state.answered] {
            list.retain(|d| (d.agent.is_empty() || d.agent != agent) && !d.is_stray(over));
        }
    }

    /// Whether this subagent has left a dialog behind.
    pub fn has_dialog_of(&self, instance: &InstanceId, payload: &Value) -> bool {
        let agent = agent(payload);
        !agent.is_empty()
            && self
                .0
                .get(instance)
                .is_some_and(|s| s.open.iter().chain(&s.answered).any(|d| d.agent == agent))
    }

    pub fn is_open(&self, instance: &InstanceId) -> bool {
        self.0.get(instance).is_some_and(|s| !s.open.is_empty())
    }

    /// Whether an answered dialog may still be there.
    pub fn is_closing(&self, instance: &InstanceId) -> bool {
        self.0.get(instance).is_some_and(|s| {
            s.answered
                .iter()
                .any(|d| d.settled.is_none_or(|at| at.elapsed() < CLOSING))
        })
    }

    pub fn turn_is_over(&self, instance: &InstanceId) -> bool {
        self.0.get(instance).is_some_and(|s| s.turn_over)
    }

    /// The user chose something in the first dialog. True if this was a
    /// request for permission and no other dialog is left.
    pub fn answered(&mut self, instance: &InstanceId) -> bool {
        let Some(state) = self.0.get_mut(instance) else {
            return false;
        };
        // A question can have several pages.
        if state
            .open
            .first()
            .is_none_or(|d| d.kind != Event::Permission)
        {
            return false;
        }
        let dialog = state.open.remove(0);
        state.answered.push(dialog);
        state.open.is_empty()
    }

    /// The phone has answered the first dialog of this kind, all of its pages.
    /// True if a subagent had asked.
    pub fn settled(&mut self, instance: &InstanceId, kind: Event) -> bool {
        let Some(state) = self.0.get_mut(instance) else {
            return false;
        };
        let Some(i) = state.open.iter().position(|d| d.kind == kind) else {
            return false;
        };
        let mut dialog = state.open.remove(i);
        dialog.settled = Some(Instant::now());
        let subagent = !dialog.agent.is_empty();
        state.answered.push(dialog);
        subagent
    }

    pub fn clear(&mut self, instance: &InstanceId) {
        self.0.remove(instance);
    }

    pub fn instances(&self) -> impl Iterator<Item = &InstanceId> {
        self.0.keys()
    }

    pub fn retain(&mut self, live: impl Fn(&InstanceId) -> bool) {
        self.0.retain(|id, _| live(id));
    }
}

/// Remove the dialog of a tool that has run.
fn close(answered: &mut Vec<Dialog>, open: &mut Vec<Dialog>, ran: &Dialog) {
    let same = |d: &Dialog| d.tool == ran.tool && d.agent == ran.agent;
    for list in [&mut *answered, &mut *open] {
        if let Some(i) = list.iter().position(|d| same(d) && d.input == ran.input) {
            list.remove(i);
            return;
        }
    }
    // Answers are added to the input of a question. Any other tool of the same
    // name may be one that ran beside this one without asking.
    let unknown =
        |d: &Dialog| d.kind == Event::Question || d.input.is_null() || ran.input.is_null();
    for list in [answered, open] {
        let mut found = list
            .iter()
            .enumerate()
            .filter(|(_, d)| same(d) && unknown(d));
        if let (Some((i, _)), None) = (found.next(), found.next()) {
            list.remove(i);
            return;
        }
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
        assert!(!d.has_dialog_of(&id, &by("y")));
        assert!(d.has_dialog_of(&id, &by("x")));
        d.agent_ended(&id, &by("x"));
        assert!(!d.is_open(&id));

        assert!(d.report(&id, Event::Permission, &by("x")));
        assert!(!d.report(
            &id,
            Event::TurnDone,
            &json!({"hook_event_name": "Interrupt"})
        ));
    }

    #[test]
    fn an_answered_dialog_counts_until_its_own_tool_has_run() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        // Without a name it can be answered as well.
        assert!(d.report(&id, Event::Permission, &json!({})));
        assert!(d.answered(&id));
        assert!(d.is_closing(&id));
        assert!(!d.report(&id, Event::ToolUse, &tool("Bash", "a")));
        assert!(!d.is_closing(&id));

        // Announced without a name, then with one: still a single dialog.
        assert!(d.report(&id, Event::Permission, &json!({})));
        assert!(d.report(&id, Event::Permission, &tool("Bash", "a")));
        assert!(d.answered(&id));
        // Another tool of the same agent says nothing about it.
        assert!(!d.report(&id, Event::ToolUse, &tool("Read", "x")));
        assert!(d.is_closing(&id));
        assert!(!d.report(&id, Event::ToolUse, &tool("Bash", "a")));
        assert!(!d.is_closing(&id));

        // The agent waits for input of its own while a subagent works.
        let sub = json!({"tool_name": "Read", "agent_id": "x"});
        assert!(d.report(&id, Event::Permission, &sub));
        assert!(d.report(&id, Event::Waiting, &json!({})));
        assert!(d.report(&id, Event::ToolUse, &sub));
        assert!(!d.report(&id, Event::ToolUse, &tool("Bash", "a")));

        // The turn of the agent ends before its subagent.
        assert!(d.report(&id, Event::Permission, &sub));
        assert!(d.report(&id, Event::TurnDone, &json!({})));
        assert!(d.turn_is_over(&id));
        assert!(d.answered(&id));
        // The notification was late.
        assert!(d.report(&id, Event::Permission, &json!({})));
        assert!(d.has_dialog_of(&id, &sub));
        d.agent_ended(&id, &sub);
        assert!(!d.has_dialog_of(&id, &sub) && !d.is_open(&id) && !d.is_closing(&id));
        assert!(d.turn_is_over(&id));
        assert!(!d.report(&id, Event::UserPrompt, &json!({})));
        assert!(!d.turn_is_over(&id));
    }

    #[test]
    fn a_tool_that_needed_no_permission_closes_no_dialog() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        assert!(d.report(&id, Event::Permission, &tool("Bash", "rm")));
        assert!(d.report(&id, Event::ToolUse, &tool("Bash", "git status")));
        assert!(d.answered(&id));
        assert!(!d.report(&id, Event::ToolUse, &tool("Bash", "git diff")));
        assert!(d.is_closing(&id));
        assert!(!d.report(&id, Event::ToolUse, &tool("Bash", "rm")));
        assert!(!d.is_closing(&id));
    }

    #[test]
    fn the_phone_answers_its_own_dialog() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        assert!(d.report(&id, Event::Waiting, &json!({})));
        let sub = json!({"tool_name": "Bash", "agent_id": "x"});
        assert!(d.report(&id, Event::Permission, &sub));
        assert!(d.settled(&id, Event::Permission));
        assert!(d.is_open(&id) && d.is_closing(&id));
        d.0.get_mut(&id).unwrap().answered[0].settled = Instant::now().checked_sub(CLOSING);
        assert!(!d.is_closing(&id));
        assert!(!d.settled(&id, Event::Permission));
    }
}
