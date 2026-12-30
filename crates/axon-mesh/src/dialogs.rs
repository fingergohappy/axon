//! The dialogs an agent has open. It reports when it opens one, but not when
//! the user answers: only that some tool has finished. That tool may belong to
//! another dialog, or to a subagent, while this one still waits for a choice.
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use axon_proto::address::InstanceId;
use axon_providers::NormalizedHookEventType as Event;
use chrono::{DateTime, Utc};
use serde_json::Value;

#[derive(Debug, PartialEq)]
struct Dialog {
    /// The subagent that asks. Empty for the agent itself.
    agent: String,
    kind: Event,
    /// Empty if the agent did not say what it asks about.
    tool: String,
    input: Value,
    /// Of the approval or question that the phone shows, if there is one.
    id: String,
    /// Answered from the phone, which had checked that it was in front. An
    /// agent need not report that a tool will not run.
    settled: Option<Instant>,
    /// The user has pressed a key in the terminal that refuses it. No agent
    /// reports that, so something else has to show that it is gone.
    refused: Option<Refused>,
    /// Keys of an answer have reached it, but it is still there.
    is_touched: bool,
}

#[derive(Debug, PartialEq, Clone, Copy)]
struct Refused {
    at: DateTime<Utc>,
    /// Esc closes every dialog. Not every agent knows `n`.
    by_esc: bool,
}

/// How long an agent may take to close a dialog that the phone has answered.
const CLOSING: Duration = Duration::from_secs(3);

/// How late Claude may report a question for the second time.
const LATE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct State {
    open: Vec<Dialog>,
    /// The user allowed these. The agent will report that their tools have run.
    /// Until then nothing proves that the key has closed the dialog.
    answered: Vec<Dialog>,
    /// Questions that were over a moment ago.
    over: Vec<(Dialog, Instant)>,
    /// The agent itself has ended its turn. Its subagents may go on.
    turn_over: bool,
}

impl State {
    fn note_over(&mut self, dialog: Dialog) {
        self.over.retain(|(_, at)| at.elapsed() < LATE);
        if dialog.kind == Event::Question {
            self.over.push((dialog, Instant::now()));
        }
    }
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
    /// Whatever has happened to it since.
    fn is_same(&self, other: &Self) -> bool {
        let of = |d: &Self| (d.agent.clone(), d.kind, d.tool.clone(), d.id.clone());
        of(self) == of(other) && self.input == other.input
    }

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
            id: payload["permId"].as_str().unwrap_or_default().into(),
            settled: None,
            refused: None,
            is_touched: false,
        };
        let same_agent = |d: &Dialog| d.agent == agent;
        match kind {
            Event::Permission | Event::Question if !tool.is_empty() => {
                // The same one may have been announced without a name.
                state
                    .open
                    .retain(|d| !d.tool.is_empty() || d.kind == Event::Waiting || !same_agent(d));
                // Claude reports a question twice, each time with another id. The
                // phone shows the later one.
                let same = |d: &&mut Dialog| {
                    d.kind == Event::Question
                        && kind == Event::Question
                        && d.agent == dialog.agent
                        && d.tool == dialog.tool
                        && d.input == dialog.input
                };
                if let Some(d) = state.open.iter_mut().find(same) {
                    d.id = dialog.id;
                    d.refused = None;
                } else if !state.open.iter().any(|d| d.is_same(&dialog)) {
                    state.open.push(dialog);
                }
            }
            // A notification repeats a dialog without naming it. The phone
            // shows its request from now on.
            Event::Permission | Event::Question if !state.open.is_empty() => {
                let same = |d: &&mut Dialog| d.kind == kind && d.agent == dialog.agent;
                if !dialog.id.is_empty()
                    && let Some(d) = state.open.iter_mut().find(same)
                {
                    d.id = dialog.id;
                    if d.tool.is_empty() {
                        d.refused = None;
                    }
                }
            }
            Event::Waiting if state.open.iter().any(|d| d.is_same(&dialog)) => {}
            Event::Permission | Event::Question | Event::Waiting => state.open.push(dialog),
            Event::ToolUse => {
                state.turn_over &= !agent.is_empty();
                let over = state.turn_over;
                for list in [&mut state.answered, &mut state.open] {
                    list.retain(|d| !d.tool.is_empty() || d.agent != agent && !d.is_stray(over));
                }
                let id = payload["tool_use_id"].as_str().unwrap_or_default();
                if let Some(d) = close_id(&mut state.answered, &mut state.open, id) {
                    state.note_over(d);
                } else {
                    close(&mut state.answered, &mut state.open, &dialog);
                }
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

    /// The agent has all results of its last step. That is the only thing it
    /// says about a tool that it has refused by itself, without an answer from
    /// the user. True if one of these tools still had an open dialog.
    pub fn batch_ended(&mut self, instance: &InstanceId, payload: &Value) -> bool {
        let Some(state) = self.0.get_mut(instance) else {
            return false;
        };
        let agent = agent(payload);
        let open = state.open.len();
        for call in payload["tool_calls"].as_array().into_iter().flatten() {
            let id = call["tool_use_id"].as_str().unwrap_or_default();
            if let Some(d) = close_id(&mut state.answered, &mut state.open, id) {
                state.note_over(d);
                continue;
            }
            let (tool, input) = tool(call);
            let ran = |d: &Dialog| {
                matches!(d.kind, Event::Permission | Event::Question)
                    && d.agent == agent
                    && !tool.is_empty()
                    && d.tool == tool
                    && d.input == *input
            };
            for list in [&mut state.answered, &mut state.open] {
                if let Some(i) = list.iter().position(ran) {
                    list.remove(i);
                    break;
                }
            }
        }
        state.open.len() < open
    }

    /// The id of this question, if it has been reported, and whether it is still open.
    pub fn question(&self, instance: &InstanceId, payload: &Value) -> Option<(String, bool)> {
        let (tool, input) = tool(payload);
        let agent = agent(payload);
        let state = self.0.get(instance)?;
        let find = |list: &mut dyn Iterator<Item = &Dialog>| {
            list.filter(|d| d.kind == Event::Question && !d.id.is_empty())
                .find(|d| d.agent == agent && d.tool == tool && d.input == *input)
                .map(|d| d.id.clone())
        };
        let open = find(&mut state.open.iter()).map(|id| (id, true));
        let over = state.over.iter().filter(|(_, at)| at.elapsed() < LATE);
        let mut closed = state.answered.iter().chain(over.map(|(d, _)| d));
        open.or_else(|| find(&mut closed).map(|id| (id, false)))
    }

    /// Whether the phone shows any question.
    pub fn has_question(&self, instance: &InstanceId) -> bool {
        self.0.get(instance).is_some_and(|s| {
            let mut open = s.open.iter();
            open.any(|d| d.kind == Event::Question && !d.id.is_empty())
        })
    }

    /// The requests that the phone may show, by their ids.
    pub fn requests(&self, instance: &InstanceId) -> Vec<String> {
        let open = self.0.get(instance).into_iter().flat_map(|s| &s.open);
        open.filter(|d| !d.id.is_empty())
            .map(|d| d.id.clone())
            .collect()
    }

    /// The requests of other agents than the one that asks this. Its own earlier
    /// ones are over when it asks something new.
    pub fn beside(&self, instance: &InstanceId, id: &str) -> Vec<String> {
        let open = || self.0.get(instance).into_iter().flat_map(|s| &s.open);
        let Some(this) = open().find(|d| d.id == id) else {
            return Vec::new();
        };
        let others = open().filter(|d| d.agent != this.agent && !d.id.is_empty());
        others.map(|d| d.id.clone()).collect()
    }

    /// Put back a request that was open when the daemon stopped.
    pub fn restore(&mut self, instance: &InstanceId, payload: &Value) {
        let id = payload["permId"].as_str().unwrap_or_default();
        let known = self
            .0
            .get(instance)
            .is_some_and(|s| s.open.iter().chain(&s.answered).any(|d| d.id == id));
        if !known {
            let kind = match tool(payload).0 {
                "AskUserQuestion" => Event::Question,
                _ => Event::Permission,
            };
            self.report(instance, kind, payload);
        }
    }

    /// Whether this agent, a subagent or not, has a dialog.
    pub fn asks(&self, instance: &InstanceId, payload: &Value) -> bool {
        self.held_by(instance, payload) > 0
    }

    /// How many dialogs this agent has, with those that are answered but may still be there.
    pub fn held_by(&self, instance: &InstanceId, payload: &Value) -> usize {
        let agent = agent(payload);
        self.0.get(instance).map_or(0, |s| {
            let all = s.open.iter().chain(&s.answered);
            all.filter(|d| d.agent == agent).count()
        })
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

    /// Whether the user has answered this one in the terminal.
    pub fn was_answered(&self, instance: &InstanceId, id: &str) -> bool {
        let state = self.0.get(instance);
        state.is_some_and(|s| s.answered.iter().any(|d| !id.is_empty() && d.id == id))
    }

    /// The phone has answered this dialog, all of its pages. If no dialog has
    /// this id, it was the first one without any. True if a subagent had asked.
    pub fn settled(&mut self, instance: &InstanceId, kind: Event, id: &str) -> bool {
        let Some(state) = self.0.get_mut(instance) else {
            return false;
        };
        let of_kind = |d: &Dialog| d.kind == kind;
        let named = state.open.iter().position(|d| of_kind(d) && d.id == id);
        let unnamed = |d: &Dialog| of_kind(d) && d.id.is_empty();
        let Some(i) = named.or_else(|| state.open.iter().position(unnamed)) else {
            return false;
        };
        let mut dialog = state.open.remove(i);
        dialog.settled = Some(Instant::now());
        let subagent = !dialog.agent.is_empty();
        state.answered.push(dialog);
        subagent
    }

    /// The process that had shown this question has refused it for the user. No
    /// tool will run.
    pub fn refused(&mut self, instance: &InstanceId, id: &str) {
        if let Some(state) = self.0.get_mut(instance) {
            close_id(&mut state.answered, &mut state.open, id);
        }
    }

    /// A key in the terminal refuses the first dialog.
    pub fn refuse_first(&mut self, instance: &InstanceId, by_esc: bool) {
        let first = self.0.get_mut(instance).and_then(|s| s.open.first_mut());
        let takes = |d: &&mut Dialog| match d.kind {
            Event::Permission => true,
            Event::Question => by_esc,
            _ => false,
        };
        if let Some(d) = first.filter(takes) {
            let by_esc = by_esc || d.refused.is_some_and(|r| r.by_esc);
            let at = Utc::now();
            d.refused = Some(Refused { at, by_esc });
        }
    }

    /// The request is settled, and bars no other answer. But nothing has shown
    /// that the dialog is gone, for example if a key did not arrive. So messages
    /// wait until the agent asks something else or is seen not to wait.
    pub fn doubt(&mut self, instance: &InstanceId, id: &str) {
        let open = self.0.get_mut(instance).into_iter();
        let mut open = open.flat_map(|s| &mut s.open);
        if let Some(d) = open.find(|d| d.id == id) {
            d.id.clear();
            let (at, by_esc) = (Utc::now(), false);
            d.refused = Some(Refused { at, by_esc });
        }
    }

    /// When the last dialog was refused that is still taken for open.
    pub fn refused_at(&self, instance: &InstanceId) -> Option<DateTime<Utc>> {
        let open = self.0.get(instance).into_iter().flat_map(|s| &s.open);
        open.filter_map(|d| d.refused).map(|r| r.at).max()
    }

    /// The agent waits for nothing, so all that were refused are gone. Returns
    /// their ids.
    pub fn drop_refused(&mut self, instance: &InstanceId) -> Vec<String> {
        let Some(state) = self.0.get_mut(instance) else {
            return Vec::new();
        };
        let gone = state.open.extract_if(.., |d| d.refused.is_some());
        gone.map(|d| d.id).filter(|id| !id.is_empty()).collect()
    }

    /// This agent, or subagent, does something else by now, so what the user has
    /// refused is gone. `is_awaited`: a process still waits for the answer.
    pub fn goes_on(
        &mut self,
        instance: &InstanceId,
        kind: Event,
        payload: &Value,
        is_awaited: impl Fn(&str) -> bool,
    ) {
        let Some(state) = self.0.get_mut(instance) else {
            return;
        };
        let agent = agent(payload);
        let asks = matches!(kind, Event::Permission | Event::Question);
        // Without a name it can be the same dialog once more.
        if tool(payload).0.is_empty() || !asks && kind != Event::ToolUse {
            return;
        }
        state.open.retain(|d| {
            // A tool can have run beside the one that asks.
            let is_over = d.refused.is_some_and(|r| r.by_esc || asks);
            !(is_over && d.agent == agent) || is_awaited(&d.id)
        });
    }

    /// Esc has closed the first dialog. Returns its id, and whether a subagent
    /// had asked while the agent itself works.
    pub fn close_first(&mut self, instance: &InstanceId) -> Option<(String, bool)> {
        let state = self.0.get_mut(instance).filter(|s| !s.open.is_empty())?;
        let dialog = state.open.remove(0);
        Some((dialog.id, !dialog.agent.is_empty() && !state.turn_over))
    }

    /// Keys of an answer have reached this one.
    pub fn touch(&mut self, instance: &InstanceId, id: &str) {
        let open = self.0.get_mut(instance).into_iter();
        let mut open = open.flat_map(|s| &mut s.open);
        if let Some(d) = open.find(|d| d.id == id) {
            d.is_touched = true;
        }
    }

    pub fn is_touched(&self, instance: &InstanceId, id: &str) -> bool {
        let mut open = self.0.get(instance).into_iter().flat_map(|s| &s.open);
        open.any(|d| d.id == id && d.is_touched)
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

/// Remove the dialog of this call. None if none is known by this id.
fn close_id(answered: &mut Vec<Dialog>, open: &mut Vec<Dialog>, id: &str) -> Option<Dialog> {
    for list in [answered, open] {
        if let Some(i) = list.iter().position(|d| !id.is_empty() && d.id == id) {
            return Some(list.remove(i));
        }
    }
    None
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
    fn a_key_that_may_be_lost_leaves_the_dialog_but_not_its_request() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        let ask = |agent: &str, command: &str, id: &str| {
            let mut payload = tool("Bash", command);
            payload["permId"] = id.into();
            payload["agent_id"] = agent.into();
            payload
        };
        let nobody = |_: &str| false;
        d.report(&id, Event::Permission, &ask("", "a", "1"));
        d.doubt(&id, "1");
        assert!(d.requests(&id).is_empty() && d.is_open(&id));
        // Another agent, or a report without a name, says nothing about it.
        d.goes_on(&id, Event::Permission, &ask("sub", "b", "2"), nobody);
        d.goes_on(&id, Event::Permission, &json!({}), nobody);
        assert!(d.is_open(&id));
        d.goes_on(&id, Event::Permission, &ask("", "b", "2"), nobody);
        assert!(!d.is_open(&id));

        // Nor does the end of another tool, if not every agent knows the key.
        d.report(&id, Event::Permission, &ask("", "a", "1"));
        d.refuse_first(&id, false);
        d.goes_on(&id, Event::ToolUse, &tool("Read", "x"), nobody);
        assert_eq!(d.requests(&id), ["1"]);
        d.refuse_first(&id, true);
        // The process that shows it still waits for an answer.
        d.goes_on(&id, Event::ToolUse, &tool("Read", "x"), |id| id == "1");
        assert_eq!(d.requests(&id), ["1"]);
        d.goes_on(&id, Event::ToolUse, &tool("Read", "x"), nobody);
        assert!(!d.is_open(&id));
    }

    #[test]
    fn a_tool_that_the_agent_has_refused_by_itself_has_no_dialog() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        let batch = |agent: &str| json!({"agent_id": agent, "tool_calls": [tool("Read", "x"), tool("Bash", "a")]});
        assert!(!d.asks(&id, &batch("")));
        assert!(d.report(&id, Event::Permission, &tool("Bash", "a")));
        assert!(d.asks(&id, &batch("")) && !d.asks(&id, &batch("x")));
        assert!(!d.batch_ended(&id, &batch("x")));
        assert!(d.is_open(&id));
        assert!(d.batch_ended(&id, &batch("")));
        assert!(!d.is_open(&id));
        // It says nothing about any other dialog.
        assert!(d.report(&id, Event::Permission, &tool("Bash", "b")));
        assert!(d.report(&id, Event::Waiting, &json!({})));
        assert!(!d.batch_ended(&id, &batch("")));
        assert!(!d.batch_ended(&id, &json!({"tool_calls": ["Bash", 1, [], null, {}]})));
        assert_eq!(d.0[&id].open.len(), 2);
    }

    #[test]
    fn an_answer_belongs_to_the_dialog_with_its_id() {
        let id: InstanceId = "i-1".parse().unwrap();
        let mut d = Dialogs::default();
        let ask = |command: &str, id: &str| {
            let mut payload = tool("Bash", command);
            payload["permId"] = id.into();
            payload
        };
        assert!(d.report(&id, Event::Permission, &ask("a", "1")));
        assert!(d.report(&id, Event::Permission, &ask("b", "2")));
        assert_eq!(d.requests(&id), ["1", "2"]);
        // Its tool has run already.
        assert!(d.report(&id, Event::ToolUse, &tool("Bash", "a")));
        d.settled(&id, Event::Permission, "1");
        assert_eq!(d.requests(&id), ["2"]);
        assert!(!d.was_answered(&id, "2"));
        d.settled(&id, Event::Permission, "2");
        assert!(d.was_answered(&id, "2") && !d.is_open(&id));

        // The phone shows the later one, which has no name.
        let mut d = Dialogs::default();
        assert!(d.report(&id, Event::Permission, &ask("a", "1")));
        assert!(d.report(&id, Event::Permission, &json!({"permId": "3"})));
        assert_eq!(d.requests(&id), ["3"]);

        // Claude reports a question twice.
        let question = |id: &str| json!({"tool_name": "AskUserQuestion", "tool_input": {"questions": []}, "permId": id});
        let done = json!({"tool_name": "AskUserQuestion", "tool_input": {"answers": {}}});
        let mut d = Dialogs::default();
        assert!(d.report(&id, Event::Question, &question("1")));
        assert!(d.report(&id, Event::Question, &question("2")));
        assert_eq!(d.requests(&id), ["2"]);
        assert_eq!(d.question(&id, &question("")), Some(("2".into(), true)));
        assert!(d.has_question(&id));
        let other = json!({"tool_name": "AskUserQuestion", "tool_input": {"questions": [1]}});
        assert_eq!(d.question(&id, &other), None);
        assert!(!d.report(&id, Event::ToolUse, &done));
        assert_eq!(d.question(&id, &question("")), None);
        assert!(!d.has_question(&id));
        assert!(d.report(&id, Event::Question, &question("3")));
        assert!(d.report(&id, Event::Question, &question("4")));
        d.settled(&id, Event::Question, "4");
        assert!(!d.is_open(&id));
        assert_eq!(d.question(&id, &question("")), Some(("4".into(), false)));
        // The user skipped that one, and is asked the same again.
        assert!(d.report(&id, Event::Question, &question("5")));
        let mut third = done.clone();
        third["tool_use_id"] = "5".into();
        assert!(!d.report(&id, Event::ToolUse, &third));
        assert!(!d.report(&id, Event::ToolUse, &done));
        // Its second report can come after the answer.
        assert_eq!(d.question(&id, &question("")), Some(("5".into(), false)));
        // Refused from the phone, no tool runs that would close it.
        assert!(d.report(&id, Event::Question, &question("6")));
        d.settled(&id, Event::Question, "6");
        d.refused(&id, "6");
        assert!(!d.was_answered(&id, "6") && !d.is_open(&id));

        // The daemon has restarted.
        let mut d = Dialogs::default();
        d.restore(&id, &ask("a", "1"));
        d.restore(&id, &ask("a", "1"));
        assert_eq!(d.requests(&id), ["1"]);
        assert!(d.answered(&id));
        d.restore(&id, &ask("a", "1"));
        assert!(!d.is_open(&id));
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
        assert!(d.settled(&id, Event::Permission, ""));
        assert!(d.is_open(&id) && d.is_closing(&id));
        d.0.get_mut(&id).unwrap().answered[0].settled = Instant::now().checked_sub(CLOSING);
        assert!(!d.is_closing(&id));
        assert!(!d.settled(&id, Event::Permission, ""));
    }
}
