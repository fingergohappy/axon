//! The sessions that one client has open. It gets everything about those, and
//! about the others only what it shows without opening them.
//!
//! One loop owns the view and sends all events, so that nothing overtakes a
//! change of it.
use axon_proto::v1::EventEnvelope;
use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

const MAX_SESSIONS: usize = 64;
const MAX_ID: usize = 256;
/// So much may be left out before the client learns the current number. After a
/// longer gap it would have to load everything again when it reconnects.
const MAX_SILENT: usize = 20;
const MAX_SILENT_BYTES: usize = 1 << 20;

pub(crate) fn parse(open: Vec<String>) -> axon_dispatch::Result<HashSet<String>> {
    let open: HashSet<_> = open.into_iter().filter(|id| !id.is_empty()).collect();
    if open.len() > MAX_SESSIONS || open.iter().any(|id| id.len() > MAX_ID) {
        return Err(axon_dispatch::Error::Invalid("focus"));
    }
    Ok(open)
}

#[derive(Default)]
pub(crate) struct View {
    open: HashSet<String>,
    /// The client knows already that these have something new.
    marked: HashSet<String>,
    /// The sessions whose state has passed here: the whole of it if the client
    /// got it shortened.
    states: HashMap<String, Option<EventEnvelope>>,
    silent: usize,
    silent_bytes: usize,
}

pub(crate) enum State {
    /// The client has it.
    Known,
    Cut(Box<EventEnvelope>),
    /// Nothing about it has passed on this connection.
    Unseen,
}

impl View {
    pub(crate) fn new(open: HashSet<String>) -> Self {
        Self {
            open,
            ..Default::default()
        }
    }

    pub(crate) fn open(&self) -> Vec<String> {
        self.open.iter().cloned().collect()
    }

    /// Returns the sessions that were not open before.
    pub(crate) fn set(&mut self, open: HashSet<String>) -> Vec<String> {
        let new = open.difference(&self.open).cloned().collect();
        self.marked.retain(|id| !open.contains(id));
        self.open = open;
        new
    }

    /// The client loads everything again.
    pub(crate) fn reset(&mut self) {
        *self = Self::new(std::mem::take(&mut self.open));
    }

    /// What the client lacks of the state of a session that it opens.
    pub(crate) fn state(&mut self, id: &str) -> State {
        match self.states.insert(id.into(), None) {
            Some(Some(event)) => State::Cut(Box::new(event)),
            Some(None) => State::Known,
            None => State::Unseen,
        }
    }

    pub(crate) fn pass(&mut self, event: EventEnvelope) -> Option<EventEnvelope> {
        let len = |event: &EventEnvelope| event.payload.to_string().len();
        let size = if event.event_type == "timeline.append" {
            len(&event)
        } else {
            0
        };
        let event = self.filter(event);
        if event.is_some() {
            (self.silent, self.silent_bytes) = (0, 0);
        } else {
            self.silent += 1;
            self.silent_bytes += size;
        }
        event
    }

    /// Tells the client the number of the last event if it has missed many.
    pub(crate) fn cursor(&mut self, seq: i64) -> Option<EventEnvelope> {
        if self.silent < MAX_SILENT && self.silent_bytes < MAX_SILENT_BYTES {
            return None;
        }
        (self.silent, self.silent_bytes) = (0, 0);
        Some(EventEnvelope {
            seq,
            ..control("events.cursor", json!({}))
        })
    }

    fn filter(&mut self, mut event: EventEnvelope) -> Option<EventEnvelope> {
        let Some(id) = event.session_id.clone() else {
            return Some(event);
        };
        let is_open = self.open.contains(&id);
        match event.event_type.as_str() {
            "timeline.append" if !is_open && !is_shown_outside(&event.payload) => {
                self.marked.insert(id.clone()).then(|| EventEnvelope {
                    event_type: "timeline.changed".into(),
                    payload: json!({"sessionId":id}),
                    ..event
                })
            }
            "session.upsert" => {
                let whole = event.clone();
                let is_cut = !is_open && shorten(&mut event.payload);
                self.states.insert(id, is_cut.then_some(whole));
                Some(event)
            }
            "session.remove" => {
                self.marked.remove(&id);
                self.states.remove(&id);
                Some(event)
            }
            _ => Some(event),
        }
    }
}

/// Not an entry of the log.
pub(crate) fn control(kind: &str, payload: Value) -> EventEnvelope {
    EventEnvelope {
        seq: 0,
        ts: Utc::now(),
        event_type: kind.into(),
        session_id: None,
        payload,
    }
}

/// The answer that ends a turn and files for the user appear in a banner.
fn is_shown_outside(payload: &Value) -> bool {
    let item = &payload["item"];
    item["type"] == "assistant"
        && (item["isFinal"] == true
            || item["attachments"]
                .as_array()
                .is_some_and(|a| !a.is_empty()))
}

/// Only the number of running tasks is visible from outside.
fn shorten(payload: &mut Value) -> bool {
    let Some(tasks) = payload
        .get_mut("session")
        .and_then(|session| session.get_mut("backgroundTasks"))
        .and_then(Value::as_array_mut)
        .filter(|tasks| !tasks.is_empty())
    else {
        return false;
    };
    tasks.retain(|task| task["status"] == "running");
    for task in tasks {
        if let Some(task) = task.as_object_mut() {
            task.retain(|key, _| !matches!(key.as_str(), "subtitle" | "logPath" | "detail"));
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, session: &str, payload: Value) -> EventEnvelope {
        EventEnvelope {
            seq: 7,
            session_id: Some(session.into()),
            ..control(kind, payload)
        }
    }
    fn item(session: &str, item: Value) -> EventEnvelope {
        event("timeline.append", session, json!({ "item": item }))
    }
    fn step(session: &str) -> EventEnvelope {
        item(session, json!({"type":"steps","stepText":"cargo build"}))
    }
    fn upsert(session: &str) -> EventEnvelope {
        event(
            "session.upsert",
            session,
            json!({"session":{"id":session,"status":"running","backgroundTasks":[
                {"id":"1","kind":"shell","title":"build","status":"running","subtitle":"cargo build","logPath":"/tmp/1"},
                {"id":"2","kind":"shell","title":"test","status":"done","detail":"long"}]}}),
        )
    }
    fn view(open: &[&str]) -> View {
        View::new(ids(open))
    }
    fn ids(open: &[&str]) -> HashSet<String> {
        open.iter().map(|id| id.to_string()).collect()
    }
    fn kind(view: &mut View, event: EventEnvelope) -> Option<String> {
        view.pass(event).map(|e| e.event_type)
    }

    #[test]
    fn work_in_other_sessions_is_one_mark_until_they_are_opened() {
        let mut view = view(&["a"]);
        let (append, changed) = (
            Some("timeline.append".into()),
            Some("timeline.changed".into()),
        );
        assert_eq!(kind(&mut view, step("a")), append);

        // What the user gets to see without opening the session is no mark.
        for shown in [
            json!({"type":"assistant","markdown":"done","isFinal":true}),
            json!({"type":"assistant","attachments":[{"id":"1"}]}),
        ] {
            assert_eq!(kind(&mut view, item("b", shown)), append);
        }
        let mark = view.pass(step("b")).unwrap();
        assert_eq!(
            (mark.seq, mark.event_type.as_str(), mark.payload),
            (7, "timeline.changed", json!({"sessionId":"b"}))
        );
        assert_eq!(kind(&mut view, step("b")), None);
        let draft = json!({"type":"assistant","isFinal":false});
        assert_eq!(kind(&mut view, item("b", draft)), None);

        assert_eq!(view.set(ids(&["b"])), ["b"]);
        assert_eq!(kind(&mut view, step("b")), append);
        assert_eq!(kind(&mut view, step("a")), changed);
        assert!(view.set(ids(&[])).is_empty());
        assert_eq!(kind(&mut view, step("b")), changed);
        // Everything that is not about the content of a session goes to all.
        assert!(
            view.pass(event("approval.requested", "b", json!({})))
                .is_some()
        );
        // The client has forgotten the marks when it loads everything again.
        assert_eq!(kind(&mut view, step("b")), None);
        view.reset();
        assert_eq!(kind(&mut view, step("b")), changed);
    }

    #[test]
    fn a_session_that_is_opened_gets_the_last_state_that_was_cut() {
        let mut view = view(&["c"]);
        let short = view.pass(upsert("a")).unwrap();
        assert_eq!(short.payload["session"]["status"], "running");
        assert_eq!(
            short.payload["session"]["backgroundTasks"],
            json!([{"id":"1","kind":"shell","title":"build","status":"running"}])
        );
        let State::Cut(whole) = view.state("a") else {
            panic!("expected the whole state");
        };
        assert_eq!(whole.payload, upsert("a").payload);
        assert!(matches!(view.state("a"), State::Known));

        assert_eq!(view.pass(upsert("c")).unwrap().payload, upsert("c").payload);
        assert!(matches!(view.state("c"), State::Known));

        // A state without tasks follows: the one with tasks is out of date.
        view.pass(upsert("a"));
        view.pass(event(
            "session.upsert",
            "a",
            json!({"session":{"backgroundTasks":[]}}),
        ));
        assert!(matches!(view.state("a"), State::Known));

        for (n, end) in ["remove", "reset"].iter().enumerate() {
            let id = format!("s{n}");
            view.pass(upsert(&id));
            match *end {
                "remove" => drop(view.pass(event("session.remove", &id, json!({})))),
                _ => view.reset(),
            }
            assert!(matches!(view.state(&id), State::Unseen));
        }
    }

    #[test]
    fn an_older_host_may_leave_out_the_tasks() {
        for payload in [json!({"session":{"id":"a"}}), json!({})] {
            let got = view(&[]).pass(event("session.upsert", "a", payload.clone()));
            assert_eq!(got.unwrap().payload, payload);
        }
    }

    #[test]
    fn a_long_silence_ends_with_the_number_of_the_last_event() {
        let mut view = view(&[]);
        view.pass(step("a"));
        for _ in 1..MAX_SILENT {
            assert!(view.pass(step("a")).is_none());
        }
        assert!(view.cursor(8).is_none());
        view.pass(step("a"));
        assert_eq!(
            view.cursor(9).map(|e| (e.seq, e.event_type)),
            Some((9, "events.cursor".into()))
        );
        assert!(view.cursor(9).is_none());
        view.pass(item(
            "a",
            json!({"type":"steps","text":"x".repeat(MAX_SILENT_BYTES)}),
        ));
        assert!(view.cursor(10).is_some());
    }

    #[test]
    fn refuses_a_list_without_limits() {
        let many = |n: usize| (0..n).map(|i| i.to_string()).collect();
        assert_eq!(parse(many(MAX_SESSIONS)).unwrap().len(), MAX_SESSIONS);
        assert!(parse(many(MAX_SESSIONS + 1)).is_err());
        assert!(parse(vec!["x".repeat(MAX_ID + 1)]).is_err());
        assert!(parse(vec![String::new(); 100]).unwrap().is_empty());
    }
}
