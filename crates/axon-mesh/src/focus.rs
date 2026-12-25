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
const MAX_LISTS: usize = 256;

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
    /// The background tasks that the client has got for each session.
    tasks: HashMap<String, Value>,
    silent: usize,
    silent_bytes: usize,
}

impl View {
    pub(crate) fn new(open: HashSet<String>) -> Self {
        Self {
            open,
            ..Default::default()
        }
    }

    pub(crate) fn set(&mut self, open: HashSet<String>) {
        self.marked.retain(|id| !open.contains(id));
        self.open = open;
    }

    /// The client loads everything again.
    pub(crate) fn reset(&mut self) {
        *self = Self::new(std::mem::take(&mut self.open));
    }

    pub(crate) fn pass(&mut self, event: EventEnvelope) -> Option<EventEnvelope> {
        let event = self.filter(event);
        if event.is_some() {
            (self.silent, self.silent_bytes) = (0, 0);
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
                if !self.marked.insert(id.clone()) {
                    self.silent += 1;
                    self.silent_bytes += event.payload.to_string().len();
                    return None;
                }
                Some(EventEnvelope {
                    event_type: "timeline.changed".into(),
                    payload: json!({"sessionId":id}),
                    ..event
                })
            }
            "session.upsert" => {
                self.leave_out_known_tasks(id, &mut event.payload);
                Some(event)
            }
            "session.remove" => {
                self.marked.remove(&id);
                self.tasks.remove(&id);
                Some(event)
            }
            _ => Some(event),
        }
    }

    /// The list is long, and hardly ever what has changed in a session.
    fn leave_out_known_tasks(&mut self, id: String, payload: &mut Value) {
        let Some(session) = payload.get_mut("session").and_then(Value::as_object_mut) else {
            return;
        };
        // An older host means an empty list when it sends none.
        let tasks = session.remove("backgroundTasks").unwrap_or(json!([]));
        if self.tasks.get(&id) == Some(&tasks) {
            return;
        }
        session.insert("backgroundTasks".into(), tasks.clone());
        // Not every session says that it ends. The lists are only sent again.
        if self.tasks.len() >= MAX_LISTS {
            self.tasks.clear();
        }
        self.tasks.insert(id, tasks);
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
    fn upsert(session: &str, status: &str, tasks: Value) -> EventEnvelope {
        event(
            "session.upsert",
            session,
            json!({"session":{"status":status,"backgroundTasks":tasks}}),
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

        view.set(ids(&["b"]));
        assert_eq!(kind(&mut view, step("b")), append);
        assert_eq!(kind(&mut view, step("a")), changed);
        view.set(ids(&[]));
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
    fn background_tasks_come_only_when_they_have_changed() {
        let mut view = view(&["a"]);
        let mut got = |event: EventEnvelope| view.pass(event).unwrap().payload["session"].clone();
        let (one, two) = (json!([{"id":"1"}]), json!([{"id":"1"},{"id":"2"}]));
        for id in ["a", "b"] {
            let whole = json!({"status":"idle","backgroundTasks":one});
            assert_eq!(got(upsert(id, "idle", one.clone())), whole);
            assert_eq!(
                got(upsert(id, "running", one.clone())),
                json!({"status":"running"})
            );
            for tasks in [&two, &json!([])] {
                let whole = json!({"status":"idle","backgroundTasks":tasks});
                assert_eq!(got(upsert(id, "idle", tasks.clone())), whole);
            }
        }
        // An older host leaves out an empty list.
        let old = |id| event("session.upsert", id, json!({"session":{"status":"idle"}}));
        assert_eq!(got(old("a")), json!({"status":"idle"}));
        assert_eq!(got(old("c")), json!({"status":"idle","backgroundTasks":[]}));

        // The client may not have the list any more.
        for forget in ["remove", "reset"] {
            view.pass(upsert("a", "idle", one.clone()));
            match forget {
                "remove" => drop(view.pass(event("session.remove", "a", json!({})))),
                _ => view.reset(),
            }
            let again = view.pass(upsert("a", "idle", one.clone())).unwrap();
            assert_eq!(again.payload["session"]["backgroundTasks"], one, "{forget}");
        }
        for n in 0..2 * MAX_LISTS {
            view.pass(upsert(&n.to_string(), "idle", one.clone()));
        }
        assert!(view.tasks.len() <= MAX_LISTS);
        let strange = event("session.upsert", "a", json!({}));
        assert_eq!(view.pass(strange).unwrap().payload, json!({}));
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
