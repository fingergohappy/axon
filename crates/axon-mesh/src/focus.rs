//! The sessions that one client has open. It gets everything about those, and
//! about the others only what it shows without opening them.
use axon_proto::v1::EventEnvelope;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

const MAX_SESSIONS: usize = 64;
const MAX_ID: usize = 256;

/// A client that never says what it has open gets every event.
#[derive(Clone, Default)]
pub(crate) struct Focus(Arc<Mutex<Option<View>>>);

#[derive(Default)]
struct View {
    open: HashSet<String>,
    /// The client knows already that these have something new.
    marked: HashSet<String>,
    /// The last state of a session as it was before it was made shorter.
    full: HashMap<String, EventEnvelope>,
}

impl Focus {
    pub(crate) fn new(open: Option<Vec<String>>) -> axon_dispatch::Result<Self> {
        let focus = Self::default();
        if let Some(open) = open {
            focus.set(open)?;
        }
        Ok(focus)
    }

    /// Returns what the client has missed about the sessions that are open now.
    /// It reads their messages itself.
    pub(crate) fn set(&self, open: Vec<String>) -> axon_dispatch::Result<Vec<EventEnvelope>> {
        if open.len() > MAX_SESSIONS || open.iter().any(|id| id.len() > MAX_ID) {
            return Err(axon_dispatch::Error::Invalid("focus"));
        }
        let mut view = self.0.lock().unwrap();
        let view = view.get_or_insert_default();
        view.open = open.into_iter().collect();
        view.marked.retain(|id| !view.open.contains(id));
        Ok(view
            .open
            .iter()
            .filter_map(|id| view.full.remove(id))
            // Not an entry of the log: its number has passed already.
            .map(|event| EventEnvelope { seq: 0, ..event })
            .collect())
    }

    pub(crate) fn pass(&self, mut event: EventEnvelope) -> Option<EventEnvelope> {
        let mut view = self.0.lock().unwrap();
        let (Some(view), Some(id)) = (view.as_mut(), event.session_id.clone()) else {
            return Some(event);
        };
        if view.open.contains(&id) {
            return Some(event);
        }
        match event.event_type.as_str() {
            "timeline.append" => {
                let is_news = view.marked.insert(id.clone());
                if is_shown_outside(&event.payload["item"]) {
                    return Some(event);
                }
                is_news.then(|| EventEnvelope {
                    event_type: "timeline.changed".into(),
                    payload: json!({"sessionId":id}),
                    ..event
                })
            }
            "session.upsert" => {
                let full = event.clone();
                if shorten(&mut event.payload["session"]) {
                    view.full.insert(id, full);
                } else {
                    view.full.remove(&id);
                }
                Some(event)
            }
            "session.remove" => {
                view.marked.remove(&id);
                view.full.remove(&id);
                Some(event)
            }
            _ => Some(event),
        }
    }
}

/// The answer that ends a turn and files for the user appear in a banner.
fn is_shown_outside(item: &Value) -> bool {
    item["type"] == "assistant"
        && (item["isFinal"] == true
            || item["attachments"]
                .as_array()
                .is_some_and(|a| !a.is_empty()))
}

/// Only the number of running tasks is visible from outside.
fn shorten(session: &mut Value) -> bool {
    let Some(tasks) = session["backgroundTasks"].as_array_mut() else {
        return false;
    };
    let had = !tasks.is_empty();
    tasks.retain(|task| task["status"] == "running");
    for task in tasks {
        if let Some(task) = task.as_object_mut() {
            task.retain(|key, _| !matches!(key.as_str(), "subtitle" | "logPath" | "detail"));
        }
    }
    had
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, session: &str, payload: Value) -> EventEnvelope {
        EventEnvelope {
            seq: 7,
            ts: chrono::Utc::now(),
            event_type: kind.into(),
            session_id: Some(session.into()),
            payload,
        }
    }
    fn item(session: &str, item: Value) -> EventEnvelope {
        event("timeline.append", session, json!({ "item": item }))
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

    #[test]
    fn a_client_that_says_nothing_gets_everything() {
        let focus = Focus::new(None).unwrap();
        for sent in [item("a", json!({"type":"steps"})), upsert("a")] {
            let got = focus.pass(sent.clone()).unwrap();
            assert_eq!(
                (got.event_type, got.payload),
                (sent.event_type, sent.payload)
            );
        }
    }

    #[test]
    fn work_in_other_sessions_is_one_mark_until_they_are_opened() {
        let focus = Focus::new(Some(vec!["a".into()])).unwrap();
        let step = || json!({"type":"steps","stepText":"cargo build"});
        assert_eq!(
            focus.pass(item("a", step())).unwrap().event_type,
            "timeline.append"
        );
        let mark = focus.pass(item("b", step())).unwrap();
        assert_eq!(
            (mark.seq, mark.event_type.as_str(), mark.payload),
            (7, "timeline.changed", json!({"sessionId":"b"}))
        );
        assert!(focus.pass(item("b", step())).is_none());

        // What the user gets to see without opening the session.
        for shown in [
            json!({"type":"assistant","markdown":"done","isFinal":true}),
            json!({"type":"assistant","attachments":[{"id":"1"}]}),
        ] {
            assert_eq!(
                focus.pass(item("b", shown)).unwrap().event_type,
                "timeline.append"
            );
        }
        assert!(
            focus
                .pass(item("b", json!({"type":"assistant","isFinal":false})))
                .is_none()
        );

        focus.set(vec!["b".into()]).unwrap();
        assert_eq!(
            focus.pass(item("b", step())).unwrap().event_type,
            "timeline.append"
        );
        assert_eq!(
            focus.pass(item("a", step())).unwrap().event_type,
            "timeline.changed"
        );
        focus.set(vec![]).unwrap();
        assert_eq!(
            focus.pass(item("b", step())).unwrap().event_type,
            "timeline.changed"
        );
        // Everything that is not about the content of a session goes to all.
        assert!(
            focus
                .pass(event("approval.requested", "b", json!({})))
                .is_some()
        );
    }

    #[test]
    fn the_details_of_a_session_come_when_it_is_opened() {
        let focus = Focus::new(Some(vec![])).unwrap();
        let short = focus.pass(upsert("a")).unwrap();
        assert_eq!(short.payload["session"]["status"], "running");
        assert_eq!(
            short.payload["session"]["backgroundTasks"],
            json!([{"id":"1","kind":"shell","title":"build","status":"running"}])
        );
        let missed = focus.set(vec!["a".into(), "unknown".into()]).unwrap();
        assert_eq!(missed.len(), 1);
        assert_eq!(
            (missed[0].seq, &missed[0].payload),
            (0, &upsert("a").payload)
        );
        assert!(focus.set(vec!["a".into()]).unwrap().is_empty());
        assert_eq!(
            focus.pass(upsert("a")).unwrap().payload,
            upsert("a").payload
        );
    }

    #[test]
    fn refuses_a_list_without_limits() {
        assert!(Focus::new(Some(vec![String::new(); MAX_SESSIONS + 1])).is_err());
        assert!(Focus::new(Some(vec!["x".repeat(MAX_ID + 1)])).is_err());
    }
}
