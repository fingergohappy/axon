//! Answers to Claude's questions and requests for permission. Claude shows its dialog and
//! runs a hook at the same time, and takes the answer from whichever is first.
//! So the process of that hook waits here for what the user says elsewhere.
//! No key is pressed, and it does not matter what the terminal shows.
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_dispatch::{ApprovalService, PromptState, QuestionService, SessionService};
use axon_proto::{address::InstanceId, v1::ProviderId};
use axum::{Extension, Json, extract::State};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::oneshot;

use crate::{Api, Mesh};

/// How soon a process ends after the user has answered in the terminal.
const CHECK: Duration = Duration::from_secs(2);

/// How long the process of a new request may take until it waits.
const START: Duration = Duration::from_secs(10);

type Key = (InstanceId, String);

/// What the user says elsewhere.
#[derive(Debug, PartialEq)]
pub(crate) enum Reply {
    Allow,
    Deny,
    /// From the agent that gave the task. The one that asks goes on with it.
    Lead(String),
    /// By the text of each question, as Claude wants them.
    Answers(Map<String, Value>),
}

/// By the launch of the agent and the id of the approval or question.
#[derive(Default)]
pub(crate) struct Askers(Mutex<HashMap<Key, oneshot::Sender<Reply>>>, Expected);

/// Requests that were reported a moment ago.
type Expected = Mutex<Vec<(Key, Instant)>>;

impl Askers {
    /// A process will soon wait for this answer.
    pub(crate) fn expect(&self, instance: &InstanceId, id: &str) {
        let mut expected = self.1.lock().unwrap();
        expected.retain(|(_, at)| at.elapsed() < START);
        expected.push(((instance.clone(), id.into()), Instant::now()));
    }

    /// No process will wait for this answer after all.
    pub(crate) fn forget(&self, id: &str) {
        self.1.lock().unwrap().retain(|((_, i), _)| i != id);
    }

    pub(crate) fn wait(&self, instance: &InstanceId, id: &str) -> oneshot::Receiver<Reply> {
        let (sender, receiver) = oneshot::channel();
        let key = (instance.clone(), id.to_owned());
        let mut all = self.0.lock().unwrap();
        all.retain(|_, sender| !sender.is_closed());
        self.1.lock().unwrap().retain(|(k, _)| *k != key);
        all.insert(key, sender);
        receiver
    }

    /// Whether a process waits for this answer.
    pub(crate) fn has(&self, instance: &InstanceId, id: &str) -> bool {
        let all = self.0.lock().unwrap();
        let sender = all.get(&(instance.clone(), id.into()));
        sender.is_some_and(|s| !s.is_closed())
    }

    /// Whether a process of this agent waits for any answer.
    pub(crate) fn any(&self, instance: &InstanceId) -> bool {
        let all = self.0.lock().unwrap();
        all.iter()
            .any(|((i, _), s)| i == instance && !s.is_closed())
    }

    /// All that a process of this agent waits for, or will in a moment.
    pub(crate) fn of(&self, instance: &InstanceId) -> Vec<String> {
        let all = self.0.lock().unwrap();
        let open = all.iter().filter(|(_, s)| !s.is_closed());
        let expected = self.1.lock().unwrap();
        let expected = expected.iter().filter(|(_, at)| at.elapsed() < START);
        open.map(|(key, _)| key)
            .chain(expected.map(|(key, _)| key))
            .filter(|(i, _)| i == instance)
            .map(|(_, id)| id.clone())
            .collect()
    }

    pub(crate) fn take(&self, instance: &InstanceId, id: &str) -> Option<oneshot::Sender<Reply>> {
        let key = (instance.clone(), id.into());
        self.0.lock().unwrap().remove(&key)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ask {
    pane_id: String,
    instance_id: InstanceId,
    perm_id: String,
    /// What the hook had reported. Only from a process that has waited before.
    #[serde(default)]
    payload: Option<Value>,
}

/// Answers with `decision`, with `again` if the daemon stops, or with neither
/// if the request is no longer open.
pub(crate) async fn wait(
    State(mesh): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(mut ask): Json<Ask>,
) -> Api<Value> {
    let caller = peer.and_then(|Extension(c)| c.0.pid);
    let agent = mesh
        .hook_of(&ask.pane_id, &ask.instance_id, ProviderId::Claude, caller)
        .await?;
    let payload = ask.payload.take();
    if agent.is_none() || !mesh.is_asked(&ask, payload).await? {
        return Ok(Json(json!({})));
    }
    let mut answer = mesh.askers.wait(&ask.instance_id, &ask.perm_id);
    let mut stop = mesh.stop.clone();
    let otherwise = loop {
        // It may have ended since the check above.
        if !mesh.is_asked(&ask, None).await? {
            break json!({});
        }
        tokio::select! {
            biased;
            reply = &mut answer => return Ok(Json(match reply {
                Ok(reply) => decision(reply),
                // Another process waits now.
                Err(_) => json!({}),
            })),
            _ = stop.wait_for(|stop| *stop) => break json!({"again": true}),
            _ = tokio::time::sleep(CHECK) => {}
        }
    };
    // The answer can have come at the last moment. A later one is refused.
    answer.close();
    Ok(Json(answer.try_recv().map_or(otherwise, decision)))
}

fn decision(reply: Reply) -> Value {
    match reply {
        Reply::Allow => json!({"decision": "allow"}),
        Reply::Deny => json!({"decision": "deny"}),
        Reply::Lead(words) => json!({"decision": "deny", "lead": words}),
        Reply::Answers(answers) => json!({"decision": "allow", "answers": answers}),
    }
}

impl Mesh {
    /// Whether the user has still to answer, or is just doing so.
    async fn is_asked(&self, ask: &Ask, reported: Option<Value>) -> Result<bool> {
        let (instance, id) = (ask.instance_id.clone(), ask.perm_id.clone());
        self.db(move |m| {
            let session = SessionService::new(m.store.clone()).by_instance(instance.as_str())?;
            let Some(r) = session.filter(|r| r.active) else {
                return Ok(false);
            };
            let (session, run) = (&r.session.id, &r.run_id);
            let approval = ApprovalService::new(m.store.clone()).get(session, run, &id)?;
            let state = match approval {
                Some((state, _)) => Some(state),
                None => QuestionService::new(m.store.clone())
                    .get(session, run, &id)?
                    .map(|(state, _)| state),
            };
            let asked = matches!(state, Some(PromptState::Pending | PromptState::Applying));
            if asked && let Some(mut payload) = reported.filter(Value::is_object) {
                payload["permId"] = id.into();
                m.dialogs.lock().unwrap().restore(&instance, &payload);
            }
            Ok(asked)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_process_that_still_waits_can_be_answered() {
        let askers = Askers::default();
        let [one, two]: [InstanceId; 2] = ["i-1", "i-2"].map(|id| id.parse().unwrap());
        assert!(!askers.has(&one, "a"));
        let mut a = askers.wait(&one, "a");
        assert!(askers.has(&one, "a") && askers.any(&one));
        assert!(!askers.has(&one, "b") && !askers.has(&two, "a") && !askers.any(&two));
        askers.take(&one, "a").unwrap().send(Reply::Allow).unwrap();
        assert_eq!(a.try_recv().unwrap(), Reply::Allow);
        assert!(!askers.has(&one, "a"));

        // It has yet to begin.
        askers.expect(&one, "b");
        assert!(askers.of(&one) == ["b"] && askers.of(&two).is_empty() && !askers.has(&one, "b"));

        drop(askers.wait(&one, "b"));
        assert!(askers.of(&one).is_empty());
        askers.expect(&one, "c");
        askers.forget("c");
        assert!(askers.of(&one).is_empty());

        // Its process has ended.
        drop(askers.wait(&one, "a"));
        assert!(!askers.has(&one, "a"));

        // The same process comes back.
        let (old, mut new) = (askers.wait(&one, "a"), askers.wait(&one, "a"));
        drop(old);
        askers.take(&one, "a").unwrap().send(Reply::Deny).unwrap();
        assert_eq!(new.try_recv().unwrap(), Reply::Deny);
    }
}
