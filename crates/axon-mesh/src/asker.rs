//! Answers to Claude's requests for permission. Claude shows its dialog and
//! runs a hook at the same time, and takes the answer from whichever is first.
//! So the process of that hook waits here for what the user says elsewhere.
//! No key is pressed, and it does not matter what the terminal shows.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use anyhow::Result;
use axon_dispatch::{ApprovalService, PromptState, SessionService};
use axon_proto::{address::InstanceId, v1::ProviderId};
use axum::{Extension, Json, extract::State};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::{Api, Mesh};

/// How soon a process ends after the user has answered in the terminal.
const CHECK: Duration = Duration::from_secs(2);

type Key = (InstanceId, String);

/// By the launch of the agent and the id of the approval. True allows it.
#[derive(Default)]
pub(crate) struct Askers(Mutex<HashMap<Key, oneshot::Sender<bool>>>);

impl Askers {
    fn wait(&self, instance: &InstanceId, id: &str) -> oneshot::Receiver<bool> {
        let (sender, receiver) = oneshot::channel();
        let mut all = self.0.lock().unwrap();
        all.retain(|_, sender| !sender.is_closed());
        all.insert((instance.clone(), id.into()), sender);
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

    pub(crate) fn take(&self, instance: &InstanceId, id: &str) -> Option<oneshot::Sender<bool>> {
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
            allow = &mut answer => return Ok(Json(match allow {
                Ok(allow) => decision(allow),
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

fn decision(allow: bool) -> Value {
    json!({"decision": if allow { "allow" } else { "deny" }})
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
            let approval =
                ApprovalService::new(m.store.clone()).get(&r.session.id, &r.run_id, &id)?;
            let state = approval.map(|(state, _)| state);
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
        askers.take(&one, "a").unwrap().send(true).unwrap();
        assert!(a.try_recv().unwrap());
        assert!(!askers.has(&one, "a"));

        // Its process has ended.
        drop(askers.wait(&one, "a"));
        assert!(!askers.has(&one, "a"));

        // The same process comes back.
        let (old, mut new) = (askers.wait(&one, "a"), askers.wait(&one, "a"));
        drop(old);
        askers.take(&one, "a").unwrap().send(false).unwrap();
        assert!(!new.try_recv().unwrap());
    }
}
