//! Messages that reach an agent past its input box. The agent keeps a process
//! waiting here, and hands on what this process prints. Whatever the user has
//! typed stays as it is, and nobody needs to know about it.
//!
//! The process has to confirm a message before it prints it. Without that the
//! message was not delivered, and goes back into the queue.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use anyhow::Result;
use axon_mux::{Mux, ProcessInfo};
use axon_proto::{address::InstanceId, v1::ProviderId, v2::PaneLifecycleState};
use axum::{Extension, Json, extract::State};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{Api, Mesh, workers::gate};

/// The waiting process asks again after this time, and ends if its agent is gone.
const POLL: Duration = Duration::from_secs(20);
const CONFIRM: Duration = Duration::from_secs(3);

struct Letter {
    id: Uuid,
    text: String,
}

#[derive(Default)]
pub(crate) struct Mailboxes {
    waiting: Mutex<HashMap<InstanceId, oneshot::Sender<Letter>>>,
    unconfirmed: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
}

impl Mailboxes {
    /// Takes the place of a process that waits already. That one may belong to
    /// an agent that has ended, or to a session that was closed.
    fn wait(&self, instance: &InstanceId) -> oneshot::Receiver<Letter> {
        let (sender, receiver) = oneshot::channel();
        let mut waiting = self.waiting.lock().unwrap();
        waiting.retain(|_, sender| !sender.is_closed());
        waiting.insert(instance.clone(), sender);
        receiver
    }

    pub(crate) fn is_open(&self, instance: &InstanceId) -> bool {
        let waiting = self.waiting.lock().unwrap();
        waiting.get(instance).is_some_and(|s| !s.is_closed())
    }

    /// False if no process has confirmed it. Then none prints it either.
    pub(crate) async fn put(&self, instance: &InstanceId, text: &str) -> bool {
        let Some(sender) = self.waiting.lock().unwrap().remove(instance) else {
            return false;
        };
        let id = Uuid::new_v4();
        let (confirm, mut confirmed) = oneshot::channel();
        self.unconfirmed.lock().unwrap().insert(id, confirm);
        let text = text.to_owned();
        let sent = sender.send(Letter { id, text }).is_ok();
        let done = sent
            && match tokio::time::timeout(CONFIRM, &mut confirmed).await {
                Ok(result) => result.is_ok(),
                Err(_) => {
                    // From here on, a late one is refused.
                    confirmed.close();
                    confirmed.try_recv().is_ok()
                }
            };
        self.unconfirmed.lock().unwrap().remove(&id);
        done
    }

    fn confirm(&self, id: Uuid) -> bool {
        let sender = self.unconfirmed.lock().unwrap().remove(&id);
        sender.is_some_and(|s| s.send(()).is_ok())
    }

    /// For tests: a process that waits, and confirms what it gets.
    #[cfg(test)]
    pub(crate) fn reader(
        self: &std::sync::Arc<Self>,
        instance: &InstanceId,
    ) -> tokio::task::JoinHandle<Option<String>> {
        let (boxes, letter) = (self.clone(), self.wait(instance));
        tokio::spawn(async move {
            let letter = letter.await.ok()?;
            boxes.confirm(letter.id).then_some(letter.text)
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wait {
    provider: ProviderId,
    pane_id: String,
    instance_id: InstanceId,
}

/// Answers with `text`, with `again` when it is time to ask again, or with
/// neither if this process is not the one to wait. `agent` is the pid of the
/// agent that it waits for.
pub(crate) async fn wait(
    State(mesh): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(request): Json<Wait>,
) -> Api<Value> {
    let caller = peer.and_then(|Extension(c)| c.0.pid);
    let Some(agent) = mesh.waits_for(&request, caller).await? else {
        return Ok(Json(json!({})));
    };
    let mut letter = mesh.mailboxes.wait(&request.instance_id);
    // Something may be there already.
    mesh.notify.notify_one();
    let mut stop = mesh.stop.clone();
    let letter = tokio::select! {
        letter = &mut letter => match letter {
            Ok(letter) => Some(letter),
            // Another process waits now.
            Err(_) => return Ok(Json(json!({}))),
        },
        _ = tokio::time::sleep(POLL) => None,
        _ = stop.wait_for(|stop| *stop) => None,
    };
    // One that is lost here was not confirmed, and is delivered again.
    Ok(Json(match letter {
        Some(l) => json!({ "text": l.text, "id": l.id, "agent": agent }),
        None => json!({ "again": true, "agent": agent }),
    }))
}

#[derive(Deserialize)]
pub(crate) struct Confirm {
    id: Uuid,
}

/// The process may print the message only if this answers with `ok`.
pub(crate) async fn confirm(State(mesh): State<Mesh>, Json(request): Json<Confirm>) -> Api<Value> {
    Ok(Json(json!({ "ok": mesh.mailboxes.confirm(request.id) })))
}

impl Mesh {
    /// The agent that this process waits for, if it may do so.
    async fn waits_for(&self, request: &Wait, caller: Option<u32>) -> Result<Option<u32>> {
        let provider = request.provider;
        let agent = self
            .agent_above(&request.pane_id, &request.instance_id, provider, caller)
            .await?;
        let Some((agent, between)) = agent else {
            return Ok(None);
        };
        let between = tokio::task::spawn_blocking(move || commands(&between)).await?;
        Ok(between
            .is_some_and(|all| all.iter().all(|c| runs_hook(c, provider)))
            .then_some(agent))
    }

    /// The agent that has started this process, if it is the one in front of
    /// this very launch, and the processes between the two.
    pub(crate) async fn agent_above(
        &self,
        pane_id: &str,
        instance: &InstanceId,
        provider: ProviderId,
        caller: Option<u32>,
    ) -> Result<Option<(u32, Vec<u32>)>> {
        let Some(pid) = caller else {
            return Ok(None);
        };
        let (instance, pane) = (instance.clone(), pane_id.to_owned());
        let known = self
            .db(move |m| {
                let tree = axon_dispatch::WorkspaceTreeService::new(m.store.clone());
                let record = tree.instance(&instance)?;
                let caller = m.caller_pane_sync(pid, true)?;
                let session = axon_dispatch::SessionService::new(m.store.clone())
                    .by_instance(instance.as_str())?;
                Ok(record.pane_key.pane_id() == pane
                    && record.lifecycle_state == PaneLifecycleState::Live
                    && caller.is_some_and(|c| c.instance_id == instance)
                    && session.is_none_or(|r| !r.active || r.session.provider == provider))
            })
            .await?;
        if !known {
            return Ok(None);
        }
        let Ok(processes) = self.mux.inspect_pane_processes(pane_id).await else {
            return Ok(None);
        };
        let Some(agent) = foreground_agent(&processes, provider) else {
            return Ok(None);
        };
        let between = tokio::task::spawn_blocking(move || {
            let (chain, _) = axon_mux::process_ancestors(pid);
            let chain: Vec<u32> = chain.into_iter().map(|(pid, _)| pid).skip(1).collect();
            let end = chain.iter().position(|pid| *pid == agent)?;
            Some(chain[..end].to_vec())
        })
        .await?;
        Ok(between.map(|between| (agent, between)))
    }
}

pub(crate) fn foreground_agent(processes: &[ProcessInfo], provider: ProviderId) -> Option<u32> {
    match gate::foreground(processes) {
        gate::Foreground::Agent(agent) | gate::Foreground::Busy(agent) => {
            (agent.provider_id == provider).then_some(agent.pid)
        }
        gate::Foreground::Shell | gate::Foreground::Unknown => None,
    }
}

/// None if one of them is not there. They need not belong to the terminal.
fn commands(pids: &[u32]) -> Option<Vec<String>> {
    pids.iter()
        .map(|pid| {
            let ps = std::process::Command::new("/bin/ps")
                .args(["-ww", "-o", "args=", "-p", &pid.to_string()])
                .output()
                .ok()?;
            let args = String::from_utf8_lossy(&ps.stdout).trim().to_owned();
            (ps.status.success() && !args.is_empty()).then_some(args)
        })
        .collect()
}

/// Between an agent and the process that waits for it there is only the shell
/// that runs the hook. Anything else may be another agent.
fn runs_hook(command: &str, provider: ProviderId) -> bool {
    let program = command.split_whitespace().next().unwrap_or_default();
    let name = program
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .trim_start_matches('-');
    let provider = serde_json::to_value(provider).unwrap_or_default();
    let provider = provider.as_str().unwrap_or_default();
    ["sh", "bash", "dash", "zsh", "ksh"].contains(&name)
        && command.contains(&format!(" --provider {provider}"))
}

#[tokio::test(start_paused = true)]
async fn a_message_counts_only_if_it_was_confirmed() {
    let id: InstanceId = "launch".parse().unwrap();
    let boxes = std::sync::Arc::new(Mailboxes::default());
    assert!(!boxes.put(&id, "early").await);
    let reader = boxes.reader(&id);
    assert!(boxes.is_open(&id));
    assert!(boxes.put(&id, "one").await);
    assert_eq!(reader.await.unwrap().as_deref(), Some("one"));
    assert!(!boxes.is_open(&id));

    // The later one takes over.
    let (old, new) = (boxes.reader(&id), boxes.reader(&id));
    assert_eq!(old.await.unwrap(), None);
    assert!(boxes.put(&id, "two").await);
    assert_eq!(new.await.unwrap().as_deref(), Some("two"));

    // Its process has died.
    drop(boxes.wait(&id));
    assert!(!boxes.is_open(&id) && !boxes.put(&id, "three").await);

    // It got the message, but was too late to say so, and must not print it.
    let letter = boxes.wait(&id);
    assert!(!boxes.put(&id, "four").await);
    assert!(!boxes.confirm(letter.await.unwrap().id));
    assert!(boxes.unconfirmed.lock().unwrap().is_empty());
}

#[test]
fn only_the_hook_may_stand_between_an_agent_and_its_waiting_process() {
    let ok = |command| runs_hook(command, ProviderId::Claude);
    assert!(ok(
        "/bin/sh -c AXON_MANAGED_HOOK=1 '/s/axon-hook.sh.wait' --provider claude"
    ));
    assert!(ok("/bin/sh /s/axon-hook.sh.wait --provider claude"));
    for other in [
        "claude -p hi",
        "/home/u/.local/share/claude/versions/2.1.358 -p hi",
        "env FOO=1 claude -p hi",
        "node -r ./preload.js /usr/bin/pi.js",
        "claude -p use --provider claude",
        "/bin/zsh -c claude -p hi",
        "/bin/sh /s/axon-hook.sh --provider pi",
        "",
    ] {
        assert!(!ok(other), "{other}");
    }
    let own = std::process::id();
    assert_eq!(commands(&[own]).unwrap().len(), 1);
    assert!(commands(&[own, u32::MAX >> 1]).is_none());
}
