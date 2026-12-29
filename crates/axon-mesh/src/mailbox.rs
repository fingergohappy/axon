//! Messages that reach an agent past its input box. The agent keeps a process
//! waiting here, and hands on what this process prints. Whatever the user has
//! typed stays as it is, and nobody needs to know about it.
//!
//! The process has to confirm a message before it prints it. Without that the
//! message was not delivered, and goes back into the queue.
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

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
/// So long it takes at most until the next process waits.
const GAP: Duration = Duration::from_secs(2);

/// Where a message comes from, and what is to happen with it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Kind {
    /// From another agent or Axon itself.
    News,
    /// The user has written it.
    Prompt,
    /// The same, and the turn that runs is to end first.
    Interrupt,
    /// Goes with the result of a tool call and never begins a turn.
    Note,
}

struct Letter {
    id: Uuid,
    text: String,
    kind: Kind,
    /// For a note: what the result says that it belongs to.
    after: Option<String>,
}

struct Reader {
    sender: oneshot::Sender<Letter>,
    /// It can also hand on what the user has written, as the user's own words.
    takes_prompts: bool,
    /// An older plugin would begin a turn with a note.
    takes_notes: bool,
}

#[derive(Default)]
pub(crate) struct Mailboxes {
    waiting: Mutex<HashMap<InstanceId, Reader>>,
    /// When one that takes prompts has gone, for a moment as a rule.
    left: Mutex<HashMap<InstanceId, Instant>>,
    unconfirmed: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
    /// When one has taken what the user has written and has not confirmed it.
    failed: Mutex<HashMap<InstanceId, Instant>>,
}

impl Mailboxes {
    /// Takes the place of a process that waits already. That one may belong to
    /// an agent that has ended, or to a session that was closed. None if that
    /// one can do more, or its successor is about to come.
    fn wait(
        &self,
        instance: &InstanceId,
        takes_prompts: bool,
        takes_notes: bool,
    ) -> Option<oneshot::Receiver<Letter>> {
        let (sender, receiver) = oneshot::channel();
        let mut waiting = self.waiting.lock().unwrap();
        waiting.retain(|_, reader| !reader.sender.is_closed());
        if !takes_prompts
            && (waiting.get(instance).is_some_and(|r| r.takes_prompts)
                || self.is_back_soon(instance))
        {
            return None;
        }
        let reader = Reader {
            sender,
            takes_prompts,
            takes_notes,
        };
        waiting.insert(instance.clone(), reader);
        Some(receiver)
    }

    fn is_back_soon(&self, instance: &InstanceId) -> bool {
        let mut left = self.left.lock().unwrap();
        left.retain(|_, at| at.elapsed() < GAP);
        left.contains_key(instance)
    }

    /// A plugin that is broken can come back again and again. The user must get
    /// another way in the meantime, as with the commands of the others.
    fn has_failed(&self, instance: &InstanceId) -> bool {
        let mut failed = self.failed.lock().unwrap();
        failed.retain(|_, at| at.elapsed() < crate::courier::PAUSE);
        failed.contains_key(instance)
    }

    pub(crate) fn is_open(&self, instance: &InstanceId) -> bool {
        let waiting = self.waiting.lock().unwrap();
        waiting.get(instance).is_some_and(|r| !r.sender.is_closed())
    }

    /// The same as `takes_prompts`, for whoever cannot wait.
    pub(crate) fn is_reading(&self, instance: &InstanceId) -> bool {
        let reads = |r: &Reader| r.takes_prompts && !r.sender.is_closed();
        let is_there = self
            .waiting
            .lock()
            .unwrap()
            .get(instance)
            .is_some_and(reads);
        (is_there || self.is_back_soon(instance)) && !self.has_failed(instance)
    }

    /// Whether the agent gets here what the user has written.
    pub(crate) async fn takes_prompts(&self, instance: &InstanceId) -> bool {
        if self.has_failed(instance) {
            return false;
        }
        loop {
            if let Some(reader) = self.waiting.lock().unwrap().get(instance)
                && reader.takes_prompts
                && !reader.sender.is_closed()
            {
                return true;
            }
            if !self.is_back_soon(instance) {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// False if no process has confirmed it. Then none prints it either.
    pub(crate) async fn put(&self, instance: &InstanceId, text: &str, kind: Kind) -> bool {
        self.send(instance, text, kind, None).await
    }

    /// The agent reads this after the result that contains `after`, or never.
    pub(crate) async fn put_note(&self, instance: &InstanceId, text: &str, after: &str) -> bool {
        self.send(instance, text, Kind::Note, Some(after.to_owned()))
            .await
    }

    async fn send(
        &self,
        instance: &InstanceId,
        text: &str,
        kind: Kind,
        after: Option<String>,
    ) -> bool {
        let id = Uuid::new_v4();
        let (confirm, mut confirmed) = oneshot::channel();
        self.unconfirmed.lock().unwrap().insert(id, confirm);
        let text = text.to_owned();
        let letter = Letter {
            id,
            text,
            kind,
            after,
        };
        let sent = self.hand_over(instance, letter).await;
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
        if sent && !done && matches!(kind, Kind::Prompt | Kind::Interrupt) {
            let mut failed = self.failed.lock().unwrap();
            failed.insert(instance.clone(), Instant::now());
        }
        done
    }

    /// The process may just be about to ask again, which takes a moment.
    async fn hand_over(&self, instance: &InstanceId, mut letter: Letter) -> bool {
        for _ in 0..3 {
            let takes_prompts = self.takes_prompts(instance).await;
            if !takes_prompts && letter.kind != Kind::News {
                return false;
            }
            let reader = {
                let mut waiting = self.waiting.lock().unwrap();
                let reader = waiting.get(instance);
                if letter.kind == Kind::Note && reader.is_some_and(|r| !r.takes_notes) {
                    return false;
                }
                let fits = reader.is_some_and(|r| r.takes_prompts || !takes_prompts);
                fits.then(|| waiting.remove(instance)).flatten()
            };
            let Some(reader) = reader else {
                if takes_prompts {
                    continue;
                }
                return false;
            };
            match reader.sender.send(letter) {
                Ok(()) => return true,
                Err(back) => letter = back,
            }
        }
        false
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
        let (boxes, letter) = (self.clone(), self.wait(instance, false, false).unwrap());
        tokio::spawn(async move {
            let letter = letter.await.ok()?;
            boxes.confirm(letter.id).then_some(letter.text)
        })
    }

    /// For tests: one that acts on a message before the sender knows that it has it.
    #[cfg(test)]
    pub(crate) fn quick_reader<T: Send + 'static>(
        self: &std::sync::Arc<Self>,
        instance: &InstanceId,
        act: impl AsyncFnOnce(String) -> T + Send + 'static,
    ) -> impl Future<Output = Option<T>> {
        let (boxes, letter) = (self.clone(), self.wait(instance, true, false).unwrap());
        async move {
            let letter = letter.await.ok()?;
            let done = act(letter.text).await;
            boxes.confirm(letter.id).then_some(done)
        }
    }

    /// For tests: one that gets a message and says nothing.
    #[cfg(test)]
    pub(crate) fn silent_reader(
        self: &std::sync::Arc<Self>,
        instance: &InstanceId,
    ) -> tokio::task::JoinHandle<bool> {
        let letter = self.wait(instance, true, false).unwrap();
        tokio::spawn(async move { letter.await.is_ok() })
    }

    /// For tests: one that goes on waiting, also takes prompts, and notes all.
    #[cfg(test)]
    pub(crate) fn full_reader(
        self: &std::sync::Arc<Self>,
        instance: &InstanceId,
    ) -> std::sync::Arc<Mutex<Vec<(String, Kind)>>> {
        let all = std::sync::Arc::new(Mutex::new(Vec::new()));
        let (boxes, instance, seen) = (self.clone(), instance.clone(), all.clone());
        let mut letter = boxes.wait(&instance, true, true).unwrap();
        tokio::spawn(async move {
            while let Ok(l) = letter.await {
                letter = boxes.wait(&instance, true, true).unwrap();
                if boxes.confirm(l.id) {
                    seen.lock().unwrap().push((l.text, l.kind));
                }
            }
        });
        all
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wait {
    provider: ProviderId,
    pane_id: String,
    instance_id: InstanceId,
    #[serde(default)]
    prompts: bool,
    #[serde(default)]
    notes: bool,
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
    let (id, notes) = (&request.instance_id, request.notes);
    let Some(mut letter) = mesh.mailboxes.wait(id, request.prompts, notes) else {
        return Ok(Json(json!({})));
    };
    // Something may be there already.
    mesh.notify.notify_one();
    let mut stop = mesh.stop.clone();
    let answer = tokio::select! {
        letter = &mut letter => Some(letter),
        _ = tokio::time::sleep(POLL) => None,
        _ = stop.wait_for(|stop| *stop) => None,
    };
    if request.prompts && !matches!(answer, Some(Err(_))) {
        let mut left = mesh.mailboxes.left.lock().unwrap();
        left.insert(request.instance_id, Instant::now());
    }
    let letter = match answer {
        Some(Ok(letter)) => Some(letter),
        // Another process waits now.
        Some(Err(_)) => return Ok(Json(json!({}))),
        None => {
            // One can have come at the last moment.
            letter.close();
            letter.try_recv().ok()
        }
    };
    // One that is lost here was not confirmed, and is delivered again.
    Ok(Json(match letter {
        Some(l) => json!({
            "text": l.text,
            "user": matches!(l.kind, Kind::Prompt | Kind::Interrupt),
            "interrupt": l.kind == Kind::Interrupt,
            "after": l.after,
            "id": l.id,
            "agent": agent,
        }),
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
        self.hook_of(
            &request.pane_id,
            &request.instance_id,
            request.provider,
            caller,
        )
        .await
    }

    /// The agent in front, if it runs this process as its hook.
    pub(crate) async fn hook_of(
        &self,
        pane: &str,
        instance: &InstanceId,
        provider: ProviderId,
        caller: Option<u32>,
    ) -> Result<Option<u32>> {
        let agent = self.agent_above(pane, instance, provider, caller).await?;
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
    assert!(!boxes.put(&id, "early", Kind::News).await);
    let reader = boxes.reader(&id);
    assert!(boxes.is_open(&id));
    assert!(boxes.put(&id, "one", Kind::News).await);
    assert_eq!(reader.await.unwrap().as_deref(), Some("one"));
    assert!(!boxes.is_open(&id));

    // The later one takes over.
    let (old, new) = (boxes.reader(&id), boxes.reader(&id));
    assert_eq!(old.await.unwrap(), None);
    assert!(boxes.put(&id, "two", Kind::News).await);
    assert_eq!(new.await.unwrap().as_deref(), Some("two"));

    // Its process has died.
    drop(boxes.wait(&id, false, false));
    assert!(!boxes.is_open(&id) && !boxes.put(&id, "three", Kind::News).await);

    // It got the message, but was too late to say so, and must not print it.
    let letter = boxes.wait(&id, false, false).unwrap();
    assert!(!boxes.put(&id, "four", Kind::News).await);
    assert!(!boxes.confirm(letter.await.unwrap().id));
    assert!(boxes.unconfirmed.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn only_a_process_that_can_tell_them_apart_gets_prompts() {
    let id: InstanceId = "launch".parse().unwrap();
    let boxes = std::sync::Arc::new(Mailboxes::default());
    let old = boxes.reader(&id);
    assert!(!boxes.takes_prompts(&id).await);
    assert!(!boxes.put(&id, "mine", Kind::Prompt).await);
    assert!(boxes.is_open(&id), "it still waits for the others");

    let all = boxes.full_reader(&id);
    assert_eq!(old.await.unwrap(), None);
    assert!(boxes.takes_prompts(&id).await);
    assert!(
        boxes.wait(&id, false, false).is_none(),
        "the hook of a turn's end"
    );
    assert!(boxes.put(&id, "mine", Kind::Prompt).await);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(boxes.put(&id, "news", Kind::News).await);
    tokio::time::sleep(Duration::from_millis(1)).await;
    let expected = [
        ("mine".to_owned(), Kind::Prompt),
        ("news".to_owned(), Kind::News),
    ];
    assert_eq!(*all.lock().unwrap(), expected);
}

/// A process ends with every message, and the next one takes a moment.
#[tokio::test(start_paused = true)]
async fn a_message_waits_for_the_next_process() {
    let boxes = std::sync::Arc::new(Mailboxes::default());
    let id: InstanceId = "launch".parse().unwrap();
    let leave = || {
        boxes
            .left
            .lock()
            .unwrap()
            .insert(id.clone(), Instant::now())
    };
    for gone in [false, true] {
        if gone {
            // Its time was up just now, but it is still listed.
            drop(boxes.wait(&id, true, false));
        }
        leave();
        assert!(
            boxes.wait(&id, false, false).is_none(),
            "the hook of Claude"
        );
        let (next, launch) = (boxes.clone(), id.clone());
        let next = tokio::spawn(async move {
            tokio::time::sleep(GAP / 4).await;
            let letter = next.wait(&launch, true, false).unwrap().await.unwrap();
            next.confirm(letter.id).then_some(letter.text)
        });
        assert!(boxes.put(&id, "one", Kind::Prompt).await);
        assert_eq!(next.await.unwrap().unwrap(), "one");
    }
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
