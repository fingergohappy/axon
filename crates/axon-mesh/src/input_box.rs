//! What is in the input box of an agent when a message goes through it, and what
//! is left there after that.
use std::time::{Duration, Instant};

use anyhow::Result;
use axon_dispatch::{DispatchService, SessionRecord, SessionService};
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::{SessionStatus, WaitsFor},
    v2::GateObservation,
};
use axon_providers::AgentProvider;

use crate::{
    DraftState, Mesh,
    courier::{Mark, Route},
    way_out::{Need, Purpose},
    without_space,
    workers::gate::Refusal,
};

/// No write takes so long.
const LONGEST_WRITE: Duration = Duration::from_secs(30);

/// The terminal may still take keys from a client that has left, for example once
/// a message has gone that they had to wait for.
const AFTER_CLIENT: Duration = Duration::from_secs(10);

/// An agent does not report that another program is in front, or that it shows
/// another conversation.
const LOOK_AGAIN: Duration = Duration::from_secs(30);

fn next_number() -> u64 {
    static LAST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    LAST.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A message that goes through the box. Only a report of the agent that contains
/// it tells that the box was sent.
pub(crate) struct Boxed {
    id: u64,
    /// Without spaces.
    text: String,
    is_entered: bool,
    is_reported: bool,
    /// Something was pressed that may have come before Enter or after it.
    is_disturbed: bool,
}

/// What stood in the box before a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Before {
    Nothing,
    /// Text that makes a prompt of all that follows.
    Words,
    Unsure,
}

impl DraftState {
    pub(crate) fn disturb(&mut self) {
        if let Some(message) = &mut self.boxed {
            message.is_disturbed = true;
        }
    }

    fn message_begins(&mut self, text: &str, has_keys_under_way: bool) -> u64 {
        let text = without_space(text);
        // A late report of one with the same words could be taken for this one's.
        let has_twin = (self.boxed.as_ref()).is_some_and(|other| other.text.contains(&text));
        let id = next_number();
        self.boxed = Some(Boxed {
            id,
            is_entered: false,
            is_reported: false,
            is_disturbed: has_keys_under_way
                || has_twin
                || text.is_empty()
                || !self.tracker.is_between_keys(),
            text,
        });
        id
    }

    fn message_ended(&mut self, id: u64, is_entered: bool) {
        let is_same = |message: &mut Boxed| message.id == id;
        if !is_entered {
            self.boxed.take_if(is_same);
        } else if let Some(message) = self.boxed.as_mut().filter(|m| m.id == id) {
            message.is_entered = true;
        }
        self.empty_if_sent();
    }

    /// The agent has got this prompt, and not from elsewhere. That can be known
    /// before it is known that Enter was written.
    pub(crate) fn prompt_reported(&mut self, prompt: &str) {
        if let Some(message) = &mut self.boxed {
            message.is_reported |= without_space(prompt).contains(&message.text);
        }
        self.empty_if_sent();
    }

    fn empty_if_sent(&mut self) {
        let is_sent = |message: &mut Boxed| message.is_entered && message.is_reported;
        let Some(message) = self.boxed.take_if(is_sent) else {
            return;
        };
        if !message.is_disturbed {
            self.tracker.emptied();
            self.dialog = Default::default();
            self.interrupted = false;
        }
    }

    /// Whether the box itself holds text that a message would take along.
    /// `gives_back`: the agent puts a prompt there that was stopped with Esc.
    fn holds_text(&self, gives_back: bool) -> bool {
        self.tracker.holds_text() || gives_back && self.interrupted
    }
}

/// Whether Esc may put the prompt back into the box.
pub(crate) fn gives_back(provider: Option<&dyn AgentProvider>) -> bool {
    provider.is_none_or(|p| p.returns_an_interrupted_prompt())
}

/// Keys that are on their way to the terminal.
#[must_use]
pub(crate) struct Keys {
    mesh: Mesh,
    instance: InstanceId,
    number: u64,
    is_written: bool,
}

impl Keys {
    /// The terminal has taken them.
    pub(crate) fn written(mut self) {
        self.is_written = true;
    }
}

impl Drop for Keys {
    fn drop(&mut self) {
        let mut all = self.mesh.keys_under_way.lock().unwrap();
        let Some(keys) = all.get_mut(&self.instance) else {
            return;
        };
        if self.is_written {
            keys.retain(|(number, _)| *number != self.number);
        } else if let Some((_, until)) = keys.iter_mut().find(|(n, _)| *n == self.number) {
            *until = Instant::now() + AFTER_CLIENT;
        }
        if keys.is_empty() {
            all.remove(&self.instance);
        }
    }
}

/// All that changes with what the agent reports and what is pressed, by which
/// the way of a message is chosen. To look at it takes no work.
#[derive(PartialEq)]
struct Stamp {
    item: String,
    status: SessionStatus,
    is_certain: bool,
    hook_at: Option<i64>,
    conversation: String,
    process: String,
    run: String,
    is_covered: bool,
    has_command: bool,
    is_reading: bool,
    mark: Mark,
}

/// Whether the first message takes along what is in the box, and when that was
/// found out.
pub(crate) struct Takes {
    stamp: Stamp,
    pub(crate) at: Instant,
    takes_draft: bool,
}

/// The number of a message, when it was written, and why it waits.
type Noted = Option<(i64, i64, WaitsFor)>;

impl Mesh {
    /// Call this before anything is written that is no message.
    pub(crate) fn keys(&self, instance: &InstanceId) -> Keys {
        let number = next_number();
        {
            let mut all = self.keys_under_way.lock().unwrap();
            let keys = all.entry(instance.clone()).or_default();
            keys.push((number, Instant::now() + LONGEST_WRITE));
        }
        if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
            draft.disturb();
        }
        Keys {
            mesh: self.clone(),
            instance: instance.clone(),
            number,
            is_written: false,
        }
    }

    fn has_keys_under_way(&self, instance: &InstanceId) -> bool {
        let mut all = self.keys_under_way.lock().unwrap();
        let now = Instant::now();
        all.retain(|_, keys| {
            keys.retain(|(_, until)| *until > now);
            !keys.is_empty()
        });
        all.contains_key(instance)
    }

    /// Notes these keys and writes them. Losing track of a draft must not lose
    /// the key.
    pub(crate) async fn write_keys<T, E>(
        &self,
        instance: &InstanceId,
        bytes: &[u8],
        write: impl Future<Output = std::result::Result<T, E>>,
    ) -> std::result::Result<T, E> {
        let keys = self.keys(instance);
        if let Err(error) = self.note_input(instance, bytes).await {
            tracing::warn!(%error, "cannot track the input box");
        }
        let written = write.await?;
        keys.written();
        Ok(written)
    }

    /// The terminal takes a message now, and no other input until its Enter.
    /// Returns a number for `message_ended`.
    pub(crate) fn message_begins(
        &self,
        instance: &InstanceId,
        text: &str,
    ) -> Option<(u64, Before)> {
        let mut drafts = self.drafts.lock().unwrap();
        let draft = drafts.get_mut(instance)?;
        let before = match &draft.tracker {
            tracker if tracker.starts_a_prompt() => Before::Words,
            tracker if tracker.is_clean() => Before::Nothing,
            _ => Before::Unsure,
        };
        let id = draft.message_begins(text, self.has_keys_under_way(instance));
        Some((id, before))
    }

    pub(crate) async fn message_ended(&self, instance: &InstanceId, id: u64, is_entered: bool) {
        let of = instance.clone();
        let noted = self
            .db(move |m| m.settle_input(&of, |d| d.message_ended(id, is_entered)))
            .await;
        if let Err(error) = noted {
            tracing::warn!(%instance, %error, "cannot note what became of the input box");
        }
    }

    /// Whether the box holds text that a message would take along.
    pub(crate) fn has_text_in_box(&self, record: &SessionRecord, instance: &InstanceId) -> bool {
        let provider = self.providers.registry.get(record.session.provider);
        let gives_back = gives_back(provider.as_deref());
        let drafts = self.drafts.lock().unwrap();
        drafts
            .get(instance)
            .is_some_and(|d| d.holds_text(gives_back))
    }

    /// Whether somebody has typed text that is still in the box.
    pub(crate) fn has_typed(&self, instance: &InstanceId) -> bool {
        let drafts = self.drafts.lock().unwrap();
        drafts.get(instance).is_some_and(|d| d.holds_text(false))
    }

    /// The way past the box for a message that is to be sent now. None if it has
    /// to go through the box.
    pub(crate) async fn way_past_box(
        &self,
        record: &SessionRecord,
        text: &str,
        interrupt: bool,
    ) -> Result<Option<(Route, GateObservation)>> {
        if interrupt {
            // If a menu may be open, that has to go first.
            let (pane, instance) = (record.pane_key.parse()?, record.instance_id.parse()?);
            let need = self.needs_esc(&pane, &instance, Purpose::Interrupt).await;
            if !matches!(
                need,
                Ok(Need::Turn | Need::Nothing) | Err(Refusal::NotInFront)
            ) {
                return Ok(None);
            }
        }
        self.way_for_prompt(record, text, interrupt).await
    }

    /// Whether this message would take along the text in the box if the user has
    /// it sent now, or has the turn ended for it.
    async fn takes_draft(&self, record: &SessionRecord, text: &str) -> Result<bool> {
        #[cfg(test)]
        self.looks_for_a_way
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        for interrupt in [false, true] {
            let way = Box::pin(self.way_past_box(record, text, interrupt)).await?;
            if way.is_none() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Notes for clients why the first message of the user waits, and whether it
    /// would take along the text in the box. This is done all the time while one
    /// waits, so the way is only looked for again if something has changed.
    pub(crate) async fn note_first(
        &self,
        key: &PaneKey,
        reason: WaitsFor,
        instance: Option<InstanceId>,
    ) -> Result<Noted> {
        let instance = instance.filter(|id| {
            let drafts = self.drafts.lock().unwrap();
            drafts.get(id).is_some_and(|d| d.holds_text(true))
        });
        let pane = key.clone();
        let found = self
            .db(move |m| {
                let takes_draft = match &instance {
                    Some(instance) => match m.known_to_take(instance)? {
                        Ok(known) => known,
                        Err(new) => return Ok(Err(new)),
                    },
                    None => false,
                };
                let service = DispatchService::new(m.store.clone());
                Ok(Ok(service.note_wait(&pane, reason, takes_draft)?))
            })
            .await?;
        let (record, stamp) = match found {
            Ok(noted) => return Ok(noted),
            Err(new) => *new,
        };
        let text = &record.session.queue[0].text;
        let takes_draft = self.takes_draft(&record, text).await?;
        let takes = Takes {
            stamp,
            at: Instant::now(),
            takes_draft,
        };
        let instance = record.instance_id.parse()?;
        self.takes.lock().unwrap().insert(instance, takes);
        let pane = key.clone();
        self.db(move |m| {
            let service = DispatchService::new(m.store.clone());
            Ok(service.note_wait(&pane, reason, takes_draft)?)
        })
        .await
    }

    /// Err with what to look at if that is not known, or not any more.
    #[allow(clippy::type_complexity)]
    fn known_to_take(
        &self,
        instance: &InstanceId,
    ) -> Result<std::result::Result<bool, Box<(SessionRecord, Stamp)>>> {
        let sessions = SessionService::new(self.store.clone());
        let record = sessions.by_instance(instance.as_str())?;
        let Some(record) = record.filter(|r| r.active) else {
            return Ok(Ok(false));
        };
        let Some(item) = record.session.queue.first().map(|q| q.id.clone()) else {
            return Ok(Ok(false));
        };
        // Nothing can be sent now, and what is typed is an answer.
        if record.session.status == SessionStatus::Waiting
            || self.has_dialog(instance)
            || !self.has_text_in_box(&record, instance)
        {
            return Ok(Ok(false));
        }
        let (is_covered, has_command) = {
            let drafts = self.drafts.lock().unwrap();
            drafts.get(instance).map_or((false, false), |d| {
                (
                    d.tracker.is_covered() || d.may_be_in_a_menu(),
                    d.untouched_command().is_some(),
                )
            })
        };
        let stamp = Stamp {
            item,
            status: record.session.status,
            is_certain: record.state_known,
            hook_at: record.hook_at,
            conversation: format!("{} {}", record.native_session_id, record.transcript_path),
            process: record.process.clone(),
            run: record.run_id.clone(),
            is_covered,
            has_command,
            is_reading: self.mailboxes.is_reading(instance),
            mark: self.courier.mark(instance),
        };
        let takes = self.takes.lock().unwrap();
        if let Some(known) = takes.get(instance)
            && known.stamp == stamp
            && known.at.elapsed() < LOOK_AGAIN
        {
            return Ok(Ok(known.takes_draft));
        }
        Ok(Err(Box::new((record, stamp))))
    }
}
