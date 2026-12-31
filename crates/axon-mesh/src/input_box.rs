//! What is left in the input box of an agent after a message has gone through it.
use std::time::{Duration, Instant};

use axon_proto::address::InstanceId;
use axon_providers::AgentProvider;

use crate::{DraftState, Mesh, without_space};

/// No write takes so long.
const LONGEST_WRITE: Duration = Duration::from_secs(30);

/// The terminal may still take keys from a client that has left, for example once
/// a message has gone that they had to wait for.
const AFTER_CLIENT: Duration = Duration::from_secs(10);

/// A report that comes later can be about anything.
const REPORTED_WITHIN: Duration = Duration::from_secs(30);

fn next_number() -> u64 {
    static LAST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    LAST.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A message that goes through the box together with what was there before.
pub(crate) struct Boxed {
    id: u64,
    /// Without spaces.
    text: String,
    pub(crate) entered_at: Option<Instant>,
    /// Something was pressed that may have come before Enter or after it.
    is_disturbed: bool,
    /// Whether a report of just this text can mean that there was nothing else in
    /// the box. Otherwise it is that of an earlier message with the same words.
    may_be_alone: bool,
    begun_at: chrono::DateTime<chrono::Utc>,
    /// The same words went before it, and their report has not come yet.
    is_repeated: bool,
    /// Nothing else was sent in the second in which it began.
    is_first: bool,
    /// The agent has it already, and Enter is only about to be noted.
    is_noted: bool,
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

    /// The agent has got this prompt, and not from elsewhere. Only that tells what
    /// Enter has done: it may as well have made a new line, or chosen something.
    pub(crate) fn prompt_reported(&mut self, prompt: &str) {
        let prompt = without_space(prompt);
        let is_recent = |at: Instant| at.elapsed() < REPORTED_WITHIN;
        if prompt.is_empty() {
            // Some agents only tell that a turn has begun. It is this message if
            // nothing else can have begun one.
            self.boxed.take_if(|message| {
                message.may_be_alone
                    && !message.is_disturbed
                    && message.entered_at.is_some_and(is_recent)
            });
            return;
        }
        let is_this = |message: &mut Boxed| {
            // With what was in the box before it, it is longer.
            message.entered_at.is_some()
                && !message.text.is_empty()
                && prompt.ends_with(&message.text)
                && (prompt != message.text || message.may_be_alone)
        };
        let Some(message) = self.boxed.take_if(is_this) else {
            return;
        };
        if !message.is_disturbed && message.entered_at.is_some_and(is_recent) {
            self.tracker.emptied();
            self.dialog = Default::default();
            self.interrupted = false;
        }
    }

    /// The conversation has this prompt. If it is the message and nothing else, the box
    /// was empty before it, and is empty now.
    pub(crate) fn prompt_noted(&mut self, prompt: &str, at: Option<chrono::DateTime<chrono::Utc>>) {
        let is_this = |message: &&mut Boxed| {
            !message.text.is_empty()
                && message.text == without_space(prompt)
                && !message.is_repeated
                && at.is_some_and(|at| crate::sent_since(at, message.begun_at, message.is_first))
        };
        let Some(message) = self.boxed.as_mut().filter(is_this) else {
            return;
        };
        message.is_noted = true;
        self.settle_noted();
    }

    fn settle_noted(&mut self) {
        let is_over = |message: &mut Boxed| {
            let is_recent = |at: Instant| at.elapsed() < REPORTED_WITHIN;
            message.is_noted && message.entered_at.is_some_and(is_recent) && !message.is_disturbed
        };
        if self.boxed.take_if(is_over).is_some() {
            self.tracker.emptied();
            self.dialog = Default::default();
            self.interrupted = false;
        }
    }

    /// The agent has carried out this command. With anything else in the box it would
    /// have been another one, or a prompt.
    pub(crate) fn command_reported(
        &mut self,
        command: &str,
        at: Option<chrono::DateTime<chrono::Utc>>,
    ) {
        self.boxed.take_if(|message| {
            message.text.starts_with('/')
                && message.text == without_space(command)
                && message.entered_at.is_some()
                && !message.is_disturbed
                && !message.is_repeated
                && at.is_some_and(|at| at >= message.begun_at)
        });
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

    pub(crate) fn has_keys_under_way(&self, instance: &InstanceId) -> bool {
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
        // The report of what was sent before may still come. Nobody knows what
        // that was if the daemon has just started.
        let last_sent = self.last_sent.lock().unwrap().get(instance).copied();
        let begun_at = chrono::Utc::now();
        let last_sent = last_sent.unwrap_or(self.started);
        let since = begun_at - last_sent;
        let may_be_late = since.to_std().unwrap_or_default() < REPORTED_WITHIN;
        let mut drafts = self.drafts.lock().unwrap();
        let draft = drafts.get_mut(instance)?;
        let before = match &draft.tracker {
            tracker if tracker.starts_a_prompt() => Before::Words,
            tracker if tracker.is_clean() => Before::Nothing,
            _ => Before::Unsure,
        };
        let id = next_number();
        let text = without_space(text);
        draft.boxed = Some(Boxed {
            id,
            is_repeated: draft.boxed.as_ref().is_some_and(|m| m.text == text),
            begun_at,
            is_first: last_sent.timestamp() < begun_at.timestamp(),
            text,
            entered_at: None,
            is_noted: false,
            is_disturbed: self.has_keys_under_way(instance) || !draft.tracker.is_between_keys(),
            may_be_alone: draft.tracker.may_be_empty() && !may_be_late,
        });
        Some((id, before))
    }

    /// A report that came before this is about another message.
    pub(crate) fn message_ended(&self, instance: &InstanceId, id: u64, is_entered: bool) {
        let mut drafts = self.drafts.lock().unwrap();
        let Some(draft) = drafts.get_mut(instance) else {
            return;
        };
        if !is_entered {
            draft.boxed.take_if(|message| message.id == id);
        } else if let Some(message) = draft.boxed.as_mut().filter(|m| m.id == id) {
            message.entered_at = Some(Instant::now());
            draft.settle_noted();
        }
    }
}
