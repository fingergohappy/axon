//! Whether a message would take along what somebody has left in the input box.
//! Clients ask the user first then.
use std::time::{Duration, Instant};

use anyhow::Result;
use axon_dispatch::{DispatchService, SessionRecord, SessionService, dispatch::Delivery};
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::{SessionStatus, WaitsFor},
    v2::GateObservation,
};

use crate::{
    DraftState, Mesh,
    courier::{Mark, Route},
    input_box::gives_back,
    way_out::{Need, Purpose},
    workers::gate::Refusal,
};

/// An agent does not report that another program is in front, or that it shows
/// another conversation.
const LOOK_AGAIN: Duration = Duration::from_secs(30);

/// All that changes with what the agent reports and what is pressed, by which
/// the way of a message is chosen. To look at it takes no work.
#[derive(PartialEq)]
struct Stamp {
    item: String,
    status: SessionStatus,
    is_certain: bool,
    has_hook: bool,
    conversation: String,
    process: String,
    run: String,
    /// Text that was typed, and a prompt that was given back.
    text: (bool, bool),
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

impl DraftState {
    /// Text that was typed, into the box or as an answer.
    fn has_keys(&self) -> bool {
        self.tracker.holds_text() || self.dialog.holds_text()
    }
}

impl Mesh {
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
        let pane = key.clone();
        let found = self
            .db(move |m| {
                let takes_draft = match &instance {
                    Some(instance) => match m.known_to_take(instance, &pane)? {
                        Ok(known) => known,
                        Err(new) => return Ok(Err(new)),
                    },
                    None => false,
                };
                let service = DispatchService::new(m.store.clone());
                Ok(Ok(service.note_wait(&pane, reason, takes_draft)?))
            })
            .await?;
        let (record, stamp, text) = match found {
            Ok(noted) => return Ok(noted),
            Err(new) => *new,
        };
        let takes_draft = self.takes_draft(&record, &text).await?;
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

    /// Err with what to look at if that is not known, or not any more. Nothing
    /// is read for it if the box is empty.
    #[allow(clippy::type_complexity)]
    fn known_to_take(
        &self,
        instance: &InstanceId,
        pane: &PaneKey,
    ) -> Result<std::result::Result<bool, Box<(SessionRecord, Stamp, String)>>> {
        // An agent that gives back a prompt has at least that there.
        if !self.holds_text(instance, true)? {
            return Ok(Ok(false));
        }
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
            || !self.holds_text(instance, self.gives_back(&record))?
        {
            return Ok(Ok(false));
        }
        let look = |d: &DraftState| {
            (
                (d.tracker.holds_text(), d.interrupted),
                d.tracker.is_covered() || d.may_be_in_a_menu(),
                d.untouched_command().is_some(),
            )
        };
        let (text, is_covered, has_command) = self.look_at_draft(instance, look)?;
        let stamp = Stamp {
            item,
            status: record.session.status,
            is_certain: record.state_known,
            has_hook: record.hook_at.is_some(),
            conversation: format!("{} {}", record.native_session_id, record.transcript_path),
            process: record.process.clone(),
            run: record.run_id.clone(),
            text,
            is_covered,
            has_command,
            is_reading: self.mailboxes.is_reading(instance),
            mark: self.courier.mark(instance),
        };
        if let Some(known) = self.takes.lock().unwrap().get(instance)
            && known.stamp == stamp
            && known.at.elapsed() < LOOK_AGAIN
        {
            return Ok(Ok(known.takes_draft));
        }
        // What clients see of it is not what is written, such as with a file.
        let queued = DispatchService::new(self.store.clone()).pending(pane)?;
        let text = queued.into_iter().find_map(|item| match item.delivery {
            Delivery::Prompt(prompt) if item.id.to_string() == stamp.item => Some(prompt.text),
            _ => None,
        });
        let Some(text) = text else {
            return Ok(Ok(false));
        };
        Ok(Err(Box::new((record, stamp, text))))
    }

    /// Looks at what is known of the box, also from before this daemon started.
    /// Call it with the database.
    fn look_at_draft<T>(
        &self,
        instance: &InstanceId,
        look: impl FnOnce(&DraftState) -> T,
    ) -> Result<T> {
        let mut seen = None;
        self.settle_input(instance, |d| seen = Some(look(d)))?;
        Ok(seen.expect("it was called"))
    }

    fn holds_text(&self, instance: &InstanceId, gives_back: bool) -> Result<bool> {
        self.look_at_draft(instance, |d| {
            d.tracker.holds_text() || gives_back && d.interrupted
        })
    }

    fn gives_back(&self, record: &SessionRecord) -> bool {
        let provider = self.providers.registry.get(record.session.provider);
        gives_back(provider.as_deref())
    }

    /// Whether the box holds text that a message would take along.
    pub(crate) async fn has_text_in_box(&self, record: &SessionRecord) -> Result<bool> {
        let (id, gives_back) = (record.instance_id.parse()?, self.gives_back(record));
        self.db(move |m| m.holds_text(&id, gives_back)).await
    }

    /// Whether the terminal holds text that nobody has sent, wherever it was
    /// typed. For a client that says that the user was not asked.
    pub(crate) async fn has_unsent_text(&self, instance: &InstanceId) -> Result<bool> {
        let id = instance.clone();
        self.db(move |m| {
            let record = SessionService::new(m.store.clone()).by_instance(id.as_str())?;
            let gives_back = record.is_none_or(|r| m.gives_back(&r));
            m.look_at_draft(&id, |d| d.has_keys() || gives_back && d.interrupted)
        })
        .await
    }

    /// The same without a prompt that Esc has put back. What was stored before
    /// this daemon started has to be loaded already.
    pub(crate) fn has_unsent_keys(&self, instance: &InstanceId) -> bool {
        let drafts = self.drafts.lock().unwrap();
        drafts.get(instance).is_some_and(DraftState::has_keys)
    }

    /// Whether somebody has typed text that is still in the box.
    pub(crate) async fn has_typed(&self, instance: &InstanceId) -> Result<bool> {
        let id = instance.clone();
        self.db(move |m| m.holds_text(&id, false)).await
    }
}
