//! How the daemon presses Esc, and that only as a part of what the user does:
//! for a message that shall replace a turn or go past a menu, for an ordinary
//! one if the phone itself has left the menu open, or as a key of its own.
//! Time alone is no reason, and neither is a message of anybody else.
//!
//! Esc refuses what the agent asks. That is what an interrupt means, so only
//! that may press it then, once for each request.
//!
//! Whatever is not known about an agent, the user can so make a message arrive.
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::Result;
use axon_dispatch::{SessionRecord, SessionService};
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::SessionStatus,
};
use chrono::{DateTime, Utc};
use tokio::{sync::OwnedMutexGuard, time::sleep};

use crate::{DraftState, Mesh, workers::gate::Refusal};

/// Two Esc in a row open a list of earlier prompts. One second and a bit apart
/// they did not, in Claude 2.1.358 and Pi 1.10.0.
const BETWEEN_ESC: Duration = Duration::from_millis(1500);
/// Menus within menus.
const DEEPEST: usize = 3;

/// Why Esc is pressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Purpose {
    /// The message replaces whatever the agent does.
    Interrupt,
    /// It shall not wait, but not end a turn either.
    SendNow,
    /// It is an ordinary message. Only a menu that a command from the phone has
    /// opened may go, if nobody has touched the terminal since.
    OwnMenu,
}

/// Whether text that nobody has sent may go along with the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Text {
    MayGo,
    /// The user was not asked. Then nothing is pressed either.
    Stays,
}

/// What Esc may do now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Allowed {
    All,
    Turn,
    Menu,
}

/// What Esc would do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    Nothing,
    /// End the turn.
    Turn,
    /// Close what may cover the input box.
    Menu,
}

/// What Esc has done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    /// Something came since, so that nothing is known.
    Changed,
    /// Nothing is in the way any more, or the next dialog is.
    Settled,
    /// It has refused a subagent, and the agent itself goes on.
    Works,
}

/// What was known when Esc was written.
#[derive(PartialEq)]
pub(crate) struct Seen {
    last_key: Option<DateTime<Utc>>,
    has_dialog: bool,
    record: Option<Known>,
}

#[derive(PartialEq)]
struct Known {
    run: String,
    status: SessionStatus,
    is_certain: bool,
    hook_at: Option<i64>,
}

impl Known {
    fn of(record: &SessionRecord) -> Self {
        Self {
            run: record.run_id.clone(),
            status: record.session.status,
            is_certain: record.state_known,
            hook_at: record.hook_at,
        }
    }
}

/// The right to press Esc in a pane. One message at a time has it, from the
/// first look until it is written, so that two clicks do not press Esc twice.
pub(crate) struct EscKey {
    pane: PaneKey,
    instance: InstanceId,
    _turn: OwnedMutexGuard<()>,
}

impl DraftState {
    /// When a command from the phone was written, if since then nothing was
    /// pressed and nothing was reported that ends it.
    pub(crate) fn untouched_command(&self) -> Option<DateTime<Utc>> {
        let last = self.last_key.max(self.menu_closed).max(self.last_esc);
        self.phone_command.filter(|at| last.is_none_or(|t| t < *at))
    }

    /// Esc was pressed from here, and nothing since. So no menu is open, unless
    /// something shows it.
    pub(crate) fn was_freed(&self) -> bool {
        self.freed.is_some_and(|at| {
            let recent = Utc::now() - at < chrono::Duration::seconds(10);
            let before = |t: Option<DateTime<Utc>>| t.is_none_or(|t| t < at);
            recent && before(self.last_key) && before(self.commanded)
        })
    }
}

impl Mesh {
    pub(crate) async fn esc_key(&self, pane: &PaneKey, instance: &InstanceId) -> EscKey {
        let lock = {
            let mut keys = self.esc_keys.lock().unwrap();
            keys.retain(|id, lock| id == instance || std::sync::Arc::strong_count(lock) > 1);
            keys.entry(instance.clone()).or_default().clone()
        };
        EscKey {
            pane: pane.clone(),
            instance: instance.clone(),
            _turn: lock.lock_owned().await,
        }
    }

    /// Whether the last thing that happened in the terminal is a command from the
    /// phone.
    pub(crate) fn has_untouched_command(&self, instance: &InstanceId) -> bool {
        let drafts = self.drafts.lock().unwrap();
        let draft = drafts.get(instance);
        draft.is_some_and(|d| d.untouched_command().is_some())
    }

    /// Makes sure that the input box has the keyboard. True if it pressed Esc
    /// for that, or to end a turn.
    pub(crate) async fn free_box(
        &self,
        key: &EscKey,
        purpose: Purpose,
        text: Text,
    ) -> Result<std::result::Result<bool, Refusal>> {
        let mut allowed = Allowed::All;
        for pressed in 0..DEEPEST {
            let pressed_now = self.press_esc(key, purpose, allowed, text).await?;
            #[cfg(test)]
            if !matches!(pressed_now, Err(_) | Ok((Need::Nothing, _))) {
                self.pause("after Esc").await;
            }
            let seen = match pressed_now {
                Err(refusal) => return Ok(Err(refusal)),
                Ok((Need::Nothing, _)) => return Ok(Ok(pressed > 0)),
                // The message follows at once, before the agent does more.
                Ok((Need::Turn, _)) => return Ok(Ok(true)),
                Ok((Need::Menu, seen)) => seen,
            };
            // An agent that Esc ends, such as one that asks whether to trust the
            // folder, must be gone before anything is written to the shell.
            let after = self.settle_esc(&key.instance, seen, purpose).await?;
            // Another Esc could answer what has come up since.
            if after == After::Changed || purpose == Purpose::OwnMenu {
                break;
            }
            // A turn that has begun since is not the one to end.
            allowed = match after {
                After::Works => Allowed::All,
                _ => Allowed::Menu,
            };
        }
        // Nothing that was known before holds any more.
        Ok(
            match self.needs_esc(&key.pane, &key.instance, purpose).await {
                Ok(Need::Menu) => Err(Refusal::Menu),
                Ok(_) => Ok(true),
                Err(refusal) => Err(refusal),
            },
        )
    }

    /// Lets Esc work, and then notes what it has done.
    async fn settle_esc(
        &self,
        instance: &InstanceId,
        seen: Seen,
        purpose: Purpose,
    ) -> Result<After> {
        sleep(Duration::from_millis(self.esc_rest_ms.load(Relaxed))).await;
        let id = instance.clone();
        self.db(move |m| m.note_esc(&id, &seen, purpose)).await
    }

    /// The user has pressed nothing but Esc outside of the terminal. Refuses
    /// what the agent asks, if it does. False if the key has still to be written.
    pub(crate) async fn refuse_request(&self, key: &EscKey) -> Result<bool> {
        let id = key.instance.clone();
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await?;
        let is_asking = self.dialogs.lock().unwrap().is_open(&key.instance);
        let Some(record) = record.filter(|r| r.active) else {
            return Ok(false);
        };
        if self.observer.is_some() || !is_asking && !self.has_request(&record).await {
            return Ok(false);
        }
        match self
            .press_esc(key, Purpose::Interrupt, Allowed::Menu, Text::MayGo)
            .await?
        {
            Ok((Need::Menu, seen)) => {
                self.settle_esc(&key.instance, seen, Purpose::Interrupt)
                    .await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Presses Esc if it is needed, and tells what for. Nothing else in the
    /// daemon may press it for a message.
    ///
    /// All is looked at right before, with the launch and the pane locked. Then
    /// only the time is left that the byte takes to the terminal.
    pub(crate) async fn press_esc(
        &self,
        key: &EscKey,
        purpose: Purpose,
        allowed: Allowed,
        text: Text,
    ) -> Result<std::result::Result<(Need, Seen), Refusal>> {
        let (pane, instance) = (&key.pane, &key.instance);
        for _ in 0..3 {
            self.rest_after_esc(instance).await;
            #[cfg(test)]
            self.pause("before the lock").await;
            // It goes to a pane by its name. Another launch must not get it.
            let _guard = self.lifecycle.lock().await;
            let seen = self.what_was_done(instance).await?;
            if self.esc_is_recent(instance).is_some() {
                continue;
            }
            let need = match self.needs_esc(pane, instance, purpose).await {
                Ok(Need::Turn) if allowed == Allowed::Menu => {
                    return Ok(Ok((Need::Nothing, seen)));
                }
                Ok(Need::Menu) if allowed == Allowed::Turn => return Ok(Err(Refusal::Menu)),
                Ok(Need::Nothing) => return Ok(Ok((Need::Nothing, seen))),
                Ok(need) => need,
                Err(refusal) => return Ok(Err(refusal)),
            };
            // Not after the first Esc: that may have put a prompt there itself.
            if text == Text::Stays && self.has_unsent_keys(instance) {
                return Ok(Err(Refusal::TakesDraft));
            }
            #[cfg(test)]
            self.pause("after the checks").await;
            if self.what_was_done(instance).await? == seen
                && self.write_esc(key, seen.last_key).await?
            {
                if need == Need::Menu && seen.has_dialog {
                    // If too much happens to see now what it does, then later.
                    let mut dialogs = self.dialogs.lock().unwrap();
                    dialogs.refuse_first(instance, true);
                }
                return Ok(Ok((need, seen)));
            }
        }
        Ok(Err(Refusal::InUse))
    }

    /// The user presses the key itself, in a client that has no terminal.
    pub(crate) async fn press_esc_key(&self, key: &EscKey) -> Result<()> {
        loop {
            self.rest_after_esc(&key.instance).await;
            let _guard = self.lifecycle.lock().await;
            self.checked_pid(&key.pane).await?;
            if self.esc_is_recent(&key.instance).is_some() {
                continue;
            }
            let write = async {
                let last_key = self.last_key(&key.instance);
                self.write_esc(key, last_key).await
            };
            if self.write_keys(&key.instance, b"\x1b", write).await? {
                return Ok(());
            }
        }
    }

    /// The only place that writes Esc on its own. False if a key was pressed in
    /// the terminal after `last_key`, for then it may be open what nobody has
    /// looked at. The time is noted in the same step.
    pub(crate) async fn write_esc(
        &self,
        key: &EscKey,
        last_key: Option<DateTime<Utc>>,
    ) -> Result<bool> {
        {
            let mut drafts = self.drafts.lock().unwrap();
            let draft = drafts.entry(key.instance.clone()).or_default();
            if draft.last_key != last_key {
                return Ok(false);
            }
            draft.last_esc = Some(Utc::now());
        }
        crate::interaction::input(self, &key.pane, &key.instance, b"\x1b").await?;
        Ok(true)
    }

    pub(crate) fn last_key(&self, instance: &InstanceId) -> Option<DateTime<Utc>> {
        self.drafts.lock().unwrap().get(instance)?.last_key
    }

    pub(crate) fn last_esc(&self, instance: &InstanceId) -> Option<DateTime<Utc>> {
        self.drafts.lock().unwrap().get(instance)?.last_esc
    }

    /// Waits until another Esc is not taken for the second of two, whoever has
    /// pressed the last one.
    pub(crate) async fn rest_after_esc(&self, instance: &InstanceId) {
        while let Some(rest) = self.esc_is_recent(instance) {
            sleep(rest).await;
        }
    }

    fn esc_is_recent(&self, instance: &InstanceId) -> Option<Duration> {
        let last = self.last_esc(instance)?;
        let since = (Utc::now() - last).to_std().unwrap_or_default();
        BETWEEN_ESC.checked_sub(since).filter(|t| !t.is_zero())
    }

    /// Changes with every key in the terminal, and with every report.
    async fn what_was_done(&self, instance: &InstanceId) -> Result<Seen> {
        let id = instance.clone();
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await?;
        Ok(Seen {
            last_key: self.last_key(instance),
            has_dialog: self.has_dialog(instance),
            record: record.as_ref().map(Known::of),
        })
    }

    /// Esc has closed whatever was open, and has ended the turn if there was one
    /// after all. If the agent had asked something, it has refused the first of
    /// that. Nothing is noted if something was pressed or reported since, or if
    /// the user has to answer something that this Esc was not for.
    ///
    /// Call it with the database: reports wait for that too, so that none can
    /// come between the look and the note.
    fn note_esc(&self, instance: &InstanceId, seen: &Seen, purpose: Purpose) -> Result<After> {
        let sessions = SessionService::new(self.store.clone());
        let record = sessions
            .by_instance(instance.as_str())?
            .filter(|r| r.active);
        let Some(mut record) = record else {
            return Ok(After::Changed);
        };
        let refuses = purpose == Purpose::Interrupt;
        if seen.record.as_ref() != Some(&Known::of(&record))
            || !seen.has_dialog && self.has_dialog(instance)
            || !refuses && sessions.has_pending(&record.session.id, &record.run_id)?
        {
            return Ok(After::Changed);
        }
        let mut is_settled = false;
        let mut refused = None;
        let mut asks_more = false;
        self.settle_input(instance, |d| {
            // No key can come before the dialogs are gone either.
            if d.last_key != seen.last_key {
                return;
            }
            is_settled = true;
            d.dialog = Default::default();
            let mut dialogs = self.dialogs.lock().unwrap();
            refused = dialogs.close_first(instance).filter(|_| refuses);
            asks_more = refused.is_some() && dialogs.is_open(instance);
            if asks_more {
                return;
            }
            dialogs.clear(instance);
            d.reported();
            d.commanded = None;
            d.freed = d.last_esc;
        })?;
        if !is_settled {
            return Ok(After::Changed);
        }
        let (session, run) = (&record.session.id, &record.run_id);
        if asks_more {
            if let Some((id, _)) = refused {
                sessions.expire_prompt(session, run, &id)?;
            }
            return Ok(After::Settled);
        }
        if refuses {
            sessions.expire_prompts(session, run)?;
        }
        let goes_on = refused.is_some_and(|(_, goes_on)| goes_on);
        let status = match goes_on {
            true => SessionStatus::Running,
            false => SessionStatus::Idle,
        };
        if record.session.status != status {
            if !goes_on {
                self.courier.note_stop(instance, true);
            }
            record.session.status = status;
            self.publish_session(&mut record, false, &[])?;
        }
        Ok(match goes_on {
            true => After::Works,
            false => After::Settled,
        })
    }

    /// Whether the user has to answer something, and can do so elsewhere.
    pub(crate) async fn has_request(&self, record: &SessionRecord) -> bool {
        let (id, run) = (record.session.id.clone(), record.run_id.clone());
        let pending =
            self.db(move |m| Ok(SessionService::new(m.store.clone()).has_pending(&id, &run)?));
        // If that is not known, nothing is pressed.
        pending.await.unwrap_or(true)
    }

    /// Lets a test change something at this point.
    #[cfg(test)]
    pub(crate) async fn pause(&self, point: &'static str) {
        let change = {
            let mut pauses = self.pauses.lock().unwrap();
            pauses.remove(point)
        };
        if let Some(change) = change {
            change.await;
        }
    }
}
