//! How the daemon presses Esc, and that only as a part of what the user does:
//! for a message that shall replace a turn or go past a menu, for an ordinary
//! one if the phone itself has left the menu open, or as a key of its own.
//! Time alone is no reason, and neither is a message of anybody else.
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

/// What Esc would do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    Nothing,
    /// End the turn.
    Turn,
    /// Close what may cover the input box.
    Menu,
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
    ) -> Result<std::result::Result<bool, Refusal>> {
        for pressed in 0..DEEPEST {
            match self.press_esc(key, purpose, pressed == 0).await? {
                Err(refusal) => return Ok(Err(refusal)),
                Ok(Need::Nothing) => return Ok(Ok(pressed > 0)),
                // The message follows at once, before the agent does more.
                Ok(Need::Turn) => return Ok(Ok(true)),
                Ok(Need::Menu) => {}
            }
            // An agent that Esc ends, such as one that asks whether to trust the
            // folder, must be gone before anything is written to the shell.
            sleep(Duration::from_millis(self.esc_rest_ms.load(Relaxed))).await;
            let id = key.instance.clone();
            self.db(move |m| m.note_esc(&id)).await?;
            if purpose == Purpose::OwnMenu {
                return Ok(Ok(true));
            }
        }
        Ok(
            match self.needs_esc(&key.pane, &key.instance, purpose).await {
                Ok(Need::Menu) => Err(Refusal::Menu),
                Ok(_) => Ok(true),
                Err(refusal) => Err(refusal),
            },
        )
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
        may_end_turn: bool,
    ) -> Result<std::result::Result<Need, Refusal>> {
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
                Ok(Need::Turn) if !may_end_turn => return Ok(Ok(Need::Nothing)),
                Ok(Need::Nothing) => return Ok(Ok(Need::Nothing)),
                Ok(need) => need,
                Err(refusal) => return Ok(Err(refusal)),
            };
            #[cfg(test)]
            self.pause("after the checks").await;
            if self.what_was_done(instance).await? == seen && self.write_esc(key, seen.0).await? {
                return Ok(Ok(need));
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
            if let Err(error) = self.note_input(&key.instance, b"\x1b").await {
                tracing::warn!(%error, "cannot track the input box");
            }
            let last_key = self.last_key(&key.instance);
            if self.write_esc(key, last_key).await? {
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
    #[allow(clippy::type_complexity)]
    async fn what_was_done(
        &self,
        instance: &InstanceId,
    ) -> Result<(
        Option<DateTime<Utc>>,
        bool,
        Option<(String, SessionStatus, Option<i64>)>,
    )> {
        let id = instance.clone();
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await?;
        let record = record.map(|r| (r.run_id, r.session.status, r.hook_at));
        let has_dialog = self.has_dialog(instance);
        Ok((self.last_key(instance), has_dialog, record))
    }

    /// Esc has closed whatever was open, and has ended the turn if there was one
    /// after all.
    fn note_esc(&self, instance: &InstanceId) -> Result<()> {
        self.dialogs.lock().unwrap().clear(instance);
        let sessions = SessionService::new(self.store.clone());
        let record = sessions.by_instance(instance.as_str())?;
        if let Some(mut record) = record.filter(|r| r.active)
            && record.session.status != SessionStatus::Idle
        {
            self.courier.note_stop(instance, true);
            record.session.status = SessionStatus::Idle;
            self.publish_session(&mut record, false, &[])?;
        }
        self.settle_input(instance, |d| {
            // What was pressed after it can have opened something again.
            if d.last_key < d.last_esc {
                d.dialog = Default::default();
                d.reported();
                d.commanded = None;
                d.freed = d.last_esc;
            }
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
    async fn pause(&self, point: &'static str) {
        let change = {
            let mut pauses = self.pauses.lock().unwrap();
            pauses.remove(point)
        };
        if let Some(change) = change {
            change.await;
        }
    }
}
