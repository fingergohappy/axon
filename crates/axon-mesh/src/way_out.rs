//! How a message reaches an agent when nothing tells whether a menu is open.
//! What is not known must not stay in the way: Esc closes every menu and does no
//! harm to an agent that rests.
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::Result;
use axon_dispatch::{SessionRecord, SessionService};
use axon_mux::{InterruptKind, Mux};
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::SessionStatus,
};
use chrono::Utc;
use tokio::time::sleep;

use crate::{DraftState, Mesh, workers::gate::Refusal};

/// Two Esc in a row open a list of earlier prompts. One second and a bit apart
/// they did not, in Claude 2.1.358 and Pi 1.10.0.
const BETWEEN_ESC: Duration = Duration::from_millis(1500);
/// Menus within menus.
const DEEPEST: usize = 3;
/// How long nothing else is pressed until a menu is taken for forgotten.
const FORGOTTEN: Duration = Duration::from_secs(60);
/// The same after Enter, which has closed most menus.
const CHOSEN: Duration = Duration::from_secs(3);

impl DraftState {
    /// Whether nobody uses the menu that a command from here may have opened.
    pub(crate) fn menu_is_forgotten(&self) -> bool {
        let Some(at) = self.commanded.filter(|_| self.may_be_in_a_menu()) else {
            return false;
        };
        let since = |t: chrono::DateTime<Utc>| (Utc::now() - t).to_std().unwrap_or_default();
        let limit = match self.chosen.is_some_and(|c| c > at) {
            true => CHOSEN,
            false => FORGOTTEN,
        };
        since(self.last_key.map_or(at, |key| key.max(at))) >= limit
    }

    /// Esc was pressed from here, and nothing since. So no menu is open, unless
    /// something shows it.
    pub(crate) fn was_freed(&self) -> bool {
        self.freed.is_some_and(|at| {
            let recent = Utc::now() - at < chrono::Duration::seconds(10);
            let before = |t: Option<chrono::DateTime<Utc>>| t.is_none_or(|t| t < at);
            recent && before(self.last_key) && before(self.commanded)
        })
    }
}

impl Mesh {
    /// Makes sure that the input box has the keyboard, for a message that the
    /// user wants sent in place of whatever the agent does. True if it pressed
    /// Esc for that. Only what the user can answer elsewhere stays in the way.
    pub(crate) async fn free_box(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
    ) -> Result<std::result::Result<bool, Refusal>> {
        for pressed in 0..=DEEPEST {
            let Some(doubt) = self.doubt(key, instance).await else {
                return Ok(Ok(pressed > 0));
            };
            if pressed == DEEPEST || doubt.is_asked {
                return Ok(Err(Refusal::Menu));
            }
            if !self.press_esc(key, instance).await? {
                return Ok(Ok(pressed > 0));
            }
        }
        unreachable!("the last round returns")
    }

    /// Closes a menu that a command from here has opened if nobody uses it, so
    /// that what waits can go on. True if it pressed Esc.
    pub(crate) async fn close_forgotten_menu(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
    ) -> Result<bool> {
        let forgotten = {
            let drafts = self.drafts.lock().unwrap();
            drafts.get(instance).is_some_and(|d| d.menu_is_forgotten())
        };
        // During a turn, Esc would end that.
        if !forgotten || self.agent_status(instance).await? != Some(SessionStatus::Idle) {
            return Ok(false);
        }
        self.press_esc(key, instance).await
    }

    /// Presses Esc and waits for what becomes of it. False if the agent is gone.
    async fn press_esc(&self, key: &PaneKey, instance: &InstanceId) -> Result<bool> {
        let last = {
            let drafts = self.drafts.lock().unwrap();
            drafts.get(instance).and_then(|d| d.freed.max(d.last_key))
        };
        let since = last.map(|at| (Utc::now() - at).to_std().unwrap_or_default());
        if let Some(rest) = since.and_then(|since| BETWEEN_ESC.checked_sub(since)) {
            sleep(rest).await;
        }
        {
            // It goes to a pane by its name. Another launch must not get it.
            let _guard = self.lifecycle.lock().await;
            let there = self.mux.observe_gate(key.pane_id()).await;
            if !there.is_ok_and(|gate| gate.instance_id == *instance) {
                return Ok(false);
            }
            self.mux
                .send_interrupt(key.pane_id(), InterruptKind::Esc)
                .await?;
        }
        // An agent that Esc ends, such as one that asks whether to trust the
        // folder, must be gone before anything is written to the shell.
        sleep(Duration::from_millis(self.esc_rest_ms.load(Relaxed))).await;
        let id = instance.clone();
        self.db(move |m| m.note_esc(&id)).await?;
        Ok(true)
    }

    /// Esc has ended the turn and whatever the agent has asked.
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
            d.dialog = Default::default();
            d.reported();
            d.commanded = None;
            d.freed = d.menu_closed;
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
}
