//! Requests of an agent that go to the agent that gave it the task, before the
//! user hears of them. That one can refuse, answer a question, or pass the
//! request on to the user with its own judgement. It can never allow anything.
//!
//! The approvals and questions themselves stay where they are. This only knows
//! who was asked first, and what came of it.
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::{PendingApproval, PendingQuestion},
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Error, Result, Store,
    prompts::{self, PromptState},
};

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS referrals (
    id TEXT PRIMARY KEY, request_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('asked','user','ended')),
    data_json TEXT NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS referrals_by_request ON referrals(request_id);
";

const RETENTION_SECS: i64 = 90 * 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferralState {
    /// Only the lead knows of it.
    Asked,
    /// The user can answer it like any other.
    User,
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Referral {
    pub id: String,
    /// Of the approval or the question.
    pub request_id: String,
    pub session_id: String,
    pub run_id: String,
    pub is_question: bool,
    pub pane_key: PaneKey,
    #[serde(default)]
    pub pane_name: String,
    /// The agent that gave the task.
    pub lead: PaneKey,
    #[serde(default)]
    pub lead_name: String,
    /// Its launch, once it has the message.
    #[serde(default)]
    pub lead_instance: Option<InstanceId>,
    pub dispatch_id: String,
    pub headline: String,
    pub cwd: String,
    pub tool: String,
    /// All of it, as the agent has written it.
    pub input: Value,
    pub created_at: i64,
    pub wait_secs: u64,
    /// The lead has looked at all of it.
    #[serde(default)]
    pub shown: bool,
    /// The judgement of the lead, for the user.
    #[serde(default)]
    pub note: String,
    /// Why the user got it although the lead has not passed it on.
    #[serde(default)]
    pub why_user: String,
    /// Who has settled it, and how. Empty while it is open, and also if that
    /// happened in the terminal.
    #[serde(default)]
    pub outcome: String,
    /// What the lead gave as its reason or answer.
    #[serde(default)]
    pub words: String,
}

/// Whether nobody but the lead is to be told of this request yet.
pub(crate) fn is_held(tx: &Transaction<'_>, request: &str) -> Result<bool> {
    Ok(tx
        .prepare_cached("SELECT 1 FROM referrals WHERE request_id=? AND state='asked'")?
        .exists([request])?)
}

fn load(tx: &Transaction<'_>, id: &str) -> Result<Option<(ReferralState, Referral)>> {
    let row = tx
        .prepare_cached("SELECT state,data_json FROM referrals WHERE id=?")?
        .query_row([id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .optional()?;
    row.map(|(state, data)| {
        let state = serde_json::from_value(state.into())?;
        Ok((state, serde_json::from_str(&data)?))
    })
    .transpose()
}

fn store(tx: &Transaction<'_>, state: ReferralState, referral: &Referral) -> Result<()> {
    let state = serde_json::to_value(state)?;
    tx.execute(
        "UPDATE referrals SET state=?,data_json=? WHERE id=?",
        params![
            state.as_str(),
            serde_json::to_string(referral)?,
            referral.id
        ],
    )?;
    Ok(())
}

fn is_open(tx: &Transaction<'_>, r: &Referral) -> Result<bool> {
    let key = [&r.session_id, &r.run_id, &r.request_id].map(String::as_str);
    let state = match r.is_question {
        true => prompts::get::<PendingQuestion>(tx, key)?.map(|(state, _)| state),
        false => prompts::get::<PendingApproval>(tx, key)?.map(|(state, _)| state),
    };
    Ok(matches!(
        state,
        Some(PromptState::Pending | PromptState::Applying)
    ))
}

#[derive(Clone)]
pub struct ReferralService(Store);
impl ReferralService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Before the request itself is stored: nobody else is to hear of it.
    pub fn create(&self, referral: &Referral) -> Result<()> {
        self.0.write(|tx| {
            tx.execute(
                "DELETE FROM referrals WHERE created_at<?",
                [referral.created_at - RETENTION_SECS],
            )?;
            tx.execute(
                "INSERT INTO referrals(id,request_id,created_at,state,data_json) VALUES(?,?,?,'asked',?)",
                params![
                    referral.id,
                    referral.request_id,
                    referral.created_at,
                    serde_json::to_string(referral)?
                ],
            )?;
            Ok(())
        })
    }

    /// Whether the request is still open comes with it.
    pub fn get(&self, id: &str) -> Result<Option<(ReferralState, Referral, bool)>> {
        self.0.read(|tx| {
            let Some((state, referral)) = load(tx, id)? else {
                return Ok(None);
            };
            let open = state != ReferralState::Ended && is_open(tx, &referral)?;
            Ok(Some((state, referral, open)))
        })
    }

    /// Those that only the lead knows of. After a restart nobody waits for it.
    pub fn asked(&self) -> Result<Vec<String>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare("SELECT id FROM referrals WHERE state='asked'")?;
            let ids = stmt.query_map([], |r| r.get(0))?;
            Ok(ids.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// The newest first.
    pub fn list(&self, limit: usize) -> Result<Vec<(ReferralState, Referral, bool)>> {
        self.0.read(|tx| {
            let mut stmt =
                tx.prepare("SELECT id FROM referrals ORDER BY created_at DESC,rowid DESC LIMIT ?")?;
            let ids = stmt
                .query_map([limit as i64], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut all = Vec::new();
            for id in ids {
                let (state, referral) = load(tx, &id)?.ok_or(Error::NotFound)?;
                let open = state != ReferralState::Ended && is_open(tx, &referral)?;
                all.push((state, referral, open));
            }
            Ok(all)
        })
    }

    /// The lead has the message.
    pub fn arrived(&self, id: &str, instance: &InstanceId, name: &str) -> Result<()> {
        self.change(id, |referral| {
            referral.lead_instance = Some(instance.clone());
            referral.lead_name = name.into();
        })
    }

    pub fn shown(&self, id: &str) -> Result<()> {
        self.change(id, |referral| referral.shown = true)
    }

    fn change(&self, id: &str, change: impl FnOnce(&mut Referral)) -> Result<()> {
        self.0.write(|tx| {
            let (state, mut referral) = load(tx, id)?.ok_or(Error::NotFound)?;
            change(&mut referral);
            store(tx, state, &referral)
        })
    }

    /// From now on the user can hear of it. `note`: the words of the lead, and
    /// what goes on top of the request.
    /// Returns how it was before. None if there is nothing new to tell: it is settled, or the user has it.
    pub fn to_user(
        &self,
        id: &str,
        note: Option<(&str, &str)>,
        why: &str,
    ) -> Result<Option<(ReferralState, Referral)>> {
        self.0.write(|tx| {
            let (state, mut referral) = load(tx, id)?.ok_or(Error::NotFound)?;
            if state == ReferralState::Ended || state == ReferralState::User && note.is_none() {
                return Ok(None);
            }
            if !is_open(tx, &referral)? {
                store(tx, ReferralState::Ended, &referral)?;
                return Ok(None);
            }
            if let Some((note, _)) = note {
                referral.note = note.into();
            } else {
                referral.why_user = why.into();
            }
            store(tx, ReferralState::User, &referral)?;
            let key = [&referral.session_id, &referral.run_id, &referral.request_id];
            let key = key.map(String::as_str);
            let title = note.map(|(_, title)| title);
            match referral.is_question {
                true => prompts::announce(tx, key, |q: &mut PendingQuestion| {
                    q.title = title.map_or(std::mem::take(&mut q.title), str::to_owned);
                })?,
                false => prompts::announce(tx, key, |a: &mut PendingApproval| {
                    a.summary = title.map_or(std::mem::take(&mut a.summary), str::to_owned);
                })?,
            }
            Ok(Some((state, referral)))
        })
    }

    /// Somebody has settled the request. None if no lead was asked about it.
    pub fn settled(
        &self,
        session: &str,
        run: &str,
        request: &str,
        outcome: &str,
        words: &str,
    ) -> Result<Option<Referral>> {
        self.0.write(|tx| {
            let mut stmt = tx
                .prepare_cached("SELECT id FROM referrals WHERE request_id=? AND state<>'ended'")?;
            let ids = stmt
                .query_map([request], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for id in ids {
                let (_, mut referral) = load(tx, &id)?.ok_or(Error::NotFound)?;
                if referral.session_id != session || referral.run_id != run {
                    continue;
                }
                referral.outcome = outcome.into();
                referral.words = words.into();
                store(tx, ReferralState::Ended, &referral)?;
                return Ok(Some(referral));
            }
            Ok(None)
        })
    }
}
