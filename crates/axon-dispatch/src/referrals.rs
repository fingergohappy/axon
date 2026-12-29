//! Requests of an agent that go to the agent that gave it the task first. That
//! one can refuse, answer a question, or pass the request on to the user with
//! its own judgement. It can never allow anything.
//!
//! The approvals and questions themselves stay where they are, and the user can
//! see and answer them all the time. This knows who was asked first, what keeps
//! the user from being disturbed meanwhile, and what came of it.
use axon_proto::{
    address::{InstanceId, PaneKey},
    v1::{AgentSession, PendingApproval, PendingQuestion, SessionStatus},
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Error, Result, Store, TimelineService,
    prompts::{self, PromptState},
};

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS referrals (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL, run_id TEXT NOT NULL, request_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('asked','user','ended')),
    ended_at INTEGER,
    told INTEGER NOT NULL DEFAULT 0,
    data_json TEXT NOT NULL
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS referral_of_request ON referrals(request_id,session_id,run_id);
CREATE INDEX IF NOT EXISTS open_referrals ON referrals(session_id) WHERE state<>'ended';
";

const DAY: i64 = 86_400;
/// How long what was asked is kept once it is settled.
const KEEP_TEXT: i64 = 7 * DAY;
/// How long it is known that something was asked, by whom, and what came of it.
const KEEP: i64 = 90 * DAY;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferralState {
    /// The lead is to look at it. The user can, but is not told of it.
    Asked,
    /// The user was told of it like of any other.
    User,
    Ended,
}

/// Who has settled a request, and how.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    LeadRefused,
    LeadAnswered,
    UserAllowed,
    UserRefused,
    UserAnswered,
    /// In the terminal, or the agent has gone on or ended without an answer.
    Terminal,
}

impl Outcome {
    pub fn is_of_lead(self) -> bool {
        matches!(self, Self::LeadRefused | Self::LeadAnswered)
    }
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
    pub pane_name: String,
    /// The agent that gave the task.
    pub lead: PaneKey,
    pub lead_name: String,
    /// Its launch. None until it is known, and if the message did not get there.
    pub lead_instance: Option<InstanceId>,
    pub dispatch_id: String,
    pub headline: String,
    pub cwd: String,
    pub tool: String,
    /// All of it, as the agent has written it.
    pub input: Value,
    /// Characters in what counts of it.
    pub length: usize,
    /// What the card would show of it if there were no lead. Like the dialog.
    pub command: String,
    pub created_at: i64,
    pub wait_secs: u64,
    /// The lead has looked at all of it.
    pub shown: bool,
    /// The judgement of the lead, for the user.
    pub note: String,
    /// Why the user was told although the lead has not passed it on.
    pub why_user: String,
    /// None while it is open.
    pub outcome: Option<Outcome>,
    /// What the lead gave as its reason or answer.
    pub words: String,
    /// What was asked is not kept any more.
    pub is_cut: bool,
}

/// `key`: of the session, its run and the request. The last one alone can come
/// again elsewhere.
type Key<'a> = [&'a str; 3];

/// Together with the request itself, or neither of them.
pub(crate) fn insert(tx: &Transaction<'_>, r: &Referral) -> Result<()> {
    tx.execute(
        "INSERT INTO referrals(id,session_id,run_id,request_id,created_at,state,data_json)
         VALUES(?,?,?,?,?,'asked',?)",
        params![
            r.id,
            r.session_id,
            r.run_id,
            r.request_id,
            r.created_at,
            serde_json::to_string(r)?
        ],
    )?;
    Ok(())
}

/// Whether the user is not to be told of this request yet.
pub(crate) fn is_held(tx: &Transaction<'_>, key: Key<'_>) -> Result<bool> {
    Ok(tx
        .prepare_cached(
            "SELECT 1 FROM referrals WHERE session_id=? AND run_id=? AND request_id=? AND state='asked'",
        )?
        .exists(key)?)
}

/// What clients are told of a session. If it waits only for what a lead looks
/// at, it does not wait for the user: clients ring as soon as one does.
pub(crate) fn as_told(
    tx: &Transaction<'_>,
    id: &str,
    status: SessionStatus,
) -> Result<SessionStatus> {
    if status != SessionStatus::Waiting {
        return Ok(status);
    }
    let [held, open] = tx
        .prepare_cached(
            "SELECT (SELECT count(*) FROM referrals r JOIN sessions s ON s.id=r.session_id AND s.run_id=r.run_id
                     WHERE r.session_id=?1 AND r.state='asked'),
             EXISTS(SELECT 1 FROM approvals p JOIN sessions s ON s.id=p.session_id AND s.run_id=p.run_id
                    WHERE p.session_id=?1 AND p.status IN ('pending','applying') AND NOT EXISTS(
                    SELECT 1 FROM referrals r WHERE r.session_id=p.session_id AND r.run_id=p.run_id
                    AND r.request_id=p.permission_id AND r.state='asked'))
             OR EXISTS(SELECT 1 FROM questions p JOIN sessions s ON s.id=p.session_id AND s.run_id=p.run_id
                    WHERE p.session_id=?1 AND p.status IN ('pending','applying') AND NOT EXISTS(
                    SELECT 1 FROM referrals r WHERE r.session_id=p.session_id AND r.run_id=p.run_id
                    AND r.request_id=p.ask_id AND r.state='asked'))",
        )?
        .query_row([id], |r| Ok([r.get::<_, i64>(0)?, r.get(1)?]))?;
    Ok(match held > 0 && open == 0 {
        true => SessionStatus::Running,
        false => status,
    })
}

pub(crate) fn tell(tx: &Transaction<'_>, session: &mut AgentSession) -> Result<()> {
    session.status = as_told(tx, &session.id, session.status)?;
    Ok(())
}

/// In the transaction that settles the request. `words`: of the lead, if it was that.
pub(crate) fn settled(
    tx: &Transaction<'_>,
    key: Key<'_>,
    outcome: Outcome,
    words: &str,
) -> Result<()> {
    let id = tx
        .prepare_cached(
            "SELECT id FROM referrals WHERE session_id=? AND run_id=? AND request_id=? AND state<>'ended'",
        )?
        .query_row(key, |r| r.get::<_, String>(0))
        .optional()?;
    let Some(id) = id else { return Ok(()) };
    let (_, mut r) = load(tx, &id)?.ok_or(Error::NotFound)?;
    r.outcome = Some(outcome);
    r.words = words.into();
    store(tx, ReferralState::Ended, &r)?;
    tx.execute(
        "UPDATE referrals SET ended_at=unixepoch(),told=? WHERE id=?",
        params![outcome.is_of_lead() || r.lead_instance.is_none(), id],
    )?;
    Ok(())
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

fn request_state(tx: &Transaction<'_>, r: &Referral) -> Result<Option<PromptState>> {
    let key = r.key();
    Ok(match r.is_question {
        true => prompts::get::<PendingQuestion>(tx, key)?.map(|(state, _)| state),
        false => prompts::get::<PendingApproval>(tx, key)?.map(|(state, _)| state),
    })
}

impl Referral {
    fn key(&self) -> Key<'_> {
        [&self.session_id, &self.run_id, &self.request_id].map(String::as_str)
    }
}

#[derive(Clone)]
pub struct ReferralService(Store);
impl ReferralService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Whether the request can still be decided comes with it.
    pub fn get(&self, id: &str) -> Result<Option<(ReferralState, Referral, bool)>> {
        self.0.read(|tx| {
            let Some((state, r)) = load(tx, id)? else {
                return Ok(None);
            };
            let open = request_state(tx, &r)? == Some(PromptState::Pending);
            Ok(Some((state, r, open)))
        })
    }

    /// The one about this request.
    pub fn of(&self, session: &str, run: &str, request: &str) -> Result<Option<Referral>> {
        self.0.read(|tx| {
            let id = tx
                .prepare_cached(
                    "SELECT id FROM referrals WHERE session_id=? AND run_id=? AND request_id=?",
                )?
                .query_row([session, run, request], |r| r.get::<_, String>(0))
                .optional()?;
            let found = id.map(|id| load(tx, &id)).transpose()?.flatten();
            Ok(found.map(|(_, r)| r))
        })
    }

    /// Those that the lead has yet to hear the end of.
    pub fn unfinished(&self) -> Result<Vec<String>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare("SELECT id FROM referrals WHERE told=0")?;
            let ids = stmt.query_map([], |r| r.get(0))?;
            Ok(ids.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn told(&self, id: &str) -> Result<()> {
        self.0.write(|tx| {
            tx.execute("UPDATE referrals SET told=1 WHERE id=?", [id])?;
            Ok(())
        })
    }

    /// The newest first.
    pub fn list(&self, limit: usize) -> Result<Vec<(ReferralState, Referral)>> {
        self.0.read(|tx| {
            let mut stmt =
                tx.prepare("SELECT id FROM referrals ORDER BY created_at DESC,rowid DESC LIMIT ?")?;
            let ids = stmt
                .query_map([limit as i64], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            ids.iter()
                .map(|id| load(tx, id)?.ok_or(Error::NotFound))
                .collect()
        })
    }

    /// Who is asked. Before the message goes out: the answer can be quick.
    /// False if somebody decides or has decided: then this lead is not asked, and
    /// is not to hear of it.
    pub fn is_asked(&self, id: &str, (lead, name): (&InstanceId, &str)) -> Result<bool> {
        self.0.write(|tx| {
            let (state, mut r) = load(tx, id)?.ok_or(Error::NotFound)?;
            let is_open = state == ReferralState::Asked
                && request_state(tx, &r)? == Some(PromptState::Pending);
            if is_open {
                r.lead_instance = Some(lead.clone());
                r.lead_name = name.into();
                store(tx, state, &r)?;
            }
            Ok(is_open)
        })
    }

    /// The message did not reach the lead after all.
    pub fn is_not_asked(&self, id: &str) -> Result<()> {
        self.change(id, |r| r.lead_instance = None)
    }

    pub fn shown(&self, id: &str) -> Result<()> {
        self.change(id, |r| r.shown = true)
    }

    fn change(&self, id: &str, change: impl FnOnce(&mut Referral)) -> Result<()> {
        self.0.write(|tx| {
            let (state, mut r) = load(tx, id)?.ok_or(Error::NotFound)?;
            change(&mut r);
            store(tx, state, &r)
        })
    }

    /// The user is told of it now. `note`: the judgement of the lead.
    /// None if the user has it already, or somebody decides or has decided. If that
    /// decision fails, the user is told soon: the time of the lead is over.
    pub fn to_user(&self, id: &str, note: Option<&str>, why: &str) -> Result<Option<Referral>> {
        self.0.write(|tx| {
            let (state, mut r) = load(tx, id)?.ok_or(Error::NotFound)?;
            if state != ReferralState::Asked {
                return Ok(None);
            }
            if request_state(tx, &r)? != Some(PromptState::Pending) {
                if note.is_none() {
                    r.wait_secs = 0;
                    store(tx, state, &r)?;
                }
                return Ok(None);
            }
            r.note = note.unwrap_or_default().into();
            r.why_user = why.into();
            store(tx, ReferralState::User, &r)?;
            // It has to be plain whose words these are, and what is asked.
            let add = |title: &mut String| {
                if let Some(note) = note {
                    *title = format!("{title} · 派单的「{}」转来，它的判断：{note}", r.lead_name);
                }
            };
            match r.is_question {
                true => {
                    prompts::announce(tx, r.key(), |q: &mut PendingQuestion| add(&mut q.title))?
                }
                false => {
                    prompts::announce(tx, r.key(), |a: &mut PendingApproval| add(&mut a.summary))?
                }
            }
            Ok(Some(r))
        })
    }

    /// The judgement of the lead, when the user has the request already without
    /// one. It comes onto the same card, and nothing rings again. False if there
    /// is one, or somebody decides or has decided.
    pub fn add_note(&self, id: &str, note: &str) -> Result<bool> {
        self.0.write(|tx| {
            let (state, mut r) = load(tx, id)?.ok_or(Error::NotFound)?;
            if state != ReferralState::User
                || !r.note.is_empty()
                || request_state(tx, &r)? != Some(PromptState::Pending)
            {
                return Ok(false);
            }
            r.note = note.into();
            store(tx, state, &r)?;
            let add = |title: &mut String| {
                *title = format!("{title} · 派单的「{}」补充，它的判断：{note}", r.lead_name);
            };
            match r.is_question {
                true => {
                    prompts::revise(tx, r.key(), |q: &mut PendingQuestion| add(&mut q.title))?;
                }
                false => {
                    prompts::revise(tx, r.key(), |a: &mut PendingApproval| add(&mut a.summary))?;
                }
            }
            TimelineService::emit_request(tx, &r.session_id, &r.request_id)?;
            Ok(true)
        })
    }

    /// Forgets what is too old. `now` in seconds. Returns how many it has changed.
    pub fn prune(&self, now: i64) -> Result<usize> {
        self.0.write(|tx| {
            let old = tx.execute("DELETE FROM referrals WHERE created_at<?", [now - KEEP])?;
            let ids = tx
                .prepare(
                    "SELECT id FROM referrals WHERE ended_at<? AND data_json->>'$.isCut'=0",
                )?
                .query_map([now - KEEP_TEXT], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for id in &ids {
                let (state, mut r) = load(tx, id)?.ok_or(Error::NotFound)?;
                if !r.is_question {
                    // The card stays, as short as one that no lead was asked about.
                    for sql in [
                        "UPDATE approvals SET data_json=json_set(data_json,'$.command',?4)
                         WHERE session_id=?1 AND run_id=?2 AND permission_id=?3",
                        "UPDATE timeline_items SET item_json=json_set(item_json,'$.approval.command',?4)
                         WHERE session_id=?1 AND ?2<>'' AND item_json->>'$.approval.permId'=?3",
                    ] {
                        tx.execute(sql, params![r.session_id, r.run_id, r.request_id, r.command])?;
                    }
                }
                for text in [
                    &mut r.pane_name,
                    &mut r.headline,
                    &mut r.cwd,
                    &mut r.command,
                    &mut r.note,
                    &mut r.words,
                ] {
                    text.clear();
                }
                r.input = Value::Null;
                r.is_cut = true;
                store(tx, state, &r)?;
            }
            Ok(old + ids.len())
        })
    }
}
