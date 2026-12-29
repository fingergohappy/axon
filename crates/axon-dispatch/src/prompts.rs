//! Owner-side claim is committed before the caller sends any keystrokes.
//! An interrupted applying claim never reverts to pending on retry or restart.
use crate::{Error, Outcome, Result, Store, referrals, store::emit_session};
use axon_proto::v1::{
    ApprovalStatus, PendingApproval, PendingQuestion, QuestionAnswers, QuestionStatus,
};
use chrono::Utc;
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;

pub(crate) const SCHEMA: &str = "
CREATE TABLE approvals (
    session_id TEXT NOT NULL REFERENCES sessions(id), run_id TEXT NOT NULL, permission_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','applying','resolved','expired')),
    data_json TEXT NOT NULL, PRIMARY KEY (session_id,run_id,permission_id)
) STRICT;
CREATE TABLE questions (
    session_id TEXT NOT NULL REFERENCES sessions(id), run_id TEXT NOT NULL, ask_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending','applying','resolved','expired')),
    data_json TEXT NOT NULL, PRIMARY KEY (session_id,run_id,ask_id)
) STRICT;
";

/// This is the durable execution state. The Nekox status carries the user's
/// decision and remains pending while the owner applies it.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum PromptState {
    Pending,
    Applying,
    Resolved,
    Expired,
}

pub(crate) trait Prompt: Serialize + DeserializeOwned {
    const TABLE: &'static str;
    const KEY: &'static str;
    const NAME: &'static str;
    fn session(&self) -> &str;
    fn id(&self) -> &str;
    fn created_at(&self) -> chrono::DateTime<Utc>;
    fn pending(&self) -> bool;
    fn expire(&mut self);
    fn outcome(&self) -> Outcome;

    fn emit(&self, tx: &Transaction<'_>, run: &str, event: &str) -> Result<()> {
        let kind = format!("{}.{}", Self::NAME, event);
        emit_session(
            tx,
            &kind,
            Some(self.session()),
            json!({"runId":run,(Self::NAME):self}),
        )
    }
}

impl Prompt for PendingApproval {
    const TABLE: &'static str = "approvals";
    const KEY: &'static str = "permission_id";
    const NAME: &'static str = "approval";
    fn session(&self) -> &str {
        &self.session_id
    }
    fn id(&self) -> &str {
        &self.perm_id
    }
    fn created_at(&self) -> chrono::DateTime<Utc> {
        self.created_at
    }
    fn pending(&self) -> bool {
        self.status == ApprovalStatus::Pending && self.resolved_at.is_none()
    }
    fn expire(&mut self) {
        self.status = ApprovalStatus::ResolvedTerminal;
        self.resolved_at = Some(Utc::now());
    }
    fn outcome(&self) -> Outcome {
        match self.status {
            ApprovalStatus::Approved => Outcome::UserAllowed,
            ApprovalStatus::Denied => Outcome::UserRefused,
            _ => Outcome::Terminal,
        }
    }
}

impl Prompt for PendingQuestion {
    const TABLE: &'static str = "questions";
    const KEY: &'static str = "ask_id";
    const NAME: &'static str = "question";
    fn session(&self) -> &str {
        &self.session_id
    }
    fn id(&self) -> &str {
        &self.ask_id
    }
    fn created_at(&self) -> chrono::DateTime<Utc> {
        self.created_at
    }
    fn pending(&self) -> bool {
        self.status == QuestionStatus::Pending
            && self.resolved_at.is_none()
            && self.answers.is_none()
    }
    fn expire(&mut self) {
        self.status = QuestionStatus::ResolvedTerminal;
        self.resolved_at = Some(Utc::now());
    }
    fn outcome(&self) -> Outcome {
        match self.status {
            QuestionStatus::Submitted => Outcome::UserAnswered,
            QuestionStatus::Cancelled => Outcome::UserRefused,
            _ => Outcome::Terminal,
        }
    }
}

fn create<P: Prompt>(store: &Store, run: &str, item: &P) -> Result<bool> {
    store.write(|tx| insert(tx, run, item))
}

pub(crate) fn insert<P: Prompt>(tx: &Transaction<'_>, run: &str, item: &P) -> Result<bool> {
    if run.is_empty() || item.id().is_empty() || !item.pending() {
        return Err(Error::Invalid("pending prompt"));
    }
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=? AND run_id=? AND active=1)",
        [item.session(), run],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(Error::Conflict("inactive run"));
    }
    let changed = tx.execute(
            &format!(
                "INSERT INTO {}(session_id,run_id,{},status,data_json) VALUES(?,?,?,'pending',?) ON CONFLICT DO NOTHING",
                P::TABLE,
                P::KEY
            ),
            params![item.session(), run, item.id(), serde_json::to_string(item)?],
        )?;
    if changed > 0 {
        request(tx, run, item)?;
    }
    Ok(changed > 0)
}

/// Asks the user, unless another agent is to look at it first.
fn request<P: Prompt>(tx: &Transaction<'_>, run: &str, item: &P) -> Result<()> {
    if referrals::is_held(tx, [item.session(), run, item.id()])? {
        return Ok(());
    }
    item.emit(tx, run, "requested")
}

pub(crate) fn get<P: Prompt>(
    tx: &Transaction<'_>,
    key: [&str; 3],
) -> Result<Option<(PromptState, P)>> {
    let row = tx
        .query_row(
            &format!(
                "SELECT status,data_json FROM {} WHERE session_id=? AND run_id=? AND {}=?",
                P::TABLE,
                P::KEY
            ),
            key,
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((state, data)) = row else {
        return Ok(None);
    };
    let state = match state.as_str() {
        "pending" => PromptState::Pending,
        "applying" => PromptState::Applying,
        "resolved" => PromptState::Resolved,
        "expired" => PromptState::Expired,
        _ => return Err(Error::Invalid("prompt state")),
    };
    Ok(Some((state, serde_json::from_str(&data)?)))
}

/// Look up the authoritative prompt state from `approvals`/`questions` for a
/// timeline card so timeline reads always reflect resolved/expired state
/// without dual-writing `timeline_items`.
pub(crate) fn latest_for_timeline<P: Prompt>(
    tx: &Transaction<'_>,
    session_id: &str,
    prompt_id: &str,
    stored_created_at: chrono::DateTime<Utc>,
) -> Result<Option<P>> {
    let mut stmt = tx.prepare_cached(&format!(
        "SELECT status, data_json FROM {} WHERE session_id=?1 AND {}=?2 ORDER BY rowid DESC",
        P::TABLE,
        P::KEY
    ))?;
    let mut rows = stmt.query([session_id, prompt_id])?;
    let mut latest: Option<P> = None;
    while let Some(row) = rows.next()? {
        let state: String = row.get(0)?;
        let data: String = row.get(1)?;
        let mut prompt: P = serde_json::from_str(&data)?;
        if state == "expired" && prompt.pending() {
            prompt.expire();
        }
        if prompt.created_at() == stored_created_at {
            return Ok(Some(prompt));
        }
        if latest.is_none() {
            latest = Some(prompt);
        }
    }
    Ok(latest)
}

fn claim<P: Prompt>(store: &Store, key: [&str; 3]) -> Result<P> {
    store.write(|tx| {
        let changed = tx.execute(
            &format!(
                "UPDATE {} SET status='applying' WHERE session_id=?1 AND run_id=?2 AND {}=?3
                      AND status='pending' AND EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND run_id=?2 AND active=1)",
                P::TABLE,
                P::KEY
            ),
            key,
        )?;
        if changed != 1 {
            return Err(Error::Conflict("prompt not pending"));
        }
        let (_, item) = get::<P>(tx, key)?.ok_or(Error::NotFound)?;
        item.emit(tx, key[1], "applying")?;
        Ok(item)
    })
}

/// Tells about a request that was held back until now.
pub(crate) fn announce<P: Prompt>(
    tx: &Transaction<'_>,
    key: [&str; 3],
    change: impl FnOnce(&mut P),
) -> Result<()> {
    revise(tx, key, change)?.emit(tx, key[1], "requested")
}

pub(crate) fn revise<P: Prompt>(
    tx: &Transaction<'_>,
    key: [&str; 3],
    change: impl FnOnce(&mut P),
) -> Result<P> {
    let (_, mut item) = get::<P>(tx, key)?.ok_or(Error::NotFound)?;
    change(&mut item);
    tx.execute(
        &format!(
            "UPDATE {} SET data_json=? WHERE session_id=? AND run_id=? AND {}=?",
            P::TABLE,
            P::KEY
        ),
        params![serde_json::to_string(&item)?, key[0], key[1], key[2]],
    )?;
    Ok(item)
}

/// Nothing was done about it after all, so it can be answered again.
fn release<P: Prompt>(store: &Store, key: [&str; 3]) -> Result<()> {
    store.write(|tx| {
        let changed = tx.execute(
            &format!(
                "UPDATE {} SET status='pending' WHERE session_id=? AND run_id=? AND {}=? AND status='applying'",
                P::TABLE,
                P::KEY
            ),
            key,
        )?;
        if changed != 1 {
            return Err(Error::Conflict("prompt not applying"));
        }
        let (_, item) = get::<P>(tx, key)?.ok_or(Error::NotFound)?;
        request(tx, key[1], &item)
    })
}

fn resolve<P: Prompt>(store: &Store, key: [&str; 3], apply: impl FnOnce(&mut P)) -> Result<()> {
    resolve_by(store, key, None, apply)
}

/// `lead`: what the agent that gave the task has done, in its words, if it was not the user.
fn resolve_by<P: Prompt>(
    store: &Store,
    key: [&str; 3],
    lead: Option<(Outcome, &str)>,
    apply: impl FnOnce(&mut P),
) -> Result<()> {
    store.write(|tx| {
        let (_, mut item) = get::<P>(tx, key)?.ok_or(Error::NotFound)?;
        apply(&mut item);
        let changed = tx.execute(
            &format!(
                "UPDATE {} SET status='resolved',data_json=? WHERE session_id=? AND run_id=? AND {}=? AND status='applying'",
                P::TABLE,
                P::KEY
            ),
            params![serde_json::to_string(&item)?, key[0], key[1], key[2]],
        )?;
        if changed != 1 {
            return Err(Error::Conflict("prompt not applying"));
        }
        let (outcome, words) = lead.unwrap_or((item.outcome(), ""));
        referrals::settled(tx, key, outcome, words)?;
        item.emit(tx, key[1], "resolved")
    })
}

fn expire_items<P: Prompt>(
    tx: &Transaction<'_>,
    session: &str,
    run: &str,
    only: Option<&str>,
    keep: &[String],
) -> Result<usize> {
    let mut stmt = tx.prepare(&format!(
        "SELECT data_json FROM {} WHERE session_id=? AND run_id=?
         AND status IN ('pending','applying') AND (?3 IS NULL OR status=?3)",
        P::TABLE
    ))?;
    let mut items = stmt
        .query(params![session, run, only])?
        .and_then(|r| Ok(serde_json::from_str::<P>(&r.get::<_, String>(0)?)?))
        .collect::<Result<Vec<_>>>()?;
    items.retain(|item| !keep.iter().any(|id| id == item.id()));
    let n = items.len();
    for mut item in items {
        item.expire();
        tx.execute(
            &format!("UPDATE {} SET status='expired',data_json=? WHERE session_id=? AND run_id=? AND {}=?", P::TABLE, P::KEY),
            params![serde_json::to_string(&item)?, session, run, item.id()],
        )?;
        referrals::settled(tx, [session, run, item.id()], item.outcome(), "")?;
        item.emit(tx, run, "resolved")?;
    }
    Ok(n)
}

pub(crate) fn expire(tx: &Transaction<'_>, session: &str, run: &str) -> Result<usize> {
    Ok(
        expire_items::<PendingApproval>(tx, session, run, None, &[])?
            + expire_items::<PendingQuestion>(tx, session, run, None, &[])?,
    )
}

/// Called only after the daemon takes exclusive control. A previous
/// writer may have sent bytes. Never retry or disturb unclaimed prompts.
pub(crate) fn recover_claims(tx: &Transaction<'_>) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT session_id,run_id FROM approvals WHERE status='applying'
         UNION SELECT session_id,run_id FROM questions WHERE status='applying'",
    )?;
    let runs = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (session, run) in runs {
        expire_items::<PendingApproval>(tx, &session, &run, Some("applying"), &[])?;
        expire_items::<PendingQuestion>(tx, &session, &run, Some("applying"), &[])?;
    }
    Ok(())
}

/// On a same-run hook only retire requests that no writer has claimed, except those to `keep`.
/// A run replacement or close uses expire() to invalidate both states.
pub(crate) fn expire_pending(
    tx: &Transaction<'_>,
    session: &str,
    run: &str,
    keep: &[String],
) -> Result<()> {
    expire_items::<PendingApproval>(tx, session, run, Some("pending"), keep)?;
    expire_items::<PendingQuestion>(tx, session, run, Some("pending"), keep)?;
    Ok(())
}

/// One request has ended, while others may still be open.
pub(crate) fn expire_one(tx: &Transaction<'_>, key: [&str; 3]) -> Result<()> {
    fn one<P: Prompt>(tx: &Transaction<'_>, key: [&str; 3]) -> Result<()> {
        let Some((PromptState::Pending, mut item)) = get::<P>(tx, key)? else {
            return Ok(());
        };
        item.expire();
        tx.execute(
            &format!("UPDATE {} SET status='expired',data_json=?4 WHERE session_id=?1 AND run_id=?2 AND {}=?3", P::TABLE, P::KEY),
            params![key[0], key[1], key[2], serde_json::to_string(&item)?],
        )?;
        referrals::settled(tx, key, item.outcome(), "")?;
        item.emit(tx, key[1], "resolved")
    }
    one::<PendingApproval>(tx, key)?;
    one::<PendingQuestion>(tx, key)
}

#[derive(Clone)]
pub struct ApprovalService(Store);
impl ApprovalService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    pub fn create(&self, run: &str, approval: &PendingApproval) -> Result<bool> {
        create(&self.0, run, approval)
    }
    pub fn get(
        &self,
        session: &str,
        run: &str,
        permission: &str,
    ) -> Result<Option<(PromptState, PendingApproval)>> {
        self.0.read(|tx| get(tx, [session, run, permission]))
    }
    pub fn has_recent_pending(&self, session: &str, run: &str, max_age_secs: i64) -> Result<bool> {
        let cutoff = Utc::now().timestamp().saturating_sub(max_age_secs);
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT data_json FROM approvals
                 WHERE session_id=?1 AND run_id=?2 AND status='pending'",
            )?;
            let rows = stmt
                .query_map([session, run], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for raw in rows {
                if let Ok(item) = serde_json::from_str::<PendingApproval>(&raw)
                    && item.created_at.timestamp() >= cutoff
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }
    pub fn claim(&self, session: &str, run: &str, permission: &str) -> Result<PendingApproval> {
        claim(&self.0, [session, run, permission])
    }
    pub fn release(&self, session: &str, run: &str, permission: &str) -> Result<()> {
        release::<PendingApproval>(&self.0, [session, run, permission])
    }
    pub fn resolve(
        &self,
        session: &str,
        run: &str,
        permission: &str,
        decision: ApprovalStatus,
    ) -> Result<()> {
        if decision == ApprovalStatus::Pending {
            return Err(Error::Invalid("approval decision"));
        }
        resolve(
            &self.0,
            [session, run, permission],
            |item: &mut PendingApproval| {
                item.status = decision;
                item.resolved_at = Some(Utc::now());
            },
        )
    }
    /// The agent that gave the task has refused it. `title` says so on the card.
    pub fn refused_by_lead(&self, key: [&str; 3], title: &str, reason: &str) -> Result<()> {
        let lead = Some((Outcome::LeadRefused, reason));
        resolve_by(&self.0, key, lead, |item: &mut PendingApproval| {
            item.status = ApprovalStatus::Denied;
            item.resolved_at = Some(Utc::now());
            item.summary = format!("{} · {title}", item.summary);
        })
    }
}

#[derive(Clone)]
pub struct QuestionService(Store);
impl QuestionService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    pub fn create(&self, run: &str, question: &PendingQuestion) -> Result<bool> {
        create(&self.0, run, question)
    }
    pub fn get(
        &self,
        session: &str,
        run: &str,
        ask: &str,
    ) -> Result<Option<(PromptState, PendingQuestion)>> {
        self.0.read(|tx| get(tx, [session, run, ask]))
    }
    pub fn claim(&self, session: &str, run: &str, ask: &str) -> Result<PendingQuestion> {
        claim(&self.0, [session, run, ask])
    }
    pub fn release(&self, session: &str, run: &str, ask: &str) -> Result<()> {
        release::<PendingQuestion>(&self.0, [session, run, ask])
    }
    pub fn cancel(&self, session: &str, run: &str, ask: &str) -> Result<()> {
        resolve(
            &self.0,
            [session, run, ask],
            |item: &mut PendingQuestion| {
                item.status = QuestionStatus::Cancelled;
                item.resolved_at = Some(Utc::now());
            },
        )
    }
    pub fn has_pending(&self, session: &str, run: &str) -> Result<bool> {
        self.0.read(|tx| {
            let sql = "SELECT EXISTS(SELECT 1 FROM questions WHERE session_id=? AND run_id=? AND status='pending')";
            Ok(tx.query_row(sql, [session, run], |r| r.get(0))?)
        })
    }
    /// An answer from elsewhere came too late.
    pub fn lost(&self, session: &str, run: &str, ask: &str) -> Result<()> {
        resolve(&self.0, [session, run, ask], PendingQuestion::expire)
    }
    /// The user has answered it in the terminal.
    pub fn answered_in_terminal(
        &self,
        key: [&str; 3],
        answers: impl FnOnce(&PendingQuestion) -> QuestionAnswers,
    ) -> Result<()> {
        self.0.write(|tx| {
            let Some((state, mut item)) = get::<PendingQuestion>(tx, key)? else {
                return Ok(());
            };
            let is_unknown =
                item.status == QuestionStatus::ResolvedTerminal && item.answers.is_none();
            if state != PromptState::Pending && !is_unknown {
                return Ok(());
            }
            item.answers = Some(answers(&item)).filter(|a| !a.is_empty());
            item.expire();
            referrals::settled(tx, key, item.outcome(), "")?;
            tx.execute(
                "UPDATE questions SET status='expired',data_json=?4 WHERE session_id=?1 AND run_id=?2 AND ask_id=?3",
                params![key[0], key[1], key[2], serde_json::to_string(&item)?],
            )?;
            item.emit(tx, key[1], "resolved")
        })
    }
    /// The agent that gave the task has answered it. `title` says so on the card.
    pub fn answered_by_lead(
        &self,
        key: [&str; 3],
        title: &str,
        answers: QuestionAnswers,
        words: &str,
    ) -> Result<()> {
        let lead = Some((Outcome::LeadAnswered, words));
        resolve_by(&self.0, key, lead, |item: &mut PendingQuestion| {
            item.status = QuestionStatus::Submitted;
            item.answers = Some(answers);
            item.resolved_at = Some(Utc::now());
            item.title = format!("{} · {title}", item.title);
        })
    }
    pub fn answer(
        &self,
        session: &str,
        run: &str,
        ask: &str,
        answers: QuestionAnswers,
    ) -> Result<()> {
        resolve(
            &self.0,
            [session, run, ask],
            |item: &mut PendingQuestion| {
                item.status = QuestionStatus::Submitted;
                item.answers = Some(answers);
                item.resolved_at = Some(Utc::now());
            },
        )
    }
}
