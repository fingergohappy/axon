//! Owner-side claim is committed before the caller sends any keystrokes.
//! An interrupted applying claim never reverts to pending on retry or restart.
use crate::{Error, Result, Store, store::emit_session};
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

/// This is the durable execution state. The SiliGo status carries the user's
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
    fn pending(&self) -> bool;
    fn expire(&mut self);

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
    fn pending(&self) -> bool {
        self.status == ApprovalStatus::Pending && self.resolved_at.is_none()
    }
    fn expire(&mut self) {
        self.status = ApprovalStatus::ResolvedTerminal;
        self.resolved_at = Some(Utc::now());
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
    fn pending(&self) -> bool {
        self.status == QuestionStatus::Pending
            && self.resolved_at.is_none()
            && self.answers.is_none()
    }
    fn expire(&mut self) {
        self.status = QuestionStatus::Cancelled;
        self.resolved_at = Some(Utc::now());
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
        item.emit(tx, run, "requested")?;
    }
    Ok(changed > 0)
}

fn get<P: Prompt>(tx: &Transaction<'_>, key: [&str; 3]) -> Result<Option<(PromptState, P)>> {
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

fn resolve<P: Prompt>(store: &Store, key: [&str; 3], apply: impl FnOnce(&mut P)) -> Result<()> {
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
        item.emit(tx, key[1], "resolved")
    })
}

fn expire_all<P: Prompt>(tx: &Transaction<'_>, session: &str, run: &str) -> Result<usize> {
    let mut stmt = tx.prepare(&format!("SELECT data_json FROM {} WHERE session_id=? AND run_id=? AND status IN ('pending','applying')", P::TABLE))?;
    let items = stmt
        .query([session, run])?
        .and_then(|r| Ok(serde_json::from_str::<P>(&r.get::<_, String>(0)?)?))
        .collect::<Result<Vec<_>>>()?;
    let n = items.len();
    for mut item in items {
        item.expire();
        tx.execute(
            &format!("UPDATE {} SET status='expired',data_json=? WHERE session_id=? AND run_id=? AND {}=?", P::TABLE, P::KEY),
            params![serde_json::to_string(&item)?, session, run, item.id()],
        )?;
        item.emit(tx, run, "resolved")?;
    }
    Ok(n)
}

pub(crate) fn expire(tx: &Transaction<'_>, session: &str, run: &str) -> Result<usize> {
    Ok(expire_all::<PendingApproval>(tx, session, run)?
        + expire_all::<PendingQuestion>(tx, session, run)?)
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
    pub fn claim(&self, session: &str, run: &str, permission: &str) -> Result<PendingApproval> {
        claim(&self.0, [session, run, permission])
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
