//! Agy ends its turn to wait for its subagents, and goes on by itself. The session is stored as what
//! it is, idle, so that messages reach the agent at once. But clients are told that it runs.
use axon_proto::v1::{AgentSession, BackgroundTaskKind, BackgroundTaskStatus, SessionStatus};
use rusqlite::{OptionalExtension, Transaction};

use crate::Result;

pub fn is_working(session: &AgentSession) -> bool {
    let mut tasks = session.background_tasks.iter();
    tasks.any(|t| {
        t.kind == BackgroundTaskKind::Subagent && t.status == BackgroundTaskStatus::Running
    })
}

/// Whether clients are told that this one runs, though its own turn is over.
pub(crate) fn told_as_running(tx: &Transaction<'_>, session: &AgentSession) -> Result<bool> {
    if session.status != SessionStatus::Idle || !is_working(session) {
        return Ok(false);
    }
    let is_put_off = tx
        .prepare_cached(
            "SELECT 1 FROM sessions WHERE id=? AND active=1 AND deferred_done_at IS NOT NULL",
        )?
        .query_row([&session.id], |_| Ok(()))
        .optional()?;
    Ok(is_put_off.is_some())
}
