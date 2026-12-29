//! What the first message in the queue of the user waits for. This is only true
//! as long as this daemon runs, so it is kept in memory: a temporary table, which
//! every transaction can read, and nothing of it in the stored session.
use super::DispatchService;
use crate::Result;
use axon_proto::{
    address::PaneKey,
    v1::{AgentSession, QueuedPrompt, WaitsFor},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{from_value, json};

pub(crate) fn prepare(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TEMP TABLE waits(
        item INTEGER PRIMARY KEY, reason TEXT NOT NULL, takes_draft INTEGER NOT NULL);",
    )?;
    Ok(())
}

/// The reason, and whether the message would take along what is in the box.
fn noted(tx: &Transaction<'_>, item: i64) -> Result<Option<(WaitsFor, bool)>> {
    let found = tx
        .prepare_cached("SELECT reason, takes_draft FROM temp.waits WHERE item=?")?
        .query_row([item], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))
        .optional()?;
    Ok(found
        .map(|(reason, draft)| Ok::<_, serde_json::Error>((from_value(json!(reason))?, draft)))
        .transpose()?)
}

/// For whoever is told of this session.
pub(crate) fn fill(tx: &Transaction<'_>, session: &mut AgentSession) -> Result<()> {
    let mut items = session.queue.iter_mut();
    if let Some(first) = items.next() {
        let is_ours = first.id.parse();
        let noted = is_ours.as_ref().map_or(Ok(None), |id| noted(tx, *id))?;
        first.takes_draft = noted.is_some_and(|(_, draft)| draft);
        first.waits_for = match session.queue_paused && is_ours.is_ok() {
            // Whatever else there is, the user holds it back.
            true => Some(WaitsFor::Other),
            false => noted.map(|(reason, _)| reason),
        };
    }
    for item in items {
        // One that was refused for the text in the box.
        let noted = item.id.parse().map_or(Ok(None), |id| noted(tx, id))?;
        (item.waits_for, item.takes_draft) = (None, noted.is_some_and(|(_, draft)| draft));
    }
    Ok(())
}

fn forget(item: &mut QueuedPrompt) {
    (item.waits_for, item.takes_draft) = (None, false);
}

/// The session as the database keeps it.
pub(crate) fn to_store(session: &AgentSession) -> Result<String> {
    let is_told = |item: &QueuedPrompt| item.waits_for.is_some() || item.takes_draft;
    if !session.queue.iter().any(is_told) {
        return Ok(serde_json::to_string(session)?);
    }
    let mut session = session.clone();
    session.queue.iter_mut().for_each(forget);
    Ok(serde_json::to_string(&session)?)
}

impl DispatchService {
    /// Notes why the first message of the user in this pane waits, and tells it
    /// if that is new. Returns its number, when it was written, and
    /// the reason that clients see.
    pub fn note_wait(
        &self,
        target: &PaneKey,
        reason: WaitsFor,
        takes_draft: bool,
    ) -> Result<Option<(i64, i64, WaitsFor)>> {
        let pane = target.to_string();
        let look = |tx: &Transaction<'_>| -> Result<_> {
            let first = tx
                .prepare_cached(
                    "SELECT q.id, q.created_at, EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)
                     FROM delivery_queue q JOIN sessions s
                       ON s.active=1 AND s.pane_key=q.pane_key AND s.instance_id=q.instance_id
                     WHERE q.pane_key=?1 AND q.dispatch_id IS NULL AND q.status='queued'
                     ORDER BY q.position,q.id LIMIT 1",
                )?
                .query_row([&pane], |r| {
                    Ok(((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?), r.get::<_, bool>(2)?))
                })
                .optional()?;
            let Some((item, is_paused)) = first else {
                return Ok(None);
            };
            let shown = if is_paused { WaitsFor::Other } else { reason };
            let before = noted(tx, item.0)?;
            let is_known = before == Some((reason, takes_draft));
            // While it is paused, clients only see the rest.
            let is_news = !is_paused || before.is_some_and(|(_, draft)| draft) != takes_draft;
            Ok(Some(((item.0, item.1, shown), is_news, is_known)))
        };
        match self.0.read(look)? {
            None => return Ok(None),
            Some((item, _, true)) => return Ok(Some(item)),
            Some(_) => {}
        }
        self.0.write(|tx| {
            let Some((item, is_news, is_known)) = look(tx)? else {
                return Ok(None);
            };
            if is_known {
                return Ok(Some(item));
            }
            tx.execute(
                "DELETE FROM temp.waits WHERE item=? OR item NOT IN
                 (SELECT id FROM delivery_queue WHERE status='queued')",
                [item.0],
            )?;
            let text = json!(reason);
            tx.execute(
                "INSERT INTO temp.waits VALUES(?,?,?)",
                params![item.0, text.as_str(), takes_draft],
            )?;
            if is_news {
                crate::session::tell_active(tx, &pane)?;
            }
            Ok(Some(item))
        })
    }

    /// Notes that this message, wherever it is in the queue, would take along
    /// the text in the box.
    pub fn note_draft(&self, target: &PaneKey, item: i64) -> Result<()> {
        self.0.write(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO temp.waits
                 SELECT id, 'draft', 1 FROM delivery_queue WHERE id=? AND status='queued'",
                [item],
            )?;
            crate::session::tell_active(tx, &target.to_string())
        })
    }
}

#[test]
fn a_reason_is_not_stored() {
    let session = json!({
        "id": "a:1", "title": "", "shortTitle": "", "taskTitle": "", "provider": "codex",
        "machineId": "a", "branch": "", "paneId": "p", "paneCoord": "", "cwd": "/",
        "modelId": "", "modelLabel": "", "modelShort": "", "effort": "", "ctxPct": 0,
        "quotaText": "", "quotaPct": 0, "quotas": [], "status": "idle", "attached": false,
        "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
        "updatedAt": "2026-01-01T00:00:00Z", "queuePaused": false, "supportsSendNow": false,
        "queue": [{"id": "1", "text": "x", "createdAt": "2026-01-01T00:00:00Z"}]
    });
    let mut session: AgentSession = serde_json::from_value(session).unwrap();
    let stored = to_store(&session).unwrap();
    session.queue[0].takes_draft = true;
    assert_eq!(to_store(&session).unwrap(), stored);
    session.queue[0].waits_for = Some(WaitsFor::Draft);
    assert!(
        serde_json::to_string(&session)
            .unwrap()
            .contains("waitsFor")
    );
    assert_eq!(to_store(&session).unwrap(), stored);
}
