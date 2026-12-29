//! What the first message in the queue of the user waits for. This is only true
//! as long as this daemon runs, so it is kept in memory: a temporary table, which
//! every transaction can read, and nothing of it in the stored session.
use super::DispatchService;
use crate::Result;
use axon_proto::{
    address::PaneKey,
    v1::{AgentSession, WaitsFor},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;

pub(crate) fn prepare(conn: &Connection) -> Result<()> {
    conn.execute_batch("CREATE TEMP TABLE waits(item INTEGER PRIMARY KEY, reason TEXT NOT NULL);")?;
    Ok(())
}

fn reason(tx: &Transaction<'_>, item: i64) -> Result<Option<WaitsFor>> {
    let found = tx
        .prepare_cached("SELECT reason FROM temp.waits WHERE item=?")?
        .query_row([item], |r| r.get::<_, String>(0))
        .optional()?;
    Ok(found
        .map(|r| serde_json::from_value(json!(r)))
        .transpose()?)
}

/// For whoever is told of this session.
pub(crate) fn fill(tx: &Transaction<'_>, session: &mut AgentSession) -> Result<()> {
    let mut items = session.queue.iter_mut();
    if let Some(first) = items.next() {
        first.waits_for = match first.id.parse() {
            // Whatever else there is, the user holds it back.
            Ok(_) if session.queue_paused => Some(WaitsFor::Other),
            Ok(id) => reason(tx, id)?,
            Err(_) => None,
        };
    }
    items.for_each(|item| item.waits_for = None);
    Ok(())
}

/// The session as the database keeps it.
pub(crate) fn to_store(session: &AgentSession) -> Result<String> {
    if session.queue.iter().all(|item| item.waits_for.is_none()) {
        return Ok(serde_json::to_string(session)?);
    }
    let mut session = session.clone();
    for item in &mut session.queue {
        item.waits_for = None;
    }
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
            let is_known = self::reason(tx, item.0)? == Some(reason);
            Ok(Some(((item.0, item.1, shown), is_paused, is_known)))
        };
        match self.0.read(look)? {
            None => return Ok(None),
            Some((item, _, true)) => return Ok(Some(item)),
            Some(_) => {}
        }
        self.0.write(|tx| {
            let Some((item, is_paused, is_known)) = look(tx)? else {
                return Ok(None);
            };
            if is_known {
                return Ok(Some(item));
            }
            tx.execute(
                "DELETE FROM temp.waits WHERE item NOT IN
                 (SELECT id FROM delivery_queue WHERE status='queued' AND pane_key<>?)",
                [&pane],
            )?;
            let text = json!(reason);
            tx.execute(
                "INSERT INTO temp.waits VALUES(?,?)",
                params![item.0, text.as_str()],
            )?;
            if !is_paused {
                crate::session::tell_active(tx, &pane)?;
            }
            Ok(Some(item))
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
    session.queue[0].waits_for = Some(WaitsFor::Draft);
    assert!(
        serde_json::to_string(&session)
            .unwrap()
            .contains("waitsFor")
    );
    assert_eq!(to_store(&session).unwrap(), stored);
}
