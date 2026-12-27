//! Durable reply intent. Retry the same section ID until the owner confirms
//! storage and takes responsibility for notification. A storage ACK alone
//! does not imply Watchdog's notification-delivered confirmation.
use axon_proto::{
    address::{ChannelId, PaneKey},
    v2::{ChannelAppendRequest, DispatchStatus},
};
use rusqlite::{OptionalExtension, params};
use serde_json::json;

use crate::{Error, Result, Store, channel::validate_report, emit};

pub(crate) const SCHEMA: &str = "
CREATE TABLE reply_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, channel_id TEXT NOT NULL, section_id TEXT NOT NULL,
    report_json TEXT NOT NULL, notify_pane_key TEXT NOT NULL, headline TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, next_retry_at INTEGER NOT NULL, last_error TEXT,
    status TEXT NOT NULL DEFAULT 'pending_owner' CHECK(status IN ('pending_owner','acked','failed')),
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE(channel_id,section_id)
) STRICT;
CREATE INDEX due_replies ON reply_outbox(status,next_retry_at,id);";

// Retain IDs, acknowledgement status and retry deadlines from version 1.
pub(crate) const OPTIONAL_NOTIFY: &str = "
ALTER TABLE reply_outbox RENAME TO reply_outbox_v1;
CREATE TABLE reply_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, channel_id TEXT NOT NULL, section_id TEXT NOT NULL,
    report_json TEXT NOT NULL, notify_pane_key TEXT, headline TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, next_retry_at INTEGER NOT NULL, last_error TEXT,
    status TEXT NOT NULL DEFAULT 'pending_owner' CHECK(status IN ('pending_owner','acked','failed')),
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE(channel_id,section_id)
) STRICT;
INSERT INTO reply_outbox SELECT * FROM reply_outbox_v1;
DROP TABLE reply_outbox_v1;
CREATE INDEX due_replies ON reply_outbox(status,next_retry_at,id);";

/// The reports are large, and the watchdog looks for the one of every open task
/// several times a second. A query has to use this very expression.
pub(crate) const BY_DISPATCH: &str = "CREATE INDEX IF NOT EXISTS reply_dispatch
    ON reply_outbox(json_extract(report_json,'$.dispatchId'),status);";

#[derive(Debug, Clone)]
pub struct PendingReply {
    pub id: i64,
    pub channel_id: ChannelId,
    pub report: ChannelAppendRequest,
    pub notify: Option<PaneKey>,
    pub headline: String,
    pub attempts: u32,
    pub next_retry_at: i64,
    pub last_error: Option<String>,
}

#[derive(Clone)]
pub struct OutboxService(Store);
impl OutboxService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Storage belongs to the channel owner. The optional notification goes
    /// to the authenticated sender pane, which may be on a third node.
    pub fn enqueue(
        &self,
        channel: &ChannelId,
        report: &ChannelAppendRequest,
        notify: Option<&PaneKey>,
        now: i64,
    ) -> Result<DispatchStatus> {
        let headline = validate_report(report)?;
        let raw = serde_json::to_string(report)?;
        self.0.write(|tx| {
            let key = channel.to_string();
            let target = notify.map(ToString::to_string);
            if tx.execute(
                "INSERT INTO reply_outbox(channel_id,section_id,report_json,notify_pane_key,headline,
                next_retry_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(channel_id,section_id) DO NOTHING",
                params![key, report.section_id, raw, target, headline, now, now, now],
            )? != 0
            {
                emit(tx, "reply.pending", json!({"id":tx.last_insert_rowid(),"channelId":channel,"sectionId":report.section_id}))?;
                return Ok(DispatchStatus::PendingOwner);
            }
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM reply_outbox WHERE channel_id=? AND section_id=?
                AND report_json=? AND notify_pane_key IS ?",
                    params![key, report.section_id, raw, target],
                    |r| r.get(0),
                )
                .optional()?;
            match status.as_deref() {
                Some("acked") => Ok(DispatchStatus::Delivered),
                Some("pending_owner") => Ok(DispatchStatus::PendingOwner),
                Some(_) => Err(Error::Conflict("reply permanently failed")),
                None => Err(Error::Conflict("section ID reused with different reply")),
            }
        })
    }

    pub fn due(&self, now: i64, limit: usize) -> Result<Vec<PendingReply>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT id,channel_id,report_json,notify_pane_key,headline,attempts,next_retry_at,last_error
                FROM reply_outbox WHERE status='pending_owner' AND next_retry_at<=? ORDER BY next_retry_at,id LIMIT ?",
            )?;
            stmt.query(params![now, limit])?
                .and_then(|r| -> Result<_> {
                    Ok(PendingReply {
                        id: r.get(0)?,
                        channel_id: r.get::<_, String>(1)?.parse()?,
                        report: serde_json::from_str(&r.get::<_, String>(2)?)?,
                        notify: r.get::<_, Option<String>>(3)?.map(|key|key.parse()).transpose()?,
                        headline: r.get(4)?,
                        attempts: r.get(5)?,
                        next_retry_at: r.get(6)?,
                        last_error: r.get(7)?,
                    })
                })
                .collect()
        })
    }

    /// Retry delays start at one second and cap at five minutes. A late
    /// failure cannot overwrite an ACK or charge the same attempt twice.
    pub fn retry(&self, item: &PendingReply, now: i64, error: &str) -> Result<()> {
        self.failure(item, now, error, false)
    }

    pub fn mark_failed(&self, item: &PendingReply, now: i64, error: &str) -> Result<()> {
        self.failure(item, now, error, true)
    }

    fn failure(&self, item: &PendingReply, now: i64, error: &str, permanent: bool) -> Result<()> {
        let next = now.saturating_add((1_i64 << item.attempts.min(9)).min(300));
        let status = if permanent { "failed" } else { "pending_owner" };
        self.0.write(|tx| {
            if tx.execute(
                "UPDATE reply_outbox SET status=?,attempts=attempts+1,last_error=?,next_retry_at=?,updated_at=?
                WHERE id=? AND attempts=? AND status='pending_owner'",
                params![status, error, next, now, item.id, item.attempts],
            )? == 0
            {
                return Err(Error::Conflict("stale retry"));
            }
            emit(
                tx,
                "reply.status",
                json!({
                    "id": item.id,
                    "channelId": item.channel_id,
                    "sectionId": item.report.section_id,
                    "dispatchId": item.report.dispatch_id,
                    "status": status,
                    "nextRetryAt": next,
                    "error": error,
                }),
            )
        })
    }

    pub fn mark_acked(&self, id: i64, now: i64) -> Result<()> {
        self.0.write(|tx| {
            if tx.execute("UPDATE reply_outbox SET status='acked',updated_at=?,last_error=NULL WHERE id=? AND status!='acked'", params![now, id])? != 0 {
                emit(tx, "reply.status", json!({"id":id,"status":"acked"}))?;
            } else if !tx.query_row("SELECT EXISTS(SELECT 1 FROM reply_outbox WHERE id=?)", [id], |r| r.get::<_, bool>(0))? {
                return Err(Error::NotFound);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_reply_is_durable_ordered_and_fenced_against_late_retries() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("state.db");
        let outbox = OutboxService::new(Store::open(&file, "worker")?);
        let channel = "sender/task".parse()?;
        let notify = "sender:p".parse()?;
        let mut report: ChannelAppendRequest = serde_json::from_value(json!({
            "dispatchId":"d1","round":2,"sectionId":"s1","kind":"report",
            "heading":"## 回报","body":"evidence","statusLine":"DONE: checked\n everything"
        }))?;
        assert_eq!(
            outbox.enqueue(&channel, &report, Some(&notify), 100)?,
            DispatchStatus::PendingOwner
        );
        outbox.enqueue(&channel, &report, Some(&notify), 101)?;
        drop(outbox);
        let db = Store::open(&file, "worker")?;
        let outbox = OutboxService::new(db.clone());
        let due = outbox.due(100, 20)?;
        assert_eq!(due.len(), 1);
        let item = &due[0];
        assert_eq!(item.notify.as_ref(), Some(&notify));
        assert_eq!(item.report, report);
        assert_eq!(item.headline, "DONE: checked everything");
        outbox.retry(item, 100, "offline")?;
        assert!(outbox.due(100, 2)?.is_empty());
        assert!(outbox.retry(item, 100, "stale").is_err());
        let second = outbox.due(101, 1)?.pop().unwrap();
        assert_eq!(second.last_error.as_deref(), Some("offline"));
        outbox.retry(&second, 101, "offline")?;
        assert!(outbox.due(102, 2)?.is_empty());
        let third = outbox.due(103, 1)?.pop().unwrap();
        assert_eq!(third.attempts, 2);
        outbox.mark_acked(item.id, 104)?;
        let cursor = db.cursor()?;
        outbox.mark_acked(item.id, 105)?;
        assert!(outbox.retry(&third, 106, "late timeout").is_err());
        assert_eq!(
            outbox.enqueue(&channel, &report, Some(&notify), 107)?,
            DispatchStatus::Delivered
        );
        assert_eq!(cursor, db.cursor()?);
        report.body.push('!');
        assert!(matches!(
            outbox.enqueue(&channel, &report, Some(&notify), 108),
            Err(Error::Conflict(_))
        ));
        assert!(outbox.due(i64::MAX, 100)?.is_empty());
        report.status_line = None;
        assert!(
            outbox
                .enqueue(&channel, &report, Some(&notify), 109)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn optional_notification_and_three_node_relay_keep_distinct_intents() -> Result<()> {
        let outbox = OutboxService::new(Store::open(":memory:", "worker")?);
        let channel = "owner/task".parse()?;
        let target = "sender:p".parse()?;
        let mut report: ChannelAppendRequest = serde_json::from_value(json!({
            "sectionId":"one","kind":"report","heading":"## Report","body":"evidence","statusLine":"DONE: checked"
        }))?;
        for _ in 0..2 {
            assert_eq!(
                outbox.enqueue(&channel, &report, None, 100)?,
                DispatchStatus::PendingOwner
            );
        }
        assert!(matches!(
            outbox.enqueue(&channel, &report, Some(&target), 100),
            Err(Error::Conflict(_))
        ));
        report.section_id = "two".into();
        for _ in 0..2 {
            outbox.enqueue(&channel, &report, Some(&target), 100)?;
        }
        assert!(matches!(
            outbox.enqueue(&channel, &report, None, 100),
            Err(Error::Conflict(_))
        ));
        let due = outbox.due(100, 10)?;
        assert_eq!(due.len(), 2);
        assert_eq!(due[0].notify, None);
        assert_eq!(due[1].channel_id, channel);
        assert_eq!(due[1].notify, Some(target));
        Ok(())
    }
}
