//! Gateway-local sequence numbers are allocated in the same transaction as
//! the peer checkpoint. Imported events never re-enter a peer event feed.
use crate::{
    Error, Result, Store,
    store::{append, gap},
};
use axon_proto::{
    address::validate_node_name, topology::TopologyDeltaEvent, v1::EventEnvelope, v2::HostCursor,
};
use rusqlite::{OptionalExtension, Transaction, params};

fn checkpoint(tx: &Transaction<'_>, node: &str) -> Result<Option<HostCursor>> {
    Ok(tx
        .query_row(
            "SELECT epoch,seq FROM projection_cursors WHERE node=?",
            [node],
            |row| {
                Ok(HostCursor {
                    log_epoch: row.get(0)?,
                    seq: row.get(1)?,
                })
            },
        )
        .optional()?)
}

fn revision(tx: &Transaction<'_>) -> Result<i64> {
    // Indexed lookup per type, independent of the size of the timeline.
    let mut latest = 0;
    let mut stmt = tx.prepare_cached(
        "SELECT coalesce(max(seq),0) FROM events WHERE origin_node IS NULL AND type=?",
    )?;
    for kind in [
        "pane.lifecycle",
        "pane.exited",
        "pane.sleep",
        "pane.layout",
        "session.renamed",
        "window.closed",
    ] {
        latest = latest.max(stmt.query_row([kind], |r| r.get::<_, i64>(0))?);
    }
    Ok(latest)
}

impl Store {
    pub fn topology_revision(&self) -> Result<i64> {
        self.read(revision)
    }

    /// Reject a stale process snapshot and retry after the next lifecycle
    /// change. A short-lived pane may exit entirely between snapshots, or
    /// while the gateway is restarting. Include committed exits too.
    ///
    /// `seen` is the last event that the panes contain. They must not undo what
    /// a later one has told, such as the end of a turn.
    pub fn publish_topology(
        &self,
        expected: i64,
        seen: i64,
        mut delta: TopologyDeltaEvent,
    ) -> Result<bool> {
        self.write(|tx| {
            if revision(tx)? != expected {
                return Ok(false);
            }
            let is_old = !delta.upserted_panes.is_empty()
                && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE seq>? AND origin_node IS NULL
                     AND type IN ('pane.state','pane.done','pane.read','pane.meta',
                                  'session.upsert','session.remove','window.renamed'))",
                    [seen],
                    |r| r.get(0),
                )?;
            if is_old {
                return Ok(false);
            }
            let mut stmt = tx.prepare(
                "SELECT payload_json ->> 'paneKey' FROM events
                 WHERE origin_node IS NULL AND type='pane.exited'
                   AND seq > (SELECT coalesce(max(seq),0) FROM events
                              WHERE origin_node IS NULL AND type='topology.delta')
                   AND NOT EXISTS (SELECT 1 FROM pane_instances
                                   WHERE pane_key=(payload_json ->> 'paneKey')
                                     AND lifecycle_state!='exited')
                 ORDER BY seq",
            )?;
            for row in stmt.query_map([], |row| row.get::<_, String>(0))? {
                let key = row?.parse()?;
                if !delta.removed_pane_keys.contains(&key) {
                    delta.removed_pane_keys.push(key);
                }
            }
            if !delta.upserted_panes.is_empty() || !delta.removed_pane_keys.is_empty() {
                crate::emit(tx, "topology.delta", serde_json::to_value(delta)?)?;
            }
            Ok(true)
        })
    }

    pub fn projected_cursor(&self, node: &str) -> Result<Option<HostCursor>> {
        self.read(|tx| checkpoint(tx, node))
    }

    pub fn project_peer(
        &self,
        node: &str,
        expected: Option<HostCursor>,
        next: HostCursor,
        events: &[EventEnvelope],
    ) -> Result<()> {
        self.commit_peer(node, expected, next, false, |tx, mut previous| {
            for e in events {
                if e.seq <= previous || e.seq > next.seq {
                    return Err(Error::Invalid("event order"));
                }
                previous = e.seq;
                import_event(tx, node, e)?;
            }
            Ok(())
        })
    }

    /// The snapshot stands for events that nobody will send any more, so the
    /// clients have to read the state again. A new epoch may still be empty,
    /// and rebooting need not advance the owner's sequence.
    /// After a power loss (`synchronous=NORMAL`), a peer may reboot on the same
    /// `log_epoch` with a slightly smaller `seq`; snapshot replacement resets
    /// the projection watermark downward so reused sequence numbers are never skipped.
    pub fn project_peer_snapshot(
        &self,
        node: &str,
        expected: Option<HostCursor>,
        next: HostCursor,
    ) -> Result<()> {
        self.commit_peer(node, expected, next, true, |tx, _| gap(tx, false))
    }

    fn commit_peer(
        &self,
        node: &str,
        expected: Option<HostCursor>,
        next: HostCursor,
        allow_seq_regression: bool,
        import: impl FnOnce(&Transaction<'_>, i64) -> Result<()>,
    ) -> Result<()> {
        validate_node_name(node)?;
        if node == self.owner() || next.log_epoch == 0 || next.seq < 0 {
            return Err(Error::Invalid("peer cursor"));
        }
        self.write_peer_import(|tx| {
            if checkpoint(tx, node)? != expected {
                return Err(Error::Conflict("stale projection"));
            }
            let previous = expected
                .filter(|c| c.log_epoch == next.log_epoch)
                .map_or(0, |c| c.seq);
            if (!allow_seq_regression && next.seq < previous)
                || expected.is_some_and(|c| c.log_epoch > next.log_epoch)
            {
                return Err(Error::Invalid("cursor regression"));
            }
            import(tx, previous)?;
            tx.execute(
                "INSERT INTO projection_cursors(node,epoch,seq) VALUES (?,?,?)
                 ON CONFLICT(node) DO UPDATE SET epoch=excluded.epoch,seq=excluded.seq",
                params![node, next.log_epoch, next.seq],
            )?;
            Ok(())
        })
    }
}

fn import_event(tx: &Transaction<'_>, node: &str, e: &EventEnvelope) -> Result<()> {
    append(
        tx,
        &e.event_type,
        e.session_id.as_deref(),
        e.payload.clone(),
        Some((node, e.ts.timestamp())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::broadcast::error::TryRecvError;

    #[test]
    fn owner_events_and_epoch_changes_wake_both_subscriptions() -> Result<()> {
        let db = Store::open(":memory:", "owner")?;
        let mut all = db.subscribe();
        let mut owner = db.subscribe_owner();
        // Rebuilding an empty log changes only the epoch.
        assert_eq!(db.rebuild_log()?.seq, 0);
        assert_eq!(all.try_recv(), Ok(()));
        assert_eq!(owner.try_recv(), Ok(()));
        db.append_event("pane.state", None, json!({"paneKey":"owner:q"}))?;
        assert_eq!(all.try_recv(), Ok(()));
        assert_eq!(owner.try_recv(), Ok(()));
        db.prune_events(1)?;
        assert_eq!(all.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(owner.try_recv(), Err(TryRecvError::Empty));
        Ok(())
    }

    #[test]
    fn exit_between_snapshots_is_published_once_and_stale_snapshot_retries() -> Result<()> {
        let db = Store::open(":memory:", "owner")?;
        let empty = || TopologyDeltaEvent {
            reason: "pane_closed".into(),
            upserted_panes: vec![],
            removed_pane_keys: vec![],
        };
        let stale = db.topology_revision()?;
        db.append_event("pane.exited", None, json!({"paneKey":"owner:p"}))?;
        assert!(!db.publish_topology(stale, i64::MAX, empty())?);
        let rev = db.topology_revision()?;
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        let events = db.events_after(0, 10)?.events;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].payload["removedPaneKeys"], json!(["owner:p"]));
        Ok(())
    }

    #[test]
    fn panes_that_were_read_before_a_turn_ended_are_not_published() -> Result<()> {
        let db = Store::open(":memory:", "owner")?;
        let pane = json!({
            "key":"owner:p","backend":"native","paneId":"p","session":"s","windowId":"w",
            "windowIndex":0,"windowName":"w","paneIndex":0,"windowPaneCount":1,"panePid":1,
            "paneTty":"","fgCommand":"","cwd":"","title":"","provider":"claude",
            "state":"running","unreadDone":false,"doneRev":0,"readThrough":0,"hookMsg":"",
            "displayName":"","dirName":"","summary":"","ctxPct":0,"modelId":"",
            "modelLabel":"","quotaText":"","quotaPct":0,"pinned":false,"attached":false,
        });
        let panes = || -> Result<TopologyDeltaEvent> {
            Ok(serde_json::from_value(json!({
                "upsertedPanes":[pane],"removedPaneKeys":[],"reason":"pane_closed"
            }))?)
        };
        let rev = db.topology_revision()?;
        let seen = db.cursor()?.seq;
        db.append_event("timeline.append", None, json!({}))?;
        assert!(db.publish_topology(rev, seen, panes()?)?);
        let seen = db.cursor()?.seq;
        db.append_event("pane.done", None, json!({"paneKey":"owner:p"}))?;
        assert!(!db.publish_topology(rev, seen, panes()?)?);
        assert!(db.publish_topology(rev, db.cursor()?.seq, panes()?)?);
        Ok(())
    }

    #[test]
    fn empty_epoch_and_reboot_can_publish_without_an_owner_event() -> Result<()> {
        let store = Store::open(":memory:", "gateway")?;
        let old = HostCursor {
            log_epoch: 1,
            seq: 10,
        };
        let new = HostCursor {
            log_epoch: 2,
            seq: 0,
        };
        let mut all = store.subscribe();
        let mut owner = store.subscribe_owner();
        store.project_peer("owner", None, old, &[])?;
        assert_eq!(all.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(owner.try_recv(), Err(TryRecvError::Empty));
        let client = store.cursor()?.seq;
        store.project_peer_snapshot("owner", Some(old), new)?;
        assert_eq!(all.try_recv(), Ok(()));
        assert_eq!(owner.try_recv(), Err(TryRecvError::Empty));
        assert!(
            store
                .project_peer_snapshot("owner", Some(old), new)
                .is_err()
        );
        assert_eq!(store.projected_cursor("owner")?, Some(new));
        assert!(store.events_after(client, 10)?.resync_required);
        let client = store.cursor()?.seq;
        assert!(!store.events_after(client, 10)?.resync_required);
        store.project_peer_snapshot("owner", Some(new), new)?;
        assert!(store.events_after(client, 10)?.resync_required);
        // Nothing of our own is missing.
        assert!(
            store
                .events_since("gateway", store.cursor()?.log_epoch, 0, 10)?
                .events
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn import_is_atomic_and_never_echoed_to_peers() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = tmp.path().join("gateway.db");
        let store = Store::open(&db, "gateway")?;
        let next = HostCursor {
            log_epoch: 3,
            seq: 8,
        };
        let read = EventEnvelope {
            seq: 7,
            ts: chrono::DateTime::UNIX_EPOCH,
            event_type: "pane.read".into(),
            session_id: Some("owner:s".into()),
            payload: json!({"paneKey":"owner:p"}),
        };
        let mut all = store.subscribe();
        let mut owner = store.subscribe_owner();
        // A bad second row rolls back both the first import and cursor.
        assert!(
            store
                .project_peer("owner", None, next, &[read.clone(), read.clone()])
                .is_err()
        );
        assert_eq!(store.projected_cursor("owner")?, None);
        assert_eq!(store.cursor()?.seq, 0);
        assert_eq!(all.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(owner.try_recv(), Err(TryRecvError::Empty));
        store.project_peer("owner", None, next, std::slice::from_ref(&read))?;
        assert_eq!(all.try_recv(), Ok(()));
        assert_eq!(owner.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(store.projected_cursor("owner")?, Some(next));
        assert!(
            store
                .project_peer("owner", None, next, std::slice::from_ref(&read))
                .is_err()
        );
        store.append_event("pane.state", None, json!({"paneKey":"gateway:q"}))?;
        let page = store.events_after(0, 10)?;
        assert_eq!(page.events.len(), 2);
        assert_eq!(page.events[0], EventEnvelope { seq: 1, ..read });
        let feed = store.events_since("gateway", store.cursor()?.log_epoch, 0, 10)?;
        assert_eq!(feed.events, page.events[1..]);
        assert!(!feed.has_more);
        // The position in the peer's log outlives a restart, the events do not.
        drop(store);
        let store = Store::open(&db, "gateway")?;
        assert_eq!(store.projected_cursor("owner")?, Some(next));
        assert!(store.events_after(1, 10)?.resync_required);
        Ok(())
    }

    #[test]
    fn pruning_events_neither_falsely_reports_nor_misses_pane_close() -> Result<()> {
        use crate::WorkspaceTreeService;
        use axon_proto::v2::{SHIM_PROTOCOL_VERSION, ShimHandshake};

        let db = Store::open(":memory:", "owner")?;
        let tree = WorkspaceTreeService::new(db.clone());
        let empty = || TopologyDeltaEvent {
            reason: "pane_closed".into(),
            upserted_panes: vec![],
            removed_pane_keys: vec![],
        };
        let t0 = 1_800_000_000_i64;
        let t_new = t0 + crate::EVENT_RETENTION_SECS + 3600;
        let set_all_ts = |ts: i64| -> Result<()> {
            db.write(|tx| {
                tx.execute("UPDATE events SET ts=?", [ts])?;
                Ok(())
            })
        };

        // 1. Live pane: pruning pane.lifecycle drops revision to 0, but publish_topology emits 0 deltas.
        tree.create_session("s1", "work")?;
        let live = tree.create_window("s1", "w1", "win", "live")?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "b1".into(),
            pane_id: "live".into(),
            instance_id: live.instance_id,
            child_pid: 100,
            child_start_time: 200,
            control_gen: 1,
            output_offset: 0,
        })?;
        assert!(db.topology_revision()? > 0);
        set_all_ts(t0)?;
        assert!(db.prune_events_before(t0 + 1)? > 0);
        assert_eq!(db.topology_revision()?, 0);
        let cursor = db.cursor()?.seq;
        assert!(db.publish_topology(0, i64::MAX, empty())?);
        assert!(db.events_after(cursor, 10)?.events.is_empty());

        // 2. Already-published exited pane: pruning both pane.exited and topology.delta does not re-emit.
        db.append_event("pane.exited", None, json!({"paneKey":"owner:old"}))?;
        let rev = db.topology_revision()?;
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        set_all_ts(t0)?;
        assert!(db.prune_events_before(t0 + 1)? >= 2);
        let cursor = db.cursor()?.seq;
        assert!(db.publish_topology(0, i64::MAX, empty())?);
        assert!(db.events_after(cursor, 10)?.events.is_empty());

        // 3. Earlier topology.delta pruned while newer unpublished pane.exited remains: never misses close.
        db.append_event(
            "topology.delta",
            None,
            serde_json::to_value(TopologyDeltaEvent {
                reason: "pane_closed".into(),
                upserted_panes: vec![],
                removed_pane_keys: vec!["owner:ancient".parse()?],
            })?,
        )?;
        set_all_ts(t0)?;
        db.append_event("pane.exited", None, json!({"paneKey":"owner:new"}))?;
        db.write(|tx| {
            tx.execute(
                "UPDATE events SET ts=? WHERE seq=(SELECT latest_seq FROM meta)",
                [t_new],
            )?;
            Ok(())
        })?;
        assert_eq!(db.prune_events_before(t0 + 3600)?, 1);
        let rev = db.topology_revision()?;
        let before_pub = db.cursor()?.seq;
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        let emitted = db.events_after(before_pub, 10)?.events;
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].event_type, "topology.delta");
        assert_eq!(emitted[0].payload["removedPaneKeys"], json!(["owner:new"]));
        let after_pub = db.cursor()?.seq;
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        assert!(db.events_after(after_pub, 10)?.events.is_empty());

        // 4. Reopened pane key with a live instance is never falsely reported closed.
        db.append_event("pane.exited", None, json!({"paneKey":"owner:live"}))?;
        let rev = db.topology_revision()?;
        let before_pub = db.cursor()?.seq;
        assert!(db.publish_topology(rev, i64::MAX, empty())?);
        assert!(db.events_after(before_pub, 10)?.events.is_empty());
        Ok(())
    }
}
