use super::*;
use crate::ReadStateService;

#[test]
fn wal_pragmas_migration_owner_and_epoch_survive_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("private/state.db");
    let db = Store::open(&file, "node")?;
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(file.metadata()?.permissions().mode() & 0o077, 0);
    db.read(|tx| {
        let mode: String = tx.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        assert_eq!(mode, "wal");
        for (name, n) in [
            ("user_version", 2),
            ("foreign_keys", 1),
            ("busy_timeout", 5000),
            ("synchronous", 1),
        ] {
            assert_eq!(
                tx.query_row(&format!("PRAGMA {name}"), [], |r| r.get::<_, i32>(0))?,
                n
            );
        }
        Ok(())
    })?;
    let key = "node:p".parse()?;
    ReadStateService::new(db.clone()).mark_done(&key)?;
    let cursor = db.cursor()?;
    drop(db);
    assert!(matches!(
        Store::open(&file, "other"),
        Err(Error::Conflict(_))
    ));
    let db = Store::open(&file, "node")?;
    assert_eq!(db.cursor()?, cursor);
    let rebuilt = db.rebuild_log()?;
    assert_eq!(
        rebuilt,
        HostCursor {
            log_epoch: cursor.log_epoch + 1,
            seq: 0
        }
    );
    assert!(
        db.events_since("node", cursor.log_epoch, 0, 10)?
            .resync_required
    );
    assert_eq!(db.snapshot()?.pane_meta[0].done_rev, 1);
    ReadStateService::new(db.clone()).mark_read(&key, 1)?;
    assert_eq!(db.cursor()?.seq, 1);
    db.write(|tx| Ok(tx.pragma_update(None, "user_version", 999)?))?;
    drop(db);
    assert!(matches!(
        Store::open(&file, "node"),
        Err(Error::Conflict(_))
    ));
    Ok(())
}

#[test]
fn retained_pages_and_zero_resync_boundary() -> Result<()> {
    let db = Store::open(":memory:", "node")?;
    let epoch = db.cursor()?.log_epoch;
    let page = |after, limit| db.events_since("node", epoch, after, limit);
    assert_eq!(page(0, 0)?, EventsResponse::default());
    assert!(page(1, 0)?.resync_required);
    assert!(matches!(
        db.events_since("peer", epoch, 0, 1),
        Err(Error::Forbidden)
    ));
    db.write(|tx| {
        for n in 1..=1005 {
            emit(tx, "test", json!({"n":n}))?;
        }
        Ok(())
    })?;
    assert_eq!(page(0, 0)?.events.len(), 200);
    let first = page(0, 1006)?;
    assert_eq!(first.events.len(), 1000);
    assert!(first.has_more);
    assert!(
        first
            .events
            .iter()
            .enumerate()
            .all(|(i, e)| e.seq == i as i64 + 1 && e.payload["n"] == e.seq)
    );
    let mut last = page(1000, 5)?;
    assert_eq!(last.events.len(), 5);
    assert!(!last.has_more);
    assert_eq!(db.prune_events(5)?, 1000);
    for invalid in [page(-1, 10), db.v1_events_since(-1, 10)] {
        assert!(matches!(invalid, Err(Error::Invalid("negative after_seq"))));
    }
    let restart = db.v1_events_since(0, 10)?;
    assert!(db.v1_events_since(999, 10)?.resync_required);
    last.min_retained_seq = 1001;
    assert_eq!(restart, last);
    assert_eq!(page(1000, 10)?, restart);
    assert_eq!(page(1001, 10)?.events.len(), 4);
    assert!(page(1005, 1)?.events.is_empty());
    for after in [0, 999, 1006] {
        let stale = page(after, 10)?;
        assert!(stale.resync_required && stale.events.is_empty() && !stale.has_more);
        let transient = resync_event(after, &stale);
        assert_eq!(transient.seq, 0);
        assert_eq!(
            transient.payload,
            json!({"afterSeq":after,"minRetainedSeq":1001,"latestSeq":1005})
        );
    }
    assert_eq!(db.cursor()?.seq, 1005);
    Ok(())
}

#[test]
fn event_error_rolls_back_business_write_and_watermark() -> Result<()> {
    let db = Store::open(":memory:", "node")?;
    let svc = ReadStateService::new(db.clone());
    let key = "node:p".parse()?;
    db.write(|tx|Ok(tx.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'injected'); END;")?))?;
    assert!(svc.mark_done(&key).is_err());
    let snap = db.snapshot()?;
    assert!(snap.pane_meta.is_empty());
    assert_eq!(snap.cursor.seq, 0);
    db.write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail")?))?;
    svc.mark_done(&key)?;
    let snap = db.snapshot()?;
    assert_eq!(snap.pane_meta[0].done_rev, 1);
    assert_eq!(snap.cursor.seq, 1);
    svc.mark_done(&key)?;
    let page = db.events_since("node", snap.cursor.log_epoch, snap.cursor.seq, 5)?;
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].event_type, "pane.done");
    assert_eq!(page.events[0].payload["doneRev"], 2);
    Ok(())
}

#[test]
fn offline_cache_is_incomplete_and_preserves_last_watermark() -> Result<()> {
    let db = Store::open(":memory:", "node")?;
    let mut health = PeerHealth {
        node_id: "other".into(),
        online: true,
        rtt_ms: 10,
        boot_id: "b".into(),
        version: "1".into(),
        updated_at: Utc::now(),
        error: String::new(),
    };
    let cursor = HostCursor {
        log_epoch: 7,
        seq: 18,
    };
    db.cache_peer(&health, Some((9, cursor)))?;
    db.cache_peer(
        &health,
        Some((
            10,
            HostCursor {
                log_epoch: 7,
                seq: 17,
            },
        )),
    )?;
    assert_eq!(db.peers()?[0].latest_seq, 18);
    health.boot_id.clear();
    db.cache_peer(&health, Some((8, cursor)))?;
    assert_eq!(db.peers()?[0].snapshot_rev, 9);
    health.online = false;
    health.error = "timeout".into();
    db.cache_peer(&health, None)?;
    let host = db.peers()?.pop().unwrap();
    assert!(!host.online && !host.snapshot_complete);
    assert_eq!(host.boot_id, "b");
    assert_eq!(
        (host.snapshot_rev, host.log_epoch, host.latest_seq),
        (9, 7, 18)
    );
    let c = db.snapshot()?.cursor;
    assert_eq!(c.seq, 2);
    let event = db
        .events_since("node", c.log_epoch, 1, 1)?
        .events
        .pop()
        .unwrap();
    assert_eq!(event.event_type, "host.status");
    assert_eq!(event.payload, json!(host));
    Ok(())
}

#[test]
fn upgrade_preserves_retry_intent_pending_alert_and_cursor() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("state.db");
    {
        let old = Connection::open(&path)?;
        for sql in MIGRATIONS[0] {
            old.execute_batch(sql)?;
        }
        old.execute_batch(r###"
            PRAGMA user_version=1;
            INSERT INTO meta(singleton,owner_node_id,log_epoch) VALUES(1,'origin',7);
            INSERT INTO reply_outbox VALUES(17,'origin/task','s1',
                '{"kind":"report","sectionId":"s1","heading":"## Report","statusLine":"DONE: ok","body":"test"}',
                'origin:p','DONE: ok',3,150,'offline','pending_owner',100,130);
            INSERT INTO dispatches(dispatch_id,request_hash,request_json,target_pane_key,target_instance_id,
                sender_node_id,channel_id,delivery_mode,status,receipt_json,stall_timeout_sec,idle_grace_sec,
                created_at,delivered_at,updated_at)
                VALUES('d','hash','{"dispatchId":"d","target":"edge:t","senderNodeId":"origin","channelId":"origin/task","headline":"review"}',
                'edge:t','i','origin','origin/task','safe','delivered',
                '{"dispatchId":"d","status":"delivered","targetInstanceId":"i"}',300,30,100,120,130);
            INSERT INTO watchdog_dedup(dispatch_id,alert_kind,alert_json,attempts,created_at,push_seq)
                VALUES('d','processExited','{"dispatchId":"d","paneKey":"edge:t","kind":"processExited","tailLines":[],"timestamp":"2026-01-01T00:00:00Z"}',2,130,4);
        "###)?;
    }
    let db = Store::open(&path, "origin")?;
    assert_eq!(
        db.cursor()?,
        HostCursor {
            log_epoch: 7,
            seq: 0
        }
    );
    let pending = crate::OutboxService::new(db.clone()).due(150, 10)?;
    assert_eq!(pending.len(), 1);
    assert_eq!((pending[0].id, pending[0].attempts), (17, 3));
    assert_eq!(pending[0].notify, Some("origin:p".parse()?));
    let svc = crate::WatchdogService::new(db.clone());
    assert!(svc.active_dispatches()?.is_empty());
    assert_eq!(svc.pending()?[0].attempts, 2);
    assert_eq!(svc.alerts("d")?.len(), 1);
    assert_eq!(crate::DispatchService::new(db).delivered()?.len(), 1);
    Ok(())
}
