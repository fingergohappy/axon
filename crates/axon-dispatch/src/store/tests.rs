use super::*;
use crate::ReadStateService;

#[test]
fn wal_pragmas_migration_owner_and_epoch_survive_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("private/state.db");
    assert_eq!(Store::owner_of(&file)?, None);
    let db = Store::open(&file, "node")?;
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(file.metadata()?.permissions().mode() & 0o077, 0);
    db.read(|tx| {
        let mode: String = tx.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        assert_eq!(mode, "wal");
        for (name, n) in [
            ("user_version", 16),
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
    assert_eq!(Store::owner_of(&file)?.as_deref(), Some("node"));
    let error = Store::open(&file, "other").err().unwrap();
    assert!(matches!(error, Error::Renamed { .. }));
    assert!(error.to_string().contains(r#"node_id = "node""#), "{error}");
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
    let error = Store::open(&file, "node").err().unwrap();
    assert!(matches!(error, Error::Newer { found: 999, .. }));
    let error = error.to_string();
    assert!(error.contains("newer version of Axon") && error.contains("state.db"));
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
    assert!(!db.cache_peer(&health, Some((8, cursor)))?);
    assert_eq!(db.peers()?[0].snapshot_rev, 9);
    health.online = false;
    health.error = "timeout".into();
    health.version.clear();
    db.cache_peer(&health, None)?;
    assert_eq!(db.peer_versions()?["other"], "1");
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
    assert_eq!(event.payload, json!(HostStatusEvent::from(&host)));
    Ok(())
}

#[test]
fn heartbeats_update_cache_without_repeating_host_status() -> Result<()> {
    let db = Store::open(":memory:", "node")?;
    let mut health = PeerHealth {
        node_id: "other".into(),
        online: true,
        rtt_ms: 10,
        boot_id: "first".into(),
        version: "1".into(),
        updated_at: chrono::DateTime::UNIX_EPOCH,
        error: String::new(),
    };
    let mut cursor = HostCursor {
        log_epoch: 7,
        seq: 18,
    };
    db.cache_peer(&health, Some((9, cursor)))?;
    let mut wake = db.subscribe();
    db.cache_peer(&health, Some((9, cursor)))?;
    health.updated_at += chrono::Duration::seconds(15);
    health.rtt_ms = 42;
    health.version = "2".into();
    cursor.seq += 1;
    db.cache_peer(&health, Some((10, cursor)))?;
    let cached = db.peers()?.pop().unwrap();
    assert_eq!(cached.updated_at, health.updated_at);
    assert_eq!(
        (cached.rtt_ms, cached.snapshot_rev, cached.latest_seq),
        (42, 10, 19)
    );
    assert_eq!(db.cursor()?.seq, 1);
    assert!(wake.try_recv().is_err());

    health.boot_id = "second".into();
    assert!(db.cache_peer(&health, Some((10, cursor)))?);
    assert!(!db.cache_peer(&health, None)?);
    health.online = false;
    health.boot_id.clear();
    db.cache_peer(&health, None)?;
    health.error = "timeout".into();
    db.cache_peer(&health, None)?;
    health.updated_at += chrono::Duration::seconds(15);
    db.cache_peer(&health, None)?;

    let events = db.events_after(0, 10)?.events;
    assert_eq!(events.len(), 5);
    for (event, (online, complete, boot, error, rtt)) in events.into_iter().zip([
        (true, true, "first", "", 10),
        (true, true, "second", "", 42),
        (true, false, "second", "", 42),
        (false, false, "second", "", 42),
        (false, false, "second", "timeout", 42),
    ]) {
        assert_eq!(event.event_type, "host.status");
        let expected = HostStatusEvent {
            host_id: "other".into(),
            online,
            snapshot_complete: complete,
            boot_id: boot.into(),
            error: error.into(),
            rtt_ms: rtt,
        };
        assert_eq!(event.payload, json!(expected));
        assert_eq!(
            serde_json::from_value::<HostStatusEvent>(event.payload)?,
            expected
        );
    }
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

#[test]
fn migrate_v2_preserves_peer_watermark_local_events_and_meta() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.db");
    {
        let old = Connection::open(&path)?;
        for migration in &MIGRATIONS[..2] {
            for sql in *migration {
                old.execute_batch(sql)?;
            }
        }
        old.execute_batch(
            "
            PRAGMA user_version=2;
            INSERT INTO meta VALUES(1,'node',42,1);
            INSERT INTO events VALUES('node',42,1,100,'pane.done',NULL,'{}');
            INSERT INTO pane_meta(pane_key,done_rev,updated_at) VALUES('node:p',1,100);
            INSERT INTO peers_cache VALUES('other',1,20,'boot','1',1,2,3,4,'',100);
        ",
        )?;
    }
    let store = Store::open(&path, "node")?;
    assert_eq!(
        store.cursor()?,
        HostCursor {
            log_epoch: 42,
            seq: 1
        }
    );
    assert_eq!(store.snapshot()?.pane_meta[0].done_rev, 1);
    assert_eq!(store.peers()?[0].latest_seq, 4);
    // The old events are gone: who has not seen them reads the state again.
    assert!(store.events_since("node", 42, 0, 10)?.resync_required);
    store.read(|tx| {
        assert_eq!(
            tx.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))?,
            16
        );
        for table in [
            "persisted_agents",
            "push_dedup",
            "sessions",
            "timeline_items",
            "approvals",
            "questions",
            "devices",
            "media",
            "projection_cursors",
            "templates",
        ] {
            assert_eq!(
                tx.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                    .get::<_, usize>(0))?,
                0
            );
        }
        Ok(())
    })?;
    store.append_event("pane.read", None, json!({}))?;
    assert_eq!(store.cursor()?.seq, 2);
    Ok(())
}

#[test]
fn migrate_v8_to_v9_preserves_legacy_persisted_agents_with_empty_launch_defaults() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("legacy-v8.db");
    {
        let conn = Connection::open(&path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")?;
        for (idx, migration) in MIGRATIONS[..8].iter().enumerate() {
            for sql in *migration {
                conn.execute_batch(sql)?;
            }
            conn.pragma_update(None, "user_version", idx + 1)?;
        }
        conn.execute(
            "INSERT INTO meta(singleton,owner_node_id,log_epoch,latest_seq) VALUES(1,'node',7,0)",
            [],
        )?;
        conn.execute(
            "INSERT INTO persisted_agents(
                pane_key, instance_id, boot_id, session_id, session_name,
                window_id, window_name, window_index, split_tree_json,
                display_name, pinned, provider, native_session_id, cwd,
                pending_restore, updated_at, restored_at, restore_failed
             ) VALUES('node:p-old','i-old','boot-0','s1','work','w1','claude',0,
                      '{\"root\":{\"kind\":\"leaf\",\"paneId\":\"p-old\"},\"focusedPaneId\":\"p-old\"}',
                      'Lead',1,'claude','sess-legacy','/tmp',1,100,0,0)",
            [],
        )?;
    }

    let store = Store::open(&path, "node")?;
    let rows = crate::PersistService::new(store).list()?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pane_key.to_string(), "node:p-old");
    assert_eq!(rows[0].native_session_id, "sess-legacy");
    assert!(rows[0].launch_env.is_empty());
    assert!(rows[0].launch_args.is_empty());
    assert!(rows[0].restore_error.is_empty());
    Ok(())
}

/// The states of old sessions were read off the screen, so none is trusted.
#[test]
fn migrate_v9_to_v10_forgets_what_was_known_about_the_agents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("legacy-v9.db");
    let mut conn = Connection::open(&path)?;
    conn.execute_batch("PRAGMA journal_mode=WAL;")?;
    for migration in &MIGRATIONS[..9] {
        for sql in *migration {
            conn.execute_batch(sql)?;
        }
    }
    conn.pragma_update(None, "user_version", 9)?;
    conn.execute(
        "INSERT INTO meta(singleton,owner_node_id,log_epoch,latest_seq) VALUES(1,'node',7,0)",
        [],
    )?;
    // Fill whatever columns the table had then.
    let tx = conn.transaction()?;
    let columns: Vec<(String, String)> = tx
        .prepare("SELECT name, type FROM pragma_table_info('sessions') WHERE \"notnull\"=1 AND dflt_value IS NULL")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let names = columns.iter().map(|c| c.0.as_str()).collect::<Vec<_>>();
    let values = columns.iter().map(|(name, kind)| match kind.as_str() {
        "INTEGER" => "1",
        _ if name.ends_with("_json") => "'{}'",
        _ => "'x'",
    });
    let values = values.collect::<Vec<_>>().join(",");
    tx.execute(
        &format!("INSERT INTO sessions({}) VALUES({values})", names.join(",")),
        [],
    )?;
    tx.commit()?;
    drop(conn);

    let store = Store::open(&path, "node")?;
    let known: i64 =
        store.read(|tx| Ok(tx.query_row("SELECT state_known FROM sessions", [], |r| r.get(0))?))?;
    assert_eq!(known, 0);
    let drafts = crate::DraftService::new(store);
    assert_eq!(drafts.get("i-old")?, crate::InputDraft::default());
    Ok(())
}

/// Version 10 is in use already, so workers had to come after it.
#[test]
fn migrate_v10_to_v11_adds_the_tables_of_headless_workers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v10.db");
    let conn = Connection::open(&path)?;
    conn.execute_batch("PRAGMA journal_mode=WAL;")?;
    for sql in MIGRATIONS[..10].iter().copied().flatten() {
        conn.execute_batch(sql)?;
    }
    conn.pragma_update(None, "user_version", 10)?;
    conn.execute(
        "INSERT INTO meta(singleton,owner_node_id,log_epoch,latest_seq) VALUES(1,'node',7,0)",
        [],
    )?;
    drop(conn);
    let store = Store::open(&path, "node")?;
    assert!(crate::HeadlessService::new(store).list()?.is_empty());
    Ok(())
}

#[test]
fn events_after_requires_resync_for_lost_events_and_skips_rolled_back_wakeups() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut wake = store.subscribe();
    let result: Result<()> = store.write(|tx| {
        emit(tx, "bad", json!({}))?;
        Err(Error::Conflict("injected"))
    });
    assert!(result.is_err());
    assert!(wake.try_recv().is_err());
    assert_eq!(store.events_after(0, 1)?, EventsResponse::default());
    for i in 1..=5 {
        store.append_event("test", Some("s"), json!(i))?;
        assert!(wake.try_recv().is_ok());
        assert_eq!(store.cursor()?.seq, i);
    }
    assert!(store.events_after(0, 1)?.has_more);
    store.prune_events(3)?;
    for after in [0, 1, 6] {
        assert_eq!(
            store.events_after(after, 1)?,
            EventsResponse {
                min_retained_seq: 3,
                latest_seq: 5,
                resync_required: true,
                ..Default::default()
            }
        );
    }
    assert_eq!(store.events_after(2, 1)?.events[0].seq, 3);
    let page = store.events_after(3, 1)?;
    assert!(page.has_more && !page.resync_required);
    assert_eq!(page.events[0].seq, 4);
    assert_eq!(page.events[0].session_id.as_deref(), Some("s"));
    assert_eq!(store.events_after(4, 1)?.events[0].seq, 5);
    assert!(store.events_after(-1, 1).is_err());
    Ok(())
}

#[test]
fn prune_events_before_deletes_only_continuous_prefix_and_handles_out_of_order_peer_ts()
-> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let epoch = store.cursor()?.log_epoch;
    let t0 = 1_800_000_000_i64;
    let cutoff = t0 - EVENT_RETENTION_SECS;

    // seq 1, 2: old local events (< cutoff)
    // seq 3: recent local event (>= cutoff)
    // seq 4: late-arriving peer event with old timestamp (< cutoff)
    // seq 5: recent local event (>= cutoff)
    store.write(|tx| {
        for (seq, ts, origin) in [
            (1, cutoff - 3600, None),
            (2, cutoff - 1800, None),
            (3, cutoff + 60, None),
            (4, cutoff - 7200, Some("peer")),
            (5, t0, None),
        ] {
            append(tx, "test", None, json!({"n": seq}), Some(("peer", ts)))?;
            if origin.is_none() {
                tx.execute("UPDATE events SET origin_node=NULL WHERE seq=?", [seq])?;
            }
        }
        Ok(())
    })?;

    // Only prefix seq 1..=2 is pruned; seq 4 (old ts after seq 3) stays to avoid holes.
    assert_eq!(store.prune_events_before(cutoff)?, 2);
    let remaining: Vec<i64> = store.read(|tx| {
        let mut stmt = tx.prepare("SELECT seq FROM events ORDER BY seq")?;
        Ok(stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    })?;
    assert_eq!(remaining, vec![3, 4, 5]);
    assert!(store.events_after(1, 10)?.resync_required);
    assert!(store.events_since("owner", epoch, 1, 10)?.resync_required);
    let peer_page = store.events_since("owner", epoch, 2, 10)?;
    assert!(!peer_page.resync_required);
    assert_eq!(
        peer_page.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![3, 5]
    );
    let gw_page = store.events_after(3, 10)?;
    assert!(!gw_page.resync_required);
    assert_eq!(
        gw_page.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![4, 5]
    );

    // Pruning all remaining events empties the table without allowing silent skips.
    assert_eq!(store.prune_events_before(t0 + 1)?, 3);
    assert!(store.events_after(3, 10)?.resync_required);
    assert!(store.events_since("owner", epoch, 3, 10)?.resync_required);
    assert!(!store.events_after(5, 10)?.resync_required);
    assert!(!store.events_since("owner", epoch, 5, 10)?.resync_required);
    assert!(!store.v1_events_since(0, 10)?.resync_required);
    Ok(())
}

/// Only the state and the dispatches are on disk, not what agents say and do.
#[test]
fn events_stay_in_memory_and_the_old_table_gives_its_space_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("v11.db");
    let old = Connection::open(&path)?;
    old.execute_batch("PRAGMA journal_mode=WAL;")?;
    for sql in MIGRATIONS[..11].iter().copied().flatten() {
        old.execute_batch(sql)?;
    }
    old.execute_batch(
        "PRAGMA user_version=11;
         INSERT INTO meta(singleton,owner_node_id,log_epoch,latest_seq) VALUES(1,'node',7,300);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<300)
         INSERT INTO events(owner_node,log_epoch,seq,ts,type,session_id,payload_json)
         SELECT 'node',7,i,100,'timeline.append','s',json_quote(hex(zeroblob(5000))) FROM n;",
    )?;
    drop(old);
    let before = path.metadata()?.len();
    let store = Store::open(&path, "node")?;
    let marker = "only-in-memory";
    store.append_event("timeline.append", Some("s"), json!(marker))?;
    assert_eq!(store.cursor()?.seq, 301);
    assert_eq!(store.events_since("node", 7, 300, 10)?.events.len(), 1);
    assert!(path.metadata()?.len() < before / 5, "while it is in use");
    drop(store);
    for entry in std::fs::read_dir(dir.path())? {
        let bytes = std::fs::read(entry?.path())?;
        assert!(!bytes.windows(marker.len()).any(|w| w == marker.as_bytes()));
    }
    // After a restart nobody misses an event without being told.
    let store = Store::open(&path, "node")?;
    assert!(store.events_since("node", 7, 300, 10)?.resync_required);
    assert!(!store.events_since("node", 7, 301, 10)?.resync_required);
    store.append_event("test", None, json!(1))?;
    assert_eq!(store.events_since("node", 7, 301, 10)?.events[0].seq, 302);
    assert_eq!(store.events_after(301, 10)?.events[0].seq, 302);
    // Nor a change that had no event before the restart.
    store.restart_log()?;
    for after in [301, 302] {
        assert!(store.events_since("node", 7, after, 10)?.resync_required);
        assert!(store.events_after(after, 10)?.resync_required);
    }
    let now = store.cursor()?.seq;
    assert!(!store.events_since("node", 7, now, 10)?.resync_required);
    assert!(!store.events_after(now, 10)?.resync_required);
    Ok(())
}

#[test]
fn only_the_latest_events_are_kept() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    store.write(|tx| {
        for i in 0..EVENTS_KEPT + 10 {
            emit(tx, "test", json!(i))?;
        }
        Ok(())
    })?;
    let epoch = store.cursor()?.log_epoch;
    assert!(store.events_since("node", epoch, 9, 1)?.resync_required);
    let page = store.events_since("node", epoch, 10, 1)?;
    assert_eq!((page.min_retained_seq, page.events[0].seq), (11, 11));
    Ok(())
}

#[test]
fn an_event_log_knows_what_it_has_lost() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let epoch = store.cursor()?.log_epoch;
    let peer = |after| store.events_since("node", epoch, after, 10);
    // Events of other nodes push out our own, but a peer waits only for ours.
    store.append_event("own", None, json!(1))?;
    store.write(|tx| {
        for i in 0..EVENTS_KEPT + 10 {
            append(tx, "test", None, json!(i), Some(("other", 1)))?;
        }
        Ok(())
    })?;
    assert!(peer(0)?.resync_required);
    assert!(!peer(1)?.resync_required);
    assert!(store.events_after(1, 10)?.resync_required);

    // A few large ones count as much as many small ones.
    let large = json!("x".repeat(EVENT_BYTES_KEPT as usize / 4));
    let start = store.cursor()?.seq;
    for _ in 0..6 {
        store.append_event("large", None, large.clone())?;
    }
    let bytes = |store: &Store| -> Result<(i64, i64)> {
        store.read(|tx| {
            Ok(tx.query_row(
                "SELECT bytes,(SELECT sum(octet_length(payload_json)) FROM events) FROM event_log",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?)
        })
    };
    let (counted, held) = bytes(&store)?;
    assert!(
        counted == held && held <= EVENT_BYTES_KEPT,
        "{counted} {held}"
    );
    assert!(peer(start)?.resync_required);
    assert_eq!(peer(start + 3)?.events.len(), 3);
    // One alone is kept whatever its size.
    store.append_event(
        "huge",
        None,
        json!("x".repeat(EVENT_BYTES_KEPT as usize + 1)),
    )?;
    assert_eq!(peer(start + 6)?.events.len(), 1);
    Ok(())
}

#[test]
fn events_of_another_connection_are_not_skipped_silently() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("two.db");
    let (a, b) = (Store::open(&path, "node")?, Store::open(&path, "node")?);
    let epoch = a.cursor()?.log_epoch;
    a.append_event("test", None, json!(1))?;
    b.append_event("test", None, json!(2))?;
    assert!(a.events_after(1, 10)?.resync_required);
    a.append_event("test", None, json!(3))?;
    for after in [0, 1] {
        assert!(a.events_after(after, 10)?.resync_required);
        assert!(a.events_since("node", epoch, after, 10)?.resync_required);
    }
    assert_eq!(a.events_after(2, 10)?.events[0].seq, 3);
    Ok(())
}

#[test]
fn frequent_lookups_use_an_index() -> Result<()> {
    let db = Store::open(":memory:", "node")?;
    db.read(|tx| {
        for (sql, index) in [
            (
                "SELECT 1 FROM reply_outbox WHERE status IN ('pending_owner', 'acked')
                 AND json_extract(report_json, '$.dispatchId') = ?1",
                "USING COVERING INDEX reply_dispatch",
            ),
            (
                "SELECT * FROM sessions WHERE pane_key=? ORDER BY active DESC",
                "USING INDEX session_pane",
            ),
        ] {
            let plan: String =
                tx.query_row(&format!("EXPLAIN QUERY PLAN {sql}"), ["x"], |r| r.get(3))?;
            assert!(plan.contains(index), "{plan}");
        }
        Ok(())
    })
}

/// A database may come from the version before, from one that has all migrations
/// but not the indexes, or from this one. That it stays at 16 lets the version
/// without the indexes open it again.
#[test]
fn indexes_are_added_to_any_database_and_keep_its_version() -> Result<()> {
    const LAST_MIGRATION: usize = 16;
    let dir = tempfile::tempdir()?;
    for from in [15, 16] {
        let path = dir.path().join(format!("v{from}.db"));
        let conn = Connection::open(&path)?;
        for sql in MIGRATIONS[..from].iter().copied().flatten() {
            conn.execute_batch(sql)?;
        }
        conn.pragma_update(None, "user_version", from)?;
        conn.execute(
            "INSERT INTO meta(singleton,owner_node_id,log_epoch,latest_seq) VALUES(1,'node',7,0)",
            [],
        )?;
        drop(conn);
        for _ in 0..2 {
            Store::open(&path, "node")?.read(|tx| {
                let version: usize = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
                assert_eq!(version, LAST_MIGRATION);
                let indexes: i64 = tx.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE type='index'
                     AND name IN ('reply_dispatch','session_pane')",
                    [],
                    |r| r.get(0),
                )?;
                assert_eq!(indexes, 2);
                Ok(())
            })?;
        }
    }
    Ok(())
}

/// A daemon that ends holds the database for a moment.
#[test]
fn the_name_of_the_owner_waits_for_who_holds_the_database() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("axon.db");
    drop(Store::open(&file, "node")?);
    let last = Connection::open(&file)?;
    last.execute_batch(
        "PRAGMA locking_mode=EXCLUSIVE; BEGIN IMMEDIATE; UPDATE meta SET log_epoch=log_epoch; COMMIT;",
    )?;
    let other = Connection::open(&file)?;
    other.busy_timeout(std::time::Duration::ZERO)?;
    let error = other.query_row("SELECT 1 FROM meta", [], |_| Ok(()));
    assert!(Error::from(error.unwrap_err()).is_busy());
    let ends = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(500));
        drop(last);
    });
    assert_eq!(Store::owner_of(&file)?.as_deref(), Some("node"));
    ends.join().unwrap();
    Ok(())
}

/// Who connects several machines finds out only then that two have one name.
#[test]
fn only_a_database_that_was_not_used_takes_another_name() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("axon.db");
    let db = Store::open(&file, "old")?;
    let before = db.cursor()?;
    let health = PeerHealth {
        node_id: "new".into(),
        online: true,
        rtt_ms: 10,
        boot_id: "b".into(),
        version: "1".into(),
        updated_at: Utc::now(),
        error: String::new(),
    };
    db.cache_peer(&health, None)?;
    db.write(|tx| Ok(tx.execute("INSERT INTO devices VALUES('phone','{}')", [])?))?;
    drop(db);

    let db = Store::open(&file, "new")?;
    assert_eq!(Store::owner_of(&file)?.as_deref(), Some("new"));
    let now = db.cursor()?;
    assert!(now.log_epoch > before.log_epoch && now.seq == 0, "{now:?}");
    let count = |table: &str| -> Result<u32> {
        let sql = format!("SELECT count(*) FROM {table}");
        db.read(|tx| Ok(tx.query_row(&sql, [], |r| r.get(0))?))
    };
    // It is not a peer of itself, and the phone still belongs to it.
    assert_eq!((count("peers_cache")?, count("devices")?), (0, 1));

    // A closed window is history, too.
    let tree = crate::WorkspaceTreeService::new(db.clone());
    tree.create_session("s", "work")?;
    drop((tree, db));
    let error = Store::open(&file, "newer").err().unwrap();
    assert!(matches!(error, Error::Renamed { .. }));
    assert_eq!(Store::owner_of(&file)?.as_deref(), Some("new"));

    // So is what a later version may keep.
    let file = dir.path().join("later.db");
    let db = Store::open(&file, "old")?;
    db.write(|tx| Ok(tx.execute_batch("CREATE TABLE later(x); INSERT INTO later VALUES(1)")?))?;
    drop(db);
    assert!(Store::open(&file, "new").is_err());
    Ok(())
}

#[test]
fn what_comes_after_a_write_comes_before_the_next_look() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut done = 0;
    let written = store.write_then(
        |_| Ok(7),
        |value| {
            done = *value;
            assert!(store.conn.try_lock().is_err(), "others can look already");
            Ok(())
        },
    )?;
    assert_eq!((written, done), (7, 7));
    let failed = store.write_then(
        |_| Err::<i32, _>(Error::NotFound),
        |_| panic!("nothing was written"),
    );
    assert!(matches!(failed, Err(Error::NotFound)));
    Ok(())
}
