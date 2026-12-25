use super::*;
use std::os::unix::fs::PermissionsExt as _;

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn db_rw(node: &Node) -> Connection {
    Connection::open(node.dir.join("axon.db")).unwrap()
}

#[test]
fn dispatch_retention_and_reboot_restore_lifecycle() {
    let root = tempfile::tempdir().unwrap();
    let addr_a = free_addr();
    let addr_b = free_addr();
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{addr_b}\"\n"
    );
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    let mut b = Node::configure(root.path(), "b", addr_b, &peers);

    // Provide a stub `claude` executable in b's PATH for Test 4 (reboot restore).
    let stub_bin = b.dir.join("stub-bin");
    fs::create_dir_all(&stub_bin).unwrap();
    let stub_claude = stub_bin.join("claude");
    fs::write(&stub_claude, "#!/bin/sh\nprintf '› \\n'\nexec /bin/cat\n").unwrap();
    fs::set_permissions(&stub_claude, fs::Permissions::from_mode(0o755)).unwrap();

    // Start b first so a's initial heartbeat sees b online immediately.
    b.start();
    a.start();
    eventually("peer b online on a", || a.host("b")["online"] == true);

    let sender = a.agent();
    let (mut local, _) = Terminal::open(&a, &sender);

    // -------------------------------------------------------------------------
    // Test 1: Agent replies and immediately closes window while sender is offline.
    // After sender reconnects, reply still delivers, then BOTH nodes delete all records.
    // -------------------------------------------------------------------------
    let worker1 = b.agent();
    let t1 = Task::dispatch(&a, &b, &sender, &worker1, "reply-then-close");

    // Take sender node offline.
    a.stop(false);
    local.reconnecting(&sender);
    drop(local);

    // Worker replies (queued in b's reply_outbox as pending_owner) and immediately closes.
    assert_eq!(
        t1.reply(&b, &worker1, &sender, "DONE: finished before close"),
        DispatchStatus::PendingOwner
    );
    b.cli(None, &["kill", &worker1.to_string()]);
    eventually("worker1 exited", || {
        b.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            &worker1.to_string(),
        )
    });
    // Wait a moment and confirm b did NOT prematurely delete t1 while reply_outbox is pending_owner.
    sleep(Duration::from_millis(500));
    assert!(b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t1.id));
    assert!(b.exists(
        "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='pending_owner'",
        &t1.channel,
    ));

    // Bring sender back online; reply must deliver and then BOTH sides must prune t1 + reply-*.
    a.start();
    let (mut local, screen) = Terminal::open(&a, &sender);
    if !screen.contains("DONE: finished before close") {
        local.expect("DONE: finished before close");
    }
    t1.assert_report(&b, "DONE: finished before close");

    eventually(
        "both nodes prune t1 and its reply-* / watchdog / outbox rows",
        || {
            let b_clean = !b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t1.id)
                && !b.exists("SELECT 1 FROM watchdog_state WHERE dispatch_id=?", &t1.id)
                && !b.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &t1.id)
                && !b.exists("SELECT 1 FROM reply_outbox WHERE channel_id=?", &t1.channel);
            let a_clean = !a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t1.id)
                && !a.exists("SELECT 1 FROM watchdog_state WHERE dispatch_id=?", &t1.id)
                && !a.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &t1.id)
                && !a.exists(
                    "SELECT 1 FROM dispatches WHERE dispatch_id LIKE 'reply-%' AND channel_id=?",
                    &t1.channel,
                );
            b_clean && a_clean
        },
    );

    // -------------------------------------------------------------------------
    // Test 2: Target window closes without replying.
    // Sender holds processExited in pending_inbox while waiting -> NOT deleted yet.
    // Once sender becomes idle and receives/acks processExited -> BOTH sides deleted.
    // -------------------------------------------------------------------------
    let worker2 = b.agent();
    let t2 = Task::dispatch(&a, &b, &sender, &worker2, "close-without-reply");
    local.send(Payload::Input(b"Waiting for approval\r".to_vec()));
    local.expect("Waiting for approval");

    b.cli(None, &["kill", &worker2.to_string()]);
    eventually("a receives processExited in pending_inbox", || {
        a.exists(
            "SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind='processExited' AND delivery_status='pending_inbox'",
            &t2.id,
        )
    });
    // While sender has not yet received/acked the alert, a must keep t2.
    assert!(a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t2.id));
    // b got the push ACK and pruned t2.
    eventually("b prunes t2 after push ACK", || {
        !b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t2.id)
            && !b.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &t2.id)
    });

    // Return sender to idle -> receives processExited alert -> a prunes t2.
    local.send(Payload::Input(b"\x1b[2J\x1b[H\xe2\x80\xba \r".to_vec()));
    local.expect(&format!(
        "BLOCKED: [watchdog] processExited dispatch={}",
        t2.id
    ));
    eventually("a prunes t2 after inbox ACK", || {
        !a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t2.id)
            && !a.exists("SELECT 1 FROM watchdog_state WHERE dispatch_id=?", &t2.id)
            && !a.exists("SELECT 1 FROM watchdog_dedup WHERE dispatch_id=?", &t2.id)
    });

    // -------------------------------------------------------------------------
    // Test 3: After deletion, resending the SAME dispatch_id injects into NO window.
    // -------------------------------------------------------------------------
    let resend: DispatchReceipt = a
        .http
        .post(format!("http://{}/v1/dispatch", a.addr))
        .bearer_auth(TOKEN)
        .json(&json!({
            "dispatchId": t2.id,
            "target": worker2.to_string(),
            "channelId": t2.channel,
            "headline": "resend after prune",
            "senderNodeId": "a",
            "senderPaneKey": sender.to_string(),
        }))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(resend.status, DispatchStatus::PaneNotFound);

    // -------------------------------------------------------------------------
    // Test 4: Reboot with persisted agent preserves dispatch, reuses pane_key,
    // and allows the restored agent to reply normally.
    // -------------------------------------------------------------------------
    let worker3 = b.agent();
    let t3 = Task::dispatch(&a, &b, &sender, &worker3, "reboot-restore");
    let (old_inst, old_pid, _, _) = b.pane(&worker3);
    let old_shim_pid = axon_mux::proc::ProcessSnapshot::capture()
        .unwrap()
        .get(old_pid)
        .unwrap()
        .ppid;

    // Simulate a persisted agent snapshot on b and a machine reboot (previous boot_id, dead shim).
    b.stop(true);
    let _ = unsafe { libc::kill(old_shim_pid as i32, libc::SIGKILL) };
    let _ = unsafe { libc::kill(old_pid as i32, libc::SIGKILL) };
    let shims_dir = b.dir.join("shims");
    if let Ok(entries) = fs::read_dir(&shims_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(worker3.pane_id()) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    {
        let conn = db_rw(&b);
        let (window_id, session_id, session_name, window_name, window_index, split_tree_json): (
            String,
            String,
            String,
            String,
            u32,
            String,
        ) = conn
            .query_row(
                "SELECT p.window_id, w.session_id, s.name, w.window_name, w.window_index, w.split_tree_json
                 FROM pane_instances p
                 JOIN windows w ON w.window_id=p.window_id
                 JOIN workspace_sessions s ON s.session_id=w.session_id
                 WHERE p.instance_id=?1",
                [&old_inst],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .unwrap();
        conn.execute(
            "UPDATE pane_instances SET boot_id='previous-boot' WHERE instance_id=?1",
            [&old_inst],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO persisted_agents(
                pane_key, instance_id, boot_id, session_id, session_name,
                window_id, window_name, window_index, split_tree_json,
                display_name, pinned, provider, native_session_id, cwd,
                pending_restore, updated_at
             ) VALUES(?1,?2,'previous-boot',?3,?4,?5,?6,?7,?8,'',0,'claude','sess-restore-1',?9,0,unixepoch())",
            rusqlite::params![
                worker3.to_string(),
                &old_inst,
                &session_id,
                &session_name,
                &window_id,
                &window_name,
                window_index,
                &split_tree_json,
                b.dir.to_string_lossy().as_ref(),
            ],
        )
        .unwrap();
    }

    // Restart b with stub `claude` on PATH so auto-restore spawns a live replacement.
    let path_with_stub = format!(
        "{}:{}",
        stub_bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    b.daemon = Some(
        b.command()
            .env("PATH", path_with_stub)
            .args(["daemon", "--config", "config.toml"])
            .spawn()
            .unwrap(),
    );
    eventually(
        "b restarted and restored worker3 with same pane_key",
        || {
            b.http
            .get(format!("http://{}/v1/health", b.addr))
            .send()
            .is_ok_and(|r| r.status().is_success())
            && b.db()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pane_instances WHERE pane_key=?1 AND lifecycle_state='live' AND instance_id<>?2)",
                    rusqlite::params![worker3.to_string(), &old_inst],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap_or(false)
        },
    );
    // Actually verify new instance_id != old_inst and same pane_key!
    let (new_inst, _, _, _) = b.pane(&worker3);
    assert_ne!(
        new_inst, old_inst,
        "restored pane must have a fresh instance_id"
    );
    assert!(
        b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t3.id),
        "dispatch must survive reboot restore"
    );

    // Restored agent replies using the preserved pane_key!
    assert_eq!(
        t3.reply(&b, &worker3, &sender, "DONE: after reboot"),
        DispatchStatus::Delivered
    );
    local.expect("DONE: after reboot");
    t3.assert_report(&b, "DONE: after reboot");

    drop(local);
    a.stop(false);
    b.stop(false);
}

#[test]
fn unknown_delivery_notifies_sender_and_resolves_via_queue_api() {
    let root = tempfile::tempdir().unwrap();
    let addr_a = free_addr();
    let addr_b = free_addr();
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{addr_b}\"\n"
    );
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    let mut b = Node::configure(root.path(), "b", addr_b, &peers);
    b.start();
    a.start();
    eventually("peer b online on a", || a.host("b")["online"] == true);

    let sender = a.agent();
    let worker = b.agent();
    let (worker_inst, _, _, _) = b.pane(&worker);
    let (mut sender_term, _) = Terminal::open(&a, &sender);

    // Pause b:worker's queue briefly so t1 stays `queued` on both a and b.
    db_rw(&b)
        .execute(
            "INSERT OR IGNORE INTO paused_queues VALUES(?1)",
            [worker.to_string()],
        )
        .unwrap();
    let doc1 = a.dir.join("docs/axon-channel/unknown-1.md");
    fs::create_dir_all(doc1.parent().unwrap()).unwrap();
    fs::write(&doc1, "# Unknown 1\n\n## Task\n\nfirst-interrupted\n").unwrap();
    let out1 = a.cli(
        Some(&sender),
        &[
            "dispatch",
            &worker.to_string(),
            doc1.to_str().unwrap(),
            "first-interrupted",
            "--mode",
            "queue",
        ],
    );
    let r1: Value = serde_json::from_str(&out1).unwrap();
    assert_eq!(r1["status"], "queued");
    let t1_id = r1["dispatchId"].as_str().unwrap().to_owned();

    eventually("t1 queued on both a and b", || {
        a.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='queued'",
            &t1_id,
        ) && b.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='queued'",
            &t1_id,
        )
    });

    // Simulate b crashing mid-apply: stop b, mark t1 as applying, unpause, restart b.
    b.stop(false);
    {
        let db = db_rw(&b);
        db.execute(
            "DELETE FROM paused_queues WHERE pane_key=?1",
            [worker.to_string()],
        )
        .unwrap();
        db.execute(
            "UPDATE dispatches SET status='applying' WHERE dispatch_id=?1",
            [&t1_id],
        )
        .unwrap();
        db.execute(
            "UPDATE delivery_queue SET status='applying', claim_token='tok-crash'
             WHERE dispatch_id=?1",
            [&t1_id],
        )
        .unwrap();
    }
    b.start();
    eventually("b online on a after restart", || {
        a.host("b")["online"] == true
    });
    let (mut worker_term, _) = Terminal::open(&b, &worker);

    // 1. b recovers t1 to `unknown` and a immediately notifies a:sender!
    eventually("t1 unknown on b and a", || {
        b.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='unknown'",
            &t1_id,
        ) && a.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='unknown'",
            &t1_id,
        )
    });
    sender_term.expect(&format!("unknown delivery dispatch={t1_id}"));

    // 2. A second dispatch t2 to b:worker stays blocked behind t1 (never auto-retried).
    let doc2 = a.dir.join("docs/axon-channel/unknown-2.md");
    fs::write(&doc2, "# Unknown 2\n\n## Task\n\nsecond-after-resolve\n").unwrap();
    let out2 = a.cli(
        Some(&sender),
        &[
            "dispatch",
            &worker.to_string(),
            doc2.to_str().unwrap(),
            "second-after-resolve",
            "--mode",
            "queue",
        ],
    );
    let r2: Value = serde_json::from_str(&out2).unwrap();
    assert_eq!(r2["status"], "queued");
    let t2_id = r2["dispatchId"].as_str().unwrap().to_owned();
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        b.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='queued'",
            &t2_id
        ),
        "t2 must remain blocked while t1 is unknown"
    );

    // 3. Cross-node `axon queue list` from a lists t1.
    let list_out = a.cli(None, &["queue", "list", &worker.to_string(), "--json"]);
    let list: Value = serde_json::from_str(&list_out).unwrap();
    let items = list["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "expected 1 unknown item: {list}");
    assert_eq!(items[0]["dispatchId"], t1_id);
    assert_eq!(items[0]["instanceId"], worker_inst);

    // 4. Cross-node `axon queue resolve --discard` from a unblocks b:worker and drains t2!
    let resolve_out = a.cli(
        None,
        &[
            "queue",
            "resolve",
            &worker.to_string(),
            "--discard",
            "--dispatch-id",
            &t1_id,
            "--json",
        ],
    );
    let resolved: Value = serde_json::from_str(&resolve_out).unwrap();
    assert_eq!(resolved["resolved"], 1);
    assert_eq!(resolved["remaining"], 0);

    worker_term.expect("second-after-resolve");
    eventually("t2 delivered after resolving t1", || {
        b.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='delivered'",
            &t2_id,
        )
    });
    // t1 remains `unknown` (not claimed delivered).
    assert!(b.exists(
        "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='unknown'",
        &t1_id
    ));

    drop(sender_term);
    drop(worker_term);
    a.stop(false);
    b.stop(false);
}

#[test]
fn alert_before_reply_and_local_close_deliver_done_without_process_exited() {
    let root = tempfile::tempdir().unwrap();
    let addr_a = free_addr();
    let addr_b = free_addr();
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{addr_b}\"\n"
    );
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    let mut b = Node::configure(root.path(), "b", addr_b, &peers);
    b.start();
    a.start();
    eventually("peer b online on a", || a.host("b")["online"] == true);

    let sender = a.agent();
    let (mut local, _) = Terminal::open(&a, &sender);

    // --- Case 1: Cross-node reply while sender offline + immediate worker close ---
    let worker1 = b.agent();
    let t1 = Task::dispatch(&a, &b, &sender, &worker1, "cross-reply-close");
    a.stop(false);
    local.reconnecting(&sender);
    drop(local);

    assert_eq!(
        t1.reply(&b, &worker1, &sender, "DONE: fixed order"),
        DispatchStatus::PendingOwner
    );
    b.cli(None, &["kill", &worker1.to_string()]);
    eventually("worker1 exited", || {
        b.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            &worker1.to_string(),
        )
    });
    // Wait >2 supervise ticks: b MUST NOT emit processExited while reply_outbox is pending_owner.
    sleep(Duration::from_millis(800));
    assert!(
        !b.exists(
            "SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind='processExited'",
            &t1.id
        ),
        "b must not emit processExited while reply_outbox has pending_owner"
    );
    // Verify b's snapshot exposes t1.id in pendingReplyDispatchIds.
    let snap: Value = b
        .http
        .get(format!("http://{}/v1/panes", b.addr))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    let b_snap = snap
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["nodeId"] == "b")
        .unwrap();
    let pending_ids = b_snap["snapshot"]["pendingReplyDispatchIds"]
        .as_array()
        .unwrap();
    assert!(
        pending_ids.iter().any(|v| v == t1.id.as_str()),
        "b snapshot must include pending reply dispatch id: {pending_ids:?}"
    );

    a.start();
    let (mut local, screen) = Terminal::open(&a, &sender);
    let mut seen = screen.clone();
    if !seen.contains("DONE: fixed order") {
        seen.push_str(&local.expect("DONE: fixed order"));
    }
    assert!(
        !seen.contains("processExited"),
        "sender must not see processExited when reply succeeded: {seen}"
    );
    t1.assert_report(&b, "DONE: fixed order");
    eventually("both sides prune t1 after DONE delivery", || {
        !a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t1.id)
            && !b.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t1.id)
    });

    // --- Case 2: Permanent reply failure after worker close still notifies sender ---
    let worker2 = b.agent();
    let t2 = Task::dispatch(&a, &b, &sender, &worker2, "perm-fail-after-close");
    a.stop(false);
    local.reconnecting(&sender);
    drop(local);

    assert_eq!(
        t2.reply(&b, &worker2, &sender, "DONE: channel deleted"),
        DispatchStatus::PendingOwner
    );
    b.cli(None, &["kill", &worker2.to_string()]);
    eventually("worker2 exited", || {
        b.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            &worker2.to_string(),
        )
    });
    // Delete the channel row on a so b's append fails permanently with 404.
    {
        let conn = db_rw(&a);
        let cid = t2.channel.split_once('/').unwrap().1;
        conn.execute("DELETE FROM channel_sections WHERE channel_id=?", [cid])
            .unwrap();
        conn.execute("DELETE FROM channels WHERE channel_id=?", [cid])
            .unwrap();
    }
    a.start();
    let (mut local, screen) = Terminal::open(&a, &sender);
    let expected_alert = format!("BLOCKED: [watchdog] processExited dispatch={}", t2.id);
    if !screen.contains(&expected_alert) {
        local.expect(&expected_alert);
    }

    // --- Case 3: Late unmatched reply on a emits reply.unmatched without relaxing auth ---
    let worker3 = b.agent();
    let t3 = Task::dispatch(&a, &b, &sender, &worker3, "late-unmatched");
    a.stop(false);
    local.reconnecting(&sender);
    drop(local);
    {
        // Simulate dispatch already missing on a (e.g. post-TTL).
        let conn = db_rw(&a);
        conn.execute("DELETE FROM watchdog_state WHERE dispatch_id=?", [&t3.id])
            .unwrap();
        conn.execute("DELETE FROM dispatches WHERE dispatch_id=?", [&t3.id])
            .unwrap();
    }
    assert_eq!(
        t3.reply(&b, &worker3, &sender, "DONE: late unmatched"),
        DispatchStatus::PendingOwner
    );
    a.start();
    let (mut local, screen) = Terminal::open(&a, &sender);
    eventually("both nodes record reply.unmatched event", || {
        a.exists("SELECT 1 FROM events WHERE type=?", "reply.unmatched")
            && b.exists("SELECT 1 FROM events WHERE type=?", "reply.unmatched")
    });
    assert!(
        !screen.contains("DONE: late unmatched"),
        "a must not inject unverified late reply into sender pane"
    );
    assert!(
        b.exists(
            "SELECT 1 FROM reply_outbox WHERE status='failed' AND last_error LIKE ?",
            "%unmatched%"
        ),
        "b must retain descriptive unmatched last_error"
    );
    b.cli(None, &["kill", &worker3.to_string()]);

    // --- Case 4: Local-to-local (a -> a) reply while sender waiting + immediate close ---
    let local_worker = a.agent();
    let t4 = Task::dispatch(&a, &a, &sender, &local_worker, "local-reply-close");
    local.send(Payload::Input(b"Waiting for approval\r".to_vec()));
    local.expect("Waiting for approval");

    assert_eq!(
        t4.reply(&a, &local_worker, &sender, "DONE: local close"),
        DispatchStatus::PendingOwner
    );
    a.cli(None, &["kill", &local_worker.to_string()]);
    eventually("local_worker exited", || {
        a.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            &local_worker.to_string(),
        )
    });
    sleep(Duration::from_millis(700));
    assert!(
        !a.exists(
            "SELECT 1 FROM watchdog_dedup WHERE dispatch_id=? AND alert_kind='processExited'",
            &t4.id
        ),
        "local-to-local must not emit processExited while reply_outbox is pending_owner"
    );
    assert!(a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t4.id));

    local.send(Payload::Input(b"\x1b[2J\x1b[H\xe2\x80\xba \r".to_vec()));
    let out = local.expect("DONE: local close");
    assert!(!out.contains("processExited"), "{out}");
    eventually("a prunes local t4 after DONE delivery", || {
        !a.exists("SELECT 1 FROM dispatches WHERE dispatch_id=?", &t4.id)
    });

    drop(local);
    a.stop(false);
    b.stop(false);
}

#[test]
fn external_channel_edit_notifies_sender_retries_and_succeeds_after_accept() {
    let root = tempfile::tempdir().unwrap();
    let addr_a = free_addr();
    let addr_b = free_addr();
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{addr_b}\"\n"
    );
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    let mut b = Node::configure(root.path(), "b", addr_b, &peers);
    b.start();
    a.start();
    eventually("peer b online on a", || a.host("b")["online"] == true);

    let sender = a.agent();
    let worker = b.agent();
    let (mut local, _) = Terminal::open(&a, &sender);
    let task = Task::dispatch(&a, &b, &sender, &worker, "ext-edit-test");

    // Simulate external manual edit on a's channel document.
    let mut doc = fs::read_to_string(&task.path).unwrap();
    doc.push_str("\n## Manual Edit\n\nuser added context\n");
    fs::write(&task.path, &doc).unwrap();

    // Worker replies -> hits external edit conflict -> must stay pending_owner (NOT failed)
    // and notify sender pane.
    assert_eq!(
        task.reply(&b, &worker, &sender, "DONE: after accept"),
        DispatchStatus::PendingOwner
    );
    let expected_notice = format!(
        "BLOCKED: [channel] external edit conflict channel={} | review disk changes then run: axon channel accept {}",
        task.channel, task.channel
    );
    local.expect(&expected_notice);
    let screen = a.cli(None, &["peek", &sender.to_string()]);
    let unwrapped = screen.replace(['\r', '\n'], "");
    assert!(
        unwrapped.contains(&expected_notice),
        "sender must receive full conflict notice verbatim: {screen}"
    );
    assert!(
        !screen.contains("[axon] dispatch=chconf-") && !screen.contains("axon reply"),
        "chconf notice must NOT be wrapped as a new task: {screen}"
    );
    assert!(
        !a.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id LIKE 'chconf-%' AND watch_closed=0 AND channel_id=?",
            &task.channel
        ),
        "chconf notice must NOT be supervised by watchdog"
    );
    assert!(
        b.exists(
            "SELECT 1 FROM reply_outbox WHERE channel_id=? AND status='pending_owner'",
            &task.channel
        ),
        "reply_outbox must stay pending_owner on external edit conflict"
    );

    // Accept the external edit via CLI -> outbox retry succeeds and delivers DONE.
    let accepted = a.cli(None, &["channel", "accept", &task.channel]);
    assert_eq!(accepted, task.channel);
    local.expect("DONE: after accept");
    let final_doc = fs::read_to_string(&task.path).unwrap();
    assert!(final_doc.contains("## Manual Edit"));
    assert!(final_doc.contains("DONE: after accept"));

    drop(local);
    a.stop(false);
    b.stop(false);
}

#[test]
fn direct_jsonl_timeline_survives_restart_and_prunes_legacy_rows() {
    let root = tempfile::tempdir().unwrap();
    let addr = free_addr();
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"http://{addr}\"\n");
    let mut a = Node::configure(root.path(), "a", addr, &peers);
    a.start();

    let pane = a.agent();
    let instance = a.pane(&pane).0;
    let transcript = a.dir.join("session-history.jsonl");
    fs::write(
        &transcript,
        concat!(
            r#"{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"old question"}}"#,
            "\n",
            r#"{"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"old answer"}],"stop_reason":"end_turn"}}"#,
            "\n"
        ),
    )
    .unwrap();

    let uds = Client::builder()
        .unix_socket(a.dir.join("axon.sock"))
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();
    let hook = uds
        .post("http://localhost/internal/hook")
        .json(&json!({
            "provider": "claude",
            "paneId": pane.pane_id(),
            "instanceId": instance,
            "payload": {
                "hook_event_name": "SessionStart",
                "session_id": "resume-native-1",
                "transcript_path": transcript,
                "cwd": a.dir
            }
        }))
        .send()
        .unwrap();
    assert_eq!(hook.json::<Value>().unwrap()["accepted"], true);

    let session_id: String = a
        .db()
        .query_row(
            "SELECT id FROM sessions WHERE active=1 AND pane_key=?",
            [pane.to_string()],
            |r| r.get(0),
        )
        .unwrap();

    // Inject an Axon-authored `axon send` message BEFORE reading timeline,
    // verifying resumed/existing JSONL history is still fully returned.
    let send_resp = uds
        .post("http://localhost/internal/send")
        .json(&json!({
            "sessionId": session_id,
            "text": "axon send notice",
            "silent": true
        }))
        .send()
        .unwrap();
    assert_eq!(send_resp.status(), StatusCode::CREATED);
    let send_id = send_resp.json::<Value>().unwrap()["item"]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let page_before: Value = a
        .http
        .get(format!(
            "http://{}/v1/sessions/{session_id}/timeline?limit=20",
            a.addr
        ))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .json()
        .unwrap();
    let ids_before: Vec<String> = page_before["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids_before.len(), 3, "{page_before}");
    assert!(ids_before[0].starts_with("jsonl:"));
    assert!(ids_before[1].starts_with("jsonl:"));
    assert_eq!(ids_before[2], send_id);

    // Pre-populate legacy JSONL rows into SQLite before daemon restart to verify
    // startup pruning cleans legacy rows while keeping Axon-authored `axon_send`.
    {
        let conn = db_rw(&a);
        conn.execute(
            "INSERT INTO timeline_items(session_id,item_id,item_json) VALUES
             (?1,'legacy-steps','{\"id\":\"legacy-steps\",\"type\":\"steps\",\"ts\":\"2026-01-01T00:00:01Z\"}'),
             (?1,'legacy-user','{\"id\":\"legacy-user\",\"type\":\"user\",\"origin\":\"terminal\",\"text\":\"old\",\"ts\":\"2026-01-01T00:00:01Z\"}'),
             (?1,'legacy-asst','{\"id\":\"legacy-asst\",\"type\":\"assistant\",\"markdown\":\"old\",\"ts\":\"2026-01-01T00:00:02Z\"}')",
            [&session_id],
        )
        .unwrap();
    }

    // Restart daemon and verify:
    // 1. Legacy JSONL rows were pruned at startup while `axon_send` survived.
    // 2. Same timeline page returns identical deterministic IDs after restart.
    a.stop(false);
    a.start();

    let db_count: i64 = a
        .db()
        .query_row(
            "SELECT COUNT(*) FROM timeline_items WHERE session_id=?",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        db_count, 1,
        "only axon_send row should remain in timeline_items"
    );
    assert!(a.exists("SELECT 1 FROM timeline_items WHERE item_id=?", &send_id));

    let page_after: Value = a
        .http
        .get(format!(
            "http://{}/v1/sessions/{session_id}/timeline?limit=20",
            a.addr
        ))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .json()
        .unwrap();
    let ids_after: Vec<String> = page_after["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        ids_after, ids_before,
        "timeline IDs must remain identical across daemon restarts"
    );

    a.cli(None, &["kill", &pane.to_string()]);
    a.stop(false);
}

#[test]
fn idle_pi_receives_queued_dispatch() {
    let root = tempfile::tempdir().unwrap();
    let addr_a = free_addr();
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n");
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    // Reuse the fake agent binary under name `pi` so detect.rs identifies ProviderId::Pi.
    fs::copy(a.dir.join("codex"), a.dir.join("pi")).unwrap();
    a.start();

    let sender = a.agent();
    // Start Pi showing a busy spinner above its real divider input box so the dispatch queues.
    let pi_busy_cmd = concat!(
        "stty -echo; ",
        "printf '⠋ Thinking...\\n",
        "────────────────────────────────────────\\n",
        "\\n",
        "────────────────────────────────────────\\n",
        "/tmp/demo\\n",
        "$0.000 (sub) 0.0%/1.0M (auto)\\n'; ",
        "exec ./pi"
    );
    let pi_pane: PaneKey = a.cli(None, &["new", "--cmd", pi_busy_cmd]).parse().unwrap();
    let proc_url = format!("http://{}/v1/panes/{pi_pane}/processes", a.addr);
    eventually("pi foreground", || {
        a.http
            .get(&proc_url)
            .bearer_auth(TOKEN)
            .send()
            .ok()
            .and_then(|r| r.json::<Value>().ok())
            .is_some_and(|v| {
                v["processes"]
                    .as_array()
                    .is_some_and(|rows| rows.iter().any(|p| p["comm"] == "pi"))
            })
    });

    let (mut term, _) = Terminal::open(&a, &pi_pane);
    let doc = a.dir.join("docs/axon-channel/pi-queue-task.md");
    fs::create_dir_all(doc.parent().unwrap()).unwrap();
    fs::write(
        &doc,
        "# Pi Queue\n\n## Task\nDeliver queued task to idle Pi.\n",
    )
    .unwrap();
    let raw = a.cli(
        Some(&sender),
        &[
            "dispatch",
            &pi_pane.to_string(),
            doc.to_str().unwrap(),
            "pi-queued-headline",
        ],
    );
    let receipt: DispatchReceipt = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        receipt.status,
        DispatchStatus::Queued,
        "busy Pi must queue dispatch: {raw}"
    );

    // Transition Pi to its real idle divider-box screen (no >, ❯, or › marker).
    let pi_idle_redraw = concat!(
        "\x1b[2J\x1b[H",
        "────────────────────────────────────────\r\n",
        "\x1b[7m\x1b[39m \x1b[0m\r\n",
        "────────────────────────────────────────\r\n",
        "/tmp/demo\r\n",
        "$0.000 (sub) 0.0%/1.0M (auto)\r\n"
    );
    term.send(Payload::Input(pi_idle_redraw.as_bytes().to_vec()));
    term.expect("pi-queued-headline");
    eventually("pi queued dispatch reaches delivered", || {
        a.exists(
            "SELECT 1 FROM dispatches WHERE dispatch_id=? AND status='delivered'",
            &receipt.dispatch_id,
        )
    });

    a.cli(None, &["kill", &pi_pane.to_string()]);
    a.cli(None, &["kill", &sender.to_string()]);
    a.stop(false);
}
