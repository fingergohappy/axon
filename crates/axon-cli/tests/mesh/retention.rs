use super::*;
use std::os::unix::{fs::PermissionsExt as _, process::CommandExt as _};

/// macOS puts the temp directory behind the `/var` symlink. The daemon compares
/// documents with canonical workspace roots, so use the real path throughout.
fn real_tempdir() -> crate::guard::TestDir {
    let dir = std::env::temp_dir().canonicalize().unwrap();
    crate::guard::TestDir::new(tempfile::tempdir_in(dir).unwrap())
}

fn db_rw(node: &Node) -> Connection {
    Connection::open(node.dir.join("axon.db")).unwrap()
}

#[test]
fn dispatch_retention_and_reboot_restore_lifecycle() {
    let root = real_tempdir();
    let addr_a = free_tcp();
    let addr_b = free_tcp();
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
    a.hook(&sender, "codex", asks());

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
    a.hook(&sender, "codex", json!({"hook_event_name": "Stop"}));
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
    // Intentionally leave the dead shim `.sock` file on disk (#57): real crash/reboot leaves it.
    b.stop(true);
    let _ = unsafe { libc::kill(old_shim_pid as i32, libc::SIGKILL) };
    let _ = unsafe { libc::kill(old_pid as i32, libc::SIGKILL) };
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
    let root = real_tempdir();
    let addr_a = free_tcp();
    let addr_b = free_tcp();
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
    let root = real_tempdir();
    let addr_a = free_tcp();
    let addr_b = free_tcp();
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
        a.logged("reply.unmatched", |_| true) && b.logged("reply.unmatched", |_| true)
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
    a.hook(&sender, "codex", asks());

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

    a.hook(&sender, "codex", json!({"hook_event_name": "Stop"}));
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
    let root = real_tempdir();
    let addr_a = free_tcp();
    let addr_b = free_tcp();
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
    let root = real_tempdir();
    let addr = free_tcp();
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"http://{addr}\"\n");
    let mut a = Node::configure(root.path(), "a", addr, &peers);
    a.start();

    let pane = a.agent_named("claude");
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
    let root = real_tempdir();
    let addr_a = free_tcp();
    let peers = format!("[[peers]]\nid = \"a\"\nurl = \"http://{addr_a}\"\n");
    let mut a = Node::configure(root.path(), "a", addr_a, &peers);
    // Reuse the fake agent binary under name `pi` so detect.rs identifies ProviderId::Pi.
    fs::copy(a.dir.join("codex"), a.dir.join("pi")).unwrap();
    a.start();

    let sender = a.agent();
    let pi_pane: PaneKey = a
        .cli(
            None,
            &[
                "new",
                "--cmd",
                "stty raw -echo; printf 'ready\\r\\n'; exec ./pi",
            ],
        )
        .parse()
        .unwrap();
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

    a.hook(
        &pi_pane,
        "pi",
        json!({"hook_event_name": "before_agent_start"}),
    );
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

    a.hook(&pi_pane, "pi", json!({"hook_event_name": "agent_settled"}));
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

#[test]
fn reboot_restore_preserves_claude_config_dir_agy_skip_flags_clean_exit_and_failure_reasons() {
    use std::os::unix::fs::PermissionsExt as _;

    let root = real_tempdir();
    let addr = free_tcp();
    let mut node = Node::configure(root.path(), "a", addr, "");

    let stub_bin = root.path().join("stub-bin");
    fs::create_dir_all(&stub_bin).unwrap();
    let capture_dir = root.path().join("captures");
    fs::create_dir_all(&capture_dir).unwrap();
    let custom_claude_dir = root.path().join("claude-custom-profile");
    fs::create_dir_all(&custom_claude_dir).unwrap();
    let exit_flag = root.path().join("exit-claude-clean");
    let fail_flag = root.path().join("fail-agy-fast");

    // macOS names a script's process after its interpreter. Give each stub an
    // interpreter with the agent's name, or it looks like a bare shell.
    let interpreter = |name: &str| -> PathBuf {
        if cfg!(target_os = "macos") {
            let dir = root.path().join("interpreters");
            fs::create_dir_all(&dir).unwrap();
            copy_program("/bin/bash", &dir.join(name));
            dir.join(name)
        } else {
            "/bin/sh".into()
        }
    };

    // Stub `claude`: records argv, CLAUDE_CONFIG_DIR, and SECRET_TOKEN on each launch;
    // stays alive until `exit_flag` appears, then exits cleanly with code 0. Both stubs rename
    // what they have written, so a file that is there is complete.
    let stub_claude = stub_bin.join("claude");
    fs::write(
        &stub_claude,
        format!(
            "#!{}\n\
             mode=initial\n\
             for a in \"$@\"; do [ \"$a\" = \"--resume\" ] && mode=restored; done\n\
             {{ printf 'ARGV=%s\\n' \"$*\"; printf 'CLAUDE_CONFIG_DIR=%s\\n' \"${{CLAUDE_CONFIG_DIR:-}}\"; printf 'SECRET_TOKEN=%s\\n' \"${{SECRET_TOKEN:-}}\"; }} > \"$0.$$\"\n\
             mv \"$0.$$\" '{}/claude-'\"$mode\"'.txt'\n\
             while [ ! -f '{}' ]; do sleep 0.05; done\n\
             exit 0\n",
            interpreter("claude").display(),
            capture_dir.display(),
            exit_flag.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&stub_claude, fs::Permissions::from_mode(0o755)).unwrap();

    // Stub `agy`: records exact argv into `agy-<id>.txt`; if `fail_flag` exists on restore
    // for `agy-fail-id`, immediately exits with code 42 to exercise fast-restore failure visibility.
    let stub_agy = stub_bin.join("agy");
    fs::write(
        &stub_agy,
        format!(
            "#!{}\n\
             case \"$*\" in *models) exit 0;; esac\n\
             mode=initial\n\
             sid=''\n\
             prev=''\n\
             for a in \"$@\"; do\n\
               [ \"$a\" = \"--resume\" ] && mode=restored\n\
               [ \"$prev\" = \"--resume\" ] && sid=\"$a\"\n\
               prev=\"$a\"\n\
             done\n\
             if [ \"$mode\" = \"restored\" ]; then\n\
               printf 'ARGV=%s\\n' \"$*\" > \"$0.$$\"\n\
               mv \"$0.$$\" '{}/agy-restored-'\"$sid\"'.txt'\n\
               if [ \"$sid\" = \"agy-fail-id\" ] && [ -f '{}' ]; then exit 42; fi\n\
             fi\n\
             while true; do sleep 0.1; done\n",
            interpreter("agy").display(),
            capture_dir.display(),
            fail_flag.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&stub_agy, fs::Permissions::from_mode(0o755)).unwrap();

    let path_with_stub = format!(
        "{}:{}",
        stub_bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    node.daemon = Some(
        node.command()
            .env("PATH", &path_with_stub)
            .env_remove("CLAUDE_CONFIG_DIR")
            .env_remove("SECRET_TOKEN")
            .args(["daemon", "--config", "config.toml"])
            .spawn()
            .unwrap(),
    );
    eventually("daemon healthy", || {
        node.http
            .get(format!("http://{}/v1/health", node.addr))
            .send()
            .is_ok_and(|r| r.status().is_success())
    });

    // 1. Spawn Claude with non-default CLAUDE_CONFIG_DIR + non-whitelisted SECRET_TOKEN.
    let claude_cmd = format!(
        "CLAUDE_CONFIG_DIR='{}' SECRET_TOKEN='must-not-be-saved' exec '{}'",
        custom_claude_dir.display(),
        stub_claude.display()
    );
    let claude_pane: PaneKey = node
        .cli(
            None,
            &["new", "--window", "claude-custom", "--cmd", &claude_cmd],
        )
        .trim()
        .parse()
        .unwrap();

    // 2. Spawn Agy WITH --dangerously-skip-permissions.
    let agy_skip_cmd = format!(
        "exec '{}' --dangerously-skip-permissions",
        stub_agy.display()
    );
    let agy_skip_pane: PaneKey = node
        .cli(
            None,
            &["new", "--window", "agy-skip", "--cmd", &agy_skip_cmd],
        )
        .trim()
        .parse()
        .unwrap();

    // 3. Spawn Agy WITHOUT --dangerously-skip-permissions (must NOT have flag added on restore).
    let agy_plain_cmd = format!("exec '{}'", stub_agy.display());
    let agy_plain_pane: PaneKey = node
        .cli(
            None,
            &["new", "--window", "agy-plain", "--cmd", &agy_plain_cmd],
        )
        .trim()
        .parse()
        .unwrap();

    // Wait until stub claude started so its process env is live.
    eventually("initial stub claude started", || {
        capture_dir.join("claude-initial.txt").is_file()
    });

    // Persist all 3 panes via real `axon persist` CLI.
    node.cli(None, &["persist", &claude_pane.to_string()]);
    node.cli(None, &["persist", &agy_skip_pane.to_string()]);
    node.cli(None, &["persist", &agy_plain_pane.to_string()]);

    // Populate native session IDs (simulating hook/transcript binding) and add a 4th persisted
    // row that will fail fast with exit code 42 on restore.
    {
        let conn = db_rw(&node);
        for (pane, sid) in [
            (&claude_pane, "claude-sess-81"),
            (&agy_skip_pane, "agy-skip-id"),
            (&agy_plain_pane, "agy-plain-id"),
        ] {
            conn.execute(
                "UPDATE persisted_agents SET native_session_id=?1 WHERE pane_key=?2",
                rusqlite::params![sid, pane.to_string()],
            )
            .unwrap();
        }
    }

    // Verify `axon restore --list --json` already reflects captured launch env & flags.
    let listed_raw = node.cli(None, &["restore", "--list", "--json"]);
    let listed: serde_json::Value = serde_json::from_str(&listed_raw).unwrap();
    let agents = listed["agents"].as_array().unwrap();
    let claude_rec = agents
        .iter()
        .find(|a| a["paneKey"] == claude_pane.to_string())
        .unwrap();
    assert_eq!(
        claude_rec["resumeCommand"].as_str().unwrap(),
        format!(
            "CLAUDE_CONFIG_DIR={} claude --resume claude-sess-81",
            custom_claude_dir.display()
        )
    );
    let agy_skip_rec = agents
        .iter()
        .find(|a| a["paneKey"] == agy_skip_pane.to_string())
        .unwrap();
    assert_eq!(
        agy_skip_rec["resumeCommand"].as_str().unwrap(),
        "agy --dangerously-skip-permissions --resume agy-skip-id"
    );
    let agy_plain_rec = agents
        .iter()
        .find(|a| a["paneKey"] == agy_plain_pane.to_string())
        .unwrap();
    assert_eq!(
        agy_plain_rec["resumeCommand"].as_str().unwrap(),
        "agy --resume agy-plain-id"
    );

    // Record old PIDs & shims, then kill daemon + shims and rewrite boot_id to simulate reboot.
    let mut old_pids = Vec::new();
    let mut old_insts = Vec::new();
    for pane in [&claude_pane, &agy_skip_pane, &agy_plain_pane] {
        let (inst, pid, _, _) = node.pane(pane);
        let shim_pid = axon_mux::ProcessSnapshot::capture()
            .unwrap()
            .get(pid)
            .unwrap()
            .ppid;
        old_pids.push((pid, shim_pid));
        old_insts.push((pane.clone(), inst));
    }
    node.stop(true);
    for (pid, shim_pid) in old_pids {
        let _ = unsafe { libc::kill(shim_pid as i32, libc::SIGKILL) };
        let _ = unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
    {
        let conn = db_rw(&node);
        conn.execute(
            "UPDATE pane_instances SET boot_id='simulated-prev-boot'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE persisted_agents SET boot_id='simulated-prev-boot'",
            [],
        )
        .unwrap();
        // Insert an extra previous-boot persisted agy row that will exit 42 quickly on restore.
        conn.execute(
            "INSERT INTO persisted_agents(
                pane_key, instance_id, boot_id, session_id, session_name,
                window_id, window_name, window_index, split_tree_json,
                display_name, pinned, provider, native_session_id, cwd,
                pending_restore, updated_at
             ) VALUES('a:p-failfast','i-old-ff','simulated-prev-boot','s-ff','work','w-ff','agy-fail',9,
                      '{\"root\":{\"kind\":\"leaf\",\"paneId\":\"p-failfast\"},\"focusedPaneId\":\"p-failfast\"}',
                      'FailFast',0,'agy','agy-fail-id',?1,0,unixepoch())",
            [root.path().to_string_lossy().as_ref()],
        )
        .unwrap();
    }
    fs::write(&fail_flag, "1").unwrap();

    // Restart daemon with clean env (NO CLAUDE_CONFIG_DIR, NO SECRET_TOKEN).
    node.daemon = Some(
        node.command()
            .env("PATH", &path_with_stub)
            .env_remove("CLAUDE_CONFIG_DIR")
            .env_remove("SECRET_TOKEN")
            .args(["daemon", "--config", "config.toml"])
            .spawn()
            .unwrap(),
    );

    // Verify all 3 live agents restored with exact config dir and flags!
    let claude_cap = capture_dir.join("claude-restored.txt");
    let agy_skip_cap = capture_dir.join("agy-restored-agy-skip-id.txt");
    let agy_plain_cap = capture_dir.join("agy-restored-agy-plain-id.txt");
    eventually("all 3 persisted agents restored", || {
        claude_cap.is_file() && agy_skip_cap.is_file() && agy_plain_cap.is_file()
    });

    let claude_out = fs::read_to_string(&claude_cap).unwrap();
    assert!(
        claude_out.contains(&format!(
            "CLAUDE_CONFIG_DIR={}\n",
            custom_claude_dir.display()
        )),
        "restored claude lost CLAUDE_CONFIG_DIR: {claude_out}"
    );
    assert!(
        claude_out.contains("ARGV=--resume claude-sess-81\n"),
        "unexpected restored claude argv: {claude_out}"
    );
    assert!(
        claude_out.contains("SECRET_TOKEN=\n"),
        "non-whitelisted SECRET_TOKEN must NOT be saved/restored: {claude_out}"
    );

    let agy_skip_out = fs::read_to_string(&agy_skip_cap).unwrap();
    assert_eq!(
        agy_skip_out.trim(),
        "ARGV=--dangerously-skip-permissions --resume agy-skip-id"
    );

    let agy_plain_out = fs::read_to_string(&agy_plain_cap).unwrap();
    assert_eq!(agy_plain_out.trim(), "ARGV=--resume agy-plain-id");

    // Verify fast-failing restore is visible in `axon restore --list` with state + error reason.
    eventually("fail-fast restore recorded in persisted_agents", || {
        node.db()
            .query_row(
                "SELECT restore_failed FROM persisted_agents WHERE pane_key='a:p-failfast'",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap_or(false)
    });
    let list_table = node.cli(None, &["restore", "--list"]);
    assert!(
        list_table.contains("restore_failed") && list_table.contains("code 42"),
        "axon restore --list must show failure state and reason:\n{list_table}"
    );

    // Verify clean exit of restored Claude leaves NO empty pane behind and clears persisted_agents.
    fs::write(&exit_flag, "1").unwrap();
    eventually("restored claude exits cleanly with no empty pane", || {
        !node.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state<>'exited'",
            &claude_pane.to_string(),
        ) && !node.exists(
            "SELECT 1 FROM persisted_agents WHERE pane_key=?",
            &claude_pane.to_string(),
        )
    });

    node.cli(None, &["kill", &agy_skip_pane.to_string()]);
    node.cli(None, &["kill", &agy_plain_pane.to_string()]);
    node.stop(false);
}

#[test]
fn topology_names_the_command_typed_to_start_an_agent() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    node.start();
    let agent = |key: &PaneKey| {
        let topology: Value = node
            .http
            .get(format!("http://{}/v1/topology", node.addr))
            .bearer_auth(TOKEN)
            .send()
            .unwrap()
            .json()
            .unwrap();
        topology["panes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["key"] == key.to_string() && p["provider"] == "codex")
            .cloned()
    };
    let launch_command =
        |key: &PaneKey| agent(key).map(|p| p["launchCommand"].as_str().unwrap_or("").to_owned());
    let expect = |command: &str, want: &str| {
        let key: PaneKey = node.cli(None, &["new", "--cmd", command]).parse().unwrap();
        eventually(command, || launch_command(&key).as_deref() == Some(want));
        node.cli(None, &["kill", &key.to_string()]);
    };
    // The command of the daemon itself never leaks into a pane.
    expect("exec ./codex", "");
    expect("AXON_LAUNCH_COMMAND=co exec ./codex", "co");
    expect("AXON_LAUNCH_COMMAND='a b;' exec ./codex", "");

    if Command::new("zsh").arg("--version").output().is_err() {
        eprintln!("zsh is not installed, skipping the shell hook");
        node.stop(false);
        return;
    }
    fs::write(
        node.dir.join(".zshrc"),
        format!("eval \"$('{AXON}' shell-init zsh)\"\nalias cx='FOO=1 ./codex'\nPS1='ready> '\n"),
    )
    .unwrap();
    let key: PaneKey = node
        .cli(None, &["new", "--cmd", "ZDOTDIR=$PWD exec zsh -i"])
        .parse()
        .unwrap();
    let (mut terminal, screen) = Terminal::open(&node, &key);
    if !screen.contains("ready> ") {
        terminal.expect("ready> ");
    }
    // The shell has been there for a while when the agent starts.
    std::thread::sleep(Duration::from_secs(2));
    let typed = chrono::Utc::now();
    terminal.send(Payload::Input(b"cx\r".to_vec()));
    eventually("alias name", || {
        launch_command(&key).as_deref() == Some("cx")
    });
    let started = agent(&key).unwrap()["startedAt"].clone();
    let started: chrono::DateTime<chrono::Utc> = serde_json::from_value(started).unwrap();
    let late = (started - typed).num_milliseconds();
    assert!((-1500..60_000).contains(&late), "{late}");
    drop(terminal);
    node.cli(None, &["kill", &key.to_string()]);
    node.stop(false);
}

/// systemd ends the daemon and all programs of a user who logs out. The machine
/// has not started again, and nothing has recorded the end of the panes.
#[test]
fn panes_that_ended_with_the_daemon_are_over_and_persisted_agents_come_back() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    let (bin, log) = (node.dir.join("bin"), node.dir.join("resumed"));
    fs::create_dir(&bin).unwrap();
    let script = format!(
        "#!/bin/sh\n[ \"$1\" = --help ] && exit\necho \"$*\" >> '{}'\nexec sleep 60\n",
        log.display()
    );
    fs::write(bin.join("codex"), script).unwrap();
    fs::set_permissions(bin.join("codex"), fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    node.start_with(&[("PATH", &path)]);

    let new = |command: &str| -> PaneKey {
        let args = ["new", "--session", "dev", "--cmd", command];
        node.cli(None, &args).parse().unwrap()
    };
    let agent = new("stty raw -echo; exec ./codex");
    node.started(&agent, "codex");
    let shell = new("exec sleep 61");
    // Its program outlives the terminal, so nobody can say that it is over.
    let survivor = new("trap '' HUP; touch survivor; while :; do sleep 1; done");
    let alive = new("exec sleep 62");
    eventually("survivor", || node.dir.join("survivor").exists());
    node.cli(None, &["persist", &agent.to_string()]);
    db_rw(&node)
        .execute("UPDATE persisted_agents SET native_session_id='t-1'", [])
        .unwrap();

    let snapshot = axon_mux::ProcessSnapshot::capture().unwrap();
    let pids = |key: &PaneKey| {
        let (_, pid, _, _) = node.pane(key);
        (pid, snapshot.get(pid).unwrap().ppid)
    };
    let kill = |pid: u32| unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    let ended = [pids(&agent), pids(&shell)];
    let (program, shim) = pids(&survivor);
    node.stop(true);
    for (program, shim) in ended {
        // The shim first, or it would record the end of its program.
        kill(shim);
        kill(program);
    }
    kill(shim);
    eventually("they are gone", || {
        ended.iter().all(|(pid, start)| unsafe {
            libc::kill(*pid as i32, 0) != 0 && libc::kill(*start as i32, 0) != 0
        })
    });

    node.start_with(&[("PATH", &path)]);
    eventually("the agent is back", || has_lines(&log, 1));
    assert_eq!(fs::read_to_string(&log).unwrap().trim(), "resume t-1");
    let state = |key: &PaneKey| {
        let sql = "SELECT lifecycle_state FROM pane_instances WHERE pane_key=? ORDER BY rowid DESC";
        let row = node.db().query_row(sql, [key.to_string()], |r| r.get(0));
        row.unwrap_or_else(|error| error.to_string())
    };
    assert_eq!(state(&shell), "exited");
    assert_eq!(state(&survivor), "live");
    assert_eq!(state(&alive), "live");
    eventually("the agent is live", || state(&agent) == "live");
    let tree = node.cli(None, &["tree"]);
    assert!(!tree.contains(shell.pane_id()), "{tree}");
    // All in the one session that was there before.
    let sessions = "SELECT count(*) FROM workspace_sessions WHERE name='dev'";
    let count: u32 = node.db().query_row(sessions, [], |r| r.get(0)).unwrap();
    assert_eq!(count, 1);
    let list = node.cli(None, &["restore", "--list"]);
    assert!(list.contains("live") && list.contains("t-1"), "{list}");

    kill(program);
    for key in [&agent, &alive, &survivor] {
        node.cli(None, &["kill", &key.to_string()]);
    }
    node.stop(false);
}

/// After a restart of the machine the session of an agent has no window.
#[test]
fn a_restored_agent_gets_its_own_empty_session() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    let bin = node.dir.join("bin");
    fs::create_dir(&bin).unwrap();
    fs::write(
        bin.join("codex"),
        "#!/bin/sh\n[ \"$1\" = --help ] || exec sleep 60\n",
    )
    .unwrap();
    fs::set_permissions(bin.join("codex"), fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    node.start_with(&[("PATH", &path)]);
    let args = [
        "new",
        "--session",
        "dev",
        "--cmd",
        "stty raw -echo; exec ./codex",
    ];
    let key: PaneKey = node.cli(None, &args).parse().unwrap();
    node.started(&key, "codex");
    node.cli(None, &["persist", &key.to_string()]);
    let (_, pid, _, _) = node.pane(&key);
    let shim = axon_mux::ProcessSnapshot::capture().unwrap();
    let shim = shim.get(pid).unwrap().ppid;
    node.stop(true);
    for pid in [shim, pid] {
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
    let db = db_rw(&node);
    for sql in [
        "UPDATE persisted_agents SET native_session_id='t-1', boot_id='before'",
        "UPDATE pane_instances SET boot_id='before'",
    ] {
        db.execute(sql, []).unwrap();
    }
    drop(db);
    node.start_with(&[("PATH", &path)]);
    let sessions = || -> Vec<(String, u32)> {
        let db = node.db();
        let sql = "SELECT s.session_id, count(DISTINCT w.window_id) FROM workspace_sessions s
             LEFT JOIN windows w ON w.session_id=s.session_id AND EXISTS(
                 SELECT 1 FROM pane_instances p
                 WHERE p.window_id=w.window_id AND p.lifecycle_state='live')
             WHERE s.name='dev' GROUP BY s.session_id";
        let mut found = db.prepare(sql).unwrap();
        let rows = found.query_map([], |r| Ok((r.get(0)?, r.get(1)?)));
        rows.unwrap().map(Result::unwrap).collect()
    };
    eventually("the agent is back", || {
        sessions() == [("dev".to_owned(), 1)]
    });
    let next = ["new", "--session", "dev", "--cmd", "exec sleep 60"];
    let next = node.cli(None, &next);
    assert_eq!(sessions(), [("dev".to_owned(), 2)]);
    for pane in [&next, &key.to_string()] {
        node.cli(None, &["kill", pane]);
    }
    node.stop(false);
}

#[test]
fn who_starts_a_program_hears_why_it_is_not_there() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    node.start();
    let (old, new) = (node.dir.join("old"), node.dir.join("new"));
    fs::create_dir(&new).unwrap();
    fs::write(new.join("fresh-agent"), "#!/bin/sh\nexit 3\n").unwrap();
    fs::set_permissions(new.join("fresh-agent"), fs::Permissions::from_mode(0o755)).unwrap();
    let refused = |path: &Path, args: &[&str]| {
        let path = format!("{}:{}", path.display(), std::env::var("PATH").unwrap());
        let output = node
            .command()
            .args(args)
            .env("PATH", path)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    // The program is installed later than Axon.
    let command = ["new", "--session", "dev", "--cmd", "fresh-agent --flag"];
    let text = refused(&new, &command);
    assert!(text.contains("fresh-agent: command not found"), "{text}");
    assert!(
        text.contains("older PATH") && text.contains("axon service install"),
        "{text}"
    );
    let text = refused(&old, &command);
    assert!(text.contains("fresh-agent: command not found"), "{text}");
    assert!(!text.contains("older PATH"), "{text}");
    // Without a shell between them.
    let text = refused(&new, &["run", "--", "fresh-agent"]);
    assert!(text.contains("fresh-agent: command not found"), "{text}");
    assert!(
        !text.contains("uncertain") && text.contains("older PATH"),
        "{text}"
    );
    // It is found, and does not run for long.
    let text = refused(&old, &["new", "--cmd", "echo no licence; exit 3"]);
    assert!(
        text.contains("exit code 3") && text.contains("no licence"),
        "{text}"
    );
    let text = refused(&old, &["new", "--cmd", "exit 3"]);
    assert!(
        text.contains("exit code 3") && text.contains("It printed nothing."),
        "{text}"
    );
    // Not every 127 is a program that the PATH lacks.
    let text = refused(&old, &["new", "--cmd", "echo no licence; exit 127"]);
    assert!(
        text.contains("exit code 127")
            && text.contains("no licence")
            && !text.contains("not found"),
        "{text}"
    );
    fs::write(new.join("not-executable"), "#!/bin/sh\n").unwrap();
    let there = [
        "run",
        "--cwd",
        new.to_str().unwrap(),
        "--",
        "./not-executable",
    ];
    let text = refused(&old, &there);
    assert!(
        text.contains("Nothing was started") && !text.contains("not found"),
        "{text}"
    );
    // The daemon may have seen the end before anybody asks.
    let request = json!({"command": "echo no licence; exit 3"});
    let http = |request: reqwest::blocking::RequestBuilder| -> Value {
        let answer = request.bearer_auth(TOKEN).send().unwrap();
        answer.error_for_status().unwrap().json().unwrap()
    };
    let panes = format!("http://{}/v1/panes", node.addr);
    let pane = http(node.http.post(&panes).json(&request));
    let key = pane["paneKey"].as_str().unwrap();
    eventually("the end is known", || {
        node.exists(
            "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='exited'",
            key,
        )
    });
    let ending = http(node.http.get(format!("{panes}/{key}/early-end")));
    assert_eq!(ending["exitCode"], 3, "{ending}");
    let done = node.cli(None, &["new", "--cmd", "true"]);
    assert!(done.parse::<PaneKey>().is_ok(), "{done}");
    let stays = node.cli(None, &["new", "--cmd", "exec sleep 60"]);
    let tree = node.cli(None, &["tree"]);
    assert_eq!(tree.matches("shell  idle").count(), 1, "{tree}");
    node.cli(None, &["kill", &stays]);
    node.stop(false);
}

/// Nothing says so at first, and it cannot come back.
#[test]
fn an_agent_without_a_conversation_is_not_forgotten_without_a_word() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    node.start();
    let key = node.agent();
    let persist = |key: &PaneKey| {
        let mut command = node.command();
        let output = command.args(["persist", &key.to_string()]).output();
        String::from_utf8(output.unwrap().stderr).unwrap()
    };
    assert!(persist(&key).contains("no conversation yet"));
    let (_, pid, _, _) = node.pane(&key);
    let snapshot = axon_mux::ProcessSnapshot::capture().unwrap();
    let shim = snapshot.get(pid).unwrap().ppid;
    node.stop(true);
    for pid in [shim, pid] {
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }
    node.start();
    for restores in 0..3 {
        let list = node.cli(None, &["restore", "--list"]);
        assert!(list.contains("before its first turn"), "{restores}: {list}");
        let said = node.cli(None, &["restore"]);
        assert!(
            said.contains("failed=1") && said.contains("before its first turn"),
            "{said}"
        );
    }
    node.stop(false);
}

/// Codex shares one process among its terminals, where Axon cannot tell them
/// apart. What Axon resumes itself does not.
#[test]
fn a_codex_that_axon_resumes_has_its_own_process() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    let bin = node.dir.join("bin");
    let log = node.dir.join("started");
    fs::create_dir(&bin).unwrap();
    let install = |help: &str| {
        let script = format!(
            "#!/bin/sh\nif [ \"$*\" = --help ]; then echo '{help}'; exit; fi\necho \"$CODEX_HOME:$*\" >> '{}'\nexec sleep 60\n",
            log.display()
        );
        fs::remove_file(bin.join("codex")).ok();
        fs::write(bin.join("codex"), script).unwrap();
        fs::set_permissions(bin.join("codex"), fs::Permissions::from_mode(0o755)).unwrap();
    };
    let started = |what: &str| {
        eventually(what, || has_lines(&log, 1));
        let line = fs::read_to_string(&log).unwrap();
        fs::remove_file(&log).unwrap();
        line.trim_end().to_owned()
    };
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    install("      --no-daemon");
    node.start_with(&[("PATH", &path)]);
    let run = |node: &Node, command: &str| {
        let key = node.cli(None, &["new", "--cmd", command]);
        (key, started(command))
    };
    for (command, expected) in [
        ("codex resume t-1", ":--no-daemon resume t-1"),
        (
            "CODEX_HOME=/h codex resume t-1",
            "/h:--no-daemon resume t-1",
        ),
        ("codex --no-daemon resume t-1", ":--no-daemon resume t-1"),
        // The user wrote these.
        ("codex", ":"),
        ("codex resume --last", ":resume --last"),
    ] {
        let (key, line) = run(&node, command);
        assert_eq!(line, expected, "{command}");
        node.cli(None, &["kill", &key]);
    }

    // The machine starts again.
    let restore = |node: &mut Node| {
        node.stop(false);
        db_rw(node)
            .execute(
                "INSERT OR REPLACE INTO persisted_agents(
                    pane_key, instance_id, boot_id, session_id, session_name,
                    window_id, window_name, window_index, split_tree_json,
                    display_name, pinned, provider, native_session_id, cwd,
                    launch_args_json, pending_restore, updated_at
                 ) VALUES('a:p-codex','i-old','an-earlier-boot','s-1','work','w-1','codex',9,
                          '{\"root\":{\"kind\":\"leaf\",\"paneId\":\"p-codex\"},\"focusedPaneId\":\"p-codex\"}',
                          'Codex',0,'codex','t-1',?1,
                          '[\"--dangerously-bypass-approvals-and-sandbox\"]',0,unixepoch())",
                [root.path().to_string_lossy().as_ref()],
            )
            .unwrap();
        node.start_with(&[("PATH", &path)]);
        let line = started("restored");
        node.cli(None, &["kill", "a:p-codex"]);
        line
    };
    let resumed = "resume --dangerously-bypass-approvals-and-sandbox t-1";
    assert_eq!(restore(&mut node), format!(":--no-daemon {resumed}"));

    // An old one would refuse the option.
    install("      --search");
    let (key, line) = run(&node, "codex resume t-1");
    assert_eq!(line, ":resume t-1");
    node.cli(None, &["kill", &key]);
    assert_eq!(restore(&mut node), format!(":{resumed}"));
    node.stop(false);
}

/// For the daemon it was there before the machine started again.
fn persist_before_restart(node: &Node, n: u32, provider: &str) {
    db_rw(node)
        .execute(
            "INSERT OR REPLACE INTO persisted_agents(
                pane_key, instance_id, boot_id, session_id, session_name,
                window_id, window_name, window_index, split_tree_json,
                display_name, pinned, provider, native_session_id, cwd,
                launch_args_json, pending_restore, updated_at
             ) VALUES('a:p-'||?1,'i-'||?1,'an-earlier-boot','s-1','work','w-'||?1,'window '||?1,?1,
                      '{\"root\":{\"kind\":\"leaf\",\"paneId\":\"p-'||?1||'\"},\"focusedPaneId\":\"p-'||?1||'\"}',
                      'window '||?1,0,?3,'t-1',?2,'[]',0,unixepoch())",
            rusqlite::params![n, node.dir.to_string_lossy(), provider],
        )
        .unwrap();
}

/// A file is there before its text, so this looks for so many complete lines.
fn has_lines(file: &Path, count: usize) -> bool {
    fs::read_to_string(file).is_ok_and(|text| text.matches('\n').count() >= count)
}

/// The live windows in their order.
fn live_windows(node: &Node) -> Vec<String> {
    let db = node.db();
    let sql = "SELECT window_name FROM windows w WHERE EXISTS(SELECT 1 FROM pane_instances p
         WHERE p.window_id=w.window_id AND p.lifecycle_state='live') ORDER BY window_index";
    let mut found = db.prepare(sql).unwrap();
    let rows = found.query_map([], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

#[test]
fn a_codex_that_does_not_answer_holds_up_nobody_else() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    let (bin, log) = (node.dir.join("bin"), node.dir.join("log"));
    fs::create_dir(&bin).unwrap();
    let install = |name: &str, script: String| {
        fs::write(bin.join(name), script).unwrap();
        fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
    };
    // It answers when the test lets it.
    let (log_at, go) = (log.display(), node.dir.join("go"));
    install(
        "codex",
        format!(
            "#!/bin/sh\necho \"$*\" >> '{log_at}'\nif [ \"$*\" = --help ]; then while [ ! -e '{}' ]; do sleep 0.05; done; echo '  --no-daemon'; exit; fi\nexec sleep 60\n",
            go.display()
        ),
    );
    install("claude", "#!/bin/sh\nexec sleep 60\n".into());
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    node.start_with(&[("PATH", &path)]);
    node.stop(false);
    for (n, provider) in [(1, "codex"), (2, "claude"), (3, "codex"), (4, "claude")] {
        persist_before_restart(&node, n, provider);
    }
    let began = Instant::now();
    node.start_with(&[("PATH", &path)]);
    // Its own limit is 15 seconds.
    assert!(began.elapsed() < Duration::from_secs(10));
    eventually("the others are back", || {
        live_windows(&node) == ["window 2", "window 4"]
    });
    eventually("it is asked", || log.is_file());
    fs::write(go, "").unwrap();
    eventually("all are back in their order", || {
        live_windows(&node) == ["window 1", "window 2", "window 3", "window 4"]
    });
    let said = || fs::read_to_string(&log).unwrap();
    eventually("both run", || has_lines(&log, 3));
    // Asked once for both of them.
    let resumed = "--no-daemon resume t-1";
    assert_eq!(
        said().lines().collect::<Vec<_>>(),
        ["--help", resumed, resumed]
    );
    for n in 1..=4 {
        node.cli(None, &["kill", &format!("a:p-{n}")]);
    }
    node.stop(false);
}

/// Ends all that a pane consists of, as systemd does when a user logs out.
fn lose(node: &mut Node, panes: &[&PaneKey]) {
    let snapshot = axon_mux::ProcessSnapshot::capture().unwrap();
    let pids: Vec<_> = panes
        .iter()
        .map(|key| node.pane(key).1)
        .flat_map(|pid| [snapshot.get(pid).unwrap().ppid, pid])
        .map(|pid| (pid, axon_mux::read_start_time(pid).unwrap()))
        .collect();
    node.stop(true);
    // Each shim before its program, or it would record the end of that.
    for (pid, _) in &pids {
        unsafe { libc::kill(*pid as i32, libc::SIGKILL) };
    }
    // Another test may have made this process the one that has to reap them.
    eventually("they are gone", || {
        !pids
            .iter()
            .any(|(pid, start)| axon_mux::is_running(*pid, *start))
    });
}

/// A shim up to version 0.3.0 that writes down how its program has ended: nobody
/// listens any more, and the record is not there yet.
#[test]
fn a_pane_that_ends_while_the_daemon_starts_is_not_lost() {
    // The daemon waits for 3 seconds.
    for writes_for in [1, 5] {
        let root = real_tempdir();
        let mut node = Node::configure(root.path(), "a", free_tcp(), "");
        let (bin, log) = (node.dir.join("bin"), node.dir.join("resumed"));
        fs::create_dir(&bin).unwrap();
        let script = format!(
            "#!/bin/sh\n[ \"$1\" = --help ] && exit\necho \"$*\" >> '{}'\nexec sleep 60\n",
            log.display()
        );
        fs::write(bin.join("codex"), script).unwrap();
        fs::set_permissions(bin.join("codex"), fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        node.start_with(&[("PATH", &path)]);
        let command = ["new", "--cmd", "stty raw -echo; exec ./codex"];
        let key: PaneKey = node.cli(None, &command).parse().unwrap();
        node.started(&key, "codex");
        // Another pane with its shim is no reason to wait.
        let other: PaneKey = node
            .cli(None, &["new", "--cmd", "exec sleep 61"])
            .parse()
            .unwrap();
        node.cli(None, &["persist", &key.to_string()]);
        db_rw(&node)
            .execute("UPDATE persisted_agents SET native_session_id='t-1'", [])
            .unwrap();
        let instance = node.pane(&key).0;
        lose(&mut node, &[&key]);

        let shims = node.dir.join("shims");
        let socket = shims.join(format!("{}.sock", key.pane_id()));
        assert!(socket.exists());
        let record = axon_proto::v2::ShimExitRecord {
            pane_id: key.pane_id().into(),
            instance_id: instance.parse().unwrap(),
            exit_code: Some(0),
            exit_reason: "exited".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        };
        let old = node.dir.join("old");
        fs::create_dir(&old).unwrap();
        fs::write(old.join("record"), serde_json::to_vec(&record).unwrap()).unwrap();
        fs::set_permissions(old.join("record"), fs::Permissions::from_mode(0o600)).unwrap();
        let exit = shims.join(format!("{}.{instance}.exit", key.pane_id()));
        // Of the programs of the system, a Mac does not show the environment.
        copy_program("/bin/bash", &old.join("bash"));
        let script = format!(
            "mkfifo never\n./bash -c 'read -t {writes_for} <> never'\nmv '{}' '{}'\nrm -f '{}'\n",
            old.join("record").display(),
            exit.display(),
            socket.display()
        );
        fs::write(old.join("shim"), script).unwrap();
        // The system knows it by another name, as a Mac does behind a link.
        let mut shim = Command::new("/bin/sh")
            .arg0(old.join("axon"))
            .arg("shim")
            .current_dir(&old)
            // Tests at the same time must not wait for it.
            .env("AXON_INSTANCE_ID", &instance)
            .spawn()
            .unwrap();

        node.start_with(&[("PATH", &path)]);
        shim.wait().unwrap();
        eventually("the user has closed it", || {
            node.exists(
                "SELECT 1 FROM pane_instances WHERE instance_id=? AND exit_reason='exited'",
                &instance,
            )
        });
        let left = "SELECT count(*) FROM persisted_agents";
        let left: u32 = node.db().query_row(left, [], |r| r.get(0)).unwrap();
        assert!(left == 0 && !log.exists(), "it came back");
        eventually("the record is taken", || !exit.exists());
        node.cli(None, &["kill", &other.to_string()]);
        node.stop(false);
    }
}

#[test]
fn what_waits_for_a_lost_agent_waits_for_it_to_come_back() {
    let root = real_tempdir();
    let mut node = Node::configure(root.path(), "a", free_tcp(), "");
    let bin = node.dir.join("bin");
    fs::create_dir(&bin).unwrap();
    fs::write(
        bin.join("codex"),
        "#!/bin/sh\n[ \"$1\" = --help ] && exit\nstty raw -echo\nprintf '› \\r\\n'\nexec ./codex\n",
    )
    .unwrap();
    fs::set_permissions(bin.join("codex"), fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    node.start_with(&[("PATH", &path)]);
    let sender = node.agent();
    let (kept, dropped) = (node.agent(), node.agent());
    let (client, addr) = (node.http.clone(), node.addr);
    let http = |method: reqwest::Method, path: &str, body: Value| -> Value {
        let url = format!("http://{addr}/v1/{path}");
        let call = client.request(method, url).bearer_auth(TOKEN).json(&body);
        call.send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap()
    };
    let mut sent = Vec::new();
    for (key, id) in [(&kept, "t-1"), (&dropped, "t-2")] {
        node.hook(
            key,
            "codex",
            json!({"hook_event_name":"SessionStart","session_id":id}),
        );
        node.hook(
            key,
            "codex",
            json!({"hook_event_name":"UserPromptSubmit","session_id":id,"prompt":"go"}),
        );
        let boot = http(reqwest::Method::GET, "bootstrap", Value::Null);
        let sessions = boot["sessions"].as_array().unwrap();
        let session = sessions.iter().find(|s| s["paneId"] == key.pane_id());
        let session = session.unwrap()["id"].as_str().unwrap().to_owned();
        let base = format!("sessions/{session}");
        http(
            reqwest::Method::POST,
            &format!("{base}/queue"),
            json!({"action":"pause"}),
        );
        let prompt = json!({"delivery":"queue","text":"from the phone"});
        http(reqwest::Method::POST, &format!("{base}/prompt"), prompt);
        let doc = node.dir.join(format!("docs/axon-channel/{id}.md"));
        fs::write(&doc, "## Task\n\nLater\n").unwrap();
        let args = ["dispatch", &key.to_string(), doc.to_str().unwrap(), "later"];
        let receipt = node.cli(Some(&sender), &args);
        let receipt: DispatchReceipt = serde_json::from_str(&receipt).unwrap();
        assert_eq!(receipt.status, DispatchStatus::Queued);
        sent.push(receipt.dispatch_id);
    }
    node.cli(None, &["persist", &kept.to_string()]);
    let waits = |node: &Node, key: &PaneKey, sent: &str| -> (u32, u32, String) {
        let db = node.db();
        let count = |sql: &str| db.query_row(sql, [key.to_string()], |r| r.get(0)).unwrap();
        let status = "SELECT status FROM dispatches WHERE dispatch_id=?";
        (
            count("SELECT count(*) FROM delivery_queue WHERE pane_key=? AND status='queued'"),
            count("SELECT count(*) FROM paused_queues WHERE pane_key=?"),
            db.query_row(status, [sent], |r| r.get(0))
                .unwrap_or_default(),
        )
    };
    let before = (2, 1, "queued".to_owned());
    assert_eq!(waits(&node, &kept, &sent[0]), before);
    assert_eq!(waits(&node, &dropped, &sent[1]), before);
    let instance = node.pane(&kept).0;

    lose(&mut node, &[&kept, &dropped]);
    node.start_with(&[("PATH", &path)]);
    eventually("the agent is back", || {
        let sql = "SELECT 1 FROM pane_instances WHERE pane_key=? AND lifecycle_state='live'";
        node.exists(sql, &kept.to_string())
    });
    assert_ne!(node.pane(&kept).0, instance);
    eventually("its messages have moved", || {
        node.exists(
            "SELECT 1 FROM persisted_agents WHERE pane_key=? AND pending_restore=0",
            &kept.to_string(),
        )
    });
    assert_eq!(waits(&node, &kept, &sent[0]), before);
    // They belong to the program that runs now.
    let (now, moved) = (
        node.pane(&kept).0,
        "SELECT count(*) FROM delivery_queue WHERE instance_id=?",
    );
    let moved: u32 = node.db().query_row(moved, [now], |r| r.get(0)).unwrap();
    assert_eq!(moved, 2);
    // On the phone, too, as soon as the agent reports. Then the user lets it go on.
    node.started(&kept, "codex");
    let session = || {
        let boot = http(reqwest::Method::GET, "bootstrap", Value::Null);
        let mut sessions = boot["sessions"].as_array().unwrap().iter();
        sessions.find(|s| s["paneId"] == kept.pane_id()).cloned()
    };
    eventually("the phone shows them", || {
        session()
            .is_some_and(|s| s["queuePaused"] == true && s["queue"][0]["text"] == "from the phone")
    });
    let id = session().unwrap()["id"].as_str().unwrap().to_owned();
    let go_on = json!({"action":"resume"});
    http(
        reqwest::Method::POST,
        &format!("sessions/{id}/queue"),
        go_on,
    );
    eventually("the message arrives", || {
        let screen = node.cli(None, &["peek", &kept.to_string()]);
        screen.contains("from the phone")
    });
    let (queued, paused, status) = waits(&node, &dropped, &sent[1]);
    assert_eq!((queued, paused), (0, 0));
    assert_ne!(status, "queued");
    for key in [&kept, &sender] {
        node.cli(None, &["kill", &key.to_string()]);
    }
    node.stop(false);
}
