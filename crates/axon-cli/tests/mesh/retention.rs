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
    local.send(Payload::Input(b"\x1b[2J\x1b[Hidle\r".to_vec()));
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
