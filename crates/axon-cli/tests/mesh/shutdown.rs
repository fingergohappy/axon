//! The daemon is asked to stop while it writes, and each write takes long,
//! as on a slow disk.
use super::*;

/// Makes each change of this table take so long.
fn slow_down(node: &Node, table: &str, pause: Duration) -> Connection {
    let database = Connection::open(node.dir.join("axon.db")).unwrap();
    database.busy_timeout(WAIT).unwrap();
    let count = |to: u64| {
        format!(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<{to})
             SELECT count(*) FROM n"
        )
    };
    let start = Instant::now();
    let counted: u64 = database
        .query_row(&count(200_000), [], |r| r.get(0))
        .unwrap();
    let to = counted * pause.as_millis() as u64 / start.elapsed().as_millis().max(1) as u64;
    let slow = format!(
        "CREATE VIEW slow_count AS {};
         CREATE TRIGGER slow_insert AFTER INSERT ON {table} BEGIN SELECT * FROM slow_count; END;
         CREATE TRIGGER slow_update AFTER UPDATE ON {table} BEGIN SELECT * FROM slow_count; END;",
        count(to)
    );
    database.execute_batch(&slow).unwrap();
    database
}

/// Asks the daemon to stop, and tells how it ends and after what time.
fn end(node: &mut Node) -> (std::process::ExitStatus, Duration) {
    let mut child = node.daemon.take().unwrap();
    let start = Instant::now();
    // SAFETY: this unreaped child is the daemon started by this node.
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
    (child.wait().unwrap(), start.elapsed())
}

/// The same while it writes to a slow table.
fn stop_during(node: &mut Node, table: &str, pause: Duration, write: impl FnOnce()) {
    let database = slow_down(node, table, pause);
    write();
    sleep(Duration::from_millis(300));
    let (status, took) = end(node);
    assert!(status.success());
    assert!(took > pause / 4, "nothing was written");
    database
        .execute_batch("DROP TRIGGER slow_insert; DROP TRIGGER slow_update; DROP VIEW slow_count")
        .unwrap();
}

/// Four answers, stored one after the other. The other work of the daemon has 6 s
/// for its end. The last answer comes after that.
#[test]
#[cfg(target_os = "linux")] // launchd does not wait for so long.
fn what_agents_have_written_is_stored_before_the_end() {
    let root = crate::guard::tempdir();
    let mut node = Node::configure(root.path(), "alpha", free_tcp(), "");
    node.start();
    let first = node.agent_named("claude");
    let command = "stty raw -echo; printf '› \\r\\n'; exec ./claude";
    let mut keys = vec![first];
    for _ in 0..3 {
        let key = node.cli(None, &["new", "--cmd", command]).parse().unwrap();
        node.started(&key, "claude");
        keys.push(key);
    }
    let panes = keys.into_iter().map(|key| {
        let file = node.dir.join(format!("{}.jsonl", key.pane_id()));
        fs::write(&file, "").unwrap();
        for event in ["SessionStart", "UserPromptSubmit"] {
            let payload = json!({
                "hook_event_name": event, "session_id": key.pane_id(),
                "transcript_path": file, "cwd": node.dir,
            });
            node.hook(&key, "claude", payload);
        }
        (key.to_string(), file)
    });
    let panes: Vec<_> = panes.collect();
    let is = |node: &Node, status: &str| {
        let query = format!("SELECT 1 FROM sessions WHERE status='{status}' AND pane_key=?");
        panes.iter().all(|(key, _)| node.exists(&query, key))
    };
    assert!(is(&node, "running"));
    stop_during(&mut node, "sessions", Duration::from_millis(2500), || {
        for (_, file) in &panes {
            let line = r#"{"type":"assistant","message":{"stop_reason":"end_turn","content":"the answer"}}"#;
            fs::write(file, format!("{line}\n")).unwrap();
        }
    });
    assert!(is(&node, "idle"), "not all answers are stored");
    node.start();
    assert!(is(&node, "idle"));
}

#[test]
fn what_the_user_has_changed_is_stored_before_the_end() {
    let root = crate::guard::tempdir();
    let mut node = Node::configure(root.path(), "alpha", free_tcp(), "");
    node.start();
    let url = format!("http://{}/v1/panes/{}", node.addr, node.agent());
    let request = node.http.patch(url).bearer_auth(TOKEN);
    let request = request.json(&json!({"displayName": "a new name"}));
    let mut client = None;
    stop_during(&mut node, "pane_meta", Duration::from_millis(800), || {
        client = Some(std::thread::spawn(|| request.send().unwrap().status()));
    });
    assert_eq!(client.unwrap().join().unwrap(), StatusCode::OK);
    node.start();
    assert!(node.cli(None, &["tree"]).contains("a new name"));
}

/// Longer than any end may take.
const FOR_EVER: Duration = Duration::from_secs(150);
/// When launchd and systemd kill it. That would look like a crash, and an update
/// would wait for it.
const KILLED: Duration = Duration::from_secs(if cfg!(target_os = "macos") { 5 } else { 45 });

#[test]
fn a_write_that_hangs_does_not_keep_the_daemon() {
    let root = crate::guard::tempdir();
    let mut node = Node::configure(root.path(), "alpha", free_tcp(), "");
    node.start();
    let key = node.agent();
    let file = node.dir.join("talk.jsonl");
    fs::write(&file, "").unwrap();
    for event in ["SessionStart", "UserPromptSubmit"] {
        let payload = json!({
            "hook_event_name": event, "session_id": "talk",
            "transcript_path": file, "cwd": node.dir,
        });
        node.hook(&key, "claude", payload);
    }
    let _database = slow_down(&node, "sessions", FOR_EVER);
    let line =
        r#"{"type":"assistant","message":{"stop_reason":"end_turn","content":"the answer"}}"#;
    fs::write(&file, format!("{line}\n")).unwrap();
    // The reader looks every two seconds.
    sleep(Duration::from_secs(3));
    let (status, took) = end(&mut node);
    assert!(took < KILLED, "{took:?}");
    assert!(took > Duration::from_secs(2), "nothing was written");
    assert!(status.success());
}

/// Its own runtime does not come as far as to hear of the wish.
#[test]
fn a_start_that_hangs_can_be_stopped() {
    let root = crate::guard::tempdir();
    let mut node = Node::configure(root.path(), "alpha", free_tcp(), "");
    node.start();
    node.agent();
    node.stop(false);
    let _database = slow_down(&node, "pane_instances", FOR_EVER);
    let mut command = node.command();
    let command = command.args(["daemon", "--config", "config.toml"]);
    node.daemon = Some(command.spawn().unwrap());
    sleep(Duration::from_secs(2));
    let health = format!("http://{}/v1/health", node.addr);
    let health = node.http.get(health).timeout(Duration::from_secs(1));
    assert!(health.send().is_err(), "it has started");
    let (status, took) = end(&mut node);
    assert!(took < KILLED, "{took:?}");
    assert_eq!(status.code(), Some(1));
}

/// The guard of the tests finds what has lost its shim and does not want to end,
/// by its folder or by its command.
#[test]
fn nothing_outlives_a_test_that_was_killed() {
    const STAYS: &str = "trap '' HUP TERM; echo; while :; do sleep 1; done";
    let dir = tempfile::tempdir().unwrap();
    let guard = crate::guard::Guard::of(dir.path());
    let mut by_folder = Command::new("/bin/sh");
    by_folder.current_dir(dir.path());
    let name = dir.path().join("name");
    let mut by_command = Command::new("/bin/sh");
    by_command.args(["-c", STAYS, name.to_str().unwrap()]);
    let mut all = [by_folder.args(["-c", STAYS]), &mut by_command].map(|command| {
        let command = command.stdin(Stdio::null()).stdout(Stdio::piped());
        let mut child = command.spawn().unwrap();
        // It has set its trap.
        let mut line = [0];
        std::io::Read::read_exact(child.stdout.as_mut().unwrap(), &mut line).unwrap();
        child
    });
    guard.left_alone();
    let ended = all.each_mut().map(|child| {
        let ended = child.try_wait().unwrap().is_some();
        let _ = child.kill();
        let _ = child.wait();
        ended
    });
    assert_eq!(ended, [true, true], "by its folder, by its command");
}
