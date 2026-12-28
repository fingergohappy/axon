//! The daemon is asked to stop while it writes, and each write takes long,
//! as on a slow disk.
use super::*;

/// Makes each change of this table take so long, asks the daemon to stop while it
/// writes, and waits for its end.
fn stop_during(node: &mut Node, table: &str, pause: Duration, write: impl FnOnce()) {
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
    write();
    sleep(Duration::from_millis(300));
    let mut child = node.daemon.take().unwrap();
    let start = Instant::now();
    // SAFETY: this unreaped child is the daemon started by this node.
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
    assert!(child.wait().unwrap().success());
    assert!(start.elapsed() > pause / 4, "nothing was written");
    database
        .execute_batch("DROP TRIGGER slow_insert; DROP TRIGGER slow_update; DROP VIEW slow_count")
        .unwrap();
}

/// Four answers, stored one after the other. The other work of the daemon has 6 s
/// for its end. The last answer comes after that.
#[test]
#[cfg(target_os = "linux")] // launchd does not wait for so long.
fn what_agents_have_written_is_stored_before_the_end() {
    let root = tempfile::tempdir().unwrap();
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
    let root = tempfile::tempdir().unwrap();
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
