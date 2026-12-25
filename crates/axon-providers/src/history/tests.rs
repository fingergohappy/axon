use super::*;
use ProviderId::*;
use serde_json::json;
use std::{os::unix::fs::symlink, time::UNIX_EPOCH};
use tempfile::TempDir;

const CLAUDE: &str = ".claude/projects/-demo";
const CODEX: &str = ".codex/sessions/2026/02/02/sample.jsonl";
const AGY: &str = ".gemini/antigravity-cli/brain/agy1/.system_generated/logs/transcript.jsonl";
const PI: &str = ".pi/agent/sessions/demo/sample.jsonl";

fn home() -> (TempDir, EnvMap) {
    let tmp = TempDir::new().unwrap();
    let env = EnvMap::from([("HOME".into(), tmp.path().display().to_string())]);
    (tmp, env)
}

fn write(home: &TempDir, path: &str, contents: &str, mtime: u64) -> PathBuf {
    let path = home.path().join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, contents).unwrap();
    File::open(&path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(mtime))
        .unwrap();
    path
}

#[test]
fn browse_native_transcripts_newest_first() {
    let (home, env) = home();
    write(
        &home,
        &format!("{CLAUDE}/a-1.jsonl"),
        include_str!("../claude/transcript.jsonl"),
        110,
    );
    write(&home, CODEX, include_str!("../codex/rollout.jsonl"), 108);
    let agy = write(&home, AGY, include_str!("../agy/transcript.jsonl"), 109);
    write(&home, PI, include_str!("../pi/transcript.jsonl"), 111);
    let (sessions, truncated) = scan(&env, "test", None, "", 10, 2);
    assert!(!truncated);
    let rows: Vec<_> = sessions
        .iter()
        .map(|(s, _)| {
            assert_eq!(s.host_id, "test");
            assert!(valid_resume_command(s));
            (
                s.provider,
                s.title.as_str(),
                s.cwd.as_str(),
                s.last_messages
                    .iter()
                    .map(|m| m.text.as_str())
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (
                Pi,
                "Change demo files",
                "/work/demo",
                vec!["Editing.", "Finished."]
            ),
            (
                Claude,
                "Review this file",
                "",
                vec!["Applying patch", "Check the patch"]
            ),
            (Agy, "first", "", vec!["Choose", "Done..."]),
            (
                Codex,
                "update demo",
                "/workspace/demo",
                vec!["retrying", "done"]
            )
        ]
    );
    assert_eq!(sessions[2].1, agy);
    assert_eq!(sessions[2].0.resume_command, "agy --resume agy1");
    assert_eq!(
        sessions[0].0.last_messages[0]
            .timestamp
            .unwrap()
            .timestamp(),
        1767225601
    );
    assert_eq!(sessions[3].0.updated_at.timestamp(), 108);
    let (result, truncated) = scan(&env, "test", Some(Claude), "", 1, 0);
    assert!(!truncated);
    assert_eq!(result.len(), 1);
    assert!(result[0].0.last_messages.is_empty());
    assert_eq!(result[0].0.resume_command, "claude --resume a-1");
    assert!(scan(&env, "test", Some(OpenCode), "", 10, 1).0.is_empty());
    let (recent, truncated) = scan(&env, "test", None, "", 2, 2);
    assert!(truncated);
    assert_eq!(recent, sessions[..2]);
    let (hits, truncated) = scan(&env, "test", None, "demo", 1, 0);
    assert!(truncated);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0.provider, Pi);
    let (hits, truncated) = scan(&env, "test", None, "demo", 10, 0);
    assert!(!truncated);
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[1].0.provider, Codex);
}

#[test]
fn search_only_readable_messages_and_metadata() {
    let (home, env) = home();
    let user = json!({"type":"user","cwd":"/one\u{85}two","message":{"content":[{"type":"image","source":{"data":"secretBase64"}},{"type":"text","text":"First\tuser"}]}});
    let reply = json!({"type":"assistant","message":{"content":[{"type":"thinking","thinking":"thought"},{"type":"text","text":format!("{}\u{85}中\nÉ.+结果{}", "前".repeat(300),"尾".repeat(300))}]}});
    let last = json!({"type":"assistant","message":{"content":format!("{}done", " ".repeat(300))}});
    let logs = format!("{user}\n{reply}\n{last}\n");
    write(&home, &format!("{CLAUDE}/safe.jsonl"), &logs, 20);
    for q in [
        "secretBase64",
        "source",
        "message",
        "thought",
        "type",
        "É..",
    ] {
        assert!(scan(&env, "test", None, q, 1, 0).0.is_empty(), "{q}");
    }
    let (hits, truncated) = scan(&env, "test", None, "é.+结", 1, 2);
    assert!(!truncated);
    let s = &hits[0].0;
    assert_eq!(s.title, "First user");
    assert_eq!(s.cwd, "/one two");
    assert_eq!(s.last_messages[0].text.chars().count(), 240);
    assert_eq!(s.last_messages[1].text, "done");
    assert_eq!(s.match_snippet.chars().count(), 240);
    assert!(s.match_snippet.contains(" 中 É"));
    assert!(!s.match_snippet.contains(char::is_control));
    assert_eq!(&s.match_snippet[s.match_start..s.match_end], "É.+结");
    for q in ["sAFe", "one twO", "First user"] {
        assert_eq!(scan(&env, "test", None, q, 1, 0).0.len(), 1, "{q}");
    }
}

#[test]
fn huge_header_oversized_record_and_dual_codex_message_forms() {
    let (home, env) = home();
    let meta = json!({"type":"session_meta","payload":{"id":"native_id","cwd":"/work","instructions":"X".repeat(HEAD*2)}});
    let context = json!({"type":"turn_context","payload":{"extra":"x".repeat(HEAD+1)}});
    let oversized = json!({"type":"event_msg","payload":{"type":"user_message","message":format!("skip_me{}","a".repeat(LINE as usize))}});
    let logs = format!("{meta}\n{context}\n{oversized}\n")
        + r#"{"type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":"first"}}}
{"type":"event_msg","payload":{"type":"user_message","message":"second"}}
{"type":"response_item","payload":{"type":"message","role":"user","content":"second"}}
{"type":"event_msg","payload":{"type":"agent_message","message":"hello"}}
{"type":"response_item","payload":{"type":"message","role":"assistant","content":"hello"}}
{"type":"event_msg","payload":{"type":"agent_message","message":"finish"}}
"#;
    write(&home, CODEX, &logs, 100);
    let (hits, truncated) = scan(&env, "test", None, "HELLO", 5, 4);
    assert!(!truncated);
    assert_eq!(hits.len(), 1);
    let s = &hits[0].0;
    assert_eq!(s.resume_command, "codex resume native_id");
    assert_eq!(s.title, "first");
    assert_eq!(
        s.last_messages
            .iter()
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        ["first", "second", "hello", "finish"]
    );
    assert!(scan(&env, "test", None, "skip_me", 1, 1).0.is_empty());
}

#[test]
fn invalid_ids_unreadable_files_and_links() {
    for id in [
        "",
        "--dangerously-skip-permissions",
        "-p",
        ".",
        "..",
        "a..b",
        "evil.jsonl",
        ".hidden",
        "_hidden",
        "bad id",
        "x;ls",
        "a/b",
        "\n",
        "$HOME",
        "中",
        &"x".repeat(129),
    ] {
        assert!(resume_command(Codex, id).is_none(), "{id}");
    }
    assert!(resume_command(Claude, &"x".repeat(128)).is_some());
    assert_eq!(
        resume_command(OpenCode, "X-1.z_").as_deref(),
        Some("opencode --session X-1.z_")
    );
    let (home, env) = home();
    let log = include_str!("../claude/transcript.jsonl");
    write(&home, &format!("{CLAUDE}/bad;id.jsonl"), log, 100);
    write(&home, &format!("{CLAUDE}/corrupt.jsonl"), "invalid", 102);
    write(&home, &format!("{CLAUDE}/empty.jsonl"), "", 102);
    write(
        &home,
        &format!("{CLAUDE}/system.jsonl"),
        r#"{"type":"system","message":{"content":"ignore"}}"#,
        103,
    );
    let target = write(&home, "private.jsonl", log, 104);
    symlink(target, home.path().join(CLAUDE).join("linked.jsonl")).unwrap();
    write(
        &home,
        PI,
        &include_str!("../pi/transcript.jsonl").replace("redacted-id", "unsafe;id"),
        105,
    );
    assert!(scan(&env, "test", None, "", 10, 2).0.is_empty());
    assert!(scan(&EnvMap::new(), "test", None, "", 10, 2).0.is_empty());
    write(&home, &format!("{CLAUDE}/ok.jsonl"), log, 1);
    let (mut hits, truncated) = scan(&env, "test", None, "", 1, 2);
    assert!(!truncated);
    let s = &mut hits[0].0;
    assert!(valid_resume_command(s));
    s.resume_command.push_str(";id");
    assert!(!valid_resume_command(s));
}

#[test]
fn browse_stops_after_five_hundred_candidates_including_empty_files() {
    let (home, env) = home();
    let log = include_str!("../claude/transcript.jsonl");
    // In descending mtime order, good sessions are at positions 500 and 501.
    for i in 1..=1002 {
        let body = match i {
            502 | 503 => log,
            _ if i % 2 == 0 => "",
            _ => "invalid",
        };
        write(&home, &format!("{CLAUDE}/s{i}.jsonl"), body, i);
    }
    for query in ["", "review"] {
        let (hits, truncated) = scan(&env, "test", None, query, 10, 0);
        assert!(truncated);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0.native_session_id, "s503");
    }
}

#[test]
fn codex_uses_only_visible_user_events() {
    let (home, env) = home();
    let (meta, rest) = include_str!("../codex/rollout.jsonl")
        .split_once('\n')
        .unwrap();
    let synthetic = json!({"type":"response_item","payload":{"type":"message","role":"user",
        "content":[{"type":"input_text","text":"<collaboration_mode>hidden</collaboration_mode>"}]}});
    let logs = format!("{meta}\n{synthetic}\n{rest}");
    write(&home, CODEX, &logs, 1);
    let (hits, _) = scan(&env, "test", None, "", 1, 10);
    let session = &hits[0].0;
    assert_eq!(session.title, "update demo");
    assert_eq!(
        session
            .last_messages
            .iter()
            .filter(|m| m.role == "user")
            .map(|m| m.text.as_str())
            .collect::<Vec<_>>(),
        ["update demo"]
    );
    for query in ["duplicate", "collaboration_mode", "hidden"] {
        assert!(
            scan(&env, "test", None, query, 1, 10).0.is_empty(),
            "{query}"
        );
    }
}

#[test]
fn claude_tail_metadata_is_searchable_even_without_preview() {
    let (home, env) = home();
    let first = json!({"type":"user","cwd":"/tail/work","message":{"content":"a".repeat(HEAD+10)}});
    let log = format!("{first}\n")
        + r#"{"type":"custom-title","customTitle":"old-title"}
{"type":"custom-title","customTitle":"Latest\nname"}
{"type":"assistant","message":{"content":"done"}}
"#;
    write(&home, &format!("{CLAUDE}/test.jsonl"), &log, 1);
    for (query, tail) in [("", 1), ("latest name", 0), ("/tail/work", 0)] {
        let (hits, _) = scan(&env, "test", None, query, 1, tail);
        let s = &hits[0].0;
        assert_eq!(s.title, "Latest name");
        assert_eq!(s.cwd, "/tail/work");
        assert_eq!(s.last_messages.len(), tail);
        assert_eq!(
            s.match_snippet[s.match_start..s.match_end].to_lowercase(),
            query
        );
    }
    assert!(scan(&env, "test", None, "old-title", 1, 1).0.is_empty());

    // A complete head can already have a title and cwd. Keep that cwd,
    // but override the first prompt with the most recent rename.
    let log = r#"{"type":"user","cwd":"/original","message":{"content":"prompt"}}
{"type":"assistant","cwd":"/later","message":{"content":"reply"}}
{"type":"custom-title","customTitle":"renamed"}
"#;
    write(&home, &format!("{CLAUDE}/test.jsonl"), log, 2);
    let (hits, _) = scan(&env, "test", None, "renamed", 1, 0);
    assert_eq!(hits[0].0.title, "renamed");
    assert_eq!(hits[0].0.cwd, "/original");
}

#[test]
fn agy_falls_back_to_full_only_when_primary_is_missing() {
    let (home, env) = home();
    let full = write(
        &home,
        &AGY.replace("transcript.", "transcript_full."),
        include_str!("../agy/transcript_full.jsonl"),
        5,
    );
    let (hits, _) = scan(&env, "test", Some(Agy), "both tasks", 10, 1);
    assert_eq!(hits[0].0.native_session_id, "agy1");
    assert_eq!(hits[0].1, full);
    let primary = write(&home, AGY, include_str!("../agy/transcript.jsonl"), 1);
    let (hits, _) = scan(&env, "test", Some(Agy), "", 10, 1);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].1, primary);
}

#[cfg(unix)]
#[test]
fn refuses_leaf_replaced_by_symlink_after_discovery() {
    let (home, _) = home();
    let path = write(&home, &format!("{CLAUDE}/valid.jsonl"), "initial", 1);
    let mut candidates = vec![];
    let deadline = Instant::now() + SCAN_TIME;
    discover(
        path.parent().unwrap(),
        Claude,
        0,
        deadline,
        &BTreeMap::new(),
        &mut candidates,
    );
    let target = write(
        &home,
        "real.jsonl",
        include_str!("../claude/transcript.jsonl"),
        1,
    );
    fs::remove_file(path.clone()).unwrap();
    symlink(target, path).unwrap();
    assert!(candidates[0].read("test", 1, None, deadline).is_none());
}

#[test]
fn c1_inside_match_advances_offsets_by_normalized_bytes() {
    let re = Regex::new("\u{0085}a").unwrap();
    let (text, start, end) = snippet(&re, "\u{0085}a中").unwrap();
    assert_eq!(text, " a中");
    assert_eq!(text.get(start..end), Some(" a"));
}

#[test]
fn codex_subagents_are_skipped_without_consuming_max_files_budget() {
    let (home, env) = home();
    // Write 1 older real main Codex session (mtime = 1).
    let main_log = include_str!("../codex/rollout.jsonl");
    write(
        &home,
        ".codex/sessions/2026/04/01/rollout-main.jsonl",
        main_log,
        1,
    );

    // Write MAX_FILES + 20 newer Codex subagent files (half via source.subagent,
    // half via parent_thread_id). None should appear and none should crowd out main!
    for i in 0..(MAX_FILES + 20) {
        let meta = if i % 2 == 0 {
            json!({
                "type": "session_meta",
                "payload": {
                    "id": format!("sub-a-{i}"),
                    "cwd": "/tmp/sub",
                    "source": {"subagent": {"thread_spawn": {"parent_thread_id": "root"}}}
                }
            })
        } else {
            json!({
                "type": "session_meta",
                "payload": {
                    "id": format!("sub-b-{i}"),
                    "cwd": "/tmp/sub",
                    "parent_thread_id": "root"
                }
            })
        };
        let body = format!(
            "{meta}\n{}\n",
            json!({"type":"event_msg","payload":{"type":"user_message","message":"subagent prompt"}})
        );
        write(
            &home,
            &format!(".codex/sessions/2026/04/02/rollout-sub-{i}.jsonl"),
            &body,
            (i + 10) as u64,
        );
    }

    let (hits, truncated) = scan(&env, "test", Some(Codex), "", 10, 1);
    assert!(!truncated);
    assert_eq!(hits.len(), 1, "only the main Codex session should appear");
    assert_eq!(hits[0].0.title, "update demo");
}

#[test]
fn non_default_config_dirs_are_preserved_in_history_resume_command() {
    let (home, mut env) = home();
    let claude_log = include_str!("../claude/transcript.jsonl");
    // 1. Default ~/.claude produces plain `claude --resume`.
    write(&home, &format!("{CLAUDE}/def-1.jsonl"), claude_log, 10);
    // 2. Discovered ~/.claude-work (with settings.json) includes CLAUDE_CONFIG_DIR.
    write(&home, ".claude-work/settings.json", "{}", 11);
    write(
        &home,
        ".claude-work/projects/-demo/work-1.jsonl",
        claude_log,
        20,
    );
    // 3. Explicit CLAUDE_CONFIG_DIR with spaces is POSIX single-quoted.
    let spaced = home.path().join("my claude");
    env.insert(
        "CLAUDE_CONFIG_DIR".into(),
        spaced.to_string_lossy().into_owned(),
    );
    write(
        &home,
        "my claude/projects/-demo/space-1.jsonl",
        claude_log,
        30,
    );

    let (hits, truncated) = scan(&env, "test", Some(Claude), "", 10, 0);
    assert!(!truncated);
    assert_eq!(hits.len(), 3);
    assert!(hits.iter().all(|(s, _)| valid_resume_command(s)));
    assert_eq!(
        hits[0].0.resume_command,
        format!(
            "CLAUDE_CONFIG_DIR='{}' claude --resume space-1",
            spaced.display()
        )
    );
    assert_eq!(
        hits[1].0.resume_command,
        format!(
            "CLAUDE_CONFIG_DIR={} claude --resume work-1",
            home.path().join(".claude-work").display()
        )
    );
    assert_eq!(hits[2].0.resume_command, "claude --resume def-1");

    // 4. Custom CODEX_HOME includes CODEX_HOME prefix.
    let codex_alt = home.path().join("codex-alt");
    env.insert(
        "CODEX_HOME".into(),
        codex_alt.to_string_lossy().into_owned(),
    );
    write(
        &home,
        "codex-alt/sessions/2026/02/02/sample.jsonl",
        include_str!("../codex/rollout.jsonl"),
        40,
    );
    let (codex_hits, _) = scan(&env, "test", Some(Codex), "", 10, 0);
    assert_eq!(codex_hits.len(), 1);
    assert!(valid_resume_command(&codex_hits[0].0));
    assert_eq!(
        codex_hits[0].0.resume_command,
        format!(
            "CODEX_HOME={} codex resume 11111111-2222-4333-8444-555555555555",
            codex_alt.display()
        )
    );

    // 5. Custom PI_CODING_AGENT_DIR + PI_CODING_AGENT_SESSION_DIR.
    let pi_agent = home.path().join("pi-agent");
    let pi_sess = home.path().join("pi sessions");
    env.insert(
        "PI_CODING_AGENT_DIR".into(),
        pi_agent.to_string_lossy().into_owned(),
    );
    env.insert(
        "PI_CODING_AGENT_SESSION_DIR".into(),
        pi_sess.to_string_lossy().into_owned(),
    );
    write(
        &home,
        "pi sessions/demo/sample.jsonl",
        include_str!("../pi/transcript.jsonl"),
        50,
    );
    let (pi_hits, _) = scan(&env, "test", Some(Pi), "", 10, 0);
    assert_eq!(pi_hits.len(), 1);
    assert!(valid_resume_command(&pi_hits[0].0));
    assert_eq!(
        pi_hits[0].0.resume_command,
        format!(
            "PI_CODING_AGENT_DIR={} PI_CODING_AGENT_SESSION_DIR='{}' pi --session redacted-id",
            pi_agent.display(),
            pi_sess.display()
        )
    );
}
