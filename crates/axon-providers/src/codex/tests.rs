use super::*;
use crate::{BackgroundTaskStatus, DetectContext, HookInstallContext, ProcNode};
use serde_json::json;
use std::{fs, io::Write, os::unix::fs::symlink};
use tempfile::TempDir;

const SAMPLE: &str = include_str!("rollout.jsonl");
const ID: &str = "11111111-2222-4333-8444-555555555555";
const MAIN: &str =
    "sessions/2026/01/01/rollout-2026-01-01T12-00-00-11111111-2222-4333-8444-555555555555.jsonl";

fn isolated() -> (TempDir, EnvMap) {
    let dir = tempfile::tempdir().unwrap();
    let env = [
        ("HOME".into(), dir.path().display().to_string()),
        ("CODEX_HOME".into(), "~/profile".into()),
        (
            "AXON_PROC_ROOT".into(),
            dir.path().join("proc").display().to_string(),
        ),
    ]
    .into();
    (dir, env)
}

fn write(root: &Path, path: &str, data: &str) -> PathBuf {
    let p = root.join(path);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(&p, data).unwrap();
    p
}

#[tokio::test]
async fn replay_and_incremental_rollout() {
    let (dir, env) = isolated();
    let path = write(&dir.path().join("profile"), MAIN, SAMPLE);
    let r = TranscriptRef {
        session_id: ID.into(),
        ..Default::default()
    };
    let anchored = CodexProvider.poll_transcript(&r, None, &env).await.unwrap();
    assert!(anchored.entries.is_empty());
    assert_eq!(anchored.source, path.display().to_string());
    let replay = CodexProvider
        .poll_transcript(&r, Some(&StreamCursor::default()), &env)
        .await
        .unwrap();
    let e = replay.entries;
    assert_eq!(
        e.iter().map(|e| e.role.as_str()).collect::<Vec<_>>(),
        [
            "user",
            "question",
            "thinking",
            "tool",
            "tool",
            "tool",
            "tool_result",
            "assistant",
            "assistant"
        ]
    );
    assert_eq!(e[0].text, "update demo\n[Image]");
    assert_eq!(e[1].text, "choose size");
    assert_eq!(e[1].questions[0].options[1].label, "64");
    assert_eq!(e[2].text, "checking demo");
    assert_eq!(e[3].tool_label, "apply_patch(demo.rs)");
    assert_eq!(e[3].tool_diffs[0].path, "demo.rs");
    assert_eq!(e[4].tool_diffs[0].deletions, 1);
    assert_eq!(e[5].tool_diffs[0].additions, 2);
    assert!(e[6].is_error);
    assert_eq!(e[6].text, "exit 1 · FAIL test");
    assert_eq!(e[7].is_final, Some(false));
    assert_eq!(e[8].is_final, Some(true));

    let (history, source) = CodexProvider.fetch_history(&r, 1, &env).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(source, anchored.source);
    assert_eq!(history[0].diff_summary.as_ref().unwrap().file_count, 3);

    let mut handle = fs::OpenOptions::new().append(true).open(path).unwrap();
    let event = json!({"type":"event_msg","payload":{
        "type":"user_message","message":"next","images":["x"],"local_images":["y"]
    }});
    write!(handle, "{event}").unwrap();
    let partial = CodexProvider
        .poll_transcript(&r, anchored.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert!(partial.entries.is_empty());
    writeln!(handle).unwrap();
    let append = CodexProvider
        .poll_transcript(&r, partial.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(append.entries.len(), 1);
    assert_eq!(append.entries[0].text, "next\n[2 images]");
}

#[tokio::test]
async fn subagent_task_history() {
    let (dir, env) = isolated();
    let path = write(
        dir.path(),
        "task.jsonl",
        concat!(
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"other","output":"{\"agent_id\":\"ordinary-data\"}"}}"#,
            "\n",
            r#"{"type":"response_item","payload":{"type":"function_call","call_id":"c1","name":"spawn_agent","arguments":{"task_name":"review"}}}"#,
            "\n",
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"{\"agent_id\":\"a1\",\"nickname\":\"agent\"}"}}"#,
            "\n",
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"c2","output":"{\"status\":{\"a1\":{\"completed\":\"ok\"}},\"timed_out\":false}"}}"#,
            "\n"
        ),
    );
    let r = TranscriptRef {
        transcript_path: path.display().to_string(),
        ..Default::default()
    };
    let (entries, _) = CodexProvider
        .fetch_history(&r, usize::MAX, &env)
        .await
        .unwrap();
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in entries.iter().flat_map(|e| &e.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].title, "review");
    assert_eq!(tasks[0].id, "a1");
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Done);
}

#[tokio::test]
async fn main_fd_lock_and_opt_in_cwd() {
    let (dir, env) = isolated();
    let home = dir.path().join("profile");
    let path = write(&home, MAIN, SAMPLE);
    let sub = write(
        &home,
        "sessions/2026/01/01/rollout-00-11111111-2222-4333-8444-555555555554.jsonl",
        r#"{"type":"session_meta","payload":{"cwd":"/workspace/demo","source":{"subagent":{}}}}"#,
    );
    let fds = dir.path().join("proc/42/fd");
    fs::create_dir_all(&fds).unwrap();
    symlink(&sub, fds.join("1")).unwrap();
    symlink(&path, fds.join("2")).unwrap();
    let main = CodexProvider
        .resolve_native_session("", 42, "", false, &env)
        .await
        .unwrap();
    assert_eq!(main.transcript_path, path.display().to_string());
    assert_eq!(main.session_id, ID);
    let shown = async || CodexProvider.shown_session(42, &env).await;
    assert_eq!(shown().await.as_deref(), Some(ID));
    // It keeps the one before `/new`, and the new one has no file yet.
    let new = async || CodexProvider.new_conversation(42, &env).await;
    let lock = write(&home, &format!("thread-writer-locks/{ID}.lock"), "");
    symlink(lock, fds.join("5")).unwrap();
    assert_eq!(new().await, None);
    let id = "11111111-2222-4333-8444-555555555559";
    let lock = write(&home, &format!("thread-writer-locks/{id}.lock"), "");
    symlink(&lock, fds.join("3")).unwrap();
    assert_eq!(shown().await, None);
    let began = lock.metadata().unwrap().modified().unwrap();
    assert_eq!(new().await, Some((id.into(), began)));
    let held = async |id| CodexProvider.held_session(42, id, &env).await;
    assert_eq!(held(ID).await.unwrap(), main);
    assert_eq!(held(id).await.unwrap().transcript_path, "");
    let subagent = "11111111-2222-4333-8444-555555555554";
    assert_eq!(held(subagent).await, None);
    // The first prompt gives it a file.
    let file = format!("sessions/2026/01/02/rollout-00-{id}.jsonl");
    let file = write(&home, &file, SAMPLE);
    assert_eq!(new().await, None, "it is an earlier one");
    symlink(&file, fds.join("4")).unwrap();
    assert_eq!(new().await, None);
    let path = file.display().to_string();
    assert_eq!(held(id).await.unwrap().transcript_path, path);
    fs::remove_file(fds.join("4")).unwrap();
    fs::remove_file(file).unwrap();
    let other = dir.path().join("proc/43/fd");
    fs::create_dir_all(&other).unwrap();
    let lock = write(&home, &format!("thread-writer-locks/{ID}.lock"), "");
    symlink(lock, other.join("1")).unwrap();
    assert_eq!(
        CodexProvider
            .resolve_native_session("", 43, "", false, &env)
            .await
            .unwrap(),
        main
    );
    let cwd = "/workspace/demo";
    assert!(
        CodexProvider
            .resolve_native_session("", 44, cwd, false, &env)
            .await
            .is_none()
    );
    assert_eq!(
        CodexProvider
            .resolve_native_session("", 44, cwd, true, &env)
            .await
            .unwrap(),
        main
    );
    let mut r = TranscriptRef {
        cwd: cwd.into(),
        ..Default::default()
    };
    assert!(
        CodexProvider
            .poll_transcript(&r, None, &env)
            .await
            .unwrap()
            .next_cursor
            .is_none()
    );
    assert_eq!(
        CodexProvider.fetch_history(&r, 0, &env).await.unwrap().1,
        main.transcript_path
    );
    r.session_id = "555555555555".into();
    assert!(
        CodexProvider
            .fetch_history(&r, 0, &env)
            .await
            .unwrap()
            .0
            .is_empty()
    );
}

#[test]
fn commands_detection_and_input() {
    let (dir, env) = isolated();
    let proc = ProcNode {
        pid: 2,
        ppid: 1,
        pgid: 1,
        tty: "pts/1".into(),
        stat: "S+".into(),
        comm: "node".into(),
        args: "node /bin/codex.js".into(),
        argv: Vec::new(),
        holds_tty: None,
        tty_raw: None,
        modes: None,
    };
    let context = DetectContext {
        pane_tty: "/dev/pts/1".into(),
        pane_pid: 1,
        process_tree: vec![proc],
        ..Default::default()
    };
    assert_eq!(
        CodexProvider.detect(&context).unwrap().provider_id,
        ProviderId::Codex
    );
    write(
        dir.path(),
        ".agents/skills/test/SKILL.md",
        "---\ndescription: local\n---\n",
    );
    write(
        dir.path(),
        "profile/skills/Test/SKILL.md",
        "---\ndescription: duplicate\n---\n",
    );
    write(
        dir.path(),
        "profile/prompts/demo.md",
        "---\ndescription: demo\n---\n",
    );
    let cmds = CodexProvider.discover_commands(user_home(&env), "", &env);
    assert_eq!(cmds.len(), 2);
    assert_eq!(cmds[0].cmd, "$test");
    assert_eq!(cmds[0].description, "local");
    assert_eq!(cmds[1].cmd, "/prompts:demo");
    assert!(
        CodexProvider
            .builtin_commands()
            .iter()
            .any(|c| c.cmd == "/model")
    );
    assert!(
        CodexProvider
            .shortcuts()
            .iter()
            .any(|s| s.tmux_keys == ["C-t"])
    );
    assert!(!CodexProvider.send_now_capability(&env).supports_trigger);
    assert_eq!(CodexProvider.dismiss_question_esc_count(2), 1);
}

#[test]
fn questions_permissions_and_legacy_hooks() {
    let raw = json!({"hook_event_name":"PreToolUse","sessionId":"id","tool_name":"request_user_input_async","tool_input":{"questions":[{"title":"choose","options":["one","two"]}]}});
    let question = CodexProvider.normalize_hook(&raw).unwrap();
    assert_eq!(question.event_type, Event::Question);
    assert_eq!(question.session_id, "id");
    assert_eq!(question.questions[0].question, "choose");
    let action = CodexProvider.normalize_hook(&json!({"hook_event_name":"PermissionRequest","tool_name":"exec_command","tool_input":{"cmd":"ls"}})).unwrap();
    assert_eq!(action.event_type, Event::Permission);
    assert_eq!(action.summary, "exec_command(ls)");
    assert!(
        CodexProvider
            .normalize_hook(&json!({"hook_event_name":"SessionEnd","reason":"resume"}))
            .is_none()
    );
    assert!(
        CodexProvider
            .normalize_hook(&json!({"hook_event_name":"PreToolUse","tool_name":"other"}))
            .is_none()
    );
    let reply = "**Done.**\n\n- one";
    for stop in [
        json!({"hook_event_name":"Stop","last_assistant_message":reply}),
        json!({"type":"agent-turn-complete","last-assistant-message":reply}),
    ] {
        let stop = CodexProvider.normalize_hook(&stop).unwrap();
        assert_eq!((stop.event_type, &*stop.summary), (Event::TurnDone, reply));
    }
    let stop = json!({"hook_event_name":"Stop","last_assistant_message":null});
    assert_eq!(CodexProvider.normalize_hook(&stop).unwrap().summary, "");
    assert_eq!(
        CodexProvider
            .normalize_hook(&json!({"type":"agent-turn-failed"}))
            .unwrap()
            .event_type,
        Event::Error
    );
}

#[test]
fn hook_ownership_and_symlinks() {
    let (dir, mut env) = isolated();
    let path = write(
        dir.path(),
        "profile/hooks.json",
        r#"{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"mine"}]}]},"foreign":true}"#,
    );
    let original: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let ctx = HookInstallContext {
        env: env.clone(),
        hook_script_path: dir.path().join("a'b.sh").display().to_string(),
    };
    assert_eq!(CodexProvider.install_hook(&ctx)[0].action, "updated");
    assert_eq!(CodexProvider.install_hook(&ctx)[0].action, "unchanged");
    let installed: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let group = &installed["hooks"]["PreToolUse"][0];
    assert_eq!(
        group["matcher"],
        "request_user_input|request_user_input_async"
    );
    assert!(
        group["hooks"][0]["command"]
            .as_str()
            .unwrap()
            .ends_with(r"a'\''b.sh' --provider codex")
    );
    assert_eq!(CodexProvider.uninstall_hook(&ctx)[0].action, "removed");
    assert_eq!(CodexProvider.uninstall_hook(&ctx)[0].action, "unchanged");
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
        original
    );
    env.remove("CODEX_HOME");
    let default = dir.path().join(".codex/hooks.json");
    fs::create_dir_all(default.parent().unwrap()).unwrap();
    symlink(&path, &default).unwrap();
    let ctx = HookInstallContext { env, ..ctx };
    assert_eq!(CodexProvider.install_hook(&ctx)[0].action, "skipped");
    assert_eq!(CodexProvider.uninstall_hook(&ctx)[0].action, "skipped");
    assert!(default.is_symlink());
}

#[tokio::test]
async fn model_config_cache_screen_and_switches() {
    let (dir, env) = isolated();
    let home = dir.path().join("other");
    let transcript = home.join(MAIN).display().to_string();
    write(
        &home,
        "config.toml",
        "model = \"gpt-demo\" # default\nmodel_reasoning_effort = 'xhigh'\n[mcp]\nmodel = 'ignored'\n",
    );
    let first = CodexProvider
        .inspect_model_state(0, "", &transcript, &env)
        .await
        .unwrap();
    assert_eq!(first.current_model_id, "gpt-demo");
    assert_eq!(first.current_effort, "xhigh");
    write(
        &home,
        "models_cache.json",
        r#"{"models":[{"slug":"hidden"},{"slug":"gpt-z","visibility":"list"},{"slug":"gpt-a","display_name":"GPT Alpha","priority":1,"visibility":"list","supported_reasoning_levels":["low",{"effort":"high"}]}]}"#,
    );
    for screen in [
        "\x1b[32mGPT Alpha / high\x1b[0m · 78%",
        "Model changed to gpt-a (high) for this conversation.",
    ] {
        let state = CodexProvider
            .inspect_model_state(0, screen, &transcript, &env)
            .await
            .unwrap();
        assert_eq!(state.current_family_id, "gpt-a");
        assert_eq!(state.current_effort, "high");
        assert_eq!(state.models.len(), 2);
        assert_eq!(state.available_efforts, ["low", "high"]);
        let model = &state.models[0];
        assert_eq!(
            CodexProvider.build_switch_model_command(model, "HIGH"),
            "/model gpt-a --reasoning=high"
        );
        assert_eq!(
            CodexProvider.build_switch_model_command(model, "medium"),
            "/model gpt-a"
        );
    }
    // Another list shows at once, also after the first was kept.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    for expected in [2, 2, 1] {
        if expected == 1 {
            write(
                &home,
                "models_cache.json",
                r#"{"models":[{"slug":"gpt-b"}]}"#,
            );
        }
        let state = CodexProvider.inspect_model_state(0, "", &transcript, &env);
        assert_eq!(state.await.unwrap().models.len(), expected);
    }
    assert_eq!(
        CodexProvider.build_switch_effort_command(" low "),
        "/model --reasoning=low"
    );
    assert!(
        CodexProvider
            .build_switch_effort_command("high\nbad")
            .is_empty()
    );
}

#[tokio::test]
async fn item_completed_file_change_and_subagent_activity_track_diffs_and_tasks() {
    let (dir, env) = isolated();
    let rows = [
        json!({
            "timestamp": "2026-12-24T11:26:19.127Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "FileChange",
                    "id": "exec-1",
                    "changes": {
                        "/repo/src/lib.rs": {
                            "type": "update",
                            "unified_diff": "@@ -10,2 +10,3 @@\n line1\n+added\n line2",
                            "move_path": null
                        },
                        "/repo/src/new.rs": {
                            "type": "add",
                            "content": "fn hello() {}\nfn world() {}\n"
                        },
                        "/repo/src/old.rs": {
                            "type": "update",
                            "unified_diff": "@@ -1,1 +1,1 @@\n-old\n+new",
                            "move_path": "/repo/src/renamed.rs"
                        }
                    }
                }
            }
        }),
        json!({
            "timestamp": "2026-12-24T11:27:00.000Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "call_1",
                    "kind": "started",
                    "agent_thread_id": "thread-sub-1",
                    "agent_path": "/root/client"
                }
            }
        }),
        json!({
            "timestamp": "2026-12-24T11:27:05.000Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "call_2",
                    "kind": "completed",
                    "agent_thread_id": "thread-sub-1",
                    "agent_path": "/root/client"
                }
            }
        }),
        json!({
            "timestamp": "2026-12-24T11:27:06.000Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "call_3",
                    "kind": "started",
                    "agent_thread_id": "thread-sub-2",
                    "agent_path": "/root/workers"
                }
            }
        }),
        json!({
            "timestamp": "2026-12-24T11:27:09.000Z",
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "item": {
                    "type": "SubAgentActivity",
                    "id": "call_4",
                    "kind": "interrupted",
                    "agent_thread_id": "thread-sub-2",
                    "agent_path": "/root/workers"
                }
            }
        }),
        json!({
            "timestamp": "2026-12-24T11:27:10.000Z",
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "all done"}]
            }
        }),
    ];
    let raw: String = rows.iter().map(|r| format!("{r}\n")).collect();
    let file = write(dir.path(), "codex-fc.jsonl", &raw);
    let r = TranscriptRef {
        transcript_path: file.display().to_string(),
        cwd: "/repo".into(),
        ..Default::default()
    };
    let (history, _) = CodexProvider.fetch_history(&r, 20, &env).await.unwrap();
    let final_msg = history.last().unwrap();
    let summary = final_msg.diff_summary.as_ref().unwrap();
    assert_eq!(summary.file_count, 3);
    assert_eq!(summary.additions, 4);
    assert_eq!(summary.deletions, 1);
    assert!(
        summary
            .files
            .iter()
            .any(|f| f.path == "src/renamed.rs" && f.status == "renamed")
    );
    assert!(
        summary
            .files
            .iter()
            .any(|f| f.path == "src/new.rs" && f.status == "added")
    );

    let (entries, _) = CodexProvider
        .fetch_history(&r, usize::MAX, &env)
        .await
        .unwrap();
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in entries.iter().flat_map(|e| &e.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 2);
    let t1 = tasks.iter().find(|t| t.id == "thread-sub-1").unwrap();
    assert_eq!(t1.title, "client");
    assert_eq!(t1.status, BackgroundTaskStatus::Done);
    let t2 = tasks.iter().find(|t| t.id == "thread-sub-2").unwrap();
    assert_eq!(t2.title, "workers");
    assert_eq!(t2.status, BackgroundTaskStatus::Error);
}

#[test]
fn a_stopped_turn_is_reported_but_not_shown() {
    let lines: Vec<_> = [
        r#"{"timestamp":"2026-12-25T18:39:00.756Z","type":"event_msg","payload":{"type":"item_completed","item":{"type":"UserMessage","content":[{"type":"text","text":"go"}]}}}"#,
        r#"{"timestamp":"2026-12-25T18:39:02.812Z","type":"event_msg","payload":{"type":"turn_aborted","reason":"interrupted"}}"#,
        r#"{"timestamp":"2026-12-25T18:39:03.000Z","type":"event_msg","payload":{"type":"turn_aborted","reason":"replaced"}}"#,
    ]
    .iter()
    .enumerate()
    .map(|(i, text)| crate::transcript_io::RawLine {
        offset: i as u64,
        text: (*text).into(),
    })
    .collect();
    let roles = |entries: Vec<ChatEntry>| entries.into_iter().map(|e| e.role).collect::<Vec<_>>();
    assert_eq!(
        roles(super::history::parse_live(&lines)),
        ["user", crate::INTERRUPT]
    );
    assert_eq!(roles(super::history::parse_indexed(&lines)), ["user"]);
}

#[test]
fn knows_the_process_that_terminals_share() {
    for (line, is) in [
        (
            "/x/bin/codex app-server --listen unix:// --managed-daemon",
            true,
        ),
        ("codex app-server --listen=unix:///tmp/s", true),
        ("codex-x86_64 app-server --analytics --listen unix://", true),
        ("codex -c a=b app-server --listen unix:///tmp/s", true),
        // That of an editor, the one that updates it, and a terminal.
        ("codex app-server", false),
        ("codex app-server --listen stdio://", false),
        ("codex app-server daemon pid-update-loop", false),
        ("codex", false),
        ("codex --remote unix:///tmp/s", false),
        ("node app-server --listen unix://", false),
        ("", false),
    ] {
        let argv: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
        assert_eq!(super::is_shared_process(&argv), is, "{line}");
    }
}

const SUBAGENT: &str = "11111111-2222-4333-8444-555555555554";

/// The file of a subagent, as 0.180.0 begins it.
fn subagent_file(home: &Path) -> PathBuf {
    let meta = json!({"type": "session_meta", "payload": {
        "session_id": ID, "id": SUBAGENT, "parent_thread_id": ID, "cwd": "/workspace/demo",
        "source": {"subagent": {"thread_spawn": {"parent_thread_id": ID, "depth": 1,
            "agent_path": "/root/alpha"}}},
        "thread_source": "subagent"}});
    let path = format!("sessions/2026/01/01/rollout-2026-01-01T12-00-05-{SUBAGENT}.jsonl");
    write(home, &path, &format!("{meta}\n"))
}

#[test]
fn a_subagent_reports_only_its_tools_and_requests() {
    let (dir, _env) = isolated();
    let home = dir.path().join("profile");
    let (main, sub) = (write(&home, MAIN, SAMPLE), subagent_file(&home));
    let hook = |event: &str, file: &Path, agent: Option<&str>| {
        let mut raw = json!({"hook_event_name": event, "session_id": ID, "transcript_path": file,
            "cwd": "/workspace/demo", "tool_name": "Bash", "tool_input": {"command": "ls"}});
        if let Some(agent) = agent {
            raw["agent_id"] = agent.into();
        }
        CodexProvider.normalize_hook(&raw)
    };
    for event in ["PostToolUse", "PermissionRequest"] {
        // The second one is known only by its file.
        for agent in [Some(SUBAGENT), None] {
            let hook = hook(event, &sub, agent).unwrap();
            assert_eq!(hook.session_id, ID, "{event}");
            assert_eq!((&*hook.transcript_path, &*hook.cwd), ("", ""), "{event}");
        }
        let hook = hook(event, &main, None).unwrap();
        assert_eq!(hook.transcript_path, main.display().to_string());
        assert_eq!(hook.cwd, "/workspace/demo");
    }
    let turns = [
        "SessionStart",
        "UserPromptSubmit",
        "Stop",
        "Interrupt",
        "SessionEnd",
    ];
    for event in turns {
        assert!(hook(event, &main, None).is_some(), "{event}");
        assert!(hook(event, &sub, None).is_none(), "{event}");
        assert!(hook(event, &sub, Some(SUBAGENT)).is_none(), "{event}");
    }
}

#[tokio::test]
async fn a_subagent_is_never_the_session_of_a_process() {
    let (dir, env) = isolated();
    let home = dir.path().join("profile");
    let (main, sub) = (write(&home, MAIN, SAMPLE), subagent_file(&home));
    let fds = dir.path().join("proc/42/fd");
    fs::create_dir_all(&fds).unwrap();
    let native = async || {
        CodexProvider
            .resolve_native_session("", 42, "", false, &env)
            .await
    };
    let lock = |id: &str| write(&home, &format!("thread-writer-locks/{id}.lock"), "");
    symlink(&sub, fds.join("1")).unwrap();
    assert_eq!(native().await, None);
    symlink(lock(SUBAGENT), fds.join("2")).unwrap();
    assert_eq!(native().await, None);
    symlink(lock(ID), fds.join("3")).unwrap();
    let found = native().await.unwrap();
    assert_eq!(found.session_id, ID);
    assert_eq!(found.transcript_path, main.display().to_string());
}

#[tokio::test]
async fn the_file_of_a_subagent_is_not_read_for_that_of_its_session() {
    let (dir, env) = isolated();
    let home = dir.path().join("profile");
    let (main, sub) = (write(&home, MAIN, SAMPLE), subagent_file(&home));
    let mut r = TranscriptRef {
        session_id: ID.into(),
        transcript_path: sub.display().to_string(),
        ..Default::default()
    };
    let source = async |r: &TranscriptRef| CodexProvider.fetch_history(r, 0, &env).await.unwrap().1;
    assert_eq!(source(&r).await, main.display().to_string());
    fs::remove_file(&main).unwrap();
    assert_eq!(source(&r).await, "");
    // Its own conversation can be read, for example from the history.
    r.session_id = SUBAGENT.into();
    assert_eq!(source(&r).await, sub.display().to_string());
}
