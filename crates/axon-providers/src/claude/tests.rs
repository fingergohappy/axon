use super::*;
use crate::{BackgroundTaskKind, BackgroundTaskStatus};
use serde_json::json;
use std::{fs::OpenOptions, io::Write, path::PathBuf};
use tempfile::TempDir;

const SAMPLE: &str = include_str!("transcript.jsonl");

fn isolated() -> (TempDir, EnvMap) {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvMap::from([("HOME".into(), temp.path().display().to_string())]);
    (temp, env)
}

fn write(root: &Path, path: &str, contents: &str) -> PathBuf {
    let file = root.join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, contents).unwrap();
    file
}

#[tokio::test]
async fn anchor_append_partial_truncate_and_replay() {
    let (tmp, env) = isolated();
    let file = write(tmp.path(), ".claude/projects/-demo/sample.jsonl", SAMPLE);
    let r = TranscriptRef {
        cwd: "/demo".into(),
        session_id: "sample".into(),
        ..Default::default()
    };
    let p = ClaudeProvider;
    let anchored = p.poll_transcript(&r, None, &env).await.unwrap();
    assert!(anchored.entries.is_empty());
    assert_eq!(anchored.source, file.to_string_lossy());
    assert_eq!(anchored.next_cursor.unwrap().offset, SAMPLE.len() as u64);
    let polled = p
        .poll_transcript(&r, Some(&StreamCursor::default()), &env)
        .await
        .unwrap();
    let (entries, source) = p.fetch_history(&r, 0, &env).await.unwrap();
    let mut replay = polled.entries.clone();
    crate::turn_diff::attach_summaries(&mut replay, &r.cwd);
    assert_eq!(entries, replay);
    assert_eq!(
        entries
            .last()
            .unwrap()
            .diff_summary
            .as_ref()
            .unwrap()
            .summary,
        "demo.txt"
    );
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in entries.iter().flat_map(|e| &e.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, "sample");
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Done);
    assert_eq!(source, file.to_string_lossy());
    assert_eq!(
        entries.iter().map(|e| e.role.as_str()).collect::<Vec<_>>(),
        [
            "user",
            "thinking",
            "question",
            "tool",
            "tool_result",
            "background",
            "assistant",
            "tool",
            "tool_result",
            "assistant"
        ]
    );
    assert_eq!(entries[0].text, "Review this file");
    assert_eq!(entries[1].text, "Check options");
    assert_eq!(entries[2].text, "Choose a mode");
    assert!(entries[2].questions[0].multi_select);
    assert_eq!(entries[2].questions[0].options[1].label, "B");
    assert_eq!(entries[3].tool_label, "Agent(Review sample)");
    for (index, action) in [(3, "pending_call"), (4, "start"), (5, "finish")] {
        let ev = &entries[index].background_events[0];
        assert_eq!(ev.kind, Some(BackgroundTaskKind::Subagent));
        assert_eq!(ev.alias_id, "review");
        assert_eq!(ev.action, action);
    }
    assert_eq!(
        entries[4].background_events[0].log_path,
        "logs/sample.jsonl"
    );
    assert_eq!(entries[5].text, "Agent review & validation");
    assert_eq!(entries[6].is_final, Some(false));
    let diff = &entries[7].tool_diffs[0];
    assert_eq!((diff.additions, diff.deletions), (2, 1));
    assert!(entries[8].is_error);
    assert_eq!(entries[8].text, "Failed to apply");
    assert_eq!(
        entries[8].background_events[0].status,
        Some(BackgroundTaskStatus::Error)
    );
    assert_eq!(entries[9].is_final, Some(true));
    assert_eq!(entries[9].ts, "2025-01-01T00:00:00Z");
    assert_eq!(p.fetch_history(&r, 1, &env).await.unwrap().0, entries[9..]);

    let mut out = OpenOptions::new().append(true).open(&file).unwrap();
    let record = r#"{"type":"user","message":{"content":"Next"}}"#;
    out.write_all(record.as_bytes()).unwrap();
    let partial = p
        .poll_transcript(&r, polled.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert!(partial.entries.is_empty());
    assert_eq!(
        partial.next_cursor.as_ref().unwrap().offset,
        SAMPLE.len() as u64
    );
    writeln!(out).unwrap();
    let next = p
        .poll_transcript(&r, partial.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(next.entries.len(), 1);
    assert_eq!(next.entries[0].text, "Next");
    fs::write(
        &file,
        format!("invalid\n{}\n", record.replace("Next", "New")),
    )
    .unwrap();
    let reset = p
        .poll_transcript(&r, next.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(reset.entries[0].text, "New");
}

#[test]
fn hook_questions_permissions_errors_and_session_end() {
    let p = ClaudeProvider;
    let event=p.normalize_hook(&json!({"hook_event_name":"PreToolUse","tool_name":"AskUserQuestion","session_id":"x","paneId":"p","tool_input":{"questions":[{"question":"Mode?","multiSelect":true,"options":["yes","no"]}]}})).unwrap();
    assert_eq!(event.event_type, Event::Question);
    assert_eq!(event.session_id, "x");
    assert_eq!(event.pane_id, "p");
    assert!(event.questions[0].multi_select);
    assert!(
        p.normalize_hook(&json!({"hook_event_name":"PreToolUse","tool_name":"Bash"}))
            .is_none()
    );
    assert!(
        p.normalize_hook(&json!({"hook_event_name":"SessionEnd","reason":"resume"}))
            .is_none()
    );
    assert!(
        p.normalize_hook(&json!({"hook_event_name":"Notification","notification_type":"other"}))
            .is_none()
    );
    for (kind, event) in [
        ("permission_prompt", Event::Permission),
        ("elicitation_dialog", Event::Waiting),
    ] {
        assert_eq!(
            p.normalize_hook(&json!({"hook_event_name":"Notification","notification_type":kind}))
                .unwrap()
                .event_type,
            event
        );
    }
    let stop = p
        .normalize_hook(&json!({
            "hook_event_name": "Stop",
            "stop_hook_active": false,
            "last_assistant_message": "**Done.**\n\n- one",
        }))
        .unwrap();
    assert_eq!(stop.event_type, Event::TurnDone);
    assert_eq!(stop.summary, "**Done.**\n\n- one");
    // Claude sends no Stop when the user presses Esc or denies a permission.
    for reason in ["stop", "permission_denied"] {
        let event = p
            .normalize_hook(&json!({
                "hook_event_name": "Interrupt",
                "session_id": "x",
                "source": "user",
                "reason": reason,
            }))
            .unwrap();
        assert_eq!(event.event_type, Event::TurnDone);
        assert_eq!(event.summary, "interrupted");
    }
    let err=p.normalize_hook(&json!({"hook_event_name":"StopFailure","error":"sample","error_details":"failed\nhidden"})).unwrap();
    assert_eq!(err.event_type, Event::Error);
    assert_eq!(err.summary, "API error (sample): failed");

    let bash_perm = p
        .normalize_hook(&json!({
            "hook_event_name": "PermissionRequest",
            "tool_name": "Bash",
            "tool_input": {"command": "ls -la"}
        }))
        .unwrap();
    assert_eq!(bash_perm.event_type, Event::Permission);
    assert_eq!(bash_perm.summary, "Bash: ls -la");

    let edit_perm = p
        .normalize_hook(&json!({
            "hook_event_name": "PermissionRequest",
            "tool_name": "Edit",
            "tool_input": {"file_path": "src/main.rs"}
        }))
        .unwrap();
    assert_eq!(edit_perm.event_type, Event::Permission);
    assert_eq!(edit_perm.summary, "Edit: src/main.rs");
}

#[tokio::test]
async fn config_dedup_scoped_commands_and_cwd_fallback() {
    let (tmp, mut env) = isolated();
    let root = tmp.path();
    let p = ClaudeProvider;
    env.insert("CLAUDE_CONFIG_DIR".into(), "~/custom".into());
    write(root, ".claude-team/settings.json", "{}");
    write(root, ".claude-unused/ignored.md", "");
    write(root, "custom/.claude.json", "{}");
    std::os::unix::fs::symlink(root.join("custom"), root.join(".claude-link")).unwrap();
    assert_eq!(
        resolve_config_dirs(&env),
        [".claude", "custom", ".claude-team"].map(|p| root.join(p))
    );
    let file = write(root, ".claude-team/projects/-demo-1/sample.jsonl", SAMPLE);
    write(
        root,
        "local/.claude/commands/group/check.md",
        "---\ndescription: Local\n---",
    );
    write(
        root,
        ".claude-team/commands/group/CHECK.md",
        "---\ndescription: Duplicate\n---",
    );
    write(root, ".claude-team/commands/README.md", "");
    write(
        root,
        ".claude-team/skills/tool/SKILL.md",
        "---\ndescription: Team\n---",
    );
    write(root, "custom/commands/ignored.md", "");
    let commands = p.discover_commands(
        root.join("local").to_str().unwrap(),
        file.to_str().unwrap(),
        &env,
    );
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0].cmd, "/group:check");
    assert_eq!(commands[0].description, "Local");
    assert_eq!(commands[1].cmd, "/tool");
    assert_eq!(commands[1].description, "Team");
    assert!(
        p.resolve_native_session("", 0, "/demo_1", false, &env)
            .await
            .is_none()
    );
    assert_eq!(
        p.resolve_native_session("", 0, "/demo_1", true, &env)
            .await
            .unwrap()
            .transcript_path,
        file.to_string_lossy()
    );
    assert!(!p.send_now_capability(&env).supports_trigger);
    assert_eq!(p.dismiss_question_esc_count(2), 1);
    assert!(p.builtin_commands().iter().any(|c| c.cmd == "/model"));
    assert!(p.shortcuts().iter().any(|c| c.tmux_keys == ["BTab"]));
}

#[tokio::test]
async fn catalog_and_settings_fallback_screen_then_transcript() {
    let (tmp, env) = isolated();
    let p = ClaudeProvider;
    let dir = tmp.path().join(".claude");
    write(
        &dir,
        "settings.json",
        r#"{"model":"opus","effortLevel":"high","modelSettings":{"claude-opus-5-9":{},"claude-opus-5-10":{},"claude-fable-5-2":{}}}"#,
    );
    let snapshot = p.inspect_model_state(0, "", "", &env).await.unwrap();
    assert_eq!(snapshot.current_model_label, "Claude Opus 5.10");
    assert_eq!(snapshot.current_effort, "high");
    assert_eq!(snapshot.models[1].id, "fable");
    let file = write(&dir, "projects/-demo/sample.jsonl", SAMPLE);
    let transcript = file.to_str().unwrap();
    write(
        &dir,
        "cache/model-catalog/older-cc.json",
        r#"{"fetchedAt":1,"catalog":{"config":{"models":[{"id":"old","section":"main"}]}}}"#,
    );
    write(
        &dir,
        "cache/model-catalog/new-cc.badges.json",
        r#"{"fetchedAt":100,"catalog":{"config":{"models":[]}}}"#,
    );
    write(
        &dir,
        "cache/model-catalog/current-cc.json",
        r#"{"fetchedAt":2,"catalog":{"config":{"models":[
      {"id":"claude-fable-5-2","section":"main","runtime":{"family":"fable","effort_levels":["medium","high"]}},
      {"id":"claude-opus-5-6","section":"main","name":"Opus 5.6","runtime":{"family":"opus"}},
      {"id":"other","section":"main","disabled":true},
      {"id":"obsolete","section":"main","deprecated":true},
      {"id":"old","section":"overflow"}
    ]}}}"#,
    );
    let s = p
        .inspect_model_state(0, "plain", transcript, &env)
        .await
        .unwrap();
    assert_eq!(s.models.len(), 3);
    assert_eq!(s.current_family_id, "fable");
    assert_eq!(s.current_model_label, "Claude Fable 5.2");
    assert_eq!(s.available_efforts, ["medium", "high"]);
    for screen in [
        "info │ \x1b[32mOpus 5.6/xhigh\x1b[0m │ ctx 3%",
        "Claude Opus 5.6 with xhigh effort",
    ] {
        let s = p
            .inspect_model_state(0, screen, transcript, &env)
            .await
            .unwrap();
        assert_eq!(s.current_family_id, "opus");
        assert_eq!(s.current_effort, "xhigh");
    }
    assert_eq!(
        p.build_switch_model_command(&s.models[0], ""),
        "/model fable"
    );
    assert_eq!(p.build_switch_effort_command(" AUTO "), "/effort auto");
    assert_eq!(p.build_switch_effort_command("no"), "");
}

#[tokio::test]
async fn another_choice_of_the_model_shows_at_once() {
    let (tmp, env) = isolated();
    let dir = tmp.path().join(".claude");
    let look = async || {
        let state = ClaudeProvider.inspect_model_state(0, "", "", &env).await;
        let s = state.unwrap();
        (s.current_family_id, s.current_effort, s.models.len())
    };
    let choose = |model: &str, effort: &str| {
        let settings = json!({"model": model, "effortLevel": effort});
        write(&dir, "settings.json", &settings.to_string());
    };
    let is = |id: &str, effort: &str, models: usize| (id.into(), effort.into(), models);
    choose("opus", "high");
    assert_eq!(look().await, is("opus", "high", 4));
    // The file is as long as before.
    choose("opus", "auto");
    assert_eq!(look().await, is("opus", "auto", 4));
    let list = r#"{"fetchedAt":2,"catalog":{"config":{"models":[
        {"id":"claude-opus-5-6","section":"main","runtime":{"family":"opus"}}]}}}"#;
    write(&dir, "cache/model-catalog/a-cc.json", &list[..40]);
    assert_eq!(look().await, is("opus", "auto", 4), "half a file");
    let file = write(&dir, "cache/model-catalog/a-cc.json", list);
    assert_eq!(look().await, is("opus", "auto", 2));

    // Also after the files have been the same for a while.
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    for _ in 0..2 {
        assert_eq!(look().await, is("opus", "auto", 2));
    }
    choose("opus", "high");
    std::fs::remove_file(file).unwrap();
    assert_eq!(look().await, is("opus", "high", 4));
}

#[tokio::test]
async fn multi_edit_and_write_share_the_final_turn_summary() {
    let (tmp, env) = isolated();
    let edits = json!({"type":"assistant","message":{"stop_reason":"tool_use","content":[
        {"type":"tool_use","name":"MultiEdit","input":{"file_path":"a","edits":[{"old_string":"first","new_string":"  first"},{"old_string":"second","new_string":""}]}},
        {"type":"tool_use","name":"Write","input":{"file_path":"b","content":"line one\nline two\n"}}
    ]}});
    let done =
        json!({"type":"assistant","message":{"stop_reason":"end_turn","content":"finished"}});
    let file = write(tmp.path(), "demo.jsonl", &format!("{edits}\n{done}\n"));
    let r = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let (history, _) = ClaudeProvider.fetch_history(&r, 1, &env).await.unwrap();
    let summary = history[0].diff_summary.as_ref().unwrap();
    assert_eq!(
        (summary.file_count, summary.additions, summary.deletions),
        (2, 3, 2)
    );
    assert_eq!(summary.files[0].hunks.len(), 2);
    assert_eq!(summary.files[1].status, "added");
}

#[tokio::test]
async fn interruptions_and_commands_are_reported_live_and_hidden_from_history() {
    let (tmp, env) = isolated();
    let user = json!({"type":"user","message":{"role":"user","content":"go"}});
    let stop = json!({"type":"user","interruptedMessageId":"m1","message":{"role":"user",
        "content":[{"type":"text","text":"[Request interrupted by user]"}]}});
    let file = write(tmp.path(), "demo.jsonl", &format!("{user}\n"));
    let r = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let first = ClaudeProvider
        .poll_transcript(&r, None, &env)
        .await
        .unwrap();
    let said = |content: &str| json!({"type":"user","message":{"role":"user","content":content}});
    let name = said(
        "<command-name>/model</command-name>\n            <command-message>model</command-message>\n            <command-args>sonnet</command-args>",
    );
    let done = said("<local-command-stdout>Set model</local-command-stdout>");
    let shell = said("<bash-stdout>ok</bash-stdout><bash-stderr></bash-stderr>");
    write(
        tmp.path(),
        "demo.jsonl",
        &format!("{user}\n{stop}\n{name}\n{done}\n{shell}\n{done}\n{name}\n{shell}\n"),
    );
    let next = ClaudeProvider
        .poll_transcript(&r, first.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    let roles = |e: &[crate::ChatEntry]| e.iter().map(|e| e.role.clone()).collect::<Vec<_>>();
    assert_eq!(
        roles(&next.entries),
        [
            crate::INTERRUPT,
            crate::COMMAND_DONE,
            crate::COMMAND_DONE,
            crate::COMMAND_DONE,
            crate::COMMAND_DONE
        ]
    );
    let commands: Vec<_> = next.entries[1..].iter().map(|e| e.text.as_str()).collect();
    assert_eq!(commands, ["/model sonnet", "", "", ""]);
    let (history, _) = ClaudeProvider.fetch_history(&r, 10, &env).await.unwrap();
    assert_eq!(roles(&history), ["user"]);
}

#[tokio::test]
async fn pasted_pictures_are_counted_below_the_text() {
    let (tmp, env) = isolated();
    let user = |pictures: usize, text: &str| {
        let mut content = vec![json!({"type": "image"}); pictures];
        content.push(json!({"type": "text", "text": text}));
        json!({"type": "user", "message": {"role": "user", "content": content}})
    };
    // The words of an older version stay as they were written.
    let rows = [user(1, "one"), user(2, "two"), user(0, "图片在: /m/a.png")];
    let rows = rows.map(|row| format!("{row}\n")).concat();
    let r = TranscriptRef {
        transcript_path: write(tmp.path(), "demo.jsonl", &rows).display().to_string(),
        ..Default::default()
    };
    let (history, _) = ClaudeProvider.fetch_history(&r, 10, &env).await.unwrap();
    let texts: Vec<_> = history.iter().map(|e| &*e.text).collect();
    assert_eq!(
        texts,
        ["one\n[Image]", "two\n[2 images]", "图片在: /m/a.png"]
    );
}

#[tokio::test]
async fn queued_command_attachments_parse_user_prompts_and_task_notifications() {
    let (tmp, env) = isolated();
    let rows = [
        json!({
            "type": "attachment",
            "timestamp": "2026-12-24T07:57:44.447Z",
            "isSidechain": false,
            "attachment": {
                "type": "queued_command",
                "commandMode": "prompt",
                "prompt": "<pasted_content id=\"feed\">\nplease run tests\n</pasted_content>"
            }
        }),
        json!({
            "type": "attachment",
            "timestamp": "2026-12-24T07:58:00.000Z",
            "isSidechain": false,
            "attachment": {
                "type": "queued_command",
                "commandMode": "task-notification",
                "prompt": "<task-notification><task-id>a1</task-id><status>completed</status><summary>build ok</summary></task-notification>"
            }
        }),
        json!({
            "type": "user", "promptSource": "system", "turnOrigin": "system",
            "origin": {"kind": "plugin", "name": "axon-inbox", "asUser": true},
            "message": {"role": "user", "content": "from the phone"}
        }),
        json!({
            "type": "user", "promptSource": "system", "turnOrigin": "system",
            "origin": {"kind": "plugin", "name": "axon-inbox"},
            "pluginPrompt": {"name": "axon-inbox", "text": "[axon] dispatch=d-1"},
            "message": {"role": "user", "content": "The axon-inbox plugin sent a message:\n[axon] dispatch=d-1"}
        }),
        json!({
            "type": "user", "promptSource": "system", "turnOrigin": "system",
            "origin": {"kind": "plugin", "name": "other"},
            "message": {"role": "user", "content": "of another plugin"}
        }),
        json!({
            "type": "attachment",
            "timestamp": "2026-12-24T07:59:00.000Z",
            "isSidechain": true,
            "attachment": {
                "type": "queued_command",
                "commandMode": "prompt",
                "prompt": "ignored sidechain"
            }
        }),
    ];
    let raw: String = rows.iter().map(|r| format!("{r}\n")).collect();
    let file = write(tmp.path(), "queued.jsonl", &raw);
    let r = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let (history, _) = ClaudeProvider.fetch_history(&r, 10, &env).await.unwrap();
    assert_eq!(history.len(), 4);
    for (entry, text) in history[2..]
        .iter()
        .zip(["from the phone", "[axon] dispatch=d-1"])
    {
        assert_eq!((entry.role.as_str(), entry.text.as_str()), ("user", text));
    }
    assert_eq!(history[0].role, "user");
    assert_eq!(history[0].text, "please run tests");
    assert_eq!(history[1].role, "background");
    assert!(history[1].text.contains("build ok"), "{}", history[1].text);
    assert_eq!(history[1].background_events.len(), 1);
}
