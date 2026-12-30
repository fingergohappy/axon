use super::*;
use crate::{BackgroundTaskStatus, DetectContext, NormalizedHookEventType as Event, ProcNode};
use serde_json::json;
use std::{
    io::Write,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
};

const FIXTURE: &str = include_str!("transcript.jsonl");

fn environment(root: &Path) -> EnvMap {
    let home = root.display().to_string();
    EnvMap::from([
        ("HOME".into(), home.clone()),
        ("PATH".into(), home.clone()),
        ("AXON_PROC_ROOT".into(), home),
        ("PI_CODING_AGENT_DIR".into(), "~/custom agent".into()),
    ])
}

fn put(path: &Path, data: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, data).unwrap()
}

#[test]
fn interactive_only_and_command_precedence() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let env = environment(root);
    let p = PiProvider::default();
    let mut ctx = DetectContext {
        pane_pid: 1,
        pane_tty: "/dev/pts/1".into(),
        process_tree: vec![ProcNode {
            pid: 2,
            ppid: 1,
            pgid: 2,
            tty: "pts/1".into(),
            stat: "S+".into(),
            comm: "pi".into(),
            args: "pi".into(),
            argv: Vec::new(),
            holds_tty: None,
            tty_raw: None,
            modes: None,
        }],
        ..Default::default()
    };
    assert_eq!(p.detect(&ctx).unwrap().pid, 2);
    for arg in [
        "pi --list-models",
        "pi --mode rpc",
        "pi update",
        "pi -p example",
    ] {
        ctx.process_tree[0].args = arg.into();
        assert!(p.detect(&ctx).is_none(), "{arg}");
    }
    put(
        &root.join(".pi/prompts/run.md"),
        "---\ndescription: project\n---",
    );
    put(
        &root.join(".pi/skills/deploy/SKILL.md"),
        "---\nname: ship\n---",
    );
    put(
        &root.join("custom agent/prompts/RUN.md"),
        "---\ndescription: global\n---",
    );
    put(&root.join("custom agent/prompts/README.md"), "ignore");
    put(&root.join("custom agent/skills/plan/SKILL.md"), "body");
    let cmds = p.discover_commands(root.to_str().unwrap(), "", &env);
    assert_eq!(
        cmds.iter().map(|c| &*c.cmd).collect::<Vec<_>>(),
        ["/run", "/skill:ship", "/skill:plan"]
    );
    assert_eq!(cmds[0].description, "project");
    assert!(p.builtin_commands().iter().any(|s| s.cmd == "/thinking"));
    assert!(p.shortcuts().iter().any(|s| s.tmux_keys == ["BTab"]));
    assert!(!p.send_now_capability(&env).supports_trigger);
    assert_eq!(p.dismiss_question_esc_count(4), 1);
}

#[test]
fn normalized_events_preserve_questions_and_filter_reload() {
    let p = PiProvider::default();
    let question = json!({"hook_event_name":"tool_call","sessionId":"s","paneId":"p","transcript_path":"s.jsonl",
        "tool_name":"AskUserQuestion","tool_input":{"questions":{"title":"Go?","options":["Yes","No"]}}});
    let e = p.normalize_hook(&question).unwrap();
    assert_eq!(e.event_type, Event::Question);
    assert_eq!(e.questions[0].options[1].label, "No");
    assert_eq!(e.transcript_path, "s.jsonl");
    assert_eq!(e.session_id, "s");
    for (name, kind) in [
        ("session_start", Event::SessionStart),
        ("user_prompt", Event::UserPrompt),
        ("tool_result", Event::ToolUse),
        ("agent_settled", Event::TurnDone),
        ("ui_prompt_start", Event::Permission),
        ("session_shutdown", Event::SessionEnd),
        ("error", Event::Error),
    ] {
        let e = p
            .normalize_hook(&json!({"hook_event_name":name,"kind":"confirm"}))
            .unwrap();
        assert_eq!(e.event_type, kind);
    }
    for name in ["session_shutdown", "tool_call", "unknown"] {
        assert!(
            p.normalize_hook(&json!({"hook_event_name":name,"reason":"reload","tool_name":"read"}))
                .is_none()
        );
    }
}

#[test]
fn extension_ownership_escaping_and_reference_count() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = HookInstallContext {
        env: environment(root.path()),
        hook_script_path: root.path().join("a' \"\n\\${x}.sh").display().to_string(),
    };
    let p = PiProvider::default();
    let path = root.path().join("custom agent/extensions/axon-hook.ts");
    assert_eq!(p.uninstall_hook(&ctx)[0].action, "unchanged");
    assert_eq!(p.install_hook(&ctx)[0].action, "created");
    let source = fs::read_to_string(&path).unwrap();
    assert!(source.starts_with("// axon managed pi extension\n"));
    assert!(source.contains(&format!("const script = {};", json!(&ctx.hook_script_path))));
    assert!(source.contains(r#"execFile(script, ["--provider", "pi"]"#));
    assert!(script_in_use(&ctx));
    let inode = path.metadata().unwrap().ino();
    assert_eq!(p.install_hook(&ctx)[0].action, "unchanged");
    assert_eq!(path.metadata().unwrap().ino(), inode);
    let old = ctx.clone();
    ctx.hook_script_path.push_str(".new");
    assert_eq!(p.install_hook(&ctx)[0].action, "updated");
    assert!(!script_in_use(&old));
    assert!(script_in_use(&ctx));
    assert_eq!(p.uninstall_hook(&ctx)[0].action, "removed");
    assert!(!script_in_use(&ctx));
    assert_eq!(p.uninstall_hook(&ctx)[0].action, "unchanged");

    for raw in [
        "// user file",
        "// axon managed pi extension copied",
        "// note\n// axon managed pi extension",
    ] {
        fs::write(&path, raw).unwrap();
        assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
        assert_eq!(p.uninstall_hook(&ctx)[0].action, "skipped");
        assert_eq!(fs::read_to_string(&path).unwrap(), raw);
    }
    fs::remove_file(&path).unwrap();
    let outside = root.path().join("mine");
    fs::write(&outside, &source).unwrap();
    symlink(&outside, &path).unwrap();
    assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
    assert_eq!(p.uninstall_hook(&ctx)[0].action, "skipped");
    assert!(path.is_symlink());
    assert_eq!(fs::read_to_string(outside).unwrap(), source);
    fs::remove_file(&path).unwrap();
    fs::remove_dir(path.parent().unwrap()).unwrap();
    symlink(root.path(), path.parent().unwrap()).unwrap();
    assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
    assert!(!root.path().join("axon-hook.ts").exists());

    ctx.env.remove("PI_CODING_AGENT_DIR");
    symlink(root.path(), root.path().join(".pi")).unwrap();
    assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
    assert!(!root.path().join("agent").exists());
}

#[tokio::test]
async fn lazy_first_turn_partial_line_and_history_summary() {
    let tmp = tempfile::tempdir().unwrap();
    let env = environment(tmp.path());
    let p = PiProvider::default();
    let path = tmp.path().join("turn.jsonl");
    let t = TranscriptRef {
        transcript_path: path.display().to_string(),
        ..Default::default()
    };
    let first = p.poll_transcript(&t, None, &env).await.unwrap();
    assert!(first.source.is_empty());
    assert_eq!(first.next_cursor.as_ref().unwrap().offset, 0);
    fs::write(&path, FIXTURE.trim_end()).unwrap();
    let next = p
        .poll_transcript(&t, first.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    let entries = &next.entries;
    assert_eq!(
        entries.iter().map(|e| &*e.role).collect::<Vec<_>>(),
        [
            "user",
            "thinking",
            "assistant",
            "tool",
            "tool",
            "tool_result",
            "question"
        ]
    );
    assert_eq!(entries[0].text, "Change demo files\n[Image]");
    assert_eq!(entries[1].ts, "2026-01-01T00:00:01Z");
    assert_eq!(entries[2].is_final, Some(false));
    let edit = &entries[3].tool_diffs[0];
    assert_eq!((edit.additions, edit.deletions), (1, 2));
    assert!(edit.hunks[0].lines.iter().any(|line| line.text == "+  two"));
    assert_eq!(entries[4].tool_diffs[0].path, "demo.md");
    assert_eq!(entries[5].text, "Edited");
    assert_eq!(entries[6].questions[0].question, "Ready?");
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"\n")
        .unwrap();
    let end = p
        .poll_transcript(&t, next.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(end.entries.len(), 1);
    assert_eq!(end.entries[0].is_final, Some(true));
    assert!(
        p.poll_transcript(&t, None, &env)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let (history, source) = p.fetch_history(&t, 1, &env).await.unwrap();
    assert_eq!(source, t.transcript_path);
    assert_eq!(history.len(), 1);
    let summary = history[0].diff_summary.as_ref().unwrap();
    assert_eq!(
        (summary.file_count, summary.additions, summary.deletions),
        (2, 3, 2)
    );
}

#[tokio::test]
async fn pid_fd_flags_and_explicit_cwd_fallback() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut env = environment(root);
    let p = PiProvider::default();
    put(
        &root.join("custom agent/settings.json"),
        r#"{"sessionDir":"~/records"}"#,
    );
    let file = root.join("records/--work-demo--/stamp_redacted-id.jsonl");
    put(&file, FIXTURE);
    let cwd = "/work/demo";
    assert!(
        p.resolve_native_session("", 42, cwd, false, &env)
            .await
            .is_none()
    );
    let fallback = p
        .resolve_native_session("", 42, cwd, true, &env)
        .await
        .unwrap();
    assert_eq!(fallback.session_id, "redacted-id");
    let t = TranscriptRef {
        session_id: "redacted-id".into(),
        cwd: cwd.into(),
        ..Default::default()
    };
    assert_eq!(
        p.fetch_history(&t, 0, &env).await.unwrap().1,
        fallback.transcript_path
    );
    env.insert("PI_CODING_AGENT_SESSION_DIR".into(), "~/new".into());
    assert!(
        p.resolve_native_session("", 42, cwd, true, &env)
            .await
            .is_none()
    );
    let fdfile = root.join("new/other.jsonl");
    put(&fdfile, r#"{"type":"session","id":"active"}"#);
    fs::create_dir_all(root.join("42/fd")).unwrap();
    symlink(&fdfile, root.join("42/fd/5")).unwrap();
    let active = p
        .resolve_native_session("", 42, cwd, false, &env)
        .await
        .unwrap();
    assert_eq!(active.session_id, "active");
    assert_eq!(active.transcript_path, fdfile.to_str().unwrap());
    put(&root.join("43/cmdline"), "pi\0--session-id\0other\0");
    assert_eq!(
        p.resolve_native_session("", 43, cwd, false, &env)
            .await
            .unwrap()
            .transcript_path,
        active.transcript_path
    );
    put(&root.join("44/environ"), "PI_SESSION_ID=native\0");
    assert_eq!(
        p.resolve_native_session("", 44, cwd, false, &env)
            .await
            .unwrap()
            .session_id,
        "native"
    );
}

#[tokio::test]
async fn explicit_background_task_result_correlates_by_call_id() {
    let tmp = tempfile::tempdir().unwrap();
    let env = environment(tmp.path());
    let file = tmp.path().join("bg.jsonl");
    put(
        &file,
        concat!(
            r#"{"type":"message","message":{"role":"assistant","content":[{"type":"toolCall","id":"a","name":"bash","arguments":{"command":"echo one","background":true}},{"type":"toolCall","id":"b","name":"bash","arguments":{"command":"echo two"}}]}}"#,
            "\n",
            r#"{"type":"message","message":{"role":"toolResult","toolCallId":"a","isError":true,"content":"failed"}}"#,
            "\n"
        ),
    );
    let t = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let (entries, _) = PiProvider::default()
        .fetch_history(&t, usize::MAX, &env)
        .await
        .unwrap();
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in entries.iter().flat_map(|e| &e.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, "a");
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Error);
}

#[tokio::test]
async fn catalog_merges_metadata_and_resolves_same_name_across_providers() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let env = environment(root);
    let p = PiProvider::default();
    let pi = root.join("pi");
    put(
        &pi,
        r#"#!/bin/sh
[ "$1 $2" = "--offline --list-models" ] || exit 1
[ "$PI_CODING_AGENT_DIR" = "$HOME/custom agent" ] || exit 2
echo x >> "$HOME/probes"
printf 'provider  model  ctx  cost  thinking\nalpha  demo  100k  1  yes\nbeta  demo  20k  1  yes\n'
"#,
    );
    fs::set_permissions(&pi, fs::Permissions::from_mode(0o700)).unwrap();
    put(
        &root.join("custom agent/models-store.json"),
        r#"{"alpha":{"models":[{"id":"demo","name":"Example","thinkingLevelMap":{"minimal":null}}]}}"#,
    );
    put(
        &root.join("custom agent/models.json"),
        r#"{"providers":{"alpha":{"models":[{"id":"demo","thinkingLevelMap":{"xhigh":"high"}}]},"beta":{"models":[{"id":"demo","reasoning":false}]}}}"#,
    );
    let (_, state) = tokio::join!(
        p.warm_model_catalog(&env),
        p.inspect_model_state(
            "",
            "42%/100k (alpha) demo • thinking xhigh\x1b[0m",
            "",
            &env
        )
    );
    let state = state.unwrap();
    assert_eq!(state.models.len(), 2);
    assert_eq!(state.current_model_label, "Example");
    assert_eq!(state.current_effort, "xhigh");
    assert_eq!(
        state.available_efforts,
        ["off", "low", "medium", "high", "xhigh"]
    );
    assert_eq!(
        p.build_switch_model_command(&state.models[0], "low"),
        "/model alpha/demo"
    );
    assert_eq!(p.build_switch_effort_command("MAX"), "/thinking max");
    assert_eq!(p.build_switch_effort_command("bogus"), "");
    let beta = p
        .inspect_model_state("", "5%/20k (beta) demo", "", &env)
        .await
        .unwrap();
    assert_eq!(beta.current_family_id, "beta/demo");
    assert!(!beta.supports_effort_switch);
    assert_eq!(fs::read_to_string(root.join("probes")).unwrap(), "x\n");
}

#[tokio::test]
async fn silent_tool_results_keep_lifecycle_without_empty_bubbles() {
    let tmp = tempfile::tempdir().unwrap();
    let env = environment(tmp.path());
    let file = tmp.path().join("silent.jsonl");
    let rows = [
        json!({"role":"assistant","content":[{"type":"toolCall","name":"bash","id":"bg","arguments":{"background":true}}]}),
        json!({"role":"toolResult","toolCallId":"bg","content":[]}),
        json!({"role":"toolResult","toolCallId":"ordinary","content":"  "}),
        json!({"role":"toolResult","content":""}),
        json!({"role":"toolResult","toolCallId":"failed","content":[],"isError":true}),
        json!({"role":"toolResult","toolCallId":"visible","content":"done"}),
    ];
    let raw: String = rows
        .iter()
        .map(|m| format!("{}\n", json!({"type":"message","message":m})))
        .collect();
    put(&file, &raw);
    let t = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let p = PiProvider::default();
    let polled = p
        .poll_transcript(&t, Some(&StreamCursor::default()), &env)
        .await
        .unwrap();
    let (history, _) = p.fetch_history(&t, 20, &env).await.unwrap();
    assert_eq!(polled.entries, history);
    assert_eq!(
        history.iter().map(|e| e.role.as_str()).collect::<Vec<_>>(),
        ["tool", "bg_event", "bg_event", "tool_result", "tool_result"]
    );
    assert_eq!(history[1].background_events[0].alias_id, "bg");
    assert_eq!(history[2].background_events[0].alias_id, "ordinary");
    assert_eq!(history[3].text, "Failed");
    assert_eq!(history[4].text, "done");
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in history.iter().flat_map(|e| &e.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Done);
}

#[test]
fn extension_marker_prefix_is_unmanaged_for_script_references() {
    let tmp = tempfile::tempdir().unwrap();
    let ctx = HookInstallContext {
        env: environment(tmp.path()),
        hook_script_path: tmp.path().join("wrapper").display().to_string(),
    };
    let path = tmp.path().join("custom agent/extensions/axon-hook.ts");
    let source = format!(
        "// axon managed pi extension copied\nconst custom = '{}';",
        ctx.hook_script_path
    );
    put(&path, &source);
    assert!(script_in_use(&ctx));
    assert_eq!(
        PiProvider::default().uninstall_hook(&ctx)[0].action,
        "skipped"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), source);
}

#[test]
fn extension_only_waits_for_shutdown_and_serializes_before_spawning() {
    let tmp = tempfile::tempdir().unwrap();
    let ctx = HookInstallContext {
        env: environment(tmp.path()),
        hook_script_path: tmp.path().join("wrapper").display().to_string(),
    };
    let report = PiProvider::default().install_hook(&ctx);
    let source = fs::read_to_string(&report[0].path).unwrap();
    for name in [
        "session_start",
        "user_prompt",
        "tool_call",
        "tool_execution_end",
        "agent_settled",
        "ui_prompt_start",
    ] {
        assert!(
            source.contains(&format!(r#"void emit(ctx, "{name}""#)),
            "{name}"
        );
    }
    assert!(source.contains(r#"return emit(ctx, "session_shutdown""#));
    assert!(source.find("JSON.stringify(").unwrap() < source.find("execFile(").unwrap());
    assert!(source.contains("catch {"));
}

#[tokio::test]
async fn retryable_error_message_is_not_marked_final() {
    let tmp = tempfile::tempdir().unwrap();
    let env = environment(tmp.path());
    let file = tmp.path().join("retry-err.jsonl");
    let raw = format!(
        "{}\n",
        json!({
            "type": "message",
            "timestamp": "2026-12-24T10:00:00Z",
            "message": {
                "role": "assistant",
                "stopReason": "error",
                "errorMessage": "429 rate limited, retrying",
                "content": []
            }
        })
    );
    put(&file, &raw);
    let t = TranscriptRef {
        transcript_path: file.display().to_string(),
        ..Default::default()
    };
    let (entries, _) = PiProvider::default()
        .fetch_history(&t, 20, &env)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].is_error);
    assert_eq!(entries[0].is_final, Some(false));
    assert!(entries[0].text.contains("429 rate limited"));
}

#[test]
fn the_end_of_a_turn_brings_the_whole_reply() {
    let long = format!("**Done.**\n\n{}", "word ".repeat(200))
        .trim()
        .to_owned();
    let end = |fields: Value| {
        let mut raw = json!({"hook_event_name": "agent_settled"});
        raw.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        PiProvider::default().normalize_hook(&raw).unwrap().summary
    };
    assert_eq!(end(json!({"last_assistant_message": long})), long);
    assert_eq!(end(json!({"last_assistant_message": ""})), "");
    // An extension from before this field.
    assert_eq!(end(json!({"aborted": false})), "");
    let stopped = json!({"aborted": true, "last_assistant_message": "I will"});
    assert_eq!(end(stopped), "interrupted");
}
