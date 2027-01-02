use super::*;
use crate::BackgroundTaskStatus;
use serde_json::json;
use std::os::unix::fs::{PermissionsExt, symlink};
use tempfile::TempDir;

const LOG: &str = include_str!("transcript.jsonl");
const FULL: &str = include_str!("transcript_full.jsonl");

fn setup() -> (TempDir, EnvMap, TranscriptRef) {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_str().unwrap().to_owned();
    let env = EnvMap::from([
        ("HOME".into(), root.clone()),
        ("PATH".into(), root.clone()),
        ("AXON_PROC_ROOT".into(), root.clone()),
    ]);
    let reference = TranscriptRef {
        transcript_path: format!("{root}/transcript.jsonl"),
        ..Default::default()
    };
    (dir, env, reference)
}

#[tokio::test]
async fn replay_and_incremental_entries() {
    let (tmp, env, r) = setup();
    fs::write(&r.transcript_path, LOG).unwrap();
    fs::write(tmp.path().join("transcript_full.jsonl"), FULL).unwrap();
    let p = AgyProvider::default();
    let cursor = StreamCursor::default();
    let poll = p.poll_transcript(&r, Some(&cursor), &env).await.unwrap();
    let e = &poll.entries;
    assert_eq!(
        e.iter().map(|e| e.role.as_str()).collect::<Vec<_>>(),
        [
            "user",
            "user",
            "thinking",
            "assistant",
            "tool",
            "tool_result",
            "question",
            "assistant"
        ]
    );
    assert_eq!(e[0].text, "first");
    assert_eq!(e[1].text, "second");
    assert_eq!(e[2].text, "Plan next");
    assert_eq!(e[3].is_final, Some(false));
    assert_eq!(e[4].tool_label, "run_command(echo hello)");
    assert_eq!(e[4].background_events[0].action, "pending_call");
    assert!(e[5].is_error);
    assert_eq!(e[5].text, "exit 1 · hello");
    assert!(e[6].questions[0].multi_select);
    assert_eq!(e[6].questions[0].options[1].label, "Two");
    assert_eq!(e[7].text, "Done with both tasks.");
    assert_eq!(e[7].is_final, Some(true));
    assert_eq!(
        p.fetch_history(&r, 0, &env).await.unwrap(),
        (e.clone(), r.transcript_path.clone())
    );
    assert_eq!(p.fetch_history(&r, 2, &env).await.unwrap().0, e[6..]);
    assert!(
        p.poll_transcript(&r, poll.next_cursor.as_ref(), &env)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
}

#[tokio::test]
async fn pending_steps_truncation_and_rotation() {
    let (tmp, env, r) = setup();
    let p = AgyProvider::default();
    let path = &r.transcript_path;
    let pending = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":6,"status":"RUNNING","thinking":"planning"});
    fs::write(path, format!("{LOG}{pending}\n")).unwrap();
    let anchor = p.poll_transcript(&r, None, &env).await.unwrap();
    assert!(anchor.entries.is_empty());
    let cursor = anchor.next_cursor.unwrap();
    assert_eq!(cursor.last_step_index, Some(5));
    assert_eq!(cursor.offset, LOG.len() as u64);

    let done = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":6,"status":"DONE","content":"output"});
    fs::write(path, format!("{FULL}{done}")).unwrap();
    let mid = p.poll_transcript(&r, Some(&cursor), &env).await.unwrap();
    assert!(mid.entries.is_empty());
    assert_eq!(mid.next_cursor.as_ref().unwrap().offset, FULL.len() as u64);
    fs::write(path, format!("{FULL}{done}\n")).unwrap();
    let next = p
        .poll_transcript(&r, mid.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(next.entries.len(), 1);
    assert_eq!(next.entries[0].text, "output");
    assert_eq!(next.next_cursor.as_ref().unwrap().last_step_index, Some(6));

    let replaced = done
        .to_string()
        .replace("index\":6", "index\":7")
        .replace("output", "answer");
    fs::write(path, format!("{FULL}{replaced}\n")).unwrap();
    let rewrite = p
        .poll_transcript(&r, next.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(rewrite.entries[0].text, "answer");
    fs::rename(path, tmp.path().join("previous")).unwrap();
    // A genuine rotation starts a low-numbered sequence. A replacement
    // containing only the old step 5 must remain deduplicated.
    fs::write(path, FULL).unwrap();
    let duplicate = p
        .poll_transcript(&r, rewrite.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert!(duplicate.entries.is_empty());
    assert_eq!(
        duplicate.next_cursor.as_ref().unwrap().last_step_index,
        Some(7)
    );
    fs::rename(path, tmp.path().join("older")).unwrap();
    fs::write(path, FULL.replace("\"step_index\":5", "\"step_index\":1")).unwrap();
    let rotated = p
        .poll_transcript(&r, duplicate.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(rotated.entries[0].text, "Done with both tasks.");
}

#[tokio::test]
async fn native_session_by_open_lock() {
    let (tmp, env, _) = setup();
    let sid = "00000000-0000-4000-8000-000000000001";
    let fd = tmp.path().join("42/fd");
    fs::create_dir_all(&fd).unwrap();
    let agy = tmp.path().join(".gemini/antigravity-cli");
    symlink(agy.join(format!("presence/{sid}.lock")), fd.join("5")).unwrap();
    let logs = agy.join(format!("brain/{sid}/.system_generated/logs"));
    fs::create_dir_all(&logs).unwrap();
    let full = logs.join("transcript_full.jsonl");
    fs::write(&full, FULL).unwrap();
    let p = AgyProvider::default();
    assert!(
        p.resolve_native_session("", 1, "", false, &env)
            .await
            .is_none()
    );
    let native = p
        .resolve_native_session("", 42, "", false, &env)
        .await
        .unwrap();
    assert_eq!(native.session_id, sid);
    assert_eq!(native.transcript_path, full.to_string_lossy());
    for kind in ["presence", "conversations"] {
        fs::create_dir_all(agy.join(kind)).unwrap();
    }
    assert_eq!(p.shown_session(42, &env).await, None, "the file is gone");
    fs::write(agy.join(format!("presence/{sid}.lock")), "").unwrap();
    // After `/clear` the database of the earlier one is still open.
    let old = "00000000-0000-4000-8000-000000000000";
    symlink(agy.join(format!("conversations/{old}.db")), fd.join("4")).unwrap();
    let again = p.resolve_native_session("", 42, "", false, &env).await;
    assert_eq!(again.unwrap().session_id, sid);
    assert_eq!(p.shown_session(42, &env).await.as_deref(), Some(sid));
    let lock = agy.join(format!("presence/{sid}.lock"));
    let began = lock.metadata().unwrap().modified().unwrap();
    let new = p.new_conversation(42, &env).await;
    assert_eq!(new, Some((sid.into(), began)));
    fs::write(agy.join(format!("presence/{old}.lock")), "").unwrap();
    symlink(agy.join(format!("presence/{old}.lock")), fd.join("6")).unwrap();
    assert_eq!(p.shown_session(42, &env).await, None);
    fs::remove_file(fd.join("6")).unwrap();
    let hook = json!({
        "hookEventName": "PostToolUse",
        "conversationId": sid,
        "transcriptPath": full,
    });
    let reported = || p.normalize_hook(&hook).unwrap().transcript_path;
    assert_eq!(reported(), native.transcript_path);
    let compact = logs.join("transcript.jsonl");
    fs::write(&compact, LOG).unwrap();
    let r = TranscriptRef {
        session_id: sid.into(),
        ..Default::default()
    };
    assert_eq!(transcript_path(&r, &env).unwrap(), compact);
    // Its hooks name the other log. Each change of the path would send the
    // whole conversation again.
    let native = p
        .resolve_native_session("", 42, "", false, &env)
        .await
        .unwrap();
    assert_eq!(reported(), native.transcript_path);
    // Neither is there yet.
    fs::remove_file(&full).unwrap();
    fs::remove_file(&compact).unwrap();
    assert_eq!(reported(), compact.to_string_lossy());
}

#[test]
fn hooks_commands_and_immediate_input() {
    let (tmp, env, _) = setup();
    let p = AgyProvider::default();
    for (path, desc) in [
        ("skills/Build", "local"),
        ("config/skills/build", "global"),
        ("skills/.hidden", "hidden"),
        ("config/skills/Check", "other"),
    ] {
        let dir = tmp.path().join(".gemini").join(path);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("SKILL.md"),
            format!("---\ndescription: {desc}\n---\n"),
        )
        .unwrap();
    }
    let found = p.discover_commands(user_home(&env), "", &env);
    assert_eq!(found.len(), 2);
    assert_eq!(found[0].description, "local");
    assert_eq!(found[1].cmd, "/Check");
    assert_eq!(p.builtin_commands().len(), 21);
    assert_eq!(p.shortcuts()[1].tmux_keys, ["M-m"]);
    assert_eq!(p.dismiss_question_esc_count(0), 1);
    assert_eq!(p.dismiss_question_esc_count(3), 3);
    assert_eq!(p.send_now_capability(&env).trigger_keys, ["M-m"]);
    let settings = tmp.path().join(".gemini/antigravity-cli");
    fs::create_dir_all(&settings).unwrap();
    fs::write(
        settings.join("settings.json"),
        r#"{"queuedMessages":"send-immediately"}"#,
    )
    .unwrap();
    assert!(!p.send_now_capability(&env).supports_trigger);

    assert!(p.normalize_hook(&json!({})).is_none());
    let ask = p
        .normalize_hook(&json!({
            "hookEventName": "PreToolUse",
            "conversationId": "session",
            "toolCall": {"id": "1", "name": "ask_question", "args": {"questions": [
                {"question": "Mode?", "options": ["yes", "no"]}
            ]}},
        }))
        .unwrap();
    assert_eq!(ask.event_type, Event::Question);
    assert_eq!(ask.questions[0].question, "Mode?");
    assert!(
        p.normalize_hook(&json!({
            "hookEventName": "PreToolUse",
            "toolCall": {"id": "2", "name": "run_command", "args": {"CommandLine": "ls"}},
        }))
        .is_none()
    );
    let tool=p.normalize_hook(&json!({"hookEventName":"PostToolUse","conversationId":"session","toolCall":{"name":"read_file"}})).unwrap();
    assert_eq!(tool.session_id, "session");
    assert_eq!(tool.event_type, Event::ToolUse);
    assert_eq!(tool.summary, "read_file");
    let error = p
        .normalize_hook(&json!({"hookEventName":"Stop","terminationReason":"ERROR","error":"bad"}))
        .unwrap();
    assert_eq!(error.event_type, Event::Error);
    assert_eq!(error.summary, "bad");
    assert_eq!(error.fully_idle, None);

    let bg_stop = p
        .normalize_hook(&json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": false
        }))
        .unwrap();
    assert_eq!(bg_stop.event_type, Event::TurnDone);
    assert_eq!(bg_stop.fully_idle, Some(false));

    let full_stop = p
        .normalize_hook(&json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": true
        }))
        .unwrap();
    assert_eq!(full_stop.event_type, Event::TurnDone);
    assert_eq!(full_stop.summary, "");
    assert_eq!(full_stop.fully_idle, Some(true));

    let legacy_stop = p
        .normalize_hook(&json!({
            "hookEventName": "Stop",
            "terminationReason": "NO_TOOL_CALL"
        }))
        .unwrap();
    assert_eq!(legacy_stop.event_type, Event::TurnDone);
    assert_eq!(legacy_stop.fully_idle, None);

    let cancel_stop = p
        .normalize_hook(&json!({
            "hookEventName": "Stop",
            "terminationReason": "USER_CANCELED",
            "fullyIdle": false
        }))
        .unwrap();
    assert_eq!(cancel_stop.event_type, Event::TurnDone);
    assert_eq!(cancel_stop.fully_idle, Some(true));
}

/// The name of the log that this process would begin so long after its start.
fn log_name(pid: u32, seconds: i64) -> String {
    let start = axon_mux::proc::started_at(pid).unwrap();
    let time = chrono::DateTime::<chrono::Local>::from(start) + chrono::Duration::seconds(seconds);
    time.format("cli-%Y%m%d_%H%M%S.log").to_string()
}

/// Something that was started just now.
struct Started(std::process::Child);

impl Started {
    fn new() -> Self {
        let mut command = std::process::Command::new("/bin/sleep");
        Self(command.arg("600").spawn().unwrap())
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A running agy and the files that it has. This process stands in for it.
struct Running {
    tmp: TempDir,
    env: EnvMap,
    p: AgyProvider,
    session: PathBuf,
    log: PathBuf,
    pid: u32,
}

const NEW_BAR: &str =
    "> \n────\n? for shortcuts      auto · Orchestrator · Gemini Neon · high · █ 90%(3d";
const OLD_BAR: &str =
    "────\nOrchestrator (Neon) │ ctx ███████░ 88% (450k/512k) │ 5h ███████░ 83% │ ~";

impl Running {
    fn new() -> Self {
        let (tmp, env, _) = setup();
        let exe = tmp.path().join("agy");
        let ids = ["low", "medium", "high", "xhigh"].map(|effort| {
            let title = match effort {
                "xhigh" => "XHigh".into(),
                _ => format!("{}{}", effort[..1].to_uppercase(), &effort[1..]),
            };
            let of = |id, label| format!("{id}-{effort}\t{label} ({title})\n");
            of("gemini-4-neon", "Gemini Neon")
                + &of("gemini-4-carbon", "Gemini Carbon")
                + &of("gemini-helium", "Gemini Helium")
        });
        let list = ids.concat()
            + "gemini-pro-orchestrator-neon\tOrchestrator (Neon)\ngemini-pro-orchestrator\tOrchestrator (Carbon)\n";
        fs::write(&exe, format!("#!/bin/sh\nprintf '{list}'\n")).unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
        let agy = tmp.path().join(".gemini/antigravity-cli");
        fs::create_dir_all(agy.join("log")).unwrap();
        let pid = std::process::id();
        fs::create_dir_all(tmp.path().join(format!("{pid}/fd"))).unwrap();
        let log = agy.join("log").join(log_name(pid, 1));
        fs::write(&log, Self::header(pid)).unwrap();
        symlink(&log, tmp.path().join(format!("{pid}/fd/7"))).unwrap();
        // What the user has chosen last, in whichever agy.
        fs::write(
            agy.join("settings.json"),
            r#"{"model":"Gemini Carbon (Low)"}"#,
        )
        .unwrap();
        let session = tmp.path().join("transcript.jsonl");
        let p = AgyProvider::default();
        Self {
            tmp,
            env,
            p,
            session,
            log,
            pid,
        }
    }

    fn header(pid: u32) -> String {
        let time = chrono::Local::now() - chrono::TimeDelta::minutes(60);
        let time = time.format("%m%d %H:%M:%S%.6f");
        format!("I{time}      82 server.go:4870] Starting language server process with pid {pid}\n")
    }

    fn log(&self) -> PathBuf {
        self.log.clone()
    }

    /// This process opens the log of an agy that was started so many seconds
    /// after it, and where this model is chosen.
    fn follow(&self, pid: u32, seconds: i64, label: &str) {
        let log = self.log.with_file_name(log_name(pid, seconds));
        let time = chrono::Local::now().format("%m%d %H:%M:%S%.6f");
        let line = format!(
            "I{time}     323 model_config_manager.go:568] Propagating selected model override to backend: label={label:?}\n"
        );
        fs::write(&log, line).unwrap();
        let fd = self.tmp.path().join(format!("{pid}/fd"));
        fs::create_dir_all(&fd).unwrap();
        symlink(log, fd.join(seconds.to_string())).unwrap();
    }

    fn append(file: &Path, line: &str) {
        let mut text = fs::read_to_string(file).unwrap_or_default();
        text += line;
        fs::write(file, text).unwrap();
    }

    /// The user chooses a model, so many minutes ago.
    fn choose(&self, label: &str, minutes: i64) {
        let time = chrono::Local::now() - chrono::Duration::minutes(minutes);
        let time = time.format("%m%d %H:%M:%S%.6f");
        Self::append(
            &self.log(),
            &format!(
                "I{time}     323 model_config_manager.go:568] Propagating selected model override to backend: label={label:?}\nI{time}     215 manager.go:2181] Reloading system slash commands\n"
            ),
        );
    }

    fn user(&self) {
        let step = json!({"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","created_at":"2026-12-30T20:00:15Z","content":"go on"});
        Self::append(&self.session, &format!("{step}\n"));
    }

    /// A model answers, so many minutes ago, with a call of this tool.
    fn answer(&self, model: &str, tool: &str, minutes: i64) {
        let time = Utc::now() - chrono::Duration::minutes(minutes);
        let mut step = json!({
            "type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","step_index":3,
            "created_at":time.to_rfc3339_opts(SecondsFormat::Secs, true),"model":model,
            "input_tokens":9,"output_tokens":1,"cache_read_tokens":0
        });
        if tool.is_empty() {
            step["content"] = "ok".into();
        } else {
            let args = json!({"model":"gemini-helium-low","CommandLine":"echo '\"model\":\"gemini-helium-low\"'"});
            step["tool_calls"] = json!([{"name":tool,"args":args}]);
        }
        Self::append(&self.session, &format!("{step}\n"));
    }

    /// A turn of an Orchestrator that ends with its executor.
    fn turn(&self, planner: &str, executor: &str, minutes: i64) {
        self.user();
        self.answer(planner, "exit_plan_mode", minutes);
        self.answer(executor, "run_command", minutes);
        self.answer(executor, "", minutes);
    }

    async fn look(&self, screen: &str) -> ModelStateSnapshot {
        self.look_with(&self.p, self.pid, screen).await
    }

    async fn look_with(&self, p: &AgyProvider, pid: u32, screen: &str) -> ModelStateSnapshot {
        let path = self.session.to_str().unwrap();
        let state = p.inspect_model_state(pid, screen, path, &self.env);
        state.await.unwrap()
    }

    /// The label, the effort and the id.
    async fn model(&self, screen: &str) -> [String; 3] {
        let state = self.look(screen).await;
        [
            state.current_model_label,
            state.current_effort,
            state.current_model_id,
        ]
    }
}

#[tokio::test]
async fn the_model_is_the_one_that_the_user_has_chosen() {
    let agy = Running::new();
    agy.choose("Orchestrator (Neon)", 60);
    agy.turn("gemini-4-neon-high", "gemini-helium-high", 50);
    let orchestrator = [
        "Orchestrator (Neon)",
        "high",
        "gemini-pro-orchestrator-neon",
    ];
    for bar in ["", OLD_BAR, NEW_BAR] {
        assert_eq!(agy.model(bar).await, orchestrator, "{bar}");
    }
    // Then another model, and no message since.
    agy.choose("Gemini Neon (XHigh)", 10);
    let bar = "? for shortcuts      auto · Gemini Neon · xhigh · ▇ 81%(3d) · 1 task(s) · /tasks";
    for bar in [bar, ""] {
        let expected = ["Gemini Neon (Xhigh)", "xhigh", "gemini-4-neon-xhigh"];
        assert_eq!(agy.model(bar).await, expected);
    }
    // `/effort low`.
    agy.choose("Gemini Neon (Low)", 5);
    assert_eq!(agy.model("").await[1], "low");
}

#[tokio::test]
async fn a_new_agy_without_a_conversation() {
    let agy = Running::new();
    agy.choose("Orchestrator (Neon)", 1);
    let [label, effort, _] = agy.model(NEW_BAR).await;
    assert_eq!([&*label, &*effort], ["Orchestrator (Neon)", "high"]);
    // A menu is open.
    assert_eq!(agy.model("Switch Model\n  Gemini Carbon").await[1], "high");
}

#[tokio::test]
async fn a_model_that_is_only_mentioned_does_not_count() {
    let agy = Running::new();
    agy.choose("Gemini Neon (Medium)", 60);
    agy.user();
    agy.answer("gemini-4-neon-medium", "run_command", 1);
    let text = "Gemini Carbon (High)\nModel set to Gemini Carbon (High)\n  done";
    assert_eq!(agy.model(text).await[0], "Gemini Neon (Medium)");
    // Without its log nothing tells what was chosen.
    fs::remove_file(agy.tmp.path().join(format!("{}/fd/7", agy.pid))).unwrap();
    fs::remove_file(agy.log()).unwrap();
    let state = agy.look_with(&AgyProvider::default(), agy.pid, text).await;
    assert_eq!(state.current_model_label, "");
    assert_eq!(state.current_effort, "");
    assert_eq!(state.current_model_id, "");
}

#[tokio::test]
async fn it_comes_back_with_the_model_that_was_chosen() {
    let agy = Running::new();
    let chosen = async || {
        let chosen = agy.p.chosen_model(agy.pid, &agy.env).await;
        chosen.map(|chosen| (chosen.id, chosen.has_planner))
    };
    let is = |id: &str, has_planner| Some((id.to_owned(), has_planner));
    assert_eq!(chosen().await, None);
    agy.choose("Orchestrator (Neon)", 60);
    agy.turn("gemini-4-neon-xhigh", "gemini-4-neon-medium", 50);
    assert_eq!(chosen().await, is("gemini-pro-orchestrator-neon", true));
    agy.choose("Orchestrator (Carbon)", 40);
    assert_eq!(chosen().await, is("gemini-pro-orchestrator", true));
    // Two threads have written at once. Nobody knows what was chosen then.
    Running::append(
        &agy.log(),
        "I0101 08:00:00.1  9 model_config_manager.go:568] Propagating selected model override to backend: label=\"GemI0101 08:00:00.2  8 x.go:1] y\n",
    );
    assert_eq!(chosen().await, None);
    agy.choose("Gemini Neon (Low)", 30);
    assert_eq!(chosen().await, is("gemini-4-neon-low", false));
    // What it has planned may be from before.
    agy.choose("Orchestrator (Neon)", 20);
    assert_eq!(chosen().await, is("gemini-pro-orchestrator-neon", false));
    // It is not in the list, so nobody knows which option brings it back.
    agy.choose("Gemini Xenon (Low)", 10);
    assert_eq!(chosen().await, None);
}

/// Two that were started in the same second write into one log, over each other.
#[tokio::test]
async fn nothing_is_certain_in_a_log_that_is_shared() {
    let chosen = async |agy: &Running| {
        let chosen = agy.p.chosen_model(agy.pid, &agy.env).await;
        chosen.map(|chosen| chosen.id)
    };
    let agy = Running::new();
    for _ in 0..3 {
        agy.choose("Orchestrator (Neon)", 60);
    }
    let id = chosen(&agy).await;
    assert_eq!(id.as_deref(), Some("gemini-pro-orchestrator-neon"));
    // That is the user, later.
    agy.choose("Gemini Neon (Low)", 30);
    assert_eq!(chosen(&agy).await.as_deref(), Some("gemini-4-neon-low"));
    // One says it three times at its start.
    agy.choose("Gemini Neon (Low)", 60);
    assert_eq!(chosen(&agy).await, None);

    // The later one has emptied the log.
    let agy = Running::new();
    fs::write(agy.log(), Running::header(agy.pid + 1)).unwrap();
    agy.choose("Orchestrator (Neon)", 60);
    assert_eq!(chosen(&agy).await, None);
}

#[tokio::test]
async fn an_orchestrator_is_named_after_its_planner() {
    let agy = Running::new();
    // The log says the same with every planner.
    agy.choose("Orchestrator (Neon)", 60);
    agy.turn("gemini-4-neon-xhigh", "gemini-4-neon-medium", 50);
    assert_eq!(agy.model("").await[1], "xhigh");
    // A message during a turn is read by the executor.
    agy.user();
    agy.answer("gemini-4-neon-xhigh", "exit_plan_mode", 40);
    agy.answer("gemini-4-neon-medium", "run_command", 40);
    agy.user();
    agy.answer("gemini-4-neon-medium", "run_command", 40);
    agy.answer("gemini-4-neon-medium", "", 40);
    assert_eq!(agy.model("").await[1], "xhigh");
    // The executor hands back.
    agy.user();
    agy.answer("gemini-4-neon-medium", "enter_plan_mode", 40);
    assert_eq!(agy.model("").await[1], "xhigh");
    // Another planner. Who it is shows with its first answer.
    agy.choose("Orchestrator (Neon)", 30);
    assert_eq!(agy.model(OLD_BAR).await[..2], ["Orchestrator (Neon)", ""]);
    let bar = NEW_BAR.replace("Neon · high", "Carbon · medium");
    let carbon = ["Orchestrator (Carbon)", "medium", "gemini-pro-orchestrator"];
    assert_eq!(agy.model(&bar).await, carbon);
    agy.turn("gemini-4-carbon-low", "gemini-4-neon-medium", 20);
    assert_eq!(agy.model("").await[..2], ["Orchestrator (Carbon)", "low"]);
}

#[tokio::test]
async fn the_status_line_serves_without_the_log() {
    let agy = Running::new();
    fs::remove_file(agy.tmp.path().join(format!("{}/fd/7", agy.pid))).unwrap();
    for (bar, label, effort) in [
        (NEW_BAR, "Orchestrator (Neon)", "high"),
        (OLD_BAR, "Orchestrator (Neon)", ""),
        (
            "? for shortcuts   plan · Gemini Neon · xhigh · ▇ 81%(3d) · /tasks",
            "Gemini Neon (Xhigh)",
            "xhigh",
        ),
        (
            "\x1b[1m● Gemini Helium (Low) │ ctx 12%\x1b[0m",
            "Gemini Helium (Low)",
            "low",
        ),
        ("a menu", "Gemini Helium (Low)", "low"),
    ] {
        assert_eq!(agy.model(bar).await[..2], [label, effort], "{bar}");
    }
}

#[tokio::test]
async fn files_that_did_not_change_are_not_read_again() {
    let agy = Running::new();
    agy.choose("Orchestrator (Neon)", 60);
    agy.turn("gemini-4-neon-high", "gemini-helium-high", 50);
    let first = agy.look("").await;
    let files = [agy.log(), agy.session.clone()];
    let mode = |mode| {
        for file in &files {
            fs::set_permissions(file, fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    mode(0o000);
    assert_eq!(agy.look("").await, first);
    mode(0o600);
    // Half a line is not taken for a whole one, nor read again and again.
    let half = "I1230 12:03:13.707052    2371 model_config_manager.go:568] Propagating sel";
    Running::append(&agy.log(), half);
    Running::append(&agy.session, r#"{"type":"USER_INPUT","sta"#);
    assert_eq!(agy.look("").await, first);
    mode(0o000);
    assert_eq!(agy.look("").await, first);
    mode(0o600);
}

#[tokio::test]
async fn the_log_of_a_later_agy_says_nothing_about_this_one() {
    let agy = Running::new();
    agy.choose("Gemini Neon (XHigh)", 60);
    agy.follow(agy.pid, 8660, "Orchestrator (Neon)");
    let [label, effort, _] = agy.model("").await;
    assert_eq!([&*label, &*effort], ["Gemini Neon (Xhigh)", "xhigh"]);
    // Only the other one is left.
    fs::remove_file(agy.tmp.path().join(format!("{}/fd/7", agy.pid))).unwrap();
    let state = agy.look_with(&AgyProvider::default(), agy.pid, "").await;
    assert_eq!(
        (state.is_complete, &*state.current_model_label),
        (false, "")
    );
}

#[tokio::test]
async fn its_own_log_replaces_another_one_but_not_the_reverse() {
    let agy = Running::new();
    let new = Started::new();
    let pid = new.0.id();
    let label = async || agy.look_with(&agy.p, pid, "").await.current_model_label;
    agy.follow(pid, 20, "Gemini Carbon (Low)");
    assert_eq!(label().await, "Gemini Carbon (Low)");
    agy.follow(pid, 1, "Gemini Neon (High)");
    assert_eq!(label().await, "Gemini Neon (High)");
    for seconds in [10, 600] {
        agy.follow(pid, seconds, "Gemini Carbon (Low)");
        assert_eq!(label().await, "Gemini Neon (High)");
    }
}

#[tokio::test]
async fn a_long_read_does_not_hold_up_others() {
    let agy = Running::new();
    agy.choose("Orchestrator (Neon)", 60);
    let step = json!({"type":"GENERIC","status":"DONE","content":"x".repeat(1000)});
    let long = format!("{step}\n").repeat(60_000);
    fs::write(&agy.session, long).unwrap();
    // Another agy, in a menu.
    let other = Started::new();
    agy.follow(other.0.id(), 1, "Orchestrator (Neon)");
    agy.p.warm_model_catalog(&agy.env).await;

    let mut first = std::pin::pin!(agy.look(""));
    let begin = tokio::time::timeout(std::time::Duration::from_millis(20), &mut first);
    assert!(begin.await.is_err(), "this test needs a longer file");
    let second = agy.p.inspect_model_state(other.0.id(), "", "", &agy.env);
    let second = second.await.unwrap();
    assert_eq!(second.current_model_label, "Orchestrator (Neon)");
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let is_reading = first.as_mut().poll(&mut cx).is_pending();
    assert!(is_reading, "it had to wait for the other one");
    first.await;
}

#[tokio::test]
async fn a_session_file_that_is_written_anew() {
    let agy = Running::new();
    agy.choose("Orchestrator (Neon)", 60);
    agy.user();
    let before = fs::read_to_string(&agy.session).unwrap();
    // The answer is still being written, so its tool is missing.
    agy.answer("gemini-4-neon-low", "", 50);
    let running = fs::read_to_string(&agy.session).unwrap();
    fs::write(
        &agy.session,
        running.replace("DONE\",\"step", "RUNNING\",\"step"),
    )
    .unwrap();
    agy.look("").await;
    fs::write(&agy.session, before).unwrap();
    agy.answer("gemini-4-neon-low", "exit_plan_mode", 50);
    agy.answer("gemini-4-neon-medium", "run_command", 49);
    agy.user();
    agy.answer("gemini-4-neon-medium", "", 48);
    let state = agy.look("").await;
    assert_eq!(state.current_effort, "low");
    // For a moment it is empty, and then only its beginning is there.
    let whole = fs::read_to_string(&agy.session).unwrap();
    for part in [
        "",
        &whole[..40],
        whole.split_inclusive('\n').next().unwrap(),
    ] {
        fs::write(&agy.session, part).unwrap();
        assert_eq!(agy.look("").await, state, "{part}");
    }
    // Another file takes its place.
    let new = agy.tmp.path().join("new");
    fs::write(&new, whole).unwrap();
    fs::rename(&new, &agy.session).unwrap();
    assert_eq!(agy.look("").await, state);
    agy.choose("Orchestrator (Neon)", 40);
    agy.turn("gemini-4-neon-xhigh", "gemini-4-neon-medium", 30);
    assert_eq!(agy.model("").await[1], "xhigh");
}

#[tokio::test]
async fn a_line_that_got_mixed_up_does_not_count() {
    let agy = Running::new();
    let text = "Propagating selected model override to backend: label=";
    let torn = format!(
        "I1230 12:20:38.600000     300 model_config_manager.go:568] {text}\"OrcheI1230 12:20:38.600100     301 http_helpers.go:974] URL: \"x\"\n"
    );
    Running::append(&agy.log(), &torn);
    assert!(!agy.look("").await.is_complete, "something was chosen");
    agy.choose("Gemini Neon (High)", 60);
    Running::append(&agy.log(), &torn);
    // Agy writes a command of several lines as it is.
    let command = format!(
        "I1230 12:20:39.600000     300 go_command.go:1541] {text}\"Gemini Carbon (Low)\"\n"
    );
    Running::append(&agy.log(), &command);
    assert_eq!(agy.model("").await[0], "Gemini Neon (High)");
}

#[tokio::test]
async fn what_cannot_be_read_now_is_not_reported_as_empty() {
    let agy = Running::new();
    let state = agy.look("").await;
    assert!(state.is_complete, "nothing was chosen yet");
    agy.choose("Orchestrator (Neon)", 60);
    agy.turn("gemini-4-neon-xhigh", "gemini-helium-high", 50);
    let state = agy.look("").await;
    assert!(state.is_complete);
    assert_eq!(state.current_effort, "xhigh");
    // Both have grown, and cannot be opened.
    let files = [agy.log(), agy.session.clone()];
    let mode = |mode| {
        for file in &files {
            fs::set_permissions(file, fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    Running::append(&agy.log(), "I1230 12:03:13.707052     215 x.go:1] more\n");
    agy.user();
    mode(0o000);
    let [label, effort, _] = agy.model("").await;
    assert_eq!([&*label, &*effort], ["Orchestrator (Neon)", "xhigh"]);
    // The daemon has just started.
    let new = AgyProvider::default();
    assert!(!agy.look_with(&new, agy.pid, "").await.is_complete);
    mode(0o600);
    fs::set_permissions(&agy.session, fs::Permissions::from_mode(0o000)).unwrap();
    let state = agy.look_with(&new, agy.pid, "").await;
    assert_eq!((state.is_complete, &*state.current_effort), (false, ""));
    mode(0o600);
    assert_eq!(
        agy.look_with(&new, agy.pid, "").await.current_effort,
        "xhigh"
    );
    // The files of the process cannot be listed.
    let other = Started::new();
    assert!(!agy.look_with(&new, other.0.id(), "").await.is_complete);
    // The list of the models cannot be had yet, so the planner has no name.
    let exe = agy.tmp.path().join("agy");
    fs::remove_file(exe).unwrap();
    let new = AgyProvider::default();
    let state = agy.look_with(&new, agy.pid, "").await;
    assert_eq!(
        (state.is_complete, &*state.current_model_label),
        (false, "")
    );
}

#[tokio::test]
async fn the_planner_after_a_stop_and_in_another_conversation() {
    let mut agy = Running::new();
    agy.choose("Orchestrator (Neon)", 60);
    agy.user();
    agy.answer("gemini-4-neon-medium", "run_command", 50);
    agy.choose("Orchestrator (Neon)", 40);
    let step = json!({"type":"GENERIC","source":"MODEL","status":"CANCELED"});
    Running::append(&agy.session, &format!("{step}\n"));
    agy.user();
    agy.answer("gemini-4-neon-xhigh", "run_command", 30);
    assert_eq!(agy.model("").await[1], "xhigh");
    // `/clear`: the choice stays.
    agy.session = agy.tmp.path().join("other.jsonl");
    assert_eq!(agy.model("").await[1], "xhigh");
}

#[tokio::test]
async fn model_commands_and_the_list_of_models() {
    let (tmp, env, _) = setup();
    let exe = tmp.path().join("agy");
    fs::write(
        &exe,
        r#"#!/bin/sh
[ "$3" = models ] || exit 1
printf 'sample-high  Sample (High)\nsample-low  Sample (Low)\nsample-low  Ignored\nfixed  Fixed\n'
"#,
    )
    .unwrap();
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
    let p = AgyProvider::default();
    p.warm_model_catalog(&env).await;
    fs::remove_file(exe).unwrap();
    let inspect = |screen| p.inspect_model_state(0, screen, "", &env);
    let state = inspect("Sample (High) │ ctx").await.unwrap();
    assert_eq!(state.models.len(), 2);
    assert_eq!(state.current_model_id, "sample-high");
    assert_eq!(state.current_effort, "high");
    assert_eq!(state.available_efforts, ["low", "high"]);
    assert_eq!(
        p.build_switch_model_command(&state.models[0], "bad"),
        "/model sample-high"
    );
    assert_eq!(
        p.build_switch_model_command(&state.models[0], "LOW"),
        "/model sample-low"
    );
    assert_eq!(
        p.build_switch_model_command(&state.models[1], ""),
        "/model fixed"
    );
    assert_eq!(p.build_switch_effort_command(" XHIGH "), "/effort xhigh");
    assert_eq!(p.build_switch_effort_command("unknown"), "");
    // Nothing is kept for a process that is not known.
    assert_eq!(inspect("").await.unwrap().current_model_id, "");
    let state = inspect("Orchestrator (Neon) │ ctx").await.unwrap();
    assert_eq!(state.current_model_id, "gemini-pro-orchestrator-neon");
    assert!(!state.supports_effort_switch);
    let p = AgyProvider::default();
    let state = p.inspect_model_state(0, "Gemini Neon (XHigh) │ ctx", "", &env);
    let state = state.await.unwrap();
    assert!(!state.supports_model_switch);
    assert_eq!(state.current_model_label, "Gemini Neon (Xhigh)");
    assert_eq!(state.current_effort, "xhigh");
}

#[tokio::test]
async fn messages_of_other_agents_are_shown_whatever_way_they_came() {
    let (_tmp, env, r) = setup();
    let system = |sender: &str, text: &str| {
        let text = format!(
            "The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-26T06:40:31Z sender={sender} priority=MESSAGE_PRIORITY_HIGH content={text}\n</SYSTEM_MESSAGE>"
        );
        json!({"type":"SYSTEM_MESSAGE","source":"SYSTEM","created_at":"2026-12-26T06:40:31Z","content":text})
    };
    let task = "[axon] dispatch=d-1 from=a:p-1 | axon channel read a/1 | work";
    let report = "DONE: ready | axon channel read a/1";
    let alert = "BLOCKED: [watchdog] processExited dispatch=d-1";
    let typed = json!({"type":"USER_INPUT","source":"USER_EXPLICIT",
        "content":format!("<USER_REQUEST>\n{task}\n</USER_REQUEST>")});
    let rows = [
        typed,
        system("system", task),
        system("system", report),
        system("system", alert),
        system("system", "[Notice] All your subagents have been stopped."),
        system("c1/task-2", "a tool said | axon channel read a/1"),
    ];
    let raw: String = rows.iter().map(|r| format!("{r}\n")).collect();
    fs::write(&r.transcript_path, raw).unwrap();
    let (entries, _) = AgyProvider::default()
        .fetch_history(&r, 20, &env)
        .await
        .unwrap();
    let texts: Vec<_> = entries
        .iter()
        .filter(|e| e.role == "user")
        .map(|e| e.text.as_str())
        .collect();
    assert_eq!(texts, [task, task, report, alert]);
}

#[tokio::test]
async fn background_starts_and_finishes() {
    let (_tmp, env, r) = setup();
    let start = json!({"type":"GENERIC","source":"MODEL","status":"RUNNING","content":"Tool is running as a background task with task id: task-1\nTask Description: checking"});
    let done = json!({"type":"SYSTEM_MESSAGE","content":"[Message] Task id \"task-1\" finished with result:\nCommand exited with code 2\nDuration: 1s"});
    fs::write(&r.transcript_path, format!("{start}\n{done}\n")).unwrap();
    let p = AgyProvider::default();
    let e = p
        .poll_transcript(&r, Some(&StreamCursor::default()), &env)
        .await
        .unwrap()
        .entries;
    assert_eq!(e[0].background_events[0].title, "checking");
    assert_eq!(e[1].role, "bg_event");
    assert_eq!(e[1].background_events[0].id, "task-1");
    assert_eq!(
        e[1].background_events[0].status,
        Some(BackgroundTaskStatus::Error)
    );
    assert_eq!(e[1].background_events[0].detail, "exit 2 · 1s");
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in e.iter().flat_map(|item| &item.background_events) {
        tracker.apply(event, chrono::Utc::now());
    }
    let tasks = tracker.items();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].title, "checking");
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Error);
}

const CONVERSATION: &str = "00000000-0000-4000-8000-000000000001";

fn at_step(step: i64, kind: &str, content: String) -> Value {
    let source = if kind == "GENERIC" { "MODEL" } else { "SYSTEM" };
    json!({"step_index":step,"type":kind,"source":source,"status":"DONE","content":content,
        "created_at":format!("2026-01-01T00:{:02}:00Z", step)})
}

fn commands(step: i64, commands: &[(&str, &str)]) -> Value {
    let calls: Vec<_> = commands
        .iter()
        .map(|(summary, line)| {
            json!({"name":"run_command","args":{
                "toolSummary":format!("\"{summary}\""),"CommandLine":format!("\"{line}\"")}})
        })
        .collect();
    json!({"step_index":step,"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","tool_calls":calls})
}

fn went_on(step: i64, line: &str) -> Value {
    let text = format!(
        "Created At: 2026-01-01T00:00:00Z\nTool is running as a background task with task id: {CONVERSATION}/task-{step}\nTask Description: {line}\nTask logs are available at: file:///tmp/task-{step}.log"
    );
    let mut row = at_step(step, "GENERIC", text);
    row["status"] = "RUNNING".into();
    row
}

fn result_at(step: i64, text: &str) -> Value {
    let head = "Created At: 2026-01-01T00:00:00Z\nCompleted At: 2026-01-01T00:00:01Z\n";
    at_step(step, "GENERIC", format!("{head}{text}"))
}

async fn tasks_of(rows: &[Value]) -> Vec<crate::BackgroundTaskItem> {
    let (_tmp, env, r) = setup();
    let log: String = rows.iter().map(|row| format!("{row}\n")).collect();
    fs::write(&r.transcript_path, log).unwrap();
    let agy = AgyProvider::default();
    let events = agy.background_history(&r, &env).await.unwrap();
    let start = StreamCursor::default();
    let polled = agy.poll_transcript(&r, Some(&start), &env).await.unwrap();
    let polled = polled.entries.into_iter().flat_map(|e| e.background_events);
    assert_eq!(polled.collect::<Vec<_>>(), events);
    let mut tracker = crate::BackgroundTaskTracker::new();
    for event in &events {
        tracker.apply(event, chrono::Utc::now());
    }
    tracker.items()
}

#[tokio::test]
async fn a_cancelled_task_has_stopped() {
    let id = |n| format!("{CONVERSATION}/task-{n}");
    let result = result_at(4, &format!("Task \"{}\" cancelled.", id(2)));
    let message = at_step(
        5,
        "SYSTEM_MESSAGE",
        format!(
            "<SYSTEM_MESSAGE>\n[Message] timestamp=2026-01-01T00:05:00Z sender={0} priority=MESSAGE_PRIORITY_HIGH content=Task id \"{0}\" was canceled with result:\nTool execution was canceled\nLog: file:///tmp/task-2.log\n</SYSTEM_MESSAGE>",
            id(2)
        ),
    );
    // Either of them tells it.
    for told in [vec![&result, &message], vec![&result], vec![&message]] {
        let mut rows = vec![
            commands(1, &[("Serve", "serve"), ("Watch", "watch")]),
            went_on(2, "serve"),
            went_on(3, "watch"),
        ];
        rows.extend(told.into_iter().cloned());
        let tasks = tasks_of(&rows).await;
        let seen: Vec<_> = tasks
            .iter()
            .map(|t| (t.title.as_str(), t.status, t.detail.as_deref()))
            .collect();
        assert_eq!(
            seen,
            [
                ("Watch", BackgroundTaskStatus::Running, None),
                ("Serve", BackgroundTaskStatus::Done, Some("Stopped")),
            ]
        );
    }
    // A command that prints the same says nothing.
    let quoted = result_at(4, &format!("Output:\nTask \"{}\" cancelled.", id(2)));
    let other = "Output:\nTool is running as a background task with task id: other/task-9";
    let rows = [
        commands(1, &[("Serve", "serve")]),
        went_on(2, "serve"),
        quoted,
        result_at(5, other),
    ];
    let tasks = tasks_of(&rows).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Running);
}

/// The output of a task can quote anything, also from this repository.
#[tokio::test]
async fn what_a_message_quotes_ends_nothing() {
    let id = |n| format!("{CONVERSATION}/task-{n}");
    let message = |sender: &str, content: String| {
        let text = format!(
            "The following is a <SYSTEM_MESSAGE> not actually sent by the user\n[Message] timestamp=2026-01-01T00:05:00Z sender={sender} priority=MESSAGE_PRIORITY_HIGH content={content}"
        );
        at_step(5, "SYSTEM_MESSAGE", text)
    };
    for end in ["was canceled with result:", "finished with result:"] {
        let sentence = format!("Task id \"{}\" {end}", id(3));
        let whole = format!("[Message] sender={} content={sentence}", id(3));
        for quoted in [&sentence, &format!("text: {whole}"), &whole] {
            let output = |status| {
                format!(
                    "Task id \"{}\" {status} with result:\nCommand exited with code 0\nCommand output:\n{quoted}\n1",
                    id(2)
                )
            };
            for (told, status) in [
                (message(&id(2), output("finished")), "exit 0"),
                (message(&id(2), output("was canceled")), "Stopped"),
            ] {
                let rows = [
                    commands(1, &[("Test", "test"), ("Serve", "serve")]),
                    went_on(2, "test"),
                    went_on(3, "serve"),
                    told,
                ];
                let tasks = tasks_of(&rows).await;
                let seen: Vec<_> = tasks
                    .iter()
                    .map(|t| (t.title.as_str(), t.status, t.detail.as_deref()))
                    .collect();
                assert_eq!(
                    seen,
                    [
                        ("Serve", BackgroundTaskStatus::Running, None),
                        ("Test", BackgroundTaskStatus::Done, Some(status)),
                    ],
                    "{quoted}"
                );
            }
        }
        // So can another agent.
        let mut other = message(CONVERSATION, format!("I saw {sentence}"));
        other["step_index"] = 6.into();
        let rows = [
            commands(1, &[("Test", "test"), ("Serve", "serve")]),
            went_on(3, "serve"),
            message("system", format!("I saw this:\n{sentence}")),
            other,
        ];
        let tasks = tasks_of(&rows).await;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].status, BackgroundTaskStatus::Running);
    }
}

/// These commands, and the question which tasks run.
fn and_a_list(step: i64, others: &[(&str, &str)]) -> Value {
    let mut row = commands(step, others);
    let list = json!({"name":"manage_task","args":{"Action":"\"list\""}});
    row["tool_calls"].as_array_mut().unwrap().push(list);
    row
}

/// It is answered at once, while the command before it is still waited for.
#[tokio::test]
async fn a_list_says_nothing_of_a_command_of_the_same_turn() {
    let none = "No background tasks are currently running.";
    let rows = [
        commands(1, &[("Watch", "watch")]),
        went_on(2, "watch"),
        and_a_list(3, &[("Serve", "serve")]),
        went_on(4, "serve"),
        result_at(5, none),
    ];
    let tasks = tasks_of(&rows).await;
    let running: Vec<_> = tasks
        .iter()
        .filter(|t| t.status == BackgroundTaskStatus::Running)
        .map(|t| t.title.as_str())
        .collect();
    assert_eq!(running, ["Serve"]);
}

#[tokio::test]
async fn a_list_that_the_log_has_cut_ends_nothing() {
    let mut list = result_at(4, "No background tasks are currently running.");
    list["truncated_fields"] = json!(["content"]);
    let rows = [
        commands(1, &[("Serve", "serve")]),
        went_on(2, "serve"),
        and_a_list(3, &[]),
        list,
    ];
    let tasks = tasks_of(&rows).await;
    assert_eq!(tasks[0].status, BackgroundTaskStatus::Running);
}

#[tokio::test]
async fn the_history_of_tasks_is_read_from_the_full_log() {
    let (_tmp, env, r) = setup();
    fs::write(&r.transcript_path, "").unwrap();
    let full = r
        .transcript_path
        .replace("transcript.jsonl", "transcript_full.jsonl");
    // A row that is still written, or was cut off, says nothing.
    let mut late = commands(3, &[("Later", "later")]);
    late["status"] = "RUNNING".into();
    let rows = [
        commands(1, &[("Serve", "serve")]),
        went_on(2, "serve"),
        late,
    ];
    let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
    fs::write(&full, format!("{text}{}", went_on(4, "later"))).unwrap();
    let agy = AgyProvider::default();
    let events = agy.background_history(&r, &env).await.unwrap();
    let actions: Vec<_> = events.iter().map(|e| e.action.as_str()).collect();
    assert_eq!(actions, ["pending_call", "start", "pending_call"]);
    assert_eq!(events[0].subtitle, "serve");

    let stop = std::sync::atomic::AtomicBool::new(true);
    let events = history::background_events(Path::new(&full), &stop).unwrap();
    assert!(events.is_empty());
}

#[tokio::test]
async fn the_list_of_running_tasks_ends_the_others() {
    let listed = |step: i64| {
        let task = json!({"taskId":format!("{CONVERSATION}/task-{step}"),"toolSummary":"Any"});
        format!(
            "You have 1 background task(s) currently running:\n{}",
            json!([task])
        )
    };
    let none = "No background tasks are currently running.".to_owned();
    let cut = "You have 1 background task(s) currently running:\n[{\"taskId\":\"a".to_owned();
    let fewer = listed(3).replace("have 1", "have 2");
    let other = "You have 1 background task(s) currently running:\n- Watch []".to_owned();
    for (text, running) in [(listed(3), 1), (none, 0), (cut, 2), (fewer, 2), (other, 2)] {
        let rows = [
            commands(1, &[("Serve", "serve"), ("Watch", "watch")]),
            went_on(2, "serve"),
            went_on(3, "watch"),
            and_a_list(4, &[]),
            result_at(5, &text),
        ];
        let tasks = tasks_of(&rows).await;
        let left: Vec<_> = tasks
            .iter()
            .filter(|t| t.status == BackgroundTaskStatus::Running)
            .collect();
        assert_eq!(left.len(), running, "{text}");
        assert!(running != 1 || left[0].title == "Watch");
    }
}

#[tokio::test]
async fn a_task_is_named_after_its_own_command() {
    let rows = [
        // These two end at once.
        commands(1, &[("Look at files", "ls"), ("Count lines", "wc")]),
        result_at(2, "Command exited with code 0"),
        result_at(3, "Command exited with code 0"),
        commands(
            4,
            &[
                ("Read it", "cat"),
                ("Fetch the package", "curl"),
                ("Build", "make"),
            ],
        ),
        result_at(5, "Command exited with code 0"),
        went_on(6, "curl"),
        went_on(7, "make"),
        // Its call is not in the log.
        went_on(9, "sleep"),
    ];
    let names: Vec<_> = (tasks_of(&rows).await.into_iter())
        .map(|t| (t.title, t.subtitle))
        .collect();
    let name = |title: &str, line: Option<&str>| (title.to_owned(), line.map(str::to_owned));
    assert_eq!(
        names,
        [
            name("sleep", None),
            name("Build", Some("make")),
            name("Fetch the package", Some("curl")),
        ]
    );
}

#[tokio::test]
async fn empty_log_restarts_step_numbers() {
    let (_tmp, env, r) = setup();
    let p = AgyProvider::default();
    fs::write(&r.transcript_path, LOG).unwrap();
    let anchor = p.poll_transcript(&r, None, &env).await.unwrap();
    fs::write(&r.transcript_path, "").unwrap();
    let empty = p
        .poll_transcript(&r, anchor.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    fs::write(
        &r.transcript_path,
        format!("{}\n", LOG.lines().next().unwrap()),
    )
    .unwrap();
    let fresh = p
        .poll_transcript(&r, empty.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(fresh.entries.len(), 2);
    assert_eq!(fresh.next_cursor.unwrap().last_step_index, Some(1));
}

#[tokio::test]
async fn timed_out_catalog_probe_and_invalid_switch() {
    use std::time::Duration;
    let (tmp, env, _) = setup();
    let exe = tmp.path().join("agy");
    fs::write(&exe, "#!/bin/sh\nexec /bin/sleep 10\n").unwrap();
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        models::probe(&env, Duration::from_millis(50)),
    )
    .await
    .unwrap();
    assert!(result.is_empty());
    let bad = ModelFamilyOption {
        id: "bad\u{1b}id".into(),
        ..Default::default()
    };
    assert_eq!(
        AgyProvider::default().build_switch_model_command(&bad, ""),
        ""
    );
}

#[tokio::test]
async fn truncate_and_restart_between_polls() {
    let (_tmp, env, r) = setup();
    let p = AgyProvider::default();
    fs::write(&r.transcript_path, LOG).unwrap();
    let anchor = p.poll_transcript(&r, None, &env).await.unwrap();
    let new_first = json!({"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","content":"A new prompt"});
    fs::write(&r.transcript_path, format!("{new_first}\n")).unwrap();
    let fresh = p
        .poll_transcript(&r, anchor.next_cursor.as_ref(), &env)
        .await
        .unwrap();
    assert_eq!(fresh.entries.len(), 1);
    assert_eq!(fresh.entries[0].text, "A new prompt");
    assert_eq!(fresh.next_cursor.unwrap().last_step_index, Some(1));
}

fn step(index: i64, content: &str) -> String {
    format!(
        "{}\n",
        json!({"step_index":index,"source":"USER_EXPLICIT","type":"USER_INPUT","content":content})
    )
}

#[test]
fn rewrite_empty_window_preserves_entire_cursor() {
    let (_tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    fs::write(path, LOG).unwrap();
    let prev = history::poll(path, None).unwrap().next_cursor.unwrap();
    fs::write(path, []).unwrap();
    let empty = history::poll(path, Some(&prev)).unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.next_cursor.as_ref(), Some(&prev));
    fs::write(path, format!("{LOG}{}", step(6, "new"))).unwrap();
    let result = history::poll(path, empty.next_cursor.as_ref()).unwrap();
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].text, "new");
}

#[test]
fn rewrite_larger_than_one_batch_cannot_restart_numbering() {
    let (_tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    let mut contents = step(1, "old");
    // Padding consumes the 8 MiB batch before the later steps can be observed.
    let padding = " ".repeat(65535) + "\n";
    for _ in 0..128 {
        contents.push_str(&padding)
    }
    contents.push_str(&step(2, "old too"));
    fs::write(path, format!("{contents}{}", step(3, &"a".repeat(1024)))).unwrap();
    let prev = history::poll(path, None).unwrap().next_cursor.unwrap();
    assert_eq!(prev.last_step_index, Some(3));
    contents.push_str(&step(3, "short"));
    contents.push_str(&step(4, "new"));
    assert!((contents.len() as u64) < prev.offset);
    fs::write(path, &contents).unwrap();
    let batch = history::poll(path, Some(&prev)).unwrap();
    assert!(batch.entries.is_empty());
    let cursor = batch.next_cursor.unwrap();
    assert!(cursor.offset < contents.len() as u64);
    assert_eq!(cursor.last_step_index, Some(3));
    let next = history::poll(path, Some(&cursor)).unwrap();
    assert_eq!(next.entries.len(), 1);
    assert_eq!(next.entries[0].text, "new");
}

#[test]
fn rewrite_by_rename_keeps_the_session_watermark() {
    let (tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    fs::write(path, LOG).unwrap();
    let prev = history::poll(path, None).unwrap().next_cursor.unwrap();
    let replacement = tmp.path().join("replacement");
    fs::write(&replacement, format!("{LOG}{}", step(6, "new"))).unwrap();
    fs::rename(replacement, path).unwrap();
    let result = history::poll(path, Some(&prev)).unwrap();
    assert_ne!(prev.inode, result.next_cursor.as_ref().unwrap().inode);
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].text, "new");
    assert_eq!(result.next_cursor.unwrap().last_step_index, Some(6));
}

#[test]
fn rewrite_needs_observed_steps_strictly_below_watermark() {
    let (_tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    fs::write(path, step(1, "long original message")).unwrap();
    let prev = history::poll(path, None).unwrap().next_cursor.unwrap();
    for replacement in ["{}\n".into(), step(1, "short")] {
        fs::write(path, replacement).unwrap();
        let result = history::poll(path, Some(&prev)).unwrap();
        assert_eq!(result.next_cursor.unwrap().last_step_index, Some(1));
        assert!(result.entries.is_empty());
    }
}

#[test]
fn restore_selects_needed_fields_and_only_complete_matching_rows() {
    use std::io::Write;
    let (tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    let compact = [
        json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","truncated_fields":["thinking","tool_calls"],"thinking":"...","content":"ask","tool_calls":[]}),
        json!({"step_index":2,"source":"USER_EXPLICIT","type":"USER_INPUT","truncated_fields":["content"],"content":"..." }),
        json!({"step_index":3,"source":"MODEL","type":"GENERIC","truncated_fields":["content"],"content":"summary"}),
        json!({"step_index":4,"type":"SYSTEM_MESSAGE","truncated_fields":["content"],"content":"Task id \"a\" finished with result:\nCommand exited with code 0"}),
        json!({"step_index":5,"type":"SYSTEM_MESSAGE","truncated_fields":["content"],"content":"Task id \"b\" finished with result:\n..."}),
        json!({"step_index":6,"source":"USER_EXPLICIT","type":"USER_INPUT","truncated_fields":["content"],"content":"partial"}),
    ];
    let mut log = fs::File::create(path).unwrap();
    for row in compact {
        writeln!(log, "{row}").unwrap()
    }
    let mut full = fs::File::create(tmp.path().join("transcript_full.jsonl")).unwrap();
    writeln!(
        full,
        "{}",
        json!({"step_index":20,"nested":{"step_index":2},"content":"wrong"})
    )
    .unwrap();
    writeln!(full,"{}",json!({"step_index":1,"thinking":"more","content":"unrelated","tool_calls":[{"name":"read_file","args":{"Path":"demo"}}]})).unwrap();
    writeln!(full, "{}", json!({"step_index":2,"content":"user text"})).unwrap();
    writeln!(
        full,
        "{}",
        json!({"step_index":3,"content":"private output"})
    )
    .unwrap();
    for (index, id) in [(4, "a"), (5, "b")] {
        writeln!(full,"{}",json!({"step_index":index,"content":format!("Task id \"{id}\" finished with result:\nCommand exited with code 9")})).unwrap();
    }
    write!(full, "{}", json!({"step_index":6,"content":"unfinished"})).unwrap();
    let (entries, _) = history::fetch(path, 20, "").unwrap();
    assert_eq!(
        entries.iter().map(|e| e.text.as_str()).collect::<Vec<_>>(),
        [
            "more",
            "ask",
            "read_file(demo)",
            "user text",
            "summary",
            "",
            "",
            "partial"
        ]
    );
    assert_eq!(entries[5].background_events[0].detail, "exit 0");
    assert_eq!(entries[6].background_events[0].detail, "exit 9");
}

#[test]
fn restore_can_stop_before_an_oversized_trailing_history() {
    use std::io::Write;
    let (tmp, _env, r) = setup();
    let path = Path::new(&r.transcript_path);
    fs::write(path, LOG).unwrap();
    let mut full = fs::File::create(tmp.path().join("transcript_full.jsonl")).unwrap();
    full.write_all(FULL.as_bytes()).unwrap();
    // Sparse suffix puts the requested record outside the former 32 MiB tail.
    full.set_len(33 << 20).unwrap();
    let (entries, _) = history::fetch(path, 20, "").unwrap();
    assert_eq!(entries.last().unwrap().text, "Done with both tasks.");
}

#[tokio::test]
async fn restored_edit_and_quoted_write_are_counted_before_history_limit() {
    let (tmp, env, mut r) = setup();
    r.cwd = tmp.path().display().to_string();
    let target = tmp.path().join("src/demo");
    let compact = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":1,"truncated_fields":["tool_calls"],"tool_calls":[{"name":"edit_file","args":{"Path":"truncated"}}]});
    let full = json!({"step_index":1,"tool_calls":[{"name":"edit_file","args":{"Path":target,"Edits":[{"Target":"keep\nold","Replacement":"keep\n  new\nmore"}]}}]});
    let encoded = json!([{"Target":"foo","Replacement":"bar"}]).to_string();
    let calls = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":2,"tool_calls":[
        {"name":"write_file","args":{"Path":"\"out\"","Content":"\"a\\nb\\n\"","Append":"true"}},
        {"name":"edit_file","args":{"Path":"out","Edits":encoded}},
        {"name":"edit_file","args":{"Path":"out","Target":"gone","Replacement":""}}]});
    let end = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":3,"content":"done"});
    fs::write(
        tmp.path().join("transcript_full.jsonl"),
        format!("{full}\n"),
    )
    .unwrap();
    fs::write(&r.transcript_path, format!("{compact}\n{calls}\n{end}\n")).unwrap();
    let provider = AgyProvider::default();
    let entries = provider
        .poll_transcript(&r, Some(&StreamCursor::default()), &env)
        .await
        .unwrap()
        .entries;
    assert_eq!(entries[0].tool_diffs[0].hunks[0].lines[2].text, "+  new");
    assert_eq!(entries[1].tool_diffs[0].status, "modified");
    assert_eq!(entries[1].tool_diffs[0].additions, 2);
    let (history, _) = provider.fetch_history(&r, 1, &env).await.unwrap();
    let summary = history[0].diff_summary.as_ref().unwrap();
    assert_eq!(
        (summary.file_count, summary.additions, summary.deletions),
        (2, 5, 3)
    );
    assert_eq!(summary.files[0].path, "src/demo");
    assert_eq!(summary.files[1].path, "out");
}

#[tokio::test]
async fn restored_literal_quotes_and_missing_write_content() {
    let (tmp, env, r) = setup();
    let compact = json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":1,"truncated_fields":["tool_calls"]});
    let full = json!({"step_index":1,"tool_calls":[
        {"name":"edit_file","args":{"Path":"src","Edits":[{"Target":"\"foo\"","Replacement":"foo"}]}},
        {"name":"write_file","args":{"Path":"literal","Content":"\"foo\""}},
        {"name":"write_file","args":{"Path":"missing"}},
        {"name":"write_file","args":{"Path":"invalid","Content":false}},
        {"name":"write_file","args":{"Path":"empty","Content":""}},
        {"name":"edit_file","args":{"Path":"direct","Target":"\"foo\"","Replacement":"foo"}},
        {"name":"edit_file","args":{"Path":"\"encoded\"","Target":"\"foo\"","Replacement":"\"bar\""}}
    ]});
    fs::write(
        tmp.path().join("transcript_full.jsonl"),
        format!("{full}\n"),
    )
    .unwrap();
    fs::write(&r.transcript_path, format!("{compact}\n")).unwrap();
    let (entries, _) = AgyProvider::default()
        .fetch_history(&r, 0, &env)
        .await
        .unwrap();
    assert_eq!(entries.len(), 7);
    assert_eq!(entries[0].tool_diffs.len(), 1);
    let lines = &entries[0].tool_diffs[0].hunks[0].lines;
    assert_eq!(lines[0].text, "-\"foo\"");
    assert_eq!(lines[1].text, "+foo");
    assert_eq!(entries[1].tool_diffs[0].hunks[0].lines[0].text, "+\"foo\"");
    assert!(entries[2].tool_diffs.is_empty());
    assert!(entries[3].tool_diffs.is_empty());
    assert_eq!(entries[4].tool_diffs[0].additions, 0);
    assert_eq!(entries[5].tool_diffs[0].hunks[0].lines, *lines);
    let encoded = &entries[6].tool_diffs[0];
    assert_eq!(encoded.path, "encoded");
    assert_eq!(encoded.hunks[0].lines[0].text, "-foo");
    assert_eq!(encoded.hunks[0].lines[1].text, "+bar");
}

/// As in the documentation of the hooks that agy 1.6.4 carries.
#[test]
fn a_call_of_the_model_tells_its_first_step() {
    let hook = |raw: Value| AgyProvider::default().normalize_hook(&raw).unwrap();
    let call = hook(json!({"hookEventName": "PreInvocation", "invocationNum": 3,
        "initialNumSteps": 10, "conversationId": "c", "lastUserInput": "Fix it"}));
    assert_eq!(call.first_step, Some(10));
    let stop = hook(json!({"hookEventName": "Stop", "executionNum": 1,
        "terminationReason": "NO_TOOL_CALL", "fullyIdle": true}));
    assert_eq!((stop.first_step, &*stop.summary), (None, ""));
}
