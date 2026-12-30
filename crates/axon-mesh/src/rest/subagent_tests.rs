//! Codex works with subagents: the conversation, its state and its preview stay those of the agent.
use std::{
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use axon_dispatch::{SessionRecord, SessionService, tree::WorkspaceTreeService};
use axon_proto::{
    v1::{ProviderId, SessionStatus, TimelineItem},
    v2::ShimExitRecord,
};
use serde_json::{Value, json};

use crate::{Mesh, agent_fixture::AgentFixture, runtime::hook_from};

const MAIN: &str = "11111111-2222-4333-8444-555555555555";
const SUB: &str = "11111111-2222-4333-8444-555555555554";

struct Codex {
    f: AgentFixture,
    main: PathBuf,
    sub: PathBuf,
}

/// The fields that 0.180.0 begins the two files with, then some answers.
fn write(f: &AgentFixture, id: &str, answers: &[&str]) -> Result<PathBuf> {
    let mut meta = json!({"session_id": MAIN, "id": id, "cwd": "/w", "source": "cli"});
    if id == SUB {
        meta["parent_thread_id"] = MAIN.into();
        meta["source"] = json!({"subagent": {"thread_spawn": {"parent_thread_id": MAIN}}});
    }
    let mut lines = vec![json!({"type": "session_meta", "payload": meta})];
    let item = |item: Value| json!({"type": "event_msg", "payload": {"type": "item_completed", "item": item}});
    let text = |text: &str| json!([{"type": "input_text", "text": text}]);
    lines.push(item(json!({"type": "UserMessage", "content": text("go")})));
    for answer in answers {
        lines.push(
            json!({"type": "response_item", "payload": {"type": "message",
            "role": "assistant", "phase": "commentary",
            "content": [{"type": "output_text", "text": answer}]}}),
        );
    }
    let mut out = String::new();
    for (i, mut line) in lines.into_iter().enumerate() {
        line["timestamp"] = format!("2026-01-01T00:00:{i:02}Z").into();
        out += &format!("{line}\n");
    }
    let dir = f.dir().join("profile/sessions/2026/01/01");
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("rollout-2026-01-01T00-00-00-{id}.jsonl"));
    std::fs::write(&path, out)?;
    Ok(path)
}

impl Codex {
    /// It works on a prompt.
    async fn new() -> Result<Self> {
        let f = AgentFixture::of("codex").await?;
        let main = write(&f, MAIN, &["one", "two", "three"])?;
        let sub = write(&f, SUB, &["other one", "other two"])?;
        let c = Self { f, main, sub };
        c.hook("SessionStart", json!({"source": "startup"}))?;
        c.hook("UserPromptSubmit", json!({"prompt": "go"}))?;
        Ok(c)
    }

    fn send(&self, event: &str, file: &PathBuf, more: Value) -> Result<bool> {
        let mut raw = json!({"hook_event_name": event, "session_id": MAIN, "transcript_path": file,
            "cwd": "/w", "model": "gpt", "permission_mode": "default", "turn_id": "t"});
        let more = more.as_object().context("no object")?.clone();
        raw.as_object_mut().context("no object")?.extend(more);
        hook_from(&self.f.mesh, &self.f.pane, "codex", raw)
    }

    fn hook(&self, event: &str, more: Value) -> Result<bool> {
        self.send(event, &self.main, more)
    }

    fn sub_hook(&self, event: &str, mut more: Value) -> Result<bool> {
        more["agent_id"] = SUB.into();
        more["agent_type"] = "default".into();
        self.send(event, &self.sub, more)
    }

    fn record(&self) -> Result<SessionRecord> {
        let sessions = SessionService::new(self.f.mesh.store.clone());
        let record = sessions.by_instance(self.f.pane.instance_id.as_str())?;
        record.context("a session")
    }

    fn change(&self, change: impl FnOnce(&mut SessionRecord)) -> Result<()> {
        let mut now = self.record()?;
        change(&mut now);
        Ok(SessionService::new(self.f.mesh.store.clone()).upsert(&now)?)
    }
}

async fn page(mesh: &Mesh, record: &SessionRecord, query: &str) -> Result<Vec<TimelineItem>> {
    let uri = format!("/v1/sessions/{}/timeline?{query}", record.session.id);
    let page = super::sessions::timeline(mesh, record.clone(), &uri.parse()?).await?;
    let body = axum::body::to_bytes(page.into_body(), 4 << 20).await?;
    let mut page: Value = serde_json::from_slice(&body)?;
    Ok(serde_json::from_value(page["items"].take())?)
}

/// What the agent has said, read in two pages with a hook of the subagent before each.
async fn said(c: &Codex) -> Result<Vec<String>> {
    let ran = || json!({"tool_name": "Bash", "tool_input": {"command": "ls"}, "tool_response": ""});
    c.sub_hook("PostToolUse", ran())?;
    let last = page(&c.f.mesh, &c.record()?, "limit=2").await?;
    c.sub_hook("PostToolUse", ran())?;
    let before = format!("limit=9&before={}", last.first().context("no items")?.id);
    let mut all = page(&c.f.mesh, &c.record()?, &before).await?;
    all.extend(last);
    let words = all.into_iter().map(|i| i.markdown);
    Ok(words.filter(|w| !w.is_empty()).collect())
}

#[tokio::test]
async fn the_timeline_stays_that_of_the_agent() -> Result<()> {
    let c = Codex::new().await?;
    assert_eq!(said(&c).await?, ["one", "two", "three"]);
    let now = c.record()?;
    assert_eq!(now.native_session_id, MAIN);
    assert_eq!(now.transcript_path, c.main.display().to_string());
    c.f.close().await;
    Ok(())
}

#[tokio::test]
async fn the_state_stays_that_of_the_agent() -> Result<()> {
    let c = Codex::new().await?;
    let (mesh, id) = (&c.f.mesh, &c.f.pane.instance_id);
    let all = [
        "PostToolUse",
        "Stop",
        "UserPromptSubmit",
        "Interrupt",
        "SessionStart",
        "SessionEnd",
    ];
    let sub_hooks = || -> Result<()> {
        for event in all {
            let more = json!({"tool_name": "Bash", "tool_input": {"command": "ls"},
                "prompt": "other", "last_assistant_message": "other"});
            // One that does not belong here is ignored.
            c.sub_hook(event, more)?;
        }
        Ok(())
    };
    for status in [SessionStatus::Running, SessionStatus::Idle] {
        c.change(|r| {
            r.session.status = status;
            r.session.preview = "mine".into();
        })?;
        let before = c.record()?;
        sub_hooks()?;
        let now = c.record()?;
        assert!(now.active);
        assert_eq!(now.session.status, status);
        assert_eq!(now.session.preview, "mine");
        assert_eq!(now.session.unread_count, before.session.unread_count);
        assert_eq!(
            (now.run_id, now.transcript_path),
            (before.run_id, before.transcript_path)
        );
    }

    // The user still gets its request, and the agent goes on after it.
    c.change(|r| r.session.status = SessionStatus::Running)?;
    let tool = || json!({"tool_name": "Bash", "tool_input": {"command": "touch b"}});
    assert!(c.sub_hook("PermissionRequest", tool())?);
    assert_eq!(c.record()?.session.status, SessionStatus::Waiting);
    assert!(mesh.dialogs.lock().unwrap().is_open(id));
    assert_eq!(c.record()?.transcript_path, c.main.display().to_string());
    assert!(c.sub_hook("PostToolUse", tool())?);
    assert_eq!(c.record()?.session.status, SessionStatus::Running);
    assert!(!mesh.dialogs.lock().unwrap().is_open(id));
    c.f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_session_that_has_the_file_of_a_subagent_gets_its_own_back() -> Result<()> {
    let c = Codex::new().await?;
    c.change(|r| r.transcript_path = c.sub.display().to_string())?;
    // No client gets the other one, whatever comes first.
    let items = page(&c.f.mesh, &c.record()?, "limit=9").await?;
    let words: Vec<_> = items.iter().map(|i| &*i.markdown).collect();
    assert!(
        words.contains(&"three") && !words.contains(&"other one"),
        "{words:?}"
    );

    let (cancel, cancelled) = tokio::sync::oneshot::channel();
    let follows = c.f.mesh.follow_transcripts(cancelled);
    for _ in 0..100 {
        if c.record()?.transcript_path == c.main.display().to_string() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    drop(cancel);
    follows.await??;
    assert_eq!(c.record()?.transcript_path, c.main.display().to_string());
    c.f.close().await;
    Ok(())
}

/// Nothing is known of its dialogs then. The request is still in the database.
#[tokio::test]
async fn a_tool_of_a_subagent_leaves_the_request_of_the_agent_after_a_restart() -> Result<()> {
    let c = Codex::new().await?;
    let (mesh, id) = (&c.f.mesh, &c.f.pane.instance_id);
    let state = || -> Result<_> {
        let now = c.record()?;
        let sessions = SessionService::new(mesh.store.clone());
        let asks = sessions.has_pending(&now.session.id, &now.run_id)?;
        Ok((now.session.status, asks))
    };
    let tool = |command: &str| json!({"tool_name": "Bash", "tool_input": {"command": command}});
    assert!(c.hook("PermissionRequest", tool("touch a"))?);
    assert_eq!(state()?, (SessionStatus::Waiting, true));
    mesh.dialogs.lock().unwrap().clear(id);
    c.sub_hook("PostToolUse", tool("ls"))?;
    assert_eq!(state()?, (SessionStatus::Waiting, true));
    c.hook("PostToolUse", tool("touch a"))?;
    assert_eq!(state()?, (SessionStatus::Running, false));

    // Allowed on the phone, it is not open any more, but this shows that it is gone.
    assert!(c.sub_hook("PermissionRequest", tool("touch b"))?);
    assert!(mesh.dialogs.lock().unwrap().answered(id));
    c.sub_hook("PostToolUse", tool("touch b"))?;
    assert_eq!(state()?, (SessionStatus::Running, false));
    c.f.close().await;
    Ok(())
}

/// Older versions do not name it in the hook.
#[tokio::test]
async fn a_subagent_without_a_name_does_not_close_the_dialog_of_the_agent() -> Result<()> {
    let c = Codex::new().await?;
    let (mesh, id) = (&c.f.mesh, &c.f.pane.instance_id);
    let tool = || json!({"tool_name": "Bash", "tool_input": {"command": "ls"}});
    assert!(c.hook("PermissionRequest", tool())?);
    c.send("PostToolUse", &c.sub, tool())?;
    assert!(mesh.dialogs.lock().unwrap().is_open(id));
    let now = c.record()?;
    assert_eq!(now.session.status, SessionStatus::Waiting);
    let sessions = SessionService::new(mesh.store.clone());
    assert!(sessions.has_pending(&now.session.id, &now.run_id)?);
    c.hook("PostToolUse", tool())?;
    assert_eq!(c.record()?.session.status, SessionStatus::Running);
    c.f.close().await;
    Ok(())
}

/// Counts how often a file is opened.
#[cfg(target_os = "linux")]
struct Opens(std::fs::File);

#[cfg(target_os = "linux")]
impl Opens {
    fn of(path: &Path) -> Result<Self> {
        use std::os::{fd::FromRawFd, unix::ffi::OsStrExt};
        let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        // With the end of each, or the system reports several as one.
        let mask = libc::IN_OPEN | libc::IN_CLOSE;
        // SAFETY: the descriptor is new and nothing else has it, and the path outlives the call.
        let (file, watch) = unsafe {
            let fd = libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC);
            anyhow::ensure!(fd >= 0, "inotify");
            let file = std::fs::File::from_raw_fd(fd);
            (file, libc::inotify_add_watch(fd, path.as_ptr(), mask))
        };
        anyhow::ensure!(watch >= 0, "inotify");
        Ok(Self(file))
    }

    /// Since the last call.
    fn count(&mut self) -> Result<usize> {
        let mut events = [0; 4096];
        let read = match std::io::Read::read(&mut self.0, &mut events) {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => 0,
            read => read?,
        };
        // Those of a file have no name, so all have this size. The mask is the second number.
        let events = events[..read].chunks(size_of::<libc::inotify_event>());
        let mask = |e: &[u8]| u32::from_ne_bytes([e[4], e[5], e[6], e[7]]);
        Ok(events.filter(|e| mask(e) & libc::IN_OPEN != 0).count())
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hook_reads_the_file_only_if_nothing_else_tells_whose_it_is() -> Result<()> {
    let c = Codex::new().await?;
    let (mut main, mut sub) = (Opens::of(&c.main)?, Opens::of(&c.sub)?);
    let tool = || json!({"tool_name": "Bash", "tool_input": {"command": "ls"}});
    c.send("PostToolUse", &c.sub, tool())?;
    assert_eq!((main.count()?, sub.count()?), (0, 1), "no name");
    c.hook("PostToolUse", tool())?;
    c.sub_hook("PostToolUse", tool())?;
    assert_eq!((main.count()?, sub.count()?), (0, 0));
    c.f.close().await;
    Ok(())
}

/// Until the session has another file than `not`, for two seconds.
async fn corrected(c: &Codex, not: &str) -> Result<String> {
    for _ in 0..100 {
        if c.record()?.transcript_path != not {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(c.record()?.transcript_path)
}

#[tokio::test]
async fn a_session_that_cannot_be_stored_does_not_keep_others_from_their_files() -> Result<()> {
    let c = Codex::new().await?;
    let mesh = &c.f.mesh;
    let sub = c.sub.display().to_string();
    c.change(|r| r.transcript_path = sub.clone())?;
    // The pane of this one ended while the daemon was down. It comes first.
    let tree = WorkspaceTreeService::new(mesh.store.clone());
    let ended = tree.create_window("s", "we", "ended", "p-ended")?;
    let mut other = mesh.providers.new_session(&ended, ProviderId::Codex)?;
    other.native_session_id = MAIN.into();
    other.transcript_path = sub.clone();
    other.session.updated_at = chrono::Utc::now() + chrono::Duration::minutes(1);
    let sessions = SessionService::new(mesh.store.clone());
    sessions.upsert(&other)?;
    tree.record_exit(&ShimExitRecord {
        pane_id: "p-ended".into(),
        instance_id: ended.instance_id.clone(),
        exit_code: None,
        exit_reason: "gone".into(),
        exited_at: chrono::Utc::now(),
        final_offset: 0,
    })?;
    assert_eq!(sessions.list()?[0].pane_key, other.pane_key);

    let (cancel, cancelled) = tokio::sync::oneshot::channel();
    let follows = mesh.follow_transcripts(cancelled);
    let path = corrected(&c, &sub).await?;
    drop(cancel);
    follows.await??;
    assert_eq!(path, c.main.display().to_string());
    c.f.close().await;
    Ok(())
}

#[tokio::test]
async fn others_use_the_database_while_the_files_of_sessions_are_corrected() -> Result<()> {
    let c = Codex::new().await?;
    let sub = c.sub.display().to_string();
    c.change(|r| r.transcript_path = sub.clone())?;
    // Whoever reads this waits until it is written.
    let text = std::fs::read(&c.sub)?;
    std::fs::remove_file(&c.sub)?;
    let made = std::process::Command::new("mkfifo").arg(&c.sub).status()?;
    anyhow::ensure!(made.success(), "mkfifo");
    let (cancel, cancelled) = tokio::sync::oneshot::channel();
    let follows = c.f.mesh.follow_transcripts(cancelled);
    let path = c.sub.clone();
    let (opened, is_open) = tokio::sync::oneshot::channel();
    let (go, may_go) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let mut pipe = std::fs::OpenOptions::new().write(true).open(path)?;
        let _ = opened.send(());
        let _ = may_go.recv();
        pipe.write_all(&text)
    });
    is_open.await?;
    let other = c.f.mesh.db(|_| Ok(()));
    let is_free = tokio::time::timeout(Duration::from_secs(2), other).await;
    go.send(())?;
    let path = corrected(&c, &sub).await?;
    drop(cancel);
    follows.await??;
    assert!(is_free.is_ok(), "the database was held");
    assert_eq!(path, c.main.display().to_string());
    c.f.close().await;
    Ok(())
}

/// The path also tells the profile of the account.
#[tokio::test]
async fn a_session_keeps_its_path_if_its_own_file_is_not_found() -> Result<()> {
    let c = Codex::new().await?;
    std::fs::remove_file(&c.main)?;
    let sub = c.sub.display().to_string();
    c.change(|r| r.transcript_path = sub.clone())?;
    c.f.mesh.correct_files().await;
    assert_eq!(c.record()?.transcript_path, sub);
    c.f.close().await;
    Ok(())
}

/// One page before the subagent of agy begins, the next one after that.
#[tokio::test]
async fn agy_goes_on_with_its_timeline_when_a_subagent_begins() -> Result<()> {
    let f = AgentFixture::of("agy").await?;
    let log = |id: &str, words: &[&str]| -> Result<PathBuf> {
        let dir = f.dir().join(format!("brain/{id}/.system_generated/logs"));
        std::fs::create_dir_all(&dir)?;
        let row = |(i, text): (usize, &&str)| {
            let row = json!({"step_index": i, "source": "MODEL", "type": "PLANNER_RESPONSE",
                "status": "DONE", "created_at": format!("2026-01-01T00:00:0{i}Z"), "content": text});
            format!("{row}\n")
        };
        let rows: String = words.iter().enumerate().map(row).collect();
        std::fs::write(dir.join("transcript.jsonl"), &rows)?;
        std::fs::write(dir.join("transcript_full.jsonl"), &rows)?;
        Ok(dir.join("transcript_full.jsonl"))
    };
    let main = log(MAIN, &["one", "two", "three"])?;
    let sub = log(SUB, &["other one", "other two"])?;
    let hook = |event: &str, id: &str, file: &PathBuf| {
        let raw = json!({"hookEventName": event, "conversationId": id, "rootConversationId": MAIN,
            "transcriptPath": file, "cwd": "/w", "workspacePaths": ["/w"]});
        hook_from(&f.mesh, &f.pane, "agy", raw)
    };
    let record = || -> Result<SessionRecord> {
        let sessions = SessionService::new(f.mesh.store.clone());
        let record = sessions.by_instance(f.pane.instance_id.as_str())?;
        record.context("a session")
    };
    hook("SessionStart", MAIN, &main)?;
    hook("PreInvocation", MAIN, &main)?;
    let last = page(&f.mesh, &record()?, "limit=2").await?;
    hook("SessionStart", SUB, &sub)?;
    hook("PreInvocation", SUB, &sub)?;
    let before = format!("limit=9&before={}", last.first().context("no items")?.id);
    let mut all = page(&f.mesh, &record()?, &before).await?;
    all.extend(last);
    let words: Vec<_> = all.iter().map(|i| &*i.markdown).collect();
    assert_eq!(words, ["one", "two", "three"]);
    f.close().await;
    Ok(())
}
