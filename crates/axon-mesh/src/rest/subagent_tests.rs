//! Codex works with subagents: the conversation, its state and its preview stay those of the agent.
use std::path::PathBuf;

use anyhow::{Context, Result};
use axon_dispatch::{SessionRecord, SessionService};
use axon_proto::v1::{SessionStatus, TimelineItem};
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
