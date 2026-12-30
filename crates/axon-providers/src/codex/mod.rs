//! OpenAI Codex CLI rollouts, hooks and model selection.
use std::path::{Path, PathBuf};

use crate::{
    AgentProvider, ChatEntry, EnvMap, Menus, ModelFamilyOption, ModelStateSnapshot, NativeSession,
    NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo, Shortcut,
    SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef, clip_line, expand_tilde,
    get_env,
    shortcuts::{primary, with_controls},
    transcript_io, user_home,
};
use async_trait::async_trait;
use axon_proto::words;
use serde_json::Value;

mod commands;
mod history;
mod models;
mod session;
pub(crate) use session::is_subagent_meta;
#[cfg(test)]
mod tests;
mod tools;

const SESSION: &[&str] = &["session_id", "sessionId", "thread-id", "thread_id"];
const TRANSCRIPT: &[&str] = &["transcript_path", "transcriptPath"];

#[derive(Default)]
pub struct CodexProvider;

/// Whether hooks come from the process that Codex shares among its terminals.
/// `argv`: that of a process above the hook.
pub fn is_shared_process(argv: &[String]) -> bool {
    let mut args = argv.iter().map(String::as_str);
    let program = Path::new(args.next().unwrap_or_default());
    // Some have the name of the platform behind their own.
    let is_codex = (program.file_name())
        .is_some_and(|name| name == "codex" || name.to_string_lossy().starts_with("codex-"));
    if !is_codex || !args.any(|arg| arg == "app-server") {
        return false;
    }
    let args: Vec<_> = args.collect();
    args.iter().enumerate().any(|(i, arg)| {
        let next = args.get(i + 1).copied().unwrap_or_default();
        arg.starts_with("--listen=unix") || *arg == "--listen" && next.starts_with("unix")
    })
}

pub(crate) fn home_dir(env: &EnvMap) -> Option<PathBuf> {
    let home = user_home(env);
    match get_env(env, "CODEX_HOME").trim() {
        "" => (!home.is_empty()).then(|| Path::new(home).join(".codex")),
        p if home.is_empty() && (p == "~" || p.starts_with("~/")) => None,
        p => std::path::absolute(expand_tilde(p, home)).ok(),
    }
}

fn profile(transcript: &str, env: &EnvMap) -> Option<PathBuf> {
    Path::new(transcript)
        .ancestors()
        .skip(1)
        .take(6)
        .find(|p| p.ends_with("sessions"))
        .and_then(Path::parent)
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_owned)
        .or_else(|| home_dir(env))
}

fn field<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or_default().trim()
}

fn first<'a>(v: &'a Value, keys: &[&str]) -> &'a str {
    keys.iter()
        .map(|k| field(v, k))
        .find(|s| !s.is_empty())
        .unwrap_or_default()
}

fn headline(text: &str, fallback: &str) -> String {
    clip_line(text.trim().lines().next().unwrap_or(fallback), 120)
}

#[async_trait]
impl AgentProvider for CodexProvider {
    fn id(&self) -> ProviderId {
        ProviderId::Codex
    }
    fn display_name(&self) -> &'static str {
        "Codex"
    }
    fn shortcuts(&self) -> Vec<Shortcut> {
        with_controls([
            primary(
                "shift_tab",
                "S-Tab",
                words::KEY_PLAN_MODE,
                "BTab",
                "shift-tab shift+tab s-tab btab mode plan",
            ),
            primary(
                "ctrl_t",
                "Ctrl+T",
                words::KEY_CONVERSATION,
                "C-t",
                "ctrl-t ctrl+t c-t transcript",
            ),
        ])
    }
    fn builtin_commands(&self) -> Vec<SlashCommand> {
        commands::builtins()
    }
    fn discover_commands(&self, cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
        commands::discover(cwd, transcript, env)
    }

    // The dialogs before the input box hide the cursor.
    fn is_ready_at_start(&self, cursor_shown: bool) -> bool {
        cursor_shown
    }

    // Measured with 0.180.0: the requests for permission, `/model` and
    // `/permissions`.
    fn menus(&self) -> Menus {
        Menus::HideCursor
    }

    fn shows_menu(&self, command: &str) -> bool {
        crate::commands::is_one_of(command, &["/model", "/permissions"])
    }

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
        let mut questions = Vec::new();
        let tool = field(raw, "tool_name");
        let message = field(raw, "message");
        let event = field(raw, "hook_event_name");
        let (event_type, summary) = match event {
            "SessionStart" => (Event::SessionStart, String::new()),
            "UserPromptSubmit" => (Event::UserPrompt, String::new()),
            "PreToolUse" | "PermissionRequest" => {
                questions = tools::questions(tool, &raw["tool_input"]);
                if !questions.is_empty() {
                    (Event::Question, tool.into())
                } else if event == "PreToolUse" {
                    return None;
                } else if tool.is_empty() {
                    (
                        Event::Permission,
                        headline(message, words::AWAITS_APPROVAL.get()),
                    )
                } else {
                    (
                        Event::Permission,
                        tools::label(tool, &tools::decoded(&raw["tool_input"])),
                    )
                }
            }
            "PostToolUse" => (Event::ToolUse, tool.into()),
            "Stop" => (Event::TurnDone, field(raw, "last_assistant_message").into()),
            "Interrupt" => (Event::TurnDone, "interrupted".into()),
            "Notification" => {
                let permission = match field(raw, "notification_type") {
                    "permission_prompt" | "worker_permission_prompt" | "computer_use_approval" => {
                        true
                    }
                    // It has been idle for a while. That is not a dialog.
                    "idle_prompt" => return None,
                    "elicitation_dialog" | "agent_needs_input" => false,
                    "" => {
                        let text = headline(message, "").to_ascii_lowercase();
                        words::known::PERMISSION
                            .iter()
                            .any(|hint| text.contains(hint))
                    }
                    _ => return None,
                };
                if permission {
                    (
                        Event::Permission,
                        headline(message, words::AWAITS_APPROVAL.get()),
                    )
                } else {
                    (Event::Waiting, headline(message, words::AWAITS_INPUT.get()))
                }
            }
            "SessionEnd" => match field(raw, "reason") {
                "clear" | "resume" => return None,
                reason => (Event::SessionEnd, headline(reason, "")),
            },
            "" => {
                let detail = first(raw, &["last-assistant-message", "last_assistant_message"]);
                match field(raw, "type") {
                    "agent-turn-complete" => (Event::TurnDone, detail.into()),
                    "agent-turn-failed" | "turn-failed" => {
                        (Event::Error, headline(detail, words::TASK_FAILED.get()))
                    }
                    "agent-turn-aborted" | "turn-aborted" => {
                        (Event::TurnDone, headline(detail, "interrupted"))
                    }
                    _ => return None,
                }
            }
            _ => return None,
        };
        let by_subagent = self.subagent(raw).is_some();
        let is_shared = matches!(
            event_type,
            Event::ToolUse | Event::Permission | Event::Question | Event::Waiting
        );
        if by_subagent && !is_shared {
            return None;
        }
        let of_agent = |value: &str| if by_subagent { "" } else { value }.to_owned();
        Some(NormalizedHookEvent {
            event_type,
            summary,
            questions,
            fully_idle: None,
            first_step: None,
            provider_id: self.id(),
            pane_id: first(raw, &["paneId", "pane_id"]).into(),
            session_id: first(raw, SESSION).into(),
            transcript_path: of_agent(first(raw, TRANSCRIPT)),
            cwd: of_agent(field(raw, "cwd")),
            ts: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        })
    }

    async fn poll_transcript(
        &self,
        transcript: &TranscriptRef,
        cursor: Option<&StreamCursor>,
        env: &EnvMap,
    ) -> anyhow::Result<TranscriptPollResult> {
        let (transcript, cursor, env) = (transcript.clone(), cursor.cloned(), env.clone());
        tokio::task::spawn_blocking(move || {
            let Some(path) = session::resolve(&transcript, &env, true) else {
                return Ok(TranscriptPollResult::default());
            };
            let (lines, next) = match cursor {
                None => (Vec::new(), transcript_io::anchor(&path)?),
                Some(c) => transcript_io::read_incremental_indexed(&path, Some(&c))?,
            };
            Ok(TranscriptPollResult {
                next_cursor: Some(next),
                entries: history::parse_live(&lines),
                source: path.display().to_string(),
            })
        })
        .await?
    }

    async fn fetch_history(
        &self,
        transcript: &TranscriptRef,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<(Vec<ChatEntry>, String)> {
        let page = self
            .fetch_history_page(transcript, None, limit, env)
            .await?;
        Ok((page.entries, page.source))
    }

    async fn fetch_history_page(
        &self,
        transcript: &TranscriptRef,
        before: Option<&crate::HistoryCursor>,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<crate::HistoryPage> {
        page(transcript, before, limit, env, history::parse_indexed).await
    }

    async fn recent_entries(
        &self,
        transcript: &TranscriptRef,
        env: &EnvMap,
    ) -> anyhow::Result<crate::HistoryPage> {
        page(transcript, None, 50, env, history::parse_live).await
    }

    async fn resolve_native_session(
        &self,
        _: &str,
        pid: u32,
        cwd: &str,
        fallback: bool,
        env: &EnvMap,
    ) -> Option<NativeSession> {
        let files = crate::env::open_files(pid, env).await.unwrap_or_default();
        let (cwd, env) = (cwd.to_owned(), env.clone());
        tokio::task::spawn_blocking(move || session::native(files, &cwd, fallback, &env))
            .await
            .ok()?
    }

    // It reports with the session of the agent, but with its own file.
    fn subagent(&self, raw: &Value) -> Option<String> {
        let (session, agent) = (first(raw, SESSION), field(raw, "agent_id"));
        if !agent.is_empty() && agent != session {
            return Some(agent.into());
        }
        session::subagent_of(Path::new(first(raw, TRANSCRIPT)), session)
    }

    fn own_transcript(&self, transcript: &TranscriptRef, env: &EnvMap) -> Option<String> {
        let own = session::own_file(transcript, env).filter(|p| !p.as_os_str().is_empty());
        own.map(|path| path.display().to_string())
    }

    async fn shown_session(&self, pid: u32, env: &EnvMap) -> Option<String> {
        let files = crate::env::all_open_files(pid, env).await?;
        tokio::task::spawn_blocking(move || crate::env::only(session::held(&files).into_iter()))
            .await
            .ok()?
    }

    async fn held_session(&self, pid: u32, id: &str, env: &EnvMap) -> Option<NativeSession> {
        let files = crate::env::open_files(pid, env).await?;
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || session::find_held(&files, &id))
            .await
            .ok()?
    }

    async fn new_conversation(
        &self,
        pid: u32,
        env: &EnvMap,
    ) -> Option<(String, std::time::SystemTime)> {
        let files = crate::env::all_open_files(pid, env).await?;
        tokio::task::spawn_blocking(move || session::without_prompt(&files))
            .await
            .ok()?
    }

    fn send_now_capability(&self, _: &EnvMap) -> SendNowInfo {
        SendNowInfo {
            label: words::known::SEND_NOW.into(),
            ..Default::default()
        }
    }
    fn dismiss_question_esc_count(&self, _: usize) -> usize {
        1
    }

    async fn inspect_model_state(
        &self,
        _: &str,
        screen: &str,
        transcript: &str,
        env: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot> {
        let (screen, dir) = (screen.to_owned(), profile(transcript, env));
        Ok(tokio::task::spawn_blocking(move || models::inspect(&screen, dir.as_deref())).await?)
    }

    fn build_switch_model_command(&self, family: &ModelFamilyOption, effort: &str) -> String {
        let id = family.id.trim();
        if id.is_empty()
            || id.starts_with('-')
            || id.contains(char::is_whitespace)
            || id.contains(char::is_control)
        {
            return String::new();
        }
        match models::effort(effort).filter(|e| family.efforts.contains(e)) {
            Some(e) => format!("/model {id} --reasoning={e}"),
            None => format!("/model {id}"),
        }
    }

    fn build_switch_effort_command(&self, effort: &str) -> String {
        models::effort(effort)
            .map(|e| format!("/model --reasoning={e}"))
            .unwrap_or_default()
    }
}

async fn page(
    transcript: &TranscriptRef,
    before: Option<&crate::HistoryCursor>,
    limit: usize,
    env: &EnvMap,
    parse: fn(&[transcript_io::RawLine]) -> Vec<ChatEntry>,
) -> anyhow::Result<crate::HistoryPage> {
    let (transcript, before, env) = (transcript.clone(), before.cloned(), env.clone());
    tokio::task::spawn_blocking(move || {
        let Some(path) = session::resolve(&transcript, &env, false) else {
            return Ok(Default::default());
        };
        Ok(transcript_io::paged_history(
            &path,
            before.as_ref(),
            limit,
            &transcript.cwd,
            parse,
        )?)
    })
    .await?
}
