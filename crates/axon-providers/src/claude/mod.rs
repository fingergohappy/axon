//! Claude Code profiles, hooks, transcript parsing and model selection.
use std::{fs, path::Path};

use crate::{
    AgentProvider, ChatEntry, EnvMap, ModelFamilyOption, ModelStateSnapshot, NativeSession,
    NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo, Shortcut,
    SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef, clip_line,
    parse_ask_questions, transcript_io,
};
use async_trait::async_trait;
use axon_proto::words;
use serde_json::Value;

mod commands;
mod history;
mod models;
pub(crate) mod plugin;
mod session;
#[cfg(test)]
mod tests;
mod tools;
pub(crate) use history::command_of;

pub(crate) use history::clean_user;
pub use session::resolve_config_dirs;

#[derive(Default)]
pub struct ClaudeProvider;

fn field<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default().trim()
}

fn first_line(text: &str, limit: usize) -> String {
    clip_line(text.trim().lines().next().unwrap_or_default(), limit)
}

fn read_json(path: &Path) -> Value {
    fs::read(path)
        .ok()
        .and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_default()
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

#[async_trait]
impl AgentProvider for ClaudeProvider {
    fn id(&self) -> ProviderId {
        ProviderId::Claude
    }
    fn display_name(&self) -> &'static str {
        "Claude Code"
    }
    fn shortcuts(&self) -> Vec<Shortcut> {
        commands::shortcuts()
    }
    fn builtin_commands(&self) -> Vec<SlashCommand> {
        commands::builtins()
    }
    fn discover_commands(&self, cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
        commands::discover(cwd, transcript, env)
    }

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
        let mut questions = Vec::new();
        let mut summary = String::new();
        let tool = field(raw, "tool_name");
        let event_type = match field(raw, "hook_event_name") {
            "SessionStart" => Event::SessionStart,
            "UserPromptSubmit" => Event::UserPrompt,
            "PreToolUse" | "PermissionRequest" if tool == "AskUserQuestion" => {
                questions = parse_ask_questions(&raw["tool_input"]);
                if questions.is_empty() {
                    return None;
                }
                summary = tool.into();
                Event::Question
            }
            "PermissionRequest" => {
                let detail = ["command", "file_path", "path"]
                    .iter()
                    .map(|key| field(&raw["tool_input"], key))
                    .find(|v| !v.is_empty())
                    .unwrap_or_default();
                summary = match (tool.is_empty(), detail.is_empty()) {
                    (false, false) => first_line(&format!("{tool}: {detail}"), 120),
                    (false, true) => first_line(tool, 120),
                    (true, false) => first_line(detail, 120),
                    (true, true) => words::AWAITS_APPROVAL.into(),
                };
                Event::Permission
            }
            "PostToolUse" | "PostToolUseFailure" => {
                summary = tool.into();
                Event::ToolUse
            }
            // The agent itself goes on.
            "SubagentStop" | "PostToolBatch" => Event::ToolUse,
            "Stop" => {
                summary = field(raw, "last_assistant_message").into();
                Event::TurnDone
            }
            "Interrupt" => {
                summary = "interrupted".into();
                Event::TurnDone
            }
            "StopFailure" => {
                summary = words::API_FAILED.into();
                let kind = field(raw, "error");
                if !kind.is_empty() {
                    summary = words::with_remark(summary, kind)
                }
                if let Some(detail) = ["error_details", "last_assistant_message"]
                    .iter()
                    .map(|key| field(raw, key))
                    .find(|d| !d.is_empty())
                {
                    summary = words::with_detail(summary, first_line(detail, 120))
                }
                Event::Error
            }
            "Notification" => {
                summary = first_line(field(raw, "message"), 120);
                let permission = match field(raw, "notification_type") {
                    "permission_prompt" | "worker_permission_prompt" | "computer_use_approval" => {
                        true
                    }
                    // It has been idle for a while. That is not a dialog.
                    "idle_prompt" => return None,
                    "elicitation_dialog" | "agent_needs_input" => false,
                    "" => {
                        let msg = summary.to_ascii_lowercase();
                        words::known::PERMISSION
                            .iter()
                            .any(|hint| msg.contains(hint))
                    }
                    _ => return None,
                };
                if summary.is_empty() {
                    summary = if permission {
                        words::AWAITS_APPROVAL
                    } else {
                        words::AWAITS_INPUT
                    }
                    .into()
                }
                if permission {
                    Event::Permission
                } else {
                    Event::Waiting
                }
            }
            "SessionEnd" => {
                let reason = field(raw, "reason");
                if matches!(reason, "clear" | "resume") {
                    return None;
                }
                summary = first_line(reason, 120);
                Event::SessionEnd
            }
            _ => return None,
        };
        Some(NormalizedHookEvent {
            event_type,
            summary,
            questions,
            fully_idle: None,
            first_step: None,
            provider_id: self.id(),
            pane_id: field(raw, "paneId").into(),
            session_id: field(raw, "session_id").into(),
            transcript_path: field(raw, "transcript_path").into(),
            cwd: field(raw, "cwd").into(),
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
            let (lines, next) = if cursor.is_none() {
                (Vec::new(), transcript_io::anchor(&path)?)
            } else {
                transcript_io::read_incremental_indexed(&path, cursor.as_ref())?
            };
            Ok(TranscriptPollResult {
                next_cursor: Some(next),
                entries: history::parse_live(&lines),
                source: path.to_string_lossy().into_owned(),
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
        _pane: &str,
        pid: u32,
        cwd: &str,
        fallback: bool,
        env: &EnvMap,
    ) -> Option<NativeSession> {
        session::native(pid, cwd, fallback, env).await
    }

    async fn own_state(&self, pid: u32, transcript: &str, env: &EnvMap) -> Option<crate::OwnState> {
        session::own_state(pid, transcript, env).await
    }

    // Only matters for versions that do not note their state. Seen with
    // 2.1.358, except for the last line.
    fn opens_menu(&self, command: &str) -> bool {
        crate::commands::is_one_of(
            command,
            &[
                "/model",
                "/effort",
                "/cost",
                "/usage",
                "/status",
                "/help",
                "/permissions",
                "/mcp",
                "/config",
                "/memory",
                "/resume",
                "/rewind",
                "/export",
                "/skills",
                "/agents",
                "/hooks",
                "/plugin",
                "/login",
            ],
        )
    }

    fn shows_menu(&self, command: &str) -> bool {
        self.opens_menu(command)
    }

    fn accepts_input_while_running(&self) -> bool {
        true
    }

    fn send_now_capability(&self, _env: &EnvMap) -> SendNowInfo {
        SendNowInfo {
            label: words::known::SEND_NOW.into(),
            ..Default::default()
        }
    }
    fn dismiss_question_esc_count(&self, _count: usize) -> usize {
        1
    }

    async fn inspect_model_state(
        &self,
        _: u32,
        screen: &str,
        transcript: &str,
        env: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot> {
        let (screen, transcript, env) = (screen.to_owned(), transcript.to_owned(), env.clone());
        Ok(
            tokio::task::spawn_blocking(move || models::inspect(&screen, &transcript, &env))
                .await?,
        )
    }

    fn build_switch_model_command(&self, family: &ModelFamilyOption, _effort: &str) -> String {
        let id = family.id.trim();
        if id.is_empty() || id.contains(char::is_whitespace) || id.contains(char::is_control) {
            return String::new();
        }
        format!("/model {id}")
    }

    fn build_switch_effort_command(&self, effort: &str) -> String {
        match models::effort(effort) {
            Some(e) => format!("/effort {e}"),
            None => String::new(),
        }
    }
}
