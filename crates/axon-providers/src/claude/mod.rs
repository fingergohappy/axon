//! Claude Code profiles, hooks, transcript parsing and model selection.
use std::{fs, path::Path};

use crate::{
    AgentProvider, ChatEntry, EnvMap, FormattedInput, ModelFamilyOption, ModelStateSnapshot,
    NativeSession, NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo,
    Shortcut, SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef, clip_line,
    parse_ask_questions, transcript_io,
};
use async_trait::async_trait;
use serde_json::Value;

mod commands;
mod history;
mod models;
mod session;
#[cfg(test)]
mod tests;
mod tools;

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
            "PostToolUse" | "PostToolUseFailure" => {
                summary = tool.into();
                Event::ToolUse
            }
            "Stop" => Event::TurnDone,
            "StopFailure" => {
                summary = "API 失败".into();
                let kind = field(raw, "error");
                if !kind.is_empty() {
                    summary.push_str(&format!("（{kind}）"))
                }
                if let Some(detail) = ["error_details", "last_assistant_message"]
                    .iter()
                    .map(|key| field(raw, key))
                    .find(|d| !d.is_empty())
                {
                    summary.push('：');
                    summary.push_str(&first_line(detail, 120))
                }
                Event::Error
            }
            "Notification" => {
                summary = first_line(field(raw, "message"), 120);
                let permission = match field(raw, "notification_type") {
                    "permission_prompt" | "worker_permission_prompt" | "computer_use_approval" => {
                        true
                    }
                    "idle_prompt" | "elicitation_dialog" | "agent_needs_input" => false,
                    "" => {
                        let msg = summary.to_ascii_lowercase();
                        ["permission", "approve", "allow", "授权", "权限"]
                            .iter()
                            .any(|hint| msg.contains(hint))
                    }
                    _ => return None,
                };
                if summary.is_empty() {
                    summary = if permission {
                        "等待授权"
                    } else {
                        "等待输入"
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
                transcript_io::read_incremental(&path, cursor.as_ref())?
            };
            Ok(TranscriptPollResult {
                next_cursor: Some(next),
                entries: history::parse(&lines),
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
        let (transcript, env) = (transcript.clone(), env.clone());
        tokio::task::spawn_blocking(move || {
            let Some(path) = session::resolve(&transcript, &env, false) else {
                return Ok(Default::default());
            };
            let mut entries = history::parse(&transcript_io::read_tail(&path, 0)?);
            let limit = if limit == 0 { 20 } else { limit };
            entries.drain(..entries.len().saturating_sub(limit));
            Ok((entries, path.to_string_lossy().into_owned()))
        })
        .await?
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

    fn format_input(&self, text: &str, _immediate: bool, _env: &EnvMap) -> FormattedInput {
        let clean = text.replace("\r\n", "\n").replace('\r', "\n");
        let keys = clean.trim_end_matches([' ', '\t', '\n']);
        let keys = if keys.is_empty() { text } else { keys };
        let heavy = keys.contains('\n') || keys.len() > 400;
        FormattedInput {
            keys: keys.into(),
            enter: true,
            enter_delay_ms: if heavy { 400 } else { 150 },
            ..Default::default()
        }
    }

    fn send_now_capability(&self, _env: &EnvMap) -> SendNowInfo {
        SendNowInfo {
            label: "立即发送".into(),
            ..Default::default()
        }
    }
    fn dismiss_question_esc_count(&self, _count: usize) -> usize {
        1
    }

    async fn inspect_model_state(
        &self,
        _pane: &str,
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
