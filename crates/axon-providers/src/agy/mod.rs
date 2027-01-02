//! Google Antigravity CLI.
mod background;
mod choice;
mod history;
mod models;
pub(crate) use history::requests;
#[cfg(test)]
mod tests;

use axon_proto::words;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use regex::Regex;
use serde_json::Value;

use crate::{
    AgentProvider, ChatEntry, ChosenModel, EnvMap, Menus, ModelFamilyOption, ModelStateSnapshot,
    NativeSession, NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo,
    Shortcut, SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef,
    commands::CommandList,
    shortcuts::{primary, with_controls},
    user_home,
};

#[derive(Default)]
pub struct AgyProvider {
    catalog: models::Catalog,
    choices: Arc<choice::Choices>,
}

fn gemini(env: &EnvMap) -> Option<PathBuf> {
    let home = user_home(env);
    (!home.is_empty()).then(|| Path::new(home).join(".gemini"))
}

pub(crate) fn brain_dir(env: &EnvMap) -> Option<PathBuf> {
    Some(gemini(env)?.join("antigravity-cli/brain"))
}

fn settings(env: &EnvMap) -> Value {
    gemini(env)
        .and_then(|root| fs::read(root.join("antigravity-cli/settings.json")).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn string(value: &Value) -> &str {
    value.as_str().unwrap_or_default().trim()
}

/// Hooks name the full log, but the session is read from the short one next to
/// it. Two names for one session make the watcher start over at each change.
fn followed_log(path: &str) -> String {
    let Some(logs) = path.strip_suffix("/transcript_full.jsonl") else {
        return path.into();
    };
    let short = format!("{logs}/transcript.jsonl");
    // As in `transcript_path`, the full log serves if it is the only one.
    if !Path::new(&short).is_file() && Path::new(path).is_file() {
        return path.into();
    }
    short
}

fn transcript_path(reference: &TranscriptRef, env: &EnvMap) -> Option<PathBuf> {
    let explicit = Path::new(&reference.transcript_path);
    if explicit.is_file() {
        return Some(explicit.to_owned());
    }
    let sid = &reference.session_id;
    if Path::new(sid).file_name()?.to_str()? != sid {
        return None;
    }
    let logs = brain_dir(env)?.join(sid).join(".system_generated/logs");
    ["transcript.jsonl", "transcript_full.jsonl"]
        .into_iter()
        .map(|name| logs.join(name))
        .find(|p| p.is_file())
}

/// The conversations of which one of these files is in `kind`.
fn conversations(files: &[PathBuf], kind: &str) -> impl Iterator<Item = String> {
    static FILE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:^|/)antigravity-cli/(presence|conversations)/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.(?:lock|db)$").unwrap()
    });
    files.iter().filter_map(move |file| {
        let found = FILE.captures(file.to_str()?)?;
        (&found[1] == kind).then(|| found[2].to_owned())
    })
}

#[async_trait]
impl AgentProvider for AgyProvider {
    fn id(&self) -> ProviderId {
        ProviderId::Agy
    }
    fn display_name(&self) -> &'static str {
        "agy"
    }

    fn shortcuts(&self) -> Vec<Shortcut> {
        with_controls([
            primary(
                "alt_m",
                "Alt+M",
                words::KEY_SEND_OR_QUEUE,
                "M-m",
                "alt-m alt+m m-m immediate send-now",
            ),
            primary(
                "shift_tab",
                "S-Tab",
                words::KEY_MODE,
                "BTab",
                "shift-tab shift+tab s-tab btab mode",
            ),
        ])
    }

    fn builtin_commands(&self) -> Vec<SlashCommand> {
        crate::commands::builtins(words::AGY_COMMANDS)
    }

    fn discover_commands(&self, cwd: &str, _: &str, env: &EnvMap) -> Vec<SlashCommand> {
        let mut commands = CommandList::default();
        let project = (!cwd.trim().is_empty()).then(|| Path::new(cwd).join(".gemini/skills"));
        let global = gemini(env).map(|root| root.join("config/skills"));
        let shared = Path::new(user_home(env)).join(".agents/skills");
        for root in [project, global, Some(shared)].into_iter().flatten() {
            commands.skills(&root);
        }
        commands.finish()
    }

    fn returns_an_interrupted_prompt(&self) -> bool {
        false
    }

    // Ten times a second, also while a tool runs. It has no hook for a stop.
    fn always_draws_at_work(&self) -> bool {
        true
    }

    // The question whether to trust the folder hides the cursor.
    fn is_ready_at_start(&self, cursor_shown: bool) -> bool {
        cursor_shown
    }

    // Measured with 1.6.4: the request to run a command, also while it is
    // amended, the question about the folder, those of `ask_question`, and the
    // menus of `/model`, `/permissions`, `/resume`, `/settings`, `/rewind` and
    // `/mcp`. Only a free text as the answer to a question shows the cursor.
    fn menus(&self) -> Menus {
        Menus::HideCursor
    }

    fn shows_menu(&self, command: &str) -> bool {
        crate::commands::is_one_of(
            command,
            &[
                "/model",
                "/permissions",
                "/resume",
                "/settings",
                "/rewind",
                "/mcp",
            ],
        )
    }

    // Each conversation of a subagent runs all hooks. It has no tool to ask the user.
    fn subagent(&self, raw: &Value) -> Option<String> {
        background::is_of_subagent(raw).then(|| string(&raw["conversationId"]).into())
    }

    fn subagent_report(&self, raw: &Value) -> Option<crate::SubagentReport> {
        background::report(raw)
    }

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
        if self.subagent(raw).is_some() {
            return None;
        }
        let reason = string(&raw["terminationReason"]);
        let error = string(&raw["error"]);
        let tool = string(&raw["toolCall"]["name"]);
        let mut questions = vec![];
        let (event_type, summary, fully_idle) = match string(&raw["hookEventName"]) {
            "SessionStart" => (Event::SessionStart, "", None),
            "PreInvocation" => (Event::UserPrompt, "", None),
            "PreToolUse" if tool == "ask_question" => {
                questions = crate::parse_ask_questions(&raw["toolCall"]["args"]);
                if questions.is_empty() {
                    return None;
                }
                (Event::Question, tool, None)
            }
            "PostToolUse" => (Event::ToolUse, tool, None),
            "Stop" if !error.is_empty() => (Event::Error, error, None),
            "Stop" if reason.eq_ignore_ascii_case("ERROR") => {
                (Event::Error, words::TASK_FAILED.get(), None)
            }
            "Stop"
                if reason.eq_ignore_ascii_case("USER_CANCELED")
                    || reason.eq_ignore_ascii_case("USER_CANCELLED") =>
            {
                (Event::TurnDone, reason, Some(true))
            }
            // Why it stopped is nothing to show; the reply is in the log.
            "Stop" => (Event::TurnDone, "", raw["fullyIdle"].as_bool()),
            _ => return None,
        };
        Some(NormalizedHookEvent {
            provider_id: self.id(),
            pane_id: string(&raw["paneId"]).into(),
            session_id: string(&raw["conversationId"]).into(),
            transcript_path: followed_log(string(&raw["transcriptPath"])),
            cwd: string(&raw["cwd"]).into(),
            event_type,
            summary: summary.into(),
            questions,
            fully_idle,
            first_step: raw["initialNumSteps"].as_i64(),
            ts: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        })
    }

    async fn poll_transcript(
        &self,
        reference: &TranscriptRef,
        cursor: Option<&StreamCursor>,
        env: &EnvMap,
    ) -> anyhow::Result<TranscriptPollResult> {
        let Some(file) = transcript_path(reference, env) else {
            return Ok(Default::default());
        };
        let cursor = cursor.cloned();
        tokio::task::spawn_blocking(move || history::poll(&file, cursor.as_ref())).await?
    }

    async fn background_history(
        &self,
        reference: &TranscriptRef,
        env: &EnvMap,
    ) -> anyhow::Result<Vec<crate::BackgroundTaskEvent>> {
        let Some(file) = transcript_path(reference, env) else {
            return Ok(vec![]);
        };
        // Nothing else ends the read when nobody waits for it any more.
        struct Stop(Arc<AtomicBool>);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let stop = Stop(Default::default());
        let flag = stop.0.clone();
        tokio::task::spawn_blocking(move || history::background_events(&file, &flag)).await?
    }

    async fn fetch_history(
        &self,
        reference: &TranscriptRef,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<(Vec<ChatEntry>, String)> {
        let page = self.fetch_history_page(reference, None, limit, env).await?;
        Ok((page.entries, page.source))
    }

    async fn fetch_history_page(
        &self,
        reference: &TranscriptRef,
        before: Option<&crate::HistoryCursor>,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<crate::HistoryPage> {
        let (reference, before, env) = (reference.clone(), before.cloned(), env.clone());
        tokio::task::spawn_blocking(move || {
            let Some(file) = transcript_path(&reference, &env) else {
                return Ok(Default::default());
            };
            history::fetch_page(&file, before.as_ref(), limit, &reference.cwd)
        })
        .await?
    }

    async fn resolve_native_session(
        &self,
        _: &str,
        agent_pid: u32,
        _: &str,
        _: bool,
        env: &EnvMap,
    ) -> Option<NativeSession> {
        let files = crate::open_files(agent_pid, env).await?;
        // The databases of earlier conversations stay open.
        let session_id = conversations(&files, "presence")
            .chain(conversations(&files, "conversations"))
            .next()?;
        let path = transcript_path(
            &TranscriptRef {
                session_id: session_id.clone(),
                ..Default::default()
            },
            env,
        );
        Some(NativeSession {
            session_id,
            transcript_path: path
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default(),
        })
    }

    async fn shown_session(&self, agent_pid: u32, env: &EnvMap) -> Option<String> {
        let files = crate::env::all_open_files(agent_pid, env).await?;
        crate::env::only(conversations(&files, "presence"))
    }

    // It creates the lock with the conversation and never writes to it.
    async fn new_conversation(
        &self,
        agent_pid: u32,
        env: &EnvMap,
    ) -> Option<(String, std::time::SystemTime)> {
        let files = crate::env::all_open_files(agent_pid, env).await?;
        let id = crate::env::only(conversations(&files, "presence"))?;
        let lock = files
            .iter()
            .find(|f| f.ends_with(format!("presence/{id}.lock")))?;
        let began = tokio::fs::metadata(lock).await.ok()?.modified().ok()?;
        Some((id, began))
    }

    fn send_now_capability(&self, env: &EnvMap) -> SendNowInfo {
        let supports_trigger = settings(env)["queuedMessages"] != "send-immediately";
        SendNowInfo {
            supports_trigger,
            trigger_keys: if supports_trigger {
                vec!["M-m".into()]
            } else {
                vec![]
            },
            label: words::known::SEND_NOW.into(),
        }
    }

    fn dismiss_question_esc_count(&self, question_count: usize) -> usize {
        question_count.max(1)
    }

    async fn inspect_model_state(
        &self,
        agent_pid: u32,
        screen: &str,
        path: &str,
        env: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot> {
        let models = self.catalog.get(env).await;
        let (screen, path, env) = (screen.to_owned(), path.to_owned(), env.clone());
        let choices = self.choices.clone();
        Ok(tokio::task::spawn_blocking(move || {
            choices.with(agent_pid, |choice| {
                let log = choice.read_log(agent_pid, &env);
                models::inspect(models, &screen, &path, choice, log.is_ok())
            })
        })
        .await?)
    }

    async fn has_settled(&self, agent_pid: u32, env: &EnvMap) -> bool {
        let (choices, env) = (self.choices.clone(), env.clone());
        let read = tokio::task::spawn_blocking(move || {
            choices.with(agent_pid, |choice| choice.has_settled(agent_pid, &env))
        });
        read.await.unwrap_or(true)
    }

    async fn chosen_model(&self, agent_pid: u32, env: &EnvMap) -> Option<ChosenModel> {
        let models = self.catalog.get(env).await;
        let (choices, env) = (self.choices.clone(), env.clone());
        let read = tokio::task::spawn_blocking(move || {
            choices.with(agent_pid, |choice| {
                choice.read_log(agent_pid, &env).ok()?;
                choice.certain(agent_pid, &models)
            })
        });
        read.await.ok()?
    }

    fn build_switch_model_command(&self, family: &ModelFamilyOption, effort: &str) -> String {
        models::switch(family, effort)
    }

    fn build_switch_effort_command(&self, effort: &str) -> String {
        let effort = effort.trim().to_ascii_lowercase();
        if models::EFFORTS.contains(&effort.as_str()) {
            format!("/effort {effort}")
        } else {
            String::new()
        }
    }

    async fn warm_model_catalog(&self, env: &EnvMap) {
        self.catalog.get(env).await;
    }
}
