//! Google Antigravity CLI.
mod background;
mod history;
mod models;
pub(crate) use history::requests;
#[cfg(test)]
mod tests;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use regex::Regex;
use serde_json::Value;

use crate::{
    AgentProvider, ChatEntry, EnvMap, Menus, ModelFamilyOption, ModelStateSnapshot, NativeSession,
    NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo, Shortcut,
    SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef,
    commands::CommandList,
    shortcuts::{primary, with_controls},
    user_home,
};

#[derive(Default)]
pub struct AgyProvider {
    catalog: models::Catalog,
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
                "立即发送/切排队",
                "M-m",
                "alt-m alt+m m-m immediate send-now",
            ),
            primary(
                "shift_tab",
                "S-Tab",
                "切模式",
                "BTab",
                "shift-tab shift+tab s-tab btab mode",
            ),
        ])
    }

    fn builtin_commands(&self) -> Vec<SlashCommand> {
        [
            ("/browser", "启动浏览器控制、网页搜索与 Web 交互"),
            ("/compact", "压缩上下文，释放窗口空间"),
            ("/new", "开启新对话，清空当前上下文"),
            ("/plan", "切换规划模式"),
            ("/model", "切换模型与思考强度"),
            ("/resume", "恢复历史对话"),
            ("/btw", "发起旁白追问，不打断主线"),
            ("/boost", "深度思考与严谨验证模式"),
            ("/goal", "长程自主目标模式"),
            ("/grill-me", "交互式访谈对齐方案细节"),
            ("/learn", "总结经验并持久化规则"),
            ("/schedule", "设置定时任务或提醒"),
            ("/teamwork", "启动多智能体协作"),
            ("/swarm", "启动多智能体并行协同"),
            ("/artifact", "查看或审阅生成的 Artifact"),
            ("/rewind", "回退对话到上一步"),
            ("/status", "查看当前会话与配额状态"),
            ("/clear", "清空当前屏幕输出"),
            ("/mcp", "查看与管理 MCP 服务器"),
            ("/skills", "查看已加载的 Skills 列表"),
            ("/help", "查看全部可用斜杠命令"),
        ]
        .into_iter()
        .map(|(cmd, description)| SlashCommand {
            cmd: cmd.into(),
            description: description.into(),
            group: "builtin".into(),
        })
        .collect()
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

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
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
            "Stop" if reason.eq_ignore_ascii_case("ERROR") => (Event::Error, "任务执行失败", None),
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

    // Unlike the pages of the history, without a reply that is still being written.
    async fn recent_entries(
        &self,
        reference: &TranscriptRef,
        env: &EnvMap,
    ) -> anyhow::Result<crate::HistoryPage> {
        let (reference, env) = (reference.clone(), env.clone());
        tokio::task::spawn_blocking(move || {
            let Some(file) = transcript_path(&reference, &env) else {
                return Ok(Default::default());
            };
            history::recent(&file, 50, &reference.cwd)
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
            label: "立即发送".into(),
        }
    }

    fn dismiss_question_esc_count(&self, question_count: usize) -> usize {
        question_count.max(1)
    }

    async fn inspect_model_state(
        &self,
        _: &str,
        screen: &str,
        path: &str,
        env: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot> {
        let models = self.catalog.get(env).await;
        let (screen, path, env) = (screen.to_owned(), path.to_owned(), env.clone());
        Ok(
            tokio::task::spawn_blocking(move || models::inspect(models, &screen, &path, &env))
                .await?,
        )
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
