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
    AgentProvider, ChatEntry, EnvMap, FormattedInput, ModelFamilyOption, ModelStateSnapshot,
    NativeSession, NormalizedHookEvent, NormalizedHookEventType as Event, ProviderId, SendNowInfo,
    Shortcut, SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef,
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
        for root in [project, global].into_iter().flatten() {
            commands.skills(&root);
        }
        commands.finish()
    }

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
        let reason = string(&raw["terminationReason"]);
        let error = string(&raw["error"]);
        let (event_type, summary) = match string(&raw["hookEventName"]) {
            "SessionStart" => (Event::SessionStart, ""),
            "PreInvocation" => (Event::UserPrompt, ""),
            "PostToolUse" => (Event::ToolUse, string(&raw["toolCall"]["name"])),
            "Stop" if !error.is_empty() => (Event::Error, error),
            "Stop" if reason == "ERROR" => (Event::Error, reason),
            "Stop" => (Event::TurnDone, reason),
            _ => return None,
        };
        Some(NormalizedHookEvent {
            provider_id: self.id(),
            pane_id: string(&raw["paneId"]).into(),
            session_id: string(&raw["conversationId"]).into(),
            transcript_path: string(&raw["transcriptPath"]).into(),
            cwd: string(&raw["cwd"]).into(),
            event_type,
            summary: summary.into(),
            questions: vec![],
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
        let (reference, env) = (reference.clone(), env.clone());
        tokio::task::spawn_blocking(move || {
            let Some(file) = transcript_path(&reference, &env) else {
                return Ok(Default::default());
            };
            history::fetch(&file, limit, &reference.cwd)
        })
        .await?
    }

    async fn fetch_background_tasks(
        &self,
        transcript: &TranscriptRef,
        env: &EnvMap,
    ) -> anyhow::Result<Vec<crate::BackgroundTaskItem>> {
        crate::background_tasks::from_history(self, transcript, env).await
    }

    async fn resolve_native_session(
        &self,
        _: &str,
        agent_pid: u32,
        _: &str,
        _: bool,
        env: &EnvMap,
    ) -> Option<NativeSession> {
        static SESSION: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)(?:^|/)antigravity-cli/(?:presence|conversations)/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.(?:lock|db)$").unwrap()
        });
        let session_id = crate::open_files(agent_pid, env)
            .await?
            .iter()
            .find_map(|file| SESSION.captures(file.to_str()?).map(|c| c[1].to_owned()))?;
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

    fn format_input(&self, text: &str, immediate: bool, env: &EnvMap) -> FormattedInput {
        let keys = text.replace("\r\n", "\n").replace('\r', "\n");
        let heavy = keys.contains('\n') || keys.chars().count() > 400;
        FormattedInput {
            keys,
            enter: true,
            enter_delay_ms: if heavy { 300 } else { 150 },
            submit_keys: if immediate {
                self.send_now_capability(env).trigger_keys
            } else {
                vec![]
            },
        }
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
