//! Pi coding agent. Agent configuration and sessions may live in different roots.
mod history;
mod hooks;
mod models;
mod sessions;
pub(crate) use sessions::root as session_root;
#[cfg(test)]
mod tests;

use std::{
    fs::{self, File},
    io::{BufReader, Read},
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use serde_json::Value;

use crate::{
    AgentProvider, ChatEntry, EnvMap, HookInstallContext, HookInstallReport, Menus,
    ModelFamilyOption, ModelStateSnapshot, NativeSession, NormalizedHookEvent, ProviderId,
    SendNowInfo, Shortcut, SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef,
    commands::CommandList,
    expand_tilde, get_env,
    shortcuts::{primary, with_controls},
    user_home,
};

pub(crate) use hooks::{extension_in_use, maintain as maintain_hook, script_in_use};

#[derive(Default)]
pub struct PiProvider {
    catalog: models::Catalog,
}

fn string(v: &Value) -> &str {
    v.as_str().unwrap_or_default().trim()
}

fn first<'a>(v: &'a Value, keys: &[&str]) -> &'a str {
    keys.iter()
        .map(|k| string(&v[k]))
        .find(|s| !s.is_empty())
        .unwrap_or_default()
}

fn question_tool(name: &str) -> bool {
    matches!(
        name,
        "ask_user_question" | "AskUserQuestion" | "ask_question" | "ask_user"
    )
}

fn config_dir(path: &str, env: &EnvMap) -> Option<PathBuf> {
    let path = path.trim();
    if path.is_empty() || (path.starts_with("~/") || path == "~") && user_home(env).is_empty() {
        return None;
    }
    std::path::absolute(expand_tilde(path, user_home(env))).ok()
}

pub(crate) fn agent_dir(transcript: &str, env: &EnvMap) -> Option<PathBuf> {
    if let Some(sessions) = Path::new(transcript)
        .ancestors()
        .skip(1)
        .take(4)
        .find(|p| p.is_absolute() && p.ends_with("sessions"))
    {
        return sessions.parent().map(Path::to_owned);
    }
    let custom = get_env(env, "PI_CODING_AGENT_DIR").trim();
    if !custom.is_empty() {
        return config_dir(custom, env);
    }
    let home = Path::new(user_home(env));
    home.is_absolute().then(|| home.join(".pi/agent"))
}

fn json_file(path: &Path) -> Value {
    if !path.is_file() {
        return Value::Null;
    }
    File::open(path)
        .ok()
        .and_then(|f| serde_json::from_reader(BufReader::new(f.take(8 << 20))).ok())
        .unwrap_or_default()
}

fn valid_token(s: &str) -> bool {
    !s.is_empty() && !s.contains(|c: char| c.is_control() || c.is_whitespace())
}

fn skill_name(file: &Path) -> Option<String> {
    let mut data = Vec::new();
    File::open(file)
        .ok()?
        .take(16384)
        .read_to_end(&mut data)
        .ok()?;
    let text = String::from_utf8_lossy(&data);
    let mut lines = text.lines();
    if lines.next()? != "---" {
        return None;
    }
    let name = lines
        .take_while(|line| *line != "---")
        .find_map(|line| line.strip_prefix("name:"))?
        .trim()
        .trim_matches(['\'', '"']);
    valid_token(name).then(|| name.to_owned())
}

fn scan(commands: &mut CommandList, dir: &Path, skills: bool) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.starts_with('.') || !valid_token(&name) {
            continue;
        }
        if skills {
            let path = entry.path().join("SKILL.md");
            if path.is_file() {
                let name = skill_name(&path).unwrap_or(name);
                commands.add(
                    format!("/skill:{name}"),
                    &path,
                    "skill",
                    "Pi Skill 快捷命令",
                );
            }
        } else if let Some(stem) = name.strip_suffix(".md")
            && !stem.eq_ignore_ascii_case("readme")
            && entry.path().is_file()
        {
            commands.add(
                format!("/{stem}"),
                &entry.path(),
                "prompt",
                "Pi Prompt 模板",
            );
        }
    }
}

#[async_trait]
impl AgentProvider for PiProvider {
    fn id(&self) -> ProviderId {
        ProviderId::Pi
    }
    fn display_name(&self) -> &'static str {
        "Pi"
    }

    fn shortcuts(&self) -> Vec<Shortcut> {
        with_controls([
            primary(
                "shift_tab",
                "S-Tab",
                "切思考强度",
                "BTab",
                "shift-tab shift+tab s-tab btab thinking",
            ),
            primary(
                "ctrl_o",
                "Ctrl+O",
                "展开/折叠工具",
                "C-o",
                "ctrl-o ctrl+o c-o tools",
            ),
        ])
    }

    fn builtin_commands(&self) -> Vec<SlashCommand> {
        [
            ("/compact", "压缩当前上下文，释放窗口空间"),
            ("/new", "开启新会话"),
            ("/clear", "清空当前对话上下文"),
            ("/model", "切换模型与服务商"),
            ("/thinking", "切换思考强度档位"),
            ("/resume", "打开历史会话选择器"),
            ("/session", "查看当前会话信息、Token 与费用统计"),
            ("/name", "为当前会话设置名称"),
            ("/tree", "浏览与切换会话分支树"),
            ("/fork", "从历史消息分叉出新会话"),
            ("/clone", "复制当前分支到新会话"),
            ("/reload", "热重载扩展、Skills、模板与配置"),
            ("/settings", "打开 Pi 设置菜单"),
            ("/scoped-models", "配置 Ctrl+P 轮换模型范围"),
            ("/mcp", "管理 MCP 服务器连接与状态"),
            ("/export", "导出当前会话为 HTML/Markdown"),
            ("/copy", "复制最后一条助手回复"),
            ("/login", "登录或刷新账号认证"),
            ("/hotkeys", "查看当前生效的快捷键列表"),
            ("/help", "查看全部可用命令"),
        ]
        .into_iter()
        .map(|(cmd, description)| SlashCommand {
            cmd: cmd.into(),
            description: description.into(),
            group: "builtin".into(),
        })
        .collect()
    }

    fn discover_commands(&self, cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
        let mut commands = CommandList::default();
        let project = (!cwd.trim().is_empty()).then(|| Path::new(cwd).join(".pi"));
        if let Some(dir) = project {
            scan(&mut commands, &dir.join("prompts"), false);
            scan(&mut commands, &dir.join("skills"), true);
            scan(&mut commands, &Path::new(cwd).join(".agents/skills"), true);
        }
        if let Some(dir) = agent_dir(transcript, env) {
            scan(&mut commands, &dir.join("prompts"), false);
            scan(&mut commands, &dir.join("skills"), true);
        }
        if !user_home(env).is_empty() {
            scan(
                &mut commands,
                &Path::new(user_home(env)).join(".agents/skills"),
                true,
            );
        }
        commands.finish()
    }

    fn returns_an_interrupted_prompt(&self) -> bool {
        false
    }

    // It asks nothing before it shows the box, and never shows the cursor.
    fn is_ready_at_start(&self, _cursor_shown: bool) -> bool {
        true
    }

    fn menus(&self) -> Menus {
        Menus::FromCommands
    }

    // Seen with 1.10.0. The others print something or begin a turn.
    fn opens_menu(&self, command: &str) -> bool {
        crate::commands::is_one_of(
            command,
            &[
                "/model",
                "/thinking",
                "/settings",
                "/scoped-models",
                "/tree",
                "/fork",
                "/resume",
                "/login",
                "/logout",
            ],
        )
    }

    fn shows_menu(&self, command: &str) -> bool {
        self.opens_menu(command)
    }

    fn normalize_hook(&self, raw: &Value) -> Option<NormalizedHookEvent> {
        hooks::normalize(raw)
    }

    async fn poll_transcript(
        &self,
        transcript: &TranscriptRef,
        cursor: Option<&StreamCursor>,
        env: &EnvMap,
    ) -> anyhow::Result<TranscriptPollResult> {
        let (transcript, cursor, env) = (transcript.clone(), cursor.cloned(), env.clone());
        tokio::task::spawn_blocking(move || history::poll(&transcript, cursor.as_ref(), &env))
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
        let (transcript, before, env) = (transcript.clone(), before.cloned(), env.clone());
        crate::transcript_io::read_in_turn(move || {
            history::fetch_page(&transcript, before.as_ref(), limit, &env)
        })
        .await
    }

    async fn resolve_native_session(
        &self,
        _: &str,
        pid: u32,
        cwd: &str,
        allow_cwd_fallback: bool,
        env: &EnvMap,
    ) -> Option<NativeSession> {
        sessions::native(pid, cwd, allow_cwd_fallback, env).await
    }

    fn install_hook(&self, ctx: &HookInstallContext) -> Vec<HookInstallReport> {
        hooks::configure(ctx, true)
    }
    fn uninstall_hook(&self, ctx: &HookInstallContext) -> Vec<HookInstallReport> {
        hooks::configure(ctx, false)
    }

    fn send_now_capability(&self, _: &EnvMap) -> SendNowInfo {
        SendNowInfo {
            label: "立即发送".into(),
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
        let models = self.catalog.get(transcript, env).await;
        Ok(models::inspect(models, screen))
    }

    async fn warm_model_catalog(&self, env: &EnvMap) {
        self.catalog.get("", env).await;
    }

    fn build_switch_model_command(&self, family: &ModelFamilyOption, _: &str) -> String {
        let id = family.id.trim();
        if valid_token(id) && !id.starts_with('-') {
            format!("/model {id}")
        } else {
            String::new()
        }
    }

    fn build_switch_effort_command(&self, effort: &str) -> String {
        let effort = effort.trim().to_ascii_lowercase();
        if models::LEVELS.contains(&effort.as_str()) {
            format!("/thinking {effort}")
        } else {
            String::new()
        }
    }
}

#[test]
fn model_switch_rejects_options() {
    let p = PiProvider::default();
    for id in ["--help", " -m ", " --model=other"] {
        let family = ModelFamilyOption {
            id: id.into(),
            ..Default::default()
        };
        assert!(p.build_switch_model_command(&family, "").is_empty());
    }
}
