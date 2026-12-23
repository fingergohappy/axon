use crate::{EnvMap, SlashCommand, commands::CommandList, user_home};
use std::{fs, path::Path};

pub(super) fn builtins() -> Vec<SlashCommand> {
    [
        ("/compact", "压缩上下文，释放窗口空间"),
        ("/new", "开启新对话，清空当前上下文"),
        ("/clear", "清空当前对话上下文"),
        ("/model", "切换模型与推理强度"),
        ("/plan", "切换到 Plan 规划模式"),
        ("/review", "审查当前代码变更并查找问题"),
        ("/diff", "查看当前 Git diff（含未跟踪文件）"),
        ("/status", "查看当前会话配置与 Token 用量"),
        ("/permissions", "调整 Codex 审批与权限模式"),
        ("/approvals", "调整命令执行审批策略"),
        ("/resume", "恢复历史会话"),
        ("/fork", "从当前对话分叉新会话"),
        ("/ps", "查看后台终端与任务状态"),
        ("/fast", "切换 Fast 极速档位"),
        ("/mcp", "查看与管理 MCP 服务器"),
        ("/skills", "查看已加载的 Skills 列表"),
        ("/init", "生成或初始化 AGENTS.md"),
        ("/mention", "引用指定文件或目录到上下文"),
        ("/personality", "切换回复风格与人格"),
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

pub(super) fn discover(cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
    let dir = super::profile(transcript, env);
    let mut skills = CommandList::default();
    if !cwd.trim().is_empty() {
        skills.skills(&Path::new(cwd).join(".codex/skills"));
        skills.skills(&Path::new(cwd).join(".agents/skills"));
    }
    if let Some(root) = &dir {
        skills.skills(&root.join("skills"));
    }
    if !user_home(env).is_empty() {
        skills.skills(&Path::new(user_home(env)).join(".agents/skills"));
    }
    let mut commands = skills.finish();
    for skill in &mut commands {
        skill.cmd.replace_range(..1, "$");
    }

    let mut prompts = CommandList::default();
    if let Some(entries) = dir.and_then(|root| fs::read_dir(root.join("prompts")).ok()) {
        let mut entries: Vec<_> = entries.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name();
            let Some(stem) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".md"))
                .map(str::trim)
            else {
                continue;
            };
            if !stem.is_empty()
                && !stem.starts_with('.')
                && !stem.eq_ignore_ascii_case("readme")
                && !stem.contains(char::is_control)
                && entry.path().is_file()
            {
                prompts.add(
                    format!("/prompts:{stem}"),
                    &entry.path(),
                    "prompt",
                    "Codex 自定义 Prompt",
                );
            }
        }
    }
    commands.extend(prompts.finish());
    commands
}
