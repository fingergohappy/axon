use std::path::Path;

use super::session::{config_for, sorted_paths};
use crate::{
    EnvMap, Shortcut, SlashCommand,
    commands::CommandList,
    shortcuts::{primary, with_controls},
};

pub(super) fn shortcuts() -> Vec<Shortcut> {
    with_controls([
        primary(
            "shift_tab",
            "S-Tab",
            "切权限模式",
            "BTab",
            "shift-tab shift+tab s-tab btab mode",
        ),
        primary("ctrl_o", "Ctrl+O", "展开详情", "C-o", "ctrl-o ctrl+o c-o"),
    ])
}

pub(super) fn builtins() -> Vec<SlashCommand> {
    [
        ("/compact", "压缩上下文，释放窗口空间"),
        ("/clear", "清空当前会话，重开干净上下文"),
        ("/new", "开启新会话，清空上下文"),
        ("/model", "切换模型与推理档位"),
        ("/effort", "调整思考强度档位"),
        ("/plan", "切换规划模式"),
        ("/btw", "发起旁白追问，不打断主线"),
        ("/context", "查看当前上下文各部分占用"),
        ("/cost", "查看本会话 Token 消耗与费用"),
        ("/review", "审查当前代码变更"),
        ("/diff", "查看当前代码 Git Diff"),
        ("/rewind", "回退到上一个检查点"),
        ("/usage", "查看账号额度使用情况"),
        ("/status", "查看当前会话与配置状态"),
        ("/mcp", "查看与管理 MCP 服务器"),
        ("/skills", "查看已加载的 Skills 列表"),
        ("/fast", "切换 Fast 极速输出模式"),
        ("/permissions", "查看与调整工具权限策略"),
        ("/memory", "查看或管理记忆文件"),
        ("/resume", "恢复历史会话"),
        ("/config", "打开 Claude Code 设置"),
        ("/init", "生成或更新 CLAUDE.md"),
        ("/export", "导出当前会话记录"),
        ("/doctor", "诊断 Claude Code 运行环境"),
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

fn scan(root: &Path, prefix: &str, depth: usize, list: &mut CommandList) {
    for path in sorted_paths(root) {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') || name.contains(char::is_control) {
            continue;
        }
        if path.is_dir() && !path.is_symlink() && depth < 3 {
            scan(&path, &format!("{prefix}{name}:"), depth + 1, list)
        } else if let Some(stem) = name.strip_suffix(".md")
            && !stem.eq_ignore_ascii_case("readme")
            && path.is_file()
        {
            list.add(format!("{prefix}{stem}"), &path, "prompt", "自定义命令")
        }
    }
}

pub(super) fn discover(cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
    let mut list = CommandList::default();
    let local = (!cwd.trim().is_empty()).then(|| Path::new(cwd).join(".claude"));
    for dir in local.into_iter().chain(config_for(transcript, env)) {
        scan(&dir.join("commands"), "/", 0, &mut list);
        list.skills(&dir.join("skills"));
    }
    list.finish()
}
