//! What the commands and shortcuts of the agents do.

use super::{Word, word};

macro_rules! commands {
    ($($(#[$doc:meta])* $list:ident { $($cmd:literal: $en:literal, $zh:literal;)* })*) => {
        $($(#[$doc])* pub const $list: &[(&str, Word)] = &[$(($cmd, word($en, $zh))),*];)*
        #[cfg(test)]
        pub(super) const COMMANDS: &[(&str, &[(&str, Word)])] = &[$((stringify!($list), $list)),*];
    };
}

commands! {
    CLAUDE_COMMANDS {
        "/compact": "Compact the context to free space", "压缩上下文，释放窗口空间";
        "/clear": "Clear this session and start with a clean context", "清空当前会话，重开干净上下文";
        "/new": "Start a new session with an empty context", "开启新会话，清空上下文";
        "/model": "Switch the model and reasoning effort", "切换模型与推理档位";
        "/effort": "Change the thinking effort", "调整思考强度档位";
        "/plan": "Switch to plan mode", "切换规划模式";
        "/btw": "Ask on the side without interrupting the main work", "发起旁白追问，不打断主线";
        "/context": "Show what takes up the context", "查看当前上下文各部分占用";
        "/cost": "Show the tokens and cost of this session", "查看本会话 Token 消耗与费用";
        "/review": "Review the current code changes", "审查当前代码变更";
        "/diff": "Show the current Git diff", "查看当前代码 Git Diff";
        "/rewind": "Go back to an earlier checkpoint", "回退到上一个检查点";
        "/usage": "Show the usage of the account", "查看账号额度使用情况";
        "/status": "Show the session and its settings", "查看当前会话与配置状态";
        "/mcp": "Show and manage MCP servers", "查看与管理 MCP 服务器";
        "/skills": "List the loaded skills", "查看已加载的 Skills 列表";
        "/fast": "Switch fast output on or off", "切换 Fast 极速输出模式";
        "/permissions": "Show and change the permissions of tools", "查看与调整工具权限策略";
        "/memory": "Show or manage memory files", "查看或管理记忆文件";
        "/resume": "Resume an earlier session", "恢复历史会话";
        "/config": "Open the settings of Claude Code", "打开 Claude Code 设置";
        "/init": "Create or update CLAUDE.md", "生成或更新 CLAUDE.md";
        "/export": "Export this session", "导出当前会话记录";
        "/doctor": "Check the Claude Code installation", "诊断 Claude Code 运行环境";
        "/help": "List all slash commands", "查看全部可用斜杠命令";
    }
    CODEX_COMMANDS {
        "/compact": "Compact the context to free space", "压缩上下文，释放窗口空间";
        "/new": "Start a new conversation with an empty context", "开启新对话，清空当前上下文";
        "/clear": "Clear the context of this conversation", "清空当前对话上下文";
        "/model": "Switch the model and reasoning effort", "切换模型与推理强度";
        "/plan": "Switch to Plan mode", "切换到 Plan 规划模式";
        "/review": "Review the current code changes for problems", "审查当前代码变更并查找问题";
        "/diff": "Show the Git diff, with untracked files", "查看当前 Git diff（含未跟踪文件）";
        "/status": "Show the session settings and token usage", "查看当前会话配置与 Token 用量";
        "/permissions": "Change the approval and permission mode of Codex", "调整 Codex 审批与权限模式";
        "/approvals": "Change when commands need approval", "调整命令执行审批策略";
        "/resume": "Resume an earlier session", "恢复历史会话";
        "/fork": "Fork a new session from this conversation", "从当前对话分叉新会话";
        "/ps": "Show background terminals and tasks", "查看后台终端与任务状态";
        "/fast": "Switch the Fast tier on or off", "切换 Fast 极速档位";
        "/mcp": "Show and manage MCP servers", "查看与管理 MCP 服务器";
        "/skills": "List the loaded skills", "查看已加载的 Skills 列表";
        "/init": "Create AGENTS.md", "生成或初始化 AGENTS.md";
        "/mention": "Mention a file or folder in the context", "引用指定文件或目录到上下文";
        "/personality": "Change the style and personality of replies", "切换回复风格与人格";
        "/help": "List all slash commands", "查看全部可用斜杠命令";
    }
    AGY_COMMANDS {
        "/browser": "Control a browser, search and use the web", "启动浏览器控制、网页搜索与 Web 交互";
        "/compact": "Compact the context to free space", "压缩上下文，释放窗口空间";
        "/new": "Start a new conversation with an empty context", "开启新对话，清空当前上下文";
        "/plan": "Switch to planning mode", "切换规划模式";
        "/model": "Switch the model and thinking effort", "切换模型与思考强度";
        "/resume": "Resume an earlier conversation", "恢复历史对话";
        "/btw": "Ask on the side without interrupting the main work", "发起旁白追问，不打断主线";
        "/boost": "Think deeply and verify carefully", "深度思考与严谨验证模式";
        "/goal": "Work on a long goal by itself", "长程自主目标模式";
        "/grill-me": "Settle a plan in an interview", "交互式访谈对齐方案细节";
        "/learn": "Turn experience into lasting rules", "总结经验并持久化规则";
        "/schedule": "Schedule a task or a reminder", "设置定时任务或提醒";
        "/teamwork": "Let several agents work together", "启动多智能体协作";
        "/swarm": "Run several agents in parallel", "启动多智能体并行协同";
        "/artifact": "Show or review the artifacts", "查看或审阅生成的 Artifact";
        "/rewind": "Go back one step in the conversation", "回退对话到上一步";
        "/status": "Show the session and its quota", "查看当前会话与配额状态";
        "/clear": "Clear the screen", "清空当前屏幕输出";
        "/mcp": "Show and manage MCP servers", "查看与管理 MCP 服务器";
        "/skills": "List the loaded skills", "查看已加载的 Skills 列表";
        "/help": "List all slash commands", "查看全部可用斜杠命令";
    }
    OPENCODE_COMMANDS {
        "/new": "Start a new session", "新建会话";
        "/sessions": "Switch the session", "切换会话";
        "/models": "Choose a model", "选择模型";
        "/compact": "Compact the context", "压缩上下文";
        "/init": "Create the project notes", "初始化项目说明";
        "/undo": "Undo the last message", "撤回上一条消息";
        "/redo": "Redo an undone message", "重做撤回的消息";
        "/help": "Show help", "显示帮助";
    }
    PI_COMMANDS {
        "/compact": "Compact the context to free space", "压缩当前上下文，释放窗口空间";
        "/new": "Start a new session", "开启新会话";
        "/clear": "Clear the context of this conversation", "清空当前对话上下文";
        "/model": "Switch the model and provider", "切换模型与服务商";
        "/thinking": "Change the thinking level", "切换思考强度档位";
        "/resume": "Choose an earlier session", "打开历史会话选择器";
        "/session": "Show the session, its tokens and cost", "查看当前会话信息、Token 与费用统计";
        "/name": "Name this session", "为当前会话设置名称";
        "/tree": "Browse and switch the branches of the session", "浏览与切换会话分支树";
        "/fork": "Fork a new session from an earlier message", "从历史消息分叉出新会话";
        "/clone": "Copy this branch into a new session", "复制当前分支到新会话";
        "/reload": "Reload extensions, skills, templates and settings", "热重载扩展、Skills、模板与配置";
        "/settings": "Open the settings of Pi", "打开 Pi 设置菜单";
        "/scoped-models": "Choose the models that Ctrl+P goes through", "配置 Ctrl+P 轮换模型范围";
        "/mcp": "Manage MCP servers", "管理 MCP 服务器连接与状态";
        "/export": "Export this session as HTML or Markdown", "导出当前会话为 HTML/Markdown";
        "/copy": "Copy the last reply", "复制最后一条助手回复";
        "/login": "Sign in or renew the sign-in", "登录或刷新账号认证";
        "/hotkeys": "Show the present shortcuts", "查看当前生效的快捷键列表";
        "/help": "List all commands", "查看全部可用命令";
    }
}
