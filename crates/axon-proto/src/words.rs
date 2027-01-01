//! Every text that a user reads, in every language. Agents get most of theirs in
//! English, where they are written.
//!
//! No code may decide by one of these: they follow the language, and older versions
//! have left theirs behind. Where there is nothing else to go by, [`Word::is`] knows a
//! text in every language, and `known` has the words of others.

use std::fmt::{self, Display};

use crate::language::{Language, current};

mod commands;
pub mod known;
#[cfg(test)]
mod tests;

pub use commands::*;

/// One text in every language.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Word {
    en: &'static str,
    zh: &'static str,
}

const fn word(en: &'static str, zh: &'static str) -> Word {
    Word { en, zh }
}

impl Word {
    pub fn get(self) -> &'static str {
        match current() {
            Language::En => self.en,
            Language::Zh => self.zh,
        }
    }

    /// Whether it is this text, whatever the language was when it was written, and in
    /// capitals or not.
    pub fn is(self, text: &str) -> bool {
        [self.en, self.zh]
            .iter()
            .any(|own| own.eq_ignore_ascii_case(text))
    }
}

impl Display for Word {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.get())
    }
}

impl From<Word> for String {
    fn from(word: Word) -> Self {
        word.get().into()
    }
}

macro_rules! words {
    ($($(#[$doc:meta])* $name:ident = $en:literal, $zh:literal;)*) => {
        $($(#[$doc])* pub const $name: Word = word($en, $zh);)*
        #[cfg(test)]
        const WORDS: &[(&str, Word)] = &[$((stringify!($name), $name)),*];
    };
}

/// Texts with something to fill in.
macro_rules! phrases {
    ($($(#[$doc:meta])* $name:ident($($arg:ident),+) = $en:literal, $zh:literal;)*) => {
        $($(#[$doc])* pub fn $name($($arg: impl Display),+) -> String {
            match current() {
                Language::En => format!($en),
                Language::Zh => format!($zh),
            }
        })*
        #[cfg(test)]
        const PHRASES: &[(&str, &[&str], Word)] =
            &[$((stringify!($name), &[$(stringify!($arg)),+], word($en, $zh))),*];
    };
}

words! {
    // What became of a turn, a tool or a task.
    DONE = "Done", "已完成";
    INTERRUPTED = "Interrupted", "已中断";
    STOPPED = "Stopped", "已停止";
    CANCELLED = "Cancelled", "已取消";
    ENDED = "Ended", "已结束";
    TOOL_FAILED = "Failed", "执行失败";
    TASK_FAILED = "The task failed", "任务执行失败";
    REQUEST_FAILED = "The request failed", "请求出错";
    API_FAILED = "API error", "API 失败";

    // An agent that waits, when it does not say for what.
    AWAITS_APPROVAL = "Waiting for approval", "等待授权";
    AWAITS_INPUT = "Waiting for input", "等待输入";
    AWAITS_CONFIRMATION = "Waiting for confirmation", "等待确认";
    /// On the lock screen.
    NEEDS_APPROVAL = "Needs approval", "需要授权";
    /// On the lock screen.
    NEEDS_CHOICE = "Waiting for your choice", "等待选择";

    // What became of a request.
    APPROVAL_NOT_SENT = "The decision did not get through. Check the terminal", "审批发送失败，请检查终端";
    ANSWER_NOT_SENT = "The answer did not get through. Check the terminal", "作答发送失败，请检查终端";
    QUESTION_CANCELLED = "Question cancelled", "已取消问题作答";
    ANSWERED = "Answer sent, going on", "已提交方案选择，继续执行中";
    ANSWERED_BY_LEAD = "Answered by the agent that gave the task, going on", "派单的 agent 已回答，继续执行中";

    // In the timeline.
    QUESTION = "Question", "提问";
    BACKGROUND_TASK = "Background task", "后台任务";
    BACKGROUND_TASK_NEWS = "Background task update", "后台任务通知";
    BACKGROUND_TASK_RUNNING = "Background task running", "后台任务运行中";
    BACKGROUND_SHELL = "Background shell", "后台 Shell";
    BACKGROUND_SHELL_RUNNING = "Background shell running", "后台 Shell 运行中";
    SUBAGENT = "Subagent", "子代理";
    SUBAGENT_RUNNING = "Subagent running", "子代理运行中";
    SCHEDULED_TASK = "Scheduled task", "定时任务";
    ENDED_IN_TERMINAL = "Ended in the terminal", "已在终端结束";
    FROM_STATUS_BAR = "From the status bar of the terminal", "来自终端状态栏";

    /// Between the parts of a sentence.
    SEMICOLON = "; ", "；";
    /// Between the options that were chosen.
    COMMA = ", ", "、";

    // Models.
    MODEL_OPUS = "Deep architecture and complex reasoning", "深度架构与复杂推理";
    MODEL_SONNET = "Balanced speed and quality", "均衡速度与质量";
    MODEL_HAIKU = "Light and very fast", "轻量极速";
    MODEL_FABLE = "For the hardest tasks", "高难度挑战任务";
    MODEL_DEFAULT = "Default (of the account)", "Default（账号默认）";
    MODEL_RESET = "Back to the default model of the account", "恢复账号默认模型";
    MODEL_FROM_CODEX_CONFIG = "The default model in config.toml", "来自 config.toml 默认模型";
    MODEL_FIXED_EFFORT = "Fixed reasoning budget", "固定推理预算";
    MODEL_DOES_NOT_THINK = "no reasoning", "非思考模型";

    // Where a command comes from.
    CUSTOM_COMMAND = "Custom command", "自定义命令";
    CUSTOM_CODEX_PROMPT = "Custom Codex prompt", "Codex 自定义 Prompt";
    SKILL = "Skill", "Skill 快捷命令";
    PI_SKILL = "Pi skill", "Pi Skill 快捷命令";
    PI_PROMPT = "Pi prompt template", "Pi Prompt 模板";

    // Shortcuts.
    KEY_STOP = "Stop generating", "中断生成";
    KEY_FORCE_STOP = "Force stop", "强制中断";
    KEY_UP = "Up", "上移选项";
    KEY_DOWN = "Down", "下移选项";
    KEY_CONFIRM = "Confirm", "确认";
    KEY_MODE = "Switch the mode", "切模式";
    KEY_PLAN_MODE = "Switch Plan and other modes", "切 Plan/模式";
    KEY_PERMISSION_MODE = "Switch the permission mode", "切权限模式";
    KEY_SEND_OR_QUEUE = "Send now or queue", "立即发送/切排队";
    KEY_DETAILS = "Show details", "展开详情";
    KEY_CONVERSATION = "Show the whole conversation", "查看完整对话";
    KEY_THINKING = "Switch the thinking level", "切思考强度";
    KEY_TOOLS = "Show or hide tools", "展开/折叠工具";
    KEY_AGENT = "Switch the agent", "切换代理";

    // To the sender of a dispatch, after `WAIT:` or `BLOCKED:`.
    WAITS_FOR_DRAFT =
        "its input box has unsent text, a menu is open, or Esc was just pressed; delivered as soon as that is over",
        "对方输入框里有没发出的字、开着菜单，或刚按 Esc 打断；等对方发送、清空或关掉菜单后自动投递";
    WAITS_FOR_STATE =
        "it has not told its state yet (just started, or without hooks); delivered as soon as it is idle",
        "对方还没有上报过状态（刚启动或没装 hook）；一上报空闲就自动投递";
    WAITS_FOR_TURN =
        "it is running, but without any output for a while; delivered when this turn ends",
        "对方在运行但一直没有输出；这一轮结束后自动投递";
    NOT_CONFIRMED =
        "the other machine has no record of it: it may not have arrived, or be done and cleaned up. Check that before you dispatch it again",
        "对端没有这条记录，可能没送达，也可能已做完并清理，重派前先确认";
    MAY_NOT_HAVE_ARRIVED =
        "it may not have arrived: look at the pane, and dispatch again if it did not",
        "可能没有送达：先看一眼那个窗口，没有收到再重派";
    HAS_NOT_ARRIVED =
        "peer confirmed dispatch never arrived; safe to retry",
        "对端确认没有收到，可以放心重派";

    // Headless workers.
    WORKER_DOES_NOT_EXIT = "it has given its result, but the process does not end", "已经给出结果，但进程还没退出";
    WORKER_AWAITS_MODEL = "waiting for the model", "正在等模型回复";
    WORKER_MACHINE_RESTARTED = "the machine was restarted", "机器重启过";
    WORKER_LOST_EXIT_CODE = "the axon daemon was restarted meanwhile, so the exit code is lost", "期间 axon daemon 重启过，拿不到退出码";
    WORKER_UNKNOWN_END = "for an unknown reason", "原因未知";
    WORKER_WITHOUT_OUTPUT = "this turn ended normally, but without any output", "这一轮正常结束，但没有任何输出";
    WORKER_KILLED = "the worker was stopped by axon kill", "worker 已被 axon kill 停止";
    WORKER_LAST_ERRORS = "The last error output:", "最后的报错输出：";
    WORKER_OUTPUT_BEFORE = "The output before the error:", "出错前的输出：";
    WORKER_WITHOUT_STATUS =
        "(The final output has no DONE/BLOCKED/QUESTION, so it counts as DONE. Please check it yourself.)",
        "（最终输出没有写 DONE/BLOCKED/QUESTION，按 DONE 处理，请自行确认。）";
    WORKER_WITHOUT_REASON = "(no explanation)", "（没有说明）";
}

phrases! {
    /// More about something, after it.
    with_detail(text, detail) = "{text}: {detail}", "{text}：{detail}";
    /// A remark about something.
    with_remark(text, remark) = "{text} ({remark})", "{text}（{remark}）";

    // Requests, and the agent that gave the task.
    allowed(what) = "Allowed: {what}", "已允许执行：{what}";
    denied(what) = "Denied: {what}", "已拒绝执行：{what}";
    denied_by_lead(what) = "Denied by the agent that gave the task: {what}", "派单的 agent 已拒绝：{what}";
    lead_refused(name, words) = "“{name}”, who gave the task, refused: {words}", "派单的「{name}」拒绝了：{words}";
    lead_answered(name) = "“{name}”, who gave the task, answered", "派单的「{name}」回答了";
    passed_on(request, name, note) =
        "{request} · passed on by “{name}”, who gave the task and says: {note}",
        "{request} · 派单的「{name}」转来，它的判断：{note}";
    passed_on_later(request, name, note) =
        "{request} · “{name}”, who gave the task, adds: {note}",
        "{request} · 派单的「{name}」补充，它的判断：{note}";
    /// The title of a notification.
    from_lead(name, machine) = "Forwarded by {name} · {machine}", "{name} 转来 · {machine}";
    /// Its text.
    not_delivered(message) = "Not delivered: {message}", "没有送达：{message}";
    these_not_delivered(count, first) = "{count} messages not delivered: {first}", "{count} 条消息没有送达：{first}";
    lead_says(note) = "It says: {note}", "它的判断：{note}";
    more_characters(start, count) =
        "{start}\n… ({count} more characters are not shown)",
        "{start}\n……（还有 {count} 个字符没有显示）";
    /// An answer that was chosen, and what the user has added.
    with_addition(answer, more) = "{answer} (also: {more})", "{answer}（补充：{more}）";
    my_answer(answer) = "About your question, my answer: {answer}", "关于刚才的问题，我的回答：{answer}";
    my_choice(answers) = "About your question, my choice: {answers}", "关于刚才的问题，我的选择：{answers}";

    background_task(id) = "Background task {id}", "后台任务 {id}";
    background_task_is(id, state) = "Background task {id} ({state})", "后台任务 {id} ({state})";
    files_changed(first, count) = "{first} and more ({count} files)", "{first} 等 {count} 个文件";

    model_efforts(efforts) = "Effort: {efforts}", "档位：{efforts}";
    model_from_pi_settings(provider) =
        "{provider} · default model in settings.json", "{provider} · settings.json 默认模型";

    restore_failed(why) =
        "the persisted agent could not be restored ({why}), so the queued dispatch was cancelled",
        "目标持久化 agent 恢复失败（{why}），排队派单已取消";
    conflict_in_channel(channel) =
        "review disk changes then run: axon channel accept {channel}",
        "先看一下磁盘上的改动，再运行：axon channel accept {channel}";

    minutes(count) = "{count} min", "{count} 分钟";
    seconds(count) = "{count} s", "{count} 秒";
    worker_runs(tool) = "running {tool}", "正在跑 {tool}";
    worker_is_quiet(doing, time, target) =
        "{doing}, without output for {time}. This is only a reminder, it was not stopped: axon peek {target} shows its steps, axon kill {target} stops it",
        "{doing}，已 {time}没有输出。只是提醒，没有结束它：看步骤 axon peek {target}，停掉 axon kill {target}";
    worker_exit_code(code) = "exit code {code}", "退出码 {code}";
    worker_signal(signal) = "ended by signal {signal}", "被信号 {signal} 结束";
    worker_exit_unknown(error) = "cannot get the exit status: {error}", "无法取得退出状态：{error}";
    worker_failed(error) = "it failed: {error}", "运行出错：{error}";
    worker_without_result(how) = "the process ended without a result ({how})", "进程没有给出结果就退出了（{how}）";
    worker_timed_out(seconds) = "it took longer than --timeout {seconds} s and was stopped", "超过 --timeout {seconds} 秒，进程已结束";
    worker_not_started(why) = "it could not be started: {why}", "没能启动：{why}";
    worker_not_written(why) = "the final output could not be written into the document: {why}", "最终输出没能写进文档：{why}";
    worker_goes_on(facts, channel, worker) =
        "{facts}. To go on: `axon channel append {channel} \"...\"`, then `axon dispatch {worker} <document> \"...\"`.",
        "{facts}。继续：`axon channel append {channel} \"...\"`，再 `axon dispatch {worker} <文档路径> \"...\"`。";
}
