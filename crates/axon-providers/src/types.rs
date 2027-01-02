use crate::{EnvMap, StreamCursor};
use async_trait::async_trait;
pub use axon_mux::ProcessInfo as ProcNode;
pub use axon_proto::v1::{
    BackgroundTaskItem, BackgroundTaskKind, BackgroundTaskStatus, ProviderId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How to notice a menu of an agent without its report. Enter would choose
/// something in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Menus {
    /// The input box shows the cursor, and all menus hide it. This was measured
    /// for those that ask for permission and those that commands open.
    HideCursor,
    /// Commands open one. It does not ask for permission itself, but its
    /// extensions can ask something during a turn.
    FromCommands,
    /// Nothing tells.
    Unseen,
}

/// What an agent notes about itself in a file of its own, hooks or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnState {
    pub status: OwnStatus,
    /// The conversation that it is in.
    pub session_id: String,
    pub since: std::time::SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnStatus {
    Idle,
    Busy,
    /// A menu, a question or a request for permission has the keyboard.
    Waiting,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChosenModel {
    /// What its option takes.
    pub id: String,
    /// One model plans and hands over to another one that does it, in each turn. That has
    /// been so since the process was started.
    pub has_planner: bool,
}

/// All that an agent does at its start is done by then.
pub const SETS_UP_WITHIN: std::time::Duration = std::time::Duration::from_secs(20);

#[async_trait]
pub trait AgentProvider: Send + Sync {
    fn id(&self) -> ProviderId;
    fn display_name(&self) -> &'static str;
    fn shortcuts(&self) -> Vec<Shortcut>;
    fn builtin_commands(&self) -> Vec<SlashCommand>;
    fn discover_commands(
        &self,
        cwd: &str,
        transcript_path: &str,
        env: &EnvMap,
    ) -> Vec<SlashCommand>;
    fn detect(&self, ctx: &DetectContext) -> Option<DetectResult> {
        crate::detect_foreground_agent(ctx, crate::signature(self.id()))
    }
    fn normalize_hook(&self, raw: &serde_json::Value) -> Option<NormalizedHookEvent>;
    /// The id of the subagent that reports this, if it has a session file of its own. It says nothing
    /// about the turn of the agent. This can read that file if the hook does not name the subagent.
    fn subagent(&self, _raw: &serde_json::Value) -> Option<String> {
        None
    }
    /// What such a report tells about the subagent, for agents that end their turn while they wait
    /// for one.
    fn subagent_report(&self, _raw: &serde_json::Value) -> Option<SubagentReport> {
        None
    }
    /// None follows an existing file from its last complete record. Pass a
    /// default cursor to replay from zero. A missing file has no next cursor.
    async fn poll_transcript(
        &self,
        transcript: &TranscriptRef,
        cursor: Option<&StreamCursor>,
        env: &EnvMap,
    ) -> anyhow::Result<TranscriptPollResult>;
    /// Latest normalized entries in chronological order and their source path.
    /// A zero limit requests the default of 20 entries, including tool activity.
    async fn fetch_history(
        &self,
        transcript: &TranscriptRef,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<(Vec<ChatEntry>, String)>;
    /// Paginate normalized entries backwards from an optional cursor, crossing
    /// arbitrary file sizes while preserving whole-turn diff summaries.
    async fn fetch_history_page(
        &self,
        transcript: &TranscriptRef,
        before: Option<&HistoryCursor>,
        limit: usize,
        env: &EnvMap,
    ) -> anyhow::Result<HistoryPage> {
        let _ = before;
        let want = if limit == 0 { 20 } else { limit };
        let (mut entries, source) = self
            .fetch_history(transcript, want.saturating_add(1), env)
            .await?;
        let has_more = entries.len() > want;
        if has_more {
            entries.drain(..entries.len() - want);
        }
        Ok(HistoryPage {
            entries,
            has_more,
            source,
            anchor_ts: None,
        })
    }
    /// What the whole log tells about background tasks, to correct what an
    /// earlier version has stored. Empty if that is not needed. Stops when it
    /// is dropped.
    async fn background_history(
        &self,
        _transcript: &TranscriptRef,
        _env: &EnvMap,
    ) -> anyhow::Result<Vec<BackgroundTaskEvent>> {
        Ok(vec![])
    }
    /// The newest entries as `poll_transcript` reports them, with INTERRUPT.
    async fn recent_entries(
        &self,
        transcript: &TranscriptRef,
        env: &EnvMap,
    ) -> anyhow::Result<HistoryPage> {
        self.fetch_history_page(transcript, None, 50, env).await
    }
    /// Prefer PID evidence. Only a caller explicitly requesting a fallback
    /// may select a transcript by the working directory alone.
    async fn resolve_native_session(
        &self,
        pane_id: &str,
        agent_pid: u32,
        cwd: &str,
        allow_cwd_fallback: bool,
        env: &EnvMap,
    ) -> Option<NativeSession>;
    /// The file of this session, if `transcript` names that of one of its subagents instead and the
    /// right one is found.
    fn own_transcript(&self, _transcript: &TranscriptRef, _env: &EnvMap) -> Option<String> {
        None
    }
    /// The conversation that this process has in front of its user, only if
    /// that is certain right now. What the hooks have told may be older.
    async fn shown_session(&self, _agent_pid: u32, _env: &EnvMap) -> Option<String> {
        None
    }
    /// Whether it does already what it was started with. It may show its input box before that.
    /// Only asked until it is as old as `SETS_UP_WITHIN`.
    async fn has_settled(&self, _agent_pid: u32, _env: &EnvMap) -> bool {
        true
    }
    /// The model that the user has chosen, only if that is certain right now. For agents
    /// whose conversation does not tell it.
    async fn chosen_model(&self, _agent_pid: u32, _env: &EnvMap) -> Option<ChosenModel> {
        None
    }
    /// This session, if the process still has it open. For agents that keep
    /// several, so that nobody can see from outside which one is in use.
    async fn held_session(
        &self,
        _agent_pid: u32,
        _session_id: &str,
        _env: &EnvMap,
    ) -> Option<NativeSession> {
        None
    }
    /// The conversation that this process began last, and when, if there may
    /// be no prompt in it yet.
    async fn new_conversation(
        &self,
        _agent_pid: u32,
        _env: &EnvMap,
    ) -> Option<(String, std::time::SystemTime)> {
        None
    }
    fn install_hook(&self, ctx: &HookInstallContext) -> Vec<HookInstallReport> {
        crate::hook_fs::configure(self.id(), ctx, true)
    }
    fn uninstall_hook(&self, ctx: &HookInstallContext) -> Vec<HookInstallReport> {
        crate::hook_fs::configure(self.id(), ctx, false)
    }
    fn send_now_capability(&self, env: &EnvMap) -> SendNowInfo;
    /// Whether a message submitted during a turn is kept and handled. Only for
    /// agents where this was seen to work.
    fn accepts_input_while_running(&self) -> bool {
        false
    }
    /// Whether an agent that was just started, and in which nothing was sent
    /// yet, shows its input box. Only for agents that report nothing before
    /// the first prompt, and only as far as it was measured.
    fn is_ready_at_start(&self, _cursor_shown: bool) -> bool {
        false
    }
    /// What tells that a menu has the keyboard, if the agent does not report it.
    fn menus(&self) -> Menus {
        Menus::Unseen
    }
    /// None if this agent, or this version of it, notes nothing.
    async fn own_state(&self, _pid: u32, _transcript: &str, _env: &EnvMap) -> Option<OwnState> {
        None
    }
    /// Whether this command can leave a menu open. Where the terminal tells
    /// that, it does not matter much.
    fn opens_menu(&self, _command: &str) -> bool {
        true
    }
    /// Whether this command is known to show a menu, and does nothing else.
    fn shows_menu(&self, _command: &str) -> bool {
        false
    }
    /// Whether Esc can bring the prompt of a turn back into the input box.
    fn returns_an_interrupted_prompt(&self) -> bool {
        true
    }
    /// Whether it draws all the time while it works, so that a silence tells
    /// that it does not.
    fn always_draws_at_work(&self) -> bool {
        false
    }
    fn dismiss_question_esc_count(&self, question_count: usize) -> usize;
    async fn inspect_model_state(
        &self,
        agent_pid: u32,
        screen_tail: &str,
        transcript_path: &str,
        env: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot>;
    fn build_switch_model_command(&self, family: &ModelFamilyOption, effort: &str) -> String;
    fn build_switch_effort_command(&self, effort: &str) -> String;
    async fn warm_model_catalog(&self, _env: &EnvMap) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NormalizedHookEventType {
    SessionStart,
    UserPrompt,
    ToolUse,
    Question,
    TurnDone,
    Waiting,
    Permission,
    Error,
    SessionEnd,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DetectContext {
    pub pane_id: String,
    pub pane_pid: u32,
    pub pane_tty: String,
    pub fg_command: String,
    pub cwd: String,
    pub process_tree: Vec<ProcNode>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DetectResult {
    pub provider_id: ProviderId,
    pub confidence: f64,
    pub label: String,
    pub pid: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NormalizedHookEvent {
    pub provider_id: ProviderId,
    pub pane_id: String,
    pub session_id: String,
    pub transcript_path: String,
    pub cwd: String,
    #[serde(rename = "type")]
    pub event_type: NormalizedHookEventType,
    /// One line, except for a finished turn: the whole reply, if the hook has it.
    pub summary: String,
    pub questions: Vec<PromptQuestion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fully_idle: Option<bool>,
    /// Before a call of the model: what it answers gets this number in the session file, or a
    /// higher one. Only agy tells it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_step: Option<i64>,
    pub ts: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SlashCommand {
    pub cmd: String,
    pub description: String,
    pub group: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PromptQuestionOption {
    pub id: String,
    pub label: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct PromptQuestion {
    pub id: String,
    pub header: String,
    pub question: String,
    pub multi_select: bool,
    pub options: Vec<PromptQuestionOption>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DiffLine {
    pub kind: String,
    pub old_line: Option<usize>,
    pub new_line: Option<usize>,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DiffHunk {
    pub header: String,
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DiffFile {
    pub path: String,
    pub status: String,
    pub additions: usize,
    pub deletions: usize,
    pub hunks: Vec<DiffHunk>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DiffSummary {
    pub summary: String,
    pub file_count: usize,
    pub additions: usize,
    pub deletions: usize,
    pub files: Vec<DiffFile>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubagentReport {
    pub id: String,
    /// The session of the agent.
    pub root: String,
    /// How it has ended. None as long as it works.
    pub ended: Option<BackgroundTaskStatus>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskEvent {
    pub action: String,
    pub id: String,
    pub alias_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<BackgroundTaskKind>,
    pub title: String,
    pub subtitle: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<BackgroundTaskStatus>,
    pub ts: String,
    pub log_path: String,
    pub detail: String,
    pub immediate: bool,
    pub only_known: bool,
    /// It only seems so. A subagent that reports by itself knows better.
    pub is_guess: bool,
    pub snapshot: Vec<BackgroundTaskItem>,
}

/// Role of an entry that only says that the user stopped the running turn.
pub const INTERRUPT: &str = "interrupt";
/// Role of an entry that marks the end of a command the agent ran by itself.
pub const COMMAND_DONE: &str = "command_done";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ChatEntry {
    pub role: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_final: Option<bool>,
    pub tool_label: String,
    pub is_error: bool,
    pub questions: Vec<PromptQuestion>,
    pub tool_diffs: Vec<DiffFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff_summary: Option<DiffSummary>,
    pub background_events: Vec<BackgroundTaskEvent>,
    pub ts: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryCursor {
    /// Byte offset + intra-line sub-index (`o{offset}:{sub}`), for append-only JSONLs.
    ByteOffset { offset: u64, sub_index: usize },
    /// Monotonic step index + intra-step sub-index (`s{step}:{sub}`), for Agy.
    StepIndex { step: i64, sub_index: usize },
    /// Timestamp anchor (for paging before a DB-only Axon item UUID).
    Timestamp { ts: i64, before_id: String },
}

impl HistoryCursor {
    pub fn parse_source_id(raw: &str) -> Option<Self> {
        let raw = raw.strip_prefix("tl:").unwrap_or(raw);
        let (head, sub) = raw.split_once(':')?;
        let sub_index: usize = sub.parse().ok()?;
        if let Some(off) = head.strip_prefix('o') {
            Some(Self::ByteOffset {
                offset: off.parse().ok()?,
                sub_index,
            })
        } else if let Some(step) = head.strip_prefix('s') {
            Some(Self::StepIndex {
                step: step.parse().ok()?,
                sub_index,
            })
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct HistoryPage {
    pub entries: Vec<ChatEntry>,
    pub has_more: bool,
    pub source: String,
    /// Timestamp (Unix seconds) of the cursor anchor entry when found in JSONL.
    pub anchor_ts: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptRef {
    pub pane_id: String,
    pub session_id: String,
    pub transcript_path: String,
    pub cwd: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TranscriptPollResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<StreamCursor>,
    pub entries: Vec<ChatEntry>,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct NativeSession {
    pub session_id: String,
    pub transcript_path: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct HookInstallContext {
    pub hook_script_path: String,
    pub env: EnvMap,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookInstallReport {
    pub provider_id: ProviderId,
    pub path: String,
    pub action: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Shortcut {
    pub id: String,
    pub label: String,
    pub description: String,
    pub group: String,
    pub tmux_keys: Vec<String>,
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ModelFamilyOption {
    pub id: String,
    pub label: String,
    pub short_label: String,
    pub description: String,
    pub efforts: Vec<String>,
    pub default_effort: String,
    pub variant_ids: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ModelStateSnapshot {
    pub current_model_label: String,
    pub current_family_id: String,
    pub current_model_id: String,
    pub current_effort: String,
    pub models: Vec<ModelFamilyOption>,
    pub available_efforts: Vec<String>,
    pub supports_model_switch: bool,
    pub supports_effort_switch: bool,
    /// Whether what is empty here is not known, so that nothing that was found
    /// earlier may stand for it. Otherwise it was only not seen this time.
    pub is_complete: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SendNowInfo {
    pub supports_trigger: bool,
    pub trigger_keys: Vec<String>,
    pub label: String,
}
