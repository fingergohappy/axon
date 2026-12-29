//! Nekox v1 wire types shared by the REST and event APIs.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProviderId {
    Agy,
    Claude,
    Codex,
    Pi,
    #[serde(rename = "opencode")]
    OpenCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionStatus {
    Running,
    Waiting,
    Idle,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PromptDeliveryMode {
    #[default]
    Auto,
    Queue,
    #[serde(rename = "cut_in")]
    CutIn,
    Interrupt,
}

pub const ERR_UNAUTHORIZED: &str = "unauthorized";
pub const ERR_BAD_REQUEST: &str = "bad_request";
pub const ERR_SESSION_NOT_FOUND: &str = "session_not_found";
pub const ERR_MACHINE_OFFLINE: &str = "machine_offline";
pub const ERR_QUEUE_ITEM_NOT_FOUND: &str = "queue_item_not_found";
pub const ERR_APPROVAL_NOT_FOUND: &str = "approval_not_found";
pub const ERR_QUESTION_NOT_FOUND: &str = "question_not_found";
pub const ERR_CONFLICT: &str = "conflict";
pub const ERR_SCREEN_UNAVAILABLE: &str = "screen_unavailable";
pub const ERR_PROMPT_NOT_WAITING: &str = "prompt_not_waiting";
pub const ERR_PROMPT_MISMATCH: &str = "prompt_mismatch";
/// Enter would choose something in it.
pub const ERR_MENU_OPEN: &str = "menu_open";
/// Nothing tells whether one is open.
pub const ERR_MENU_UNKNOWN: &str = "menu_unknown";
pub const ERR_AGENT_STARTING: &str = "agent_starting";
/// The message would take along text that nobody has sent, and the client has
/// said that the user was not asked.
pub const ERR_UNSENT_TEXT: &str = "unsent_text";
pub const ERR_MEDIA_NOT_FOUND: &str = "media_not_found";
pub const ERR_DOCUMENT_NOT_FOUND: &str = "document_not_found";
/// The file is read-only, or replacing it would lose its owner or a hard link.
pub const ERR_DOCUMENT_NOT_WRITABLE: &str = "document_not_writable";
// Text files, see `files/text.rs` in axon-mesh.
pub const ERR_FILE_NOT_FOUND: &str = "file_not_found";
pub const ERR_FOLDER_NOT_FOUND: &str = "folder_not_found";
/// A folder, device, pipe or socket.
pub const ERR_NOT_A_FILE: &str = "not_a_file";
pub const ERR_NOT_A_FOLDER: &str = "not_a_folder";
/// It is not UTF-8.
pub const ERR_NOT_TEXT: &str = "not_text";
pub const ERR_SYMBOLIC_LINK: &str = "symbolic_link";
pub const ERR_OUTSIDE_WORKSPACE: &str = "outside_workspace";
/// Hidden files, and those in hidden folders, are not written.
pub const ERR_HIDDEN_PATH: &str = "hidden_path";
/// Keys, and what Axon itself has. On macOS, `~/Library` is not written.
pub const ERR_PROTECTED_PATH: &str = "protected_path";
pub const ERR_FILE_NOT_READABLE: &str = "file_not_readable";
pub const ERR_FILE_NOT_WRITABLE: &str = "file_not_writable";
pub const ERR_INVALID_EDITS: &str = "invalid_edits";
/// The result would not be what the client expects.
pub const ERR_HASH_MISMATCH: &str = "hash_mismatch";
/// The connection to the node with the file broke. Read the file to find out.
pub const ERR_WRITE_UNCERTAIN: &str = "write_uncertain";
/// The node with the file runs an Axon that does not know the request.
pub const ERR_PEER_TOO_OLD: &str = "peer_too_old";
pub const ERR_BUSY: &str = "busy";
pub const ERR_DISK_FULL: &str = "disk_full";
pub const ERR_EDITOR_NOT_FOUND: &str = "editor_not_found";
pub const ERR_PAYLOAD_TOO_LARGE: &str = "payload_too_large";
pub const ERR_PROVIDER_ERROR: &str = "provider_error";
pub const ERR_INTERNAL: &str = "internal_error";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorResponse {
    pub error: ErrorBody,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub details: Map<String, Value>,
}

pub type ApiError = ErrorBody;

/// Nekox MachineNode retains the legacy hub fields even on peer-only clusters.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineInfo {
    pub id: String,
    pub name: String,
    pub role: String,
    pub os: String,
    #[serde(rename = "tailscaleIP")]
    pub tailscale_ip: String,
    pub dns_name: String,
    pub rtt_ms: i64,
    pub online: bool,
    pub is_hub: bool,
    pub session_count: i64,
}

/// Nekox BarePane describes a shell that can launch an agent.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneInfo {
    pub id: String,
    pub machine_id: String,
    pub pane_id: String,
    pub pane_coord: String,
    pub proc: String,
    pub cwd: String,
    pub can_launch: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaWindow {
    pub window: String,
    pub remaining_pct: u8,
    pub reset_in: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedPrompt {
    pub id: String,
    pub text: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    /// The id of its item in the timeline, once it is delivered. It is the one
    /// that the client has given to the message, if it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<Attachment>,
    /// Only for the first in the queue. None if it is not known, as from a node
    /// with an older version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits_for: Option<WaitsFor>,
    /// Only for the first in the queue, also while that is paused, and for one
    /// behind it that was refused for this when the user sent it. If this was
    /// sent now, the text that nobody has sent in the input box of the terminal
    /// would go with it. Left out if not, or if it is not known.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub takes_draft: bool,
}

/// What keeps a message in the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WaitsFor {
    /// The input box in the terminal holds text that nobody has sent.
    Draft,
    /// A menu or a request is open there, or may be.
    Menu,
    /// Somebody is pressing keys there.
    Typing,
    /// The agent works, and the message is for after its turn.
    Turn,
    Starting,
    /// Also what a newer version may say.
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BackgroundTaskKind {
    Shell,
    Subagent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BackgroundTaskStatus {
    Running,
    Done,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskItem {
    pub id: String,
    pub kind: BackgroundTaskKind,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    pub status: BackgroundTaskStatus,
    // Legacy providers pass through opaque transcript timestamps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSession {
    pub id: String,
    pub title: String,
    pub short_title: String,
    pub task_title: String,
    pub provider: ProviderId,
    pub machine_id: String,
    pub branch: String,
    pub pane_id: String,
    pub pane_coord: String,
    pub cwd: String,
    pub model_id: String,
    pub model_label: String,
    pub model_short: String,
    pub effort: String,
    pub ctx_pct: i64,
    pub quota_text: String,
    pub quota_pct: i64,
    pub quotas: Vec<QuotaWindow>,
    pub status: SessionStatus,
    pub attached: bool,
    pub pinned: bool,
    pub muted: bool,
    pub preview: String,
    pub unread_count: i64,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
    pub queue_paused: bool,
    pub queue: Vec<QueuedPrompt>,
    pub supports_send_now: bool,
    // Older servers omit this when empty. Always send an array to clients.
    #[serde(default)]
    pub background_tasks: Vec<BackgroundTaskItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthResponse {
    pub ok: bool,
    pub version: String,
    pub protocol_version: i64,
    pub latest_seq: i64,
    /// What an adapter on the private socket may register for. Older daemons
    /// do not say, and close the connection of one that does.
    #[serde(default)]
    pub adapter_capabilities: Vec<String>,
}

/// Sequence numbers identify events within one gateway projection.
/// Ephemeral notifications such as resync.required use seq = 0.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventEnvelope {
    pub seq: i64,
    #[serde(with = "crate::rfc3339_secs")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsResponse {
    pub events: Vec<EventEnvelope>,
    pub latest_seq: i64,
    pub min_retained_seq: i64,
    pub has_more: bool,
    pub resync_required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResyncRequiredPayload {
    pub after_seq: i64,
    pub min_retained_seq: i64,
    pub latest_seq: i64,
}

/// Optional timestamps still use the whole-second wire format.
fn serialize_optional_time<S: serde::Serializer>(
    time: &Option<DateTime<Utc>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match time {
        Some(t) => crate::rfc3339_secs::serialize(t, serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    #[default]
    Pending,
    Approved,
    Denied,
    ResolvedTerminal,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingApproval {
    pub perm_id: String,
    pub session_id: String,
    pub command: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub screen_tail: String,
    pub status: ApprovalStatus,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    #[serde(serialize_with = "serialize_optional_time")]
    pub resolved_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionStatus {
    #[default]
    Pending,
    Submitted,
    ResolvedTerminal,
    Cancelled,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptQuestionOption {
    pub id: String,
    pub label: String,
    pub description: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptQuestion {
    pub id: String,
    pub header: String,
    pub question: String,
    pub multi_select: bool,
    pub options: Vec<PromptQuestionOption>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuestionAnswer {
    pub selected_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub custom_text: String,
}

pub type QuestionAnswers = std::collections::BTreeMap<String, QuestionAnswer>;

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingQuestion {
    pub ask_id: String,
    pub session_id: String,
    pub title: String,
    pub questions: Vec<PromptQuestion>,
    pub status: QuestionStatus,
    pub answers: Option<QuestionAnswers>,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    #[serde(serialize_with = "serialize_optional_time")]
    pub resolved_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffLine {
    pub kind: String,
    pub old_line: Option<usize>,
    pub new_line: Option<usize>,
    pub text: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffHunk {
    pub header: String,
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffFile {
    pub path: String,
    pub status: String,
    pub additions: usize,
    pub deletions: usize,
    pub hunks: Vec<DiffHunk>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffSummary {
    pub summary: String,
    pub file_count: usize,
    pub additions: usize,
    pub deletions: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<DiffFile>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlashCommand {
    pub cmd: String,
    pub description: String,
    pub group: String,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TimelineItemType {
    #[default]
    User,
    Steps,
    Assistant,
    Approval,
    Question,
    Live,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    Thinking,
    #[default]
    Tool,
    ToolResult,
}

impl StepKind {
    /// Normalize any provider role or legacy persisted kind string into the
    /// three protocol-allowed step kinds (`thinking`, `tool`, `tool_result`).
    pub fn from_role(role: &str) -> Self {
        match role {
            "thinking" => Self::Thinking,
            "tool_result" | "background" | "bg_event" => Self::ToolResult,
            _ => Self::Tool,
        }
    }
}

impl<'de> Deserialize<'de> for StepKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::from_role(&raw))
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepItem {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    pub kind: StepKind,
    pub label: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub badge: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AttachmentKind {
    Image,
    File,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    pub id: String,
    pub kind: AttachmentKind,
    pub name: String,
    pub mime_type: String,
    pub size: u64,
    pub url: String,
    pub local_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    /// Only for a Markdown document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<AttachmentSource>,
}

/// The file an attachment is a copy of, as the sender names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentSource {
    pub host_id: String,
    pub path: String,
}

/// Nekox's flat tagged union. Preserve provider extensions for transcript replay.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineItem {
    pub id: String,
    #[serde(rename = "type")]
    pub item_type: TimelineItemType,
    #[serde(with = "crate::rfc3339_secs")]
    pub ts: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<StepItem>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub markdown: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_final: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff_summary: Option<DiffSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<Attachment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval: Option<PendingApproval>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub question: Option<PendingQuestion>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub step_text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool_name: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_time"
    )]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<PromptQuestion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_diffs: Vec<DiffFile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background_events: Vec<Value>,
    /// Set if Axon handed this user item to the agent for another agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_message: Option<AgentMessage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentMessageKind {
    /// It asks for work.
    Task,
    /// An answer to such a task.
    Report,
    /// Axon tells something about a task.
    Notice,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMessage {
    pub kind: AgentMessageKind,
    pub dispatch_id: String,
    /// A pane, or a node if no pane has sent it. Empty if it is not known.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sender: String,
}

fn is_zero(n: &i64) -> bool {
    *n == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchPreset {
    pub id: String,
    pub label: String,
    pub provider: ProviderId,
    pub command: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub machine_id: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BootstrapResponse {
    pub protocol_version: i64,
    pub latest_seq: i64,
    pub min_retained_seq: i64,
    pub machines: Vec<MachineInfo>,
    pub sessions: Vec<AgentSession>,
    pub bare_panes: Vec<PaneInfo>,
    pub pending_approvals: Vec<PendingApproval>,
    pub pending_questions: Vec<PendingQuestion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_presets: Vec<LaunchPreset>,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// A zero version means the field has never been written. A newer version
/// with an empty value explicitly clears just that field.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct DeviceFieldVersions {
    pub apns_token: u64,
    pub environment: u64,
    pub live_activity_token: u64,
    pub session_id: u64,
    pub bark_url: u64,
    pub relay_token: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mute_when_desktop_active: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub muted: u64,
}

#[derive(Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceRecord {
    pub device_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apns_token: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub environment: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub live_activity_token: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bark_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub relay_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mute_when_desktop_active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub muted: Option<bool>,
    pub field_versions: DeviceFieldVersions,
    pub revoked_version: u64,
    #[serde(serialize_with = "serialize_optional_time")]
    pub revoked_at: Option<DateTime<Utc>>,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

impl DeviceRecord {
    /// Defaults to `true` when omitted so existing mobile clients automatically
    /// benefit from desktop presence muting without reconfiguration.
    pub fn mutes_when_desktop_active(&self) -> bool {
        self.mute_when_desktop_active.unwrap_or(true)
    }

    /// The user silenced this device, whatever its sessions say.
    pub fn is_muted(&self) -> bool {
        self.muted.unwrap_or(false)
    }
}

impl std::fmt::Debug for DeviceRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeviceRecord")
            .field("device_id", &self.device_id)
            .field("field_versions", &self.field_versions)
            .field("revoked_version", &self.revoked_version)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaRecord {
    pub id: String,
    pub session_id: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub storage_path: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    fn assert_snapshot<T>(value: T, expected: Value)
    where
        T: Serialize + serde::de::DeserializeOwned + std::fmt::Debug + PartialEq,
    {
        assert_eq!(to_value(&value).unwrap(), expected);
        assert_eq!(from_value::<T>(expected).unwrap(), value);
    }

    #[test]
    fn enum_literals_include_axon_extensions() {
        assert_snapshot(
            [
                ProviderId::Agy,
                ProviderId::Claude,
                ProviderId::Codex,
                ProviderId::Pi,
                ProviderId::OpenCode,
            ],
            json!(["agy", "claude", "codex", "pi", "opencode"]),
        );
        assert_snapshot(
            [
                SessionStatus::Running,
                SessionStatus::Waiting,
                SessionStatus::Idle,
            ],
            json!(["running", "waiting", "idle"]),
        );
        assert_snapshot(
            [
                PromptDeliveryMode::Auto,
                PromptDeliveryMode::Queue,
                PromptDeliveryMode::CutIn,
                PromptDeliveryMode::Interrupt,
            ],
            json!(["auto", "queue", "cut_in", "interrupt"]),
        );
        assert_eq!(PromptDeliveryMode::default(), PromptDeliveryMode::Auto);
        assert!(from_value::<ProviderId>(json!("shell")).is_err());
        assert!(from_value::<SessionStatus>(json!("done")).is_err());
        assert!(from_value::<PromptDeliveryMode>(json!("cutIn")).is_err());
        assert!(from_value::<PromptDeliveryMode>(json!("safe")).is_err());
    }

    #[test]
    fn event_timestamp_preserves_fraction_on_read_but_writes_whole_utc_seconds() {
        let mut snapshot = json!({"seq":3, "ts":"2026-01-01T01:00:05.999999999+01:00",
            "type":"session.remove", "payload":{}});
        let event: EventEnvelope = from_value(snapshot.clone()).unwrap();
        assert_eq!(event.ts.timestamp_subsec_nanos(), 999_999_999);
        snapshot["ts"] = json!("2026-01-01T00:00:05Z");
        assert_eq!(to_value(event).unwrap(), snapshot);
        let prompt = QueuedPrompt {
            id: "q".into(),
            text: "check".into(),
            created_at: DateTime::<Utc>::from_timestamp(0, 123_456_789).unwrap(),
            message_id: None,
            attachments: vec![],
            waits_for: None,
            takes_draft: false,
        };
        assert_eq!(
            to_value(prompt).unwrap()["createdAt"],
            "1970-01-01T00:00:00Z"
        );
    }

    #[test]
    fn event_page_and_ephemeral_resync_keep_v1_field_names() {
        assert_snapshot(
            EventsResponse::default(),
            json!({
                "events":[], "latestSeq":0, "minRetainedSeq":0, "hasMore":false, "resyncRequired":false
            }),
        );
        let payload = ResyncRequiredPayload {
            after_seq: 4,
            min_retained_seq: 8,
            latest_seq: 20,
        };
        let data = json!({"afterSeq":4, "minRetainedSeq":8, "latestSeq":20});
        assert_snapshot(
            EventEnvelope {
                seq: 0,
                ts: DateTime::UNIX_EPOCH,
                event_type: "resync.required".into(),
                session_id: None,
                payload: to_value(&payload).unwrap(),
            },
            json!({"seq":0,"ts":"1970-01-01T00:00:00Z","type":"resync.required","payload":data}),
        );
        assert_snapshot(payload, data);
        let page = json!({
            "events":[{"seq":8,"ts":"2026-01-01T00:00:00Z","type":"session.remove","sessionId":"edge:s1","payload":{}}],
            "latestSeq":20,"minRetainedSeq":8,"hasMore":true,"resyncRequired":false
        });
        assert_snapshot(from_value::<EventsResponse>(page.clone()).unwrap(), page);
    }

    #[test]
    fn api_errors_omit_empty_details_and_preserve_structured_details() {
        let mut error = ApiError {
            code: ERR_BAD_REQUEST.into(),
            message: "Invalid request".into(),
            details: Map::new(),
        };
        assert_snapshot(
            ErrorResponse {
                error: error.clone(),
            },
            json!({"error": {"code": "bad_request", "message": "Invalid request"}}),
        );
        error.details.insert("fields".into(), json!(["paneId"]));
        assert_snapshot(
            ErrorResponse { error },
            json!({"error": {"code": "bad_request", "message": "Invalid request", "details": {"fields": ["paneId"]}}}),
        );
    }

    #[test]
    fn machine_and_pane_keep_empty_and_false_fields() {
        assert_snapshot(
            MachineInfo::default(),
            json!({
                "id": "", "name": "", "role": "", "os": "", "tailscaleIP": "",
                "dnsName": "", "rttMs": 0, "online": false, "isHub": false, "sessionCount": 0
            }),
        );
        assert_snapshot(
            PaneInfo::default(),
            json!({
                "id": "", "machineId": "", "paneId": "", "paneCoord": "",
                "proc": "", "cwd": "", "canLaunch": false
            }),
        );
    }

    #[test]
    fn health_keeps_zero_sequence_and_protocol_version() {
        assert_snapshot(
            HealthResponse {
                ok: true,
                version: "1.2.3".into(),
                protocol_version: 1,
                latest_seq: 0,
                adapter_capabilities: vec!["desktop".into()],
            },
            json!({
                "ok": true, "version": "1.2.3", "protocolVersion": 1, "latestSeq": 0,
                "adapterCapabilities": ["desktop"]
            }),
        );
    }

    #[test]
    fn session_collections_have_typed_entries() {
        assert_snapshot(
            QuotaWindow {
                window: "5h".into(),
                remaining_pct: 0,
                reset_in: String::new(),
            },
            json!({"window": "5h", "remainingPct": 0, "resetIn": ""}),
        );
        assert_snapshot(
            QueuedPrompt {
                id: "q1".into(),
                text: "test".into(),
                created_at: DateTime::UNIX_EPOCH,
                message_id: None,
                attachments: vec![],
                waits_for: None,
                takes_draft: false,
            },
            json!({"id": "q1", "text": "test", "createdAt": "1970-01-01T00:00:00Z"}),
        );
        let mut waiting = json!({
            "id": "q1", "text": "test", "createdAt": "1970-01-01T00:00:00Z", "waitsFor": "draft"
        });
        round_trip::<QueuedPrompt>(waiting.clone());
        waiting["takesDraft"] = json!(true);
        round_trip::<QueuedPrompt>(waiting.clone());
        // From a newer node.
        waiting["waitsFor"] = json!("moonrise");
        let waiting: QueuedPrompt = from_value(waiting).unwrap();
        assert_eq!(waiting.waits_for, Some(WaitsFor::Other));
        round_trip::<QueuedPrompt>(json!({
            "id": "q1", "text": "test", "createdAt": "1970-01-01T00:00:00Z", "messageId": "m-1",
            "attachments": [{"id": "a", "kind": "image", "name": "a.png", "mimeType": "image/png",
                "size": 1, "url": "/a", "localPath": "/tmp/a.png",
                "createdAt": "1970-01-01T00:00:00Z"}]
        }));
        assert_snapshot(
            BackgroundTaskItem {
                id: "task1".into(),
                kind: BackgroundTaskKind::Subagent,
                title: "build".into(),
                status: BackgroundTaskStatus::Running,
                started_at: Some("2026-01-02T03:04:05Z".into()),
                subtitle: None,
                finished_at: None,
                log_path: None,
                detail: None,
            },
            json!({
                "id": "task1", "kind": "subagent", "title": "build",
                "status": "running", "startedAt": "2026-01-02T03:04:05Z"
            }),
        );
    }

    #[test]
    fn session_serializes_all_empty_arrays_even_for_legacy_input() {
        let mut snapshot = json!({
            "id": "s1", "title": "", "shortTitle": "", "taskTitle": "", "provider": "codex",
            "machineId": "node", "branch": "", "paneId": "p1", "paneCoord": "", "cwd": "",
            "modelId": "", "modelLabel": "", "modelShort": "", "effort": "",
            "ctxPct": 0, "quotaText": "", "quotaPct": 0, "quotas": [], "status": "idle",
            "attached": false, "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
            "updatedAt": "2026-01-02T03:04:05Z", "queuePaused": false, "queue": [],
            "supportsSendNow": false
        });
        let session: AgentSession = from_value(snapshot.clone()).unwrap();
        snapshot["backgroundTasks"] = json!([]);
        assert_snapshot(session, snapshot.clone());
        snapshot["queue"] = Value::Null;
        assert!(from_value::<AgentSession>(snapshot).is_err());
    }

    fn round_trip<T: Serialize + serde::de::DeserializeOwned + std::fmt::Debug + PartialEq>(
        expected: Value,
    ) {
        assert_snapshot(from_value::<T>(expected.clone()).unwrap(), expected);
    }

    #[test]
    fn bootstrap_prompts_preserve_empty_lists_nulls_and_terminal_statuses() {
        let ts = "2026-12-17T19:45:00Z";
        let approval = json!({"permId":"p","sessionId":"s","command":"ls","summary":"show","screenTail":"ok",
                            "status":"pending","createdAt":ts,"resolvedAt":null});
        let question = json!({"askId":"a","sessionId":"s","title":"pick","questions":[
            {"id":"q","header":"Title","question":"Which?","multiSelect":false,
             "options":[{"id":"o","label":"Yes","description":"ok"}]}],
            "status":"pending","answers":null,"createdAt":ts,"resolvedAt":null});
        let preset = json!({"id":"p","label":"Code","provider":"opencode","command":"opencode",
                          "description":"test","machineId":"dev"});
        round_trip::<BootstrapResponse>(
            json!({"protocolVersion":1,"latestSeq":8,"minRetainedSeq":1,
            "machines":[],"sessions":[],"barePanes":[],"pendingApprovals":[approval],
            "pendingQuestions":[question],"launchPresets":[preset]}),
        );
        round_trip::<BootstrapResponse>(
            json!({"protocolVersion":1,"latestSeq":0,"minRetainedSeq":0,
            "machines":[],"sessions":[],"barePanes":[],"pendingApprovals":[],"pendingQuestions":[]}),
        );
        round_trip::<PromptQuestion>(
            json!({"id":"i","header":"","question":"","multiSelect":true,"options":[]}),
        );
        round_trip::<QuestionAnswer>(json!({"selectedIds":[],"customText":"ok"}));
        round_trip::<Vec<ApprovalStatus>>(json!([
            "pending",
            "approved",
            "denied",
            "resolved_terminal"
        ]));
        round_trip::<Vec<QuestionStatus>>(json!([
            "pending",
            "submitted",
            "resolved_terminal",
            "cancelled"
        ]));
        round_trip::<TimelineItem>(json!({"id":"t","type":"question","ts":ts,"question":question}));
        round_trip::<TimelineItem>(json!({"id":"u","type":"approval","ts":ts,"approval":approval}));
    }

    #[test]
    fn transcript_items_round_trip_diff_tools_attachments_and_live_data() {
        let ts = "2026-12-17T19:45:00Z";
        let file = json!({"path":"a.rs","status":"added","additions":1,"deletions":0,"hunks":[
            {"header":"@@ -0,0 +1 @@","lines":[{"kind":"add","oldLine":null,"newLine":1,"text":"1"}]}]});
        let diff = json!({"summary":"+1","fileCount":1,"additions":1,"deletions":0,"files":[file]});
        round_trip::<TimelineItem>(
            json!({"id":"a","ts":ts,"type":"assistant","markdown":"hi","isFinal":false,
            "diffSummary":diff,"toolDiffs":[file],"backgroundEvents":[{"action":"done"}]}),
        );
        round_trip::<TimelineItem>(
            json!({"id":"b","ts":ts,"type":"user","text":"see","origin":"iphone",
            "attachments":[{"id":"media","kind":"image","name":"photo","mimeType":"image/jpeg","size":5,
                "url":"url","localPath":"photo","width":10,"height":8,"createdAt":ts}]}),
        );
        round_trip::<TimelineItem>(
            json!({"id":"c","ts":ts,"type":"steps","summary":"tool","durationMs":12,
            "items":[{"id":"1","kind":"tool","label":"ls","detail":"ok","status":"running","badge":"1"}]}),
        );
        // Legacy persisted non-protocol step kinds deserialize into the 3 protocol variants
        // and always re-serialize strictly as thinking / tool / tool_result.
        assert_eq!(
            from_value::<StepKind>(json!("thinking")).unwrap(),
            StepKind::Thinking
        );
        assert_eq!(
            from_value::<StepKind>(json!("question")).unwrap(),
            StepKind::Tool
        );
        assert_eq!(
            from_value::<StepKind>(json!("background")).unwrap(),
            StepKind::ToolResult
        );
        assert_eq!(
            from_value::<StepKind>(json!("bg_event")).unwrap(),
            StepKind::ToolResult
        );
        assert_eq!(to_value(StepKind::Thinking).unwrap(), json!("thinking"));
        assert_eq!(to_value(StepKind::Tool).unwrap(), json!("tool"));
        assert_eq!(
            to_value(StepKind::ToolResult).unwrap(),
            json!("tool_result")
        );
        round_trip::<TimelineItem>(
            json!({"id":"d","ts":ts,"type":"live","stepText":"start","toolName":"ls","startedAt":ts}),
        );
        round_trip::<DiffHunk>(json!({"header":"","lines":[]}));
        round_trip::<DiffFile>(
            json!({"path":"a","status":"renamed","additions":0,"deletions":0,"hunks":[]}),
        );
        round_trip::<SlashCommand>(json!({"cmd":"/clear","description":"reset","group":"builtin"}));
    }

    #[test]
    fn device_media_and_optional_timestamps_use_whole_seconds() {
        let ts = "2026-12-17T19:45:00Z";
        round_trip::<DeviceRecord>(
            json!({"deviceId":"d","apnsToken":"a","environment":"sandbox",
            "liveActivityToken":"b","sessionId":"s","barkUrl":"u","relayToken":"r","updatedAt":ts,
            "fieldVersions":{"apnsToken":5,"environment":6,"liveActivityToken":5,"sessionId":5,"barkUrl":6,"relayToken":9},
            "revokedVersion":2,"revokedAt":ts}),
        );
        round_trip::<MediaRecord>(
            json!({"id":"node:m","sessionId":"s","contentType":"image/jpeg","sizeBytes":123,
            "storagePath":"a/b","createdAt":ts}),
        );
        let dt = DateTime::<Utc>::from_timestamp(0, 123_456_789).unwrap();
        let payload = to_value(PendingApproval {
            created_at: dt,
            resolved_at: Some(dt),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(payload["createdAt"], "1970-01-01T00:00:00Z");
        assert_eq!(payload["resolvedAt"], payload["createdAt"]);
    }
}
