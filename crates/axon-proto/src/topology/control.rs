//! Nekox control requests, inspection responses and WebSocket payloads.
use super::{AgentProvider, AgentState, HostSummary, PaneSummary, checked};
use crate::{
    address::{PaneKey, deserialize_id, deserialize_node_name},
    layout::{PaneRect, SplitAxis, SplitTree},
    v1::ProviderId,
    v2::DispatchStatus,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateSessionRequest {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateWindowRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RenameSessionRequest {
    pub name: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PatchPaneRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub persisted: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SplitPaneRequest {
    pub axis: SplitAxis,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

/// Moves a split pane to another window on the same node: into `window_id`,
/// beside its active pane, or into a new window. The new window's name defaults
/// to the pane's display name, then to the name of the window it leaves.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MovePaneRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptKind {
    Esc,
    CtrlC,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InterruptRequest {
    pub kind: InterruptKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KillPaneRequest {
    pub kill_tree: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeekResponse {
    pub text: String,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SearchScope {
    #[default]
    All,
    Screen,
    Timeline,
    Meta,
}

/// Declaration order is the priority used when merging host results.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SearchHitKind {
    #[default]
    Meta,
    Screen,
    Timeline,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
    pub kind: SearchHitKind,
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pane_key: Option<PaneKey>,
    /// SiliGo agent session ID, independent of the workspace session name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    pub workspace_session: String,
    pub window_name: String,
    pub display_name: String,
    pub cwd: String,
    pub active: bool,
    /// One-based capture line for screen hits, zero otherwise.
    pub line_number: usize,
    pub snippet: String,
    /// Half-open UTF-8 byte range of the first match within the snippet.
    pub match_start: usize,
    pub match_end: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub before: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub item_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub item_type: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_time"
    )]
    pub timestamp: Option<DateTime<Utc>>,
}

fn serialize_optional_time<S: serde::Serializer>(
    time: &Option<DateTime<Utc>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match time {
        Some(t) => crate::rfc3339_secs::serialize(t, serializer),
        None => serializer.serialize_none(),
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchHostStatus {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    pub online: bool,
    pub truncated: bool,
    pub error: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchResponse {
    pub query: String,
    pub hits: Vec<SearchHit>,
    pub truncated: bool,
    pub hosts: Vec<SearchHostStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryMessage {
    pub role: String,
    pub text: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_time"
    )]
    pub timestamp: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorySession {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    pub provider: ProviderId,
    pub native_session_id: String,
    pub cwd: String,
    pub title: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
    pub resume_command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_pane_key: Option<PaneKey>,
    pub last_messages: Vec<HistoryMessage>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub match_snippet: String,
    /// Half-open UTF-8 byte range in the normalized snippet.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub match_start: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub match_end: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorySessionsResponse {
    pub query: String,
    pub sessions: Vec<HistorySession>,
    pub truncated: bool,
    pub hosts: Vec<SearchHostStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneProcess {
    pub pid: u32,
    pub ppid: u32,
    pub stat: String,
    pub comm: String,
    pub args: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessesResponse {
    pub pane_pid: u32,
    pub pane_tty: String,
    pub processes: Vec<PaneProcess>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostStatusEvent {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    pub online: bool,
    pub snapshot_complete: bool,
    pub rtt_ms: u64,
    pub error: String,
    pub boot_id: String,
}

impl From<&HostSummary> for HostStatusEvent {
    fn from(host: &HostSummary) -> Self {
        Self {
            host_id: host.id.clone(),
            online: host.online,
            snapshot_complete: host.snapshot_complete,
            rtt_ms: host.rtt_ms,
            error: host.error.clone(),
            boot_id: host.boot_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyDeltaEvent {
    #[serde(with = "checked")]
    pub upserted_panes: Vec<PaneSummary>,
    pub removed_pane_keys: Vec<PaneKey>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneStateEvent {
    pub pane_key: PaneKey,
    pub provider: AgentProvider,
    pub state: AgentState,
    pub unread_done: bool,
    pub hook_msg: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneLayoutEvent {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub window_id: String,
    pub split_tree: SplitTree,
    pub pane_rects: Vec<PaneRect>,
    #[serde(deserialize_with = "deserialize_id")]
    pub active_pane_id: String,
    pub window_width: u16,
    pub window_height: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneExitedEvent {
    pub pane_key: PaneKey,
    pub exit_code: Option<i32>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneReadEvent {
    pub pane_key: PaneKey,
    pub unread_done: bool,
    #[serde(with = "crate::rfc3339_secs")]
    pub read_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneMetaEvent {
    pub pane_key: PaneKey,
    pub display_name: String,
    pub pinned: bool,
    #[serde(default)]
    pub persisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
    pub window_name: String,
    pub session: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchEdge {
    #[serde(deserialize_with = "deserialize_id")]
    pub dispatch_id: String,
    #[serde(deserialize_with = "deserialize_node_name")]
    pub sender_node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_pane_key: Option<PaneKey>,
    pub target_pane_key: PaneKey,
    pub headline: String,
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    pub status: DispatchStatus,
    pub watch_closed: bool,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchesResponse {
    pub dispatches: Vec<DispatchEdge>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopPresenceRequest {
    pub client_id: String,
    #[serde(default)]
    pub client: String,
    #[serde(default)]
    pub host_id: String,
    pub active: bool,
    #[serde(default)]
    pub idle_sec: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_sec: Option<u64>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopPresenceStatus {
    pub desktop_active: bool,
    pub active_clients: usize,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_time"
    )]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PersistedAgentState {
    Live,
    PendingRestore,
    RestoreFailed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedAgentRecord {
    pub pane_key: PaneKey,
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    pub session_name: String,
    pub window_id: String,
    pub window_name: String,
    pub window_index: u32,
    pub display_name: String,
    pub pinned: bool,
    pub provider: ProviderId,
    pub native_session_id: String,
    pub cwd: String,
    pub resume_command: String,
    pub state: PersistedAgentState,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub restore_error: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedAgentsResponse {
    pub agents: Vec<PersistedAgentRecord>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestoreAgentsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreFailure {
    pub pane_key: PaneKey,
    pub reason: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreAgentsResponse {
    pub restored: Vec<PaneKey>,
    pub skipped: usize,
    pub failed: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<RestoreFailure>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, from_value, json, to_value};

    fn snapshot<T: serde::de::DeserializeOwned + Serialize>(wire: Value) {
        let decoded = from_value::<T>(wire.clone()).unwrap();
        assert_eq!(to_value(decoded).unwrap(), wire);
    }

    #[test]
    fn rpc_wire() {
        snapshot::<CreateSessionRequest>(
            json!({"name":"tools","windowName":"first","command":"pwd","cwd":"/tmp","parentPaneKey":"a:parent"}),
        );
        snapshot::<CreateSessionRequest>(json!({"name":"tools"}));
        snapshot::<CreateWindowRequest>(
            json!({"name":"next","command":"pwd","cwd":"/tmp","parentPaneKey":"a:parent"}),
        );
        snapshot::<CreateWindowRequest>(json!({}));
        snapshot::<RenameSessionRequest>(json!({"name":"logs"}));
        snapshot::<PatchPaneRequest>(
            json!({"displayName":"one","windowName":"two","pinned":false,"persisted":true}),
        );
        snapshot::<PatchPaneRequest>(json!({"pinned":true}));
        snapshot::<PatchPaneRequest>(json!({"persisted":true}));
        snapshot::<SplitPaneRequest>(
            json!({"axis":"horizontal","command":"pwd","cwd":"/tmp","parentPaneKey":"a:parent"}),
        );
        snapshot::<SplitPaneRequest>(json!({"axis":"vertical"}));
        snapshot::<MovePaneRequest>(json!({}));
        snapshot::<MovePaneRequest>(json!({"windowName":"logs"}));
        snapshot::<MovePaneRequest>(json!({"windowId":"w-2"}));
        snapshot::<InterruptRequest>(json!({"kind":"esc"}));
        snapshot::<InterruptRequest>(json!({"kind":"ctrl_c"}));
        assert!(from_value::<InterruptRequest>(json!({"kind":"ctrlC"})).is_err());
        snapshot::<KillPaneRequest>(json!({"killTree":true}));
        assert!(from_value::<KillPaneRequest>(json!({})).is_err());
        snapshot::<PeekResponse>(json!({"text":"hello\n"}));
        snapshot::<ProcessesResponse>(json!({"panePid":42,"paneTty":"pts/1","processes":[]}));
        snapshot::<ProcessesResponse>(json!({"panePid":42,"paneTty":"pts/1","processes":[
            {"pid":42,"ppid":10,"stat":"S","comm":"sh","args":"sh -i"}
        ]}));
    }

    #[test]
    fn history_wire() {
        let mut session = json!({
            "hostId":"a","provider":"codex","nativeSessionId":"conv-1",
            "cwd":"/tmp","title":"找中文","updatedAt":"2026-01-01T00:00:00Z",
            "resumeCommand":"codex resume conv-1","lastMessages":[
                {"role":"user","text":"找中文","timestamp":"2026-01-01T00:00:00Z"},
                {"role":"assistant","text":"好"}
            ]
        });
        snapshot::<HistorySession>(session.clone());
        session["activePaneKey"] = json!("a:p");
        session["matchSnippet"] = json!("找中文");
        session["matchStart"] = json!(3);
        session["matchEnd"] = json!(9);
        snapshot::<HistorySessionsResponse>(json!({
            "query":"中文","sessions":[session],"truncated":false,
            "hosts":[{"hostId":"a","online":true,"truncated":false,"error":""}]
        }));
        session["hostId"] = json!("bad/host");
        assert!(from_value::<HistorySession>(session).is_err());
    }

    #[test]
    fn search_wire() {
        for scope in ["all", "screen", "timeline", "meta"] {
            snapshot::<SearchScope>(json!(scope));
        }
        snapshot::<SearchHitKind>(json!("meta"));
        let mut screen = json!({
            "kind":"screen","hostId":"a","paneKey":"a:p","workspaceSession":"demo",
            "windowName":"first","displayName":"one","cwd":"/tmp","active":true,
            "lineNumber":2,"snippet":"找中文","matchStart":3,"matchEnd":9,
            "before":["one"],"after":["three"]
        });
        snapshot::<SearchHit>(screen.clone());
        let timeline = json!({
            "kind":"timeline","hostId":"a","sessionId":"s","workspaceSession":"demo",
            "windowName":"first","displayName":"one","cwd":"/tmp","active":false,
            "lineNumber":0,"snippet":"中文","matchStart":0,"matchEnd":6,
            "itemId":"i","itemType":"message","timestamp":"2026-01-01T00:00:00Z"
        });
        snapshot::<SearchResponse>(json!({
            "query":"中文","hits":[screen,timeline],"truncated":true,
            "hosts":[{"hostId":"a","online":true,"truncated":true,"error":""}]
        }));
        let mut hit = from_value::<SearchHit>(timeline.clone()).unwrap();
        hit.timestamp = Some("2026-01-01T01:00:00.999+01:00".parse().unwrap());
        assert_eq!(to_value(hit).unwrap(), timeline);
        screen["hostId"] = json!("bad/host");
        assert!(from_value::<SearchHit>(screen).is_err());
        assert!(
            from_value::<SearchHostStatus>(
                json!({"hostId":"bad/host","online":false,"truncated":false,"error":"offline"})
            )
            .is_err()
        );
    }

    #[test]
    fn websocket_wire() {
        snapshot::<HostStatusEvent>(
            json!({"hostId":"a","online":false,"snapshotComplete":false,"rttMs":30,"error":"offline","bootId":"boot"}),
        );
        snapshot::<TopologyDeltaEvent>(
            json!({"upsertedPanes":[],"removedPaneKeys":["a:p"],"reason":"pane_closed"}),
        );
        snapshot::<PaneStateEvent>(
            json!({"paneKey":"a:p","provider":"opencode","state":"done","unreadDone":true,"hookMsg":"ok","updatedAt":"2026-01-01T00:00:00Z"}),
        );
        snapshot::<PaneLayoutEvent>(json!({
            "hostId":"a","windowId":"w",
            "splitTree":{"root":{"kind":"leaf","paneId":"p"},"focusedPaneId":"p"},
            "paneRects":[],"activePaneId":"p","windowWidth":0,"windowHeight":0
        }));
        snapshot::<PaneExitedEvent>(json!({"paneKey":"a:p","exitCode":null,"reason":"signal"}));
        snapshot::<PaneReadEvent>(
            json!({"paneKey":"a:p","unreadDone":false,"readAt":"2026-01-01T00:00:00Z"}),
        );
        snapshot::<PaneMetaEvent>(
            json!({"paneKey":"a:p","displayName":"code","pinned":true,"persisted":false,"windowName":"first","session":"tools"}),
        );
        snapshot::<PaneMetaEvent>(
            json!({"paneKey":"a:p","displayName":"code","pinned":true,"persisted":false,"parentPaneKey":"a:parent","windowName":"first","session":"tools"}),
        );
        snapshot::<DispatchesResponse>(json!({
            "dispatches":[{
                "dispatchId":"d-1",
                "senderNodeId":"ffl",
                "senderPaneKey":"ffl:p-lead",
                "targetPaneKey":"mini:p-worker",
                "headline":"review",
                "channelId":"ffl/task-1",
                "round":1,
                "status":"delivered",
                "watchClosed":false,
                "createdAt":"2026-01-01T00:00:00Z",
                "updatedAt":"2026-01-01T00:01:00Z"
            }]
        }));
        snapshot::<DesktopPresenceRequest>(json!({
            "clientId":"nekox-macos-1",
            "client":"nekox-macos",
            "hostId":"mini",
            "active":true,
            "idleSec":3,
            "ttlSec":45
        }));
        snapshot::<DesktopPresenceStatus>(json!({
            "desktopActive":true,
            "activeClients":1,
            "expiresAt":"2026-12-24T19:01:00Z"
        }));
        snapshot::<DesktopPresenceStatus>(json!({
            "desktopActive":false,
            "activeClients":0
        }));
        snapshot::<PersistedAgentsResponse>(json!({
            "agents":[{
                "paneKey":"ffl:p-1",
                "hostId":"ffl",
                "sessionName":"work",
                "windowId":"w-1",
                "windowName":"claude",
                "windowIndex":0,
                "displayName":"Lead",
                "pinned":true,
                "provider":"claude",
                "nativeSessionId":"sid-1",
                "cwd":"/tmp",
                "resumeCommand":"CLAUDE_CONFIG_DIR=/tmp/c claude --resume sid-1",
                "state":"restore_failed",
                "restoreError":"exited with code 1 within 15s of restore",
                "updatedAt":"2026-12-25T00:00:00Z"
            }]
        }));
        snapshot::<RestoreAgentsResponse>(json!({
            "restored":["ffl:p-2"],
            "skipped":0,
            "failed":1,
            "failures":[{"paneKey":"ffl:p-1","reason":"spawn failed"}]
        }));
    }
}
