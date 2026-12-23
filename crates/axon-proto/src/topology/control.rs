//! Nekox control requests, inspection responses and WebSocket payloads.
use super::{AgentProvider, AgentState, HostSummary, PaneSummary, checked};
use crate::{
    address::{PaneKey, deserialize_id, deserialize_node_name},
    layout::{PaneRect, SplitAxis, SplitTree},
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SplitPaneRequest {
    pub axis: SplitAxis,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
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
    pub window_name: String,
    pub session: String,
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
            json!({"name":"tools","windowName":"first","command":"pwd","cwd":"/tmp"}),
        );
        snapshot::<CreateSessionRequest>(json!({"name":"tools"}));
        snapshot::<CreateWindowRequest>(json!({"name":"next","command":"pwd","cwd":"/tmp"}));
        snapshot::<CreateWindowRequest>(json!({}));
        snapshot::<RenameSessionRequest>(json!({"name":"logs"}));
        snapshot::<PatchPaneRequest>(
            json!({"displayName":"one","windowName":"two","pinned":false}),
        );
        snapshot::<PatchPaneRequest>(json!({"pinned":true}));
        snapshot::<SplitPaneRequest>(json!({"axis":"horizontal","command":"pwd","cwd":"/tmp"}));
        snapshot::<SplitPaneRequest>(json!({"axis":"vertical"}));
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
            json!({"paneKey":"a:p","displayName":"code","pinned":true,"windowName":"first","session":"tools"}),
        );
    }
}
