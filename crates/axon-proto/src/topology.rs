//! Nekox topology snapshot for GET /v1/topology.
mod control;
pub use control::*;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    address::{
        AddressError, InstanceId, PaneKey, deserialize_id, deserialize_node_name, validate_id,
        validate_node_name,
    },
    layout::{LayoutError, PaneRect, SplitTree},
    v2::VectorCursor,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PaneBackend {
    Native,
    Local,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentProvider {
    Agy,
    Claude,
    Codex,
    Pi,
    #[serde(rename = "opencode")]
    OpenCode,
    Shell,
}

impl AgentProvider {
    /// The compact provider identifier used on the wire.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Pi => "pi",
            Self::OpenCode => "opencode",
            Self::Shell => "shell",
        }
    }

    /// Compact Nekox display label. Never use this for wire identifiers.
    pub const fn short(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Claude => "cld",
            Self::Codex => "cdx",
            Self::Pi => "pi",
            Self::OpenCode => "oc",
            Self::Shell => "sh",
        }
    }

    pub const fn is_agent(self) -> bool {
        !matches!(self, Self::Shell)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentState {
    Waiting,
    Running,
    Done,
    Idle,
}

impl AgentState {
    /// Lower values take priority when summarizing a group of panes.
    pub const fn priority(self) -> u8 {
        match self {
            Self::Waiting => 0,
            Self::Running => 1,
            Self::Done => 2,
            Self::Idle => 3,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostSummary {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub id: String,
    pub label: String,
    pub os: String,
    pub online: bool,
    /// Only a complete snapshot can establish absence of a pane.
    pub snapshot_complete: bool,
    pub snapshot_rev: u64,
    pub log_epoch: u64,
    pub latest_seq: i64,
    pub rtt_ms: u64,
    pub error: String,
    pub boot_id: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSummary {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub session_id: String,
    pub name: String,
    pub window_count: u32,
}

/// Includes the initial layout so clients can render before the first pane.layout event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowSummary {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub host_id: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub session_id: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub window_id: String,
    pub window_index: u32,
    pub window_name: String,
    pub split_tree: SplitTree,
    pub pane_rects: Vec<PaneRect>,
    #[serde(deserialize_with = "deserialize_id")]
    pub active_pane_id: String,
    pub window_width: u16,
    pub window_height: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneSummary {
    pub key: PaneKey,
    pub backend: PaneBackend,
    #[serde(deserialize_with = "deserialize_id")]
    pub pane_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<InstanceId>,
    pub session: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub window_id: String,
    pub window_index: u32,
    pub window_name: String,
    pub pane_index: u32,
    pub window_pane_count: u32,
    pub pane_pid: u32,
    pub pane_tty: String,
    pub fg_command: String,
    /// The command the user typed to start the agent, e.g. a shell alias. Empty when unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub launch_command: String,
    /// When the agent was started, or the shell while there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    pub cwd: String,
    pub title: String,
    pub provider: AgentProvider,
    pub state: AgentState,
    pub unread_done: bool,
    pub done_rev: u64,
    pub read_through: u64,
    pub hook_msg: String,
    pub display_name: String,
    pub dir_name: String,
    pub summary: String,
    pub ctx_pct: i32,
    pub model_id: String,
    pub model_label: String,
    pub quota_text: String,
    pub quota_pct: i32,
    pub pinned: bool,
    #[serde(default)]
    pub persisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
    pub attached: bool,
    /// The process of its agent was ended to free memory, or is just being started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep: Option<PaneSleep>,
    /// Typed while its agent woke up, and nobody knows whether that has arrived. The
    /// user has not seen it yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsent: Option<UnsentText>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneSleep {
    /// `ending`, `asleep`, `waking` or `failed`.
    pub state: String,
    /// Why it did not wake up.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// If that is because it would come back in another environment. The user can want it
    /// all the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<EnvChange>,
    /// The size of the screen that `peek` gives.
    pub cols: u16,
    pub rows: u16,
    pub since: DateTime<Utc>,
}

/// In what the environment of an agent differs from the one that it had.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvChange {
    /// The variables. None: nobody knows, as it could not be read.
    pub names: Vec<String>,
    /// Stands for just this change. Whoever has shown it to the user, and wakes the agent
    /// because the user wants that, names it.
    pub code: String,
}

/// What the user has typed for an agent that woke up, and that may not have arrived.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnsentText {
    pub text: String,
    /// Whoever has shown it names this, so that nothing newer is taken for seen.
    pub at: DateTime<Utc>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TopologyError {
    #[error(transparent)]
    Address(#[from] AddressError),
    #[error(transparent)]
    Layout(#[from] LayoutError),
    #[error("activePaneId disagrees with the layout focus")]
    FocusMismatch,
    #[error("paneRects disagree with the layout and available cells")]
    RectMismatch,
    #[error("pane key disagrees with backend or paneId")]
    PaneKeyMismatch,
    #[error("unreadDone disagrees with doneRev and readThrough")]
    ReadStateMismatch,
}

impl WindowSummary {
    /// Check standalone layout events as well as full snapshots. A headless or
    /// temporarily undersized window retains its tree but has no rectangles.
    pub fn validate(&self) -> Result<(), TopologyError> {
        validate_node_name(&self.host_id)?;
        validate_id(&self.session_id)?;
        validate_id(&self.window_id)?;
        if self.active_pane_id != self.split_tree.focused_pane_id {
            return Err(TopologyError::FocusMismatch);
        }
        // compute_rects always validates the tree before inspecting dimensions.
        match self
            .split_tree
            .compute_rects(self.window_width, self.window_height)
        {
            Ok(rects) => {
                if rects != self.pane_rects {
                    return Err(TopologyError::RectMismatch);
                }
                for rect in rects {
                    validate_id(&rect.pane_id)?;
                }
            }
            Err(LayoutError::EmptyPane) => {
                if !self.pane_rects.is_empty() {
                    return Err(TopologyError::RectMismatch);
                }
                for id in self.split_tree.pane_ids() {
                    validate_id(&id)?;
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
}

impl PaneSummary {
    /// Use on individual topology deltas before applying or forwarding them.
    pub fn validate(&self) -> Result<(), TopologyError> {
        validate_id(&self.window_id)?;
        if self.key.pane_id() != self.pane_id || self.key.backend() != self.backend {
            return Err(TopologyError::PaneKeyMismatch);
        }
        if self.unread_done != (self.done_rev > self.read_through) {
            return Err(TopologyError::ReadStateMismatch);
        }
        Ok(())
    }
}

// Validate redundant snapshot fields on both input and output. The routing
// key, read revisions and split tree remain authoritative.
mod checked {
    use super::*;
    use serde::{Deserializer, Serializer};

    pub(super) trait Check {
        fn check(&self) -> Result<(), TopologyError>;
    }

    impl Check for VectorCursor {
        fn check(&self) -> Result<(), TopologyError> {
            for node in self.keys() {
                validate_node_name(node)?;
            }
            Ok(())
        }
    }

    impl Check for Vec<WindowSummary> {
        fn check(&self) -> Result<(), TopologyError> {
            self.iter().try_for_each(WindowSummary::validate)
        }
    }

    impl Check for Vec<PaneSummary> {
        fn check(&self) -> Result<(), TopologyError> {
            self.iter().try_for_each(PaneSummary::validate)
        }
    }

    pub(super) fn serialize<T: Check + Serialize, S: Serializer>(
        value: &T,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        value.check().map_err(serde::ser::Error::custom)?;
        value.serialize(s)
    }

    pub(super) fn deserialize<'de, T: Check + Deserialize<'de>, D: Deserializer<'de>>(
        de: D,
    ) -> Result<T, D::Error> {
        let value = T::deserialize(de)?;
        value.check().map_err(serde::de::Error::custom)?;
        Ok(value)
    }
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyResponse {
    /// Gateway projection retained for legacy readers.
    pub latest_seq: i64,
    #[serde(with = "checked")]
    pub cursors: VectorCursor,
    pub hosts: Vec<HostSummary>,
    pub sessions: Vec<SessionSummary>,
    #[serde(with = "checked")]
    pub windows: Vec<WindowSummary>,
    #[serde(with = "checked")]
    pub panes: Vec<PaneSummary>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    #[test]
    fn provider_ids_and_state_priority() {
        for (provider, id, short) in [
            (AgentProvider::Agy, "agy", "agy"),
            (AgentProvider::Claude, "claude", "cld"),
            (AgentProvider::Codex, "codex", "cdx"),
            (AgentProvider::Pi, "pi", "pi"),
            (AgentProvider::OpenCode, "opencode", "oc"),
            (AgentProvider::Shell, "shell", "sh"),
        ] {
            assert_eq!(provider.short(), short);
            assert_eq!(provider.as_str(), id);
            assert_eq!(provider.is_agent(), id != "shell");
            assert_eq!(to_value(provider).unwrap(), id);
        }
        for (state, id, priority) in [
            (AgentState::Waiting, "waiting", 0),
            (AgentState::Running, "running", 1),
            (AgentState::Done, "done", 2),
            (AgentState::Idle, "idle", 3),
        ] {
            assert_eq!(to_value(state).unwrap(), id);
            assert_eq!(state.priority(), priority);
        }
        assert_eq!(to_value(PaneBackend::Local).unwrap(), "local");
        assert_eq!(to_value(PaneBackend::Native).unwrap(), "native");
    }

    #[test]
    fn empty_topology_keeps_all_collections() {
        assert_eq!(
            to_value(TopologyResponse::default()).unwrap(),
            json!({
                "latestSeq": 0, "cursors": {}, "hosts": [], "sessions": [], "windows": [], "panes": []
            })
        );
    }

    fn sample_snapshot() -> serde_json::Value {
        json!({
            "latestSeq": 12,
            "cursors": {"node":{"logEpoch":1,"seq":100},"edge":{"logEpoch":4,"seq":8}},
            "hosts": [{
                "id": "node", "label": "Worker", "os": "linux", "online": true,
                "snapshotComplete":true, "snapshotRev":5, "logEpoch":1, "latestSeq":100,
                "rttMs": 2, "error": "", "bootId": "boot", "updatedAt": "2026-01-01T00:00:00Z"
            }, {
                "id":"edge", "label":"Second", "os":"linux", "online":true,
                "snapshotComplete":false, "snapshotRev":2, "logEpoch":4, "latestSeq":8,
                "rttMs":3, "error":"incomplete", "bootId":"b2", "updatedAt":"2026-01-01T00:00:00Z"
            }],
            "sessions": [{
                "hostId": "node", "sessionId": "s1", "name": "work", "windowCount": 1
            }],
            "windows": [{
                "hostId": "node", "sessionId": "s1", "windowId": "w1",
                "windowIndex": 0, "windowName": "code",
                "splitTree": {"root": {"kind": "leaf", "paneId": "p1"}, "focusedPaneId": "p1"},
                "paneRects": [{"paneId":"p1","x":0,"y":0,"width":80,"height":24}], "activePaneId": "p1", "windowWidth": 80, "windowHeight": 24
            }],
            "panes": [{
                "key": "node:p1", "instanceId":"i1", "backend": "native", "paneId": "p1", "session": "work",
                "windowId": "w1", "windowIndex": 0, "windowName": "code",
                "paneIndex": 0, "windowPaneCount": 1, "panePid": 42, "paneTty": "pts/1",
                "fgCommand": "opencode", "cwd": "work", "title": "Editor",
                "provider": "opencode", "state": "done", "unreadDone": true, "doneRev":8, "readThrough":7,
                "hookMsg": "", "displayName": "", "dirName": "work",
                "summary": "", "ctxPct": 10, "modelId": "model", "modelLabel": "Model",
                "quotaText": "", "quotaPct": 50, "pinned": false, "persisted": false, "attached": true
            }]
        })
    }

    #[test]
    fn headless_and_undersized_windows_degrade_only_to_empty_rects() {
        use crate::layout::SplitAxis;
        let mut topology: TopologyResponse = from_value(sample_snapshot()).unwrap();
        let mut window = topology.windows[0].clone();
        window.window_id = "w2".into();
        window.window_index = 1;
        window.split_tree = SplitTree::new("a".to_owned());
        assert!(
            window
                .split_tree
                .split("a", "b".into(), SplitAxis::Horizontal, 0.15)
        );
        window.active_pane_id = "b".into();
        for (width, height) in [(0, 24), (80, 0), (0, 0), (1, 24)] {
            window.window_width = width;
            window.window_height = height;
            window.pane_rects = topology.windows[0].pane_rects.clone();
            assert_eq!(window.validate(), Err(TopologyError::RectMismatch));
            window.pane_rects.clear();
            window.validate().unwrap();
            topology.windows.push(window.clone());
            let encoded = to_value(&topology).unwrap();
            assert_eq!(encoded["windows"][1]["paneRects"], json!([]));
            assert_eq!(from_value::<TopologyResponse>(encoded).unwrap(), topology);
            topology.windows.pop();
        }
        window.window_width = 3;
        assert_eq!(window.validate(), Err(TopologyError::RectMismatch));
        window.pane_rects = window.split_tree.compute_rects(3, 24).unwrap();
        window.validate().unwrap();
        window.window_width = 0;
        window.pane_rects.clear();
        window.active_pane_id = "a".into();
        assert_eq!(window.validate(), Err(TopologyError::FocusMismatch));
        window.active_pane_id = "b".into();
        assert!(
            window
                .split_tree
                .split("a", "../bad".into(), SplitAxis::Vertical, 0.5)
        );
        assert!(window.split_tree.focus("b"));
        assert_eq!(
            window.validate(),
            Err(TopologyError::Address(AddressError::InvalidId))
        );
        window.split_tree.focused_pane_id = "gone".into();
        window.active_pane_id = "gone".into();
        assert_eq!(
            window.validate(),
            Err(TopologyError::Layout(LayoutError::MissingFocusedPane))
        );
    }

    #[test]
    fn standalone_panes_reject_conflicting_identity_and_read_state() {
        let mut pane: PaneSummary = from_value(sample_snapshot()["panes"][0].clone()).unwrap();
        pane.validate().unwrap();
        pane.backend = PaneBackend::Local;
        assert_eq!(pane.validate(), Err(TopologyError::PaneKeyMismatch));
        pane.backend = PaneBackend::Native;
        pane.read_through = pane.done_rev;
        assert_eq!(pane.validate(), Err(TopologyError::ReadStateMismatch));
    }

    #[test]
    fn host_timestamp_uses_whole_seconds() {
        let mut host = sample_snapshot()["hosts"][0].clone();
        host["updatedAt"] = json!("2026-01-01T00:00:00.123456789Z");
        let decoded: HostSummary = from_value(host).unwrap();
        assert_eq!(decoded.updated_at.timestamp_subsec_nanos(), 123_456_789);
        assert_eq!(
            to_value(decoded).unwrap()["updatedAt"],
            "2026-01-01T00:00:00Z"
        );
    }

    #[test]
    fn topology_snapshot() {
        let snapshot = sample_snapshot();
        let topology: TopologyResponse = from_value(snapshot.clone()).unwrap();
        assert_eq!(topology.cursors["edge"].seq, 8);
        assert_eq!(topology.cursors["node"].seq, 100);
        assert!(topology.hosts[1].online && !topology.hosts[1].snapshot_complete);
        let window = &topology.windows[0];
        assert_eq!(window.active_pane_id, window.split_tree.focused_pane_id);
        assert_eq!(
            window.pane_rects,
            window
                .split_tree
                .compute_rects(window.window_width, window.window_height)
                .unwrap()
        );
        let pane = &topology.panes[0];
        assert_eq!(pane.unread_done, pane.done_rev > pane.read_through);
        assert_eq!(to_value(&topology).unwrap(), snapshot);

        for (path, value) in [
            ("/windows/0/activePaneId", json!("p2")),
            ("/windows/0/paneRects", json!([])),
            ("/panes/0/backend", json!("local")),
            ("/panes/0/paneId", json!("p2")),
            ("/panes/0/readThrough", json!(8)),
            ("/cursors", json!({"native":{"logEpoch":1,"seq":4}})),
        ] {
            let mut invalid = snapshot.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            assert!(from_value::<TopologyResponse>(invalid).is_err(), "{path}");
        }
        let mut invalid = topology;
        invalid.panes[0].backend = PaneBackend::Local;
        assert!(to_value(invalid).is_err());
        let mut local = snapshot["panes"][0].clone();
        local["key"] = json!("local:p1");
        assert!(from_value::<PaneSummary>(local.clone()).is_err());
        local["key"] = json!("node:local:p1");
        local["backend"] = json!("local");
        local.as_object_mut().unwrap().remove("instanceId");
        assert_eq!(
            to_value(from_value::<PaneSummary>(local.clone()).unwrap()).unwrap(),
            local
        );
        local["parentPaneKey"] = json!("node:parent");
        assert_eq!(
            to_value(from_value::<PaneSummary>(local.clone()).unwrap()).unwrap(),
            local
        );
    }
}
