//! Control-plane contracts for headless workers (`<node>:w-<hex>`).
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    address::{ChannelId, PaneKey},
    v1::ProviderId,
};

/// Give exactly one of `profile` and `provider`. The node running the worker
/// resolves both, so a path or a profile name never depends on the caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateWorkerRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    /// One-off account directory, only together with `provider`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_dir: Option<String>,
    pub cwd: String,
    /// A worker serves this document for its whole life.
    pub channel_id: ChannelId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    /// Created, no turn has run yet.
    Starting,
    Running,
    /// No process. The next follow-up resumes the provider session.
    IdleCold,
    /// The last report asked the lead for something.
    WaitingLead,
    /// Reserved for handing the session over to a PTY pane.
    Promoted,
    /// Closed on request. Accepts no further work.
    Stopped,
    /// The last turn ended without a result. A follow-up may retry it.
    Failed,
}

impl WorkerState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::IdleCold => "idle_cold",
            Self::WaitingLead => "waiting_lead",
            Self::Promoted => "promoted",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    pub const fn accepts_work(self) -> bool {
        !matches!(self, Self::Stopped | Self::Promoted)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSummary {
    pub worker_key: PaneKey,
    pub name: String,
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub cwd: String,
    pub channel_id: ChannelId,
    pub state: WorkerState,
    /// Turns accepted but not started yet.
    pub queued: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_pane_key: Option<PaneKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_error: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkersResponse {
    pub workers: Vec<WorkerSummary>,
    /// Online hosts that did not answer, so their workers are not listed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_value, json, to_value};

    #[test]
    fn wire_and_key_shape() {
        let wire = json!({"profile":"cl","cwd":"~/p","channelId":"a/c","parentPaneKey":"a:p-1"});
        let req: CreateWorkerRequest = from_value(wire.clone()).unwrap();
        assert_eq!(to_value(req).unwrap(), wire);
        assert!(
            from_value::<CreateWorkerRequest>(json!({"cwd":"/","channelId":"a/c","env":{}}))
                .is_err()
        );
        for state in [
            WorkerState::Starting,
            WorkerState::Running,
            WorkerState::IdleCold,
            WorkerState::WaitingLead,
            WorkerState::Promoted,
            WorkerState::Stopped,
            WorkerState::Failed,
        ] {
            assert_eq!(to_value(state).unwrap(), state.as_str());
        }

        let key = PaneKey::fresh_worker("a").unwrap();
        assert!(key.is_worker() && key.to_string().starts_with("a:w-"));
        assert_eq!(key.to_string().parse::<PaneKey>().unwrap(), key);
        for other in [
            "a:p-0123456789abcdef",
            "a:w-1",
            "a:w-0123456789ABCDEF",
            "a:w-0123456789abcdef0",
            "a:local:w-0123456789abcdef",
        ] {
            assert!(!other.parse::<PaneKey>().unwrap().is_worker(), "{other}");
        }
    }
}
