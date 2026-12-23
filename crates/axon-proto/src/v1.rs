//! SiliGo v1 wire types shared by the REST and event APIs.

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
pub const ERR_MEDIA_NOT_FOUND: &str = "media_not_found";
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

/// SiliGo MachineNode retains the legacy hub fields even on peer-only clusters.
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

/// SiliGo BarePane describes a shell that can launch an agent.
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
            },
            json!({"ok": true, "version": "1.2.3", "protocolVersion": 1, "latestSeq": 0}),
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
            },
            json!({"id": "q1", "text": "test", "createdAt": "1970-01-01T00:00:00Z"}),
        );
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
}
