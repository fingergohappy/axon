//! Dispatch, channel, mesh health and local adapter wire contracts.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    address::{
        ChannelId, InstanceId, PaneKey, deserialize_id, deserialize_node_name, validate_id,
        validate_node_name,
    },
    topology::{AgentProvider, AgentState},
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchDeliveryMode {
    #[default]
    Safe,
    Auto,
    Queue,
    CutIn,
    Interrupt,
}

/// A missing or stale observation must never be interpreted as Idle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum GateState {
    Idle,
    Running,
    Waiting,
    Done,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GateObservation {
    pub instance_id: InstanceId,
    /// A process-only observation may precede provider run identification.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub state: GateState,
    pub source: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PaneLifecycleState {
    Creating,
    Live,
    Closing,
    Exited,
}

/// Baseline shim protocol version (single-line paste).
pub const SHIM_PROTOCOL_VERSION: u16 = 1;
/// Highest shim protocol version supported by this build.
pub const SHIM_PROTOCOL_MAX_VERSION: u16 = 3;
/// Protocol version introducing multiline (`\n`/`\t`) bracketed paste support.
pub const SHIM_PROTOCOL_MULTILINE_PASTE: u16 = 2;
/// Protocol version in which a shim tells of its terminal without its processes.
pub const SHIM_PROTOCOL_TERMINAL: u16 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShimHandshake {
    pub min_protocol_version: u16,
    pub max_protocol_version: u16,
    pub boot_id: String,
    pub pane_id: String,
    pub instance_id: InstanceId,
    pub child_pid: u32,
    /// Platform process start stamp, compared only within the same boot.
    pub child_start_time: u64,
    pub output_offset: u64,
    pub control_gen: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HandshakeError {
    #[error("expected a nonzero minimum shim version no greater than the maximum")]
    InvalidVersionRange,
    #[error(transparent)]
    Address(#[from] crate::address::AddressError),
}

impl ShimHandshake {
    pub fn validate(&self) -> Result<(), HandshakeError> {
        if self.min_protocol_version == 0 || self.min_protocol_version > self.max_protocol_version {
            return Err(HandshakeError::InvalidVersionRange);
        }
        validate_id(&self.pane_id)?;
        Ok(())
    }
}

// Derive the wire mapping privately so both directions go through validate().
#[derive(Serialize, Deserialize)]
#[serde(remote = "ShimHandshake", rename_all = "camelCase")]
struct WireHandshake {
    min_protocol_version: u16,
    max_protocol_version: u16,
    boot_id: String,
    pane_id: String,
    instance_id: InstanceId,
    child_pid: u32,
    child_start_time: u64,
    output_offset: u64,
    control_gen: u64,
}

impl Serialize for ShimHandshake {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        WireHandshake::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for ShimHandshake {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let hello = WireHandshake::deserialize(de)?;
        hello.validate().map_err(serde::de::Error::custom)?;
        Ok(hello)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShimExitRecord {
    #[serde(deserialize_with = "deserialize_id")]
    pub pane_id: String,
    pub instance_id: InstanceId,
    /// No numeric exit code when terminated by a signal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub exit_reason: String,
    pub final_offset: u64,
    #[serde(with = "crate::rfc3339_secs")]
    pub exited_at: DateTime<Utc>,
}

/// The epoch belongs to the owner's event log, independently of OS boot ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostCursor {
    pub log_epoch: u64,
    pub seq: i64,
}

pub type VectorCursor = BTreeMap<String, HostCursor>;

/// A local document may be registered by the owner before forwarding a
/// channel ID to the peer. A path is meaningful only on its owning node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchRequest {
    /// Allocate before the first send and preserve across transport retries.
    #[serde(deserialize_with = "deserialize_id", serialize_with = "serialize_id")]
    pub dispatch_id: String,
    pub target: PaneKey,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<ChannelId>,
    /// Local submission only. Peer forwarding requires channel_id alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc_path: Option<String>,
    pub headline: String,
    #[serde(default)]
    pub delivery_mode: DispatchDeliveryMode,
    #[serde(default = "default_stall_timeout")]
    pub stall_timeout_sec: u64,
    /// Omit for no overall deadline. Zero is invalid.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_timeout_sec: Option<u64>,
    #[serde(default = "default_idle_grace")]
    pub idle_grace_sec: u64,
    #[serde(
        deserialize_with = "deserialize_node_name",
        serialize_with = "serialize_node"
    )]
    pub sender_node_id: String,
    /// Absent for callers running outside a managed pane.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender_pane_key: Option<PaneKey>,
}

fn serialize_id<S: serde::Serializer>(id: &str, serializer: S) -> Result<S::Ok, S::Error> {
    validate_id(id).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(id)
}

fn serialize_node<S: serde::Serializer>(id: &str, serializer: S) -> Result<S::Ok, S::Error> {
    validate_node_name(id).map_err(serde::ser::Error::custom)?;
    serializer.serialize_str(id)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DispatchError {
    #[error(transparent)]
    Address(#[from] crate::address::AddressError),
    #[error("provide exactly one channelId or nonempty local docPath")]
    InvalidDocument,
    #[error("peer dispatch requires channelId and forbids docPath")]
    PeerRequiresChannel,
    #[error("senderPaneKey must belong to senderNodeId")]
    SenderMismatch,
    #[error("maxTimeoutSec must be positive when supplied")]
    ZeroMaxTimeout,
    #[error("channelId must belong to ownerNodeId")]
    ChannelOwnerMismatch,
}

impl DispatchRequest {
    /// Check before local handling. Filesystem authorization belongs to the owner.
    pub fn validate(&self) -> Result<(), DispatchError> {
        validate_id(&self.dispatch_id)?;
        validate_node_name(&self.sender_node_id)?;
        if self
            .sender_pane_key
            .as_ref()
            .is_some_and(|key| key.node_id() != self.sender_node_id)
        {
            return Err(DispatchError::SenderMismatch);
        }
        if self.max_timeout_sec == Some(0) {
            return Err(DispatchError::ZeroMaxTimeout);
        }
        match (&self.channel_id, &self.doc_path) {
            (Some(_), None) => Ok(()),
            (None, Some(path)) if !path.trim().is_empty() => Ok(()),
            _ => Err(DispatchError::InvalidDocument),
        }
    }

    /// Check at both ends of the peer RPC, before sending or interpreting a path.
    pub fn validate_for_peer(&self) -> Result<(), DispatchError> {
        if self.doc_path.is_some() || self.channel_id.is_none() {
            return Err(DispatchError::PeerRequiresChannel);
        }
        self.validate()
    }
}

fn default_stall_timeout() -> u64 {
    300
}

fn default_idle_grace() -> u64 {
    30
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchStatus {
    Delivered,
    Queued,
    BlockedWaiting,
    PaneNotFound,
    PeerOffline,
    RejectedSelf,
    /// The reply is durably queued until its owner acknowledges it.
    PendingOwner,
    /// A write may have reached the PTY. Reconcile before any retry.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchReceipt {
    #[serde(deserialize_with = "deserialize_id")]
    pub dispatch_id: String,
    pub status: DispatchStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_instance_id: Option<InstanceId>,
    /// No live state is available for an offline peer or a missing pane.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_gate: Option<GateState>,
    /// How often the target was woken while this waited for it, each time with another
    /// launch. Of two answers the one with more of them is the later one.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub moves: u32,
}

fn is_zero(count: &u32) -> bool {
    *count == 0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WatchdogAlertKind {
    ProcessExited,
    BackToShell,
    IdleWithoutReport,
    WaitingTimeout,
    Stalled,
    MaxTimeout,
    PeerOffline,
    BootIdChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchdogAlert {
    #[serde(deserialize_with = "deserialize_id")]
    pub dispatch_id: String,
    pub pane_key: PaneKey,
    pub kind: WatchdogAlertKind,
    pub tail_lines: Vec<String>,
    #[serde(with = "crate::rfc3339_secs")]
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WatchdogPushEvent {
    pub alert: WatchdogAlert,
    pub instance_id: InstanceId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    /// Monotonic per instance to discard stale observations on reconnect.
    pub seq: u64,
}

/// Local owner metadata. Peer requests use only the two ChannelId segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelMeta {
    pub channel_id: ChannelId,
    #[serde(deserialize_with = "deserialize_node_name")]
    pub owner_node_id: String,
    pub doc_path: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub created_at: DateTime<Utc>,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
}

impl ChannelMeta {
    pub fn validate(&self) -> Result<(), DispatchError> {
        if self.channel_id.owner_node_id() != self.owner_node_id {
            return Err(DispatchError::ChannelOwnerMismatch);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelAppendKind {
    Report,
    FollowUp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelAppendRequest {
    #[serde(
        default,
        deserialize_with = "optional_dispatch_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub dispatch_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub round: Option<u32>,
    #[serde(deserialize_with = "deserialize_id", serialize_with = "serialize_id")]
    pub section_id: String,
    pub kind: ChannelAppendKind,
    pub heading: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_line: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerHealth {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub node_id: String,
    pub online: bool,
    pub rtt_ms: u64,
    pub boot_id: String,
    pub version: String,
    #[serde(with = "crate::rfc3339_secs")]
    pub updated_at: DateTime<Utc>,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdapterCapabilities {
    pub can_input: bool,
    pub can_peek: bool,
    pub can_resize: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdapterRegisterRequest {
    #[serde(deserialize_with = "deserialize_id")]
    pub adapter_id: String,
    pub lease_gen: u64,
    pub surfaces: Vec<AdapterSurface>,
    /// What the adapter does when it is asked to, such as "desktop".
    #[serde(
        default,
        deserialize_with = "deserialize_capabilities",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub capabilities: Vec<String>,
}

/// The capabilities that this daemon can pass calls to. `/v1/health` lists
/// them, as an older daemon refuses a registration that names any.
pub const ADAPTER_CAPABILITIES: &[&str] = &["desktop"];

fn deserialize_capabilities<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Vec<String>, D::Error> {
    let all = Vec::<String>::deserialize(de)?;
    if all.len() > 16 {
        return Err(serde::de::Error::custom("too many capabilities"));
    }
    for id in &all {
        validate_id(id).map_err(serde::de::Error::custom)?;
    }
    Ok(all)
}

/// Who asks for an action. Only the node of the caller can tell.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvokeCaller {
    #[serde(deserialize_with = "deserialize_node_name")]
    pub node: String,
    pub pane_key: PaneKey,
    pub name: String,
    pub provider: AgentProvider,
}

pub const MIN_INVOKE_TIMEOUT_MS: u64 = 1_000;
/// The user may have to allow the action first.
pub const DEFAULT_INVOKE_TIMEOUT_MS: u64 = 90_000;
pub const MAX_INVOKE_TIMEOUT_MS: u64 = 300_000;

/// One call of an adapter. Without `Debug`, as `params` must not get into a log.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Invoke {
    #[serde(deserialize_with = "deserialize_id")]
    pub id: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub capability: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub action: String,
    pub params: serde_json::Map<String, serde_json::Value>,
    pub caller: InvokeCaller,
    pub timeout_ms: u64,
}

/// What a process asks its own daemon for. The daemon finds out who it is.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InvokeRequest {
    /// The node of the adapter, or none for this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(deserialize_with = "deserialize_id")]
    pub capability: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub action: String,
    #[serde(default)]
    pub params: serde_json::Map<String, serde_json::Value>,
    #[serde(default = "default_invoke_timeout")]
    pub timeout_ms: u64,
}

fn default_invoke_timeout() -> u64 {
    DEFAULT_INVOKE_TIMEOUT_MS
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvokeError {
    pub code: String,
    #[serde(default)]
    pub message: String,
}

/// `{"value": ...}` or `{"error": {"code": ..., "message": ...}}`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InvokeOutcome {
    Value(serde_json::Value),
    Error(InvokeError),
}

/// What an adapter answers to an `Invoke`.
#[derive(Clone, PartialEq, Deserialize)]
pub struct InvokeResult {
    pub id: String,
    #[serde(default)]
    pub value: serde_json::Value,
    #[serde(default)]
    pub error: Option<InvokeError>,
}

/// Messages to an adapter, apart from the acknowledgement of a registration.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ToAdapter<'a> {
    Invoke(&'a Invoke),
    Cancel { id: &'a str },
}

/// The one message of an adapter that is not a registration.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FromAdapter {
    pub result: InvokeResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdapterSurface {
    /// The bare ID, without the local: backend prefix.
    #[serde(deserialize_with = "deserialize_id")]
    pub surface_id: String,
    pub capabilities: AdapterCapabilities,
    pub title: String,
    pub cwd: String,
    pub provider: AgentProvider,
    pub state: AgentState,
}

fn optional_dispatch_id<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<String>, D::Error> {
    let id = Option::<String>::deserialize(de)?;
    if let Some(value) = &id {
        validate_id(value).map_err(serde::de::Error::custom)?;
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, from_value, json, to_value};

    fn round_trip<T: serde::de::DeserializeOwned + Serialize>(snapshot: Value) {
        let decoded = from_value::<T>(snapshot.clone()).unwrap();
        assert_eq!(to_value(decoded).unwrap(), snapshot);
    }

    #[test]
    fn dispatch_targets_and_watchdog_defaults() {
        let mut minimal = json!({
            "dispatchId":"d1", "target":"edge:p1", "channelId":"origin/task", "headline":"check",
            "senderNodeId":"origin"
        });
        let request: DispatchRequest = from_value(minimal.clone()).unwrap();
        assert_eq!(request.delivery_mode, DispatchDeliveryMode::Safe);
        assert_eq!(request.validate_for_peer(), Ok(()));
        use DispatchDeliveryMode::*;
        assert_eq!(
            json!([Safe, Auto, Queue, CutIn, Interrupt]),
            json!(["safe", "auto", "queue", "cut_in", "interrupt"])
        );
        minimal["deliveryMode"] = json!("safe");
        minimal["stallTimeoutSec"] = json!(300);
        minimal["idleGraceSec"] = json!(30);
        assert_eq!(to_value(&request).unwrap(), minimal);
        minimal["target"] = json!("edge:%12");
        assert!(from_value::<DispatchRequest>(minimal).is_err());

        round_trip::<DispatchRequest>(json!({
            "dispatchId":"d2", "round":2, "target":"edge:local:tab", "docPath":"docs/axon-channel/task.md",
            "headline":"check", "deliveryMode":"cut_in", "stallTimeoutSec":20,
            "maxTimeoutSec":60, "idleGraceSec":3, "senderNodeId":"origin",
            "senderPaneKey":"origin:p2"
        }));
    }

    #[test]
    fn dispatch_rejects_ambiguous_routes_and_local_paths_on_peer_hops() {
        let base = json!({"dispatchId":"d1", "target":"edge:p1", "channelId":"origin/task",
            "headline":"check", "senderNodeId":"origin"});
        let mut missing = base.clone();
        missing.as_object_mut().unwrap().remove("dispatchId");
        assert!(from_value::<DispatchRequest>(missing).is_err());
        for (field, value) in [
            ("dispatchId", ""),
            ("dispatchId", "  "),
            ("target", "p1"),
            ("senderPaneKey", "local:p2"),
            ("senderNodeId", "native"),
            ("senderNodeId", "local"),
            ("senderNodeId", "Origin"),
            ("channelId", "origin/../task"),
        ] {
            let mut bad = base.clone();
            bad[field] = json!(value);
            assert!(
                from_value::<DispatchRequest>(bad).is_err(),
                "{field}={value}"
            );
        }
        let mut request = from_value::<DispatchRequest>(base).unwrap();
        request.doc_path = Some("docs/axon-channel/test.md".into());
        assert_eq!(request.validate(), Err(DispatchError::InvalidDocument));
        assert_eq!(
            request.validate_for_peer(),
            Err(DispatchError::PeerRequiresChannel)
        );
        request.channel_id = None;
        assert!(request.validate().is_ok());
        assert_eq!(
            request.validate_for_peer(),
            Err(DispatchError::PeerRequiresChannel)
        );
        request.doc_path = None;
        assert_eq!(request.validate(), Err(DispatchError::InvalidDocument));
        request.dispatch_id.clear();
        assert!(to_value(request).is_err());
    }

    #[test]
    fn dispatch_checks_sender_and_total_timeout() {
        let mut request: DispatchRequest = from_value(json!({
            "dispatchId":"d1", "target":"edge:p1", "channelId":"origin/task",
            "headline":"check", "senderNodeId":"origin", "senderPaneKey":"edge:local:p2"
        }))
        .unwrap();
        assert_eq!(request.validate(), Err(DispatchError::SenderMismatch));
        assert_eq!(
            request.validate_for_peer(),
            Err(DispatchError::SenderMismatch)
        );
        request.sender_pane_key = Some("origin:local:p2".parse().unwrap());
        assert_eq!(request.validate_for_peer(), Ok(()));
        request.max_timeout_sec = Some(0);
        assert_eq!(request.validate(), Err(DispatchError::ZeroMaxTimeout));
        request.max_timeout_sec = Some(1);
        assert_eq!(request.validate(), Ok(()));
    }

    #[test]
    fn delivery_status_literals_and_snapshot() {
        use DispatchStatus::*;
        assert_eq!(
            json!([
                Delivered,
                Queued,
                BlockedWaiting,
                PaneNotFound,
                PeerOffline,
                RejectedSelf,
                PendingOwner,
                Unknown
            ]),
            json!([
                "delivered",
                "queued",
                "blocked_waiting",
                "pane_not_found",
                "peer_offline",
                "rejected_self",
                "pending_owner",
                "unknown"
            ])
        );
        round_trip::<DispatchReceipt>(json!({
            "dispatchId":"d1", "status":"blocked_waiting", "targetInstanceId":"i1","targetGate":"waiting"
        }));
        round_trip::<DispatchReceipt>(json!({"dispatchId":"d2","status":"peer_offline"}));
    }

    #[test]
    fn gate_and_lifecycle_preserve_unknown_and_instance_identity() {
        use GateState::*;
        assert_eq!(
            json!([Idle, Running, Waiting, Done, Unknown]),
            json!(["idle", "running", "waiting", "done", "unknown"])
        );
        assert!(from_value::<AgentState>(json!("unknown")).is_err());
        round_trip::<GateObservation>(json!({
            "instanceId":"i1","runId":"r1","state":"waiting","source":"hook","observedAt":"2026-01-01T00:00:00Z"
        }));
        round_trip::<GateObservation>(json!({
            "instanceId":"i2","state":"unknown","source":"process","observedAt":"2026-01-01T00:00:01Z"
        }));
        use PaneLifecycleState::*;
        assert_eq!(
            json!([Creating, Live, Closing, Exited]),
            json!(["creating", "live", "closing", "exited"])
        );
    }

    #[test]
    fn shim_handshake_and_exit_watermark() {
        let mut hello = json!({
            "minProtocolVersion":1,"maxProtocolVersion":2,
            "bootId":"boot","paneId":"p1","instanceId":"i1",
            "childPid":123,"childStartTime":456,"outputOffset":4294967296_u64,"controlGen":2
        });
        round_trip::<ShimHandshake>(hello.clone());
        hello["paneId"] = json!("../p1");
        assert!(from_value::<ShimHandshake>(hello).is_err());
        round_trip::<ShimExitRecord>(json!({
            "paneId":"p1","instanceId":"i1","exitCode":0,"exitReason":"exited",
            "finalOffset":4294967297_u64,"exitedAt":"2026-01-01T00:00:00Z"
        }));
    }

    #[test]
    fn shim_range_checked_before_send_and_after_receive() {
        let mut hello = ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "boot".into(),
            pane_id: "p1".into(),
            instance_id: "i1".parse().unwrap(),
            child_pid: 123,
            child_start_time: 456,
            output_offset: 0,
            control_gen: 1,
        };
        let wire = to_value(&hello).unwrap();
        assert_eq!(wire["minProtocolVersion"], 1);
        assert_eq!(wire["maxProtocolVersion"], 1);
        assert_eq!(from_value::<ShimHandshake>(wire.clone()).unwrap(), hello);
        for (min, max) in [(0, 0), (0, 1), (2, 1)] {
            hello.min_protocol_version = min;
            hello.max_protocol_version = max;
            assert_eq!(hello.validate(), Err(HandshakeError::InvalidVersionRange));
            assert!(to_value(&hello).is_err());
            let mut bad = wire.clone();
            bad["minProtocolVersion"] = json!(min);
            bad["maxProtocolVersion"] = json!(max);
            assert!(from_value::<ShimHandshake>(bad).is_err());
        }
    }

    #[test]
    fn watchdog_retains_empty_tail_on_all_causes() {
        for kind in [
            "processExited",
            "backToShell",
            "idleWithoutReport",
            "waitingTimeout",
            "stalled",
            "maxTimeout",
            "peerOffline",
            "bootIdChanged",
        ] {
            let alert = json!({
                "dispatchId":"d1", "paneKey":"edge:p1", "kind":kind,
                "tailLines":[], "timestamp":"2026-01-01T00:00:00Z"
            });
            round_trip::<WatchdogAlert>(alert.clone());
            round_trip::<WatchdogPushEvent>(json!({
                "alert":alert, "instanceId":"i1", "round":2, "seq":4
            }));
        }
    }

    #[test]
    fn channel_owner_must_match_and_timestamps_use_utc_seconds() {
        let mut wire = json!({
            "channelId":"origin/task", "ownerNodeId":"edge", "docPath":"docs/axon-channel/task.md",
            "createdAt":"2026-01-01T00:00:00.123456789Z","updatedAt":"2026-01-01T00:00:01.9Z"
        });
        let mut meta: ChannelMeta = from_value(wire.clone()).unwrap();
        assert_eq!(meta.validate(), Err(DispatchError::ChannelOwnerMismatch));
        meta.owner_node_id = "origin".into();
        meta.validate().unwrap();
        assert_eq!(meta.created_at.timestamp_subsec_nanos(), 123_456_789);
        wire["ownerNodeId"] = json!("origin");
        wire["createdAt"] = json!("2026-01-01T00:00:00Z");
        wire["updatedAt"] = json!("2026-01-01T00:00:01Z");
        assert_eq!(to_value(meta).unwrap(), wire);
    }

    #[test]
    fn channel_and_append_snapshots() {
        round_trip::<ChannelMeta>(json!({
            "channelId":"origin/task", "ownerNodeId":"origin", "docPath":"docs/axon-channel/task.md",
            "createdAt":"2026-01-01T00:00:00Z", "updatedAt":"2026-01-01T00:00:01Z"
        }));
        round_trip::<ChannelAppendRequest>(json!({
            "dispatchId":"d1","round":2,"sectionId":"s1",
            "kind":"report", "heading":"## Report", "body":"details", "statusLine":"DONE: ok"
        }));
        round_trip::<ChannelAppendRequest>(json!({
            "sectionId":"s2","kind":"follow_up", "heading":"## Follow-up", "body":"please recheck"
        }));
    }

    #[test]
    fn append_requires_a_stable_section_id() {
        let mut append = json!({"kind":"follow_up","heading":"## Follow-up","body":"text"});
        assert!(from_value::<ChannelAppendRequest>(append.clone()).is_err());
        append["sectionId"] = json!("");
        assert!(from_value::<ChannelAppendRequest>(append.clone()).is_err());
        append["sectionId"] = json!("s1");
        append["dispatchId"] = json!(" ");
        assert!(from_value::<ChannelAppendRequest>(append).is_err());
    }

    #[test]
    fn health_and_adapter_snapshots() {
        round_trip::<PeerHealth>(json!({
            "nodeId":"edge", "online":false, "rttMs":0, "bootId":"", "version":"",
            "updatedAt":"2026-01-01T00:00:00Z", "error":"offline"
        }));
        let mut adapter = json!({"adapterId":"a1","leaseGen":3,"surfaces":[]});
        round_trip::<AdapterRegisterRequest>(adapter.clone());
        adapter["surfaces"] = json!([{
            "capabilities":{"canInput":true,"canPeek":false,"canResize":false},
            "surfaceId":"tab1", "title":"Terminal", "cwd":"work", "provider":"shell", "state":"idle"
        }]);
        round_trip::<AdapterRegisterRequest>(adapter.clone());
        let mut capable = adapter.clone();
        capable["capabilities"] = json!(["desktop"]);
        round_trip::<AdapterRegisterRequest>(capable.clone());
        capable["capabilities"] = json!(["a b"]);
        assert!(from_value::<AdapterRegisterRequest>(capable).is_err());
        let mut old = adapter.clone();
        old["callbackSocket"] = json!("test.sock");
        assert!(from_value::<AdapterRegisterRequest>(old).is_err());
        adapter["surfaces"][0]["surfaceId"] = json!("../tab");
        assert!(from_value::<AdapterRegisterRequest>(adapter).is_err());
    }

    #[test]
    fn invoke_snapshots() {
        let invoke = json!({
            "id":"i1", "capability":"desktop", "action":"click", "params":{"x":1.5},
            "caller":{"node":"ffl","paneKey":"ffl:p1","name":"fix","provider":"claude"},
            "timeoutMs":90000
        });
        let decoded: Invoke = from_value(invoke.clone()).unwrap();
        assert_eq!(
            to_value(ToAdapter::Invoke(&decoded)).unwrap(),
            json!({"invoke": invoke})
        );
        assert_eq!(
            to_value(ToAdapter::Cancel { id: "i1" }).unwrap(),
            json!({"cancel":{"id":"i1"}})
        );
        for (outcome, wire) in [
            (InvokeOutcome::Value(json!({})), json!({"value":{}})),
            (
                InvokeOutcome::Error(InvokeError {
                    code: "denied".into(),
                    message: String::new(),
                }),
                json!({"error":{"code":"denied","message":""}}),
            ),
        ] {
            assert_eq!(to_value(&outcome).unwrap(), wire);
            assert!(from_value::<InvokeOutcome>(wire).unwrap() == outcome);
        }
        let result: FromAdapter = from_value(json!({"result":{"id":"i1"}})).unwrap();
        assert!(result.result.value.is_null() && result.result.error.is_none());
        // Anything in the name of an action would reach the log.
        let mut bad = invoke;
        bad["action"] = json!("type secret");
        assert!(from_value::<Invoke>(bad).is_err());
    }
}
