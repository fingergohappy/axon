//! Physical Unix PTY host. A shim owns one child and survives loss of its controller.
use std::{collections::BTreeMap, io, path::PathBuf, time::Duration};

use async_trait::async_trait;
use axon_proto::{
    address::{AddressError, InstanceId},
    term_frame::{FrameError, Subscribe},
    v2::{GateObservation, ShimExitRecord, ShimHandshake},
};
use serde::{Deserialize, Serialize};

pub mod draft;
pub mod layout;
mod native;
pub mod proc;
pub mod reap;
pub mod shim;
mod wire;
pub use native::{
    ForceCloseOutcome, NativePtyBackend, StreamFrame, StreamWriter, Subscription, Unverified,
};
pub use proc::{
    ProcessInfo, ProcessSnapshot, boot_id, is_running, process_ancestors, read_process_env_keys,
    read_process_env_keys_from_root, read_start_time,
};
pub use reap::ReapReport;
pub use shim::run_shim;

pub fn crate_name() -> &'static str {
    "axon-mux"
}

#[derive(Debug, thiserror::Error)]
pub enum MuxError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Address(#[from] AddressError),
    #[error(transparent)]
    Frame(#[from] FrameError),
    #[error(transparent)]
    Layout(#[from] axon_proto::layout::LayoutError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Pty(#[from] anyhow::Error),
    #[error(transparent)]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("{0}")]
    Rejected(String),
    /// The program of a new pane cannot be run. Nothing of the pane is left.
    #[error("{0}")]
    NotStarted(String),
}
type Result<T> = std::result::Result<T, MuxError>;

/// How the program of a pane has ended, for whoever has just started it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ending {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub exit_reason: String,
    /// The last lines, if it has failed right after its start.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_output: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnRequest {
    pub pane_id: String,
    /// Preallocate with InstanceId::fresh() before persisting the spawn intent.
    pub instance_id: InstanceId,
    pub argv: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    pub cwd: Option<PathBuf>,
    pub cols: u16,
    pub rows: u16,
}
impl SpawnRequest {
    pub fn new(pane_id: impl Into<String>, argv: Vec<String>) -> Self {
        Self {
            pane_id: pane_id.into(),
            instance_id: InstanceId::fresh(),
            argv,
            env: BTreeMap::new(),
            cwd: None,
            cols: 80,
            rows: 24,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ShimConfig {
    pub runtime_dir: PathBuf,
    pub axon_sock: PathBuf,
    pub node_id: String,
    pub request: SpawnRequest,
    pub ring_bytes: usize,
}

#[derive(Debug, Default)]
pub struct Reconciliation {
    pub live: Vec<ShimHandshake>,
    pub exits: Vec<ShimExitRecord>,
    pub isolated: Vec<(PathBuf, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Lease {
    pub stream_id: u32,
    pub instance_id: InstanceId,
    pub lease_gen: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum InterruptKind {
    Esc,
    CtrlC,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum DispatchWriteOutcome {
    ZeroWritten {
        reason: String,
        gate: GateObservation,
    },
    Delivered,
    UnknownPartialWrite {
        reason: String,
        gate: GateObservation,
    },
}

/// The caller supplies a fresh physical observation at both write barriers.
/// Represent stale evidence or fallback to an unrecognized shell as Unknown.
#[async_trait]
pub trait GateObserver: Send {
    async fn observe(&mut self) -> GateObservation;
}

#[async_trait]
impl<F, Fut> GateObserver for F
where
    F: FnMut() -> Fut + Send,
    Fut: Future<Output = GateObservation> + Send,
{
    async fn observe(&mut self) -> GateObservation {
        self().await
    }
}

/// Only physical operations. Subscription methods bind client input (including
/// terminal replies), pause/resume and resize to the actual stream connection.
#[async_trait]
pub trait Mux: Send + Sync {
    async fn spawn_pane(&self, request: SpawnRequest) -> Result<ShimHandshake>;
    async fn reconcile_shims(&self) -> Result<Reconciliation>;
    async fn ack_exit_record(&self, pane_id: &str, instance_id: &InstanceId) -> Result<()>;
    async fn kill_pane_tree(
        &self,
        pane_id: &str,
        instance_id: &InstanceId,
        grace: Duration,
    ) -> Result<ReapReport>;
    async fn inspect_pane_processes(&self, pane_id: &str) -> Result<Vec<ProcessInfo>>;
    async fn subscribe_stream(&self, stream_id: u32, request: Subscribe) -> Result<Subscription>;
    async fn send_interrupt(&self, pane_id: &str, kind: InterruptKind) -> Result<()>;
    /// Controller commands only. Terminal clients must use their stream lease.
    /// A failed acknowledgement does not prove that zero bytes were written.
    async fn write_control_input(
        &self,
        pane_id: &str,
        instance_id: &InstanceId,
        bytes: &[u8],
    ) -> Result<()>;
    async fn peek_capture(&self, pane_id: &str, lines: usize, keep_ansi: bool) -> Result<String>;
    async fn observe_gate(&self, pane_id: &str) -> Result<GateObservation>;
    async fn inject_dispatch(
        &self,
        pane_id: &str,
        instance_id: &InstanceId,
        pointer: &str,
        delay: Duration,
        observer: &mut dyn GateObserver,
    ) -> Result<DispatchWriteOutcome>;
}

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(super::crate_name(), "axon-mux");
    }
}
