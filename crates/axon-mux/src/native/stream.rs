use super::{Action, Endpoint, read_frame, receive, reject};
use crate::{Lease, Result};
use axon_proto::term_frame::{HEADER_LEN, Payload, StreamState, Subscribe, TermFrame};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};
use uuid::Uuid;

/// One socket per subscription. Dropping it releases any lease, even when
/// other clients use the same numeric stream id on their own connections.
pub struct Subscription {
    ep: Endpoint,
    id: Uuid,
    stream_id: u32,
    socket: super::Connection,
    epoch: u64,
    pending: Vec<u8>,
    pub ack: StreamState,
}

/// Offsets refer to raw PTY bytes, excluding synthetic snapshot bytes.
#[derive(Debug)]
pub struct StreamFrame {
    pub instance_id: axon_proto::address::InstanceId,
    pub geometry_rev: u64,
    pub end_offset: u64,
    pub frame: TermFrame,
}

impl Subscription {
    pub(super) async fn open(ep: Endpoint, stream_id: u32, request: Subscribe) -> Result<Self> {
        let mut socket = ep.open(Action::Subscribe).await?;
        socket
            .write_all(
                &TermFrame {
                    stream_id,
                    flags: 0,
                    payload: Payload::Subscribe(request),
                }
                .encode()?,
            )
            .await?;
        let id = receive(&mut socket).await?;
        let frame = read_frame(&mut socket).await?;
        let Payload::StreamState(ack) = frame.payload else {
            return reject("missing subscription acknowledgement");
        };
        if frame.stream_id != stream_id || ack.instance_id.as_ref() != Some(&ep.hello.instance_id) {
            return reject("unexpected subscription identity");
        }
        Ok(Self {
            ep,
            id,
            stream_id,
            socket: super::Connection(socket),
            epoch: 1,
            pending: Vec::new(),
            ack,
        })
    }

    pub fn lease(&self) -> Option<Lease> {
        if self.ack.lease_granted != Some(true) {
            return None;
        }
        Some(Lease {
            stream_id: self.stream_id,
            instance_id: self.ep.hello.instance_id.clone(),
            lease_gen: self.ack.lease_gen?,
        })
    }
    async fn paused(&mut self, value: bool) -> Result<StreamState> {
        (self.ack, self.epoch) = self.ep.rpc(Action::SetPaused(self.id, value)).await?;
        Ok(self.ack.clone())
    }
    pub async fn pause(&mut self) -> Result<StreamState> {
        self.paused(true).await
    }
    pub async fn resume(&mut self) -> Result<StreamState> {
        self.paused(false).await
    }
    pub fn writer(&self) -> StreamWriter {
        StreamWriter {
            ep: self.ep.clone(),
            id: self.id,
            stream_id: self.stream_id,
        }
    }
    pub async fn input(&self, lease: &Lease, bytes: &[u8]) -> Result<()> {
        self.writer().input(lease, bytes).await
    }
    pub async fn resize_with_lease(&self, lease: &Lease, cols: u16, rows: u16) -> Result<()> {
        self.writer().resize_with_lease(lease, cols, rows).await
    }

    // Preserve partial frames across cancellation, including tokio::select!.
    async fn fill(&mut self, n: usize) -> Result<()> {
        while self.pending.len() < n {
            let mut buf = [0; 8192];
            let len = buf.len().min(n - self.pending.len());
            let read = self.socket.0.read(&mut buf[..len]).await?;
            if read == 0 {
                return reject("stream disconnected");
            }
            self.pending.extend_from_slice(&buf[..read]);
        }
        Ok(())
    }
    pub async fn recv(&mut self) -> Result<StreamFrame> {
        const PREFIX: usize = 24 + HEADER_LEN;
        loop {
            self.fill(PREFIX).await?;
            let header = TermFrame::decode_header(self.pending[24..PREFIX].try_into().unwrap())?;
            if header.stream_id != self.stream_id {
                return reject("wrong stream");
            }
            self.fill(PREFIX + header.payload_len as usize).await?;
            if u64::from_be_bytes(self.pending[..8].try_into().unwrap()) != self.epoch {
                self.pending.clear();
                continue;
            }
            let packet = StreamFrame {
                instance_id: self.ep.hello.instance_id.clone(),
                geometry_rev: u64::from_be_bytes(self.pending[8..16].try_into().unwrap()),
                end_offset: u64::from_be_bytes(self.pending[16..24].try_into().unwrap()),
                frame: TermFrame::decode(&self.pending[24..])?,
            };
            if let Payload::StreamState(state) = &packet.frame.payload {
                self.ack = state.clone();
            }
            self.pending.clear();
            return Ok(packet);
        }
    }
}

/// Can issue input concurrently with recv. Does not keep a subscription alive.
#[derive(Clone)]
pub struct StreamWriter {
    ep: Endpoint,
    id: Uuid,
    stream_id: u32,
}
impl StreamWriter {
    async fn interactive(&self, lease: &Lease, payload: Payload) -> Result<()> {
        timeout(super::TIMEOUT, async {
            let bytes = TermFrame {
                stream_id: self.stream_id,
                flags: 0,
                payload,
            }
            .encode()?;
            let mut s = self
                .ep
                .open(Action::Interactive(self.id, lease.clone()))
                .await?;
            s.write_all(&bytes).await?;
            receive(&mut s).await
        })
        .await?
    }
    pub async fn input(&self, lease: &Lease, bytes: &[u8]) -> Result<()> {
        self.interactive(lease, Payload::Input(bytes.to_vec()))
            .await
    }
    pub async fn resize_with_lease(&self, lease: &Lease, cols: u16, rows: u16) -> Result<()> {
        self.interactive(lease, Payload::Resize { cols, rows })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DispatchWriteOutcome, Mux, MuxError, NativePtyBackend, wire::*};
    use axon_proto::{
        address::InstanceId,
        v2::{GateObservation, GateState, SHIM_PROTOCOL_VERSION, ShimHandshake},
    };
    use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
    use tokio::{
        net::{UnixListener, UnixStream},
        time::Instant,
    };

    #[tokio::test(start_paused = true)]
    async fn unresponsive_shim_deadlines_cover_handshake_and_dispatch_receipt() {
        let dir = tempfile::tempdir().unwrap();
        let backend =
            NativePtyBackend::new("host", dir.path().join("s"), "unused", "unused").unwrap();
        let path = socket_path(&backend.dir, "p").unwrap();
        let listener = UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let id = InstanceId::fresh();
        let hello = ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: crate::boot_id(),
            pane_id: "p".into(),
            instance_id: id.clone(),
            child_pid: std::process::id(),
            child_start_time: 1,
            output_offset: 0,
            control_gen: 1,
        };
        let ep = Endpoint {
            path,
            hello: hello.clone(),
            token: Uuid::new_v4(),
            greeted: std::time::Instant::now(),
        };
        let (controller, _peer) = UnixStream::pair().unwrap();
        backend.controls.lock().unwrap().insert(
            "p".into(),
            (ep.clone(), super::super::Connection(controller)),
        );
        let writer = StreamWriter {
            ep,
            id: Uuid::new_v4(),
            stream_id: 1,
        };
        let lease = Lease {
            stream_id: 1,
            instance_id: id.clone(),
            lease_gen: 1,
        };
        let delay = Duration::from_secs(2);
        let mut gate = || {
            std::future::ready(GateObservation {
                instance_id: id.clone(),
                run_id: None,
                state: GateState::Idle,
                source: "hook".into(),
                observed_at: chrono::Utc::now(),
            })
        };
        // Real UDS with an unresponsive peer. Virtual time keeps all four
        // deadlines deterministic without suspending a process.
        async fn within<T>(budget: Duration, request: impl Future<Output = T>) -> T {
            let start = Instant::now();
            let result = timeout(budget + TIMEOUT, request).await.unwrap();
            assert_eq!(start.elapsed(), budget);
            result
        }
        let (peek, input, kill, dispatch, held) = tokio::join!(
            within(TIMEOUT, backend.peek_capture("p", 1, false)),
            within(TIMEOUT, writer.input(&lease, b"x")),
            within(TIMEOUT + delay, backend.kill_pane_tree("p", &id, delay)),
            within(
                3 * TIMEOUT + delay,
                backend.inject_dispatch("p", &id, "doc", delay, &mut gate)
            ),
            timeout(TIMEOUT, async {
                let mut held = Vec::new();
                for _ in 0..4 {
                    held.push(listener.accept().await.unwrap().0);
                }
                held
            }),
        );
        drop(held.unwrap());
        assert!(matches!(peek, Err(MuxError::Timeout(_))));
        assert!(matches!(input, Err(MuxError::Timeout(_))));
        assert!(matches!(kill, Err(MuxError::Timeout(_))));
        assert!(matches!(
            dispatch.unwrap(),
            DispatchWriteOutcome::ZeroWritten { .. }
        ));

        // Let authorization reach the shim, then withhold its response.
        let stall = async {
            let (mut s, _) = listener.accept().await.unwrap();
            send(&mut s, &hello).await.unwrap();
            let _: Request = receive(&mut s).await.unwrap();
            send(&mut s, &Err::<DispatchWriteOutcome, _>(Barrier::Paste))
                .await
                .unwrap();
            let _: GateObservation = receive(&mut s).await.unwrap();
            s
        };
        let (_held, outcome) = timeout(4 * TIMEOUT, async {
            tokio::join!(
                stall,
                backend.inject_dispatch("p", &id, "doc", delay, &mut gate)
            )
        })
        .await
        .unwrap();
        assert!(matches!(
            outcome.unwrap(),
            DispatchWriteOutcome::UnknownPartialWrite { .. }
        ));
    }
}
