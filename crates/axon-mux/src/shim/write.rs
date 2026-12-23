//! All writes, including unattended query replies, pass through the same
//! FIFO mutex. No blocking write or gate observation stalls the reader.
use super::{Barrier, Lease, Pane, Result, TIMEOUT, receive, reject, send};
use crate::DispatchWriteOutcome as Outcome;
use axon_proto::{
    address::InstanceId,
    term_frame::Payload,
    v2::{GateObservation, GateState},
};
use std::{io::Write, time::Duration};
use tokio::{
    net::UnixStream,
    time::{sleep, timeout},
};
use uuid::Uuid;

fn sanitize(pointer: &str) -> String {
    pointer
        .replace("\x1b[201~", "")
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}'))
        .collect()
}

impl Pane {
    /// The predicate is checked again after *every* suspension, including
    /// partial writes. A takeover cannot interleave with the syscall.
    async fn write(&self, mut bytes: &[u8], valid: impl Fn() -> bool) -> Result<()> {
        timeout(TIMEOUT, async {
            while !bytes.is_empty() {
                let mut ready = self.fd.writable().await?;
                if !valid() {
                    return reject("write authority revoked");
                }
                match ready.try_io(|fd| fd.get_ref().write(bytes)) {
                    Ok(Ok(0)) => return reject("short PTY write"),
                    Ok(Ok(n)) => bytes = &bytes[n..],
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => continue,
                }
            }
            Ok(())
        })
        .await?
    }

    pub(super) async fn interactive(
        &self,
        token: Uuid,
        id: Uuid,
        lease: &Lease,
        payload: Payload,
    ) -> Result<()> {
        let valid = || {
            self.current(token)
                && lease.instance_id == self.hello.instance_id
                && self.clients.borrow().valid(id, lease)
        };
        if !valid() {
            return reject("invalid lease");
        }
        let _guard = self.writer.lock().await;
        if !valid() {
            return reject("expired lease");
        }
        match payload {
            Payload::Input(bytes) => self.write(&bytes, valid).await,
            Payload::Resize { cols, rows } => {
                let size = crate::layout::size(cols, rows)?;
                let old = self.master.get_size()?;
                if (old.cols, old.rows) != (cols, rows) {
                    self.master.resize(size)?;
                    self.term.borrow_mut().resize(cols, rows);
                    self.geometry.set(self.geometry.get() + 1);
                    self.ring.borrow().resize(self.geometry.get());
                }
                Ok(())
            }
            _ => reject("expected input or resize"),
        }
    }

    pub(super) async fn control_input(
        &self,
        rpc: &UnixStream,
        token: Uuid,
        instance: &InstanceId,
        bytes: &[u8],
    ) -> Result<()> {
        super::check_control_input(bytes)?;
        if instance != &self.hello.instance_id {
            return reject("stale control input");
        }
        let _guard = self.writer.lock().await;
        // The token changes on every controller takeover. Also reject an
        // abandoned RPC that timed out while waiting behind a dispatch.
        self.write(bytes, || self.current(token) && super::connected(rpc))
            .await
    }

    pub(super) async fn interrupt(&self, token: Uuid, byte: u8) -> Result<()> {
        let _guard = self.writer.lock().await;
        self.write(&[byte], || self.current(token)).await
    }

    pub(super) async fn auto_reply(&self, bytes: &[u8]) {
        let _guard = self.writer.lock().await;
        let _ = self
            .write(bytes, || {
                !self.closing.get() && self.clients.borrow().unattended()
            })
            .await;
    }

    pub(super) async fn dispatch(
        &self,
        s: &mut UnixStream,
        token: Uuid,
        instance: InstanceId,
        pointer: String,
        delay: Duration,
    ) -> Result<()> {
        let text = sanitize(&pointer);
        let paste = format!("\x1b[200~{text}\x1b[201~");
        let _guard = self.writer.lock().await;
        let valid = || self.current(token) && instance == self.hello.instance_id;
        let allowed = |g: &GateObservation| {
            valid()
                && g.instance_id == instance
                && !matches!(g.state, GateState::Waiting | GateState::Unknown)
                && !g.source.eq_ignore_ascii_case("shell")
        };
        let first = observe(s, Barrier::Paste).await?;
        let result = if !allowed(&first) || text.trim().is_empty() || delay > TIMEOUT {
            Outcome::ZeroWritten {
                reason: "paste denied by gate, instance or invalid pointer/delay".into(),
                gate: first,
            }
        } else if let Err(err) = self.write(paste.as_bytes(), valid).await {
            Outcome::UnknownPartialWrite {
                reason: err.to_string(),
                gate: first,
            }
        } else {
            sleep(delay).await;
            let second = observe(s, Barrier::Submit).await?;
            if !allowed(&second) || first.run_id != second.run_id {
                Outcome::UnknownPartialWrite {
                    reason: "submit denied after paste".into(),
                    gate: second,
                }
            } else if let Err(err) = self.write(b"\r", valid).await {
                Outcome::UnknownPartialWrite {
                    reason: err.to_string(),
                    gate: second,
                }
            } else {
                Outcome::Delivered
            }
        };
        drop(_guard);
        send(s, &Ok::<_, Barrier>(result)).await
    }
}

async fn observe(s: &mut UnixStream, stage: Barrier) -> Result<GateObservation> {
    timeout(TIMEOUT, async {
        send(s, &Err::<Outcome, _>(stage)).await?;
        receive(s).await
    })
    .await?
}

#[cfg(test)]
mod tests {
    #[test]
    fn pointer_never_breaks_out_of_paste() {
        assert_eq!(super::sanitize("a\n\r\x1b[201~\x03b\u{9b}\u{2028}"), "ab");
    }
}
