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
    let mut cleaned = pointer.replace("\r\n", "\n");
    while cleaned.contains("\x1b[201~") {
        cleaned = cleaned.replace("\x1b[201~", "");
    }
    cleaned
        .chars()
        .filter(|&c| {
            c == '\n' || c == '\t' || (!c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}'))
        })
        .collect()
}

// Match complete reply frames only. A partial sequence or any accompanying
// keystroke makes the entire input opaque and it must pass through unchanged.
fn only_query_replies(mut bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return false;
    }
    while !bytes.is_empty() {
        let rest = match bytes {
            [0x1b, b'[', csi @ ..] => strip_csi_reply(csi),
            [0x1b, b']', b'1', b'0'..=b'2', b';', osc @ ..] => strip_color_reply(osc),
            _ => None,
        };
        let Some(rest) = rest else { return false };
        bytes = rest;
    }
    true
}

fn strip_csi_reply(csi: &[u8]) -> Option<&[u8]> {
    let private = csi.starts_with(b"?");
    let body = csi.strip_prefix(b"?").unwrap_or(csi);
    let end = body
        .iter()
        .position(|b| !b.is_ascii_digit() && *b != b';')?;
    let (params, tail) = body.split_at(end);
    let (&command, rest) = tail.split_first()?;
    let mut count = 0;
    for param in params.split(|b| *b == b';') {
        if param.is_empty() {
            return None;
        }
        count += 1;
    }
    match command {
        b'R' if count == 2 || (private && count == 3) => Some(rest),
        b'c' if private => Some(rest),
        b'n' if !private && params == b"0" => Some(rest),
        b'u' if private && count == 1 => Some(rest),
        _ => None,
    }
}

fn strip_color_reply(osc: &[u8]) -> Option<&[u8]> {
    let end = osc.iter().position(|b| !b.is_ascii_graphic())?;
    if end == 0 || &osc[..end] == b"?" {
        return None;
    }
    let tail = &osc[end..];
    tail.strip_prefix(b"\x07")
        .or_else(|| tail.strip_prefix(b"\x1b\\"))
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
        // Test at arrival, before a queued write can move the query window.
        // Outside it, CSI 1;2R can be an ordinary Shift+F3 keystroke.
        if let Payload::Input(bytes) = &payload
            && self
                .last_query_at
                .get()
                .is_some_and(|at| at.elapsed() <= Duration::from_millis(500))
            && only_query_replies(bytes)
            && self.clients.borrow_mut().secondary_writer(id)
        {
            return Ok(());
        }
        let _guard = self.writer.lock().await;
        if !valid() {
            return reject("expired lease");
        }
        match payload {
            Payload::Input(bytes) => self.write(&bytes, valid).await,
            Payload::Resize { cols, rows } => {
                let size = crate::layout::size(cols, rows)?;
                if !self
                    .clients
                    .borrow_mut()
                    .should_apply_resize(id, cols, rows)
                {
                    return Ok(());
                }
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
    fn only_complete_unmixed_terminal_replies_are_filtered() {
        for reply in [
            "\x1b[1;2R",
            "\x1b[?12;34R",
            "\x1b[?12;34;1R",
            "\x1b[?1;2c",
            "\x1b[0n",
            "\x1b[?31u",
            "\x1b]10;rgb:aaaa/bbbb/cccc\x07",
            "\x1b]11;rgb:00/00/00\x1b\\",
            "\x1b]12;#eeeeee\x07",
            "\x1b[?62;22c\x1b]10;rgb:aa/bb/cc\x1b\\\x1b[1;3R\x1b[?1u",
        ] {
            assert!(super::only_query_replies(reply.as_bytes()), "{reply:?}");
        }
        for input in [
            "",
            "\x1b[A",
            "\x1b[1;2D",
            "\x1b[97;5u",
            "\x03",
            "中文",
            "\x1b[200~\x1b[1;2R\x1b[201~",
            "\x1b[1;2R\x03",
            "a\x1b[0n",
            "\x1b[?1;2c中文",
            "\x1b[6n",
            "\x1b[?u",
            "\x1b[1;R",
            "\x1b[1;2",
            "\x1b]10;?\x07",
            "\x1b]12;rgb:aa/bb/cc\x1b",
            "\x1b]11;rgb:aa/bb/cc\x1b[A\x07",
        ] {
            assert!(!super::only_query_replies(input.as_bytes()), "{input:?}");
        }
    }

    #[test]
    fn pointer_never_breaks_out_of_paste() {
        assert_eq!(
            super::sanitize("a\r\n\t\r\x1b[201~\x03b\u{9b}\u{2028}c"),
            "a\n\tbc"
        );
        // Nested paste-end markers cannot break out of bracketed paste.
        let nested = super::sanitize("line1\n\x1b\x1b[201~line2\tindented");
        assert!(!nested.contains('\x1b'));
        assert!(!nested.contains("\x1b[201~"));
        assert_eq!(nested, "line1\nline2\tindented");
    }
}
