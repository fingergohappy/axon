use super::{Lease, Pane, Result, TIMEOUT, reject, send};
use axon_proto::term_frame::{Payload, StreamState, StreamStatus, Subscribe, TermFrame};
use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{UnixStream, unix::OwnedWriteHalf},
    sync::{broadcast, watch},
    time::{Instant, timeout, timeout_at},
};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct Chunk {
    start: u64,
    end: u64,
    rev: u64,
}

pub(super) struct Ring {
    bytes: VecDeque<u8>,
    cap: usize,
    pub end: u64,
    changes: broadcast::Sender<Chunk>,
}
impl Ring {
    pub fn new(cap: usize) -> Self {
        Self {
            bytes: VecDeque::with_capacity(cap),
            cap,
            end: 0,
            changes: broadcast::channel(256).0,
        }
    }
    pub fn push(&mut self, bytes: &[u8], rev: u64) {
        let start = self.end;
        self.end += bytes.len() as u64;
        let tail = &bytes[bytes.len().saturating_sub(self.cap)..];
        self.bytes
            .drain(..(self.bytes.len() + tail.len()).saturating_sub(self.cap));
        self.bytes.extend(tail);
        let _ = self.changes.send(Chunk {
            start,
            end: self.end,
            rev,
        });
    }
    fn read(&self, c: &Chunk) -> Option<Vec<u8>> {
        let first = self.end - self.bytes.len() as u64;
        if c.start < first {
            return None;
        }
        Some(
            self.bytes
                .range((c.start - first) as usize..(c.end - first) as usize)
                .copied()
                .collect(),
        )
    }
    pub fn resize(&self, rev: u64) {
        let _ = self.changes.send(Chunk {
            start: self.end,
            end: self.end,
            rev,
        });
    }
    pub fn release(&mut self) {
        self.bytes = VecDeque::new();
    }
}

struct Client {
    peer: super::Peer,
    stream: u32,
    wants_lease: bool,
    paused: watch::Sender<(bool, u64)>,
}
#[derive(Default)]
pub(super) struct Clients {
    clients: HashMap<Uuid, Client>,
    owner: Option<Uuid>,
    generation: u64,
}
impl Clients {
    pub fn reset(&mut self) {
        self.clients.clear();
        self.owner = None;
    }
    pub fn unattended(&self) -> bool {
        self.owner.is_none()
    }
    pub fn valid(&self, id: Uuid, lease: &Lease) -> bool {
        self.owner == Some(id)
            && self.generation == lease.lease_gen
            && self
                .clients
                .get(&id)
                .is_some_and(|c| c.stream == lease.stream_id && c.peer.connected())
    }
    fn remove(&mut self, id: Uuid) {
        self.clients.remove(&id);
        if self.owner == Some(id) {
            self.owner = None;
        }
    }
}

impl Pane {
    pub(super) fn pause(&self, id: Uuid, paused: bool) -> Result<(StreamState, u64)> {
        let mut book = self.clients.borrow_mut();
        // EOF may be visible before the previous Membership is dropped.
        if let Some(owner) = book.owner
            && !book.clients.get(&owner).is_some_and(|c| c.peer.connected())
        {
            book.remove(owner);
        }
        let Some(client) = book.clients.get(&id) else {
            return reject("unknown subscription");
        };
        let revision = client.paused.borrow().1 + 1;
        client.paused.send_replace((paused, revision));
        let wants = client.wants_lease;
        if paused && book.owner == Some(id) {
            book.owner = None;
        }
        if !paused && wants && book.owner.is_none() {
            book.owner = Some(id);
            book.generation += 1;
        }
        let granted = book.owner == Some(id);
        Ok((
            StreamState {
                state: StreamStatus::Connected,
                pane_key: Some(self.key.clone()),
                instance_id: Some(self.hello.instance_id.clone()),
                lease_granted: Some(granted),
                lease_gen: granted.then_some(book.generation),
                reason: None,
            },
            revision,
        ))
    }

    pub(super) async fn subscribe(&self, mut s: UnixStream, token: Uuid) -> Result<()> {
        let frame = timeout(TIMEOUT, crate::wire::read_frame(&mut s)).await??;
        let stream = frame.stream_id;
        let Payload::Subscribe(Subscribe {
            pane_key,
            is_owner,
            cols,
            rows,
        }) = frame.payload
        else {
            return reject("expected subscribe");
        };
        if pane_key != self.key || !self.current(token) {
            return reject("invalid subscription");
        }
        let id = Uuid::new_v4();
        let (paused, rx) = watch::channel((false, 0));
        self.clients.borrow_mut().clients.insert(
            id,
            Client {
                peer: super::Peer::watch(&s)?,
                stream,
                wants_lease: is_owner,
                paused,
            },
        );
        struct Membership<'a>(&'a Pane, Uuid);
        impl Drop for Membership<'_> {
            fn drop(&mut self) {
                self.0.clients.borrow_mut().remove(self.1);
            }
        }
        let _membership = Membership(self, id);
        let exit = self.exit.subscribe();
        let (ack, _) = self.pause(id, false)?;
        send(&mut s, &id).await?;
        let (mut reader, mut out) = s.into_split();
        let mut byte = [0];
        tokio::select! {
            biased;
            _=tokio::io::AsyncReadExt::read(&mut reader,&mut byte)=>Ok(()),
            r=async {
                if let Some(lease_gen)=ack.lease_gen {
                    let lease=Lease{stream_id:stream,instance_id:self.hello.instance_id.clone(),lease_gen};
                    self.interactive(token,id,&lease,Payload::Resize{cols,rows}).await?;
                }
                let frame=TermFrame{stream_id:stream,flags:0,payload:Payload::StreamState(ack)};
                out.write_all(&frame.encode()?).await?;
                self.pump(stream,rx,exit,&mut out).await
            }=>r
        }
    }

    async fn pump(
        &self,
        stream: u32,
        mut pause: watch::Receiver<(bool, u64)>,
        mut exit: watch::Receiver<Option<String>>,
        out: &mut OwnedWriteHalf,
    ) -> Result<()> {
        let mut updates = self.ring.borrow().changes.subscribe();
        let mut needs_rehydrate = true;
        let mut flushed = None;
        loop {
            let (paused, epoch) = *pause.borrow_and_update();
            let reason = exit.borrow().clone();
            if let Some(reason) = reason {
                return self
                    .finish_stream(stream, out, epoch, paused, flushed, reason)
                    .await;
            }
            if paused {
                tokio::select! {
                    _=exit.changed()=>continue,
                    changed=pause.changed()=>if changed.is_err(){return Ok(());}
                }
                needs_rehydrate = true;
                continue;
            }
            // A new epoch can arrive while an old frame is being flushed.
            // Finish framing it. The receiver discards obsolete epochs.
            let (rev, end, frame) = if needs_rehydrate {
                let deadline = Instant::now() + Duration::from_millis(150);
                while !self.term.borrow().safe() {
                    // A timeout cuts at the last complete grid token. Only
                    // the PTY parser may discard an incomplete sequence.
                    tokio::select! {
                        _=exit.changed()=>break,
                        event=timeout_at(deadline,updates.recv())=>{
                            if event.is_err() || Instant::now()>=deadline {break;}
                        }
                    }
                }
                // No await between grid, watermarks and receiver replacement.
                let ring = self.ring.borrow();
                updates = ring.changes.subscribe();
                needs_rehydrate = false;
                (
                    self.geometry.get(),
                    ring.end,
                    self.term.borrow().snapshot(stream),
                )
            } else {
                let event = tokio::select! {
                    biased;
                    _=exit.changed()=>continue,
                    _=pause.changed()=>{needs_rehydrate=true;continue;}
                    event=updates.recv()=>event
                };
                let Ok(c) = event else {
                    needs_rehydrate = true;
                    continue;
                };
                if c.start == c.end {
                    needs_rehydrate = true;
                    continue;
                }
                let Some(bytes) = self.ring.borrow().read(&c) else {
                    needs_rehydrate = true;
                    continue;
                };
                (
                    c.rev,
                    c.end,
                    TermFrame {
                        stream_id: stream,
                        flags: 0,
                        payload: Payload::Output(bytes),
                    },
                )
            };
            write_frame(out, epoch, rev, end, frame).await?;
            flushed = Some((epoch, rev, end));
            needs_rehydrate |= pause.has_changed().unwrap_or(true);
        }
    }

    // serve has already drained the PTY. The grid and ring no longer
    // change, so catch up from the last complete frame without waiting
    // for another broadcast. Paused clients only get the lifecycle event.
    async fn finish_stream(
        &self,
        stream: u32,
        out: &mut OwnedWriteHalf,
        epoch: u64,
        paused: bool,
        flushed: Option<(u64, u64, u64)>,
        reason: String,
    ) -> Result<()> {
        let rev = self.geometry.get();
        let end = self.ring.borrow().end;
        let mut offset = flushed.and_then(|(old_epoch, old_rev, last)| {
            (old_epoch == epoch && old_rev == rev).then_some(last)
        });
        while !paused && offset != Some(end) {
            let tail = offset.and_then(|start| {
                let chunk = Chunk {
                    start,
                    end: end.min(start + 16384),
                    rev,
                };
                self.ring.borrow().read(&chunk).map(|bytes| {
                    (
                        chunk.end,
                        TermFrame {
                            stream_id: stream,
                            flags: 0,
                            payload: Payload::Output(bytes),
                        },
                    )
                })
            });
            // A new geometry or an overwritten tail requires a final snapshot.
            let (until, frame) = tail.unwrap_or_else(|| (end, self.term.borrow().snapshot(stream)));
            write_frame(out, epoch, rev, until, frame).await?;
            offset = Some(until);
        }
        let frame = TermFrame {
            stream_id: stream,
            flags: 0,
            payload: Payload::StreamState(StreamState {
                state: StreamStatus::Exited,
                pane_key: Some(self.key.clone()),
                instance_id: Some(self.hello.instance_id.clone()),
                lease_granted: Some(false),
                lease_gen: None,
                reason: Some(reason),
            }),
        };
        write_frame(out, epoch, rev, end, frame).await
    }
}

async fn write_frame(
    out: &mut OwnedWriteHalf,
    epoch: u64,
    rev: u64,
    end: u64,
    frame: TermFrame,
) -> Result<()> {
    let bytes = frame.encode()?;
    out.write_u64(epoch).await?;
    out.write_u64(rev).await?;
    out.write_u64(end).await?;
    out.write_all(&bytes).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ring_wrap_and_release() {
        let mut ring = Ring::new(5);
        let mut rx = ring.changes.subscribe();
        ring.push(b"123", 0);
        ring.push(b"4567", 0);
        assert!(ring.read(&rx.try_recv().unwrap()).is_none());
        assert_eq!(ring.read(&rx.try_recv().unwrap()).unwrap(), b"4567");
        ring.push(b"123456789", 1);
        assert_eq!(ring.bytes.len(), 5);
        assert_eq!(ring.bytes.capacity(), 5);
        ring.release();
        assert_eq!(ring.bytes.capacity(), 0);
        assert_eq!(ring.end, 16);
    }
}
