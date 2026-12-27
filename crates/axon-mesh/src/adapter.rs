//! Registers one adapter per upgraded, UID-checked connection. Generation
//! ownership prevents the old socket's EOF from deleting its replacement.
//! An adapter that declares capabilities also gets the calls for them, see
//! `invoke`.
use crate::{Mesh, invoke::error};
use axon_proto::v2::{
    AdapterRegisterRequest, AdapterSurface, FromAdapter, Invoke, InvokeError, InvokeOutcome,
    InvokeResult, ToAdapter,
};
use axum::{
    extract::{
        State,
        ws::{Message, WebSocketUpgrade},
    },
    response::Response,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch};

/// A message of an adapter with capabilities, which may be a picture.
const MAX_MESSAGE: usize = 12 * 1024 * 1024;
/// Any other message.
const MAX_REGISTRATION: usize = 1024 * 1024;

const MAX_CALLS: usize = 32;

/// Longer than a call can take or its signature is valid.
const REMEMBER: Duration = Duration::from_secs(60 * 60);

#[derive(Clone)]
struct Conn {
    revoke: watch::Sender<bool>,
    /// Bounded by `MAX_CALLS`, as nothing else is sent unasked.
    out: mpsc::UnboundedSender<Message>,
}

impl Conn {
    fn new() -> (
        Self,
        watch::Receiver<bool>,
        mpsc::UnboundedReceiver<Message>,
    ) {
        let (revoke, revoked) = watch::channel(false);
        let (out, messages) = mpsc::unbounded_channel();
        (Self { revoke, out }, revoked, messages)
    }

    fn is(&self, other: &Self) -> bool {
        self.revoke.same_channel(&other.revoke)
    }

    fn send(&self, message: &impl serde::Serialize) -> bool {
        serde_json::to_string(message)
            .is_ok_and(|text| self.out.send(Message::Text(text.into())).is_ok())
    }
}

struct Lease {
    request: AdapterRegisterRequest,
    conn: Conn,
}

/// A call that was sent and has no answer yet.
struct Call {
    conn: Conn,
    answer: oneshot::Sender<InvokeOutcome>,
}

#[derive(Default)]
pub(super) struct Registry {
    active: HashMap<String, Lease>,
    // Keep the high-water mark across disconnects for this daemon's lifetime.
    max_lease_gen: HashMap<String, u64>,
    calls: HashMap<String, Call>,
    /// Every call of late, so that none is made twice.
    sent: HashMap<String, Instant>,
}

impl Registry {
    pub fn surfaces(&self) -> Vec<AdapterSurface> {
        self.active
            .values()
            .flat_map(|lease| lease.request.surfaces.iter().cloned())
            .collect()
    }

    fn register(&mut self, conn: &Conn, request: AdapterRegisterRequest) -> bool {
        let id = &request.adapter_id;
        let generation = request.lease_gen;
        let max = self.max_lease_gen.get(id).copied().unwrap_or(0);
        let current = self.active.get(id).is_some_and(|lease| lease.conn.is(conn));
        // Check revocation under the registry lock too. The old socket may
        // already have decoded another registration when takeover occurs.
        if *conn.revoke.borrow() || generation < max || (generation == max && !current) {
            return false;
        }
        let mut used = HashSet::new();
        for (other, lease) in &self.active {
            if other != id {
                if lease.conn.is(conn)
                    || (request.capabilities.iter()).any(|c| lease.request.capabilities.contains(c))
                {
                    return false;
                }
                used.extend(lease.request.surfaces.iter().map(|s| &s.surface_id));
            }
        }
        if !request.surfaces.iter().all(|s| used.insert(&s.surface_id)) {
            return false;
        }
        self.max_lease_gen.insert(id.clone(), generation);
        let lease = Lease {
            request,
            conn: conn.clone(),
        };
        if let Some(old) = self.active.insert(lease.request.adapter_id.clone(), lease)
            && !current
        {
            old.conn.revoke.send_replace(true);
            self.lose_calls(&old.conn);
        }
        true
    }

    fn disconnect(&mut self, conn: &Conn) -> bool {
        self.lose_calls(conn);
        let before = self.active.len();
        self.active.retain(|_, lease| !lease.conn.is(conn));
        self.active.len() != before
    }

    /// Nobody will answer these. Their callers see the closed channel.
    fn lose_calls(&mut self, conn: &Conn) {
        self.calls.retain(|_, call| !call.conn.is(conn));
    }

    fn has_capabilities(&self, conn: &Conn) -> bool {
        self.active
            .values()
            .any(|lease| lease.conn.is(conn) && !lease.request.capabilities.is_empty())
    }

    /// Sends the call and returns where the answer arrives. The channel closes
    /// if the connection ends first.
    pub fn call(
        &mut self,
        invoke: &Invoke,
    ) -> Result<oneshot::Receiver<InvokeOutcome>, InvokeError> {
        self.sent.retain(|_, at| at.elapsed() < REMEMBER);
        if self.sent.contains_key(&invoke.id) {
            // Its first outcome went to somebody else.
            return Err(error("unknown", "this call was sent before"));
        }
        let lease = self
            .active
            .values()
            .find(|lease| lease.request.capabilities.contains(&invoke.capability));
        let Some(lease) = lease else {
            return Err(error("unavailable", "the app is not connected to Axon"));
        };
        if self.calls.len() >= MAX_CALLS {
            return Err(error("busy", "too many actions at the same time"));
        }
        let conn = lease.conn.clone();
        if !conn.send(&ToAdapter::Invoke(invoke)) {
            return Err(error("unavailable", "the app has just disconnected"));
        }
        let (answer, receiver) = oneshot::channel();
        self.sent.insert(invoke.id.clone(), Instant::now());
        self.calls.insert(invoke.id.clone(), Call { conn, answer });
        Ok(receiver)
    }

    /// Does nothing if the call has ended.
    pub fn cancel(&mut self, id: &str) {
        if let Some(call) = self.calls.remove(id) {
            call.conn.send(&ToAdapter::Cancel { id });
        }
    }

    /// Ignores an answer to a call that has ended or that another connection got.
    fn finish(&mut self, conn: &Conn, result: InvokeResult) {
        if self.calls.get(&result.id).is_some_and(|c| c.conn.is(conn))
            && let Some(call) = self.calls.remove(&result.id)
        {
            let _ = call.answer.send(match result.error {
                Some(error) => InvokeOutcome::Error(error),
                None => InvokeOutcome::Value(result.value),
            });
        }
    }
}

struct Registration(Mesh, Conn);
impl Drop for Registration {
    fn drop(&mut self) {
        if self.0.adapters.lock().unwrap().disconnect(&self.1) {
            self.0.topology_wake.notify_one();
        }
    }
}

impl Registration {
    /// False ends the connection.
    fn receive(&self, text: &str) -> bool {
        let Self(mesh, conn) = self;
        let is_capable = mesh.adapters.lock().unwrap().has_capabilities(conn);
        if is_capable && let Ok(message) = serde_json::from_str::<FromAdapter>(text) {
            mesh.adapters.lock().unwrap().finish(conn, message.result);
            return true;
        }
        if text.len() > MAX_REGISTRATION {
            return false;
        }
        let Ok(r) = serde_json::from_str::<AdapterRegisterRequest>(text) else {
            return false;
        };
        let ack = serde_json::json!({"leaseGen":r.lease_gen,"ok":true});
        {
            let mut adapters = mesh.adapters.lock().unwrap();
            // Under one lock, so that no call comes before the ACK.
            if !adapters.register(conn, r) || !conn.send(&ack) {
                return false;
            }
        }
        mesh.topology_wake.notify_one();
        true
    }
}

pub(super) async fn upgrade(State(m): State<Mesh>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| async move {
            let mut stop = m.stop.clone();
            let (conn, mut revoked, mut messages) = Conn::new();
            let guard = Registration(m, conn);
            let (mut sink, mut stream) = socket.split();
            let read = async {
                while let Some(Ok(msg)) = stream.next().await {
                    match msg {
                        Message::Text(text) if !guard.receive(&text) => break,
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            };
            // Apart from reading: an adapter that sends a picture may not read
            // until it is done.
            let write = async {
                while let Some(message) = messages.recv().await {
                    if sink.send(message).await.is_err() {
                        break;
                    }
                }
            };
            // Cancellation also interrupts an ACK blocked on a slow socket.
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => {}
                _ = revoked.changed() => {}
                _ = read => {}
                _ = write => {}
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn registration(id: &str, generation: u64, surface: &str) -> AdapterRegisterRequest {
        serde_json::from_value(json!({
            "adapterId": id, "leaseGen": generation,
            "surfaces": [{"surfaceId": surface, "title": "", "cwd": "/",
                "provider":"shell", "state":"idle",
                "capabilities":{"canInput":true,"canPeek":false,"canResize":true}}]
        }))
        .unwrap()
    }

    fn desktop(id: &str, generation: u64) -> AdapterRegisterRequest {
        serde_json::from_value(json!({
            "adapterId": id, "leaseGen": generation, "surfaces": [],
            "capabilities": ["desktop"]
        }))
        .unwrap()
    }

    fn invoke(id: &str) -> Invoke {
        serde_json::from_value(json!({
            "id": id, "capability": "desktop", "action": "status", "params": {},
            "caller": {"node":"a","paneKey":"a:p1","name":"","provider":"shell"},
            "timeoutMs": 1000
        }))
        .unwrap()
    }

    fn result(id: &str) -> InvokeResult {
        serde_json::from_value(json!({"id": id, "value": 1})).unwrap()
    }

    fn code<T>(sent: Result<T, InvokeError>) -> String {
        sent.err().unwrap().code
    }

    fn next(messages: &mut mpsc::UnboundedReceiver<Message>) -> serde_json::Value {
        serde_json::from_str(messages.try_recv().unwrap().to_text().unwrap()).unwrap()
    }

    #[test]
    fn takeover_revokes_connection_and_fences_reconnects() {
        let mut registry = Registry::default();
        let (old, revoked, _old) = Conn::new();
        let (new, _, _new) = Conn::new();
        let (retry, _, _retry) = Conn::new();
        assert!(!registry.register(&old, registration("desktop", 0, "a")));
        assert!(registry.register(&old, registration("desktop", 1, "a")));
        assert!(registry.register(&old, registration("desktop", 1, "b")));
        assert!(!registry.register(&old, registration("another", 2, "c")));
        assert!(!registry.register(&new, registration("another", 1, "b")));
        assert!(!registry.register(&new, registration("desktop", 1, "c")));
        assert!(!*revoked.borrow());
        assert!(registry.register(&new, registration("desktop", 2, "c")));
        assert!(*revoked.borrow());
        assert!(!registry.register(&old, registration("desktop", 3, "a")));
        assert!(!registry.disconnect(&old));
        assert_eq!(registry.surfaces()[0].surface_id, "c");
        assert!(registry.disconnect(&new));
        assert!(registry.surfaces().is_empty());
        for generation in [1, 2] {
            assert!(!registry.register(&retry, registration("desktop", generation, "a")));
        }
        assert!(registry.register(&retry, registration("desktop", 3, "a")));
    }

    #[test]
    fn a_call_is_sent_once_and_answered_once() {
        let mut registry = Registry::default();
        assert_eq!(code(registry.call(&invoke("1"))), "unavailable");
        let (conn, _, mut messages) = Conn::new();
        // Without the capability it gets no calls.
        assert!(registry.register(&conn, registration("nekox", 1, "a")));
        assert_eq!(code(registry.call(&invoke("1"))), "unavailable");
        assert!(registry.register(&conn, desktop("nekox", 1)));
        let (other, _, _other) = Conn::new();
        assert!(!registry.register(&other, desktop("other", 1)));

        let mut answer = registry.call(&invoke("1")).ok().unwrap();
        assert_eq!(next(&mut messages)["invoke"]["id"], "1");
        registry.finish(&other, result("1"));
        assert!(answer.try_recv().is_err());
        registry.finish(&conn, result("1"));
        assert!(answer.try_recv().unwrap() == InvokeOutcome::Value(json!(1)));
        registry.finish(&conn, result("1"));
        registry.cancel("1");
        assert_eq!(code(registry.call(&invoke("1"))), "unknown");
        assert!(messages.try_recv().is_err());

        let mut answer = registry.call(&invoke("2")).ok().unwrap();
        assert_eq!(next(&mut messages)["invoke"]["id"], "2");
        registry.cancel("2");
        assert_eq!(next(&mut messages), json!({"cancel": {"id": "2"}}));
        registry.finish(&conn, result("2"));
        assert!(answer.try_recv().is_err());
    }

    #[test]
    fn calls_end_with_their_connection() {
        let mut registry = Registry::default();
        let (old, _, _old) = Conn::new();
        let (new, _, mut messages) = Conn::new();
        assert!(registry.register(&old, desktop("nekox", 1)));
        let mut lost = registry.call(&invoke("1")).ok().unwrap();
        assert!(registry.register(&new, desktop("nekox", 2)));
        registry.finish(&old, result("1"));
        registry.finish(&new, result("1"));
        assert!(lost.try_recv() == Err(oneshot::error::TryRecvError::Closed));
        assert!(messages.try_recv().is_err());

        let calls: Vec<_> = (0..MAX_CALLS)
            .map(|i| registry.call(&invoke(&format!("n{i}"))).ok().unwrap())
            .collect();
        assert_eq!(code(registry.call(&invoke("more"))), "busy");
        assert!(registry.disconnect(&new));
        for mut call in calls {
            assert!(call.try_recv() == Err(oneshot::error::TryRecvError::Closed));
        }
    }
}
