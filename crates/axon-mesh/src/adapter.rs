//! Registers one adapter per upgraded, UID-checked connection. Generation
//! ownership prevents the old socket's EOF from deleting its replacement.
//! An adapter that declares capabilities also gets the calls for them, see
//! `invoke`.
use crate::{
    ApiError, Mesh,
    headless::Caller,
    invoke::{error, refusal},
};
use axon_proto::v2::{
    AdapterRegisterRequest, AdapterSurface, FromAdapter, Invoke, InvokeError, InvokeOutcome,
    InvokeResult, ToAdapter,
};
use axum::{
    Extension,
    extract::{
        State,
        ws::{Message, WebSocketUpgrade},
    },
    response::Response,
};
use futures_util::{Sink, SinkExt, StreamExt};
use http::StatusCode;
use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::sync::{
    mpsc::{self, error::TrySendError},
    oneshot, watch,
};

/// A message of an adapter with capabilities, which may be a picture.
const MAX_MESSAGE: usize = 12 * 1024 * 1024;
/// Any other message.
const MAX_REGISTRATION: usize = 1024 * 1024;

const MAX_CALLS: usize = 32;

/// A call takes the room for its `cancel` along with its own. The rest is for
/// ACKs.
const MAX_QUEUE: usize = 2 * MAX_CALLS + 8;

/// How long one message may take to get into the socket of the adapter.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Longer than a call can take or its signature is valid.
const REMEMBER: Duration = Duration::from_secs(60 * 60);

#[derive(Clone)]
struct Conn {
    revoke: watch::Sender<bool>,
    /// Fills up if the adapter does not read.
    out: mpsc::Sender<Message>,
}

impl Conn {
    fn new() -> (Self, watch::Receiver<bool>, mpsc::Receiver<Message>) {
        let (revoke, revoked) = watch::channel(false);
        let (out, messages) = mpsc::channel(MAX_QUEUE);
        (Self { revoke, out }, revoked, messages)
    }

    fn is(&self, other: &Self) -> bool {
        self.revoke.same_channel(&other.revoke)
    }

    /// Room for one message, or an error if there is none now.
    fn slot(&self) -> Result<Slot, InvokeError> {
        self.out.clone().try_reserve_owned().map_err(|e| match e {
            TrySendError::Full(_) => error("busy", "the app does not take in new actions"),
            TrySendError::Closed(_) => error("unavailable", "the app has just disconnected"),
        })
    }
}

type Slot = mpsc::OwnedPermit<Message>;

fn text(message: &impl serde::Serialize) -> Message {
    let text = serde_json::to_string(message).expect("messages have string keys");
    Message::Text(text.into())
}

struct Lease {
    request: AdapterRegisterRequest,
    conn: Conn,
    /// Whether the connection has ever declared a capability. Answers may still
    /// arrive after it has taken that back.
    may_answer: bool,
}

/// A call that was sent and has no answer yet.
struct Call {
    conn: Conn,
    capability: String,
    /// The room for its `cancel`, so that this can always be sent.
    cancel: Slot,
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
        if current {
            self.end_withdrawn(conn, &request.capabilities);
        }
        let id = id.clone();
        let lease = Lease {
            may_answer: !request.capabilities.is_empty() || current && self.may_answer(conn),
            request,
            conn: conn.clone(),
        };
        if let Some(old) = self.active.insert(id, lease)
            && !current
        {
            old.conn.revoke.send_replace(true);
            self.lose_calls(&old.conn);
        }
        true
    }

    /// The adapter goes on without a capability. It stops what it does for
    /// that, and the callers need not wait for the answers.
    fn end_withdrawn(&mut self, conn: &Conn, capabilities: &[String]) {
        let withdrawn = |_: &String, call: &mut Call| {
            call.conn.is(conn) && !capabilities.contains(&call.capability)
        };
        for (id, call) in self.calls.extract_if(withdrawn) {
            call.cancel.send(text(&ToAdapter::Cancel { id: &id }));
            let _ = call.answer.send(InvokeOutcome::Error(error(
                "disabled",
                "it was turned off during the action, which may be partly done",
            )));
        }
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

    fn may_answer(&self, conn: &Conn) -> bool {
        self.active
            .values()
            .any(|lease| lease.conn.is(conn) && lease.may_answer)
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
        let (slot, cancel) = (conn.slot()?, conn.slot()?);
        slot.send(text(&ToAdapter::Invoke(invoke)));
        let (answer, receiver) = oneshot::channel();
        self.sent.insert(invoke.id.clone(), Instant::now());
        let call = Call {
            conn,
            capability: invoke.capability.clone(),
            cancel,
            answer,
        };
        self.calls.insert(invoke.id.clone(), call);
        Ok(receiver)
    }

    /// Does nothing if the call has ended.
    pub fn cancel(&mut self, id: &str) {
        if let Some(call) = self.calls.remove(id) {
            call.cancel.send(text(&ToAdapter::Cancel { id }));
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
    async fn receive(&self, message: &str) -> bool {
        let Self(mesh, conn) = self;
        let may_answer = mesh.adapters.lock().unwrap().may_answer(conn);
        if may_answer && let Ok(message) = serde_json::from_str::<FromAdapter>(message) {
            mesh.adapters.lock().unwrap().finish(conn, message.result);
            return true;
        }
        if message.len() > MAX_REGISTRATION {
            return false;
        }
        let Ok(r) = serde_json::from_str::<AdapterRegisterRequest>(message) else {
            return false;
        };
        let ack = serde_json::json!({"leaseGen":r.lease_gen,"ok":true});
        // Many registrations in a row wait here until their ACKs are out.
        let Ok(slot) = conn.out.clone().reserve_owned().await else {
            return false;
        };
        {
            let mut adapters = mesh.adapters.lock().unwrap();
            // Under one lock, so that no call comes before the ACK.
            if !adapters.register(conn, r) {
                return false;
            }
            slot.send(text(&ack));
        }
        mesh.topology_wake.notify_one();
        true
    }
}

/// Ends if the adapter does not read. Its calls could wait for minutes before
/// they learn that.
async fn write(
    mut sink: impl Sink<Message> + Unpin,
    mut messages: mpsc::Receiver<Message>,
    limit: Duration,
) {
    while let Some(message) = messages.recv().await {
        match tokio::time::timeout(limit, sink.send(message)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => break,
            Err(_) => {
                tracing::warn!("disconnected an adapter that does not read");
                break;
            }
        }
    }
}

/// Agents may not take the place of the app. This catches one that tries, not a
/// process that hides, as `refuse_worker` does. What `open` starts on macOS is
/// a child of launchd in the session of launchd, so it is in no pane.
async fn refuse_agent(m: &Mesh, caller: Caller) -> anyhow::Result<()> {
    let Some(pid) = caller.and_then(|Extension(info)| info.0.pid) else {
        return Ok(());
    };
    if m.db(move |m| m.caller_is_worker(pid)).await? || m.caller_pane(pid).await?.is_some() {
        return Err(refusal(
            StatusCode::FORBIDDEN,
            "a process in an Axon pane or of a worker cannot be an adapter. Start the app with `open`",
        ));
    }
    Ok(())
}

pub(super) async fn upgrade(
    State(m): State<Mesh>,
    caller: Caller,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    refuse_agent(&m, caller).await?;
    Ok(ws
        .max_message_size(MAX_MESSAGE)
        .on_upgrade(move |socket| async move {
            let mut stop = m.stop.clone();
            let (conn, mut revoked, messages) = Conn::new();
            let guard = Registration(m, conn);
            let (sink, mut stream) = socket.split();
            let read = async {
                while let Some(Ok(msg)) = stream.next().await {
                    match msg {
                        Message::Text(text) if !guard.receive(&text).await => break,
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            };
            // Apart from reading: an adapter that sends a picture may not read
            // until it is done.
            let write = write(sink, messages, WRITE_TIMEOUT);
            // Cancellation also interrupts an ACK blocked on a slow socket.
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => {}
                _ = revoked.changed() => {}
                _ = read => {}
                _ = write => {}
            }
        }))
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

    fn next(messages: &mut mpsc::Receiver<Message>) -> serde_json::Value {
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
    fn calls_end_with_their_capability() {
        let mut registry = Registry::default();
        let (conn, revoked, mut messages) = Conn::new();
        assert!(registry.register(&conn, desktop("nekox", 1)));
        let mut ended = registry.call(&invoke("1")).ok().unwrap();
        next(&mut messages);
        // The same capability again changes nothing.
        assert!(registry.register(&conn, desktop("nekox", 1)));
        assert!(ended.try_recv() == Err(oneshot::error::TryRecvError::Empty));

        assert!(registry.register(&conn, registration("nekox", 1, "a")));
        let Ok(InvokeOutcome::Error(error)) = ended.try_recv() else {
            panic!("the caller still waits");
        };
        assert_eq!(error.code, "disabled");
        assert_eq!(next(&mut messages), json!({"cancel": {"id": "1"}}));
        assert_eq!(code(registry.call(&invoke("2"))), "unavailable");
        // What it answers late is an answer still, however often it registers.
        assert!(registry.register(&conn, registration("nekox", 1, "b")));
        assert!(registry.may_answer(&conn));
        registry.finish(&conn, result("1"));
        assert!(!*revoked.borrow());
        // Not so for one that never had a capability.
        let (other, _, _other) = Conn::new();
        assert!(registry.register(&other, registration("tabs", 1, "c")));
        assert!(!registry.may_answer(&other));
    }

    #[test]
    fn an_adapter_that_does_not_read_gets_no_more_calls() {
        let mut registry = Registry::default();
        let (conn, _, mut messages) = Conn::new();
        assert!(registry.register(&conn, desktop("nekox", 1)));
        // Every caller gives up at once, so `MAX_CALLS` is never reached.
        let mut sent = 0;
        let refused = loop {
            let id = sent.to_string();
            match registry.call(&invoke(&id)) {
                Ok(_) => registry.cancel(&id),
                Err(error) => break error,
            }
            sent += 1;
            assert!(sent <= MAX_QUEUE, "the queue has no end");
        };
        assert_eq!(refused.code, "busy");
        assert!(registry.calls.is_empty());
        // Every `cancel` got through, and there is room again.
        for id in 0..sent {
            assert_eq!(next(&mut messages)["invoke"]["id"], id.to_string());
            assert_eq!(next(&mut messages)["cancel"]["id"], id.to_string());
        }
        assert!(messages.try_recv().is_err());
        assert!(registry.call(&invoke("again")).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn an_adapter_that_does_not_read_is_disconnected() {
        let (conn, _, messages) = Conn::new();
        conn.slot().ok().unwrap().send(Message::Text("1".into()));
        // A sink that never has room.
        let stuck = futures_util::sink::unfold((), |(), _: Message| {
            std::future::pending::<Result<(), std::convert::Infallible>>()
        });
        let start = tokio::time::Instant::now();
        write(Box::pin(stuck), messages, WRITE_TIMEOUT).await;
        assert_eq!(start.elapsed(), WRITE_TIMEOUT);
        assert_eq!(conn.slot().err().unwrap().code, "unavailable");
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
