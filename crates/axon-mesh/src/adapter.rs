//! Registers one adapter per upgraded, UID-checked connection. Generation
//! ownership prevents the old socket's EOF from deleting its replacement.
use crate::Mesh;
use axon_proto::v2::{AdapterRegisterRequest, AdapterSurface};
use axum::{
    extract::{
        State,
        ws::{Message, WebSocketUpgrade},
    },
    response::Response,
};
use std::collections::{HashMap, HashSet};
use tokio::sync::watch;

struct Lease {
    request: AdapterRegisterRequest,
    revoke: watch::Sender<bool>,
}

#[derive(Default)]
pub(super) struct Registry {
    active: HashMap<String, Lease>,
    // Keep the high-water mark across disconnects for this daemon's lifetime.
    max_lease_gen: HashMap<String, u64>,
}

impl Registry {
    pub fn surfaces(&self) -> Vec<AdapterSurface> {
        self.active
            .values()
            .flat_map(|lease| lease.request.surfaces.iter().cloned())
            .collect()
    }

    fn register(&mut self, conn: &watch::Sender<bool>, request: AdapterRegisterRequest) -> bool {
        let id = &request.adapter_id;
        let generation = request.lease_gen;
        let max = self.max_lease_gen.get(id).copied().unwrap_or(0);
        let current = self
            .active
            .get(id)
            .is_some_and(|lease| lease.revoke.same_channel(conn));
        // Check revocation under the registry lock too. The old socket may
        // already have decoded another registration when takeover occurs.
        if *conn.borrow() || generation < max || (generation == max && !current) {
            return false;
        }
        let mut used = HashSet::new();
        for (other, lease) in &self.active {
            if other != id {
                if lease.revoke.same_channel(conn) {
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
            revoke: conn.clone(),
        };
        if let Some(old) = self.active.insert(lease.request.adapter_id.clone(), lease)
            && !current
        {
            old.revoke.send_replace(true);
        }
        true
    }

    fn disconnect(&mut self, conn: &watch::Sender<bool>) -> bool {
        let before = self.active.len();
        self.active
            .retain(|_, lease| !lease.revoke.same_channel(conn));
        self.active.len() != before
    }
}

struct Registration(Mesh, watch::Sender<bool>);
impl Drop for Registration {
    fn drop(&mut self) {
        if self.0.adapters.lock().unwrap().disconnect(&self.1) {
            self.0.topology_wake.notify_one();
        }
    }
}

pub(super) async fn upgrade(State(m): State<Mesh>, ws: WebSocketUpgrade) -> Response {
    ws.max_message_size(1024 * 1024)
        .on_upgrade(move |mut socket| async move {
            let mut stop = m.stop.clone();
            let (revoke, mut revoked) = watch::channel(false);
            let guard = Registration(m, revoke);
            let session = async {
                while let Some(Ok(msg)) = socket.recv().await {
                    let Message::Text(text) = msg else {
                        if matches!(msg, Message::Close(_)) {
                            break;
                        }
                        continue;
                    };
                    let Ok(r) = serde_json::from_str::<AdapterRegisterRequest>(&text) else {
                        break;
                    };
                    let ack = serde_json::json!({"leaseGen":r.lease_gen,"ok":true});
                    if !guard.0.adapters.lock().unwrap().register(&guard.1, r) {
                        break;
                    }
                    guard.0.topology_wake.notify_one();
                    if socket
                        .send(Message::Text(ack.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            };
            // Cancellation also interrupts an ACK blocked on a slow socket.
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => {}
                _ = revoked.changed() => {}
                _ = session => {}
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registration(id: &str, generation: u64, surface: &str) -> AdapterRegisterRequest {
        serde_json::from_value(serde_json::json!({
            "adapterId": id, "leaseGen": generation,
            "surfaces": [{"surfaceId": surface, "title": "", "cwd": "/",
                "provider":"shell", "state":"idle",
                "capabilities":{"canInput":true,"canPeek":false,"canResize":true}}]
        }))
        .unwrap()
    }

    #[test]
    fn takeover_revokes_connection_and_fences_reconnects() {
        let mut registry = Registry::default();
        let (old, revoked) = watch::channel(false);
        let (new, _) = watch::channel(false);
        let (retry, _) = watch::channel(false);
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
}
