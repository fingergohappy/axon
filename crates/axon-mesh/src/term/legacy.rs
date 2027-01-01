//! Adapt JSON sessions to the same shim subscriptions, remote single-hop
//! streams and generation-fenced input as the binary terminal.
use super::*;
use crate::{Api, compat::encode_shortcut_keys, rest};
use axon_proto::{
    address::{validate_id, validate_node_name},
    term_frame::{MAX_COLS, MAX_ROWS, split_history},
    v1::EventEnvelope,
};
use axon_providers::{Shortcut, default_shortcuts};
use axum::{Json, extract::Path};
use base64::{Engine, prelude::BASE64_STANDARD};
use chrono::Utc;
use serde_json::{Value, json};
use std::sync::{RwLock, atomic::AtomicBool};

type Target = (PaneKey, InstanceId);

async fn local(mesh: &Mesh, id: &str) -> Result<Target> {
    use axon_dispatch::sleep::SleepState;
    let mut record = rest::session(mesh, id).await?;
    // The phone does not know of sleep. One that did not wake up is not tried again with each
    // connection.
    let sleeper = mesh.sleeper(&record.pane_key.parse()?).await?;
    if sleeper.is_some_and(|row| row.state != SleepState::Failed) {
        mesh.wake(&record.pane_key.parse()?).await?;
        record = rest::session(mesh, id).await?;
    }
    let key: PaneKey = record.pane_key.parse()?;
    ensure!(
        key.backend() == PaneBackend::Native && key.node_id() == mesh.store.owner(),
        "inactive session"
    );
    let live = mesh.live_pane(&key).await?;
    ensure!(
        live.instance_id.as_str() == record.instance_id,
        "stale session"
    );
    Ok((key, live.instance_id))
}

pub(crate) async fn resolve(State(mesh): State<Mesh>, Path(id): Path<String>) -> Api<Target> {
    Ok(Json(local(&mesh, &id).await?))
}

async fn target(mesh: &Mesh, id: &str) -> Result<Target> {
    let (owner, token) = id
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("missing owner"))?;
    validate_node_name(owner)?;
    validate_id(token)?;
    let (key, launch): Target = if owner == mesh.store.owner() {
        local(mesh, id).await?
    } else {
        mesh.get(owner, &format!("/peer/v1/terminal/{id}")).await?
    };
    ensure!(
        key.node_id() == owner && key.backend() == PaneBackend::Native,
        "wrong terminal"
    );
    Ok((key, launch))
}

pub(crate) struct Frame {
    active: Arc<AtomicBool>,
    event: EventEnvelope,
}

impl Frame {
    // Suppress frames already queued when a client unsubscribes.
    pub(crate) fn current(self) -> Option<EventEnvelope> {
        // A natural close and a simultaneous unsubscribe compete for one
        // final notification. Whichever wins invalidates the other.
        let current = if self.event.event_type == "terminal.closed" {
            self.active.swap(false, Ordering::AcqRel)
        } else {
            self.active.load(Ordering::Acquire)
        };
        current.then_some(self.event)
    }
}

struct Subscription {
    active: Arc<AtomicBool>,
    task: AbortHandle,
    grant: Grant,
    commands: CommandSender,
    shortcuts: Arc<RwLock<Vec<Shortcut>>>,
}

pub(crate) struct Subscriptions {
    tasks: JoinSet<()>,
    routes: HashMap<String, Subscription>,
    out: mpsc::Sender<Frame>,
    budget: Arc<Semaphore>,
}

impl Subscriptions {
    pub(crate) fn new() -> (Self, mpsc::Receiver<Frame>) {
        let (out, rx) = mpsc::channel(4);
        (
            Self {
                tasks: JoinSet::new(),
                routes: HashMap::new(),
                out,
                budget: Arc::new(Semaphore::new(MAX_PAYLOAD_LEN)),
            },
            rx,
        )
    }

    // This runs on the event reader. All DB, shim and peer work lives in
    // the per-session task, cancelled by JoinSet on client disconnect.
    pub(crate) async fn handle(&mut self, mesh: &Mesh, msg: &Value) -> Result<()> {
        while self.tasks.try_join_next().is_some() {}
        let Some(id) = msg["sessionId"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256)
        else {
            return Ok(());
        };
        match msg["type"].as_str() {
            Some("terminal.unsubscribe") => self.cancel(id, "unsubscribed").await?,
            Some("terminal.subscribe") => {
                self.routes.retain(|_, route| !route.task.is_finished());
                if self.routes.contains_key(id) || self.routes.len() >= MAX_STREAMS {
                    return Ok(());
                }
                let (commands, rx) = command_queue();
                let grant = Grant::default();
                let active = Arc::new(AtomicBool::new(true));
                let shortcuts = Arc::new(RwLock::new(default_shortcuts()));
                let link = Link {
                    id: id.into(),
                    out: self.out.clone(),
                    active: active.clone(),
                    shortcuts: shortcuts.clone(),
                };
                let task = self.tasks.spawn(link.run(
                    mesh.clone(),
                    grant.clone(),
                    rx,
                    dimensions(msg).unwrap_or((80, 24)),
                ));
                self.routes.insert(
                    id.into(),
                    Subscription {
                        active,
                        task,
                        grant,
                        commands,
                        shortcuts,
                    },
                );
            }
            Some("terminal.input" | "terminal.resize") => {
                let Some(route) = self.routes.get(id) else {
                    return Ok(());
                };
                let generation = route.grant.load(Ordering::Acquire);
                if generation == 0 {
                    return Ok(());
                }
                let payload = {
                    let shortcuts = route.shortcuts.read().unwrap_or_else(|e| e.into_inner());
                    control(msg, &shortcuts)
                };
                let Some(payload) = payload else {
                    return Ok(());
                };
                let len = match &payload {
                    Payload::Input(bytes) => bytes.len(),
                    _ => 0,
                };
                if let Ok(permit) = self.budget.clone().try_acquire_many_owned(len as u32)
                    && route
                        .commands
                        .try_send(Command {
                            payload,
                            generation,
                            _budget: permit,
                        })
                        .is_ok()
                {
                    return Ok(());
                }
                // Never continue a command after dropping part of its input.
                self.cancel(id, "stream_unavailable").await?;
            }
            _ => {}
        }
        Ok(())
    }

    // The writer drains this bounded FIFO independently. Invalidate queued
    // data first and enqueue the close before accepting another subscription.
    async fn cancel(&mut self, id: &str, reason: &str) -> Result<()> {
        if let Some(route) = self.routes.remove(id)
            && route.active.swap(false, Ordering::AcqRel)
        {
            route.task.abort();
            self.out
                .send(frame(
                    id,
                    Arc::new(AtomicBool::new(true)),
                    "terminal.closed",
                    json!({"reason": reason}),
                ))
                .await?;
        }
        Ok(())
    }
}

fn dimensions(msg: &Value) -> Option<(u16, u16)> {
    let cols = u16::try_from(msg["cols"].as_u64()?).ok()?;
    let rows = u16::try_from(msg["rows"].as_u64()?).ok()?;
    ((1..=MAX_COLS).contains(&cols) && (1..=MAX_ROWS).contains(&rows)).then_some((cols, rows))
}

fn control(msg: &Value, shortcuts: &[Shortcut]) -> Option<Payload> {
    if msg["type"] == "terminal.resize" {
        let (cols, rows) = dimensions(msg)?;
        return Some(Payload::Resize { cols, rows });
    }
    let bytes = if let Some(b64) = msg["dataBase64"].as_str().filter(|s| !s.is_empty()) {
        BASE64_STANDARD.decode(b64).ok()?
    } else {
        let keys: Vec<String> = if msg["keys"].is_null() {
            vec![]
        } else {
            serde_json::from_value(msg["keys"].clone()).ok()?
        };
        encode_shortcut_keys(&keys, msg["text"].as_str().unwrap_or(""), shortcuts).ok()?
    };
    (!bytes.is_empty()).then_some(Payload::Input(bytes))
}

fn frame(id: &str, active: Arc<AtomicBool>, kind: &str, payload: Value) -> Frame {
    Frame {
        active,
        event: EventEnvelope {
            seq: 0,
            ts: Utc::now(),
            event_type: kind.into(),
            session_id: Some(id.into()),
            payload,
        },
    }
}

struct Link {
    id: String,
    out: mpsc::Sender<Frame>,
    active: Arc<AtomicBool>,
    shortcuts: Arc<RwLock<Vec<Shortcut>>>,
}

async fn session_shortcuts(mesh: &Mesh, id: &str) -> Vec<Shortcut> {
    let provider = if let Some((owner, _)) = id.split_once(':') {
        if owner == mesh.store.owner() {
            rest::session(mesh, id)
                .await
                .ok()
                .map(|r| r.session.provider)
        } else {
            mesh.bootstraps
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .kept
                .get(owner)
                .and_then(|b| {
                    b.response
                        .sessions
                        .iter()
                        .find(|s| s.id == id)
                        .map(|s| s.provider)
                })
        }
    } else {
        None
    };
    provider
        .and_then(|p| mesh.providers.registry.get(p))
        .map(|p| p.shortcuts())
        .unwrap_or_else(default_shortcuts)
}

impl Link {
    async fn send(&self, kind: &str, payload: Value) -> Result<()> {
        self.out
            .send(frame(&self.id, self.active.clone(), kind, payload))
            .await?;
        Ok(())
    }

    async fn run(self, mesh: Mesh, grant: Grant, rx: CommandReceiver, size: (u16, u16)) {
        let reason = self
            .bridge(mesh, grant, rx, size)
            .await
            .unwrap_or("terminal_unavailable");
        let _ = self.send("terminal.closed", json!({"reason":reason})).await;
    }

    async fn bridge(
        &self,
        mesh: Mesh,
        grant: Grant,
        rx: CommandReceiver,
        (mut cols, mut rows): (u16, u16),
    ) -> Result<&'static str> {
        let (pane_key, launch) = target(&mesh, &self.id).await?;
        let shortcuts = session_shortcuts(&mesh, &self.id).await;
        *self.shortcuts.write().unwrap_or_else(|e| e.into_inner()) = shortcuts;
        let (out, mut frames) = mpsc::channel(1);
        let stream = Stream {
            id: 1,
            grant: grant.clone(),
            out,
            rx,
        };
        let sub = Subscribe {
            pane_key,
            cols,
            rows,
            is_owner: true,
            hidden: false,
        };
        let mut seq = 0_u64;
        let mut connected = false;
        let run = stream.run(mesh, sub);
        tokio::pin!(run);
        let mut done = false;
        loop {
            let Some((frame, _)) = (tokio::select! {
                _ = &mut run, if !done => { done = true; continue; }
                frame = frames.recv() => frame,
            }) else {
                return Ok("disconnected");
            };
            let (kind, bytes, snapshot) = match frame.payload {
                Payload::StreamState(state) if state.state == StreamStatus::Connected => {
                    ensure!(state.instance_id.as_ref() == Some(&launch), "stale session");
                    connected = true;
                    grant.store(generation(&state), Ordering::Release);
                    continue;
                }
                Payload::StreamState(state) if state.state == StreamStatus::Exited => {
                    return Ok("exited");
                }
                Payload::HydrateSnapshot {
                    cols: c,
                    rows: r,
                    raw_bytes,
                    ..
                } if connected => {
                    (cols, rows) = (c, r);
                    // Phones get every snapshot as JSON, so leave out the scrollback.
                    let bytes = match split_history(&raw_bytes) {
                        Some((head, _, screen)) => [head, screen].concat(),
                        None => raw_bytes,
                    };
                    ("terminal.snapshot", bytes, true)
                }
                Payload::Output(bytes) if connected => ("terminal.output", bytes, false),
                _ => return Ok("disconnected"),
            };
            seq += 1;
            self.send(kind, json!({
                "data": String::from_utf8_lossy(&bytes), "dataBase64": BASE64_STANDARD.encode(&bytes),
                "seqNo": seq, "cols":cols, "rows":rows, "snapshot":snapshot,
                "leaseGranted": grant.load(Ordering::Acquire) != 0,
            })).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(subs: &mut Subscriptions) -> Arc<AtomicBool> {
        let active = Arc::new(AtomicBool::new(true));
        let (commands, _rx) = command_queue();
        subs.routes.insert(
            "s".into(),
            Subscription {
                active: active.clone(),
                commands,
                grant: Grant::default(),
                task: subs.tasks.spawn(std::future::pending()),
                shortcuts: Arc::new(RwLock::new(default_shortcuts())),
            },
        );
        active
    }

    #[tokio::test]
    async fn unsubscribe_and_natural_close_notify_once_in_either_order() {
        for cancel_first in [true, false] {
            let (mut subs, mut rx) = Subscriptions::new();
            let active = route(&mut subs);
            let natural = frame("s", active, "terminal.closed", json!({"reason":"exited"}));
            if cancel_first {
                subs.cancel("s", "unsubscribed").await.unwrap();
                assert!(natural.current().is_none());
                assert!(rx.try_recv().unwrap().current().is_some());
            } else {
                assert!(natural.current().is_some());
                subs.cancel("s", "unsubscribed").await.unwrap();
            }
            assert!(rx.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn cancel_delivers_close_even_with_saturated_output() {
        let (mut subs, mut rx) = Subscriptions::new();
        let active = route(&mut subs);
        let capacity = subs.out.capacity();
        for _ in 0..capacity {
            subs.out
                .try_send(frame("s", active.clone(), "terminal.output", Value::Null))
                .unwrap();
        }
        let drain = async {
            while active.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
            for _ in 0..capacity {
                assert!(rx.recv().await.unwrap().current().is_none());
            }
        };
        let (cancelled, ()) = tokio::join!(subs.cancel("s", "stream_unavailable"), drain);
        cancelled.unwrap();
        let closed = rx.try_recv().unwrap().current().unwrap();
        assert_eq!(closed.event_type, "terminal.closed");
        assert_eq!(closed.payload["reason"], "stream_unavailable");
    }

    #[test]
    fn raw_input_is_lossless_and_invalid_data_never_falls_back_to_text() {
        let defaults = default_shortcuts();
        let mut msg = json!({"type":"terminal.input","dataBase64":"AP8=","text":"ignored"});
        assert_eq!(control(&msg, &defaults), Some(Payload::Input(vec![0, 255])));
        msg["dataBase64"] = json!("!");
        assert!(control(&msg, &defaults).is_none());
    }

    #[test]
    fn invalid_size_cannot_terminate_an_existing_stream() {
        let defaults = default_shortcuts();
        for cols in [0, 513, 65537] {
            assert!(
                control(
                    &json!({"type":"terminal.resize","cols":cols,"rows":32}),
                    &defaults
                )
                .is_none()
            );
        }
    }

    #[test]
    fn terminal_input_maps_shortcut_labels_without_altering_text_or_base64() {
        let defaults = default_shortcuts();
        let nav = control(
            &json!({
                "type": "terminal.input",
                "keys": ["↑", "↓", "↵"]
            }),
            &defaults,
        );
        assert_eq!(nav, Some(Payload::Input(b"\x1b[A\x1b[B\r".to_vec())));

        // Provider-specific shortcuts (e.g. Agy S-Tab / alt_m) map identically to REST /keys.
        let agy_shortcuts = axon_providers::default_registry()
            .get(axon_providers::ProviderId::Agy)
            .unwrap()
            .shortcuts();
        let agy = control(
            &json!({
                "type": "terminal.input",
                "keys": ["S-Tab", "alt_m", "↑", "↵"]
            }),
            &agy_shortcuts,
        );
        assert_eq!(agy, Some(Payload::Input(b"\x1b[Z\x1bm\x1b[A\r".to_vec())));

        // Literal text must NEVER be rewritten by shortcut mapping.
        let literal = control(
            &json!({
                "type": "terminal.input",
                "text": "↑↓↵"
            }),
            &defaults,
        );
        assert_eq!(literal, Some(Payload::Input("↑↓↵".as_bytes().to_vec())));

        // Raw dataBase64 must NEVER be rewritten by shortcut mapping.
        let raw = control(
            &json!({
                "type": "terminal.input",
                "dataBase64": BASE64_STANDARD.encode("↑↓↵")
            }),
            &defaults,
        );
        assert_eq!(raw, Some(Payload::Input("↑↓↵".as_bytes().to_vec())));
    }
}
