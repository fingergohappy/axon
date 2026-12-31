//! M3 accepts sender bindings from Queued onwards and peer observations
//! from Delivered onwards. Journal the original evidence before publishing
//! the receipt, then transfer it to M3 as each operation becomes legal.
use anyhow::Result;
use axon_dispatch::{DispatchService, Store, WatchdogService, watchdog::PeerReconciliation};
use axon_proto::{
    address::InstanceId,
    auth::sha256_hex,
    v2::{
        DispatchReceipt, DispatchRequest, DispatchStatus as Status, PeerHealth,
        WatchdogAlertKind as Kind, WatchdogPushEvent,
    },
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

use crate::Mesh;

#[derive(Serialize, Deserialize)]
pub(super) struct Origin {
    pub sender: Option<InstanceId>,
    /// The task has come from a process in that pane.
    #[serde(default)]
    pub is_proven: bool,
    pub boot_id: String,
}

pub(super) struct Origins<'a> {
    store: &'a Store,
    dir: &'a Path,
}

impl Mesh {
    pub(super) fn origins(&self) -> Origins<'_> {
        Origins {
            store: &self.store,
            dir: Path::new(&self.config.unix_socket).parent().unwrap(),
        }
    }
}

impl Origins<'_> {
    fn path(&self, id: &str) -> PathBuf {
        self.dir.join(format!("origin-{}.json", sha256_hex(id)))
    }

    pub fn remove(&self, id: &str) {
        let _ = fs::remove_file(self.path(id));
    }

    pub fn migrate_sender(
        &self,
        old_pane: &axon_proto::address::PaneKey,
        old_instance: &str,
        new_pane: &axon_proto::address::PaneKey,
        new_instance: &InstanceId,
    ) {
        let Ok(entries) = fs::read_dir(self.dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.starts_with("origin-") || !name_str.ends_with(".json") {
                continue;
            }
            let path = entry.path();
            let Ok(bytes) = fs::read(&path) else {
                continue;
            };
            let Ok((mut req, mut origin)) =
                serde_json::from_slice::<(DispatchRequest, Origin)>(&bytes)
            else {
                continue;
            };
            let mut changed = false;
            if origin
                .sender
                .as_ref()
                .is_some_and(|s| s.as_str() == old_instance)
            {
                origin.sender = Some(new_instance.clone());
                changed = true;
            }
            if req.sender_pane_key.as_ref() == Some(old_pane) && old_pane != new_pane {
                req.sender_pane_key = Some(new_pane.clone());
                changed = true;
            }
            if changed
                && let Ok(mut tmp) = tempfile::NamedTempFile::new_in(self.dir)
                && serde_json::to_writer(&mut tmp, &(req, origin)).is_ok()
                && tmp.as_file().sync_all().is_ok()
            {
                let _ = tmp.persist(&path);
            }
        }
    }

    fn load(&self, id: &str) -> Result<Option<(DispatchRequest, Origin)>> {
        match fs::read(self.path(id)) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    // A signed push may precede the first heartbeat, especially on exit:
    // a closed watch will not be included in the next active receipt list.
    pub fn receive_push(&self, node: &str, push: &WatchdogPushEvent) -> Result<()> {
        let id = &push.alert.dispatch_id;
        let watchdog = WatchdogService::new(self.store.clone());
        if let Some((req, _)) = self.load(id)? {
            if req.target.node_id() != node
                || req.target != push.alert.pane_key
                || req.round != push.round
                || req.dispatch_id != *id
                || push.seq == 0
                || matches!(push.alert.kind, Kind::PeerOffline | Kind::BootIdChanged)
            {
                return Err(axon_dispatch::Error::Forbidden.into());
            }
            let service = DispatchService::new(self.store.clone());
            let mut receipt = service.receipt(id)?;
            // Only an authenticated target may provide the missing launch.
            // M3 checks the stored fingerprint and any existing instance,
            // and still owns promotion from Queued to Delivered and dedup.
            if receipt.status == Status::Unknown {
                receipt.status = Status::Queued;
                receipt.target_instance_id = Some(push.instance_id.clone());
                self.record(&req, &receipt, None)?;
            }
            if receipt.status == Status::Queued {
                receipt.target_instance_id = Some(push.instance_id.clone());
                self.hear(node, &req, &receipt, None)?;
            }
            watchdog.receive_push(node, push)?;
            self.record(&req, &service.receipt(id)?, None)?;
        } else {
            watchdog.receive_push(node, push)?;
        }
        Ok(())
    }

    // Called only on the serialized database executor, in the locked 0700
    // runtime directory. A retry must never reconstruct a missing sender.
    pub fn record(
        &self,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        initial: Option<Origin>,
    ) -> Result<DispatchReceipt> {
        self.keep(req, receipt, initial, None, None)
    }

    /// What `node`, the machine of the target, says about it.
    pub fn hear(
        &self,
        node: &str,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        peer_boot_id: Option<&str>,
    ) -> Result<DispatchReceipt> {
        self.keep(req, receipt, None, peer_boot_id, Some(node))
    }

    fn keep(
        &self,
        req: &DispatchRequest,
        receipt: &DispatchReceipt,
        initial: Option<Origin>,
        peer_boot_id: Option<&str>,
        from: Option<&str>,
    ) -> Result<DispatchReceipt> {
        let service = DispatchService::new(self.store.clone());
        let id = &req.dispatch_id;
        let path = self.path(id);
        if let Some(mut origin) = initial
            && matches!(
                receipt.status,
                Status::Unknown | Status::Queued | Status::Delivered
            )
        {
            if origin.boot_id.is_empty()
                && let Some(peer) = self
                    .store
                    .peers()?
                    .into_iter()
                    .find(|p| p.id == req.target.node_id() && p.online)
            {
                origin.boot_id = peer.boot_id;
            }
            let mut file = tempfile::NamedTempFile::new_in(self.dir)?;
            serde_json::to_writer(&mut file, &(req, &origin))?;
            file.as_file().sync_all()?;
            file.persist(&path)?;
            fs::File::open(self.dir)?.sync_all()?;
        }
        let now = Utc::now().timestamp();
        let saved = match from {
            Some(node) => service.hear_remote(node, req, receipt, now)?,
            None => service.record_remote(req, receipt, now)?,
        };
        if !matches!(saved.status, Status::Queued | Status::Delivered) {
            if saved.status != Status::Unknown && path.try_exists()? {
                fs::remove_file(path)?;
            }
            return Ok(saved);
        }
        let Some((original, mut origin)) = self.load(id)? else {
            return Ok(saved);
        };
        if original != *req {
            return Err(axon_dispatch::Error::Conflict("origin fingerprint changed").into());
        }
        if origin.boot_id.is_empty()
            && let Some(boot) = peer_boot_id.filter(|b| !b.is_empty())
        {
            origin.boot_id = boot.to_owned();
        }
        let watchdog = WatchdogService::new(self.store.clone());
        if let Some(instance) = origin.sender {
            watchdog.watch_sender(id, &instance)?;
            if origin.is_proven {
                watchdog.prove_sender(id)?;
            }
        }
        if saved.status == Status::Delivered {
            if !origin.boot_id.is_empty() {
                let peer = PeerHealth {
                    node_id: req.target.node_id().into(),
                    online: true,
                    boot_id: origin.boot_id,
                    rtt_ms: 0,
                    version: String::new(),
                    updated_at: Utc::now(),
                    error: String::new(),
                };
                watchdog.observe_peer(id, &peer, PeerReconciliation::Pending, now)?;
            }
            fs::remove_file(path)?;
        }
        Ok(saved)
    }

    pub fn reconcile(&self, node: &str, updates: Vec<serde_json::Value>) -> Vec<DispatchRequest> {
        let service = DispatchService::new(self.store.clone());
        let mut newly_unknown = Vec::new();
        for update in updates {
            let (req, receipt) =
                match serde_json::from_value::<(DispatchRequest, DispatchReceipt)>(update) {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::warn!(node, %error, "invalid receipt entry");
                        continue;
                    }
                };
            if req.target.node_id() != node {
                continue;
            }
            // Never import an unsolicited task. Isolate stale fingerprints,
            // unknown IDs and launch conflicts to this individual receipt.
            match service.receipt(&req.dispatch_id) {
                Ok(previous) => match self.hear(node, &req, &receipt, None) {
                    Ok(saved) => {
                        if previous.status == Status::Queued
                            && saved.status == Status::Unknown
                            && !req.dispatch_id.starts_with("reply-")
                        {
                            newly_unknown.push(req);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(node, %error, dispatch = %req.dispatch_id, "receipt reconciliation failed");
                    }
                },
                Err(axon_dispatch::Error::NotFound) => {
                    tracing::debug!(node, dispatch = %req.dispatch_id, "ignoring receipt for unknown or pruned dispatch");
                }
                Err(error) => {
                    tracing::warn!(node, %error, dispatch = %req.dispatch_id, "receipt reconciliation lookup failed");
                }
            }
        }
        newly_unknown
    }
}

#[test]
fn unknown_and_queued_keep_original_launch_and_boot_across_restart() -> Result<()> {
    use axon_proto::v2::WatchdogAlertKind;
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("db");
    let request: DispatchRequest = serde_json::from_value(serde_json::json!({
        "dispatchId":"d1","senderNodeId":"origin","senderPaneKey":"origin:sender",
        "target":"edge:target","channelId":"origin/job","headline":"review"
    }))?;
    let mut receipt = DispatchReceipt {
        dispatch_id: "d1".into(),
        status: Status::Unknown,
        target_instance_id: None,
        target_gate: None,
    };
    {
        let store = Store::open(&db, "origin")?;
        let journal = Origins {
            dir: dir.path(),
            store: &store,
        };
        journal.record(
            &request,
            &receipt,
            Some(Origin {
                is_proven: false,
                sender: Some("old".parse()?),
                boot_id: "first".into(),
            }),
        )?;
        receipt.status = Status::Queued;
        receipt.target_instance_id = Some("target".parse()?);
        journal.record(&request, &receipt, None)?;
    }
    let store = Store::open(&db, "origin")?;
    let journal = Origins {
        dir: dir.path(),
        store: &store,
    };
    let mut bad = request.clone();
    bad.headline = "changed".into();
    receipt.status = Status::Delivered;
    journal.reconcile(
        "edge",
        vec![
            serde_json::Value::Null,
            serde_json::json!([bad, receipt]),
            serde_json::json!([request, receipt]),
        ],
    );
    let watchdog = WatchdogService::new(store);
    watchdog.watch_sender("d1", &"old".parse()?)?;
    assert!(watchdog.watch_sender("d1", &"new".parse()?).is_err());
    let peer = PeerHealth {
        node_id: "edge".into(),
        online: true,
        boot_id: "second".into(),
        rtt_ms: 0,
        version: String::new(),
        updated_at: Utc::now(),
        error: String::new(),
    };
    let alert = watchdog.observe_peer(
        "d1",
        &peer,
        PeerReconciliation::InstanceLive,
        Utc::now().timestamp(),
    )?;
    assert_eq!(alert.unwrap().kind, WatchdogAlertKind::BootIdChanged);
    Ok(())
}

#[test]
fn signed_exit_after_lost_response_binds_only_the_original_sender() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(":memory:", "origin")?;
    let journal = Origins {
        dir: dir.path(),
        store: &store,
    };
    let request: DispatchRequest = serde_json::from_value(serde_json::json!({
        "dispatchId":"lost","senderNodeId":"origin","senderPaneKey":"origin:sender",
        "target":"edge:target","channelId":"origin/job","headline":"review"
    }))?;
    let receipt = DispatchReceipt {
        dispatch_id: "lost".into(),
        status: Status::Unknown,
        target_instance_id: None,
        target_gate: None,
    };
    journal.record(
        &request,
        &receipt,
        Some(Origin {
            is_proven: false,
            sender: Some("first".parse()?),
            boot_id: String::new(),
        }),
    )?;
    let push = WatchdogPushEvent {
        alert: axon_proto::v2::WatchdogAlert {
            dispatch_id: "lost".into(),
            pane_key: request.target,
            kind: Kind::ProcessExited,
            tail_lines: vec![],
            timestamp: Utc::now(),
        },
        instance_id: "target".parse()?,
        round: None,
        seq: 1,
    };
    assert!(journal.receive_push("other", &push).is_err());
    assert_eq!(
        DispatchService::new(store.clone()).receipt("lost")?.status,
        Status::Unknown
    );
    journal.receive_push("edge", &push)?;
    journal.receive_push("edge", &push)?;
    assert!(journal.load("lost")?.is_none());
    let watchdog = WatchdogService::new(store);
    assert_eq!(watchdog.pending()?.len(), 1);
    assert!(
        watchdog
            .watch_sender("lost", &"replacement".parse()?)
            .is_err()
    );
    Ok(())
}
