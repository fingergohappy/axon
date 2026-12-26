//! A Claude stand-in on a real PTY, for tests of delivery. It records every
//! byte that it receives, and reports only what a test makes it report.
use std::{path::PathBuf, time::Duration};

use anyhow::{Result, ensure};
use axon_dispatch::{SessionService, WorkspaceTreeService};
use axon_mux::{Mux, SpawnRequest};
use axon_proto::{
    address::PaneKey,
    v1::{ProviderId, SessionStatus},
    v2::{DispatchDeliveryMode, DispatchRequest, ShimHandshake},
};

use crate::Mesh;

pub(crate) struct AgentFixture {
    pub mesh: Mesh,
    pub sender: PaneKey,
    pub pane: axon_dispatch::tree::PaneInstance,
    tty: String,
    received: PathBuf,
    _stop: tokio::sync::watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

impl AgentFixture {
    pub async fn new() -> Result<Self> {
        Self::of("claude").await
    }

    pub async fn of(program: &str) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let agent = dir.path().join(program);
        crate::tests::copy_cat(&agent)?;
        let root = dir.path().display();
        let mut cfg: crate::NodeConfig = format!(
            "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{root}\"]\ndb_path = \"{root}/axon.db\"\nunix_socket = \"{root}/axon.sock\"\n"
        )
        .parse()?;
        cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
        cfg.db_path = crate::expand(&cfg.db_path)?;
        let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
        let mux = axon_mux::NativePtyBackend::new(
            &cfg.node_id,
            dir.path().join("shims"),
            &cfg.unix_socket,
            crate::tests::axon_test_binary()
                .to_string_lossy()
                .into_owned(),
        )?;
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _) = Mesh::new(cfg, Default::default(), store, channels, mux, stop_rx, None)?;

        let tree = WorkspaceTreeService::new(mesh.store.clone());
        let sender =
            tree.create_initial_window("s", Some("default"), "ws", "sender", "p-sender", (80, 24))?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
            max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION,
            boot_id: axon_mux::boot_id(),
            pane_id: "p-sender".into(),
            instance_id: sender.instance_id.clone(),
            child_pid: 1234,
            child_start_time: 1,
            control_gen: 1,
            output_offset: 0,
        })?;
        let target = tree.create_window("s", "wt", "target", "p-target")?;
        let (tty_file, received) = (dir.path().join("tty"), dir.path().join("in"));
        let hello = mesh
            .mux
            .spawn_pane(SpawnRequest {
                pane_id: "p-target".into(),
                instance_id: target.instance_id.clone(),
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!(
                        "tty > '{}'; stty raw -echo; exec '{}' > '{}'",
                        tty_file.display(),
                        agent.display(),
                        received.display()
                    ),
                ],
                env: Default::default(),
                cwd: Some(dir.path().to_path_buf()),
                cols: 80,
                rows: 24,
            })
            .await?;
        tree.mark_live(&hello)?;
        let pane = tree.instance(&target.instance_id)?;
        let mut tty = String::new();
        for _ in 0..100 {
            tty = std::fs::read_to_string(&tty_file).unwrap_or_default();
            if received.is_file() && !tty.trim().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ensure!(received.is_file(), "the agent stand-in did not start");
        Ok(Self {
            mesh,
            sender: sender.pane_key,
            pane,
            tty: tty.trim().into(),
            received,
            _stop: stop,
            _dir: dir,
        })
    }

    /// The agent reports this status through a hook.
    pub fn report(&self, status: SessionStatus) -> Result<()> {
        let sessions = SessionService::new(self.mesh.store.clone());
        let mut record = match sessions.by_instance(self.pane.instance_id.as_str())? {
            Some(record) => record,
            None => self
                .mesh
                .providers
                .new_session(&self.pane, ProviderId::Claude)?,
        };
        record.session.status = status;
        record.state_known = true;
        self.mesh.note_status(&record)?;
        Ok(sessions.upsert(&record)?)
    }

    /// The agent runs its hook.
    pub fn hook(&self, payload: serde_json::Value) -> Result<()> {
        ensure!(
            crate::runtime::hook_from_agent(&self.mesh, &self.pane, payload)?,
            "the hook was ignored"
        );
        Ok(())
    }

    pub fn status(&self) -> Result<SessionStatus> {
        Ok(SessionService::new(self.mesh.store.clone())
            .by_instance(self.pane.instance_id.as_str())?
            .expect("a session")
            .session
            .status)
    }

    /// The user presses keys in a client.
    pub async fn keys(&self, bytes: &str) -> Result<()> {
        self.mesh
            .note_input(&self.pane.instance_id, bytes.as_bytes())
            .await?;
        // Let the background work begin, then wait for its turn.
        tokio::task::yield_now().await;
        self.mesh.db(|_| Ok(())).await
    }

    /// The agent draws something.
    pub async fn draw(&self, text: &str) -> Result<()> {
        use std::io::Write;
        let mut tty = std::fs::OpenOptions::new().write(true).open(&self.tty)?;
        write!(tty, "\x1b[2J\x1b[H{}", text.replace('\n', "\r\n"))?;
        let last = text.trim_end().lines().last().unwrap_or_default();
        for _ in 0..100 {
            let screen = self.mesh.mux.peek_capture("p-target", 40, false).await?;
            if screen.contains(last) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::bail!("{last:?} did not appear")
    }

    /// Everything the agent has received, once it stopped growing.
    pub async fn received(&self) -> Result<String> {
        tokio::time::sleep(Duration::from_millis(150)).await;
        self.received_now()
    }

    pub fn received_now(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&std::fs::read(&self.received)?).into_owned())
    }

    /// Try to deliver. The agent reports a message that arrives, as it does
    /// if its hooks work.
    pub async fn deliver(&self) -> Result<bool> {
        let before = self.received().await?.len();
        let work = self.mesh.deliver_pane(&self.pane.pane_key, &[]);
        tokio::pin!(work);
        let mut reported = false;
        loop {
            tokio::select! {
                done = &mut work => return done,
                text = self.received(), if !reported => {
                    if let Some(prompt) = text?[before..].strip_suffix("\x1b[201~\r") {
                        self.hook(serde_json::json!({
                            "hook_event_name": "UserPromptSubmit",
                            "prompt": prompt.trim_start_matches("\x1b[200~"),
                        }))?;
                        reported = true;
                    }
                }
            }
        }
    }

    pub fn dispatch(&self, id: &str, mode: DispatchDeliveryMode) -> Result<DispatchRequest> {
        Ok(DispatchRequest {
            dispatch_id: id.into(),
            target: self.pane.pane_key.clone(),
            round: Some(1),
            channel_id: Some("origin/ch-1".parse()?),
            doc_path: None,
            headline: "work".into(),
            delivery_mode: mode,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: "origin".into(),
            sender_pane_key: Some(self.sender.clone()),
        })
    }

    pub async fn close(self) {
        let _ = self
            .mesh
            .mux
            .kill_pane_tree("p-target", &self.pane.instance_id, Duration::from_secs(2))
            .await;
    }
}
