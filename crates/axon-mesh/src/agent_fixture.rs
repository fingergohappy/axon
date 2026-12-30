//! A Claude stand-in on a real PTY, for tests of delivery. It records every
//! byte that it receives, and reports only what a test makes it report.
use std::{
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{SessionService, WorkspaceTreeService};
use axon_mux::{Mux, SpawnRequest};
use axon_proto::{
    address::PaneKey,
    v1::{ProviderId, SessionStatus},
    v2::{DispatchDeliveryMode, DispatchRequest, ShimHandshake},
};

use crate::Mesh;

/// Ends the stand-in when the test is over, however it ends. A shim outlives
/// the process that started it, so a test that panics or is killed would leave
/// both behind. The shim ends by itself after its agent.
///
/// It is a process of its own, which waits until nobody holds its input open.
/// That also happens when the test process is killed, and dropping it needs no
/// runtime.
struct Undertaker(Child);

impl Undertaker {
    /// The pane may still be starting when the test ends, so its PID can come
    /// late. And the PID may belong to another process by then: only the agent
    /// of this test has the directory of this test in its command.
    const SCRIPT: &str = r#"
        cat > /dev/null
        n=0
        until [ -s "$1/pid" ] || [ $n -ge 20 ]; do sleep 0.1; n=$((n + 1)); done
        pid=$(cat "$1/pid") || exit 0
        case $(/bin/ps -ww -o args= -p "$pid") in *"$1/"*) kill -KILL "$pid" ;; esac
    "#;

    fn new(dir: &Path) -> Result<Self> {
        let child = Command::new("/bin/sh")
            .args(["-c", Self::SCRIPT, "undertaker"])
            .arg(dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            // Ctrl-C in the terminal of cargo must not reach it.
            .process_group(0)
            .spawn()?;
        Ok(Self(child))
    }
}

impl Drop for Undertaker {
    fn drop(&mut self) {
        // This closes its input first.
        let _ = self.0.wait();
    }
}

pub(crate) struct AgentFixture {
    pub mesh: Mesh,
    pub sender: PaneKey,
    pub pane: axon_dispatch::tree::PaneInstance,
    tty: String,
    received: PathBuf,
    _stop: tokio::sync::watch::Sender<bool>,
    // Before the directory, which it reads.
    _undertaker: Undertaker,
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
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let mesh = Self::daemon(cfg, dir.path(), stop_rx)?;
        // On a slow machine a test takes longer than the real time.
        let quiet = &mesh.unreported_quiet_ms;
        quiet.store(3_600_000, std::sync::atomic::Ordering::Relaxed);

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
        let undertaker = Undertaker::new(dir.path())?;
        let hello = mesh
            .mux
            .spawn_pane(SpawnRequest {
                pane_id: "p-target".into(),
                instance_id: target.instance_id.clone(),
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!(
                        "echo $$ > '{}'; tty > '{}'; stty raw -echo; exec '{}' > '{}'",
                        dir.path().join("pid").display(),
                        tty_file.display(),
                        agent.display(),
                        received.display()
                    ),
                ],
                env: [(
                    "CLAUDE_CONFIG_DIR".to_owned(),
                    dir.path().join("config").display().to_string(),
                )]
                .into(),
                cwd: Some(dir.path().to_path_buf()),
                cols: 80,
                rows: 24,
            })
            .await?;
        tree.mark_live(&hello)?;
        let pane = tree.instance(&target.instance_id)?;
        let mut tty = String::new();
        let mut started = false;
        for _ in 0..100 {
            tty = std::fs::read_to_string(&tty_file).unwrap_or_default();
            // The shell opens the file before it becomes the agent.
            let rows = mesh.mux.inspect_pane_processes("p-target").await?;
            let agent = agent.to_string_lossy();
            started = rows.first().is_some_and(|r| r.args.starts_with(&*agent));
            if started && received.is_file() && !tty.trim().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        ensure!(started, "the agent stand-in did not start");
        Ok(Self {
            mesh,
            sender: sender.pane_key,
            pane,
            tty: tty.trim().into(),
            received,
            _stop: stop,
            _undertaker: undertaker,
            _dir: dir,
        })
    }

    fn daemon(
        cfg: crate::NodeConfig,
        dir: &Path,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Mesh> {
        let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
        let mux = axon_mux::NativePtyBackend::new(
            &cfg.node_id,
            dir.join("shims"),
            &cfg.unix_socket,
            crate::tests::axon_test_binary()
                .to_string_lossy()
                .into_owned(),
        )?;
        Ok(Mesh::new(cfg, Default::default(), store, channels, mux, stop, None)?.0)
    }

    /// Another daemon takes the place of this one. The agent goes on.
    pub async fn restart(&mut self) -> Result<()> {
        self.restart_at(chrono::Utc::now()).await
    }

    /// The same, but as if it had started then.
    pub async fn restart_at(&mut self, started: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let cfg = self.mesh.config.clone();
        self.mesh = Self::daemon(cfg, self._dir.path(), self._stop.subscribe())?;
        let mesh = std::sync::Arc::get_mut(&mut self.mesh.0);
        mesh.context("the daemon is in use")?.started = started;
        let shims = self.mesh.mux.reconcile_shims().await?;
        ensure!(shims.live.len() == 1, "the agent is gone: {shims:?}");
        Ok(())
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

    pub fn dir(&self) -> &Path {
        self._dir.path()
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

mod tests {
    use super::*;

    const CHILD: &str = "AXON_FIXTURE_CHILD";

    /// The stand-in and its shim.
    async fn processes(f: &AgentFixture) -> Result<[u32; 2]> {
        let rows = f.mesh.mux.inspect_pane_processes("p-target").await?;
        Ok([rows[0].pid, rows[0].ppid])
    }

    fn running(pid: u32) -> bool {
        let ps = Command::new("/bin/ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps");
        let stat = String::from_utf8_lossy(&ps.stdout).trim().to_owned();
        !stat.is_empty() && !stat.starts_with('Z')
    }

    async fn all_end(pids: [u32; 2]) -> bool {
        for _ in 0..100 {
            if !pids.into_iter().any(running) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Do not leave behind what this test has found.
        for pid in pids {
            // SAFETY: a plain signal to a process that this test has started.
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        }
        false
    }

    #[tokio::test]
    async fn a_test_that_panics_leaves_no_processes() -> Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let test = tokio::spawn(async move {
            let f = AgentFixture::new().await.unwrap();
            let pids = processes(&f).await.unwrap();
            assert!(pids.into_iter().all(running));
            tx.send(pids).unwrap();
            panic!("on purpose");
        });
        let pids = rx.await?;
        assert!(test.await.unwrap_err().is_panic());
        assert!(all_end(pids).await, "still running: {pids:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_test_run_that_is_killed_leaves_no_processes() -> Result<()> {
        if let Some(report) = std::env::var_os(CHILD) {
            let f = AgentFixture::new().await?;
            let [agent, shim] = processes(&f).await?;
            let dir = f.received.parent().unwrap().display();
            std::fs::write(Path::new(&report), format!("{agent} {shim} {dir}\n"))?;
            // Until it is killed, or the test that waits for it has failed.
            tokio::time::sleep(Duration::from_secs(60)).await;
            return Ok(());
        }
        let tmp = tempfile::tempdir()?;
        let report = tmp.path().join("report");
        let mut run = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "agent_fixture::tests::a_test_run_that_is_killed_leaves_no_processes",
            ])
            .env(CHILD, &report)
            .stdout(Stdio::null())
            .process_group(0)
            .spawn()?;
        let mut line = String::new();
        for _ in 0..300 {
            line = std::fs::read_to_string(&report).unwrap_or_default();
            if line.ends_with('\n') || run.try_wait()?.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // The whole group, as when cargo is interrupted.
        // SAFETY: a plain signal to the group of a child that was not reaped.
        unsafe { libc::kill(-(run.id() as i32), libc::SIGKILL) };
        run.wait()?;
        let mut words = line.trim_end().splitn(3, ' ');
        let mut word = || words.next().filter(|word| !word.is_empty());
        let (Some(agent), Some(shim), Some(dir)) = (word(), word(), word()) else {
            anyhow::bail!("the test run did not start its agent: {line:?}");
        };
        let pids = [agent.parse()?, shim.parse()?];
        let ended = all_end(pids).await;
        std::fs::remove_dir_all(dir)?;
        assert!(ended, "still running: {pids:?}");
        Ok(())
    }
}
