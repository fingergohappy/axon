//! Runs headless workers: one process per turn, each writing its JSON stream
//! into a file. The process does not depend on this daemon. After a restart
//! the daemon picks the file up where it stopped reading.
mod steps;
#[cfg(test)]
mod tests;
mod text;

use axon_proto::words;
use std::{
    collections::{HashMap, HashSet},
    io::Write,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, anyhow, bail};
use axon_dispatch::{
    DispatchService, Error, HeadlessService, OutboxService,
    headless::{NewWorker, Turn, TurnOutcome, TurnProcess, Worker},
    watchdog::redact_line,
};
use axon_proto::{
    address::{ChannelId, PaneKey},
    auth::sha256_hex,
    headless::{CreateWorkerRequest, WorkerState, WorkerSummary, WorkersResponse},
    topology::PeekResponse,
    v2::{
        ChannelAppendKind, ChannelAppendRequest, DispatchDeliveryMode, DispatchReceipt,
        DispatchRequest, DispatchStatus as Status,
    },
};
use axon_providers::headless::{
    StreamParser, TurnCommand, TurnRequest, WorkerEvent, config_dir_env, inherits_env,
    provider_name, resolve_headless_env, turn_command, valid_launch_option,
};
use axum::{
    Extension, Json,
    extract::{ConnectInfo, Path as UrlPath, Query, State},
};
use chrono::Utc;
use futures_util::future::join_all;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    io::AsyncReadExt,
    sync::Notify,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, timeout},
};
use tracing::warn;

use crate::{Api, LocalPeer, Mesh, auth::Sender};
use steps::Steps;
use text::Ended;

const POLL: Duration = Duration::from_millis(200);
const SAVE_EVERY: Duration = Duration::from_secs(2);
const KILL_GRACE: Duration = Duration::from_secs(2);
const STOP_WAIT: Duration = Duration::from_secs(6);
/// A channel owner that takes longer would also exceed the dispatch RPC.
const READ_CHANNEL: Duration = Duration::from_secs(5);
/// Builds and test runs are often silent, so a running tool gets longer than
/// the stall timeout of the dispatch.
const TOOL_QUIET: Duration = Duration::from_secs(30 * 60);
const MAX_LINE: usize = 32 * 1024 * 1024;
const MAX_STDERR: u64 = 4096;

pub(crate) struct Headless {
    wake: Notify,
    stops: Mutex<HashMap<PaneKey, Arc<Notify>>>,
    /// Fresher than the database while a turn runs.
    live: Mutex<HashMap<PaneKey, Steps>>,
    tool_quiet: Duration,
}

impl Default for Headless {
    fn default() -> Self {
        Self {
            wake: Notify::new(),
            stops: Mutex::default(),
            live: Mutex::default(),
            tool_quiet: std::env::var("AXON_WORKER_TOOL_QUIET_SECS")
                .ok()
                .and_then(|value| value.trim().parse().ok())
                .filter(|&secs| secs > 0)
                .map_or(TOOL_QUIET, Duration::from_secs),
        }
    }
}

/// Input, output and error stream of one turn.
struct Files {
    dir: PathBuf,
    input: PathBuf,
    output: PathBuf,
    errors: PathBuf,
}

impl Files {
    fn new(mesh: &Mesh, key: &PaneKey, dispatch_id: &str) -> Self {
        let dir = mesh.worker_dir(key);
        let path = |ext: &str| dir.join(format!("{dispatch_id}.{ext}"));
        Self {
            input: path("in"),
            output: path("ndjson"),
            errors: path("err"),
            dir,
        }
    }

    /// Only the latest turn is kept for inspection.
    fn prepare(&self, stdin: &str) -> Result<()> {
        let _ = std::fs::remove_dir_all(&self.dir);
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.dir)?;
        Ok(Self::create(&self.input)?.write_all(stdin.as_bytes())?)
    }

    fn create(path: &Path) -> std::io::Result<std::fs::File> {
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(path)
    }

    /// Time since either stream grew. Taken from the files, so that it also
    /// counts the time in which no daemon was running.
    fn quiet_for(&self) -> Duration {
        [&self.output, &self.errors]
            .into_iter()
            .filter_map(|path| std::fs::metadata(path).ok()?.modified().ok())
            .max()
            .and_then(|at| SystemTime::now().duration_since(at).ok())
            .unwrap_or_default()
    }

    fn error_tail(&self) -> String {
        use std::io::{Read, Seek, SeekFrom};
        let read = || -> std::io::Result<Vec<u8>> {
            let mut file = std::fs::File::open(&self.errors)?;
            let len = file.metadata()?.len();
            file.seek(SeekFrom::Start(len.saturating_sub(MAX_STDERR)))?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok(bytes)
        };
        String::from_utf8_lossy(&read().unwrap_or_default()).into_owned()
    }
}

/// Incremental reader of the output file. `consumed` covers complete lines and
/// what was skipped, so everything before it is dealt with.
struct Stream {
    parser: StreamParser,
    steps: Steps,
    file: Option<tokio::fs::File>,
    pending: Vec<u8>,
    /// Inside of a line that is too long to keep.
    skipping: bool,
    /// Up to here the steps are already recorded.
    recorded: u64,
    consumed: u64,
    session: Option<String>,
    /// The model answered or acted, so the session holds the prompt.
    answered: bool,
}

impl Stream {
    fn new(worker: &Worker, turn: &Turn) -> Self {
        Self {
            parser: StreamParser::new(worker.summary.provider),
            steps: Steps::decode(&worker.steps_json),
            file: None,
            pending: Vec::new(),
            skipping: false,
            recorded: turn.read_offset,
            consumed: 0,
            session: None,
            answered: false,
        }
    }

    /// Returns true if there was anything new.
    async fn read(&mut self, path: &Path) -> std::io::Result<bool> {
        let mut file = match self.file.take() {
            Some(file) => file,
            None => match tokio::fs::File::open(path).await {
                Ok(file) => file,
                // Deleted by hand. The turn still ends with its process.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(error),
            },
        };
        let mut grew = false;
        let mut chunk = vec![0; 64 * 1024];
        loop {
            let n = file.read(&mut chunk).await?;
            if n == 0 {
                self.file = Some(file);
                return Ok(grew);
            }
            grew = true;
            self.feed(&chunk[..n]);
        }
    }

    fn feed(&mut self, bytes: &[u8]) {
        let mut scan = self.pending.len();
        let mut start = 0;
        self.pending.extend_from_slice(bytes);
        while let Some(len) = self.pending[scan..].iter().position(|&b| b == b'\n') {
            let end = scan + len;
            let line = String::from_utf8_lossy(&self.pending[start..end]).into_owned();
            self.consumed += (end + 1 - start) as u64;
            start = end + 1;
            scan = start;
            if !std::mem::take(&mut self.skipping) {
                self.line(&line);
            }
        }
        self.pending.drain(..start);
        if self.pending.len() > MAX_LINE {
            self.consumed += self.pending.len() as u64;
            self.pending.clear();
            self.skipping = true;
        }
    }

    /// A process that died may leave its last line without a newline.
    fn finish(&mut self) {
        let rest = std::mem::take(&mut self.pending);
        if !rest.is_empty() && !self.skipping {
            self.consumed += rest.len() as u64;
            self.line(&String::from_utf8_lossy(&rest));
        }
    }

    fn line(&mut self, line: &str) {
        for event in self.parser.push_line(line) {
            match &event {
                WorkerEvent::SessionStarted { session_id } => {
                    self.session = Some(session_id.clone());
                }
                WorkerEvent::ToolActivity { .. } | WorkerEvent::AssistantOutput { .. } => {
                    self.answered = true;
                }
                WorkerEvent::TurnCompleted(result) => self.answered |= result.ok,
                WorkerEvent::ProcessExited { .. } => {}
            }
            // A restarted daemon reads the file again only to rebuild the
            // parser. Those steps are already stored.
            if self.consumed > self.recorded {
                self.steps.event(&event);
            }
        }
    }
}

impl Mesh {
    fn worker_dir(&self, key: &PaneKey) -> PathBuf {
        let base = Path::new(&self.config.db_path)
            .parent()
            .unwrap_or(Path::new("."));
        base.join("workers").join(key.pane_id())
    }

    fn worker_stop(&self, key: &PaneKey) -> Arc<Notify> {
        self.headless
            .stops
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone()
    }

    /// Whether `pid` belongs to a running turn: as a descendant, or through
    /// the session of the turn when its parent has already exited.
    pub(crate) fn caller_is_worker(&self, pid: u32) -> Result<bool> {
        let running = HeadlessService::new(self.store.clone()).running()?;
        if running.is_empty() {
            return Ok(false);
        }
        let (mut chain, sid) = axon_mux::process_ancestors(pid);
        chain.extend(sid.and_then(|sid| Some((sid, axon_mux::read_start_time(sid)?))));
        let boot = axon_mux::boot_id();
        Ok(running.iter().any(|(_, turn)| {
            turn.process
                .as_ref()
                .is_some_and(|p| p.boot_id == boot && chain.contains(&(p.pid, p.start_time)))
        }))
    }

    /// Keeps a worker from starting windows or other workers, which would
    /// outlive its turn with nobody to report to. This catches a model that
    /// tries, not a process that hides: it runs as the same user.
    pub(crate) async fn refuse_worker(
        &self,
        caller: Caller,
        parent: Option<&PaneKey>,
    ) -> Result<()> {
        let nested = parent.is_some_and(PaneKey::is_worker)
            || match caller.and_then(|Extension(info)| info.0.pid) {
                Some(pid) => self.db(move |m| m.caller_is_worker(pid)).await?,
                None => false,
            };
        if nested {
            bail!(
                "a headless worker cannot start windows or other workers. End the turn with QUESTION: and let the lead do it"
            );
        }
        Ok(())
    }

    /// Accept a dispatch for a local worker.
    pub(crate) async fn submit_worker(&self, req: &DispatchRequest) -> Result<DispatchReceipt> {
        let request = req.clone();
        let known = self
            .db(move |m| Ok(HeadlessService::new(m.store.clone()).check(&request)))
            .await?;
        let mut receipt = match known {
            Ok(Some(receipt)) => receipt,
            Err(Error::NotFound) => {
                let request = req.clone();
                return self
                    .db(move |m| Ok(DispatchService::new(m.store.clone()).submit(&request, None)?))
                    .await;
            }
            Err(error) => return Err(error.into()),
            Ok(None) => {
                let channel = req.channel_id.clone().context("missing channel")?;
                let document = timeout(READ_CHANNEL, self.read_channel(&channel))
                    .await
                    .unwrap_or_else(|_| Err(anyhow!("timed out")))
                    .map_err(|error| {
                        warn!(%channel, %error, "cannot read the task of a worker");
                        // A transport error can name internal addresses.
                        match error.downcast_ref::<Error>() {
                            Some(error) => anyhow!("cannot read channel {channel}: {error}"),
                            None => anyhow!("cannot read channel {channel} from its owner"),
                        }
                    })?;
                let request = req.clone();
                self.db(move |m| {
                    Ok(HeadlessService::new(m.store.clone()).submit(&request, &document)?)
                })
                .await?
            }
        };
        self.headless.wake.notify_one();
        // Usually a slot is free. Then the caller learns that it runs.
        for _ in 0..100 {
            if receipt.status != Status::Queued {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
            let id = req.dispatch_id.clone();
            receipt = self
                .db(move |m| Ok(DispatchService::new(m.store.clone()).receipt(&id)?))
                .await?;
        }
        Ok(receipt)
    }

    async fn read_channel(&self, id: &ChannelId) -> Result<String> {
        if id.owner_node_id() == self.store.owner() {
            let id = id.clone();
            self.db(move |m| Ok(m.channels.read(&id)?)).await
        } else {
            self.get(id.owner_node_id(), &format!("/peer/v1/channels/{id}"))
                .await
        }
    }

    pub(crate) async fn headless(&self) {
        let mut tick = interval(Duration::from_secs(3));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut stop = self.stop.clone();
        let mut jobs = JoinSet::new();
        let mut active: HashMap<tokio::task::Id, String> = HashMap::new();
        let mut pruned: Option<Instant> = None;
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => break,
                Some(joined) = jobs.join_next_with_id() => {
                    let (id, result) = match joined {
                        Ok((id, result)) => (id, result),
                        Err(error) => (error.id(), Err(anyhow!("{error}"))),
                    };
                    let dispatch = active.remove(&id).unwrap_or_default();
                    if let Err(error) = result {
                        // The turn is still marked as running, so the next
                        // tick follows it again.
                        warn!(%error, %dispatch, "headless turn interrupted");
                        continue;
                    }
                }
                _ = tick.tick() => {}
                _ = self.headless.wake.notified() => {}
            }
            let capacity = self.config.max_headless_workers;
            let found = self
                .db(move |m| {
                    let service = HeadlessService::new(m.store.clone());
                    let orphans = service.running()?;
                    Ok((orphans, service.claim(capacity)?))
                })
                .await;
            let (running, claimed) = match found {
                Ok(found) => found,
                Err(error) => {
                    warn!(%error, "cannot scan headless turns");
                    continue;
                }
            };
            let followed: HashSet<String> = active.values().cloned().collect();
            let orphans = running
                .into_iter()
                .filter(|(_, turn)| !followed.contains(&turn.request.dispatch_id));
            for (worker, turn) in orphans.chain(claimed).collect::<Vec<_>>() {
                let mesh = self.clone();
                let id = turn.request.dispatch_id.clone();
                let job = jobs.spawn(async move { mesh.run_turn(worker, turn).await });
                active.insert(job.id(), id);
            }
            if pruned.is_none_or(|at| at.elapsed() > Duration::from_secs(3600)) {
                pruned = Some(Instant::now());
                self.prune_workers().await;
            }
        }
        // Followers save their position and return. The processes go on.
        let _ = timeout(Duration::from_secs(4), async {
            while jobs.join_next().await.is_some() {}
        })
        .await;
    }

    async fn prune_workers(&self) {
        let now = Utc::now().timestamp();
        let removed = self
            .db(move |m| {
                let keys = HeadlessService::new(m.store.clone()).prune(now)?;
                for key in &keys {
                    let _ = std::fs::remove_dir_all(m.worker_dir(key));
                }
                Ok(keys)
            })
            .await;
        match removed {
            Ok(keys) => {
                let mut stops = self.headless.stops.lock().unwrap();
                for key in keys {
                    stops.remove(&key);
                }
            }
            Err(error) => warn!(%error, "cannot remove old headless workers"),
        }
    }

    /// Start the CLI behind a gate. It runs once a line arrives on stdin, and
    /// never if this daemon dies before that. So a turn without a recorded
    /// process has certainly not begun. Neither `exec` changes the PID.
    fn launch(&self, worker: &Worker, turn: &Turn, files: &Files) -> Result<(Child, TurnProcess)> {
        const GATE: &str = r#"read -r go && exec "$@" <"$0""#;
        let info = &worker.summary;
        let prompt = text::prompt(worker, turn);
        let TurnCommand { argv, stdin } = turn_command(&TurnRequest {
            provider: info.provider,
            session_id: info.provider_session_id.as_deref(),
            model: info.model.as_deref(),
            effort: info.effort.as_deref(),
            prompt: &prompt.text,
            long_prompt: &prompt.long,
        })
        .map_err(|error| anyhow!(error))?;
        // Checked on creation, but the directory may be gone by now. The CLI
        // would then start with a fresh, signed-out account.
        let home = std::env::var("HOME").unwrap_or_default();
        let env = resolve_headless_env(info.provider, &worker.env, &home)
            .map_err(|error| anyhow!(error))?;
        if !Path::new(&info.cwd).is_dir() {
            bail!("working directory {} is gone", info.cwd);
        }
        if !on_path(&argv[0]) {
            bail!("{} is not in the PATH of the axon daemon", argv[0]);
        }
        files.prepare(&stdin)?;
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", GATE])
            .arg(&files.input)
            .args(&argv)
            .current_dir(&info.cwd)
            .env_clear()
            .envs(std::env::vars_os().filter(|(key, _)| {
                key.to_str()
                    .is_none_or(|key| inherits_env(info.provider, key))
            }))
            .envs(env)
            .env("PWD", &info.cwd)
            .env("AXON_SOCK", &self.config.unix_socket)
            .env("AXON_PANE_KEY", info.worker_key.to_string())
            .stdin(Stdio::piped())
            .stdout(Files::create(&files.output)?)
            .stderr(Files::create(&files.errors)?);
        // SAFETY: setsid is async-signal-safe and touches no shared state. The
        // session keeps signals to the daemon away from the worker and lets
        // its process tree be ended as a unit.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("cannot run {}", argv[0]))?;
        let Some(start_time) = axon_mux::read_start_time(child.id()) else {
            discard(&mut child);
            bail!("cannot identify the process of {}", argv[0]);
        };
        let process = TurnProcess {
            pid: child.id(),
            start_time,
            boot_id: axon_mux::boot_id(),
        };
        Ok((child, process))
    }

    async fn run_turn(&self, worker: Worker, turn: Turn) -> Result<()> {
        let key = worker.summary.worker_key.clone();
        let id = turn.request.dispatch_id.clone();
        let files = Files::new(self, &key, &id);
        let stop = self.worker_stop(&key);
        // The signal lives in memory. A previous daemon, or a follower that
        // failed, may have missed it.
        let target = key.clone();
        let state = self
            .db(move |m| Ok(HeadlessService::new(m.store.clone()).get(&target)?))
            .await?
            .summary
            .state;
        let stopped = state == WorkerState::Stopped;
        if stopped {
            stop.notify_one();
        }
        let mut stream = Stream::new(&worker, &turn);
        let followed = match turn.process.clone() {
            Some(process) => {
                self.follow_turn(&worker, &turn, &files, &mut stream, None, process, &stop)
                    .await?
            }
            None if stopped => Some(Ended::Stopped),
            // Nothing has started. The next daemon does it.
            None if *self.stop.borrow() => None,
            None => {
                stream.steps.turn(&turn.request.headline);
                match self.launch(&worker, &turn, &files) {
                    Ok((mut child, process)) => {
                        let launched = process.clone();
                        let saved = self
                            .db(move |m| {
                                Ok(
                                    HeadlessService::new(m.store.clone())
                                        .started(&id, &launched)?,
                                )
                            })
                            .await;
                        if let Err(error) = saved {
                            discard(&mut child);
                            return Err(error);
                        }
                        // Fails only if the process is gone, which shows below.
                        let _ = child.stdin.take().map(|mut gate| gate.write_all(b"go\n"));
                        let child = Some(child);
                        self.follow_turn(&worker, &turn, &files, &mut stream, child, process, &stop)
                            .await?
                    }
                    Err(error) => Some(Ended::NotStarted(format!("{error:#}"))),
                }
            }
        };
        match followed {
            Some(ended) => self.conclude(&worker, &turn, &files, stream, &ended).await,
            None => Ok(()),
        }
    }

    /// Read along until the process is gone. None means that this daemon is
    /// shutting down and the turn goes on without it.
    #[allow(clippy::too_many_arguments)]
    async fn follow_turn(
        &self,
        worker: &Worker,
        turn: &Turn,
        files: &Files,
        stream: &mut Stream,
        mut child: Option<Child>,
        process: TurnProcess,
        stop: &Notify,
    ) -> Result<Option<Ended>> {
        let key = &worker.summary.worker_key;
        let mut shutdown = self.stop.clone();
        let mut saved = Instant::now();
        let mut dirty = true;
        let mut reminded = HashSet::new();
        let ended = loop {
            let mut ended = None;
            let mut leaving = false;
            tokio::select! {
                biased;
                _ = stop.notified() => ended = Some(Ended::Stopped),
                _ = shutdown.wait_for(|stopped| *stopped) => leaving = true,
                _ = tokio::time::sleep(POLL) => {
                    ended = exited(child.as_mut(), &process).map(Ended::Exited);
                }
            }
            if leaving {
                stream.read(&files.output).await?;
                self.save(turn, stream).await?;
                return Ok(None);
            }
            let limit = turn.request.max_timeout_sec;
            if ended.is_none()
                && let Some(secs) = limit
                && Utc::now().timestamp() - turn.started_at >= secs as i64
            {
                ended = Some(Ended::TimedOut(secs));
            }
            if matches!(ended, Some(Ended::Stopped | Ended::TimedOut(_))) {
                // This also reaps the child, so do not wait for it again: its
                // PID may already belong to somebody else.
                let report = end_tree(process.clone()).await?;
                if report.partial {
                    warn!(worker = %key, issues = ?report.issues, "headless worker not fully ended");
                }
            }
            if stream.read(&files.output).await? {
                dirty = true;
                self.headless
                    .live
                    .lock()
                    .unwrap()
                    .insert(key.clone(), stream.steps.clone());
            }
            if let Some(ended) = ended {
                break ended;
            }
            if dirty && saved.elapsed() >= SAVE_EVERY {
                self.save(turn, stream).await?;
                saved = Instant::now();
                dirty = false;
            }
            self.remind_if_quiet(turn, files, stream, &mut reminded);
        };
        stream.finish();
        Ok(Some(ended))
    }

    async fn save(&self, turn: &Turn, stream: &Stream) -> Result<()> {
        let id = turn.request.dispatch_id.clone();
        let steps = stream.steps.encode();
        let offset = stream.consumed.max(stream.recorded);
        self.db(move |m| Ok(HeadlessService::new(m.store.clone()).progress(&id, offset, &steps)?))
            .await
    }

    /// A silent process is never ended on a guess. Tell the lead once for each
    /// kind of wait and leave the decision there.
    fn remind_if_quiet(
        &self,
        turn: &Turn,
        files: &Files,
        stream: &Stream,
        reminded: &mut HashSet<&'static str>,
    ) {
        let model = Duration::from_secs(turn.request.stall_timeout_sec);
        let (kind, limit) = if stream.parser.result().is_some() {
            ("exit", model)
        } else if stream.parser.open_tool().is_some() {
            ("tool", model.max(self.headless.tool_quiet))
        } else {
            ("model", model)
        };
        if reminded.contains(kind) || files.quiet_for() < limit {
            return;
        }
        reminded.insert(kind);
        let doing = match (kind, stream.parser.open_tool()) {
            ("exit", _) => words::WORKER_DOES_NOT_EXIT.to_string(),
            (_, Some((tool, ""))) => words::worker_runs(tool),
            (_, Some((tool, what))) => {
                let what: String = redact_line(what).chars().take(80).collect();
                words::worker_runs(format_args!("{tool}: {what}"))
            }
            _ => words::WORKER_AWAITS_MODEL.to_string(),
        };
        let silent = if limit.as_secs() >= 60 {
            words::minutes(limit.as_secs() / 60)
        } else {
            words::seconds(limit.as_secs())
        };
        let target = &turn.request.target;
        let headline = format!(
            "WAIT: [worker] quiet dispatch={} target={target} | {}",
            turn.request.dispatch_id,
            words::worker_is_quiet(doing, silent, target)
        );
        let (mesh, request) = (self.clone(), turn.request.clone());
        // A sleeping host answers late. Following the turn must not wait for it.
        tokio::spawn(async move {
            mesh.notify_lead(&request, &format!("worker-quiet:{kind}"), headline)
                .await;
        });
    }

    async fn conclude(
        &self,
        worker: &Worker,
        turn: &Turn,
        files: &Files,
        mut stream: Stream,
        ended: &Ended,
    ) -> Result<()> {
        let key = &worker.summary.worker_key;
        let id = turn.request.dispatch_id.clone();
        let result = stream.parser.result();
        let mut verdict = text::verdict(
            result.as_ref(),
            ended,
            &stream.parser.failure_hint(),
            &files.error_tail(),
        );
        let usage = result
            .map(|result| result.usage_summary)
            .unwrap_or_default();
        let seconds = (Utc::now().timestamp() - turn.started_at).max(0);
        let fed = verdict.error.is_empty();
        let footer = text::footer(worker, &usage, seconds);
        verdict.body += &footer;
        let session = stream
            .answered
            .then(|| {
                stream
                    .session
                    .take()
                    .or_else(|| worker.summary.provider_session_id.clone())
            })
            .flatten();
        let mut report = ChannelAppendRequest {
            dispatch_id: Some(id.clone()),
            round: turn.request.round,
            section_id: sha256_hex(format!("worker-report:{id}")),
            kind: ChannelAppendKind::Report,
            heading: "## Report".into(),
            body: verdict.body,
            status_line: Some(verdict.status.clone()),
        };
        let channel = worker.summary.channel_id.clone();
        let lead = turn.request.sender_pane_key.clone();
        let mut steps = stream.steps;
        let (mut state, mut error, status) = (verdict.state, verdict.error, verdict.status);
        self.db(move |m| {
            let service = HeadlessService::new(m.store.clone());
            match service.delivered(&id) {
                // Without its dispatch the turn still has to end.
                Ok(()) | Err(Error::NotFound) => {}
                Err(error) => return Err(error.into()),
            }
            // The worker may have replied on its own, and a daemon that died
            // right here has already queued the report. Never send a second.
            let status = match service.own_report(&id)? {
                Some(own) => {
                    if error.is_empty() {
                        state = text::state_of(&own);
                    }
                    own
                }
                None => {
                    let outbox = OutboxService::new(m.store.clone());
                    let now = Utc::now().timestamp();
                    match outbox.enqueue(&channel, &report, lead.as_ref(), now) {
                        Ok(_) => status,
                        // Worth another try. The turn stays open for it.
                        Err(why @ (Error::Sql(_) | Error::Io(_) | Error::Poisoned)) => {
                            return Err(why.into());
                        }
                        Err(why) => {
                            let plain = text::refused(&why.to_string());
                            report.body = plain.body + &footer;
                            report.status_line = Some(plain.status.clone());
                            if let Err(why) = outbox.enqueue(&channel, &report, lead.as_ref(), now)
                            {
                                warn!(dispatch = %id, %why, "a worker turn ends without a report");
                            }
                            (state, error) = (plain.state, plain.error);
                            plain.status
                        }
                    }
                }
            };
            steps.end(&status);
            service.finish(
                &id,
                &TurnOutcome {
                    state,
                    error,
                    session_id: session,
                    fed,
                    steps_json: steps.encode(),
                },
            )?;
            Ok(())
        })
        .await?;
        self.headless.live.lock().unwrap().remove(key);
        self.outbox_wake.notify_one();
        Ok(())
    }

    /// One line into the lead's pane, outside of the report flow. The ID is
    /// derived from the cause, so a repeat is dropped by the receiver.
    async fn notify_lead(&self, req: &DispatchRequest, cause: &str, headline: String) {
        let Some(lead) = req.sender_pane_key.clone() else {
            return;
        };
        let digest = sha256_hex(format!("{cause}:{}", req.dispatch_id));
        let local = lead.node_id() == self.store.owner();
        let prefix = if local { "reply" } else { "notice" };
        let notice = DispatchRequest {
            dispatch_id: format!("{prefix}-{}", &digest[..48]),
            target: lead.clone(),
            round: req.round,
            channel_id: req.channel_id.clone(),
            doc_path: None,
            headline,
            delivery_mode: DispatchDeliveryMode::Queue,
            stall_timeout_sec: 300,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: self.config.node_id.clone(),
            sender_pane_key: None,
        };
        let sent = if local {
            self.submit(&notice).await.map(|_| ())
        } else {
            self.post::<Value>(lead.node_id(), "/peer/v1/dispatch", &notice)
                .await
                .map(|_| ())
        };
        if let Err(error) = sent {
            warn!(%lead, %error, dispatch = %req.dispatch_id, "cannot remind the lead");
        }
    }

    fn new_worker(&self, req: CreateWorkerRequest) -> Result<NewWorker> {
        let node = self.store.owner();
        let (provider, raw) = match (&req.profile, req.provider) {
            (Some(name), None) => {
                if req.config_dir.is_some() {
                    bail!("--config-dir goes with --provider, not with --profile");
                }
                let profile = self.config.worker_profiles.get(name).ok_or_else(|| {
                    let known: Vec<_> = self
                        .config
                        .worker_profiles
                        .keys()
                        .map(String::as_str)
                        .collect();
                    anyhow!(
                        "worker profile {name:?} is not configured on {node} (configured: {})",
                        if known.is_empty() {
                            "none".into()
                        } else {
                            known.join(", ")
                        }
                    )
                })?;
                (profile.provider, profile.env.clone())
            }
            (None, Some(provider)) => {
                let env = match &req.config_dir {
                    Some(dir) => config_dir_env(provider, dir).map_err(|error| anyhow!(error))?,
                    None => Default::default(),
                };
                (provider, env)
            }
            _ => {
                bail!("choose exactly one of --profile and --provider; there is no default account")
            }
        };
        let home = std::env::var("HOME").unwrap_or_default();
        let env = resolve_headless_env(provider, &raw, &home)
            .map_err(|error| anyhow!("{error} (on {node})"))?;
        for option in [&req.model, &req.effort].into_iter().flatten() {
            if !valid_launch_option(option) {
                bail!("invalid model or effort {option:?}");
            }
        }
        // The daemon has a directory of its own, so a relative path would
        // quietly mean another place.
        if !(req.cwd.starts_with('/') || req.cwd == "~" || req.cwd.starts_with("~/"))
            || req.cwd.contains(char::is_control)
        {
            bail!("cwd must be an absolute path or start with ~/");
        }
        let cwd = crate::expand(&req.cwd)?;
        if !Path::new(&cwd).is_dir() {
            bail!("{cwd} is not a directory on {node}");
        }
        let program = provider_name(provider);
        if !on_path(program) {
            bail!("{program} is not in the PATH of the axon daemon on {node}");
        }
        let name = match &req.name {
            Some(raw) => {
                let name = crate::panes::trimmed_name(raw)?;
                axon_dispatch::read_state::validate_display_name(name)?;
                name.to_owned()
            }
            None => String::new(),
        };
        Ok(NewWorker {
            provider,
            profile: req.profile,
            env,
            cwd,
            channel_id: req.channel_id,
            name,
            model: req.model,
            effort: req.effort,
            parent: req.parent_pane_key,
        })
    }

    pub(crate) async fn peek_worker(&self, key: PaneKey, lines: usize) -> Result<PeekResponse> {
        let live = self.headless.live.lock().unwrap().get(&key).cloned();
        let worker = self
            .db(move |m| Ok(HeadlessService::new(m.store.clone()).get(&key)?))
            .await?;
        let steps = live.unwrap_or_else(|| Steps::decode(&worker.steps_json));
        Ok(PeekResponse {
            text: steps.render(&worker, lines),
        })
    }

    /// End a worker for good. Its row stays listed until it is pruned.
    pub(crate) async fn stop_worker(&self, key: PaneKey) -> Result<Value> {
        let target = key.clone();
        let running = self
            .db(move |m| Ok(HeadlessService::new(m.store.clone()).stop(&target)?))
            .await?;
        let mut partial = false;
        if let Some(id) = running {
            self.worker_stop(&key).notify_one();
            let deadline = Instant::now() + STOP_WAIT;
            loop {
                let id = id.clone();
                let ended = self
                    .db(move |m| {
                        let running = HeadlessService::new(m.store.clone()).running()?;
                        Ok(!running.iter().any(|(_, t)| t.request.dispatch_id == id))
                    })
                    .await?;
                partial = !ended;
                if ended || Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        if !partial {
            let _ = std::fs::remove_dir_all(self.worker_dir(&key));
        }
        Ok(json!({"paneKey": key, "partial": partial}))
    }
}

async fn end_tree(process: TurnProcess) -> Result<axon_mux::ReapReport> {
    Ok(tokio::task::spawn_blocking(move || {
        axon_mux::reap::reap_process_tree(process.pid, process.start_time, "", KILL_GRACE)
    })
    .await?)
}

/// End a process that has not passed the gate yet.
fn discard(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

/// How the process ended, or None while it runs.
fn exited(child: Option<&mut Child>, process: &TurnProcess) -> Option<String> {
    if let Some(child) = child {
        return match child.try_wait() {
            Ok(status) => status.map(describe),
            Err(error) => Some(words::worker_exit_unknown(error)),
        };
    }
    // Not our child: a previous daemon started it.
    if process.boot_id != axon_mux::boot_id() {
        return Some(words::WORKER_MACHINE_RESTARTED.into());
    }
    (!axon_mux::is_running(process.pid, process.start_time))
        .then(|| words::WORKER_LOST_EXIT_CODE.into())
}

fn describe(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => words::worker_exit_code(code),
        (None, Some(signal)) => words::worker_signal(signal),
        _ => words::WORKER_UNKNOWN_END.into(),
    }
}

fn on_path(program: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|dir| is_executable(&dir.join(program)))
    })
}

pub(crate) fn is_executable(program: &Path) -> bool {
    std::fs::metadata(program)
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

/// Peer errors normally hide their text. Here it says what to correct, such as
/// the profiles that the other node knows.
pub(crate) fn explain_peer(node: &str, feature: &str, error: anyhow::Error) -> anyhow::Error {
    let Some(http) = error.downcast_ref::<crate::auth::PeerHttpError>() else {
        return error;
    };
    let detail = serde_json::from_str::<Value>(&http.body)
        .ok()
        .and_then(|body| body["error"].as_str().map(str::to_owned));
    match detail {
        Some(detail) if http.status.is_client_error() => PeerRefusal {
            status: http.status,
            text: format!("{node}: {detail}"),
        }
        .into(),
        None if http.status == reqwest::StatusCode::NOT_FOUND => {
            anyhow!("{node} runs an axon without {feature}")
        }
        _ => error,
    }
}

/// A refusal that is safe to show, with its status, such as that of a peer.
#[derive(Debug)]
pub(crate) struct PeerRefusal {
    pub status: reqwest::StatusCode,
    pub text: String,
}

impl std::fmt::Display for PeerRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for PeerRefusal {}

type Peer = Option<Extension<Sender>>;
/// Known only on the private socket of the CLI.
pub(crate) type Caller = Option<Extension<ConnectInfo<LocalPeer>>>;

pub(crate) async fn create(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    UrlPath(host): UrlPath<String>,
    Json(req): Json<CreateWorkerRequest>,
) -> Api<WorkerSummary> {
    m.refuse_worker(caller, req.parent_pane_key.as_ref())
        .await?;
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            m.post(&host, &format!("/peer/v1/machines/{host}/workers"), &req)
                .await
                .map_err(|error| explain_peer(&host, "headless workers", error))?,
        ));
    }
    let worker = m
        .db(move |m| {
            let new = m.new_worker(req)?;
            Ok(HeadlessService::new(m.store.clone()).create(&new)?)
        })
        .await?;
    Ok(Json(worker.summary))
}

#[derive(Deserialize)]
pub(crate) struct ListQuery {
    #[serde(default)]
    local: bool,
}

pub(crate) async fn list(
    State(m): State<Mesh>,
    peer: Peer,
    Query(query): Query<ListQuery>,
) -> Api<WorkersResponse> {
    let (mut workers, peers) = m
        .db(|m| {
            let workers = HeadlessService::new(m.store.clone()).list()?;
            Ok((workers, m.store.peers()?))
        })
        .await?;
    let mut missing = Vec::new();
    if peer.is_none() && !query.local {
        let offline = |node: &String| peers.iter().any(|p| p.id == *node && !p.online);
        let online = m.peers.keys().filter(|node| !offline(node));
        let remote = join_all(online.map(|node| {
            let request = m.get::<WorkersResponse>(node, "/peer/v1/workers");
            async move { (node, timeout(Duration::from_secs(3), request).await) }
        }))
        .await;
        for (node, answer) in remote {
            match answer {
                Ok(Ok(found)) => workers.extend(found.workers),
                // An older axon has none.
                Ok(Err(error))
                    if crate::auth::peer_http_status(&error)
                        == Some(reqwest::StatusCode::NOT_FOUND) => {}
                _ => missing.push(node.clone()),
            }
        }
        workers.sort_by_key(|worker| std::cmp::Reverse(worker.updated_at));
    }
    Ok(Json(WorkersResponse { workers, missing }))
}
