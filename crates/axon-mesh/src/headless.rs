//! Runs headless workers: one process per turn, each writing its JSON stream
//! into a file. The process does not depend on this daemon. After a restart
//! the daemon picks the file up where it stopped reading.
mod steps;
#[cfg(test)]
mod tests;
mod text;

use std::{
    collections::{HashMap, HashSet},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, anyhow, bail};
use axon_dispatch::{
    DispatchService, Error, HeadlessService, OutboxService,
    headless::{NewWorker, Turn, TurnOutcome, TurnProcess, Worker},
};
use axon_proto::{
    address::{ChannelId, PaneKey},
    auth::sha256_hex,
    headless::{CreateWorkerRequest, WorkerSummary, WorkersResponse},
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
    process::{Child, Command},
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
        std::fs::write(&self.input, stdin)?;
        std::fs::set_permissions(&self.input, std::fs::Permissions::from_mode(0o600))?;
        Ok(())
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

/// Incremental reader of the output file. `consumed` only covers complete
/// lines, so it is a valid place to continue from.
struct Stream {
    parser: StreamParser,
    steps: Steps,
    file: Option<tokio::fs::File>,
    pending: Vec<u8>,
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
            self.line(&line);
        }
        self.pending.drain(..start);
        if self.pending.len() > MAX_LINE {
            self.consumed += self.pending.len() as u64;
            self.pending.clear();
        }
    }

    /// A process that died may leave its last line without a newline.
    fn finish(&mut self) {
        let rest = std::mem::take(&mut self.pending);
        if !rest.is_empty() {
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

    /// The turn whose process is an ancestor of `pid`.
    pub(crate) fn caller_is_worker(&self, pid: u32) -> Result<bool> {
        let running = HeadlessService::new(self.store.clone()).running()?;
        if running.is_empty() {
            return Ok(false);
        }
        let (ancestors, _) = axon_mux::process_ancestors(pid);
        Ok(running.iter().any(|(_, turn)| {
            turn.process
                .as_ref()
                .is_some_and(|p| ancestors.contains(&(p.pid, p.start_time)))
        }))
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
                    .map_err(|error| anyhow!("cannot read channel {channel}: {error}"))?;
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
                .filter(|(_, turn)| !followed.contains(&turn.request.dispatch_id))
                .map(|(worker, turn)| (worker, turn, false));
            let fresh = claimed
                .into_iter()
                .map(|(worker, turn)| (worker, turn, true));
            for (worker, turn, fresh) in orphans.chain(fresh).collect::<Vec<_>>() {
                let mesh = self.clone();
                let id = turn.request.dispatch_id.clone();
                let job = jobs.spawn(async move { mesh.run_turn(worker, turn, fresh).await });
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

    async fn launch(&self, worker: &Worker, turn: &Turn, files: &Files) -> Result<Child> {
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
        files.prepare(&stdin)?;
        let mut command = Command::new(&argv[0]);
        command
            .args(&argv[1..])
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
            .stdin(Stdio::from(std::fs::File::open(&files.input)?))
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
        command
            .spawn()
            .with_context(|| format!("cannot run {}", argv[0]))
    }

    async fn run_turn(&self, worker: Worker, turn: Turn, fresh: bool) -> Result<()> {
        let key = worker.summary.worker_key.clone();
        let id = turn.request.dispatch_id.clone();
        let files = Files::new(self, &key, &id);
        let stop = self.worker_stop(&key);
        let mut stream = Stream::new(&worker, &turn);
        let mut child = None;
        let mut process = turn.process.clone();
        let ended =
            if fresh {
                stream.steps.turn(&turn.request.headline);
                match self.launch(&worker, &turn, &files).await {
                    Ok(spawned) => {
                        let started = spawned.id().and_then(|pid| {
                            Some(TurnProcess {
                                pid,
                                start_time: axon_mux::read_start_time(pid)?,
                                boot_id: axon_mux::boot_id(),
                            })
                        });
                        child = Some(spawned);
                        if let Some(started) = started {
                            process = Some(started.clone());
                            let (id, launched) = (id.clone(), started.clone());
                            let saved = self
                                .db(move |m| {
                                    Ok(HeadlessService::new(m.store.clone())
                                        .started(&id, &launched)?)
                                })
                                .await;
                            if let Err(error) = saved {
                                // Without a record nobody could follow or end it.
                                end_tree(started).await?;
                                return Err(error);
                            }
                        }
                        None
                    }
                    Err(error) => Some(Ended::NotStarted(format!("{error:#}"))),
                }
            } else if process.is_none() {
                Some(Ended::NotStarted(
                    "启动过程中 axon daemon 重启了，无法确认它有没有跑起来".into(),
                ))
            } else {
                None
            };
        let ended = match ended {
            Some(ended) => ended,
            None => {
                let followed = self
                    .follow_turn(&worker, &turn, &files, &mut stream, child, process, &stop)
                    .await?;
                let Some(ended) = followed else {
                    return Ok(());
                };
                ended
            }
        };
        self.conclude(&worker, &turn, &files, stream, &ended).await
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
        process: Option<TurnProcess>,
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
                _ = shutdown.wait_for(|stopped| *stopped) => leaving = true,
                _ = stop.notified() => ended = Some(Ended::Stopped),
                exit = exited(&mut child, process.as_ref()) => ended = Some(Ended::Exited(exit)),
                _ = tokio::time::sleep(POLL) => {}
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
            if matches!(ended, Some(Ended::Stopped | Ended::TimedOut(_)))
                && let Some(process) = process.clone()
            {
                let report = end_tree(process).await?;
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
            ("exit", _) => "已经给出结果，但进程还没退出".to_owned(),
            (_, Some((tool, ""))) => format!("正在跑 {tool}"),
            (_, Some((tool, what))) => {
                format!(
                    "正在跑 {tool}: {}",
                    what.chars().take(80).collect::<String>()
                )
            }
            _ => "正在等模型回复".to_owned(),
        };
        let silent = if limit.as_secs() >= 60 {
            format!("{} 分钟", limit.as_secs() / 60)
        } else {
            format!("{} 秒", limit.as_secs())
        };
        let target = &turn.request.target;
        let headline = format!(
            "WAIT: [worker] quiet dispatch={} target={target} | {doing}，已 {silent}没有输出。只是提醒，没有结束它：看步骤 axon peek {target}，停掉 axon kill {target}",
            turn.request.dispatch_id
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
        verdict.body += &text::footer(worker, &usage, seconds);
        let session = stream
            .answered
            .then(|| {
                stream
                    .session
                    .take()
                    .or_else(|| worker.summary.provider_session_id.clone())
            })
            .flatten();
        let report = ChannelAppendRequest {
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
        let (mut state, error, status) = (verdict.state, verdict.error, verdict.status);
        self.db(move |m| {
            let service = HeadlessService::new(m.store.clone());
            service.delivered(&id)?;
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
                    OutboxService::new(m.store.clone()).enqueue(
                        &channel,
                        &report,
                        lead.as_ref(),
                        Utc::now().timestamp(),
                    )?;
                    status
                }
            };
            steps.end(&status);
            service.finish(
                &id,
                &TurnOutcome {
                    state,
                    error,
                    session_id: session,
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

/// Resolves when the process is gone, with a readable reason. Pending while it
/// runs, so the caller races this against its poll interval.
async fn exited(child: &mut Option<Child>, process: Option<&TurnProcess>) -> String {
    if let Some(child) = child {
        return match child.wait().await {
            Ok(status) => describe(status),
            Err(error) => format!("无法取得退出状态：{error}"),
        };
    }
    // Not our child: a previous daemon started it.
    let gone = process.is_none_or(|p| {
        p.boot_id != axon_mux::boot_id() || !axon_mux::is_running(p.pid, p.start_time)
    });
    if !gone {
        std::future::pending::<()>().await;
    }
    if process.is_some_and(|p| p.boot_id != axon_mux::boot_id()) {
        "机器重启过".into()
    } else {
        "期间 axon daemon 重启过，拿不到退出码".into()
    }
}

fn describe(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("退出码 {code}"),
        (None, Some(signal)) => format!("被信号 {signal} 结束"),
        _ => "原因未知".into(),
    }
}

fn on_path(program: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|path| {
        std::env::split_paths(&path).any(|dir| {
            std::fs::metadata(dir.join(program))
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
    })
}

/// Peer errors normally hide their text. Here it says what to correct, such as
/// the profiles that the other node knows.
pub(crate) fn explain_peer(node: &str, error: anyhow::Error) -> anyhow::Error {
    let Some(http) = error.downcast_ref::<crate::auth::PeerHttpError>() else {
        return error;
    };
    let detail = serde_json::from_str::<Value>(&http.body)
        .ok()
        .and_then(|body| body["error"].as_str().map(str::to_owned));
    match detail {
        Some(detail) if http.status.is_client_error() => anyhow!("{node}: {detail}"),
        None if http.status == reqwest::StatusCode::NOT_FOUND => {
            anyhow!("{node} runs an axon without headless workers")
        }
        _ => error,
    }
}

type Peer = Option<Extension<Sender>>;

pub(crate) async fn create(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Option<Extension<ConnectInfo<LocalPeer>>>,
    UrlPath(host): UrlPath<String>,
    Json(req): Json<CreateWorkerRequest>,
) -> Api<WorkerSummary> {
    let pid = caller.and_then(|Extension(info)| info.0.pid);
    let nested = req.parent_pane_key.as_ref().is_some_and(PaneKey::is_worker)
        || match pid {
            Some(pid) => m.db(move |m| m.caller_is_worker(pid)).await?,
            None => false,
        };
    if nested {
        return Err(anyhow!("a headless worker cannot start another worker").into());
    }
    if m.remote_host(peer, &host)? {
        return Ok(Json(
            m.post(&host, &format!("/peer/v1/machines/{host}/workers"), &req)
                .await
                .map_err(|error| explain_peer(&host, error))?,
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
    let mut workers = m
        .db(|m| Ok(HeadlessService::new(m.store.clone()).list()?))
        .await?;
    if peer.is_none() && !query.local {
        let remote = join_all(m.peers.keys().map(|node| {
            let request = m.get::<WorkersResponse>(node, "/peer/v1/workers");
            async move {
                timeout(Duration::from_secs(3), request)
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .map(|found| found.workers)
                    .unwrap_or_default()
            }
        }))
        .await;
        workers.extend(remote.into_iter().flatten());
        workers.sort_by_key(|worker| std::cmp::Reverse(worker.updated_at));
    }
    Ok(Json(WorkersResponse { workers }))
}
