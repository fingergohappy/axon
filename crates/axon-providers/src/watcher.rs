//! One task owns the subscriptions, notify handle and cursor file. This keeps
//! poll, remove and rebind operations ordered without holding locks across I/O.
use crate::{
    ChatEntry, EnvMap, ProviderId, Registry, StreamCursor, TranscriptRef,
    transcript_io::save_cursors,
};
use anyhow::{Result, anyhow, ensure};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
    time::{self, Instant, MissedTickBehavior},
};

#[derive(Debug, Clone, PartialEq)]
pub struct WatchTarget {
    pub session_id: String,
    pub provider_id: ProviderId,
    pub transcript: TranscriptRef,
}

#[derive(Debug)]
pub struct TranscriptAck {
    tx: Option<mpsc::UnboundedSender<(String, u64, bool)>>,
    pane: String,
    seq: u64,
}

impl TranscriptAck {
    pub fn commit(mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send((self.pane.clone(), self.seq, true));
        }
    }
}

impl Drop for TranscriptAck {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send((self.pane.clone(), self.seq, false));
        }
    }
}

#[derive(Debug)]
pub struct TranscriptUpdate {
    pub target: WatchTarget,
    pub entries: Vec<ChatEntry>,
    pub source: String,
    ack: Option<TranscriptAck>,
}

impl TranscriptUpdate {
    pub fn without_ack(target: WatchTarget, entries: Vec<ChatEntry>, source: String) -> Self {
        Self {
            target,
            entries,
            source,
            ack: None,
        }
    }

    pub fn take_ack(&mut self) -> Option<TranscriptAck> {
        self.ack.take()
    }
}

#[derive(Debug, Clone)]
pub struct WatchOptions {
    pub cursor_path: Option<PathBuf>,
    pub poll_interval: Duration,
    pub kick_debounce: Duration,
    pub require_ack: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            cursor_path: None,
            poll_interval: Duration::from_secs(20),
            kick_debounce: Duration::from_millis(250),
            require_ack: false,
        }
    }
}

enum Command {
    Upsert(WatchTarget),
    Remove(String),
}
type Request = (Command, oneshot::Sender<Result<()>>);

pub struct TranscriptWatcher {
    commands: mpsc::Sender<Request>,
    kick: Arc<Notify>,
    worker: JoinHandle<Result<()>>,
}

impl TranscriptWatcher {
    /// Start inside a Tokio runtime. A full output channel delays delivery
    /// without advancing the cursor or blocking shutdown.
    pub fn start(
        registry: Arc<Registry>,
        env: EnvMap,
        options: WatchOptions,
        updates: mpsc::Sender<TranscriptUpdate>,
    ) -> Result<Self> {
        ensure!(
            !options.poll_interval.is_zero(),
            "zero transcript poll interval"
        );
        let cursors = CursorFile::load(options.cursor_path.as_deref())?;
        let kick = Arc::new(Notify::new());
        let signal = kick.clone();
        let watcher = notify::recommended_watcher(move |result: notify::Result<notify::Event>| {
            if !matches!(result, Ok(event) if matches!(event.kind, EventKind::Access(_))) {
                signal.notify_one();
            }
        })
        .map_err(|err| tracing::warn!(%err, "using periodic transcript polling"))
        .ok();
        let (acks_tx, acks_rx) = mpsc::unbounded_channel();
        let mut state = State {
            registry,
            env,
            options,
            updates,
            kick: kick.clone(),
            watcher,
            dirs: BTreeMap::new(),
            targets: BTreeMap::new(),
            cursors,
            dirty: false,
            acks_tx,
            acks_rx,
            next_seq: 0,
        };
        let (commands, requests) = mpsc::channel(32);
        let worker = tokio::spawn(async move {
            state.run(requests).await;
            state.save().await
        });
        Ok(Self {
            commands,
            kick,
            worker,
        })
    }

    async fn request(&self, command: Command) -> Result<()> {
        let (ack, reply) = oneshot::channel();
        self.commands
            .send((command, ack))
            .await
            .map_err(|_| anyhow!("transcript watcher stopped"))?;
        reply.await?
    }

    /// Return after the initial anchor (or registration for a future file).
    pub async fn upsert_target(&self, target: WatchTarget) -> Result<()> {
        self.request(Command::Upsert(target)).await
    }

    /// Forget a pane and its persisted cursor.
    pub async fn remove_target(&self, pane_id: &str) -> Result<()> {
        self.request(Command::Remove(pane_id.to_owned())).await
    }

    pub fn kick(&self) {
        self.kick.notify_one();
    }

    pub async fn stop(self) -> Result<()> {
        // Finish any provider I/O already in progress before closing the
        // notify handle, including providers using spawn_blocking.
        drop(self.commands);
        self.worker.await?
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct CursorFile {
    version: u32,
    cursors: BTreeMap<String, StreamCursor>,
}

impl CursorFile {
    fn load(path: Option<&Path>) -> Result<Self> {
        if let Some(path) = path {
            match fs::read(path) {
                Ok(bytes) => match serde_json::from_slice::<Self>(&bytes) {
                    Ok(doc) if doc.version == 1 => return Ok(doc),
                    Ok(doc) => {
                        tracing::warn!(path = %path.display(), version = doc.version, "ignoring unsupported transcript cursor version")
                    }
                    Err(err) => {
                        tracing::warn!(path = %path.display(), %err, "ignoring invalid transcript cursor file")
                    }
                },
                Err(err) if err.kind() == io::ErrorKind::NotFound => (),
                Err(err) => return Err(err.into()),
            }
        }
        Ok(Self {
            version: 1,
            cursors: BTreeMap::new(),
        })
    }
}

struct InFlight {
    seq: u64,
    next_cursor: StreamCursor,
    prev_turn: crate::TurnDiffAccumulator,
    prev_awaiting: bool,
}

struct Subscription {
    target: WatchTarget,
    awaiting_file: bool,
    moved_cursor: Option<StreamCursor>,
    turn: crate::TurnDiffAccumulator,
    in_flight: Option<InFlight>,
}

struct State {
    registry: Arc<Registry>,
    env: EnvMap,
    options: WatchOptions,
    updates: mpsc::Sender<TranscriptUpdate>,
    kick: Arc<Notify>,
    watcher: Option<RecommendedWatcher>,
    dirs: BTreeMap<PathBuf, (u64, u64)>,
    targets: BTreeMap<String, Subscription>,
    cursors: CursorFile,
    dirty: bool,
    acks_tx: mpsc::UnboundedSender<(String, u64, bool)>,
    acks_rx: mpsc::UnboundedReceiver<(String, u64, bool)>,
    next_seq: u64,
}

impl State {
    async fn run(&mut self, mut requests: mpsc::Receiver<Request>) {
        let mut ticker = time::interval(self.options.poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await;
        let timer = time::sleep(Duration::ZERO);
        tokio::pin!(timer);
        let mut pending = false;
        loop {
            tokio::select! {
                Some((pane, seq, committed)) = self.acks_rx.recv() => {
                    self.handle_ack(&pane, seq, committed).await;
                    continue;
                }
                request = requests.recv() => {
                    let Some((command,ack)) = request else {return};
                    let result = self.apply(command).await;
                    let _ = ack.send(result);
                    continue;
                }
                _ = self.updates.closed() => return,
                _ = self.kick.notified() => {
                    if !pending {
                        timer.as_mut().reset(Instant::now() + self.options.kick_debounce);
                        pending = true;
                    }
                    continue;
                }
                _ = &mut timer, if pending => (),
                _ = ticker.tick() => (),
            }
            pending = false;
            for pane in self.targets.keys().cloned().collect::<Vec<_>>() {
                if requests.is_closed() {
                    return;
                }
                self.poll(&pane).await;
            }
            self.sync_watches();
            if let Err(err) = self.save().await {
                tracing::warn!(%err, "saving transcript cursors failed");
            }
        }
    }

    async fn apply(&mut self, command: Command) -> Result<()> {
        match command {
            Command::Remove(pane) => {
                self.targets.remove(&pane);
                self.dirty |= self.cursors.cursors.remove(&pane).is_some();
            }
            Command::Upsert(target) => {
                let pane = target.transcript.pane_id.clone();
                ensure!(!pane.is_empty(), "empty transcript pane ID");
                ensure!(
                    self.registry.get(target.provider_id).is_some(),
                    "unknown transcript provider"
                );
                let path = &target.transcript.transcript_path;
                let prev = self.targets.get(&pane);
                let same = prev.filter(|s| {
                    s.target.provider_id == target.provider_id
                        && s.target.session_id == target.session_id
                });
                // Compare against the resolved path, not the last hint. A
                // provider may have found the file before the caller did.
                let cursor = self.cursors.cursors.get(&pane).cloned();
                let rotated = cursor
                    .as_ref()
                    .is_some_and(|c| !path.is_empty() && c.file != *path);
                // A hook may fill in a native ID after cwd discovery. Keep
                // unread bytes when the same pane session still uses this file.
                let same_file = same.is_some() && cursor.is_some() && !rotated && !path.is_empty();
                let same_native = same_file
                    || same.is_some_and(|s| {
                        let old_id = &s.target.transcript.session_id;
                        *old_id == target.transcript.session_id
                            || (old_id.is_empty() && cursor.is_some() && !rotated)
                    });
                let mut adopted_move = false;
                // The file can still be missing when the pane reports once more.
                let mut moved_cursor = same
                    .filter(|_| same_native)
                    .and_then(|s| s.moved_cursor.clone());
                if same_native
                    && rotated
                    && !target.transcript.session_id.is_empty()
                    && let Some(old_cursor) = cursor.as_ref()
                {
                    match crate::transcript_io::adopt_moved_cursor(Path::new(path), old_cursor) {
                        Ok(Some(adopted)) => {
                            self.cursors.cursors.insert(pane.clone(), adopted);
                            self.dirty = true;
                            adopted_move = true;
                        }
                        Err(err)
                            if matches!(
                                err.kind(),
                                io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
                            ) =>
                        {
                            moved_cursor = Some(old_cursor.clone());
                        }
                        Ok(None) | Err(_) => {}
                    }
                }
                let awaiting_file = if adopted_move {
                    false
                } else {
                    same.is_some_and(|s| s.awaiting_file)
                        || (same_native && rotated)
                        || (!same_file && !path.is_empty() && !Path::new(path).exists())
                        || (path.is_empty() && target.transcript.session_id.is_empty())
                };
                let changed = (prev.is_some() && !same_native) || (rotated && !adopted_move);
                if (changed || awaiting_file) && !adopted_move {
                    self.dirty |= self.cursors.cursors.remove(&pane).is_some();
                }
                let (turn, in_flight) =
                    if (!changed && !awaiting_file) || adopted_move || moved_cursor.is_some() {
                        self.targets
                            .remove(&pane)
                            .map(|s| (s.turn, s.in_flight))
                            .unwrap_or_default()
                    } else {
                        (Default::default(), None)
                    };
                self.targets.insert(
                    pane.clone(),
                    Subscription {
                        target,
                        awaiting_file,
                        moved_cursor,
                        turn,
                        in_flight,
                    },
                );
                self.sync_watches();
                self.poll(&pane).await;
            }
        }
        self.sync_watches();
        self.save().await
    }

    async fn handle_ack(&mut self, pane: &str, seq: u64, committed: bool) {
        let Some(sub) = self.targets.get_mut(pane) else {
            return;
        };
        if sub.in_flight.as_ref().is_none_or(|f| f.seq != seq) {
            return;
        }
        let in_flight = sub.in_flight.take().unwrap();
        if committed {
            let prev = self.cursors.cursors.get(pane);
            let next = in_flight.next_cursor;
            sub.awaiting_file = false;
            if prev != Some(&next) {
                if prev.is_none_or(|c| c.offset != next.offset)
                    && fs::metadata(&next.file).is_ok_and(|meta| meta.len() > next.offset)
                {
                    self.kick.notify_one();
                }
                self.cursors.cursors.insert(pane.to_owned(), next);
                self.dirty = true;
            }
            if let Err(err) = self.save().await {
                tracing::warn!(%err, "saving transcript cursors after commit failed");
            }
        } else {
            sub.turn = in_flight.prev_turn;
            sub.awaiting_file = in_flight.prev_awaiting;
            self.kick.notify_one();
        }
    }

    async fn poll(&mut self, pane: &str) {
        let Some(sub) = self.targets.get_mut(pane) else {
            return;
        };
        if sub.in_flight.is_some() {
            return;
        }
        let Some(provider) = self.registry.get(sub.target.provider_id) else {
            return;
        };
        let reference = &sub.target.transcript;
        if let Some(old_cursor) = sub.moved_cursor.as_ref()
            && !reference.transcript_path.is_empty()
        {
            match crate::transcript_io::adopt_moved_cursor(
                Path::new(&reference.transcript_path),
                old_cursor,
            ) {
                Ok(Some(adopted)) => {
                    self.cursors.cursors.insert(pane.to_owned(), adopted);
                    self.dirty = true;
                    sub.moved_cursor = None;
                    sub.awaiting_file = false;
                }
                // Not there yet. It could come before the read below, which
                // would take all of it for new.
                Err(err) if err.kind() == io::ErrorKind::NotFound => return,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    let kick = self.kick.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(crate::transcript_io::COPY_TIME).await;
                        kick.notify_one();
                    });
                    return;
                }
                Ok(None) | Err(_) => {
                    sub.moved_cursor = None;
                    sub.turn.reset();
                }
            }
        }
        let zero = StreamCursor {
            file: reference.transcript_path.clone(),
            ..Default::default()
        };
        let prev = self.cursors.cursors.get(pane);
        let cursor = if sub.awaiting_file { Some(&zero) } else { prev };
        let mut result = match provider.poll_transcript(reference, cursor, &self.env).await {
            Ok(result) => result,
            Err(err) => {
                tracing::debug!(%pane, %err, "transcript poll failed");
                sub.awaiting_file |= prev.is_none();
                return;
            }
        };
        let Some(next) = result.next_cursor else {
            sub.awaiting_file |= prev.is_none();
            // Persist a known future path at byte zero too. The first turn
            // might be written while the watcher is down.
            if prev.is_none() && !zero.file.is_empty() {
                self.cursors.cursors.insert(pane.to_owned(), zero);
                self.dirty = true;
            }
            return;
        };
        if prev.is_some_and(|c| {
            c.file != next.file
                || c.offset > next.offset
                || (c.offset == next.offset && c.fingerprint != next.fingerprint)
                || c.last_step_index
                    .zip(next.last_step_index)
                    .is_some_and(|(old, new)| new < old)
                || (c.inode != next.inode && next.last_step_index.is_none())
        }) {
            sub.turn.reset();
        }
        // Reserve before mutating the accumulator. A full channel retries
        // this same byte range and must not count the edits twice.
        if !result.entries.is_empty() {
            let Ok(permit) = self.updates.try_reserve() else {
                return;
            };
            if self.options.require_ack {
                let prev_turn = sub.turn.clone();
                let prev_awaiting = sub.awaiting_file;
                for entry in &mut result.entries {
                    sub.turn.push(entry, &reference.cwd);
                }
                self.next_seq += 1;
                let seq = self.next_seq;
                sub.in_flight = Some(InFlight {
                    seq,
                    next_cursor: next,
                    prev_turn,
                    prev_awaiting,
                });
                permit.send(TranscriptUpdate {
                    target: sub.target.clone(),
                    entries: result.entries,
                    source: result.source,
                    ack: Some(TranscriptAck {
                        tx: Some(self.acks_tx.clone()),
                        pane: pane.to_owned(),
                        seq,
                    }),
                });
                return;
            }
            for entry in &mut result.entries {
                sub.turn.push(entry, &reference.cwd);
            }
            permit.send(TranscriptUpdate {
                target: sub.target.clone(),
                entries: result.entries,
                source: result.source,
                ack: None,
            });
        }
        sub.awaiting_file = false;
        if prev != Some(&next) {
            // Drain another bounded batch promptly. Partial or pending
            // records leave the cursor unchanged and won't spin.
            if prev.is_none_or(|c| c.offset != next.offset)
                && fs::metadata(&next.file).is_ok_and(|meta| meta.len() > next.offset)
            {
                self.kick.notify_one();
            }
            self.cursors.cursors.insert(pane.to_owned(), next);
            self.dirty = true;
        }
    }

    // Directory watches survive atomic replacement and catch first creation.
    // Share a single watch when several panes use the same directory.
    fn sync_watches(&mut self) {
        let Some(watcher) = &mut self.watcher else {
            return;
        };
        let desired: BTreeSet<_> = self
            .targets
            .iter()
            .filter_map(|(pane, sub)| {
                let name = self
                    .cursors
                    .cursors
                    .get(pane)
                    .map(|c| c.file.as_str())
                    .unwrap_or(&sub.target.transcript.transcript_path);
                Path::new(name).parent().map(Path::to_path_buf)
            })
            .collect();
        let identity = |dir: &Path| {
            let meta = fs::metadata(dir).ok()?;
            meta.is_dir().then(|| (meta.dev(), meta.ino()))
        };
        self.dirs.retain(|dir, previous| {
            if desired.contains(dir) && identity(dir) == Some(*previous) {
                return true;
            }
            let _ = watcher.unwatch(dir);
            false
        });
        for dir in desired {
            if !self.dirs.contains_key(&dir)
                && let Some(id) = identity(&dir)
                && watcher.watch(&dir, RecursiveMode::NonRecursive).is_ok()
            {
                self.dirs.insert(dir, id);
            }
        }
    }

    async fn save(&mut self) -> Result<()> {
        if self.dirty
            && let Some(path) = &self.options.cursor_path
        {
            let path = path.clone();
            let snapshot = self.cursors.clone();
            tokio::task::spawn_blocking(move || save_cursors(&path, &snapshot)).await??;
        }
        self.dirty = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;
    use tokio::time::timeout;
    const WAIT: Duration = Duration::from_secs(3);
    const SLOW: Duration = Duration::from_secs(60);

    fn start(
        home: &TempDir,
        interval: Duration,
    ) -> (TranscriptWatcher, mpsc::Receiver<TranscriptUpdate>) {
        let env = EnvMap::from([("HOME".into(), home.path().display().to_string())]);
        let options = WatchOptions {
            cursor_path: Some(home.path().join("state/cursors.json")),
            poll_interval: interval,
            kick_debounce: Duration::from_millis(25),
            require_ack: false,
        };
        let (sender, receiver) = mpsc::channel(1);
        let watcher =
            TranscriptWatcher::start(Arc::new(crate::default_registry()), env, options, sender)
                .unwrap();
        (watcher, receiver)
    }

    fn target(path: &Path) -> WatchTarget {
        WatchTarget {
            session_id: "axon-session".into(),
            provider_id: ProviderId::Claude,
            transcript: TranscriptRef {
                pane_id: "%4".into(),
                transcript_path: path.display().to_string(),
                ..Default::default()
            },
        }
    }

    fn line(text: &str) -> String {
        format!(
            "{}\n",
            serde_json::json!({"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":text}],"stop_reason":"end_turn"}})
        )
    }

    fn append(path: &Path, text: &str) {
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(line(text).as_bytes()).unwrap();
    }

    async fn receive(receiver: &mut mpsc::Receiver<TranscriptUpdate>, text: &str) {
        let update = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
        assert_eq!(update.target.transcript.pane_id, "%4");
        assert_eq!(update.entries.len(), 1);
        assert_eq!(update.entries[0].text, text);
    }

    #[tokio::test]
    async fn notify_handles_lazy_create_append_truncate_and_rotation() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, line("first")).unwrap();
        receive(&mut updates, "first").await;
        append(&path, "second");
        receive(&mut updates, "second").await;
        fs::write(&path, line("new")).unwrap();
        receive(&mut updates, "new").await;
        let replacement = home.path().join("new.jsonl");
        fs::write(&replacement, line("replacement")).unwrap();
        fs::rename(replacement, &path).unwrap();
        receive(&mut updates, "replacement").await;
        timeout(WAIT, watcher.stop()).await.unwrap().unwrap();
        assert!(updates.recv().await.is_none());
    }

    #[tokio::test]
    async fn no_history_on_attach_resume_after_restart_and_forget() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        fs::write(&path, line("old")).unwrap();
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        watcher.stop().await.unwrap();
        assert!(updates.recv().await.is_none());
        append(&path, "offline");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        receive(&mut updates, "offline").await;
        watcher.remove_target("%4").await.unwrap();
        append(&path, "forgotten");
        watcher.upsert_target(target(&path)).await.unwrap();
        watcher.remove_target("%4").await.unwrap();
        watcher.stop().await.unwrap();
        assert!(updates.recv().await.is_none());
        let cursors = CursorFile::load(Some(&home.path().join("state/cursors.json"))).unwrap();
        assert!(cursors.cursors.is_empty());
    }

    #[tokio::test]
    async fn path_discovered_after_registration_starts_from_zero() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(Path::new(""))).await.unwrap();
        fs::write(&path, line("discovered")).unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        receive(&mut updates, "discovered").await;
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn lazy_creation_while_stopped_resumes_from_zero() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, _updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        watcher.stop().await.unwrap();
        fs::write(&path, line("first")).unwrap();
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        receive(&mut updates, "first").await;
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_path_after_native_lookup_keeps_anchor() {
        let home = TempDir::new().unwrap();
        let dir = home.path().join(".claude/projects/example");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("native.jsonl");
        fs::write(&path, line("old")).unwrap();
        let (watcher, mut updates) = start(&home, SLOW);
        let mut session = target(Path::new(""));
        session.transcript.session_id = "native".into();
        watcher.upsert_target(session.clone()).await.unwrap();
        session.transcript.transcript_path = path.display().to_string();
        watcher.upsert_target(session).await.unwrap();
        append(&path, "second");
        receive(&mut updates, "second").await;
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn filling_native_id_after_cwd_fallback_preserves_unread_entries() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("uuid.jsonl");
        fs::write(&path, line("history")).unwrap();
        let (watcher, mut updates) = start(&home, SLOW);
        let mut session = target(&path);
        watcher.upsert_target(session.clone()).await.unwrap();
        append(&path, "unread");
        session.transcript.session_id = "uuid".into();
        watcher.upsert_target(session).await.unwrap();
        watcher.stop().await.unwrap();
        receive(&mut updates, "unread").await;
        assert!(updates.recv().await.is_none());
    }

    #[tokio::test]
    async fn damaged_or_unsupported_cursor_file_recovers_on_next_save() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        fs::write(&path, line("history")).unwrap();
        let checkpoint = home.path().join("state/cursors.json");
        fs::create_dir(home.path().join("state")).unwrap();
        for bytes in ["{", r#"{"version":2,"cursors":{}}"#] {
            fs::write(&checkpoint, bytes).unwrap();
            let (watcher, mut updates) = start(&home, SLOW);
            watcher.upsert_target(target(&path)).await.unwrap();
            watcher.stop().await.unwrap();
            assert!(updates.recv().await.is_none());
            let saved: CursorFile =
                serde_json::from_slice(&fs::read(&checkpoint).unwrap()).unwrap();
            assert_eq!(saved.version, 1);
            assert_eq!(
                saved.cursors["%4"].offset,
                fs::metadata(&path).unwrap().len()
            );
        }
        assert!(CursorFile::load(Some(home.path())).is_err());
    }

    #[tokio::test]
    async fn stop_retries_a_failed_checkpoint() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let state = home.path().join("state");
        fs::write(&path, line("history")).unwrap();
        let (watcher, _updates) = start(&home, SLOW);
        fs::write(&state, "not a directory").unwrap();
        assert!(watcher.upsert_target(target(&path)).await.is_err());
        fs::remove_file(&state).unwrap();
        watcher.stop().await.unwrap();
        let saved = CursorFile::load(Some(&state.join("cursors.json"))).unwrap();
        assert_eq!(
            saved.cursors["%4"].offset,
            fs::metadata(&path).unwrap().len()
        );
    }

    #[tokio::test]
    async fn continuous_sibling_writes_do_not_starve_delivery() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, line("first")).unwrap();
        let sibling = home.path().join("sibling.jsonl");
        let writes = async {
            let mut interval = time::interval(Duration::from_millis(3));
            loop {
                interval.tick().await;
                fs::write(&sibling, line("busy")).unwrap();
            }
        };
        tokio::select! {
            _ = writes => unreachable!(),
            _ = receive(&mut updates, "first") => (),
        }
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn recreated_directory_recovers_notifications_after_resync() {
        let home = TempDir::new().unwrap();
        let dir = home.path().join("project");
        let path = dir.join("session.jsonl");
        fs::create_dir(&dir).unwrap();
        fs::write(&path, line("history")).unwrap();
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();

        // Pin the old inode so it cannot be reused by the new directory.
        let _old = fs::File::open(&dir).unwrap();
        fs::remove_dir_all(&dir).unwrap();
        fs::create_dir(&dir).unwrap();
        fs::write(&path, line("replacement")).unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        receive(&mut updates, "replacement").await;
        // Let deletion notifications expire before testing the new watch.
        time::sleep(Duration::from_millis(100)).await;
        append(&path, "live");
        receive(&mut updates, "live").await;
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn missing_parent_falls_back_to_kick_and_periodic_scan() {
        for manual in [true, false] {
            let home = TempDir::new().unwrap();
            let dir = home.path().join("future");
            let path = dir.join("session.jsonl");
            let (watcher, mut updates) = start(
                &home,
                if manual {
                    SLOW
                } else {
                    Duration::from_millis(50)
                },
            );
            watcher.upsert_target(target(&path)).await.unwrap();
            fs::create_dir(&dir).unwrap();
            fs::write(&path, line("lazy")).unwrap();
            if manual {
                for _ in 0..10 {
                    watcher.kick();
                }
            }
            receive(&mut updates, "lazy").await;
            watcher.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn full_channel_does_not_advance_checkpoint_or_block_stop() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, line("buffered")).unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        append(&path, "retry");
        watcher.upsert_target(target(&path)).await.unwrap();
        timeout(WAIT, watcher.stop()).await.unwrap().unwrap();
        receive(&mut updates, "buffered").await;
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        receive(&mut updates, "retry").await;
        watcher.stop().await.unwrap();
    }

    fn write_call(path: &str) -> String {
        let call = serde_json::json!({"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","name":"Write","input":{"file_path":path,"content":"x"}}]}});
        format!("{call}\n")
    }

    #[tokio::test]
    async fn same_size_in_place_rewrite_discards_previous_turn_edits() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, write_call("old")).unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        let first = updates.try_recv().unwrap();
        assert_eq!(first.entries[0].tool_diffs[0].path, "old");

        // Keep both inode and offset stable, including between the two polls.
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(write_call("new").as_bytes())
            .unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        let second = updates.try_recv().unwrap();
        assert_eq!(second.entries[0].tool_diffs[0].path, "new");
        append(&path, "done");
        watcher.upsert_target(target(&path)).await.unwrap();
        let last = updates.try_recv().unwrap();
        let summary = last.entries[0].diff_summary.as_ref().unwrap();
        assert_eq!(summary.file_count, 1);
        assert_eq!(summary.files[0].path, "new");
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn agy_step_regression_discards_edits_even_when_replacement_is_larger() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("transcript.jsonl");
        let mut session = target(&path);
        session.provider_id = ProviderId::Agy;
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(session.clone()).await.unwrap();
        let call = serde_json::json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":5,
            "tool_calls":[{"name":"write_file","args":{"Path":"old","Content":"x"}}]});
        fs::write(&path, format!("{call}\n")).unwrap();
        watcher.upsert_target(session.clone()).await.unwrap();
        let first = updates.try_recv().unwrap();
        assert_eq!(first.entries[0].tool_diffs[0].path, "old");

        let replacement = home.path().join("next.jsonl");
        let text = "done".repeat(64);
        let done = serde_json::json!({"type":"PLANNER_RESPONSE","source":"MODEL","step_index":0,"content":text});
        fs::write(&replacement, format!("{done}\n")).unwrap();
        assert!(fs::metadata(&replacement).unwrap().len() > fs::metadata(&path).unwrap().len());
        fs::rename(replacement, path).unwrap();
        watcher.upsert_target(session).await.unwrap();
        let last = updates.try_recv().unwrap();
        assert_eq!(last.entries[0].text, text);
        assert!(last.entries[0].diff_summary.is_none());
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn live_diff_spans_polls_rebinds_and_channel_backpressure() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let (watcher, mut updates) = start(&home, SLOW);
        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, write_call("demo")).unwrap();
        watcher.upsert_target(target(&path)).await.unwrap();
        append(&path, "done");
        watcher.upsert_target(target(&path)).await.unwrap();
        let first = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(first.entries[0].tool_diffs[0].additions, 1);
        watcher.upsert_target(target(&path)).await.unwrap();
        let last = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(last.entries[0].diff_summary.as_ref().unwrap().additions, 1);
        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn same_native_session_moved_across_dirs_does_not_replay_history() {
        let home = TempDir::new().unwrap();
        let dir_a = home.path().join("proj-a");
        let dir_b = home.path().join("proj-b");
        let dir_c = home.path().join("proj-c");
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();
        fs::create_dir_all(&dir_c).unwrap();
        let path_a = dir_a.join("11111111-1111-1111-1111-111111111111.jsonl");
        let path_b = dir_b.join("11111111-1111-1111-1111-111111111111.jsonl");
        let path_c = dir_c.join("11111111-1111-1111-1111-111111111111.jsonl");
        fs::write(&path_a, line("initial")).unwrap();

        let (watcher, mut updates) = start(&home, SLOW);
        let mut session = target(&path_a);
        session.transcript.session_id = "11111111-1111-1111-1111-111111111111".into();
        watcher.upsert_target(session.clone()).await.unwrap();
        // Record an in-progress edit to verify turn diff accumulator survives the move.
        let mut f = fs::OpenOptions::new().append(true).open(&path_a).unwrap();
        f.write_all(write_call("moved.rs").as_bytes()).unwrap();
        drop(f);
        watcher.upsert_target(session.clone()).await.unwrap();
        let edit_update = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(edit_update.entries[0].tool_diffs[0].path, "moved.rs");

        // 1) Same-inode rename across directories (worktree move).
        fs::rename(&path_a, &path_b).unwrap();
        session.transcript.transcript_path = path_b.display().to_string();
        watcher.upsert_target(session.clone()).await.unwrap();
        assert!(
            updates.try_recv().is_err(),
            "move must not replay old entries"
        );

        // Appending after move delivers only the new entry and preserves turn diff summary.
        append(&path_b, "after-rename");
        watcher.upsert_target(session.clone()).await.unwrap();
        let after = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(after.entries.len(), 1);
        assert_eq!(after.entries[0].text, "after-rename");
        assert_eq!(
            after.entries[0].diff_summary.as_ref().unwrap().files[0].path,
            "moved.rs"
        );

        // 2) Cross-dir copy (different inode, identical prefix) with deferred appearance.
        session.transcript.transcript_path = path_c.display().to_string();
        watcher.upsert_target(session.clone()).await.unwrap();
        watcher.upsert_target(session.clone()).await.unwrap();
        fs::copy(&path_b, &path_c).unwrap();
        append(&path_c, "after-copy");
        watcher.kick();
        let copied = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(copied.entries.len(), 1);
        assert_eq!(copied.entries[0].text, "after-copy");

        // 3) The same, seen in the middle of the copy.
        let dir_d = home.path().join("proj-d");
        fs::create_dir_all(&dir_d).unwrap();
        let path_d = dir_d.join(path_c.file_name().unwrap());
        session.transcript.transcript_path = path_d.display().to_string();
        let whole = fs::read(&path_c).unwrap();
        fs::write(&path_d, &whole[..whole.len() / 2]).unwrap();
        watcher.upsert_target(session.clone()).await.unwrap();
        watcher.upsert_target(session.clone()).await.unwrap();
        assert!(updates.try_recv().is_err(), "half a copy is not new");
        fs::write(&path_d, &whole).unwrap();
        append(&path_d, "after-slow-copy");
        let copied = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(copied.entries.len(), 1);
        assert_eq!(copied.entries[0].text, "after-slow-copy");

        // 4) A short file that stays short is read after all.
        let dir_e = home.path().join("proj-e");
        fs::create_dir_all(&dir_e).unwrap();
        let path_e = dir_e.join(path_c.file_name().unwrap());
        fs::write(&path_e, line("fresh")).unwrap();
        session.transcript.transcript_path = path_e.display().to_string();
        watcher.upsert_target(session.clone()).await.unwrap();
        let fresh = timeout(3 * WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(fresh.entries[0].text, "fresh");

        watcher.stop().await.unwrap();
    }

    #[tokio::test]
    async fn require_ack_advances_cursor_only_after_commit_and_retries_on_drop() {
        let home = TempDir::new().unwrap();
        let path = home.path().join("session.jsonl");
        let env = EnvMap::from([("HOME".into(), home.path().display().to_string())]);
        let cursor_path = home.path().join("state/cursors.json");
        let options = WatchOptions {
            cursor_path: Some(cursor_path.clone()),
            poll_interval: SLOW,
            kick_debounce: Duration::from_millis(25),
            require_ack: true,
        };
        let (sender, mut updates) = mpsc::channel(4);
        let watcher =
            TranscriptWatcher::start(Arc::new(crate::default_registry()), env, options, sender)
                .unwrap();

        watcher.upsert_target(target(&path)).await.unwrap();
        fs::write(&path, line("must-not-lose")).unwrap();

        // First delivery: drop without committing (simulating failed DB write).
        let first = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(first.entries[0].text, "must-not-lose");
        drop(first);

        // Cursor must NOT have advanced; watcher retries the exact same entry.
        let retried = timeout(WAIT, updates.recv()).await.unwrap().unwrap();
        assert_eq!(retried.entries[0].text, "must-not-lose");
        let mut retried = retried;
        retried.take_ack().unwrap().commit();

        // Allow ack to flush to disk, then verify cursor offset matches file len.
        time::sleep(Duration::from_millis(60)).await;
        watcher.stop().await.unwrap();
        let saved = CursorFile::load(Some(&cursor_path)).unwrap();
        assert_eq!(
            saved.cursors["%4"].offset,
            fs::metadata(&path).unwrap().len()
        );
    }
}
