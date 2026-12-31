use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Duration,
};

use anyhow::Result;
use axon_dispatch::{SessionRecord, SessionService, TimelineService, WorkspaceTreeService};
use axon_proto::{
    v1::{BackgroundTaskStatus, SessionStatus, StepItem, StepKind, TimelineItem, TimelineItemType},
    v2::PaneLifecycleState,
    words::{self, Word},
};
use axon_providers::{
    BackgroundTaskEvent, ChatEntry, HistoryCursor, TranscriptRef, TranscriptWatcher, clip_line,
    watcher::{TranscriptUpdate, WatchOptions, WatchTarget},
};
use chrono::{DateTime, Utc};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

use super::{Providers, fresh_id};
use crate::{Mesh, files};

pub(super) struct Bindings {
    watcher: TranscriptWatcher,
    targets: HashMap<String, WatchTarget>,
}

impl Providers {
    async fn lock_bindings(&self) -> Result<tokio::sync::MutexGuard<'_, Option<Bindings>>> {
        // Register before inspecting the slot, even when its lock is contended.
        let ready = self.ready.notified();
        tokio::pin!(ready);
        ready.as_mut().enable();
        let guard = self.bindings.lock().await;
        if guard.is_some() {
            return Ok(guard);
        }
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), ready).await?;
        Ok(self.bindings.lock().await)
    }
}

pub(crate) fn target(record: &SessionRecord) -> WatchTarget {
    WatchTarget {
        // A native conversation can be replaced within one agent session.
        // Fence queued batches from its previous run.
        session_id: record.run_id.clone(),
        provider_id: record.session.provider,
        transcript: TranscriptRef {
            pane_id: record.session.pane_id.clone(),
            session_id: record.native_session_id.clone(),
            transcript_path: record.transcript_path.clone(),
            cwd: record.session.cwd.clone(),
        },
    }
}

impl Mesh {
    #[cfg(test)]
    pub(crate) async fn collect_providers(&self) -> Result<()> {
        let (_guard, cancel) = oneshot::channel();
        self.follow_transcripts(cancel).await?
    }

    /// Ends when the daemon stops or `cancel` does. It then still writes what it
    /// has read, so wait for its end before the database is closed.
    pub(crate) fn follow_transcripts(
        &self,
        cancel: oneshot::Receiver<()>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        // The frozen watcher does synchronous notify registration and metadata
        // probes even between async polls. Keep its task and timer driver off
        // the daemon's two workers, including construction and teardown.
        let mesh = self.clone();
        tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                // As many as panes are scanned at once. The scan never lets
                // them be idle for long, so all that there are would stay.
                // None of their work waits for other work on such a thread.
                .max_blocking_threads(4)
                .on_thread_start(crate::priority::thread_started)
                .enable_all()
                .build()?
                .block_on(mesh.follow(cancel))
        })
    }

    async fn follow(&self, cancel: oneshot::Receiver<()>) -> Result<()> {
        // Before the watcher reads any of them.
        self.correct_files().await;
        let (tx, mut rx) = mpsc::channel(64);
        let mut cursor_path = Path::new(&self.config.db_path).as_os_str().to_owned();
        cursor_path.push(".transcripts.json");
        let watcher = TranscriptWatcher::start(
            self.providers.registry.clone(),
            self.providers.env.clone(),
            WatchOptions {
                cursor_path: Some(cursor_path.into()),
                poll_interval: Duration::from_secs(2),
                require_ack: true,
                ..Default::default()
            },
            tx,
        )?;
        *self.providers.bindings.lock().await = Some(Bindings {
            watcher,
            targets: HashMap::new(),
        });
        self.providers.ready.notify_waiters();
        // Finish each accepted batch before checking cancellation. The
        // watcher advances its cursor upon enqueue, so drain before exit.
        {
            let mesh = self.clone();
            let mut scan = tokio::spawn(async move {
                mesh.scan_screens().await;
            });
            // It can take long, and only ends tasks, so nothing waits for it.
            let mesh = self.clone();
            let corrected = tokio::spawn(async move { mesh.correct_tasks().await });
            tokio::pin!(cancel);
            let mut scan_done = false;
            loop {
                tokio::select! {
                    _ = &mut cancel => break,
                    _ = &mut scan => {
                        scan_done = true;
                        break;
                    }
                    batch = rx.recv() => {
                        let Some(update) = batch else { break };
                        self.commit_batch(update).await;
                    }
                }
            }
            if !scan_done {
                scan.abort();
                let _ = scan.await;
            }
            corrected.abort();
            let _ = corrected.await;
        }
        rx.close();
        while let Ok(update) = rx.try_recv() {
            self.commit_batch(update).await;
        }
        if let Some(bindings) = self.providers.bindings.lock().await.take() {
            bindings.watcher.stop().await?;
        }
        while let Some(update) = rx.recv().await {
            self.commit_batch(update).await;
        }
        Ok(())
    }

    /// An earlier version could take the file of a subagent for that of the session.
    pub(crate) async fn correct_files(&self) {
        let list = |m: &Mesh| Ok(SessionService::new(m.store.clone()).list()?);
        let records = match self.db(list).await {
            Ok(records) => records,
            Err(error) => return warn!(%error, "reading the files of sessions failed"),
        };
        let mesh = self.clone();
        // It can read files and search folders, so it does not hold the database.
        let find = move || {
            let own = |r: &SessionRecord| {
                let provider = mesh.providers.registry.get(r.session.provider)?;
                provider.own_transcript(&target(r).transcript, &mesh.providers.env)
            };
            let found = records
                .into_iter()
                .filter_map(|r| own(&r).map(|path| (r, path)));
            found.collect::<Vec<_>>()
        };
        let found = tokio::task::spawn_blocking(find).await;
        for (record, path) in found.unwrap_or_default() {
            // One of a pane that has ended cannot be stored.
            if let Err(error) = self.db(move |m| m.correct_file(&record, path)).await {
                warn!(%error, "correcting the file of a session failed");
            }
        }
    }

    fn correct_file(&self, seen: &SessionRecord, path: String) -> Result<()> {
        let sessions = SessionService::new(self.store.clone());
        let is_same = |r: &SessionRecord| {
            r.active && r.run_id == seen.run_id && r.transcript_path == seen.transcript_path
        };
        if let Some(mut record) = sessions.by_pane(&seen.pane_key)?.filter(is_same) {
            record.transcript_path = path;
            sessions.upsert(&record)?;
        }
        Ok(())
    }

    /// An earlier version could take a task for running that had long ended, or
    /// give it the name of another one. The watcher does not read the log again.
    async fn correct_tasks(&self) {
        let list = |m: &Mesh| Ok(SessionService::new(m.store.clone()).list()?);
        let records = match self.db(list).await {
            Ok(records) => records,
            Err(error) => return warn!(%error, "reading background tasks failed"),
        };
        for record in records {
            let mut tasks = record.session.background_tasks.iter();
            if !record.active || !tasks.any(|t| t.status == BackgroundTaskStatus::Running) {
                continue;
            }
            let Some(provider) = self.providers.registry.get(record.session.provider) else {
                continue;
            };
            let log = target(&record).transcript;
            let corrected = match provider.background_history(&log, &self.providers.env).await {
                Ok(events) if events.is_empty() => continue,
                Ok(events) => self.db(move |m| m.replay_tasks(&record, &events)).await,
                Err(error) => Err(error),
            };
            if let Err(error) = corrected {
                warn!(%error, "correcting background tasks failed");
            }
        }
    }

    fn replay_tasks(&self, seen: &SessionRecord, events: &[BackgroundTaskEvent]) -> Result<()> {
        let sessions = SessionService::new(self.store.clone());
        let Some(mut record) =
            (sessions.by_pane(&seen.pane_key)?).filter(|r| r.active && r.run_id == seen.run_id)
        else {
            return Ok(());
        };
        let before = record.session.background_tasks.clone();
        self.providers
            .track_tasks(&mut record, |tasks| tasks.correct(events, Utc::now()));
        if record.session.background_tasks != before {
            self.publish_session_ephemeral(&mut record, false, &[])?;
        }
        Ok(())
    }

    async fn commit_batch(&self, mut update: TranscriptUpdate) {
        let ack = update.take_ack();
        match self.db(move |m| m.ingest_entries(update)).await {
            Ok(()) => {
                if let Some(ack) = ack {
                    ack.commit();
                }
            }
            Err(error) => {
                warn!(%error, "transcript ingestion failed");
            }
        }
    }

    pub(crate) async fn sync_targets(&self, kick: bool) -> Result<()> {
        // Serialize rebinding, but never keep a database permit during polling.
        let mut guard = self.providers.lock_bindings().await?;
        let Some(bindings) = guard.as_mut() else {
            anyhow::bail!("watcher unavailable");
        };
        let sessions = self
            .db(|m| {
                let sessions = SessionService::new(m.store.clone());
                let tree = WorkspaceTreeService::new(m.store.clone());
                use axon_dispatch::sleep::{SleepService, SleepState};
                let sleepers = SleepService::new(m.store.clone()).list()?;
                let sleepers: HashSet<String> = (sleepers.into_iter())
                    .filter(|s| s.state != SleepState::Waking)
                    .map(|s| s.instance_id)
                    .collect();
                let mut active = Vec::new();
                for mut record in sessions.list()? {
                    // Its session stays as it is, and nobody writes the transcript.
                    if sleepers.contains(&record.instance_id) {
                        continue;
                    }
                    let pane = tree.instance(&record.instance_id.parse()?)?;
                    if matches!(
                        pane.lifecycle_state,
                        PaneLifecycleState::Exited | PaneLifecycleState::Closing
                    ) {
                        record.active = false;
                        record.session.attached = false;
                        record.session.status = SessionStatus::Idle;
                        record.session.updated_at = Utc::now();
                        sessions.upsert(&record)?;
                        m.note_status(&record)?;
                    } else {
                        active.push(record);
                    }
                }
                m.providers
                    .trackers
                    .lock()
                    .unwrap()
                    .retain(|run, _| active.iter().any(|r| &r.run_id == run));
                m.providers.turns.retain(&active);
                m.providers
                    .echoed_prompts
                    .lock()
                    .unwrap()
                    .retain(|sid, _| active.iter().any(|r| &r.session.id == sid));
                Ok(active)
            })
            .await?;
        let wanted: HashMap<_, _> = sessions
            .iter()
            .filter(|r| !r.native_session_id.is_empty() || !r.transcript_path.is_empty())
            .map(|r| (r.session.pane_id.clone(), target(r)))
            .collect();
        for pane in bindings
            .targets
            .keys()
            .filter(|id| !wanted.contains_key(*id))
        {
            bindings.watcher.remove_target(pane).await?;
        }
        for (id, next) in &wanted {
            if bindings.targets.get(id) != Some(next) {
                bindings.watcher.upsert_target(next.clone()).await?;
            }
        }
        bindings.targets = wanted;
        if kick {
            bindings.watcher.kick();
        }
        Ok(())
    }

    pub(crate) fn ingest_entries(&self, update: TranscriptUpdate) -> Result<()> {
        let key = axon_proto::address::PaneKey::new(
            self.store.owner(),
            axon_proto::address::PaneBackend::Native,
            &update.target.transcript.pane_id,
        )?;
        let sessions = SessionService::new(self.store.clone());
        let current = || -> Result<_> {
            Ok(sessions.by_pane(&key.to_string())?.filter(|r| {
                r.active
                    && r.run_id == update.target.session_id
                    && r.session.provider == update.target.provider_id
            }))
        };
        let Some(record) = current()? else {
            return Ok(());
        };
        // This changes the stored session.
        let instance = record.instance_id.parse()?;
        let claude = record.session.provider == axon_proto::v1::ProviderId::Claude;
        // Claude writes down when it began to handle a prompt, not when it got
        // it. Its hooks know better.
        if !(claude && self.has_reported(&instance)) {
            let prompts: Vec<_> = update
                .entries
                .iter()
                .filter(|e| e.role == "user")
                .filter_map(|e| Some((e.text.clone(), written(e)?)))
                .collect();
            self.settle_by_prompts(&key, &instance, &prompts)?;
        }
        let Some(mut record) = current()? else {
            return Ok(());
        };
        let pane =
            WorkspaceTreeService::new(self.store.clone()).instance(&record.instance_id.parse()?)?;
        if !matches!(
            pane.lifecycle_state,
            PaneLifecycleState::Live | PaneLifecycleState::Creating
        ) {
            return Ok(());
        }
        let mut timeline = Vec::with_capacity(update.entries.len());
        let mut saw_activity_or_bg_finish = record.session.status == SessionStatus::Running;
        self.providers.track_tasks(&mut record, |tasks| {
            for event in update
                .entries
                .iter()
                .flat_map(|entry| &entry.background_events)
            {
                if event.action == "finish" {
                    saw_activity_or_bg_finish = true;
                }
                tasks.apply(event, Utc::now());
            }
        });
        let phone_prompts =
            TimelineService::new(self.store.clone()).list_phone_prompts(&record.session.id, 64)?;
        let session_id = record.session.id.clone();
        let conv_tag = conversation_tag(&record, &update.source);
        let deferred_before = record.deferred_done_at.is_some();
        // How a turn has ended and what the agent has said, for the user. It has no part in the status.
        let (mut has_end, mut found) = (false, None);
        let mut said = None;
        let run = record.clone();
        let session = &mut record.session;
        let (was, preview) = (session.status, session.preview.clone());
        let mut completed = false;
        for entry in update.entries {
            if let Some(at) = written(&entry) {
                self.went_on(&pane.instance_id, at);
            }
            if entry.role == axon_providers::COMMAND_DONE {
                self.settle_input(&pane.instance_id, |d| {
                    d.reported();
                    d.command_reported(&entry.text, written(&entry));
                })?;
                // Nothing else ends what a command has begun. But one that was
                // typed during a turn does not end that.
                if session.status == SessionStatus::Running {
                    let over = self.dialogs.lock().unwrap().turn_is_over(&pane.instance_id);
                    match over {
                        true => session.status = SessionStatus::Idle,
                        // The next look at the session file tells.
                        false => record.state_known = false,
                    }
                }
                continue;
            }
            // One that has not come through the box tells nothing about it.
            if entry.role == "user"
                && crate::from_box(&entry.text)
                && !self.courier.has_sent(&pane.instance_id, &entry.text)
            {
                self.settle_input(&pane.instance_id, |d| {
                    d.prompt_noted(&entry.text, written(&entry));
                })?;
            }
            record.state_known = true;
            let end = self.providers.turns.entry(&run, &entry);
            let is_old = self.providers.turns.has_gone_on(&run, &entry);
            match entry.role.as_str() {
                "user" if starts_turn(&entry) => said = Some(words::DONE.into()),
                "assistant" if !entry.text.trim().is_empty() => said = Some(entry.text.clone()),
                axon_providers::INTERRUPT => said = Some(words::INTERRUPTED.into()),
                _ => {}
            }
            if entry.role == axon_providers::INTERRUPT {
                // Only a turn that had begun to answer leaves this entry. Its
                // prompt does not return to the input box.
                self.courier.note_stop(&pane.instance_id, true);
                self.settle_input(&pane.instance_id, |d| {
                    d.interrupted = false;
                    d.stopping = None;
                    d.supposed_end = None;
                    d.dialog = Default::default();
                    d.reported();
                    d.tracker.forget_esc();
                })?;
                self.dialogs.lock().unwrap().clear(&pane.instance_id);
                // Also ends a question or an approval that was still open.
                if session.status != SessionStatus::Idle {
                    completed = true;
                    found = end;
                } else if let Some((_, true)) = end {
                    found = end;
                }
                has_end = true;
                session.status = SessionStatus::Idle;
                continue;
            }
            if !entry.text.is_empty() {
                session.preview = clip_line(&entry.text, 160);
            }
            // Pending prompts can overlay older buffered user/assistant text. If
            // no dialog is known, a hook was missed, as during a restart.
            if session.status != SessionStatus::Waiting
                || !self.dialogs.lock().unwrap().is_open(&pane.instance_id)
            {
                match entry.role.as_str() {
                    "user" if starts_turn(&entry) => {
                        let began = written(&entry);
                        let at = began.map(|t| t.timestamp());
                        self.settle_input(&pane.instance_id, |d| {
                            if let Some(began) = began {
                                d.turn_began(began);
                            }
                            if self.courier.has_sent(&pane.instance_id, &entry.text) {
                                return;
                            }
                            // Claude tells it itself, and can also wake itself.
                            if !claude {
                                self.courier.note_stop(&pane.instance_id, false);
                            }
                            // Nothing was pressed since this prompt, which so
                            // came from the box. Claude can also wake itself,
                            // whatever covers its box.
                            let last = d.last_key.map(|t| t.timestamp());
                            if !claude && at.is_some() && at >= last {
                                d.prompted();
                                d.not_interrupted();
                            } else {
                                d.reported();
                            }
                        })?;
                        // Otherwise the turn that it has begun may be over.
                        if !is_old {
                            saw_activity_or_bg_finish = true;
                            completed = false;
                            (has_end, found) = (false, None);
                            session.status = SessionStatus::Running;
                        }
                    }
                    "tool" | "thinking" | "tool_result" => {
                        saw_activity_or_bg_finish = true;
                        if session.status == SessionStatus::Waiting {
                            session.status = SessionStatus::Running;
                        }
                    }
                    "question" if !self.has_reported(&pane.instance_id) => {
                        session.status = SessionStatus::Waiting;
                    }
                    "assistant" if entry.is_final == Some(true) && !is_old => {
                        // It had gone on after all.
                        if session.status == SessionStatus::Idle
                            && let Some(at) = written(&entry)
                            && self.take_supposed_end(&pane.instance_id, at)
                        {
                            session.status = SessionStatus::Running;
                        }
                        if session.status == SessionStatus::Running
                            || (session.unread_count == 0
                                && (!deferred_before || saw_activity_or_bg_finish))
                        {
                            completed = true;
                            found = end;
                        } else if let Some((_, true)) = end {
                            // The status cannot tell that it went on by itself.
                            found = end;
                        }
                        has_end = true;
                        session.status = SessionStatus::Idle;
                    }
                    _ => {}
                }
            }
            let item = timeline_item(&session_id, &conv_tag, entry)?;
            if item.item_type == TimelineItemType::User && !phone_prompts.is_empty() {
                let mut echoed = self.providers.echoed_prompts.lock().unwrap();
                let seen = echoed.entry(session_id.clone()).or_default();
                if let Some(matched) = phone_prompts
                    .iter()
                    .filter(|db| !seen.contains(&db.id) && phone_prompt_matches_jsonl(db, &item))
                    .min_by_key(|db| (item.ts.timestamp() - db.ts.timestamp()).abs())
                {
                    seen.insert(matched.id.clone());
                    continue;
                }
            }
            timeline.push(item);
        }
        crate::agent_messages::mark_new(&self.store, &record.pane_key, &mut timeline)?;
        let completed = super::resolve_turn_completion(
            &mut record,
            completed,
            super::CompletionHint::Observed,
            Utc::now().timestamp(),
        );
        let was_put_off = completed && !has_end;
        if was_put_off {
            self.providers.turns.told_late(&record);
        }
        // Nobody works any more, so a tool or a prompt says nothing here.
        if record.session.status == SessionStatus::Idle {
            record.session.preview = if said.is_none() && was == SessionStatus::Idle {
                preview
            } else {
                let words = self.providers.turns.preview(&record).or(said);
                clip_line(words.as_deref().unwrap_or(words::DONE.get()), 160)
            };
        }
        let (rev, seq) = self.publish_session_ephemeral(&mut record, completed, &timeline)?;
        if was_put_off {
            self.enqueue(&record, crate::push::Notice::Done(rev, seq));
        } else if let Some((id, _)) = found
            && record.deferred_done_at.is_none()
        {
            self.enqueue(&record, crate::push::Notice::Found(id, seq));
        }
        Ok(())
    }
}

fn written(entry: &ChatEntry) -> Option<chrono::DateTime<Utc>> {
    let at = chrono::DateTime::parse_from_rfc3339(&entry.ts).ok()?;
    Some(at.to_utc())
}

/// A shell command typed into the agent (`! ls`) is a user entry, but nothing
/// reports the end of a turn after it.
pub(super) fn starts_turn(entry: &ChatEntry) -> bool {
    entry.role == "user" && !entry.text.starts_with("! ")
}

/// Whether the user has stopped the agent and has sent nothing since.
pub(super) fn ends_with_a_stop(entries: &[ChatEntry]) -> bool {
    let is_input = |e: &ChatEntry| starts_turn(e) && !e.text.starts_with("<task-notification");
    let mut entries = entries.iter().rev();
    let last = entries.find(|e| e.role == axon_providers::INTERRUPT || is_input(e));
    last.is_some_and(|e| e.role == axon_providers::INTERRUPT)
}

/// The status after these entries. None if they do not tell.
pub(super) fn status_after(entries: &[ChatEntry]) -> Option<SessionStatus> {
    entries.iter().rev().find_map(|e| match e.role.as_str() {
        axon_providers::INTERRUPT => Some(SessionStatus::Idle),
        "assistant" if e.is_final == Some(true) => Some(SessionStatus::Idle),
        "question" => Some(SessionStatus::Waiting),
        "assistant" | "tool" | "thinking" | "tool_result" => Some(SessionStatus::Running),
        _ => starts_turn(e).then_some(SessionStatus::Running),
    })
}

/// Deterministic 12-hex-char fingerprint identifying a single native
/// conversation/run under `sessions.id`, preventing ID and cursor collisions
/// after `/clear`, new Codex rollouts, or new Agy conversations while staying
/// stable across daemon restarts and same-session directory moves.
pub(crate) fn conversation_tag(record: &SessionRecord, source: &str) -> String {
    let input = if !record.native_session_id.is_empty() {
        format!("{}\0id:{}", record.run_id, record.native_session_id)
    } else {
        let path = if !source.is_empty() {
            source
        } else {
            &record.transcript_path
        };
        format!("{}\0path:{path}", record.run_id)
    };
    axon_proto::auth::sha256_hex(input)[..12].to_owned()
}

pub(crate) fn jsonl_item_id(session_id: &str, conv_tag: &str, source_id: &str) -> String {
    if source_id.is_empty() {
        fresh_id()
    } else {
        format!("jsonl:{session_id}:{conv_tag}:{source_id}")
    }
}

pub(crate) fn parse_jsonl_cursor(
    session_id: &str,
    item_id: &str,
) -> Option<(String, HistoryCursor)> {
    let prefix = format!("jsonl:{session_id}:");
    let rest = item_id.strip_prefix(&prefix)?;
    let (tag, raw) = rest.split_once(':')?;
    if tag.len() != 12 || !tag.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((tag.to_owned(), HistoryCursor::parse_source_id(raw)?))
}

fn normalize_for_dedup(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn phone_prompt_matches_jsonl(db: &TimelineItem, jsonl: &TimelineItem) -> bool {
    if db.item_type != TimelineItemType::User
        || db.origin.is_empty()
        || db.origin == "terminal"
        || jsonl.item_type != TimelineItemType::User
    {
        return false;
    }
    if (jsonl.ts.timestamp() - db.ts.timestamp()).abs() > 120 {
        return false;
    }
    let j = normalize_for_dedup(&jsonl.text);
    if j.is_empty() {
        return false;
    }
    let is = |text: &str| j == normalize_for_dedup(text);
    if is(&db.text) {
        return true;
    }
    // An older version may have sent it, or put it into the queue.
    !db.attachments.is_empty()
        && [files::injected_text, files::old_injected_text]
            .iter()
            .any(|told| is(&told(&db.text, &db.attachments)) || is(&told("", &db.attachments)))
}

/// Drop JSONL user echoes that correspond 1-to-1 with persisted phone-origin prompts.
pub(crate) fn dedup_jsonl_against_phone_prompts(
    jsonl: Vec<TimelineItem>,
    phone_prompts: &[TimelineItem],
) -> Vec<TimelineItem> {
    if phone_prompts.is_empty() || jsonl.is_empty() {
        return jsonl;
    }
    let mut pairs: Vec<(i64, usize, usize)> = Vec::new();
    for (ji, j) in jsonl.iter().enumerate() {
        if j.item_type != TimelineItemType::User {
            continue;
        }
        for (di, d) in phone_prompts.iter().enumerate() {
            if phone_prompt_matches_jsonl(d, j) {
                pairs.push(((j.ts.timestamp() - d.ts.timestamp()).abs(), ji, di));
            }
        }
    }
    pairs.sort_unstable();
    let mut used_db = vec![false; phone_prompts.len()];
    let mut drop_jsonl = vec![false; jsonl.len()];
    for (_, ji, di) in pairs {
        if !used_db[di] && !drop_jsonl[ji] {
            used_db[di] = true;
            drop_jsonl[ji] = true;
        }
    }
    jsonl
        .into_iter()
        .enumerate()
        .filter_map(|(i, item)| (!drop_jsonl[i]).then_some(item))
        .collect()
}

pub(crate) fn timeline_item(
    session_id: &str,
    conv_tag: &str,
    entry: ChatEntry,
) -> Result<TimelineItem> {
    timeline_item_at(session_id, conv_tag, entry, Utc::now())
}

/// The label of a step: its own if it has one, or else what kind of step it is with
/// what it is about.
fn named(kind: Word, own: &str, about: &str) -> String {
    match (own.trim(), about.trim()) {
        ("", "") => kind.into(),
        ("", about) => clip_line(&words::with_detail(kind, about), 100),
        (own, _) => clip_line(own, 100),
    }
}

pub(crate) fn timeline_item_at(
    session_id: &str,
    conv_tag: &str,
    entry: ChatEntry,
    fallback_ts: DateTime<Utc>,
) -> Result<TimelineItem> {
    let mut item = TimelineItem {
        id: jsonl_item_id(session_id, conv_tag, &entry.source_id),
        ts: entry.ts.parse().unwrap_or(fallback_ts),
        is_final: entry.is_final,
        questions: serde_json::from_value(json!(entry.questions))?,
        tool_diffs: serde_json::from_value(json!(entry.tool_diffs))?,
        diff_summary: serde_json::from_value(json!(entry.diff_summary))?,
        background_events: entry
            .background_events
            .iter()
            .map(|event| json!(event))
            .collect(),
        ..Default::default()
    };
    match entry.role.as_str() {
        "user" => {
            item.item_type = TimelineItemType::User;
            item.origin = "terminal".into();
            item.text = entry.text;
        }
        "assistant" => {
            item.item_type = TimelineItemType::Assistant;
            item.markdown = entry.text;
        }
        _ => {
            item.item_type = TimelineItemType::Steps;
            let kind = StepKind::from_role(entry.role.as_str());
            let (label, detail) = match entry.role.as_str() {
                "question" => {
                    let fallback = entry
                        .questions
                        .iter()
                        .map(|q| q.question.trim())
                        .filter(|q| !q.is_empty())
                        .collect::<Vec<_>>()
                        .join(words::SEMICOLON.get());
                    let detail = if entry.text.trim().is_empty() {
                        fallback
                    } else {
                        entry.text
                    };
                    (named(words::QUESTION, &entry.tool_label, &detail), detail)
                }
                "background" | "bg_event" => {
                    let fallback = entry
                        .background_events
                        .iter()
                        .filter_map(|ev| {
                            let title = ev.title.trim();
                            let detail = ev.detail.trim();
                            let action = ev.action.trim();
                            let id = ev.id.trim();
                            if !title.is_empty() && !detail.is_empty() {
                                Some(words::with_detail(title, detail))
                            } else if !title.is_empty() && !action.is_empty() {
                                Some(words::with_remark(title, action))
                            } else if !title.is_empty() {
                                Some(title.to_owned())
                            } else if !detail.is_empty() {
                                Some(detail.to_owned())
                            } else if !action.is_empty() && !id.is_empty() {
                                Some(format!("{action} {id}"))
                            } else if !action.is_empty() {
                                Some(action.to_owned())
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(words::SEMICOLON.get());
                    let detail = if entry.text.trim().is_empty() {
                        fallback
                    } else {
                        entry.text
                    };
                    let label = named(words::BACKGROUND_TASK, &entry.tool_label, &detail);
                    (label, detail)
                }
                _ => {
                    let label = if entry.tool_label.is_empty() {
                        clip_line(&entry.text, 100)
                    } else {
                        entry.tool_label
                    };
                    (label, entry.text)
                }
            };
            item.summary = label.clone();
            item.items.push(StepItem {
                label,
                kind,
                detail,
                status: if entry.is_error { "error" } else { "ok" }.into(),
                ..Default::default()
            });
        }
    }
    Ok(item)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_providers::{DiffFile, DiffSummary, PromptQuestion};

    #[tokio::test]
    async fn readiness_waiter_is_registered_before_lock_acquisition() {
        use futures_util::FutureExt;
        let providers = Providers::default();
        let held = providers.bindings.lock().await;
        let waiting = providers.lock_bindings();
        tokio::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());

        // A single permit distinguishes an already registered waiter from
        // an unpolled future. A later waiter must not be able to steal it.
        providers.ready.notify_one();
        assert!(providers.ready.notified().now_or_never().is_none());
        drop(held);
        assert!(waiting.await.unwrap().is_none());
    }

    #[test]
    fn run_switch_fences_batches_even_when_provider_reuses_path() {
        let mut record = crate::runtime::fixture();
        record.transcript_path = "/tmp/test.jsonl".into();
        let first = target(&record);
        // Same run + provider with changed cwd/transcript_path must still match ingest filter.
        let mut moved = record.clone();
        moved.session.cwd = "/tmp/worktree".into();
        moved.transcript_path = "/tmp/worktree/test.jsonl".into();
        assert_eq!(moved.run_id, first.session_id);
        assert_eq!(moved.session.provider, first.provider_id);

        record.run_id = fresh_id();
        assert_ne!(record.run_id, first.session_id);
    }

    /// Before an update, Axon wrote Chinese words before a path and as the text of
    /// a message without one. Its messages are still in conversations and queues.
    #[test]
    fn a_message_with_files_is_known_by_the_words_of_every_version() {
        let ts: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let file = |kind: &str, path: &str| {
            json!({"id": path, "kind": kind, "name": "a", "mimeType": "", "size": 1,
                "url": "", "localPath": path, "createdAt": ts})
        };
        let phone = |text: &str| TimelineItem {
            item_type: TimelineItemType::User,
            origin: "iphone".into(),
            text: text.into(),
            attachments: serde_json::from_value(json!([
                file("image", "/m/a b.png"),
                file("file", "/m/c.txt")
            ]))
            .unwrap(),
            ts,
            ..Default::default()
        };
        let written = |text: &str| TimelineItem {
            item_type: TimelineItemType::User,
            text: text.into(),
            ts,
            ..Default::default()
        };
        let (new, old) = (
            "Image: /m/a b.png\nFile: /m/c.txt",
            "图片在: /m/a b.png\n文件在: /m/c.txt",
        );
        for paths in [new, old] {
            let is = |db: &TimelineItem, text: &str| phone_prompt_matches_jsonl(db, &written(text));
            assert!(is(&phone("look"), &format!("{paths}\nlook")), "{paths}");
            assert!(!is(&phone("look"), &format!("{paths}\nother")), "{paths}");
            for label in ["[2 files] a, …", "[2 个附件] a 等"] {
                assert!(is(&phone(label), paths), "{label}: {paths}");
            }
            let mut other = phone("[2 files] a, …");
            other.attachments[1].local_path = "/m/d.txt".into();
            assert!(!is(&other, paths), "{paths}");
        }
    }

    #[test]
    fn preserves_structured_transcript_data_and_whole_seconds() {
        let item = timeline_item(
            "node:s1",
            "0123456789ab",
            ChatEntry {
                role: "assistant".into(),
                ts: "2026-01-02T03:04:05.123Z".into(),
                is_final: Some(true),
                text: "done".into(),
                source_id: "o42:0".into(),
                diff_summary: Some(DiffSummary {
                    file_count: 1,
                    ..Default::default()
                }),
                tool_diffs: vec![DiffFile {
                    path: "test.rs".into(),
                    ..Default::default()
                }],
                questions: vec![PromptQuestion {
                    question: "Proceed?".into(),
                    ..Default::default()
                }],
                background_events: vec![BackgroundTaskEvent {
                    action: "start".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .unwrap();
        let wire = json!(item);
        assert_eq!(wire["id"], "jsonl:node:s1:0123456789ab:o42:0");
        assert_eq!(wire["ts"], "2026-01-02T03:04:05Z");
        assert_eq!(wire["type"], "assistant");
        assert_eq!(wire["markdown"], "done");
        assert_eq!(wire["isFinal"], true);
        assert_eq!(wire["diffSummary"]["fileCount"], 1);
        assert_eq!(wire["toolDiffs"][0]["path"], "test.rs");
        assert_eq!(wire["questions"][0]["question"], "Proceed?");
        assert_eq!(wire["backgroundEvents"][0]["action"], "start");
    }

    #[test]
    fn steps_kind_is_restricted_to_protocol_enum_and_preserves_question_and_background_context() {
        let allowed = ["thinking", "tool", "tool_result"];
        let cases = [
            ChatEntry {
                role: "thinking".into(),
                text: "analyzing".into(),
                source_id: "s1".into(),
                ..Default::default()
            },
            ChatEntry {
                role: "tool".into(),
                tool_label: "bash(ls)".into(),
                text: "ls".into(),
                source_id: "s2".into(),
                ..Default::default()
            },
            ChatEntry {
                role: "tool_result".into(),
                text: "ok".into(),
                source_id: "s3".into(),
                ..Default::default()
            },
            ChatEntry {
                role: "question".into(),
                text: String::new(),
                source_id: "s4".into(),
                questions: vec![PromptQuestion {
                    question: "Pick deployment target?".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ChatEntry {
                role: "background".into(),
                tool_label: "Scheduled task: look around every hour".into(),
                text: "Scheduled task: look around every hour".into(),
                source_id: "s5".into(),
                ..Default::default()
            },
            ChatEntry {
                role: "bg_event".into(),
                text: String::new(),
                source_id: "s6".into(),
                background_events: vec![BackgroundTaskEvent {
                    id: "t1".into(),
                    action: "done".into(),
                    title: "cargo test".into(),
                    detail: "all passed".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ChatEntry {
                role: "future_role".into(),
                text: "new provider entry".into(),
                source_id: "s7".into(),
                ..Default::default()
            },
        ];

        let mut wires = Vec::new();
        for entry in cases {
            let role = entry.role.clone();
            let item = timeline_item("node:s1", "0123456789ab", entry).unwrap();
            let wire = json!(item);
            assert_eq!(wire["type"], "steps", "role={role}");
            let kind = wire["items"][0]["kind"].as_str().unwrap();
            assert!(
                allowed.contains(&kind),
                "role={role} emitted disallowed kind={kind:?}"
            );
            wires.push((role, wire));
        }

        // Question entry preserves question context in label/detail and structured `questions`.
        let q = &wires[3].1;
        assert_eq!(q["items"][0]["kind"], "tool");
        assert!(
            q["items"][0]["label"]
                .as_str()
                .unwrap()
                .contains("Question")
        );
        assert!(
            q["items"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("Pick deployment target?")
        );
        assert_eq!(q["questions"][0]["question"], "Pick deployment target?");

        // Background & bg_event entries map to tool_result and preserve task info.
        let bg = &wires[4].1;
        assert_eq!(bg["items"][0]["kind"], "tool_result");
        assert_eq!(
            bg["items"][0]["label"],
            "Scheduled task: look around every hour"
        );
        let bg_ev = &wires[5].1;
        assert_eq!(bg_ev["items"][0]["kind"], "tool_result");
        assert!(
            bg_ev["items"][0]["label"]
                .as_str()
                .unwrap()
                .contains("Background task")
        );
        assert!(
            bg_ev["items"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("cargo test")
        );
        assert_eq!(bg_ev["backgroundEvents"][0]["title"], "cargo test");
    }

    /// What it says does not decide what kind of step it is called.
    #[test]
    fn the_label_of_a_step_follows_its_kind_and_the_language() {
        use axon_proto::language::{Language, with};
        let label = |role: &str, own: &str, text: &str| {
            let entry = ChatEntry {
                role: role.into(),
                tool_label: own.into(),
                text: text.into(),
                source_id: "s1".into(),
                ..Default::default()
            };
            let item = timeline_item("node:s1", "0123456789ab", entry).unwrap();
            json!(item)["items"][0]["label"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        for (language, asked, question, task) in [
            (
                Language::En,
                "Question: Which one?",
                "Question",
                "Background task: ls",
            ),
            (Language::Zh, "提问：Which one?", "提问", "后台任务：ls"),
        ] {
            with(language, || {
                assert_eq!(label("question", "", "Which one?"), asked);
                assert_eq!(label("question", "", ""), question);
                assert_eq!(label("background", "", "ls"), task);
                assert_eq!(label("background", "后台 Shell", "ls"), "后台 Shell");
                let words = label("question", "", "提问 Question");
                assert_ne!(words, "提问 Question", "{words}");
            });
        }
    }

    #[test]
    fn follow_exits_cleanly_when_scan_finishes_first_and_avoids_db_semaphore_deadlock() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = axon_proto::config::NodeConfig {
                node_id: "owner".into(),
                db_path: dir.path().join("axon.db").display().to_string(),
                unix_socket: dir.path().join("axon.sock").display().to_string(),
                ..Default::default()
            };
            let store = axon_dispatch::Store::open(&cfg.db_path, "owner").unwrap();
            let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone()).unwrap();
            let mux = axon_mux::NativePtyBackend::new(
                "owner",
                dir.path().join("shims"),
                dir.path().join("axon.sock"),
                std::env::current_exe().unwrap(),
            )
            .unwrap();
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            let (mesh, _worker) =
                Mesh::new(cfg, Default::default(), store, channels, mux, stop_rx, None).unwrap();

            // Hold all DB permits while follow() starts so scan_screens queues on the FIFO
            // database semaphore, then release and trigger stop_tx (so `scan` exits before
            // `cancel`, exercising the `_ = &mut scan` arm without double-polling `scan`).
            let permits = mesh.database.hold().await.unwrap();
            let (_cancel_tx, cancel_rx) = oneshot::channel::<()>();
            let follow_mesh = mesh.clone();
            let handle = tokio::spawn(async move { follow_mesh.follow(cancel_rx).await });

            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(permits);
            tokio::time::sleep(Duration::from_millis(30)).await;
            stop_tx.send_replace(true);

            let res = tokio::time::timeout(Duration::from_secs(3), handle)
                .await
                .expect("follow() should exit without deadlocking")
                .expect("follow() must not panic on completed scan JoinHandle");
            assert!(res.is_ok(), "{res:?}");
        });
    }
}
