//! Only the owner enqueues a notice, after committing the observation. Peer
//! projections, WS replay and cold transcript seeds never enter this queue.
mod client;
pub(crate) use client::apns_key_path;

use crate::{
    Mesh,
    rest::devices,
    runtime::{provider, reply::Wait},
};
use anyhow::Result;
use axon_dispatch::{
    ApprovalService, DeviceService, PromptState, PushDedupService, QuestionService,
    ReadStateService, SessionRecord, SessionService,
};
use axon_proto::{
    address::PaneKey,
    config::NodeConfig,
    v1::{DeviceRecord, SessionStatus},
    words,
};
use axon_providers::plain_line;
use chrono::Utc;
use client::{InvalidTokens, LiveActivityUpdate, Notification, Parts, PushClient};
use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{Notify, mpsc};

pub(crate) const DEFAULT_WAITING_FALLBACK_DELAY: Duration = Duration::from_secs(20);

/// agy says that it is done about two seconds before it has written its reply. The hook of the
/// others comes within the same time after it, or is lost.
const TURN_WAIT: Duration = Duration::from_secs(5);

/// Before the second and last try, if there was no connection.
const PAUSE: Duration = Duration::from_millis(if cfg!(test) { 1500 } else { 5000 });

/// So many of them can wait for it at the same time.
const SECOND_TRIES: usize = if cfg!(test) { 4 } else { 64 };

pub(crate) enum Notice<'a> {
    Approval(&'a str, i64),
    Question(&'a str, i64),
    Done(u64, i64),
    /// The same, but the status did not show that it ends now.
    Ended(i64),
    /// Only the session file tells this end.
    Found(u64, i64),
    Error(i64),
    Message(&'a str, i64),
    /// What the user has written did not get to the agent, which has gone.
    Lost(&'a [String]),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PushKind {
    Done,
    Error,
    Message,
    Lost,
    Approval(String),
    Question(String),
}

#[derive(Clone)]
struct Job {
    queued_at: tokio::time::Instant,
    key: String,
    run: String,
    kind: PushKind,
    notification: Notification,
    live: LiveActivityUpdate,
    /// What it says, if that is Markdown.
    words: Option<String>,
    /// What has to be known before.
    wait: Option<Wait>,
    /// How things were then.
    status: SessionStatus,
    /// Its number, and how many have ended.
    turn: (usize, usize),
    /// It has waited for the desktop.
    has_waited: bool,
    /// On the second try, what the first one has not sent.
    again: Option<Parts>,
}

pub(super) struct Queue(mpsc::Sender<Job>);

pub(super) struct Worker {
    client: Arc<PushClient>,
    jobs: mpsc::Receiver<Job>,
}

#[cfg(test)]
impl Worker {
    /// What the live activity shows after the notices that wait here.
    pub(crate) fn drain_live(&mut self) -> Vec<(String, String)> {
        std::iter::from_fn(|| self.jobs.try_recv().ok())
            .map(|job| (job.live.status, job.live.event))
            .collect()
    }

    /// What the notices say of messages that were not delivered.
    pub(crate) fn drain_lost(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.jobs.try_recv().ok())
            .filter(|job| job.kind == PushKind::Lost)
            .filter_map(|job| job.words)
            .collect()
    }

    pub(crate) fn drain_done_pushes(&mut self) -> usize {
        let mut count = 0;
        while let Ok(job) = self.jobs.try_recv() {
            if job.kind == PushKind::Done {
                count += 1;
            }
        }
        count
    }
}

pub(super) fn setup(config: &NodeConfig) -> Result<(Option<Queue>, Option<Worker>)> {
    if config.push_relay().is_none()
        && [
            &config.apns_key_path,
            &config.apns_key_id,
            &config.apns_team_id,
            &config.apns_bundle_id,
            &config.bark_url,
        ]
        .iter()
        .all(|v| v.trim().is_empty())
    {
        return Ok((None, None));
    }
    let client = Arc::new(PushClient::new(config)?);
    let (tx, jobs) = mpsc::channel(256);
    Ok((Some(Queue(tx)), Some(Worker { client, jobs })))
}

impl Mesh {
    pub(crate) fn enqueue(&self, r: &SessionRecord, notice: Notice<'_>) {
        self.enqueue_from(r, notice, None);
    }

    /// `from`: the agent that passes it on, and what it says about it.
    pub(crate) fn enqueue_from(
        &self,
        r: &SessionRecord,
        notice: Notice<'_>,
        from: Option<(&str, &str)>,
    ) {
        let Some(queue) = &self.push else { return };
        let s = &r.session;
        if !r.active || !s.attached || s.muted {
            return;
        }
        let mut n = Notification {
            title: format!(
                "{} · {}",
                axon_providers::clip_line(
                    if s.short_title.is_empty() {
                        &s.title
                    } else {
                        &s.short_title
                    },
                    64
                ),
                s.machine_id
            ),
            body: axon_providers::clip_line(&s.preview, 160),
            session_id: s.id.clone(),
            machine_id: s.machine_id.clone(),
            provider: provider(s.provider).as_str().into(),
            ..Default::default()
        };
        if let Some((name, note)) = from {
            n.title = words::from_lead(axon_providers::clip_line(name, 64), &s.machine_id);
            n.body = words::lead_says(note);
        }
        let mut lost = None;
        let mut wait = None;
        let (category, event, key, action, seq, kind) = match notice {
            Notice::Approval(id, seq) => {
                n.perm_id = id.into();
                (
                    "SILIGO_APPROVAL",
                    "approval.requested",
                    format!("approval:{id}"),
                    Some(words::NEEDS_APPROVAL),
                    seq,
                    PushKind::Approval(id.into()),
                )
            }
            Notice::Question(id, seq) => {
                n.ask_id = id.into();
                (
                    "SILIGO_QUESTION",
                    "question.requested",
                    format!("question:{id}"),
                    Some(words::NEEDS_CHOICE),
                    seq,
                    PushKind::Question(id.into()),
                )
            }
            Notice::Done(rev, seq) => (
                "SILIGO_TURN_DONE",
                "session.upsert",
                format!("done:{rev}"),
                None,
                seq,
                PushKind::Done,
            ),
            Notice::Ended(seq) => (
                "SILIGO_TURN_DONE",
                "session.upsert",
                format!("ended:{seq}"),
                None,
                seq,
                PushKind::Done,
            ),
            Notice::Found(id, seq) => {
                wait = Some(Wait::Hook(id));
                (
                    "SILIGO_TURN_DONE",
                    "session.upsert",
                    format!("found:{seq}"),
                    None,
                    seq,
                    PushKind::Done,
                )
            }
            Notice::Error(seq) => (
                "SILIGO_ERROR",
                "session.upsert",
                format!("error:{seq}"),
                None,
                seq,
                PushKind::Error,
            ),
            Notice::Message(id, seq) => (
                "SILIGO_TURN_DONE",
                "timeline.append",
                format!("message:{id}"),
                None,
                seq,
                PushKind::Message,
            ),
            Notice::Lost(texts) => {
                let first = texts.first().map(String::as_str).unwrap_or_default();
                lost = Some(match texts.len() {
                    1 => words::not_delivered(first),
                    count => words::these_not_delivered(count, first),
                });
                let seq = self.store.cursor().map_or(0, |cursor| cursor.seq);
                (
                    "SILIGO_TURN_DONE",
                    "session.upsert",
                    format!("lost:{seq}"),
                    None,
                    seq,
                    PushKind::Lost,
                )
            }
        };
        // What the user has to approve stays as it is.
        let words = match kind {
            PushKind::Lost => lost,
            PushKind::Done => {
                if wait.is_none() {
                    wait = Some(Wait::Reply(self.providers.turns.last(r)));
                }
                None
            }
            PushKind::Error | PushKind::Message => Some(s.preview.clone()),
            _ => None,
        };
        n.seq = seq;
        n.category = category.into();
        n.event = event.into();
        // An idle one may only wait for its subagents, one of which may have sent this.
        let shown = match s.status {
            SessionStatus::Idle => SessionService::new(self.store.clone())
                .as_told(s.clone())
                .map_or(s.status, |told| told.status),
            status => status,
        };
        let live = LiveActivityUpdate {
            session_id: s.id.clone(),
            status: match shown {
                SessionStatus::Running => "running",
                SessionStatus::Waiting => "waiting",
                SessionStatus::Idle => "idle",
            }
            .into(),
            step_text: axon_providers::clip_line(&n.body, 80),
            ctx_pct: s.ctx_pct,
            pending_action: action.map(String::from),
            event: if shown == SessionStatus::Idle {
                "end"
            } else {
                "update"
            }
            .into(),
            ..Default::default()
        };
        if queue
            .0
            .try_send(Job {
                queued_at: tokio::time::Instant::now(),
                key: format!("{}:{key}", r.run_id),
                run: r.run_id.clone(),
                kind,
                notification: n,
                live,
                words,
                wait,
                status: s.status,
                turn: self.providers.turns.number(&s.id, &r.run_id),
                has_waited: false,
                again: None,
            })
            .is_err()
        {
            tracing::warn!("push queue full or closed");
        }
    }

    pub(super) async fn pushes(&self, worker: Option<Worker>) {
        let Some(mut worker) = worker else {
            return std::future::pending().await;
        };
        let mut sweep = tokio::time::interval(Duration::from_secs(3600));
        // By session: what follows a notice that waits for a reply, and how to end that wait.
        let mut held: HashMap<String, (Arc<Notify>, VecDeque<Job>)> = HashMap::new();
        let mut replies = FuturesUnordered::new();
        loop {
            let mut ready = VecDeque::new();
            tokio::select! {
                _ = sweep.tick() => {
                    if self.db(|m| Ok(PushDedupService::new(m.store.clone()).cleanup(Utc::now().timestamp())?)).await.is_err() {
                        tracing::warn!("push claim cleanup failed");
                    }
                }
                Some(job) = worker.jobs.recv() => {
                    if let Some((hurry, after)) = held.get_mut(&job.notification.session_id) {
                        // Another turn that is over can wait as well.
                        if job.kind != PushKind::Done {
                            hurry.notify_one();
                        }
                        after.push_back(job);
                    } else {
                        ready.push_back(job);
                    }
                }
                Some(job) = replies.next() => {
                    let (id, job): (String, Option<Job>) = job;
                    let after = held.remove(&id);
                    ready.extend(job);
                    ready.extend(after.into_iter().flat_map(|(_, jobs)| jobs));
                }
            }
            while let Some(mut job) = ready.pop_front() {
                if let Some(wait) = job.wait.take() {
                    let hurry = Arc::new(Notify::new());
                    if ready.iter().any(|next| next.kind != PushKind::Done) {
                        hurry.notify_one();
                    }
                    let id = job.notification.session_id.clone();
                    held.insert(id.clone(), (hurry.clone(), std::mem::take(&mut ready)));
                    replies.push(async move {
                        job.words = self.await_words(&job, &wait, &hurry).await;
                        (id, job.words.is_some().then_some(job))
                    });
                    continue;
                }
                if let Some(words) = job.words.take() {
                    let line = |limit| {
                        let line = Some(plain_line(&words, limit)).filter(|l| !l.is_empty());
                        line.unwrap_or_else(|| words::DONE.into())
                    };
                    job.notification.body = line(160);
                    job.live.step_text = line(80);
                }
                if self.deliver_push(&worker.client, &job).await.is_err() {
                    tracing::warn!("push dispatch failed");
                }
            }
        }
    }

    /// The words of a turn that is over. None if there is nothing to tell. Takes what is known if
    /// that takes too long, or if `hurry` is told.
    async fn await_words(&self, job: &Job, wait: &Wait, hurry: &Notify) -> Option<String> {
        let (session, turns) = (&job.notification.session_id, &self.providers.turns);
        let mut stop = self.stop.clone();
        tokio::select! {
            biased;
            words = turns.wait_for(session, &job.run, wait) => return words,
            _ = stop.wait_for(|v| *v) => {},
            _ = hurry.notified() => {},
            _ = tokio::time::sleep_until(job.queued_at + TURN_WAIT) => {},
        }
        turns.give_up(session, &job.run, wait)
    }

    fn waiting_fallback_delay(&self) -> Duration {
        Duration::from_millis(self.waiting_fallback_delay_ms.load(Ordering::Relaxed))
    }

    #[cfg(test)]
    pub(crate) fn set_waiting_fallback_delay(&self, delay: Duration) {
        self.waiting_fallback_delay_ms
            .store(delay.as_millis() as u64, Ordering::Relaxed);
    }

    async fn deliver_push(&self, client: &Arc<PushClient>, job: &Job) -> Result<()> {
        let desktop_active = self.desktop_presence.is_active();
        let bark = self.deliver_bark(client, job, desktop_active);
        let phones = async {
            if client.has_device_backend() {
                let ids = self
                    .db(|m| Ok(DeviceService::new(m.store.clone()).ids()?))
                    .await?;
                for batch in ids.chunks(8) {
                    for result in join_all(
                        batch
                            .iter()
                            .map(|id| self.deliver_device(client, job, id, desktop_active)),
                    )
                    .await
                    {
                        if result.is_err() {
                            tracing::warn!("device push failed");
                        }
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let (alerts, devices) = tokio::join!(bark, phones);
        alerts.and(devices)
    }

    async fn deliver_bark(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        desktop_active: bool,
    ) -> Result<()> {
        if !client.has_bark() {
            return Ok(());
        }
        if desktop_active && !job.has_waited {
            match job.kind {
                PushKind::Done | PushKind::Error => return Ok(()),
                PushKind::Approval(_) | PushKind::Question(_) => {
                    self.schedule_delayed_bark(client.clone(), job.clone());
                    return Ok(());
                }
                PushKind::Message | PushKind::Lost => {}
            }
        }
        self.deliver_bark_now(client, job, false).await
    }

    async fn deliver_bark_now(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        require_still_waiting: bool,
    ) -> Result<()> {
        let bark = client.clone();
        if self
            .reserve(job, None, require_still_waiting, move |m, _| {
                let devices = DeviceService::new(m.store.clone()).list()?;
                Ok((!bark.bark_muted(&devices)).then_some(()))
            })
            .await?
            .is_some()
            && client.bark(&job.notification).await
        {
            self.send_again(client, job, None, Parts::default());
        }
        Ok(())
    }

    fn schedule_delayed_bark(&self, client: Arc<PushClient>, mut job: Job) {
        job.has_waited = true;
        let mesh = self.clone();
        tokio::spawn(async move {
            let delay = mesh.waiting_fallback_delay();
            let mut desktop_rx = mesh.desktop_presence.subscribe_active();
            let mut stop = mesh.stop.clone();
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = desktop_rx.wait_for(|active| !*active) => {},
                _ = tokio::time::sleep(delay) => {},
            }
            if mesh.deliver_bark_now(&client, &job, true).await.is_err() {
                tracing::warn!("delayed bark push failed");
            }
        });
    }

    fn schedule_delayed_device(&self, client: Arc<PushClient>, mut job: Job, device_id: String) {
        job.has_waited = true;
        let mesh = self.clone();
        tokio::spawn(async move {
            let delay = mesh.waiting_fallback_delay();
            let mut desktop_rx = mesh.desktop_presence.subscribe_active();
            let mut stop = mesh.stop.clone();
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = desktop_rx.wait_for(|active| !*active) => {},
                _ = tokio::time::sleep(delay) => {},
            }
            if mesh
                .deliver_device_now(&client, &job, &device_id, true)
                .await
                .is_err()
            {
                tracing::warn!("delayed device push failed");
            }
        });
    }

    /// Tries once more what has certainly not been sent, unless it is out of date by then.
    fn send_again(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        device_id: Option<&str>,
        unsent: Parts,
    ) {
        if job.again.is_some() {
            return;
        }
        let Ok(place) = client.second_tries.clone().try_acquire_owned() else {
            tracing::warn!("too many pushes wait for a second try, so one gets none");
            return;
        };
        let (mesh, client, mut job) = (self.clone(), client.clone(), job.clone());
        // The first try has claimed the other key.
        job.key = format!("again:{}", job.key);
        job.again = Some(unsent);
        let device_id = device_id.map(str::to_owned);
        tokio::spawn(async move {
            let _place = place;
            let mut stop = mesh.stop.clone();
            tokio::select! {
                biased;
                _ = stop.wait_for(|v| *v) => return,
                _ = tokio::time::sleep(PAUSE) => {},
            }
            let desktop_active = mesh.desktop_presence.is_active();
            let sent = match &device_id {
                Some(id) => mesh.deliver_device(&client, &job, id, desktop_active).await,
                None => mesh.deliver_bark(&client, &job, desktop_active).await,
            };
            if sent.is_err() {
                tracing::warn!("second try of a push failed");
            }
        });
    }

    // Keep the final session and eligibility checks on the serialized DB
    // lane through dedup. Network requests only begin after commit.
    async fn reserve<T: Send + 'static>(
        &self,
        job: &Job,
        target: Option<&str>,
        require_still_waiting: bool,
        load: impl FnOnce(&Mesh, &SessionRecord) -> Result<Option<T>> + Send + 'static,
    ) -> Result<Option<T>> {
        // An open app shows all the rest itself.
        let is_shown = |m: &Mesh| job.kind != PushKind::Lost && m.presence.active(target);
        if is_shown(self) {
            return Ok(None);
        }
        let id = job.notification.session_id.clone();
        let run = job.run.clone();
        let kind = job.kind.clone();
        let is_prompt = matches!(kind, PushKind::Approval(_) | PushKind::Question(_));
        let is_again = job.again.is_some();
        let require_still_waiting = require_still_waiting || is_again && is_prompt;
        let (status, turn) = (job.status, job.turn);
        let dest = target.unwrap_or("bark").to_owned();
        let key = if target.is_some() {
            job.key.clone()
        } else {
            format!("bark:{}", job.key)
        };
        let claimed = self
            .db(move |m| {
                let current = SessionService::new(m.store.clone()).get(&id)?;
                let Some(record) = current.filter(|r| {
                    // That one may have left its session by now.
                    (r.active || kind == PushKind::Lost)
                        && r.run_id == run
                        && r.session.attached
                        && !r.session.muted
                }) else {
                    return Ok(None);
                };
                // What it needs from the user still gets through. All else is for its lead.
                if matches!(kind, PushKind::Done | PushKind::Error | PushKind::Message)
                    && works_for_an_agent(m, &record.pane_key)?
                {
                    return Ok(None);
                }
                if require_still_waiting
                    && !still_waiting_in_db(m, &id, &run, &kind, record.session.status)?
                {
                    return Ok(None);
                }
                if is_again && !is_prompt {
                    let (begun, ended) = m.providers.turns.number(&id, &run);
                    if begun != turn.0
                        || !matches!(kind, PushKind::Message | PushKind::Lost) && ended != turn.1
                        || kind != PushKind::Lost
                            && status == SessionStatus::Idle
                            && record.session.status != status
                    {
                        return Ok(None);
                    }
                }
                let Some(fresh) = load(m, &record)? else {
                    return Ok(None);
                };
                let won = PushDedupService::new(m.store.clone()).try_claim(
                    &id,
                    &key,
                    &dest,
                    Utc::now().timestamp(),
                )?;
                Ok(won.then_some(fresh))
            })
            .await?;
        Ok(claimed.filter(|_| !is_shown(self)))
    }

    /// The device, and what to send to it.
    async fn claim(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        device_id: &str,
        require_still_waiting: bool,
    ) -> Result<Option<(DeviceRecord, Parts)>> {
        let client = client.clone();
        let session = job.notification.session_id.clone();
        let id = device_id.to_owned();
        let (status, again) = (job.status, job.again);
        self.reserve(job, Some(device_id), require_still_waiting, move |m, r| {
            let parts = match again {
                None => Parts {
                    alert: true,
                    live: true,
                },
                // It must not put an old state in the place of a newer one.
                Some(unsent) => Parts {
                    live: unsent.live && r.session.status == status,
                    ..unsent
                },
            };
            Ok(DeviceService::new(m.store.clone())
                .get(&id)?
                .filter(|fresh| client.can_send(fresh, &session))
                .map(|fresh| (fresh, parts)))
        })
        .await
    }

    async fn deliver_device(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        id: &str,
        desktop_active: bool,
    ) -> Result<()> {
        if desktop_active
            && !job.has_waited
            && !matches!(job.kind, PushKind::Message | PushKind::Lost)
        {
            let lookup_id = id.to_owned();
            let device = self
                .db(move |m| Ok(DeviceService::new(m.store.clone()).get(&lookup_id)?))
                .await?;
            let Some(device) = device else {
                return Ok(());
            };
            if device.mutes_when_desktop_active() {
                if matches!(job.kind, PushKind::Done | PushKind::Error) {
                    return Ok(());
                }
                if matches!(job.kind, PushKind::Approval(_) | PushKind::Question(_)) {
                    self.schedule_delayed_device(client.clone(), job.clone(), id.to_owned());
                    return Ok(());
                }
            }
        }
        self.deliver_device_now(client, job, id, false).await
    }

    async fn deliver_device_now(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        id: &str,
        require_still_waiting: bool,
    ) -> Result<()> {
        let Some((device, parts)) = self.claim(client, job, id, require_still_waiting).await?
        else {
            return Ok(());
        };
        let sent = client
            .send(
                &device,
                parts.alert.then_some(&job.notification),
                parts.live.then_some(&job.live),
            )
            .await;
        if sent.unsent != Parts::default() {
            self.send_again(client, job, Some(id), sent.unsent);
        }
        let invalid = sent.invalid;
        if (invalid.apns || invalid.live)
            && let Some(record) = self
                .db(move |m| clear_invalid(&DeviceService::new(m.store.clone()), device, invalid))
                .await?
        {
            devices::replicate(self, record);
        }
        Ok(())
    }
}

/// Whether another agent opened this pane. A shell in between does not matter, and what the user
/// opened from a shell of their own is theirs. So is an agent whose lead is gone.
fn works_for_an_agent(m: &Mesh, pane_key: &str) -> Result<bool> {
    let metas = ReadStateService::new(m.store.clone());
    let sessions = SessionService::new(m.store.clone());
    let sleep = axon_dispatch::SleepService::new(m.store.clone());
    let mut key: PaneKey = pane_key.parse()?;
    // Parents cannot form a loop on purpose, but nothing checks it.
    for _ in 0..8 {
        let Some(parent) = metas.get(&key)?.parent_pane_key else {
            return Ok(false);
        };
        // Hosts do not know what runs in the panes of others. Shells rarely open any there.
        // One that sleeps does not hear of it, and nothing wakes it because of that.
        if sleep.may_be(&parent.to_string()) && sleep.get(&parent)?.is_some() {
            return Ok(false);
        }
        if parent.is_worker()
            || parent.node_id() != m.store.owner()
            || sessions
                .by_pane(&parent.to_string())?
                .is_some_and(|r| r.active)
        {
            return Ok(true);
        }
        key = parent;
    }
    Ok(false)
}

fn still_waiting_in_db(
    m: &Mesh,
    session_id: &str,
    run_id: &str,
    kind: &PushKind,
    status: SessionStatus,
) -> Result<bool> {
    if status != SessionStatus::Waiting {
        return Ok(false);
    }
    match kind {
        PushKind::Approval(perm_id) => Ok(matches!(
            ApprovalService::new(m.store.clone()).get(session_id, run_id, perm_id)?,
            Some((PromptState::Pending, _))
        )),
        PushKind::Question(ask_id) => Ok(matches!(
            QuestionService::new(m.store.clone()).get(session_id, run_id, ask_id)?,
            Some((PromptState::Pending, _))
        )),
        _ => Ok(true),
    }
}

// Explicit clear wins a tie in DeviceService. Tombstone the exact rejected
// version, never a newer registration that raced the request on another node.
fn clear_invalid(
    svc: &DeviceService,
    sent: DeviceRecord,
    invalid: InvalidTokens,
) -> Result<Option<DeviceRecord>> {
    let Some(current) = svc.get(&sent.device_id)? else {
        return Ok(None);
    };
    if current.environment != sent.environment
        || current.field_versions.environment != sent.field_versions.environment
    {
        return Ok(None);
    }
    let mut patch = DeviceRecord {
        device_id: sent.device_id,
        updated_at: Utc::now(),
        ..Default::default()
    };
    if invalid.apns
        && current.apns_token == sent.apns_token
        && current.field_versions.apns_token == sent.field_versions.apns_token
    {
        patch.field_versions.apns_token = sent.field_versions.apns_token;
    }
    if invalid.live
        && current.live_activity_token == sent.live_activity_token
        && current.field_versions.live_activity_token == sent.field_versions.live_activity_token
    {
        patch.field_versions.live_activity_token = sent.field_versions.live_activity_token;
    }
    if patch.field_versions.apns_token == 0 && patch.field_versions.live_activity_token == 0 {
        return Ok(None);
    }
    Ok(Some(svc.merge(&patch)?))
}

#[cfg(test)]
mod order_tests;
#[cfg(test)]
mod reply_tests;
#[cfg(test)]
mod tests;
