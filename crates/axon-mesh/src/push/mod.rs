//! Only the owner enqueues a notice, after committing the observation. Peer
//! projections, WS replay and cold transcript seeds never enter this queue.
mod client;

use crate::{Mesh, rest::devices, runtime::provider};
use anyhow::Result;
use axon_dispatch::{DeviceService, PushDedupService, SessionRecord, SessionService};
use axon_proto::{
    config::NodeConfig,
    v1::{DeviceRecord, SessionStatus},
};
use chrono::Utc;
use client::{InvalidTokens, LiveActivityUpdate, Notification, PushClient};
use futures_util::future::join_all;
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

pub(crate) enum Notice<'a> {
    Approval(&'a str, i64),
    Question(&'a str, i64),
    Done(u64, i64),
    Error(i64),
    Message(&'a str, i64),
}

struct Job {
    key: String,
    run: String,
    notification: Notification,
    live: LiveActivityUpdate,
}

pub(super) struct Queue(mpsc::Sender<Job>);

pub(super) struct Worker {
    client: Arc<PushClient>,
    jobs: mpsc::Receiver<Job>,
}

pub(super) fn setup(config: &NodeConfig) -> Result<(Option<Queue>, Option<Worker>)> {
    if [
        &config.apns_key_path,
        &config.apns_key_id,
        &config.apns_team_id,
        &config.apns_bundle_id,
        &config.push_relay_url,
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
        let (category, event, key, action, seq) = match notice {
            Notice::Approval(id, seq) => {
                n.perm_id = id.into();
                (
                    "SILIGO_APPROVAL",
                    "approval.requested",
                    format!("approval:{id}"),
                    Some("需要授权"),
                    seq,
                )
            }
            Notice::Question(id, seq) => {
                n.ask_id = id.into();
                (
                    "SILIGO_QUESTION",
                    "question.requested",
                    format!("question:{id}"),
                    Some("等待选择"),
                    seq,
                )
            }
            Notice::Done(rev, seq) => (
                "SILIGO_TURN_DONE",
                "session.upsert",
                format!("done:{rev}"),
                None,
                seq,
            ),
            Notice::Error(seq) => (
                "SILIGO_ERROR",
                "session.upsert",
                format!("error:{seq}"),
                None,
                seq,
            ),
            Notice::Message(id, seq) => (
                "SILIGO_TURN_DONE",
                "timeline.append",
                format!("message:{id}"),
                None,
                seq,
            ),
        };
        n.seq = seq;
        n.category = category.into();
        n.event = event.into();
        let live = LiveActivityUpdate {
            session_id: s.id.clone(),
            status: match s.status {
                SessionStatus::Running => "running",
                SessionStatus::Waiting => "waiting",
                SessionStatus::Idle => "idle",
            }
            .into(),
            step_text: axon_providers::clip_line(&n.body, 80),
            ctx_pct: s.ctx_pct,
            pending_action: action.map(str::to_owned),
            event: if s.status == SessionStatus::Idle {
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
                key: format!("{}:{key}", r.run_id),
                run: r.run_id.clone(),
                notification: n,
                live,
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
        loop {
            tokio::select! {
                _ = sweep.tick() => {
                    if self.db(|m| Ok(PushDedupService::new(m.store.clone()).cleanup(Utc::now().timestamp())?)).await.is_err() {
                        tracing::warn!("push claim cleanup failed");
                    }
                }
                Some(job) = worker.jobs.recv() => {
                    if self.deliver_push(&worker.client, &job).await.is_err() {
                        tracing::warn!("push dispatch failed");
                    }
                }
            }
        }
    }

    async fn deliver_push(&self, client: &Arc<PushClient>, job: &Job) -> Result<()> {
        let bark = async {
            if client.has_bark() && self.reserve(job, None, |_| Ok(Some(()))).await?.is_some() {
                client.bark(&job.notification).await;
            }
            Ok::<_, anyhow::Error>(())
        };
        let phones = async {
            if client.has_device_backend() {
                let ids = self
                    .db(|m| Ok(DeviceService::new(m.store.clone()).ids()?))
                    .await?;
                for batch in ids.chunks(8) {
                    for result in
                        join_all(batch.iter().map(|id| self.deliver_device(client, job, id))).await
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

    // Keep the final session and eligibility checks on the serialized DB
    // lane through dedup. Network requests only begin after commit.
    async fn reserve<T: Send + 'static>(
        &self,
        job: &Job,
        target: Option<&str>,
        load: impl FnOnce(&Mesh) -> Result<Option<T>> + Send + 'static,
    ) -> Result<Option<T>> {
        if self.presence.active(target) {
            return Ok(None);
        }
        let id = job.notification.session_id.clone();
        let run = job.run.clone();
        let dest = target.unwrap_or("bark").to_owned();
        let key = if target.is_some() {
            job.key.clone()
        } else {
            format!("bark:{}", job.key)
        };
        let claimed = self
            .db(move |m| {
                let current = SessionService::new(m.store.clone()).get(&id)?;
                if !current.is_some_and(|r| {
                    r.active && r.run_id == run && r.session.attached && !r.session.muted
                }) {
                    return Ok(None);
                }
                let Some(fresh) = load(m)? else {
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
        Ok(claimed.filter(|_| !self.presence.active(target)))
    }

    async fn claim(
        &self,
        client: &Arc<PushClient>,
        job: &Job,
        device_id: &str,
    ) -> Result<Option<DeviceRecord>> {
        let client = client.clone();
        let session = job.notification.session_id.clone();
        let id = device_id.to_owned();
        self.reserve(job, Some(device_id), move |m| {
            Ok(DeviceService::new(m.store.clone())
                .get(&id)?
                .filter(|fresh| client.can_send(fresh, &session)))
        })
        .await
    }

    async fn deliver_device(&self, client: &Arc<PushClient>, job: &Job, id: &str) -> Result<()> {
        let Some(device) = self.claim(client, job, id).await? else {
            return Ok(());
        };
        let invalid = client
            .send(&device, &job.notification, Some(&job.live))
            .await;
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
mod tests;
