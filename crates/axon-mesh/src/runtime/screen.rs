use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axon_dispatch::{SessionRecord, SessionService, WorkspaceTreeService, tree::PaneInstance};
use axon_mux::Mux;
use axon_proto::{
    v1::SessionStatus,
    v2::{GateState, PaneLifecycleState},
};
use axon_providers::{ModelStateSnapshot, usage};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use tokio::time::{MissedTickBehavior, interval};
use tracing::warn;

use super::provider;
use crate::{
    Mesh,
    workers::gate::{self, Foreground},
};

impl Mesh {
    pub(super) async fn scan_screens(&self) {
        let mut tick = interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if let Err(error) = self.sync_targets(false).await {
                warn!(%error, "cannot refresh transcript bindings");
            }
            let panes = self
                .db(|m| {
                    Ok(WorkspaceTreeService::new(m.store.clone())
                        .snapshot()?
                        .pane_instances)
                })
                .await;
            let Ok(panes) = panes else { continue };
            stream::iter(
                panes
                    .into_iter()
                    .filter(|p| p.lifecycle_state == PaneLifecycleState::Live),
            )
            .for_each_concurrent(4, |pane| async move {
                if let Err(error) = self.sample_screen(pane).await {
                    tracing::debug!(%error, "pane sample unavailable");
                }
            })
            .await;
        }
    }

    pub(crate) async fn sample_screen(&self, pane: PaneInstance) -> Result<()> {
        let id = pane.instance_id.clone();
        let name = pane.pane_key.pane_id();
        ensure!(
            self.mux.observe_gate(name).await?.instance_id == id,
            "stale sample"
        );
        let before = self
            .db(move |m| {
                Ok(SessionService::new(m.store.clone())
                    .by_instance(id.as_str())?
                    .filter(|r| r.active))
            })
            .await?;
        let processes = self.mux.inspect_pane_processes(name).await?;
        let foreground = gate::foreground(&processes);
        let busy = matches!(foreground, Foreground::Busy(_));
        let mut record = match foreground {
            Foreground::Unknown => return Ok(()),
            Foreground::Shell => {
                let Some(mut old) = before.clone() else {
                    return Ok(());
                };
                if Utc::now().timestamp() - old.session.updated_at.timestamp() < 3 {
                    return Ok(());
                }
                old.active = false;
                return self.save_sample(pane, before, old, None).await;
            }
            Foreground::Agent(agent) | Foreground::Busy(agent) => {
                let adapter = self
                    .providers
                    .registry
                    .get(agent.provider_id)
                    .context("unknown provider")?;
                let mut record = match &before {
                    Some(old) if old.session.provider == agent.provider_id => old.clone(),
                    _ => self.providers.new_session(&pane, agent.provider_id)?,
                };
                // A freshly discovered CLI pane need not have emitted a hook.
                if record.session.cwd.is_empty() {
                    let pid = agent.pid;
                    if let Some(cwd) =
                        tokio::task::spawn_blocking(move || super::process_cwd(pid)).await?
                    {
                        record.session.cwd = cwd;
                    }
                }
                if record.transcript_path.is_empty()
                    && let Some(native) = adapter
                        .resolve_native_session(
                            name,
                            agent.pid,
                            &record.session.cwd,
                            false,
                            &self.providers.env,
                        )
                        .await
                    && (record.native_session_id.is_empty()
                        || record.native_session_id == native.session_id)
                {
                    record.native_session_id = native.session_id;
                    record.transcript_path = native.transcript_path;
                }
                record
            }
        };
        let screen = self.mux.peek_capture(name, 40, true).await?;
        let adapter = self
            .providers
            .registry
            .get(record.session.provider)
            .context("unknown provider")?;
        if let Ok(model) = adapter
            .inspect_model_state(name, &screen, &record.transcript_path, &self.providers.env)
            .await
        {
            update_model(&mut record, model);
        }
        self.save_sample(pane, before, record, Some((screen, busy)))
            .await
    }

    async fn save_sample(
        &self,
        pane: PaneInstance,
        before: Option<SessionRecord>,
        mut record: SessionRecord,
        screen: Option<(String, bool)>,
    ) -> Result<()> {
        self.db(move |m| {
            let sessions = SessionService::new(m.store.clone());
            // Discard a slow capture if a hook, exit or transcript batch won the race.
            if WorkspaceTreeService::new(m.store.clone())
                .instance(&pane.instance_id)?
                .lifecycle_state
                != PaneLifecycleState::Live
                || sessions
                    .by_instance(&record.instance_id)?
                    .filter(|r| r.active)
                    != before
            {
                return Ok(());
            }
            let mut done = false;
            if let Some((screen, busy)) = screen {
                let id = provider(record.session.provider).as_str();
                let previous = record.session.status;
                let locked = previous == SessionStatus::Waiting
                    && sessions.has_pending(&record.session.id, &record.run_id)?;
                let age = Utc::now().timestamp() - record.session.updated_at.timestamp();
                let activity = match gate::activity(&usage::strip_ansi(&screen), id) {
                    GateState::Idle if busy => GateState::Running,
                    current => current,
                };
                record.session.status = merge_activity(previous, activity, locked, age);
                done = previous == SessionStatus::Running
                    && record.session.status == SessionStatus::Idle;
                update_usage(&mut record, &screen, id);
                let background = usage::detect_screen_background_tasks(&screen, id);
                m.providers.track_tasks(&mut record, |tracker| {
                    tracker.reconcile_screen(&background, Utc::now());
                });
            }
            if before.as_ref() != Some(&record) {
                let (rev, seq) = m.publish_session(&mut record, done, &[])?;
                if done {
                    m.enqueue(&record, crate::push::Notice::Done(rev, seq));
                }
            }
            Ok(())
        })
        .await
    }
}

fn merge_activity(
    previous: SessionStatus,
    activity: GateState,
    pending: bool,
    age_secs: i64,
) -> SessionStatus {
    // A missing spinner is weak evidence. Give a fresh hook a few frames
    // and never retire an approval by absence of text alone.
    match activity {
        GateState::Waiting => SessionStatus::Waiting,
        _ if pending => SessionStatus::Waiting,
        GateState::Running => SessionStatus::Running,
        GateState::Idle if age_secs >= 3 => SessionStatus::Idle,
        _ => previous,
    }
}

fn update_model(record: &mut SessionRecord, model: ModelStateSnapshot) {
    let s = &mut record.session;
    if !model.current_model_id.is_empty() {
        s.model_id = model.current_model_id;
    }
    if !model.current_model_label.is_empty() {
        s.model_label = model.current_model_label;
    }
    if !model.current_effort.is_empty() {
        s.effort = model.current_effort;
    }
    if let Some(choice) = model
        .models
        .iter()
        .find(|m| m.id == model.current_family_id)
    {
        s.model_short.clone_from(&choice.short_label);
    }
}

fn update_usage(record: &mut SessionRecord, screen: &str, id: &str) {
    let Some(snapshot) = usage::parse_from_screen(screen, id, Default::default()) else {
        return;
    };
    let s = &mut record.session;
    if let Some(pct) = snapshot.context_used_pct {
        s.ctx_pct = pct.into();
    }
    let windows = usage::format_quota_windows(Some(&snapshot));
    if !windows.is_empty() {
        s.quotas = windows;
        let (text, pct) = usage::format_quota_text(Some(&snapshot));
        s.quota_text = text;
        s.quota_pct = pct.into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn screen_cannot_dismiss_pending_prompts_or_recent_activity() {
        use SessionStatus::*;
        assert_eq!(merge_activity(Waiting, GateState::Idle, true, 30), Waiting);
        assert_eq!(
            merge_activity(Waiting, GateState::Running, true, 30),
            Waiting
        );
        assert_eq!(merge_activity(Waiting, GateState::Idle, false, 30), Idle);
        assert_eq!(merge_activity(Running, GateState::Idle, false, 1), Running);
        assert_eq!(
            merge_activity(Running, GateState::Waiting, false, 1),
            Waiting
        );
    }

    #[test]
    fn partial_usage_capture_preserves_last_known_quota() {
        let mut record = crate::runtime::fixture();
        update_usage(
            &mut record,
            "ctx 24% used │ 5h 25% used │ 7d 80% left",
            "claude",
        );
        update_usage(&mut record, "ctx 27% used", "claude");
        assert_eq!(record.session.ctx_pct, 27);
        assert_eq!(record.session.quota_pct, 75);
        assert_eq!(record.session.quotas[1].remaining_pct, 80);
    }
}
