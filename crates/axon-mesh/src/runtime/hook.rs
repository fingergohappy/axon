use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    ApprovalService, QuestionService, ReferralService, SessionRecord, SessionService,
    WorkspaceTreeService,
};
use axon_mux::{Mux, ProcessInfo};
use axon_proto::{
    address::{InstanceId, validate_id},
    config::Approvals,
    v1::{
        PendingApproval, PendingQuestion, PromptQuestion, ProviderId, QuestionAnswer,
        QuestionAnswers, SessionStatus, TimelineItem, TimelineItemType,
    },
    v2::PaneLifecycleState,
};
use axon_providers::{
    NormalizedHookEvent, NormalizedHookEventType as Event, SubagentReport, clip_line,
};
use axum::{Extension, Json, extract::State};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Value, json};

use super::fresh_id;
use crate::{
    Api, Mesh,
    workers::gate::{self, Foreground},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Hook {
    provider: ProviderId,
    #[serde(default, alias = "pane_id")]
    pane_id: Option<String>,
    #[serde(default, alias = "instance_id")]
    instance_id: Option<String>,
    #[serde(flatten)]
    fields: serde_json::Map<String, Value>,
}

impl Hook {
    fn instance(&self) -> Option<&str> {
        self.instance_id.as_deref().filter(|id| !id.is_empty())
    }
}

/// What became of a hook.
#[derive(Default)]
pub(super) struct Taken {
    pub(super) accepted: bool,
    /// The approval or question that the process of this hook can wait for.
    ask: Option<String>,
    /// The agent that gave the task is asked first. With the launch that asks,
    /// and whether the request is new.
    pub(super) referral: Option<(String, InstanceId, bool)>,
}

pub(super) struct HookCaller {
    pid: u32,
    ancestors: Vec<u32>,
    pane_processes: Option<Vec<ProcessInfo>>,
}

/// The process that Codex shares among its terminals names the pane that has
/// started it, if any, whichever terminal its hook is for.
fn is_from_shared_codex(ancestors: &[u32]) -> bool {
    // The hook itself, a shell or two, then Codex.
    let mut near = ancestors.iter().take(5);
    near.any(|pid| {
        axon_mux::proc::argv(*pid)
            .is_some_and(|argv| axon_providers::codex::is_shared_process(&argv))
    })
}

pub(crate) async fn hook(
    State(mesh): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(request): Json<Hook>,
) -> Api<Value> {
    let caller_pid = peer.and_then(|Extension(c)| c.0.pid);
    let target_pane = match request.pane_id.as_deref().filter(|s| !s.is_empty()) {
        Some(pane_id) => Some(pane_id.to_owned()),
        None => match caller_pid {
            Some(pid) => mesh
                .db(move |m| {
                    Ok(m.caller_pane_sync(pid, true)?
                        .map(|p| p.pane_key.pane_id().to_owned()))
                })
                .await
                .ok()
                .flatten(),
            None => None,
        },
    };
    let caller = if let Some(pid) = caller_pid {
        let is_codex = request.provider == ProviderId::Codex;
        let (ancestors, is_shared) = tokio::task::spawn_blocking(move || {
            let ancestors: Vec<_> = (axon_mux::process_ancestors(pid).0.into_iter())
                .map(|(p, _)| p)
                .collect();
            let is_shared = is_codex && is_from_shared_codex(&ancestors);
            (ancestors, is_shared)
        })
        .await
        .unwrap_or_default();
        if is_shared {
            tracing::debug!(pid, "ignoring a hook from the common process of Codex");
            return Ok(Json(json!({"ok":true,"accepted":false})));
        }
        let pane_processes = match target_pane.as_deref() {
            Some(pane_id) => mesh.mux.inspect_pane_processes(pane_id).await.ok(),
            None => None,
        };
        Some(HookCaller {
            pid,
            ancestors,
            pane_processes,
        })
    } else {
        None
    };
    let hook_event_name = request
        .fields
        .get("payload")
        .and_then(|p| p.get("hook_event_name"))
        .or_else(|| request.fields.get("hook_event_name"))
        .and_then(Value::as_str);
    let is_question =
        request.fields.get("payload").unwrap_or(&Value::Null)["tool_name"] == "AskUserQuestion";
    let popup_snapshot = if matches!(hook_event_name, Some("Notification" | "PermissionRequest"))
        && !is_question
        && let Some(pane_id) = target_pane.as_deref()
        && let Ok(raw_screen) = mesh.mux.peek_capture(pane_id, 40, true).await
    {
        let clean = axon_providers::usage::strip_ansi(&raw_screen);
        let provider_hint = format!("{:?}", request.provider).to_ascii_lowercase();
        if axon_providers::usage::detect_screen_activity(&clean, &provider_hint)
            == axon_providers::usage::ScreenActivity::Waiting
        {
            crate::interaction::extract_approval_popup(&clean).map(|p| p.body_fingerprint)
        } else {
            None
        }
    } else {
        None
    };
    let approvals = match asks_for(&request) {
        true => {
            let named = request.instance().map(str::parse);
            let agent = match (named, caller_pid) {
                (Some(named), _) => named.ok(),
                (None, Some(pid)) => {
                    let pane = mesh.db(move |m| m.caller_pane_sync(pid, true)).await?;
                    pane.map(|pane| pane.instance_id)
                }
                (None, None) => None,
            };
            mesh.approvals(agent).await
        }
        false => None,
    };
    let Taken {
        accepted,
        ask,
        referral,
    } = mesh
        .db(move |m| m.ingest_hook(request, caller, popup_snapshot, approvals))
        .await?;
    if let Some((id, instance, true)) = referral.clone() {
        let m = mesh.clone();
        tokio::spawn(async move { m.refer(id, instance).await });
    }
    if let Some(id) = ask {
        // The phone shows it already, so its process must soon be ready.
        let m = mesh.clone();
        tokio::spawn(async move {
            if let Err(error) = m.sync_targets(true).await {
                tracing::warn!(%error, "cannot follow the transcripts");
            }
        });
        let ask = mesh.asker(caller_pid, id.clone()).await?;
        if ask.is_none() {
            mesh.askers.forget(&id);
            if let Some((id, ..)) = referral {
                // Only keys can answer it.
                mesh.leave_to_user(&id, "no process waits for the answer")
                    .await;
            }
        }
        return Ok(Json(json!({"ok":true,"accepted":true,"ask":ask})));
    }
    if accepted {
        mesh.sync_targets(true).await?;
    }
    Ok(Json(json!({"ok":true,"accepted":accepted})))
}

/// Whether Claude wants a permission or an answer with this hook.
fn asks_for(request: &Hook) -> bool {
    let fields = &request.fields;
    let payload = fields.get("payload").and_then(Value::as_object);
    let of = |key: &str| payload.unwrap_or(fields).get(key).and_then(Value::as_str);
    request.provider == ProviderId::Claude
        && match of("hook_event_name") {
            Some("PermissionRequest") => true,
            Some("PreToolUse") => of("tool_name") == Some("AskUserQuestion"),
            _ => false,
        }
}

impl Mesh {
    /// What the process of this hook needs to wait for an answer, if it may.
    async fn asker(&self, caller: Option<u32>, perm_id: String) -> Result<Option<Value>> {
        let Some(pid) = caller else {
            return Ok(None);
        };
        let pane = self.db(move |m| m.caller_pane_sync(pid, true)).await?;
        let Some(pane) = pane else {
            return Ok(None);
        };
        let (id, instance) = (pane.pane_key.pane_id(), &pane.instance_id);
        let agent = self
            .hook_of(id, instance, ProviderId::Claude, caller)
            .await?;
        Ok(agent
            .map(|agent| json!({"permId":perm_id,"paneId":id,"instanceId":instance,"agent":agent})))
    }

    pub(super) fn ingest_hook(
        &self,
        mut req: Hook,
        caller: Option<HookCaller>,
        popup_snapshot: Option<String>,
        // If a lead may be asked before the user.
        approvals: Option<Approvals>,
    ) -> Result<Taken> {
        let caller_pid = caller.as_ref().map(|c| c.pid);
        // The CLI envelopes the provider payload. Also accept Nekox's flat
        // provider fields, with the same mandatory native launch fence.
        let mut payload = req
            .fields
            .remove("payload")
            .unwrap_or(Value::Object(req.fields));
        ensure!(payload.is_object(), "invalid hook payload");
        let mut pane_id = req.pane_id.filter(|s| !s.is_empty());
        let mut instance_id = req.instance_id.filter(|s| !s.is_empty());
        let caller_pane = if let Some(pid) = caller_pid {
            self.caller_pane_sync(pid, true)?
        } else {
            None
        };
        if (pane_id.is_none() || instance_id.is_none())
            && let Some(pane) = caller_pane.as_ref()
        {
            if pane_id.is_none() {
                pane_id = Some(pane.pane_key.pane_id().to_owned());
            }
            if instance_id.is_none() {
                instance_id = Some(pane.instance_id.to_string());
            }
        }
        let pane_id = pane_id.context("missing pane_id")?;
        let instance_id: InstanceId = instance_id.context("missing instance_id")?.parse()?;
        validate_id(&pane_id)?;
        let pane = WorkspaceTreeService::new(self.store.clone()).instance(&instance_id)?;
        ensure!(
            pane.pane_key.pane_id() == pane_id
                && matches!(
                    pane.lifecycle_state,
                    PaneLifecycleState::Live | PaneLifecycleState::Creating
                ),
            "stale hook"
        );
        if let Some(caller_pane) = caller_pane.as_ref() {
            if caller_pane.instance_id != pane.instance_id {
                return Ok(Taken::default());
            }
            if let Some(caller) = caller.as_ref()
                && let Some(processes) = caller.pane_processes.as_deref()
                && !hook_caller_matches_foreground(caller.pid, &caller.ancestors, processes)
            {
                tracing::debug!(
                    pane = %pane_id,
                    caller_pid = caller.pid,
                    "ignoring hook from non-foreground or nested agent process"
                );
                return Ok(Taken::default());
            }
        }
        for (name, expected) in [
            ("paneId", pane_id.as_str()),
            ("pane_id", &pane_id),
            ("instanceId", instance_id.as_str()),
            ("instance_id", instance_id.as_str()),
        ] {
            if let Some(value) = payload[name].as_str().filter(|v| !v.is_empty()) {
                ensure!(value == expected, "hook identity mismatch");
            }
        }
        let adapter = self
            .providers
            .registry
            .get(req.provider)
            .context("unknown provider")?;
        // From here on the hook names it, and its file is not read again.
        let subagent = adapter.subagent(&payload);
        let by_subagent = subagent.is_some();
        if let Some(id) = subagent {
            payload["agent_id"] = id.into();
        }
        let Some(event) = adapter.normalize_hook(&payload) else {
            if let Some(report) = adapter.subagent_report(&payload) {
                self.note_subagent(&instance_id, req.provider, &report)?;
            }
            return Ok(Taken::default());
        };
        // Only matters if it has left a dialog behind.
        let agent_ended = payload["hook_event_name"] == "SubagentStop";
        if agent_ended
            && !self
                .dialogs
                .lock()
                .unwrap()
                .has_dialog_of(&instance_id, &payload)
        {
            return Ok(Taken::default());
        }
        let batch_ended = payload["hook_event_name"] == "PostToolBatch";
        if batch_ended && !self.dialogs.lock().unwrap().asks(&instance_id, &payload) {
            return Ok(Taken::default());
        }
        if !event.session_id.is_empty() {
            validate_id(&event.session_id)?;
        }
        let sessions = SessionService::new(self.store.clone());
        let old = sessions
            .by_instance(instance_id.as_str())?
            .filter(|r| r.active);
        // The process that runs the hook belongs to the agent in the foreground.
        let agent = caller
            .as_ref()
            .and_then(|c| match gate::foreground(c.pane_processes.as_deref()?) {
                Foreground::Agent(agent) | Foreground::Busy(agent) => Some(agent),
                _ => None,
            })
            .filter(|agent| agent.provider_id == event.provider_id);
        let mut replaced = false;
        let mut record = match old {
            Some(mut old) if old.session.provider == event.provider_id => {
                if let Some(agent) = &agent {
                    replaced = super::screen::follow_process(&mut old, agent.pid);
                }
                if !event.session_id.is_empty()
                    && !old.native_session_id.is_empty()
                    && event.session_id != old.native_session_id
                {
                    ensure!(
                        event.event_type == Event::SessionStart,
                        "stale provider run"
                    );
                    old.run_id = fresh_id();
                    old.transcript_path.clear();
                    old.session.preview.clear();
                    old.session.background_tasks.clear();
                    old.deferred_done_at = None;
                }
                old
            }
            Some(_) if event.event_type != Event::SessionStart => anyhow::bail!("stale provider"),
            None if event.event_type == Event::SessionEnd => return Ok(Taken::default()),
            _ => {
                let mut new = self.providers.new_session(&pane, event.provider_id)?;
                if let Some(agent) = &agent {
                    super::screen::follow_process(&mut new, agent.pid);
                }
                new
            }
        };
        if !event.session_id.is_empty() {
            record.native_session_id.clone_from(&event.session_id);
        }
        if !event.transcript_path.is_empty() {
            record.transcript_path.clone_from(&event.transcript_path);
        }
        if !event.cwd.is_empty() {
            record.session.cwd.clone_from(&event.cwd);
        }
        let mut request_id = None;
        let mut ask = None;
        if matches!(event.event_type, Event::Permission | Event::Question) {
            // Claude runs this one while it shows the dialog, and takes an answer from it.
            let waits = event.provider_id == ProviderId::Claude
                && payload["hook_event_name"] == "PermissionRequest";
            // It has announced its question a moment ago, with an id that is missing here.
            let announced = {
                let dialogs = self.dialogs.lock().unwrap();
                match event.event_type {
                    Event::Question => dialogs.question(&instance_id, &payload),
                    _ => None,
                }
            };
            if waits && let Some((id, is_open)) = announced {
                let service = ReferralService::new(self.store.clone());
                let referral = service.of(&record.session.id, &record.run_id, &id)?;
                // It can have been answered before this hook got here.
                return Ok(Taken {
                    accepted: true,
                    ask: is_open.then_some(id),
                    referral: referral.map(|r| (r.id, instance_id, false)),
                });
            }
            let explicit_id = prompt_id(&payload);
            let session = &record.session.id;
            let run = &record.run_id;
            // Claude fires a richer `PermissionRequest` (with tool_name & tool_input)
            // followed by a bare `Notification(permission_prompt)` lacking
            // tool_input/permId. Keep the richer pending card intact (#62). It also
            // comes a few seconds after a question.
            if event.event_type == Event::Permission
                && payload["hook_event_name"].as_str() == Some("Notification")
                && explicit_id.is_none()
                && payload.get("tool_input").is_none()
                && (self.askers.any(&instance_id)
                    || self.dialogs.lock().unwrap().has_question(&instance_id)
                    // After a restart nothing else knows of it until its hook is back.
                    || QuestionService::new(self.store.clone()).has_pending(session, run)?
                    || ApprovalService::new(self.store.clone())
                        .has_recent_pending(session, run, 10)?)
            {
                return Ok(Taken::default());
            }
            let id = explicit_id.map_or_else(fresh_id, str::to_owned);
            // An old request can be redelivered after the user has responded.
            // Do not move its session back to waiting even if SQLite correctly
            // ignores a second insert of the same request.
            let known = if event.event_type == Event::Permission {
                ApprovalService::new(self.store.clone())
                    .get(session, run, &id)?
                    .is_some()
            } else {
                QuestionService::new(self.store.clone())
                    .get(session, run, &id)?
                    .is_some()
            };
            if known {
                return Ok(Taken::default());
            }
            payload["permId"] = id.as_str().into();
            ask = waits.then(|| id.clone());
            if event.provider_id == ProviderId::Claude
                && (waits || event.event_type == Event::Question)
            {
                self.askers.expect(&instance_id, &id);
            }
            request_id = Some(id);
        }
        let kind = event.event_type;
        // What a tool of a subagent has done does not tell what the agent itself does.
        let is_beside = by_subagent && kind == Event::ToolUse;
        record.state_known |= !is_beside;
        record.hook_at = (kind != Event::SessionEnd).then(|| Utc::now().timestamp_millis());
        if replaced {
            // What the last one has reported says nothing about this one.
            self.forget_agent(&instance_id)?;
        }
        self.note_prompt_report(&instance_id, req.provider, kind, &payload)?;
        let (was_open, open, turn_over, gone, has_closed) = {
            let mut dialogs = self.dialogs.lock().unwrap();
            let was_open = dialogs.is_open(&instance_id);
            let held = dialogs.held_by(&instance_id, &payload);
            let requests = dialogs.requests(&instance_id);
            if agent_ended {
                dialogs.agent_ended(&instance_id, &payload);
            } else if !batch_ended {
                let is_awaited = |id: &str| self.askers.has(&instance_id, id);
                dialogs.goes_on(&instance_id, kind, &payload, is_awaited);
            }
            let open = if batch_ended {
                // Otherwise it says nothing new.
                if !dialogs.batch_ended(&instance_id, &payload) {
                    return Ok(Taken::default());
                }
                dialogs.is_open(&instance_id)
            } else {
                dialogs.report(&instance_id, kind, &payload)
            };
            // Messages wait while an answered dialog may still be there.
            let over = dialogs.turn_is_over(&instance_id) && !dialogs.is_closing(&instance_id);
            let mut gone = crate::gone(requests, &dialogs.requests(&instance_id));
            // After a restart no dialog is known until its hook is back.
            if payload["tool_response"]["answers"].is_object()
                && let Some(id) = prompt_id(&payload)
                && !gone.iter().any(|g| g == id)
            {
                gone.push(id.into());
            }
            let has_closed = dialogs.held_by(&instance_id, &payload) < held;
            (was_open, open, over, gone, has_closed)
        };
        // Those that are still open keep the session waiting.
        for id in &gone {
            if payload["tool_response"]["answers"].is_object() {
                let key = [&record.session.id, &record.run_id, id].map(String::as_str);
                let referral =
                    ReferralService::new(self.store.clone()).of(key[0], key[1], key[2])?;
                let answers = |q: &PendingQuestion| {
                    let put = Self::as_put(q.clone(), referral.as_ref());
                    given(&put, &payload["tool_response"]["answers"])
                };
                QuestionService::new(self.store.clone()).answered_in_terminal(key, answers)?;
            }
            sessions.expire_prompt(&record.session.id, &record.run_id, id)?;
        }
        if was_open && !open {
            let answered = kind == Event::ToolUse && !agent_ended;
            self.dialog_closed(&instance_id, answered)?;
        }
        let preview = record.session.preview.clone();
        let unread = record.session.unread_count;
        // It had gone on after all, so this is the end of its turn.
        if matches!(kind, Event::TurnDone | Event::Error)
            && record.session.status == SessionStatus::Idle
            && self.take_supposed_end(&instance_id, Utc::now())
        {
            record.session.status = SessionStatus::Running;
        }
        let status = record.session.status;
        if event.provider_id == ProviderId::Agy {
            let is_over = kind == Event::TurnDone
                && event.fully_idle == Some(true)
                && !super::reply::is_interruption(&event.summary);
            // A subagent that has ended may still wake it, until it does.
            let is_woken = kind == Event::UserPrompt && status == SessionStatus::Idle;
            if is_over || is_woken {
                self.providers.track_tasks(&mut record, |tasks| {
                    tasks.end_reported(is_over, Utc::now());
                });
            }
        }
        let done = apply_hook(&mut record, &event);
        // Only a subagent goes on.
        if kind == Event::ToolUse && turn_over {
            record.session.status = SessionStatus::Idle;
            record.session.preview.clone_from(&preview);
        } else if is_beside {
            // The agent goes on once the dialog of this subagent is closed. It can wait for another
            // one that is not known, as after a restart.
            if status != SessionStatus::Waiting || !has_closed {
                record.session.status = status;
            }
            record.session.preview.clone_from(&preview);
        }
        let is_news = !by_subagent && self.providers.turns.hook(&record, &event);
        if kind == Event::TurnDone {
            let words = self.providers.turns.preview(&record);
            record.session.preview = clip_line(&words.unwrap_or_default(), 160);
        }
        if open && record.active {
            record.session.status = SessionStatus::Waiting;
            // The dialog of a subagent outlives the turn.
            if kind == Event::TurnDone {
                record.session.preview = preview;
            }
        }
        let mut prompt = request_id
            .map(|id| Self::request_input(&record, event, &payload, id, popup_snapshot))
            .transpose()?;
        let request = prompt.as_ref().and_then(|item| {
            let question = item.question.as_ref().map(|q| (&q.ask_id, true));
            let approval = item.approval.as_ref().map(|a| (&a.perm_id, false));
            approval.filter(|_| ask.is_some()).or(question)
        });
        let referral = approvals
            .zip(request)
            .and_then(|(approvals, (id, is_question))| {
                let found =
                    self.referral_for(&approvals, &pane, &record, id, is_question, &payload);
                // Whatever is wrong with it, the user can still answer.
                found.unwrap_or_else(|error| {
                    tracing::warn!(%error, "cannot ask the lead, so the user is asked");
                    None
                })
            });
        let referral = referral.map(|mut referral| {
            if let Some(approval) = prompt.as_mut().and_then(|i| i.approval.as_mut()) {
                Self::complete(&mut referral, approval);
            }
            if let Some(question) = prompt.as_mut().and_then(|i| i.question.as_mut()) {
                Self::complete_question(question);
            }
            // The user is not told of it yet.
            record.session.unread_count = unread;
            referral
        });
        let (rev, seq) =
            self.publish_request(&mut record, done, prompt.as_slice(), referral.as_ref())?;
        if kind == Event::UserPrompt {
            self.confirm_late(&pane.pane_key, &instance_id)?;
            if let Some(text) = payload["prompt"].as_str() {
                let sent = (text.to_owned(), Utc::now());
                self.settle_by_prompts(&pane.pane_key, &instance_id, &[sent])?;
            }
        }
        use crate::push::Notice;
        if referral.is_some() {
            // The user is told when the lead passes it on, or does not answer.
        } else if let Some(a) = prompt.as_ref().and_then(|i| i.approval.as_ref()) {
            self.enqueue(&record, Notice::Approval(&a.perm_id, seq));
        } else if let Some(q) = prompt.as_ref().and_then(|i| i.question.as_ref()) {
            self.enqueue(&record, Notice::Question(&q.ask_id, seq));
        } else if kind == Event::Error {
            self.enqueue(&record, Notice::Error(seq));
        } else if is_news {
            // Without a new `rev`, a notice of this one may have been sent.
            let notice = match done {
                true => Notice::Done(rev, seq),
                false => Notice::Ended(seq),
            };
            self.enqueue(&record, notice);
        }
        Ok(Taken {
            accepted: true,
            ask,
            referral: referral.map(|r| (r.id, instance_id, true)),
        })
    }

    /// Changes nothing but the list of tasks. Whether clients see the agent as running follows from
    /// that, see `subagents` in axon-dispatch.
    fn note_subagent(
        &self,
        instance: &InstanceId,
        provider: ProviderId,
        report: &SubagentReport,
    ) -> Result<()> {
        let sessions = SessionService::new(self.store.clone());
        let Some(mut record) = sessions.by_instance(instance.as_str())?.filter(|r| {
            // Those of an earlier conversation say nothing about this one.
            let is_its_own = r.native_session_id == report.root;
            r.active && r.session.provider == provider && is_its_own
        }) else {
            return Ok(());
        };
        let before = record.session.background_tasks.clone();
        self.providers.track_tasks(&mut record, |tasks| {
            tasks.report_subagent(&report.id, report.ended, Utc::now());
        });
        if record.session.background_tasks != before {
            self.publish_session(&mut record, false, &[])?;
        }
        Ok(())
    }

    fn request_input(
        record: &SessionRecord,
        event: NormalizedHookEvent,
        raw: &Value,
        id: String,
        popup_snapshot: Option<String>,
    ) -> Result<TimelineItem> {
        let session_id = &record.session.id;
        let now = Utc::now();
        let mut item = TimelineItem {
            id: fresh_id(),
            ts: now,
            ..Default::default()
        };
        if event.event_type == Event::Permission {
            let command = ["command", "cmd", "file_path", "path"]
                .iter()
                .filter_map(|k| raw["tool_input"][k].as_str().map(str::trim))
                .find(|v| !v.is_empty())
                .unwrap_or(&event.summary)
                .to_owned();
            let description = raw["tool_input"]["description"]
                .as_str()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or_default()
                .to_owned();
            let approval = PendingApproval {
                perm_id: id,
                session_id: session_id.clone(),
                command,
                summary: event.summary,
                description,
                screen_tail: popup_snapshot.unwrap_or_default(),
                created_at: now,
                ..Default::default()
            };
            item.item_type = TimelineItemType::Approval;
            item.approval = Some(approval);
        } else {
            let question = PendingQuestion {
                ask_id: id,
                session_id: session_id.clone(),
                title: event.summary,
                questions: serde_json::from_value(json!(event.questions))?,
                created_at: now,
                ..Default::default()
            };
            item.item_type = TimelineItemType::Question;
            item.question = Some(question);
        }
        Ok(item)
    }
}

/// What the user chose in Claude's own dialog.
fn given(question: &PendingQuestion, answers: &Value) -> QuestionAnswers {
    let answer = |q: &PromptQuestion| {
        let (_, text) = answers
            .as_object()?
            .iter()
            .find(|(k, _)| k.trim() == q.question)?;
        let mut rest = text.as_str()?.trim();
        let mut answer = QuestionAnswer::default();
        let mut other = Vec::new();
        while !rest.is_empty() {
            // A label can contain what stands between two of them.
            let follows = |label: &str| {
                let after = rest.strip_prefix(label)?;
                match after.strip_prefix(", ") {
                    Some(after) if q.multi_select => Some(after),
                    _ => after.is_empty().then_some(after),
                }
            };
            let options = q.options.iter().filter(|o| !o.label.is_empty());
            let chosen = options.filter_map(|o| Some((o, follows(&o.label)?)));
            if let Some((option, after)) = chosen.max_by_key(|(o, _)| o.label.len()) {
                answer.selected_ids.push(option.id.clone());
                rest = after;
            } else if q.multi_select {
                let (part, after) = rest.split_once(", ").unwrap_or((rest, ""));
                other.push(part);
                rest = after;
            } else {
                other.push(rest);
                rest = "";
            }
        }
        answer.custom_text = other.join(", ");
        Some((q.id.clone(), answer))
    };
    question.questions.iter().filter_map(answer).collect()
}

fn prompt_id(raw: &Value) -> Option<&str> {
    [
        "permission_id",
        "permissionId",
        "permId",
        "askId",
        "tool_use_id",
        "toolUseId",
        "request_id",
        "requestId",
    ]
    .iter()
    .find_map(|k| raw[k].as_str().filter(|v| !v.is_empty()))
}

fn apply_hook(record: &mut SessionRecord, event: &NormalizedHookEvent) -> bool {
    use Event::*;
    let previous = record.session.status;
    record.session.status = match event.event_type {
        UserPrompt | ToolUse => SessionStatus::Running,
        Waiting | Permission | Question => {
            if previous != SessionStatus::Waiting {
                record.session.unread_count += 1;
            }
            SessionStatus::Waiting
        }
        SessionEnd => {
            record.active = false;
            SessionStatus::Idle
        }
        TurnDone | Error | SessionStart => SessionStatus::Idle,
    };
    // See `reply` for the first. Why it ended says less than what the agent has said.
    if !matches!(event.event_type, TurnDone | SessionEnd) && !event.summary.is_empty() {
        record.session.preview = clip_line(&event.summary, 160);
    }
    let candidate_done = matches!(event.event_type, TurnDone | Error)
        && (previous != SessionStatus::Idle || record.session.unread_count == 0);
    let immediate = event.event_type == Error
        || event.event_type == TurnDone && super::reply::is_interruption(&event.summary);
    super::resolve_turn_completion(
        record,
        candidate_done,
        super::CompletionHint::Hook {
            fully_idle: event.fully_idle,
            immediate,
        },
        Utc::now().timestamp(),
    )
}

fn is_agent_process(proc: &ProcessInfo) -> bool {
    agent_of(&proc.comm, proc.args.split_whitespace()).is_some()
}

/// The agent that this program is, or that it runs if it is an interpreter.
pub(crate) fn agent_of<'a>(
    comm: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> Option<ProviderId> {
    if axon_providers::is_bare_shell(comm, &[], "") {
        return None;
    }
    let prefix = {
        let mut args = args.into_iter();
        let mut out = args.next().unwrap_or_default().to_owned();
        // `rg claude` only looks for the word.
        let program = out.rsplit('/').next().unwrap_or_default();
        if [comm, program].into_iter().any(axon_providers::is_wrapper) {
            for arg in args {
                out.push(' ');
                out.push_str(arg);
                if !arg.starts_with('-') {
                    break;
                }
            }
        }
        out
    };
    [
        ProviderId::Claude,
        ProviderId::Codex,
        ProviderId::Pi,
        ProviderId::OpenCode,
        ProviderId::Agy,
    ]
    .into_iter()
    .find(|provider| {
        let sig = axon_providers::signature(*provider);
        sig.comm.is_match(comm) || sig.args.is_match(&prefix)
    })
}

fn hook_caller_matches_foreground(
    caller_pid: u32,
    ancestors: &[u32],
    processes: &[ProcessInfo],
) -> bool {
    let fg_pid = match gate::foreground(processes) {
        Foreground::Agent(agent) | Foreground::Busy(agent) => agent.pid,
        Foreground::Shell | Foreground::Unknown => return false,
    };
    if caller_pid == fg_pid {
        return true;
    }
    let Some(fg_pos) = ancestors.iter().position(|&pid| pid == fg_pid) else {
        return false;
    };
    for &ancestor_pid in &ancestors[..fg_pos] {
        if ancestor_pid == caller_pid {
            continue;
        }
        if let Some(proc) = processes.iter().find(|p| p.pid == ancestor_pid)
            && is_agent_process(proc)
        {
            return false;
        }
    }
    true
}

#[test]
fn hook_caller_accepts_foreground_child_and_rejects_nested_or_sibling_agents() {
    let proc = |pid, ppid, pgid, stat: &str, comm: &str, args: &str| ProcessInfo {
        pid,
        ppid,
        pgid,
        tty: "pts/1".into(),
        tty_raw: None,
        modes: None,
        stat: stat.into(),
        comm: comm.into(),
        args: args.into(),
        argv: Vec::new(),
        holds_tty: None,
    };
    let procs = vec![
        proc(100, 1, 100, "Ss", "bash", "-bash"),
        proc(200, 100, 200, "Sl+", "claude", "claude"),
        proc(
            201,
            200,
            200,
            "S+",
            "sh",
            "sh -c axon hook --provider claude",
        ),
        proc(202, 201, 200, "R+", "axon", "axon hook --provider claude"),
        proc(210, 200, 200, "S+", "bash", "bash -c claude -p hi"),
        proc(211, 210, 200, "Sl+", "claude", "claude -p hi"),
        proc(
            212,
            211,
            200,
            "S+",
            "sh",
            "sh -c axon hook --provider claude",
        ),
        proc(213, 212, 200, "R+", "axon", "axon hook --provider claude"),
        proc(300, 100, 300, "Sl", "claude", "claude -p bg"),
        proc(301, 300, 300, "R", "axon", "axon hook --provider claude"),
    ];
    // Direct hook invoked by foreground Claude -> accepted.
    assert!(hook_caller_matches_foreground(
        202,
        &[202, 201, 200, 100, 1],
        &procs
    ));
    // Nested `claude -p` spawned under foreground Claude's Bash -> rejected.
    assert!(!hook_caller_matches_foreground(
        213,
        &[213, 212, 211, 210, 200, 100, 1],
        &procs
    ));
    // Sibling background `claude -p` under the same shell -> rejected.
    assert!(!hook_caller_matches_foreground(
        301,
        &[301, 300, 100, 1],
        &procs
    ));
    // Pane with only a bare shell foreground -> rejected.
    let shell_only = vec![proc(100, 1, 100, "Ss+", "bash", "-bash")];
    assert!(!hook_caller_matches_foreground(
        202,
        &[202, 100, 1],
        &shell_only
    ));
}

#[test]
fn normalized_hooks_drive_session_and_unread_state() {
    use crate::runtime::{fixture, state};
    use axon_proto::topology::AgentState;
    let adapter = axon_providers::default_registry()
        .get(ProviderId::Claude)
        .unwrap();
    let mut record = fixture();
    let mut apply = |raw| {
        let done = apply_hook(&mut record, &adapter.normalize_hook(&raw).unwrap());
        (done, state(record.session.status, done))
    };
    assert_eq!(
        apply(json!({"hook_event_name":"UserPromptSubmit"})),
        (false, AgentState::Running)
    );
    assert_eq!(
        apply(json!({"hook_event_name":"Notification","notification_type":"permission_prompt"})),
        (false, AgentState::Waiting)
    );
    assert_eq!(
        apply(json!({"hook_event_name":"Stop"})),
        (true, AgentState::Done)
    );
    assert_eq!(
        apply(json!({"hook_event_name":"SessionEnd"})),
        (false, AgentState::Idle)
    );
    assert!(!record.active);
}

#[test]
fn answers_from_the_terminal_name_the_options() {
    let options = |labels: &[&str]| {
        let all = labels.iter().enumerate();
        json!(
            all.map(|(i, l)| json!({"id": format!("o{i}"), "label": l, "description": ""}))
                .collect::<Vec<_>>()
        )
    };
    let labels = ["Fast", "Fast, simple", "Safe"];
    let question: PendingQuestion = serde_json::from_value(json!({
        "askId": "a", "sessionId": "s", "title": "t", "createdAt": "2026-01-01T00:00:00Z", "status": "pending",
        "questions": [
            {"id": "one", "header": "", "question": "One?", "multiSelect": false, "options": options(&labels)},
            {"id": "all", "header": "", "question": "All?", "multiSelect": true, "options": options(&labels)}],
    }))
    .unwrap();
    let chosen = |id: &str, text: &str| {
        let answers = json!({" One? ": text, "All?": text});
        let answer = given(&question, &answers).remove(id).unwrap();
        (answer.selected_ids.join(" "), answer.custom_text)
    };
    let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(chosen("one", "Fast, simple"), pair("o1", ""));
    assert_eq!(chosen("one", "Fast, Safe"), pair("", "Fast, Safe"));
    assert_eq!(chosen("all", "Fast, simple, Safe"), pair("o1 o2", ""));
    assert_eq!(chosen("all", "Fast, Safe"), pair("o0 o2", ""));
    assert_eq!(chosen("all", "Safe, 1, 2"), pair("o2", "1, 2"));
    assert_eq!(chosen("all", ""), pair("", ""));
}

/// The common process of Codex names the pane it was started from. Its hooks are
/// for any terminal.
#[cfg(test)]
#[tokio::test]
async fn a_hook_of_the_common_process_is_not_for_the_pane_it_names() -> Result<()> {
    use std::{io::BufRead, os::unix::process::CommandExt, process};
    let f = crate::agent_fixture::AgentFixture::new().await?;
    std::fs::write(f.dir().join("app-server"), "sleep 30 & echo $!; wait")?;
    for (listens, accepted) in [("unix:///tmp/none", false), ("stdio://", true)] {
        let mut server = process::Command::new("/bin/sh")
            .arg0("codex")
            .args(["app-server", "--listen", listens])
            .current_dir(f.dir())
            .stdout(process::Stdio::piped())
            .spawn()?;
        let mut pid = String::new();
        std::io::BufReader::new(server.stdout.take().unwrap()).read_line(&mut pid)?;
        let caller = pid.trim().parse()?;
        let request = serde_json::from_value(json!({
            "provider": "codex",
            "paneId": f.pane.pane_key.pane_id(),
            "instanceId": f.pane.instance_id.to_string(),
            "payload": {"hook_event_name": "UserPromptSubmit", "session_id": "t-1", "prompt": "hi"},
        }))?;
        let peer = axum::extract::ConnectInfo(crate::LocalPeer { pid: Some(caller) });
        // An accepted one ends in an error: nothing reads the transcripts here.
        let _ = hook(State(f.mesh.clone()), Some(Extension(peer)), Json(request)).await;
        process::Command::new("/bin/kill")
            .arg(pid.trim())
            .status()?;
        server.wait()?;
        let sessions = SessionService::new(f.mesh.store.clone());
        let record = sessions.by_instance(f.pane.instance_id.as_str())?;
        let session = record.map(|r| r.native_session_id).unwrap_or_default();
        assert_eq!(session == "t-1", accepted, "{listens}");
    }
    f.close().await;
    Ok(())
}

#[test]
fn an_empty_instance_is_none() {
    let of = |id: Value| {
        let hook = json!({"provider": "claude", "instanceId": id});
        let hook: Hook = serde_json::from_value(hook).unwrap();
        hook.instance().map(str::to_owned)
    };
    assert_eq!(of("".into()), None);
    assert_eq!(of("i-1".into()), Some("i-1".into()));
}
