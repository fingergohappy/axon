use anyhow::{Context, Result, ensure};
use axon_dispatch::{
    ApprovalService, QuestionService, SessionRecord, SessionService, WorkspaceTreeService,
};
use axon_proto::{
    address::{InstanceId, validate_id},
    v1::{
        PendingApproval, PendingQuestion, ProviderId, SessionStatus, TimelineItem, TimelineItemType,
    },
    v2::PaneLifecycleState,
};
use axon_providers::{NormalizedHookEvent, NormalizedHookEventType as Event, clip_line};
use axum::{Extension, Json, extract::State};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Value, json};

use super::fresh_id;
use crate::{Api, Mesh};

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

pub(crate) async fn hook(
    State(mesh): State<Mesh>,
    peer: Option<Extension<axum::extract::ConnectInfo<crate::LocalPeer>>>,
    Json(request): Json<Hook>,
) -> Api<Value> {
    let caller_pid = peer.and_then(|Extension(c)| c.0.pid);
    let accepted = mesh.db(move |m| m.ingest_hook(request, caller_pid)).await?;
    if accepted {
        mesh.sync_targets(true).await?;
    }
    Ok(Json(json!({"ok":true,"accepted":accepted})))
}

impl Mesh {
    fn ingest_hook(&self, mut req: Hook, caller_pid: Option<u32>) -> Result<bool> {
        // The CLI envelopes the provider payload. Also accept SiliGo's flat
        // provider fields, with the same mandatory native launch fence.
        let payload = req
            .fields
            .remove("payload")
            .unwrap_or(Value::Object(req.fields));
        ensure!(payload.is_object(), "invalid hook payload");
        let mut pane_id = req.pane_id.filter(|s| !s.is_empty());
        let mut instance_id = req.instance_id.filter(|s| !s.is_empty());
        if (pane_id.is_none() || instance_id.is_none())
            && let Some(pid) = caller_pid
            && let Some(pane) = self.caller_pane_sync(pid, true)?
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
        let Some(event) = adapter.normalize_hook(&payload) else {
            return Ok(false);
        };
        if !event.session_id.is_empty() {
            validate_id(&event.session_id)?;
        }
        let sessions = SessionService::new(self.store.clone());
        let old = sessions
            .by_instance(instance_id.as_str())?
            .filter(|r| r.active);
        let mut record = match old {
            Some(mut old) if old.session.provider == event.provider_id => {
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
                    old.session.background_tasks.clear();
                }
                old
            }
            Some(_) if event.event_type != Event::SessionStart => anyhow::bail!("stale provider"),
            None if event.event_type == Event::SessionEnd => return Ok(false),
            _ => self.providers.new_session(&pane, event.provider_id)?,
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
        if matches!(event.event_type, Event::Permission | Event::Question) {
            let id = prompt_id(&payload).map_or_else(fresh_id, str::to_owned);
            // An old request can be redelivered after the user has responded.
            // Do not move its session back to waiting even if SQLite correctly
            // ignores a second insert of the same request.
            let session = &record.session.id;
            let run = &record.run_id;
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
                return Ok(false);
            }
            request_id = Some(id);
        }
        let kind = event.event_type;
        let done = apply_hook(&mut record, &event);
        let prompt = request_id
            .map(|id| Self::request_input(&record, event, &payload, id))
            .transpose()?;
        let (rev, seq) = self.publish_session(&mut record, done, prompt.as_slice())?;
        use crate::push::Notice;
        if let Some(a) = prompt.as_ref().and_then(|i| i.approval.as_ref()) {
            self.enqueue(&record, Notice::Approval(&a.perm_id, seq));
        } else if let Some(q) = prompt.as_ref().and_then(|i| i.question.as_ref()) {
            self.enqueue(&record, Notice::Question(&q.ask_id, seq));
        } else if kind == Event::Error {
            self.enqueue(&record, Notice::Error(seq));
        } else if done {
            self.enqueue(&record, Notice::Done(rev, seq));
        }
        Ok(true)
    }

    fn request_input(
        record: &SessionRecord,
        event: NormalizedHookEvent,
        raw: &Value,
        id: String,
    ) -> Result<TimelineItem> {
        let session_id = &record.session.id;
        let now = Utc::now();
        let mut item = TimelineItem {
            id: fresh_id(),
            ts: now,
            ..Default::default()
        };
        if event.event_type == Event::Permission {
            let approval = PendingApproval {
                perm_id: id,
                session_id: session_id.clone(),
                command: raw["tool_input"]["command"]
                    .as_str()
                    .unwrap_or(&event.summary)
                    .to_owned(),
                summary: event.summary,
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
    let session = &mut record.session;
    let previous = session.status;
    session.status = match event.event_type {
        UserPrompt | ToolUse => SessionStatus::Running,
        Waiting | Permission | Question => {
            if previous != SessionStatus::Waiting {
                session.unread_count += 1;
            }
            SessionStatus::Waiting
        }
        SessionEnd => {
            record.active = false;
            SessionStatus::Idle
        }
        TurnDone | Error | SessionStart => SessionStatus::Idle,
    };
    if !event.summary.is_empty() {
        session.preview = clip_line(&event.summary, 160);
    }
    matches!(event.event_type, TurnDone | Error)
        && (previous != SessionStatus::Idle || session.unread_count == 0)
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
