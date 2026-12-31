use super::*;
use axon_proto::v1::*;
use chrono::DateTime;
use serde_json::json;
use std::sync::Barrier;

fn session(store: &Store) -> Result<SessionRecord> {
    let record = SessionRecord {
        pane_key: "node:p".into(),
        instance_id: "i".into(),
        run_id: "run".into(),
        native_session_id: "provider-id".into(),
        active: true,
        deferred_done_at: None,
        state_known: false,
        process: String::new(),
        hook_at: None,
        transcript_path: "/private/transcript".into(),
        session: serde_json::from_value(json!({
            "id": "node:s", "title": "", "shortTitle": "", "taskTitle": "", "provider": "codex",
            "machineId": "node", "branch": "", "paneId": "p", "paneCoord": "", "cwd": "",
            "modelId": "code", "modelLabel": "", "modelShort": "", "effort": "",
            "ctxPct": 12, "quotaText": "", "quotaPct": 0, "quotas": [], "status": "waiting",
            "attached": true, "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
            "updatedAt": "2026-01-02T03:04:05Z", "queuePaused": false, "queue": [],
            "supportsSendNow": false
        }))?,
    };
    SessionService::new(store.clone()).upsert(&record)?;
    Ok(record)
}

fn approval() -> PendingApproval {
    PendingApproval {
        perm_id: "p".into(),
        session_id: "node:s".into(),
        command: "ls".into(),
        ..Default::default()
    }
}

#[test]
fn a_message_is_known_again_after_a_restart() -> Result<()> {
    use crate::dispatch::{Accepted, Decision, Prompt, PromptContext, WriteOutcome};
    use axon_proto::v2::{GateObservation, GateState};
    let root = tempfile::tempdir()?;
    let path = root.path().join("state.db");
    let target = "node:p".parse()?;
    let gate = GateObservation {
        instance_id: "i".parse()?,
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: chrono::Utc::now(),
    };
    let prompt: Prompt = serde_json::from_value(json!({"text": "go on"}))?;
    let context = |id: &str| PromptContext {
        session_id: "node:s".into(),
        run_id: "run".into(),
        item: TimelineItem {
            id: id.into(),
            text: "go on".into(),
            origin: "iphone".into(),
            ..Default::default()
        },
    };
    let open = || Ok::<_, crate::Error>(DispatchService::new(Store::open(&path, "node")?));
    let submit = |d: &DispatchService, id: &str| {
        d.submit_session_prompt(&target, &prompt, &gate, Some(&context(id)))
    };
    session(&Store::open(&path, "node")?)?;

    assert_ne!(submit(&open()?, "m-1")?.0, Decision::Known);
    let d = open()?;
    assert!(matches!(submit(&d, "m-1")?, (Decision::Known, None)));
    let found = d.accepted_prompt(&target, "node:s", "m-1")?;
    assert!(matches!(found, Some(Accepted::Queued(_, _))));
    let claim = d.claim(&target, &gate)?.expect("a message");
    d.finish(&claim, WriteOutcome::Delivered, 1)?;

    submit(&d, "m-2")?;
    let _cut_off = d.claim(&target, &gate)?.expect("a message");
    drop(d);
    let store = Store::open(&path, "node")?;
    store.write(|tx| crate::dispatch::recover_applying(tx).map(|_| ()))?;
    let d = DispatchService::new(store);
    let found = d.accepted_prompt(&target, "node:s", "m-1")?;
    assert!(matches!(found, Some(Accepted::Delivered(item)) if item.text == "go on"));
    let found = d.accepted_prompt(&target, "node:s", "m-2")?;
    assert!(matches!(found, Some(Accepted::Unknown)));
    assert!(matches!(submit(&d, "m-2")?, (Decision::Known, None)));
    assert!(d.accepted_prompt(&target, "node:s", "m-3")?.is_none());
    assert!(d.accepted_prompt(&target, "node:t", "m-1")?.is_none());
    Ok(())
}

#[test]
fn what_waits_goes_into_the_next_conversation_of_the_same_agent() -> Result<()> {
    use crate::dispatch::{Accepted, Prompt, PromptContext, WriteOutcome};
    use axon_proto::v1::{Attachment, AttachmentKind, PromptDeliveryMode};
    use axon_proto::v2::{GateObservation, GateState};
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    record.session.status = SessionStatus::Idle;
    let sessions = SessionService::new(store.clone());
    sessions.upsert(&record)?;
    let d = DispatchService::new(store.clone());
    let target = "node:p".parse()?;
    let gate = GateObservation {
        instance_id: "i".parse()?,
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: chrono::Utc::now(),
    };
    let picture = Attachment {
        id: "a".into(),
        kind: AttachmentKind::Image,
        name: "a.png".into(),
        mime_type: "image/png".into(),
        size: 1,
        url: "/a".into(),
        local_path: "/tmp/a.png".into(),
        width: None,
        height: None,
        created_at: chrono::DateTime::UNIX_EPOCH,
        source: None,
    };
    let submit = |id: &str, run: &str, attachments: &[Attachment]| -> Result<i64> {
        let context = PromptContext {
            session_id: "node:s".into(),
            run_id: run.into(),
            item: TimelineItem {
                id: id.into(),
                text: id.into(),
                attachments: attachments.to_vec(),
                ..Default::default()
            },
        };
        let prompt = Prompt {
            text: id.into(),
            delivery_mode: PromptDeliveryMode::Queue,
        };
        let (_, id) = d.submit_session_prompt(&target, &prompt, &gate, Some(&context))?;
        Ok(id.expect("queued"))
    };
    let queue = || Ok::<_, Error>(sessions.get("node:s")?.expect("a session").session.queue);
    let command = submit("/new", "run", &[])?;
    submit("m-1", "run", std::slice::from_ref(&picture))?;
    submit("m-2", "run", &[])?;
    let shown = queue()?;
    assert_eq!(shown[1].message_id.as_deref(), Some("m-1"));
    assert_eq!(shown[1].attachments, [picture]);
    assert_eq!(shown[2].message_id.as_deref(), Some("m-2"));
    assert!(shown[2].attachments.is_empty());

    // The agent begins the conversation before the command counts as delivered.
    let claim = d.claim_prompt(&target, &gate, command, true)?.expect("it");
    record = sessions.get("node:s")?.expect("a session");
    record.run_id = "next".into();
    sessions.upsert(&record)?;
    d.finish(&claim, WriteOutcome::Delivered, 1)?;
    let now = sessions.get("node:s")?.expect("a session").session;
    assert_eq!(
        now.status,
        SessionStatus::Idle,
        "nothing was sent to that one"
    );
    let ids = |queue: &[axon_proto::v1::QueuedPrompt]| -> Vec<String> {
        let ids = queue.iter().map(|q| q.message_id.clone());
        ids.map(Option::unwrap_or_default).collect()
    };
    assert_eq!(ids(&now.queue), ["m-1", "m-2"]);
    let found = d.accepted_prompt(&target, "node:s", "/new")?;
    assert!(matches!(found, Some(Accepted::Delivered(_))), "{found:?}");

    // Another one begins during a delivery that writes nothing.
    let claim = d.claim(&target, &gate)?.expect("m-1");
    record = sessions.get("node:s")?.expect("a session");
    record.run_id = "third".into();
    sessions.upsert(&record)?;
    d.finish(&claim, WriteOutcome::ZeroWritten, 1)?;
    assert_eq!(ids(&queue()?), ["m-1", "m-2"]);
    let claim = d.claim(&target, &gate)?.expect("m-1");
    d.finish(&claim, WriteOutcome::Delivered, 1)?;
    let now = sessions.get("node:s")?.expect("a session").session;
    assert_eq!((now.status, &*now.preview), (SessionStatus::Running, "m-1"));

    // It does not outlive the agent.
    record = sessions.get("node:s")?.expect("a session");
    record.active = false;
    sessions.upsert(&record)?;
    assert!(d.pending(&target)?.is_empty());
    Ok(())
}

#[test]
fn what_waits_is_only_for_the_process_that_it_was_written_for() -> Result<()> {
    use crate::dispatch::{Prompt, PromptContext, WriteOutcome};
    use axon_proto::v1::PromptDeliveryMode;
    use axon_proto::v2::{DispatchStatus, GateObservation, GateState};
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    record.session.status = SessionStatus::Idle;
    let sessions = SessionService::new(store.clone());
    sessions.upsert(&record)?;
    let d = DispatchService::new(store.clone());
    let target = "node:p".parse()?;
    let gate = GateObservation {
        instance_id: "i".parse()?,
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: chrono::Utc::now(),
    };
    let submit = |id: &str| -> Result<()> {
        let context = PromptContext {
            session_id: "node:s".into(),
            run_id: "run".into(),
            item: TimelineItem {
                id: id.into(),
                text: id.into(),
                ..Default::default()
            },
        };
        let prompt = Prompt {
            text: id.into(),
            delivery_mode: PromptDeliveryMode::Queue,
        };
        d.submit_session_prompt(&target, &prompt, &gate, Some(&context))?;
        Ok(())
    };
    let started = |process: &str| -> Result<()> {
        let mut now = sessions.get("node:s")?.expect("a session");
        now.process = process.into();
        sessions.upsert(&now)
    };
    let waiting = || Ok::<_, Error>(sessions.get("node:s")?.expect("a session").session.queue);

    // An older version has not noted the process.
    submit("m-1")?;
    started("10:1")?;
    assert_eq!(waiting()?.len(), 1);
    // One that does not know it says nothing either.
    started("")?;
    started("10:1")?;
    assert_eq!(waiting()?.len(), 1);

    // The PID may be used again, and the run may be called the same.
    submit("m-2")?;
    let claim = d.claim(&target, &gate)?.expect("m-1");
    started("10:2")?;
    assert!(waiting()?.is_empty());
    let status = d.finish(&claim, WriteOutcome::ZeroWritten, 1)?;
    assert_eq!(status, DispatchStatus::PaneNotFound);
    assert!(d.pending(&target)?.is_empty());
    assert!(waiting()?.is_empty());

    // Nor is one that may have reached the last process of any use to the next.
    submit("m-3")?;
    let claim = d.claim(&target, &gate)?.expect("m-3");
    d.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    assert_eq!(d.unknown(&target)?.len(), 1);
    started("10:3")?;
    assert!(d.unknown(&target)?.is_empty());
    Ok(())
}

#[test]
fn what_was_found_to_have_arrived_counts_for_the_present_conversation() -> Result<()> {
    use crate::dispatch::{Prompt, PromptContext, WriteOutcome};
    use axon_proto::v2::{GateObservation, GateState};
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    record.session.status = SessionStatus::Idle;
    let sessions = SessionService::new(store.clone());
    sessions.upsert(&record)?;
    let d = DispatchService::new(store.clone());
    let target = "node:p".parse()?;
    let gate = GateObservation {
        instance_id: "i".parse()?,
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: chrono::Utc::now(),
    };
    let context = PromptContext {
        session_id: "node:s".into(),
        run_id: "run".into(),
        item: TimelineItem {
            id: "m-1".into(),
            text: "m-1".into(),
            ..Default::default()
        },
    };
    let prompt: Prompt = serde_json::from_value(json!({"text": "m-1"}))?;
    d.submit_session_prompt(&target, &prompt, &gate, Some(&context))?;
    let claim = d.claim(&target, &gate)?.expect("m-1");
    d.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    record = sessions.get("node:s")?.expect("a session");
    record.run_id = "next".into();
    sessions.upsert(&record)?;

    let claim = d.unknown(&target)?.pop().expect("m-1");
    d.reconcile_unknown(&claim, WriteOutcome::ZeroWritten, 2)?;
    let claim = d.claim(&target, &gate)?.expect("it waits again");
    d.finish(&claim, WriteOutcome::Delivered, 3)?;
    let now = sessions.get("node:s")?.expect("a session").session;
    assert_eq!((now.status, &*now.preview), (SessionStatus::Running, "m-1"));
    Ok(())
}

#[test]
fn approval_only_one_connection_claims_and_restart_never_reopens() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("state.db");
    {
        let store = Store::open(&path, "node")?;
        session(&store)?;
        let first = ApprovalService::new(store.clone());
        let other = Store::open(&path, "node")?;
        let second = ApprovalService::new(other.clone());
        assert!(first.create("run", &approval())?);
        assert!(!second.create("run", &approval())?);
        assert!(
            first
                .resolve("node:s", "run", "p", ApprovalStatus::Approved)
                .is_err()
        );
        let mut events = store.events_after(0, 10)?.events;
        let barrier = Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let claim = |svc: ApprovalService| {
                barrier.wait();
                svc.claim("node:s", "run", "p")
            };
            let handle = scope.spawn(move || claim(first));
            [claim(second), handle.join().unwrap()]
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|r| matches!(r, Err(Error::Conflict(_))))
                .count(),
            1
        );
        // Only the connection that has claimed it knows the event.
        let last = events.last().unwrap().seq;
        for db in [&store, &other] {
            events.extend(db.events_after(last, 10)?.events);
        }
        assert_eq!(
            events
                .iter()
                .map(|e| e.event_type.as_str())
                .collect::<Vec<_>>(),
            ["session.upsert", "approval.requested", "approval.applying"]
        );
    }
    let store = Store::open(&path, "node")?;
    let svc = ApprovalService::new(store);
    assert_eq!(
        svc.get("node:s", "run", "p")?.unwrap().0,
        PromptState::Applying
    );
    assert!(!svc.create("run", &approval())?);
    assert!(svc.claim("node:s", "run", "p").is_err());
    svc.resolve("node:s", "run", "p", ApprovalStatus::Denied)?;
    assert!(
        svc.resolve("node:s", "run", "p", ApprovalStatus::Approved)
            .is_err()
    );
    let (state, item) = svc.get("node:s", "run", "p")?.unwrap();
    assert_eq!(state, PromptState::Resolved);
    assert_eq!(item.status, ApprovalStatus::Denied);
    assert!(item.resolved_at.is_some());
    Ok(())
}

#[test]
fn replacing_run_expires_claims_and_preserves_answers() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let approvals = ApprovalService::new(store.clone());
    let questions = QuestionService::new(store.clone());
    let mut q = PendingQuestion {
        ask_id: "a".into(),
        session_id: "node:s".into(),
        ..Default::default()
    };
    questions.create("run", &q)?;
    let answers = QuestionAnswers::from([(
        "one".to_owned(),
        QuestionAnswer {
            selected_ids: vec!["x".to_owned()],
            ..Default::default()
        },
    )]);
    assert!(
        questions
            .answer("node:s", "run", "a", answers.clone())
            .is_err()
    );
    questions.claim("node:s", "run", "a")?;
    assert!(questions.claim("node:s", "run", "a").is_err());
    questions.answer("node:s", "run", "a", answers.clone())?;
    assert!(!sessions.has_pending("node:s", "run")?);
    q.ask_id = "b".into();
    questions.create("run", &q)?;
    approvals.create("run", &approval())?;
    approvals.claim("node:s", "run", "p")?;
    assert!(sessions.has_pending("node:s", "run")?);
    record.run_id = "next".into();
    sessions.upsert(&record)?;
    assert!(!sessions.has_pending("node:s", "run")?);
    assert_eq!(
        questions.get("node:s", "run", "a")?.unwrap().1.answers,
        Some(answers)
    );
    assert_eq!(
        questions.get("node:s", "run", "b")?.unwrap().0,
        PromptState::Expired
    );
    assert_eq!(
        approvals.get("node:s", "run", "p")?.unwrap().0,
        PromptState::Expired
    );
    assert!(
        approvals
            .resolve("node:s", "run", "p", ApprovalStatus::Approved)
            .is_err()
    );
    assert!(approvals.claim("node:s", "run", "p").is_err());
    assert!(questions.claim("node:s", "run", "b").is_err());
    assert!(approvals.create("run", &approval()).is_err());
    assert!(approvals.create("next", &approval())?);
    assert_eq!(approvals.claim("node:s", "next", "p")?, approval());
    Ok(())
}

#[test]
fn ingesting_new_approval_expires_prior_pending_prompt_in_same_run() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let approvals = ApprovalService::new(store.clone());
    let state = axon_proto::topology::PaneStateEvent {
        pane_key: "node:p".parse()?,
        provider: axon_proto::topology::AgentProvider::Codex,
        state: axon_proto::topology::AgentState::Waiting,
        unread_done: false,
        hook_msg: String::new(),
        updated_at: chrono::Utc::now(),
    };
    let make_item = |id: &str, cmd: &str| TimelineItem {
        id: format!("item-{id}"),
        item_type: TimelineItemType::Approval,
        approval: Some(PendingApproval {
            perm_id: id.into(),
            session_id: "node:s".into(),
            command: cmd.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    sessions.ingest(&record, &state, false, &[make_item("a", "echo a")])?;
    assert_eq!(
        approvals.get("node:s", "run", "a")?.unwrap().0,
        PromptState::Pending
    );
    sessions.ingest(&record, &state, false, &[make_item("b", "echo b")])?;
    assert_eq!(
        approvals.get("node:s", "run", "a")?.unwrap().0,
        PromptState::Expired
    );
    assert_eq!(
        approvals.get("node:s", "run", "b")?.unwrap().0,
        PromptState::Pending
    );
    // Unless its own answer can still reach the agent.
    let state_of = |id: &str| Ok::<_, Error>(approvals.get("node:s", "run", id)?.unwrap().0);
    let open = ["b".to_owned()];
    let ingest = |record: &SessionRecord, items: &[TimelineItem]| {
        sessions.ingest_with_options(
            record,
            &state,
            false,
            items,
            true,
            Request {
                open: &open,
                ..Default::default()
            },
        )
    };
    ingest(&record, &[make_item("c", "echo c")])?;
    assert_eq!(state_of("b")?, PromptState::Pending);
    record.session.status = SessionStatus::Idle;
    ingest(&record, &[])?;
    assert_eq!(state_of("b")?, PromptState::Expired);
    assert_eq!(state_of("c")?, PromptState::Expired);
    Ok(())
}

#[test]
fn session_and_timeline_preserve_order_extensions_and_event_atomicity() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let timeline = TimelineService::new(store.clone());
    assert_eq!(sessions.by_instance("i")?.unwrap(), record);
    assert_eq!(sessions.by_pane("node:p")?.unwrap(), record);
    let mut item = TimelineItem {
        id: "i1".into(),
        item_type: TimelineItemType::Assistant,
        tool_diffs: vec![DiffFile::default()],
        questions: vec![PromptQuestion::default()],
        background_events: vec![json!({"action":"stop"})],
        ..Default::default()
    };
    assert!(timeline.append("node:s", &item)?);
    assert!(!timeline.append("node:s", &item)?);
    assert_eq!(timeline.list("node:s", None, 10)?, [item.clone()]);
    item.id = "i2".into();
    assert!(timeline.append("node:s", &item)?);
    assert_eq!(timeline.list("node:s", None, 1)?, [item]);
    assert_eq!(timeline.list("node:s", Some("i2"), 10)?[0].id, "i1");
    let page = store.events_after(0, 10)?;
    assert_eq!(page.events.len(), 3);
    assert!(!serde_json::to_string(&page)?.contains("/private/transcript"));
    assert_eq!(page.events[2].payload["item"]["id"], "i2");
    assert!(
        page.events
            .iter()
            .all(|e| e.session_id.as_deref() == Some("node:s"))
    );
    store.write(|tx| {
        Ok(tx.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON events WHEN NEW.type='pane.state'
        BEGIN SELECT RAISE(ABORT,'injected'); END;",
        )?)
    })?;
    record.session.model_id = "other".into();
    assert!(
        sessions
            .upsert_with_events(&record, &[("pane.state", json!({}))])
            .is_err()
    );
    assert_eq!(sessions.get("node:s")?.unwrap().session.model_id, "code");
    assert_eq!(store.cursor()?.seq, 3);
    Ok(())
}

#[test]
fn device_merge_is_idempotent_per_field_and_never_revives_revoked_tokens() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let svc = DeviceService::new(store.clone());
    let original = DeviceRecord {
        device_id: "phone".into(),
        apns_token: "private-a".into(),
        bark_url: "private-b".into(),
        field_versions: DeviceFieldVersions {
            apns_token: 4,
            bark_url: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut peer = original.clone();
    peer.apns_token = "private-stale".into();
    peer.field_versions.apns_token = 2;
    peer.bark_url = "private-new".into();
    peer.field_versions.bark_url = 3;
    assert_eq!(svc.merge(&original)?, original);
    let merged = svc.merge(&peer)?;
    assert_eq!(merged.apns_token, original.apns_token);
    assert_eq!(merged.bark_url, peer.bark_url);
    assert_eq!(svc.merge(&peer)?, merged);
    let tomb = svc.revoke("phone", 4, DateTime::UNIX_EPOCH)?;
    assert!(tomb.apns_token.is_empty() && tomb.bark_url.is_empty());
    assert_eq!(svc.merge(&original)?, tomb);
    assert_eq!(store.cursor()?.seq, 3);
    peer.field_versions.apns_token = 5;
    peer.apns_token = "private-fresh".into();
    let fresh = svc.merge(&peer)?;
    assert_eq!(fresh.apns_token, peer.apns_token);
    assert!(fresh.bark_url.is_empty());
    assert_eq!(fresh.revoked_version, 4);
    assert_eq!(svc.merge(&tomb)?, fresh);
    assert_eq!(svc.get("phone")?.unwrap(), fresh);
    assert!(!serde_json::to_string(&store.events_after(0, 10)?)?.contains("private"));
    let reverse = DeviceService::new(Store::open(":memory:", "peer")?);
    reverse.merge(&peer)?;
    reverse.merge(&tomb)?;
    assert_eq!(reverse.merge(&original)?, fresh);
    Ok(())
}

#[test]
fn media_rejects_unsafe_paths_and_foreign_owners() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    session(&store)?;
    let svc = MediaService::new(store.clone());
    for path in [
        "",
        "../outside",
        "/absolute",
        "x/../y",
        "./file",
        "x//y",
        "a\\b",
    ] {
        assert!(svc.create("node:s", "image/png", 1, path).is_err());
    }
    let m = svc.create("node:s", "image/png", 12, "private/image.png")?;
    assert!(uuid::Uuid::parse_str(m.id.strip_prefix("node:").unwrap()).is_ok());
    assert_eq!(svc.get(&m.id)?.unwrap(), m);
    assert!(matches!(
        svc.get(&m.id.replace("node:", "remote:")),
        Err(Error::Forbidden)
    ));
    assert!(svc.get("node:../file").is_err());
    let page = store.events_after(1, 10)?;
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].payload["id"], m.id);
    assert!(!serde_json::to_string(&page)?.contains("private"));
    Ok(())
}

#[test]
fn read_and_pin_mirror_active_session_without_dismissing_a_prompt() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let reads = ReadStateService::new(store.clone());
    let key = record.pane_key.parse()?;
    record.session.unread_count = 2;
    sessions.upsert(&record)?;
    reads.mark_done(&key)?;
    reads.mark_read(&key, 1)?;
    let current = || sessions.get("node:s").unwrap().unwrap().session;
    assert_eq!(current().unread_count, 2);
    record.session.status = SessionStatus::Idle;
    sessions.upsert(&record)?;
    reads.mark_done(&key)?;
    reads.mark_read(&key, 1)?;
    assert_eq!(current().unread_count, 2);
    let start = store.cursor()?.seq;
    reads.mark_read(&key, 2)?;
    assert_eq!(current().unread_count, 0);
    reads.mark_read(&key, 2)?;
    reads.mark_read(&key, 1)?;
    reads.patch(
        &key,
        read_state::MetaPatch {
            pinned: Some(read_state::Change {
                expected_version: 0,
                value: true,
            }),
            ..Default::default()
        },
    )?;
    assert!(current().pinned);
    let events = store.events_after(start, 10)?.events;
    assert_eq!(
        events
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        [
            "pane.read",
            "session.upsert",
            "pane.read",
            "pane.meta",
            "session.upsert"
        ]
    );
    assert_eq!(events[1].payload["session"]["unreadCount"], 0);
    assert_eq!(events[4].payload["session"]["pinned"], true);
    Ok(())
}

#[test]
fn session_events_match_v1_on_replacement_and_deactivation() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let svc = SessionService::new(store.clone());
    let first = session(&store)?;
    let mut replacement = first.clone();
    replacement.session.id = "node:next".into();
    replacement.run_id = "next-run".into();
    svc.upsert(&replacement)?;
    replacement.active = false;
    svc.upsert(&replacement)?;
    let events = store.events_after(0, 10)?.events;
    assert_eq!(events.len(), 4);
    for (pair, session) in events
        .as_chunks::<2>()
        .0
        .iter()
        .zip([first.session, replacement.session])
    {
        assert_eq!(pair[0].event_type, "session.upsert");
        assert_eq!(pair[0].session_id.as_deref(), Some(session.id.as_str()));
        assert_eq!(pair[0].payload, json!({"session":session}));
        assert_eq!(pair[1].event_type, "session.remove");
        assert_eq!(pair[1].session_id.as_deref(), Some(session.id.as_str()));
        assert_eq!(pair[1].payload, json!({"sessionId":session.id}));
    }
    Ok(())
}

#[test]
fn failed_observation_rolls_back_done_prompt_timeline_and_cursor() -> Result<()> {
    use axon_proto::topology::{AgentProvider, AgentState, PaneStateEvent};
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let state = PaneStateEvent {
        pane_key: record.pane_key.parse()?,
        provider: AgentProvider::Codex,
        state: AgentState::Waiting,
        unread_done: false,
        hook_msg: "waiting".into(),
        updated_at: record.session.updated_at,
    };
    let prompt = TimelineItem {
        id: "approval".into(),
        item_type: TimelineItemType::Approval,
        approval: Some(approval()),
        ..Default::default()
    };
    let service = SessionService::new(store.clone());
    let prompts = ApprovalService::new(store.clone());
    let timeline = TimelineService::new(store.clone());
    let cursor = store.cursor()?;
    store.write(|tx| {
        tx.execute_batch(
            "CREATE TEMP TRIGGER reject_state BEFORE INSERT ON events
            WHEN NEW.type='pane.state' BEGIN SELECT RAISE(ABORT,'injected'); END;",
        )?;
        Ok(())
    })?;
    record.session.preview = "waiting".into();
    assert!(matches!(
        service.ingest(&record, &state, false, std::slice::from_ref(&prompt)),
        Err(Error::Sql(_))
    ));
    assert!(prompts.get("node:s", "run", "p")?.is_none());
    assert!(timeline.list("node:s", None, 10)?.is_empty());
    assert!(service.get("node:s")?.unwrap().session.preview.is_empty());
    assert_eq!(store.cursor()?, cursor);
    store.write(|tx| Ok(tx.execute_batch("DROP TRIGGER reject_state")?))?;
    service.ingest(&record, &state, false, &[prompt])?;
    let cursor = store.cursor()?;
    store.write(|tx| {
        Ok(tx.execute_batch(
            "CREATE TEMP TRIGGER reject_done BEFORE INSERT ON events
        WHEN NEW.type='timeline.append' BEGIN SELECT RAISE(ABORT,'injected'); END;",
        )?)
    })?;
    record.session.status = SessionStatus::Idle;
    let state = PaneStateEvent {
        unread_done: true,
        state: AgentState::Done,
        ..state
    };
    let answer = TimelineItem {
        id: "final".into(),
        item_type: TimelineItemType::Assistant,
        ..Default::default()
    };
    assert!(matches!(
        service.ingest(&record, &state, true, &[answer]),
        Err(Error::Sql(_))
    ));
    assert_eq!(store.cursor()?, cursor);
    assert_eq!(
        ReadStateService::new(store.clone())
            .get(&state.pane_key)?
            .done_rev,
        0
    );
    assert_eq!(
        prompts.get("node:s", "run", "p")?.unwrap().0,
        PromptState::Pending
    );
    assert_eq!(
        service.get("node:s")?.unwrap().session.status,
        SessionStatus::Waiting
    );
    Ok(())
}

#[test]
fn ephemeral_ingest_emits_timeline_append_without_persisting_jsonl_rows() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let timeline = TimelineService::new(store.clone());
    let cursor = store.cursor()?;
    let jsonl_item = TimelineItem {
        id: format!("jsonl:{}:o0:0", record.session.id),
        item_type: TimelineItemType::Assistant,
        markdown: "from jsonl".into(),
        ..Default::default()
    };
    let approval_item = TimelineItem {
        id: "approval-item".into(),
        item_type: TimelineItemType::Approval,
        approval: Some(PendingApproval {
            perm_id: "perm-1".into(),
            session_id: record.session.id.clone(),
            summary: "Run ls".into(),
            command: "ls".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    record.session.status = SessionStatus::Waiting;
    let state = axon_proto::topology::PaneStateEvent {
        pane_key: record.pane_key.parse()?,
        provider: axon_proto::topology::AgentProvider::Claude,
        state: axon_proto::topology::AgentState::Waiting,
        unread_done: false,
        hook_msg: String::new(),
        updated_at: chrono::Utc::now(),
    };
    sessions.ingest_with_options(
        &record,
        &state,
        false,
        &[jsonl_item.clone(), approval_item.clone()],
        false,
        Request::default(),
    )?;
    let stored = timeline.list(&record.session.id, None, 100)?;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].id, "approval-item");
    let events = store.events_after(cursor.seq, 20)?.events;
    let appended: Vec<&str> = events
        .iter()
        .filter(|e| e.event_type == "timeline.append")
        .filter_map(|e| e.payload["item"]["id"].as_str())
        .collect();
    assert_eq!(
        appended,
        vec![jsonl_item.id.as_str(), approval_item.id.as_str()]
    );
    Ok(())
}

#[test]
fn prune_jsonl_and_closed_removes_legacy_jsonl_and_expired_closed_sessions() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let open = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let timeline = TimelineService::new(store.clone());
    let now = chrono::Utc::now();

    let mut recent_closed = open.clone();
    recent_closed.session.id = "node:closed-recent".into();
    recent_closed.active = false;
    recent_closed.session.updated_at = now - chrono::Duration::days(2);
    sessions.upsert(&recent_closed)?;

    let mut old_closed = open.clone();
    old_closed.session.id = "node:closed-old".into();
    old_closed.active = false;
    old_closed.session.updated_at = now - chrono::Duration::days(10);
    sessions.upsert(&old_closed)?;

    for item in [
        TimelineItem {
            id: format!("jsonl:{}:o10:0", open.session.id),
            item_type: TimelineItemType::Assistant,
            markdown: "jsonl prefix".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "legacy-steps".into(),
            item_type: TimelineItemType::Steps,
            summary: "Read file".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "legacy-term-user".into(),
            item_type: TimelineItemType::User,
            origin: "terminal".into(),
            text: "typed".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "legacy-assistant".into(),
            item_type: TimelineItemType::Assistant,
            markdown: "old cached reply".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "keep-axon-send".into(),
            item_type: TimelineItemType::Assistant,
            origin: "axon_send".into(),
            markdown: "sent via axon send".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "keep-attached-assistant".into(),
            item_type: TimelineItemType::Assistant,
            markdown: "legacy send with file".into(),
            attachments: vec![axon_proto::v1::Attachment {
                id: "node:m1".into(),
                kind: axon_proto::v1::AttachmentKind::Image,
                name: "a.png".into(),
                mime_type: "image/png".into(),
                size: 1,
                url: "/v1/media/node:m1".into(),
                local_path: String::new(),
                width: None,
                height: None,
                created_at: now,
                source: None,
            }],
            ..Default::default()
        },
        TimelineItem {
            id: "keep-phone-user".into(),
            item_type: TimelineItemType::User,
            origin: "iphone".into(),
            text: "from phone".into(),
            ..Default::default()
        },
        TimelineItem {
            id: "keep-approval".into(),
            item_type: TimelineItemType::Approval,
            ..Default::default()
        },
        TimelineItem {
            id: "keep-question".into(),
            item_type: TimelineItemType::Question,
            ..Default::default()
        },
    ] {
        timeline.append(&open.session.id, &item)?;
    }

    let kept_recent = TimelineItem {
        id: "recent-closed-phone".into(),
        item_type: TimelineItemType::User,
        origin: "iphone".into(),
        text: "recent".into(),
        ..Default::default()
    };
    timeline.append(&recent_closed.session.id, &kept_recent)?;

    let pruned_old = TimelineItem {
        id: "old-closed-phone".into(),
        item_type: TimelineItemType::User,
        origin: "iphone".into(),
        text: "old".into(),
        ..Default::default()
    };
    timeline.append(&old_closed.session.id, &pruned_old)?;

    let removed =
        timeline.prune_jsonl_and_closed(now.timestamp() - AXON_TIMELINE_RETENTION_SECS)?;
    assert_eq!(removed, 5);

    let open_ids: Vec<String> = timeline
        .list(&open.session.id, None, 100)?
        .into_iter()
        .map(|i| i.id)
        .collect();
    assert_eq!(
        open_ids,
        vec![
            "keep-axon-send",
            "keep-attached-assistant",
            "keep-phone-user",
            "keep-approval",
            "keep-question",
        ]
    );
    assert_eq!(
        timeline.list(&recent_closed.session.id, None, 100)?.len(),
        1
    );
    assert!(timeline.list(&old_closed.session.id, None, 100)?.is_empty());
    Ok(())
}

#[test]
fn session_edits_publish_one_final_snapshot_and_roll_back_together() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let sessions = SessionService::new(store.clone());
    let reads = ReadStateService::new(store.clone());
    let key = record.pane_key.parse()?;
    reads.mark_done(&key)?;
    record.session.status = SessionStatus::Idle;
    record.session.unread_count = 1;
    sessions.upsert(&record)?;
    let start = store.cursor()?.seq;
    record.session.title = "ship · v2".into();
    record.session.pinned = true;
    record.session.unread_count = 0;
    let edits = || read_state::PaneEdits {
        pin: true,
        rename: true,
        mark_read: true,
    };
    sessions.edit(&record, edits(), None)?;
    let events = store.events_after(start, 10)?.events;
    assert_eq!(
        events
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        ["session.upsert", "pane.meta", "pane.read"]
    );
    assert_eq!(events[0].payload["session"]["title"], "ship · v2");
    assert_eq!(events[0].payload["session"]["pinned"], true);
    assert_eq!(events[0].payload["session"]["unreadCount"], 0);
    let before = reads.get(&key)?;
    assert_eq!(before.custom_name.as_deref(), Some("ship · v2"));
    assert!(before.pinned && !before.unread_done());
    let cursor = store.cursor()?;
    record.session.title = "bad\nname".into();
    record.session.pinned = false;
    assert!(sessions.edit(&record, edits(), None).is_err());
    assert_eq!(reads.get(&key)?, before);
    assert_eq!(sessions.get("node:s")?.unwrap().session.title, "ship · v2");
    assert_eq!(store.cursor()?, cursor);
    Ok(())
}

#[test]
fn daemon_startup_only_expires_abandoned_prompt_claims() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    session(&store)?;
    let approvals = ApprovalService::new(store.clone());
    let questions = QuestionService::new(store.clone());
    let sessions = SessionService::new(store.clone());
    approvals.create("run", &approval())?;
    approvals.create(
        "run",
        &PendingApproval {
            perm_id: "new".into(),
            ..approval()
        },
    )?;
    questions.create(
        "run",
        &PendingQuestion {
            session_id: "node:s".into(),
            ask_id: "q".into(),
            ..Default::default()
        },
    )?;
    approvals.claim("node:s", "run", "p")?;
    questions.claim("node:s", "run", "q")?;
    WorkspaceTreeService::new(store.clone()).reconcile_startup(&[], &[])?;
    assert!(sessions.pending_questions()?.is_empty());
    let pending = sessions.pending_approvals()?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].perm_id, "new");
    assert!(approvals.claim("node:s", "run", "p").is_err());
    assert!(questions.claim("node:s", "run", "q").is_err());
    let cursor = store.cursor()?;
    WorkspaceTreeService::new(store.clone()).reconcile_startup(&[], &[])?;
    assert_eq!(store.cursor()?, cursor);
    Ok(())
}

#[test]
fn failed_meta_event_rolls_back_session_and_window_rename() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    let tree = WorkspaceTreeService::new(store.clone());
    tree.create_session("s", "workspace")?;
    // Use a separate pane so the new session has its actual launch identity.
    let pane = tree.create_window("s", "w", "old", "main")?;
    record.pane_key = pane.pane_key.to_string();
    record.instance_id = pane.instance_id.to_string();
    record.session.id = "node:main".into();
    record.session.pane_id = "main".into();
    let sessions = SessionService::new(store.clone());
    sessions.upsert(&record)?;
    let before = store.snapshot()?;
    store.write(|tx| {
        tx.execute_batch(
            "CREATE TEMP TRIGGER reject_meta BEFORE INSERT ON events
             WHEN NEW.type='pane.meta' BEGIN SELECT RAISE(ABORT,'test'); END;",
        )?;
        Ok(())
    })?;
    let original = sessions.get("node:main")?;
    record.session.title = "new · task".into();
    let edits = read_state::PaneEdits {
        rename: true,
        ..Default::default()
    };
    assert!(matches!(
        sessions.edit(&record, edits, None),
        Err(Error::Sql(_))
    ));
    assert_eq!(sessions.get("node:main")?, original);
    let after = store.snapshot()?;
    assert_eq!(after.workspace, before.workspace);
    assert_eq!(after.pane_meta, before.pane_meta);
    assert_eq!(after.cursor, before.cursor);
    Ok(())
}

#[test]
fn pane_custom_name_syncs_bidirectionally_with_the_session() -> Result<()> {
    use crate::read_state::{Change, MetaPatch, PaneEdits};
    use axon_proto::address::PaneKey;

    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    record.session.cwd = "/home/user/proj".into();
    record.session.task_title = "v2".into();
    let sessions = SessionService::new(store.clone());
    sessions.upsert(&record)?;

    let key: PaneKey = "node:p".parse()?;
    let reads = ReadStateService::new(store.clone());

    // macOS sets displayName -> mirrors into short_title & title and emits session.upsert.
    let seq1 = store.cursor()?.seq;
    reads.patch(
        &key,
        MetaPatch {
            custom_name: Some(Change {
                expected_version: 0,
                value: Some("Auth".into()),
            }),
            ..Default::default()
        },
    )?;
    let updated = sessions.get("node:s")?.unwrap().session;
    assert_eq!(updated.short_title, "Auth");
    assert_eq!(updated.title, "Auth");
    assert!(updated.task_title.is_empty());
    let events1 = store.events_after(seq1, 10)?.events;
    assert_eq!(
        events1
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        ["pane.meta", "session.upsert"]
    );

    // Clearing displayName resets short_title to cwd basename and rebuilds title.
    let seq2 = store.cursor()?.seq;
    reads.patch(
        &key,
        MetaPatch {
            custom_name: Some(Change {
                expected_version: 1,
                value: None,
            }),
            ..Default::default()
        },
    )?;
    let cleared = sessions.get("node:s")?.unwrap().session;
    assert_eq!(cleared.short_title, "proj");
    assert_eq!(cleared.title, "proj");
    assert!(cleared.task_title.is_empty());
    let events2 = store.events_after(seq2, 10)?.events;
    assert_eq!(
        events2
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        ["pane.meta", "session.upsert"]
    );

    // iOS rename mirrors into pane_meta without emitting a duplicate session.upsert.
    let seq3 = store.cursor()?.seq;
    let mut rec3 = sessions.get("node:s")?.unwrap();
    rec3.session.short_title = "Ship".into();
    rec3.session.title = "Ship · v2".into();
    sessions.edit(
        &rec3,
        PaneEdits {
            pin: false,
            rename: true,
            mark_read: false,
        },
        None,
    )?;
    assert_eq!(reads.get(&key)?.custom_name.as_deref(), Some("Ship · v2"));
    let events3 = store.events_after(seq3, 10)?.events;
    assert_eq!(events3[0].payload["session"]["shortTitle"], "Ship");
    assert_eq!(events3[0].payload["session"]["taskTitle"], "v2");
    assert_eq!(
        events3
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        ["session.upsert", "pane.meta"]
    );
    Ok(())
}

#[test]
fn timeline_reads_reflect_resolved_and_expired_prompt_states_without_dual_writes() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let sessions = SessionService::new(store.clone());
    let approvals = ApprovalService::new(store.clone());
    let questions = QuestionService::new(store.clone());
    let timeline = TimelineService::new(store.clone());
    let rec = session(&store)?;

    let a_ok = PendingApproval {
        perm_id: "perm-ok".into(),
        session_id: rec.session.id.clone(),
        command: "cargo test".into(),
        ..Default::default()
    };
    let a_exp = PendingApproval {
        perm_id: "perm-exp".into(),
        session_id: rec.session.id.clone(),
        command: "rm -rf /tmp/old".into(),
        ..Default::default()
    };
    let q_ok = PendingQuestion {
        ask_id: "ask-ok".into(),
        session_id: rec.session.id.clone(),
        title: "Choose".into(),
        ..Default::default()
    };
    let q_exp = PendingQuestion {
        ask_id: "ask-exp".into(),
        session_id: rec.session.id.clone(),
        title: "Stale".into(),
        ..Default::default()
    };
    approvals.create(&rec.run_id, &a_ok)?;
    approvals.create(&rec.run_id, &a_exp)?;
    questions.create(&rec.run_id, &q_ok)?;
    questions.create(&rec.run_id, &q_exp)?;

    // Persist initial pending cards in timeline_items (same as existing rows in axon.db).
    for (id, item) in [
        (
            "tl-a-ok",
            TimelineItem {
                id: "tl-a-ok".into(),
                item_type: TimelineItemType::Approval,
                approval: Some(a_ok.clone()),
                ..Default::default()
            },
        ),
        (
            "tl-a-exp",
            TimelineItem {
                id: "tl-a-exp".into(),
                item_type: TimelineItemType::Approval,
                approval: Some(a_exp.clone()),
                ..Default::default()
            },
        ),
        (
            "tl-q-ok",
            TimelineItem {
                id: "tl-q-ok".into(),
                item_type: TimelineItemType::Question,
                question: Some(q_ok.clone()),
                ..Default::default()
            },
        ),
        (
            "tl-q-exp",
            TimelineItem {
                id: "tl-q-exp".into(),
                item_type: TimelineItemType::Question,
                question: Some(q_exp.clone()),
                ..Default::default()
            },
        ),
    ] {
        assert!(timeline.append(&rec.session.id, &item)?, "{id}");
    }

    // Resolve perm-ok (Approved) and ask-ok (Submitted with answers).
    approvals.claim(&rec.session.id, &rec.run_id, "perm-ok")?;
    approvals.resolve(
        &rec.session.id,
        &rec.run_id,
        "perm-ok",
        ApprovalStatus::Approved,
    )?;
    let mut ans = QuestionAnswers::new();
    ans.insert(
        "q1".into(),
        QuestionAnswer {
            selected_ids: vec!["opt-1".into()],
            custom_text: String::new(),
        },
    );
    questions.claim(&rec.session.id, &rec.run_id, "ask-ok")?;
    questions.answer(&rec.session.id, &rec.run_id, "ask-ok", ans.clone())?;

    // Expire remaining pending prompts (perm-exp -> ResolvedTerminal, ask-exp -> ResolvedTerminal).
    let mut idle_rec = rec.clone();
    idle_rec.session.status = SessionStatus::Idle;
    let state = axon_proto::topology::PaneStateEvent {
        pane_key: rec.pane_key.parse()?,
        provider: axon_proto::topology::AgentProvider::Claude,
        state: axon_proto::topology::AgentState::Idle,
        updated_at: chrono::Utc::now(),
        unread_done: false,
        hook_msg: String::new(),
    };
    sessions.ingest(&idle_rec, &state, false, &[])?;

    // All three TimelineService read paths must hydrate live states from approvals/questions tables.
    let list_items = timeline.list(&rec.session.id, None, 10)?;
    let ord_items: Vec<_> = timeline
        .list_with_ordinals(&rec.session.id, None, 10)?
        .into_iter()
        .map(|(_, i)| i)
        .collect();
    assert_eq!(list_items, ord_items);

    let by_id = |id: &str| {
        let from_list = list_items.iter().find(|i| i.id == id).unwrap().clone();
        let from_get = timeline
            .get_with_ordinal(&rec.session.id, id)
            .unwrap()
            .unwrap()
            .1;
        assert_eq!(from_list, from_get);
        from_list
    };

    let item_a_ok = by_id("tl-a-ok");
    assert_eq!(
        item_a_ok.approval.as_ref().unwrap().status,
        ApprovalStatus::Approved
    );
    assert!(item_a_ok.approval.as_ref().unwrap().resolved_at.is_some());

    let item_a_exp = by_id("tl-a-exp");
    assert_eq!(
        item_a_exp.approval.as_ref().unwrap().status,
        ApprovalStatus::ResolvedTerminal
    );
    assert!(item_a_exp.approval.as_ref().unwrap().resolved_at.is_some());

    let item_q_ok = by_id("tl-q-ok");
    assert_eq!(
        item_q_ok.question.as_ref().unwrap().status,
        QuestionStatus::Submitted
    );
    assert_eq!(item_q_ok.question.as_ref().unwrap().answers, Some(ans));
    assert!(item_q_ok.question.as_ref().unwrap().resolved_at.is_some());

    let item_q_exp = by_id("tl-q-exp");
    assert_eq!(
        item_q_exp.question.as_ref().unwrap().status,
        QuestionStatus::ResolvedTerminal
    );
    assert!(item_q_exp.question.as_ref().unwrap().resolved_at.is_some());

    Ok(())
}

fn referral(request: &str) -> Referral {
    let key: axon_proto::address::PaneKey = "node:p".parse().unwrap();
    Referral {
        id: format!("of-{request}"),
        request_id: request.into(),
        session_id: "node:s".into(),
        run_id: "run".into(),
        is_question: false,
        pane_key: key.clone(),
        pane_name: "name".into(),
        lead: key,
        lead_name: "lead".into(),
        lead_instance: None,
        dispatch_id: "d".into(),
        headline: "headline".into(),
        cwd: "/w".into(),
        tool: "Write".into(),
        input: json!({"file_path": "/w/a", "content": "secret"}),
        length: 6,
        command: "/w/a".into(),
        created_at: chrono::Utc::now().timestamp(),
        wait_secs: 90,
        shown: false,
        note: String::new(),
        why_user: String::new(),
        outcome: None,
        words: String::new(),
        is_cut: false,
    }
}

#[test]
fn a_request_and_who_is_asked_about_it_are_stored_together() -> Result<()> {
    let store = Store::open(":memory:", "node")?;
    let mut record = session(&store)?;
    record.session.status = SessionStatus::Waiting;
    let sessions = SessionService::new(store.clone());
    let referrals = ReferralService::new(store.clone());
    let state = axon_proto::topology::PaneStateEvent {
        pane_key: "node:p".parse()?,
        provider: axon_proto::topology::AgentProvider::Claude,
        state: axon_proto::topology::AgentState::Waiting,
        unread_done: false,
        hook_msg: String::new(),
        updated_at: chrono::Utc::now(),
    };
    let ask = |id: &str, referral: Option<&Referral>| {
        let item = TimelineItem {
            id: format!("item-{id}"),
            item_type: TimelineItemType::Approval,
            approval: Some(PendingApproval {
                perm_id: id.into(),
                session_id: "node:s".into(),
                command: match referral {
                    Some(_) => "file_path: /w/a\ncontent: secret".into(),
                    None => "ls".into(),
                },
                ..Default::default()
            }),
            ..Default::default()
        };
        let request = Request {
            open: &[],
            referral,
        };
        sessions.ingest_with_options(&record, &state, false, &[item], true, request)
    };
    let told = || Ok::<_, Error>(sessions.list_as_told()?[0].session.status);
    ask("a", None)?;
    assert_eq!(told()?, SessionStatus::Waiting);
    // The request cannot be stored, so nobody is asked about it.
    assert!(ask("a", Some(&referral("a"))).is_err());
    assert!(referrals.list(10)?.is_empty());

    ask("b", Some(&referral("b")))?;
    assert_eq!(told()?, SessionStatus::Running);
    assert_eq!(sessions.pending_approvals()?.len(), 1);
    assert_eq!(referrals.unfinished()?, ["of-b"]);
    let end = |id: &str| ApprovalService::new(store.clone()).claim("node:s", "run", id);
    end("b")?;
    let approvals = ApprovalService::new(store.clone());
    approvals.resolve("node:s", "run", "b", ApprovalStatus::Approved)?;
    let of = |id: &str| Ok::<_, Error>(referrals.get(id)?.unwrap());
    let (state, r, open) = of("of-b")?;
    assert!(state == ReferralState::Ended && !open);
    assert_eq!(r.outcome, Some(Outcome::UserAllowed));

    // Only this request is held back, and it is passed on once.
    ask("c", Some(&referral("c")))?;
    let held = |run: &str| store.read(|tx| crate::referrals::is_held(tx, ["node:s", run, "c"]));
    assert!(held("run")? && !held("another")?);
    assert!(referrals.to_user("of-c", Some("n"), "")?.is_some());
    assert!(!held("run")? && told()? == SessionStatus::Waiting);
    assert!(referrals.to_user("of-c", Some("n"), "")?.is_none());
    // The user has answered it in the terminal.
    sessions.expire_prompt("node:s", "run", "c")?;
    let (state, r, _) = of("of-c")?;
    assert_eq!(state, ReferralState::Ended);
    assert_eq!(r.outcome, Some(Outcome::Terminal));

    // A judgement that comes late is put on the card. That does not ring.
    ask("d", Some(&referral("d")))?;
    assert!(!referrals.add_note("of-d", "early")?);
    referrals.to_user("of-d", None, "no answer in time")?;
    let before = store.cursor()?.seq;
    assert!(referrals.add_note("of-d", "I would allow it")?);
    assert!(!referrals.add_note("of-d", "once more")?);
    let events = store.events_after(before, 10)?.events;
    assert_eq!(events.len(), 1);
    let event = serde_json::to_value(&events[0])?;
    assert_eq!(event["type"], "timeline.append");
    let item = &event["payload"]["item"];
    assert_eq!(item["id"], "item-d");
    let summary = item["approval"]["summary"].as_str().unwrap();
    assert!(summary.ends_with("adds: I would allow it"), "{summary}");
    end("d")?;
    approvals.resolve("node:s", "run", "d", ApprovalStatus::Approved)?;

    // What was asked is kept for 7 days after that, and the rest for 90.
    let (now, day) = (chrono::Utc::now().timestamp(), 86_400);
    let card = || {
        let (_, card) = approvals.get("node:s", "run", "b").unwrap().unwrap();
        let timeline = TimelineService::new(store.clone());
        let all = timeline.list("node:s", None, 10).unwrap();
        (card.command, serde_json::to_string(&all).unwrap())
    };
    referrals.prune(now + 6 * day)?;
    assert!(!of("of-b")?.1.is_cut && card().0.contains("secret"));
    assert_eq!(referrals.prune(now + 8 * day)?, 3);
    let (_, r, _) = of("of-b")?;
    assert!(r.is_cut && !serde_json::to_string(&r)?.contains("secret"));
    assert_eq!((r.outcome, r.length), (Some(Outcome::UserAllowed), 6));
    let (command, timeline) = card();
    assert!(
        command == "/w/a" && !timeline.contains("secret"),
        "{timeline}"
    );
    assert_eq!(referrals.prune(now + 89 * day)?, 0);
    referrals.prune(now + 91 * day)?;
    assert!(referrals.list(10)?.is_empty());
    Ok(())
}

#[test]
fn a_session_that_stays_active_does_not_write_the_index_of_those() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("axon.db");
    let store = Store::open(&path, "node")?;
    let sessions = SessionService::new(store.clone());
    let mut record = session(&store)?;
    let root: u32 = store.read(|tx| {
        let sql = "SELECT rootpage FROM sqlite_master WHERE name='active_session_per_pane'";
        Ok(tx.query_row(sql, [], |r| r.get(0))?)
    })?;
    // How often the log of the database has this page.
    let written = || -> Result<usize> {
        let log = std::fs::read(path.with_extension("db-wal")).unwrap();
        let word = |at: usize| u32::from_be_bytes(log[at..at + 4].try_into().unwrap());
        let frames = (32..log.len()).step_by(24 + word(8) as usize);
        Ok(frames.filter(|at| word(*at) == root).count())
    };
    let before = written()?;
    record.session.preview = "Another".into();
    sessions.upsert(&record)?;
    assert_eq!(written()?, before);
    record.active = false;
    sessions.upsert(&record)?;
    assert!(written()? > before);
    assert!(!sessions.by_instance("i")?.unwrap().active);
    record.active = true;
    sessions.upsert(&record)?;
    assert!(sessions.by_instance("i")?.unwrap().active);
    Ok(())
}
