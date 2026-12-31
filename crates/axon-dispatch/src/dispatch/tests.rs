use super::*;

fn request(id: &str) -> DispatchRequest {
    serde_json::from_value(
        json!({"dispatchId":id,"target":"worker:p","channelId":"sender/task",
        "headline":"check","senderNodeId":"sender","senderPaneKey":"sender:s"}),
    )
    .unwrap()
}

fn gate(state: GateState) -> GateObservation {
    GateObservation {
        instance_id: "i1".parse().unwrap(),
        source: "hook".into(),
        state,
        run_id: None,
        observed_at: Utc::now(),
    }
}

#[test]
fn request_id_fences_payload_instance_and_retries_after_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("state.db");
    let req = request("d");
    let idle = gate(GateState::Idle);
    let svc = DispatchService::new(Store::open(&file, "worker")?);
    let receipt = svc.submit(&req, Some(&idle))?;
    assert_eq!(receipt.status, Status::Queued);
    assert_eq!(svc.submit(&req, None)?, receipt);
    let mut changed = req.clone();
    changed.stall_timeout_sec += 1;
    assert!(matches!(
        svc.submit(&changed, Some(&idle)),
        Err(Error::Conflict(_))
    ));
    assert_eq!(svc.pending(&req.target)?.len(), 1);
    let claim = svc.claim(&req.target, &idle)?.unwrap();
    assert_eq!(svc.submit(&req, Some(&idle))?, receipt);
    svc.finish(&claim, WriteOutcome::Delivered, 100)?;
    drop(svc);
    let svc = DispatchService::new(Store::open(&file, "worker")?);
    let mut replacement = idle.clone();
    replacement.instance_id = InstanceId::fresh();
    let replay = svc.submit(&req, Some(&replacement))?;
    assert_eq!(replay.status, Status::Delivered);
    assert_eq!(replay.target_instance_id, Some(idle.instance_id));
    assert_eq!(svc.delivered()?.len(), 1);
    assert!(svc.claim(&req.target, &replacement)?.is_none());
    Ok(())
}

#[test]
fn reject_self_unsafe_missing_and_nonlocal_routes() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let mut req = request("self");
    req.sender_node_id = "worker".into();
    req.sender_pane_key = Some(req.target.clone());
    assert_eq!(svc.submit(&req, None)?.status, Status::RejectedSelf);
    assert_eq!(
        svc.submit(&request("missing"), None)?.status,
        Status::PaneNotFound
    );
    let mut stale = gate(GateState::Idle);
    stale.observed_at -= chrono::Duration::seconds(60);
    let mut shell = gate(GateState::Idle);
    shell.source = "shell".into();
    for (i, g) in [
        gate(GateState::Waiting),
        gate(GateState::Unknown),
        stale,
        shell,
    ]
    .iter()
    .enumerate()
    {
        let answer = svc.submit(&request(&format!("d{i}")), Some(g))?;
        assert_eq!(answer.status, Status::BlockedWaiting);
    }
    assert!(svc.pending(&req.target)?.is_empty());
    req.target = "third:p".parse()?;
    assert!(matches!(svc.submit(&req, None), Err(Error::Forbidden)));
    req.channel_id = None;
    req.doc_path = Some("docs/axon-channel/test.md".into());
    assert!(matches!(svc.submit(&req, None), Err(Error::Dispatch(_))));
    Ok(())
}

#[test]
fn v1_prompt_and_v2_dispatch_keep_separate_defaults_and_share_order() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let req = request("d");
    let prompt: Prompt = serde_json::from_value(json!({"text":"hello"}))?;
    assert!(
        serde_json::from_value::<Prompt>(json!({"text":"hello","deliveryMode":"safe"})).is_err()
    );
    assert_eq!(prompt.delivery_mode, PromptDeliveryMode::Auto);
    assert_eq!(req.delivery_mode, DispatchDeliveryMode::Safe);
    let running = gate(GateState::Running);
    let idle = gate(GateState::Idle);
    assert_eq!(
        prompt_decision(prompt.delivery_mode, idle.state),
        Decision::Deliver
    );
    let (decision, id) = svc.submit_prompt(&req.target, &prompt, &running)?;
    assert_eq!(decision, Decision::Queue);
    svc.submit(&req, Some(&running))?;
    assert!(svc.claim(&req.target, &running)?.is_none());
    let pending = svc.pending(&req.target)?;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].id, id.unwrap());
    svc.pause(&req.target)?;
    svc.promote(&req.target, pending[1].id)?;
    assert!(svc.claim(&req.target, &idle)?.is_none());
    svc.resume(&req.target)?;
    let claim = svc.claim(&req.target, &idle)?.unwrap();
    assert!(matches!(claim.item().delivery, Delivery::Dispatch(_)));
    assert!(svc.claim(&req.target, &idle)?.is_none());
    assert_eq!(svc.clear(&req.target)?, 1);
    svc.finish(&claim, WriteOutcome::Delivered, 100)?;
    assert!(svc.pending(&req.target)?.is_empty());
    assert_eq!(
        svc.submit_prompt(&req.target, &prompt, &idle)?.0,
        Decision::Deliver
    );
    let second = svc.claim(&req.target, &idle)?.unwrap();
    assert!(matches!(second.item().delivery, Delivery::Prompt(_)));
    svc.finish(&second, WriteOutcome::Delivered, 101)?;
    Ok(())
}

#[test]
fn late_result_cannot_steal_requeued_claim_and_partial_is_quarantined() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let req = request("partial");
    let idle = gate(GateState::Idle);
    svc.submit(&req, Some(&idle))?;
    assert!(svc.claim(&req.target, &gate(GateState::Waiting))?.is_none());
    let first = svc.claim(&req.target, &idle)?.unwrap();
    assert_eq!(
        svc.finish(&first, WriteOutcome::ZeroWritten, 1)?,
        Status::Queued
    );
    let second = svc.claim(&req.target, &idle)?.unwrap();
    assert!(matches!(
        svc.finish(&first, WriteOutcome::Delivered, 2),
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        svc.finish(&second, WriteOutcome::UnknownPartialWrite, 3)?,
        Status::Unknown
    );
    assert_eq!(svc.submit(&req, Some(&idle))?.status, Status::Unknown);
    assert!(svc.claim(&req.target, &idle)?.is_none());
    svc.submit(&request("blocked"), Some(&idle))?;
    assert!(svc.claim(&req.target, &idle)?.is_none());
    assert_eq!(svc.pending(&req.target)?.len(), 1);
    svc.reconcile_unknown(&second, WriteOutcome::Delivered, 4)?;
    let blocked = svc.claim(&req.target, &idle)?.unwrap();
    assert_eq!(
        svc.finish(&blocked, WriteOutcome::BlockedWaiting, 4)?,
        Status::BlockedWaiting
    );
    assert!(svc.claim(&req.target, &idle)?.is_none());
    Ok(())
}

#[test]
fn running_allows_cut_in_and_interrupt_ahead_of_normal_work() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let safe = request("safe");
    let running = gate(GateState::Running);
    svc.submit(&safe, Some(&running))?;
    let queue = Prompt {
        text: "later".into(),
        delivery_mode: PromptDeliveryMode::Queue,
    };
    let (_, id) = svc.submit_prompt(&safe.target, &queue, &running)?;
    svc.promote(&safe.target, id.unwrap())?;
    assert!(svc.claim(&safe.target, &running)?.is_none());

    for (index, mode) in [PromptDeliveryMode::CutIn, PromptDeliveryMode::Interrupt]
        .into_iter()
        .enumerate()
    {
        let prompt = Prompt {
            text: "now".into(),
            delivery_mode: mode,
        };
        let (decision, id) = svc.submit_prompt(&safe.target, &prompt, &running)?;
        assert_eq!(decision, Decision::Deliver);
        let immediate = svc.claim(&safe.target, &running)?.unwrap();
        assert_eq!(Some(immediate.item().id), id);
        svc.finish(&immediate, WriteOutcome::Delivered, 10)?;
        let mut urgent = request(&format!("urgent{index}"));
        urgent.delivery_mode = if mode == PromptDeliveryMode::CutIn {
            DispatchDeliveryMode::CutIn
        } else {
            DispatchDeliveryMode::Interrupt
        };
        svc.submit(&urgent, Some(&running))?;
        let immediate = svc.claim(&safe.target, &running)?.unwrap();
        assert!(
            matches!(&immediate.item().delivery, Delivery::Dispatch(req) if req.dispatch_id==urgent.dispatch_id)
        );
        svc.finish(&immediate, WriteOutcome::Delivered, 11)?;
    }
    let pending = svc.pending(&safe.target)?;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].id, id.unwrap());
    assert!(svc.claim(&safe.target, &running)?.is_none());
    Ok(())
}

#[test]
fn replacement_skips_all_stale_heads_and_leaves_old_unknown_for_review() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let idle = gate(GateState::Idle);
    let first = request("partial");
    svc.submit(&first, Some(&idle))?;
    let claim = svc.claim(&first.target, &idle)?.unwrap();
    svc.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    for id in ["old1", "old2"] {
        svc.submit(&request(id), Some(&idle))?;
    }
    let replacement = GateObservation {
        instance_id: InstanceId::fresh(),
        ..idle
    };
    let fresh = request("fresh");
    svc.submit(&fresh, Some(&replacement))?;
    let claim = svc.claim(&first.target, &replacement)?.unwrap();
    assert_eq!(claim.item().instance_id, replacement.instance_id);
    svc.finish(&claim, WriteOutcome::Delivered, 2)?;
    assert_eq!(svc.receipt("fresh")?.status, Status::Delivered);
    for id in ["old1", "old2"] {
        assert_eq!(svc.receipt(id)?.status, Status::PaneNotFound);
    }
    assert_eq!(svc.unknown(&first.target)?.len(), 1);
    assert_eq!(svc.receipt("partial")?.status, Status::Unknown);
    Ok(())
}

#[test]
fn restart_counts_prompts_and_dispatches_and_discovers_adapter_queues() -> Result<()> {
    let store = Store::open(":memory:", "worker")?;
    let svc = DispatchService::new(store.clone());
    let req = request("dispatch");
    let idle = gate(GateState::Idle);
    let local: PaneKey = "worker:local:surface".parse()?;
    let observation = GateObservation {
        instance_id: InstanceId::fresh(),
        ..gate(GateState::Idle)
    };
    let prompt = Prompt {
        text: "hello".into(),
        delivery_mode: PromptDeliveryMode::Auto,
    };
    svc.submit(&req, Some(&idle))?;
    svc.submit_prompt(&local, &prompt, &observation)?;
    let targets = [local.clone(), req.target.clone()];
    assert_eq!(svc.pending_panes()?, targets);
    assert!(svc.claim(&local, &observation)?.is_some());
    assert!(svc.claim(&req.target, &idle)?.is_some());
    assert!(svc.pending_panes()?.is_empty());
    let tree = crate::WorkspaceTreeService::new(store);
    assert_eq!(tree.reconcile_startup(&[], &[])?.recovered_applying, 2);
    assert_eq!(tree.reconcile_startup(&[], &[])?.recovered_applying, 0);
    assert_eq!(svc.pending_panes()?, targets);
    svc.submit_prompt(&local, &prompt, &observation)?;
    assert_eq!(svc.pending_panes()?, targets);
    assert!(svc.claim(&local, &observation)?.is_none());
    for target in &targets {
        let unknown = svc.unknown(target)?.pop().unwrap();
        svc.reconcile_unknown(&unknown, WriteOutcome::Delivered, 10)?;
    }
    assert!(svc.claim(&local, &observation)?.is_some());
    assert!(svc.pending_panes()?.is_empty());
    Ok(())
}

#[test]
fn replacement_does_not_inherit_work_and_clear_is_not_replayed() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let req = request("d");
    let idle = gate(GateState::Idle);
    svc.submit(&req, Some(&idle))?;
    let mut replacement = idle.clone();
    replacement.instance_id = InstanceId::fresh();
    let mut expired = replacement.clone();
    expired.observed_at -= chrono::Duration::seconds(60);
    assert!(svc.claim(&req.target, &expired)?.is_none());
    assert_eq!(svc.pending(&req.target)?.len(), 1);
    assert!(svc.claim(&req.target, &replacement)?.is_none());
    assert_eq!(svc.receipt("d")?.status, Status::PaneNotFound);
    let canceled = request("canceled");
    svc.submit(&canceled, Some(&idle))?;
    assert_eq!(svc.clear(&req.target)?, 1);
    svc.submit(&canceled, Some(&idle))?;
    assert!(svc.claim(&req.target, &idle)?.is_none());
    Ok(())
}

#[test]
fn unknown_resolution_must_match_the_exact_interrupted_claim() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "worker")?);
    let req = request("retry");
    let idle = gate(GateState::Idle);
    svc.submit(&req, Some(&idle))?;
    let first = svc.claim(&req.target, &idle)?.unwrap();
    svc.finish(&first, WriteOutcome::UnknownPartialWrite, 10)?;
    let proof = svc.unknown(&req.target)?.pop().unwrap();
    assert!(svc.finish(&proof, WriteOutcome::Delivered, 11).is_err());
    svc.reconcile_unknown(&proof, WriteOutcome::ZeroWritten, 11)?;
    let next = svc.claim(&req.target, &idle)?.unwrap();
    svc.finish(&next, WriteOutcome::UnknownPartialWrite, 12)?;
    assert!(
        svc.reconcile_unknown(&proof, WriteOutcome::ZeroWritten, 13)
            .is_err()
    );
    assert!(svc.claim(&req.target, &idle)?.is_none());
    let proof = svc.unknown(&req.target)?.pop().unwrap();
    svc.reconcile_unknown(&proof, WriteOutcome::Delivered, 14)?;
    assert!(svc.unknown(&req.target)?.is_empty());
    assert_eq!(svc.receipt("retry")?.status, Status::Delivered);
    Ok(())
}

#[test]
fn stale_gate_cannot_discard_a_queue_or_override_a_close() -> Result<()> {
    let store = Store::open(":memory:", "worker")?;
    let tree = crate::WorkspaceTreeService::new(store.clone());
    tree.create_session("s", "test")?;
    let pane = tree.create_window("s", "w", "test", "p")?;
    let mut idle = gate(GateState::Idle);
    idle.instance_id = pane.instance_id;
    let req = request("close");
    let svc = DispatchService::new(store);
    svc.submit(&req, Some(&idle))?;
    let mut stale = gate(GateState::Idle);
    stale.observed_at -= chrono::Duration::seconds(60);
    assert!(svc.claim(&req.target, &stale)?.is_none());
    // A recently sampled gate for another incarnation cannot discard work
    // when SQLite already tracks the requested pane under a different ID.
    assert!(svc.claim(&req.target, &gate(GateState::Idle))?.is_none());
    assert_eq!(svc.pending(&req.target)?.len(), 1);
    tree.close_window("w", 1)?;
    assert!(svc.claim(&req.target, &idle)?.is_none());
    Ok(())
}

#[test]
fn path_stays_on_owner_and_lost_reply_ack_does_not_duplicate_report() -> Result<()> {
    use crate::{ChannelService, OutboxService};
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let path = root.join("docs/axon-channel/test.md");
    let owner = Store::open(":memory:", "sender")?;
    let channels = ChannelService::new(owner.clone(), &[root.display().to_string()])?;
    let meta = channels.create(&path, "## Task\n\nreview")?;
    let worker = Store::open(":memory:", "worker")?;
    let svc = DispatchService::new(worker.clone());
    let mut local = request("d1");
    local.channel_id = None;
    local.doc_path = Some(path.display().to_string());
    assert!(svc.submit(&local, None).is_err());
    let req = channels.prepare_dispatch(local)?;
    assert_eq!(req.channel_id.as_ref(), Some(&meta.channel_id));
    assert!(req.doc_path.is_none());
    let idle = gate(GateState::Idle);
    let sender = DispatchService::new(owner.clone());
    sender.record_remote(&req, &svc.submit(&req, Some(&idle))?, 1)?;
    assert!(sender.pending(&req.target)?.is_empty());
    let claim = svc.claim(&req.target, &idle)?.unwrap();
    svc.finish(&claim, WriteOutcome::Delivered, 2)?;
    sender.record_remote(&req, &svc.receipt("d1")?, 2)?;
    assert_eq!(sender.delivered()?.len(), 1);
    let report = serde_json::from_value(json!({"dispatchId":"d1","sectionId":"result",
        "kind":"report","heading":"## Report","body":"evidence","statusLine":"DONE: reviewed"}))?;
    let outbox = OutboxService::new(worker);
    outbox.enqueue(&meta.channel_id, &report, req.sender_pane_key.as_ref(), 3)?;
    let item = outbox.due(3, 10)?.pop().unwrap();
    channels.append(&item.channel_id, &item.report)?;
    let committed = owner.cursor()?;
    outbox.retry(&item, 3, "lost ACK")?;
    let retry = outbox.due(4, 10)?.pop().unwrap();
    channels.append(&retry.channel_id, &retry.report)?;
    outbox.mark_acked(retry.id, 4)?;
    assert_eq!(owner.cursor()?, committed);
    assert_eq!(
        std::fs::read_to_string(&path)?.matches("## Report").count(),
        1
    );
    assert!(outbox.due(5, 10)?.is_empty());
    assert!(
        !serde_json::to_string(&owner.events_since("sender", committed.log_epoch, 0, 100)?)?
            .contains("docs/axon-channel")
    );
    Ok(())
}

#[test]
fn list_edges_excludes_replies_and_dispatch_status_includes_graph_fields() -> Result<()> {
    use crate::watchdog::{ReplyConfirmation, WatchdogService};
    let store = Store::open(":memory:", "worker")?;
    let svc = DispatchService::new(store.clone());
    let watchdog = WatchdogService::new(store.clone());
    let idle = gate(GateState::Idle);
    let mut main = request("d-main");
    main.round = Some(2);
    svc.submit(&main, Some(&idle))?;
    let claim = svc.claim(&main.target, &idle)?.unwrap();
    svc.finish(&claim, WriteOutcome::Delivered, 10)?;

    // Internal reply-* dispatches must be excluded from list_edges.
    let mut reply = request("reply-123");
    reply.headline = "DONE: ok".into();
    svc.submit(&reply, Some(&idle))?;

    let active = svc.list_edges(true, 100)?;
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].dispatch_id, "d-main");
    assert_eq!(active[0].sender_node_id, "sender");
    assert_eq!(active[0].sender_pane_key, main.sender_pane_key);
    assert_eq!(active[0].target_pane_key, main.target);
    assert_eq!(active[0].headline, "check");
    assert_eq!(active[0].round, Some(2));
    assert_eq!(active[0].status, Status::Delivered);
    assert!(!active[0].watch_closed);

    // Completing both reply confirmations flips watch_closed=1 and emits dispatch.status.
    let cursor = store.cursor()?;
    watchdog.confirm_reply(
        "d-main",
        &idle.instance_id,
        Some(2),
        ReplyConfirmation::ReportStored,
    )?;
    watchdog.confirm_reply(
        "d-main",
        &idle.instance_id,
        Some(2),
        ReplyConfirmation::NotificationDelivered,
    )?;
    assert!(svc.list_edges(true, 100)?.is_empty());
    let all = svc.list_edges(false, 100)?;
    assert_eq!(all.len(), 1);
    assert!(all[0].watch_closed);

    let events = store.events_after(cursor.seq, 10)?.events;
    let status_ev = events
        .iter()
        .find(|e| e.event_type == "dispatch.status")
        .expect("watch_closed should emit dispatch.status");
    assert_eq!(status_ev.payload["dispatchId"], "d-main");
    assert_eq!(status_ev.payload["senderNodeId"], "sender");
    assert_eq!(status_ev.payload["targetPaneKey"], main.target.to_string());
    assert_eq!(status_ev.payload["headline"], "check");
    assert_eq!(status_ev.payload["watchClosed"], true);
    assert!(status_ev.payload["createdAt"].is_string());
    assert!(status_ev.payload["updatedAt"].is_string());
    Ok(())
}

#[test]
fn exited_pane_retires_queued_to_pane_not_found_and_drops_unknown_queue_keeping_status()
-> Result<()> {
    use crate::WorkspaceTreeService;
    use axon_proto::v2::{SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake};

    let store = Store::open(":memory:", "worker")?;
    let tree = WorkspaceTreeService::new(store.clone());
    let svc = DispatchService::new(store.clone());
    tree.create_session("s1", "work")?;
    let pane = tree.create_window("s1", "w1", "win", "p")?;
    let live = tree.mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_VERSION,
        boot_id: "boot-1".into(),
        pane_id: "p".into(),
        instance_id: pane.instance_id.clone(),
        child_pid: 123,
        child_start_time: 456,
        control_gen: 1,
        output_offset: 0,
    })?;
    let idle = GateObservation {
        instance_id: live.instance_id.clone(),
        source: "hook".into(),
        state: GateState::Idle,
        run_id: None,
        observed_at: Utc::now(),
    };

    // 1. Enqueue an unknown dispatch, a queued dispatch, and a queued prompt.
    let d_unknown = request("d-unknown");
    let d_queued = request("d-queued");
    svc.submit(&d_unknown, Some(&idle))?;
    let claim_u = svc.claim(&d_unknown.target, &idle)?.unwrap();
    svc.finish(&claim_u, WriteOutcome::UnknownPartialWrite, 100)?;
    svc.submit(&d_queued, Some(&idle))?;
    svc.submit_prompt(
        &d_queued.target,
        &Prompt {
            text: "hi".into(),
            delivery_mode: PromptDeliveryMode::Queue,
        },
        &idle,
    )?;

    // Also test a concurrent claim that finishes after pane exit.
    let pane2 = tree.create_window("s1", "w2", "win2", "p2")?;
    let live2 = tree.mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_VERSION,
        boot_id: "boot-1".into(),
        pane_id: "p2".into(),
        instance_id: pane2.instance_id.clone(),
        child_pid: 124,
        child_start_time: 457,
        control_gen: 1,
        output_offset: 0,
    })?;
    let idle2 = GateObservation {
        instance_id: live2.instance_id.clone(),
        ..idle.clone()
    };
    let mut d_race = request("d-race");
    d_race.target = "worker:p2".parse()?;
    svc.submit(&d_race, Some(&idle2))?;
    let claim_race = svc.claim(&d_race.target, &idle2)?.unwrap();

    // Record exit for p and p2.
    let before_exit = store.cursor()?.seq;
    tree.record_exit(&ShimExitRecord {
        pane_id: "p".into(),
        instance_id: live.instance_id.clone(),
        exit_code: Some(0),
        exit_reason: "eof".into(),
        final_offset: 10,
        exited_at: Utc::now(),
    })?;
    tree.record_exit(&ShimExitRecord {
        pane_id: "p2".into(),
        instance_id: live2.instance_id.clone(),
        exit_code: Some(0),
        exit_reason: "eof".into(),
        final_offset: 10,
        exited_at: Utc::now(),
    })?;

    // All queued + unknown rows for p must be gone from delivery_queue.
    assert!(svc.pending(&d_queued.target)?.is_empty());
    assert!(svc.unknown(&d_queued.target)?.is_empty());
    assert_eq!(svc.receipt("d-queued")?.status, Status::PaneNotFound);
    assert_eq!(svc.receipt("d-unknown")?.status, Status::Unknown);
    let events = store.events_after(before_exit, 50)?.events;
    assert!(events.iter().any(|e| {
        e.event_type == "dispatch.status"
            && e.payload["dispatchId"] == "d-queued"
            && e.payload["status"] == "pane_not_found"
    }));

    // Finishing the in-flight claim on already-exited p2 must not re-queue onto exited pane.
    svc.finish(&claim_race, WriteOutcome::ZeroWritten, 120)?;
    assert!(svc.pending(&d_race.target)?.is_empty());
    assert_eq!(svc.receipt("d-race")?.status, Status::PaneNotFound);

    // Pre-existing dirty rows (already-exited pane with queued + unknown queue rows) are cleaned on reconcile_startup.
    let mut d_dirty_q = request("d-dirty-q");
    d_dirty_q.target = "worker:p".parse()?;
    let mut d_dirty_u = request("d-dirty-u");
    d_dirty_u.target = "worker:p".parse()?;
    store.write(|tx| {
        let now = Utc::now().timestamp();
        for (req, status) in [(&d_dirty_q, Status::Queued), (&d_dirty_u, Status::Unknown)] {
            let raw = serde_json::to_string(req)?;
            let receipt = DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                status,
                target_gate: Some(GateState::Idle),
                target_instance_id: Some(live.instance_id.clone()),
                moves: 0,
            };
            insert(tx, req, &raw, &sha256_hex(&raw), &receipt, now)?;
            let q_status = if status == Status::Queued {
                "queued"
            } else {
                "unknown"
            };
            let claim_token = (status == Status::Unknown).then_some("tok-dirty");
            tx.execute(
                "INSERT INTO delivery_queue(pane_key,instance_id,dispatch_id,prompt_json,position,status,claim_token,created_at)
                 VALUES(?1,?2,?3,NULL,0,?4,?5,?6)",
                params![
                    req.target.to_string(),
                    live.instance_id.as_str(),
                    req.dispatch_id,
                    q_status,
                    claim_token,
                    now
                ],
            )?;
        }
        Ok(())
    })?;
    tree.reconcile_startup(&[], &[])?;
    assert!(svc.pending(&d_dirty_q.target)?.is_empty());
    assert!(svc.unknown(&d_dirty_u.target)?.is_empty());
    assert_eq!(svc.receipt("d-dirty-q")?.status, Status::PaneNotFound);
    assert_eq!(svc.receipt("d-dirty-u")?.status, Status::Unknown);
    Ok(())
}

#[test]
fn prune_closed_respects_open_panes_pending_restore_outbox_alerts_queue_and_fallback() -> Result<()>
{
    use crate::{
        OutboxService, PersistService, PersistedAgentRow, WatchdogService, WorkspaceTreeService,
        watchdog::{ReplyConfirmation, TargetObservation, TargetState},
    };
    use axon_proto::{
        layout::SplitTree,
        v1::ProviderId,
        v2::{ChannelAppendRequest, SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake},
    };
    use std::collections::{HashMap, HashSet};

    let store = Store::open(":memory:", "worker")?;
    let tree = WorkspaceTreeService::new(store.clone());
    let svc = DispatchService::new(store.clone());
    let watchdog = WatchdogService::new(store.clone());
    let outbox = OutboxService::new(store.clone());
    let persist = PersistService::new(store.clone());
    let now = 1_800_000_000_i64;
    let old = now - DISPATCH_FALLBACK_RETENTION_SECS - 10;

    tree.create_session("s1", "work")?;
    let mk_live = |win: &str, pane: &str| -> Result<crate::tree::PaneInstance> {
        let p = tree.create_window("s1", win, win, pane)?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "b1".into(),
            pane_id: pane.into(),
            instance_id: p.instance_id,
            child_pid: 100,
            child_start_time: 200,
            control_gen: 1,
            output_offset: 0,
        })
    };

    // 1. Live pane: never pruned even if watch_closed=1 and updated_at > 7d ago.
    let p_open = mk_live("w-open", "p-open")?;
    let g_open = GateObservation {
        instance_id: p_open.instance_id.clone(),
        ..gate(GateState::Idle)
    };
    let mut d_open = request("d-open");
    d_open.target = "worker:p-open".parse()?;
    svc.submit(&d_open, Some(&g_open))?;
    let c = svc.claim(&d_open.target, &g_open)?.unwrap();
    svc.finish(&c, WriteOutcome::Delivered, old)?;
    watchdog.confirm_reply(
        "d-open",
        &p_open.instance_id,
        None,
        ReplyConfirmation::ReportStored,
    )?;
    watchdog.confirm_reply(
        "d-open",
        &p_open.instance_id,
        None,
        ReplyConfirmation::NotificationDelivered,
    )?;
    store.write(|tx| {
        tx.execute(
            "UPDATE dispatches SET updated_at=? WHERE dispatch_id='d-open'",
            [old],
        )?;
        Ok(())
    })?;

    // 2. Exited pane with pending_restore=1: never pruned.
    let p_restore = mk_live("w-restore", "p-restore")?;
    let g_restore = GateObservation {
        instance_id: p_restore.instance_id.clone(),
        ..gate(GateState::Idle)
    };
    let mut d_restore = request("d-restore");
    d_restore.target = "worker:p-restore".parse()?;
    svc.submit(&d_restore, Some(&g_restore))?;
    let c = svc.claim(&d_restore.target, &g_restore)?.unwrap();
    svc.finish(&c, WriteOutcome::Delivered, now)?;
    tree.record_exit(&ShimExitRecord {
        pane_id: "p-restore".into(),
        instance_id: p_restore.instance_id.clone(),
        exit_code: Some(0),
        exit_reason: "reboot".into(),
        final_offset: 0,
        exited_at: Utc::now(),
    })?;
    persist.upsert(&PersistedAgentRow {
        pane_key: "worker:p-restore".parse()?,
        instance_id: p_restore.instance_id.to_string(),
        boot_id: "b0".into(),
        session_id: "s1".into(),
        session_name: "work".into(),
        window_id: "w-restore".into(),
        window_name: "w-restore".into(),
        window_index: 1,
        split_tree_json: serde_json::to_string(&SplitTree::new("p-restore".to_owned()))?,
        display_name: String::new(),
        pinned: false,
        provider: ProviderId::Claude,
        native_session_id: "sid-1".into(),
        cwd: "/tmp".into(),
        pending_restore: true,
        updated_at: now,
        restored_at: 0,
        restore_failed: false,
        launch_env: std::collections::BTreeMap::new(),
        launch_args: Vec::new(),
        restore_error: String::new(),
    })?;

    // 3. Closed pane with pending reply_outbox & watchdog_dedup & matching reply-* dispatch.
    let p_closed = mk_live("w-closed", "p-closed")?;
    let g_closed = GateObservation {
        instance_id: p_closed.instance_id.clone(),
        ..gate(GateState::Idle)
    };
    let mut d_closed = request("d-closed");
    d_closed.target = "worker:p-closed".parse()?;
    d_closed.sender_node_id = "worker".into();
    d_closed.sender_pane_key = Some("worker:p-open".parse()?);
    svc.submit(&d_closed, Some(&g_closed))?;
    watchdog.watch_sender("d-closed", &p_open.instance_id)?;
    let c = svc.claim(&d_closed.target, &g_closed)?.unwrap();
    svc.finish(&c, WriteOutcome::Delivered, now)?;
    let report: ChannelAppendRequest = serde_json::from_value(json!({
        "dispatchId": "d-closed",
        "sectionId": "sec-1",
        "kind": "report",
        "heading": "## Report",
        "body": "ok",
        "statusLine": "DONE: ok"
    }))?;
    outbox.enqueue(
        &"sender/task".parse()?,
        &report,
        Some(&"worker:p-open".parse()?),
        now,
    )?;
    // Matching reply-* dispatch delivered to sender pane (p-open).
    let mut d_reply = request("reply-abc");
    d_reply.target = "worker:p-open".parse()?;
    d_reply.sender_node_id = "worker".into();
    d_reply.sender_pane_key = None;
    svc.submit(&d_reply, Some(&g_open))?;
    let cr = svc.claim(&d_reply.target, &g_open)?.unwrap();
    svc.finish(&cr, WriteOutcome::Delivered, now)?;
    watchdog.confirm_reply(
        "reply-abc",
        &p_open.instance_id,
        None,
        ReplyConfirmation::ReportStored,
    )?;
    watchdog.confirm_reply(
        "reply-abc",
        &p_open.instance_id,
        None,
        ReplyConfirmation::NotificationDelivered,
    )?;

    tree.record_exit(&ShimExitRecord {
        pane_id: "p-closed".into(),
        instance_id: p_closed.instance_id.clone(),
        exit_code: Some(0),
        exit_reason: "eof".into(),
        final_offset: 0,
        exited_at: Utc::now(),
    })?;
    // Before observe_target(Exited): watch_closed=0 -> must NOT prune.
    let no_in_flight = HashSet::new();
    assert!(
        svc.prune_closed(&HashMap::new(), &no_in_flight, now)?
            .is_empty()
    );
    // While reply_outbox holds a pending_owner reply for d-closed, observing exit
    // must NOT emit processExited and must NOT prune d-closed.
    assert!(
        watchdog
            .observe_target(
                "d-closed",
                &TargetObservation {
                    instance_id: &p_closed.instance_id,
                    round: None,
                    observed_at: now + 1,
                    state: TargetState::Exited,
                    activity: false,
                    tail_lines: &[],
                },
            )?
            .is_empty()
    );
    assert!(
        svc.prune_closed(&HashMap::new(), &no_in_flight, now + 2)?
            .is_empty()
    );

    // Once reply_outbox fails permanently, observing exit emits processExited -> still blocked by pending_inbox watchdog_dedup.
    let pending_reply = outbox.due(now, 10)?.pop().unwrap();
    outbox.mark_failed(&pending_reply, now + 2, "rejected")?;
    assert_eq!(
        watchdog
            .observe_target(
                "d-closed",
                &TargetObservation {
                    instance_id: &p_closed.instance_id,
                    round: None,
                    observed_at: now + 3,
                    state: TargetState::Exited,
                    activity: false,
                    tail_lines: &[],
                },
            )?
            .len(),
        1
    );
    assert!(
        svc.prune_closed(&HashMap::new(), &no_in_flight, now + 3)?
            .is_empty()
    );

    // Ack watchdog_dedup -> now d-closed AND reply-abc AND watchdog_state/dedup/reply_outbox are pruned!
    let claim_alert = watchdog
        .claim_inbox(
            "d-closed",
            axon_proto::v2::WatchdogAlertKind::ProcessExited,
            Some(&g_open),
            Utc::now().timestamp(),
        )?
        .unwrap();
    watchdog.finish_inbox(
        "d-closed",
        axon_proto::v2::WatchdogAlertKind::ProcessExited,
        claim_alert.attempt,
        WriteOutcome::Delivered,
    )?;
    watchdog.mark_acked(
        "d-closed",
        axon_proto::v2::WatchdogAlertKind::ProcessExited,
        now + 4,
    )?;
    let pruned = svc.prune_closed(&HashMap::new(), &no_in_flight, now + 5)?;
    assert!(pruned.contains(&"d-closed".to_string()));
    assert!(pruned.contains(&"reply-abc".to_string()));
    assert!(matches!(svc.receipt("d-closed"), Err(Error::NotFound)));
    assert!(matches!(svc.receipt("reply-abc"), Err(Error::NotFound)));
    assert!(svc.receipt("d-open").is_ok());
    assert!(svc.receipt("d-restore").is_ok());

    // 4. Non-supervised status (blocked_waiting / pane_not_found / unknown) on closed pane prunes immediately.
    let mut d_pnf = request("d-pnf");
    d_pnf.target = "worker:p-closed".parse()?;
    svc.submit(&d_pnf, None)?;
    assert_eq!(svc.receipt("d-pnf")?.status, Status::PaneNotFound);
    let pruned = svc.prune_closed(&HashMap::new(), &no_in_flight, now + 6)?;
    assert_eq!(pruned, vec!["d-pnf".to_string()]);

    // 5. Remote target: offline peer waits for 7-day fallback; online peer with closed pane prunes immediately; online peer with live pane never prunes.
    let mut d_rem_live = request("d-rem-live");
    d_rem_live.sender_node_id = "worker".into();
    d_rem_live.sender_pane_key = Some("worker:p-open".parse()?);
    d_rem_live.target = "peer:p1".parse()?;
    let mut d_rem_closed = request("d-rem-closed");
    d_rem_closed.sender_node_id = "worker".into();
    d_rem_closed.sender_pane_key = Some("worker:p-open".parse()?);
    d_rem_closed.target = "peer:p2".parse()?;
    let mut d_rem_offline = request("d-rem-offline");
    d_rem_offline.sender_node_id = "worker".into();
    d_rem_offline.sender_pane_key = Some("worker:p-open".parse()?);
    d_rem_offline.target = "offline:p3".parse()?;
    for req in [&d_rem_live, &d_rem_closed, &d_rem_offline] {
        svc.record_remote(
            req,
            &DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                status: Status::PaneNotFound,
                target_gate: None,
                target_instance_id: Some("i-rem".parse()?),
                moves: 0,
            },
            old,
        )?;
    }
    let mut remote_peers = HashMap::new();
    remote_peers.insert(
        "peer".to_string(),
        RemotePeerState {
            live_panes: HashSet::from(["peer:p1".to_string()]),
            pending_dispatches: HashSet::new(),
            snapshot_fetched_at: old + 60,
        },
    );
    // Before 7d fallback: only d-rem-closed is pruned.
    let pruned = svc.prune_closed(&remote_peers, &no_in_flight, old + 60)?;
    assert_eq!(pruned, vec!["d-rem-closed".to_string()]);
    assert!(svc.receipt("d-rem-live").is_ok());
    assert!(svc.receipt("d-rem-offline").is_ok());
    // After 7d fallback: d-rem-offline is pruned, d-rem-live (still live!) is kept!
    let pruned = svc.prune_closed(&remote_peers, &no_in_flight, now)?;
    assert_eq!(pruned, vec!["d-rem-offline".to_string()]);
    assert!(svc.receipt("d-rem-live").is_ok());
    Ok(())
}

#[test]
fn prune_closed_holds_remote_dispatch_while_peer_reports_pending_reply() -> Result<()> {
    let store = Store::open(":memory:", "sender")?;
    let svc = DispatchService::new(store.clone());
    let now = 1_800_000_000_i64;
    let mut req = request("d-pending-reply");
    req.sender_node_id = "sender".into();
    req.sender_pane_key = Some("sender:p-lead".parse()?);
    req.target = "worker:p-gone".parse()?;
    svc.record_remote(
        &req,
        &DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            status: Status::Delivered,
            target_gate: Some(GateState::Idle),
            target_instance_id: Some("i-worker".parse()?),
            moves: 0,
        },
        now,
    )?;
    // Even if sender's local watch_closed is 1 (e.g. an alert already arrived and was acked)
    // and worker:p-gone is no longer in live_panes, sender must NOT prune while worker still
    // reports d-pending-reply in pending_dispatches.
    store.write(|tx| {
        tx.execute(
            "UPDATE dispatches SET watch_closed=1 WHERE dispatch_id='d-pending-reply'",
            [],
        )?;
        Ok(())
    })?;
    let no_in_flight = HashSet::new();
    let mut peers = HashMap::new();
    peers.insert(
        "worker".to_string(),
        RemotePeerState {
            live_panes: HashSet::new(),
            pending_dispatches: HashSet::from(["d-pending-reply".to_string()]),
            snapshot_fetched_at: now + 10,
        },
    );
    assert!(
        svc.prune_closed(&peers, &no_in_flight, now + 10)?
            .is_empty()
    );
    assert!(svc.receipt("d-pending-reply").is_ok());

    // Once target confirms no pending reply for d-pending-reply, sender prunes it.
    peers.get_mut("worker").unwrap().pending_dispatches.clear();
    assert_eq!(
        svc.prune_closed(&peers, &no_in_flight, now + 11)?,
        vec!["d-pending-reply".to_string()]
    );
    assert!(svc.receipt("d-pending-reply").is_err());
    Ok(())
}

#[test]
fn prune_closed_protects_in_flight_and_requires_snapshot_newer_than_dispatch() -> Result<()> {
    let store = Store::open(":memory:", "sender")?;
    let svc = DispatchService::new(store);
    let now = 1_800_000_000_i64;
    let mut req = request("d-pre-rpc");
    req.sender_node_id = "sender".into();
    req.sender_pane_key = Some("sender:p-lead".parse()?);
    req.target = "worker:p-just-created".parse()?;
    svc.record_remote(
        &req,
        &DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            status: Status::Unknown,
            target_gate: None,
            target_instance_id: None,
            moves: 0,
        },
        now,
    )?;

    // 1. Stale snapshot (fetched at or before dispatch created_at) must NOT prune.
    let stale_peers = HashMap::from([(
        "worker".to_string(),
        RemotePeerState {
            live_panes: HashSet::new(),
            pending_dispatches: HashSet::new(),
            snapshot_fetched_at: now,
        },
    )]);
    assert!(
        svc.prune_closed(&stale_peers, &HashSet::new(), now + 5)?
            .is_empty()
    );
    assert!(svc.receipt("d-pre-rpc").is_ok());

    // 2. Fresh snapshot (fetched after created_at) still must NOT prune while in_flight.
    let fresh_peers = HashMap::from([(
        "worker".to_string(),
        RemotePeerState {
            live_panes: HashSet::new(),
            pending_dispatches: HashSet::new(),
            snapshot_fetched_at: now + 1,
        },
    )]);
    let in_flight = HashSet::from(["d-pre-rpc".to_string()]);
    assert!(
        svc.prune_closed(&fresh_peers, &in_flight, now + 5)?
            .is_empty()
    );
    assert!(svc.receipt("d-pre-rpc").is_ok());

    // 3. Once no longer in_flight and fresh snapshot confirms absence, prune succeeds.
    assert_eq!(
        svc.prune_closed(&fresh_peers, &HashSet::new(), now + 5)?,
        vec!["d-pre-rpc".to_string()]
    );
    assert!(svc.receipt("d-pre-rpc").is_err());
    Ok(())
}

#[test]
fn discard_unknown_unblocks_queue_without_claiming_delivery() -> Result<()> {
    let store = Store::open(":memory:", "worker")?;
    let svc = DispatchService::new(store);
    let gate = gate(GateState::Idle);
    let first = request("d-unknown");
    let second = request("d-next");
    svc.submit(&first, Some(&gate))?;
    svc.submit(&second, Some(&gate))?;

    let claim = svc.claim(&first.target, &gate)?.unwrap();
    assert_eq!(
        svc.finish(&claim, WriteOutcome::UnknownPartialWrite, 10)?,
        Status::Unknown
    );
    // While quarantined, the second item is blocked.
    assert!(svc.claim(&first.target, &gate)?.is_none());
    let unknown = svc.unknown(&first.target)?;
    assert_eq!(unknown.len(), 1);

    // Discarding unblocks the queue while keeping dispatch status as Unknown.
    svc.discard_unknown(&unknown[0], 11)?;
    assert!(svc.unknown(&first.target)?.is_empty());
    assert_eq!(svc.receipt("d-unknown")?.status, Status::Unknown);
    // Re-submitting the same dispatch ID still returns cached Unknown.
    assert_eq!(svc.submit(&first, Some(&gate))?.status, Status::Unknown);

    // The queued second dispatch can now be claimed and delivered.
    let next_claim = svc.claim(&second.target, &gate)?.unwrap();
    assert_eq!(
        svc.finish(&next_claim, WriteOutcome::Delivered, 12)?,
        Status::Delivered
    );
    Ok(())
}

#[test]
fn settled_receipts_narrows_by_ids_and_escapes_underscore_in_node_names() -> Result<()> {
    let store = Store::open(":memory:", "node_a")?;
    let svc = DispatchService::new(store.clone());
    let mut g = gate(GateState::Idle);
    g.instance_id = "inst-1".parse()?;

    let mut d1 = request("d-old");
    d1.target = "node_a:p1".parse()?;
    d1.sender_node_id = "sender".into();
    let mut d2 = request("d-new");
    d2.target = "node_a:p1".parse()?;
    d2.sender_node_id = "sender".into();
    svc.submit(&d1, Some(&g))?;
    let c1 = svc.claim(&d1.target, &g)?.unwrap();
    svc.finish(&c1, WriteOutcome::Delivered, 10)?;
    svc.submit(&d2, Some(&g))?;
    let c2 = svc.claim(&d2.target, &g)?.unwrap();
    svc.finish(&c2, WriteOutcome::Delivered, 20)?;

    // Narrowing by dispatch_ids returns ONLY d-new, not historical d-old.
    let narrowed = svc.settled_receipts_for_sender("sender", Some(&["d-new".into()]))?;
    assert_eq!(narrowed.len(), 1);
    assert_eq!(narrowed[0].0.dispatch_id, "d-new");
    assert!(
        svc.settled_receipts_for_sender("sender", Some(&[]))?
            .is_empty()
    );

    // Underscore in node name must NOT act as SQL LIKE wildcard (`node_a` != `nodeXa`).
    let sender_store = Store::open(":memory:", "sender")?;
    let sender_svc = DispatchService::new(sender_store);
    let mut to_underscore = request("d-under");
    to_underscore.target = "node_a:p1".parse()?;
    to_underscore.sender_node_id = "sender".into();
    let mut to_other = request("d-other");
    to_other.target = "nodexa:p1".parse()?;
    to_other.sender_node_id = "sender".into();
    let unknown_receipt = |id: &str| DispatchReceipt {
        dispatch_id: id.into(),
        status: Status::Unknown,
        target_instance_id: None,
        target_gate: None,
        moves: 0,
    };
    sender_svc.record_remote(&to_underscore, &unknown_receipt("d-under"), 1)?;
    sender_svc.record_remote(&to_other, &unknown_receipt("d-other"), 2)?;
    assert_eq!(
        sender_svc.unsettled_remote_ids_for_node("node_a")?,
        vec!["d-under".to_owned()]
    );
    Ok(())
}

#[test]
fn clean_shutdown_prior_boot_preserves_persisted_agent_queue_while_same_boot_retires() -> Result<()>
{
    use crate::{PersistService, PersistedAgentRow, WorkspaceTreeService};
    use axon_proto::v2::{
        SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake,
    };

    let run_case = |current_boot: &str| -> Result<(Status, usize)> {
        let store = Store::open(":memory:", "edge")?;
        let tree = WorkspaceTreeService::new(store.clone());
        let pane = tree.create_initial_window(
            "s-1",
            Some("default"),
            "w-1",
            "agent",
            "p-persist",
            (80, 24),
        )?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
            boot_id: "boot-1".into(),
            pane_id: "p-persist".into(),
            instance_id: pane.instance_id.clone(),
            child_pid: 2000,
            child_start_time: 10,
            control_gen: 1,
            output_offset: 0,
        })?;
        PersistService::new(store.clone()).upsert(&PersistedAgentRow {
            pane_key: pane.pane_key.clone(),
            instance_id: pane.instance_id.as_str().into(),
            boot_id: "boot-1".into(),
            session_id: "s-1".into(),
            session_name: "default".into(),
            window_id: "w-1".into(),
            window_name: "agent".into(),
            window_index: 0,
            split_tree_json: r#"{"type":"leaf","paneId":"p-persist"}"#.into(),
            display_name: "agent".into(),
            pinned: false,
            provider: axon_proto::v1::ProviderId::Claude,
            native_session_id: "sess-123".into(),
            cwd: "/tmp".into(),
            pending_restore: false,
            updated_at: 1,
            restored_at: 0,
            restore_failed: false,
            launch_env: std::collections::BTreeMap::new(),
            launch_args: Vec::new(),
            restore_error: String::new(),
        })?;

        let svc = DispatchService::new(store.clone());
        let mut req = request("d-reboot-clean");
        req.target = pane.pane_key.clone();
        req.delivery_mode = DispatchDeliveryMode::Queue;
        let g = GateObservation {
            instance_id: pane.instance_id.clone(),
            run_id: Some("Claude-2000".into()),
            state: GateState::Running,
            source: "process".into(),
            observed_at: Utc::now(),
        };
        let rec = svc.submit(&req, Some(&g))?;
        assert_eq!(rec.status, Status::Queued);

        // Clean shutdown writes a normal signal exit record before reboot.
        let exit = ShimExitRecord {
            pane_id: "p-persist".into(),
            instance_id: pane.instance_id.clone(),
            exit_code: Some(143),
            exit_reason: "signal".into(),
            exited_at: Utc::now(),
            final_offset: 0,
        };
        tree.reconcile_startup_for_boot(current_boot, &[], &[exit])?;
        let status = svc.receipt("d-reboot-clean")?.status;
        let pending = svc.pending(&pane.pane_key)?.len();
        Ok((status, pending))
    };

    // Across reboot (boot-1 -> boot-2): clean shutdown exit preserves queued dispatch until restore.
    assert_eq!(run_case("boot-2")?, (Status::Queued, 1));
    // Same boot (boot-1 -> boot-1): clean exit retires queued dispatch to PaneNotFound.
    assert_eq!(run_case("boot-1")?, (Status::PaneNotFound, 0));
    Ok(())
}

#[test]
fn restore_and_old_session_retirement_preserve_queue_and_pause() -> Result<()> {
    // The agent can report before the restore is written down.
    for reports_first in [false, true] {
        check_what_waits_for_a_restored_agent(reports_first)?;
    }
    Ok(())
}

fn check_what_waits_for_a_restored_agent(reports_first: bool) -> Result<()> {
    use crate::{
        PersistService, PersistedAgentRow, SessionRecord, SessionService, WorkspaceTreeService,
    };
    use axon_proto::v1::{AgentSession, ProviderId};
    use axon_proto::v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION, ShimHandshake};

    let make_session =
        |id: &str, pane_key: &PaneKey, instance_id: &InstanceId, run_id: &str| -> SessionRecord {
            let session: AgentSession = serde_json::from_value(json!({
                "id": id,
                "title": "agent",
                "shortTitle": "agent",
                "taskTitle": "",
                "provider": "claude",
                "machineId": "edge",
                "branch": "",
                "paneId": pane_key.pane_id(),
                "paneCoord": "",
                "cwd": "/tmp",
                "modelId": "",
                "modelLabel": "",
                "modelShort": "",
                "effort": "",
                "ctxPct": 0,
                "quotaText": "",
                "quotaPct": 0,
                "quotas": [],
                "status": "idle",
                "attached": true,
                "pinned": false,
                "muted": false,
                "preview": "",
                "unreadCount": 0,
                "updatedAt": Utc::now().to_rfc3339(),
                "queuePaused": false,
                "queue": [],
                "supportsSendNow": false
            }))
            .unwrap();
            SessionRecord {
                session,
                pane_key: pane_key.to_string(),
                instance_id: instance_id.as_str().into(),
                run_id: run_id.into(),
                native_session_id: "sess-paused".into(),
                transcript_path: String::new(),
                active: true,
                deferred_done_at: None,
                state_known: false,
                process: String::new(),
                hook_at: None,
            }
        };
    let is_paused = |store: &Store, key: &PaneKey| -> Result<bool> {
        store.read(|tx| {
            Ok(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)",
                [key.to_string()],
                |r| r.get(0),
            )?)
        })
    };

    let store = Store::open(":memory:", "edge")?;
    let tree = WorkspaceTreeService::new(store.clone());
    let old_pane =
        tree.create_initial_window("s-1", Some("default"), "w-1", "agent", "p-paused", (80, 24))?;
    tree.mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
        boot_id: "boot-1".into(),
        pane_id: "p-paused".into(),
        instance_id: old_pane.instance_id.clone(),
        child_pid: 2100,
        child_start_time: 10,
        control_gen: 1,
        output_offset: 0,
    })?;

    let sessions = SessionService::new(store.clone());
    sessions.upsert(&make_session(
        "edge:sess-old",
        &old_pane.pane_key,
        &old_pane.instance_id,
        "Claude-2100",
    ))?;

    let svc = DispatchService::new(store.clone());
    svc.pause(&old_pane.pane_key)?;
    assert!(is_paused(&store, &old_pane.pane_key)?);

    let mut req = request("d-paused-60");
    req.target = old_pane.pane_key.clone();
    req.delivery_mode = DispatchDeliveryMode::Queue;
    let old_gate = GateObservation {
        instance_id: old_pane.instance_id.clone(),
        run_id: Some("Claude-2100".into()),
        state: GateState::Running,
        source: "process".into(),
        observed_at: Utc::now(),
    };
    svc.submit(&req, Some(&old_gate))?;
    let context = PromptContext {
        session_id: "edge:sess-old".into(),
        run_id: "Claude-2100".into(),
        item: axon_proto::v1::TimelineItem {
            id: "m-1".into(),
            text: "from the phone".into(),
            ..Default::default()
        },
    };
    let prompt: Prompt =
        serde_json::from_value(json!({"text":"from the phone","deliveryMode":"queue"}))?;
    svc.submit_session_prompt(&old_pane.pane_key, &prompt, &old_gate, Some(&context))?;

    // Persist on boot-1, reboot to boot-2, restore onto the SAME pane_key with a new instance.
    let persist = PersistService::new(store.clone());
    let persisted_row = PersistedAgentRow {
        pane_key: old_pane.pane_key.clone(),
        instance_id: old_pane.instance_id.as_str().into(),
        boot_id: "boot-1".into(),
        session_id: "s-1".into(),
        session_name: "default".into(),
        window_id: "w-1".into(),
        window_name: "agent".into(),
        window_index: 0,
        split_tree_json: r#"{"type":"leaf","paneId":"p-paused"}"#.into(),
        display_name: "agent".into(),
        pinned: false,
        provider: ProviderId::Claude,
        native_session_id: "sess-paused".into(),
        cwd: "/tmp".into(),
        pending_restore: false,
        updated_at: 1,
        restored_at: 0,
        restore_failed: false,
        launch_env: std::collections::BTreeMap::new(),
        launch_args: Vec::new(),
        restore_error: String::new(),
    };
    persist.upsert(&persisted_row)?;
    tree.reconcile_startup_for_boot("boot-2", &[], &[])?;
    persist.reconcile_startup("boot-2", &[], &[], &[])?;
    assert!(is_paused(&store, &old_pane.pane_key)?);

    let new_pane = tree.create_window("s-1", "w-2", "agent", "p-paused")?;
    tree.mark_live(&ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
        boot_id: "boot-2".into(),
        pane_id: "p-paused".into(),
        instance_id: new_pane.instance_id.clone(),
        child_pid: 3100,
        child_start_time: 20,
        control_gen: 1,
        output_offset: 0,
    })?;
    let mut restored_row = persisted_row;
    restored_row.instance_id = new_pane.instance_id.as_str().into();
    restored_row.boot_id = "boot-2".into();
    restored_row.window_id = "w-2".into();
    restored_row.pending_restore = false;
    // Upsert new active session on the restored instance — this deactivates old_rec
    // and calls retire_prompts(tx, &old.pane_key, &old.instance_id).
    let new_session = make_session(
        "edge:sess-new",
        &new_pane.pane_key,
        &new_pane.instance_id,
        "Claude-3100",
    );
    if reports_first {
        sessions.upsert(&new_session)?;
    }
    persist.complete_restore(&old_pane.pane_key, &restored_row)?;
    if !reports_first {
        sessions.upsert(&new_session)?;
    }

    // The phone shows what waits, as part of the session that is there now.
    let shown = sessions.get("edge:sess-new")?.unwrap().session;
    let texts: Vec<_> = shown.queue.iter().map(|q| q.text.as_str()).collect();
    assert_eq!((texts, shown.queue_paused), (vec!["from the phone"], true));
    let waiting = svc.pending(&new_pane.pane_key)?;
    let of = waiting.iter().find_map(|q| q.context.as_ref()).unwrap();
    assert_eq!(
        (&*of.session_id, &*of.run_id),
        ("edge:sess-new", "Claude-3100")
    );

    // Pause state must STILL be preserved and claim() must return None while paused!
    assert!(is_paused(&store, &new_pane.pane_key)?);
    let new_idle_gate = GateObservation {
        instance_id: new_pane.instance_id.clone(),
        run_id: Some("Claude-3100".into()),
        state: GateState::Idle,
        source: "process".into(),
        observed_at: Utc::now(),
    };
    assert!(svc.claim(&new_pane.pane_key, &new_idle_gate)?.is_none());

    // After explicit resume, claim() succeeds.
    svc.resume(&new_pane.pane_key)?;
    assert!(svc.claim(&new_pane.pane_key, &new_idle_gate)?.is_some());
    Ok(())
}

#[test]
fn prune_closed_records_pruned_target_ids_for_receipt_proof() -> Result<()> {
    let store = Store::open(":memory:", "edge")?;
    let svc = DispatchService::new(store.clone());
    // Fresh DB has proven_since == 0 and no pruned hits.
    assert_eq!(
        svc.pruned_receipt_proof(&["d-done".into(), "d-never".into()])?,
        (vec![], 0)
    );

    let g = gate(GateState::Idle);
    let mut req = request("d-done");
    req.target = "edge:p1".parse()?;
    svc.submit(&req, Some(&g))?;
    let c = svc.claim(&req.target, &g)?.unwrap();
    svc.finish(&c, WriteOutcome::Delivered, 10)?;
    svc.close_watch("d-done")?;

    let pruned = svc.prune_closed(&HashMap::new(), &HashSet::new(), 100)?;
    assert_eq!(pruned, vec!["d-done".to_owned()]);

    // After pruning, pruned_receipt_proof reports d-done as pruned, NOT d-never.
    let (hits, _proven_since) = svc.pruned_receipt_proof(&["d-done".into(), "d-never".into()])?;
    assert_eq!(hits, vec!["d-done".to_owned()]);
    Ok(())
}

/// The agent there was asleep, and has got the message in another launch.
#[test]
fn a_remote_agent_that_was_woken_has_got_it() -> Result<()> {
    let svc = DispatchService::new(Store::open(":memory:", "sender")?);
    let mut req = request("d-asleep");
    req.sender_node_id = "sender".into();
    req.sender_pane_key = Some("sender:p-lead".parse()?);
    req.target = "worker:p-one".parse()?;
    let receipt = |status, instance: &str, moves| -> Result<DispatchReceipt> {
        Ok(DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            status,
            target_gate: Some(GateState::Idle),
            target_instance_id: Some(instance.parse()?),
            moves,
        })
    };
    svc.record_remote(&req, &receipt(Status::Queued, "i-1", 0)?, 1)?;
    let delivered = receipt(Status::Delivered, "i-2", 1)?;
    assert!(svc.record_remote(&req, &delivered, 2).is_err());
    // Nobody else may say so, and nothing is kept of what is refused.
    assert!(svc.hear_remote("other", &req, &delivered, 2).is_err());
    let mut wrong = delivered.clone();
    wrong.dispatch_id = "d-other".into();
    assert!(svc.hear_remote("worker", &req, &wrong, 2).is_err());
    let now = svc.receipt("d-asleep")?;
    assert_eq!(now.target_instance_id, Some("i-1".parse()?));
    // It must say that the agent was woken.
    let unproven = receipt(Status::Queued, "i-2", 0)?;
    assert!(svc.hear_remote("worker", &req, &unproven, 2).is_err());
    svc.hear_remote("worker", &req, &receipt(Status::Queued, "i-2", 1)?, 2)?;
    // Answers from before that come late, on another connection.
    for status in [Status::Queued, Status::Delivered] {
        let late = receipt(status, "i-1", 0)?;
        for now in [
            svc.hear_remote("worker", &req, &late, 2)?,
            svc.record_remote(&req, &late, 2)?,
        ] {
            assert_eq!(now.target_instance_id, Some("i-2".parse()?));
            assert_eq!(now.status, Status::Queued);
        }
    }
    svc.hear_remote("worker", &req, &delivered, 2)?;
    let now = svc.receipt("d-asleep")?;
    assert_eq!(now.status, Status::Delivered);
    assert_eq!(now.target_instance_id, Some("i-2".parse()?));
    let late = receipt(Status::Queued, "i-1", 0)?;
    assert_eq!(svc.hear_remote("worker", &req, &late, 3)?, now);
    // Then it is that launch and no other.
    let other = receipt(Status::Delivered, "i-3", 2)?;
    assert!(svc.hear_remote("worker", &req, &other, 3).is_err());
    Ok(())
}
