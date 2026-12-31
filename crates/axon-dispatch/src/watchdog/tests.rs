use axon_proto::v2::{DispatchReceipt, DispatchStatus, GateObservation};
use chrono::Utc;
use tempfile::tempdir;

use super::*;
use crate::dispatch::{DispatchService, WriteOutcome};
use GateState::*;
use PeerReconciliation::*;
use ReplyConfirmation::*;
use TargetState::*;

const START: i64 = 1_800_000_000;

fn gate(id: &str, state: GateState) -> GateObservation {
    GateObservation {
        instance_id: id.parse().unwrap(),
        run_id: Some("run".into()),
        state,
        source: "hook".into(),
        observed_at: Utc::now(),
    }
}

fn request() -> DispatchRequest {
    serde_json::from_value(json!({
        "dispatchId":"d1", "target":"edge:target", "round":2, "channelId":"origin/task",
        "headline":"review", "senderNodeId":"origin", "senderPaneKey":"origin:sender",
        "maxTimeoutSec":600
    }))
    .unwrap()
}

fn deliver(store: &Store, req: &DispatchRequest) -> Result<()> {
    let service = DispatchService::new(store.clone());
    let gate = gate("targetInstance", Idle);
    service.submit(req, Some(&gate))?;
    let claim = service.claim(&req.target, &gate)?.unwrap();
    service.finish(&claim, WriteOutcome::Delivered, START)?;
    Ok(())
}

fn target() -> Result<WatchdogService> {
    let store = Store::open(":memory:", "edge")?;
    deliver(&store, &request())?;
    Ok(WatchdogService::new(store))
}

fn register(store: &Store, req: &DispatchRequest) -> Result<()> {
    DispatchService::new(store.clone()).record_remote(
        req,
        &DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            target_instance_id: Some("targetInstance".parse()?),
            status: DispatchStatus::Delivered,
            target_gate: Some(Idle),
            moves: 0,
        },
        START,
    )?;
    Ok(())
}

fn origin() -> Result<WatchdogService> {
    let store = Store::open(":memory:", "origin")?;
    register(&store, &request())?;
    Ok(WatchdogService::new(store))
}

fn tick(svc: &WatchdogService, t: i64, state: TargetState, activity: bool) -> Result<Vec<Kind>> {
    let alerts = svc.observe_target(
        "d1",
        &TargetObservation {
            instance_id: &"targetInstance".parse()?,
            round: Some(2),
            observed_at: START + t,
            state,
            activity,
            tail_lines: &[],
        },
    )?;
    Ok(alerts.into_iter().map(|alert| alert.kind).collect())
}

#[test]
fn only_delivered_tasks_and_matching_launch_round_are_observed() -> Result<()> {
    let store = Store::open(":memory:", "edge")?;
    let dispatch = DispatchService::new(store.clone());
    let gate = gate("targetInstance", Idle);
    let req = request();
    dispatch.submit(&req, Some(&gate))?;
    let svc = WatchdogService::new(store);
    assert!(matches!(
        tick(&svc, 500, Exited, false),
        Err(Error::NotFound)
    ));
    let claim = dispatch.claim(&req.target, &gate)?.unwrap();
    assert!(matches!(
        tick(&svc, 500, Exited, false),
        Err(Error::NotFound)
    ));
    dispatch.finish(&claim, WriteOutcome::Delivered, START)?;
    for (instance, round) in [("wrong", Some(2)), ("targetInstance", None)] {
        assert!(matches!(
            svc.observe_target(
                "d1",
                &TargetObservation {
                    instance_id: &instance.parse()?,
                    round,
                    observed_at: START + 1,
                    state: Exited,
                    activity: false,
                    tail_lines: &[]
                }
            ),
            Err(Error::Conflict(_))
        ));
    }
    assert!(tick(&svc, -1, Exited, false)?.is_empty());
    assert!(svc.pending()?.is_empty());
    assert_eq!(tick(&svc, 0, Exited, false)?, [Kind::ProcessExited]);
    assert!(tick(&svc, 601, Gate(Running), false)?.is_empty());
    Ok(())
}

#[test]
fn shell_must_persist_and_exit_is_immediate() -> Result<()> {
    let svc = target()?;
    assert!(tick(&svc, 0, Shell, false)?.is_empty());
    assert!(tick(&svc, 4, Gate(Running), true)?.is_empty());
    assert!(tick(&svc, 6, Shell, false)?.is_empty());
    assert!(tick(&svc, 10, Shell, false)?.is_empty());
    assert_eq!(tick(&svc, 11, Shell, false)?, [Kind::BackToShell]);
    assert_eq!(tick(&svc, 12, Exited, false)?, [Kind::ProcessExited]);
    assert!(tick(&svc, 13, Exited, false)?.is_empty());
    Ok(())
}

#[test]
fn idle_needs_running_and_both_round_specific_confirmations() -> Result<()> {
    // NotificationDelivered alone without ReportStored still fires IdleWithoutReport.
    {
        let svc = target()?;
        let instance = "targetInstance".parse()?;
        assert!(tick(&svc, 0, Gate(Idle), false)?.is_empty());
        assert!(tick(&svc, 45, Gate(Idle), false)?.is_empty());
        tick(&svc, 46, Gate(Running), true)?;
        svc.confirm_reply("d1", &instance, Some(2), NotificationDelivered)?;
        assert!(
            svc.confirm_reply("d1", &instance, Some(1), ReportStored)
                .is_err()
        );
        assert!(tick(&svc, 50, Gate(Done), false)?.is_empty());
        assert!(tick(&svc, 79, Gate(Idle), false)?.is_empty());
        assert!(tick(&svc, 60, Gate(Running), true)?.is_empty());
        assert_eq!(
            tick(&svc, 80, Gate(Idle), false)?,
            [Kind::IdleWithoutReport]
        );
    }
    // Once ReportStored is confirmed, IdleWithoutReport must NOT fire even while
    // NotificationDelivered is still queued/pending (P1 #6).
    {
        let svc = target()?;
        let instance = "targetInstance".parse()?;
        tick(&svc, 10, Gate(Running), true)?;
        svc.confirm_reply("d1", &instance, Some(2), ReportStored)?;
        assert!(tick(&svc, 20, Gate(Done), false)?.is_empty());
        assert!(tick(&svc, 80, Gate(Idle), false)?.is_empty());
        // Watch remains open until NotificationDelivered also arrives.
        assert_eq!(svc.active_dispatches()?.len(), 1);
        svc.confirm_reply("d1", &instance, Some(2), NotificationDelivered)?;
        assert!(svc.active_dispatches()?.is_empty());
    }
    let svc = target()?;
    tick(&svc, 1, Gate(Running), true)?;
    tick(&svc, 2, Gate(Done), false)?;
    for confirmation in [NotificationDelivered, ReportStored] {
        svc.confirm_reply("d1", &"targetInstance".parse()?, Some(2), confirmation)?;
    }
    assert!(tick(&svc, 602, Gate(Done), false)?.is_empty());
    assert!(tick(&svc, 700, Exited, false)?.is_empty());
    assert!(svc.pending()?.is_empty());
    Ok(())
}

#[test]
fn output_renews_only_stall_timeout() -> Result<()> {
    let svc = target()?;
    for t in [1, 299, 598, 599] {
        assert!(tick(&svc, t, Gate(Running), true)?.is_empty());
    }
    assert_eq!(tick(&svc, 600, Gate(Running), true)?, [Kind::MaxTimeout]);
    let svc = target()?;
    tick(&svc, 10, Gate(Running), true)?;
    assert!(tick(&svc, 309, Gate(Unknown), false)?.is_empty());
    assert_eq!(tick(&svc, 310, Gate(Unknown), false)?, [Kind::Stalled]);
    Ok(())
}

#[test]
fn waiting_stall_waiting_preserves_timers_and_dedup_across_restart() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("target.db");
    {
        let store = Store::open(&path, "edge")?;
        deliver(&store, &request())?;
        let svc = WatchdogService::new(store);
        assert!(tick(&svc, 5, Gate(Waiting), false)?.is_empty());
        assert!(tick(&svc, 184, Gate(Waiting), false)?.is_empty());
    }
    {
        let svc = WatchdogService::new(Store::open(&path, "edge")?);
        assert_eq!(
            tick(&svc, 185, Gate(Waiting), false)?,
            [Kind::WaitingTimeout]
        );
        // The daemon before may have seen something that it had not written yet.
        assert!(tick(&svc, 328, Gate(Running), false)?.is_empty());
        assert_eq!(tick(&svc, 329, Gate(Running), false)?, [Kind::Stalled]);
        assert!(svc.begin_push("d1", Kind::Stalled)?.is_none());
        assert_eq!(svc.begin_push("d1", Kind::WaitingTimeout)?.unwrap().seq, 1);
    }
    let svc = WatchdogService::new(Store::open(&path, "edge")?);
    assert_eq!(svc.begin_push("d1", Kind::WaitingTimeout)?.unwrap().seq, 1);
    assert_eq!(svc.pending()?[0].attempts, 2);
    svc.mark_acked("d1", Kind::WaitingTimeout, START + 331)?;
    assert_eq!(svc.begin_push("d1", Kind::Stalled)?.unwrap().seq, 2);
    tick(&svc, 340, Gate(Waiting), false)?;
    assert!(tick(&svc, 520, Gate(Waiting), false)?.is_empty());
    assert_eq!(svc.pending()?.len(), 1);
    Ok(())
}

fn health(t: i64, online: bool, boot: &str) -> PeerHealth {
    PeerHealth {
        node_id: "edge".into(),
        online,
        boot_id: boot.into(),
        version: String::new(),
        error: String::new(),
        updated_at: DateTime::from_timestamp(START + t, 0).unwrap(),
        rtt_ms: 0,
    }
}

#[test]
fn disconnected_peer_needs_authoritative_reconciliation() -> Result<()> {
    let svc = origin()?;
    assert!(
        svc.observe_peer("d1", &health(0, true, "bootA"), InstanceLive, START)?
            .is_none()
    );
    assert!(
        svc.observe_peer("d1", &health(1, false, ""), InstanceMissing, START + 1)?
            .is_none()
    );
    assert!(svc.peer_unreachable("d1")?);
    assert!(
        svc.observe_peer("d1", &health(2, true, "bootA"), Pending, START + 2)?
            .is_none()
    );
    assert!(
        svc.observe_peer("d1", &health(3, true, "bootA"), InstanceLive, START + 3)?
            .is_none()
    );
    assert!(!svc.peer_unreachable("d1")?);
    svc.observe_peer("d1", &health(4, false, ""), Pending, START + 4)?;
    assert!(
        svc.observe_peer("d1", &health(2, true, "bootA"), InstanceMissing, START + 2)?
            .is_none()
    );
    assert_eq!(
        svc.observe_peer("d1", &health(5, true, "bootA"), InstanceMissing, START + 5)?
            .unwrap()
            .kind,
        Kind::PeerOffline
    );
    assert!(
        svc.observe_peer("d1", &health(6, true, "bootB"), Pending, START + 6)?
            .is_none()
    );
    assert_eq!(
        svc.observe_peer("d1", &health(7, true, "bootB"), InstanceMissing, START + 7)?
            .unwrap()
            .kind,
        Kind::BootIdChanged
    );
    assert!(!svc.peer_unreachable("d1")?);
    assert_eq!(svc.pending()?.len(), 2);
    Ok(())
}

#[test]
fn push_validates_route_and_persists_per_dispatch_watermark() -> Result<()> {
    let target = target()?;
    tick(&target, 1, Exited, false)?;
    let mut push = target.begin_push("d1", Kind::ProcessExited)?.unwrap();
    push.seq = 10;
    let dir = tempdir()?;
    let path = dir.path().join("sender.db");
    {
        let store = Store::open(&path, "origin")?;
        register(&store, &request())?;
        register(
            &store,
            &DispatchRequest {
                dispatch_id: "d2".into(),
                sender_pane_key: Some("origin:other".parse()?),
                ..request()
            },
        )?;
        let svc = WatchdogService::new(store);
        assert!(svc.receive_push("other", &push).is_err());
        let mut bad = push.clone();
        bad.round = None;
        assert!(svc.receive_push("edge", &bad).is_err());
        bad = push.clone();
        bad.instance_id = "wrong".parse()?;
        assert!(svc.receive_push("edge", &bad).is_err());
        bad = push.clone();
        bad.alert.pane_key = "edge:other".parse()?;
        assert!(svc.receive_push("edge", &bad).is_err());
        assert!(svc.receive_push("edge", &push)?);
    }
    let svc = WatchdogService::new(Store::open(&path, "origin")?);
    assert!(!svc.receive_push("edge", &push)?);
    push.alert.dispatch_id = "d2".into();
    push.seq = 9;
    push.alert.tail_lines = vec!["error TOKEN=fakeSecret".into()];
    assert!(svc.receive_push("edge", &push)?);
    let pending = svc.pending()?;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[1].alert.tail_lines, ["error TOKEN=[redacted]"]);
    Ok(())
}

#[test]
fn inbox_defers_until_safe_and_quarantines_uncertain_write() -> Result<()> {
    let target = target()?;
    tick(&target, 1, Exited, false)?;
    let cause = Kind::ProcessExited;
    let push = target.begin_push("d1", cause)?.unwrap();
    let svc = origin()?;
    svc.receive_push("edge", &push)?;
    target.mark_acked("d1", cause, START + 2)?;
    assert!(target.pending()?.is_empty());
    let idle = gate("senderInstance", Idle);
    let claim = |gate: Option<&GateObservation>| {
        svc.claim_inbox("d1", cause, gate, idle.observed_at.timestamp())
    };
    assert!(claim(Some(&idle))?.is_none());
    svc.watch_sender("d1", &idle.instance_id)?;
    assert!(claim(None)?.is_none());
    for state in [Waiting, Running, Unknown] {
        assert!(claim(Some(&gate("senderInstance", state)))?.is_none());
    }
    assert!(claim(Some(&gate("replacement", Idle)))?.is_none());
    assert!(svc.watch_sender("d1", &"replacement".parse()?).is_err());
    assert!(
        svc.claim_inbox("d1", cause, Some(&idle), idle.observed_at.timestamp() + 60)?
            .is_none()
    );
    assert_eq!(svc.pending()?[0].attempts, 0);
    assert!(svc.mark_acked("d1", cause, START + 2).is_err());
    let one = claim(Some(&idle))?.unwrap();
    assert_eq!(one.pointer, "BLOCKED: [watchdog] processExited dispatch=d1");
    assert!(claim(Some(&idle))?.is_none());
    svc.finish_inbox("d1", cause, one.attempt, WriteOutcome::ZeroWritten)?;
    let two = claim(Some(&idle))?.unwrap();
    assert!(
        svc.finish_inbox("d1", cause, one.attempt, WriteOutcome::Delivered)
            .is_err()
    );
    svc.finish_inbox("d1", cause, two.attempt, WriteOutcome::UnknownPartialWrite)?;
    assert!(svc.pending()?[0].in_flight);
    assert!(claim(Some(&idle))?.is_none());
    svc.finish_inbox("d1", cause, two.attempt, WriteOutcome::Delivered)?;
    assert!(svc.pending()?.is_empty());
    svc.mark_acked("d1", cause, START + 4)?;
    let before = svc.store.cursor()?;
    svc.mark_acked("d1", cause, START + 5)?;
    assert!(!svc.receive_push("edge", &push)?);
    assert_eq!(svc.store.cursor()?, before);
    svc.store.read(|tx| {
        let (status, at, attempts, dispatches): (String, i64, u64, u64) = tx.query_row(
            "SELECT delivery_status,acked_at,attempts,(SELECT count(*) FROM dispatches) FROM watchdog_dedup",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        assert_eq!((status, at, attempts, dispatches), ("acked".to_owned(), START + 4, 2, 1));
        Ok(())
    })
}

#[test]
fn local_alert_tail_is_bounded_redacted_and_absent_from_events() -> Result<()> {
    let store = Store::open(":memory:", "edge")?;
    let req = DispatchRequest {
        sender_node_id: "edge".into(),
        sender_pane_key: Some("edge:sender".parse()?),
        channel_id: Some("edge/task".parse()?),
        ..request()
    };
    deliver(&store, &req)?;
    let svc = WatchdogService::new(store);
    let mut lines = vec!["failed".to_owned(); 21];
    lines[0] = "passed".to_owned();
    lines[20] = format!("error password=secret\x1b[201~\r\n {}", "x ".repeat(5000));
    let alerts = svc.observe_target(
        "d1",
        &TargetObservation {
            instance_id: &"targetInstance".parse()?,
            round: Some(2),
            observed_at: START,
            state: Exited,
            activity: false,
            tail_lines: &lines,
        },
    )?;
    let tail = &alerts[0].tail_lines;
    assert_eq!(tail.len(), 20);
    assert_eq!(tail[0], "failed");
    assert!(tail[19].len() <= 160 && tail[19].starts_with("error password=[redacted]"));
    assert!(!tail[19].contains("secret"));
    assert!(svc.begin_push("d1", Kind::ProcessExited).is_err());
    svc.store.read(|tx| {
        let leaks: i64 = tx.query_row(
            "SELECT count(*) FROM events WHERE payload_json LIKE '%tailLines%'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(leaks, 0);
        Ok(())
    })
}

#[test]
fn queued_sender_binding_and_interrupted_claim_survive_restart() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("inbox.db");
    let sender = gate("senderInstance", Idle);
    let now = sender.observed_at.timestamp();
    let cause = Kind::ProcessExited;
    {
        let store = Store::open(&path, "origin")?;
        let req = request();
        DispatchService::new(store.clone()).record_remote(
            &req,
            &DispatchReceipt {
                dispatch_id: req.dispatch_id.clone(),
                target_instance_id: Some("targetInstance".parse()?),
                status: DispatchStatus::Queued,
                target_gate: Some(Running),
                moves: 0,
            },
            START - 1,
        )?;
        let svc = WatchdogService::new(store);
        svc.watch_sender("d1", &sender.instance_id)?;
        register(&svc.store, &req)?;
        let target = target()?;
        tick(&target, 1, Exited, false)?;
        svc.receive_push("edge", &target.begin_push("d1", cause)?.unwrap())?;
        assert!(svc.claim_inbox("d1", cause, Some(&sender), now)?.is_some());
    }
    let svc = WatchdogService::new(Store::open(path, "origin")?);
    let interrupted = &svc.pending()?[0];
    assert!(interrupted.in_flight);
    assert!(svc.claim_inbox("d1", cause, Some(&sender), now)?.is_none());
    svc.finish_inbox(
        "d1",
        cause,
        interrupted.attempts,
        WriteOutcome::BlockedWaiting,
    )?;
    assert!(svc.claim_inbox("d1", cause, Some(&sender), now)?.is_some());
    Ok(())
}

#[test]
fn queued_push_is_authenticated_and_advances_receipt_atomically() -> Result<()> {
    let target = target()?;
    tick(&target, 1, Exited, false)?;
    let push = target.begin_push("d1", Kind::ProcessExited)?.unwrap();
    let store = Store::open(":memory:", "origin")?;
    let sender = DispatchService::new(store.clone());
    let receipt = DispatchReceipt {
        dispatch_id: "d1".into(),
        status: DispatchStatus::Queued,
        target_instance_id: Some(push.instance_id.clone()),
        target_gate: Some(Running),
        moves: 0,
    };
    sender.record_remote(&request(), &receipt, START)?;
    let svc = WatchdogService::new(store.clone());
    let before = store.cursor()?;
    assert!(svc.receive_push("other", &push).is_err());
    let mut wrong = push.clone();
    wrong.round = None;
    assert!(svc.receive_push("edge", &wrong).is_err());
    wrong = push.clone();
    wrong.instance_id = InstanceId::fresh();
    assert!(svc.receive_push("edge", &wrong).is_err());
    wrong = push.clone();
    wrong.alert.pane_key = "edge:other".parse()?;
    assert!(svc.receive_push("edge", &wrong).is_err());
    assert_eq!(sender.receipt("d1")?, receipt);
    assert_eq!(store.cursor()?, before);

    store.write(|tx| Ok(tx.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON watchdog_dedup BEGIN SELECT RAISE(ABORT,'injected'); END;")?))?;
    assert!(svc.receive_push("edge", &push).is_err());
    assert_eq!(sender.receipt("d1")?, receipt);
    assert_eq!(store.cursor()?, before);
    assert!(svc.alerts("d1")?.is_empty());
    store.write(|tx| Ok(tx.execute_batch("DROP TRIGGER fail")?))?;
    assert!(svc.receive_push("edge", &push)?);
    assert_eq!(sender.receipt("d1")?.status, DispatchStatus::Delivered);
    assert_eq!(sender.delivered()?.len(), 1);
    assert!(svc.active_dispatches()?.is_empty());
    assert!(store.read(|tx| Ok(tx.query_row(
        "SELECT delivered_at IS NOT NULL AND last_activity_at=delivered_at FROM dispatches WHERE dispatch_id='d1'",
        [],
        |r| r.get::<_, bool>(0)
    )?))?);
    assert!(!svc.receive_push("edge", &push)?);
    assert_eq!(svc.alerts("d1")?, [push.alert]);
    Ok(())
}

#[test]
fn unacked_push_does_not_block_another_dispatch_and_abandonment_is_terminal() -> Result<()> {
    let target = target()?;
    let req = DispatchRequest {
        dispatch_id: "d2".into(),
        sender_pane_key: Some("origin:other".parse()?),
        ..request()
    };
    deliver(&target.store, &req)?;
    tick(&target, 300, Gate(Running), false)?;
    tick(&target, 310, Exited, false)?;
    let first = target.begin_push("d1", Kind::Stalled)?.unwrap();
    assert!(target.begin_push("d1", Kind::ProcessExited)?.is_none());
    target.observe_target(
        "d2",
        &TargetObservation {
            instance_id: &first.instance_id,
            round: req.round,
            observed_at: START + 320,
            state: Exited,
            activity: false,
            tail_lines: &[],
        },
    )?;
    let later = target.begin_push("d2", Kind::ProcessExited)?.unwrap();
    assert!(later.seq > first.seq);
    let sender = origin()?;
    register(&sender.store, &req)?;
    assert!(sender.receive_push("edge", &later)?);
    assert!(sender.receive_push("edge", &first)?);
    let mut stale = first.clone();
    stale.alert.kind = Kind::WaitingTimeout;
    assert!(!sender.receive_push("edge", &stale)?);
    assert_eq!(sender.alerts("d1")?, [first.alert]);
    target.mark_push_failed("d1", Kind::Stalled)?;
    let cursor = target.store.cursor()?;
    target.mark_push_failed("d1", Kind::Stalled)?;
    assert_eq!(target.store.cursor()?, cursor);
    assert!(target.mark_acked("d1", Kind::Stalled, START + 330).is_err());
    assert!(target.begin_push("d1", Kind::Stalled)?.is_none());
    assert!(target.begin_push("d1", Kind::ProcessExited)?.is_some());
    assert_eq!(target.alerts("d1")?.len(), 2);
    Ok(())
}

#[test]
fn active_dispatches_omit_only_closed_supervision() -> Result<()> {
    let svc = target()?;
    let req = DispatchRequest {
        dispatch_id: "d2".into(),
        ..request()
    };
    deliver(&svc.store, &req)?;
    let instance = "targetInstance".parse()?;
    svc.confirm_reply("d2", &instance, Some(2), ReportStored)?;
    assert_eq!(svc.active_dispatches()?.len(), 2);
    tick(&svc, 1, Exited, false)?;
    assert_eq!(svc.active_dispatches()?, [(req, instance.clone())]);
    svc.confirm_reply("d2", &instance, Some(2), NotificationDelivered)?;
    assert!(svc.active_dispatches()?.is_empty());
    assert_eq!(svc.pending()?.len(), 1);
    Ok(())
}

#[test]
fn local_observation_clock_controls_peer_reconciliation() -> Result<()> {
    let sender = origin()?;
    sender.observe_peer("d1", &health(-3600, true, "a"), InstanceLive, START)?;
    sender.observe_peer("d1", &health(3600, false, ""), Pending, START + 1)?;
    let alert = sender
        .observe_peer("d1", &health(-7200, true, "b"), InstanceMissing, START + 2)?
        .unwrap();
    assert_eq!(alert.kind, Kind::BootIdChanged);
    assert_eq!(alert.timestamp.timestamp(), START + 2);
    Ok(())
}

#[test]
fn remote_receipts_can_recover_after_an_offline_or_uncertain_send() -> Result<()> {
    for old in [DispatchStatus::PeerOffline, DispatchStatus::Unknown] {
        for next in [DispatchStatus::Queued, DispatchStatus::Delivered] {
            let store = Store::open(":memory:", "origin")?;
            let sender = DispatchService::new(store.clone());
            let instance: InstanceId = "targetInstance".parse()?;
            let mut receipt = DispatchReceipt {
                dispatch_id: "d1".into(),
                status: old,
                target_gate: None,
                target_instance_id: (old == DispatchStatus::Unknown).then_some(instance.clone()),
                moves: 0,
            };
            sender.record_remote(&request(), &receipt, START)?;
            receipt.status = next;
            receipt.target_instance_id = Some(instance.clone());
            let changed = DispatchRequest {
                headline: "changed".into(),
                ..request()
            };
            assert!(sender.record_remote(&changed, &receipt, START + 1).is_err());
            assert_eq!(
                sender.record_remote(&request(), &receipt, START + 1)?,
                receipt
            );
            let wrong = DispatchReceipt {
                target_instance_id: Some(InstanceId::fresh()),
                status: DispatchStatus::Delivered,
                ..receipt.clone()
            };
            assert!(sender.record_remote(&request(), &wrong, START + 2).is_err());
            register(&store, &request())?;
            assert_eq!(
                WatchdogService::new(store).active_dispatches()?,
                [(request(), instance)]
            );
        }
    }
    Ok(())
}

#[test]
fn ordinary_writes_and_watchdog_share_the_partial_write_fence() -> Result<()> {
    let source = target()?;
    tick(&source, 2, Exited, false)?;
    let kind = Kind::ProcessExited;
    let sender = origin()?;
    let dispatch = DispatchService::new(sender.store.clone());
    let idle = gate("senderInstance", Idle);
    let pane = "origin:sender".parse()?;
    let now = idle.observed_at.timestamp();
    let prompt = crate::dispatch::Prompt {
        text: "hello".into(),
        delivery_mode: Default::default(),
    };
    sender.watch_sender("d1", &idle.instance_id)?;
    sender.receive_push("edge", &source.begin_push("d1", kind)?.unwrap())?;
    let claim = || sender.claim_inbox("d1", kind, Some(&idle), now);
    dispatch.submit_prompt(&pane, &prompt, &idle)?;
    let first = dispatch.claim(&pane, &idle)?.unwrap();
    assert!(claim()?.is_none());
    dispatch.finish(&first, WriteOutcome::UnknownPartialWrite, now)?;
    assert!(claim()?.is_none());
    dispatch.reconcile_unknown(&first, WriteOutcome::Delivered, now)?;
    let alert = claim()?.unwrap();
    sender.finish_inbox("d1", kind, alert.attempt, WriteOutcome::UnknownPartialWrite)?;
    dispatch.submit_prompt(&pane, &prompt, &idle)?;
    assert!(dispatch.claim(&pane, &idle)?.is_none());
    sender.finish_inbox("d1", kind, alert.attempt, WriteOutcome::Delivered)?;
    assert!(dispatch.claim(&pane, &idle)?.is_some());
    Ok(())
}

#[test]
fn watchdog_state_event_emits_only_when_external_fields_change() -> Result<()> {
    let watchdog_events = |store: &Store, after: i64| -> Result<Vec<serde_json::Value>> {
        Ok(store
            .events_after(after, 100)?
            .events
            .into_iter()
            .filter(|e| e.event_type == "watchdog.state")
            .map(|e| e.payload)
            .collect())
    };
    let state_json = |store: &Store, id: &str| -> Result<String> {
        store.read(|tx| {
            Ok(tx.query_row(
                "SELECT state_json FROM watchdog_state WHERE dispatch_id=?",
                [id],
                |r| r.get(0),
            )?)
        })
    };

    // 1. Target observations persist state_json changes without emitting watchdog.state.
    let svc = target()?;
    let after_deliver = svc.store.cursor()?.seq;
    assert!(tick(&svc, 1, Gate(Running), true)?.is_empty());
    let first_json = state_json(&svc.store, "d1")?;
    assert!(tick(&svc, 2, Gate(Idle), false)?.is_empty());
    assert!(tick(&svc, 3, Gate(Waiting), false)?.is_empty());
    assert!(tick(&svc, 4, Shell, false)?.is_empty());
    let later_json = state_json(&svc.store, "d1")?;
    assert_ne!(first_json, later_json);
    assert!(watchdog_events(&svc.store, after_deliver)?.is_empty());

    // 2. Exited closes watch_closed and emits dispatch.status + watchdog.alert, but 0 watchdog.state.
    let before_exit = svc.store.cursor()?.seq;
    assert_eq!(tick(&svc, 5, Exited, false)?, [Kind::ProcessExited]);
    assert!(svc.active_dispatches()?.is_empty());
    let exit_events = svc.store.events_after(before_exit, 20)?.events;
    assert!(
        exit_events
            .iter()
            .any(|e| e.event_type == "dispatch.status")
    );
    assert!(exit_events.iter().any(|e| e.event_type == "watchdog.alert"));
    assert!(
        exit_events.iter().all(|e| e.event_type != "watchdog.state"),
        "expected no watchdog.state on exit when external fields did not change"
    );

    // 3. Peer reachability flips emit watchdog.state only on transition.
    let sender = origin()?;
    let after_reg = sender.store.cursor()?.seq;
    let offline = PeerHealth {
        node_id: "edge".into(),
        online: false,
        rtt_ms: 0,
        boot_id: String::new(),
        version: String::new(),
        updated_at: Utc::now(),
        error: "down".into(),
    };
    let online = PeerHealth {
        online: true,
        boot_id: "boot-1".into(),
        error: String::new(),
        ..offline.clone()
    };
    assert!(
        sender
            .observe_peer("d1", &offline, Pending, START + 1)?
            .is_none()
    );
    assert!(
        sender
            .observe_peer("d1", &offline, Pending, START + 2)?
            .is_none()
    );
    assert_eq!(
        watchdog_events(&sender.store, after_reg)?,
        vec![json!({
            "dispatchId": "d1",
            "peerUnreachable": true,
            "reportStored": false,
            "notificationDelivered": false
        })]
    );
    let after_down = sender.store.cursor()?.seq;
    assert!(
        sender
            .observe_peer("d1", &online, InstanceLive, START + 3)?
            .is_none()
    );
    assert!(
        sender
            .observe_peer("d1", &online, InstanceLive, START + 4)?
            .is_none()
    );
    assert_eq!(
        watchdog_events(&sender.store, after_down)?,
        vec![json!({
            "dispatchId": "d1",
            "peerUnreachable": false,
            "reportStored": false,
            "notificationDelivered": false
        })]
    );

    // 4. Reply confirmations emit once each and still close watch + emit dispatch.status.
    let before_reply = sender.store.cursor()?.seq;
    let inst: InstanceId = "targetInstance".parse()?;
    sender.confirm_reply("d1", &inst, Some(2), ReportStored)?;
    sender.confirm_reply("d1", &inst, Some(2), ReportStored)?;
    sender.confirm_reply("d1", &inst, Some(2), NotificationDelivered)?;
    sender.confirm_reply("d1", &inst, Some(2), NotificationDelivered)?;
    assert_eq!(
        watchdog_events(&sender.store, before_reply)?,
        vec![
            json!({
                "dispatchId": "d1",
                "peerUnreachable": false,
                "reportStored": true,
                "notificationDelivered": false
            }),
            json!({
                "dispatchId": "d1",
                "peerUnreachable": false,
                "reportStored": true,
                "notificationDelivered": true
            }),
        ]
    );
    assert!(sender.active_dispatches()?.is_empty());
    let reply_events = sender.store.events_after(before_reply, 20)?.events;
    assert!(
        reply_events
            .iter()
            .any(|e| e.event_type == "dispatch.status" && e.payload["watchClosed"] == true)
    );
    Ok(())
}

#[test]
fn resolve_in_flight_and_startup_recovery_unblock_sender_pane() -> Result<()> {
    let store = Store::open(":memory:", "origin")?;
    let tree = crate::WorkspaceTreeService::new(store.clone());
    tree.create_session("s", "Main")?;
    let sender_pane = tree.create_window("s", "w", "Sender", "sender")?;
    let sender_hello = axon_proto::v2::ShimHandshake {
        min_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
        max_protocol_version: axon_proto::v2::SHIM_PROTOCOL_VERSION,
        boot_id: "boot-1".into(),
        pane_id: "sender".into(),
        instance_id: sender_pane.instance_id.clone(),
        child_pid: 200,
        child_start_time: 10,
        output_offset: 0,
        control_gen: 1,
    };
    tree.mark_live(&sender_hello)?;

    let sender_gate = gate(sender_pane.instance_id.as_str(), Idle);
    let now = sender_gate.observed_at.timestamp();
    let req = request();
    let dispatch = DispatchService::new(store.clone());
    dispatch.record_remote(
        &req,
        &DispatchReceipt {
            dispatch_id: req.dispatch_id.clone(),
            target_instance_id: Some("targetInstance".parse()?),
            status: DispatchStatus::Queued,
            target_gate: Some(Running),
            moves: 0,
        },
        START - 1,
    )?;
    let svc = WatchdogService::new(store.clone());
    svc.watch_sender("d1", &sender_pane.instance_id)?;
    let target = target()?;
    tick(&target, 1, Exited, false)?;
    let push = target.begin_push("d1", Kind::ProcessExited)?.unwrap();
    svc.receive_push("edge", &push)?;
    assert!(
        svc.claim_inbox("d1", Kind::ProcessExited, Some(&sender_gate), now)?
            .is_some()
    );

    // Startup recovery leaves live-sender in_flight quarantined (never auto-retried).
    let rep = tree.reconcile_startup_for_boot("boot-1", &[sender_hello], &[])?;
    assert_eq!(rep.recovered_in_flight, 1);
    assert_eq!(svc.quarantined_for_pane(&sender_pane.pane_key)?.len(), 1);

    // Enqueue a prompt on sender pane — blocked while alert is in_flight.
    dispatch.submit_prompt(
        &sender_pane.pane_key,
        &crate::dispatch::Prompt {
            text: "follow up".into(),
            delivery_mode: axon_proto::v1::PromptDeliveryMode::Queue,
        },
        &sender_gate,
    )?;
    assert!(
        dispatch
            .claim(&sender_pane.pane_key, &sender_gate)?
            .is_none()
    );

    // Resolving as discarded clears in_flight and unblocks the sender pane.
    svc.resolve_in_flight("d1", Kind::ProcessExited, false, now + 1)?;
    assert!(svc.quarantined_for_pane(&sender_pane.pane_key)?.is_empty());
    assert!(
        dispatch
            .claim(&sender_pane.pane_key, &sender_gate)?
            .is_some()
    );
    Ok(())
}

#[test]
fn process_exited_suppressed_while_reply_outbox_has_pending_reply() -> Result<()> {
    let store = Store::open(":memory:", "edge")?;
    let req = request();
    deliver(&store, &req)?;
    let outbox = crate::OutboxService::new(store.clone());
    let channel: axon_proto::address::ChannelId = "origin/task".parse()?;
    let report: axon_proto::v2::ChannelAppendRequest = serde_json::from_value(json!({
        "dispatchId": "d1",
        "round": 2,
        "sectionId": "s1",
        "kind": "report",
        "heading": "## Report",
        "body": "done",
        "statusLine": "DONE: ok"
    }))?;
    outbox.enqueue(&channel, &report, req.sender_pane_key.as_ref(), START)?;

    let svc = WatchdogService::new(store.clone());
    // While reply_outbox holds a pending_owner reply for d1, exiting must NOT emit ProcessExited.
    assert!(tick(&svc, 5, Exited, false)?.is_empty());
    assert!(svc.pending()?.is_empty());

    // Once the outbox entry permanently fails, the next Exited observation emits ProcessExited.
    let due = outbox.due(START + 10, 10)?;
    assert_eq!(due.len(), 1);
    outbox.mark_failed(&due[0], START + 10, "rejected")?;
    assert_eq!(tick(&svc, 11, Exited, false)?, [Kind::ProcessExited]);
    Ok(())
}

#[test]
fn report_stored_suppresses_stalled_and_all_progress_alerts() -> Result<()> {
    let svc = target()?;
    // Agent ran, then stored its report while notification delivery is still pending.
    assert!(tick(&svc, 1, Gate(Running), true)?.is_empty());
    svc.confirm_reply(
        "d1",
        &"targetInstance".parse()?,
        Some(2),
        ReplyConfirmation::ReportStored,
    )?;

    // Even well past stall_timeout_sec (300), idle_grace_sec (30), WAITING_TIMEOUT_SEC (180),
    // SHELL_CONFIRM_SEC (5), and max_timeout_sec (600), NO progress/stall alerts may fire.
    for (offset, state) in [
        (400, Gate(Idle)),
        (500, Gate(Done)),
        (700, Gate(Running)),
        (800, Gate(Waiting)),
        (900, Shell),
    ] {
        let alerts = tick(&svc, offset, state, false)?;
        assert!(
            alerts.is_empty(),
            "expected no alerts after report_stored at +{offset}s ({state:?}), got {alerts:?}"
        );
    }
    assert!(svc.pending()?.is_empty());
    Ok(())
}

#[test]
fn a_stored_report_settles_alerts_that_were_not_sent() -> Result<()> {
    let target = target()?;
    tick(&target, 1, Gate(Running), true)?;
    tick(&target, 2, Gate(Idle), false)?;
    assert_eq!(
        tick(&target, 40, Gate(Idle), false)?,
        [Kind::IdleWithoutReport]
    );
    let push = target.begin_push("d1", Kind::IdleWithoutReport)?.unwrap();
    let instance = "targetInstance".parse()?;

    // The alert waits, and then the report arrives.
    let svc = origin()?;
    assert!(svc.receive_push("edge", &push)?);
    assert_eq!(svc.pending()?.len(), 1);
    svc.confirm_reply("d1", &instance, Some(2), ReportStored)?;
    assert!(svc.pending()?.is_empty());

    // The report arrives first.
    let svc = origin()?;
    svc.confirm_reply("d1", &instance, Some(2), ReportStored)?;
    assert!(!svc.receive_push("edge", &push)?);
    assert!(svc.pending()?.is_empty());

    // The end of the process is still worth a message.
    let mut exited = push.clone();
    exited.alert.kind = Kind::ProcessExited;
    exited.seq += 1;
    assert!(svc.receive_push("edge", &exited)?);
    Ok(())
}

#[test]
fn an_alert_reaches_a_busy_sender_only_if_it_takes_input() -> Result<()> {
    let target = target()?;
    tick(&target, 1, Exited, false)?;
    let push = target.begin_push("d1", Kind::ProcessExited)?.unwrap();
    let svc = origin()?;
    svc.watch_sender("d1", &"sender".parse()?)?;
    assert!(svc.receive_push("edge", &push)?);
    let claim = |state, takes_input| {
        let gate = gate("sender", state);
        let now = Utc::now().timestamp();
        svc.claim_inbox_if("d1", Kind::ProcessExited, Some(&gate), now, takes_input)
    };
    assert!(claim(Running, false)?.is_none());
    assert!(claim(Waiting, true)?.is_none());
    assert!(claim(Unknown, true)?.is_none());
    assert!(claim(Running, true)?.is_some());
    Ok(())
}

/// What was found some time ago can go on without a new look, but it never
/// alerts anybody by itself.
#[test]
fn an_assumption_never_becomes_an_alert() -> Result<()> {
    let assume = |svc: &WatchdogService, t: i64, state: TargetState| {
        svc.assume_target(
            "d1",
            &TargetObservation {
                instance_id: &"targetInstance".parse()?,
                round: Some(2),
                observed_at: START + t,
                state,
                activity: false,
                tail_lines: &[],
            },
        )
    };
    let stall = request().stall_timeout_sec as i64;
    for (state, limit, kind) in [
        (Gate(Idle), 30, Kind::IdleWithoutReport),
        (Gate(Waiting), 180, Kind::WaitingTimeout),
        (Gate(Unknown), stall, Kind::Stalled),
    ] {
        let svc = target()?;
        tick(&svc, 0, Gate(Running), true)?;
        assert!(assume(&svc, 0, state)?);
        assert!(assume(&svc, limit - 1, state)?);
        assert!(!assume(&svc, limit, state)?);
        assert!(svc.alerts("d1")?.is_empty());
        // Another look may find something else, or the same.
        assert!(tick(&svc, limit, state, false)?.contains(&kind));
        assert!(assume(&svc, limit + 1, state)?);
    }

    // A shell that is not confirmed yet needs a look each time.
    let svc = target()?;
    tick(&svc, 0, Gate(Running), true)?;
    tick(&svc, 1, Shell, false)?;
    for t in [1, 2, 5, 6] {
        assert!(!assume(&svc, t, Shell)?);
    }
    assert!(tick(&svc, 5, Gate(Running), false)?.is_empty());
    assert!(tick(&svc, 6, Shell, false)?.is_empty());
    assert!(!assume(&svc, 11, Shell)?);
    assert_eq!(tick(&svc, 11, Shell, false)?, [Kind::BackToShell]);
    assert!(assume(&svc, 12, Shell)?);
    assert_eq!(svc.alerts("d1")?.len(), 1);
    Ok(())
}

#[test]
fn an_observation_without_news_writes_nothing_and_still_counts() -> Result<()> {
    let svc = target()?;
    let saved = || -> Result<Option<i64>> {
        svc.store
            .read(|tx| Ok(Task::load(tx, "d1")?.state.last_observed))
    };
    tick(&svc, 1, Gate(Running), true)?;
    tick(&svc, 2, Gate(Idle), false)?;
    for t in [3, 20, 31] {
        assert!(tick(&svc, t, Gate(Idle), false)?.is_empty());
    }
    assert_eq!(saved()?, Some(START + 2));
    // It is older than one that was not written down.
    assert!(tick(&svc, 25, Gate(Running), true)?.is_empty());
    assert_eq!(saved()?, Some(START + 2));
    // The idle time goes on from its beginning.
    assert_eq!(
        tick(&svc, 32, Gate(Idle), false)?,
        [Kind::IdleWithoutReport]
    );
    // An alert that is there already is no news either.
    assert!(tick(&svc, 40, Gate(Idle), false)?.is_empty());
    assert_eq!(saved()?, Some(START + 32));
    assert_eq!(svc.pending()?.len(), 1);
    // What matters is written at once.
    tick(&svc, 41, Gate(Running), false)?;
    assert_eq!(saved()?, Some(START + 41));
    tick(&svc, 42, Gate(Running), true)?;
    assert_eq!(saved()?, Some(START + 42));
    // The times of tasks that are over are forgotten.
    tick(&svc, 43, Gate(Running), false)?;
    assert_eq!(svc.last_looks()?.len(), 1);
    tick(&svc, 44, Exited, false)?;
    assert!(svc.active_dispatches()?.is_empty());
    assert!(svc.last_looks()?.is_empty());
    Ok(())
}

#[test]
fn activity_is_seldom_written_and_a_restart_neither_hurries_nor_loses_an_alert() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("target.db");
    let open = || -> Result<_> { Ok(WatchdogService::new(Store::open(&path, "edge")?)) };
    let saved = |svc: &WatchdogService| -> Result<i64> {
        let task = svc.store.read(|tx| Task::load(tx, "d1"))?;
        Ok(task.last_activity - START)
    };
    let svc = open()?;
    let endless = DispatchRequest {
        max_timeout_sec: None,
        ..request()
    };
    deliver(&svc.store, &endless)?;
    let mut writes = 0;
    for t in 0..=89 {
        let before = saved(&svc)?;
        assert!(tick(&svc, t, Gate(Running), true)?.is_empty());
        writes += usize::from(saved(&svc)? != before);
        assert!(t - saved(&svc)? < 30);
    }
    assert_eq!(writes, 2, "a tenth of the time that it may be silent");
    assert_eq!(saved(&svc)?, 60);
    let task = svc.store.read(|tx| Task::load(tx, "d1"))?;
    assert_eq!(task.state.last_observed, Some(START + 60));

    // It is silent since 89. Neither restart makes that look longer, and they
    // do not put the alert off again and again.
    drop(svc);
    let svc = open()?;
    for t in [90, 200] {
        assert!(tick(&svc, t, Gate(Running), false)?.is_empty());
    }
    assert_eq!(saved(&svc)?, 60);
    drop(svc);
    let svc = open()?;
    for t in [360, 388] {
        assert!(tick(&svc, t, Gate(Running), false)?.is_empty(), "{t}");
    }
    assert_eq!(tick(&svc, 389, Gate(Running), false)?, [Kind::Stalled]);

    // Without a restart it is exact, also after a time that was not written.
    let svc = target()?;
    tick(&svc, 0, Gate(Running), true)?;
    tick(&svc, 20, Gate(Running), true)?;
    assert!(tick(&svc, 319, Gate(Running), false)?.is_empty());
    assert_eq!(tick(&svc, 320, Gate(Running), false)?, [Kind::Stalled]);
    Ok(())
}

#[test]
fn the_saved_time_is_at_most_a_minute_old() -> Result<()> {
    for (stall_timeout_sec, limit) in [(5, 1), (300, 30), (1200, 60)] {
        let store = Store::open(":memory:", "edge")?;
        let req = DispatchRequest {
            stall_timeout_sec,
            ..request()
        };
        deliver(&store, &req)?;
        let task = store.read(|tx| Task::load(tx, "d1"))?;
        assert_eq!(task.unsaved_limit(), limit);
    }
    Ok(())
}

#[test]
fn what_could_not_be_written_was_not_seen() -> Result<()> {
    let svc = target()?;
    let sql = |sql: &str| svc.store.write(|tx| Ok(tx.execute_batch(sql)?));
    let looked = || -> Result<_> {
        let look = svc.last_looks()?.get("d1").copied();
        Ok(look.map(|look| (look.at - START, look.last_activity - START)))
    };
    tick(&svc, 580, Gate(Running), true)?;
    tick(&svc, 590, Gate(Running), true)?;
    assert_eq!(looked()?, Some((590, 590)));
    sql("CREATE TRIGGER refuse BEFORE INSERT ON watchdog_dedup
         BEGIN SELECT RAISE(ABORT, 'refused'); END")?;
    assert!(tick(&svc, 600, Gate(Running), true).is_err());
    assert_eq!(looked()?, Some((590, 590)));
    sql("DROP TRIGGER refuse")?;
    assert_eq!(tick(&svc, 600, Gate(Running), true)?, [Kind::MaxTimeout]);
    assert_eq!(looked()?, Some((600, 600)));
    Ok(())
}

/// Two more tasks for the same agent: one in the same channel, one in another.
fn three_tasks(
    store: Store,
    deliver: fn(&Store, &DispatchRequest) -> Result<()>,
) -> Result<WatchdogService> {
    for (id, channel) in [
        ("d1", "origin/task"),
        ("d2", "origin/task"),
        ("d3", "origin/other"),
    ] {
        let req = DispatchRequest {
            dispatch_id: id.into(),
            channel_id: Some(channel.parse()?),
            max_timeout_sec: None,
            ..request()
        };
        deliver(&store, &req)?;
    }
    Ok(WatchdogService::new(store))
}

fn observe(svc: &WatchdogService, id: &str, t: i64, state: TargetState) -> Result<Vec<Kind>> {
    let seen = TargetObservation {
        instance_id: &"targetInstance".parse()?,
        round: Some(2),
        observed_at: START + t,
        state,
        activity: false,
        tail_lines: &[],
    };
    let alerts = svc.observe_target(id, &seen)?;
    Ok(alerts.into_iter().map(|alert| alert.kind).collect())
}

#[test]
fn an_agent_that_waits_for_its_own_command_is_not_reported() -> Result<()> {
    let svc = target()?;
    tick(&svc, 1, Gate(Running), true)?;
    tick(&svc, 2, Gate(Idle), false)?;
    // For longer than the idle time (30) and the stall time (300).
    for t in [20, 40, 310, 590] {
        assert!(tick(&svc, t, Background, false)?.is_empty(), "{t}");
    }
    // Both times begin again when the command has ended.
    assert!(tick(&svc, 591, Gate(Running), false)?.is_empty());
    assert!(tick(&svc, 592, Gate(Idle), false)?.is_empty());
    // The deadline of the task still holds.
    assert_eq!(tick(&svc, 600, Background, false)?, [Kind::MaxTimeout]);
    assert!(tick(&svc, 601, Gate(Idle), false)?.is_empty());
    assert_eq!(
        tick(&svc, 631, Gate(Idle), false)?,
        [Kind::IdleWithoutReport]
    );
    Ok(())
}

/// It can be a server that nobody ends, or a command whose end was missed.
#[test]
fn a_command_that_never_ends_hides_an_agent_only_for_some_time() -> Result<()> {
    let store = Store::open(":memory:", "edge")?;
    let mut req = request();
    req.max_timeout_sec = None;
    deliver(&store, &req)?;
    let svc = WatchdogService::new(store);
    tick(&svc, 1, Gate(Running), true)?;
    assert!(tick(&svc, 10, Background, false)?.is_empty());
    assert!(tick(&svc, 3600, Background, false)?.is_empty());
    assert_eq!(tick(&svc, 3610, Background, false)?, [Kind::Stalled]);
    assert!(tick(&svc, 9000, Background, false)?.is_empty(), "told once");
    // It still has to report when that has ended.
    assert!(tick(&svc, 9001, Gate(Idle), false)?.is_empty());
    assert_eq!(
        tick(&svc, 9031, Gate(Idle), false)?,
        [Kind::IdleWithoutReport]
    );
    Ok(())
}

#[test]
fn a_reported_task_does_not_hide_the_earlier_ones() -> Result<()> {
    let svc = three_tasks(Store::open(":memory:", "edge")?, deliver)?;
    for id in ["d1", "d2", "d3"] {
        assert!(observe(&svc, id, 1, Gate(Running))?.is_empty());
    }
    // The sender has not been told yet, and cannot be reached.
    svc.confirm_reply("d3", &"targetInstance".parse()?, Some(2), ReportStored)?;
    for (t, state, expected) in [
        (310, Gate(Running), Kind::Stalled),
        (500, Gate(Waiting), Kind::WaitingTimeout),
        (700, Gate(Idle), Kind::IdleWithoutReport),
        (900, Shell, Kind::BackToShell),
    ] {
        let mut told = Vec::new();
        for id in ["d1", "d2", "d3"] {
            for t in [t, t + 185] {
                told.extend(observe(&svc, id, t, state)?.into_iter().map(|k| (id, k)));
            }
        }
        assert_eq!(told, [("d2", expected)]);
    }
    Ok(())
}

#[test]
fn several_open_tasks_of_an_agent_are_one_alert() -> Result<()> {
    let svc = three_tasks(Store::open(":memory:", "edge")?, deliver)?;
    let all = |t, state| -> Result<Vec<Vec<Kind>>> {
        ["d1", "d2", "d3"]
            .map(|id| observe(&svc, id, t, state))
            .into_iter()
            .collect()
    };
    all(1, Gate(Running))?;
    assert_eq!(
        all(301, Gate(Running))?,
        [vec![], vec![], vec![Kind::Stalled]]
    );
    assert!(all(302, Gate(Running))?.concat().is_empty());
    // The earlier ones are watched again when that has got its report.
    let instance = "targetInstance".parse()?;
    for what in [ReportStored, NotificationDelivered] {
        svc.confirm_reply("d3", &instance, Some(2), what)?;
    }
    assert_eq!(observe(&svc, "d1", 303, Gate(Running))?, []);
    assert_eq!(observe(&svc, "d2", 303, Gate(Running))?, [Kind::Stalled]);

    // An end closes each task. A sender on another machine is told by the push.
    let ends = all(304, Exited)?;
    assert_eq!(
        ends,
        [vec![Kind::ProcessExited], vec![Kind::ProcessExited], vec![]]
    );
    assert!(svc.active_dispatches()?.is_empty());
    let sender = three_tasks(Store::open(":memory:", "origin")?, register)?;
    for (seq, id) in ["d1", "d2", "d3"].into_iter().enumerate() {
        let push = WatchdogPushEvent {
            alert: WatchdogAlert {
                dispatch_id: id.into(),
                pane_key: "edge:target".parse()?,
                kind: Kind::ProcessExited,
                tail_lines: vec![],
                timestamp: Utc::now(),
            },
            instance_id: instance.clone(),
            round: Some(2),
            seq: seq as u64 + 1,
        };
        assert_eq!(sender.receive_push("edge", &push)?, id == "d1");
    }
    assert!(sender.active_dispatches()?.is_empty());
    assert_eq!(sender.pending()?.len(), 1);
    Ok(())
}

#[test]
fn a_report_closes_the_earlier_tasks_of_its_channel() -> Result<()> {
    let instance = "targetInstance".parse()?;
    let open = |svc: &WatchdogService| -> Result<Vec<String>> {
        let tasks = svc.active_dispatches()?;
        Ok(tasks
            .into_iter()
            .map(|(task, _)| task.dispatch_id)
            .collect())
    };
    for (owner, deliver) in [("edge", deliver as fn(&_, &_) -> _), ("origin", register)] {
        for (reported, left) in [("d2", vec!["d3"]), ("d1", vec!["d2", "d3"])] {
            let svc = three_tasks(Store::open(":memory:", owner)?, deliver)?;
            svc.confirm_reply(reported, &instance, Some(2), ReportStored)?;
            assert_eq!(open(&svc)?.len(), 3);
            svc.confirm_reply(reported, &instance, Some(2), NotificationDelivered)?;
            assert_eq!(open(&svc)?, left, "{owner} {reported}");
        }
    }
    Ok(())
}

#[test]
fn a_start_closes_what_was_answered_before_there_was_that_rule() -> Result<()> {
    let instance = "targetInstance".parse()?;
    for (owner, deliver) in [("edge", deliver as fn(&_, &_) -> _), ("origin", register)] {
        let told = [ReportStored, NotificationDelivered];
        for (reported, told, sender, left) in [
            ("d2", &told[..], "origin:sender", vec!["d3"]),
            ("d1", &told[..], "origin:sender", vec!["d2", "d3"]),
            // Its sender has not heard of the report.
            ("d2", &told[..1], "origin:sender", vec!["d1", "d3"]),
            ("d2", &told[..], "origin:another", vec!["d1", "d3"]),
        ] {
            let svc = three_tasks(Store::open(":memory:", owner)?, deliver)?;
            for confirmation in told {
                svc.confirm_reply(reported, &instance, Some(2), *confirmation)?;
            }
            svc.store.write(|tx| {
                tx.execute(
                    "UPDATE dispatches SET watch_closed=1 WHERE dispatch_id=?",
                    [reported],
                )?;
                tx.execute(
                    "UPDATE dispatches SET sender_pane_key=? WHERE dispatch_id='d1'",
                    [sender],
                )?;
                tx.execute(
                    "UPDATE dispatches SET watch_closed=0 WHERE dispatch_id<>?",
                    [reported],
                )?;
                tx.execute(
                    "DELETE FROM watchdog_state WHERE dispatch_id<>?",
                    [reported],
                )?;
                Ok(())
            })?;
            assert_eq!(svc.active_dispatches()?.len(), 2);
            let tree = crate::WorkspaceTreeService::new(svc.store.clone());
            tree.reconcile_startup_for_boot("boot-1", &[], &[])?;
            let open = svc.active_dispatches()?.into_iter();
            let open: Vec<_> = open.map(|(task, _)| task.dispatch_id).collect();
            assert_eq!(open, left, "{owner} {reported}");
        }
    }
    Ok(())
}

fn reports(store: &Store, named: Option<&str>, channel: &str, t: i64) -> Result<()> {
    let report = serde_json::from_value(json!({
        "dispatchId": named, "sectionId": format!("s{t}"), "kind": "report",
        "heading": "## Report", "body": "", "statusLine": "DONE: x"
    }))?;
    crate::OutboxService::new(store.clone()).enqueue(
        &channel.parse()?,
        &report,
        None,
        START + t,
    )?;
    Ok(())
}

fn present(svc: &WatchdogService, t: i64) -> Result<Vec<String>> {
    let work = svc.present_work(
        &"edge:target".parse()?,
        &"targetInstance".parse()?,
        START + t,
    )?;
    Ok(work.into_iter().map(|task| task.dispatch_id).collect())
}

#[test]
fn a_task_with_a_later_report_in_its_channel_is_no_present_work() -> Result<()> {
    let svc = three_tasks(Store::open(":memory:", "edge")?, deliver)?;
    assert_eq!(present(&svc, 1)?, ["d1", "d2", "d3"]);
    // One from before, and one of another agent that had the same document.
    reports(&svc.store, None, "origin/task", -1)?;
    let other = DispatchRequest {
        dispatch_id: "o1".into(),
        target: "edge:other".parse()?,
        ..request()
    };
    deliver(&svc.store, &other)?;
    reports(&svc.store, Some("o1"), "origin/task", 2)?;
    assert_eq!(present(&svc, 3)?, ["d1", "d2", "d3"]);
    // In the second in which they arrived, it is from before.
    reports(&svc.store, Some("d1"), "origin/task", 0)?;
    // This one never reached anybody.
    reports(&svc.store, Some("d1"), "origin/task", 3)?;
    svc.store.write(|tx| {
        let failed = "UPDATE reply_outbox SET status='failed' WHERE section_id='s3'";
        Ok(tx.execute(failed, [])?)
    })?;
    // These do not tell who has written them.
    reports(&svc.store, None, "origin/other", 4)?;
    reports(&svc.store, Some("pruned"), "origin/other", 5)?;
    assert_eq!(present(&svc, 6)?, ["d1", "d2", "d3"]);
    // It names the earlier one, which closes only that.
    reports(&svc.store, Some("d1"), "origin/task", 7)?;
    assert_eq!(present(&svc, 8)?, ["d3"]);
    // Their senders may not know of it, so the watchdog goes on.
    assert_eq!(svc.active_dispatches()?.len(), 4);
    Ok(())
}

#[test]
fn a_task_that_was_left_does_not_count_for_ever() -> Result<()> {
    let svc = target()?;
    tick(&svc, 1, Gate(Running), true)?;
    tick(&svc, 2, Gate(Idle), false)?;
    assert_eq!(present(&svc, 31)?, ["d1"]);
    assert_eq!(
        tick(&svc, 32, Gate(Idle), false)?,
        [Kind::IdleWithoutReport]
    );
    // It may wait for an agent of its own.
    assert_eq!(present(&svc, 3631)?, ["d1"]);
    assert!(present(&svc, 3632)?.is_empty());
    // Whatever it does then can be anything.
    tick(&svc, 3633, Gate(Running), true)?;
    assert!(present(&svc, 3634)?.is_empty());

    // The user goes on in the shell.
    let svc = target()?;
    tick(&svc, 1, Gate(Running), true)?;
    tick(&svc, 10, Shell, false)?;
    let told = tick(&svc, 15, Shell, false)?;
    assert_eq!(told, [Kind::BackToShell]);
    tick(&svc, 3000, Shell, true)?;
    assert_eq!(present(&svc, 3614)?, ["d1"]);
    assert!(present(&svc, 3615)?.is_empty());

    // One that has never been idle.
    let svc = target()?;
    let day = 24 * 3600;
    tick(&svc, day - 1, Gate(Running), true)?;
    assert_eq!(present(&svc, day - 1)?, ["d1"]);
    assert!(present(&svc, day)?.is_empty());
    Ok(())
}
