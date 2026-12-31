use super::*;
use SplitAxis::{Horizontal, Vertical};
use axon_proto::{
    address::ChannelId,
    v2::{
        DispatchDeliveryMode, DispatchRequest, DispatchStatus, GateObservation, GateState,
        PaneLifecycleState::*, SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake,
    },
};
use chrono::Utc;

fn workspace(store: Store) -> Result<(WorkspaceTreeService, PaneInstance)> {
    let tree = WorkspaceTreeService::new(store);
    tree.create_session("s", "Project")?;
    let first = tree.create_window("s", "w", "Editor", "p")?;
    Ok((tree, first))
}

fn handshake(pane: &PaneInstance) -> ShimHandshake {
    ShimHandshake {
        min_protocol_version: SHIM_PROTOCOL_VERSION,
        max_protocol_version: SHIM_PROTOCOL_VERSION,
        boot_id: "boot".into(),
        pane_id: pane.pane_key.pane_id().into(),
        instance_id: pane.instance_id.clone(),
        child_pid: 123,
        child_start_time: 999,
        control_gen: 1,
        output_offset: 0,
    }
}

fn exit(pane: &PaneInstance) -> ShimExitRecord {
    ShimExitRecord {
        pane_id: pane.pane_key.pane_id().into(),
        instance_id: pane.instance_id.clone(),
        exit_code: Some(3),
        exit_reason: "process exited".into(),
        final_offset: 1234,
        exited_at: Utc::now(),
    }
}

#[test]
fn initial_window_and_session_share_one_launch_intent() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let tree = WorkspaceTreeService::new(store.clone());
    tree.create_initial_window("s", Some("Project"), "w", "Editor", "p", (80, 24))?;
    let before = store.snapshot()?;
    let first = &before.workspace.windows[0];
    assert_eq!(first.revision, 1);
    assert_eq!(first.summary.pane_rects[0].width, 80);
    assert_eq!(first.summary.pane_rects[0].height, 24);
    // The pane reservation fails after both session and window insertion.
    assert!(
        tree.create_initial_window("s2", Some("Other"), "w2", "Other", "p", (80, 24))
            .is_err()
    );
    assert_eq!(tree.snapshot()?, before.workspace);
    assert_eq!(store.cursor()?, before.cursor);
    Ok(())
}

#[test]
fn optimistic_window_edits_move_atomically_and_keep_identity() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let before = store.cursor()?;
    assert!(tree.create_window("s", "w2", "Duplicate", "p").is_err());
    assert!(tree.create_window("s", "w2", "Unsafe", "../p").is_err());
    assert!(matches!(
        tree.rename_window("w", 0, "Stale"),
        Err(Error::RevisionConflict)
    ));
    assert_eq!(store.cursor()?, before);

    tree.create_window("s", "w2", "Shell", "p2")?;
    let split = tree.split_pane("w", 1, "p", "side", Horizontal, 0.5)?;
    assert_eq!(split.pane_index, 1);
    let narrow = tree.resize_window("w", 2, 1, 1)?;
    assert!(narrow.summary.pane_rects.is_empty());
    let wide = tree.resize_window("w", 3, 80, 24)?;
    assert_eq!(wide.summary.active_pane_id, "side");
    assert_eq!(wide.summary.pane_rects[0].width, 40);
    let focused = tree.focus_pane("w", 4, "p")?;
    assert_eq!(focused.summary.active_pane_id, "p");

    let stable = store.snapshot()?;
    for (src, dst) in [(4, 1), (5, 2)] {
        assert!(matches!(
            tree.move_pane(("w", src), ("w2", dst), "p", "p2", Vertical, 0.5),
            Err(Error::RevisionConflict)
        ));
    }
    assert_eq!(store.cursor()?, stable.cursor);
    assert_eq!(tree.snapshot()?, stable.workspace);
    tree.move_pane(("w", 5), ("w2", 1), "p", "p2", Vertical, 0.5)?;
    tree.rename_session("s", "Renamed")?;
    tree.rename_window("w2", 2, "Work")?;
    let state = tree.snapshot()?;
    assert_eq!(state.sessions[0].name, "Renamed");
    assert_eq!(state.sessions[0].window_count, 2);
    assert_eq!(state.windows[0].revision, 6);
    assert_eq!(state.windows[0].summary.active_pane_id, "side");
    assert_eq!(state.windows[1].revision, 3);
    assert_eq!(state.windows[1].summary.window_name, "Work");
    assert_eq!(state.windows[1].summary.active_pane_id, "p");
    for window in &state.windows {
        window.summary.validate().unwrap();
    }
    let moved = tree.instance(&first.instance_id)?;
    assert_eq!(moved.window_id, "w2");
    assert_eq!(moved.operation_id, first.operation_id);
    assert_eq!(moved.pane_index, 1);
    assert_eq!(tree.instance(&split.instance_id)?.pane_index, 0);
    tree.record_exit(&exit(&first))?;
    assert_eq!(tree.snapshot()?.windows[1].summary.active_pane_id, "p2");
    Ok(())
}

#[test]
fn break_pane_opens_a_window_and_keeps_the_instance() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let side = tree.split_pane("w", 1, "p", "side", Horizontal, 0.5)?;
    tree.resize_window("w", 2, 80, 24)?;
    let side = tree.mark_live(&handshake(&side))?;
    let persist = crate::PersistService::new(store.clone());
    store.write(|tx| {
        tx.execute(
            "INSERT INTO persisted_agents(pane_key,instance_id,session_id,session_name,window_id,
                 window_name,window_index,split_tree_json,provider,updated_at)
             VALUES (?1,?2,'s','Project','w','Editor',0,'{}','claude',0)",
            params![side.pane_key.to_string(), side.instance_id.as_str()],
        )?;
        Ok(())
    })?;

    // Stale revisions, used IDs and a lone pane leave no trace.
    let stable = (store.cursor()?, tree.snapshot()?);
    for (revision, window) in [(2, "new"), (3, "w")] {
        assert!(
            tree.break_pane(("w", revision), "side", window, "Logs")
                .is_err()
        );
    }
    assert!(tree.break_pane(("w", 3), "missing", "new", "Logs").is_err());
    assert_eq!((store.cursor()?, tree.snapshot()?), stable);

    let start = store.cursor()?.seq;
    let window = tree.break_pane(("w", 3), "side", "new", "Logs")?.summary;
    assert_eq!((window.session_id.as_str(), window.window_index), ("s", 1));
    assert_eq!(window.window_name, "Logs");
    assert_eq!(window.active_pane_id, "side");
    assert_eq!(window.pane_rects[0].width, 80);
    let layouts: Vec<_> = store
        .events_after(start, 10)?
        .events
        .into_iter()
        .filter(|e| e.event_type == "pane.layout")
        .map(|e| e.payload["windowId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(layouts, ["w", "new"]);

    let state = tree.snapshot()?;
    assert_eq!(state.windows[0].summary.split_tree.pane_ids(), ["p"]);
    for window in &state.windows {
        window.summary.validate().unwrap();
    }
    let moved = tree.instance(&side.instance_id)?;
    assert_eq!((moved.window_id.as_str(), moved.pane_index), ("new", 0));
    assert_eq!(moved.lifecycle_state, Live);
    assert_eq!(moved.operation_id, side.operation_id);
    assert_eq!(moved.child_pid, side.child_pid);
    assert_eq!(tree.instance(&first.instance_id)?.window_id, "w");

    let row = persist.get(&side.pane_key)?.unwrap();
    assert_eq!((row.window_id.as_str(), row.window_index), ("new", 1));
    assert_eq!(row.window_name, "Logs");
    assert!(row.split_tree_json.contains("side"));
    assert!(
        tree.break_pane(("new", 2), "side", "again", "Logs")
            .is_err()
    );

    // Into an existing window of another session.
    tree.create_session("s2", "Other")?;
    tree.create_window("s2", "w3", "Shell", "p3")?;
    let extra = tree.split_pane("new", 2, "side", "extra", Vertical, 0.5)?;
    tree.move_pane(("new", 3), ("w3", 1), "side", "p3", Horizontal, 0.5)?;
    let row = persist.get(&side.pane_key)?.unwrap();
    assert_eq!(
        (row.window_id.as_str(), row.session_id.as_str()),
        ("w3", "s2")
    );
    assert_eq!(row.session_name, "Other");
    assert_eq!(row.window_name, "Shell");
    assert_eq!(tree.instance(&extra.instance_id)?.window_id, "new");
    Ok(())
}

#[test]
fn last_leaf_requires_explicit_window_close_and_exit_replay_is_fenced() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let before = store.cursor()?;
    assert!(matches!(
        tree.close_pane("w", 1, "p"),
        Err(Error::Conflict(_))
    ));
    assert_eq!(store.cursor()?, before);
    let closing = tree.close_window("w", 1)?;
    assert_eq!(closing[0].lifecycle_state, Closing);
    assert_ne!(closing[0].operation_id, first.operation_id);
    assert_eq!(tree.mark_live(&handshake(&first))?.lifecycle_state, Closing);
    assert!(tree.snapshot()?.windows.is_empty());
    assert!(tree.create_window("s", "w2", "Shell", "p").is_err());
    let record = exit(&first);
    tree.record_exit(&record)?;
    let replacement = tree.create_window("s", "w2", "Shell", "p")?;
    assert_ne!(replacement.instance_id, first.instance_id);
    let cursor = store.cursor()?;
    let report = tree.reconcile_startup(&[], std::slice::from_ref(&record))?;
    assert_eq!(report.ack_exits.as_slice(), std::slice::from_ref(&record));
    assert_eq!(report.unverified, [replacement]);
    let changed = ShimExitRecord {
        exit_code: None,
        ..record
    };
    assert!(tree.record_exit(&changed).is_err());
    assert!(tree.mark_live(&handshake(&first)).is_err());
    assert_eq!(store.cursor()?, cursor);
    assert_eq!(tree.snapshot()?.windows[0].summary.window_id, "w2");
    Ok(())
}

#[test]
fn startup_keeps_unverified_instances_and_quarantines_contradictions() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let hello = handshake(&first);
    let live = tree.mark_live(&hello)?;
    let mut stale = hello.clone();
    stale.control_gen = 0;
    let mut rebooted = hello.clone();
    rebooted.boot_id = "another".into();
    let mut reused = hello.clone();
    reused.child_start_time += 1;
    let mut incompatible = hello.clone();
    incompatible.max_protocol_version = axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION + 1;
    incompatible.min_protocol_version = axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION + 1;
    let mut wrong = hello.clone();
    wrong.pane_id = "other".into();
    let mut orphan = hello.clone();
    orphan.instance_id = InstanceId::fresh();
    let cursor = store.cursor()?;
    for suspect in [stale, rebooted, reused, incompatible, wrong, orphan] {
        let report = tree.reconcile_startup(std::slice::from_ref(&suspect), &[])?;
        assert_eq!(report.unmatched_handshakes, [suspect]);
        assert_eq!(report.unverified.as_slice(), std::slice::from_ref(&live));
    }
    let report = tree.reconcile_startup(&[hello], &[exit(&first)])?;
    assert_eq!(report.unmatched_handshakes.len(), 1);
    assert_eq!(report.unmatched_exits.len(), 1);
    assert!(report.ack_exits.is_empty());
    assert_eq!(report.unverified, [live]);
    assert_eq!(store.cursor()?, cursor);
    assert_eq!(tree.snapshot()?.windows.len(), 1);
    Ok(())
}

#[test]
fn restart_recovers_applying_reconnects_and_only_acks_matching_exits() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("state.db");
    let (first, side, closing) = {
        let store = Store::open(&path, "owner")?;
        let (tree, first) = workspace(store.clone())?;
        let side = tree.split_pane("w", 1, "p", "side", Horizontal, 0.5)?;
        tree.split_pane("w", 2, "side", "closing", Vertical, 0.5)?;
        let closing = tree.close_pane("w", 3, "closing")?.unwrap();
        tree.mark_live(&handshake(&first))?;
        let svc = crate::DispatchService::new(store);
        let req = DispatchRequest {
            dispatch_id: "d".into(),
            target: first.pane_key.clone(),
            round: None,
            channel_id: Some(ChannelId::new("sender", "channel")?),
            doc_path: None,
            headline: "Check".into(),
            delivery_mode: DispatchDeliveryMode::Safe,
            stall_timeout_sec: 60,
            max_timeout_sec: None,
            idle_grace_sec: 30,
            sender_node_id: "sender".into(),
            sender_pane_key: None,
        };
        let gate = GateObservation {
            instance_id: first.instance_id.clone(),
            run_id: None,
            state: GateState::Idle,
            source: "test".into(),
            observed_at: Utc::now(),
        };
        svc.submit(&req, Some(&gate))?;
        assert!(svc.claim(&req.target, &gate)?.is_some());
        (first, side, closing)
    };
    let store = Store::open(&path, "owner")?;
    let tree = WorkspaceTreeService::new(store.clone());
    let report = tree.reconcile_startup(&[], &[])?;
    assert_eq!(report.recovered_applying, 1);
    assert_eq!(report.unverified.len(), 3);
    assert_eq!(
        crate::DispatchService::new(store.clone())
            .receipt("d")?
            .status,
        DispatchStatus::Unknown
    );
    let mut orphan = exit(&first);
    orphan.instance_id = InstanceId::fresh();
    let record = exit(&first);
    let report = tree.reconcile_startup(
        &[handshake(&side), handshake(&closing)],
        &[record.clone(), orphan.clone()],
    )?;
    assert_eq!(report.recovered_applying, 0);
    assert_eq!(report.live[0].lifecycle_state, Live);
    assert_eq!(report.live[0].instance_id, side.instance_id);
    assert_eq!(report.live[0].pane_index, 0);
    assert_eq!(report.retry_close[0].operation_id, closing.operation_id);
    assert_eq!(report.ack_exits, [record]);
    assert_eq!(report.unmatched_exits, [orphan]);
    assert!(report.unverified.is_empty());
    let exited = tree.instance(&first.instance_id)?;
    assert_eq!(exited.lifecycle_state, Exited);
    assert_eq!(exited.final_offset, Some(1234));
    assert_eq!(exited.exit_code, Some(3));
    let snapshot = store.snapshot()?;
    assert_eq!(snapshot.workspace.windows[0].summary.active_pane_id, "side");
    tree.record_exit(&exit(&closing))?;
    tree.record_exit(&exit(&side))?;
    assert!(tree.snapshot()?.windows.is_empty());
    assert_eq!(tree.snapshot()?.sessions[0].window_count, 0);
    Ok(())
}

#[test]
fn failed_layout_event_rolls_back_exit_and_window_revision() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let side = tree.split_pane("w", 1, "p", "side", Horizontal, 0.5)?;
    let before = store.snapshot()?;
    store.write(|tx| {
        tx.execute_batch(
            "CREATE TEMP TRIGGER reject_layout BEFORE INSERT ON events
             WHEN NEW.type='pane.layout' BEGIN SELECT RAISE(ABORT,'test'); END;",
        )?;
        Ok(())
    })?;
    assert!(matches!(
        tree.reconcile_startup(&[handshake(&side)], &[exit(&first)]),
        Err(Error::Sql(_))
    ));
    let after = store.snapshot()?;
    assert_eq!(before.workspace, after.workspace);
    assert_eq!(before.cursor, after.cursor);
    Ok(())
}

#[test]
fn reconcile_startup_retires_prior_boot_instances_but_keeps_same_boot_unverified() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let tree = WorkspaceTreeService::new(store.clone());
    tree.create_session("s", "Main")?;
    let prior_live = tree.create_window("s", "w1", "OldLive", "p-old-live")?;
    let mut h_old = handshake(&prior_live);
    h_old.boot_id = "boot-old".into();
    tree.mark_live(&h_old)?;

    let prior_closing = tree.create_window("s", "w2", "OldClosing", "p-old-closing")?;
    let mut h_old_closing = handshake(&prior_closing);
    h_old_closing.boot_id = "boot-old".into();
    tree.mark_live(&h_old_closing)?;
    tree.close_window("w2", 1)?;

    let same_boot = tree.create_window("s", "w3", "SameBoot", "p-same-boot")?;
    let mut h_same = handshake(&same_boot);
    h_same.boot_id = "boot-cur".into();
    tree.mark_live(&h_same)?;

    // Queue a dispatch onto prior_live so we also verify exit cleanup runs.
    let dispatch = crate::DispatchService::new(store.clone());
    let req = DispatchRequest {
        dispatch_id: "d-reboot".into(),
        target: prior_live.pane_key.clone(),
        round: None,
        channel_id: Some("owner/ch".parse()?),
        doc_path: None,
        headline: "hello".into(),
        delivery_mode: DispatchDeliveryMode::Queue,
        stall_timeout_sec: 300,
        max_timeout_sec: None,
        idle_grace_sec: 30,
        sender_node_id: "owner".into(),
        sender_pane_key: None,
    };
    let gate = GateObservation {
        instance_id: prior_live.instance_id.clone(),
        run_id: None,
        state: GateState::Idle,
        source: "test".into(),
        observed_at: Utc::now(),
    };
    assert_eq!(
        dispatch.submit(&req, Some(&gate))?.status,
        DispatchStatus::Queued
    );

    let report = tree.reconcile_startup_for_boot("boot-cur", &[], &[])?;
    assert_eq!(report.reboot_exited.len(), 2);
    assert_eq!(report.unverified.len(), 1);
    assert_eq!(report.unverified[0].instance_id, same_boot.instance_id);

    let exited_live = tree.instance(&prior_live.instance_id)?;
    assert_eq!(exited_live.lifecycle_state, Exited);
    assert_eq!(exited_live.exit_reason.as_deref(), Some("host_rebooted"));

    let exited_closing = tree.instance(&prior_closing.instance_id)?;
    assert_eq!(exited_closing.lifecycle_state, Exited);
    assert_eq!(exited_closing.exit_reason.as_deref(), Some("host_rebooted"));

    assert_eq!(tree.instance(&same_boot.instance_id)?.lifecycle_state, Live);
    assert_eq!(
        dispatch.receipt("d-reboot")?.status,
        DispatchStatus::PaneNotFound
    );
    assert!(dispatch.pending(&prior_live.pane_key)?.is_empty());
    assert_eq!(tree.snapshot()?.windows.len(), 1);
    assert_eq!(tree.snapshot()?.windows[0].summary.window_id, "w3");
    Ok(())
}

#[test]
fn known_panes_stay_live_without_a_write() -> Result<()> {
    let store = Store::open(":memory:", "owner")?;
    let (tree, first) = workspace(store.clone())?;
    let hello = handshake(&first);
    let mut wrong = hello.clone();
    wrong.boot_id = "another".into();
    let writes =
        || store.read(|tx| Ok(tx.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0))?));
    // The first handshake makes it live.
    assert_eq!(tree.mark_all_live(&[&hello, &wrong])?, [true, false]);
    assert_eq!(tree.instance(&first.instance_id)?.lifecycle_state, Live);
    let (before, cursor) = (writes()?, store.cursor()?);
    assert_eq!(tree.mark_all_live(&[&wrong, &hello])?, [false, true]);
    assert_eq!((writes()?, store.cursor()?), (before, cursor));
    // A shim that was attached anew says so.
    let mut next = hello.clone();
    next.control_gen += 1;
    assert_eq!(tree.mark_all_live(&[&next])?, [true]);
    let pane = tree.instance(&first.instance_id)?;
    assert_eq!(pane.control_gen, Some(next.control_gen));
    assert_eq!(tree.mark_all_live(&[&hello])?, [false]);
    tree.record_exit(&exit(&first))?;
    assert_eq!(tree.mark_all_live(&[&next])?, [false]);
    Ok(())
}
