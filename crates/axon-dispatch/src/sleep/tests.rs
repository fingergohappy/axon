use super::*;
use crate::{DispatchService, SessionRecord, SessionService, WorkspaceTreeService};
use axon_proto::{
    layout::SplitAxis,
    v2::{DispatchStatus, GateObservation, GateState, SHIM_PROTOCOL_VERSION, ShimHandshake},
};

struct Fixture {
    store: Store,
    tree: WorkspaceTreeService,
    sleep: SleepService,
    pane: PaneInstance,
}

fn hello(pane: &PaneInstance) -> ShimHandshake {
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

fn exit(pane: &PaneInstance, code: Option<i32>, reason: &str) -> ShimExitRecord {
    ShimExitRecord {
        pane_id: pane.pane_key.pane_id().into(),
        instance_id: pane.instance_id.clone(),
        exit_code: code,
        exit_reason: reason.into(),
        final_offset: 7,
        exited_at: Utc::now(),
    }
}

fn record(pane: &PaneInstance) -> Result<SessionRecord> {
    let session = serde_json::from_value(json!({
        "id":"owner:one", "title":"t", "shortTitle":"", "taskTitle":"", "provider":"claude",
        "machineId":"owner", "branch":"", "paneId":"p", "paneCoord":"", "cwd":"/tmp",
        "modelId":"", "modelLabel":"", "modelShort":"", "effort":"", "ctxPct":0,
        "quotaText":"", "quotaPct":0, "quotas":[], "status":"idle", "attached":true,
        "pinned":false, "muted":false, "preview":"", "unreadCount":0,
        "updatedAt":"2026-01-01T00:00:00Z", "queuePaused":false, "queue":[],
        "supportsSendNow":false, "backgroundTasks":[]
    }))?;
    Ok(SessionRecord {
        session,
        pane_key: pane.pane_key.to_string(),
        instance_id: pane.instance_id.to_string(),
        run_id: "run".into(),
        native_session_id: "native".into(),
        transcript_path: "/tmp/t.jsonl".into(),
        active: true,
        deferred_done_at: None,
        state_known: true,
        process: "123:999".into(),
        hook_at: Some(1),
    })
}

impl Fixture {
    fn new() -> Result<Self> {
        Self::open(Store::open(":memory:", "owner")?)
    }

    fn open(store: Store) -> Result<Self> {
        let tree = WorkspaceTreeService::new(store.clone());
        tree.create_session("s", "Project")?;
        let pane = tree.create_window("s", "w", "Editor", "p")?;
        let pane = tree.mark_live(&hello(&pane))?;
        SessionService::new(store.clone()).upsert(&record(&pane)?)?;
        let sleep = SleepService::new(store.clone());
        Ok(Self {
            store,
            tree,
            sleep,
            pane,
        })
    }

    fn bed(&self) -> Bedtime {
        Bedtime {
            pane: self.pane.clone(),
            session_id: "owner:one".into(),
            run_id: "run".into(),
            launch: Launch {
                argv: ["claude", "--resume", "native"].map(String::from).into(),
                ..Default::default()
            },
            cwd: "/tmp".into(),
            screen: "last \x1b[1mpicture".into(),
            cols: 100,
            rows: 30,
        }
    }

    fn begin(&self) -> Result<std::result::Result<Sleeper, Awake>> {
        self.sleep.begin(&self.bed(), 1000, Wish::Asked)
    }

    fn asleep(&self) -> Result<()> {
        self.begin()?.unwrap();
        self.tree.record_exit(&exit(&self.pane, Some(0), "exited"))
    }

    fn state(&self) -> Result<Option<SleepState>> {
        Ok(self.sleep.get(&self.pane.pane_key)?.map(|s| s.state))
    }

    fn sql(&self, sql: &str) -> Result<()> {
        self.store.write(|tx| Ok(tx.execute_batch(sql)?))
    }

    fn gate(&self, instance: &InstanceId) -> GateObservation {
        GateObservation {
            instance_id: instance.clone(),
            source: "hook".into(),
            state: GateState::Idle,
            run_id: None,
            observed_at: Utc::now(),
        }
    }
}

/// One of them for each rule: after this change it has to stay awake.
#[test]
fn it_stays_awake_while_anything_is_under_way() -> Result<()> {
    let session = |set: &str| format!("UPDATE sessions SET {set}");
    let dispatch = |target: &str, sender: &str, status: &str, closed: i32| {
        format!(
            "INSERT INTO dispatches VALUES('d','h','{{}}','{target}',NULL,'owner','{sender}','c',1,
             'safe','{status}','{{}}',1,NULL,1,1,1,1,1,{closed})"
        )
    };
    let queue = "INSERT INTO delivery_queue(pane_key,instance_id,prompt_json,created_at)
                 VALUES('owner:p','i','{}',1)";
    let cases = [
        (session("active=0"), Awake::NoAgent),
        (session("native_session_id=''"), Awake::Conversation),
        (session("state_known=0"), Awake::Busy),
        (
            session("session_json=json_set(session_json,'$.status','running')"),
            Awake::Busy,
        ),
        (
            session("session_json=json_set(session_json,'$.status','waiting')"),
            Awake::Busy,
        ),
        // It waits for its subagents.
        (session("deferred_done_at=5"), Awake::Busy),
        (
            session(
                "session_json=json_set(session_json,'$.backgroundTasks',
                     json('[{\"status\":\"completed\"},{\"status\":\"running\"}]'))",
            ),
            Awake::Task,
        ),
        (
            "INSERT INTO approvals VALUES('owner:one','run','x','pending','{}')".into(),
            Awake::Request,
        ),
        (
            "INSERT INTO questions VALUES('owner:one','run','x','applying','{}')".into(),
            Awake::Request,
        ),
        (
            "INSERT INTO referrals VALUES('r','owner:one','run','x',1,'asked',NULL,0,'{}')".into(),
            Awake::Request,
        ),
        (queue.into(), Awake::Queue),
        (
            "INSERT INTO paused_queues VALUES('owner:p')".into(),
            Awake::Queue,
        ),
        (
            "INSERT INTO reply_outbox(channel_id,section_id,report_json,notify_pane_key,headline,
                 next_retry_at,created_at,updated_at) VALUES('c','s','{}','owner:p','h',1,1,1)"
                .into(),
            Awake::Queue,
        ),
        (dispatch("owner:p", "o:x", "delivered", 0), Awake::Dispatch),
        (dispatch("owner:p", "o:x", "unknown", 0), Awake::Dispatch),
        // What became of its own dispatch has still to be told.
        (
            format!(
                "{};INSERT INTO watchdog_dedup(dispatch_id,alert_kind,alert_json,delivery_status,created_at)
                 VALUES('d','done','{{}}','pending_inbox',1)",
                dispatch("o:x", "owner:p", "delivered", 1)
            ),
            Awake::Queue,
        ),
        // Its own children are still at work.
        (dispatch("o:x", "owner:p", "delivered", 0), Awake::Dispatch),
        (
            "INSERT INTO headless_workers(worker_key,instance_id,provider,cwd,parent_pane_key,
                 channel_id,created_at,updated_at) VALUES('owner:w-1','wi','agy','/','owner:p','c',1,1);
             INSERT INTO headless_turns(dispatch_id,worker_key,request_json,document,status,created_at)
             VALUES('t','owner:w-1','{}','','running',1)"
                .into(),
            Awake::Dispatch,
        ),
    ];
    for (sql, why) in cases {
        let f = Fixture::new()?;
        assert_eq!(f.sleep.keeps_awake(&f.pane)?, None);
        f.sql(&sql)?;
        assert_eq!(f.sleep.keeps_awake(&f.pane)?, Some(why), "{sql}");
        assert_eq!(f.begin()?.unwrap_err(), why, "{sql}");
        assert_eq!(f.state()?, None);
    }
    // What is over does not count.
    let f = Fixture::new()?;
    f.sql(&dispatch("owner:p", "o:x", "delivered", 1))?;
    assert!(f.begin()?.is_ok());
    // Another conversation than the one that was looked at.
    let f = Fixture::new()?;
    let mut bed = f.bed();
    bed.run_id = "another".into();
    assert_eq!(
        f.sleep.begin(&bed, 1, Wish::Asked)?.unwrap_err(),
        Awake::Changed
    );
    Ok(())
}

#[test]
fn the_pane_keeps_its_place_and_the_conversation() -> Result<()> {
    let f = Fixture::new()?;
    f.tree
        .split_pane("w", 1, "p", "side", SplitAxis::Vertical, 0.5)?;
    let before = f.tree.snapshot()?.windows;
    f.asleep()?;
    assert_eq!(f.state()?, Some(SleepState::Asleep));
    let snapshot = f.tree.snapshot()?;
    assert_eq!(snapshot.windows, before);
    assert_eq!(snapshot.sleepers.len(), 1);
    let kept = f.sleep.kept(&f.pane.pane_key)?.unwrap();
    assert_eq!(kept.screen, "last \x1b[1mpicture");
    let sessions = SessionService::new(f.store.clone());
    assert!(sessions.by_pane("owner:p")?.unwrap().active);
    // Peers must not take it for a closed one.
    let known = f.store.snapshot()?.pending_restore_pane_keys;
    assert_eq!(known, ["owner:p"]);

    let (kept, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    assert_eq!(kept.launch, f.bed().launch);
    assert_eq!((pane.pane_index, pane.window_id.as_str()), (0, "w"));
    assert_ne!(pane.instance_id, f.pane.instance_id);
    // Only one of those who ask starts it.
    assert!(f.sleep.wake(&f.pane.pane_key)?.is_none());
    f.tree.mark_live(&hello(&pane))?;
    let mut now = sessions.by_pane("owner:p")?.unwrap();
    assert_eq!(now.instance_id, pane.instance_id.as_str());
    assert_eq!(now.session.id, "owner:one");
    // It is no other agent, so nothing of the conversation is dropped.
    assert!(!now.is_replaced_by("456:1"));
    now.process = "456:1".into();
    sessions.upsert(&now)?;
    assert!(f.sleep.is_up(&f.pane.pane_key, &pane.instance_id)?);
    assert_eq!(f.state()?, None);
    assert_eq!(f.tree.snapshot()?.windows, before);
    Ok(())
}

#[test]
fn what_it_says_while_it_ends_changes_nothing() -> Result<()> {
    let f = Fixture::new()?;
    f.begin()?.unwrap();
    let sessions = SessionService::new(f.store.clone());
    // Until it is asked to end, its hooks count, and then it is not asked.
    let mut reports = record(&f.pane)?;
    reports.hook_at = Some(5);
    sessions.upsert(&reports)?;
    assert!(!f.sleep.ask(&f.pane, None)?);
    let mut works = reports.clone();
    works.session.status = axon_proto::v1::SessionStatus::Running;
    sessions.upsert(&works)?;
    assert!(!f.sleep.ask(&f.pane, Some(5))?);
    sessions.upsert(&reports)?;
    assert!(f.sleep.ask(&f.pane, Some(5))?);
    let stay = f.sleep.stay(&f.pane.pane_key, &f.pane.instance_id)?;
    assert_eq!(stay, Stay::Asked);
    for asleep in [false, true] {
        if asleep {
            f.tree.record_exit(&exit(&f.pane, None, "signal 15"))?;
        }
        let mut ended = record(&f.pane)?;
        ended.active = false;
        assert!(sessions.upsert(&ended).is_err());
        let mut works = record(&f.pane)?;
        works.session.status = axon_proto::v1::SessionStatus::Running;
        assert!(sessions.upsert(&works).is_err());
        // That it has ended a turn or failed is no news of its conversation.
        let idle = record(&f.pane)?;
        let state = serde_json::from_value(json!({
            "paneKey":"owner:p","provider":"claude","state":"idle","unreadDone":true,
            "hookMsg":"","updatedAt":"2026-01-01T00:00:00Z"
        }))?;
        assert!(sessions.ingest(&idle, &state, true, &[]).is_err());
        assert_eq!(
            sessions.by_pane("owner:p")?.unwrap().session.unread_count,
            0
        );
        // The user can still change what is his.
        let mut muted = record(&f.pane)?;
        muted.session.muted = true;
        sessions.upsert(&muted)?;
        assert!(sessions.by_pane("owner:p")?.unwrap().active);
    }
    Ok(())
}

/// A message is either there before, and keeps it awake, or it wakes the agent and
/// is delivered to the new launch.
#[test]
fn a_message_at_the_same_time_is_not_lost() -> Result<()> {
    let f = Fixture::new()?;
    let dispatches = DispatchService::new(f.store.clone());
    let request = |id: &str| {
        serde_json::from_value(
            json!({"dispatchId":id,"target":"owner:p","channelId":"o/task",
            "headline":"check","senderNodeId":"o","senderPaneKey":"o:s"}),
        )
    };
    f.begin()?.unwrap();
    // The gate was looked at before it was put to sleep.
    let old = f.gate(&f.pane.instance_id);
    let receipt = dispatches.submit(&request("d")?, Some(&old))?;
    assert_eq!(receipt.status, DispatchStatus::Queued);
    assert!(dispatches.claim(&f.pane.pane_key, &old)?.is_none());
    assert!(f.sleep.wanted()?.is_empty());
    f.tree.record_exit(&exit(&f.pane, Some(0), "exited"))?;
    dispatches.retire_exited_instances(Utc::now().timestamp())?;
    assert_eq!(dispatches.pending(&f.pane.pane_key)?.len(), 1);
    assert_eq!(f.sleep.wanted()?, std::slice::from_ref(&f.pane.pane_key));
    assert!(dispatches.claim(&f.pane.pane_key, &old)?.is_none());

    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.mark_live(&hello(&pane))?;
    let receipt = dispatches.receipt("d")?;
    assert_eq!(receipt.status, DispatchStatus::Queued);
    assert_eq!(receipt.target_instance_id, Some(pane.instance_id.clone()));
    // This one was looked at before all that, and is stored only now.
    let late = dispatches.submit(&request("late")?, Some(&old))?;
    assert_eq!(late.status, DispatchStatus::Queued);
    assert_eq!(late.target_instance_id, Some(pane.instance_id.clone()));
    let new = f.gate(&pane.instance_id);
    for _ in 0..2 {
        let claim = dispatches.claim(&f.pane.pane_key, &new)?.unwrap();
        dispatches.finish(
            &claim,
            crate::dispatch::WriteOutcome::Delivered,
            Utc::now().timestamp(),
        )?;
    }
    assert!(dispatches.pending(&f.pane.pane_key)?.is_empty());
    Ok(())
}

#[test]
fn one_that_does_not_wake_up_can_be_tried_again() -> Result<()> {
    let f = Fixture::new()?;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.sql(&format!(
        "INSERT INTO delivery_queue(pane_key,instance_id,prompt_json,created_at)
         VALUES('owner:p','{}','{{}}',1)",
        pane.instance_id
    ))?;
    f.tree.mark_live(&hello(&pane))?;
    f.tree.record_exit(&exit(&pane, Some(1), "exited"))?;
    let row = f.sleep.get(&f.pane.pane_key)?.unwrap();
    assert_eq!(row.state, SleepState::Failed);
    assert_eq!(row.error, "it ended with code 1");
    // Not by itself, which could go on for ever. The message waits.
    assert!(f.sleep.wanted()?.is_empty());
    DispatchService::new(f.store.clone()).retire_exited_instances(Utc::now().timestamp())?;
    let (_, again) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    let left: i64 = f.store.read(|tx| {
        Ok(tx.query_row(
            "SELECT count(*) FROM delivery_queue WHERE instance_id=?",
            [again.instance_id.as_str()],
            |r| r.get(0),
        )?)
    })?;
    assert_eq!(left, 1);
    assert_eq!(f.tree.snapshot()?.windows.len(), 1);
    Ok(())
}

#[test]
fn keys_wait_for_the_input_box_whatever_happens() -> Result<()> {
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    f.asleep()?;
    let (_, first) = f.sleep.wake(key)?.unwrap();
    assert!(f.sleep.hold_keys(key, &first.instance_id, b"one")?);
    // It does not come up. The next launch gets them.
    f.tree.mark_live(&hello(&first))?;
    f.tree.record_exit(&exit(&first, Some(1), "exited"))?;
    assert!(!f.sleep.hold_keys(key, &first.instance_id, b"lost?")?);
    let (_, second) = f.sleep.wake(key)?.unwrap();
    let id = &second.instance_id;
    f.tree.mark_live(&hello(&second))?;
    assert!(f.sleep.hold_keys(key, id, b" two\r")?);
    assert!(!f.sleep.is_up(key, id)?);
    assert_eq!(f.sleep.held_keys(key, id)?, b"one two\r");
    assert!(!f.sleep.will_write(key, id, 9)?);
    assert!(f.sleep.will_write(key, id, 7)?);
    assert!(!f.sleep.will_write(key, id, 1)?, "one after the other");
    f.sleep.hold_keys(key, id, b"three")?;
    f.sleep.has_written(key, id, false)?;
    assert_eq!(f.sleep.held_keys(key, id)?, b"one two\rthree");
    assert!(f.sleep.will_write(key, id, 7)?);
    f.sleep.has_written(key, id, true)?;
    assert_eq!(f.sleep.held_keys(key, id)?, b"\rthree");
    // Now the user sees the terminal and types there.
    assert!(f.sleep.show(key, id)?);
    assert!(!f.sleep.show(key, id)?);
    assert!(!f.sleep.hold_keys(key, id, b"four")?);
    assert!(f.sleep.will_write(key, id, 6)?);
    f.sleep.has_written(key, id, true)?;
    assert!(f.sleep.unsent()?.is_empty());
    assert!(f.sleep.is_up(key, id)?);
    assert!(!f.sleep.hold_keys(key, id, b"five")?);
    Ok(())
}

/// The machine starts again at each point.
#[test]
fn it_still_sleeps_after_a_restart_of_the_machine() -> Result<()> {
    for at in ["ending", "asleep", "waking"] {
        let f = Fixture::new()?;
        f.begin()?.unwrap();
        if at != "ending" {
            f.tree.record_exit(&exit(&f.pane, Some(0), "exited"))?;
        }
        if at == "waking" {
            let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
            f.tree.mark_live(&hello(&pane))?;
        }
        f.tree.reconcile_startup_for_boot("another", &[], &[])?;
        assert_eq!(f.state()?, Some(SleepState::Asleep), "{at}");
        let snapshot = f.tree.snapshot()?;
        assert!(snapshot.pane_instances.is_empty(), "{at}");
        assert_eq!(snapshot.windows.len(), 1, "{at}");
        assert!(f.sleep.wake(&f.pane.pane_key)?.is_some(), "{at}");
    }
    Ok(())
}

/// The daemon alone starts again: the launch goes on, whatever it was doing.
#[test]
fn a_restart_of_the_daemon_changes_nothing() -> Result<()> {
    let f = Fixture::new()?;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree
        .reconcile_startup_for_boot("boot", &[hello(&pane)], &[])?;
    assert_eq!(f.state()?, Some(SleepState::Waking));
    assert!(f.sleep.is_up(&f.pane.pane_key, &pane.instance_id)?);

    // It was to be ended, and nobody has asked it to.
    let f = Fixture::new()?;
    f.begin()?.unwrap();
    f.tree
        .reconcile_startup_for_boot("boot", &[hello(&f.pane)], &[])?;
    let stay = f.sleep.stay(&f.pane.pane_key, &f.pane.instance_id)?;
    assert_eq!(stay, Stay::Stays);
    assert_eq!(f.state()?, None);
    assert_eq!(f.tree.snapshot()?.pane_instances.len(), 1);
    Ok(())
}

#[test]
fn a_sleeping_pane_can_be_moved_and_closed() -> Result<()> {
    let f = Fixture::new()?;
    f.tree
        .split_pane("w", 1, "p", "side", SplitAxis::Vertical, 0.5)?;
    f.asleep()?;
    f.tree.break_pane(("w", 2), "p", "w2", "Alone")?;
    assert_eq!(f.sleep.get(&f.pane.pane_key)?.unwrap().window_id, "w2");
    let revision = |id: &str| -> Result<u64> {
        let windows = f.tree.snapshot()?.windows;
        let mut windows = windows.into_iter();
        let window = windows.find(|w| w.summary.window_id == id);
        Ok(window.ok_or(Error::NotFound)?.revision)
    };
    let closing = f.tree.close_window("w2", revision("w2")?)?;
    assert!(closing.is_empty());
    assert_eq!(f.state()?, None);
    assert_eq!(f.tree.snapshot()?.windows.len(), 1);
    // The ID can be used again.
    f.tree.create_window("s", "w3", "New", "p")?;

    // One that is just waking up is ended like any other.
    let f = Fixture::new()?;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    let closing = f.tree.close_window("w", 1)?;
    assert_eq!(closing.len(), 1);
    f.tree.record_exit(&exit(&pane, None, "closed"))?;
    assert_eq!(f.state()?, None);
    assert!(f.tree.snapshot()?.windows.is_empty());
    Ok(())
}

/// Between the reservation and the start nobody knows on which boot it is.
#[test]
fn one_that_was_never_started_still_sleeps() -> Result<()> {
    let f = Fixture::new()?;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.reconcile_startup_for_boot("another", &[], &[])?;
    f.sleep.rest(&pane.instance_id)?;
    f.tree.record_exit(&exit(&pane, None, "spawn_timeout"))?;
    assert_eq!(f.state()?, Some(SleepState::Asleep));
    // One that does not start is not tried for ever.
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.record_exit(&exit(&pane, None, "spawn_timeout"))?;
    assert_eq!(f.state()?, Some(SleepState::Failed));
    Ok(())
}

#[test]
fn why_it_does_not_start_is_kept() -> Result<()> {
    for is_recorded in [false, true] {
        let f = Fixture::new()?;
        f.asleep()?;
        let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
        if is_recorded {
            f.tree.record_exit(&exit(&pane, None, "spawn_failed"))?;
        }
        f.sleep
            .fail(&f.pane.pane_key, &pane.instance_id, "no such program", None)?;
        let row = f.sleep.get(&f.pane.pane_key)?.unwrap();
        assert_eq!(row.state, SleepState::Failed);
        assert_eq!(row.error, "no such program");
    }
    Ok(())
}

/// A pane that is to come back after a restart of the machine stays such a pane.
impl Fixture {
    fn persisted(&self) -> Result<()> {
        let f = self;
        f.sql(&format!(
            "INSERT INTO persisted_agents(pane_key,instance_id,boot_id,session_id,session_name,
                 window_id,window_name,window_index,split_tree_json,provider,native_session_id,cwd,
                 updated_at) VALUES('owner:p','{}','boot','s','Project','w','Editor',0,
                 '{{\"type\":\"leaf\",\"paneId\":\"p\"}}','claude','native','/tmp',1)",
            f.pane.instance_id
        ))?;
        Ok(())
    }
}

/// Its session would be shown for ever.
#[test]
fn one_that_is_closed_while_it_sleeps_is_not_restored() -> Result<()> {
    let f = Fixture::new()?;
    let persist = crate::PersistService::new(f.store.clone());
    f.persisted()?;
    f.asleep()?;
    assert!(f.tree.close_window("w", 1)?.is_empty());
    assert_eq!(f.state()?, None);
    assert!(persist.get(&f.pane.pane_key)?.is_none());
    Ok(())
}

#[test]
fn a_persisted_agent_stays_persisted() -> Result<()> {
    let f = Fixture::new()?;
    let persist = crate::PersistService::new(f.store.clone());
    f.persisted()?;
    let ended = exit(&f.pane, Some(0), "exited");
    f.asleep()?;
    persist.handle_instance_exit(&ended)?;
    assert!(persist.get(&f.pane.pane_key)?.is_some());
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.mark_live(&hello(&pane))?;
    assert!(f.sleep.is_up(&f.pane.pane_key, &pane.instance_id)?);
    let row = persist.get(&f.pane.pane_key)?.unwrap();
    assert_eq!(row.instance_id, pane.instance_id.as_str());
    // The user closes it later, which is known by the boot that it was on.
    assert_eq!(row.boot_id, "boot");
    let ended = exit(&pane, Some(0), "exited");
    f.tree.record_exit(&ended)?;
    persist.handle_instance_exit(&ended)?;
    assert!(persist.get(&f.pane.pane_key)?.is_none());
    Ok(())
}

#[test]
fn alerts_about_its_own_dispatches_go_to_the_new_launch() -> Result<()> {
    let f = Fixture::new()?;
    f.asleep()?;
    f.sql(&format!(
        "INSERT INTO dispatches VALUES('d','h','{{}}','o:x',NULL,'owner','owner:p','c',1,
             'safe','delivered','{{}}',1,NULL,1,1,1,1,1,1);
         INSERT INTO watchdog_state(dispatch_id,state_json)
             VALUES('d','{{\"sender_instance\":\"{}\"}}')",
        f.pane.instance_id
    ))?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    let sender: String = f.store.read(|tx| {
        Ok(tx.query_row(
            "SELECT state_json ->> '$.sender_instance' FROM watchdog_state",
            [],
            |r| r.get(0),
        )?)
    })?;
    assert_eq!(sender, pane.instance_id.as_str());
    Ok(())
}

#[test]
fn a_key_that_changes_the_mode_is_remembered() -> Result<()> {
    let bed = Fixture::new()?;
    let id = bed.pane.instance_id.as_str();
    let now = Utc::now();
    let at = |seconds| now + chrono::Duration::seconds(seconds);
    let last = |begun| -> Result<Option<i64>> {
        Ok(bed.sleep.mode_key(id, begun)?.map(|at| at.timestamp()))
    };
    assert_eq!(last(Some(at(10)))?, None);
    // Nobody has noted what was pressed before.
    assert!(last(Some(at(-60)))?.is_some());
    assert!(last(None)?.is_some());
    bed.sleep.note_mode_key(id, at(20))?;
    bed.sleep.note_mode_key(id, at(15))?;
    assert_eq!(last(Some(at(10)))?, Some(at(20).timestamp()));
    // That was another agent in the same terminal.
    assert_eq!(last(Some(at(30)))?, None);
    bed.sleep.prune()?;
    assert!(last(Some(at(10)))?.is_some());
    bed.asleep()?;
    bed.sleep.prune()?;
    assert_eq!(last(Some(at(10)))?, None);
    Ok(())
}

/// Whoever still wants to end an earlier launch must not end the one that has followed.
#[test]
fn only_the_launch_that_was_asked_to_end_is_ended() -> Result<()> {
    let f = Fixture::new()?;
    let (key, old) = (&f.pane.pane_key, &f.pane.instance_id);
    assert_eq!(f.sleep.stay(key, old)?, Stay::Gone);
    f.begin()?.unwrap();
    assert!(f.sleep.ask(&f.pane, Some(1))?);
    assert_eq!(f.sleep.stay(key, old)?, Stay::Asked);
    f.tree.record_exit(&exit(&f.pane, Some(0), "exited"))?;
    assert_eq!(f.sleep.stay(key, old)?, Stay::Gone);
    let (_, new) = f.sleep.wake(key)?.unwrap();
    f.tree.mark_live(&hello(&new))?;
    for is_up in [false, true] {
        if is_up {
            assert!(f.sleep.is_up(key, &new.instance_id)?);
        }
        assert_eq!(f.sleep.stay(key, old)?, Stay::Gone);
        assert_eq!(f.sleep.stay(key, &new.instance_id)?, Stay::Gone);
    }
    // The next one is about to end itself. That is not for the earlier one to change.
    f.sql("UPDATE sessions SET state_known=1")?;
    let bed = Bedtime {
        pane: new.clone(),
        ..f.bed()
    };
    f.sleep.begin(&bed, 1000, Wish::Asked)?.unwrap();
    assert_eq!(f.sleep.stay(key, old)?, Stay::Gone);
    assert_eq!(f.state()?, Some(SleepState::Ending));
    assert_eq!(f.sleep.stay(key, &new.instance_id)?, Stay::Stays);
    assert_eq!(f.state()?, None);
    Ok(())
}

/// The shell that starts it is in front for a while, or for good if it does not start.
#[test]
fn a_shell_in_front_while_it_wakes_up_loses_nothing() -> Result<()> {
    let f = Fixture::new()?;
    let sessions = SessionService::new(f.store.clone());
    let dispatches = DispatchService::new(f.store.clone());
    f.asleep()?;
    f.sql(&format!(
        "INSERT INTO delivery_queue(pane_key,instance_id,prompt_json,created_at)
         VALUES('owner:p','{}','{{\"text\":\"hello\",\"deliveryMode\":\"queue\"}}',1)",
        f.pane.instance_id
    ))?;
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.mark_live(&hello(&pane))?;
    let mut seen = record(&pane)?;
    seen.active = false;
    assert!(sessions.upsert(&seen).is_err());
    assert_eq!(dispatches.pending(&f.pane.pane_key)?.len(), 1);
    // Another agent there is not this conversation either.
    let mut other = record(&pane)?;
    other.session.id = "owner:two".into();
    assert!(sessions.upsert(&other).is_err());
    // The shell and then the agent, and the number of the run.
    for process in ["200:1", "201:1"] {
        let mut now = record(&pane)?;
        now.process = process.into();
        now.run_id = "again".into();
        sessions.upsert(&now)?;
        assert_eq!(dispatches.pending(&f.pane.pane_key)?.len(), 1, "{process}");
    }
    assert!(f.sleep.is_up(&f.pane.pane_key, &pane.instance_id)?);
    // From here on it is an ordinary end.
    seen.run_id = "again".into();
    sessions.upsert(&seen)?;
    assert!(dispatches.pending(&f.pane.pane_key)?.is_empty());
    Ok(())
}

/// Only its shell is left. What waits goes to the user, and with the same step nothing can
/// wait for the agent any more: the end of its conversation would throw that away.
#[test]
fn what_waits_is_given_back_in_one_step() -> Result<()> {
    let f = Fixture::new()?;
    let dispatches = DispatchService::new(f.store.clone());
    f.asleep()?;
    f.sql(&format!(
        "INSERT INTO delivery_queue(pane_key,instance_id,prompt_json,created_at)
         VALUES('owner:p','{}','{{\"text\":\"hello\",\"deliveryMode\":\"queue\"}}',1)",
        f.pane.instance_id
    ))?;
    let (key, (_, pane)) = (&f.pane.pane_key, f.sleep.wake(&f.pane.pane_key)?.unwrap());
    f.tree.mark_live(&hello(&pane))?;
    assert!(f.sleep.hold_keys(key, &pane.instance_id, b"typed")?);
    // Not for somebody who still follows an earlier launch.
    f.sleep.give_all_back(key, &f.pane.instance_id)?;
    assert_eq!(f.state()?, Some(SleepState::Waking));
    f.sleep.give_all_back(key, &pane.instance_id)?;
    assert_eq!(f.state()?, None);
    assert!(!f.sleep.may_be(&key.to_string()));
    let text = f.sleep.unsent()?[&key.to_string()].for_clients().text;
    assert_eq!(text, "typed\n\nhello");
    assert!(dispatches.pending(key)?.is_empty());
    Ok(())
}

/// Nobody watches over a notice. It moves with what waits all the same, or a restart
/// takes it for one to a launch that is gone.
#[test]
fn notices_move_to_the_new_launch_too() -> Result<()> {
    let f = Fixture::new()?;
    let dispatches = DispatchService::new(f.store.clone());
    f.asleep()?;
    let ids = ["reply-1", "notice-1", "d"];
    for id in ids {
        let request = serde_json::from_value(json!({"dispatchId":id,"target":"owner:p",
            "channelId":"o/task","headline":"check","senderNodeId":"o"}))?;
        let gate = f.gate(&f.pane.instance_id);
        let receipt = dispatches.submit(&request, Some(&gate))?;
        assert_eq!(receipt.status, DispatchStatus::Queued);
        if id != "d" {
            dispatches.close_watch(id)?;
        }
    }
    let (_, pane) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.mark_live(&hello(&pane))?;
    f.tree
        .reconcile_startup_for_boot("boot", &[hello(&pane)], &[])?;
    dispatches.retire_exited_instances(Utc::now().timestamp())?;
    for id in ids {
        let receipt = dispatches.receipt(id)?;
        assert_eq!(receipt.status, DispatchStatus::Queued, "{id}");
        assert_eq!(receipt.target_instance_id, Some(pane.instance_id.clone()));
        assert_eq!(receipt.moves, 1);
    }
    let new = f.gate(&pane.instance_id);
    for _ in ids {
        let claim = dispatches.claim(&f.pane.pane_key, &new)?.unwrap();
        let done = crate::dispatch::WriteOutcome::Delivered;
        dispatches.finish(&claim, done, Utc::now().timestamp())?;
    }
    for id in ids {
        assert_eq!(dispatches.receipt(id)?.status, DispatchStatus::Delivered);
    }
    Ok(())
}

/// It was seen asleep, and is long awake when the message is stored.
#[test]
fn what_was_seen_before_it_woke_up_is_for_the_launch_that_it_has_now() -> Result<()> {
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    let dispatches = DispatchService::new(f.store.clone());
    let sessions = SessionService::new(f.store.clone());
    let old = f.gate(&f.pane.instance_id);
    f.asleep()?;
    let mut now = f.pane.clone();
    // Twice, so that one is followed by one that is followed itself.
    for n in 0..2 {
        if n > 0 {
            let mut record = record(&now)?;
            record.hook_at = Some(1);
            sessions.upsert(&record)?;
            let bed = Bedtime {
                pane: now.clone(),
                ..f.bed()
            };
            f.sleep.begin(&bed, 1000, Wish::Asked)?.unwrap();
            f.tree.record_exit(&exit(&now, Some(0), "exited"))?;
        }
        now = f.sleep.wake(key)?.unwrap().1;
        now = f.tree.mark_live(&hello(&now))?;
        assert!(f.sleep.is_up(key, &now.instance_id)?);
    }
    assert!(!f.sleep.has_any());
    let request = serde_json::from_value(json!({"dispatchId":"d","target":"owner:p",
        "channelId":"o/task","headline":"check","senderNodeId":"o"}))?;
    let receipt = dispatches.submit(&request, Some(&old))?;
    assert_eq!(receipt.status, DispatchStatus::Queued);
    assert_eq!(receipt.target_instance_id, Some(now.instance_id.clone()));
    let claim = dispatches.claim(key, &f.gate(&now.instance_id))?;
    assert!(claim.is_some());
    // One that has really ended is not followed by anybody.
    f.tree.record_exit(&exit(&now, Some(0), "exited"))?;
    let request = serde_json::from_value(json!({"dispatchId":"e","target":"owner:p",
        "channelId":"o/task","headline":"check","senderNodeId":"o"}))?;
    let receipt = dispatches.submit(&request, Some(&old))?;
    assert_eq!(receipt.target_instance_id, Some(old.instance_id));
    Ok(())
}

/// The daemon stops while it writes, and nobody knows whether that has arrived.
#[test]
fn what_may_have_arrived_is_shown_and_not_written_again() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let f = Fixture::open(Store::open(&path, "owner")?)?;
    let key = &f.pane.pane_key;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(key)?.unwrap();
    let id = &pane.instance_id;
    f.tree.mark_live(&hello(&pane))?;
    f.sleep
        .hold_keys(key, id, b"sent\x1b[200~rm\x1b[201~ all\r")?;
    f.sleep.drain(key, id)?;
    assert!(f.sleep.will_write(key, id, 4)?);
    f.sleep.has_written(key, id, true)?;
    assert!(f.sleep.will_write(key, id, 14)?);

    // Another process, with nothing but the file.
    let store = Store::open(&path, "owner")?;
    let sleep = SleepService::new(store.clone());
    sleep.doubt(key)?;
    assert!(sleep.held_keys(key, id)?.is_empty());
    let unsent = |sleep: &SleepService| -> Result<Option<String>> {
        let found = sleep.unsent()?.remove(&key.to_string());
        Ok(found.map(|unsent| unsent.for_clients().text))
    };
    assert_eq!(unsent(&sleep)?.as_deref(), Some("rm all\n"));
    // What comes before the user has seen that goes the same way.
    assert!(sleep.hold_keys(key, id, b"y\x1b[A\x7fn\r")?);
    assert_eq!(unsent(&sleep)?.as_deref(), Some("rm all\nn\n"));
    assert!(sleep.held_keys(key, id)?.is_empty());
    assert!(sleep.is_up(key, id)?);
    // The user hears of it whenever that is.
    sleep.prune()?;
    let at = sleep.unsent()?[&key.to_string()].at;
    sleep.unsent_is_seen(key, at - chrono::Duration::milliseconds(1))?;
    assert!(unsent(&sleep)?.is_some());
    sleep.unsent_is_seen(key, at)?;
    assert_eq!(unsent(&sleep)?, None);

    // The launch ends instead.
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    f.asleep()?;
    let (_, pane) = f.sleep.wake(key)?.unwrap();
    f.sleep.hold_keys(key, &pane.instance_id, b"one\r")?;
    f.tree.mark_live(&hello(&pane))?;
    assert!(f.sleep.will_write(key, &pane.instance_id, 3)?);
    f.tree.record_exit(&exit(&pane, Some(1), "exited"))?;
    let (_, again) = f.sleep.wake(key)?.unwrap();
    assert!(f.sleep.held_keys(key, &again.instance_id)?.is_empty());
    assert_eq!(f.sleep.unsent()?[&key.to_string()].keys, b"one\r");
    assert!(f.sleep.hold_keys(key, &again.instance_id, b"two")?);
    assert_eq!(f.sleep.held_keys(key, &again.instance_id)?, b"two");
    Ok(())
}

/// The user moves the pane while everything about it is looked at.
#[test]
fn one_that_is_moved_meanwhile_stays_awake() -> Result<()> {
    let f = Fixture::new()?;
    f.tree
        .split_pane("w", 1, "p", "side", SplitAxis::Vertical, 0.5)?;
    let bed = f.bed();
    f.tree.break_pane(("w", 2), "p", "w2", "Alone")?;
    let begun = f.sleep.begin(&bed, 1000, Wish::Asked)?;
    assert_eq!(begun.unwrap_err(), Awake::Changed);
    let mut now = bed;
    now.pane = f.tree.instance(&f.pane.instance_id)?;
    f.sleep.begin(&now, 1000, Wish::Asked)?.unwrap();
    f.tree.record_exit(&exit(&f.pane, Some(0), "exited"))?;
    assert_eq!(f.sleep.wake(&f.pane.pane_key)?.unwrap().1.window_id, "w2");
    Ok(())
}

/// Between the look at all of them and its turn a lot can change.
#[test]
fn one_that_is_only_unused_must_still_be_so() -> Result<()> {
    let f = Fixture::new()?;
    let key = std::slice::from_ref(&f.pane.pane_key);
    let now = Utc::now().timestamp();
    let begin = || f.sleep.begin(&f.bed(), now, Wish::Unused);
    f.sleep.set_sleeps_after(Some(3600))?;
    // Nobody knows how long.
    assert_eq!(begin()?.unwrap_err(), Awake::Changed);
    f.sleep.note_use(key, now - 3599)?;
    assert_eq!(begin()?.unwrap_err(), Awake::Changed);
    f.sql("UPDATE pane_use SET used_at=used_at-1")?;
    f.sleep.set_sleeps_after(None)?;
    assert_eq!(begin()?.unwrap_err(), Awake::Changed);
    f.sleep.set_sleeps_after(Some(7200))?;
    assert_eq!(begin()?.unwrap_err(), Awake::Changed);
    f.sleep.set_sleeps_after(Some(3600))?;
    let mut talks = record(&f.pane)?;
    talks.session.updated_at = Utc::now();
    let sessions = SessionService::new(f.store.clone());
    sessions.upsert(&talks)?;
    assert_eq!(begin()?.unwrap_err(), Awake::Changed);
    sessions.upsert(&record(&f.pane)?)?;
    assert!(begin()?.is_ok());
    Ok(())
}

/// What is done with agents that are awake does not ask the database for the others.
#[test]
fn agents_that_are_awake_pay_nothing() -> Result<()> {
    let f = Fixture::new()?;
    let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
    let may_be = |id: &InstanceId| f.sleep.may_be(id.as_str()) || f.sleep.may_be(&key.to_string());
    assert!(!f.sleep.has_any() && !may_be(id));
    f.begin()?.unwrap();
    assert!(may_be(id));
    f.sleep.stay(key, id)?;
    assert!(!f.sleep.has_any());
    f.asleep()?;
    let (_, pane) = f.sleep.wake(key)?.unwrap();
    assert!(may_be(&pane.instance_id));
    assert!(!f.sleep.may_be("another"));
    f.tree.mark_live(&hello(&pane))?;
    f.sleep.is_up(key, &pane.instance_id)?;
    assert!(!f.sleep.has_any());
    let plan: String = f.store.read(|tx| {
        Ok(tx.query_row(
            "EXPLAIN QUERY PLAN SELECT state FROM sleeping_agents WHERE instance_id='i'",
            [],
            |r| r.get(3),
        )?)
    })?;
    assert!(plan.contains("sleeping_by_instance"), "{plan}");
    // A daemon that starts knows it from the file.
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    Fixture::open(Store::open(&path, "owner")?)?.asleep()?;
    let sleep = SleepService::new(Store::open(&path, "owner")?);
    assert!(sleep.may_be("owner:p"));
    Ok(())
}

/// A version from before all this takes one that sleeps for one that has ended, and
/// throws away what waits for it.
#[test]
fn a_version_that_does_not_know_of_sleep_stays_out() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("a.db");
    let f = Fixture::open(Store::open(&file, "owner")?)?;
    let version = |f: &Fixture| -> Result<usize> {
        let sql = "PRAGMA user_version";
        f.store.read(|tx| Ok(tx.query_row(sql, [], |r| r.get(0))?))
    };
    // It opens what is not above this.
    let known = version(&f)?;
    assert!(known < WITH_SLEEPERS);
    f.begin()?.unwrap();
    assert_eq!(version(&f)?, known + WITH_SLEEPERS);
    assert_eq!(
        f.sleep.stay(&f.pane.pane_key, &f.pane.instance_id)?,
        Stay::Stays
    );
    assert_eq!(version(&f)?, known);
    f.asleep()?;
    let pane = f.pane.clone();
    drop(f);

    // This one knows of it, and a restart changes nothing.
    let store = Store::open(&file, "owner")?;
    let f = Fixture {
        tree: WorkspaceTreeService::new(store.clone()),
        sleep: SleepService::new(store.clone()),
        store,
        pane,
    };
    assert_eq!(f.state()?, Some(SleepState::Asleep));
    assert_eq!(version(&f)?, known + WITH_SLEEPERS);
    let (_, next) = f.sleep.wake(&f.pane.pane_key)?.unwrap();
    f.tree.mark_live(&hello(&next))?;
    assert_eq!(version(&f)?, known + WITH_SLEEPERS);
    assert!(f.sleep.is_up(&f.pane.pane_key, &next.instance_id)?);
    assert_eq!(version(&f)?, known);

    let f = Fixture::new()?;
    f.asleep()?;
    f.tree.close_window("w", 1)?;
    assert_eq!(f.state()?, None);
    assert_eq!(version(&f)?, known);
    Ok(())
}

/// The process that has got the beginning of a text ends before the rest of it. The next
/// one would get only that, or a single Enter.
#[test]
fn the_next_launch_does_not_get_the_rest() -> Result<()> {
    for reason in ["exited", "host_rebooted"] {
        let f = Fixture::new()?;
        let key = &f.pane.pane_key;
        f.asleep()?;
        let (_, pane) = f.sleep.wake(key)?.unwrap();
        let id = &pane.instance_id;
        f.tree.mark_live(&hello(&pane))?;
        f.sleep.hold_keys(key, id, b"rm it\r")?;
        f.sleep.drain(key, id)?;
        assert!(f.sleep.will_write(key, id, 5)?);
        f.sleep.has_written(key, id, true)?;
        // Only the daemon starts again: the same process gets the rest.
        f.sleep.doubt(key)?;
        assert_eq!(f.sleep.held_keys(key, id)?, b"\r");
        f.tree.record_exit(&exit(&pane, Some(1), reason))?;
        let (_, next) = f.sleep.wake(key)?.unwrap();
        assert!(
            f.sleep.held_keys(key, &next.instance_id)?.is_empty(),
            "{reason}"
        );
        assert_eq!(f.sleep.unsent()?[&key.to_string()].keys, b"\r");
        // What is typed for that one is its own.
        assert!(f.sleep.hold_keys(key, &next.instance_id, b"ls")?);
        assert_eq!(f.sleep.held_keys(key, &next.instance_id)?, b"ls");
    }
    Ok(())
}

/// Without its session, what waits for it would belong to nobody.
#[test]
fn one_whose_session_is_gone_is_not_started() -> Result<()> {
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    f.asleep()?;
    f.sql("UPDATE sessions SET active=0")?;
    let before = f.sleep.get(key)?;
    let why = f.sleep.wake(key).unwrap_err();
    assert!(matches!(why, Error::Conflict(_)), "{why}");
    // Nothing of it was done.
    assert_eq!(f.sleep.get(key)?, before);
    f.sleep.cannot(key, "gone")?;
    let row = f.sleep.get(key)?.unwrap();
    assert_eq!(
        (row.state, row.error.as_str()),
        (SleepState::Failed, "gone")
    );
    f.sql("UPDATE sessions SET active=1")?;
    assert!(f.sleep.wake(key)?.is_some());
    Ok(())
}

/// It was seen asleep, and has woken up before the message is stored. What it does now
/// decides, and not that it slept.
#[test]
fn a_message_for_one_that_has_woken_up_is_judged_anew() -> Result<()> {
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    let dispatches = DispatchService::new(f.store.clone());
    let prompt = crate::dispatch::Prompt {
        text: "go on".into(),
        delivery_mode: axon_proto::v1::PromptDeliveryMode::Queue,
    };
    let seen = |instance: &InstanceId| GateObservation {
        source: ASLEEP.into(),
        state: GateState::Running,
        ..f.gate(instance)
    };
    f.asleep()?;
    let old = seen(&f.pane.instance_id);
    let (decision, id) = dispatches.submit_session_prompt(key, &prompt, &old, None)?;
    assert!(id.is_some(), "{decision:?}");
    let now = f.sleep.wake(key)?.unwrap().1;
    f.tree.mark_live(&hello(&now))?;
    // The user has only a shell now.
    f.sleep.give_all_back(key, &now.instance_id)?;
    assert_eq!(f.state()?, None);
    assert!(f.sleep.unsent()?.contains_key(&key.to_string()));
    let late = dispatches.submit_session_prompt(key, &prompt, &seen(&now.instance_id), None)?;
    assert_eq!(late, (crate::dispatch::Decision::BlockedWaiting, None));
    let waiting = |tx: &Transaction<'_>| {
        let sql = "SELECT count(*) FROM delivery_queue";
        Ok(tx.query_row(sql, [], |r| r.get::<_, i64>(0))?)
    };
    assert_eq!(f.store.read(waiting)?, 0);
    Ok(())
}

/// More than can be kept. Nothing of it is written, and the user has all of it.
#[test]
fn too_much_text_is_given_back() -> Result<()> {
    let f = Fixture::new()?;
    let key = &f.pane.pane_key;
    f.asleep()?;
    let now = f.sleep.wake(key)?.unwrap().1;
    let paste = vec![b'x'; MAX_KEYS];
    assert!(f.sleep.hold_keys(key, &now.instance_id, &paste)?);
    assert!(f.sleep.unsent()?.is_empty());
    for more in ["y", "z"] {
        assert!(f.sleep.hold_keys(key, &now.instance_id, more.as_bytes())?);
    }
    assert!(f.sleep.held_keys(key, &now.instance_id)?.is_empty());
    let unsent = f.sleep.unsent()?[&key.to_string()].keys.clone();
    assert_eq!(unsent.len(), paste.len() + 2);
    assert!(unsent.ends_with(b"xyz"));
    Ok(())
}

/// A daemon that was killed may not have stored the last key.
#[test]
fn after_a_crash_nobody_knows_the_mode() -> Result<()> {
    let f = Fixture::new()?;
    let id = f.pane.instance_id.as_str();
    let begun = Some(Utc::now() + chrono::Duration::milliseconds(1));
    std::thread::sleep(std::time::Duration::from_millis(5));
    f.sleep.ended()?;
    f.sleep.began()?;
    assert_eq!(f.sleep.mode_key(id, begun)?, None);
    f.sleep.began()?;
    assert!(f.sleep.mode_key(id, begun)?.is_some());
    Ok(())
}
