//! A session is gone with its last window, and never before.
use super::*;
use crate::persist::ExitPersistOutcome;
use crate::{PersistService, PersistedAgentRow, TemplateService};
use axon_proto::{
    template::{TemplateInput, TemplatePlace},
    v1::ProviderId,
    v2::{SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake},
};
use chrono::Utc;

struct Fixture {
    store: Store,
    tree: WorkspaceTreeService,
    persist: PersistService,
}

fn fixture() -> Result<Fixture> {
    let store = Store::open(":memory:", "owner")?;
    Ok(Fixture {
        tree: WorkspaceTreeService::new(store.clone()),
        persist: PersistService::new(store.clone()),
        store,
    })
}

impl Fixture {
    /// A window with a live pane. All IDs come from `id`.
    fn window(&self, session: &str, name: Option<&str>, id: &str) -> Result<PaneInstance> {
        let window = format!("w-{id}");
        let (tree, size) = (&self.tree, (80, 24));
        let pane = tree.create_initial_window(session, name, &window, "Editor", id, size)?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "boot".into(),
            pane_id: id.into(),
            instance_id: pane.instance_id.clone(),
            child_pid: 123,
            child_start_time: 999,
            control_gen: 1,
            output_offset: 0,
        })
    }

    /// The agent in the pane is to come back after a restart of the machine.
    fn keep(&self, pane: &PaneInstance, session: &str) -> Result<PersistedAgentRow> {
        let row = PersistedAgentRow {
            pane_key: pane.pane_key.clone(),
            instance_id: pane.instance_id.as_str().into(),
            boot_id: "boot".into(),
            session_id: session.into(),
            session_name: session.into(),
            window_id: pane.window_id.clone(),
            window_name: "Editor".into(),
            window_index: 0,
            split_tree_json: serde_json::to_string(&SplitTree::new(
                pane.pane_key.pane_id().to_owned(),
            ))?,
            display_name: String::new(),
            pinned: false,
            provider: ProviderId::Claude,
            native_session_id: "talk".into(),
            cwd: String::new(),
            pending_restore: false,
            updated_at: 0,
            restored_at: 0,
            restore_failed: false,
            launch_env: Default::default(),
            launch_args: vec![],
            restore_error: String::new(),
        };
        self.persist.upsert(&row)?;
        Ok(row)
    }

    fn open(&self) -> Result<Vec<String>> {
        let sessions = self.tree.snapshot()?.sessions;
        Ok(sessions.into_iter().map(|s| s.session_id).collect())
    }

    /// What was told of sessions since `seq`.
    fn told(&self, seq: i64) -> Result<Vec<(String, serde_json::Value)>> {
        let events = self.store.events_after(seq, 500)?.events;
        let about = |kind: &str| kind == "session.closed" || kind == "session.created";
        Ok(events
            .into_iter()
            .filter(|e| about(&e.event_type))
            .map(|e| (e.event_type, e.payload))
            .collect())
    }

    fn end(&self, session: &str, name: &str) -> (String, serde_json::Value) {
        let payload = json!({"sessionId":session,"hostId":"owner","name":name});
        ("session.closed".into(), payload)
    }
}

fn exit(pane: &PaneInstance) -> ShimExitRecord {
    ShimExitRecord {
        pane_id: pane.pane_key.pane_id().into(),
        instance_id: pane.instance_id.clone(),
        exit_code: Some(0),
        exit_reason: "exited".into(),
        final_offset: 0,
        exited_at: Utc::now(),
    }
}

#[test]
fn it_goes_with_its_last_window_in_the_same_transaction() -> Result<()> {
    // Closed by somebody, or ended by itself.
    type End = fn(&Fixture, &PaneInstance) -> Result<()>;
    let close: End = |f, pane| f.tree.close_window(&pane.window_id, 1).map(drop);
    let program: End = |f, pane| f.tree.record_exit(&exit(pane));
    let agent: End = |f, pane| f.persist.record_exit(&exit(pane)).map(drop);
    for (way, is_persisted, end) in [
        ("closed", false, close),
        ("closed, persisted", true, close),
        ("ended", false, program),
        ("ended, persisted", true, agent),
    ] {
        let f = fixture()?;
        let first = f.window("s", Some("Work"), "a")?;
        let last = f.window("s", None, "b")?;
        if is_persisted {
            f.keep(&last, "s")?;
        }
        f.tree.close_window(&first.window_id, 1)?;
        assert_eq!(f.open()?, ["s"], "{way}: one window is left");
        let seq = f.store.cursor()?.seq;
        end(&f, &last)?;
        assert_eq!(f.open()?, [""; 0], "{way}");
        assert_eq!(f.told(seq)?, [f.end("s", "Work")], "{way}");
        // Read by other parts: unread turns, the history, the search.
        let rows: i64 = f
            .store
            .read(|tx| Ok(tx.query_row("SELECT count(*) FROM windows", [], |r| r.get(0))?))?;
        assert_eq!(rows, 2, "{way}: closed windows are still known");
    }
    Ok(())
}

#[test]
fn moving_or_closing_a_split_leaves_the_session() -> Result<()> {
    let f = fixture()?;
    f.window("s", Some("Work"), "a")?;
    f.tree
        .split_pane("w-a", 1, "a", "b", SplitAxis::Vertical, 0.5)?;
    f.tree
        .split_pane("w-a", 2, "a", "c", SplitAxis::Vertical, 0.5)?;
    f.tree.close_pane("w-a", 3, "c")?;
    // The last pane of a window cannot be moved away, so no move empties a session.
    f.tree.break_pane(("w-a", 4), "b", "w-b", "Own")?;
    assert!(f.tree.break_pane(("w-a", 5), "a", "w-c", "Own").is_err());
    f.tree.close_window("w-a", 5)?;
    assert_eq!(f.open()?, ["s"]);
    let revision = f.tree.snapshot()?.windows[0].revision;
    f.tree.close_window("w-b", revision)?;
    assert_eq!(f.open()?, [""; 0]);
    Ok(())
}

#[test]
fn a_daemon_that_starts_without_its_shims_keeps_it() -> Result<()> {
    let f = fixture()?;
    let pane = f.window("s", Some("Work"), "a")?;
    let seq = f.store.cursor()?.seq;
    // Nobody answers yet, and nothing says that the pane has ended.
    let report = f.tree.reconcile_startup_for_boot("boot", &[], &[])?;
    assert_eq!(report.unverified.len(), 1);
    f.persist
        .reconcile_startup("boot", &[], &[], &report.unverified)?;
    assert_eq!(f.open()?, ["s"]);
    assert_eq!(f.told(seq)?, []);
    // Only its end is the end of the session.
    f.tree.record_exit(&exit(&pane))?;
    assert_eq!(f.open()?, [""; 0]);
    Ok(())
}

#[test]
fn an_agent_that_waits_to_come_back_keeps_it() -> Result<()> {
    let f = fixture()?;
    let shell = f.window("shells", Some("Shells"), "a")?;
    let agent = f.window("s", Some("Work"), "b")?;
    let row = f.keep(&agent, "s")?;
    let seq = f.store.cursor()?.seq;
    // The machine has started again. The first step ends all panes, and only the
    // second one says which agents come back.
    let report = f.tree.reconcile_startup_for_boot("next", &[], &[])?;
    assert_eq!(report.reboot_exited.len(), 2);
    assert_eq!(f.tree.instance(&shell.instance_id)?.window_id, "w-a");
    assert_eq!(f.open()?, ["s"], "between the two steps");
    f.persist.reconcile_startup("next", &[], &[], &[])?;
    f.persist.retire_previous_boot_window("w-b", "next")?;
    assert_eq!(f.open()?, ["s"]);
    f.persist
        .mark_restore_failed(&row.pane_key, "next", "no such command")?;
    assert_eq!(f.open()?, ["s"], "it can be tried again");
    assert_eq!(f.told(seq)?, [f.end("shells", "Shells")]);

    // Until nobody wants it any more.
    let seq = f.store.cursor()?.seq;
    f.persist.delete_by_key(&row.pane_key)?;
    assert_eq!(f.open()?, [""; 0]);
    assert_eq!(f.told(seq)?, [f.end("s", "Work")]);
    Ok(())
}

#[test]
fn an_agent_that_does_not_start_after_a_restart_keeps_it() -> Result<()> {
    let f = fixture()?;
    let pane = f.window("s", Some("Work"), "a")?;
    let mut row = f.keep(&pane, "s")?;
    row.restored_at = Utc::now().timestamp();
    f.persist.upsert(&row)?;
    let failed = ShimExitRecord {
        exit_code: Some(127),
        ..exit(&pane)
    };
    assert_eq!(
        f.persist.record_exit(&failed)?,
        ExitPersistOutcome::PreservedFailedRestore
    );
    assert_eq!(f.open()?, ["s"]);
    Ok(())
}

#[test]
fn what_cannot_be_read_of_an_agent_does_not_keep_it() -> Result<()> {
    let f = fixture()?;
    let pane = f.window("s", Some("Work"), "a")?;
    f.keep(&pane, "s")?;
    f.store
        .write(|tx| Ok(tx.execute("UPDATE persisted_agents SET provider='other'", [])?))?;
    let seq = f.store.cursor()?.seq;
    assert_eq!(
        f.persist.record_exit(&exit(&pane))?,
        ExitPersistOutcome::Cleared
    );
    assert!(f.open()?.is_empty());
    assert_eq!(f.told(seq)?, [f.end("s", "Work")]);
    // The shim tells it again if nobody has acknowledged it.
    f.persist.record_exit(&exit(&pane))?;
    assert_eq!(f.told(seq)?.len(), 1);
    Ok(())
}

#[test]
fn many_closed_windows_do_not_have_to_be_read() -> Result<()> {
    let plan: Vec<String> = fixture()?.store.read(|tx| {
        let sql = format!("EXPLAIN QUERY PLAN SELECT {IS_OPEN} FROM workspace_sessions s");
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map([], |r| r.get("detail"))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    })?;
    let index = "USING COVERING INDEX windows_by_session (session_id=? AND closed_at=?)";
    assert!(plan.iter().any(|step| step.contains(index)), "{plan:?}");
    Ok(())
}

#[test]
fn an_agent_that_comes_back_elsewhere_does_not_keep_the_old_one() -> Result<()> {
    let f = fixture()?;
    let pane = f.window("s", Some("Work"), "a")?;
    let mut row = f.keep(&pane, "s")?;
    f.tree.reconcile_startup_for_boot("next", &[], &[])?;
    f.persist.reconcile_startup("next", &[], &[], &[])?;
    // Meanwhile there is another one with its name.
    let back = f.window("s2", Some("Work"), "b")?;
    let seq = f.store.cursor()?.seq;
    row.session_id = "s2".into();
    row.window_id = back.window_id;
    row.instance_id = back.instance_id.as_str().into();
    let old = std::mem::replace(&mut row.pane_key, back.pane_key);
    f.persist.complete_restore(&old, &row)?;
    assert_eq!(f.open()?, ["s2"]);
    assert_eq!(f.told(seq)?, [f.end("s", "Work")]);
    Ok(())
}

/// So does an agent that sleeps, whose window has no launch at all.
#[test]
fn a_window_without_a_process_is_still_a_window() -> Result<()> {
    let f = fixture()?;
    f.window("s", Some("Work"), "a")?;
    f.store.write(|tx| {
        tx.execute("UPDATE pane_instances SET lifecycle_state='exited'", [])?;
        Ok(())
    })?;
    assert_eq!(f.open()?, ["s"]);
    f.tree.reconcile_startup_for_boot("next", &[], &[])?;
    assert_eq!(f.open()?, ["s"]);
    Ok(())
}

#[test]
fn a_new_one_waits_for_its_first_window() -> Result<()> {
    let f = fixture()?;
    f.tree.create_session("s", "Work")?;
    let other = f.window("s2", Some("Other"), "a")?;
    f.tree.close_window(&other.window_id, 1)?;
    f.tree.reconcile_startup_for_boot("next", &[], &[])?;
    assert_eq!(f.open()?, ["s"]);
    f.window("s", None, "b")?;
    assert_eq!(f.open()?, ["s"]);
    Ok(())
}

#[test]
fn a_window_in_a_closed_one_opens_it_again() -> Result<()> {
    let f = fixture()?;
    let pane = f.window("s", Some("Work"), "a")?;
    f.tree.close_window(&pane.window_id, 1)?;
    assert!(matches!(
        f.tree.rename_session("s", "Other"),
        Err(Error::NotFound)
    ));
    let seq = f.store.cursor()?.seq;
    f.window("s", None, "b")?;
    assert_eq!(f.open()?, ["s"]);
    let (_, payload) = f.end("s", "Work");
    assert_eq!(f.told(seq)?, [("session.created".into(), payload)]);
    // Only the first one has news of it.
    let seq = f.store.cursor()?.seq;
    f.window("s", None, "c")?;
    assert_eq!(f.told(seq)?, []);
    assert!(matches!(f.window("never", None, "d"), Err(Error::NotFound)));
    Ok(())
}

#[test]
fn a_window_that_comes_while_the_last_one_goes_is_there() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Store::open(dir.path().join("axon.db"), "owner")?;
    let f = Fixture {
        tree: WorkspaceTreeService::new(store.clone()),
        persist: PersistService::new(store.clone()),
        store,
    };
    let mut last = f.window("s", Some("Work"), "p-0")?;
    for n in 1..60 {
        let start = std::sync::Barrier::new(2);
        let id = format!("p-{n}");
        last = std::thread::scope(|scope| {
            let closing = scope.spawn(|| {
                start.wait();
                f.tree.record_exit(&exit(&last))
            });
            let opening = scope.spawn(|| {
                start.wait();
                f.window("s", None, &id)
            });
            closing.join().unwrap()?;
            opening.join().unwrap()
        })?;
        let now = f.tree.snapshot()?;
        assert_eq!(now.sessions.len(), 1, "round {n}");
        assert_eq!(now.sessions[0].window_count, 1, "round {n}");
        assert_eq!(now.windows[0].summary.window_id, last.window_id);
    }
    Ok(())
}

/// The three `ibnk` of one machine: two of them empty.
#[test]
fn only_the_empty_ones_of_a_name_go() -> Result<()> {
    let f = fixture()?;
    for (n, session) in ["s1", "s2", "s3"].into_iter().enumerate() {
        f.window(session, Some("ibnk"), &format!("p-{n}"))?;
    }
    f.tree.close_window("w-p-2", 1)?;
    f.store.write(|tx| {
        tx.execute("UPDATE windows SET closed_at=closed_at-60", [])?;
        Ok(())
    })?;
    f.tree.close_window("w-p-0", 1)?;
    assert_eq!(f.open()?, ["s2"]);
    let closed = f.tree.closed_sessions()?;
    let closed: Vec<_> = closed.iter().map(|s| s.session_id.as_str()).collect();
    assert_eq!(closed, ["s1", "s3"], "the latest first");
    Ok(())
}

#[test]
fn a_template_still_belongs_to_its_session_when_that_comes_back() -> Result<()> {
    let f = fixture()?;
    let templates = TemplateService::new(f.store.clone());
    let pane = f.window("s", Some("Work"), "a")?;
    let template = templates.create(TemplateInput {
        name: "Review".into(),
        command: "clt".into(),
        prompt: String::new(),
        place: Some(TemplatePlace {
            session_id: "s".into(),
            session_name: "Work".into(),
            cwd: "/work".into(),
        }),
    })?;
    f.tree.close_window(&pane.window_id, 1)?;
    assert_eq!(templates.get(&template.id)?, template);
    f.window("s", None, "b")?;
    f.tree.rename_session("s", "Reviews")?;
    let place = templates.get(&template.id)?.place.unwrap();
    assert_eq!(place.session_name, "Reviews");
    Ok(())
}
