use std::collections::HashMap;

use axon_proto::v2::ChannelAppendRequest;
use serde_json::json;

use super::*;
use crate::{DispatchService, OutboxService};

const DOC: &str = "# t\n\n## Task\n\ndo it\n";

fn store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("a.db"), "a").unwrap();
    (dir, store)
}

fn new_worker(service: &HeadlessService, channel: &str) -> Worker {
    service
        .create(&NewWorker {
            provider: ProviderId::Claude,
            profile: Some("clt".into()),
            env: BTreeMap::from([("CLAUDE_CONFIG_DIR".into(), "/home/u/.claude-t".into())]),
            cwd: "/tmp".into(),
            channel_id: channel.parse().unwrap(),
            name: "job".into(),
            model: None,
            effort: Some("high".into()),
            parent: Some("a:p-lead".parse().unwrap()),
        })
        .unwrap()
}

fn request(id: &str, worker: &Worker) -> DispatchRequest {
    serde_json::from_value(json!({
        "dispatchId": id, "target": worker.summary.worker_key,
        "channelId": worker.summary.channel_id, "headline": "go", "deliveryMode": "safe",
        "senderNodeId": "a", "senderPaneKey": "a:p-lead"
    }))
    .unwrap()
}

fn outcome(session: Option<&str>) -> TurnOutcome {
    TurnOutcome {
        state: WorkerState::IdleCold,
        error: String::new(),
        session_id: session.map(str::to_owned),
        fed: session.is_some(),
        steps_json: "[]".into(),
    }
}

fn process(pid: u32) -> TurnProcess {
    TurnProcess {
        pid,
        start_time: u64::MAX,
        boot_id: "b".into(),
    }
}

#[test]
fn a_turn_is_delivered_when_it_starts_and_remembers_what_was_fed() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    let dispatches = DispatchService::new(store.clone());
    let worker = new_worker(&service, "a/c1");
    assert_eq!(worker.summary.state, WorkerState::Starting);
    assert_eq!(service.get(&worker.summary.worker_key)?, worker);

    let first = request("d1", &worker);
    assert!(service.check(&first)?.is_none());
    let receipt = service.submit(&first, DOC)?;
    assert_eq!(receipt.status, Status::Queued);
    assert_eq!(receipt.target_instance_id, Some(worker.instance_id.clone()));
    // A transport retry must not run the task twice.
    assert_eq!(service.submit(&first, DOC)?, receipt);
    assert_eq!(service.check(&first)?, Some(receipt));
    assert_eq!(service.list()?[0].queued, 1);

    let claimed = service.claim(4)?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].0.summary.state, WorkerState::Running);
    assert_eq!(claimed[0].1.document, DOC);
    let one = service.get(&claimed[0].0.summary.worker_key)?.summary;
    assert_eq!(service.list()?, [one], "the list tells the same");
    let env = |json: &str| {
        store.write(|tx| {
            tx.execute("UPDATE headless_workers SET launch_env_json=?", [json])?;
            Ok(())
        })
    };
    env("no list")?;
    assert!(service.get(&claimed[0].0.summary.worker_key).is_err());
    assert_eq!(service.list()?.len(), 1, "it reads only what it tells");
    env("{}")?;
    assert!(claimed[0].1.process.is_none());
    service.started("d1", &process(7))?;
    assert_eq!(dispatches.receipt("d1")?.status, Status::Delivered);
    assert_eq!(service.running()?[0].1.process, Some(process(7)));

    // Work for a running worker waits its turn.
    let doc = format!("{DOC}\n## Follow-up\n\nmore\n");
    service.submit(&request("d2", &worker), &doc)?;
    assert!(service.claim(4)?.is_empty());

    service.progress("d1", 12, "[1]")?;
    let adopted = service.running()?;
    assert_eq!(adopted[0].1.read_offset, 12);
    assert_eq!(adopted[0].0.steps_json, "[1]");
    service.finish("d1", &outcome(Some("s-1")))?;
    let (resumed, turn) = service.claim(4)?.remove(0);
    assert_eq!(resumed.summary.provider_session_id.as_deref(), Some("s-1"));
    assert_eq!(resumed.fed_sections, 1);
    assert_eq!(sections(&turn.document).len(), 2);
    // The turn failed, so its text is sent again next time.
    let failed = TurnOutcome {
        fed: false,
        ..outcome(Some("s-1"))
    };
    service.finish("d2", &failed)?;
    let after = service.get(&worker.summary.worker_key)?;
    assert_eq!(after.fed_sections, 1);
    let edited = doc.replace("do it", "do that");
    for (doc, same) in [(&doc, true), (&edited, false)] {
        assert_eq!(fed_digest(&sections(doc)[..1]) == after.fed_digest, same);
    }
    assert_eq!(after.summary.provider_session_id.as_deref(), Some("s-1"));
    Ok(())
}

#[test]
fn a_worker_refuses_other_documents_modes_and_work_after_a_stop() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    let worker = new_worker(&service, "a/c1");
    let mut other = request("d1", &worker);
    other.channel_id = Some("a/c2".parse()?);
    assert!(matches!(
        service.submit(&other, DOC),
        Err(Error::Conflict(_))
    ));
    for mode in [DispatchDeliveryMode::CutIn, DispatchDeliveryMode::Interrupt] {
        let mut req = request("d1", &worker);
        req.delivery_mode = mode;
        assert!(matches!(service.submit(&req, DOC), Err(Error::Invalid(_))));
    }
    let mut missing = request("d1", &worker);
    missing.target = PaneKey::fresh_worker("a")?;
    assert!(matches!(service.check(&missing), Err(Error::NotFound)));

    service.submit(&request("d1", &worker), DOC)?;
    service.claim(4)?;
    service.submit(&request("d2", &worker), DOC)?;
    assert_eq!(
        service.stop(&worker.summary.worker_key)?.as_deref(),
        Some("d1")
    );
    let dispatches = DispatchService::new(store);
    assert_eq!(dispatches.receipt("d2")?.status, Status::PaneNotFound);
    assert!(service.submit(&request("d3", &worker), DOC).is_err());
    // The running turn still ends, without reviving the worker.
    service.finish("d1", &outcome(Some("s-1")))?;
    let stopped = service.get(&worker.summary.worker_key)?;
    assert_eq!(stopped.summary.state, WorkerState::Stopped);
    assert!(service.claim(4)?.is_empty());
    Ok(())
}

#[test]
fn capacity_and_shared_sessions_limit_what_starts() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    let workers: Vec<_> = (0..3)
        .map(|i| new_worker(&service, &format!("a/c{i}")))
        .collect();
    for (i, worker) in workers.iter().enumerate() {
        service.submit(&request(&format!("d{i}"), worker), DOC)?;
    }
    let ids = |claimed: Vec<(Worker, Turn)>| -> Vec<String> {
        claimed
            .into_iter()
            .map(|(_, turn)| turn.request.dispatch_id)
            .collect()
    };
    assert_eq!(ids(service.claim(2)?), ["d0", "d1"]);
    assert!(service.claim(2)?.is_empty());
    service.finish("d0", &outcome(Some("s-1")))?;
    assert_eq!(ids(service.claim(2)?), ["d2"]);
    service.finish("d1", &outcome(Some("s-1")))?;
    service.finish("d2", &outcome(Some("s-2")))?;

    // Workers 0 and 1 now refer to the same session of the same account.
    for (id, worker) in [("e0", 0), ("e1", 1), ("e2", 2)] {
        service.submit(&request(id, &workers[worker]), DOC)?;
    }
    assert_eq!(ids(service.claim(4)?), ["e0", "e2"]);
    service.finish("e0", &outcome(None))?;
    assert_eq!(ids(service.claim(4)?), ["e1"]);
    Ok(())
}

#[test]
fn retention_keeps_receipts_of_usable_workers_and_drops_old_ones() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    let dispatches = DispatchService::new(store.clone());
    let worker = new_worker(&service, "a/c1");
    service.submit(&request("d1", &worker), DOC)?;
    service.claim(1)?;
    service.delivered("d1")?;
    service.finish("d1", &outcome(Some("s-1")))?;
    dispatches.close_watch("d1")?;
    let now = Utc::now().timestamp();
    let prune = || dispatches.prune_closed(&HashMap::new(), &Default::default(), now);
    assert!(prune()?.is_empty());
    let listed = || Ok::<_, Error>(store.snapshot()?.workers);
    let key = worker.summary.worker_key.to_string();
    assert_eq!(listed()?, [(key, worker.instance_id.to_string())]);
    service.stop(&worker.summary.worker_key)?;
    assert!(listed()?.is_empty());
    assert_eq!(prune()?, ["d1"]);

    assert!(service.prune(now)?.is_empty());
    assert_eq!(
        service.prune(now + STOPPED_RETENTION_SECS)?,
        [worker.summary.worker_key]
    );
    let idle = new_worker(&service, "a/c2");
    assert!(service.prune(now + STOPPED_RETENTION_SECS)?.is_empty());
    assert_eq!(service.prune(now + IDLE_RETENTION_SECS + 5)?.len(), 1);
    assert!(service.get(&idle.summary.worker_key).is_err());
    Ok(())
}

#[test]
fn a_turn_that_is_being_ended_keeps_its_dispatch() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    let dispatches = DispatchService::new(store);
    let worker = new_worker(&service, "a/c1");
    service.submit(&request("d1", &worker), DOC)?;
    service.claim(1)?;
    service.started("d1", &process(7))?;
    // The worker replied on its own, and then it was killed.
    dispatches.close_watch("d1")?;
    service.stop(&worker.summary.worker_key)?;
    let now = Utc::now().timestamp();
    let prune = || dispatches.prune_closed(&HashMap::new(), &Default::default(), now);
    assert!(prune()?.is_empty());
    service.finish("d1", &outcome(None))?;
    assert_eq!(prune()?, ["d1"]);
    Ok(())
}

#[test]
fn a_report_filed_by_the_worker_is_found_by_its_dispatch() -> Result<()> {
    let (_dir, store) = store();
    let service = HeadlessService::new(store.clone());
    assert_eq!(service.own_report("d1")?, None);
    let report: ChannelAppendRequest = serde_json::from_value(json!({
        "dispatchId": "d1", "sectionId": "s", "kind": "report", "heading": "## Report",
        "body": "x", "statusLine": "QUESTION: which one"
    }))?;
    OutboxService::new(store.clone()).enqueue(&"a/c1".parse()?, &report, None, 1)?;
    assert_eq!(
        service.own_report("d1")?.as_deref(),
        Some("QUESTION: which one")
    );
    // One that can never arrive does not count.
    store.write(|tx| Ok(tx.execute("UPDATE reply_outbox SET status='failed'", [])?))?;
    assert_eq!(service.own_report("d1")?, None);
    Ok(())
}
