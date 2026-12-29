//! What clients are told of a message that waits in the queue.
use anyhow::Result;
use axon_dispatch::{DispatchService, SessionRecord, SessionService};
use axon_proto::v1::{SessionStatus, WaitsFor};
use serde_json::{Value, json};

use crate::{agent_fixture::AgentFixture, interaction::Message};

fn record(f: &AgentFixture) -> Result<SessionRecord> {
    let sessions = SessionService::new(f.mesh.store.clone());
    let record = sessions.by_instance(f.pane.instance_id.as_str())?;
    Ok(record.expect("a session"))
}

async fn send(f: &AgentFixture, text: &str, mode: &str) -> Result<Value> {
    let message = Message {
        text: text.into(),
        origin: "iphone".into(),
        ..Default::default()
    };
    crate::interaction::deliver(&f.mesh, record(f)?, message, mode.into()).await
}

/// One pass over the queue that sends nothing, and what it has told of each.
async fn held(f: &AgentFixture) -> Result<Vec<Option<WaitsFor>>> {
    assert!(!f.mesh.deliver_pane(&f.pane.pane_key, &[]).await?);
    let queue = record(f)?.session.queue;
    Ok(queue.iter().map(|item| item.waits_for).collect())
}

/// The events since then that tell of the session, and what they say of the
/// first message.
fn told(f: &AgentFixture, since: i64) -> Result<Vec<Value>> {
    let events = f.mesh.store.events_after(since, 100)?;
    let events = events.events.into_iter();
    Ok(events
        .filter(|e| e.event_type == "session.upsert")
        .map(|e| e.payload["session"]["queue"][0]["waitsFor"].clone())
        .collect())
}

fn seq(f: &AgentFixture) -> Result<i64> {
    Ok(f.mesh.store.cursor()?.seq)
}

/// As if the last key had been pressed some time ago.
fn pause(f: &AgentFixture) {
    let mut drafts = f.mesh.drafts.lock().unwrap();
    let draft = drafts.get_mut(&f.pane.instance_id).unwrap();
    draft.last_key = draft.last_key.map(|at| at - chrono::Duration::seconds(10));
}

#[tokio::test]
async fn clients_are_told_that_the_box_holds_text() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    f.keys("half a thought").await?;
    let sent = send(&f, "from the phone", "").await?;
    assert_eq!(sent["deliveryApplied"], "queued");
    send(&f, "and more", "").await?;

    // Only the first one, for the others wait for that.
    let since = seq(&f)?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Typing), None]);
    assert_eq!(told(&f, since)?, ["typing"]);
    pause(&f);
    assert_eq!(held(&f).await?, [Some(WaitsFor::Draft), None]);
    assert_eq!(told(&f, since)?, ["typing", "draft"]);

    // Nothing is written as long as nothing has changed.
    let since = seq(&f)?;
    for _ in 0..3 {
        held(&f).await?;
    }
    assert_eq!(seq(&f)?, since);

    // Any other change of the session still tells it.
    f.report(SessionStatus::Idle)?;
    assert_eq!(told(&f, since)?, ["draft"]);

    // The box is empty.
    let since = seq(&f)?;
    f.keys("\x15").await?;
    assert!(f.deliver().await?);
    assert!(f.received().await?.contains("from the phone"));
    let queue = record(&f)?.session.queue;
    assert_eq!(queue.len(), 1);
    assert_eq!(
        queue[0].waits_for, None,
        "nobody has looked at this one yet"
    );
    assert_eq!(told(&f, since)?.last(), Some(&Value::Null));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn each_reason_has_its_name() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Running)?;
    send(&f, "after the turn", "queue").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Turn)]);

    f.hook(json!({
        "hook_event_name": "PermissionRequest",
        "tool_name": "Bash",
        "tool_input": {"command": "a"}
    }))?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Menu)]);

    let service = DispatchService::new(f.mesh.store.clone());
    service.pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Other)]);
    f.close().await;
    Ok(())
}

/// It needs the box for nothing, so nobody has to empty that.
#[tokio::test]
async fn a_message_with_another_way_waits_only_for_the_turn() -> Result<()> {
    let f = AgentFixture::new().await?;
    let got = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    f.report(SessionStatus::Running)?;
    f.keys("half a thought").await?;
    pause(&f);
    send(&f, "after the turn", "queue").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Turn)]);
    // Nor has anybody to close what covers it.
    f.keys("\x0f").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Turn)]);
    f.keys("\x0f").await?;
    pause(&f);
    f.report(SessionStatus::Idle)?;
    assert!(f.mesh.deliver_pane(&f.pane.pane_key, &[]).await?);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(got.lock().unwrap()[0].0, "after the turn");
    // A command does need it.
    f.report(SessionStatus::Running)?;
    send(&f, "/compact", "").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Draft)]);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_agent_that_has_said_nothing_is_still_starting() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    let mut now = record(&f)?;
    now.state_known = false;
    SessionService::new(f.mesh.store.clone()).upsert(&now)?;
    f.mesh.note_status(&now)?;
    send(&f, "hello", "queue").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Starting)]);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_long_wait_is_in_the_log() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    f.keys("half a thought").await?;
    send(&f, "from the phone", "").await?;
    pause(&f);
    let logged = || {
        let waiting = f.mesh.waiting.lock().unwrap();
        waiting.values().map(|w| w.logged).collect::<Vec<_>>()
    };
    held(&f).await?;
    assert_eq!(logged(), [None], "it has only just come");
    for waiting in f.mesh.waiting.lock().unwrap().values_mut() {
        waiting.written -= chrono::Duration::seconds(6);
    }
    held(&f).await?;
    assert_eq!(logged(), [Some(WaitsFor::Draft)]);
    f.keys("\x15").await?;
    assert!(f.deliver().await?);
    assert_eq!(logged(), []);
    // Nor does one stay that the user has taken back.
    f.keys("more").await?;
    send(&f, "never mind", "").await?;
    held(&f).await?;
    assert_eq!(logged().len(), 1);
    DispatchService::new(f.mesh.store.clone()).clear(&f.pane.pane_key)?;
    held(&f).await?;
    assert_eq!(logged(), []);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_reason_ends_with_the_daemon() -> Result<()> {
    let mut f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    f.keys("half a thought").await?;
    send(&f, "from the phone", "").await?;
    pause(&f);
    assert_eq!(held(&f).await?, [Some(WaitsFor::Draft)]);
    f.restart().await?;
    assert_eq!(record(&f)?.session.queue[0].waits_for, None);
    f.close().await;
    Ok(())
}

/// To empty the box would not help.
#[tokio::test]
async fn what_covers_the_box_is_named_first() -> Result<()> {
    for keys in [&["/model\r"][..], &["\x0f"], &["half", "\x0f"]] {
        let f = AgentFixture::new().await?;
        f.report(SessionStatus::Idle)?;
        for key in keys {
            f.keys(key).await?;
        }
        pause(&f);
        send(&f, "hello", "queue").await?;
        assert_eq!(held(&f).await?, [Some(WaitsFor::Menu)], "{keys:?}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn a_pause_and_its_end_are_told_at_once() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    f.keys("half a thought").await?;
    pause(&f);
    send(&f, "hello", "queue").await?;
    assert_eq!(held(&f).await?, [Some(WaitsFor::Draft)]);
    let service = DispatchService::new(f.mesh.store.clone());
    let key = &f.pane.pane_key;
    let since = seq(&f)?;
    service.pause(key)?;
    assert_eq!(
        record(&f)?.session.queue[0].waits_for,
        Some(WaitsFor::Other)
    );
    assert_eq!(told(&f, since)?, ["other"]);
    // The log names what clients see, and a key is no news.
    let since = seq(&f)?;
    for reason in [WaitsFor::Typing, WaitsFor::Draft] {
        let noted = service.note_wait(key, reason, true)?.expect("a message");
        assert_eq!(noted.2, WaitsFor::Other);
    }
    assert_eq!(seq(&f)?, since);
    service.resume(key)?;
    assert_eq!(told(&f, since)?, ["draft"]);
    f.close().await;
    Ok(())
}
