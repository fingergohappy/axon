//! Messages for an agent that has not reported a state, as after `/new`.
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::Result;
use axon_dispatch::{DispatchService, SessionRecord, SessionService, dispatch::WriteOutcome};
use axon_proto::v1::{ProviderId, SessionStatus};
use axon_proto::v2::{DispatchDeliveryMode, GateState};
use chrono::Utc;
use http::Method;
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::{Sent, agent_fixture::AgentFixture, runtime::screen::STOPPED_QUIET};

const READY: &str = "\x1b[?2004h\x1b[?25h\nready\n";
const MENU: &str = "\x1b[?2004h\x1b[?25l\n1. Yes\n2. No\n";

/// An agent whose conversation is empty, and which has not said anything.
async fn unreported(program: &str) -> Result<AgentFixture> {
    let f = AgentFixture::of(program).await?;
    f.draw(READY).await?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    change(&f, |r| {
        r.native_session_id = "2".into();
        r.state_known = false;
    })?;
    Ok(f)
}

fn record(f: &AgentFixture) -> Result<SessionRecord> {
    let sessions = SessionService::new(f.mesh.store.clone());
    let record = sessions.by_instance(f.pane.instance_id.as_str())?;
    Ok(record.expect("a session"))
}

fn change(f: &AgentFixture, change: impl FnOnce(&mut SessionRecord)) -> Result<()> {
    let mut now = record(f)?;
    change(&mut now);
    SessionService::new(f.mesh.store.clone()).upsert(&now)?;
    f.mesh.note_status(&now)
}

/// Once now, because the output is only watched from the first time on.
async fn state(f: &AgentFixture) -> GateState {
    f.mesh
        .gate(&f.pane.pane_key, &f.pane.instance_id)
        .await
        .state
}

/// What the phone asks for.
async fn phone(f: &AgentFixture, action: &str, item: Option<&str>, body: Value) -> Result<Value> {
    let item = item.map(str::to_owned);
    crate::interaction::handle(&f.mesh, record(f)?, action, item, Method::POST, body).await
}

/// The code and the text of a refusal.
async fn refusal(result: Result<Value>) -> Result<(String, String)> {
    let response = crate::rest::failure(result.expect_err("it was sent"));
    assert_eq!(response.status(), http::StatusCode::CONFLICT);
    let body = axum::body::to_bytes(response.into_body(), 4096).await?;
    let error = &serde_json::from_slice::<Value>(&body)?["error"];
    let text = |key: &str| error[key].as_str().unwrap_or_default().to_owned();
    Ok((text("code"), text("message")))
}

#[tokio::test]
async fn a_shim_that_does_not_report_modes_holds_nothing_up() -> Result<()> {
    let f = unreported("agy").await?;
    f.mesh.old_shims.store(true, Relaxed);
    // Only the new conversation counts here, not the longer silence.
    f.mesh.unreported_quiet_ms.store(3_600_000, Relaxed);
    let id = &f.pane.instance_id;
    f.mesh
        .conversation_began(id, "2".into(), Utc::now() + chrono::Duration::seconds(2))?;
    state(&f).await;
    sleep(STOPPED_QUIET + Duration::from_millis(200)).await;
    assert_eq!(state(&f).await, GateState::Idle);
    // A menu is noticed all the same.
    f.draw(MENU).await?;
    state(&f).await;
    sleep(STOPPED_QUIET + Duration::from_millis(200)).await;
    assert_eq!(state(&f).await, GateState::Unknown);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_command_counts_from_before_it_was_written() -> Result<()> {
    let f = unreported("agy").await?;
    f.mesh.unreported_quiet_ms.store(3_600_000, Relaxed);
    let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
    change(&f, |r| r.state_known = true)?;
    let gate = f.mesh.gate_settled(key, id).await;
    let mode = DispatchDeliveryMode::Auto;
    let send = f.mesh.inject_prompt(key, &gate, "/new", mode, false);
    let begin = async {
        // The agent can begin the conversation before the daemon hears that
        // Enter was written.
        while !f.received_now()?.contains("/new") {
            sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, anyhow::Error>(Utc::now())
    };
    let (sent, began) = tokio::join!(send, begin);
    assert_eq!(sent, WriteOutcome::Delivered);
    change(&f, |r| r.state_known = false)?;
    f.mesh.conversation_began(id, "2".into(), began?)?;
    // As if the agent had been there for long.
    state(&f).await;
    sleep(STOPPED_QUIET + Duration::from_millis(200)).await;
    assert_eq!(state(&f).await, GateState::Idle);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_empty_conversation_outlives_a_restart_of_the_daemon() -> Result<()> {
    let mut f = unreported("agy").await?;
    let began = Utc::now();
    sleep(Duration::from_millis(1500)).await;
    f.restart().await?;
    f.mesh.unreported_quiet_ms.store(4_000, Relaxed);
    let id = f.pane.instance_id.clone();
    f.mesh.conversation_began(&id, "2".into(), began)?;
    let request = f.dispatch("first", DispatchDeliveryMode::Safe)?;
    f.mesh.submit(&request).await?;
    let deliver = async || f.mesh.deliver_pane(&f.pane.pane_key, &[]).await;
    assert!(!deliver().await?, "it may be at work");
    sleep(Duration::from_millis(4_200)).await;
    assert!(deliver().await?);
    assert!(f.received().await?.contains("first"));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_quiet_agent_that_reports_nothing_gets_messages_but_no_menu_does() -> Result<()> {
    for program in ["agy", "codex"] {
        let f = unreported(program).await?;
        f.mesh.unreported_quiet_ms.store(300, Relaxed);
        let id = &f.pane.instance_id;
        let sent = |opens_menu| {
            let sent = Sent {
                opens_menu,
                ..Sent::now()
            };
            f.mesh.last_sent.lock().unwrap().insert(id.clone(), sent);
        };
        let settled = async || {
            state(&f).await;
            sleep(Duration::from_millis(400)).await;
            state(&f).await
        };
        // It has been used, so it is not merely new. The stored status is a
        // guess that a delivery has left behind.
        sent(false);
        for status in [SessionStatus::Idle, SessionStatus::Running] {
            change(&f, |r| r.session.status = status)?;
            assert_eq!(settled().await, GateState::Idle, "{program} {status:?}");
        }
        // Text that nobody has sent still waits for its author.
        f.keys("half a sen").await?;
        assert_eq!(settled().await, GateState::Unknown);
        f.keys("\x03").await?;

        f.draw(MENU).await?;
        assert_eq!(settled().await, GateState::Unknown, "{program}: a menu");
        f.draw(READY).await?;
        assert_eq!(settled().await, GateState::Idle);
        change(&f, |r| r.session.status = SessionStatus::Waiting)?;
        assert_ne!(settled().await, GateState::Idle);
        change(&f, |r| r.session.status = SessionStatus::Idle)?;

        // Where not every menu was seen to hide the cursor, one that asks for
        // permission or was opened by a command has to be ruled out.
        let measured = program == "codex";
        let expected = match measured {
            true => GateState::Idle,
            false => GateState::Unknown,
        };
        sent(true);
        assert_eq!(settled().await, expected, "{program}: after a command");
        sent(false);
        change(&f, |r| r.transcript_path = "/s/2.jsonl".into())?;
        assert_eq!(settled().await, expected, "{program}: after a turn");

        // It may only pause for a moment.
        change(&f, |r| r.transcript_path.clear())?;
        f.mesh.unreported_quiet_ms.store(3_600_000, Relaxed);
        assert_eq!(settled().await, GateState::Unknown);
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn the_user_can_send_at_once_unless_a_menu_is_open() -> Result<()> {
    for old_shim in [false, true] {
        let f = unreported("agy").await?;
        f.mesh.old_shims.store(old_shim, Relaxed);
        f.mesh.unreported_quiet_ms.store(3_600_000, Relaxed);
        let id = &f.pane.instance_id;
        f.mesh
            .last_sent
            .lock()
            .unwrap()
            .insert(id.clone(), Sent::now());
        let queue = async |id: &str| -> Result<String> {
            let body = json!({"text": id, "messageId": id});
            let result = phone(&f, "prompt", None, body).await?;
            assert_eq!(result["deliveryApplied"], "queued");
            assert_eq!(result["queuedItem"]["messageId"], id);
            Ok(result["queuedItem"]["id"].as_str().unwrap().to_owned())
        };
        let now = json!({"action": "send_now"});

        let first = queue("m-1").await?;
        f.draw(MENU).await?;
        let refused = refusal(phone(&f, "queue", Some(&first), now.clone()).await).await?;
        assert_eq!(refused.0, "menu_open", "{refused:?}");
        let refused = refusal(phone(&f, "send-now", None, json!({"text": "x"})).await).await?;
        assert_eq!(refused.0, "menu_open", "{refused:?}");
        assert_eq!(f.received().await?, "");
        assert_eq!(record(&f)?.session.queue.len(), 1, "it is still there");

        f.draw(READY).await?;
        phone(&f, "queue", Some(&first), now.clone()).await?;
        assert_eq!(f.received().await?, "\x1b[200~m-1\x1b[201~\r");
        assert!(record(&f)?.session.queue.is_empty());

        // Neither unsent text nor a state that nobody has reported is in the way.
        change(&f, |r| r.state_known = false)?;
        f.keys("half a sen").await?;
        let second = queue("m-2").await?;
        phone(&f, "queue", Some(&second), now.clone()).await?;
        assert!(f.received().await?.ends_with("\x1b[200~m-2\x1b[201~\r"));

        // A command in the terminal may have opened one that shows the cursor.
        let item = queue("m-4").await?;
        f.keys("\x03/model\r").await?;
        let refused = refusal(phone(&f, "queue", Some(&item), now.clone()).await).await?;
        assert_eq!(refused.0, "menu_unknown", "{refused:?}");
        f.keys("\x1b").await?;
        phone(&f, "queue", Some(&item), now.clone()).await?;
        assert!(f.received().await?.contains("m-4"));

        // A dialog that was reported is one, whatever the cursor says.
        let third = queue("m-3").await?;
        f.mesh.dialogs.lock().unwrap().report(
            id,
            axon_providers::NormalizedHookEventType::Permission,
            &json!({"tool_name": "Bash"}),
        );
        let refused = refusal(phone(&f, "queue", Some(&third), now).await).await?;
        assert_eq!(refused.0, "menu_open", "{refused:?}");
        assert!(!f.received().await?.contains("m-3"));
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn an_agent_whose_menus_cannot_be_seen_is_not_written_to() -> Result<()> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    change(&f, |r| r.state_known = false)?;
    assert_eq!(record(&f)?.session.provider, ProviderId::Claude);
    let send = async || phone(&f, "send-now", None, json!({"text": "go"})).await;
    let refused = refusal(send().await).await?;
    assert_eq!(refused.0, "menu_unknown", "{refused:?}");
    assert_eq!(f.received().await?, "");
    // Its hooks work, so they tell of a menu.
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    change(&f, |r| r.state_known = false)?;
    send().await?;
    assert!(f.received().await?.contains("go"));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn what_the_user_has_queued_goes_into_the_new_conversation() -> Result<()> {
    let f = unreported("agy").await?;
    change(&f, |r| {
        r.state_known = true;
        r.session.status = SessionStatus::Running;
    })?;
    let body = json!({"text": "later", "messageId": "m-1"});
    let result = phone(&f, "prompt", None, body).await?;
    assert_eq!(result["deliveryApplied"], "queued");
    // As the scan does when it finds another conversation.
    change(&f, |r| {
        r.run_id = "next".into();
        r.native_session_id = "3".into();
        r.state_known = false;
        r.session.status = SessionStatus::Idle;
    })?;
    assert_eq!(record(&f)?.session.queue.len(), 1);
    let queue = DispatchService::new(f.mesh.store.clone());
    assert_eq!(queue.pending(&f.pane.pane_key)?.len(), 1);

    f.mesh.unreported_quiet_ms.store(300, Relaxed);
    state(&f).await;
    sleep(Duration::from_millis(400)).await;
    assert!(f.mesh.deliver_pane(&f.pane.pane_key, &[]).await?);
    assert_eq!(f.received().await?, "\x1b[200~later\x1b[201~\r");
    let session = &record(&f)?.session;
    assert!(session.queue.is_empty());
    let timeline = axon_dispatch::TimelineService::new(f.mesh.store.clone());
    let items = timeline.list(&session.id, None, 10)?;
    assert_eq!(items.iter().map(|i| &*i.id).collect::<Vec<_>>(), ["m-1"]);
    f.close().await;
    Ok(())
}
