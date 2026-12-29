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

use crate::{
    agent_fixture::AgentFixture, runtime::screen::STOPPED_QUIET, workers::gate::Sender::*,
};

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
        .gate(&f.pane.pane_key, &f.pane.instance_id, User)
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
    assert_eq!(state(&f).await, GateState::Waiting);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_command_counts_from_before_it_was_written() -> Result<()> {
    let f = unreported("agy").await?;
    f.mesh.unreported_quiet_ms.store(3_600_000, Relaxed);
    let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
    change(&f, |r| r.state_known = true)?;
    let gate = f.mesh.gate_settled(key, id, User).await;
    let mode = DispatchDeliveryMode::Auto;
    let send = f.mesh.inject_prompt(key, &gate, "/new", mode, User);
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
    for program in ["agy", "codex", "pi"] {
        let f = unreported(program).await?;
        f.mesh.unreported_quiet_ms.store(300, Relaxed);
        let id = &f.pane.instance_id;
        let sent = |opens_menu: bool| {
            let now = Utc::now();
            f.mesh.last_sent.lock().unwrap().insert(id.clone(), now);
            let mut drafts = f.mesh.drafts.lock().unwrap();
            if let Some(draft) = drafts.get_mut(id) {
                draft.commanded = opens_menu.then_some(now);
            }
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

        let measured = program != "pi";
        if measured {
            f.draw(MENU).await?;
            assert_eq!(settled().await, GateState::Waiting, "{program}: a menu");
            f.draw(READY).await?;
        }
        assert_eq!(settled().await, GateState::Idle);
        change(&f, |r| r.session.status = SessionStatus::Waiting)?;
        assert_eq!(settled().await, GateState::Waiting);
        change(&f, |r| r.session.status = SessionStatus::Idle)?;

        // Where the cursor does not tell, a menu that asks something or was
        // opened by a command has to be ruled out.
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
            .insert(id.clone(), Utc::now());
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
        // But the user has to know that the text goes along.
        assert!(
            phone(&f, "queue", Some(&second), now.clone())
                .await
                .is_err()
        );
        assert!(record(&f)?.session.queue[0].takes_draft);
        phone(&f, "queue", Some(&second), now.clone()).await?;
        assert!(f.received().await?.ends_with("\x1b[200~m-2\x1b[201~\r"));

        // The cursor also tells that a command has left no menu open.
        let item = queue("m-4").await?;
        f.keys("\x03/model\r").await?;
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
    assert_eq!(record(&f)?.session.provider, ProviderId::Claude);
    let send = async || phone(&f, "send-now", None, json!({"text": "go"})).await;
    // Its session file can tell that it is idle or works, but not that it asks.
    for state_known in [true, false] {
        change(&f, |r| r.state_known = state_known)?;
        let refused = refusal(send().await).await?;
        assert_eq!(refused.0, "menu_unknown", "{state_known}: {refused:?}");
    }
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

#[tokio::test]
async fn a_command_from_the_phone_may_have_opened_a_menu() -> Result<()> {
    let f = AgentFixture::new().await?;
    let id = &f.pane.instance_id;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.report(SessionStatus::Idle)?;
    let send = async |text: &str| {
        let result = phone(&f, "send-now", None, json!({"text": text})).await;
        // The state stays known.
        f.report(SessionStatus::Idle)?;
        result
    };
    // The user wants it sent, so the menu goes.
    send("/model").await?;
    send("one").await?;

    // What reaches the agent past its input box closes nothing.
    send("/model").await?;
    let message = f.mesh.mailboxes.reader(id);
    let request = f.dispatch("reply-1", DispatchDeliveryMode::Queue)?;
    f.mesh.submit(&request).await?;
    assert!(f.mesh.deliver_pane(&f.pane.pane_key, &[]).await?);
    assert!(message.await?.is_some());
    f.report(SessionStatus::Idle)?;
    send("two").await?;

    send("/model").await?;
    f.keys("\x1b").await?;
    send("three").await?;

    // Nor is one open once a turn has begun.
    send("/model").await?;
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "go"}))?;
    send("five").await?;

    let received = f.received().await?.replace("\x1b[201~\r", "");
    let received: Vec<_> = received.split("\x1b[200~").collect();
    let expected = [
        "",
        "/model\x1b",
        "one",
        "/model\x1b",
        "two",
        "/model",
        "three",
        "/model",
        "five",
    ];
    assert_eq!(received, expected);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn nothing_is_typed_into_a_menu_that_the_agent_does_not_report() -> Result<()> {
    for (program, old_shim) in [("codex", false), ("agy", false), ("codex", true)] {
        let f = unreported(program).await?;
        f.mesh.old_shims.store(old_shim, Relaxed);
        change(&f, |r| r.state_known = true)?;
        f.draw(MENU).await?;
        let request = f.dispatch("first", DispatchDeliveryMode::Safe)?;
        let status = f.mesh.submit(&request).await?.status;
        assert_eq!(status, axon_proto::v2::DispatchStatus::Queued);
        let body = json!({"text": "second", "messageId": "m-1"});
        let result = phone(&f, "prompt", None, body).await?;
        assert_eq!(result["deliveryApplied"], "queued", "{result}");
        let deliver = async || f.mesh.deliver_pane(&f.pane.pane_key, &[]).await;
        assert!(!deliver().await?);
        assert_eq!(f.received().await?, "", "{program} {old_shim}");
        // It goes on by itself.
        f.draw(READY).await?;
        assert!(deliver().await?);
        assert!(f.received().await?.contains("first"));
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn enter_is_not_pressed_in_a_menu_that_opened_during_a_delivery() -> Result<()> {
    for old_shim in [false, true] {
        let f = unreported("codex").await?;
        f.mesh.old_shims.store(old_shim, Relaxed);
        change(&f, |r| r.state_known = true)?;
        let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
        let gate = f.mesh.gate(key, id, User).await;
        assert_eq!(gate.state, GateState::Idle);
        let mode = DispatchDeliveryMode::Auto;
        let send = f.mesh.inject_prompt(key, &gate, "hello", mode, User);
        let open = async {
            while !f.received_now()?.contains("hello") {
                sleep(Duration::from_millis(1)).await;
            }
            f.draw(MENU).await
        };
        let (_, opened) = tokio::join!(send, open);
        opened?;
        let received = f.received().await?;
        assert!(!received.ends_with('\r'), "{old_shim}: {received:?}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn an_agent_that_waits_for_the_user_gets_nothing() -> Result<()> {
    let f = unreported("agy").await?;
    change(&f, |r| r.session.status = SessionStatus::Waiting)?;
    assert!(!record(&f)?.state_known);
    let send = async || phone(&f, "send-now", None, json!({"text": "go"})).await;
    let refused = refusal(send().await).await?;
    assert_eq!(refused.0, "menu_open", "{refused:?}");
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn pi_may_ask_something_once_its_conversation_has_begun() -> Result<()> {
    let f = unreported("pi").await?;
    let send = async |text: &str| phone(&f, "send-now", None, json!({"text": text})).await;
    send("one").await?;
    for state_known in [true, false] {
        change(&f, |r| {
            r.transcript_path = "/s/2.jsonl".into();
            r.state_known = state_known;
            r.session.status = SessionStatus::Idle;
        })?;
        let refused = refusal(send("two").await).await?;
        assert_eq!(refused.0, "menu_unknown", "{state_known}: {refused:?}");
    }
    let kind = axon_providers::NormalizedHookEventType::UserPrompt;
    let id = &f.pane.instance_id;
    f.mesh
        .note_prompt_report(id, ProviderId::Pi, kind, &json!({}))?;
    send("three").await?;
    let received = f.received().await?;
    assert!(received.contains("one") && received.contains("three"));
    assert!(!received.contains("two"), "{received:?}");
    f.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_has_arrived_is_not_reported_as_failed() -> Result<()> {
    // `/new` begins another run and `/quit` ends the agent before the daemon
    // hears that Enter was written. A race again, so there are some attempts.
    for command in ["/new", "/quit"] {
        let f = unreported("agy").await?;
        let sessions = SessionService::new(f.mesh.store.clone());
        for attempt in 0..5 {
            change(&f, |r| {
                r.active = true;
                r.state_known = true;
                r.session.status = SessionStatus::Idle;
            })?;
            let before = f.received().await?.len();
            let body = json!({"text": command, "messageId": format!("m-{attempt}")});
            let begin = async {
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while !f.received_now()?[before..].ends_with('\r') {
                    anyhow::ensure!(std::time::Instant::now() < deadline, "no Enter");
                    tokio::task::yield_now().await;
                }
                let id = f.pane.instance_id.as_str();
                let mut now = sessions.by_instance(id)?.expect("a session");
                match command {
                    "/new" => now.run_id = format!("next-{attempt}"),
                    _ => now.active = false,
                }
                Ok(sessions.upsert(&now)?)
            };
            let (sent, began) = tokio::join!(phone(&f, "prompt", None, body), begin);
            began?;
            assert_eq!(sent?["deliveryApplied"], "sent", "{command} {attempt}");
        }
        f.close().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_did_not_arrive_waits_in_the_next_conversation() -> Result<()> {
    // Another run begins between the claim and the write, so nothing is written.
    // That is a race, which this may lose now and then.
    for attempt in 0..20 {
        let f = unreported("agy").await?;
        change(&f, |r| r.state_known = true)?;
        let sessions = SessionService::new(f.mesh.store.clone());
        let id = f.pane.instance_id.clone();
        let begin = tokio::task::spawn_blocking(move || -> Result<()> {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let mut now = sessions.by_instance(id.as_str())?.expect("a session");
                if !now.session.queue.is_empty() {
                    now.run_id = "next".into();
                    return Ok(sessions.upsert(&now)?);
                }
                anyhow::ensure!(std::time::Instant::now() < deadline, "never queued");
            }
        });
        let body = json!({"text": "later", "messageId": "m-1"});
        let sent = phone(&f, "prompt", None, body).await;
        begin.await??;
        let was_written = !f.received().await?.is_empty();
        let applied = sent?["deliveryApplied"].clone();
        let waits = record(&f)?.session.queue.len();
        f.close().await;
        if !was_written {
            assert_eq!((applied, waits), (json!("queued"), 1), "{attempt}");
            return Ok(());
        }
    }
    panic!("the message was always faster");
}

#[tokio::test]
async fn another_process_in_the_pane_gets_nothing_that_was_meant_for_the_last() -> Result<()> {
    let f = unreported("agy").await?;
    let now = record(&f)?;
    assert!(!now.process.is_empty(), "the scan notes it");
    change(&f, |r| {
        r.state_known = true;
        r.session.status = SessionStatus::Running;
    })?;
    let body = json!({"text": "later", "messageId": "m-1"});
    phone(&f, "prompt", None, body).await?;
    assert_eq!(record(&f)?.session.queue.len(), 1);
    // The same process: nothing is lost.
    f.mesh.sample_screen(f.pane.clone()).await?;
    assert_eq!(record(&f)?.session.queue.len(), 1);

    // As if it had been written for one that ran there before.
    change(&f, |r| r.process.clear())?;
    change(&f, |r| r.process = "1:1".into())?;
    assert_eq!(record(&f)?.session.queue.len(), 1);
    f.mesh.unreported_quiet_ms.store(0, Relaxed);
    let deliver = async || f.mesh.deliver_pane(&f.pane.pane_key, &[]).await;
    assert_eq!(state(&f).await, GateState::Unknown, "not before the scan");
    assert!(!deliver().await?);
    f.mesh.sample_screen(f.pane.clone()).await?;
    let next = record(&f)?;
    assert_eq!(next.process, now.process);
    assert_ne!(next.run_id, now.run_id);
    assert!(next.session.queue.is_empty());
    let queue = DispatchService::new(f.mesh.store.clone());
    assert!(queue.pending(&f.pane.pane_key)?.is_empty());
    deliver().await?;
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_old_shim_is_asked_only_after_new_output() -> Result<()> {
    let f = unreported("agy").await?;
    let taken = || f.mesh.snapshots.swap(0, Relaxed);
    for _ in 0..3 {
        state(&f).await;
    }
    assert_eq!(taken(), 0, "a new one tells it with the processes");
    f.draw(MENU).await?;
    state(&f).await;
    assert_eq!(taken(), 0, "nor to look again");

    f.mesh.old_shims.store(true, Relaxed);
    f.draw(READY).await?;
    for _ in 0..3 {
        state(&f).await;
    }
    assert_eq!(taken(), 1);
    // Nothing is drawn while the menu is open, so there is nothing to look for.
    f.draw(MENU).await?;
    for _ in 0..3 {
        assert_eq!(state(&f).await, GateState::Waiting);
    }
    assert_eq!(taken(), 1);
    // It works, so nothing will be written.
    change(&f, |r| {
        r.state_known = true;
        r.session.status = SessionStatus::Running;
    })?;
    f.draw(READY).await?;
    state(&f).await;
    assert_eq!(taken(), 0);
    f.close().await;

    let f = AgentFixture::new().await?;
    f.mesh.old_shims.store(true, Relaxed);
    f.draw(READY).await?;
    f.report(SessionStatus::Idle)?;
    change(&f, |r| r.state_known = false)?;
    state(&f).await;
    assert_eq!(f.mesh.snapshots.load(Relaxed), 0, "it would tell nothing");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn silence_during_a_turn_is_enough_for_the_user_but_not_for_a_task() -> Result<()> {
    let f = unreported("agy").await?;
    f.mesh.unreported_quiet_ms.store(300, Relaxed);
    change(&f, |r| r.session.status = SessionStatus::Running)?;
    let request = f.dispatch("task", DispatchDeliveryMode::Safe)?;
    f.mesh.submit(&request).await?;
    let deliver = async || f.mesh.deliver_pane(&f.pane.pane_key, &[]).await;
    let quiet = || sleep(Duration::from_millis(400));
    deliver().await?;
    quiet().await;
    assert!(!deliver().await?);
    assert_eq!(f.received().await?, "");

    // The user's own message goes past it.
    let body = json!({"text": "mine", "messageId": "m-1", "deliveryMode": "queue"});
    phone(&f, "prompt", None, body).await?;
    quiet().await;
    assert!(deliver().await?);
    assert_eq!(f.received().await?, "\x1b[200~mine\x1b[201~\r");
    quiet().await;
    assert!(!deliver().await?, "the task still waits");

    change(&f, |r| r.session.status = SessionStatus::Idle)?;
    quiet().await;
    assert!(deliver().await?);
    assert!(f.received().await?.contains("work"));
    f.close().await;
    Ok(())
}
