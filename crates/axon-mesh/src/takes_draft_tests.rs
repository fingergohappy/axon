//! What clients are told of the text in the input box before a message is sent.
use std::{
    sync::atomic::Ordering::Relaxed,
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_dispatch::DispatchService;
use axon_proto::v1::{Attachment, AttachmentKind, SessionStatus, WaitsFor};
use serde_json::{Value, json};

use crate::{
    agent_fixture::AgentFixture,
    box_tests::{first, send_first, types},
    way_out_tests::{AGENTS, deliver, has_reported, phone, record, resting, send},
};

/// Looks at the queue once, sends nothing, and returns what clients are told.
async fn held(f: &AgentFixture) -> Result<(Option<WaitsFor>, bool)> {
    assert!(!deliver(f).await?);
    let first = record(f)?.session.queue.remove(0);
    Ok((first.waits_for, first.takes_draft))
}

#[tokio::test]
async fn it_is_told_whether_the_text_would_go_along() -> Result<()> {
    for program in AGENTS {
        for is_past in [false, true] {
            let f = resting(program).await?;
            let _reader = is_past.then(|| f.mesh.mailboxes.full_reader(&f.pane.instance_id));
            types(&f, "half a thought").await?;
            send(&f, "one", "queue").await?;
            DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
            let told = (Some(WaitsFor::Other), !is_past);
            assert_eq!(held(&f).await?, told, "{program}");
            f.close().await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_paused_queue_tells_of_text_in_the_box() -> Result<()> {
    let f = resting("codex").await?;
    send(&f, "one", "queue").await?;
    let service = DispatchService::new(f.mesh.store.clone());
    service.pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    let told = |since: i64| -> Result<Vec<serde_json::Value>> {
        let events = f.mesh.store.events_after(since, 100)?.events.into_iter();
        let events = events.filter(|e| e.event_type == "session.upsert");
        Ok(events
            .map(|e| e.payload["session"]["queue"][0]["takesDraft"].clone())
            .collect())
    };
    let since = f.mesh.store.cursor()?.seq;
    types(&f, "half").await?;
    for _ in 0..2 {
        assert_eq!(held(&f).await?, (Some(WaitsFor::Other), true));
    }
    assert_eq!(told(since)?, [json!(true)], "once");
    let since = f.mesh.store.cursor()?.seq;
    types(&f, "\x15").await?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    assert_eq!(told(since)?, [json!(null)]);
    // Without a pause it says the same.
    types(&f, "half").await?;
    service.resume(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Typing), true));
    f.close().await;
    Ok(())
}

/// Esc puts the prompt back that it has stopped, and nobody has typed it.
#[tokio::test]
async fn a_prompt_that_was_given_back_goes_along_too() -> Result<()> {
    for (program, takes) in [("claude", true), ("codex", true), ("agy", false)] {
        let f = resting(program).await?;
        send(&f, "one", "queue").await?;
        DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
        assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false), "{program}");
        let id = &f.pane.instance_id;
        f.mesh
            .drafts
            .lock()
            .unwrap()
            .get_mut(id)
            .unwrap()
            .interrupted = true;
        assert_eq!(held(&f).await?, (Some(WaitsFor::Other), takes), "{program}");
        f.close().await;
    }
    Ok(())
}

/// Codex takes a message during its turn past the box, but one that ends the turn
/// only from there.
#[tokio::test]
async fn one_of_two_buttons_is_enough_to_ask_first() -> Result<()> {
    let f = resting("codex").await?;
    let _reader = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    types(&f, "half ").await?;
    send(&f, "one", "queue").await?;
    DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    f.report(SessionStatus::Running)?;
    let (record, id) = (record(&f)?, &f.pane.instance_id);
    let is_past = async |interrupt| {
        let way = f.mesh.way_past_box(&record, "one", interrupt).await;
        anyhow::Ok(way?.is_some())
    };
    assert_eq!((is_past(false).await?, is_past(true).await?), (true, false));
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), true));

    // Nothing can be sent while it asks something.
    f.report(SessionStatus::Waiting)?;
    assert!(!held(&f).await?.1);
    f.report(SessionStatus::Running)?;
    assert!(held(&f).await?.1);
    // What is typed for a dialog is not in the box.
    types(&f, "\x15").await?;
    f.report(SessionStatus::Waiting)?;
    types(&f, "an answer").await?;
    f.report(SessionStatus::Running)?;
    assert!(f.mesh.input_draft(id).await?.has_text);
    assert!(!held(&f).await?.1);
    f.close().await;
    Ok(())
}

/// The way was there when the user was asked, or not asked.
#[tokio::test]
async fn a_way_that_fails_takes_no_text_along_unasked() -> Result<()> {
    for (action, is_asked) in [
        ("interrupt", false),
        ("interrupt", true),
        ("send_now", false),
        ("send_now", true),
    ] {
        let what = format!("{action} {is_asked}");
        let f = resting("claude").await?;
        let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
        // It takes the message and says nothing.
        let reader = f.mesh.mailboxes.silent_reader(id);
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        if is_asked {
            let service = DispatchService::new(f.mesh.store.clone());
            service.note_wait(key, WaitsFor::Turn, true)?;
        }
        let sent = send_first(&f, action).await;
        assert!(reader.await?, "{what}");
        let received = f.received().await?;
        // The turn has ended all the same.
        let esc = if action == "interrupt" { "\x1b" } else { "" };
        if is_asked {
            sent?;
            let expected = format!("half {esc}\x1b[200~one\x1b[201~\r");
            assert_eq!(received, expected, "{what}");
        } else {
            let error = sent.unwrap_err().to_string();
            let expected = match action {
                "interrupt" => "unsent text",
                _ => "delivery deferred",
            };
            assert!(error.contains(expected), "{what}: {error}");
            assert_eq!(received, format!("half {esc}"), "{what}");
        }
        f.close().await;
    }
    Ok(())
}

/// It is there again as soon as it has failed, so it looks as if there was a way.
#[tokio::test]
async fn a_broken_plugin_that_comes_back_does_not_hold_up_the_user() -> Result<()> {
    for action in ["interrupt", "send_now"] {
        let f = resting("claude").await?;
        let id = &f.pane.instance_id;
        let reader = f.mesh.mailboxes.silent_reader(id);
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        assert!(!held(&f).await?.1, "{action}");
        assert!(send_first(&f, action).await.is_err(), "{action}");
        assert!(reader.await?, "{action}");
        let _again = f.mesh.mailboxes.silent_reader(id);
        // Now it is known that the text would go along, and the user says yes.
        assert!(held(&f).await?.1, "{action}");
        send_first(&f, action).await?;
        let received = f.received().await?;
        assert!(received.ends_with("\x1b[200~one\x1b[201~\r"), "{action}");
        f.close().await;
    }
    Ok(())
}

/// The plugin has gone between the last look and the click.
#[tokio::test]
async fn a_way_that_is_gone_takes_no_text_along_unasked() -> Result<()> {
    let f = resting("claude").await?;
    let (id, service) = (
        &f.pane.instance_id,
        DispatchService::new(f.mesh.store.clone()),
    );
    let reader = f.mesh.mailboxes.silent_reader(id);
    types(&f, "half ").await?;
    send(&f, "one", "queue").await?;
    service.pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    reader.abort();
    let _ = reader.await;
    let error = send_first(&f, "send_now").await.unwrap_err();
    assert!(error.to_string().contains("unsent text"), "{error}");
    assert_eq!(f.received().await?, "half ");
    // Then the user is asked.
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), true));
    send_first(&f, "send_now").await?;
    assert_eq!(f.received().await?, "half \x1b[200~one\x1b[201~\r");
    f.close().await;
    Ok(())
}

/// Clients are told of the first message only, until another one is refused.
#[tokio::test]
async fn a_message_behind_the_first_can_be_sent_too() -> Result<()> {
    let f = resting("codex").await?;
    types(&f, "half ").await?;
    f.report(SessionStatus::Running)?;
    for text in ["one", "two"] {
        send(&f, text, "queue").await?;
    }
    held(&f).await?;
    let told = || -> Result<Vec<bool>> {
        let queue = record(&f)?.session.queue;
        Ok(queue.iter().map(|q| q.takes_draft).collect())
    };
    assert_eq!(told()?, [true, false]);
    let second = record(&f)?.session.queue[1].id.clone();
    let now = json!({"action": "interrupt"});
    let error = phone(&f, "queue", Some(&second), now.clone()).await;
    assert!(error.unwrap_err().to_string().contains("unsent text"));
    // It stays told while the queue is looked at again.
    f.report(SessionStatus::Idle)?;
    held(&f).await?;
    assert_eq!(told()?, [true, true]);
    phone(&f, "queue", Some(&second), now).await?;
    assert!(f.received().await?.ends_with("\x1b[200~two\x1b[201~\r"));
    f.close().await;
    Ok(())
}

/// The agent does not say that the user has refused what it asked, but Axon knows.
#[tokio::test]
async fn it_is_told_after_esc_has_closed_a_request() -> Result<()> {
    let f = resting("codex").await?;
    types(&f, "half ").await?;
    send(&f, "one", "queue").await?;
    DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
    f.report(SessionStatus::Waiting)?;
    // Until then, what is typed is an answer.
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    let error = send_first(&f, "interrupt").await.unwrap_err();
    assert!(error.to_string().contains("unsent text"), "{error}");
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), true));
    send_first(&f, "interrupt").await?;
    assert!(f.received().await?.ends_with("\x1b[200~one\x1b[201~\r"));
    f.close().await;
    Ok(())
}

/// What the last daemon has stored counts from the first look.
#[tokio::test]
async fn text_from_before_a_restart_goes_along_too() -> Result<()> {
    for given_back in [false, true] {
        let mut f = resting("claude").await?;
        if given_back {
            let id = &f.pane.instance_id;
            f.mesh.settle_input(id, |d| d.interrupted = true)?;
        } else {
            types(&f, "half ").await?;
        }
        send(&f, "one", "queue").await?;
        DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
        f.restart().await?;
        // Until then, that could be a menu.
        has_reported(&f, "claude")?;
        f.report(SessionStatus::Idle)?;
        let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
        // Nothing else has looked at the box yet.
        f.mesh.drafts.lock().unwrap().clear();
        let error = send_first(&f, "send_now").await.unwrap_err();
        assert!(error.to_string().contains("unsent text"), "{error}");
        f.mesh.drafts.lock().unwrap().clear();
        let id = Some(id.clone());
        f.mesh.note_first(key, WaitsFor::Other, id).await?;
        assert!(record(&f)?.session.queue[0].takes_draft, "{given_back}");
        f.close().await;
    }
    Ok(())
}

/// Clients see `/api fails`, and the agent gets where the picture is.
#[tokio::test]
async fn a_message_with_a_file_is_no_command() -> Result<()> {
    let f = resting("claude").await?;
    let _reader = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    types(&f, "half ").await?;
    let picture = Attachment {
        id: "a".into(),
        kind: AttachmentKind::Image,
        name: "a.png".into(),
        mime_type: "image/png".into(),
        size: 1,
        url: "/a.png".into(),
        local_path: "/tmp/a.png".into(),
        width: None,
        height: None,
        created_at: chrono::Utc::now(),
        source: None,
    };
    let message = crate::interaction::Message {
        text: "/api fails".into(),
        attachments: vec![picture],
        ..Default::default()
    };
    crate::interaction::deliver(&f.mesh, record(&f)?, message, "queue".into()).await?;
    assert_eq!(record(&f)?.session.queue[0].text, "/api fails");
    DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    f.close().await;
    Ok(())
}

/// A message can wait for hours, and the queue is looked at all the time.
#[tokio::test]
async fn the_way_is_looked_for_once_as_long_as_nothing_changes() -> Result<()> {
    let f = resting("codex").await?;
    send(&f, "one", "queue").await?;
    DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
    let looks = || f.mesh.looks_for_a_way.load(Relaxed);
    for _ in 0..3 {
        held(&f).await?;
    }
    assert_eq!(looks(), 0, "nothing is in the box");
    types(&f, "half ").await?;
    for _ in 0..5 {
        assert!(held(&f).await?.1);
    }
    types(&f, "a thought").await?;
    assert!(held(&f).await?.1);
    assert_eq!(looks(), 1);
    f.report(SessionStatus::Running)?;
    for _ in 0..5 {
        held(&f).await?;
    }
    assert_eq!(looks(), 2);
    {
        let mut takes = f.mesh.takes.lock().unwrap();
        let known = takes.get_mut(&f.pane.instance_id).unwrap();
        known.at = Instant::now().checked_sub(Duration::from_secs(31)).unwrap();
    }
    held(&f).await?;
    assert_eq!(looks(), 3, "the agent need not report everything");
    f.close().await;
    Ok(())
}

fn at(f: &AgentFixture, point: &'static str, change: impl Future<Output = ()> + Send + 'static) {
    let mut pauses = f.mesh.pauses.lock().unwrap();
    pauses.insert(point, Box::pin(change));
}

/// The code of an error, or of why the message was put into the queue.
async fn code(sent: Result<Value>) -> Result<String> {
    let error = match sent {
        Ok(sent) => sent["refused"].clone(),
        Err(error) => {
            let response = crate::rest::failure(error);
            let body = axum::body::to_bytes(response.into_body(), 4096).await?;
            serde_json::from_slice::<Value>(&body)?["error"].clone()
        }
    };
    Ok(error["code"].as_str().unwrap_or_default().into())
}

async fn choose(f: &AgentFixture, action: &str, takes_draft: Value) -> Result<Value> {
    let item = first(f)?;
    let body = json!({"action": action, "takesDraft": takes_draft});
    phone(f, "queue", Some(&item), body).await
}

/// Another phone was told of the text, or this one will be in a moment.
#[tokio::test]
async fn nothing_is_pressed_for_a_client_that_has_not_asked() -> Result<()> {
    for (action, esc) in [("send_now", ""), ("cut_in", ""), ("interrupt", "\x1b")] {
        let f = resting("codex").await?;
        let (key, service) = (&f.pane.pane_key, DispatchService::new(f.mesh.store.clone()));
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        service.note_wait(key, WaitsFor::Typing, true)?;
        let refused = choose(&f, action, json!(false)).await;
        assert_eq!(code(refused).await?, "unsent_text", "{action}");
        assert_eq!(f.received().await?, "half ", "{action}");
        assert!(record(&f)?.session.queue[0].takes_draft, "{action}");
        // One request is enough once the user has agreed.
        choose(&f, action, json!(true)).await?;
        let sent = format!("half {esc}\x1b[200~one\x1b[201~\r");
        assert_eq!(f.received().await?, sent, "{action}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn the_word_of_the_client_counts_and_not_what_was_noted() -> Result<()> {
    let f = resting("codex").await?;
    types(&f, "half ").await?;
    f.report(SessionStatus::Running)?;
    send(&f, "one", "queue").await?;
    // Nobody was told yet, but the user has seen the text.
    choose(&f, "interrupt", json!(true)).await?;
    assert_eq!(f.received().await?, "half \x1b\x1b[200~one\x1b[201~\r");
    // Nothing in between counts as an older client.
    send(&f, "two", "queue").await?;
    let wrong = choose(&f, "interrupt", json!("no")).await;
    assert_eq!(code(wrong).await?, "bad_request");
    assert_eq!(record(&f)?.session.queue.len(), 1);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_new_message_can_say_that_too() -> Result<()> {
    for (delivery, esc) in [("cut_in", ""), ("interrupt", "\x1b")] {
        let f = resting("codex").await?;
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        let prompt = async |text: &str, takes_draft: bool| {
            let body = json!({"text": text, "delivery": delivery, "messageId": text,
                "takesDraft": takes_draft});
            phone(&f, "prompt", None, body).await
        };
        let sent = prompt("one", false).await?;
        assert_eq!(sent["deliveryApplied"], "queued", "{delivery}");
        assert_eq!(sent["queuedItem"]["takesDraft"], true, "{delivery}");
        assert_eq!(
            sent["session"]["queue"][0]["takesDraft"], true,
            "{delivery}"
        );
        assert_eq!(code(Ok(sent)).await?, "unsent_text", "{delivery}");
        assert!(record(&f)?.session.queue[0].takes_draft, "{delivery}");
        assert_eq!(f.received().await?, "half ", "{delivery}");
        prompt("two", true).await?;
        let sent = format!("half {esc}\x1b[200~two\x1b[201~\r");
        assert_eq!(f.received().await?, sent, "{delivery}");
        f.close().await;
    }
    // Here nothing is kept.
    let f = resting("codex").await?;
    types(&f, "half ").await?;
    let now = async |takes_draft: bool| {
        let body = json!({"text": "one", "takesDraft": takes_draft});
        phone(&f, "send-now", None, body).await
    };
    assert_eq!(code(now(false).await).await?, "unsent_text");
    assert!(record(&f)?.session.queue.is_empty());
    assert_eq!(f.received().await?, "half ");
    now(true).await?;
    assert_eq!(f.received().await?, "half \x1b[200~one\x1b[201~\r");
    f.close().await;
    Ok(())
}

/// The box was empty when the daemon looked first.
#[tokio::test]
async fn text_that_is_typed_meanwhile_stays_too() -> Result<()> {
    for (point, pressed) in [("before the lock", ""), ("after Esc", "\x1b")] {
        let f = resting("codex").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        let (mesh, id) = (f.mesh.clone(), f.pane.instance_id.clone());
        at(&f, point, async move {
            mesh.note_input(&id, b"half").await.unwrap();
        });
        let refused = choose(&f, "interrupt", json!(false)).await;
        assert!(f.mesh.pauses.lock().unwrap().is_empty(), "{point}");
        assert_eq!(code(refused).await?, "unsent_text", "{point}");
        assert_eq!(f.received().await?, pressed, "{point}");
        assert!(record(&f)?.session.queue[0].takes_draft, "{point}");
        f.close().await;
    }
    Ok(())
}

/// The user has pressed Esc, and what they had sent is in the box again.
#[tokio::test]
async fn a_prompt_that_was_given_back_stays_too() -> Result<()> {
    for action in ["send_now", "cut_in", "interrupt"] {
        let f = resting("claude").await?;
        let id = &f.pane.instance_id;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        f.mesh.settle_input(id, |d| d.interrupted = true)?;
        let refused = choose(&f, action, json!(false)).await;
        assert_eq!(code(refused).await?, "unsent_text", "{action}");
        assert_eq!(f.received().await?, "", "{action}");
        let session = record(&f)?.session;
        assert!(session.queue[0].takes_draft, "{action}");
        f.close().await;
    }
    // Pressed while the daemon was about to.
    let f = resting("claude").await?;
    f.report(SessionStatus::Running)?;
    send(&f, "one", "queue").await?;
    let (mesh, id) = (f.mesh.clone(), f.pane.instance_id.clone());
    at(&f, "before the lock", async move {
        mesh.settle_input(&id, |d| d.interrupted = true).unwrap();
    });
    let refused = choose(&f, "interrupt", json!(false)).await;
    assert_eq!(code(refused).await?, "unsent_text");
    assert_eq!(f.received().await?, "");
    f.close().await;

    // The message had a way of its own, which has failed.
    let f = resting("claude").await?;
    let reader = f.mesh.mailboxes.silent_reader(&f.pane.instance_id);
    f.mesh
        .settle_input(&f.pane.instance_id, |d| d.interrupted = true)?;
    let body = json!({"text": "one", "delivery": "interrupt", "messageId": "one",
        "takesDraft": false});
    f.report(SessionStatus::Running)?;
    let sent = phone(&f, "prompt", None, body).await?;
    assert!(reader.await?);
    assert_eq!(sent["queuedItem"]["takesDraft"], true, "{sent}");
    assert_eq!(sent["session"]["queue"][0]["takesDraft"], true, "{sent}");
    assert_eq!(code(Ok(sent)).await?, "unsent_text");
    f.close().await;
    Ok(())
}

/// Nothing goes along then, so there is nothing to ask.
#[tokio::test]
async fn a_message_past_the_box_needs_no_question() -> Result<()> {
    for action in ["send_now", "interrupt"] {
        let f = resting("claude").await?;
        let inbox = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        choose(&f, action, json!(false)).await?;
        assert_eq!(inbox.lock().unwrap()[0].0, "one", "{action}");
        assert_eq!(f.received().await?, "half ", "{action}");
        f.close().await;
    }
    // If that way fails, the text stays and the turn goes on.
    let f = resting("claude").await?;
    let reader = f.mesh.mailboxes.silent_reader(&f.pane.instance_id);
    types(&f, "half ").await?;
    f.report(SessionStatus::Running)?;
    send(&f, "one", "queue").await?;
    let refused = choose(&f, "interrupt", json!(false)).await;
    assert!(reader.await?);
    assert_eq!(code(refused).await?, "unsent_text");
    assert_eq!(f.received().await?, "half ");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_answer_that_somebody_types_is_not_thrown_away_unasked() -> Result<()> {
    let f = resting("codex").await?;
    send(&f, "one", "queue").await?;
    f.report(SessionStatus::Waiting)?;
    types(&f, "an answer").await?;
    let refused = choose(&f, "interrupt", json!(false)).await;
    assert_eq!(code(refused).await?, "unsent_text");
    assert_eq!(f.received().await?, "an answer");
    // This could not be sent in any case, so nobody is asked for nothing.
    let refused = choose(&f, "send_now", json!(false)).await;
    assert_eq!(code(refused).await?, "menu_open");
    f.close().await;
    Ok(())
}

/// A client that says there is nothing is right most of the time.
#[tokio::test]
async fn an_empty_box_holds_nothing_up() -> Result<()> {
    for (action, esc) in [("send_now", ""), ("interrupt", "\x1b")] {
        let f = resting("codex").await?;
        types(&f, "half\x15").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        choose(&f, action, json!(false)).await?;
        let sent = format!("half\x15{esc}\x1b[200~one\x1b[201~\r");
        assert_eq!(f.received().await?, sent, "{action}");
        f.close().await;
    }
    Ok(())
}
