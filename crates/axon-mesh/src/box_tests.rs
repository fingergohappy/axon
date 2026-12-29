//! What is left in the input box after a message has gone through it, and what
//! clients are told of the text there before.
use std::{
    sync::atomic::Ordering::Relaxed,
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_dispatch::DispatchService;
use axon_proto::v1::{SessionStatus, WaitsFor};
use axon_providers::NormalizedHookEventType::UserPrompt;
use serde_json::{Value, json};

use crate::{
    agent_fixture::AgentFixture,
    way_out_tests::{AGENTS, deliver, phone, provider, record, resting, send, soon},
};

/// Somebody types this in the terminal, where it arrives.
async fn types(f: &AgentFixture, text: &str) -> Result<()> {
    phone(f, "keys", None, json!({"text": text})).await?;
    f.mesh.db(|_| Ok(())).await
}

async fn holds_text(f: &AgentFixture) -> Result<bool> {
    let draft = f.mesh.input_draft(&f.pane.instance_id).await?;
    Ok(draft.has_text || draft.interrupted)
}

/// The agent reports a turn, as this one does it.
fn reports(f: &AgentFixture, program: &str, prompt: &str) -> Result<()> {
    let payload = match program {
        "claude" | "codex" => json!({"prompt": prompt}),
        _ => json!({}),
    };
    let id = &f.pane.instance_id;
    f.mesh
        .note_prompt_report(id, provider(program), UserPrompt, &payload)
}

/// Looks at the queue once, sends nothing, and returns what clients are told.
async fn held(f: &AgentFixture) -> Result<(Option<WaitsFor>, bool)> {
    assert!(!deliver(f).await?);
    let first = record(f)?.session.queue.remove(0);
    Ok((first.waits_for, first.takes_draft))
}

fn first(f: &AgentFixture) -> Result<String> {
    Ok(record(f)?.session.queue[0].id.clone())
}

/// The user has this one sent, whatever is in the box.
async fn send_first(f: &AgentFixture, action: &str) -> Result<Value> {
    phone(f, "queue", Some(&first(f)?), json!({"action": action})).await
}

async fn send_now(f: &AgentFixture, text: &str) -> Result<Value> {
    phone(f, "send-now", None, json!({"text": text})).await
}

#[tokio::test]
async fn a_report_of_the_message_tells_that_the_box_was_sent() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        types(&f, "half a thought ").await?;
        send(&f, "one", "queue").await?;
        send(&f, "two", "queue").await?;
        assert_eq!(held(&f).await?, (Some(WaitsFor::Typing), true), "{program}");
        send_first(&f, "send_now").await?;
        let sent = "half a thought \x1b[200~one\x1b[201~\r";
        assert_eq!(f.received().await?, sent, "{program}");
        // Enter alone does not tell what the agent has done with it.
        assert!(holds_text(&f).await?, "{program}");

        reports(&f, program, "half a thought one")?;
        f.mesh.starting.lock().unwrap().clear();
        f.report(SessionStatus::Idle)?;
        // The others do not say what they have got.
        let tells = matches!(program, "claude" | "codex");
        assert_eq!(holds_text(&f).await?, !tells, "{program}");
        // Then the next one needs no key in the terminal.
        assert_eq!(deliver(&f).await?, tells, "{program}");
        f.close().await;
    }
    Ok(())
}

/// Such as if Enter only has made a new line, or has chosen something.
#[tokio::test]
async fn another_report_does_not_empty_the_box() -> Result<()> {
    for program in ["claude", "codex"] {
        let f = resting(program).await?;
        types(&f, "half ").await?;
        send_now(&f, "C:\\dir\\").await?;
        reports(&f, program, "something else")?;
        assert!(holds_text(&f).await?, "{program}");
        // It may still come.
        reports(&f, program, "half C:\\dir\\")?;
        assert!(!holds_text(&f).await?, "{program}");
        f.close().await;
    }
    Ok(())
}

/// Nobody can say whether such a key came before Enter or after it.
#[tokio::test]
async fn any_key_before_the_report_leaves_the_box_as_it_was() -> Result<()> {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Key {
        /// Not written yet when the message begins.
        UnderWay,
        BeforeEnter,
        AfterEnter,
        /// The daemon presses it.
        Esc,
        /// `/tmux/panes/{id}/run` and the answers to questions.
        Raw,
    }
    for key in [
        Key::UnderWay,
        Key::BeforeEnter,
        Key::AfterEnter,
        Key::Esc,
        Key::Raw,
    ] {
        let f = resting("claude").await?;
        let (pane, id) = (&f.pane.pane_key, &f.pane.instance_id);
        types(&f, "half ").await?;
        let under_way = (key == Key::UnderWay).then(|| f.mesh.keys(id));
        let pressed = async {
            if key == Key::BeforeEnter {
                soon("the text", async {
                    while !f.received_now()?.contains("one") {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Ok(())
                })
                .await?;
                types(&f, "after").await?;
            }
            anyhow::Ok(())
        };
        let (sent, pressed) = tokio::join!(send_now(&f, "one"), pressed);
        sent?;
        pressed?;
        match key {
            Key::AfterEnter => types(&f, "after").await?,
            Key::Esc => {
                let esc = f.mesh.esc_key(pane, id).await;
                let last_key = f.mesh.last_key(id);
                assert!(f.mesh.write_esc(&esc, last_key).await?);
            }
            Key::Raw => crate::interaction::input(&f.mesh, pane, id, b"x").await?,
            _ => {}
        }
        reports(&f, "claude", "half one")?;
        assert!(holds_text(&f).await?, "{key:?}");
        drop(under_way);
        assert!(holds_text(&f).await?, "{key:?}");

        // That was only about this message.
        f.mesh.keys_under_way.lock().unwrap().clear();
        send_now(&f, "two").await?;
        reports(&f, "claude", "two")?;
        assert!(!holds_text(&f).await?, "{key:?}");
        f.close().await;
    }
    Ok(())
}

/// The client has left while its keys waited. They can still arrive for a while,
/// but that must not count for ever.
#[tokio::test]
async fn keys_of_a_client_that_has_left_do_not_stay_under_way() -> Result<()> {
    let f = resting("claude").await?;
    let id = &f.pane.instance_id;
    let write = f
        .mesh
        .write_keys(id, b"half ", std::future::pending::<Result<()>>());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), write)
            .await
            .is_err()
    );
    let under_way = || f.mesh.keys_under_way.lock().unwrap().get(id).cloned();
    let until = under_way().expect("the keys")[0].1;
    assert!(until <= Instant::now() + Duration::from_secs(10));
    send_now(&f, "one").await?;
    reports(&f, "claude", "half one")?;
    assert!(holds_text(&f).await?);

    // Nobody presses another key.
    f.mesh.keys_under_way.lock().unwrap().get_mut(id).unwrap()[0].1 = Instant::now();
    send_now(&f, "two").await?;
    assert_eq!(under_way(), None);
    reports(&f, "claude", "half two")?;
    assert!(!holds_text(&f).await?);

    // Those that were written are not there any more, nor are refused ones for long.
    types(&f, "x").await?;
    assert_eq!(under_way(), None);
    f.close().await;
    Ok(())
}

/// What became of a message says nothing about the next one, which goes past the
/// box. Agy does not report which prompt has begun a turn.
#[tokio::test]
async fn a_send_that_failed_does_not_empty_the_box_later() -> Result<()> {
    for program in ["codex", "agy"] {
        let f = resting(program).await?;
        let id = &f.pane.instance_id;
        types(&f, "half ").await?;
        for is_entered in [false, true] {
            let (number, _) = f.mesh.message_begins(id, "one").expect("a draft");
            f.mesh.message_ended(id, number, is_entered).await;
            {
                let mut drafts = f.mesh.drafts.lock().unwrap();
                let draft = drafts.get_mut(id).unwrap();
                (draft.interrupted, draft.dialog) = (true, Default::default());
                draft.passed = Some(draft.tracker.submits());
            }
            f.mesh
                .note_prompt_report(id, provider(program), UserPrompt, &json!({}))?;
            let drafts = f.mesh.drafts.lock().unwrap();
            assert!(drafts[id].interrupted, "{program} {is_entered}");
            assert!(drafts[id].tracker.holds_text(), "{program} {is_entered}");
        }
        f.close().await;
    }
    Ok(())
}

/// Something else reports a turn, and what was typed is still there.
#[tokio::test]
async fn a_message_past_the_box_leaves_what_is_in_it() -> Result<()> {
    let f = resting("claude").await?;
    let got = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    types(&f, "half a thought").await?;
    send(&f, "one", "queue").await?;
    // Nothing would go with it, so nobody has to be asked.
    DispatchService::new(f.mesh.store.clone()).pause(&f.pane.pane_key)?;
    assert_eq!(held(&f).await?, (Some(WaitsFor::Other), false));
    let now = json!({"action": "send_now"});
    phone(&f, "queue", Some(&first(&f)?), now).await?;
    f.received().await?;
    assert_eq!(got.lock().unwrap()[0].0, "one");
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "one"}))?;
    f.hook(json!({"hook_event_name": "Stop"}))?;
    assert_eq!(f.received().await?, "half a thought");
    assert!(holds_text(&f).await?);
    f.close().await;

    // Nor does a report alone empty it, whoever began that turn.
    for program in AGENTS {
        let f = resting(program).await?;
        types(&f, "half a thought").await?;
        let id = &f.pane.instance_id;
        for prompt in [json!({}), json!({"prompt": "from elsewhere"})] {
            f.mesh
                .note_prompt_report(id, provider(program), UserPrompt, &prompt)?;
        }
        assert!(holds_text(&f).await?, "{program}");
        f.close().await;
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
    for is_asked in [false, true] {
        let f = resting("claude").await?;
        let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
        // It takes the message and says nothing.
        let reader = f.mesh.mailboxes.failing_reader(id);
        types(&f, "half ").await?;
        f.report(SessionStatus::Running)?;
        send(&f, "one", "queue").await?;
        if is_asked {
            let service = DispatchService::new(f.mesh.store.clone());
            service.note_wait(key, WaitsFor::Turn, true)?;
        }
        let sent = send_first(&f, "interrupt").await;
        assert_eq!(reader.await?.as_deref(), Some("one"));
        let received = f.received().await?;
        // The turn has ended all the same.
        assert!(received.starts_with("half \x1b"), "{received:?}");
        if is_asked {
            sent?;
            assert!(received.ends_with("\x1b[200~one\x1b[201~\r"));
        } else {
            let error = sent.unwrap_err().to_string();
            assert!(error.contains("unsent text"), "{error}");
            assert_eq!(received, "half \x1b");
            f.report(SessionStatus::Idle)?;
            tokio::time::sleep(Duration::from_secs(3)).await;
            let (waits_for, takes_draft) = held(&f).await?;
            assert!(matches!(
                waits_for,
                Some(WaitsFor::Draft | WaitsFor::Typing)
            ));
            assert!(takes_draft);
        }
        f.close().await;
    }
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

/// `explain /model` is a prompt. Esc would end the turn that it begins.
#[tokio::test]
async fn a_command_behind_other_words_is_none() -> Result<()> {
    for (text, is_command) in [("", true), ("  ", true), ("explain ", false)] {
        let f = resting("claude").await?;
        if !text.is_empty() {
            types(&f, text).await?;
        }
        send_now(&f, "/model").await?;
        {
            let drafts = f.mesh.drafts.lock().unwrap();
            let draft = &drafts[&f.pane.instance_id];
            assert_eq!(draft.may_be_in_a_menu(), is_command, "{text:?}");
            // Only if it is certain, Esc may close what it has opened.
            assert_eq!(draft.phone_command.is_some(), text.is_empty(), "{text:?}");
        }
        f.close().await;
    }
    Ok(())
}
