//! What is left in the input box after a message has gone through it.
use std::time::{Duration, Instant};

use anyhow::Result;
use axon_proto::v1::SessionStatus;
use axon_providers::NormalizedHookEventType::UserPrompt;
use serde_json::{Value, json};

use crate::{
    agent_fixture::AgentFixture,
    way_out_tests::{AGENTS, deliver, has_reported, phone, provider, record, resting, send, soon},
};

/// Somebody types this in the terminal, where it arrives.
pub(super) async fn types(f: &AgentFixture, text: &str) -> Result<()> {
    if text.is_empty() {
        return Ok(());
    }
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

pub(super) fn first(f: &AgentFixture) -> Result<String> {
    Ok(record(f)?.session.queue[0].id.clone())
}

fn ago(seconds: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now() - chrono::Duration::seconds(seconds)
}

/// The last message was sent so many seconds ago.
fn sent_before(f: &AgentFixture, seconds: i64) {
    let mut last = f.mesh.last_sent.lock().unwrap();
    last.insert(f.pane.instance_id.clone(), ago(seconds));
}

/// The user has this one sent, whatever is in the box.
pub(super) async fn send_first(f: &AgentFixture, action: &str) -> Result<Value> {
    phone(f, "queue", Some(&first(f)?), json!({"action": action})).await
}

pub(super) async fn send_now(f: &AgentFixture, text: &str) -> Result<Value> {
    phone(f, "send-now", None, json!({"text": text})).await
}

#[tokio::test]
async fn a_report_of_the_message_tells_that_the_box_was_sent() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        types(&f, "half a thought ").await?;
        send(&f, "one", "queue").await?;
        send(&f, "two", "queue").await?;
        assert!(!deliver(&f).await?, "{program}");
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

/// These keys may leave the box empty, and nobody can tell. If the agent then has
/// got the message and nothing else, there was nothing else.
#[tokio::test]
async fn a_message_that_was_alone_in_the_box_leaves_it_empty() -> Result<()> {
    for program in ["claude", "codex"] {
        // Up, Right, Tab and Ctrl+R, and Ctrl+W after a word.
        for keys in ["\x1b[A", "\x1b[C", "\t", "\x12", "word\x17"] {
            for restarts in [false, true] {
                let mut f = resting(program).await?;
                let what = format!("{program} {keys:?} {restarts}");
                types(&f, keys).await?;
                if restarts {
                    // This one knows of nothing that was sent.
                    f.restart_at(ago(31)).await?;
                    has_reported(&f, program)?;
                    f.report(SessionStatus::Idle)?;
                } else {
                    sent_before(&f, 31);
                }
                send(&f, "one", "queue").await?;
                send(&f, "two", "queue").await?;
                assert!(!deliver(&f).await?, "{what}");
                send_first(&f, "send_now").await?;
                assert!(holds_text(&f).await?, "{what}");
                reports(&f, program, "one")?;
                assert!(!holds_text(&f).await?, "{what}");
                // Neither does the next daemon think so.
                let drafts = axon_dispatch::DraftService::new(f.mesh.store.clone());
                let stored = drafts.get(f.pane.instance_id.as_str())?;
                assert_eq!(stored, Default::default(), "{what}");

                f.mesh.starting.lock().unwrap().clear();
                f.report(SessionStatus::Idle)?;
                assert!(deliver(&f).await?, "{what}");
                f.close().await;
            }
        }
    }
    Ok(())
}

/// Then Enter has not sent this one, and the report is that of another one with
/// the same words, however late it comes.
#[tokio::test]
async fn the_same_words_do_not_empty_a_box_with_text() -> Result<()> {
    for (before, keys) in [
        ("", "half "),
        ("", "half\\"),
        ("", "/model"),
        ("", "half\x1b[D"),
        ("", "\x1b[Ahalf"),
        // What was there before the daemon started is unknown, this is not.
        ("\x1b[A", "x"),
    ] {
        let mut f = resting("claude").await?;
        types(&f, before).await?;
        f.restart_at(ago(31)).await?;
        has_reported(&f, "claude")?;
        f.report(SessionStatus::Idle)?;
        types(&f, keys).await?;
        send_now(&f, "好").await?;
        reports(&f, "claude", "好")?;
        assert!(holds_text(&f).await?, "{before:?} {keys:?}");
        f.close().await;
    }
    Ok(())
}

/// The report can be that of an earlier message with the same words, while Enter
/// has not sent this one.
#[tokio::test]
async fn the_same_words_do_not_count_soon_after_another_message() -> Result<()> {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Sent {
        Typed(&'static str),
        /// Esc has put it back into the box.
        Again,
        /// The dialog has just gone, which was not reported yet.
        AfterDialog,
        FromPhone,
        /// `/tmux/panes/{id}/run`
        Run,
    }
    use Sent::*;
    for sent in [
        Typed("好\r"),
        Typed("好\x1b[13u"),
        Typed("好\x1b[27;1;13~"),
        Again,
        AfterDialog,
        FromPhone,
        Run,
    ] {
        let f = resting("claude").await?;
        let status = match sent {
            Again => SessionStatus::Running,
            AfterDialog => SessionStatus::Waiting,
            _ => SessionStatus::Idle,
        };
        f.report(status)?;
        sent_before(&f, 31);
        match sent {
            Typed(keys) => types(&f, keys).await?,
            Again => {
                types(&f, "\x1b").await?;
                f.report(SessionStatus::Idle)?;
                types(&f, "\r").await?;
            }
            AfterDialog => types(&f, "好\r").await?,
            FromPhone => drop(send_now(&f, "好").await?),
            Run => {
                let body = json!({"command": "好", "waitMs": 1}).to_string();
                let request = axum::extract::Request::post("/").body(body.into())?;
                let pane = f.pane.pane_key.pane_id().to_string();
                let action = Some("run".into());
                crate::compat::handle(&f.mesh, "panes", Some(pane), action, request).await?;
            }
        }
        f.report(SessionStatus::Idle)?;
        types(&f, "\x1b[A").await?;
        send_now(&f, "好").await?;
        reports(&f, "claude", "好")?;
        assert!(holds_text(&f).await?, "{sent:?}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn the_same_words_count_after_a_while_if_nothing_was_pressed() -> Result<()> {
    for (seconds, restarts, key, empties) in [
        (20, false, "", false),
        (31, false, "", true),
        (31, false, "x", false),
        (20, true, "", false),
        (31, true, "", true),
        // The clock was set back.
        (-60, false, "", false),
    ] {
        let mut f = resting("claude").await?;
        types(&f, "\x1b[A").await?;
        if restarts {
            f.restart_at(ago(seconds)).await?;
            has_reported(&f, "claude")?;
            f.report(SessionStatus::Idle)?;
        } else {
            sent_before(&f, seconds);
        }
        send_now(&f, "好").await?;
        types(&f, key).await?;
        reports(&f, "claude", "好")?;
        let what = format!("{seconds} {restarts} {key:?}");
        assert_eq!(holds_text(&f).await?, !empties, "{what}");
        f.close().await;
    }
    Ok(())
}

/// Such as if Enter only has made a new line, or has chosen something.
#[tokio::test]
async fn another_report_does_not_empty_the_box() -> Result<()> {
    for program in ["claude", "codex"] {
        let f = resting(program).await?;
        let id = &f.pane.instance_id;
        types(&f, "half ").await?;
        send_now(&f, "好").await?;
        // One that was sent before can be reported late, and be the very same.
        for other in ["你好，帮我看看日志", "好", "好 half"] {
            reports(&f, program, other)?;
            assert!(holds_text(&f).await?, "{program}: {other}");
        }
        // It may still come.
        reports(&f, program, "half 好")?;
        assert!(!holds_text(&f).await?, "{program}");

        // Nothing counts from before Enter, or from long after it.
        types(&f, "half ").await?;
        let (number, _) = f.mesh.message_begins(id, "one").expect("a draft");
        reports(&f, program, "half one")?;
        f.mesh.message_ended(id, number, true);
        assert!(holds_text(&f).await?, "{program}");
        let long_ago = Instant::now().checked_sub(Duration::from_secs(31));
        {
            let mut drafts = f.mesh.drafts.lock().unwrap();
            let message = drafts.get_mut(id).unwrap().boxed.as_mut();
            message.expect("the message").entered_at = long_ago;
        }
        reports(&f, program, "half one")?;
        assert!(holds_text(&f).await?, "{program}");
        f.close().await;
    }
    Ok(())
}

/// The next daemon does not know what was typed, only that something was.
#[tokio::test]
async fn the_same_holds_after_a_restart() -> Result<()> {
    for given_back in [false, true] {
        let mut f = resting("claude").await?;
        if given_back {
            let id = &f.pane.instance_id;
            f.mesh.settle_input(id, |d| d.interrupted = true)?;
        } else {
            types(&f, "half ").await?;
        }
        f.restart().await?;
        // Until then, that could be a menu.
        has_reported(&f, "claude")?;
        f.report(SessionStatus::Idle)?;
        assert!(holds_text(&f).await?);
        send_now(&f, "one").await?;
        assert!(f.received().await?.ends_with("\x1b[200~one\x1b[201~\r"));
        reports(&f, "claude", "one")?;
        // Any report of a prompt ends an interrupt, and always has.
        assert_eq!(holds_text(&f).await?, !given_back);
        reports(&f, "claude", "half one")?;
        assert!(!holds_text(&f).await?);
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
        reports(&f, "claude", "half two")?;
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
            f.mesh.message_ended(id, number, is_entered);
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
    sent_before(&f, 31);
    let now = json!({"action": "send_now"});
    phone(&f, "queue", Some(&first(&f)?), now).await?;
    let last = f.mesh.last_sent.lock().unwrap()[&f.pane.instance_id];
    assert!(last > ago(30));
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

/// Agents that report no text only tell that a turn has begun. That settles a
/// message that was alone in the box, and nothing else.
#[tokio::test]
async fn a_turn_settles_a_message_that_was_alone_in_the_box() -> Result<()> {
    let f = resting("agy").await?;
    let id = &f.pane.instance_id;
    let is_open =
        || (f.mesh.drafts.lock().unwrap()[id].boxed.as_ref()).is_some_and(|m| !m.is_over());
    // Seconds since the last one, whether keys came in between, whether it is settled.
    for (seconds, is_disturbed, settles) in
        [(31, false, true), (5, false, false), (31, true, false)]
    {
        sent_before(&f, seconds);
        let (number, _) = f.mesh.message_begins(id, "one").expect("a draft");
        // This is the report of another one.
        reports(&f, "agy", "")?;
        assert!(is_open());
        f.mesh.message_ended(id, number, true);
        if is_disturbed {
            f.mesh.settle_input(id, |d| d.disturb())?;
        }
        reports(&f, "agy", "")?;
        assert_eq!(is_open(), !settles, "{seconds} {is_disturbed}");
    }
    f.close().await;
    Ok(())
}

/// What is in the conversation tells it, also just after another message, and before
/// Enter is noted.
#[tokio::test]
async fn the_conversation_settles_the_message_that_it_has() -> Result<()> {
    let f = resting("agy").await?;
    let id = &f.pane.instance_id;
    let is_open =
        || (f.mesh.drafts.lock().unwrap()[id].boxed.as_ref()).is_some_and(|m| !m.is_over());
    let noted = |text: &str, seconds: i64| {
        let at = chrono::Utc::now() - chrono::TimeDelta::seconds(seconds);
        f.mesh.settle_input(id, |d| d.prompt_noted(text, Some(at)))
    };
    let send = |text: &str| {
        let (number, _) = f.mesh.message_begins(id, text).expect("a draft");
        f.mesh.message_ended(id, number, true);
    };
    sent_before(&f, 5);
    send("do it");
    // Another one, more than this one, and one from before.
    for (text, seconds) in [("do", 0), ("so do it", 0), ("", 0), ("do it", 60)] {
        noted(text, seconds)?;
        assert!(is_open(), "{text}");
    }
    noted("do  it\n", 0)?;
    assert!(!is_open());
    // Only for whoever wants to put it to sleep: the report of it still counts.
    assert!(f.mesh.drafts.lock().unwrap()[id].boxed.is_some());
    let (number, _) = f.mesh.message_begins(id, "faster").expect("a draft");
    noted("faster", 0)?;
    assert!(is_open());
    f.mesh.message_ended(id, number, true);
    assert!(!is_open());
    // Something was typed since, which is still there.
    send("one");
    types(&f, "x").await?;
    noted("one", 0)?;
    assert!(is_open());
    f.mesh.settle_input(id, |d| d.boxed = None)?;
    // Some note only the second. Another one may have been sent in it.
    for (seconds, settles) in [(5, true), (0, false)] {
        while chrono::Utc::now().timestamp_subsec_millis() > 500 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        sent_before(&f, seconds);
        send("one");
        let second = chrono::DateTime::from_timestamp(chrono::Utc::now().timestamp(), 0);
        f.mesh.settle_input(id, |d| d.prompt_noted("one", second))?;
        assert_eq!(is_open(), !settles, "{seconds}");
        f.mesh.settle_input(id, |d| d.boxed = None)?;
    }
    // After so long it may be the same words by another way.
    send("late");
    let long_ago = std::time::Instant::now().checked_sub(Duration::from_secs(31));
    f.mesh.settle_input(id, |d| {
        d.boxed.as_mut().expect("a message").entered_at = long_ago;
    })?;
    noted("late", 0)?;
    assert!(is_open());
    f.mesh.settle_input(id, |d| d.boxed = None)?;
    // Nobody knows which of the two it is.
    send("twice");
    send("twice");
    noted("twice", 0)?;
    assert!(is_open());
    f.close().await;
    Ok(())
}

/// Claude tells which command is over, as after the phone has changed the model.
#[tokio::test]
async fn the_end_of_a_command_settles_the_one_that_was_sent() -> Result<()> {
    let f = resting("claude").await?;
    let id = &f.pane.instance_id;
    let is_open =
        || (f.mesh.drafts.lock().unwrap()[id].boxed.as_ref()).is_some_and(|m| !m.is_over());
    let model = "/model sonnet";
    let send = |text: &str| {
        let (number, _) = f.mesh.message_begins(id, text).expect("a draft");
        f.mesh.message_ended(id, number, true);
    };
    let over = |command: &str, at: chrono::DateTime<chrono::Utc>| {
        f.mesh
            .settle_input(id, |d| d.command_reported(command, Some(at)))
    };
    // Also just after another message, such as the model before the effort.
    send(model);
    over(model, chrono::Utc::now())?;
    assert!(!is_open());
    // The end of a shell command, and that of another one.
    send(model);
    for other in ["", "/effort high", "/model sonnet high"] {
        over(other, chrono::Utc::now())?;
        assert!(is_open(), "{other}");
    }
    // The same command, but an earlier one.
    over(model, chrono::Utc::now() - chrono::TimeDelta::seconds(60))?;
    assert!(is_open());
    // Nobody knows which of the two is over.
    send(model);
    over(model, chrono::Utc::now())?;
    assert!(is_open());
    f.mesh.settle_input(id, |d| d.boxed = None)?;
    // It is not entered yet.
    let (number, _) = f.mesh.message_begins(id, model).expect("a draft");
    over(model, chrono::Utc::now())?;
    assert!(is_open());
    f.mesh.message_ended(id, number, true);
    // Somebody has pressed a key since.
    f.mesh.settle_input(id, |d| d.disturb())?;
    over(model, chrono::Utc::now())?;
    assert!(is_open());
    f.mesh.settle_input(id, |d| d.boxed = None)?;
    send("no command");
    over("no command", chrono::Utc::now())?;
    assert!(is_open());
    f.close().await;
    Ok(())
}
