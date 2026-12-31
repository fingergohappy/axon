//! The rule: whatever is not known about an agent, a message from the phone
//! arrives by itself, or the phone can make it arrive. Nothing may need a key
//! in the terminal. And nothing is ever written into an open menu.
use std::{path::PathBuf, sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{PromptState, SessionRecord, SessionService};
use axon_mux::Mux;
use axon_proto::v1::{ProviderId, SessionStatus};
use axon_providers::NormalizedHookEventType as Event;
use chrono::Utc;
use futures_util::{StreamExt, stream};
use http::Method;
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::agent_fixture::AgentFixture;

const READY: &str = "\x1b[?2004h\x1b[?25h\nready\n";
const MENU: &str = "\x1b[?2004h\x1b[?25l\n1. Yes\n2. No\n";
const ESC: &str = "\x1b";
pub(super) const AGENTS: [&str; 4] = ["claude", "codex", "agy", "pi"];

/// Longer than any step takes on a busy machine.
const LIMIT: Duration = Duration::from_secs(60);

/// What never comes must fail the test, not hold it up.
pub(super) async fn soon<T>(what: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(LIMIT, work)
        .await
        .with_context(|| format!("waited {LIMIT:?} for {what}"))?
}

/// The agent receives Esc after so many bytes.
async fn esc_arrives(f: &AgentFixture, before: usize) -> Result<()> {
    soon("Esc to reach the agent", async {
        while !f.received_now()?[before..].contains(ESC) {
            sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    })
    .await
}

/// The daemon tries to send what waits.
pub(super) async fn deliver(f: &AgentFixture) -> Result<bool> {
    let work = f.mesh.deliver_pane(&f.pane.pane_key, &[]);
    soon("the daemon to deliver", work).await
}

pub(super) fn provider(program: &str) -> ProviderId {
    match program {
        "claude" => ProviderId::Claude,
        "codex" => ProviderId::Codex,
        "agy" => ProviderId::Agy,
        _ => ProviderId::Pi,
    }
}

async fn agent(program: &str) -> Result<AgentFixture> {
    let f = AgentFixture::of(program).await?;
    f.draw(READY).await?;
    quick(&f);
    // On a busy machine it may still be starting.
    for _ in 0..50 {
        f.mesh.sample_screen(f.pane.clone()).await?;
        let sessions = SessionService::new(f.mesh.store.clone());
        if sessions
            .by_instance(f.pane.instance_id.as_str())?
            .is_some_and(|r| r.session.provider == provider(program))
        {
            return Ok(f);
        }
        sleep(Duration::from_millis(100)).await;
    }
    anyhow::bail!("{program} was not noticed")
}

fn quick(f: &AgentFixture) {
    f.mesh.esc_rest_ms.store(100, Relaxed);
    f.mesh.unreported_quiet_ms.store(300, Relaxed);
}

pub(super) fn record(f: &AgentFixture) -> Result<SessionRecord> {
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

pub(super) async fn phone(
    f: &AgentFixture,
    action: &str,
    item: Option<&str>,
    body: Value,
) -> Result<Value> {
    let item = item.map(str::to_owned);
    let work = crate::interaction::handle(&f.mesh, record(f)?, action, item, Method::POST, body);
    soon(&format!("the answer to {action}"), work).await
}

/// Something was reported through a hook, as far as this daemon knows.
pub(super) fn has_reported(f: &AgentFixture, program: &str) -> Result<()> {
    let id = &f.pane.instance_id;
    f.mesh
        .note_prompt_report(id, provider(program), Event::ToolUse, &json!({}))?;
    // Before all that its own file tells.
    let at = Utc::now() - chrono::Duration::hours(1);
    change(f, |r| r.hook_at = Some(at.timestamp_millis()))
}

/// What Claude notes about itself.
struct OwnFile(PathBuf, u32);

impl OwnFile {
    async fn of(f: &AgentFixture) -> Result<Self> {
        let pid = f.mesh.mux.inspect_pane_processes("p-target").await?[0].pid;
        let dir = f.dir().join("config");
        std::fs::create_dir_all(dir.join("sessions"))?;
        std::fs::create_dir_all(dir.join("projects/p"))?;
        let transcript = dir.join("projects/p/2.jsonl");
        change(f, |r| {
            r.transcript_path = transcript.display().to_string();
        })?;
        Ok(Self(dir.join(format!("sessions/{pid}.json")), pid))
    }

    /// For so many seconds already.
    fn says(&self, status: &str, seconds: i64) -> Result<()> {
        let start = axon_mux::proc::read_start_time(self.1).unwrap_or_default();
        let since = (Utc::now() - chrono::Duration::seconds(seconds)).timestamp_millis();
        let text = json!({"pid": self.1, "sessionId": "2", "procStart": start.to_string(),
            "status": status, "statusUpdatedAt": since});
        Ok(std::fs::write(&self.0, text.to_string())?)
    }
}

async fn arrived(f: &AgentFixture, text: &str) -> Result<bool> {
    let received = f.received().await?;
    Ok(received.contains(&format!("\x1b[200~{text}\x1b[201~\r")))
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    Idle,
    Running,
    /// Works for all that is stored, but that is only a guess.
    Unknown,
    /// Has asked something that the phone does not show.
    Waiting,
}

#[derive(Debug, Clone, Copy)]
struct Case {
    program: &'static str,
    state: State,
    reported: bool,
    commanded: bool,
    restarted: bool,
    mailbox: bool,
    /// Whether it notes its state in a file. Only Claude does.
    own: bool,
}

#[derive(Debug, PartialEq)]
enum Way {
    ByItself,
    Interrupt,
    /// The phone was told that the outcome is not known, and sent it again.
    Again,
}

/// The shim gets five seconds to start, which many at once can exceed.
async fn started(program: &str) -> Result<AgentFixture> {
    for _ in 0..3 {
        if let Ok(f) = agent(program).await {
            return Ok(f);
        }
    }
    agent(program).await
}

/// The agent reports nothing more, which is the worst that can happen. So `late` after
/// Esc its turn is over.
async fn way(case: Case, late: Duration) -> Result<Way> {
    let mut f = started(case.program).await?;
    if case.own {
        let status = match case.state {
            State::Idle => "idle",
            State::Waiting => "waiting",
            _ => "busy",
        };
        OwnFile::of(&f).await?.says(status, 5)?;
    } else {
        // It has been used, and its session file tells nothing.
        change(&f, |r| r.transcript_path = "/s/2.jsonl".into())?;
    }
    if case.reported {
        has_reported(&f, case.program)?;
    }
    change(&f, |r| {
        r.native_session_id = "2".into();
        r.state_known = matches!(case.state, State::Idle | State::Running);
        r.session.status = match case.state {
            State::Idle => SessionStatus::Idle,
            State::Waiting => SessionStatus::Waiting,
            _ => SessionStatus::Running,
        };
    })?;
    let id = f.pane.instance_id.clone();
    let mut message = case.mailbox.then(|| f.mesh.mailboxes.full_reader(&id));
    if case.commanded {
        let now = Utc::now();
        f.mesh.input_draft(&id).await?;
        let menu = f.mesh.opens_unseen_menu(&id, "/model");
        if let Some(draft) = f.mesh.drafts.lock().unwrap().get_mut(&id)
            && menu
        {
            draft.commanded = Some(now);
            draft.phone_command = Some(now);
        }
        f.mesh.store_draft(&id);
        f.mesh.db(|_| Ok(())).await?;
    }
    if case.restarted {
        f.restart().await?;
        quick(&f);
        message = case.mailbox.then(|| f.mesh.mailboxes.full_reader(&id));
    }
    // The output is only watched from the first look on.
    f.mesh
        .gate(&f.pane.pane_key, &id, crate::workers::gate::Sender::User)
        .await;
    sleep(Duration::from_millis(400)).await;

    let there = async || -> Result<bool> {
        let by_mail = message.as_ref().is_some_and(|m| {
            let all = m.lock().unwrap();
            all.iter().any(|(text, _)| text == "plain")
        });
        Ok(by_mail || arrived(&f, "plain").await?)
    };
    let body = json!({"text": "plain", "messageId": "m-1"});
    let sent = phone(&f, "prompt", None, body).await;
    for _ in 0..3 {
        if there().await? {
            f.close().await;
            return Ok(Way::ByItself);
        }
        deliver(&f).await?;
        sleep(Duration::from_millis(350)).await;
    }
    if there().await? {
        f.close().await;
        return Ok(Way::ByItself);
    }
    // Esc closes what is open, and the turn ends.
    let own = match case.own {
        true => Some(OwnFile::of(&f).await?),
        false => None,
    };
    let react = async {
        esc_arrives(&f, 0).await?;
        sleep(late).await;
        if let Some(own) = own {
            own.says("idle", 0)?;
        }
        std::future::pending::<Result<()>>().await
    };
    let press = async {
        match &sent {
            Ok(sent) => {
                let id = sent["queuedItem"]["id"].as_str().map(str::to_owned);
                ensure!(id.is_some(), "neither sent nor queued: {sent}");
                phone(&f, "queue", id.as_deref(), json!({"action": "interrupt"})).await
            }
            Err(_) => {
                let body = json!({"text": "plain", "messageId": "m-2", "delivery": "interrupt"});
                phone(&f, "prompt", None, body).await
            }
        }
    };
    // If the daemon cannot look at the agent in time, as on a busy machine, it
    // says that it does not know the outcome. Then the user can press again.
    // It can also be queued once more, with the reason.
    let unknown = |r: &Result<Value>| {
        if let Ok(sent) = r {
            return sent["deliveryApplied"] == "queued";
        }
        let error = r.as_ref().err().map(ToString::to_string);
        let transient = [
            "delivery outcome unknown",
            "delivery deferred",
            "unverified foreground agent",
            "another program seems to have the terminal",
        ];
        error.is_some_and(|e| transient.contains(&&*e))
    };
    // Too large for the stack of a test together with the rest.
    let presses = Box::pin(async {
        let mut pressed = press.await;
        let is_again = unknown(&pressed);
        // What a restart leaves of a command looks like a draft. Then the phone has
        // to learn that, also from the next look at the queue, and can ask.
        if pressed
            .as_ref()
            .is_err_and(|e| e.to_string() == "the input box holds unsent text")
        {
            deliver(&f).await?;
            let first = record(&f)?.session.queue[0].clone();
            let is_told =
                first.takes_draft || first.waits_for == Some(axon_proto::v1::WaitsFor::Draft);
            ensure!(is_told, "nobody is told: {first:?}");
            let body = json!({"action": "interrupt"});
            pressed = phone(&f, "queue", Some(&first.id), body).await;
        }
        for n in 3..6 {
            if !unknown(&pressed) {
                break;
            }
            let id = format!("m-{n}");
            let body = json!({"text": "plain", "messageId": id, "delivery": "interrupt"});
            pressed = phone(&f, "prompt", None, body).await;
        }
        // The agent can also take longer than the phone waits. Then the message goes
        // as soon as its turn is over, without another press.
        let end = tokio::time::Instant::now() + LIMIT;
        let mut is_late = false;
        while !there().await? && tokio::time::Instant::now() < end {
            is_late = true;
            deliver(&f).await?;
            sleep(Duration::from_millis(100)).await;
        }
        let is_over = is_late && there().await?;
        anyhow::Ok(match is_over {
            true => (Ok(Value::Null), true),
            false => (pressed, is_again),
        })
    });
    // However late it is, the agent takes notice of Esc, whichever press has sent it.
    let (pressed, is_again) = tokio::select! {
        done = presses => done?,
        failed = react => return Err(failed.unwrap_err()),
    };
    let is_there = there().await?;
    let received = f.received_now()?;
    f.close().await;
    ensure!(
        is_there,
        "no way: {sent:?}, then {pressed:?}, received {received:?}"
    );
    pressed?;
    let first = received.find('\x1b').map(|at| &received[at..]);
    let esc_first = first.is_some_and(|r| !r.starts_with("\x1b[200~"));
    // The first attempt may have been seen halfway. That shows a free box.
    let is_second = received.matches("\x1b[200~plain").count() > 1;
    ensure!(
        esc_first || is_second || case.mailbox || case.own,
        "without Esc: {received:?}"
    );
    Ok(match is_again {
        true => Way::Again,
        false => Way::Interrupt,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_message_from_the_phone_has_a_way() -> Result<()> {
    let mut cases = Vec::new();
    let both = [false, true];
    for program in AGENTS {
        for state in [State::Idle, State::Running, State::Unknown, State::Waiting] {
            for bits in 0..32 {
                let bit = |n: u32| both[(bits >> n & 1) as usize];
                let case = Case {
                    program,
                    state,
                    reported: bit(0),
                    commanded: bit(1),
                    restarted: bit(2),
                    mailbox: bit(3),
                    own: bit(4),
                };
                if case.own && program != "claude" {
                    continue;
                }
                cases.push(case);
            }
        }
    }
    let results: Vec<_> = stream::iter(cases)
        .map(|case| async move { (case, Box::pin(way(case, Duration::ZERO)).await) })
        .buffer_unordered(12)
        .collect()
        .await;
    let (mut wrong, mut again) = (Vec::new(), Vec::new());
    for (case, result) in results {
        // An idle agent needs no help, unless nothing at all is known about it.
        // What a restart leaves of a command looks like a draft.
        let certain = case.state == State::Idle
            && match case.own {
                true => !(case.commanded && case.restarted),
                false => !case.commanded && case.reported,
            };
        match result {
            Err(error) => wrong.push(format!("{case:?}: {error:#}")),
            Ok(Way::Interrupt | Way::Again) if certain => {
                wrong.push(format!("{case:?}: not by itself"))
            }
            Ok(Way::Again) => again.push(case),
            Ok(_) => {}
        }
    }
    // Only now and then, or something else is wrong.
    assert!(again.len() <= 16, "{} twice: {again:?}", again.len());
    assert!(
        wrong.is_empty(),
        "{} cases:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// The phone does not wait as long as this agent takes to stop, as on a busy machine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_arrives_also_if_the_turn_ends_late() -> Result<()> {
    let cases = [
        (State::Waiting, true),
        (State::Waiting, false),
        (State::Running, false),
    ];
    let ways = cases.map(|(state, restarted)| {
        let case = Case {
            program: "claude",
            state,
            reported: true,
            commanded: !restarted,
            restarted,
            mailbox: true,
            own: true,
        };
        Box::pin(way(case, Duration::from_secs(12)))
    });
    for way in futures_util::future::join_all(ways).await {
        way?;
    }
    Ok(())
}

/// The user presses this in the phone.
pub(super) async fn send(f: &AgentFixture, text: &str, delivery: &str) -> Result<Value> {
    let id = format!("m-{text}").replace(['/', ' '], "-");
    let body = json!({"text": text, "messageId": id, "delivery": delivery});
    phone(f, "prompt", None, body).await
}

async fn refused(result: Result<Value>) -> Result<String> {
    let response = crate::rest::failure(result.expect_err("it was sent"));
    let body = axum::body::to_bytes(response.into_body(), 4096).await?;
    let body: Value = serde_json::from_slice(&body)?;
    Ok(body["error"]["code"].as_str().unwrap_or_default().into())
}

/// The message waits in the queue, and the phone is told why.
fn waits_because(sent: Result<Value>) -> Result<String> {
    let sent = sent?;
    ensure!(sent["deliveryApplied"] == "queued", "{sent}");
    ensure!(!sent["queuedItem"]["id"].is_null(), "{sent}");
    Ok(sent["refused"]["code"].as_str().unwrap_or_default().into())
}

/// An agent that rests, and whose hooks work.
pub(super) async fn resting(program: &str) -> Result<AgentFixture> {
    let f = agent(program).await?;
    has_reported(&f, program)?;
    change(&f, |r| {
        r.transcript_path = "/s/2.jsonl".into();
        r.state_known = true;
        r.session.status = SessionStatus::Idle;
    })?;
    Ok(f)
}

#[tokio::test]
async fn a_command_without_a_menu_holds_nothing_up() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        let sent = send(&f, "/copy", "auto").await?;
        assert_eq!(sent["deliveryApplied"], "sent", "{program}: {sent}");
        assert_eq!(record(&f)?.session.status, SessionStatus::Idle, "{program}");
        let sent = send(&f, "next", "auto").await?;
        assert_eq!(sent["deliveryApplied"], "sent", "{program}: {sent}");
        assert!(arrived(&f, "next").await?);
        assert_eq!(record(&f)?.session.status, SessionStatus::Running);
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn the_end_of_a_command_ends_what_it_has_begun() -> Result<()> {
    use axon_providers::{COMMAND_DONE, ChatEntry, watcher::TranscriptUpdate};
    let f = resting("claude").await?;
    let done = || {
        let target = crate::runtime::transcript::target(&record(&f)?);
        let entry = ChatEntry {
            role: COMMAND_DONE.into(),
            ..Default::default()
        };
        let update = TranscriptUpdate::without_ack(target, vec![entry], "/s/2.jsonl".into());
        f.mesh.ingest_entries(update)
    };
    f.hook(json!({"hook_event_name": "Stop"}))?;
    change(&f, |r| r.session.status = SessionStatus::Running)?;
    done()?;
    assert_eq!(record(&f)?.session.status, SessionStatus::Idle);
    // Typed during a turn, it does not end that.
    f.hook(json!({"hook_event_name": "UserPromptSubmit", "prompt": "go"}))?;
    done()?;
    let now = record(&f)?;
    assert_eq!(now.session.status, SessionStatus::Running);
    assert!(!now.state_known, "the session file is asked");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn what_the_hooks_have_reported_outlives_the_daemon() -> Result<()> {
    let mut f = agent("claude").await?;
    f.hook(json!({"hook_event_name": "SessionStart"}))?;
    f.report(SessionStatus::Idle)?;
    f.restart().await?;
    quick(&f);
    assert!(!f.mesh.has_reported(&f.pane.instance_id));
    phone(&f, "send-now", None, json!({"text": "go"})).await?;
    assert!(arrived(&f, "go").await?);

    // A menu that was open then cannot be told from a draft. To interrupt
    // still works.
    f.report(SessionStatus::Idle)?;
    send(&f, "/model", "auto").await?;
    f.mesh.db(|_| Ok(())).await?;
    f.restart().await?;
    quick(&f);
    let result = phone(&f, "send-now", None, json!({"text": "two"})).await;
    assert_eq!(refused(result).await?, "menu_unknown");
    assert!(!f.received().await?.contains("two"));
    send(&f, "two", "interrupt").await?;
    let received = f.received().await?;
    assert!(received.ends_with("\x1b\x1b[200~two\x1b[201~\r"));
    f.report(SessionStatus::Idle)?;

    // Another process has reported nothing.
    change(&f, |r| r.process = "1:1".into())?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    assert!(record(&f)?.hook_at.is_none());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_turn_can_have_ended_while_no_daemon_ran() -> Result<()> {
    let mut f = resting("codex").await?;
    change(&f, |r| r.session.status = SessionStatus::Running)?;
    f.restart().await?;
    quick(&f);
    assert!(!record(&f)?.state_known);
    send(&f, "next", "auto").await?;
    sleep(Duration::from_millis(400)).await;
    assert!(deliver(&f).await?);
    assert!(arrived(&f, "next").await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn claude_tells_in_its_file_what_no_hook_reports() -> Result<()> {
    let f = agent("claude").await?;
    let own = OwnFile::of(&f).await?;
    let mut now = record(&f)?;
    assert!(!now.state_known && now.hook_at.is_none());
    own.says("waiting", 60)?;
    let sent = send(&f, "one", "auto").await?;
    assert_eq!(sent["deliveryApplied"], "queued");
    assert!(!deliver(&f).await?);
    let result = phone(&f, "send-now", None, json!({"text": "two"})).await;
    assert_eq!(refused(result).await?, "menu_open");
    assert_eq!(f.received().await?, "");

    own.says("idle", 60)?;
    assert!(deliver(&f).await?);
    assert!(arrived(&f, "one").await?);
    own.says("busy", 60)?;
    sleep(Duration::from_millis(600)).await;
    send(&f, "three", "auto").await?;
    assert!(
        !deliver(&f).await?,
        "what the user has queued waits for its end"
    );
    own.says("idle", 60)?;
    assert!(deliver(&f).await?);
    assert!(arrived(&f, "three").await?);

    // It says nothing about a request that a hook has reported.
    now = record(&f)?;
    now.session.status = SessionStatus::Waiting;
    change(&f, |r| *r = now)?;
    let id = &f.pane.instance_id;
    let asks = json!({"tool_name": "Bash"});
    f.mesh
        .dialogs
        .lock()
        .unwrap()
        .report(id, Event::Permission, &asks);
    own.says("idle", 60)?;
    sleep(Duration::from_millis(600)).await;
    let before = f.received().await?;
    let result = phone(&f, "send-now", None, json!({"text": "four"})).await;
    assert_eq!(refused(result).await?, "menu_open");
    assert!(f.mesh.has_dialog(id));
    assert_eq!(f.received().await?, before);
    // The end of the turn does.
    f.hook(json!({"hook_event_name": "Stop"}))?;
    phone(&f, "send-now", None, json!({"text": "four"})).await?;
    assert!(arrived(&f, "four").await?);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_interrupt_closes_a_menu_before_it_writes() -> Result<()> {
    for program in AGENTS {
        for closes in [true, false] {
            let f = resting(program).await?;
            let own = match program {
                "claude" => Some(OwnFile::of(&f).await?),
                _ => None,
            };
            // Pi does not show it, but the daemon has sent the command.
            match (&own, program) {
                (Some(own), _) => own.says("waiting", 5)?,
                (None, "pi") => drop(send(&f, "/model", "auto").await?),
                _ => f.draw(MENU).await?,
            }
            let before = f.received().await?.len();
            let react = async {
                esc_arrives(&f, before).await?;
                if closes {
                    match &own {
                        Some(own) => own.says("idle", 0)?,
                        None => f.draw(READY).await?,
                    }
                }
                Ok::<_, anyhow::Error>(())
            };
            let (sent, reacted) = tokio::join!(send(&f, "go", "interrupt"), react);
            reacted?;
            let received = f.received().await?[before..].to_owned();
            if closes || program == "pi" {
                assert_eq!(sent?["deliveryApplied"], "interrupted", "{program}");
                assert_eq!(received, "\x1b\x1b[200~go\x1b[201~\r", "{program}");
            } else {
                assert_eq!(waits_because(sent)?, "menu_open", "{program}");
                assert_eq!(received, "\x1b".repeat(3), "{program}: only Esc");
            }
            f.close().await;
        }
    }
    Ok(())
}

/// To refuse is what Esc does to a request, so an interrupt is always of use.
/// Its text still waits until nothing is open.
#[tokio::test]
async fn an_interrupt_refuses_what_the_agent_asks() -> Result<()> {
    for program in AGENTS {
        for closes in [true, false] {
            let is_drawn = matches!(program, "codex" | "agy");
            if !closes && !is_drawn {
                continue;
            }
            let f = resting(program).await?;
            asks_for_approval(&f)?;
            if is_drawn {
                f.draw(MENU).await?;
            }
            // Only the interrupt may do that.
            let sent = send(&f, "now", "cut_in").await;
            assert_eq!(waits_because(sent)?, "menu_open", "{program}");
            assert_eq!(f.received().await?, "", "{program}");
            axon_dispatch::DispatchService::new(f.mesh.store.clone()).clear(&f.pane.pane_key)?;
            let react = async {
                esc_arrives(&f, 0).await?;
                match closes {
                    true => f.draw(READY).await,
                    false => Ok(()),
                }
            };
            let (sent, reacted) = tokio::join!(send(&f, "go", "interrupt"), react);
            reacted?;
            assert_eq!(state_of(&f, "p-1")?, PromptState::Expired, "{program}");
            assert!(!f.mesh.has_dialog(&f.pane.instance_id), "{program}");
            let received = f.received().await?;
            if closes {
                assert_eq!(sent?["deliveryApplied"], "interrupted", "{program}");
                assert_eq!(received, "\x1b\x1b[200~go\x1b[201~\r", "{program}");
            } else {
                assert_eq!(waits_because(sent)?, "menu_open", "{program}");
                assert!(!received.contains("go"), "{program}: {received:?}");
            }
            f.close().await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_agent_that_esc_ends_gets_no_text() -> Result<()> {
    let f = agent("claude").await?;
    let pid = f.mesh.mux.inspect_pane_processes("p-target").await?[0].pid;
    let end = async {
        esc_arrives(&f, 0).await?;
        // SAFETY: a plain signal to the stand-in that this test has started.
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        Ok::<_, anyhow::Error>(())
    };
    let (sent, ended) = tokio::join!(send(&f, "go", "interrupt"), end);
    ended?;
    assert!(sent.is_err(), "{sent:?}");
    assert_eq!(f.received().await?, ESC);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_old_shim_is_asked_before_a_message_joins_a_turn() -> Result<()> {
    for program in ["codex", "agy"] {
        let f = resting(program).await?;
        f.mesh.old_shims.store(true, Relaxed);
        change(&f, |r| r.session.status = SessionStatus::Running)?;
        f.draw(MENU).await?;
        for mode in [
            axon_proto::v2::DispatchDeliveryMode::CutIn,
            axon_proto::v2::DispatchDeliveryMode::Interrupt,
        ] {
            f.mesh
                .submit(&f.dispatch(&format!("{mode:?}"), mode)?)
                .await?;
            deliver(&f).await?;
            assert_eq!(f.received().await?, "", "{program} {mode:?}");
        }
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn the_modes_belong_to_the_output_that_they_were_read_after() -> Result<()> {
    let f = agent("agy").await?;
    f.draw(MENU).await?;
    let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
    let (_, now) = f.mesh.mux.capture_with_offset("p-target", 1, false).await?;
    // It was counted before the menu was drawn.
    let modes = f.mesh.terminal_modes(key, id, now - 1, None, true).await;
    assert!(modes.is_some_and(|m| !m.cursor_shown));
    f.mesh.snapshots.store(0, Relaxed);
    f.mesh.terminal_modes(key, id, now, None, true).await;
    assert_eq!(f.mesh.snapshots.load(Relaxed), 0, "nothing was drawn since");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn what_may_have_reached_the_last_agent_does_not_hold_up_the_next() -> Result<()> {
    use axon_dispatch::{DispatchService, dispatch::WriteOutcome};
    let f = resting("codex").await?;
    let request = f.dispatch("lost", axon_proto::v2::DispatchDeliveryMode::Safe)?;
    f.mesh.submit(&request).await?;
    let gate = f
        .mesh
        .gate(
            &f.pane.pane_key,
            &f.pane.instance_id,
            crate::workers::gate::Sender::Agent,
        )
        .await;
    let queue = DispatchService::new(f.mesh.store.clone());
    let claim = queue.claim(&f.pane.pane_key, &gate)?.expect("the task");
    queue.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    assert_eq!(queue.unknown(&f.pane.pane_key)?.len(), 1);
    // Another process took its place.
    change(&f, |r| r.process = "1:1".into())?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    deliver(&f).await?;
    sleep(Duration::from_millis(5_200)).await;
    deliver(&f).await?;
    assert!(queue.unknown(&f.pane.pane_key)?.is_empty());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_interrupt_waits_for_no_other_message() -> Result<()> {
    use axon_dispatch::{DispatchService, dispatch::WriteOutcome};
    let f = resting("codex").await?;
    let queue = DispatchService::new(f.mesh.store.clone());
    let key = &f.pane.pane_key;
    let request = f.dispatch("lost", axon_proto::v2::DispatchDeliveryMode::Safe)?;
    f.mesh.submit(&request).await?;
    let sender = crate::workers::gate::Sender::Agent;
    let gate = f.mesh.gate(key, &f.pane.instance_id, sender).await;
    let claim = queue.claim(key, &gate)?.expect("the task");
    queue.finish(&claim, WriteOutcome::UnknownPartialWrite, 1)?;
    let sent = send(&f, "first", "auto").await?;
    assert_eq!(sent["deliveryApplied"], "queued");
    let sent = send(&f, "now", "interrupt").await?;
    assert_eq!(sent["deliveryApplied"], "interrupted", "{sent}");
    assert!(arrived(&f, "now").await?);
    assert!(!arrived(&f, "first").await?);
    f.close().await;
    Ok(())
}

/// An approval that the user can answer in the phone.
fn asks_for_approval(f: &AgentFixture) -> Result<()> {
    asks_in(&f.mesh, &f.pane.instance_id)
}

fn asks_in(mesh: &crate::Mesh, id: &axon_proto::address::InstanceId) -> Result<()> {
    let sessions = SessionService::new(mesh.store.clone());
    let mut now = sessions.by_instance(id.as_str())?.context("a session")?;
    let approval = axon_proto::v1::PendingApproval {
        perm_id: "p-1".into(),
        session_id: now.session.id.clone(),
        command: "touch x".into(),
        created_at: Utc::now(),
        ..Default::default()
    };
    let item = axon_proto::v1::TimelineItem {
        id: "t-1".into(),
        item_type: axon_proto::v1::TimelineItemType::Approval,
        ts: Utc::now(),
        approval: Some(approval),
        ..Default::default()
    };
    now.session.status = SessionStatus::Waiting;
    now.state_known = true;
    now.hook_at = Some(Utc::now().timestamp_millis());
    mesh.publish_session(&mut now, false, &[item])?;
    let asks = json!({"tool_name": "Bash", "permId": "p-1"});
    let mut dialogs = mesh.dialogs.lock().unwrap();
    dialogs.report(id, Event::Permission, &asks);
    Ok(())
}

fn vim_comes_to_the_front(mesh: &crate::Mesh) {
    *mesh.in_front.lock().unwrap() = Some(axon_mux::ProcessInfo {
        pid: 999_999,
        ppid: 0,
        pgid: 999_999,
        stat: "S+".into(),
        tty: String::new(),
        comm: "vim".into(),
        args: "vim notes".into(),
        argv: vec!["vim".into(), "notes".into()],
        holds_tty: Some(true),
        tty_raw: Some(true),
        modes: None,
    });
}

/// A task that this agent has given to another machine goes wrong there.
fn alert(f: &AgentFixture) -> Result<Vec<axon_dispatch::watchdog::AlertDelivery>> {
    alert_for(f, Some(f.pane.instance_id.clone()))
}

/// The same. `sender` is the launch that is known to have sent the task.
pub(crate) fn alert_for(
    f: &AgentFixture,
    sender: Option<axon_proto::address::InstanceId>,
) -> Result<Vec<axon_dispatch::watchdog::AlertDelivery>> {
    use axon_proto::v2::{DispatchReceipt, DispatchStatus, WatchdogAlert, WatchdogAlertKind};
    let mut request = f.dispatch("elsewhere", axon_proto::v2::DispatchDeliveryMode::Safe)?;
    request.target = "edge:target".parse()?;
    request.sender_pane_key = Some(f.pane.pane_key.clone());
    request.round = None;
    let receipt = DispatchReceipt {
        dispatch_id: request.dispatch_id.clone(),
        status: DispatchStatus::Unknown,
        target_instance_id: None,
        target_gate: None,
        moves: 0,
    };
    let origins = f.mesh.origins();
    let origin = crate::origins::Origin {
        is_proven: false,
        sender,
        boot_id: String::new(),
    };
    origins.record(&request, &receipt, Some(origin))?;
    let push = axon_proto::v2::WatchdogPushEvent {
        alert: WatchdogAlert {
            dispatch_id: request.dispatch_id,
            pane_key: request.target,
            kind: WatchdogAlertKind::ProcessExited,
            tail_lines: vec![],
            timestamp: Utc::now(),
        },
        instance_id: "target".parse()?,
        round: None,
        seq: 1,
    };
    origins.receive_push("edge", &push)?;
    let alerts = axon_dispatch::WatchdogService::new(f.mesh.store.clone()).pending()?;
    assert_eq!(alerts.len(), 1);
    Ok(alerts)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Busy {
    Works,
    AsksForApproval,
    AsksAQuestion,
    HasVimInFront,
    HasAMenuOfTheUser,
    HasADraft,
}

/// What the agent receives of messages for which nobody has pressed a button.
async fn disturbed(program: &'static str, busy: Busy, commanded: bool) -> Result<String> {
    let f = started(program).await?;
    has_reported(&f, program)?;
    change(&f, |r| {
        r.transcript_path = "/s/2.jsonl".into();
        r.state_known = true;
        r.session.status = SessionStatus::Idle;
    })?;
    if commanded {
        let sent = send(&f, "/model", "auto").await?;
        ensure!(sent["deliveryApplied"] == "sent", "{sent}");
    }
    let id = &f.pane.instance_id;
    match busy {
        Busy::Works => change(&f, |r| r.session.status = SessionStatus::Running)?,
        Busy::AsksForApproval => asks_for_approval(&f)?,
        Busy::AsksAQuestion => {
            change(&f, |r| r.session.status = SessionStatus::Waiting)?;
            let asks = json!({"tool_name": "AskUserQuestion"});
            let mut dialogs = f.mesh.dialogs.lock().unwrap();
            dialogs.report(id, Event::Question, &asks);
        }
        Busy::HasVimInFront => vim_comes_to_the_front(&f.mesh),
        Busy::HasAMenuOfTheUser => {
            f.keys("/model\r").await?;
            if matches!(program, "codex" | "agy") {
                f.draw(MENU).await?;
            }
        }
        Busy::HasADraft => f.keys("my own text").await?,
    }
    let before = f.received().await?.len();
    let alerts = alert(&f)?;
    let sent = send(&f, "plain", "auto").await?;
    // Claude takes this during a turn, at its next step.
    let takes_all = program == "claude" && busy == Busy::Works;
    ensure!(takes_all || sent["deliveryApplied"] == "queued", "{sent}");
    for mode in [
        axon_proto::v2::DispatchDeliveryMode::Auto,
        axon_proto::v2::DispatchDeliveryMode::Interrupt,
    ] {
        if mode == axon_proto::v2::DispatchDeliveryMode::Interrupt && busy == Busy::Works {
            // It need not wait for the end of the turn.
            continue;
        }
        let request = f.dispatch(&format!("{mode:?}"), mode)?;
        f.mesh.submit(&request).await?;
    }
    for _ in 0..3 {
        let work = f.mesh.deliver_pane(&f.pane.pane_key, &alerts);
        soon("the daemon to deliver", work).await?;
        sleep(Duration::from_millis(100)).await;
    }
    let received = f.received().await?[before..].to_owned();
    f.close().await;
    if takes_all {
        let pasted = received.replace("\x1b[200~", "").replace("\x1b[201~", "");
        ensure!(commanded || !received.is_empty(), "it takes them");
        return Ok(pasted.matches(ESC).collect());
    }
    Ok(received)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_presses_esc_unless_the_user_does_something() -> Result<()> {
    let mut cases = Vec::new();
    for program in AGENTS {
        for busy in [
            Busy::Works,
            Busy::AsksForApproval,
            Busy::AsksAQuestion,
            Busy::HasVimInFront,
            Busy::HasAMenuOfTheUser,
            Busy::HasADraft,
        ] {
            cases.extend([false, true].map(|commanded| (program, busy, commanded)));
        }
    }
    let results: Vec<_> = stream::iter(cases)
        .map(|case| async move {
            let mut result = disturbed(case.0, case.1, case.2).await;
            for _ in 0..2 {
                // On a busy machine the first look at the agent can take too long.
                match &result {
                    Err(e) if e.to_string().contains("another program seems") => {}
                    _ => break,
                }
                result = disturbed(case.0, case.1, case.2).await;
            }
            (case, result)
        })
        .buffer_unordered(8)
        .collect()
        .await;
    let is_wrong = |r: &Result<String>| !r.as_ref().is_ok_and(String::is_empty);
    let wrong: Vec<_> = results.iter().filter(|(_, r)| is_wrong(r)).collect();
    assert!(wrong.is_empty(), "{} cases: {wrong:#?}", wrong.len());
    Ok(())
}

/// The agent shows the menu that a command from the phone has opened.
async fn with_a_menu(program: &str) -> Result<AgentFixture> {
    let f = resting(program).await?;
    send(&f, "/model", "auto").await?;
    if matches!(program, "codex" | "agy") {
        f.draw(MENU).await?;
    }
    Ok(f)
}

/// Esc closes it.
async fn closes(f: &AgentFixture, before: usize) -> Result<()> {
    esc_arrives(f, before).await?;
    f.draw(READY).await
}

#[tokio::test]
async fn only_the_user_closes_the_menu_that_the_phone_has_opened() -> Result<()> {
    for program in AGENTS {
        let f = with_a_menu(program).await?;
        let before = f.received().await?.len();
        let alerts = alert(&f)?;
        let mode = axon_proto::v2::DispatchDeliveryMode::Interrupt;
        f.mesh.submit(&f.dispatch("task", mode)?).await?;
        for _ in 0..3 {
            f.mesh.deliver_pane(&f.pane.pane_key, &alerts).await?;
        }
        assert_eq!(f.received().await?.len(), before, "{program}");

        // It would be the first in the queue.
        axon_dispatch::DispatchService::new(f.mesh.store.clone()).clear(&f.pane.pane_key)?;
        let (sent, closed) = tokio::join!(send(&f, "next", "auto"), closes(&f, before));
        closed?;
        assert_eq!(sent?["deliveryApplied"], "sent", "{program}");
        let received = f.received().await?[before..].to_owned();
        assert_eq!(received, "\x1b\x1b[200~next\x1b[201~\r", "{program}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn a_menu_that_was_used_in_the_terminal_needs_the_button() -> Result<()> {
    for program in AGENTS {
        let f = with_a_menu(program).await?;
        f.keys("\r").await?;
        let before = f.received().await?.len();
        let sent = send(&f, "next", "auto").await?;
        assert_eq!(sent["deliveryApplied"], "queued", "{program}: {sent}");
        assert!(!deliver(&f).await?);
        assert_eq!(f.received().await?.len(), before, "{program}");
        let id = sent["queuedItem"]["id"].as_str();
        let press = phone(&f, "queue", id, json!({"action": "interrupt"}));
        let (pressed, closed) = tokio::join!(press, closes(&f, before));
        closed?;
        pressed?;
        let received = f.received().await?[before..].to_owned();
        assert_eq!(received, "\x1b\x1b[200~next\x1b[201~\r", "{program}");
        f.close().await;
    }
    Ok(())
}

/// Lets this happen when the daemon gets there.
fn at(f: &AgentFixture, point: &'static str, change: impl Future<Output = ()> + Send + 'static) {
    let mut pauses = f.mesh.pauses.lock().unwrap();
    pauses.insert(point, Box::pin(change));
}

#[tokio::test]
async fn what_happens_right_before_esc_is_noticed() -> Result<()> {
    for point in ["before the lock", "after the checks"] {
        for case in 0..4usize {
            let f = with_a_menu("codex").await?;
            let before = f.received().await?.len();
            let (mesh, pane) = (f.mesh.clone(), f.pane.clone());
            let id = pane.instance_id.clone();
            let is_late = point == "after the checks";
            at(&f, point, async move {
                let sessions = SessionService::new(mesh.store.clone());
                let mut now = sessions.by_instance(id.as_str()).unwrap().unwrap();
                match case {
                    0 => mesh.note_input(&id, b"\x1b[B").await.unwrap(),
                    1 => {
                        now.session.status = SessionStatus::Running;
                        mesh.publish_session(&mut now, false, &[]).unwrap();
                    }
                    2 => {
                        let asks = json!({"tool_name": "Bash"});
                        let mut dialogs = mesh.dialogs.lock().unwrap();
                        dialogs.report(&id, Event::Permission, &asks);
                    }
                    // This can only be seen by looking at the processes.
                    _ if is_late => {
                        vim_comes_to_the_front(&mesh);
                        mesh.note_input(&id, b"v").await.unwrap();
                    }
                    _ => vim_comes_to_the_front(&mesh),
                }
            });
            let sent = send(&f, "next", "auto").await?;
            assert!(f.mesh.pauses.lock().unwrap().is_empty(), "it got there");
            assert_eq!(sent["deliveryApplied"], "queued", "{point} {case}: {sent}");
            let code = ["menu_open", "menu_open", "menu_open", "conflict"][case];
            assert_eq!(sent["refused"]["code"], code, "{point} {case}: {sent}");
            assert_eq!(f.received().await?.len(), before, "{point} {case}");
            f.close().await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn two_clicks_press_esc_once_and_send_once() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        change(&f, |r| r.session.status = SessionStatus::Running)?;
        let body = json!({"text": "go", "messageId": "m-1", "delivery": "interrupt"});
        let click = || phone(&f, "prompt", None, body.clone());
        let (one, two) = tokio::join!(click(), click());
        one?;
        two?;
        // The same for one that waits.
        change(&f, |r| r.session.status = SessionStatus::Running)?;
        let received = f.received().await?;
        assert_eq!(received, "\x1b\x1b[200~go\x1b[201~\r", "{program}");
        let sent = send(&f, "waits", "queue").await?;
        let id = sent["queuedItem"]["id"].as_str();
        let click = || phone(&f, "queue", id, json!({"action": "interrupt"}));
        let (one, two) = tokio::join!(click(), click());
        assert!(one.is_ok() != two.is_ok(), "{program}: {one:?} {two:?}");
        let received = f.received().await?[received.len()..].to_owned();
        assert_eq!(received, "\x1b\x1b[200~waits\x1b[201~\r", "{program}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn two_esc_are_never_close_together() -> Result<()> {
    let f = resting("codex").await?;
    change(&f, |r| r.session.status = SessionStatus::Running)?;
    // The user has just pressed it in the terminal.
    f.keys(ESC).await?;
    let pressed = std::time::Instant::now();
    let (sent, arrives) = tokio::join!(send(&f, "go", "interrupt"), async {
        esc_arrives(&f, 0).await?;
        Ok::<_, anyhow::Error>(pressed.elapsed())
    });
    sent?;
    assert!(arrives? >= Duration::from_millis(1400));

    // The time is noted when it is written, not when the agent has acted on it.
    f.mesh.esc_rest_ms.store(3000, Relaxed);
    f.draw(MENU).await?;
    let before = f.received().await?.len();
    let (_, noted) = tokio::join!(send(&f, "more", "interrupt"), async {
        esc_arrives(&f, before).await?;
        f.draw(READY).await?;
        let drafts = f.mesh.drafts.lock().unwrap();
        let last = drafts.get(&f.pane.instance_id).and_then(|d| d.last_esc);
        Ok::<_, anyhow::Error>(last.map(|at| Utc::now() - at))
    });
    let since = noted?.context("noted")?;
    assert!(since.num_milliseconds() < 1500, "{since}");

    // Neither if the user presses the key of a client twice.
    let press = async || {
        let key = f.mesh.esc_key(&f.pane.pane_key, &f.pane.instance_id).await;
        f.mesh.press_esc_key(&key).await?;
        Ok::<_, anyhow::Error>(std::time::Instant::now())
    };
    let (one, two) = tokio::join!(press(), press());
    let (one, two) = (one?, two?);
    assert!(one.max(two) - one.min(two) >= Duration::from_millis(1400));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn the_newer_of_hook_and_file_tells_the_state() -> Result<()> {
    let f = resting("claude").await?;
    let own = OwnFile::of(&f).await?;
    let sends = async |text: &str| -> Result<bool> {
        let sent = send(&f, text, "queue").await?;
        let id = sent["queuedItem"]["id"].as_str().map(str::to_owned);
        let done = sent["deliveryApplied"] == "sent" || deliver(&f).await?;
        if let Some(id) = id.filter(|_| !done) {
            let remove = json!({"action": "delete"});
            let item = Some(id);
            crate::interaction::handle(&f.mesh, record(&f)?, "queue", item, Method::DELETE, remove)
                .await?;
        }
        Ok(done)
    };
    let hook_at = |seconds| {
        let at = Utc::now() - chrono::Duration::seconds(seconds);
        change(&f, |r| {
            r.session.status = SessionStatus::Running;
            r.hook_at = Some(at.timestamp_millis());
        })
    };
    own.says("idle", 30)?;
    hook_at(10)?;
    assert!(!sends("early").await?, "a turn has begun since");
    hook_at(60)?;
    assert!(sends("late").await?, "it has ended since");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn to_refuse_a_request_is_an_esc_like_any_other() -> Result<()> {
    let f = resting("codex").await?;
    asks_for_approval(&f)?;
    f.draw("Bash(touch x)\nDo you want to proceed?\n1. Yes\n2. No\n")
        .await?;
    let id = &f.pane.instance_id;
    let before = Utc::now();
    {
        let mut drafts = f.mesh.drafts.lock().unwrap();
        drafts.entry(id.clone()).or_default().last_esc = Some(before);
    }
    let deny = json!({"permId": "p-1", "decision": "deny"});
    phone(&f, "approve", None, deny).await?;
    assert_eq!(f.received().await?, ESC);
    let noted = f.mesh.last_esc(id).context("noted")?;
    assert!((noted - before).num_milliseconds() >= 1500);
    f.close().await;

    // The user has answered in the terminal meanwhile.
    let f = resting("codex").await?;
    let id = &f.pane.instance_id;
    let looked_at = f.mesh.last_key(id);
    f.keys("y").await?;
    let key = f.mesh.esc_key(&f.pane.pane_key, id).await;
    assert!(!f.mesh.write_esc(&key, looked_at).await?);
    assert_eq!(f.received().await?, "");
    f.close().await;
    Ok(())
}

/// The process of the agent does not take the message, so that it goes into the
/// input box.
#[tokio::test]
async fn one_esc_ends_a_turn_whatever_way_the_message_takes() -> Result<()> {
    for program in ["agy", "pi"] {
        let f = resting(program).await?;
        let _silent = f.mesh.mailboxes.silent_reader(&f.pane.instance_id);
        change(&f, |r| r.session.status = SessionStatus::Running)?;
        send(&f, "go", "interrupt").await?;
        let received = f.received().await?;
        assert_eq!(received, "\x1b\x1b[200~go\x1b[201~\r", "{program}");
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn a_menu_after_a_turn_is_not_from_the_command_before_it() -> Result<()> {
    let f = resting("codex").await?;
    send(&f, "/model", "auto").await?;
    for status in [SessionStatus::Running, SessionStatus::Idle] {
        let mut now = record(&f)?;
        now.session.status = status;
        f.mesh.publish_session(&mut now, false, &[])?;
    }
    f.draw(MENU).await?;
    let before = f.received().await?;
    let sent = send(&f, "next", "auto").await?;
    assert_eq!(sent["deliveryApplied"], "queued", "{sent}");
    assert_eq!(f.received().await?, before);
    f.close().await;
    Ok(())
}

/// How the user has sent the message for which Esc was pressed.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Sent {
    /// An ordinary one, after a menu that the phone has opened.
    OwnMenu,
    SendNow,
    Interrupt,
    InterruptATurn,
}

/// The daemon has pressed Esc and waits for it to work. What the agent asks just
/// then was not there when Esc was pressed.
async fn asked_after_esc(sent: Sent) -> Result<()> {
    let f = match sent {
        Sent::InterruptATurn => resting("claude").await?,
        _ => with_a_menu("claude").await?,
    };
    match sent {
        Sent::InterruptATurn => change(&f, |r| r.session.status = SessionStatus::Running)?,
        Sent::OwnMenu => {}
        // The button is needed only then.
        _ => f.keys("\x1b[B").await?,
    }
    let before = f.received().await?.len();
    let (mesh, pane) = (f.mesh.clone(), f.pane.clone());
    at(&f, "after Esc", async move {
        let asks = json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash",
            "tool_input": {"command": "touch x"}});
        let work = mesh.db(move |m| crate::runtime::hook_from_agent(m, &pane, asks));
        assert!(work.await.unwrap(), "the hook was ignored");
    });
    let delivery = match sent {
        Sent::OwnMenu => "auto",
        Sent::SendNow => "cut_in",
        _ => "interrupt",
    };
    let answer = send(&f, "next", delivery).await?;
    ensure!(f.mesh.pauses.lock().unwrap().is_empty(), "no Esc: {answer}");
    let is_kept = async |when: &str| -> Result<()> {
        let now = record(&f)?;
        let sessions = SessionService::new(f.mesh.store.clone());
        ensure!(f.received().await?[before..] == *ESC, "written {when}");
        ensure!(now.session.status == SessionStatus::Waiting, "state {when}");
        ensure!(
            sessions.has_pending(&now.session.id, &now.run_id)?,
            "approval {when}"
        );
        ensure!(f.mesh.has_dialog(&f.pane.instance_id), "dialog {when}");
        Ok(())
    };
    is_kept("at once").await?;
    assert_eq!(waits_because(Ok(answer))?, "menu_open");
    for _ in 0..3 {
        ensure!(!deliver(&f).await?, "delivered later");
    }
    is_kept("later").await?;
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_approval_after_the_esc_of_an_ordinary_message_stays() -> Result<()> {
    asked_after_esc(Sent::OwnMenu).await
}

#[tokio::test]
async fn an_approval_after_the_esc_of_send_now_stays() -> Result<()> {
    asked_after_esc(Sent::SendNow).await
}

#[tokio::test]
async fn an_approval_after_the_esc_of_an_interrupt_stays() -> Result<()> {
    asked_after_esc(Sent::Interrupt).await
}

#[tokio::test]
async fn an_approval_after_the_esc_that_ends_a_turn_stays() -> Result<()> {
    asked_after_esc(Sent::InterruptATurn).await
}

/// The same where the message goes past the input box.
#[tokio::test]
async fn an_approval_after_esc_keeps_a_message_out_of_the_mailbox() -> Result<()> {
    for program in ["agy", "pi"] {
        let f = resting(program).await?;
        let mail = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
        change(&f, |r| r.session.status = SessionStatus::Running)?;
        let (mesh, id) = (f.mesh.clone(), f.pane.instance_id.clone());
        at(&f, "after Esc", async move {
            asks_in(&mesh, &id).unwrap();
        });
        let sent = send(&f, "next", "interrupt").await?;
        assert!(f.mesh.pauses.lock().unwrap().is_empty(), "{program}");
        assert_eq!(waits_because(Ok(sent))?, "menu_open", "{program}");
        assert!(!deliver(&f).await?);
        assert!(mail.lock().unwrap().is_empty(), "{program}");
        assert_eq!(f.received().await?, ESC, "{program}");
        assert_eq!(f.status()?, SessionStatus::Waiting, "{program}");
        f.close().await;
    }
    Ok(())
}

/// Something else than a request happens while Esc works.
#[tokio::test]
async fn what_is_pressed_or_begins_after_esc_is_not_forgotten() -> Result<()> {
    for turn in [false, true] {
        let f = with_a_menu("claude").await?;
        let before = f.received().await?.len();
        let (mesh, pane) = (f.mesh.clone(), f.pane.clone());
        at(&f, "after Esc", async move {
            if turn {
                let begins = json!({"hook_event_name": "UserPromptSubmit", "prompt": "go"});
                let work = mesh.db(move |m| crate::runtime::hook_from_agent(m, &pane, begins));
                assert!(work.await.unwrap());
            } else {
                let keys = b"/model\r";
                mesh.note_input(&pane.instance_id, keys).await.unwrap();
            }
        });
        let sent = send(&f, "next", "auto").await?;
        if turn {
            assert_eq!(f.status()?, SessionStatus::Running, "{sent}");
        } else {
            assert_eq!(waits_because(Ok(sent))?, "menu_unknown");
            assert!(!deliver(&f).await?);
            assert_eq!(f.received().await?[before..], *ESC);
        }
        f.close().await;
    }
    Ok(())
}

/// The text of an answer comes after Esc too, and ends with Enter.
#[tokio::test]
async fn an_answer_is_not_typed_into_the_next_request() -> Result<()> {
    use axon_proto::v1::{PendingQuestion, PromptQuestion, PromptQuestionOption};
    let f = resting("pi").await?;
    f.draw("Waiting for user input\nPick\n1. one\n2. two\nEnter to confirm\n")
        .await?;
    let mut now = record(&f)?;
    let options = ["one", "two"].map(|label| PromptQuestionOption {
        id: label.into(),
        label: label.into(),
        ..Default::default()
    });
    let question = PendingQuestion {
        ask_id: "q-1".into(),
        session_id: now.session.id.clone(),
        questions: vec![PromptQuestion {
            id: "pick".into(),
            question: "Pick".into(),
            options: options.into(),
            ..Default::default()
        }],
        created_at: Utc::now(),
        ..Default::default()
    };
    let item = axon_proto::v1::TimelineItem {
        id: "t-q".into(),
        item_type: axon_proto::v1::TimelineItemType::Question,
        ts: Utc::now(),
        question: Some(question),
        ..Default::default()
    };
    now.session.status = SessionStatus::Waiting;
    f.mesh.publish_session(&mut now, false, &[item])?;
    let id = f.pane.instance_id.clone();
    {
        let asks = json!({"tool_name": "ask", "permId": "q-1"});
        let mut dialogs = f.mesh.dialogs.lock().unwrap();
        dialogs.report(&id, Event::Question, &asks);
    }
    let mesh = f.mesh.clone();
    at(&f, "after Esc", async move {
        asks_in(&mesh, &id).unwrap();
    });
    let answer = json!({"askId": "q-1", "answers": {"pick": {"customText": "mine"}}});
    let answered = phone(&f, "answer", None, answer).await;
    assert!(f.mesh.pauses.lock().unwrap().is_empty(), "{answered:?}");
    let received = f.received().await?;
    assert!(!received.contains("mine"), "{received:?}");
    assert!(!received.contains('\r'), "{received:?}");
    assert_eq!(refused(answered).await?, "conflict");
    assert_eq!(f.status()?, SessionStatus::Waiting);
    assert!(f.mesh.has_dialog(&f.pane.instance_id));
    f.close().await;
    Ok(())
}

/// The agent does not work, so the phone has to tell what an ordinary message
/// waits for.
#[tokio::test]
async fn an_ordinary_message_tells_what_it_waits_for() -> Result<()> {
    let reason = async |f: &AgentFixture, delivery: &str| -> Result<String> {
        let before = f.received().await?.len();
        let because = waits_because(send(f, "next", delivery).await)?;
        ensure!(f.received().await?.len() == before, "something was written");
        Ok(because)
    };
    for program in AGENTS {
        // It works, or the user wants that the message waits.
        if program != "claude" {
            let f = resting(program).await?;
            change(&f, |r| r.session.status = SessionStatus::Running)?;
            assert_eq!(reason(&f, "auto").await?, "", "{program} works");
            f.close().await;
        }
        let f = resting(program).await?;
        assert_eq!(reason(&f, "queue").await?, "", "{program}");
        f.close().await;

        // A menu that was opened in the terminal.
        let f = resting(program).await?;
        f.keys("/model\r").await?;
        let is_drawn = matches!(program, "codex" | "agy");
        if is_drawn {
            f.draw(MENU).await?;
        }
        let code = ["menu_unknown", "menu_open"][usize::from(is_drawn)];
        assert_eq!(reason(&f, "auto").await?, code, "{program}");
        f.close().await;

        let f = resting(program).await?;
        f.keys("half a word").await?;
        assert_eq!(reason(&f, "auto").await?, "conflict", "{program}");
        f.close().await;
    }
    Ok(())
}

/// Nothing is known yet, as after `/new`.
#[tokio::test]
async fn a_message_for_an_agent_of_unknown_state_tells_the_reason() -> Result<()> {
    let f = resting("codex").await?;
    change(&f, |r| {
        r.state_known = false;
        r.session.status = SessionStatus::Running;
    })?;
    f.mesh.unreported_quiet_ms.store(60_000, Relaxed);
    let sent = send(&f, "next", "auto").await;
    let code = waits_because(sent)?;
    assert_eq!(code, "agent_starting");
    f.close().await;
    Ok(())
}

/// The user has chosen that it waits.
#[tokio::test]
async fn a_message_for_the_queue_presses_no_esc() -> Result<()> {
    for program in AGENTS {
        let f = with_a_menu(program).await?;
        let before = f.received().await?;
        waits_because(send(&f, "next", "queue").await)?;
        assert_eq!(f.received().await?, before, "{program}");
        f.close().await;
    }
    Ok(())
}

/// A command that nobody here knows can ask for a permission as well.
#[tokio::test]
async fn esc_closes_only_what_a_known_command_has_opened() -> Result<()> {
    for command in ["/mine", "/model high"] {
        for program in AGENTS {
            let f = resting(program).await?;
            send(&f, command, "auto").await?;
            f.draw(MENU).await?;
            let sent = send(&f, "next", "auto").await?;
            let received = f.received().await?;
            let esc = received.replace("\x1b[200~", "").replace("\x1b[201~", "");
            assert!(!esc.contains(ESC), "{program} {command}: {received:?}");
            if matches!(program, "codex" | "agy") {
                assert_eq!(waits_because(Ok(sent))?, "menu_open", "{program}");
            }
            f.close().await;
        }
    }
    Ok(())
}

/// To switch the model takes a while, and the user can open a menu meanwhile.
#[tokio::test]
async fn a_switch_of_the_model_does_not_deny_a_later_menu() -> Result<()> {
    let f = resting("claude").await?;
    let id = &f.pane.instance_id;
    let commanded = || {
        let drafts = f.mesh.drafts.lock().unwrap();
        drafts.get(id).is_some_and(|d| d.commanded.is_some())
    };
    for (command, later) in [("/model", false), ("/config", true)] {
        send(&f, command, "auto").await?;
        assert!(commanded());
        if later {
            f.keys("\x1b[B").await?;
        }
        f.mesh.no_menu(id);
        assert_eq!(commanded(), later);
    }
    f.close().await;
    Ok(())
}

/// Whoever wants to write next must learn that the box is not free, whatever
/// else is checked before the message is written.
#[tokio::test]
async fn esc_does_not_promise_a_free_box() -> Result<()> {
    use crate::{
        way_out::{Purpose, Text},
        workers::gate::Refusal,
    };
    for asked in [false, true] {
        let f = with_a_menu("claude").await?;
        let (mesh, id) = (f.mesh.clone(), f.pane.instance_id.clone());
        at(&f, "after Esc", async move {
            if asked {
                asks_in(&mesh, &id).unwrap();
            }
        });
        let key = f.mesh.esc_key(&f.pane.pane_key, &f.pane.instance_id).await;
        let freed = f.mesh.free_box(&key, Purpose::OwnMenu, Text::MayGo).await?;
        let expected = if asked { Err(Refusal::Menu) } else { Ok(true) };
        assert_eq!(freed, expected);
        f.close().await;
    }
    Ok(())
}

/// What the hook of this agent reports.
async fn hook(f: &AgentFixture, program: &'static str, payload: Value) -> Result<()> {
    let pane = f.pane.clone();
    let work = f
        .mesh
        .db(move |m| crate::runtime::hook_from(m, &pane, program, payload));
    ensure!(work.await?, "the hook was ignored");
    Ok(())
}

/// Codex asks for a permission, itself or through a subagent.
async fn asks_to_run(f: &AgentFixture, id: &str, agent: &str) -> Result<()> {
    let asks = json!({"hook_event_name": "PermissionRequest", "permId": id, "agent_id": agent,
        "tool_name": "exec_command", "tool_input": {"cmd": format!("touch {id}")}});
    hook(f, "codex", asks).await
}

async fn has_run(f: &AgentFixture, id: &str, agent: &str) -> Result<()> {
    let ran = json!({"hook_event_name": "PostToolUse", "agent_id": agent,
        "tool_name": "exec_command", "tool_input": {"cmd": format!("touch {id}")}});
    hook(f, "codex", ran).await
}

/// Codex asks a question, and shows it.
async fn asks_a_question(f: &AgentFixture, id: &str) -> Result<()> {
    let options = json!([{"label": "one"}, {"label": "two"}]);
    let asks = json!({"hook_event_name": "PreToolUse", "askId": id,
        "tool_name": "request_user_input_async",
        "tool_input": {"questions": [{"question": format!("Pick {id}"), "options": options}]}});
    hook(f, "codex", asks).await?;
    let menu = "\x1b[?2004h\x1b[?25l\nWaiting for user input\n";
    f.draw(&format!(
        "{menu}Pick {id}\n1. one\n2. two\nEnter to confirm\n"
    ))
    .await
}

/// Words of the user, which can only be typed once the question is gone.
async fn answers(f: &AgentFixture, id: &str) -> Result<Value> {
    let answer = json!({"selectedIds": ["opt-1"], "customText": "mine"});
    let body = json!({"askId": id, "answers": {"q1": answer}});
    phone(f, "answer", None, body).await
}

fn state_of(f: &AgentFixture, id: &str) -> Result<PromptState> {
    let now = record(f)?;
    let (session, run) = (&now.session.id, &now.run_id);
    let store = || f.mesh.store.clone();
    let approval = axon_dispatch::ApprovalService::new(store()).get(session, run, id)?;
    let question = axon_dispatch::QuestionService::new(store()).get(session, run, id)?;
    let state = approval.map(|(state, _)| state);
    state
        .or(question.map(|(state, _)| state))
        .context("no such request")
}

/// Was the answer typed after a single Esc?
async fn is_typed(f: &AgentFixture, before: usize) -> Result<bool> {
    let received = f.received().await?[before..].to_owned();
    let typed = received.strip_prefix("\x1b\x1b[200~");
    Ok(typed.is_some_and(|t| t.contains("mine") && t.ends_with("\x1b[201~\r")))
}

/// With the question gone, the approval of the subagent would get the text. So
/// nothing is touched until the user has dealt with that.
#[tokio::test]
async fn a_question_beside_another_request_stays_as_it_is() -> Result<()> {
    let f = resting("codex").await?;
    asks_to_run(&f, "p-1", "sub").await?;
    asks_a_question(&f, "q-1").await?;
    for _ in 0..2 {
        assert_eq!(refused(answers(&f, "q-1").await).await?, "conflict");
        assert_eq!(f.received().await?, "");
        assert_eq!(state_of(&f, "q-1")?, PromptState::Pending);
        assert_eq!(state_of(&f, "p-1")?, PromptState::Pending);
        assert_eq!(f.status()?, SessionStatus::Waiting);
    }
    has_run(&f, "p-1", "sub").await?;
    assert_eq!(state_of(&f, "p-1")?, PromptState::Expired);
    answers(&f, "q-1").await?;
    assert!(is_typed(&f, 0).await?);
    f.close().await;
    Ok(())
}

/// No agent reports that. The next thing that it asks shows it.
#[tokio::test]
async fn what_was_refused_in_the_terminal_bars_no_answer() -> Result<()> {
    for key in [ESC, "n"] {
        let f = resting("codex").await?;
        asks_to_run(&f, "p-1", "").await?;
        f.keys(key).await?;
        // Nothing has shown yet that it is gone.
        assert!(f.mesh.has_dialog(&f.pane.instance_id));
        asks_a_question(&f, "q-1").await?;
        answers(&f, "q-1").await?;
        assert!(is_typed(&f, 0).await?, "{key:?}");
        assert_eq!(state_of(&f, "p-1")?, PromptState::Expired, "{key:?}");
        // Nor does it hold up any message.
        let id = &f.pane.instance_id;
        assert!(!f.mesh.dialogs.lock().unwrap().is_open(id), "{key:?}");
        f.close().await;
    }
    Ok(())
}

/// The state of the agent shows it too, and then the phone need not press
/// anything.
#[tokio::test]
async fn what_was_refused_in_the_terminal_does_not_stay() -> Result<()> {
    for program in ["codex", "claude"] {
        let f = resting(program).await?;
        let own = match program {
            "claude" => Some(OwnFile::of(&f).await?),
            _ => None,
        };
        asks_for_approval(&f)?;
        match &own {
            Some(own) => own.says("waiting", 5)?,
            None => f.draw(MENU).await?,
        }
        f.keys("n").await?;
        sleep(Duration::from_millis(1500)).await;
        f.mesh.sample_screen(f.pane.clone()).await?;
        assert_eq!(state_of(&f, "p-1")?, PromptState::Pending, "{program}");
        match &own {
            Some(own) => own.says("idle", 0)?,
            None => f.draw(READY).await?,
        }
        for _ in 0..50 {
            f.mesh.sample_screen(f.pane.clone()).await?;
            if state_of(&f, "p-1")? != PromptState::Pending {
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(state_of(&f, "p-1")?, PromptState::Expired, "{program}");
        assert!(!f.mesh.has_dialog(&f.pane.instance_id), "{program}");
        assert_ne!(f.status()?, SessionStatus::Waiting, "{program}");
        f.close().await;
    }
    Ok(())
}

/// The question is over, and does not bar the answer to the next one.
#[tokio::test]
async fn an_answer_that_failed_leaves_nothing_behind() -> Result<()> {
    let f = resting("codex").await?;
    asks_a_question(&f, "q-1").await?;
    let (mesh, pane) = (f.mesh.clone(), f.pane.clone());
    at(&f, "after Esc", async move {
        let asks = json!({"hook_event_name": "PermissionRequest", "permId": "p-1",
            "tool_name": "exec_command", "tool_input": {"cmd": "touch p-1"}});
        let work = mesh.db(move |m| crate::runtime::hook_from(m, &pane, "codex", asks));
        assert!(work.await.unwrap(), "the hook was ignored");
    });
    assert_eq!(refused(answers(&f, "q-1").await).await?, "conflict");
    assert_eq!(f.received().await?, ESC);
    assert_eq!(state_of(&f, "p-1")?, PromptState::Pending);
    has_run(&f, "p-1", "").await?;
    asks_a_question(&f, "q-2").await?;
    answers(&f, "q-2").await?;
    assert!(is_typed(&f, ESC.len()).await?);
    f.close().await;
    Ok(())
}

/// The user uses the terminal just then, so nothing is written.
#[tokio::test]
async fn an_answer_that_was_not_begun_can_be_given_again() -> Result<()> {
    let f = resting("codex").await?;
    asks_a_question(&f, "q-1").await?;
    let press = |f: &AgentFixture| {
        let (mesh, id) = (f.mesh.clone(), f.pane.instance_id.clone());
        at(f, "before Esc", async move {
            mesh.note_input(&id, b"\x1b[B").await.unwrap();
        });
    };
    press(&f);
    assert_eq!(refused(answers(&f, "q-1").await).await?, "conflict");
    assert_eq!(f.received().await?, "");
    assert_eq!(state_of(&f, "q-1")?, PromptState::Pending);
    answers(&f, "q-1").await?;
    assert!(is_typed(&f, 0).await?);
    f.close().await;

    let f = resting("codex").await?;
    asks_for_approval(&f)?;
    f.draw("Bash(touch x)\nDo you want to proceed?\n1. Yes\n2. No\n")
        .await?;
    press(&f);
    let deny = json!({"permId": "p-1", "decision": "deny"});
    let denied = phone(&f, "approve", None, deny.clone()).await;
    assert_eq!(refused(denied).await?, "conflict");
    assert_eq!(state_of(&f, "p-1")?, PromptState::Pending);
    phone(&f, "approve", None, deny).await?;
    assert_eq!(f.received().await?, ESC);
    f.close().await;
    Ok(())
}

/// One Esc for each, and one more if the agent itself still works.
#[tokio::test]
async fn an_interrupt_refuses_all_that_is_asked() -> Result<()> {
    for (asked, esc) in [(vec!["sub", ""], 2), (vec!["sub"], 2), (vec![""], 1)] {
        let f = resting("codex").await?;
        for (n, agent) in asked.iter().enumerate() {
            asks_to_run(&f, &format!("p-{n}"), agent).await?;
        }
        let sent = send(&f, "go", "interrupt").await?;
        assert_eq!(sent["deliveryApplied"], "interrupted", "{asked:?}");
        let expected = format!("{}\x1b[200~go\x1b[201~\r", ESC.repeat(esc));
        assert_eq!(f.received().await?, expected, "{asked:?}");
        for n in 0..asked.len() {
            assert_eq!(state_of(&f, &format!("p-{n}"))?, PromptState::Expired);
        }
        f.close().await;
    }
    Ok(())
}

/// The button of the phone that stops the agent sends nothing but this key.
#[tokio::test]
async fn esc_from_the_phone_refuses_what_the_agent_asks() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        asks_for_approval(&f)?;
        phone(&f, "keys", None, json!({"keys": ["Esc"]})).await?;
        assert_eq!(f.received().await?, ESC, "{program}");
        assert_eq!(state_of(&f, "p-1")?, PromptState::Expired, "{program}");
        assert!(!f.mesh.has_dialog(&f.pane.instance_id), "{program}");
        assert_eq!(f.status()?, SessionStatus::Idle, "{program}");
        // It is a plain key again.
        phone(&f, "keys", None, json!({"keys": ["Esc"]})).await?;
        assert_eq!(f.received().await?, ESC.repeat(2), "{program}");
        f.close().await;
    }
    Ok(())
}
