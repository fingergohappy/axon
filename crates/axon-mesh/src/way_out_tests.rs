//! The rule: whatever is not known about an agent, a message from the phone
//! arrives by itself, or the phone can make it arrive. Nothing may need a key
//! in the terminal. And nothing is ever written into an open menu.
use std::{path::PathBuf, sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::{Context, Result, ensure};
use axon_dispatch::{SessionRecord, SessionService};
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
const AGENTS: [&str; 4] = ["claude", "codex", "agy", "pi"];

/// Longer than any step takes on a busy machine.
const LIMIT: Duration = Duration::from_secs(60);

/// What never comes must fail the test, not hold it up.
async fn soon<T>(what: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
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
async fn deliver(f: &AgentFixture) -> Result<bool> {
    let work = f.mesh.deliver_pane(&f.pane.pane_key, &[]);
    soon("the daemon to deliver", work).await
}

fn provider(program: &str) -> ProviderId {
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

async fn phone(f: &AgentFixture, action: &str, item: Option<&str>, body: Value) -> Result<Value> {
    let item = item.map(str::to_owned);
    let work = crate::interaction::handle(&f.mesh, record(f)?, action, item, Method::POST, body);
    soon(&format!("the answer to {action}"), work).await
}

/// Something was reported through a hook, as far as this daemon knows.
fn has_reported(f: &AgentFixture, program: &str) -> Result<()> {
    let id = &f.pane.instance_id;
    f.mesh
        .note_prompt_report(id, provider(program), Event::ToolUse, &json!({}))?;
    change(f, |r| r.hook_reported = true)
}

/// The time passes in which the user presses nothing.
fn a_minute_passes(f: &AgentFixture) {
    let past = chrono::Duration::seconds(61);
    let mut drafts = f.mesh.drafts.lock().unwrap();
    if let Some(draft) = drafts.get_mut(&f.pane.instance_id) {
        for time in [&mut draft.commanded, &mut draft.menu_closed] {
            *time = time.map(|t| t - past);
        }
        draft.last_key = draft.last_key.map(|t| t - past);
    }
    let mut sent = f.mesh.last_sent.lock().unwrap();
    if let Some(sent) = sent.get_mut(&f.pane.instance_id) {
        *sent -= past;
    }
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

/// The agent reports nothing more, which is the worst that can happen.
async fn way(case: Case) -> Result<Way> {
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
    a_minute_passes(&f);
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
    let pressed = tokio::select! {
        pressed = press => pressed,
        failed = react => Err(failed.unwrap_err()),
    };
    // If the daemon cannot look at the agent in time, as on a busy machine, it
    // says that it does not know the outcome. Then the user can press again.
    let unknown = |r: &Result<Value>| {
        let error = r.as_ref().err().map(ToString::to_string);
        error.is_some_and(|e| e == "delivery outcome unknown")
    };
    let is_again = unknown(&pressed);
    let mut pressed = pressed;
    for n in 3..6 {
        if !unknown(&pressed) {
            break;
        }
        let id = format!("m-{n}");
        let body = json!({"text": "plain", "messageId": id, "delivery": "interrupt"});
        pressed = phone(&f, "prompt", None, body).await;
    }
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
    ensure!(
        esc_first || case.mailbox || case.own,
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
        .map(|case| async move { (case, way(case).await) })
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

/// The user presses this in the phone.
async fn send(f: &AgentFixture, text: &str, delivery: &str) -> Result<Value> {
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

/// An agent that rests, and whose hooks work.
async fn resting(program: &str) -> Result<AgentFixture> {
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
async fn a_menu_that_nobody_uses_is_closed_for_what_waits() -> Result<()> {
    for (program, enter) in [("pi", false), ("pi", true), ("claude", false)] {
        let f = resting(program).await?;
        send(&f, "/model", "auto").await?;
        if enter {
            f.keys("\r").await?;
        }
        let sent = send(&f, "next", "auto").await?;
        assert_eq!(sent["deliveryApplied"], "queued", "{program}: {sent}");
        assert!(!deliver(&f).await?, "it may be in use");
        assert!(f.received().await?.ends_with("\x1b[200~/model\x1b[201~\r"));
        if enter {
            sleep(Duration::from_secs(3)).await;
        } else {
            a_minute_passes(&f);
        }
        assert!(!deliver(&f).await?);
        let received = f.received().await?;
        assert!(received.ends_with("\r\x1b"), "{program}: {received:?}");
        assert!(deliver(&f).await?, "{program}");
        assert!(arrived(&f, "next").await?);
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

    // A menu that was open then cannot be told from a draft.
    f.report(SessionStatus::Idle)?;
    send(&f, "/model", "auto").await?;
    f.mesh.db(|_| Ok(())).await?;
    f.restart().await?;
    quick(&f);
    let result = phone(&f, "send-now", None, json!({"text": "two"})).await;
    assert_eq!(refused(result).await?, "menu_unknown");
    assert!(!f.received().await?.contains("two"));

    // Another process has reported nothing.
    change(&f, |r| r.process = "1:1".into())?;
    f.mesh.sample_screen(f.pane.clone()).await?;
    assert!(!record(&f)?.hook_reported);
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
    assert!(!now.state_known && !now.hook_reported);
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

    // The end of a dialog was missed.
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
                assert_eq!(refused(sent).await?, "menu_open", "{program}");
                assert_eq!(received, "\x1b".repeat(3), "{program}: only Esc");
            }
            f.close().await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_interrupt_answers_no_request_that_the_phone_shows() -> Result<()> {
    for program in AGENTS {
        let f = resting(program).await?;
        let now = record(&f)?;
        let approval = axon_proto::v1::PendingApproval {
            perm_id: "p-1".into(),
            session_id: now.session.id.clone(),
            command: "touch x".into(),
            summary: String::new(),
            description: String::new(),
            screen_tail: String::new(),
            status: Default::default(),
            created_at: Utc::now(),
            resolved_at: None,
        };
        let item = axon_proto::v1::TimelineItem {
            id: "t-1".into(),
            item_type: axon_proto::v1::TimelineItemType::Approval,
            ts: Utc::now(),
            approval: Some(approval),
            ..Default::default()
        };
        let id = f.pane.instance_id.clone();
        change(&f, |r| r.session.status = SessionStatus::Waiting)?;
        f.mesh.publish_session(&mut record(&f)?, false, &[item])?;
        f.mesh.dialogs.lock().unwrap().report(
            &id,
            Event::Permission,
            &json!({"tool_name": "Bash"}),
        );
        let result = send(&f, "go", "interrupt").await;
        assert_eq!(refused(result).await?, "menu_open", "{program}");
        assert_eq!(f.received().await?, "", "{program}");
        // Nobody can answer it any more.
        SessionService::new(f.mesh.store.clone()).expire_prompts(&now.session.id, &now.run_id)?;
        send(&f, "go", "interrupt").await?;
        assert!(arrived(&f, "go").await?, "{program}");
        f.close().await;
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
