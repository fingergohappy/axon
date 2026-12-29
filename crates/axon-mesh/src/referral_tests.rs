//! What can happen between two steps of asking a lead.
use anyhow::Result;
use axon_dispatch::{ApprovalService, PromptState};
use axon_proto::v2::DispatchDeliveryMode;
use serde_json::{Value, json};

use super::*;
use crate::agent_fixture::AgentFixture;

/// An agent that works on a task, and the launch of the one that gave it.
async fn agents() -> Result<(AgentFixture, InstanceId)> {
    let f = AgentFixture::new().await?;
    f.report(SessionStatus::Idle)?;
    let inbox = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    f.mesh
        .submit(&f.dispatch("task", DispatchDeliveryMode::Safe)?)
        .await?;
    f.mesh.deliver_pane(&f.pane.pane_key, &[]).await?;
    assert_eq!(inbox.lock().unwrap().len(), 1);
    let lead = f.mesh.lookup(&f.sender)?;
    let watchdog = WatchdogService::new(f.mesh.store.clone());
    watchdog.watch_sender("task", &lead.instance_id)?;
    watchdog.prove_sender("task")?;
    let mut record = f.mesh.providers.new_session(&lead, ProviderId::Claude)?;
    record.session.status = SessionStatus::Idle;
    record.state_known = true;
    SessionService::new(f.mesh.store.clone()).upsert(&record)?;
    f.report(SessionStatus::Running)?;
    Ok((f, lead.instance_id))
}

fn permission() -> Value {
    json!({"hook_event_name": "PermissionRequest", "tool_name": "Bash", "permId": "r-1",
        "tool_input": {"command": "rm -rf x"}})
}

fn asks(f: &AgentFixture, payload: Value) -> Result<String> {
    let id = crate::runtime::ask_lead(&f.mesh, &f.pane, &f.sender, payload)?;
    Ok(id.expect("the lead is to be asked"))
}

fn act(f: &AgentFixture, lead: &InstanceId, id: &str, action: Action) -> Act {
    Act {
        id: id.into(),
        lead: f.sender.clone(),
        instance: lead.clone(),
        action,
    }
}

fn state(f: &AgentFixture, id: &str) -> Result<Option<ReferralState>> {
    let found = ReferralService::new(f.mesh.store.clone()).get(id)?;
    Ok(found.map(|(state, ..)| state))
}

/// The lead has the message and has looked at all of it.
async fn looks(f: &AgentFixture, lead: &InstanceId, id: &str) -> Result<()> {
    let service = ReferralService::new(f.mesh.store.clone());
    assert!(service.is_asked(id, (lead, "lead"))?);
    f.mesh.act(act(f, lead, id, Action::Show)).await?;
    Ok(())
}

#[tokio::test]
async fn a_lead_can_act_as_soon_as_it_has_the_message() -> Result<()> {
    let (f, lead) = agents().await?;
    let id = asks(&f, permission())?;
    let _answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    let (mesh, show) = (f.mesh.clone(), act(&f, &lead, &id, Action::Show));
    let quick = f
        .mesh
        .mailboxes
        .quick_reader(&lead, async move |_| mesh.act(show).await);
    let (mesh, agent, asked) = (f.mesh.clone(), f.pane.instance_id.clone(), id.clone());
    tokio::spawn(async move { mesh.refer(asked, agent).await });
    let shown = quick.await.expect("a message")?;
    assert_eq!(shown["referral"]["input"]["command"], "rm -rf x");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_answer_that_reaches_nobody_leaves_the_request_to_the_user() -> Result<()> {
    let question = json!({"hook_event_name": "PreToolUse", "tool_name": "AskUserQuestion",
        "tool_use_id": "r-1", "tool_input": {"questions": [{"question": "Which?",
            "options": [{"label": "x"}, {"label": "y"}]}]}});
    let deny = || Action::Deny {
        reason: "no".into(),
    };
    let answer = || Action::Answer {
        answers: vec!["1".into()],
    };
    for (payload, action) in [(permission(), deny()), (question, answer())] {
        let (f, lead) = agents().await?;
        let id = asks(&f, payload)?;
        let waits = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
        looks(&f, &lead, &id).await?;
        // The process ends when all is checked.
        let leaves = Box::pin(async move { drop(waits) });
        f.mesh
            .pauses
            .lock()
            .unwrap()
            .insert("before the answer", leaves);
        let done = f.mesh.act(act(&f, &lead, &id, action)).await;
        let error = done.unwrap_err().to_string();
        assert!(error.contains("nothing waits for your answer"), "{error}");
        assert_eq!(f.received().await?, "", "no key is pressed");
        assert_eq!(state(&f, &id)?, Some(ReferralState::User));
        let sessions = SessionService::new(f.mesh.store.clone());
        let open = sessions.pending_approvals()?.len() + sessions.pending_questions()?.len();
        assert_eq!(open, 1);
        f.close().await;
    }
    Ok(())
}

/// The user is about to decide when `point` is reached, or when the lead turns
/// out to be away. What the lead has heard, and what is left to be done.
async fn decides_early(is_away: bool, succeeds: bool) -> Result<()> {
    let (f, lead) = agents().await?;
    let id = asks(&f, permission())?;
    let _answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    let inbox = (!is_away).then(|| f.mesh.mailboxes.full_reader(&lead));
    let sessions = SessionService::new(f.mesh.store.clone());
    let record = sessions.by_instance(f.pane.instance_id.as_str())?.unwrap();
    let approvals = ApprovalService::new(f.mesh.store.clone());
    let key = (record.session.id, record.run_id);
    let claims = {
        let (approvals, key) = (approvals.clone(), key.clone());
        Box::pin(async move { drop(approvals.claim(&key.0, &key.1, "r-1")) })
    };
    f.mesh
        .pauses
        .lock()
        .unwrap()
        .insert("the lead is found", claims);
    if is_away {
        approvals.claim(&key.0, &key.1, "r-1")?;
        DispatchService::new(f.mesh.store.clone()).close_watch("task")?;
    }
    let (mesh, asked, agent) = (f.mesh.clone(), id.clone(), f.pane.instance_id.clone());
    let refer = tokio::spawn(async move { mesh.refer(asked, agent).await });
    let is_claimed = || Ok::<_, anyhow::Error>(approvals.get(&key.0, &key.1, "r-1")?.unwrap().0);
    let start = Instant::now();
    while is_claimed()? != PromptState::Applying && start.elapsed() < RPC {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(is_claimed()?, PromptState::Applying);
    assert_eq!(state(&f, &id)?, Some(ReferralState::Asked));
    if succeeds {
        let decision = axon_proto::v1::ApprovalStatus::Approved;
        approvals.resolve(&key.0, &key.1, "r-1", decision)?;
        tokio::time::timeout(RPC, refer).await??;
    } else {
        approvals.release(&key.0, &key.1, "r-1")?;
        let start = Instant::now();
        while state(&f, &id)? != Some(ReferralState::User) {
            assert!(start.elapsed() < Duration::from_secs(5), "nobody is told");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let told = &sessions.list_as_told()?;
        let told = told.iter().find(|r| r.session.id == key.0).unwrap();
        assert_eq!(told.session.status, SessionStatus::Waiting);
    }
    if let Some(inbox) = inbox {
        assert!(inbox.lock().unwrap().is_empty(), "the lead was never asked");
    }
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_failed_decision_of_the_user_does_not_wait_for_a_lead_that_was_not_asked() -> Result<()> {
    decides_early(false, false).await?;
    decides_early(true, false).await
}

#[tokio::test]
async fn a_lead_that_was_not_asked_does_not_hear_what_became_of_it() -> Result<()> {
    decides_early(false, true).await
}

#[tokio::test]
async fn a_lead_is_told_that_the_user_was_quicker_with_an_answer() -> Result<()> {
    let (f, lead) = agents().await?;
    let question = json!({"hook_event_name": "PreToolUse", "tool_name": "AskUserQuestion",
        "tool_use_id": "r-1", "tool_input": {"questions": [{"question": "Which?",
            "options": [{"label": "x"}, {"label": "y"}]}]}});
    let id = asks(&f, question)?;
    let waits = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    looks(&f, &lead, &id).await?;
    let mesh = f.mesh.clone();
    let agent = f.pane.instance_id.clone();
    let quicker = Box::pin(async move {
        let record = SessionService::new(mesh.store.clone()).by_instance(agent.as_str());
        let record = record.unwrap().unwrap();
        let questions = axon_dispatch::QuestionService::new(mesh.store.clone());
        let claimed = questions.claim(&record.session.id, &record.run_id, "r-1");
        claimed.unwrap();
        drop(waits);
    });
    f.mesh
        .pauses
        .lock()
        .unwrap()
        .insert("the question is read", quicker);
    let answers = vec!["1".into()];
    let done = f.mesh.act(act(&f, &lead, &id, Action::Answer { answers }));
    let error = done.await.unwrap_err().to_string();
    assert!(error.contains("already claimed"), "{error}");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn hidden_characters_of_a_question_are_seen_and_the_agent_gets_its_own() -> Result<()> {
    let (f, lead) = agents().await?;
    // Another option is written as the card shows this one.
    let (which, label) = ("Which\u{202e}?", "x\u{200b}y");
    let question = |id: &str| {
        json!({"hook_event_name": "PreToolUse", "tool_name": "AskUserQuestion",
            "tool_use_id": id, "tool_input": {"questions": [{"question": which, "header": "a\u{ad}",
                "options": [{"label": "x\\u{200b}y"}, {"label": label, "description": "b\u{2066}"}]}]}})
    };
    let id = asks(&f, question("r-1"))?;
    let answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    let sessions = SessionService::new(f.mesh.store.clone());
    let card = serde_json::to_string(&sessions.pending_questions()?)?;
    assert!(!card.chars().any(is_hidden), "{card}");
    assert!(card.contains("Which\\\\u{202e}?"), "{card}");
    looks(&f, &lead, &id).await?;
    let record = sessions.by_instance(f.pane.instance_id.as_str())?.unwrap();
    let chosen = &sessions.pending_questions()?[0].questions[0];
    let body = json!({"askId": "r-1", "answers":
        {(chosen.id.clone()): {"selectedIds": [chosen.options[1].id]}}});
    let method = reqwest::Method::POST;
    interaction::handle(&f.mesh, record, "answer", None, method, body).await?;
    let crate::asker::Reply::Answers(said) = answer.await? else {
        panic!("no answers");
    };
    assert_eq!(said[which], label);

    // The same if the user answers in the terminal.
    asks(&f, question("r-2"))?;
    let mut ran = question("r-2");
    ran["hook_event_name"] = "PostToolUse".into();
    ran["tool_response"] = json!({"answers": {(which): label}});
    crate::runtime::hook_from(&f.mesh, &f.pane, "claude", ran)?;
    let record = sessions.by_instance(f.pane.instance_id.as_str())?.unwrap();
    let questions = axon_dispatch::QuestionService::new(f.mesh.store.clone());
    let answered = questions.get(&record.session.id, &record.run_id, "r-2")?;
    let answers = answered.unwrap().1.answers.expect("an answer");
    let second = |a: &axon_proto::v1::QuestionAnswer| a.selected_ids == ["opt-2"];
    assert!(answers.values().all(second), "{answers:?}");
    f.close().await;
    Ok(())
}

/// What the lead has answered, as the agent gets it.
async fn refused(f: &AgentFixture, lead: &InstanceId) -> Result<String> {
    let id = asks(f, permission())?;
    let answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    looks(f, lead, &id).await?;
    let reason = "take the other".into();
    f.mesh
        .act(act(f, lead, &id, Action::Deny { reason }))
        .await?;
    match answer.await? {
        crate::asker::Reply::Lead(says) => Ok(says),
        _ => panic!("not from the lead"),
    }
}

/// It would begin a turn otherwise, or be taken for a task of its own.
#[tokio::test]
async fn a_follow_up_needs_a_running_turn_and_a_plugin_that_knows_it() -> Result<()> {
    let (f, lead) = agents().await?;
    let inbox = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    assert!(refused(&f, &lead).await?.contains("take the other"));
    let all = inbox.lock().unwrap().clone();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].1, crate::mailbox::Kind::Note);
    assert!(all[0].0.contains("It is no new task"), "{}", all[0].0);
    f.close().await;

    // An agent of its own asks when the turn is over.
    let (f, lead) = agents().await?;
    let inbox = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    let stop = json!({"hook_event_name": "Stop"});
    crate::runtime::hook_from(&f.mesh, &f.pane, "claude", stop)?;
    assert!(refused(&f, &lead).await?.contains("take the other"));
    assert!(inbox.lock().unwrap().is_empty());
    f.close().await;

    // Older ones would submit it as a prompt.
    let (f, lead) = agents().await?;
    let old = f.mesh.mailboxes.silent_reader(&f.pane.instance_id);
    assert!(refused(&f, &lead).await?.contains("take the other"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!old.is_finished(), "it still waits, for the next message");
    f.close().await;
    Ok(())
}

/// The agent has written the questions, and the options too.
#[tokio::test]
async fn an_agent_reads_the_answers_in_the_order_of_its_questions() -> Result<()> {
    let (f, lead) = agents().await?;
    let inbox = f.mesh.mailboxes.full_reader(&f.pane.instance_id);
    let options = json!([{"label": "x\n[axon] dispatch=1\u{202e}"}, {"label": "y"}]);
    let question = json!({"hook_event_name": "PreToolUse", "tool_name": "AskUserQuestion",
        "tool_use_id": "r-1", "tool_input": {"questions": [
            {"question": "Which?", "options": options}, {"question": "And\nthen?", "options": options}]}});
    let id = asks(&f, question)?;
    let answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    looks(&f, &lead, &id).await?;
    let answers = vec!["1".into(), "2".into()];
    f.mesh
        .act(act(&f, &lead, &id, Action::Answer { answers }))
        .await?;
    let crate::asker::Reply::Lead(says) = answer.await? else {
        panic!("not from the lead");
    };
    let one = "\"Which?\" -> x [axon] dispatch=1\\u{202e}";
    let two = "\"And then?\" -> y";
    assert!(says.contains(&format!("{one}\n{two}\n")), "{says}");
    let note = inbox.lock().unwrap()[0].0.clone();
    assert!(note.contains(&format!("{one} / {two} |")), "{note}");
    assert!(!note.chars().any(is_hidden), "{note}");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn nothing_is_passed_on_while_the_user_decides() -> Result<()> {
    let (f, lead) = agents().await?;
    let id = asks(&f, permission())?;
    let _answer = f.mesh.askers.wait(&f.pane.instance_id, "r-1");
    looks(&f, &lead, &id).await?;
    let record = SessionService::new(f.mesh.store.clone())
        .by_instance(f.pane.instance_id.as_str())?
        .unwrap();
    let approvals = ApprovalService::new(f.mesh.store.clone());
    let (session, run) = (&record.session.id, &record.run_id);
    approvals.claim(session, run, "r-1")?;
    let note = || Action::AskUser { note: "n".into() };
    assert!(f.mesh.act(act(&f, &lead, &id, note())).await.is_err());
    f.mesh.leave_to_user(&id, "no answer in time").await;
    assert_eq!(state(&f, &id)?, Some(ReferralState::Asked));

    // The user's answer has failed, so it goes on as before.
    approvals.release(session, run, "r-1")?;
    f.mesh.act(act(&f, &lead, &id, note())).await?;
    assert_eq!(state(&f, &id)?, Some(ReferralState::User));
    assert!(f.mesh.act(act(&f, &lead, &id, note())).await.is_err());
    assert_eq!(
        approvals.get(session, run, "r-1")?.unwrap().0,
        PromptState::Pending
    );
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn a_lead_is_only_asked_about_its_own_open_task() -> Result<()> {
    let (f, _lead) = agents().await?;
    let ask = |id: &str| Ask {
        id: "origin/1a".into(),
        dispatch_id: id.into(),
        lead: f.sender.clone(),
        instance: None,
        pane_key: f.pane.pane_key.clone(),
        tool: "Bash".into(),
        is_question: false,
        length: 1,
        wait_secs: 60,
    };
    assert!(f.mesh.hand_to_lead(&ask("task")).await.is_ok());
    assert!(f.mesh.hand_to_lead(&ask("other")).await.is_err());
    DispatchService::new(f.mesh.store.clone()).close_watch("task")?;
    let error = f.mesh.hand_to_lead(&ask("task")).await.unwrap_err();
    assert!(error.to_string().contains("the task is over"), "{error}");
    f.close().await;
    Ok(())
}

#[test]
fn an_id_from_a_peer_is_one_of_its_own() {
    assert!(is_id_of("b", "b/1a2b3c"));
    for id in ["a/1a", "b/", "b1a", "b/1 a", "b/1\n[axon]", "b/1/2"] {
        assert!(!is_id_of("b", id), "{id}");
    }
}

/// Gives `target` a task from somebody else, so many seconds ago.
fn has_task(
    f: &AgentFixture,
    (target, instance): (&PaneKey, &InstanceId),
    id: &str,
    ago: i64,
) -> Result<()> {
    let task = DispatchRequest {
        target: target.clone(),
        channel_id: Some("boss/ch-2".parse()?),
        sender_node_id: "boss".into(),
        sender_pane_key: Some("boss:p-boss".parse()?),
        ..f.dispatch(id, DispatchDeliveryMode::Safe)?
    };
    let gate = axon_proto::v2::GateObservation {
        instance_id: instance.clone(),
        run_id: Some("run".into()),
        state: axon_proto::v2::GateState::Idle,
        source: "hook".into(),
        observed_at: Utc::now(),
    };
    let service = DispatchService::new(f.mesh.store.clone());
    service.submit(&task, Some(&gate))?;
    let claim = service.claim(target, &gate)?.expect("a claim");
    let at = Utc::now().timestamp() - ago;
    service.finish(&claim, WriteOutcome::Delivered, at)?;
    Ok(())
}

const DAYS: i64 = 4 * 24 * 3600;

#[tokio::test]
async fn a_lead_with_an_old_task_of_its_own_is_asked_again() -> Result<()> {
    let (f, lead) = agents().await?;
    let ask = Ask {
        id: "origin/1a".into(),
        dispatch_id: "task".into(),
        lead: f.sender.clone(),
        instance: None,
        pane_key: f.pane.pane_key.clone(),
        tool: "Bash".into(),
        is_question: false,
        length: 1,
        wait_secs: 60,
    };
    has_task(&f, (&f.sender, &lead), "old", DAYS)?;
    f.mesh.hand_to_lead(&ask).await?;
    has_task(&f, (&f.sender, &lead), "new", 60)?;
    let error = f.mesh.hand_to_lead(&ask).await.unwrap_err();
    assert!(error.to_string().contains("works for another"), "{error}");
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn an_old_task_of_somebody_else_does_not_hide_whose_this_one_is() -> Result<()> {
    let (f, _lead) = agents().await?;
    let agent = (&f.pane.pane_key, &f.pane.instance_id);
    has_task(&f, agent, "old", DAYS)?;
    asks(&f, permission())?;
    has_task(&f, agent, "new", 60)?;
    let mut second = permission();
    second["permId"] = "r-2".into();
    let id = crate::runtime::ask_lead(&f.mesh, &f.pane, &f.sender, second)?;
    assert_eq!(id, None, "nobody knows whose it is");
    f.close().await;
    Ok(())
}

/// It is most likely over, and what the agent does now is for somebody else.
#[tokio::test]
async fn an_old_task_alone_does_not_make_its_sender_a_lead() -> Result<()> {
    let (f, _lead) = agents().await?;
    DispatchService::new(f.mesh.store.clone()).close_watch("task")?;
    let agent = (&f.pane.pane_key, &f.pane.instance_id);
    let boss = "boss:p-boss".parse()?;
    has_task(&f, agent, "old", DAYS)?;
    let id = crate::runtime::ask_lead(&f.mesh, &f.pane, &boss, permission())?;
    assert_eq!(id, None);
    // The user is asked, as if there were no task.
    let sessions = SessionService::new(f.mesh.store.clone());
    assert_eq!(sessions.pending_approvals()?.len(), 1);
    has_task(&f, agent, "new", 60)?;
    let mut second = permission();
    second["permId"] = "r-2".into();
    assert!(crate::runtime::ask_lead(&f.mesh, &f.pane, &boss, second)?.is_some());
    f.close().await;
    Ok(())
}
