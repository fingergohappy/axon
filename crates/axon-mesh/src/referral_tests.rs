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
    Ok(ReferralService::new(f.mesh.store.clone()).state(id)?)
}

/// The lead has the message and has looked at all of it.
async fn looks(f: &AgentFixture, lead: &InstanceId, id: &str) -> Result<()> {
    let service = ReferralService::new(f.mesh.store.clone());
    service.is_asked(id, Some((lead, "lead")))?;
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
