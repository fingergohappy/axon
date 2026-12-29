//! Asks the agent that gave a task (the lead) before the user, when the Claude
//! that works on it wants permission or has a question. The lead can refuse,
//! answer a question, or pass it on to the user together with its own judgement.
//! It can allow nothing: that takes the user.
//!
//! Meanwhile the user can see the request in the conversation and answer it, but
//! nothing rings and nothing counts as unread. Whoever decides first counts, and
//! the other one can see what it was.
//!
//! The node of the asking agent keeps the request and the time. The node of the
//! lead checks who the lead is and hands messages on. Whenever something does
//! not work out, the user gets the request as if there were no lead.
use std::time::{Duration, Instant};

use anyhow::Result;
use axon_dispatch::{
    DispatchService, Outcome, Referral, ReferralService, ReferralState, SessionRecord,
    SessionService, WatchdogService,
    dispatch::{WriteOutcome, is_notice_dispatch_id},
    tree::{PaneInstance, WorkspaceTreeService},
};
use axon_proto::{
    address::{InstanceId, PaneKey},
    config::Approvals,
    v1::{PendingApproval, PendingQuestion, ProviderId, SessionStatus},
    v2::DispatchRequest,
};
use axum::{
    Extension, Json,
    extract::{Query, State},
};
use chrono::Utc;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Api, Mesh,
    auth::{PeerHttpError, Sender},
    headless::{Caller, explain_peer},
    interaction,
    invoke::{is_hidden, plain_name, refusal},
    mailbox::Kind,
    push::Notice,
};

/// More than that the user gets at once.
const MAX_INPUT: usize = 64 * 1024;
/// What the lead writes for the user is read on a phone.
pub(crate) const MAX_NOTE: usize = 300;
const MAX_WORDS: usize = 2000;
const RPC: Duration = Duration::from_secs(10);
/// Of one value on the card that the user sees. A command is never cut.
const MAX_VALUE: usize = 2000;
const MAX_CARD: usize = 6000;
/// How long the process of a request may take until it waits for the answer.
const START: Duration = Duration::from_secs(3);
/// Claude announces a question before other hooks run, and asks after them.
const START_QUESTION: Duration = Duration::from_secs(5);

/// To the node of the lead. Nothing in it but the tool is up to the asking agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ask {
    id: String,
    dispatch_id: String,
    lead: PaneKey,
    /// Its launch. Without it, the node only says which one it is.
    instance: Option<InstanceId>,
    pane_key: PaneKey,
    tool: String,
    is_question: bool,
    length: usize,
    wait_secs: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Asked {
    instance: InstanceId,
    name: String,
}

/// To the node of the lead, once the user has decided.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Decided {
    id: String,
    dispatch_id: String,
    lead: PaneKey,
    instance: InstanceId,
    pane_key: PaneKey,
    outcome: Outcome,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "do", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum Action {
    Show,
    Deny {
        reason: String,
    },
    AskUser {
        note: String,
    },
    /// One for each question: the number of an option, several with commas, or text.
    Answer {
        answers: Vec<String>,
    },
}

/// To the node of the asking agent.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Act {
    id: String,
    lead: PaneKey,
    instance: InstanceId,
    action: Action,
}

/// From the command line. The ID begins with the node of the asking agent.
#[derive(Deserialize)]
pub(crate) struct Request {
    id: String,
    action: Action,
}

pub(crate) async fn request(
    State(m): State<Mesh>,
    caller: Caller,
    Json(request): Json<Request>,
) -> Api<Value> {
    let Some((node, id)) = request.id.split_once('/') else {
        return Err(refusal(StatusCode::BAD_REQUEST, "an ID looks like node/1a2b3c").into());
    };
    let caller_pid = caller.and_then(|Extension(info)| info.0.pid);
    let pane = match caller_pid {
        Some(pid) => m.caller_pane(pid).await?,
        None => None,
    };
    if let Action::Show = request.action
        && node == m.store.owner()
        && m.is_user(caller_pid, pane.as_ref()).await?
    {
        return Ok(Json(m.show(id).await?));
    }
    let Some(pane) = pane else {
        return Err(refusal(
            StatusCode::FORBIDDEN,
            "only the agent that gave the task can do this, in its own Axon pane",
        )
        .into());
    };
    let act = Act {
        id: id.into(),
        lead: pane.pane_key,
        instance: pane.instance_id,
        action: request.action,
    };
    if node == m.store.owner() {
        return Ok(Json(m.act(act).await?));
    }
    axon_proto::address::validate_node_name(node)?;
    if !m.peers.contains_key(node) {
        let text = format!("no host {node}, see `axon peers`");
        return Err(refusal(StatusCode::NOT_FOUND, text).into());
    }
    let done = m.post_with_timeout(node, "/peer/v1/referral/act", &act, RPC);
    let done = done.await;
    Ok(Json(done.map_err(|e| {
        explain_peer(node, "approvals by agents", e)
    })?))
}

pub(crate) async fn act(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(act): Json<Act>,
) -> Api<Value> {
    if act.lead.node_id() != node {
        return Err(axon_dispatch::Error::Forbidden.into());
    }
    Ok(Json(m.act(act).await?))
}

pub(crate) async fn ask(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(ask): Json<Ask>,
) -> Api<Asked> {
    if ask.pane_key.node_id() != node || !is_id_of(&node, &ask.id) {
        return Err(axon_dispatch::Error::Forbidden.into());
    }
    Ok(Json(m.hand_to_lead(&ask).await?))
}

pub(crate) async fn decided(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(decided): Json<Decided>,
) -> Api<Value> {
    if decided.pane_key.node_id() != node || !is_id_of(&node, &decided.id) {
        return Err(axon_dispatch::Error::Forbidden.into());
    }
    m.tell_lead(&decided).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
pub(crate) struct Limit {
    limit: usize,
}

/// What became of the requests of the agents on this node. Anybody here can read
/// it, so it says nothing of what was asked.
pub(crate) async fn list(
    State(m): State<Mesh>,
    Query(Limit { limit }): Query<Limit>,
) -> Api<Value> {
    let all = m.db(move |m| Ok(ReferralService::new(m.store.clone()).list(limit.min(1000))?));
    let all = all.await?.into_iter().map(|(state, r)| {
        json!({
            "id": r.id,
            "createdAt": r.created_at,
            "paneKey": r.pane_key,
            "lead": r.lead,
            "tool": r.tool,
            "isQuestion": r.is_question,
            "length": r.length,
            "state": state,
            "outcome": r.outcome,
            "whyUser": r.why_user,
        })
    });
    Ok(Json(all.collect::<Vec<_>>().into()))
}

fn view(state: ReferralState, r: &Referral, open: bool) -> Value {
    let end = r.created_at + r.wait_secs as i64;
    json!({
        "state": state,
        "open": open,
        "secondsLeft": (end - Utc::now().timestamp()).max(0),
        "referral": r,
    })
}

fn is_id_of(node: &str, id: &str) -> bool {
    id.strip_prefix(node)
        .and_then(|rest| rest.strip_prefix('/'))
        .is_some_and(|id| {
            (1..=32).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric())
        })
}

/// Nothing in it can move the cursor, or hide or turn around a part of it. What
/// could is written out instead, so that it can be seen.
pub fn visible(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match is_hidden(c) && !matches!(c, '\n' | '\t') {
            true => out.extend(c.escape_unicode()),
            false => out.push(c),
        }
    }
    out
}

fn one_line(text: &str) -> String {
    visible(&text.split_whitespace().collect::<Vec<_>>().join(" "))
}

/// What somebody has to give, in one line.
fn words(text: &str, what: &str, max: usize) -> Result<String> {
    if !text.chars().any(|c| !c.is_whitespace() && !is_hidden(c)) {
        return Err(refusal(StatusCode::BAD_REQUEST, format!("{what} is empty")));
    }
    let text = one_line(text);
    let length = text.chars().count();
    if length > max {
        let text = format!("{what} has {length} characters, and {max} are the most");
        return Err(refusal(StatusCode::BAD_REQUEST, text));
    }
    Ok(text)
}

fn clip(text: &str, max: usize) -> String {
    let count = text.chars().count();
    if count <= max {
        return text.to_owned();
    }
    let start: String = text.chars().take(max).collect();
    format!("{start}\n……（还有 {} 个字符没有显示）", count - max)
}

/// What the user is to see of a request before allowing it. Most tools show
/// no more than a path otherwise.
fn card(input: &Value) -> String {
    let text = |value: &Value| match value {
        Value::String(text) => visible(text),
        other => visible(&other.to_string()),
    };
    let Some(input) = input.as_object() else {
        return clip(&text(input), MAX_CARD);
    };
    let command = input.get("command").and_then(Value::as_str);
    let is_path = |key: &str| matches!(key, "file_path" | "notebook_path" | "path");
    // Beside a command these change nothing of what it does.
    let is_known = |key: &str| {
        command.is_some()
            && matches!(
                key,
                "command" | "description" | "timeout" | "run_in_background"
            )
    };
    let all = input.iter().filter(|(key, _)| !is_known(key));
    let (paths, rest): (Vec<_>, Vec<_>) = all.partition(|(key, _)| is_path(key));
    let lines = paths.into_iter().chain(rest).map(|(key, value)| {
        let value = clip(&text(value), MAX_VALUE);
        let gap = if value.contains('\n') { "\n" } else { " " };
        format!("{}:{gap}{value}", visible(key))
    });
    let lines = clip(&lines.collect::<Vec<_>>().join("\n"), MAX_CARD);
    match command {
        Some(command) if lines.is_empty() => visible(command),
        Some(command) => format!("{}\n\n{lines}", visible(command)),
        None => lines,
    }
}

fn name_of(record: &SessionRecord) -> String {
    let session = &record.session;
    plain_name(match session.short_title.is_empty() {
        true => &session.title,
        false => &session.short_title,
    })
}

fn of_task(id: &str) -> bool {
    !id.starts_with("reply-") && !is_notice_dispatch_id(id)
}

impl Mesh {
    /// The setting, if it can matter to the agent with this launch. As the file is
    /// now, and off if that cannot be read.
    pub(crate) async fn approvals(&self, agent: Option<InstanceId>) -> Option<Approvals> {
        // Without a token, every agent here could allow things in place of the user.
        let agent = agent.filter(|_| !self.config.auth_token.is_empty())?;
        let has_task = self.db(move |m| {
            let pane = m.pane_of(&agent)?;
            Ok(pane.is_some_and(|pane| matches!(m.task_of(&pane), Ok(Some(_)))))
        });
        if !has_task.await.unwrap_or(false) {
            return None;
        }
        let read = tokio::task::spawn_blocking(|| {
            let path = crate::files::CONFIG.get()?;
            let text = std::fs::read_to_string(path).ok()?;
            // Not the reason: it can have a line of the file in it.
            let read = Approvals::read(&text).inspect_err(|_| {
                tracing::warn!(
                    "cannot read [approvals] in the configuration, so the user is asked"
                );
            });
            read.ok()
        });
        read.await.ok().flatten().filter(|a| !a.ask.is_empty())
    }

    fn pane_of(&self, instance: &InstanceId) -> Result<Option<PaneInstance>> {
        let tree = WorkspaceTreeService::new(self.store.clone());
        Ok(tree.instance(instance).ok())
    }

    /// The task that this agent works on. None also if it has several from
    /// different agents: nobody knows whose it is about.
    fn task_of(&self, pane: &PaneInstance) -> Result<Option<DispatchRequest>> {
        let watchdog = WatchdogService::new(self.store.clone());
        let mut tasks: Vec<_> = watchdog
            .active_dispatches()?
            .into_iter()
            .filter(|(task, instance)| {
                task.target == pane.pane_key
                    && *instance == pane.instance_id
                    && of_task(&task.dispatch_id)
            })
            .map(|(task, _)| task)
            .collect();
        let is_of_one = |tasks: &[DispatchRequest]| {
            tasks
                .windows(2)
                .all(|two| two[0].sender_pane_key == two[1].sender_pane_key)
        };
        if !is_of_one(&tasks) {
            // An old one that nobody has closed does not count beside others.
            tasks = self.present_work(&pane.pane_key, &pane.instance_id)?;
            if !is_of_one(&tasks) {
                return Ok(None);
            }
        }
        Ok(tasks.pop())
    }

    fn present_work(&self, pane: &PaneKey, instance: &InstanceId) -> Result<Vec<DispatchRequest>> {
        let watchdog = WatchdogService::new(self.store.clone());
        let mut work = watchdog.present_work(pane, instance, Utc::now().timestamp())?;
        work.retain(|task| of_task(&task.dispatch_id));
        Ok(work)
    }

    /// Who is to be asked first about this request, if anybody.
    pub(crate) fn referral_for(
        &self,
        approvals: &Approvals,
        pane: &PaneInstance,
        record: &SessionRecord,
        request_id: &str,
        is_question: bool,
        payload: &Value,
    ) -> Result<Option<Referral>> {
        let Some(task) = self.task_of(pane)? else {
            return Ok(None);
        };
        let Some(lead) = task.sender_pane_key else {
            return Ok(None);
        };
        let input = payload["tool_input"].clone();
        let json = serde_json::to_string(&input)?;
        if !approvals.ask.contains(&lead)
            || record.session.provider != ProviderId::Claude
            || lead == pane.pane_key
            || lead.is_worker()
            || json.len() > MAX_INPUT
        {
            return Ok(None);
        }
        let text = |key: &str| payload[key].as_str().unwrap_or_default();
        let cwd = text("cwd");
        let command = input["command"].as_str();
        Ok(Some(Referral {
            id: uuid::Uuid::new_v4().simple().to_string()[..12].into(),
            request_id: request_id.into(),
            session_id: record.session.id.clone(),
            run_id: record.run_id.clone(),
            is_question,
            pane_key: pane.pane_key.clone(),
            pane_name: name_of(record),
            lead,
            lead_name: String::new(),
            lead_instance: None,
            dispatch_id: task.dispatch_id,
            headline: task.headline,
            cwd: match cwd.is_empty() {
                true => record.session.cwd.clone(),
                false => cwd.to_owned(),
            },
            tool: plain_name(text("tool_name")),
            length: command.unwrap_or(&json).chars().count(),
            command: String::new(),
            input,
            created_at: Utc::now().timestamp(),
            wait_secs: approvals.wait_secs(),
            shown: false,
            note: String::new(),
            why_user: String::new(),
            outcome: None,
            words: String::new(),
            is_cut: false,
        }))
    }

    /// The same for a question, which is all on the card already.
    pub(crate) fn complete_question(question: &mut PendingQuestion) {
        question.title = one_line(&question.title);
        for q in &mut question.questions {
            q.header = one_line(&q.header);
            q.question = visible(&q.question);
            for option in &mut q.options {
                option.label = visible(&option.label);
                option.description = visible(&option.description);
            }
        }
    }

    /// A question as the agent has put it, not as the card shows it. The agent
    /// and its screen know nothing else.
    pub(crate) fn as_put(mut question: PendingQuestion, r: Option<&Referral>) -> PendingQuestion {
        let Some(r) = r else { return question };
        // The card was made from the same, in the same order. Nothing is left of
        // it some time after the end.
        let put = axon_providers::parse_ask_questions(&r.input);
        for (q, put) in question.questions.iter_mut().zip(put) {
            q.question = put.question;
            for (option, put) in q.options.iter_mut().zip(put.options) {
                option.label = put.label;
            }
        }
        question
    }

    /// Puts all that matters on the card of a request that a lead is asked about.
    pub(crate) fn complete(r: &mut Referral, approval: &mut PendingApproval) {
        r.command = std::mem::replace(&mut approval.command, card(&r.input));
        // The rest of it is on the card, and the words of the lead can follow.
        approval.summary = match r.tool.is_empty() {
            true => one_line(&approval.summary),
            false => r.tool.clone(),
        };
        approval.description = visible(&approval.description);
    }

    /// Asks the lead, tells the user if that takes too long, and tells the lead
    /// how it has ended. `agent`: the launch that asks.
    pub(crate) async fn refer(&self, id: String, agent: InstanceId) {
        let why = match self.ask_lead(&id, &agent).await {
            Ok(()) => "no answer in time".to_owned(),
            Err(error) => {
                let why = one_line(&error.to_string());
                self.leave_to_user(&id, &why).await;
                why
            }
        };
        self.see_it_through(id, &why).await;
    }

    /// `why` the user gets it when the time is over.
    async fn see_it_through(&self, id: String, why: &str) {
        let mut stop = self.stop.clone();
        loop {
            let wanted = id.clone();
            let found = self.db(move |m| Ok(ReferralService::new(m.store.clone()).get(&wanted)?));
            let pause = match found.await {
                Ok(Some((ReferralState::Ended, ..))) => break,
                Ok(None) => return,
                Ok(Some((ReferralState::Asked, r, _))) => {
                    // It can be over early, see `to_user`.
                    if Utc::now().timestamp() >= r.created_at + r.wait_secs as i64 {
                        self.leave_to_user(&id, why).await;
                    }
                    1
                }
                Ok(Some((ReferralState::User, ..))) | Err(_) => 2,
            };
            tokio::select! {
                // The next start goes on with it.
                _ = stop.wait_for(|stop| *stop) => return,
                _ = tokio::time::sleep(Duration::from_secs(pause)) => {}
            }
        }
        for _ in 0..5 {
            match self.tell_of_outcome(&id).await {
                Ok(()) => break,
                // It can still look with `axon approval show`.
                Err(error) => tracing::debug!(%error, "the lead was not told of the decision"),
            }
            tokio::select! {
                _ = stop.wait_for(|stop| *stop) => return,
                _ = tokio::time::sleep(RPC) => {}
            }
        }
        let told = self.db(move |m| Ok(ReferralService::new(m.store.clone()).told(&id)?));
        if let Err(error) = told.await {
            tracing::warn!(%error, "cannot close a request");
        }
    }

    pub(crate) async fn leave_to_user(&self, id: &str, why: &str) {
        let (id, why) = (id.to_owned(), why.to_owned());
        let left = self.db(move |m| m.pass_to_user(&id, None, &why));
        if let Err(error) = left.await {
            tracing::warn!(%error, "cannot leave a request to the user");
        }
    }

    /// After a restart nobody counts the time any more.
    pub(crate) async fn resume_referrals(&self) {
        let all = self.db(|m| Ok(ReferralService::new(m.store.clone()).unfinished()?));
        for id in all.await.unwrap_or_default() {
            let why = "the Axon daemon was restarted";
            self.leave_to_user(&id, why).await;
            let m = self.clone();
            tokio::spawn(async move { m.see_it_through(id, why).await });
        }
    }

    /// Whether the process of this request takes an answer.
    async fn takes_answer(&self, agent: &InstanceId, r: &Referral) -> bool {
        let limit = if r.is_question { START_QUESTION } else { START };
        let start = Instant::now();
        while !self.askers.has(agent, &r.request_id) {
            if start.elapsed() > limit {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        true
    }

    /// An error says why the user is to get it at once.
    async fn ask_lead(&self, id: &str, agent: &InstanceId) -> Result<()> {
        let wanted = id.to_owned();
        let found = self.db(move |m| Ok(ReferralService::new(m.store.clone()).get(&wanted)?));
        let (_, r, _) = found.await?.ok_or(axon_dispatch::Error::NotFound)?;
        // What a lead decides reaches the agent in no other way.
        if !self.takes_answer(agent, &r).await {
            anyhow::bail!("no process waits for the answer");
        }
        let mut ask = Ask {
            id: format!("{}/{}", self.store.owner(), r.id),
            dispatch_id: r.dispatch_id.clone(),
            lead: r.lead.clone(),
            instance: None,
            pane_key: r.pane_key.clone(),
            tool: r.tool.clone(),
            is_question: r.is_question,
            length: r.length,
            wait_secs: r.wait_secs,
        };
        let asked = self.reach(&ask).await.map_err(|(error, _)| error)?;
        ask.instance = Some(asked.instance.clone());
        #[cfg(test)]
        self.pause("the lead is found").await;
        // The lead can be quicker than the answer to this message.
        let wanted = id.to_owned();
        let open = self.db(move |m| {
            let name = plain_name(&asked.name);
            let service = ReferralService::new(m.store.clone());
            Ok(service.is_asked(&wanted, (&asked.instance, &name))?)
        });
        if !open.await? {
            // If that fails, it goes to the user and not to the lead.
            anyhow::bail!("the user was about to decide");
        }
        let Err((error, is_certain)) = self.reach(&ask).await else {
            return Ok(());
        };
        if is_certain {
            let id = id.to_owned();
            self.db(move |m| Ok(ReferralService::new(m.store.clone()).is_not_asked(&id)?))
                .await?;
        }
        Err(error)
    }

    /// An error comes with whether it is certain that the lead has no message.
    async fn reach(&self, ask: &Ask) -> Result<Asked, (anyhow::Error, bool)> {
        let node = ask.lead.node_id();
        if node == self.store.owner() {
            return match tokio::time::timeout(RPC, self.hand_to_lead(ask)).await {
                Ok(asked) => asked.map_err(|error| (error, true)),
                Err(_) => Err((anyhow::anyhow!("the lead did not answer in time"), false)),
            };
        }
        let sent = self.post_with_timeout(node, "/peer/v1/referral/ask", ask, RPC);
        sent.await.map_err(|error| {
            let http = error.downcast_ref::<PeerHttpError>();
            let is_certain = http.is_some_and(|e| e.status.is_client_error());
            let is_old =
                http.is_some_and(|e| e.status == StatusCode::NOT_FOUND && e.body.is_empty());
            let error = match is_old {
                true => anyhow::anyhow!("the Axon on {node} is too old for this"),
                false => explain_peer(node, "approvals by agents", error),
            };
            (error, is_certain)
        })
    }

    /// On the node of the lead. An error says why it cannot be asked.
    async fn hand_to_lead(&self, ask: &Ask) -> Result<Asked> {
        let (lead, dispatch, target) = (
            ask.lead.clone(),
            ask.dispatch_id.clone(),
            ask.pane_key.clone(),
        );
        let (instance, record) = self
            .db(move |m| {
                let no = |text: &str| refusal(StatusCode::CONFLICT, text);
                if m.config.auth_token.is_empty() {
                    return Err(no("the Axon of the lead has no auth_token"));
                }
                let (task, _) = DispatchService::new(m.store.clone()).lookup(&dispatch)?;
                if task.sender_pane_key.as_ref() != Some(&lead) || task.target != target {
                    return Err(axon_dispatch::Error::Forbidden.into());
                }
                let instance = match m.lookup(&lead) {
                    Ok(pane) => pane.instance_id,
                    Err(_) => return Err(no("the window of the lead is gone")),
                };
                let watchdog = WatchdogService::new(m.store.clone());
                match watchdog.lead_of(&dispatch)? {
                    Some(sender) if sender == instance => {}
                    Some(_) => return Err(no("the window of the lead was started anew since")),
                    None => {
                        return Err(no(
                            "the task is over, or did not come from the lead's own pane",
                        ));
                    }
                }
                if !m.present_work(&lead, &instance)?.is_empty() {
                    return Err(no("the lead works for another agent itself"));
                }
                let record = SessionService::new(m.store.clone()).by_instance(instance.as_str())?;
                match record.filter(|r| r.active) {
                    Some(r) if r.session.status == SessionStatus::Waiting => {
                        Err(no("the lead waits for the user itself"))
                    }
                    Some(record) => Ok((instance, record)),
                    None => Err(no("no agent runs in the window of the lead")),
                }
            })
            .await?;
        let asked = Asked {
            instance: instance.clone(),
            name: name_of(&record),
        };
        match &ask.instance {
            None => return Ok(asked),
            Some(wanted) if *wanted == instance => {}
            Some(_) => {
                return Err(refusal(
                    StatusCode::CONFLICT,
                    "the window of the lead was started anew since",
                ));
            }
        }
        let what = match ask.is_question {
            true => "has a question".to_owned(),
            false => format!(
                "asks for permission: {}, {} characters",
                plain_name(&ask.tool),
                ask.length
            ),
        };
        // Nothing that the agent could write to its lead this way. All of that
        // is for `show`, which marks it.
        let text = format!(
            "[axon] approval={id} from={from} | The agent that works on your task {what} | axon approval show {id} | The user can see it, and is told in {wait} s unless you decide before",
            id = ask.id,
            from = ask.pane_key,
            wait = ask.wait_secs,
        );
        self.say(&record, &ask.lead, &instance, &text).await?;
        Ok(asked)
    }

    /// Past the input box, or not at all.
    pub(crate) async fn say(
        &self,
        record: &SessionRecord,
        pane: &PaneKey,
        instance: &InstanceId,
        text: &str,
    ) -> Result<()> {
        let idle = record.session.status == SessionStatus::Idle;
        let route = self
            .route_or_why(record, pane.pane_id(), instance, idle, false)
            .await
            .map_err(|why| refusal(StatusCode::CONFLICT, format!("no way to the agent: {why}")))?;
        match self.put(instance, &route, text, idle, Kind::News).await {
            WriteOutcome::Delivered => Ok(()),
            _ => Err(refusal(
                StatusCode::CONFLICT,
                "the agent did not take the message",
            )),
        }
    }

    async fn tell_lead(&self, decided: &Decided) -> Result<()> {
        let (lead, instance) = (decided.lead.clone(), decided.instance.clone());
        let (dispatch, target) = (decided.dispatch_id.clone(), decided.pane_key.clone());
        let record = self
            .db(move |m| {
                let (task, _) = DispatchService::new(m.store.clone()).lookup(&dispatch)?;
                if task.sender_pane_key.as_ref() != Some(&lead)
                    || task.target != target
                    || m.lookup(&lead)?.instance_id != instance
                {
                    return Err(axon_dispatch::Error::Forbidden.into());
                }
                let sessions = SessionService::new(m.store.clone());
                let record = sessions.by_instance(instance.as_str())?;
                Ok(record
                    .filter(|r| r.active)
                    .ok_or(axon_dispatch::Error::NotFound)?)
            })
            .await?;
        let outcome = match decided.outcome {
            Outcome::UserAllowed => "The user allowed it",
            Outcome::UserRefused => "The user refused it, which stops that agent",
            Outcome::UserAnswered => "The user answered",
            Outcome::Terminal => {
                "It was settled in the terminal of that agent, or the agent went on without it"
            }
            Outcome::LeadRefused | Outcome::LeadAnswered => return Ok(()),
        };
        let text = format!(
            "[axon] approval={} | {outcome}. Nothing to do here.",
            decided.id
        );
        self.say(&record, &decided.lead, &decided.instance, &text)
            .await
    }

    /// Whether the user has typed this command: not in the pane of an agent, and
    /// not under one that works without a pane.
    async fn is_user(&self, caller: Option<u32>, pane: Option<&PaneInstance>) -> Result<bool> {
        let Some(pid) = caller else {
            return Ok(false);
        };
        let instance = pane.map(|pane| pane.instance_id.clone());
        self.db(move |m| {
            if m.caller_is_worker(pid)? {
                return Ok(false);
            }
            let Some(instance) = instance else {
                return Ok(true);
            };
            let sessions = SessionService::new(m.store.clone());
            let agent = sessions.by_instance(instance.as_str())?;
            Ok(!agent.is_some_and(|r| r.active))
        })
        .await
    }

    async fn show(&self, id: &str) -> Result<Value> {
        let id = id.to_owned();
        self.db(move |m| {
            let found = ReferralService::new(m.store.clone()).get(&id)?;
            let (state, r, open) =
                found.ok_or_else(|| refusal(StatusCode::NOT_FOUND, format!("no request {id}")))?;
            let mut view = view(state, &r, open);
            view["isUser"] = true.into();
            Ok(view)
        })
        .await
    }

    /// On the node of the asking agent.
    async fn act(&self, act: Act) -> Result<Value> {
        let (action, state, r, open) = self
            .db(move |m| {
                let service = ReferralService::new(m.store.clone());
                let found = service.get(&act.id)?;
                let (state, r, open) = found.ok_or_else(|| {
                    refusal(StatusCode::NOT_FOUND, format!("no request {}", act.id))
                })?;
                if r.lead != act.lead || r.lead_instance.as_ref() != Some(&act.instance) {
                    return Err(refusal(
                        StatusCode::FORBIDDEN,
                        "only the agent that gave the task can do this",
                    ));
                }
                if matches!(act.action, Action::Show) {
                    service.shown(&act.id)?;
                }
                Ok((act.action, state, r, open))
            })
            .await?;
        if matches!(action, Action::Show) {
            return Ok(view(state, &r, open));
        }
        let no = |text: &str| Err(refusal(StatusCode::CONFLICT, text));
        if !open {
            return no("this request is over, or the user decides right now: axon approval show");
        }
        if !r.shown {
            return no("look at all of it first: axon approval show");
        }
        let done = match action {
            Action::Show => Ok(()),
            Action::Deny { .. } if r.is_question => {
                return no("this is a question: answer it, or pass it on to the user");
            }
            Action::Deny { reason } => {
                let reason = words(&reason, "the reason", MAX_WORDS)?;
                interaction::refuse_for_lead(self, &r, &reason).await
            }
            Action::Answer { .. } if !r.is_question => {
                return no("this is no question. Only the user can allow it");
            }
            Action::Answer { answers } => {
                let answers = answers
                    .iter()
                    .map(|a| words(a, "an answer", MAX_WORDS))
                    .collect::<Result<Vec<_>>>()?;
                interaction::answer_for_lead(self, &r, &answers).await
            }
            Action::AskUser { .. } if state != ReferralState::Asked && !r.note.is_empty() => {
                return no("the user has it already, with your note");
            }
            Action::AskUser { note } => {
                let note = words(&note, "the note", MAX_NOTE)?;
                let id = r.id.clone();
                let passed = self.db(move |m| {
                    if m.pass_to_user(&id, Some(&note), "")? {
                        return Ok(json!({ "ok": true }));
                    }
                    // The time is over, but the user can still read it.
                    let late = ReferralService::new(m.store.clone()).add_note(&id, &note)?;
                    m.notify.notify_one();
                    Ok(json!({ "ok": late, "late": true }))
                });
                let passed = passed.await?;
                if passed["ok"] != true {
                    return no("somebody else was quicker: axon approval show");
                }
                return Ok(passed);
            }
        };
        if let Err(error) = done {
            if error.downcast_ref::<interaction::NobodyWaits>().is_some() {
                self.leave_to_user(&r.id, "no process waits for the answer any more")
                    .await;
                return no(
                    "nothing waits for your answer any more. The user is told of it now, and can answer in the terminal",
                );
            }
            return Err(error);
        }
        Ok(json!({ "ok": true }))
    }

    /// False if the user has it already, or somebody decides or has decided.
    fn pass_to_user(&self, id: &str, note: Option<&str>, why: &str) -> Result<bool> {
        let service = ReferralService::new(self.store.clone());
        let Some(r) = service.to_user(id, note, why)? else {
            return Ok(false);
        };
        let seq = self.store.cursor()?.seq;
        self.notify.notify_one();
        let session = SessionService::new(self.store.clone()).get(&r.session_id)?;
        if let Some(mut record) = session.filter(|s| s.active && s.run_id == r.run_id) {
            if record.session.status == SessionStatus::Waiting {
                // Until now clients were told that it goes on.
                record.session.unread_count += 1;
                self.publish_session(&mut record, false, &[])?;
            }
            let notice = match r.is_question {
                true => Notice::Question(&r.request_id, seq),
                false => Notice::Approval(&r.request_id, seq),
            };
            let from = (!r.note.is_empty()).then_some((r.lead_name.as_str(), r.note.as_str()));
            self.enqueue_from(&record, notice, from);
        }
        Ok(true)
    }

    async fn tell_of_outcome(&self, id: &str) -> Result<()> {
        let wanted = id.to_owned();
        let found = self.db(move |m| Ok(ReferralService::new(m.store.clone()).get(&wanted)?));
        let Some((_, r, _)) = found.await? else {
            return Ok(());
        };
        let Some((outcome, instance)) = r.outcome.zip(r.lead_instance) else {
            return Ok(());
        };
        if outcome.is_of_lead() {
            return Ok(());
        }
        let decided = Decided {
            id: format!("{}/{}", self.store.owner(), r.id),
            dispatch_id: r.dispatch_id,
            lead: r.lead,
            instance,
            pane_key: r.pane_key,
            outcome,
        };
        let node = decided.lead.node_id();
        if node == self.store.owner() {
            return self.tell_lead(&decided).await;
        }
        let path = "/peer/v1/referral/decided";
        let told = self.post_with_timeout::<Value>(node, path, &decided, RPC);
        told.await.map(drop)
    }
}

#[cfg(test)]
#[path = "referral_tests.rs"]
mod flow;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_card_leaves_out_nothing_that_matters() {
        let bash = json!({"command": "ls", "description": "harmless", "timeout": 5});
        assert_eq!(card(&bash), "ls");
        let other = json!({"command": "run", "host": "prod", "path": "/w"});
        assert_eq!(card(&other), "run\n\npath: /w\nhost: prod");
    }

    #[test]
    fn what_a_lead_gives_is_one_short_plain_line() {
        assert_eq!(
            words(" a\n\tb\u{202e}c\u{ad} ", "it", 30).unwrap(),
            "a b\\u{202e}c\\u{ad}"
        );
        assert_eq!(
            words(&"判".repeat(300), "it", MAX_NOTE)
                .unwrap()
                .chars()
                .count(),
            300
        );
        assert!(words(&"判".repeat(301), "it", MAX_NOTE).is_err());
        assert!(words(" \u{200b}\n", "it", 10).is_err());
    }

    #[test]
    fn there_is_no_way_to_allow() {
        let action = |v: Value| serde_json::from_value::<Action>(v);
        assert!(action(json!({"do": "deny", "reason": "x"})).is_ok());
        assert!(action(json!({"do": "ask-user", "note": "x"})).is_ok());
        assert!(action(json!({"do": "allow"})).is_err());
        assert!(action(json!({"do": "approve"})).is_err());
    }
}
