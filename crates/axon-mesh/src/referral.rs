//! Asks the agent that gave a task (the lead) before the user, when the Claude
//! that works on it wants permission or has a question. The lead can refuse,
//! answer a question, or pass it on to the user together with its own judgement.
//! It can allow nothing: that takes the user.
//!
//! The node of the asking agent keeps the request and the time. The node of the
//! lead checks who the lead is and hands messages on. Whenever something does
//! not work out, the user gets the request as if there were no lead.
use std::time::Duration;

use anyhow::Result;
use axon_dispatch::{
    DispatchService, Referral, ReferralService, ReferralState, SessionRecord, SessionService,
    WatchdogService,
    dispatch::{WriteOutcome, is_notice_dispatch_id},
    tree::PaneInstance,
};
use axon_proto::{
    address::{InstanceId, PaneKey},
    config::Approvals,
    v1::{ProviderId, SessionStatus},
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
    invoke::{plain_name, refusal},
    mailbox::Kind,
    push::Notice,
};

/// More than that the user gets at once.
const MAX_INPUT: usize = 64 * 1024;
/// What the lead writes for the user is read on a phone.
pub(crate) const MAX_NOTE: usize = 300;
const MAX_WORDS: usize = 2000;
const RPC: Duration = Duration::from_secs(10);

/// To the node of the lead.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ask {
    id: String,
    dispatch_id: String,
    lead: PaneKey,
    pane_key: PaneKey,
    pane_name: String,
    cwd: String,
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

/// How a request has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    LeadRefused,
    LeadAnswered,
    UserAllowed,
    UserRefused,
    UserAnswered,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::LeadRefused => "lead_refused",
            Self::LeadAnswered => "lead_answered",
            Self::UserAllowed => "user_allowed",
            Self::UserRefused => "user_refused",
            Self::UserAnswered => "user_answered",
        }
    }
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
    let pane = match caller.and_then(|Extension(info)| info.0.pid) {
        Some(pid) => m.caller_pane(pid).await?,
        None => None,
    };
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
    if ask.pane_key.node_id() != node || !ask.id.starts_with(&format!("{node}/")) {
        return Err(axon_dispatch::Error::Forbidden.into());
    }
    Ok(Json(m.hand_to_lead(&ask).await?))
}

pub(crate) async fn decided(
    State(m): State<Mesh>,
    Extension(Sender(node)): Extension<Sender>,
    Json(decided): Json<Decided>,
) -> Api<Value> {
    if decided.pane_key.node_id() != node {
        return Err(axon_dispatch::Error::Forbidden.into());
    }
    m.tell_lead(&decided).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
pub(crate) struct Limit {
    limit: usize,
}

/// What became of the requests of the agents on this node.
pub(crate) async fn list(
    State(m): State<Mesh>,
    Query(Limit { limit }): Query<Limit>,
) -> Api<Value> {
    let all = m.db(move |m| {
        let all = ReferralService::new(m.store.clone()).list(limit.min(1000))?;
        Ok(all
            .into_iter()
            .map(|(state, referral, open)| view(state, &referral, open))
            .collect::<Vec<_>>())
    });
    Ok(Json(all.await?.into()))
}

fn view(state: ReferralState, referral: &Referral, open: bool) -> Value {
    let end = referral.created_at + referral.wait_secs as i64;
    json!({
        "state": state,
        "open": open,
        "secondsLeft": (end - Utc::now().timestamp()).max(0),
        "referral": referral,
    })
}

/// One line without anything that changes how the text around it looks.
fn one_line(text: &str) -> String {
    let words = text.split_whitespace().map(plain).collect::<Vec<_>>();
    words.join(" ").trim().to_owned()
}

fn plain(text: &str) -> String {
    let shown = |c: &char| !crate::invoke::is_hidden(*c);
    text.chars().filter(shown).collect()
}

/// What somebody has to give, in one line.
fn words(text: &str, what: &str, max: usize) -> Result<String> {
    let text = one_line(text);
    let length = text.chars().count();
    if text.is_empty() {
        return Err(refusal(StatusCode::BAD_REQUEST, format!("{what} is empty")));
    }
    if length > max {
        let text = format!("{what} has {length} characters, and {max} are the most");
        return Err(refusal(StatusCode::BAD_REQUEST, text));
    }
    Ok(text)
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
    /// As the file is now. Off if that cannot be read.
    fn approvals(&self) -> Approvals {
        let text = crate::files::CONFIG
            .get()
            .and_then(|path| std::fs::read_to_string(path).ok());
        // Not the reason: it can have a line of the file in it.
        Approvals::read(&text.unwrap_or_default()).unwrap_or_else(|_| {
            tracing::warn!("cannot read [approvals] in the configuration, so the user is asked");
            Approvals::default()
        })
    }

    /// Who is to be asked first about this request, if anybody.
    fn referral_for(
        &self,
        pane: &PaneInstance,
        record: &SessionRecord,
        request_id: &str,
        is_question: bool,
        payload: &Value,
    ) -> Result<Option<Referral>> {
        let approvals = self.approvals();
        if approvals.ask.is_empty() || record.session.provider != ProviderId::Claude {
            return Ok(None);
        }
        let tasks = WatchdogService::new(self.store.clone()).active_dispatches()?;
        let mut tasks = tasks.into_iter().filter(|(task, instance)| {
            task.target == pane.pane_key
                && *instance == pane.instance_id
                && of_task(&task.dispatch_id)
        });
        let Some((mut task, _)) = tasks.next() else {
            return Ok(None);
        };
        for (other, _) in tasks {
            // Nobody knows whose task it is about.
            if other.sender_pane_key != task.sender_pane_key {
                return Ok(None);
            }
            task = other;
        }
        let Some(lead) = task.sender_pane_key else {
            return Ok(None);
        };
        let input = payload["tool_input"].clone();
        if !approvals.ask.contains(&lead)
            || lead == pane.pane_key
            || lead.is_worker()
            || serde_json::to_vec(&input)?.len() > MAX_INPUT
        {
            return Ok(None);
        }
        let text = |key: &str| payload[key].as_str().unwrap_or_default().to_owned();
        let cwd = text("cwd");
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
            cwd: if cwd.is_empty() {
                record.session.cwd.clone()
            } else {
                cwd
            },
            tool: text("tool_name"),
            input,
            created_at: Utc::now().timestamp(),
            wait_secs: approvals.wait_secs(),
            shown: false,
            note: String::new(),
            why_user: String::new(),
            outcome: String::new(),
            words: String::new(),
        }))
    }

    /// The ID of the referral. From now on only the lead is to hear of the request.
    pub(crate) fn refer_first(
        &self,
        pane: &PaneInstance,
        record: &SessionRecord,
        request_id: &str,
        is_question: bool,
        payload: &Value,
    ) -> Option<String> {
        let found = self
            .referral_for(pane, record, request_id, is_question, payload)
            .and_then(|found| {
                if let Some(referral) = &found {
                    ReferralService::new(self.store.clone()).create(referral)?;
                }
                Ok(found.map(|referral| referral.id))
            });
        found.unwrap_or_else(|error| {
            tracing::warn!(%error, "cannot ask the lead, so the user is asked");
            None
        })
    }

    /// Asks the lead, and the user if that takes too long.
    pub(crate) async fn refer(&self, id: String) {
        let asked = tokio::time::timeout(2 * RPC, self.ask_lead(&id)).await;
        let why = match asked {
            Ok(Ok(left)) => {
                let mut stop = self.stop.clone();
                tokio::select! {
                    // The next start takes care of it.
                    _ = stop.wait_for(|stop| *stop) => return,
                    _ = tokio::time::sleep(left) => "no answer in time".into(),
                }
            }
            Ok(Err(error)) => one_line(&error.to_string()),
            Err(_) => "the message did not arrive in time".into(),
        };
        self.leave_to_user(&id, &why).await;
    }

    pub(crate) async fn leave_to_user(&self, id: &str, why: &str) {
        let (id, why) = (id.to_owned(), why.to_owned());
        let left = self.db(move |m| m.pass_to_user(&id, None, &why));
        if let Err(error) = left.await {
            tracing::warn!(%error, "cannot leave a request to the user");
        }
    }

    /// Nobody waits for the lead any more after a restart.
    pub(crate) async fn leave_old_to_user(&self) {
        let asked = self.db(|m| Ok(ReferralService::new(m.store.clone()).asked()?));
        for id in asked.await.unwrap_or_default() {
            self.leave_to_user(&id, "the Axon daemon was restarted")
                .await;
        }
    }

    /// Returns how long the lead has left.
    async fn ask_lead(&self, id: &str) -> Result<Duration> {
        let wanted = id.to_owned();
        let found = self.db(move |m| Ok(ReferralService::new(m.store.clone()).get(&wanted)?));
        let (_, r, _) = found.await?.ok_or(axon_dispatch::Error::NotFound)?;
        let ask = Ask {
            id: format!("{}/{}", self.store.owner(), r.id),
            dispatch_id: r.dispatch_id.clone(),
            lead: r.lead.clone(),
            pane_key: r.pane_key.clone(),
            pane_name: r.pane_name.clone(),
            cwd: r.cwd.clone(),
            tool: r.tool.clone(),
            is_question: r.is_question,
            length: r.input["command"].as_str().map_or_else(
                || r.input.to_string().chars().count(),
                |c| c.chars().count(),
            ),
            wait_secs: r.wait_secs,
        };
        let node = r.lead.node_id();
        let asked = if node == self.store.owner() {
            self.hand_to_lead(&ask).await?
        } else {
            let sent = self.post_with_timeout(node, "/peer/v1/referral/ask", &ask, RPC);
            sent.await.map_err(|error| {
                let is_old = error
                    .downcast_ref::<PeerHttpError>()
                    .is_some_and(|e| e.status == StatusCode::NOT_FOUND && e.body.is_empty());
                match is_old {
                    true => anyhow::anyhow!("the Axon on {node} is too old for this"),
                    false => explain_peer(node, "approvals by agents", error),
                }
            })?
        };
        let id = id.to_owned();
        self.db(move |m| {
            let service = ReferralService::new(m.store.clone());
            Ok(service.arrived(&id, &asked.instance, &plain_name(&asked.name))?)
        })
        .await?;
        let end = r.created_at + r.wait_secs as i64;
        Ok(Duration::from_secs(
            (end - Utc::now().timestamp()).max(0) as u64
        ))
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
                let (task, _) = DispatchService::new(m.store.clone()).lookup(&dispatch)?;
                if task.sender_pane_key.as_ref() != Some(&lead) || task.target != target {
                    return Err(axon_dispatch::Error::Forbidden.into());
                }
                let instance = match m.lookup(&lead) {
                    Ok(pane) => pane.instance_id,
                    Err(_) => return Err(no("the window of the lead is gone")),
                };
                let watchdog = WatchdogService::new(m.store.clone());
                if watchdog.sender_of(&dispatch)?.as_ref() != Some(&instance) {
                    return Err(no("the window of the lead was started anew since"));
                }
                let works = watchdog
                    .active_dispatches()?
                    .iter()
                    .any(|(task, _)| task.target == lead && of_task(&task.dispatch_id));
                if works {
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
        let what = match ask.is_question {
            true => "has a question".to_owned(),
            false => format!(
                "asks for permission: {}, {} characters",
                plain_name(&ask.tool),
                ask.length
            ),
        };
        // Nothing of the request itself: that is for `show`, which marks it.
        let text = format!(
            "[axon] approval={id} from={from} | The agent \"{name}\" that works on your task {what}, in {cwd} | axon approval show {id} | The user gets it in {wait} s unless you decide before",
            id = one_line(&ask.id),
            from = ask.pane_key,
            name = plain_name(&ask.pane_name),
            cwd = one_line(&ask.cwd),
            wait = ask.wait_secs,
        );
        self.say(&record, &ask.lead, &instance, &text).await?;
        Ok(Asked {
            instance,
            name: name_of(&record),
        })
    }

    /// Past the input box, or not at all.
    async fn say(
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
            .map_err(|why| refusal(StatusCode::CONFLICT, format!("no way to the lead: {why}")))?;
        match self.put(instance, &route, text, idle, Kind::News).await {
            WriteOutcome::Delivered => Ok(()),
            _ => Err(refusal(
                StatusCode::CONFLICT,
                "the lead did not take the message",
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
            Outcome::LeadRefused | Outcome::LeadAnswered => return Ok(()),
        };
        let text = format!(
            "[axon] approval={} | {outcome}. Nothing to do here.",
            decided.id
        );
        self.say(&record, &decided.lead, &decided.instance, &text)
            .await
    }

    /// On the node of the asking agent.
    async fn act(&self, act: Act) -> Result<Value> {
        let (state, r, open) = self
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
                Ok(((state, act.action), r, open))
            })
            .await?;
        let (state, action) = state;
        if matches!(action, Action::Show) {
            return Ok(view(state, &r, open));
        }
        let no = |text: &str| Err(refusal(StatusCode::CONFLICT, text));
        if !open {
            return no("this request is over");
        }
        if !r.shown {
            return no("look at all of it first: axon approval show");
        }
        match action {
            Action::Show => {}
            Action::Deny { .. } if r.is_question => {
                return no("this is a question: answer it, or pass it on to the user");
            }
            Action::Deny { reason } => {
                let reason = words(&reason, "the reason", MAX_WORDS)?;
                interaction::refuse_for_lead(self, &r, &reason).await?;
            }
            Action::Answer { .. } if !r.is_question => {
                return no("this is no question. Only the user can allow it");
            }
            Action::Answer { answers } => {
                let answers = answers
                    .iter()
                    .map(|a| words(a, "an answer", MAX_WORDS))
                    .collect::<Result<Vec<_>>>()?;
                interaction::answer_for_lead(self, &r, &answers).await?;
            }
            Action::AskUser { note } => {
                let note = words(&note, "the note", MAX_NOTE)?;
                let id = r.id.clone();
                let passed = self.db(move |m| m.pass_to_user(&id, Some(&note), ""));
                if !passed.await? {
                    return no("this request is over");
                }
            }
        }
        Ok(json!({ "ok": true }))
    }

    /// False if it is over, or the user has it already.
    fn pass_to_user(&self, id: &str, note: Option<&str>, why: &str) -> Result<bool> {
        let service = ReferralService::new(self.store.clone());
        let Some((_, r, _)) = service.get(id)? else {
            return Ok(false);
        };
        // It has to be plain that these are not the words of Axon.
        let title = note.map(|note| format!("派单的「{}」转来，它的判断：{note}", r.lead_name));
        let note = note.zip(title.as_deref());
        let Some((before, r)) = service.to_user(id, note, why)? else {
            return Ok(false);
        };
        self.notify.notify_one();
        if before == ReferralState::Asked {
            let session = SessionService::new(self.store.clone()).get(&r.session_id)?;
            if let Some(record) = session.filter(|s| s.run_id == r.run_id) {
                let seq = self.store.cursor()?.seq;
                let notice = match r.is_question {
                    true => Notice::Question(&r.request_id, seq),
                    false => Notice::Approval(&r.request_id, seq),
                };
                let from = (!r.note.is_empty()).then_some((r.lead_name.as_str(), r.note.as_str()));
                self.enqueue_from(&record, notice, from);
            }
        }
        Ok(true)
    }

    /// Somebody has settled a request. If the lead had passed it on, it hears of it.
    /// `key`: of the session, its run and the request.
    pub(crate) fn note_outcome(&self, key: [String; 3], outcome: Outcome, words: String) {
        let m = self.clone();
        tokio::spawn(async move {
            let settled = m.db(move |m| {
                let [session, run, request] = &key;
                let service = ReferralService::new(m.store.clone());
                Ok(service.settled(session, run, request, outcome.as_str(), &words)?)
            });
            let told = match settled.await {
                Ok(Some(r)) => m.tell_of_outcome(r, outcome).await,
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            };
            if let Err(error) = told {
                // It can still look with `axon approval show`.
                tracing::debug!(%error, "the lead was not told of the decision");
            }
        });
    }

    async fn tell_of_outcome(&self, r: Referral, outcome: Outcome) -> Result<()> {
        let is_lead = matches!(outcome, Outcome::LeadRefused | Outcome::LeadAnswered);
        let Some(instance) = r.lead_instance.filter(|_| !is_lead && !r.note.is_empty()) else {
            return Ok(());
        };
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
mod tests {
    use super::*;

    #[test]
    fn what_a_lead_gives_is_one_short_plain_line() {
        assert_eq!(words(" a\n\tb\u{202e}c ", "it", 10).unwrap(), "a bc");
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
