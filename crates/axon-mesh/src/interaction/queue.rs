use super::*;
use crate::{
    courier::Route,
    way_out::{EscKey, Purpose, Text},
    workers::gate::Refusal,
};
use axon_dispatch::{
    DispatchService,
    dispatch::{Accepted, Claim, Decision, Delivery, Prompt, PromptContext, WriteOutcome},
};
use axon_proto::{v1::WaitsFor, v2::DispatchDeliveryMode};
use chrono::Utc;
use uuid::Uuid;

fn missing() -> anyhow::Error {
    error(ERR_QUEUE_ITEM_NOT_FOUND, "queue item not found")
}
fn item_id(r: &SessionRecord, qid: &str) -> Result<i64> {
    r.session
        .queue
        .iter()
        .find(|q| q.id == qid)
        .and_then(|q| q.id.parse().ok())
        .ok_or_else(missing)
}

#[derive(Default)]
pub(crate) struct Message {
    /// Chosen by the client, and the same when it tries again. Older ones send
    /// none.
    pub id: String,
    pub text: String,
    pub origin: String,
    pub attachments: Vec<Attachment>,
    /// Whether text that nobody has sent may go along, if the message is not to
    /// wait. True only if the client has asked the user. Older ones say nothing.
    pub takes_draft: Option<bool>,
}

fn text(takes_draft: Option<bool>) -> Text {
    match takes_draft {
        Some(false) => Text::Stays,
        _ => Text::MayGo,
    }
}

fn mode(delivery: &str) -> Result<PromptDeliveryMode> {
    if delivery.is_empty() {
        return Ok(PromptDeliveryMode::Auto);
    }
    Ok(serde_json::from_value(json!(delivery))?)
}

pub(crate) async fn deliver(
    m: &Mesh,
    record: SessionRecord,
    message: Message,
    delivery: String,
) -> Result<Value> {
    let mode = mode(&delivery)?;
    let key = esc_key(m, &record, mode).await?;
    if let Some(result) = earlier_result(m, &record, &message.id, &delivery).await? {
        return Ok(result);
    }
    Box::pin(submit(m, record, message, mode, key.as_ref(), false)).await
}

/// The answer to a message that has arrived before.
pub(crate) async fn earlier_result(
    m: &Mesh,
    r: &SessionRecord,
    message: &str,
    delivery: &str,
) -> Result<Option<Value>> {
    if message.is_empty() {
        return Ok(None);
    }
    ensure!(
        message.len() <= 64
            && message
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-'),
        "invalid message id"
    );
    let mode = mode(delivery)?;
    let (key, id) = (r.pane_key.parse()?, message.to_owned());
    let r = r.clone();
    m.db(move |m| {
        let d = DispatchService::new(m.store.clone());
        let Some(accepted) = d.accepted_prompt(&key, &r.session.id, &id)? else {
            return Ok(None);
        };
        let session = current(m, &r)?.session;
        let (mut result, item) = match accepted {
            Accepted::Queued(id, item) => (queued(session, &id.to_string(), None), item),
            Accepted::Delivered(item) => (sent(session, &item, mode), item),
            Accepted::Unknown => return Err(outcome_unknown()),
        };
        if !item.attachments.is_empty() {
            result["attachments"] = json!(item.attachments);
        }
        Ok(Some(result))
    })
    .await
}

/// The user wants it sent now, so tell why it was not.
async fn refused(m: &Mesh, r: &SessionRecord, text: Text, otherwise: &str) -> anyhow::Error {
    match refusal_now(m, r, text).await {
        Ok(Some(refusal)) => refusal_error(refusal),
        _ => error(ERR_CONFLICT, otherwise),
    }
}

async fn refusal_now(m: &Mesh, r: &SessionRecord, text: Text) -> Result<Option<Refusal>> {
    let instance = r.instance_id.parse()?;
    let refusal = m.refusal(&r.pane_key.parse()?, &instance).await;
    if text == Text::Stays
        && matches!(refusal, None | Some(Refusal::Draft))
        && m.has_unsent_text(&instance).await?
    {
        return Ok(Some(Refusal::TakesDraft));
    }
    Ok(refusal)
}

fn refusal_error(refusal: Refusal) -> anyhow::Error {
    let (code, message) = reason(refusal);
    error(code, message)
}

fn reason(refusal: Refusal) -> (&'static str, &'static str) {
    match refusal {
        Refusal::Menu => (ERR_MENU_OPEN, "a menu is open in the terminal"),
        Refusal::MaybeMenu => (
            ERR_MENU_UNKNOWN,
            "cannot tell whether a menu is open in the terminal",
        ),
        Refusal::Starting => (ERR_AGENT_STARTING, "the agent is still starting"),
        Refusal::NotFound => (ERR_CONFLICT, "unverified foreground agent"),
        Refusal::NotInFront => (ERR_CONFLICT, "another program seems to have the terminal"),
        Refusal::InUse => (ERR_CONFLICT, "the terminal is in use"),
        Refusal::Draft => (ERR_CONFLICT, "the input box holds unsent text"),
        Refusal::TakesDraft => (ERR_UNSENT_TEXT, "the input box holds unsent text"),
        // It has just begun, itself or its conversation.
        Refusal::Unreported => (
            ERR_AGENT_STARTING,
            "the agent has not reported its state yet",
        ),
    }
}

fn outcome_unknown() -> anyhow::Error {
    error(ERR_PROVIDER_ERROR, "delivery outcome unknown")
}

pub(crate) fn checked_paste(paste: &str) -> Result<String> {
    // Normalize CRLF and Unicode line separators to LF while preserving `\n`
    // and `\t` for v2+ shims. Legacy v1 shims flatten them to spaces at inject time.
    let paste = paste
        .replace("\r\n", "\n")
        .replace(['\r', '\u{2028}', '\u{2029}'], "\n");
    ensure!(
        !paste
            .chars()
            .any(|c| c != '\n' && c != '\t' && c.is_control()),
        "invalid control in prompt"
    );
    // The shim rejects serialized control frames above 4 MiB. Avoid a
    // permanent zero-write retry at the head of the delivery queue.
    if serde_json::to_vec(&paste)?.len() > (4 << 20) - 1024 {
        return Err(error(
            ERR_PAYLOAD_TOO_LARGE,
            "prompt exceeds terminal input limit",
        ));
    }
    Ok(paste)
}

/// The right to press Esc for this message. An ordinary one seldom needs it, and
/// does not wait for others then.
async fn esc_key(m: &Mesh, r: &SessionRecord, mode: PromptDeliveryMode) -> Result<Option<EscKey>> {
    let instance = r.instance_id.parse()?;
    let seldom = purpose(mode) == Purpose::OwnMenu;
    // The user has chosen that it waits.
    let waits = mode == PromptDeliveryMode::Queue;
    if waits || seldom && !m.has_untouched_command(&instance) {
        return Ok(None);
    }
    Ok(Some(m.esc_key(&r.pane_key.parse()?, &instance).await))
}

/// What Esc may be pressed for before this message, if anything.
fn purpose(mode: PromptDeliveryMode) -> Purpose {
    match mode {
        PromptDeliveryMode::Interrupt => Purpose::Interrupt,
        PromptDeliveryMode::CutIn => Purpose::SendNow,
        _ => Purpose::OwnMenu,
    }
}

/// Finds a way for a message that the user has just sent, or has just asked to
/// send. That can be past the input box. Otherwise it is made sure that the box
/// has the keyboard, or the reason is returned why that must not be.
async fn make_way(
    m: &Mesh,
    r: &SessionRecord,
    key: Option<&EscKey>,
    message: &str,
    mode: PromptDeliveryMode,
    text: Text,
) -> Result<(Option<(Route, GateObservation)>, Option<Refusal>)> {
    let interrupt = mode == PromptDeliveryMode::Interrupt;
    if mode != PromptDeliveryMode::Queue
        && let Some(way) = m.way_past_box(r, message, interrupt).await?
    {
        return Ok((Some(way), None));
    }
    let Some(key) = key else {
        return Ok((None, None));
    };
    let purpose = purpose(mode);
    if text == Text::Stays && purpose != Purpose::OwnMenu {
        let instance = r.instance_id.parse()?;
        if m.has_unsent_text(&instance).await? {
            // Nothing is worth a question if it cannot be sent anyway.
            let need = m.needs_esc(&r.pane_key.parse()?, &instance, purpose).await;
            return Ok((None, Some(need.err().unwrap_or(Refusal::TakesDraft))));
        }
    }
    Ok((None, m.free_box(key, purpose, text).await?.err()))
}

async fn submit(
    m: &Mesh,
    r: SessionRecord,
    message: Message,
    mode: PromptDeliveryMode,
    esc: Option<&EscKey>,
    force: bool,
) -> Result<Value> {
    let Message {
        id: message_id,
        text,
        origin,
        attachments,
        takes_draft,
    } = message;
    let on_computer = self::text(takes_draft);
    let text = text.trim().to_owned();
    ensure!(!text.is_empty() || !attachments.is_empty(), "empty prompt");
    let paste = if attachments.is_empty() {
        text.clone()
    } else {
        crate::files::injected_text(&text, &attachments)
    };
    let text = if text.is_empty() {
        crate::files::label(&attachments)
    } else {
        text
    };
    let item = TimelineItem {
        id: match message_id.is_empty() {
            true => Uuid::new_v4().to_string(),
            false => message_id.clone(),
        },
        text,
        ts: Utc::now(),
        attachments,
        origin: if origin.trim().is_empty() {
            "iphone".into()
        } else {
            origin
        },
        ..Default::default()
    };
    let paste = checked_paste(&paste)?;
    let key = r.pane_key.parse()?;
    let mut r = r;
    let mut has_woken = false;
    if let Some(gate) = m.gate_of_sleeper(&key).await? {
        #[cfg(test)]
        m.pause("it was seen asleep").await;
        let (now, text) = (r.clone(), paste.clone());
        let waits = wait_for_sleeper(m, now, item.clone(), text, gate, &message_id, mode);
        if let Some(result) = waits.await? {
            return Ok(result);
        }
        r = since(m, &r).await?;
        has_woken = true;
    }
    let (way, no_esc) = Box::pin(make_way(m, &r, esc, &paste, mode, on_computer)).await?;
    // An ordinary message may get there without Esc.
    let mut refusal = no_esc.filter(|_| purpose(mode) != Purpose::OwnMenu);
    if let Some(refusal) = refusal
        && (force || refusal == Refusal::NotFound)
    {
        return Err(refusal_error(refusal));
    }
    let (route, observed) = match way {
        Some((route, observed)) => (Some(route), observed),
        None => {
            let gate = match purpose(mode) {
                _ if mode == PromptDeliveryMode::Queue || refusal.is_some() => None,
                Purpose::OwnMenu => Some(gate(m, &r).await),
                _ => Some(gate_now(m, &r).await),
            };
            let gate = match gate {
                Some(Err(error)) => {
                    let instance = r.instance_id.parse()?;
                    let now = m.needs_esc(&key, &instance, Purpose::Interrupt).await;
                    if force || now == Err(Refusal::NotFound) {
                        return Err(error);
                    }
                    refusal = Some(Refusal::NotInFront);
                    None
                }
                Some(gate) => Some(gate?),
                None => None,
            };
            let gate = match gate {
                Some(gate) => gate,
                None => m.gate(&key, &r.instance_id.parse()?, Sender::User).await,
            };
            (None, gate)
        }
    };
    if has_woken && observed.run_id.is_none() {
        // It was seen asleep, and may have gone back to its shell since. What is put into
        // the queue of that would be gone without a word.
        return Err(refusal_error(Refusal::NotFound));
    }
    if refusal.is_none() && observed.state == GateState::Waiting {
        refusal = Some(Refusal::Menu);
    }
    // Then it waits, where the user can see it and try again.
    let prompt = Prompt {
        text: paste,
        delivery_mode: match refusal {
            Some(_) if !force => PromptDeliveryMode::Queue,
            _ => mode,
        },
    };
    let is_direct = route.is_some();
    // Such an agent keeps it until its next step, like one typed during a turn.
    let joins = is_direct
        && mode == PromptDeliveryMode::Auto
        && observed.state == GateState::Running
        && provider(m, &r)?.accepts_input_while_running();
    let g = observed.clone();
    let context = PromptContext {
        session_id: r.session.id.clone(),
        run_id: r.run_id.clone(),
        item,
    };
    let again = r.clone();
    let accepted = m
        .db(move |m| {
            let now = current(m, &r)?;
            // It can have asked something while a way was looked for.
            let is_asking = is_direct
                && (now.session.status == SessionStatus::Waiting || m.has_dialog(&g.instance_id));
            let d = DispatchService::new(m.store.clone());
            let (decision, id) = d.submit_session_prompt(&key, &prompt, &g, Some(&context))?;
            if decision == Decision::Known {
                return Ok(None);
            }
            let id = id.ok_or_else(|| match g.state {
                GateState::Waiting => refusal_error(Refusal::Menu),
                _ => error(ERR_CONFLICT, "agent waiting or unavailable"),
            })?;
            // It shall not wait behind others either.
            let at_once = force || prompt.delivery_mode == PromptDeliveryMode::Interrupt;
            let claim = if is_asking {
                None
            } else if joins {
                d.claim_prompt_joining(&key, &g.instance_id, id)?
            } else if decision == Decision::Deliver {
                match is_direct {
                    true => d.claim_prompt_direct(&key, &g, id, at_once)?,
                    false => d.claim_prompt(&key, &g, id, at_once)?,
                }
            } else {
                None
            };
            if force && claim.is_none() {
                d.delete_prompts(&key, &g.instance_id, Some(id))?;
                return Err(error(ERR_CONFLICT, "delivery blocked"));
            }
            // It is in the queue or on its way now, whatever the agent has begun.
            Ok(Some((settled_session(m, &r, true)?, claim, id.to_string())))
        })
        .await?;
    let Some((record, claim, id)) = accepted else {
        // It came twice at the same moment.
        let delivery = json!(mode);
        let result =
            earlier_result(m, &again, &message_id, delivery.as_str().unwrap_or("")).await?;
        return result.ok_or_else(|| error(ERR_CONFLICT, "message is gone"));
    };
    if let Some(claim) = claim {
        let r = record.clone();
        let (session, item, done, no_box) = Box::pin(apply(
            m,
            record,
            claim,
            &observed,
            route,
            mode,
            esc,
            force,
            takes_draft == Some(true),
            on_computer,
        ))
        .await?;
        if force {
            if !done {
                return Err(match no_box {
                    Some(refusal) => refusal_error(refusal),
                    None => refused(m, &r, on_computer, "delivery deferred").await,
                });
            }
            return Ok(json!({"ok":true,"session":session,"mode":"cut_in_text","item":item}));
        }
        if done {
            return Ok(sent(session, &item, mode));
        }
        // There may be another way for it.
        m.notify.notify_one();
        let refusal = match purpose(mode) {
            _ if no_box.is_some() => no_box,
            Purpose::OwnMenu => why(m, &r, mode, no_esc).await?,
            _ => refusal_now(m, &r, on_computer).await?,
        };
        return waits(m, &r, session, &id, refusal).await;
    }
    m.notify.notify_one();
    let refusal = why(m, &record, mode, refusal.or(no_esc)).await?;
    let session = record.session.clone();
    waits(m, &record, session, &id, refusal).await
}

/// It wakes the agent, which gets it once its input box is there. None: that is over, and
/// it goes the way of all others.
async fn wait_for_sleeper(
    m: &Mesh,
    r: SessionRecord,
    item: TimelineItem,
    paste: String,
    gate: GateObservation,
    message_id: &str,
    mode: PromptDeliveryMode,
) -> Result<Option<Value>> {
    let prompt = Prompt {
        text: paste,
        delivery_mode: PromptDeliveryMode::Queue,
    };
    let again = r.clone();
    let accepted = m
        .db(move |m| {
            let key = r.pane_key.parse()?;
            // It may have been woken since this request came in.
            let now = SessionService::new(m.store.clone())
                .get(&r.session.id)?
                .filter(|now| now.active && now.run_id == r.run_id)
                .ok_or_else(|| error(ERR_CONFLICT, "session run changed"))?;
            let gate = GateObservation {
                instance_id: now.instance_id.parse()?,
                ..gate
            };
            let context = PromptContext {
                session_id: now.session.id.clone(),
                run_id: now.run_id.clone(),
                item,
            };
            let d = DispatchService::new(m.store.clone());
            let (decision, id) = d.submit_session_prompt(&key, &prompt, &gate, Some(&context))?;
            let Some(id) = id else {
                return Ok((decision, None));
            };
            let session = SessionService::new(m.store.clone()).get(&now.session.id)?;
            let session = session.unwrap_or(now).session;
            let result = queued(session, &id.to_string(), Some(Refusal::Starting));
            Ok((decision, Some(result)))
        })
        .await?;
    if accepted.0 == Decision::BlockedWaiting {
        return Ok(None);
    }
    m.notify.notify_one();
    m.try_again(&again.pane_key.parse()?);
    match accepted.1 {
        Some(result) => Ok(Some(result)),
        None => {
            let delivery = json!(mode);
            let delivery = delivery.as_str().unwrap_or_default();
            let earlier = earlier_result(m, &again, message_id, delivery).await?;
            let earlier = earlier.ok_or_else(|| error(ERR_CONFLICT, "message is gone"))?;
            Ok(Some(earlier))
        }
    }
}

/// Every client can see then that the user has to be asked.
async fn waits(
    m: &Mesh,
    r: &SessionRecord,
    mut session: AgentSession,
    id: &str,
    refusal: Option<Refusal>,
) -> Result<Value> {
    if refusal == Some(Refusal::TakesDraft) {
        note_draft(m, r, id.parse()?).await?;
        // This one was read before.
        for item in session.queue.iter_mut().filter(|item| item.id == id) {
            item.takes_draft = true;
        }
    }
    Ok(queued(session, id, refusal))
}

/// Why a message waits, unless the user wants that or the agent works.
async fn why(
    m: &Mesh,
    r: &SessionRecord,
    mode: PromptDeliveryMode,
    refusal: Option<Refusal>,
) -> Result<Option<Refusal>> {
    if refusal.is_some() || mode == PromptDeliveryMode::Queue || m.observer.is_some() {
        return Ok(refusal);
    }
    let (key, instance) = (r.pane_key.parse()?, r.instance_id.parse()?);
    Ok(Box::pin(m.message_waits_for(&key, &instance)).await)
}

fn sent(session: AgentSession, item: &TimelineItem, mode: PromptDeliveryMode) -> Value {
    let applied = match mode {
        PromptDeliveryMode::CutIn => "cut_in",
        PromptDeliveryMode::Interrupt => "interrupted",
        _ => "sent",
    };
    let mut response = json!({"session":session,"queuedItem":null,"deliveryApplied":applied});
    if !item.attachments.is_empty() {
        response["item"] = json!(item)
    }
    response
}

/// `refusal`: why it was not sent at once, as the user wanted.
fn queued(session: AgentSession, id: &str, refusal: Option<Refusal>) -> Value {
    let item = session.queue.iter().find(|q| q.id == id);
    let mut response = json!({"session":session,"queuedItem":item,"deliveryApplied":"queued"});
    if let Some(refusal) = refusal {
        let (code, message) = reason(refusal);
        response["refused"] = json!({"code": code, "message": message});
    }
    response
}

#[allow(clippy::too_many_arguments)]
async fn apply(
    m: &Mesh,
    r: SessionRecord,
    claim: Claim,
    observed: &GateObservation,
    route: Option<Route>,
    mode: PromptDeliveryMode,
    esc: Option<&EscKey>,
    discard_unsent: bool,
    is_told: bool,
    on_computer: Text,
) -> Result<(AgentSession, TimelineItem, bool, Option<Refusal>)> {
    let Delivery::Prompt(prompt) = &claim.item().delivery else {
        unreachable!()
    };
    let dispatch = match mode {
        // Esc was pressed already, if that was needed.
        PromptDeliveryMode::CutIn | PromptDeliveryMode::Interrupt => DispatchDeliveryMode::CutIn,
        _ => DispatchDeliveryMode::Auto,
    };
    let (key, number) = (&claim.item().target, claim.item().id);
    // The user has chosen that it shall not wait.
    let sender = match dispatch {
        DispatchDeliveryMode::CutIn if on_computer == Text::Stays => Sender::UserUnasked,
        DispatchDeliveryMode::CutIn => Sender::UserNow,
        _ => Sender::User,
    };
    let text = &prompt.text;
    let mut refusal = None;
    let outcome = match route {
        None => m.inject_prompt(key, observed, text, dispatch, sender).await,
        Some(route) => {
            let idle = observed.state == GateState::Idle;
            let interrupt = mode == PromptDeliveryMode::Interrupt;
            let instance = &claim.item().instance_id;
            let before = m.last_esc(instance);
            // Esc may put a prompt there too, but that is what the user wants.
            let has_text = m.has_text_in_box(&r).await?;
            let sent = m.put_prompt(&r, &route, &prompt.text, idle, interrupt, esc);
            let mut outcome = sent.await;
            // One Esc is enough to end the turn.
            let purpose = match m.last_esc(instance) == before {
                true => purpose(mode),
                false => Purpose::SendNow,
            };
            // This one does not stay in the queue, where it would get into the
            // input box in its turn.
            if outcome == WriteOutcome::ZeroWritten
                && (discard_unsent || interrupt || is_told)
                && on_computer == Text::Stays
                && (has_text || m.has_unsent_text(instance).await?)
            {
                refusal = Some(Refusal::TakesDraft);
            } else if outcome == WriteOutcome::ZeroWritten
                && (discard_unsent || interrupt || is_told)
                && let Some(esc) = esc
                && let Ok(Ok(_)) = m.free_box(esc, purpose, on_computer).await
            {
                if !is_told && (has_text || m.has_typed(instance).await?) {
                    refusal = Some(Refusal::Draft);
                } else if let Ok(gate) = gate_now(m, &r).await {
                    outcome = m.inject_prompt(key, &gate, text, dispatch, sender).await;
                }
            }
            outcome
        }
    };
    let item = claim
        .item()
        .context
        .as_ref()
        .map(|c| c.item.clone())
        .unwrap_or_default();
    let session = m
        .db(move |m| {
            let d = DispatchService::new(m.store.clone());
            d.finish(&claim, outcome, Utc::now().timestamp())?;
            m.forget_status(&claim.item().instance_id);
            // Keep the DB permit through deletion so a worker cannot claim
            // the failed send-now text in between. Explicit queue items stay.
            if discard_unsent && outcome == WriteOutcome::ZeroWritten {
                let item = claim.item();
                match d.delete_prompts(&item.target, &item.instance_id, Some(item.id)) {
                    Ok(()) | Err(axon_dispatch::Error::NotFound) => {}
                    Err(err) => return Err(err.into()),
                }
            }
            let written = outcome != WriteOutcome::ZeroWritten;
            Ok(settled_session(m, &r, written)?.session)
        })
        .await?;
    if outcome == WriteOutcome::UnknownPartialWrite {
        return Err(outcome_unknown());
    }
    if outcome == WriteOutcome::Delivered {
        m.note_sent(number);
    }
    Ok((session, item, outcome == WriteOutcome::Delivered, refusal))
}

pub(super) async fn send_now(m: &Mesh, r: SessionRecord, req: Request) -> Result<Value> {
    if !req.text.trim().is_empty() {
        let mode = PromptDeliveryMode::CutIn;
        let key = esc_key(m, &r, mode).await?;
        // The same click, once more.
        if let Some(sent) = earlier_result(m, &r, &req.message_id, "cut_in").await? {
            return Ok(json!({"ok":true,"session":sent["session"],"mode":"cut_in_text"}));
        }
        let message = Message {
            id: req.message_id,
            text: req.text,
            origin: req.origin,
            takes_draft: req.takes_draft,
            ..Default::default()
        };
        return Box::pin(submit(m, r, message, mode, key.as_ref(), true)).await;
    }
    let qid = if req.queue_item_id.is_empty() {
        r.session.queue.first().map(|q| q.id.clone())
    } else {
        Some(req.queue_item_id)
    };
    if let Some(id) = qid {
        return send_item(m, r, id, PromptDeliveryMode::CutIn, req.takes_draft).await;
    }
    let p = provider(m, &r)?;
    let env = m.providers.env.clone();
    let cap = tokio::task::spawn_blocking(move || p.send_now_capability(&env)).await?;
    if !cap.supports_trigger || cap.trigger_keys.is_empty() {
        return Err(error(ERR_CONFLICT, "native trigger unavailable"));
    }
    let bytes = encode_keys(&cap.trigger_keys, "")?;
    keys(m, &r, &bytes).await?;
    Ok(json!({"ok":true,"session":r.session,"mode":"native_trigger","item":null}))
}

async fn note_draft(m: &Mesh, r: &SessionRecord, item: i64) -> Result<()> {
    let key = r.pane_key.parse()?;
    m.db(move |m| Ok(DispatchService::new(m.store.clone()).note_draft(&key, item)?))
        .await
}

async fn send_item(
    m: &Mesh,
    r: SessionRecord,
    qid: String,
    mode: PromptDeliveryMode,
    takes_draft: Option<bool>,
) -> Result<Value> {
    let id = item_id(&r, &qid)?;
    let on_computer = self::text(takes_draft);
    // Whether the client has asked if the text in the box may go along. One that
    // does not say so was told at least that there is some.
    let is_told = takes_draft.unwrap_or_else(|| {
        r.session.queue.iter().any(|q| {
            let has_draft = matches!(q.waits_for, Some(WaitsFor::Draft | WaitsFor::Typing));
            q.id == qid && (q.takes_draft || has_draft)
        })
    });
    let key = r.pane_key.parse()?;
    if m.sleeper(&key).await?.is_some() {
        // It goes there by itself, after what the user has typed.
        m.try_again(&key);
        return Err(refusal_error(Refusal::Starting));
    }
    // The second of two clicks finds nothing more to send.
    let esc = m.esc_key(&key, &r.instance_id.parse()?).await;
    let text = m
        .db(move |m| {
            let queued = DispatchService::new(m.store.clone()).pending(&key)?;
            Ok(queued.into_iter().find_map(|item| match item.delivery {
                Delivery::Prompt(prompt) if item.id == id => Some(prompt.text),
                _ => None,
            }))
        })
        .await?
        .ok_or_else(missing)?;
    // Esc may put a prompt there too, but that is what the user wants.
    let has_text = m.has_text_in_box(&r).await?;
    let way = make_way(m, &r, Some(&esc), &text, mode, on_computer);
    let (way, refusal) = Box::pin(way).await?;
    if let Some(refusal) = refusal {
        if refusal == Refusal::TakesDraft {
            note_draft(m, &r, id).await?;
        }
        return Err(refusal_error(refusal));
    }
    if on_computer == Text::MayGo
        && way.is_none()
        && !is_told
        && (has_text || m.has_typed(&r.instance_id.parse()?).await?)
    {
        // The client can ask then.
        note_draft(m, &r, id).await?;
        return Err(refusal_error(Refusal::Draft));
    }
    let (route, observed) = match way {
        Some((route, observed)) => (Some(route), observed),
        None => (None, gate_now(m, &r).await?),
    };
    if observed.state == GateState::Waiting {
        return Err(refusal_error(Refusal::Menu));
    }
    let g = observed.clone();
    let (r, claim) = m
        .db(move |m| {
            let r = current(m, &r)?;
            let key = r.pane_key.parse()?;
            let d = DispatchService::new(m.store.clone());
            let claim = d.claim_prompt(&key, &g, id, true)?.ok_or_else(|| {
                if r.session.queue.iter().any(|q| q.id == id.to_string()) {
                    error(ERR_CONFLICT, "delivery blocked")
                } else {
                    missing()
                }
            })?;
            Ok((r, claim))
        })
        .await?;
    let again = r.clone();
    let (session, item, sent, no_box) = Box::pin(apply(
        m,
        r,
        claim,
        &observed,
        route,
        mode,
        Some(&esc),
        false,
        is_told,
        on_computer,
    ))
    .await?;
    if !sent {
        let refusal = match no_box {
            Some(refusal) => Some(refusal),
            None => refusal_now(m, &again, on_computer).await?,
        };
        if let Some(Refusal::Draft | Refusal::TakesDraft) = refusal {
            note_draft(m, &again, id).await?;
        }
        return Err(match refusal {
            Some(refusal) => refusal_error(refusal),
            None => error(ERR_CONFLICT, "delivery deferred"),
        });
    }
    Ok(
        json!({"ok":true,"session":session,"mode":"cut_in_queue","item":item,"consumedQueueItemId":qid}),
    )
}

pub(super) async fn control(
    m: &Mesh,
    r: SessionRecord,
    qid: Option<String>,
    method: Method,
    body: Value,
) -> Result<Value> {
    let action = if method == Method::DELETE {
        "delete"
    } else {
        body["action"].as_str().unwrap_or("")
    };
    if let Some(qid) = qid.as_ref()
        && matches!(action, "send_now" | "cut_in" | "interrupt")
    {
        let mode = if action == "interrupt" {
            PromptDeliveryMode::Interrupt
        } else {
            PromptDeliveryMode::CutIn
        };
        let takes_draft = serde_json::from_value(body["takesDraft"].clone())
            .map_err(|_| error(ERR_BAD_REQUEST, "invalid takesDraft"))?;
        let sent = send_item(m, r, qid.clone(), mode, takes_draft).await?;
        return Ok(json!({"session":sent["session"]}));
    }
    let action = action.to_owned();
    let session = m
        .db(move |m| {
            let r = current(m, &r)?;
            let key = r.pane_key.parse()?;
            let d = DispatchService::new(m.store.clone());
            match (qid, action.as_str()) {
                (None, "pause") => d.pause(&key)?,
                (None, "resume") => d.resume(&key)?,
                (None, "clear") => d.delete_prompts(&key, &r.instance_id.parse()?, None)?,
                (Some(qid), action) => {
                    let id = item_id(&r, &qid)?;
                    match action {
                        "promote" => d.promote(&key, id),
                        "delete" if method == Method::DELETE => {
                            d.delete_prompts(&key, &r.instance_id.parse()?, Some(id))
                        }
                        _ => return Err(error(ERR_BAD_REQUEST, "invalid queue item action")),
                    }
                    .map_err(|e| match e {
                        axon_dispatch::Error::NotFound => missing(),
                        _ => e.into(),
                    })?
                }
                _ => return Err(error(ERR_BAD_REQUEST, "invalid queue action")),
            }
            Ok(current(m, &r)?.session)
        })
        .await?;
    m.notify.notify_one();
    Ok(json!({"session":session}))
}

#[cfg(test)]
mod tests {
    use super::checked_paste;

    #[test]
    fn checked_paste_preserves_newlines_and_tabs_and_rejects_other_controls() {
        assert_eq!(
            checked_paste("line1\r\n\tline2\nline3\u{2028}line4").unwrap(),
            "line1\n\tline2\nline3\nline4"
        );
        assert!(checked_paste("bad\x1b[201~text").is_err());
        assert!(checked_paste("bad\x03text").is_err());
    }
}
