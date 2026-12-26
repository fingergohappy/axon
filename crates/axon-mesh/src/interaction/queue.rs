use super::*;
use crate::courier::Route;
use axon_dispatch::{
    DispatchService,
    dispatch::{Claim, Decision, Delivery, Prompt, PromptContext, WriteOutcome},
};
use axon_proto::v2::DispatchDeliveryMode;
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

pub(crate) async fn deliver(
    m: &Mesh,
    record: SessionRecord,
    text: String,
    delivery: String,
    origin: String,
    attachments: Vec<Attachment>,
) -> Result<Value> {
    let mode = if delivery.is_empty() {
        PromptDeliveryMode::Auto
    } else {
        serde_json::from_value(json!(delivery))?
    };
    submit(m, record, text, mode, origin, attachments, false).await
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

async fn submit(
    m: &Mesh,
    r: SessionRecord,
    text: String,
    mode: PromptDeliveryMode,
    origin: String,
    attachments: Vec<Attachment>,
    force: bool,
) -> Result<Value> {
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
        id: Uuid::new_v4().to_string(),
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
    let prompt = Prompt {
        text: paste,
        delivery_mode: mode,
    };
    let key = r.pane_key.parse()?;
    let interrupt = mode == PromptDeliveryMode::Interrupt;
    let (route, observed) = if mode == PromptDeliveryMode::Queue {
        (None, m.gate(&key, &r.instance_id.parse()?).await)
    } else {
        match m.way_for_prompt(&r, &prompt.text, interrupt).await? {
            Some((route, observed)) => (Some(route), observed),
            None => (None, gate(m, &r).await?),
        }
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
    let (record, claim, id) = m
        .db(move |m| {
            let now = current(m, &r)?;
            // It can have asked something while a way was looked for.
            let is_asking = is_direct
                && (now.session.status == SessionStatus::Waiting || m.has_dialog(&g.instance_id));
            let d = DispatchService::new(m.store.clone());
            let (decision, id) = d.submit_session_prompt(&key, &prompt, &g, Some(&context))?;
            let id = id.ok_or_else(|| error(ERR_CONFLICT, "agent waiting or unavailable"))?;
            let claim = if is_asking {
                None
            } else if joins {
                d.claim_prompt_joining(&key, &g.instance_id, id)?
            } else if decision == Decision::Deliver {
                match is_direct {
                    true => d.claim_prompt_direct(&key, &g, id, force)?,
                    false => d.claim_prompt(&key, &g, id, force)?,
                }
            } else {
                None
            };
            if force && claim.is_none() {
                d.delete_prompts(&key, &g.instance_id, Some(id))?;
                return Err(error(ERR_CONFLICT, "delivery blocked"));
            }
            Ok((current(m, &r)?, claim, id.to_string()))
        })
        .await?;
    if let Some(claim) = claim {
        let (session, item, sent) = apply(m, record, claim, &observed, route, mode, force).await?;
        if force {
            if !sent {
                return Err(error(ERR_CONFLICT, "delivery deferred"));
            }
            return Ok(json!({"ok":true,"session":session,"mode":"cut_in_text","item":item}));
        }
        if sent {
            let applied = match mode {
                PromptDeliveryMode::CutIn => "cut_in",
                PromptDeliveryMode::Interrupt => "interrupted",
                _ => "sent",
            };
            let mut response =
                json!({"session":session,"queuedItem":null,"deliveryApplied":applied});
            if !item.attachments.is_empty() {
                response["item"] = json!(item)
            }
            return Ok(response);
        }
        // There may be another way for it.
        m.notify.notify_one();
        return Ok(queued(session, &id));
    }
    m.notify.notify_one();
    Ok(queued(record.session, &id))
}

fn queued(session: AgentSession, id: &str) -> Value {
    let item = session.queue.iter().find(|q| q.id == id);
    json!({"session":session,"queuedItem":item,"deliveryApplied":"queued"})
}

async fn apply(
    m: &Mesh,
    r: SessionRecord,
    claim: Claim,
    observed: &GateObservation,
    route: Option<Route>,
    mode: PromptDeliveryMode,
    discard_unsent: bool,
) -> Result<(AgentSession, TimelineItem, bool)> {
    let Delivery::Prompt(prompt) = &claim.item().delivery else {
        unreachable!()
    };
    let dispatch = match mode {
        PromptDeliveryMode::CutIn => DispatchDeliveryMode::CutIn,
        PromptDeliveryMode::Interrupt => DispatchDeliveryMode::Interrupt,
        _ => DispatchDeliveryMode::Auto,
    };
    let key = &claim.item().target;
    let outcome = match route {
        None => m.inject_prompt(key, observed, &prompt.text, dispatch).await,
        Some(route) => {
            let idle = observed.state == GateState::Idle;
            let interrupt = mode == PromptDeliveryMode::Interrupt;
            let sent = m.put_prompt(&r, &route, &prompt.text, idle, interrupt);
            let mut outcome = sent.await;
            // This one does not stay in the queue, where it would get into the
            // input box in its turn.
            if outcome == WriteOutcome::ZeroWritten
                && discard_unsent
                && let Ok(gate) = gate(m, &r).await
            {
                outcome = m.inject_prompt(key, &gate, &prompt.text, dispatch).await;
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
            Ok(current(m, &r)?.session)
        })
        .await?;
    if outcome == WriteOutcome::UnknownPartialWrite {
        return Err(error(ERR_PROVIDER_ERROR, "delivery outcome unknown"));
    }
    Ok((session, item, outcome == WriteOutcome::Delivered))
}

pub(super) async fn send_now(m: &Mesh, r: SessionRecord, req: Request) -> Result<Value> {
    if !req.text.trim().is_empty() {
        return submit(
            m,
            r,
            req.text,
            PromptDeliveryMode::CutIn,
            req.origin,
            vec![],
            true,
        )
        .await;
    }
    let qid = if req.queue_item_id.is_empty() {
        r.session.queue.first().map(|q| q.id.clone())
    } else {
        Some(req.queue_item_id)
    };
    if let Some(id) = qid {
        return send_item(m, r, id, PromptDeliveryMode::CutIn).await;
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

async fn send_item(
    m: &Mesh,
    r: SessionRecord,
    qid: String,
    mode: PromptDeliveryMode,
) -> Result<Value> {
    let id = item_id(&r, &qid)?;
    let key = r.pane_key.parse()?;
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
    let interrupt = mode == PromptDeliveryMode::Interrupt;
    let (route, observed) = match m.way_for_prompt(&r, &text, interrupt).await? {
        Some((route, observed)) => (Some(route), observed),
        None => (None, gate(m, &r).await?),
    };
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
    let (session, item, sent) = apply(m, r, claim, &observed, route, mode, false).await?;
    if !sent {
        return Err(error(ERR_CONFLICT, "delivery deferred"));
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
        let sent = send_item(m, r, qid.clone(), mode).await?;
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
