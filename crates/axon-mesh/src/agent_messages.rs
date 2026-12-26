//! Tells what other agents have sent from what the user has written. Axon notes
//! every message for an agent before it writes it. In the session file, where
//! both look the same, that very text is found again.
use std::collections::HashMap;

use anyhow::Result;
use axon_dispatch::{
    AgentMessageService, SentMessage, Store, dispatch::Delivery, dispatch::is_notice_dispatch_id,
};
use axon_proto::{
    address::PaneKey,
    v1::{AgentMessage, AgentMessageKind as Kind, TimelineItem, TimelineItemType},
    v2::{DispatchRequest, WatchdogAlert},
};
use chrono::Utc;
use tracing::warn;

use crate::{Mesh, courier::FROM_PLUGIN, without_space, workers::dispatch_pointer};

/// The files of some agents know the time to the second only.
const SLACK: i64 = 2;
/// Claude may say this around what a plugin has sent.
const DURING_A_TURN: &str = "The axon-inbox plugin sent a message while you were working:";
const REMARK: &str = "\n\nThis is how Claude Code surfaces";

impl Mesh {
    pub(crate) fn note_delivery(&self, delivery: &Delivery) {
        if let Delivery::Dispatch(req) = delivery
            && let Ok(text) = dispatch_pointer(req)
        {
            self.note(&req.target, &req.dispatch_id, text, about(req));
        }
    }

    pub(crate) fn note_alert(&self, pane: &PaneKey, alert: &WatchdogAlert, text: &str) {
        let message = AgentMessage {
            kind: Kind::Notice,
            dispatch_id: alert.dispatch_id.clone(),
            sender: alert.pane_key.to_string(),
        };
        let id = format!("{}:{:?}", alert.dispatch_id, alert.kind);
        self.note(pane, &id, text.into(), message);
    }

    fn note(&self, pane: &PaneKey, id: &str, text: String, message: AgentMessage) {
        let sent = SentMessage {
            text,
            sent_at: Utc::now().timestamp(),
            message,
        };
        // It only changes how the message is shown.
        if let Err(error) = AgentMessageService::new(self.store.clone()).note(pane, id, &sent) {
            warn!(%error, "cannot note a message to an agent");
        }
    }
}

fn about(req: &DispatchRequest) -> AgentMessage {
    let sender = req.sender_pane_key.as_ref().map(ToString::to_string);
    let is_notice = is_notice_dispatch_id(&req.dispatch_id);
    AgentMessage {
        kind: match is_notice {
            false => Kind::Task,
            true if req.dispatch_id.starts_with("reply-") => Kind::Report,
            true => Kind::Notice,
        },
        dispatch_id: req.dispatch_id.clone(),
        // Of a notice, the node only says who has passed it on.
        sender: sender.unwrap_or_else(|| match is_notice {
            true => String::new(),
            false => req.sender_node_id.clone(),
        }),
    }
}

fn may_be_sent(item: &TimelineItem) -> bool {
    item.item_type == TimelineItemType::User && item.origin == "terminal"
}

/// Marks items that were just read.
pub(crate) fn mark_new(store: &Store, pane: &str, items: &mut [TimelineItem]) -> Result<()> {
    if items.iter().any(may_be_sent) {
        mark(
            items,
            &AgentMessageService::new(store.clone()).sent_to(pane)?,
        );
    }
    Ok(())
}

/// `sent`: the oldest first.
pub(crate) fn mark(items: &mut [TimelineItem], sent: &[SentMessage]) {
    let mut by_text: HashMap<String, Vec<&SentMessage>> = HashMap::new();
    for message in sent {
        let text = without_space(&message.text);
        by_text.entry(text).or_default().push(message);
    }
    if by_text.is_empty() {
        return;
    }
    for item in items.iter_mut().filter(|item| may_be_sent(item)) {
        let until = item.ts.timestamp() + SLACK;
        item.agent_message = by_text
            .get(&without_space(bare(&item.text)))
            .and_then(|all| all.iter().rfind(|m| m.sent_at <= until))
            .map(|m| m.message.clone());
    }
}

/// Without what Claude puts around it.
fn bare(text: &str) -> &str {
    let text = text.trim();
    let inner = [FROM_PLUGIN, DURING_A_TURN]
        .iter()
        .find_map(|frame| text.strip_prefix(frame));
    match inner {
        Some(inner) => inner.split(REMARK).next().unwrap_or(inner),
        None => text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str, ts: &str) -> TimelineItem {
        TimelineItem {
            item_type: TimelineItemType::User,
            origin: "terminal".into(),
            text: text.into(),
            ts: ts.parse().unwrap(),
            ..Default::default()
        }
    }

    fn sent(text: &str, ts: &str, id: &str) -> SentMessage {
        SentMessage {
            text: text.into(),
            sent_at: ts.parse::<chrono::DateTime<Utc>>().unwrap().timestamp(),
            message: AgentMessage {
                kind: Kind::Report,
                dispatch_id: id.into(),
                sender: String::new(),
            },
        }
    }

    fn found(item: &TimelineItem) -> Option<&str> {
        Some(item.agent_message.as_ref()?.dispatch_id.as_str())
    }

    #[test]
    fn only_what_axon_has_sent_is_marked() {
        const AT: &str = "2026-01-01T00:01:00Z";
        let text = "DONE: all of it | axon channel read a/1";
        let all = [
            sent(text, "2026-01-01T00:00:59Z", "reply-1"),
            sent(text, "2026-01-01T01:00:00Z", "reply-2"),
        ];
        let idle = format!("{FROM_PLUGIN}\n{text}{REMARK} a prompt a plugin submits.");
        let busy = format!("{DURING_A_TURN}\n{text}{REMARK} prompts mid-turn.");
        for same in [text, &format!(" {text}\n"), &idle, &busy] {
            let mut items = [user(same, AT)];
            mark(&mut items, &all);
            assert_eq!(found(&items[0]), Some("reply-1"), "{same}");
            assert_eq!(items[0].origin, "terminal");
        }
        // The same words again belong to the later one.
        let mut items = [user(text, "2026-01-01T01:00:03Z")];
        mark(&mut items, &all);
        assert_eq!(found(&items[0]), Some("reply-2"));

        let mut mine = [
            user("DONE: all of it", AT),
            user(&format!("{text} and now?"), AT),
            user(text, "2026-01-01T00:00:30Z"),
            TimelineItem {
                origin: "iphone".into(),
                ..user(text, AT)
            },
            TimelineItem {
                item_type: TimelineItemType::Assistant,
                ..user(text, AT)
            },
        ];
        mark(&mut mine, &all);
        assert!(mine.iter().all(|item| found(item).is_none()), "{mine:?}");
    }

    #[test]
    fn older_hosts_and_clients_do_not_know_the_mark() -> Result<()> {
        let item = user("hello", "2026-01-01T00:00:00Z");
        let mut value = serde_json::to_value(&item)?;
        assert!(value.get("agentMessage").is_none());
        assert_eq!(serde_json::from_value::<TimelineItem>(value.clone())?, item);
        value["agentMessage"] = serde_json::json!({"kind": "task", "dispatchId": "d"});
        let item: TimelineItem = serde_json::from_value(value.clone())?;
        assert_eq!(found(&item), Some("d"));
        assert_eq!(serde_json::to_value(&item)?, value);
        Ok(())
    }
}
