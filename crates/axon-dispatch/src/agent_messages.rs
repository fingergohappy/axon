//! What Axon has given to agents for other agents. A session file does not tell
//! it from what the user has written. This record outlives the dispatch, which
//! goes when the pane of its other side is closed.
use axon_proto::{
    address::PaneKey,
    v1::{AgentMessage, AgentMessageKind},
};
use rusqlite::params;

use crate::{Result, Store};

pub(crate) const SCHEMA: &str = "
CREATE TABLE agent_messages (
    pane_key TEXT NOT NULL, message_id TEXT NOT NULL, sent_at INTEGER NOT NULL,
    kind TEXT NOT NULL, dispatch_id TEXT NOT NULL, sender TEXT NOT NULL, text TEXT NOT NULL,
    PRIMARY KEY(pane_key,message_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX agent_message_age ON agent_messages(sent_at);
";

const KEPT_SECS: i64 = 90 * 86400;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentMessage {
    /// As the agent gets it.
    pub text: String,
    /// Unix seconds. The agent cannot have it before.
    pub sent_at: i64,
    pub message: AgentMessage,
}

#[derive(Clone)]
pub struct AgentMessageService(Store);

impl AgentMessageService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Call this before the agent has it. Another attempt changes nothing.
    pub fn note(&self, pane: &PaneKey, id: &str, sent: &SentMessage) -> Result<()> {
        self.0.write(|tx| {
            tx.execute(
                "DELETE FROM agent_messages WHERE sent_at<?",
                [sent.sent_at.saturating_sub(KEPT_SECS)],
            )?;
            tx.execute(
                "INSERT INTO agent_messages VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                params![
                    pane.to_string(),
                    id,
                    sent.sent_at,
                    kind_name(sent.message.kind),
                    sent.message.dispatch_id,
                    sent.message.sender,
                    sent.text
                ],
            )?;
            Ok(())
        })
    }

    /// Everything that this pane was given, the oldest first.
    pub fn sent_to(&self, pane: &str) -> Result<Vec<SentMessage>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare_cached(
                "SELECT text,sent_at,kind,dispatch_id,sender FROM agent_messages
                 WHERE pane_key=? ORDER BY sent_at",
            )?;
            let rows = stmt.query_map([pane], |r| {
                Ok(SentMessage {
                    text: r.get(0)?,
                    sent_at: r.get(1)?,
                    message: AgentMessage {
                        kind: kind_of(&r.get::<_, String>(2)?),
                        dispatch_id: r.get(3)?,
                        sender: r.get(4)?,
                    },
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }
}

fn kind_name(kind: AgentMessageKind) -> &'static str {
    match kind {
        AgentMessageKind::Task => "task",
        AgentMessageKind::Report => "report",
        AgentMessageKind::Notice => "notice",
    }
}

fn kind_of(name: &str) -> AgentMessageKind {
    match name {
        "task" => AgentMessageKind::Task,
        "report" => AgentMessageKind::Report,
        _ => AgentMessageKind::Notice,
    }
}

#[test]
fn a_message_is_kept_once_for_its_pane_and_not_for_ever() -> Result<()> {
    let service = AgentMessageService::new(Store::open(":memory:", "node")?);
    let (pane, other) = ("node:p-1".parse()?, "node:p-2".parse()?);
    let sent = |text: &str, sent_at| SentMessage {
        text: text.into(),
        sent_at,
        message: AgentMessage {
            kind: AgentMessageKind::Report,
            dispatch_id: "reply-1".into(),
            sender: "node:p-2".into(),
        },
    };
    service.note(&pane, "reply-1", &sent("DONE: ok", 100))?;
    service.note(&pane, "reply-1", &sent("DONE: ok", 160))?;
    service.note(&other, "reply-1", &sent("DONE: ok", 170))?;
    assert_eq!(service.sent_to("node:p-1")?, [sent("DONE: ok", 100)]);
    let late = 101 + KEPT_SECS;
    service.note(&pane, "reply-2", &sent("DONE: later", late))?;
    assert_eq!(service.sent_to("node:p-1")?, [sent("DONE: later", late)]);
    assert_eq!(service.sent_to("node:p-2")?.len(), 1);
    Ok(())
}
