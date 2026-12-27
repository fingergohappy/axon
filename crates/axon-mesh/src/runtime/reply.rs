//! What an agent has said last in a turn. The preview of a session shows whatever came last, also
//! tools and their output, which tells nothing once the turn is over.
use std::{collections::HashMap, sync::Mutex, time::Duration};

use axon_dispatch::{SessionRecord, SessionService};
use axon_proto::v1::{ProviderId, SessionStatus};
use axon_providers::{
    ChatEntry, NormalizedHookEvent, NormalizedHookEventType as Event, clip_line,
    watcher::WatchTarget,
};
use chrono::{DateTime, TimeDelta, Timelike, Utc};

use super::transcript::{starts_turn, target, written};
use crate::Mesh;

/// The last words of an agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Words {
    pub(crate) text: String,
    /// It has done nothing since, so they are its reply.
    pub(crate) is_reply: bool,
}

/// The turn that an agent is in, or was in last.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Turn {
    /// If its hook has told.
    began: Option<DateTime<Utc>>,
    /// The same for its end.
    over: Option<DateTime<Utc>>,
    /// The hook brought the reply. The session file tells the same later.
    is_told: bool,
    pub(crate) said: Option<Words>,
    pub(crate) interrupted: bool,
}

impl Turn {
    /// Entries come in the order of the session file.
    pub(super) fn note(&mut self, entry: &ChatEntry) {
        let at = written(entry);
        if at.is_some_and(|at| self.is_before(at)) {
            return;
        }
        if self.is_told {
            if at <= self.over {
                return;
            }
            self.is_told = false;
        }
        match entry.role.as_str() {
            // Unless it began the turn that is known to be over.
            "user" if starts_turn(entry) && !self.is_older(entry) => {
                *self = Self {
                    began: self.began,
                    ..Default::default()
                };
            }
            "assistant" if !entry.text.trim().is_empty() => {
                self.said = Some(Words {
                    text: entry.text.clone(),
                    is_reply: entry.is_final == Some(true) || entry.is_error,
                });
            }
            axon_providers::INTERRUPT => self.interrupted = true,
            "user" | "assistant" | "thinking" | axon_providers::COMMAND_DONE => {}
            _ => {
                if let Some(words) = &mut self.said {
                    words.is_reply = false;
                }
            }
        }
    }

    /// Whether this belongs to an earlier turn, or began the one that is over.
    pub(super) fn is_older(&self, entry: &ChatEntry) -> bool {
        written(entry).is_some_and(|at| {
            self.is_before(at) || starts_turn(entry) && self.over.is_some_and(|over| at <= over)
        })
    }

    /// Whether this was written before the turn began. agy notes whole seconds, and when it began
    /// to write.
    fn is_before(&self, at: DateTime<Utc>) -> bool {
        let slack = TimeDelta::seconds(if at.nanosecond() == 0 { 2 } else { 0 });
        self.began.is_some_and(|began| at + slack < began)
    }

    /// Whether nothing better can come.
    pub(crate) fn is_settled(&self) -> bool {
        self.interrupted || self.said.as_ref().is_some_and(|w| w.is_reply)
    }

    /// Adds what the session file tells. Only the hook knows of some interruptions.
    pub(crate) fn update(&mut self, read: Self) {
        self.interrupted |= read.interrupted;
        if read.said.is_some() {
            self.said = read.said;
        }
    }

    /// Markdown.
    pub(crate) fn words(&self) -> &str {
        match &self.said {
            Some(words) => &words.text,
            None if self.interrupted => "已中断",
            None => "已完成",
        }
    }

    pub(super) fn preview(&self) -> String {
        clip_line(self.words(), 160)
    }

    /// The last turn of these entries that was over by then.
    fn of(entries: &[ChatEntry], began: Option<DateTime<Utc>>, ended: DateTime<Utc>) -> Self {
        let mut turn = Self {
            began,
            ..Default::default()
        };
        let is_next = |e: &&ChatEntry| starts_turn(e) && written(e).is_some_and(|at| at > ended);
        entries
            .iter()
            .take_while(|e| !is_next(e))
            .for_each(|e| turn.note(e));
        turn
    }
}

/// By session. Only what happened since the daemon started: the session files know the rest.
#[derive(Default)]
pub(crate) struct Turns(Mutex<HashMap<String, (String, Turn)>>);

impl Turns {
    pub(crate) fn get(&self, record: &SessionRecord) -> Turn {
        let turns = self.0.lock().unwrap();
        let turn = turns.get(&record.session.id);
        turn.filter(|(run, _)| *run == record.run_id)
            .map(|(_, turn)| turn.clone())
            .unwrap_or_default()
    }

    pub(super) fn set(&self, record: &SessionRecord, turn: Turn) {
        let turn = (record.run_id.clone(), turn);
        self.0
            .lock()
            .unwrap()
            .insert(record.session.id.clone(), turn);
    }

    pub(super) fn retain(&self, sessions: &[SessionRecord]) {
        let mut turns = self.0.lock().unwrap();
        turns.retain(|id, _| sessions.iter().any(|r| r.session.id == *id));
    }
}

/// Where the last words of a turn are found once it is over.
#[derive(Clone)]
pub(crate) struct Source {
    target: WatchTarget,
    began: Option<DateTime<Utc>>,
    ended: DateTime<Utc>,
}

impl Source {
    pub(crate) fn new(record: &SessionRecord, turn: &Turn) -> Self {
        Self {
            target: target(record),
            began: turn.began,
            ended: Utc::now(),
        }
    }

    pub(crate) fn is_known(&self) -> bool {
        let file = &self.target.transcript;
        !file.transcript_path.is_empty() || !file.session_id.is_empty()
    }
}

impl Mesh {
    /// The turn as its session file has it now.
    pub(crate) async fn read_turn(&self, source: &Source) -> Option<Turn> {
        let provider = self.providers.registry.get(source.target.provider_id)?;
        let read = provider.recent_entries(&source.target.transcript, &self.providers.env);
        let page = tokio::time::timeout(Duration::from_secs(1), read).await;
        let entries = page.ok()?.ok()?.entries;
        Some(Turn::of(&entries, source.began, source.ended))
    }

    /// Reads the reply before the end of a turn is made known, if the hook does not bring it. The
    /// watcher is often a moment behind, and the desktop notifies at once.
    pub(super) async fn read_ahead(&self, id: ProviderId, payload: &serde_json::Value, pane: &str) {
        let Some(adapter) = self.providers.registry.get(id) else {
            return;
        };
        let Some(event) = adapter.normalize_hook(payload) else {
            return;
        };
        if event.event_type != Event::TurnDone || !event.summary.is_empty() {
            return;
        }
        let Ok(key) = axon_proto::address::PaneKey::new(
            self.store.owner(),
            axon_proto::address::PaneBackend::Native,
            pane,
        ) else {
            return;
        };
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_pane(&key.to_string())?))
            .await;
        let Ok(Some(mut record)) = record else { return };
        let known = self.providers.turns.get(&record);
        if !record.active
            || record.session.provider != event.provider_id
            || !event.session_id.is_empty() && record.native_session_id != event.session_id
            || known.is_settled()
        {
            return;
        }
        if !event.transcript_path.is_empty() {
            record.transcript_path = event.transcript_path;
        }
        let source = Source::new(&record, &known);
        if let Some(turn) = self.read_turn(&source).await
            && turn.is_settled()
        {
            self.providers.turns.set(&record, turn);
        }
    }

    /// Notes what a hook tells of the turn. `was` is the status before it.
    pub(super) fn note_turn(
        &self,
        record: &mut SessionRecord,
        event: &NormalizedHookEvent,
        was: SessionStatus,
    ) {
        let now = Utc::now();
        let mut turn = self.providers.turns.get(record);
        match event.event_type {
            // agy also tells each step of a turn.
            Event::UserPrompt if was == SessionStatus::Idle => {
                turn = Turn {
                    began: Some(now),
                    ..Default::default()
                };
            }
            Event::TurnDone => {
                turn.over = Some(now);
                if is_interruption(&event.summary) {
                    turn.interrupted = true;
                } else if !event.summary.is_empty() {
                    turn.is_told = true;
                    turn.said = Some(Words {
                        text: event.summary.clone(),
                        is_reply: true,
                    });
                }
                record.session.preview = turn.preview();
            }
            // What it was about to say does not explain it.
            Event::Error => {
                turn.over = Some(now);
                turn.is_told = true;
                turn.said = Some(Words {
                    text: event.summary.clone(),
                    is_reply: true,
                });
            }
            _ => return,
        }
        self.providers.turns.set(record, turn);
    }
}

pub(super) fn is_interruption(summary: &str) -> bool {
    ["interrupted", "USER_CANCELED", "USER_CANCELLED"]
        .iter()
        .any(|s| summary.eq_ignore_ascii_case(s))
}
