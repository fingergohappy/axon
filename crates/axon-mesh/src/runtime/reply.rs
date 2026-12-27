//! What an agent said last in a turn, for the notice of its end. Nothing here decides whether a turn
//! begins or ends. The preview of a session cannot serve: it shows whatever came last, also tools
//! and their output.
//!
//! Each end brings its own words, so those of an earlier turn cannot stay. Where they are read from
//! the session file, the hook has told their place in it. If in doubt there are none.
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

use axon_dispatch::SessionRecord;
use axon_proto::v1::ProviderId;
use axon_providers::{
    ChatEntry, HistoryCursor, NormalizedHookEvent, NormalizedHookEventType as Event, clip_line,
};
use tokio::sync::watch;

use super::transcript::starts_turn;

/// How many answers of the model are remembered of a session, and how many characters of each.
const ANSWERS: usize = 16;
const LENGTH: usize = 1000;

fn head(text: &str) -> String {
    text.trim().chars().take(LENGTH).collect()
}

/// How a turn has ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// In Markdown. None if the agent said nothing.
    Said(Option<String>),
    /// The answer of the model at this step of the session file, or at the next one.
    Step(i64),
    Interrupted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Teller {
    Hook,
    File,
}

/// An answer of the model, with its place in the session file.
struct Answer {
    step: i64,
    text: Option<String>,
}

#[derive(Default)]
struct Turn {
    /// Its beginning is known from a hook, and nobody has told its end.
    is_open: bool,
    told: Option<Teller>,
    end: Option<End>,
    /// The ends that hooks have told and the session file has still to repeat.
    echoes: VecDeque<End>,
    /// How many prompts hooks have told that the file has still to bring.
    prompts: usize,
    /// Where each call of the model began.
    calls: VecDeque<i64>,
    answers: VecDeque<Answer>,
}

impl Turn {
    /// What the last turns wrote can be read during this one.
    fn begin(&mut self) {
        self.is_open = true;
        self.told = None;
        self.end = None;
    }

    fn call(&mut self, step: i64) {
        // The conversation went back to an earlier step.
        self.calls.retain(|s| *s < step);
        self.answers.retain(|a| a.step < step);
        self.calls.push_back(step);
        if self.calls.len() > ANSWERS {
            self.calls.pop_front();
        }
    }

    fn answered(&mut self, step: i64, text: Option<&str>) {
        if let Some(known) = self.answers.iter_mut().find(|a| a.step == step) {
            known.text = known.text.take().or(text.map(head));
            return;
        }
        let text = text.map(head);
        self.answers.push_back(Answer { step, text });
        if self.answers.len() > ANSWERS {
            self.answers.pop_front();
        }
    }

    /// What the call that began at this step has said. None if the file does not tell yet.
    fn answer(&self, from: i64) -> Option<Option<&str>> {
        let next = self.calls.iter().find(|s| **s > from);
        let answer = self.answers.iter().find(|a| a.step >= from);
        match (answer, next) {
            (Some(a), Some(next)) if a.step >= *next => Some(None),
            (Some(a), _) => Some(a.text.as_deref()),
            (None, _) => None,
        }
    }

    fn words(&self, end: &End) -> String {
        match end {
            End::Said(text) => text.as_deref(),
            End::Step(from) => self.answer(*from).flatten(),
            End::Interrupted => Some("已中断"),
        }
        .unwrap_or("已完成")
        .to_owned()
    }

    /// Whether this only repeats an end that is known, or belongs to an earlier turn.
    fn repeats(&mut self, entry: &ChatEntry, end: &End) -> bool {
        let is_echo = self.is_echo(end);
        match self.told {
            // It was woken since, without a hook, and then stopped.
            Some(Teller::Hook) => is_echo || *end != End::Interrupted,
            Some(Teller::File) => *end != End::Interrupted,
            None => match step(entry).zip(self.calls.back()) {
                Some((step, call)) => step < *call,
                None => is_echo,
            },
        }
    }

    fn is_echo(&mut self, end: &End) -> bool {
        let is_same = |told: &End| match (told, end) {
            (End::Said(Some(told)), End::Said(Some(text))) => {
                clip_line(told, 160) == clip_line(text, 160)
            }
            (End::Interrupted, End::Interrupted) => true,
            _ => false,
        };
        // The file keeps the order, so what comes before it was never written.
        if let Some(at) = self.echoes.iter().position(is_same) {
            self.echoes.drain(..=at);
            return true;
        }
        let mut echoes = self.echoes.iter();
        let unknown = echoes.position(|told| matches!(told, End::Said(None) | End::Step(_)));
        match unknown {
            Some(at) if matches!(end, End::Said(_)) => self.echoes.remove(at).is_some(),
            _ => false,
        }
    }
}

fn step(entry: &ChatEntry) -> Option<i64> {
    match HistoryCursor::parse_source_id(&entry.source_id)? {
        HistoryCursor::StepIndex { step, .. } => Some(step),
        _ => None,
    }
}

/// By session, and only since the daemon started.
pub(crate) struct Turns {
    turns: Mutex<HashMap<String, (String, Turn)>>,
    changes: watch::Sender<()>,
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            turns: Default::default(),
            changes: watch::Sender::new(()),
        }
    }
}

impl Turns {
    fn with<T>(&self, record: &SessionRecord, f: impl FnOnce(&mut Turn) -> T) -> T {
        let mut turns = self.turns.lock().unwrap();
        let (run, turn) = turns.entry(record.session.id.clone()).or_default();
        if *run != record.run_id {
            // Another conversation.
            *turn = Turn::default();
            run.clone_from(&record.run_id);
        }
        f(turn)
    }

    pub(super) fn retain(&self, sessions: &[SessionRecord]) {
        let mut turns = self.turns.lock().unwrap();
        turns.retain(|id, _| sessions.iter().any(|r| r.session.id == *id));
    }

    /// Whether the user has still to be told of the end that this hook reports. `is_done` is what
    /// the status says, which a late entry of the turn before may have confused.
    pub(super) fn hook(
        &self,
        record: &SessionRecord,
        event: &NormalizedHookEvent,
        is_done: bool,
    ) -> bool {
        self.with(record, |turn| {
            let end = match event.event_type {
                Event::UserPrompt => {
                    turn.begin();
                    turn.prompts += 1;
                    match event.first_step {
                        Some(step) => turn.call(step),
                        // The place of an earlier call says nothing about this one.
                        None => turn.calls.clear(),
                    }
                    return false;
                }
                // Its row in the file has other words, or none.
                Event::Error => End::Said(None),
                Event::TurnDone if is_interruption(&event.summary) => End::Interrupted,
                Event::TurnDone if !event.summary.is_empty() => {
                    End::Said(Some(head(&event.summary)))
                }
                Event::TurnDone => match turn.calls.back() {
                    Some(step) if turn.is_open => End::Step(*step),
                    _ => End::Said(None),
                },
                _ => return is_done,
            };
            // agy calls the model before it has anything new to tell.
            if turn.told == Some(Teller::Hook) && !turn.calls.is_empty() {
                return false;
            }
            // The file was faster.
            let is_known = turn.told == Some(Teller::File);
            // Its background tasks go on, and the end is told later.
            let is_deferred = record.deferred_done_at.is_some();
            let is_news = !is_known && !is_deferred && (is_done || turn.is_open);
            if !is_known || end != End::Said(None) {
                turn.end = Some(end.clone());
            }
            if is_news || is_known {
                turn.is_open = false;
                turn.told = Some(Teller::Hook);
            }
            if is_news {
                turn.echoes.push_back(end);
                if turn.echoes.len() > ANSWERS {
                    turn.echoes.pop_front();
                }
            }
            is_news
        })
    }

    /// Notes an entry of the session file. Returns the end that it tells, if that is new.
    pub(super) fn entry(&self, record: &SessionRecord, entry: &ChatEntry) -> Option<End> {
        self.with(record, |turn| {
            let text = Some(entry.text.trim()).filter(|t| !t.is_empty());
            if let Some(step) = step(entry)
                && matches!(entry.role.as_str(), "assistant" | "tool" | "question")
            {
                turn.answered(step, text.filter(|_| entry.role == "assistant"));
                self.changes.send_replace(());
            }
            let end = match entry.role.as_str() {
                "user" if starts_turn(entry) => {
                    // The prompt of a turn can be read after its end.
                    let is_known = turn.prompts > 0 || !turn.calls.is_empty();
                    turn.prompts = turn.prompts.saturating_sub(1);
                    if turn.told == Some(Teller::File) || turn.told.is_some() && !is_known {
                        turn.begin();
                        turn.is_open = false;
                    }
                    return None;
                }
                "assistant" if entry.is_final == Some(true) => End::Said(text.map(head)),
                axon_providers::INTERRUPT => End::Interrupted,
                _ => return None,
            };
            // Its hook tells of an error in better words.
            let is_error = |e: &ChatEntry| {
                record.session.provider == ProviderId::Claude && e.text.starts_with("⚠️ ")
            };
            let is_told_soon = turn.is_open && is_error(entry);
            (!turn.repeats(entry, &end) && !is_told_soon).then_some(end)
        })
    }

    /// The session file has told an end that `entry` has found to be new.
    pub(super) fn told(&self, record: &SessionRecord, end: End) {
        self.with(record, |turn| {
            turn.is_open = false;
            turn.told = Some(Teller::File);
            turn.end = Some(end);
        });
    }

    /// An end that was put off is told now.
    pub(super) fn told_late(&self, record: &SessionRecord) {
        self.with(record, |turn| {
            turn.is_open = false;
            turn.told = Some(Teller::Hook);
        });
    }

    /// How the last turn has ended, and the words for that.
    pub(crate) fn last(&self, record: &SessionRecord) -> (Option<End>, String) {
        self.with(record, |turn| match &turn.end {
            Some(end) => (Some(end.clone()), turn.words(end)),
            None => (None, "已完成".into()),
        })
    }

    /// Whether the end of the turn is known, and all of its words.
    pub(super) fn preview(&self, record: &SessionRecord) -> Option<String> {
        self.with(record, |turn| {
            let end = turn.told.and(turn.end.as_ref())?;
            let is_known = match end {
                End::Said(text) => text.is_some(),
                End::Step(from) => turn.answer(*from).is_some(),
                End::Interrupted => true,
            };
            is_known.then(|| turn.words(end))
        })
    }

    /// The words of the call that began at this step, once the session file has them.
    pub(crate) async fn wait_for(&self, session: &str, run: &str, from: i64) -> String {
        let mut changes = self.changes.subscribe();
        loop {
            {
                let turns = self.turns.lock().unwrap();
                let turn = turns.get(session).filter(|(known, _)| known == run);
                match turn.map(|(_, turn)| turn.answer(from)) {
                    Some(None) => {}
                    Some(Some(text)) => return text.unwrap_or("已完成").to_owned(),
                    None => return "已完成".into(),
                }
            }
            if changes.changed().await.is_err() {
                return "已完成".into();
            }
        }
    }
}

pub(super) fn is_interruption(summary: &str) -> bool {
    ["interrupted", "USER_CANCELED", "USER_CANCELLED"]
        .iter()
        .any(|s| summary.eq_ignore_ascii_case(s))
}
