//! What an agent said last in a turn, for the notice of its end. Nothing here decides the status of
//! a session. Its preview cannot serve: it shows whatever came last, also tools and their output.
//!
//! Each hook that ends a turn is one end, with the words that it brings. An end that the session
//! file tells only counts if no hook comes for it, so it has to wait a little. Whether the agent
//! went on after it is seen in the file, which keeps the order. If in doubt, an end is told: one
//! notice too many is better than none.
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Mutex,
};

use axon_dispatch::SessionRecord;
use axon_proto::words;
use axon_providers::{
    ChatEntry, HistoryCursor, NormalizedHookEvent, NormalizedHookEventType as Event, clip_line,
};
use tokio::sync::watch;

use super::transcript::starts_turn;

/// How much is remembered of a session, and how many characters of each reply.
const ENDS: usize = 16;
const ROWS: usize = 64;
const LENGTH: usize = 1000;

fn head(text: &str) -> String {
    text.trim().chars().take(LENGTH).collect()
}

/// How a turn has ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// In Markdown. None if the agent said nothing.
    Said(Option<String>),
    /// With the reply in the session file at this step or after it. `skip` counts the ends since
    /// then: the calls of the model after those were not reported.
    Step {
        from: i64,
        skip: usize,
    },
    Interrupted,
}

/// What a notice has to wait for.
#[derive(Clone, Debug)]
pub(crate) enum Wait {
    /// The words of this end.
    Reply(End),
    /// A hook for an end that only the session file has told.
    Hook(u64),
}

/// An end that only the session file has told.
struct Found {
    id: u64,
    end: End,
    /// The next turn has begun, so no hook comes for it.
    is_over: bool,
}

/// At one step the call of the model begins before it replies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Row {
    Start,
    Reply,
}

#[derive(Default)]
struct Turn {
    /// Something has happened since the daemon started.
    is_known: bool,
    /// The last one.
    end: Option<End>,
    /// The ends that hooks have told and the session file has still to repeat.
    echoes: VecDeque<End>,
    /// The file has still to repeat the last of them, and nothing has happened since.
    is_awaited: bool,
    found: VecDeque<Found>,
    ids: u64,
    /// This end was told without its hook, and nothing has happened since.
    unhooked: Option<End>,
    /// Where the last call of the model began, and how many turns have ended since.
    call: Option<(i64, usize)>,
    rows: BTreeMap<(i64, Row), String>,
    /// The last step that was read from the file. Hooks tell of calls that it does not have yet.
    read: i64,
    /// Its end was told, and no prompt has come since.
    is_over: bool,
    /// How often a prompt came after an end.
    next: usize,
    /// How many ends hooks have told of. Not each turn begins with a prompt.
    ended: usize,
}

impl Turn {
    /// A turn begins, so the one before is over.
    fn begin(&mut self) {
        self.goes_on();
        self.found.iter_mut().for_each(|f| f.is_over = true);
    }

    fn goes_on(&mut self) {
        self.is_known = true;
        self.is_awaited = false;
        self.unhooked = None;
    }

    /// Whether the model was called again after this step, which is read late. Its prompt also comes
    /// before a call. After a rewind the last call is at an earlier step again.
    fn has_gone_on(&self, step: Option<i64>) -> bool {
        matches!((step, self.call), (Some(step), Some((from, _))) if step < from)
    }

    fn call(&mut self, step: i64) {
        // The conversation can have gone back to an earlier step.
        self.rows.retain(|(at, _), _| *at < step);
        self.echoes
            .retain(|e| !matches!(e, End::Step { from, .. } if *from >= step));
        self.read = self.read.min(step - 1);
        self.row(step, Row::Start, "");
        self.call = Some((step, 0));
    }

    /// False if it is known.
    fn row(&mut self, step: i64, row: Row, text: &str) -> bool {
        let is_new = self.rows.insert((step, row), head(text)).is_none();
        if self.rows.len() > ROWS {
            self.rows.pop_first();
        }
        is_new
    }

    /// The step and the text of a reply. The inner one is None if there is no reply, the outer one
    /// if the file does not tell yet.
    fn reply(&self, from: i64, skip: usize) -> Option<Option<(i64, &str)>> {
        let mut rows = self.rows.range((from, Row::Reply)..).peekable();
        let mut reply = None;
        for turn in 0..=skip {
            if turn > 0 {
                while rows.next_if(|((_, row), _)| *row == Row::Start).is_some() {}
            }
            // Without a reply the next turn follows. The reply can still come if only a hook has
            // told of that.
            rows.peek().filter(|((at, _), _)| *at <= self.read)?;
            reply = rows
                .next_if(|((_, row), _)| *row == Row::Reply)
                .map(|((step, _), text)| (*step, text.as_str()));
        }
        Some(reply)
    }

    /// None if they are not known yet.
    fn words(&self, end: &End) -> Option<String> {
        let words = match end {
            End::Interrupted => words::INTERRUPTED.get(),
            _ => self.said(end)?.unwrap_or(words::DONE.get()),
        };
        Some(words.to_owned())
    }

    /// What the agent said. The inner one is None if that was nothing, the outer one
    /// if it is not known yet.
    fn said<'a>(&'a self, end: &'a End) -> Option<Option<&'a str>> {
        let said = match end {
            End::Said(text) => text.as_deref(),
            End::Step { from, skip } => self.reply(*from, *skip)?.map(|(_, text)| text),
            End::Interrupted => None,
        };
        Some(said.filter(|w| !w.is_empty()))
    }

    fn is_same(&self, a: &End, b: &End) -> bool {
        let line = |end| Some(self.said(end)?.map(|said| clip_line(said, 160)));
        a == b
            || !matches!((a, b), (End::Interrupted, _) | (_, End::Interrupted))
                && line(a).is_some_and(|a| line(b) == Some(a))
    }

    /// Whether the file only repeats what a hook has told.
    fn repeats(&mut self, step: Option<i64>, end: &End) -> bool {
        let echo = self.echoes.iter().position(|told| match (told, step) {
            (End::Step { from, skip }, Some(step)) => {
                matches!(self.reply(*from, *skip), Some(Some((at, _))) if at == step)
            }
            (End::Step { .. }, None) => false,
            _ => self.is_same(told, end),
        });
        if let Some(at) = echo {
            // The file keeps the order, so what comes before it was never written.
            self.echoes.drain(..=at);
            self.is_awaited &= !self.echoes.is_empty();
            return true;
        }
        if self.is_awaited && self.end == Some(End::Said(None)) {
            self.end = Some(end.clone());
        }
        self.is_awaited
    }

    /// No hook comes for this end, or it comes later.
    fn told_without_hook(&mut self, end: End) {
        if self.words(&end).is_none() {
            self.echoes.push_back(end.clone());
        }
        self.unhooked = Some(end);
        self.is_over = true;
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
        let result = f(turn);
        self.changes.send_replace(());
        result
    }

    pub(super) fn retain(&self, sessions: &[SessionRecord]) {
        let mut turns = self.turns.lock().unwrap();
        turns.retain(|id, _| sessions.iter().any(|r| r.session.id == *id));
    }

    /// Whether this hook reports an end that the user has still to be told of.
    pub(super) fn hook(&self, record: &SessionRecord, event: &NormalizedHookEvent) -> bool {
        self.with(record, |turn| {
            let is_error = event.event_type == Event::Error;
            let end = match event.event_type {
                Event::UserPrompt => {
                    // Or the end is known, and still waits for its hook.
                    let is_next = turn.is_over || turn.found.iter().any(|f| !f.is_over);
                    turn.is_over = false;
                    turn.next += usize::from(is_next);
                    turn.begin();
                    match event.first_step {
                        Some(step) => turn.call(step),
                        // The place of an earlier call says nothing about this one.
                        None => turn.call = None,
                    }
                    return false;
                }
                Event::ToolUse | Event::Question | Event::Permission => {
                    turn.goes_on();
                    if event.event_type != Event::ToolUse {
                        // It asks the user, so the text before was not the last one. A tool can
                        // also be that of a subagent.
                        turn.found.retain(|f| f.is_over);
                    }
                    return false;
                }
                // Its row in the file has other words.
                Event::Error => End::Said(Some(record.session.preview.clone())),
                Event::TurnDone if is_interruption(&event.summary) => End::Interrupted,
                Event::TurnDone if !event.summary.is_empty() => {
                    End::Said(Some(head(&event.summary)))
                }
                Event::TurnDone => match turn.call {
                    Some((from, skip)) => End::Step { from, skip },
                    None => End::Said(None),
                },
                _ => return false,
            };
            turn.is_known = true;
            turn.end = Some(end.clone());
            let (over, found) = turn.found.drain(..).partition(|f| f.is_over);
            turn.found = over;
            // Its background tasks go on, and the end is told later.
            let is_immediate = is_error || end == End::Interrupted;
            if record.deferred_done_at.is_some() || event.fully_idle == Some(false) && !is_immediate
            {
                return false;
            }
            turn.is_over = true;
            if let Some((_, ends)) = &mut turn.call {
                *ends += 1;
            }
            let unhooked = turn.unhooked.take();
            if unhooked.is_some_and(|told| turn.is_same(&told, &end)) {
                return false;
            }
            let is_step = matches!(end, End::Step { .. });
            let is_read = match &end {
                End::Step { .. } => turn.words(&end).is_some(),
                End::Said(None) => !found.is_empty(),
                _ => found.iter().any(|f: &Found| turn.is_same(&f.end, &end)),
            };
            turn.is_awaited = !is_read && !is_step;
            if !is_read && end != End::Said(None) {
                turn.echoes.push_back(end);
                if turn.echoes.len() > ENDS {
                    turn.echoes.pop_front();
                }
            }
            turn.ended += 1;
            true
        })
    }

    /// Notes an entry of the session file. Returns the end that it tells, if no hook has told that,
    /// and whether the daemon has seen anything of this session before.
    pub(super) fn entry(&self, record: &SessionRecord, entry: &ChatEntry) -> Option<(u64, bool)> {
        self.with(record, |turn| {
            let step = step(entry);
            turn.read = turn.read.max(step.unwrap_or_default());
            let is_old = turn.has_gone_on(step);
            let end = match entry.role.as_str() {
                "background" => {
                    turn.begin();
                    return None;
                }
                "user" if starts_turn(entry) => {
                    // The hook of the call has told that already, and the end may be known.
                    if !is_old {
                        turn.begin();
                    }
                    if let Some(step) = step {
                        turn.row(step, Row::Start, "");
                    }
                    return None;
                }
                "assistant" if entry.is_final == Some(true) => {
                    let text = Some(head(&entry.text)).filter(|t| !t.is_empty());
                    End::Said(text)
                }
                axon_providers::INTERRUPT => End::Interrupted,
                "assistant" | "tool" | "thinking" | "question" => {
                    // So the text before was not the last one.
                    turn.found.retain(|f| f.is_over);
                    turn.unhooked = None;
                    return None;
                }
                _ => return None,
            };
            turn.found.retain(|f| f.is_over);
            let is_new = match (&end, step) {
                (End::Said(text), Some(step)) => {
                    turn.row(step, Row::Reply, text.as_deref().unwrap_or_default())
                }
                _ => true,
            };
            if !is_new || turn.repeats(step, &end) || is_old {
                return None;
            }
            turn.end = Some(end.clone());
            turn.unhooked = None;
            turn.ids += 1;
            turn.found.push_back(Found {
                id: turn.ids,
                end,
                is_over: false,
            });
            if turn.found.len() > ENDS {
                turn.found.pop_front();
            }
            Some((turn.ids, turn.is_known))
        })
    }

    /// See `Turn::has_gone_on`.
    pub(super) fn has_gone_on(&self, record: &SessionRecord, entry: &ChatEntry) -> bool {
        self.with(record, |turn| turn.has_gone_on(step(entry)))
    }

    /// An end that was put off is told now.
    pub(crate) fn told_late(&self, record: &SessionRecord) {
        self.with(record, |turn| {
            turn.found.retain(|f| f.is_over);
            match turn.end.clone() {
                Some(end) => turn.told_without_hook(end),
                None => turn.is_over = true,
            }
        });
    }

    /// How many turns have begun after another, and how many have ended. Only hooks count, so that
    /// a prompt that is read late from the session file does not.
    pub(crate) fn number(&self, session: &str, run: &str) -> (usize, usize) {
        let turns = self.turns.lock().unwrap();
        let turn = turns.get(session).filter(|(known, _)| known == run);
        turn.map_or((0, 0), |(_, turn)| (turn.next, turn.ended))
    }

    /// How the last turn has ended.
    pub(crate) fn last(&self, record: &SessionRecord) -> End {
        self.with(record, |turn| turn.end.clone())
            .unwrap_or(End::Said(None))
    }

    /// The words for that. None if the daemon knows of no end.
    pub(super) fn preview(&self, record: &SessionRecord) -> Option<String> {
        self.with(record, |turn| {
            let end = turn.end.as_ref()?;
            Some(turn.words(end).unwrap_or(words::DONE.into()))
        })
    }

    /// The words of a notice, once it can be told. None if it has become needless.
    pub(crate) async fn wait_for(&self, session: &str, run: &str, wait: &Wait) -> Option<String> {
        let mut changes = self.changes.subscribe();
        loop {
            if let Some(words) = self.look(session, run, wait, false) {
                return words;
            }
            changes.changed().await.ok()?;
        }
    }

    /// The same, when it must not wait any longer.
    pub(crate) fn give_up(&self, session: &str, run: &str, wait: &Wait) -> Option<String> {
        self.look(session, run, wait, true).flatten()
    }

    fn look(&self, session: &str, run: &str, wait: &Wait, is_late: bool) -> Option<Option<String>> {
        let mut turns = self.turns.lock().unwrap();
        let turn = turns.get_mut(session).filter(|(known, _)| known == run);
        let Some((_, turn)) = turn else {
            return Some(None);
        };
        match wait {
            Wait::Reply(end) => match turn.words(end) {
                None if is_late => Some(Some(words::DONE.into())),
                None => None,
                words => Some(words),
            },
            Wait::Hook(id) => {
                let Some(at) = turn.found.iter().position(|f| f.id == *id) else {
                    return Some(None);
                };
                if !turn.found[at].is_over && !is_late {
                    return None;
                }
                let found = turn.found.remove(at)?;
                let words = turn.words(&found.end);
                if !found.is_over {
                    turn.told_without_hook(found.end);
                }
                Some(words)
            }
        }
    }
}

pub(super) fn is_interruption(summary: &str) -> bool {
    ["interrupted", "USER_CANCELED", "USER_CANCELLED"]
        .iter()
        .any(|s| summary.eq_ignore_ascii_case(s))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::language::{Language, with};

    /// A reply can be the very word that stands for none, in either language.
    #[test]
    fn a_reply_of_one_word_is_not_an_end_without_words() {
        let turn = Turn::default();
        let said = |text: &str| End::Said(Some(text.into()));
        for (language, word) in [(Language::En, "Done"), (Language::Zh, "已完成")] {
            with(language, || {
                assert_eq!(turn.words(&said(word)).unwrap(), word);
                assert_eq!(turn.words(&End::Said(None)).unwrap(), word);
                assert!(!turn.is_same(&said(word), &End::Said(None)), "{word}");
                assert!(turn.is_same(&said(word), &said(&format!(" {word}\n"))));
            });
        }
    }
}
