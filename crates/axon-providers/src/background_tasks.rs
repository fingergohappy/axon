//! Session-local task state. Transcript IDs are authoritative, while the
//! footer supplies temporary placeholders and evidence of missed completions.
use crate::{
    BackgroundTaskEvent as Event, BackgroundTaskItem as Item,
    BackgroundTaskKind::{self as Kind, Shell, Subagent},
    BackgroundTaskStatus::{self as Status, Done, Error, Running},
    clip_line,
    usage::{ScreenBackgroundShell, ScreenBackgroundSnapshot},
};
use axon_proto::words::{self, Word};
use chrono::{DateTime, SecondsFormat, Utc};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet, VecDeque},
};

pub const MAX_FINISHED_BACKGROUND_TASKS: usize = 8;
const RETAIN_FINISHED: usize = 32;
const MAX_PENDING: usize = 64;
const GRACE_SECONDS: i64 = 15;
const ZERO_FRAMES: u8 = 2;
/// How long the agent may take to go on after a subagent has ended.
const WAKES_SECONDS: i64 = 5;
/// After this time without a report a subagent is given up. It can wait for a long command.
const LOST_SECONDS: i64 = 2 * 60 * 60;
/// The same if it has not reported at all since the daemon was started.
const UNHEARD_SECONDS: i64 = 10 * 60;
type Time = DateTime<Utc>;

fn string(s: &str) -> Option<String> {
    (!s.trim().is_empty()).then(|| s.trim().to_owned())
}

fn stamp(ts: &str, now: Time) -> String {
    string(ts).unwrap_or_else(|| now.to_rfc3339_opts(SecondsFormat::Secs, true))
}

fn parse(ts: &Option<String>) -> Option<Time> {
    ts.as_deref()?.parse().ok()
}

fn title(kind: Kind) -> Word {
    if kind == Shell {
        words::BACKGROUND_SHELL
    } else {
        words::SUBAGENT
    }
}

fn matches_hint(hint: &str, title: &str, subtitle: &str) -> bool {
    let hint = hint.trim().to_lowercase();
    !hint.is_empty()
        && [title, subtitle].iter().any(|s| {
            let s = s.trim().to_lowercase();
            !s.is_empty() && (s.contains(&hint) || hint.contains(&s))
        })
}

struct State {
    item: Item,
    order: u64,
    seen: Time,
    zero_frames: u8,
    placeholder: bool,
    report: Option<Report>,
}

/// What a subagent has told last by its own hooks. The log of the agent is read late, and a message
/// of a subagent need not be its last word, so nothing else changes the state of such a one.
#[derive(Clone, Copy)]
enum Report {
    Works,
    Ended(Status),
}

impl State {
    fn live(&self) -> bool {
        !self.placeholder && self.item.status == Running
    }
    fn finish(&mut self, ts: &str, detail: Option<String>) {
        self.item.status = Done;
        self.item.finished_at = Some(ts.into());
        if detail.is_some() {
            self.item.detail = detail;
        }
        self.zero_frames = 0;
    }
}

#[derive(Default)]
pub struct BackgroundTaskTracker {
    states: HashMap<String, State>,
    aliases: HashMap<String, String>,
    pending: VecDeque<Event>,
    sequence: u64,
    /// The last task that was known when agy was asked for a list.
    listed: u64,
    keeps_all: bool,
}

impl BackgroundTaskTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn insert(&mut self, item: Item, now: Time, placeholder: bool) {
        self.sequence += 1;
        if !placeholder && item.status == Running {
            self.pop_placeholder(item.kind);
        }
        self.states.insert(
            item.id.clone(),
            State {
                item,
                order: self.sequence,
                seen: now,
                zero_frames: 0,
                placeholder,
                report: None,
            },
        );
    }

    fn pop_placeholder(&mut self, kind: Kind) {
        let id = self
            .states
            .values()
            .filter(|s| s.placeholder && s.item.kind == kind)
            .max_by_key(|s| s.order)
            .map(|s| s.item.id.clone());
        if let Some(id) = id {
            self.states.remove(&id);
        }
    }

    pub fn seed(&mut self, items: &[Item], now: Time) -> bool {
        let before = self.items();
        for item in items.iter().rev() {
            let id = item.id.trim();
            if id.is_empty() || self.states.contains_key(id) || self.aliases.contains_key(id) {
                continue;
            }
            let placeholder = id.starts_with("tui-shell-") || id.starts_with("tui-subagent-");
            let mut item = item.clone();
            item.id = id.into();
            self.insert(item, now, placeholder);
        }
        self.prune();
        before != self.items()
    }

    /// Corrects the shells that seem to run by all that the log tells. Never
    /// starts one again, and leaves alone what the log does not mention.
    pub fn correct(&mut self, log: &[Event], now: Time) {
        let runs = |id: &str| {
            let state = self.states.get(id.trim());
            state.is_some_and(|s| s.live() && s.item.kind == Shell)
        };
        let mut told = Self {
            keeps_all: true,
            ..Default::default()
        };
        let mut named = HashSet::new();
        for event in log.iter().filter(|e| e.kind == Some(Shell)) {
            if event.id.is_empty() || runs(&event.id) {
                told.process(event, now);
                if event.action == "start" {
                    named.insert(event.id.trim());
                }
            }
        }
        for (id, state) in told.states {
            let Some(mine) = self.states.get_mut(&id) else {
                continue;
            };
            if named.contains(id.as_str()) {
                mine.item.title = state.item.title;
                mine.item.subtitle = state.item.subtitle;
            }
            if state.item.status != Running {
                mine.item.status = state.item.status;
                mine.item.finished_at = state.item.finished_at;
                mine.item.detail = state.item.detail;
            }
        }
    }

    /// A subagent reports that it works, or how it has `ended`. It counts as running for a moment
    /// after that, see `settle_subagents`.
    pub fn report_subagent(&mut self, id: &str, ended: Option<Status>, now: Time) {
        let is_known = self.states.contains_key(id);
        if !is_known {
            self.insert(running(id, Subagent, stamp("", now)), now, false);
        }
        self.sequence += 1;
        let order = self.sequence;
        let Some(state) = self.states.get_mut(id) else {
            return;
        };
        if state.item.kind != Subagent {
            return;
        }
        state.seen = now;
        state.report = Some(ended.map_or(Report::Works, Report::Ended));
        if ended.is_none() && !state.live() {
            state.order = order;
            state.item.status = Running;
            state.item.started_at = Some(stamp("", now));
            state.item.finished_at = None;
            state.item.detail = None;
        }
    }

    /// Ends the subagents that are over. `has_waited`: since when the agent has waited for them, if
    /// it does. Returns whether it waits for none any more, because of this.
    pub fn settle_subagents(&mut self, has_waited: Option<Time>, now: Time) -> bool {
        let is_over = |s: &State| {
            let passed = |since: Time| (now - since).num_seconds();
            match s.report {
                Some(Report::Ended(_)) => passed(s.seen) >= WAKES_SECONDS,
                Some(Report::Works) => passed(s.seen) >= LOST_SECONDS,
                None => match has_waited {
                    Some(since) => passed(since.max(s.seen)) >= UNHEARD_SECONDS,
                    None => passed(s.seen) >= LOST_SECONDS,
                },
            }
        };
        self.end_subagents(now, is_over) && has_waited.is_some() && !self.has_subagent()
    }

    /// Ends the subagents that have reported their end, without a delay. `all`: also the others,
    /// because the agent says that nothing goes on any more.
    pub fn end_reported(&mut self, all: bool, now: Time) {
        self.end_subagents(now, |s| all || matches!(s.report, Some(Report::Ended(_))));
    }

    fn has_subagent(&self) -> bool {
        let mut states = self.states.values();
        states.any(|s| s.live() && s.item.kind == Subagent)
    }

    fn end_subagents(&mut self, now: Time, is_over: impl Fn(&State) -> bool) -> bool {
        let mut any = false;
        for state in self.states.values_mut() {
            if state.live() && state.item.kind == Subagent && is_over(state) {
                state.finish(&stamp("", now), None);
                if let Some(Report::Ended(status)) = state.report {
                    state.item.status = status;
                }
                any = true;
            }
        }
        self.prune();
        any
    }

    pub fn apply(&mut self, event: &Event, now: Time) -> bool {
        let before = self.items();
        self.process(event, now);
        before != self.items()
    }

    fn process(&mut self, event: &Event, now: Time) {
        let alias = event.alias_id.trim();
        let id = event.id.trim();
        let kind = event.kind.unwrap_or(Shell);
        match event.action.as_str() {
            "pending_call" => {
                // Nothing could tell later which task this call has started.
                if alias.is_empty() {
                    return;
                }
                self.pending.retain(|p| p.alias_id != alias);
                if event.immediate {
                    self.start(alias, kind, event, None, now);
                }
                if self.pending.len() >= MAX_PENDING {
                    self.pending.pop_front();
                }
                self.pending.push_back(Event {
                    alias_id: alias.into(),
                    kind: Some(kind),
                    title: event.title.trim().into(),
                    subtitle: event.subtitle.trim().into(),
                    ts: event.ts.trim().into(),
                    ..Default::default()
                });
                return;
            }
            "start" => {
                let id = if id.is_empty() { alias } else { id };
                if id.is_empty() {
                    return;
                }
                // Some providers identify a launch only by the shape of its
                // JSON result. Require evidence of an earlier matching call.
                if event.only_known
                    && self.resolve(id).is_none()
                    && self.resolve(alias).is_none()
                    && (alias.is_empty() || !self.pending.iter().any(|p| p.alias_id == alias))
                {
                    return;
                }
                let pending = self.take_pending(alias);
                if !alias.is_empty() && alias != id {
                    self.promote(alias, id);
                }
                let kind = event
                    .kind
                    .or_else(|| pending.as_ref()?.kind)
                    .or_else(|| self.states.get(id).map(|s| s.item.kind))
                    .unwrap_or(Shell);
                self.start(id, kind, event, pending, now);
                return;
            }
            "tool_result" => {
                if alias.is_empty() {
                    return;
                }
                self.pending.retain(|p| p.alias_id != alias);
                // An async launch acknowledgement does not finish the task.
                if self.aliases.contains_key(alias)
                    || !self.states.get(alias).is_some_and(State::live)
                {
                    return;
                }
                self.complete(alias, event, now);
            }
            "finish" => {
                if !alias.is_empty() {
                    self.pending.retain(|p| p.alias_id != alias);
                }
                let known = self.resolve(id).or_else(|| self.resolve(alias));
                if known.is_none() && event.only_known {
                    return;
                }
                let key = match known {
                    Some(existing)
                        if !id.is_empty() && id != existing && !self.aliases.contains_key(id) =>
                    {
                        self.promote(&existing, id);
                        id.to_owned()
                    }
                    Some(existing) if event.is_guess && self.reports(&existing) => {
                        if let Some(state) = self.states.get_mut(&existing) {
                            state.item.detail = string(&event.detail);
                        }
                        return;
                    }
                    Some(existing) => existing,
                    None => {
                        let key = if id.is_empty() { alias } else { id };
                        if key.is_empty() {
                            return;
                        }
                        let mut item = running(key, kind, stamp(&event.ts, now));
                        item.status = Done;
                        item.subtitle = string(&event.subtitle);
                        item.title = string(&event.title).unwrap_or_else(|| title(kind).into());
                        self.insert(item, now, false);
                        key.to_owned()
                    }
                };
                self.complete(&key, event, now);
            }
            "kill_all_subagents" => {
                let ts = stamp(&event.ts, now);
                for state in self
                    .states
                    .values_mut()
                    .filter(|s| s.live() && s.item.kind == Subagent)
                {
                    state.finish(
                        &ts,
                        Some(string(&event.detail).unwrap_or_else(|| words::STOPPED.into())),
                    );
                }
            }
            "resume_subagent" => {
                if let Some(key) = self.resolve(id)
                    && let Some(state) = self.states.get_mut(&key)
                    && state.item.kind == Subagent
                    && !state.placeholder
                    && state.report.is_none()
                {
                    let was_running = state.live();
                    self.sequence += 1;
                    state.order = self.sequence;
                    state.seen = now;
                    state.zero_frames = 0;
                    state.item.status = Running;
                    state.item.finished_at = None;
                    state.item.started_at = Some(stamp(&event.ts, now));
                    state.item.detail = None;
                    if !was_running {
                        self.pop_placeholder(Subagent);
                    }
                }
            }
            "snapshot_subagents" => self.snapshot(event, now),
            "list_shells" => self.listed = self.sequence,
            "snapshot_shells" => {
                let ts = stamp(&event.ts, now);
                // A command of the same turn can go on in the background only
                // after the list was made.
                let listed = self.listed;
                for state in self.states.values_mut().filter(|s| {
                    s.live()
                        && s.item.kind == Shell
                        && s.order <= listed
                        && !event.snapshot.iter().any(|t| t.id == s.item.id)
                }) {
                    state.finish(&ts, None);
                }
            }
            _ => return,
        }
        self.prune();
    }

    fn reports(&self, id: &str) -> bool {
        self.states.get(id).is_some_and(|s| s.report.is_some())
    }

    fn resolve(&self, id: &str) -> Option<String> {
        if self.states.contains_key(id) {
            Some(id.into())
        } else {
            self.aliases.get(id).cloned()
        }
    }

    fn promote(&mut self, alias: &str, id: &str) {
        if let Some(mut state) = self.states.remove(alias) {
            state.item.id = id.into();
            self.states.entry(id.into()).or_insert(state);
        }
        for value in self.aliases.values_mut().filter(|s| s.as_str() == alias) {
            *value = id.into();
        }
        self.aliases.insert(alias.into(), id.into());
    }

    fn take_pending(&mut self, alias: &str) -> Option<Event> {
        let i = self.pending.iter().position(|p| p.alias_id == alias)?;
        self.pending.remove(i)
    }

    fn start(&mut self, id: &str, kind: Kind, event: &Event, pending: Option<Event>, now: Time) {
        let p = pending.unwrap_or_default();
        let mut label = string(&p.title)
            .or_else(|| string(&event.title))
            .or_else(|| string(&p.subtitle));
        let mut subtitle = string(&p.subtitle).or_else(|| string(&event.subtitle));
        let mut log = string(&event.log_path);
        let mut ts = string(&event.ts).or_else(|| string(&p.ts));
        if let Some(state) = self.states.get(id) {
            let old = &state.item;
            label = label.or_else(|| string(&old.title));
            subtitle = subtitle.or_else(|| old.subtitle.clone());
            log = log.or_else(|| old.log_path.clone());
            ts = old.started_at.clone().or(ts);
        }
        let mut item = running(id, kind, stamp(ts.as_deref().unwrap_or_default(), now));
        if let Some(label) = label {
            item.title = label;
        }
        item.subtitle = subtitle.filter(|s| *s != item.title);
        item.log_path = log;
        item.detail = string(&event.detail);
        if let Some(existing) = self.states.get_mut(id) {
            if existing.report.is_some() {
                item.status = existing.item.status;
                item.finished_at.clone_from(&existing.item.finished_at);
                item.detail.clone_from(&existing.item.detail);
            }
            existing.item = item;
            existing.zero_frames = 0;
            existing.placeholder = false;
        } else {
            self.insert(item, now, false);
        }
    }

    fn complete(&mut self, key: &str, event: &Event, now: Time) {
        let Some(state) = self.states.get_mut(key) else {
            return;
        };
        state.finish(&stamp(&event.ts, now), string(&event.detail));
        if event.status == Some(Error) {
            state.item.status = Error;
        }
        if state.item.log_path.is_none() {
            state.item.log_path = string(&event.log_path);
        }
        if state.item.title.is_empty() {
            state.item.title = event.title.trim().into();
        }
    }

    fn snapshot(&mut self, event: &Event, now: Time) {
        let ts = stamp(&event.ts, now);
        let mut ids = HashSet::new();
        for source in &event.snapshot {
            let id = source.id.trim();
            if id.is_empty() {
                continue;
            }
            ids.insert(id);
            let mut item = source.clone();
            item.id = id.into();
            item.kind = Subagent;
            if let Some(state) = self.states.get_mut(id) {
                let old = &state.item;
                if item.title.is_empty() {
                    item.title = old.title.clone();
                }
                item.subtitle = item.subtitle.or_else(|| old.subtitle.clone());
                item.started_at = item.started_at.or_else(|| old.started_at.clone());
                if state.report.is_some() {
                    item.status = old.status;
                    item.finished_at.clone_from(&old.finished_at);
                }
                item.log_path = old.log_path.clone().or(item.log_path);
                item.detail = item.detail.or_else(|| old.detail.clone());
                item.finished_at = item.finished_at.or_else(|| old.finished_at.clone());
            }
            if item.title.is_empty() {
                item.title = title(Subagent).into();
            }
            item.started_at.get_or_insert_with(|| ts.clone());
            if item.status == Running {
                item.finished_at = None;
            } else {
                item.finished_at.get_or_insert_with(|| ts.clone());
            }
            if let Some(state) = self.states.get_mut(id) {
                state.item = item;
                state.zero_frames = 0;
            } else {
                self.insert(item, now, false);
            }
        }
        for s in self
            .states
            .values_mut()
            .filter(|s| s.live() && s.item.kind == Subagent && !ids.contains(s.item.id.as_str()))
            .filter(|s| s.report.is_none())
        {
            s.finish(&ts, None);
        }
    }

    pub fn reconcile_screen(&mut self, snap: &ScreenBackgroundSnapshot, now: Time) -> bool {
        if !snap.has_screen
            || (!snap.has_prompt_chrome
                && !snap.explicit_zero
                && snap.shell_count == 0
                && snap.subagent_count == 0
                && snap.total_count == 0
                && snap.shell_lines.is_empty())
        {
            return false;
        }
        let before = self.items();
        let shells = snap.shell_count.max(snap.shell_lines.len()).min(4096);
        let agents = snap.subagent_count.min(4096);
        let total = snap.total_count.min(4096);
        if snap.has_prompt_chrome || snap.explicit_zero {
            if total > 0 {
                self.age_excess(None, total.max(shells + agents), snap.explicit_zero, now);
            } else {
                self.age_excess(Some(Shell), shells, snap.explicit_zero, now);
                self.age_excess(Some(Subagent), agents, snap.explicit_zero, now);
            }
        }
        let live: Vec<_> = self
            .states
            .values()
            .filter(|s| s.live() && s.item.kind == Shell)
            .collect();
        let active_agents = self
            .states
            .values()
            .filter(|s| s.live() && s.item.kind == Subagent)
            .count();
        let extra = total.saturating_sub(shells.max(live.len()) + agents.max(active_agents));
        let need = shells.saturating_sub(live.len()) + extra;
        let unmatched: Vec<_> = snap
            .shell_lines
            .iter()
            .filter(|line| {
                !live.iter().any(|s| {
                    matches_hint(
                        &line.command,
                        &s.item.title,
                        s.item.subtitle.as_deref().unwrap_or_default(),
                    )
                })
            })
            .collect();
        self.placeholders(Shell, need, &unmatched, shells == 0 && extra > 0, now);
        self.placeholders(
            Subagent,
            agents.saturating_sub(active_agents),
            &[],
            false,
            now,
        );
        self.prune();
        before != self.items()
    }

    fn age_excess(&mut self, kind: Option<Kind>, allowed: usize, explicit: bool, now: Time) {
        // A mixed footer can report zero shells and a positive agent count.
        // Only the zero side may bypass the grace window and streak.
        let explicit_zero = explicit && allowed == 0;
        let mut live: Vec<_> = self
            .states
            .values_mut()
            .filter(|s| s.live() && kind.is_none_or(|k| s.item.kind == k))
            .collect();
        live.sort_by_key(|s| Reverse(s.order));
        for (i, s) in live.into_iter().enumerate() {
            if i < allowed {
                s.zero_frames = 0;
                continue;
            }
            let start = parse(&s.item.started_at).unwrap_or(s.seen);
            if !explicit_zero && (now - start).num_seconds() < GRACE_SECONDS {
                continue;
            }
            s.zero_frames += 1;
            if explicit_zero || s.zero_frames >= ZERO_FRAMES {
                s.finish(
                    &stamp("", now),
                    s.item
                        .detail
                        .is_none()
                        .then(|| words::ENDED_IN_TERMINAL.into()),
                );
            }
        }
    }

    fn placeholders(
        &mut self,
        kind: Kind,
        want: usize,
        lines: &[&ScreenBackgroundShell],
        generic: bool,
        now: Time,
    ) {
        let prefix = if kind == Shell {
            "tui-shell-"
        } else {
            "tui-subagent-"
        };
        self.states.retain(|id, s| {
            !s.placeholder
                || s.item.kind != kind
                || id
                    .strip_prefix(prefix)
                    .and_then(|n| n.parse::<usize>().ok())
                    .is_some_and(|n| (1..=want).contains(&n))
        });
        for n in 1..=want {
            let id = format!("{prefix}{n}");
            let mut subtitle = words::FROM_STATUS_BAR.to_string();
            let label = if let Some(line) = lines.get(n - 1) {
                if !line.clock.is_empty() {
                    subtitle.push_str(&format!(" · {}", line.clock));
                }
                clip_line(&line.command, 80)
            } else if generic {
                words::BACKGROUND_TASK_RUNNING.into()
            } else if kind == Shell {
                words::BACKGROUND_SHELL_RUNNING.into()
            } else {
                words::SUBAGENT_RUNNING.into()
            };
            if let Some(state) = self.states.get_mut(&id) {
                if state.placeholder {
                    state.item.title = label;
                    state.item.subtitle = Some(subtitle);
                    state.item.status = Running;
                    state.item.finished_at = None;
                }
            } else {
                let mut item = running(&id, kind, stamp("", now));
                item.title = label;
                item.subtitle = Some(subtitle);
                self.insert(item, now, true);
            }
        }
    }

    fn sorted(&self, running: bool) -> Vec<&State> {
        let mut entries: Vec<_> = self
            .states
            .values()
            .filter(|s| (s.item.status == Running) == running)
            .collect();
        entries.sort_by_cached_key(|s| {
            Reverse((
                parse(&s.item.finished_at).or_else(|| parse(&s.item.started_at)),
                s.order,
            ))
        });
        entries
    }

    fn prune(&mut self) {
        if self.keeps_all || self.states.len() <= RETAIN_FINISHED {
            return;
        }
        let old: Vec<_> = self
            .sorted(false)
            .into_iter()
            .skip(RETAIN_FINISHED)
            .map(|s| s.item.id.clone())
            .collect();
        for id in old {
            self.states.remove(&id);
        }
        self.aliases.retain(|_, id| self.states.contains_key(id));
    }

    pub fn items(&self) -> Vec<Item> {
        self.sorted(true)
            .into_iter()
            .chain(
                self.sorted(false)
                    .into_iter()
                    .take(MAX_FINISHED_BACKGROUND_TASKS),
            )
            .map(|s| s.item.clone())
            .collect()
    }
}

fn running(id: &str, kind: Kind, ts: String) -> Item {
    Item {
        id: id.into(),
        kind,
        title: title(kind).into(),
        subtitle: None,
        status: Running,
        started_at: Some(ts),
        finished_at: None,
        log_path: None,
        detail: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    fn time(s: i64) -> Time {
        Time::UNIX_EPOCH + Duration::seconds(s)
    }
    fn event(action: &str, id: &str, alias: &str) -> Event {
        Event {
            action: action.into(),
            id: id.into(),
            alias_id: alias.into(),
            ..Default::default()
        }
    }
    fn screen(shell_count: usize, subagent_count: usize) -> ScreenBackgroundSnapshot {
        ScreenBackgroundSnapshot {
            has_screen: true,
            has_prompt_chrome: true,
            shell_count,
            subagent_count,
            ..Default::default()
        }
    }

    #[test]
    fn launch_confirmation_promotes_alias_and_tool_result_cannot_finish_it() {
        let mut t = BackgroundTaskTracker::new();
        let start = Event {
            only_known: true,
            log_path: "output".into(),
            ..event("start", "job", "alias")
        };
        assert!(!t.apply(&start, time(0)));
        let pending = Event {
            immediate: true,
            title: "compile".into(),
            subtitle: "cargo build".into(),
            ..event("pending_call", "", "alias")
        };
        assert!(t.apply(&pending, time(1)));
        assert!(t.apply(&start, time(2)));
        assert!(!t.apply(&event("tool_result", "", "alias"), time(3)));
        let items = t.items();
        assert_eq!(items.len(), 1);
        let job = &items[0];
        assert_eq!(job.id, "job");
        assert_eq!(job.status, Running);
        assert_eq!(job.title, "compile");
        assert_eq!(job.subtitle.as_deref(), Some("cargo build"));
        assert_eq!(job.log_path.as_deref(), Some("output"));
        assert_eq!(parse(&job.started_at), Some(time(1)));
        assert!(t.apply(
            &Event {
                status: Some(Error),
                ..event("finish", "", "alias")
            },
            time(4)
        ));
        assert_eq!(t.items()[0].status, Error);
        assert!(!t.seed(&items, time(5)));
        assert!(!t.apply(
            &Event {
                only_known: true,
                ..event("finish", "unknown", "")
            },
            time(6)
        ));
        assert!(t.apply(
            &Event {
                immediate: true,
                kind: Some(Subagent),
                ..event("pending_call", "", "sync")
            },
            time(7)
        ));
        assert!(t.apply(&event("tool_result", "", "sync"), time(8)));
        assert_eq!(t.items()[0].status, Done);
        assert_eq!(t.items()[0].kind, Subagent);
    }

    #[test]
    fn a_task_only_gets_the_title_of_its_own_call() {
        let mut t = BackgroundTaskTracker::new();
        for (title, alias) in [("first", "a"), ("second", "b"), ("nameless", "")] {
            let call = Event {
                title: title.into(),
                ..event("pending_call", "", alias)
            };
            assert!(!t.apply(&call, time(0)));
        }
        for (id, alias) in [("1", "unknown"), ("2", "b"), ("3", "")] {
            let start = Event {
                title: format!("command {id}"),
                ..event("start", id, alias)
            };
            t.apply(&start, time(id.parse().unwrap()));
        }
        let titles: Vec<_> = t.items().into_iter().map(|i| i.title).collect();
        assert_eq!(titles, ["command 3", "second", "command 1"]);
        for n in 0..100 {
            t.apply(&event("pending_call", "", &n.to_string()), time(n));
        }
        assert_eq!(t.pending.len(), MAX_PENDING);
    }

    #[test]
    fn a_list_of_shells_ends_those_that_it_does_not_name() {
        let mut t = BackgroundTaskTracker::new();
        for id in ["old", "kept"] {
            t.apply(&event("start", id, ""), time(0));
        }
        let agent = Event {
            kind: Some(Subagent),
            ..event("start", "agent", "")
        };
        t.apply(&agent, time(0));
        let list = Event {
            snapshot: vec![running("kept", Shell, String::new())],
            ..event("snapshot_shells", "", "")
        };
        // Nothing tells when it was asked for.
        assert!(!t.apply(&list, time(1)));
        t.apply(&event("list_shells", "", ""), time(1));
        assert!(t.apply(&list, time(1)));
        assert!(!t.apply(&list, time(2)));
        let ended: Vec<_> = (t.items().into_iter())
            .filter(|i| i.status == Done)
            .map(|i| i.id)
            .collect();
        assert_eq!(ended, ["old"]);
    }

    #[test]
    fn a_log_corrects_every_shell_that_seems_to_run_and_no_other() {
        let shell = |action: &str, id: &str| Event {
            kind: Some(Shell),
            title: format!("{action} {id}"),
            ..event(action, id, "")
        };
        let mut t = BackgroundTaskTracker::new();
        let mut log = vec![];
        for n in 0..50 {
            t.apply(&shell("start", &n.to_string()), time(n));
            log.push(shell("start", &n.to_string()));
            log.push(shell("finish", &n.to_string()));
        }
        for id in ["unknown to the log", "ended"] {
            t.apply(&shell("start", id), time(60));
        }
        t.apply(&shell("finish", "ended"), time(61));
        // The end of this one is not in the log, nor the start of the next.
        log.push(shell("start", "ended"));
        log.push(shell("start", "of another session"));
        log.extend([shell("list_shells", ""), shell("snapshot_shells", "")]);
        t.correct(&log, time(70));
        let items = t.items();
        let left: Vec<_> = items.iter().filter(|i| i.status == Running).collect();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].title, "start unknown to the log");
        assert_eq!(t.states["ended"].item.status, Done);
        assert!(!t.states.contains_key("of another session"));
    }

    #[test]
    fn snapshot_resume_and_stop_only_affect_real_subagents() {
        let mut t = BackgroundTaskTracker::new();
        t.apply(&event("start", "sh", ""), time(0));
        let mut snapshot = Event {
            snapshot: vec![
                running("a", Subagent, stamp("", time(1))),
                running("b", Subagent, stamp("", time(2))),
            ],
            ..event("snapshot_subagents", "", "")
        };
        assert!(t.apply(&snapshot, time(3)));
        snapshot.snapshot.remove(0);
        snapshot.snapshot[0].title = "review".into();
        assert!(t.apply(&snapshot, time(4)));
        assert_eq!(t.items()[0].title, "review");
        assert_eq!(t.items()[2].id, "a");
        assert_eq!(t.items()[2].status, Done);
        assert!(t.apply(&event("resume_subagent", "a", ""), time(5)));
        assert_eq!(t.items()[0].id, "a");
        assert!(t.items()[0].finished_at.is_none());
        assert!(!t.apply(&event("resume_subagent", "sh", ""), time(6)));
        t.reconcile_screen(&screen(1, 3), time(7));
        assert!(t.apply(&event("kill_all_subagents", "", ""), time(8)));
        assert_eq!(
            t.items()
                .iter()
                .filter(|i| i.status == Running)
                .map(|i| i.id.as_str())
                .collect::<Vec<_>>(),
            ["tui-subagent-1", "sh"]
        );
    }

    #[test]
    fn grace_streak_reset_then_oldest_first_and_explicit_zero() {
        let mut t = BackgroundTaskTracker::new();
        for i in 0..2 {
            t.apply(&event("start", &i.to_string(), ""), time(i));
        }
        let zero = screen(0, 0);
        assert!(!t.reconcile_screen(&zero, time(14)));
        assert!(!t.reconcile_screen(&zero, time(15)));
        assert!(!t.reconcile_screen(&screen(2, 0), time(16)));
        assert!(!t.reconcile_screen(&screen(1, 0), time(17)));
        assert!(t.reconcile_screen(&screen(1, 0), time(18)));
        assert_eq!(t.items()[0].id, "1");
        assert_eq!(t.items()[0].status, Running);
        assert_eq!(t.items()[1].status, Done);
        assert!(t.reconcile_screen(
            &ScreenBackgroundSnapshot {
                explicit_zero: true,
                ..zero
            },
            time(19)
        ));
        assert!(t.items().iter().all(|i| i.status == Done));
    }

    #[test]
    fn what_a_subagent_reports_counts_more_than_the_log() {
        let subagent = |action: &str| Event {
            kind: Some(Subagent),
            is_guess: action == "finish",
            detail: "from the log".into(),
            ..event(action, "a", "")
        };
        let mut t = BackgroundTaskTracker::new();
        let status = |t: &BackgroundTaskTracker| t.items()[0].status;
        t.apply(&subagent("start"), time(0));
        t.report_subagent("a", None, time(1));
        t.apply(&subagent("finish"), time(2));
        assert_eq!(status(&t), Running);
        t.report_subagent("a", Some(Error), time(3));
        assert!(!t.settle_subagents(Some(time(0)), time(7)));
        assert_eq!(status(&t), Running);
        assert!(t.settle_subagents(Some(time(0)), time(8)));
        assert!(!t.settle_subagents(Some(time(0)), time(9)));
        for action in ["start", "resume_subagent", "finish"] {
            t.apply(&subagent(action), time(9));
            assert_eq!(status(&t), Error, "{action}");
        }
        let list = Event {
            snapshot: vec![running("a", Subagent, String::new())],
            ..subagent("snapshot_subagents")
        };
        t.apply(&list, time(9));
        assert_eq!(status(&t), Error);
        // The agent has given it something else to do.
        t.report_subagent("a", None, time(10));
        assert_eq!(status(&t), Running);
        // It has stopped it, and says so.
        t.apply(&subagent("kill_all_subagents"), time(11));
        assert_eq!(status(&t), Done);
    }

    /// As after a restart of the daemon.
    #[test]
    fn a_subagent_that_never_reports_does_not_run_for_ever() {
        for (has_waited, limit) in [(Some(time(0)), UNHEARD_SECONDS), (None, LOST_SECONDS)] {
            let mut t = BackgroundTaskTracker::new();
            t.seed(&[running("a", Subagent, String::new())], time(5));
            t.settle_subagents(has_waited, time(limit + 4));
            assert_eq!(t.items()[0].status, Running);
            let is_due = t.settle_subagents(has_waited, time(limit + 5));
            assert_eq!(is_due, has_waited.is_some());
            assert_eq!(t.items()[0].status, Done);
        }
    }

    #[test]
    fn footer_placeholders_are_stable_and_only_fill_deficits() {
        let mut t = BackgroundTaskTracker::new();
        t.apply(
            &Event {
                title: "echo one".into(),
                ..event("start", "a", "")
            },
            time(0),
        );
        let snap = crate::usage::detect_screen_background_tasks(
            "❯ \n● [00:00:01] echo one running\n● [00:00:02] echo two running\n1 agent",
            "agy",
        );
        assert!(t.reconcile_screen(&snap, time(1)));
        assert!(!t.reconcile_screen(&snap, time(2)));
        let items = t.items();
        assert_eq!(items.len(), 3);
        assert_eq!(items[1].title, "echo two");
        assert!(items[1].subtitle.as_ref().unwrap().ends_with("00:00:02"));
        assert!(!t.reconcile_screen(
            &crate::usage::detect_screen_background_tasks("body only", "agy"),
            time(3)
        ));
        assert!(t.seed(&[running("b", Shell, stamp("", time(4)))], time(4)));
        assert!(!t.items().iter().any(|item| item.id == "tui-shell-1"));
        assert!(t.reconcile_screen(&screen(2, 0), time(5)));
        assert_eq!(t.items().len(), 2);
        assert!(t.reconcile_screen(
            &ScreenBackgroundSnapshot {
                total_count: 3,
                ..screen(0, 0)
            },
            time(6)
        ));
        assert_eq!(t.items()[0].title, "Background task running");
    }

    #[test]
    fn finished_retention_and_aliases_are_bounded() {
        let mut t = BackgroundTaskTracker::new();
        for i in 1..=50 {
            let id = i.to_string();
            t.apply(&event("start", &id, &format!("alias-{i}")), time(i));
            t.apply(&event("finish", &id, ""), time(i));
        }
        assert_eq!(t.states.len(), 32);
        assert_eq!(t.aliases.len(), 32);
        t.apply(&event("start", "live", ""), time(0));
        let items = t.items();
        assert_eq!(items.len(), 9);
        assert_eq!(items[0].id, "live");
        assert_eq!(items[1].id, "50");
        assert_eq!(items[8].id, "43");
    }

    #[test]
    fn mixed_explicit_zero_only_bypasses_grace_for_zero_count() {
        let mut t = BackgroundTaskTracker::new();
        t.apply(&event("start", "shell", ""), time(0));
        for id in ["one", "two"] {
            t.apply(
                &Event {
                    kind: Some(Subagent),
                    ..event("start", id, "")
                },
                time(0),
            );
        }
        let snap = crate::usage::detect_screen_background_tasks("❯\n0 shells · 1 agent", "claude");
        assert!(snap.explicit_zero);
        assert!(t.reconcile_screen(&snap, time(1)));
        let items = t.items();
        assert_eq!(
            items
                .iter()
                .filter(|i| i.kind == Subagent && i.status == Running)
                .count(),
            2
        );
        assert!(items.iter().any(|i| i.id == "shell" && i.status == Done));
        assert!(!t.reconcile_screen(&snap, time(14)));
        assert!(!t.reconcile_screen(&snap, time(15)));
        assert!(t.reconcile_screen(&snap, time(16)));
        assert_eq!(t.items()[0].id, "two");
        assert_eq!(t.items()[1].status, Done);
    }
}
