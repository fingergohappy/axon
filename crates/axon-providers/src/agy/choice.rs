//! Which model the user has chosen in a running agy.
//!
//! Agy writes the choice to the log of its process: at its start, and at once
//! after `/model` and `/effort`. Its hooks, the session file and its database
//! only name the model that gave an answer. That is known only after the next
//! message, and an Orchestrator lets two models answer by turns: the planner,
//! which agy shows as the model, and the executor. The log does not tell the
//! planner, so that one is read from the session file.
use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, MutexGuard},
};

use chrono::{DateTime, Datelike, Days, Local, NaiveDateTime, TimeDelta, Utc};
use regex::Regex;
use serde::Deserialize;

use super::{history, models::Shown};
use crate::{EnvMap, StreamCursor, env::open_files_now, transcript_io::read_batch_until_indexed};

/// By the PID of the agy, with the time when it was started if that is known.
#[derive(Default)]
pub(super) struct Choices(Mutex<HashMap<u32, Entry>>);

type Entry = (Option<u64>, Arc<Mutex<Choice>>);

/// Those that have ended are forgotten when there are so many.
const LIMIT: usize = 64;

#[derive(Default)]
pub(super) struct Choice {
    log: Follow<Log>,
    /// Whether that log is certainly its own.
    is_sure: bool,
    session: Follow<Answers>,
    /// What its status line last said, which a menu can hide.
    pub(super) shown: Option<Shown>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl Choices {
    /// Reads files, so it may take long. Others can go on meanwhile.
    pub(super) fn with<T>(&self, pid: u32, f: impl FnOnce(&mut Choice) -> T) -> T {
        let choice = self.of(pid, axon_mux::proc::read_start_time(pid));
        f(&mut lock(&choice))
    }

    fn of(&self, pid: u32, start: Option<u64>) -> Arc<Mutex<Choice>> {
        if pid <= 1 {
            // It is not known, so nothing can be kept for it.
            return Default::default();
        }
        let mut all = lock(&self.0);
        if all.len() >= LIMIT && !all.contains_key(&pid) {
            all.retain(|pid, (start, _)| {
                start.is_some_and(|start| axon_mux::proc::is_running(*pid, start))
            });
        }
        let (known, choice) = all.entry(pid).or_default();
        if start.is_some() && *known != start {
            if known.is_some() {
                *choice = Default::default();
            }
            *known = start;
        }
        choice.clone()
    }
}

/// How long after its start an agy may begin its log. It takes about a second.
const LATEST: TimeDelta = TimeDelta::seconds(30);

/// When this log was begun, by the local time in its name.
fn begun(file: &Path) -> Option<NaiveDateTime> {
    if !file.parent()?.ends_with("antigravity-cli/log") {
        return None;
    }
    let name = file.file_name()?.to_str()?;
    NaiveDateTime::parse_from_str(name, "cli-%Y%m%d_%H%M%S.log").ok()
}

/// The log of the agy that was started at this local time. It also has the
/// newest log of all open, which is of an agy that was started later.
fn own_log(files: Vec<PathBuf>, start: NaiveDateTime) -> Option<PathBuf> {
    // The name has no fractions of a second, and the start may be a bit off.
    let times = start - TimeDelta::seconds(3)..=start + LATEST;
    let logs = files.into_iter().filter_map(|f| Some((begun(&f)?, f)));
    let own = logs.filter(|(time, _)| times.contains(time)).min();
    own.map(|(_, file)| file)
}

impl Choice {
    /// Its own log, and whether no other one can still turn out to be it.
    fn find_log(pid: u32, env: &EnvMap) -> Option<(PathBuf, bool)> {
        let start = DateTime::<Local>::from(axon_mux::proc::started_at(pid)?);
        let is_sure = Local::now() > start + LATEST;
        let log = own_log(open_files_now(pid, env)?, start.naive_local())?;
        Some((log, is_sure))
    }

    /// Reads what is new in the log of this agy. An error does not mean that
    /// nothing is chosen.
    pub(super) fn read_log(&mut self, pid: u32, env: &EnvMap) -> io::Result<()> {
        let is_there = self.log.path.is_file();
        if !(is_there && self.is_sure) {
            match Self::find_log(pid, env) {
                Some((path, is_sure)) => {
                    if path != self.log.path {
                        // What the other one said was not about this agy.
                        self.log = Follow {
                            path,
                            ..Default::default()
                        };
                    }
                    self.is_sure = is_sure;
                }
                None if is_there => {}
                None => return Err(io::ErrorKind::NotFound.into()),
            }
        }
        self.log.read()?;
        match self.log.state.is_torn {
            true if self.log.state.chosen.is_none() => Err(io::ErrorKind::InvalidData.into()),
            _ => Ok(()),
        }
    }

    /// The chosen model as agy calls it.
    pub(super) fn model(&self) -> Option<String> {
        Some(self.log.state.chosen.as_ref()?.0.clone())
    }

    /// The id of the model that plans in the Orchestrator that is chosen now.
    /// None before its first answer: the last one may be of another choice.
    pub(super) fn planner(&mut self, session: &str) -> io::Result<Option<String>> {
        let Some((_, since)) = self.log.state.chosen else {
            return Ok(None);
        };
        // The planner is the same in another conversation of this agy.
        self.session.go_to(Path::new(session));
        let read = match self.session.read() {
            // It comes with the first message.
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            read => read,
        };
        let planner = self.session.state.planner.as_ref();
        match planner.filter(|(at, _)| *at >= since) {
            Some((_, model)) => Ok(Some(model.clone())),
            None => read.map(|()| None),
        }
    }
}

/// A file that is only read where it is new.
#[derive(Default)]
struct Follow<T> {
    path: PathBuf,
    cursor: Option<StreamCursor>,
    /// How the file was when all of it had been read.
    seen: Option<[i64; 5]>,
    state: T,
}

trait Lines: Default {
    fn line(&mut self, line: &str);
    /// Everything is read again. What was found stays until there is newer.
    fn restart(&mut self) {}
    /// Whether this line is still being written.
    fn is_pending(_line: &str, _has_later: bool) -> bool {
        false
    }
}

impl<T: Lines> Follow<T> {
    fn go_to(&mut self, path: &Path) {
        if self.path != path {
            self.path = path.into();
            self.cursor = None;
            self.seen = None;
            self.state.restart();
        }
    }

    fn read(&mut self) -> io::Result<()> {
        let meta = fs::metadata(&self.path)?;
        let seen = [
            meta.len() as i64,
            meta.mtime(),
            meta.mtime_nsec(),
            meta.dev() as i64,
            meta.ino() as i64,
        ];
        if self.seen == Some(seen) {
            return Ok(());
        }
        // A large file comes in several parts.
        loop {
            let mut from = self.cursor.as_ref().map_or(0, |c| c.offset);
            let batch = read_batch_until_indexed(&self.path, self.cursor.as_ref(), T::is_pending)?;
            if batch.file_len == 0 {
                // It is about to be written anew.
                break;
            }
            let first = batch.lines.first().map_or(batch.next.offset, |l| l.offset);
            if first < from {
                self.state.restart();
                from = 0;
            }
            for line in &batch.lines {
                self.state.line(&line.text);
            }
            let end = batch.next.offset;
            self.cursor = Some(batch.next);
            if end <= from || end >= batch.file_len {
                break;
            }
        }
        self.seen = Some(seen);
        Ok(())
    }
}

#[derive(Default)]
struct Log {
    /// The model, and when agy last said so. It says so with every choice,
    /// also if only the planner of an Orchestrator is another one now.
    chosen: Option<(String, DateTime<Utc>)>,
    /// Several threads write at once, and some lines get mixed up. Whether one
    /// about a choice did.
    is_torn: bool,
}

impl Lines for Log {
    fn line(&mut self, line: &str) {
        static CHOICE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r#"^I(\d{4} \d\d:\d\d:\d\d)\S* +\d+ model_config_manager\.go:\d+\] Propagating selected model override to backend: label="([^"\\]+)"\s*$"#).unwrap()
        });
        if !line.contains("Propagating selected model override") {
            return;
        }
        let choice = CHOICE
            .captures(line)
            .and_then(|found| Some((found[2].trim().to_owned(), log_time(&found[1])?)));
        match choice {
            Some(choice) => self.chosen = Some(choice),
            None => self.is_torn = true,
        }
    }
}

/// The log has local times without the year.
fn log_time(text: &str) -> Option<DateTime<Utc>> {
    let now = Local::now();
    [now.year(), now.year() - 1].into_iter().find_map(|year| {
        let time = format!("{year}{text}");
        let time = NaiveDateTime::parse_from_str(&time, "%Y%m%d %H:%M:%S").ok()?;
        let time = time.and_local_timezone(Local).earliest()?;
        (time <= now + Days::new(1)).then(|| time.to_utc())
    })
}

/// Who answers in the session file. With an Orchestrator each turn begins with
/// the planner. It hands over with `exit_plan_mode`, and the executor hands
/// back with `enter_plan_mode`.
struct Answers {
    planner: Option<(DateTime<Utc>, String)>,
    is_over: bool,
    planner_is_next: bool,
}

impl Default for Answers {
    fn default() -> Self {
        Self {
            planner: None,
            is_over: true,
            planner_is_next: false,
        }
    }
}

#[derive(Deserialize)]
struct Step {
    r#type: String,
    #[serde(default)]
    status: String,
    created_at: Option<DateTime<Utc>>,
    model: Option<String>,
    #[serde(default)]
    tool_calls: Vec<Call>,
}

#[derive(Deserialize)]
struct Call {
    #[serde(default)]
    name: String,
}

impl Lines for Answers {
    fn line(&mut self, line: &str) {
        let Ok(step) = serde_json::from_str::<Step>(line) else {
            return;
        };
        match (step.r#type.as_str(), step.created_at, step.model) {
            // During a turn it may be the executor that reads it.
            ("USER_INPUT", ..) => self.planner_is_next |= self.is_over,
            ("PLANNER_RESPONSE", Some(at), Some(model)) => {
                if step.tool_calls.iter().any(|c| c.name == "enter_plan_mode") {
                    self.planner_is_next = true;
                } else if std::mem::take(&mut self.planner_is_next)
                    && self.planner.as_ref().is_none_or(|(last, _)| at >= *last)
                {
                    self.planner = Some((at, model));
                }
                self.is_over = step.tool_calls.is_empty();
            }
            _ => {}
        }
        // The user has stopped the turn.
        self.is_over |= matches!(step.status.as_str(), "CANCELED" | "CANCELLED");
    }

    fn restart(&mut self) {
        *self = Self {
            planner: self.planner.take(),
            ..Default::default()
        };
    }

    fn is_pending(line: &str, has_later: bool) -> bool {
        history::pending(line, has_later)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn its_own_log_is_the_one_from_its_start() {
        let start = "2026-12-29T22:22:09.7".parse().unwrap();
        let own = |names: &[&str]| {
            let dir = Path::new("/x/.gemini/antigravity-cli/log");
            let files = names.iter().map(|name| dir.join(name)).collect();
            let log = own_log(files, start)?;
            Some(log.file_name()?.to_str()?.to_owned())
        };
        let (mine, later) = ("cli-20261229_222210.log", "cli-20261230_004629.log");
        assert_eq!(own(&[later, mine, later]).as_deref(), Some(mine));
        // Another one was started at nearly the same time.
        let next = "cli-20261229_222211.log";
        assert_eq!(own(&[next, mine]).as_deref(), Some(mine));
        // The time in the name is without the fraction.
        let same = "cli-20261229_222209.log";
        assert_eq!(own(&[later, same]).as_deref(), Some(same));
        for others in [&[later][..], &["cli-20261229_212210.log", "cli-x.log"], &[]] {
            assert_eq!(own(others), None, "{others:?}");
        }
    }

    #[test]
    fn only_another_process_makes_forget() {
        let choices = Choices::default();
        let first = choices.of(42, Some(7));
        assert!(Arc::ptr_eq(&first, &choices.of(42, Some(7))));
        // Its start could not be read this time.
        assert!(Arc::ptr_eq(&first, &choices.of(42, None)));
        assert!(!Arc::ptr_eq(&first, &choices.of(42, Some(8))));
        let new = choices.of(43, None);
        assert!(Arc::ptr_eq(&new, &choices.of(43, Some(9))));
    }

    #[test]
    fn many_ended_ones_do_not_push_out_one_that_runs() {
        let choices = Choices::default();
        let own = std::process::id();
        let start = axon_mux::proc::read_start_time(own);
        let running = choices.of(own, start);
        for pid in 0..200 {
            choices.of(i32::MAX as u32 - pid, Some(1));
            assert!(lock(&choices.0).len() <= LIMIT);
        }
        assert!(Arc::ptr_eq(&running, &choices.of(own, start)));
    }
}
