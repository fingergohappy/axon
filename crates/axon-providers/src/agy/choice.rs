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
    fs::{self, File},
    io::{self, BufRead, BufReader, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex, MutexGuard},
};

use chrono::{DateTime, Datelike, Days, Local, NaiveDateTime, Utc};
use regex::bytes::Regex;
use serde::Deserialize;

use super::models::Shown;
use crate::{EnvMap, env::open_files};

/// By the PID of the agy.
#[derive(Default)]
pub(super) struct Choices(Mutex<HashMap<u32, Choice>>);

/// Enough for all that run at once. Those that have ended are not kept forever.
const LIMIT: usize = 64;

#[derive(Default)]
pub(super) struct Choice {
    start: Option<u64>,
    log: Follow<Log>,
    session: Follow<Answers>,
    /// What its status line last said, which a menu can hide.
    pub(super) shown: Option<Shown>,
}

impl Choices {
    fn lock(&self) -> MutexGuard<'_, HashMap<u32, Choice>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Finds the log of this agy, unless it is known.
    pub(super) async fn find_log(&self, pid: u32, env: &EnvMap) {
        if pid <= 1 {
            return;
        }
        let start = axon_mux::proc::read_start_time(pid);
        {
            let mut all = self.lock();
            if all.len() >= LIMIT && !all.contains_key(&pid) {
                all.clear();
            }
            let choice = all.entry(pid).or_default();
            if choice.start != start {
                *choice = Choice {
                    start,
                    ..Default::default()
                };
            }
            if choice.log.path.is_file() {
                return;
            }
        }
        let files = open_files(pid, env).await.unwrap_or_default();
        // The name is the time when it was begun.
        let log = files.into_iter().filter(|file| is_log(file)).max();
        if let Some(choice) = self.lock().get_mut(&pid) {
            choice.log = Follow::new(log.unwrap_or_default());
        }
    }

    pub(super) fn with<T>(&self, pid: u32, f: impl FnOnce(&mut Choice) -> T) -> T {
        if pid <= 1 {
            // It is not known, so nothing can be kept for it.
            return f(&mut Choice::default());
        }
        f(self.lock().entry(pid).or_default())
    }
}

fn is_log(file: &Path) -> bool {
    let name = file.file_name().and_then(|name| name.to_str());
    file.parent()
        .is_some_and(|dir| dir.ends_with("antigravity-cli/log"))
        && name.is_some_and(|name| name.starts_with("cli-") && name.ends_with(".log"))
}

impl Choice {
    /// The chosen model as agy calls it.
    pub(super) fn model(&mut self) -> Option<String> {
        self.log.read().ok()?;
        Some(self.log.state.chosen.as_ref()?.0.clone())
    }

    /// The id of the model that plans in the Orchestrator that is chosen now.
    /// None before its first answer: the last one may be of another choice.
    pub(super) fn planner(&mut self, session: &str) -> Option<String> {
        let since = self.log.state.chosen.as_ref()?.1;
        if self.session.path != Path::new(session) {
            self.session = Follow::new(session.into());
        }
        self.session.read().ok()?;
        let (at, model) = self.session.state.planner.as_ref()?;
        (*at >= since).then(|| model.clone())
    }
}

/// A file that only grows, read once.
#[derive(Default)]
struct Follow<T> {
    path: PathBuf,
    offset: u64,
    state: T,
}

trait Lines: Default {
    fn line(&mut self, line: &[u8]);
}

impl<T: Lines> Follow<T> {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            ..Default::default()
        }
    }

    /// Takes in the whole lines that are new.
    fn read(&mut self) -> io::Result<()> {
        let len = fs::metadata(&self.path)?.len();
        if len < self.offset {
            *self = Self::new(std::mem::take(&mut self.path));
        }
        if len == self.offset {
            return Ok(());
        }
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(self.offset))?;
        let mut file = BufReader::new(file);
        let mut line = Vec::new();
        while file.read_until(b'\n', &mut line)? > 0 && line.ends_with(b"\n") {
            self.offset += line.len() as u64;
            self.state.line(&line);
            line.clear();
        }
        Ok(())
    }
}

#[derive(Default)]
struct Log {
    /// The model, and when agy last said so. It says so with every choice,
    /// also if only the planner of an Orchestrator is another one now.
    chosen: Option<(String, DateTime<Utc>)>,
}

impl Lines for Log {
    fn line(&mut self, line: &[u8]) {
        static CHOICE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r#"^I(\d{4} \d\d:\d\d:\d\d)\S* +\d+ [\w.]+:\d+\] Propagating selected model override to backend: label=(".*")\s*$"#).unwrap()
        });
        let Some(found) = CHOICE.captures(line) else {
            return;
        };
        let label = serde_json::from_slice::<String>(&found[2]).unwrap_or_default();
        let time = std::str::from_utf8(&found[1]).ok().and_then(log_time);
        self.chosen = time
            .filter(|_| !label.trim().is_empty())
            .map(|time| (label.trim().into(), time));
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
    fn line(&mut self, line: &[u8]) {
        let Ok(step) = serde_json::from_slice::<Step>(line) else {
            return;
        };
        match (step.r#type.as_str(), step.created_at, step.model) {
            // During a turn it may be the executor that reads it.
            ("USER_INPUT", ..) => self.planner_is_next |= self.is_over,
            ("PLANNER_RESPONSE", Some(at), Some(model)) => {
                if step.tool_calls.iter().any(|c| c.name == "enter_plan_mode") {
                    self.planner_is_next = true;
                } else if std::mem::take(&mut self.planner_is_next) {
                    self.planner = Some((at, model));
                }
                self.is_over = step.tool_calls.is_empty();
            }
            _ => {}
        }
    }
}
