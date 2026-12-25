//! Read-only discovery of native histories. Call from a blocking worker.
//! No session cache, cursor or index is read or written.
use std::{
    cmp::Reverse,
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::LazyLock,
    time::{Duration, Instant, SystemTime},
};

use axon_proto::topology::{HistoryMessage, HistorySession};
use chrono::DateTime;
use regex::bytes::{Regex, RegexBuilder};
use serde_json::Value;

use crate::{
    EnvMap, LaunchSpec, ProviderId, agy, claude, codex, format_resume_command, get_env, pi,
    user_home, valid_history_resume_command, valid_native_session_id,
};

const HEAD: usize = 16 << 10;
const TAIL: usize = 192 << 10;
const LINE: u64 = 2 << 20;
const MAX_FILES: usize = 500;
const SCAN_TIME: Duration = Duration::from_millis(1500);
const PREVIEW: usize = 240;

pub fn resume_command(provider: ProviderId, id: &str) -> Option<String> {
    if !valid_native_session_id(id) {
        return None;
    }
    format_resume_command(provider, id, &LaunchSpec::default())
}

pub fn valid_resume_command(session: &HistorySession) -> bool {
    valid_history_resume_command(
        session.provider,
        &session.native_session_id,
        &session.resume_command,
    )
}

struct Candidate {
    provider: ProviderId,
    path: PathBuf,
    modified: SystemTime,
    config_env: BTreeMap<String, String>,
}

fn same_dir(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

fn discover(
    root: &Path,
    provider: ProviderId,
    depth: u8,
    deadline: Instant,
    config_env: &BTreeMap<String, String>,
    files: &mut Vec<Candidate>,
) {
    if Instant::now() >= deadline || !root.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return;
    }
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    'entries: for entry in entries.flatten() {
        if Instant::now() >= deadline {
            break;
        }
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let mut path = entry.path();
        if depth != 0 {
            if kind.is_dir() {
                discover(&path, provider, depth - 1, deadline, config_env, files);
            }
            continue;
        }
        if provider == ProviderId::Agy {
            if !kind.is_dir() {
                continue;
            }
            for dir in [".system_generated", "logs"] {
                path.push(dir);
                if !path.symlink_metadata().is_ok_and(|m| m.is_dir()) {
                    continue 'entries;
                }
            }
            path.push("transcript.jsonl");
            if path
                .symlink_metadata()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            {
                path.set_file_name("transcript_full.jsonl");
            }
        } else if !kind.is_file() || path.extension().is_none_or(|ext| ext != "jsonl") {
            continue;
        }
        if let Ok(meta) = path.symlink_metadata()
            && meta.is_file()
            && let Ok(modified) = meta.modified()
        {
            files.push(Candidate {
                provider,
                path,
                modified,
                config_env: config_env.clone(),
            });
            // Keep one extra candidate to distinguish a full result from a
            // truncated one. read_dir order says nothing about recency.
            if files.len() > MAX_FILES * 2 {
                files.select_nth_unstable_by(MAX_FILES, newest_first);
                files.truncate(MAX_FILES + 1);
            }
        }
    }
}

fn newest_first(a: &Candidate, b: &Candidate) -> std::cmp::Ordering {
    (Reverse(a.modified), a.provider as u8, &a.path).cmp(&(
        Reverse(b.modified),
        b.provider as u8,
        &b.path,
    ))
}

/// Return each public session together with its local-only path for pane matching.
pub fn scan(
    env: &EnvMap,
    host: &str,
    provider: Option<ProviderId>,
    query: &str,
    limit: usize,
    tail: usize,
) -> (Vec<(HistorySession, PathBuf)>, bool) {
    use ProviderId::*;
    let deadline = Instant::now() + SCAN_TIME;
    let matcher = if query.is_empty() {
        None
    } else {
        let Ok(re) = RegexBuilder::new(&regex::escape(query))
            .case_insensitive(true)
            .size_limit(256 * 1024)
            .dfa_size_limit(256 * 1024)
            .build()
        else {
            return (vec![], true);
        };
        Some(re)
    };
    let mut files = vec![];
    let wanted = |p| provider.is_none_or(|filter| filter == p);
    let home = user_home(env);
    let home_path = (!home.is_empty()).then(|| Path::new(home));
    if wanted(Claude) {
        let default_claude = home_path.map(|h| h.join(".claude"));
        for dir in claude::resolve_config_dirs(env) {
            let mut config_env = BTreeMap::new();
            if default_claude
                .as_deref()
                .is_none_or(|def| !same_dir(&dir, def))
                && let Some(val) = dir.to_str()
            {
                config_env.insert("CLAUDE_CONFIG_DIR".into(), val.to_owned());
            }
            discover(
                &dir.join("projects"),
                Claude,
                1,
                deadline,
                &config_env,
                &mut files,
            );
        }
    }
    if wanted(Codex)
        && let Some(dir) = codex::home_dir(env)
    {
        let default_codex = home_path.map(|h| h.join(".codex"));
        let mut config_env = BTreeMap::new();
        if default_codex
            .as_deref()
            .is_none_or(|def| !same_dir(&dir, def))
            && let Some(val) = dir.to_str()
        {
            config_env.insert("CODEX_HOME".into(), val.to_owned());
        }
        discover(
            &dir.join("sessions"),
            Codex,
            3,
            deadline,
            &config_env,
            &mut files,
        );
    }
    if wanted(Agy)
        && let Some(dir) = agy::brain_dir(env)
    {
        discover(&dir, Agy, 0, deadline, &BTreeMap::new(), &mut files);
    }
    if wanted(Pi)
        && let Some(dir) = pi::session_root(env)
    {
        let default_agent = home_path.map(|h| h.join(".pi/agent"));
        let resolved_agent = pi::agent_dir("", env);
        let mut config_env = BTreeMap::new();
        if let Some(agent) = resolved_agent.as_deref()
            && default_agent
                .as_deref()
                .is_none_or(|def| !same_dir(agent, def))
            && let Some(val) = agent.to_str()
        {
            config_env.insert("PI_CODING_AGENT_DIR".into(), val.to_owned());
        }
        if !get_env(env, "PI_CODING_AGENT_SESSION_DIR")
            .trim()
            .is_empty()
        {
            let expected_sessions = resolved_agent
                .as_deref()
                .or(default_agent.as_deref())
                .map(|a| a.join("sessions"));
            if expected_sessions
                .as_deref()
                .is_none_or(|def| !same_dir(&dir, def))
                && let Some(val) = dir.to_str()
            {
                config_env.insert("PI_CODING_AGENT_SESSION_DIR".into(), val.to_owned());
            }
        }
        discover(&dir, Pi, 1, deadline, &config_env, &mut files);
    }
    if Instant::now() >= deadline {
        return (vec![], true);
    }
    files.sort_unstable_by(newest_first);
    let mut sessions = vec![];
    let mut scanned = 0usize;
    for file in files {
        if sessions.len() == limit || scanned >= MAX_FILES || Instant::now() >= deadline {
            return (sessions, true);
        }
        match file.read_checked(host, tail, matcher.as_ref(), deadline) {
            ReadOutcome::SkippedSubagent => continue,
            ReadOutcome::Session(session) => {
                scanned += 1;
                sessions.push((*session, file.path));
            }
            ReadOutcome::None => {
                scanned += 1;
            }
        }
    }
    (sessions, Instant::now() >= deadline)
}

enum ReadOutcome {
    Session(Box<HistorySession>),
    SkippedSubagent,
    None,
}

fn clip(text: &str, max: usize) -> String {
    text.chars()
        .take(max)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn preview(text: &str, max: usize) -> String {
    clip(
        text.trim_start_matches(|c: char| c.is_control() || c.is_whitespace()),
        max,
    )
}

fn string(v: &Value) -> &str {
    v.as_str().unwrap_or_default()
}

fn content(value: &Value) -> String {
    if let Some(text) = value.as_str() {
        return text.to_owned();
    }
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| {
            matches!(
                string(&block["type"]),
                "text" | "input_text" | "output_text"
            )
        })
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

// Extract only conversation text. Full provider parsers also hydrate tool
// results, diffs and auxiliary files, which is inappropriate for discovery.
fn messages(provider: ProviderId, rec: &Value) -> Vec<HistoryMessage> {
    let kind = string(&rec["type"]);
    let msg = &rec["message"];
    let p = &rec["payload"];
    let mut time = string(&rec["timestamp"]).parse().ok();
    let (role, text) = match provider {
        ProviderId::Claude => {
            if [
                "isCompactSummary",
                "isSidechain",
                "isVisibleInTranscriptOnly",
                "isMeta",
                "isApiErrorMessage",
            ]
            .iter()
            .any(|&key| rec[key] == true)
            {
                return vec![];
            }
            match kind {
                "user"
                    if rec["promptSource"] != "system"
                        && matches!(string(&rec["turnOrigin"]), "" | "human" | "user")
                        && matches!(string(&rec["origin"]["kind"]), "" | "human") =>
                {
                    (
                        "user",
                        claude::clean_user(&content(&msg["content"])).unwrap_or_default(),
                    )
                }
                "assistant" => ("assistant", content(&msg["content"])),
                "attachment"
                    if rec["attachment"]["type"] == "queued_command"
                        && rec["attachment"]["commandMode"] == "prompt" =>
                {
                    (
                        "user",
                        claude::clean_user(string(&rec["attachment"]["prompt"]))
                            .unwrap_or_default(),
                    )
                }
                _ => return vec![],
            }
        }
        ProviderId::Codex => match (kind, string(&p["type"])) {
            ("event_msg", "user_message") => ("user", string(&p["message"]).to_owned()),
            ("event_msg", "agent_message") => ("assistant", string(&p["message"]).to_owned()),
            ("event_msg", "item_completed") if p["item"]["type"] == "UserMessage" => {
                ("user", content(&p["item"]["content"]))
            }
            // Only event_msg carries visible user input. The response_item
            // copy can contain synthetic instructions as well as duplicates.
            ("response_item", "message") if p["role"] == "assistant" => {
                ("assistant", content(&p["content"]))
            }
            _ => return vec![],
        },
        ProviderId::Pi if kind == "message" => {
            time = time.or_else(|| {
                msg["timestamp"]
                    .as_i64()
                    .and_then(DateTime::from_timestamp_millis)
            });
            (string(&msg["role"]), content(&msg["content"]))
        }
        ProviderId::Agy => {
            time = string(&rec["created_at"]).parse().ok().or(time);
            let text = string(&rec["content"]).trim();
            match (kind, string(&rec["source"])) {
                ("USER_INPUT", "USER_EXPLICIT") => {
                    return agy::requests(text)
                        .into_iter()
                        .filter(|s| s.chars().any(|c| !c.is_control() && !c.is_whitespace()))
                        .map(|s| HistoryMessage {
                            role: "user".into(),
                            text: s.into(),
                            timestamp: time,
                        })
                        .collect();
                }
                ("PLANNER_RESPONSE", "MODEL") => ("assistant", text.to_owned()),
                _ => return vec![],
            }
        }
        _ => return vec![],
    };
    if !matches!(role, "user" | "assistant")
        || !text.chars().any(|c| !c.is_control() && !c.is_whitespace())
    {
        return vec![];
    }
    vec![HistoryMessage {
        role: role.into(),
        text,
        timestamp: time,
    }]
}

type Hit = (String, usize, usize);

fn snippet(re: &Regex, text: &str) -> Option<Hit> {
    let found = re.find(text.as_bytes())?;
    let matched = &text[found.range()];
    let spare = PREVIEW.saturating_sub(matched.chars().count());
    let left = text[..found.start()]
        .char_indices()
        .rev()
        .take(spare.min(80))
        .last()
        .map_or(found.start(), |(i, _)| i);
    let mut snippet = String::new();
    let (mut start, mut end) = (0, 0);
    for (offset, ch) in text[left..].char_indices().take(PREVIEW) {
        snippet.push(if ch.is_control() { ' ' } else { ch });
        // C1 controls shrink from two UTF-8 bytes to one space.
        if left + offset < found.start() {
            start = snippet.len();
        }
        if left + offset < found.end() {
            end = snippet.len();
        }
    }
    Some((snippet, start, end))
}

fn search(file: &mut File, provider: ProviderId, re: &Regex, deadline: Instant) -> Option<Hit> {
    file.rewind().ok()?;
    let mut reader = BufReader::new(file);
    let mut buf = vec![];
    let mut skipping = false;
    while Instant::now() < deadline {
        buf.clear();
        let n = reader
            .by_ref()
            .take(LINE)
            .read_until(b'\n', &mut buf)
            .ok()?;
        if n == 0 {
            break;
        }
        // Drain oversized records in bounded chunks, checking time between chunks.
        let more = n as u64 == LINE && !buf.ends_with(b"\n");
        if skipping || more {
            skipping = more;
            continue;
        }
        if re.is_match(&buf)
            && let Ok(rec) = serde_json::from_slice(&buf)
        {
            for message in messages(provider, &rec) {
                if let Some(hit) = snippet(re, &message.text) {
                    return Some(hit);
                }
            }
        }
    }
    None
}

fn directory(rec: &Value) -> Option<String> {
    [
        &rec["cwd"],
        &rec["workspace"],
        &rec["workspace"]["path"],
        &rec["workspace_path"],
        &rec["payload"]["cwd"],
    ]
    .into_iter()
    .filter_map(Value::as_str)
    .find(|s| !s.is_empty())
    .map(|dir| clip(dir, 4096))
}

fn custom_title(rec: &Value) -> Option<String> {
    if rec["type"] != "custom-title" {
        return None;
    }
    let title = preview(string(&rec["customTitle"]), 120);
    (!title.is_empty()).then_some(title)
}

fn read_tail(file: &mut File, len: u64) -> Option<Vec<u8>> {
    let start = len.saturating_sub(TAIL as u64 + 1);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = vec![];
    file.take(TAIL as u64 + 1).read_to_end(&mut bytes).ok()?;
    if start != 0 {
        let skip = bytes
            .iter()
            .position(|&b| b == b'\n')
            .map_or(bytes.len(), |i| i + 1);
        bytes.drain(..skip);
    }
    Some(bytes)
}

// Check for a key in the bounded window before decoding any metadata rows.
// A rename can precede the last N messages, even when N is zero.
fn last_field(bytes: &[u8], key: &Regex, extract: fn(&Value) -> Option<String>) -> Option<String> {
    if !key.is_match(bytes) {
        return None;
    }
    bytes
        .rsplit(|&b| b == b'\n')
        .filter(|line| key.is_match(line))
        .find_map(|line| extract(&serde_json::from_slice(line).ok()?))
}

impl Candidate {
    fn read_checked(
        &self,
        host: &str,
        tail: usize,
        matcher: Option<&Regex>,
        deadline: Instant,
    ) -> ReadOutcome {
        let mut skipped_subagent = false;
        match self.read_inner(host, tail, matcher, deadline, &mut skipped_subagent) {
            Some(s) => ReadOutcome::Session(Box::new(s)),
            None if skipped_subagent => ReadOutcome::SkippedSubagent,
            None => ReadOutcome::None,
        }
    }

    #[cfg(test)]
    fn read(
        &self,
        host: &str,
        tail: usize,
        matcher: Option<&Regex>,
        deadline: Instant,
    ) -> Option<HistorySession> {
        let mut skipped = false;
        self.read_inner(host, tail, matcher, deadline, &mut skipped)
    }

    fn read_inner(
        &self,
        host: &str,
        tail: usize,
        matcher: Option<&Regex>,
        deadline: Instant,
        skipped_subagent: &mut bool,
    ) -> Option<HistorySession> {
        use ProviderId::*;
        let mut options = File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // A leaf can be replaced after discovery, including by a FIFO.
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let mut file = options.open(&self.path).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.len() == 0 {
            return None;
        }
        let mut reader = BufReader::new(&mut file);
        let mut cwd = String::new();
        let mut title = String::new();
        let id = match self.provider {
            Claude => self.path.file_stem()?.to_str()?.to_owned(),
            Agy => self
                .path
                .ancestors()
                .nth(3)?
                .file_name()?
                .to_str()?
                .to_owned(),
            Codex | Pi => {
                // Codex can embed lengthy base instructions in the first row.
                let mut header = vec![];
                reader
                    .by_ref()
                    .take(LINE)
                    .read_until(b'\n', &mut header)
                    .ok()?;
                let rec: Value = serde_json::from_slice(&header).ok()?;
                let data = match self.provider {
                    Codex if rec["type"] == "session_meta" => {
                        let p = &rec["payload"];
                        if codex::is_subagent_meta(p) {
                            *skipped_subagent = true;
                            return None;
                        }
                        p
                    }
                    Pi if rec["type"] == "session" => &rec,
                    _ => return None,
                };
                cwd = clip(string(&data["cwd"]), 4096);
                title = preview(string(&data["title"]), 120);
                data["id"].as_str()?.to_owned()
            }
            OpenCode => return None,
        };
        let resume_command = format_resume_command(
            self.provider,
            &id,
            &LaunchSpec {
                env: self.config_env.clone(),
                args: Vec::new(),
            },
        )?;
        let mut head = vec![];
        reader.take(HEAD as u64).read_to_end(&mut head).ok()?;
        let mut readable = false;
        for line in head.split(|&b| b == b'\n') {
            let Ok(rec) = serde_json::from_slice::<Value>(line) else {
                continue;
            };
            if cwd.is_empty()
                && let Some(dir) = directory(&rec)
            {
                cwd = dir;
            }
            if self.provider == Claude
                && let Some(name) = custom_title(&rec)
            {
                title = name;
            }
            for message in messages(self.provider, &rec) {
                if title.is_empty() && message.role == "user" {
                    title = preview(&message.text, 120);
                }
                readable = true;
            }
            if !title.is_empty() && !cwd.is_empty() && readable {
                break;
            }
        }

        // Resolve metadata before matching so that a query can find a late
        // rename or cwd. Reuse these bytes for the preview only on a hit.
        let mut tail_bytes = None;
        if self.provider == Claude || cwd.is_empty() {
            static TITLE: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r#""customTitle""#).unwrap());
            static CWD: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r#""(?:cwd|workspace|workspace_path)""#).unwrap());
            let bytes = read_tail(&mut file, meta.len())?;
            if self.provider == Claude
                && let Some(name) = last_field(&bytes, &TITLE, custom_title)
            {
                title = name;
            }
            if cwd.is_empty()
                && let Some(dir) = last_field(&bytes, &CWD, directory)
            {
                cwd = dir;
            }
            tail_bytes = Some(bytes);
        }

        let (match_snippet, match_start, match_end) = if let Some(re) = matcher {
            if let Some(hit) = [title.as_str(), cwd.as_str(), &id]
                .into_iter()
                .find_map(|s| snippet(re, s))
            {
                hit
            } else {
                let hit = search(&mut file, self.provider, re, deadline)?;
                readable = true;
                hit
            }
        } else {
            Hit::default()
        };
        let mut last_messages = vec![];
        if tail > 0 || !readable || title.is_empty() {
            let bytes = match tail_bytes {
                Some(bytes) => bytes,
                None => read_tail(&mut file, meta.len())?,
            };
            let mut previous_event = None;
            let need_title = title.is_empty();
            for line in bytes.rsplit(|&b| b == b'\n') {
                if Instant::now() >= deadline {
                    return None;
                }
                let Ok(rec) = serde_json::from_slice::<Value>(line) else {
                    continue;
                };
                for mut message in messages(self.provider, &rec).into_iter().rev() {
                    readable = true;
                    if need_title && message.role == "user" {
                        title = preview(&message.text, 120);
                    }
                    message.text = preview(&message.text, PREVIEW);
                    let event = rec["type"] == "event_msg";
                    if self.provider == Codex
                        && previous_event == Some(!event)
                        && last_messages.last().is_some_and(|m: &HistoryMessage| {
                            m.role == message.role && m.text == message.text
                        })
                    {
                        continue;
                    }
                    previous_event = Some(event);
                    if last_messages.len() < tail {
                        last_messages.push(message);
                    }
                }
                if readable && last_messages.len() == tail && !need_title {
                    break;
                }
            }
            last_messages.reverse();
        }
        if !readable {
            return None;
        }
        if title.is_empty() {
            title = clip(&id, 120);
        }
        Some(HistorySession {
            host_id: host.into(),
            provider: self.provider,
            native_session_id: id,
            cwd,
            title,
            updated_at: self.modified.into(),
            resume_command,
            active_pane_key: None,
            last_messages,
            match_snippet,
            match_start,
            match_end,
        })
    }
}

#[cfg(test)]
mod tests;
