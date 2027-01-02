//! What the user has chosen since the agent was started: the model, how hard it thinks,
//! and what it may do without asking. The options of the start must not take that back.
use std::io::BufRead;

use chrono::{DateTime, Utc};
use memchr::memmem;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Part, parts};
use crate::ProviderId;

const UNKNOWN: &str = "what it may do without asking is not known";

/// What is known besides the transcript.
#[derive(Debug, Clone, Copy, Default)]
pub struct Known<'a> {
    pub begun: Option<DateTime<Utc>>,
    /// When something was last done that may have changed its mode. Some agents do not
    /// note that, or only with the next turn.
    pub mode_key: Option<DateTime<Utc>>,
    /// It has ended. So long was its transcript before that.
    pub ended_at: Option<u64>,
    /// What the user has chosen, as the process itself has noted it.
    pub model: Option<&'a str>,
    /// It is an Orchestrator, and has been since it was started.
    pub has_planner: bool,
}

/// `argv` as it has to be now. `lines` is the transcript. Claude notes the last changes
/// only when it ends, so this is right once the process is gone. Before that it tells
/// whether it can be known at all.
pub fn as_it_was(
    provider: ProviderId,
    argv: &[String],
    known: Known<'_>,
    lines: impl BufRead,
) -> Result<Vec<String>, String> {
    let mut command = Command {
        program: argv.first().cloned().unwrap_or_default(),
        parts: parts(provider, argv.get(1..).unwrap_or_default()),
    };
    match provider {
        ProviderId::Claude => claude(&mut command, known, lines)?,
        ProviderId::Codex => codex(&mut command, known, lines)?,
        ProviderId::Agy => agy(&mut command, known, lines)?,
        _ => {}
    }
    let words = command.parts.into_iter().flat_map(|part| part.words);
    Ok([command.program].into_iter().chain(words).collect())
}

struct Command {
    program: String,
    parts: Vec<Part>,
}

impl Command {
    /// Takes these options out. Returns the last value, which is empty if there is none.
    fn take(&mut self, flags: &[&str]) -> Option<String> {
        let is_one = |part: &Part| flags.contains(&part.flag.as_str());
        let last = self.parts.iter().rev().find(|part| is_one(part));
        let value = last.map(|part| part.value.clone());
        self.parts.retain(|part| !is_one(part));
        value
    }

    fn last(&self, flags: &[&str]) -> Option<&str> {
        let is_one = |part: &&Part| flags.contains(&part.flag.as_str());
        Some(self.parts.iter().rev().find(is_one)?.value.as_str())
    }

    fn add(&mut self, at: usize, words: &[&str]) {
        let part = Part {
            words: words.iter().map(|word| (*word).to_owned()).collect(),
            ..Default::default()
        };
        self.parts.insert(at, part);
    }
}

/// A name that can stand in a command.
fn is_name(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_alphanumeric())
        && word.len() < 100
        && (word.bytes()).all(|b| b.is_ascii_alphanumeric() || b"-_.:/[]@".contains(&b))
}

/// The lines that contain one of these, and where each begins. Half a transcript tells
/// something wrong, so nothing is left out.
fn each_line(
    mut lines: impl BufRead,
    parts: &[&str],
    mut take: impl FnMut(u64, &[u8]),
) -> Result<(), String> {
    let parts: Vec<_> = parts.iter().map(memmem::Finder::new).collect();
    let (mut line, mut at) = (Vec::new(), 0);
    loop {
        line.clear();
        let size = lines
            .read_until(b'\n', &mut line)
            .map_err(|error| format!("its conversation cannot be read: {error}"))?;
        if size == 0 {
            return Ok(());
        }
        if parts.iter().any(|part| part.find(&line).is_some()) {
            take(at, &line);
        }
        at += size as u64;
    }
}

const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

/// Without the text, which can be long.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Head {
    #[serde(default, rename = "type")]
    kind: String,
    permission_mode: Option<String>,
    timestamp: Option<DateTime<Utc>>,
    #[serde(default)]
    is_sidechain: bool,
    requested_model: Option<String>,
    effort: Option<Value>,
    message: Option<Answer>,
}

#[derive(Deserialize)]
struct Answer {
    model: Option<String>,
}

#[derive(Default)]
struct Claude {
    /// The last mode that is noted, and when it had last answered before that.
    mode: Option<String>,
    noted_at: Option<DateTime<Utc>>,
    answered_at: Option<DateTime<Utc>>,
    /// It has gone into its plan mode or out of it by itself since then.
    has_planned: bool,
    /// It has noted all that it notes at its end. This comes after the mode.
    has_ended: bool,
    effort: Option<String>,
    /// What `/model` was told, or an empty word if the user has chosen from its list.
    chosen: Option<String>,
    /// The models that have answered since its start.
    used: Vec<String>,
    /// The command that has not been answered yet.
    command: String,
}

impl Claude {
    /// Whether its mode may be another one than what is noted.
    fn may_have_changed(&self, known: Known<'_>) -> bool {
        let is_later = |key| self.noted_at.is_none_or(|noted| key >= noted);
        self.has_planned || known.mode_key.is_some_and(is_later)
    }

    fn line(&mut self, at: u64, line: &[u8], known: Known<'_>) {
        let Ok(head) = serde_json::from_slice::<Head>(line) else {
            return;
        };
        let is_since =
            (head.timestamp).is_some_and(|at| known.begun.is_none_or(|begun| at >= begun));
        if head.kind == "assistant" {
            self.answered_at = head.timestamp.or(self.answered_at);
            self.has_planned |= memmem::find(line, b"PlanMode\"").is_some();
        }
        match head.kind.as_str() {
            "permission-mode" => {
                self.mode = head.permission_mode;
                self.noted_at = self.answered_at;
                self.has_planned = false;
            }
            "cost-state" => self.has_ended |= known.ended_at.is_some_and(|end| at >= end),
            "assistant" if is_since && !head.is_sidechain => {
                let answered = head.message.and_then(|answer| answer.model);
                // Claude itself has written the others, such as errors.
                let model = head.requested_model.or(answered);
                let Some(model) = model.filter(|model| !model.starts_with('<')) else {
                    return;
                };
                if let Some(Value::String(level)) = head.effort {
                    self.effort = Some(level);
                }
                if self.used.last() != Some(&model) {
                    self.used.push(model);
                }
            }
            "user" if is_since => {
                let record: Value = serde_json::from_slice(line).unwrap_or_default();
                let content = record["message"]["content"].as_str().unwrap_or_default();
                if content.starts_with("<command-name>") {
                    self.command = crate::claude::command_of(content);
                } else if let Some(said) = content.strip_prefix("<local-command-stdout>") {
                    self.answered(said);
                }
            }
            _ => {}
        }
    }

    fn answered(&mut self, said: &str) {
        let command = std::mem::take(&mut self.command);
        let (name, value) = command.split_once(' ').unwrap_or((&command, ""));
        let value = value.trim();
        match name {
            // It may have been asked whether to, and has said no.
            "/model" if said.starts_with("Set model") => self.chosen = Some(value.to_owned()),
            "/effort" if EFFORTS.contains(&value) => self.effort = Some(value.to_owned()),
            _ => {}
        }
    }
}

fn claude(command: &mut Command, known: Known<'_>, lines: impl BufRead) -> Result<(), String> {
    let mut now = Claude::default();
    let wanted = [
        "\"permission-mode\"",
        "\"assistant\"",
        "\"cost-state\"",
        "<command-name>",
        "<local-command-stdout>",
    ];
    each_line(lines, &wanted, |at, line| now.line(at, line, known))?;
    let mode = match now.mode.as_deref().ok_or(UNKNOWN)? {
        // Older versions do not know the other name.
        "default" | "manual" => "default",
        "acceptEdits" => "acceptEdits",
        "auto" => "auto",
        "bypassPermissions" => "bypassPermissions",
        "dontAsk" => "dontAsk",
        "plan" => "plan",
        _ => return Err(UNKNOWN.into()),
    };
    // It notes a change of its mode only at its end. If it was killed before that, the
    // mode may have been any other, and nothing may be done in this one.
    let is_noted = known.ended_at.is_none() || now.has_ended || !now.may_have_changed(known);
    let mode = if is_noted { mode } else { "plan" };
    command.take(&["--permission-mode"]);
    command.add(0, &["--permission-mode", mode]);
    // The user can still go back to that, but it does not begin with it.
    if command.take(&["--dangerously-skip-permissions"]).is_some() {
        command.take(&["--allow-dangerously-skip-permissions"]);
        command.add(0, &["--allow-dangerously-skip-permissions"]);
    }
    if let Some(effort) = now.effort.filter(|level| EFFORTS.contains(&level.as_str())) {
        command.take(&["--effort"]);
        command.add(0, &["--effort", &effort]);
    }
    // Without the option Claude goes on with the model that has answered last. While
    // Haiku plans, that is another one, and it would stay with that.
    let given = command.take(&["--model"]);
    let has_two = |name: &str| name.contains("haiku") || name.contains("plan");
    let model = match (now.chosen, given) {
        (Some(chosen), _) => is_name(&chosen).then_some(chosen),
        (None, Some(given)) if now.used.len() > 1 && !has_two(&given) => None,
        (None, given) => given,
    };
    if let Some(model) = model {
        command.add(0, &["--model", &model]);
    }
    Ok(())
}

/// The name of a setting of Codex, without quotes and what is below it.
fn setting(value: &str) -> &str {
    let name = value.split(['=', '.']).next().unwrap_or_default();
    name.trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'')
}

/// Whether this profile is what the sandbox makes by itself, for a turn in this folder. Only
/// the sandbox can be given back, so any other limit would be gone, and where it may write
/// has to be the same to the letter.
fn is_of_sandbox(turn: &Value, sandbox: &str) -> bool {
    let (profile, limits) = (&turn["permission_profile"], &turn["sandbox_policy"]);
    let has_only = |value: &Value, names: &[&str]| {
        let all = value.as_object();
        all.is_some_and(|all| all.keys().all(|name| names.contains(&name.as_str())))
    };
    match profile["type"].as_str() {
        // Older versions have none. Then the sandbox is all there is.
        None => profile.is_null(),
        Some("disabled") => sandbox == "danger-full-access" && has_only(profile, &["type"]),
        Some("managed") if sandbox != "danger-full-access" => {
            let files = &profile["file_system"];
            let has_network = match profile["network"].as_str() {
                Some("restricted") => limits["network_access"] != true,
                Some("enabled") => limits["network_access"] == true,
                _ => false,
            };
            let mut writes: Vec<Place> = vec![];
            if sandbox == "workspace-write" {
                let roots = limits["writable_roots"].as_array().into_iter().flatten();
                let folders = std::iter::once(&turn["cwd"]).chain(roots);
                writes.extend(folders.filter_map(Value::as_str).map(Place::Path));
                let kinds = [
                    ("exclude_slash_tmp", "slash_tmp"),
                    ("exclude_tmpdir_env_var", "tmpdir"),
                ];
                let open = kinds.into_iter().filter(|(name, _)| limits[*name] != true);
                writes.extend(open.map(|(_, kind)| Place::Special(kind)));
            }
            // It keeps these in a folder where it may write from being written.
            let is_kept = |path: &str| {
                let (folder, name) = path.rsplit_once('/').unwrap_or_default();
                [".git", ".agents", ".codex", ".aws"].contains(&name)
                    && writes.contains(&Place::Path(folder))
            };
            let mut found = vec![];
            let mut reads_all = false;
            let entries = files["entries"].as_array();
            let is_usual = entries.is_some_and(|all| {
                all.iter().all(|entry| {
                    let Some(place) = Place::of(&entry["path"]) else {
                        return false;
                    };
                    match (entry["access"].as_str(), place) {
                        (Some("write"), place) => {
                            found.push(place);
                            writes.contains(&place)
                        }
                        (Some("read"), Place::Special("root")) => {
                            reads_all = true;
                            true
                        }
                        (Some("read"), Place::Path(path)) => is_kept(path),
                        _ => false,
                    }
                })
            });
            has_only(profile, &["type", "file_system", "network"])
                && has_only(files, &["type", "entries"])
                && files["type"] == "restricted"
                && has_network
                && is_usual
                && reads_all
                && writes.iter().all(|place| found.contains(place))
        }
        _ => false,
    }
}

/// What an entry of a profile is about.
#[derive(Clone, Copy, PartialEq)]
enum Place<'a> {
    Path(&'a str),
    Special(&'a str),
}

impl<'a> Place<'a> {
    fn of(path: &'a Value) -> Option<Self> {
        match (path["path"].as_str(), path["value"]["kind"].as_str()) {
            (Some(path), None) => Some(Self::Path(path)),
            (None, Some(kind)) => Some(Self::Special(kind)),
            _ => None,
        }
    }
}

/// Codex notes with each turn what it had. By itself it does not bring all of that back:
/// a sandbox can be gone then.
fn codex(command: &mut Command, known: Known<'_>, lines: impl BufRead) -> Result<(), String> {
    let mut last = None;
    // While it plans, that is another one, and would stay when it does not any more.
    let (mut effort, mut planning) = (None, None);
    each_line(lines, &["\"turn_context\""], |_, line| {
        let record: Option<Value> = serde_json::from_slice(line).ok();
        let Some(record) = record.filter(|r| r["type"] == "turn_context") else {
            return;
        };
        let turn = &record["payload"];
        let level = turn["effort"].as_str().map(str::to_owned);
        match turn["collaboration_mode"]["mode"] == "plan" {
            true => planning = level,
            false => effort = level,
        }
        last = Some(record);
    })?;
    let turn = last.ok_or(UNKNOWN)?;
    let at = DateTime::parse_from_rfc3339(turn["timestamp"].as_str().unwrap_or_default());
    if (known.mode_key).is_some_and(|key| at.is_err() || at.is_ok_and(|at| key >= at)) {
        return Err("its mode may have been changed since its last turn".into());
    }
    let turn = &turn["payload"];
    let one_of = |value: &Value, known: &[&'static str]| {
        let value = value.as_str().unwrap_or_default();
        (known.iter().find(|known| **known == value))
            .copied()
            .ok_or(UNKNOWN)
    };
    let approval = one_of(&turn["approval_policy"], &["on-request", "never"])?;
    let reviewer = match &turn["approvals_reviewer"] {
        Value::Null => "user",
        value => one_of(value, &["user", "auto_review"])?,
    };
    let sandbox = one_of(
        &turn["sandbox_policy"]["type"],
        &["read-only", "workspace-write", "danger-full-access"],
    )?;
    let mut settings = vec![("approvals_reviewer".to_owned(), reviewer.to_owned())];
    let limits = turn["sandbox_policy"].as_object().ok_or(UNKNOWN)?;
    for (name, value) in limits {
        match (name.as_str(), value) {
            ("type", _) => {}
            ("network_access", Value::Bool(false)) if sandbox != "workspace-write" => {}
            ("network_access" | "writable_roots", _) if sandbox == "workspace-write" => {}
            ("exclude_tmpdir_env_var" | "exclude_slash_tmp", Value::Bool(_))
                if sandbox == "workspace-write" =>
            {
                settings.push((format!("sandbox_workspace_write.{name}"), value.to_string()));
            }
            // It may be a limit that would be gone.
            _ => return Err(UNKNOWN.into()),
        }
    }
    if sandbox == "workspace-write" {
        // Also what is not there, or the settings of the user would add to it.
        let network = match &limits.get("network_access") {
            Some(Value::Bool(is_open)) => *is_open,
            None => false,
            _ => return Err(UNKNOWN.into()),
        };
        let roots = match limits.get("writable_roots") {
            Some(Value::Array(roots)) if roots.iter().all(Value::is_string) => json!(roots),
            None => json!([]),
            _ => return Err(UNKNOWN.into()),
        };
        for (name, value) in [
            ("network_access", json!(network)),
            ("writable_roots", roots),
        ] {
            settings.push((format!("sandbox_workspace_write.{name}"), value.to_string()));
        }
    }
    if !is_of_sandbox(turn, sandbox) {
        return Err("it may do something that is not in its options".into());
    }
    let is_config = |part: &Part| ["-c", "--config"].contains(&part.flag.as_str());
    // These would come on top of the sandbox.
    let grants = ["permissions", "default_permissions"];
    if (command.parts.iter()).any(|part| is_config(part) && grants.contains(&setting(&part.value)))
    {
        return Err(UNKNOWN.into());
    }
    if sandbox == "workspace-write" {
        // It may write in the folder where it starts, so that has to be the same.
        let folder = command.last(&["-C", "--cd"]);
        if folder.is_none_or(|folder| turn["cwd"] != folder) {
            return Err("it works in another folder than it was started in".into());
        }
        // They are among those that are given back, unless they were taken from it.
        command.take(&["--add-dir"]);
    }
    command.take(&["-a", "--ask-for-approval", "-s", "--sandbox"]);
    command.take(&["--yolo", "--dangerously-bypass-approvals-and-sandbox"]);
    command.take(&["--approve-for-me"]);
    let mut gone = vec![
        "approval_policy",
        "approvals_reviewer",
        "sandbox_mode",
        "sandbox_workspace_write",
    ];
    if let Some(model) = turn["model"].as_str().filter(|name| is_name(name)) {
        command.take(&["-m", "--model"]);
        gone.push("model");
        settings.push(("model".into(), model.to_owned()));
    }
    for (name, effort) in [
        ("model_reasoning_effort", effort),
        ("plan_mode_reasoning_effort", planning),
    ] {
        if let Some(effort) = effort.filter(|name| is_name(name)) {
            gone.push(name);
            settings.push((name.into(), effort));
        }
    }
    (command.parts).retain(|part| !(is_config(part) && gone.contains(&setting(&part.value))));
    let resume = |part: &Part| part.words == ["resume"];
    let at = command.parts.iter().position(resume).ok_or(UNKNOWN)? + 1;
    for (name, value) in settings.iter().rev() {
        command.add(at, &["-c", &format!("{name}={value}")]);
    }
    command.add(at, &["-a", approval, "-s", sandbox]);
    Ok(())
}

/// Its transcript names the model of each answer. That is not what the user has chosen: in
/// an Orchestrator the planner and the executor answer by turns. Its mode is noted nowhere.
fn agy(command: &mut Command, known: Known<'_>, lines: impl BufRead) -> Result<(), String> {
    #[derive(Deserialize)]
    struct Step {
        #[serde(default)]
        tool_calls: Vec<Call>,
    }
    #[derive(Deserialize)]
    struct Call {
        #[serde(default)]
        name: String,
    }
    let mut has_planned = false;
    each_line(lines, &["_plan_mode"], |_, line| {
        let Ok(step) = serde_json::from_slice::<Step>(line) else {
            return;
        };
        has_planned |= step
            .tool_calls
            .iter()
            .any(|c| c.name.ends_with("_plan_mode"));
    })?;
    // The planner of an Orchestrator hands over that way. Each turn begins with it again,
    // and the mode of the user stays the same meanwhile. Nobody has seen what becomes of
    // that if the user wants only a plan.
    let is_usual = known.has_planner && command.last(&["-mode", "--mode"]) != Some("plan");
    if known.mode_key.is_some() || (has_planned && !is_usual) {
        return Err("its mode may have been changed, and agy does not note that".into());
    }
    match known.model {
        Some(model) => {
            // The name says how hard it thinks. With both, agy takes neither.
            command.take(&["-model", "--model", "-effort", "--effort"]);
            command.add(0, &["--model", model]);
        }
        None if known.ended_at.is_none() => {
            return Err("nobody can tell which model was chosen".into());
        }
        // It went to sleep before that was kept.
        None => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now(provider: ProviderId, line: &str, records: &[Value]) -> Result<String, String> {
        let argv: Vec<String> = line.split(' ').map(str::to_owned).collect();
        let file: String = records.iter().map(|record| format!("{record}\n")).collect();
        let known = Known {
            begun: "2026-12-31T10:00:00Z".parse().ok(),
            ..Default::default()
        };
        Ok(as_it_was(provider, &argv, known, file.as_bytes())?.join(" "))
    }

    /// Whether it can sleep after a key that may have changed its mode.
    fn sleeps(provider: ProviderId, record: &Value, key: Option<&str>) -> bool {
        let argv = ["x", "resume", "z"].map(String::from);
        let known = Known {
            mode_key: key.map(|at| at.parse().unwrap()),
            ..Default::default()
        };
        as_it_was(provider, &argv, known, record.to_string().as_bytes()).is_ok()
    }

    fn mode(name: &str) -> Value {
        json!({"type":"permission-mode","permissionMode":name})
    }

    fn answer(model: &str, effort: &str) -> Value {
        json!({"type":"assistant","timestamp":"2026-12-31T11:00:00Z","requestedModel":model,
            "effort":effort,"message":{"model":model}})
    }

    fn command(name: &str, args: &str, said: &str) -> [Value; 2] {
        let user = |content: String| json!({"type":"user","timestamp":"2026-12-31T11:00:00Z","message":{"content":content}});
        [
            user(format!(
                "<command-name>{name}</command-name>\n<command-message>x</command-message>\n<command-args>{args}</command-args>"
            )),
            user(format!(
                "<local-command-stdout>{said}</local-command-stdout>"
            )),
        ]
    }

    #[test]
    fn claude_may_do_what_it_may_do_now() {
        let started = "claude --dangerously-skip-permissions --resume id";
        for (now_in, is) in [
            ("bypassPermissions", "bypassPermissions"),
            ("auto", "auto"),
            ("manual", "default"),
        ] {
            let records = [mode("bypassPermissions"), mode(now_in)];
            assert_eq!(
                now(ProviderId::Claude, started, &records).unwrap(),
                format!(
                    "claude --allow-dangerously-skip-permissions --permission-mode {is} --resume id"
                )
            );
        }
        assert_eq!(
            now(
                ProviderId::Claude,
                "claude --permission-mode=plan --verbose --permission-mode auto --resume id",
                &[mode("acceptEdits")]
            )
            .unwrap(),
            "claude --permission-mode acceptEdits --verbose --resume id"
        );
        // Nobody may guess that.
        for records in [vec![], vec![mode("a-new-one")], vec![answer("m", "low")]] {
            assert!(now(ProviderId::Claude, started, &records).is_err());
        }
    }

    #[test]
    fn claude_does_nothing_if_it_was_killed_in_another_mode() {
        let argv = ["claude", "--dangerously-skip-permissions"].map(String::from);
        let answers = answer("m", "low");
        let before = format!("{answers}\n{}\n", mode("bypassPermissions"));
        let woken = |key: Option<&str>, more: &[Value]| {
            let known = Known {
                ended_at: Some(before.len() as u64),
                mode_key: key.map(|at| at.parse().unwrap()),
                ..Default::default()
            };
            let more: String = more.iter().map(|record| format!("{record}\n")).collect();
            let file = format!("{before}{more}");
            let argv = as_it_was(ProviderId::Claude, &argv, known, file.as_bytes()).unwrap();
            argv.last().unwrap().clone()
        };
        let (other, end) = (json!({"type":"other"}), json!({"type":"cost-state"}));
        let (early, late) = (Some("2026-12-31T10:59:00Z"), Some("2026-12-31T11:01:00Z"));
        for key in [None, early, late] {
            assert_eq!(
                woken(key, &[other.clone(), end.clone()]),
                "bypassPermissions"
            );
            assert_eq!(woken(key, &[mode("auto"), end.clone()]), "auto");
        }
        // It was killed, but has had no other mode since that was noted.
        assert_eq!(woken(None, &[]), "bypassPermissions");
        assert_eq!(woken(early, &[]), "bypassPermissions");
        assert_eq!(woken(late, &[]), "plan");
        assert_eq!(woken(late, &[other]), "plan");
        let mut plans = answer("m", "low");
        plans["message"]["content"] = json!([{"type":"tool_use","name":"EnterPlanMode"}]);
        assert_eq!(woken(None, &[plans]), "plan");
    }

    #[test]
    fn half_a_transcript_is_none() {
        struct Broken;
        impl std::io::Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("the disk"))
            }
        }
        use std::io::Read;
        for (provider, line) in [
            (ProviderId::Claude, mode("bypassPermissions")),
            (ProviderId::Agy, json!({"model":"x"})),
        ] {
            let text = format!("{line}\n");
            let lines = std::io::BufReader::new(text.as_bytes().chain(Broken));
            let argv = ["x".to_owned()];
            assert!(as_it_was(provider, &argv, Known::default(), lines).is_err());
        }
    }

    #[test]
    fn a_value_is_no_option() {
        let words = [
            "claude",
            "--append-system-prompt",
            "--model",
            "--resume",
            "id",
        ];
        let argv = words.map(String::from);
        let file = mode("plan").to_string();
        let known = Known::default();
        let argv = as_it_was(ProviderId::Claude, &argv, known, file.as_bytes()).unwrap();
        assert_eq!(argv[..3], ["claude", "--permission-mode", "plan"]);
        assert_eq!(argv[3..], words[1..]);
    }

    #[test]
    fn claude_keeps_the_model_that_the_user_has_chosen() {
        let auto = || vec![mode("auto")];
        let check = |line: &str, more: Vec<Value>, is: &str| {
            let records = [auto(), more].concat();
            let found = now(ProviderId::Claude, line, &records).unwrap();
            assert_eq!(
                found,
                format!("claude {is}--permission-mode auto --resume id")
            );
        };
        let haiku = "claude --model haiku --effort high --resume id";
        // Nothing has answered yet.
        assert_eq!(
            now(ProviderId::Claude, haiku, &auto()).unwrap(),
            "claude --model haiku --permission-mode auto --effort high --resume id"
        );
        check(
            haiku,
            vec![answer("h", "low")],
            "--model haiku --effort low ",
        );
        // It plans with another one.
        let plans = vec![answer("s", "low"), answer("h", "low")];
        check(haiku, plans, "--model haiku --effort low ");
        let both = vec![answer("o", "low"), answer("s", "low")];
        let line = "claude --model opusplan --resume id";
        check(line, both, "--model opusplan --effort low ");
        let opus = "claude --model opus --resume id";
        check(
            opus,
            vec![answer("o", "max"), answer("s", "max")],
            "--effort max ",
        );
        let told = command("/model", "sonnet[1m]", "Set model to Sonnet").to_vec();
        check(opus, told.clone(), "--model sonnet[1m] ");
        check("claude --resume id", told, "--model sonnet[1m] ");
        let from_list = command("/model", "", "Set model to Sonnet").to_vec();
        check(opus, from_list, "");
        let refused = command("/model", "sonnet", "Kept model as Opus").to_vec();
        check(opus, refused, "--model opus ");
        let effort = [
            vec![answer("o", "low")],
            command("/effort", "max", "Set").to_vec(),
        ];
        check(opus, effort.concat(), "--model opus --effort max ");
        let mut other = answer("sub", "low");
        other["isSidechain"] = true.into();
        let mut old = answer("old", "low");
        old["timestamp"] = "2026-12-31T09:00:00Z".into();
        let error = answer("<synthetic>", "low");
        check(
            opus,
            vec![old, answer("o", "high"), other, error],
            "--model opus --effort high ",
        );
    }

    #[test]
    fn agy_keeps_the_model_that_the_user_has_chosen() {
        let answered = json!({"type":"x","model":"gemini-4-neon-medium"}).to_string();
        let line = "agy -model=old --sandbox --effort high --resume id";
        let argv: Vec<String> = line.split(' ').map(str::to_owned).collect();
        let check = |known| as_it_was(ProviderId::Agy, &argv, known, answered.as_bytes());
        for name in ["gemini-pro-orchestrator-neon", "gemini-4-neon-low"] {
            let known = Known {
                model: Some(name),
                ..Default::default()
            };
            assert_eq!(
                check(known).unwrap(),
                ["agy", "--model", name, "--sandbox", "--resume", "id"]
            );
        }
        // Who has answered last is no help: that can be the executor.
        assert!(check(Known::default()).is_err());
        // An older version has put it to sleep. It has to get up all the same.
        let known = Known {
            ended_at: Some(1),
            ..Default::default()
        };
        assert_eq!(check(known).unwrap(), argv);
    }

    #[test]
    fn only_an_orchestrator_plans_without_another_mode() {
        let sleeps = |line: &str, has_planner, key: Option<&str>, tools: &[&str]| {
            let argv: Vec<String> = line.split(' ').map(str::to_owned).collect();
            let known = Known {
                model: Some("x"),
                has_planner,
                mode_key: key.map(|at| at.parse().unwrap()),
                ..Default::default()
            };
            let steps = tools.iter().map(|tool| {
                let step = json!({"type":"PLANNER_RESPONSE","tool_calls":[{"name":tool}]});
                format!("{step}\n")
            });
            as_it_was(
                ProviderId::Agy,
                &argv,
                known,
                steps.collect::<String>().as_bytes(),
            )
            .is_ok()
        };
        let key = Some("2026-12-31T11:00:00Z");
        let (into, out) = ("enter_plan_mode", "exit_plan_mode");
        for tools in [&[out][..], &[out, into], &[out, into, out]] {
            assert!(sleeps("agy --resume id", true, None, tools));
            assert!(sleeps(
                "agy --mode accept-edits --resume id",
                true,
                None,
                tools
            ));
            assert!(!sleeps("agy --resume id", false, None, tools));
            assert!(!sleeps("agy --resume id", true, key, tools));
            for plan in ["--mode plan", "-mode=plan"] {
                assert!(!sleeps(
                    &format!("agy {plan} --resume id"),
                    true,
                    None,
                    tools
                ));
            }
        }
        for has_planner in [true, false] {
            assert!(sleeps(
                "agy --mode plan --resume id",
                has_planner,
                None,
                &["run_command"]
            ));
            assert!(!sleeps("agy --resume id", has_planner, key, &[]));
        }
    }

    #[test]
    fn codex_keeps_its_last_turn() {
        let turn = |approval: &str, sandbox: Value| {
            json!({"type":"turn_context","timestamp":"2026-12-31T11:00:00.5Z","payload":{
                "cwd":"/w","model":"gpt-x","effort":"high","approval_policy":approval,
                "sandbox_policy":sandbox,"approvals_reviewer":"user"}})
        };
        let woken = |line: &str, turns: &[Value]| now(ProviderId::Codex, line, turns);
        let started = "codex --no-daemon resume --yolo -m old -c model=a -c x=1 \
            -c=approval_policy=never --config=\"sandbox_mode\"=danger-full-access \
            -c sandbox_workspace_write={network_access=true} -c approvals_reviewer=auto_review \
            -c model_reasoning_effort=low --add-dir -a -C /w --search id";
        let turns = [
            turn("never", json!({"type":"danger-full-access"})),
            turn(
                "on-request",
                json!({"type":"workspace-write","network_access":false,"exclude_slash_tmp":true}),
            ),
        ];
        let found = woken(started, &turns).unwrap();
        let (front, back) = found.split_once(" -c x=1 ").unwrap();
        assert_eq!(back, "-C /w --search id");
        let begin = "codex --no-daemon resume -a on-request -s workspace-write -c ";
        let mut set: Vec<_> = front.strip_prefix(begin).unwrap().split(" -c ").collect();
        set.sort_unstable();
        assert_eq!(
            set,
            [
                "approvals_reviewer=user",
                "model=gpt-x",
                "model_reasoning_effort=high",
                "sandbox_workspace_write.exclude_slash_tmp=true",
                "sandbox_workspace_write.network_access=false",
                "sandbox_workspace_write.writable_roots=[]",
            ]
        );
        let last = turn("never", json!({"type":"read-only"}));
        assert!(sleeps(ProviderId::Codex, &last, None));
        assert!(sleeps(
            ProviderId::Codex,
            &last,
            Some("2026-12-31T11:00:00.4Z")
        ));
        assert!(!sleeps(
            ProviderId::Codex,
            &last,
            Some("2026-12-31T11:00:00.6Z")
        ));
        // Without a reviewer it is the user.
        let mut plans = last.clone();
        plans["payload"]["collaboration_mode"] = json!({"mode":"plan"});
        plans["payload"]["approvals_reviewer"] = Value::Null;
        assert_eq!(
            woken("codex resume -m old id", &[plans.clone()]).unwrap(),
            "codex resume -a never -s read-only -c approvals_reviewer=user -c model=gpt-x \
             -c plan_mode_reasoning_effort=high id"
        );
        // Its effort while it plans is not the one that it has otherwise, and it has both.
        plans["payload"]["effort"] = "xhigh".into();
        let line = "codex resume -c plan_mode_reasoning_effort=low id";
        for turns in [[last.clone(), plans.clone()], [plans, last.clone()]] {
            let found = woken(line, &turns).unwrap();
            assert!(found.contains(" model_reasoning_effort=high"), "{found}");
            let planning = " plan_mode_reasoning_effort=xhigh";
            assert!(found.contains(planning), "{found}");
            assert!(!found.contains("=low"), "{found}");
        }
        let root = json!({"path":{"type":"special","value":{"kind":"root"}},"access":"read"});
        let path = |path: &str, access: &str| json!({"path":{"path":path},"access":access});
        let special =
            |kind: &str| json!({"path":{"type":"special","value":{"kind":kind}},"access":"write"});
        let with_profile = |line: &str, network: &str, entries: Vec<Value>| {
            let limits = json!({"type":"workspace-write","writable_roots":["/w x"],
                "exclude_slash_tmp":true,"exclude_tmpdir_env_var":false});
            let mut turn = turn("on-request", limits);
            turn["payload"]["permission_profile"] = json!({"type":"managed","network":network,
                "file_system":{"type":"restricted","entries":entries}});
            woken(line, &[turn])
        };
        let line = "codex resume -C /w --add-dir /w2 id";
        let tmp = special("tmpdir");
        let usual = [
            root.clone(),
            path("/w", "write"),
            path("/w x", "write"),
            tmp.clone(),
            path("/w/.git", "read"),
        ]
        .to_vec();
        let found = with_profile(line, "restricted", usual.clone()).unwrap();
        assert!(found.contains("sandbox_workspace_write.writable_roots=[\"/w x\"]"));
        assert!(
            !found.contains("/w2"),
            "it could write there again: {found}"
        );
        assert!(with_profile(line, "enabled", usual.clone()).is_err());
        // None of these limits could be given back.
        for more in [
            path("/w/secret", "read"),
            path("/s", "none"),
            path("/s/.git", "read"),
            // Or it could write less than before.
            path("/s", "write"),
            special("slash_tmp"),
        ] {
            let entries = [usual.clone(), vec![more]].concat();
            assert!(with_profile(line, "restricted", entries).is_err());
        }
        // With any of these missing it could write more than before.
        for i in 0..4 {
            let mut entries = usual.clone();
            entries.remove(i);
            assert!(with_profile(line, "restricted", entries).is_err(), "{i}");
        }
        // Its folder is another one, or there is a grant that the turn does not name.
        for other in [
            "codex resume id",
            "codex resume -C /v id",
            "codex resume -C /w -c default_permissions=mine id",
            "codex resume -C /w -c permissions.mine.network=true id",
        ] {
            assert!(
                with_profile(other, "restricted", usual.clone()).is_err(),
                "{other}"
            );
        }
        let mut profile = last.clone();
        profile["payload"]["permission_profile"] = json!({"file_system":{"read":["/only"]}});
        for turns in [
            vec![],
            vec![profile],
            vec![turn("a-new-one", json!({"type":"read-only"}))],
            vec![turn("never", json!({"type":"a-new-one"}))],
            vec![turn("never", json!({"type":"read-only","only":["/w"]}))],
            vec![turn("never", json!({"type":"read-only","reads_all":false}))],
            vec![turn(
                "never",
                json!({"type":"workspace-write","writable_roots":[{}]}),
            )],
        ] {
            assert!(woken("codex resume -C /w id", &turns).is_err(), "{turns:?}");
        }
    }
}
