//! What the user has chosen since the agent was started: the model, how hard it thinks,
//! and what it may do without asking. The options of the start must not take that back.
use std::io::BufRead;

use chrono::{DateTime, Utc};
use memchr::memmem;
use serde::Deserialize;
use serde_json::Value;

use super::{Part, parts};
use crate::ProviderId;

const UNKNOWN: &str = "what it may do without asking is not known";

/// What is known besides the transcript.
#[derive(Debug, Clone, Copy, Default)]
pub struct Known {
    pub begun: Option<DateTime<Utc>>,
    /// When something was last done that may have changed its mode. Some agents do not
    /// note that, or only with the next turn.
    pub mode_key: Option<DateTime<Utc>>,
    /// It has ended. So long was its transcript before that.
    pub ended_at: Option<u64>,
}

/// `argv` as it has to be now. `lines` is the transcript. Claude notes the last changes
/// only when it ends, so this is right once the process is gone. Before that it tells
/// whether it can be known at all.
pub fn as_it_was(
    provider: ProviderId,
    argv: &[String],
    known: Known,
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
    /// The last mode that is noted, and where.
    mode: Option<(u64, String)>,
    effort: Option<String>,
    /// What `/model` was told, or an empty word if the user has chosen from its list.
    chosen: Option<String>,
    /// The models that have answered since its start.
    used: Vec<String>,
    /// The command that has not been answered yet.
    command: String,
}

impl Claude {
    fn line(&mut self, at: u64, line: &[u8], begun: Option<DateTime<Utc>>) {
        let Ok(head) = serde_json::from_slice::<Head>(line) else {
            return;
        };
        let is_since = (head.timestamp).is_some_and(|at| begun.is_none_or(|begun| at >= begun));
        match head.kind.as_str() {
            "permission-mode" => self.mode = head.permission_mode.map(|mode| (at, mode)),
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

fn claude(command: &mut Command, known: Known, lines: impl BufRead) -> Result<(), String> {
    let mut now = Claude::default();
    let wanted = [
        "\"permission-mode\"",
        "\"assistant\"",
        "<command-name>",
        "<local-command-stdout>",
    ];
    let mut size = 0;
    let lines = Counted(lines, &mut size);
    each_line(lines, &wanted, |at, line| now.line(at, line, known.begun))?;
    let (_, mode) = now.mode.ok_or(UNKNOWN)?;
    let mode = match mode.as_str() {
        // Older versions do not know the other name.
        "default" | "manual" => "default",
        "acceptEdits" => "acceptEdits",
        "auto" => "auto",
        "bypassPermissions" => "bypassPermissions",
        "dontAsk" => "dontAsk",
        "plan" => "plan",
        _ => return Err(UNKNOWN.into()),
    };
    // At its end Claude always notes something, and its mode if that was changed. If
    // it was killed instead, the mode may have been another one, so it has to ask.
    let was_killed = known.ended_at.is_some_and(|before| size <= before);
    let mode = match mode {
        "plan" => "plan",
        _ if was_killed => "default",
        mode => mode,
    };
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

/// Counts what is read.
struct Counted<'a, R>(R, &'a mut u64);

impl<R: BufRead> std::io::Read for Counted<'_, R> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let size = self.0.read(into)?;
        *self.1 += size as u64;
        Ok(size)
    }
}

impl<R: BufRead> BufRead for Counted<'_, R> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.0.fill_buf()
    }
    fn consume(&mut self, size: usize) {
        *self.1 += size as u64;
        self.0.consume(size);
    }
}

/// The name of a setting of Codex, without quotes and what is below it.
fn setting(value: &str) -> &str {
    let name = value.split(['=', '.']).next().unwrap_or_default();
    name.trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'')
}

/// Codex notes with each turn what it had. By itself it does not bring all of that back:
/// a sandbox can be gone then.
fn codex(command: &mut Command, known: Known, lines: impl BufRead) -> Result<(), String> {
    let mut last = None;
    each_line(lines, &["\"turn_context\""], |_, line| {
        let record: Option<Value> = serde_json::from_slice(line).ok();
        last = record
            .filter(|r| r["type"] == "turn_context")
            .or(last.take());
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
            ("network_access" | "exclude_tmpdir_env_var" | "exclude_slash_tmp", Value::Bool(_))
                if sandbox == "workspace-write" =>
            {
                settings.push((format!("sandbox_workspace_write.{name}"), value.to_string()));
            }
            ("writable_roots", Value::Array(roots)) if sandbox == "workspace-write" => {
                if !roots.is_empty() {
                    settings.push((format!("sandbox_workspace_write.{name}"), value.to_string()));
                }
            }
            (_, Value::Bool(false)) => {}
            // It may be a limit that would be gone.
            _ => return Err(UNKNOWN.into()),
        }
    }
    // Neither can a profile be given back that keeps it from reading something.
    let profile = &turn["permission_profile"];
    let entries = profile["file_system"]["entries"].as_array();
    let is_plain = matches!(
        profile["type"].as_str(),
        None | Some("managed" | "disabled")
    ) && (entries.into_iter().flatten())
        .all(|entry| matches!(entry["access"].as_str(), Some("read" | "write")));
    if !is_plain {
        return Err(UNKNOWN.into());
    }
    command.take(&["-a", "--ask-for-approval", "-s", "--sandbox"]);
    command.take(&["--yolo", "--dangerously-bypass-approvals-and-sandbox"]);
    command.take(&["--approve-for-me"]);
    let mut gone = vec![
        "approval_policy",
        "approvals_reviewer",
        "sandbox_mode",
        "sandbox_workspace_write",
        // While it plans, that is another one. It brings that back by itself.
        "model_reasoning_effort",
    ];
    if let Some(model) = turn["model"].as_str().filter(|name| is_name(name)) {
        command.take(&["-m", "--model"]);
        gone.push("model");
        settings.push(("model".into(), model.to_owned()));
    }
    let plans = turn["collaboration_mode"]["mode"] == "plan";
    let effort = turn["effort"]
        .as_str()
        .filter(|name| is_name(name) && !plans);
    if let Some(effort) = effort {
        settings.push(("model_reasoning_effort".into(), effort.to_owned()));
    }
    let is_config = |part: &Part| ["-c", "--config"].contains(&part.flag.as_str());
    (command.parts).retain(|part| !(is_config(part) && gone.contains(&setting(&part.value))));
    let resume = |part: &Part| part.words == ["resume"];
    let at = command.parts.iter().position(resume).ok_or(UNKNOWN)? + 1;
    for (name, value) in settings.iter().rev() {
        command.add(at, &["-c", &format!("{name}={value}")]);
    }
    command.add(at, &["-a", approval, "-s", sandbox]);
    Ok(())
}

/// It notes the model of each turn, and does not bring it back by itself. Its mode is
/// noted nowhere.
fn agy(command: &mut Command, known: Known, lines: impl BufRead) -> Result<(), String> {
    #[derive(Deserialize)]
    struct Step {
        model: Option<Value>,
        #[serde(default)]
        tool_calls: Vec<Call>,
    }
    #[derive(Deserialize)]
    struct Call {
        #[serde(default)]
        name: String,
    }
    let mut named = None;
    let mut has_planned = false;
    each_line(lines, &["\"model\"", "_plan_mode"], |_, line| {
        let Ok(step) = serde_json::from_slice::<Step>(line) else {
            return;
        };
        has_planned |= step
            .tool_calls
            .iter()
            .any(|c| c.name.ends_with("_plan_mode"));
        if let Some(Value::String(model)) = step.model.filter(|m| m.as_str().is_some_and(is_name)) {
            named = Some(model);
        }
    })?;
    if known.mode_key.is_some() || has_planned {
        return Err("its mode may have been changed, and agy does not note that".into());
    }
    if let Some(model) = named {
        // The name says how hard it thinks. With both, agy takes neither.
        command.take(&["-model", "--model", "-effort", "--effort"]);
        command.add(0, &["--model", &model]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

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
    fn claude_has_to_ask_after_it_was_killed() {
        let argv = ["claude", "--dangerously-skip-permissions"].map(String::from);
        let before = format!("{}\n", mode("bypassPermissions"));
        let woken = |before: &str, more: &str| {
            let known = Known {
                ended_at: Some(before.len() as u64),
                ..Default::default()
            };
            let file = format!("{before}{more}");
            let argv = as_it_was(ProviderId::Claude, &argv, known, file.as_bytes()).unwrap();
            argv.last().unwrap().clone()
        };
        // It has noted something at its end, and no other mode.
        assert_eq!(woken(&before, "{}\n"), "bypassPermissions");
        assert_eq!(woken(&before, &mode("plan").to_string()), "plan");
        assert_eq!(woken(&before, ""), "default");
        assert_eq!(woken(&mode("plan").to_string(), ""), "plan");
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
        check(haiku, vec![], "--model haiku --effort high ");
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
    fn agy_keeps_the_model_of_its_last_turn() {
        let used = |model: &str| json!({"type":"x","model":model});
        let line = "agy -model=old --sandbox --effort high --resume id";
        let check = |records: &[Value]| now(ProviderId::Agy, line, records).unwrap();
        let is = "agy --model new-low --sandbox --resume id";
        assert_eq!(
            check(&[used("old"), used("new-low"), json!({"model":1})]),
            is
        );
        assert_eq!(check(&[]), line);
        let record = used("new");
        assert!(sleeps(ProviderId::Agy, &record, None));
        assert!(!sleeps(
            ProviderId::Agy,
            &record,
            Some("2026-12-31T11:00:00Z")
        ));
        let plans = json!({"tool_calls":[{"name":"enter_plan_mode"}]});
        assert!(!sleeps(ProviderId::Agy, &plans, None));
    }

    #[test]
    fn codex_keeps_its_last_turn() {
        let turn = |approval: &str, sandbox: Value| {
            json!({"type":"turn_context","timestamp":"2026-12-31T11:00:00.5Z","payload":{
                "model":"gpt-x","effort":"high","approval_policy":approval,
                "sandbox_policy":sandbox,"approvals_reviewer":"user"}})
        };
        let woken = |line: &str, turns: &[Value]| now(ProviderId::Codex, line, turns);
        let started = "codex --no-daemon resume --yolo -m old -c model=a -c x=1 \
            -c=approval_policy=never --config=\"sandbox_mode\"=danger-full-access \
            -c sandbox_workspace_write={network_access=true} -c approvals_reviewer=auto_review \
            -c model_reasoning_effort=low --add-dir -a --search id";
        let turns = [
            turn("never", json!({"type":"danger-full-access"})),
            turn(
                "on-request",
                json!({"type":"workspace-write","network_access":false,"exclude_slash_tmp":true}),
            ),
        ];
        let found = woken(started, &turns).unwrap();
        let (front, back) = found.split_once(" -c x=1 ").unwrap();
        assert_eq!(back, "--add-dir -a --search id");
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
        // Its effort while it plans is not the one that it has otherwise. Without a
        // reviewer it is the user.
        let mut plans = last.clone();
        plans["payload"]["collaboration_mode"] = json!({"mode":"plan"});
        plans["payload"]["approvals_reviewer"] = Value::Null;
        assert_eq!(
            woken(
                "codex resume -m old -c model_reasoning_effort=low id",
                &[plans]
            )
            .unwrap(),
            "codex resume -a never -s read-only -c approvals_reviewer=user -c model=gpt-x id"
        );
        let mut profile = last.clone();
        profile["payload"]["permission_profile"] =
            json!({"type":"managed","file_system":{"entries":[{"access":"none"}]}});
        for turns in [
            vec![],
            vec![profile],
            vec![turn("a-new-one", json!({"type":"read-only"}))],
            vec![turn("never", json!({"type":"a-new-one"}))],
            vec![turn("never", json!({"type":"read-only","only":["/w"]}))],
        ] {
            assert!(woken("codex resume id", &turns).is_err(), "{turns:?}");
        }
    }
}
