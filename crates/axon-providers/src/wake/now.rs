//! What the user has chosen since the agent was started: the model, how hard it thinks,
//! and what it may do without asking. The options of the start must not take that back.
use std::io::BufRead;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::ProviderId;

/// `argv` as it has to be now. `lines` is the transcript. Claude notes the last changes
/// only when it ends, so this is right once the process is gone. Before that it tells
/// whether it can be known at all. `mode_key` is when a key was last pressed that may
/// change the mode, which some agents do not note, or only with the next turn.
pub fn as_it_was(
    provider: ProviderId,
    argv: &[String],
    begun: Option<DateTime<Utc>>,
    mode_key: Option<DateTime<Utc>>,
    lines: impl BufRead,
) -> Result<Vec<String>, String> {
    match provider {
        ProviderId::Claude => claude(argv, begun, lines),
        ProviderId::Codex => codex(argv, mode_key, lines),
        ProviderId::Agy => agy(argv, mode_key, lines),
        _ => Ok(argv.to_vec()),
    }
}

/// Takes these options with their values out of `argv`. Returns the last value.
fn take(argv: &mut Vec<String>, flags: &[&str], has_value: bool) -> Option<String> {
    let mut last = None;
    let mut at = 1;
    while at < argv.len() {
        let (flag, value) = match argv[at].split_once('=') {
            Some((flag, value)) if flag.starts_with('-') => (flag, Some(value.to_owned())),
            _ => (argv[at].as_str(), None),
        };
        if !flags.contains(&flag) {
            at += 1;
            continue;
        }
        let is_apart = has_value && value.is_none() && at + 1 < argv.len();
        let next = is_apart.then(|| argv[at + 1].clone());
        last = Some(value.or(next).unwrap_or_default());
        argv.drain(at..=at + usize::from(is_apart));
    }
    last
}

fn add(argv: &mut Vec<String>, at: usize, words: &[&str]) {
    argv.splice(at..at, words.iter().map(|word| (*word).to_owned()));
}

/// A name that can stand in a command.
fn is_name(word: &str) -> bool {
    word.starts_with(|c: char| c.is_ascii_alphanumeric())
        && word.len() < 100
        && (word.bytes()).all(|b| b.is_ascii_alphanumeric() || b"-_.:/[]@".contains(&b))
}

fn records(lines: impl BufRead, parts: &[&str]) -> impl Iterator<Item = Value> {
    let parts: Vec<Vec<u8>> = parts.iter().map(|p| p.as_bytes().to_vec()).collect();
    lines
        .split(b'\n')
        .map_while(Result::ok)
        .filter(move |line| {
            (parts.iter()).any(|part| line.windows(part.len()).any(|w| w == part.as_slice()))
        })
        .filter_map(|line| serde_json::from_slice(&line).ok())
}

const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

fn claude(
    argv: &[String],
    begun: Option<DateTime<Utc>>,
    lines: impl BufRead,
) -> Result<Vec<String>, String> {
    let mut mode = None;
    let mut effort = None;
    // What `/model` was told, or an empty word if the user has chosen from its list.
    let mut chosen: Option<String> = None;
    let mut used: Vec<String> = Vec::new();
    let mut command = String::new();
    for record in records(
        lines,
        &["permission-mode", "\"assistant\"", "command-", "<command"],
    ) {
        let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
        let is_since = || {
            let at = DateTime::parse_from_rfc3339(record["timestamp"].as_str()?).ok()?;
            Some(begun.is_none_or(|begun| at >= begun))
        };
        match record["type"].as_str() {
            Some("permission-mode") => mode = Some(text(&record["permissionMode"])),
            Some("assistant") if record["isSidechain"] != true => {
                let named = [&record["requestedModel"], &record["message"]["model"]];
                let model = named.into_iter().find_map(Value::as_str).unwrap_or("<");
                // Claude itself has written the others, such as errors.
                if model.starts_with('<') {
                    continue;
                }
                if let Some(level) = record["effort"].as_str() {
                    effort = Some(level.to_owned());
                }
                if is_since() == Some(true) && used.last().is_none_or(|last| last != model) {
                    used.push(model.to_owned());
                }
            }
            Some("user") => {
                let content = record["message"]["content"].as_str().unwrap_or_default();
                if content.starts_with("<command-name>") {
                    command = crate::claude::command_of(content);
                    continue;
                }
                let Some(answer) = content.strip_prefix("<local-command-stdout>") else {
                    continue;
                };
                let command = std::mem::take(&mut command);
                let (name, value) = command.split_once(' ').unwrap_or((&command, ""));
                match name {
                    // It may have been asked whether to, and has said no.
                    "/model" if answer.starts_with("Set model") && is_since() == Some(true) => {
                        chosen = Some(value.trim().to_owned());
                    }
                    "/effort" if EFFORTS.contains(&value.trim()) => {
                        effort = Some(value.trim().to_owned());
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    let mode = match mode.as_deref() {
        Some("default" | "manual") => "default",
        Some("acceptEdits") => "acceptEdits",
        Some("auto") => "auto",
        Some("bypassPermissions") => "bypassPermissions",
        Some("dontAsk") => "dontAsk",
        Some("plan") => "plan",
        _ => return Err("what it may do without asking is not known".into()),
    };
    let mut argv = argv.to_vec();
    take(&mut argv, &["--permission-mode"], true);
    add(&mut argv, 1, &["--permission-mode", mode]);
    // The user can still go back to that, but it does not begin with it.
    if take(&mut argv, &["--dangerously-skip-permissions"], false).is_some() {
        take(&mut argv, &["--allow-dangerously-skip-permissions"], false);
        add(&mut argv, 1, &["--allow-dangerously-skip-permissions"]);
    }
    if let Some(effort) = effort.filter(|level| EFFORTS.contains(&level.as_str())) {
        take(&mut argv, &["--effort"], true);
        add(&mut argv, 1, &["--effort", &effort]);
    }
    // Without the option Claude goes on with the model that has answered last. While
    // Haiku plans, that is another one, and it would stay with that.
    let given = take(&mut argv, &["--model"], true);
    let has_two = |name: &str| name.contains("haiku") || name.contains("plan");
    let model = match (chosen, given) {
        (Some(chosen), _) => is_name(&chosen).then_some(chosen),
        (None, Some(given)) if used.len() > 1 && !has_two(&given) => None,
        (None, given) => given,
    };
    if let Some(model) = model {
        add(&mut argv, 1, &["--model", &model]);
    }
    Ok(argv)
}

/// Codex notes with each turn what it had. By itself it does not bring all of that back:
/// a sandbox can be gone then.
fn codex(
    argv: &[String],
    mode_key: Option<DateTime<Utc>>,
    lines: impl BufRead,
) -> Result<Vec<String>, String> {
    let is_turn = |record: &Value| record["type"] == "turn_context";
    let turn = records(lines, &["turn_context"])
        .filter(is_turn)
        .last()
        .ok_or("what it may do without asking is not known")?;
    let at = DateTime::parse_from_rfc3339(turn["timestamp"].as_str().unwrap_or_default());
    if mode_key.is_some_and(|key| at.is_err() || at.is_ok_and(|at| key >= at)) {
        return Err("its mode may have been changed since its last turn".into());
    }
    let turn = &turn["payload"];
    let one_of = |value: &Value, known: &[&'static str]| {
        let value = value.as_str().unwrap_or_default();
        let found = known.iter().find(|known| **known == value);
        found
            .copied()
            .ok_or("what it may do without asking is not known")
    };
    let approval = one_of(&turn["approval_policy"], &["on-request", "never"])?;
    let sandbox = one_of(
        &turn["sandbox_policy"]["type"],
        &["read-only", "workspace-write", "danger-full-access"],
    )?;
    let reviewer = match &turn["approvals_reviewer"] {
        Value::Null => None,
        value => Some(one_of(value, &["user", "auto_review"])?),
    };
    let mut argv = argv.to_vec();
    take(&mut argv, &["-a", "--ask-for-approval"], true);
    take(&mut argv, &["-s", "--sandbox"], true);
    take(
        &mut argv,
        &[
            "--yolo",
            "--dangerously-bypass-approvals-and-sandbox",
            "--approve-for-me",
        ],
        false,
    );
    let mut settings = Vec::new();
    if let Some(model) = turn["model"].as_str().filter(|name| is_name(name)) {
        take(&mut argv, &["-m", "--model"], true);
        settings.push(("model", model.to_owned()));
    }
    // While it plans, that is another one.
    let plans = turn["collaboration_mode"]["mode"] == "plan";
    let effort = turn["effort"]
        .as_str()
        .filter(|name| is_name(name) && !plans);
    if let Some(effort) = effort {
        settings.push(("model_reasoning_effort", effort.to_owned()));
    }
    settings.extend(reviewer.map(|who| ("approvals_reviewer", who.to_owned())));
    if let Some(network) = turn["sandbox_policy"]["network_access"].as_bool() {
        let name = "sandbox_workspace_write.network_access";
        settings.push((name, network.to_string()));
    }
    let is_set = |word: &str| {
        let name = word.split('=').next().unwrap_or_default().trim();
        settings.iter().any(|(set, _)| *set == name)
            || ["approval_policy", "sandbox_mode"].contains(&name)
    };
    let mut at = 1;
    while at + 1 < argv.len() {
        let is_old = ["-c", "--config"].contains(&argv[at].as_str()) && is_set(&argv[at + 1]);
        match is_old {
            true => drop(argv.drain(at..=at + 1)),
            false => at += 1,
        }
    }
    argv.retain(|word| !word.strip_prefix("--config=").is_some_and(is_set));
    // After `codex resume`.
    let settings: Vec<String> = (settings.iter())
        .flat_map(|(name, value)| ["-c".to_owned(), format!("{name}={value}")])
        .collect();
    argv.splice(2..2, settings);
    add(&mut argv, 2, &["-a", approval, "-s", sandbox]);
    Ok(argv)
}

/// It notes the model of each turn, and does not bring it back by itself. Its mode is
/// noted nowhere.
fn agy(
    argv: &[String],
    mode_key: Option<DateTime<Utc>>,
    lines: impl BufRead,
) -> Result<Vec<String>, String> {
    let mut named = None;
    let mut has_planned = false;
    for record in records(lines, &["\"model\"", "enter_plan_mode"]) {
        let calls = record["tool_calls"].as_array().into_iter().flatten();
        has_planned |= calls
            .into_iter()
            .any(|call| call["name"] == "enter_plan_mode");
        let model = record["model"].as_str().filter(|name| is_name(name));
        named = model.map(str::to_owned).or(named);
    }
    if mode_key.is_some() || has_planned {
        return Err("its mode may have been changed, and agy does not note that".into());
    }
    let mut argv = argv.to_vec();
    if let Some(model) = named {
        // The name says how hard it thinks. With both, agy takes neither.
        take(
            &mut argv,
            &["-model", "--model", "-effort", "--effort"],
            true,
        );
        add(&mut argv, 1, &["--model", &model]);
    }
    Ok(argv)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn now(provider: ProviderId, line: &str, records: &[Value]) -> Result<String, String> {
        let argv: Vec<String> = line.split(' ').map(str::to_owned).collect();
        let file: String = records.iter().map(|record| format!("{record}\n")).collect();
        let begun = "2026-12-31T10:00:00Z".parse().ok();
        Ok(as_it_was(provider, &argv, begun, None, file.as_bytes())?.join(" "))
    }

    /// Whether it can sleep after a key that may have changed its mode.
    fn sleeps(provider: ProviderId, record: &Value, key: Option<&str>) -> bool {
        let argv = ["x", "y", "z"].map(String::from);
        let key = key.map(|at| at.parse().unwrap());
        as_it_was(provider, &argv, None, key, record.to_string().as_bytes()).is_ok()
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
            json!({"type":"turn_context","payload":{"model":"gpt-x","effort":"high",
                "approval_policy":approval,"sandbox_policy":sandbox,"approvals_reviewer":"user"}})
        };
        let started = "codex resume --yolo -m old -c model=a -c x=1 --config=approval_policy=never --search id";
        let records = [
            turn("never", json!({"type":"danger-full-access"})),
            turn(
                "on-request",
                json!({"type":"workspace-write","network_access":false}),
            ),
        ];
        assert_eq!(
            now(ProviderId::Codex, started, &records).unwrap(),
            "codex resume -a on-request -s workspace-write -c model=gpt-x \
             -c model_reasoning_effort=high -c approvals_reviewer=user \
             -c sandbox_workspace_write.network_access=false -c x=1 --search id"
        );
        let mut last = turn("never", json!({"type":"read-only"}));
        last["timestamp"] = "2026-12-31T11:00:00.5Z".into();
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
        // Its effort while it plans is not the one that it has otherwise.
        last["payload"]["collaboration_mode"] = json!({"mode":"plan"});
        let plans = now(ProviderId::Codex, "codex resume -m old id", &[last]).unwrap();
        assert_eq!(
            plans,
            "codex resume -a never -s read-only -c model=gpt-x -c approvals_reviewer=user id"
        );
        for records in [
            vec![],
            vec![turn("a-new-one", json!({"type":"read-only"}))],
            vec![turn("never", json!({"type":"a-new-one"}))],
        ] {
            assert!(now(ProviderId::Codex, started, &records).is_err());
        }
    }
}
