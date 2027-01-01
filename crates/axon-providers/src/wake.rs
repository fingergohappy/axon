//! How an agent that was ended to free its memory is started again: with the options
//! that it had, and in the conversation that it had.
use crate::{ProviderId, detect::provider_command_index, valid_native_session_id};

mod now;
pub use now::{Known, as_it_was};

/// What the user has started, without what only concerns the start of the conversation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Again {
    pub argv: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Takes {
    Nothing,
    One,
    /// The next word unless that is another option.
    Maybe,
    /// All words up to the next option.
    Many,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    Keep,
    /// It has done its work, or says which conversation it was.
    Drop,
    /// It would not be the same agent again.
    Refuse,
}

use Takes::*;
use Then::*;

fn option(provider: ProviderId, flag: &str) -> Option<(Takes, Then)> {
    Some(match provider {
        ProviderId::Claude => match flag {
            "--model"
            | "--fallback-model"
            | "--agent"
            | "--agents"
            | "--system-prompt"
            | "--system-prompt-file"
            | "--append-system-prompt"
            | "--append-system-prompt-file"
            | "--permission-mode"
            | "--settings"
            | "--setting-sources"
            | "--effort"
            | "--autocompact"
            | "--plugin-dir"
            | "--plugin-url"
            | "--debug-file"
            | "--system-prompt-snapshot"
            | "--remote-control-session-name-prefix" => (One, Keep),
            "--add-dir"
            | "--allowedTools"
            | "--allowed-tools"
            | "--disallowedTools"
            | "--disallowed-tools"
            | "--betas"
            | "--mcp-config"
            | "--tools"
            | "--channels"
            | "--dangerously-load-development-channels" => (Many, Keep),
            "-d" | "--debug" | "--remote-control" | "--prompt-suggestions" => (Maybe, Keep),
            "--allow-dangerously-skip-permissions"
            | "--dangerously-skip-permissions"
            | "--ax-screen-reader"
            | "--bare"
            | "--brief"
            | "--chrome"
            | "--no-chrome"
            | "--disable-slash-commands"
            | "--ide"
            | "--restricted"
            | "--safe-mode"
            | "--strict-mcp-config"
            | "--verbose"
            | "--exclude-dynamic-system-prompt-sections" => (Nothing, Keep),
            "-c" | "--continue" | "--fork-session" => (Nothing, Drop),
            "-r" | "--resume" | "--from-pr" => (Maybe, Drop),
            // The conversation keeps its name, which the user may have changed.
            "--session-id" | "-n" | "--name" => (One, Drop),
            "--file" => (Many, Drop),
            "-p"
            | "--print"
            | "--bg"
            | "--background"
            | "--cloud"
            | "--environment"
            | "--desktop"
            | "-w"
            | "--worktree"
            | "--tmux"
            | "--teleport"
            | "--no-session-persistence" => (Nothing, Refuse),
            _ => return None,
        },
        ProviderId::Codex => match flag {
            "-c" | "--config" | "--enable" | "--disable" | "-m" | "--model"
            | "--local-provider" | "-p" | "--profile" | "-s" | "--sandbox" | "--add-dir" | "-a"
            | "--ask-for-approval" => (One, Keep),
            "--strict-config"
            | "--oss"
            | "--approve-for-me"
            | "--dangerously-bypass-approvals-and-sandbox"
            | "--yolo"
            | "--dangerously-bypass-hook-trust"
            | "--search"
            | "--no-alt-screen"
            | "--no-daemon" => (Nothing, Keep),
            "--last" | "--all" | "--include-non-interactive" => (Nothing, Drop),
            "-i" | "--image" => (Many, Drop),
            "-C" | "--cd" => (One, Drop),
            "--remote" | "--remote-auth-token-env" | "--cloud" | "--env" | "--worktree" => {
                (Nothing, Refuse)
            }
            _ => return None,
        },
        // Go takes one dash like two.
        ProviderId::Agy => match flag.strip_prefix("--").unwrap_or(&flag[1..]) {
            "add-dir" | "agent" | "effort" | "log-file" | "mode" | "model" | "project"
            | "settings" => (One, Keep),
            "dangerously-skip-permissions"
            | "no-server"
            | "server"
            | "sandbox"
            | "remote-control" => (Nothing, Keep),
            "c" | "continue" | "new-project" => (Nothing, Drop),
            "conversation" | "r" | "resume" | "i" | "prompt-interactive" => (One, Drop),
            "p" | "print" | "prompt" | "hub" | "hub-port" | "remote-agent" => (Nothing, Refuse),
            _ => return None,
        },
        ProviderId::Pi => match flag {
            // The conversation has its own, which the user may have changed.
            "--provider" | "--model" | "--thinking" => (One, Drop),
            "--system-prompt"
            | "--append-system-prompt"
            | "--session-dir"
            | "--agent-dir"
            | "--models"
            | "--tools"
            | "-t"
            | "--exclude-tools"
            | "-xt"
            | "--extension"
            | "-e"
            | "--skill"
            | "--prompt-template"
            | "--theme"
            | "--use-theme"
            | "--tui-mode"
            | "--mcp-config"
            | "--mcp-project-servers" => (One, Keep),
            "--no-tools"
            | "-nt"
            | "--no-builtin-tools"
            | "-nbt"
            | "--no-extensions"
            | "-ne"
            | "--no-mcp"
            | "--no-skills"
            | "-ns"
            | "--no-prompt-templates"
            | "-np"
            | "--no-themes"
            | "--no-context-files"
            | "-nc"
            | "--verbose"
            | "--approve"
            | "-a"
            | "--no-approve"
            | "-na"
            | "--offline" => (Nothing, Keep),
            "--continue" | "-c" | "--resume" | "-r" => (Nothing, Drop),
            "--session" | "--session-id" | "--fork" | "--name" | "-n" => (One, Drop),
            "--api-key" | "--no-session" | "--print" | "-p" | "--mode" | "--export"
            | "--list-models" => (Nothing, Refuse),
            _ => return None,
        },
        ProviderId::OpenCode => return None,
    })
}

/// An option with what belongs to it, or a word on its own.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Part {
    /// Empty for a word.
    flag: String,
    /// The first value of the option.
    value: String,
    words: Vec<String>,
}

/// `args` is what `again` has let through, so every option is known, or has no value.
fn parts(provider: ProviderId, args: &[String]) -> Vec<Part> {
    let mut all = Vec::new();
    let mut words = args.iter().peekable();
    while let Some(word) = words.next() {
        if !word.starts_with('-') || word.len() == 1 {
            all.push(Part {
                words: vec![word.clone()],
                ..Default::default()
            });
            continue;
        }
        let (flag, value) = match word.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_owned())),
            None => (word.as_str(), None),
        };
        let takes = option(provider, flag).map_or(Nothing, |(takes, _)| takes);
        let mut own = vec![word.clone()];
        if value.is_none() {
            own.extend(values(takes, &mut words).into_iter().cloned());
        }
        all.push(Part {
            flag: flag.to_owned(),
            value: value.or(own.get(1).cloned()).unwrap_or_default(),
            words: own,
        });
    }
    all
}

/// The words that belong to an option.
fn values<'a>(
    takes: Takes,
    words: &mut std::iter::Peekable<std::slice::Iter<'a, String>>,
) -> Vec<&'a String> {
    let mut next_word = || words.next_if(|next| !next.starts_with('-'));
    match takes {
        Nothing => vec![],
        Maybe => next_word().into_iter().collect(),
        Many => std::iter::from_fn(next_word).collect(),
        One => words.next().into_iter().collect(),
    }
}

/// Whether it may hold a password or a token, which must not be stored.
fn may_be_secret(flag: &str, value: &str) -> bool {
    let value = value.trim_start();
    match flag {
        // A path is none. Of what is given inline, only these are known to be harmless.
        "--settings" | "-settings" if value.starts_with('{') => {
            let harmless = [
                "trustedWorkspaces",
                "model",
                "theme",
                "effortLevel",
                "outputStyle",
                "language",
                "alwaysThinkingEnabled",
            ];
            let given: Option<serde_json::Map<String, serde_json::Value>> =
                serde_json::from_str(value).ok();
            given.is_none_or(|all| all.keys().any(|key| !harmless.contains(&key.as_str())))
        }
        "--settings" | "-settings" | "--mcp-config" => value.starts_with(['{', '[']),
        "-c" | "--config" => {
            let name = value.split('=').next().unwrap_or_default();
            let name = name.to_ascii_lowercase();
            [
                "token", "secret", "key", "password", "header", "env", "auth",
            ]
            .iter()
            .any(|part| name.contains(part))
        }
        _ => false,
    }
}

fn program(provider: ProviderId) -> &'static str {
    match provider {
        ProviderId::Claude => "claude",
        ProviderId::Codex => "codex",
        ProviderId::Agy => "agy",
        ProviderId::Pi => "pi",
        ProviderId::OpenCode => "opencode",
    }
}

/// `argv` is that of the agent, not of a shell around it. What cannot be told for
/// sure is refused: nothing is lost by an agent that stays awake.
pub fn again(provider: ProviderId, argv: &[String]) -> Result<Again, String> {
    if provider == ProviderId::OpenCode {
        return Err("OpenCode cannot be put to sleep yet".into());
    }
    // pi writes its title over its command. Only macOS still tells how many words there were,
    // and up to two are `node` and its script.
    let hides = provider == ProviderId::Pi
        && argv
            .split_first()
            .is_some_and(|(title, rest)| title == "pi" && rest.iter().all(String::is_empty));
    if hides && !(cfg!(target_os = "macos") && argv.len() <= 2) {
        return Err("it does not show with which options it was started".into());
    }
    let at = provider_command_index(argv).ok_or("its command is not known")?;
    // At most one interpreter, which the next launch finds by itself, but not its options.
    if at > 1 {
        let option = argv[1].split('=').next().unwrap_or_default();
        return Err(format!("it was started with {option}"));
    }
    // One that was found by its name is found again after an update. The path of an
    // interpreter or of a version is not.
    let called = &argv[at];
    let keeps_path = at == 0
        && called.starts_with('/')
        && called.rsplit('/').next() == Some(program(provider))
        && !["/versions/", "/node_modules/", "/installs/"]
            .iter()
            .any(|part| called.contains(part));
    let mut kept = vec![match keeps_path {
        true => called.clone(),
        false => program(provider).to_owned(),
    }];
    let mut words = argv[at + 1..].iter().peekable();
    let mut is_first = true;
    while let Some(word) = words.next() {
        if word == "--" {
            break;
        }
        if !word.starts_with('-') || word.len() == 1 {
            let is_command = is_first
                && match provider {
                    ProviderId::Codex => matches!(
                        word.as_str(),
                        "agents" | "exec" | "e" | "review" | "queue" | "sandbox" | "debug"
                    ),
                    ProviderId::Claude => matches!(word.as_str(), "agents" | "attach" | "respawn"),
                    ProviderId::Agy => matches!(word.as_str(), "agentview" | "acp" | "server"),
                    _ => false,
                };
            if is_command {
                return Err(format!("it was started with `{word}`"));
            }
            // A prompt, which it has had, or `resume` and its conversation.
            is_first = false;
            continue;
        }
        let (flag, value) = match word.split_once('=') {
            Some((flag, value)) => (flag, Some(value)),
            None => (word.as_str(), None),
        };
        let Some((takes, then)) = option(provider, flag) else {
            // Whether the next word belongs to it cannot be told, nor whether a value
            // is a secret.
            let next_is_word = words.peek().is_some_and(|next| !next.starts_with('-'));
            // `-anever` is `-a never`. Agy has long options with one dash.
            let is_joined =
                provider != ProviderId::Agy && !flag.starts_with("--") && flag.len() > 2;
            if value.is_some() || next_is_word || is_joined {
                return Err(format!("its option {flag} is not known"));
            }
            kept.push(word.clone());
            continue;
        };
        let values = match value {
            Some(_) => vec![],
            None => values(takes, &mut words),
        };
        if value.is_none() && matches!(takes, One | Many) && values.is_empty() {
            return Err(format!("its option {flag} has no value"));
        }
        match then {
            Refuse => return Err(format!("it was started with {flag}")),
            Drop => {}
            Keep => {
                let given = value.into_iter().chain(values.iter().map(|v| v.as_str()));
                if given.into_iter().any(|v| may_be_secret(flag, v)) {
                    return Err(format!("its option {flag} may hold a secret"));
                }
                kept.push(word.clone());
                kept.extend(values.into_iter().cloned());
            }
        }
    }
    Ok(Again { argv: kept })
}

/// The same agent in this conversation. `file` is its transcript.
pub fn resumed(
    provider: ProviderId,
    again: &Again,
    session: &str,
    file: &str,
    folder: &str,
) -> Result<Vec<String>, String> {
    if !valid_native_session_id(session) {
        return Err("its conversation is not known".into());
    }
    let mut argv = again.argv.clone();
    match provider {
        ProviderId::Claude | ProviderId::Agy => {
            argv.extend(["--resume".into(), session.into()]);
        }
        ProviderId::Codex => {
            argv.insert(1, "resume".into());
            // Where it works is also where it may write.
            argv.extend(["-C".into(), folder.into()]);
            argv.push(session.into());
        }
        ProviderId::Pi => {
            // With an ID alone it asks a question if the folder is another one.
            let name = if file.starts_with('/') { file } else { session };
            argv.extend(["--session".into(), name.into()]);
        }
        ProviderId::OpenCode => return Err("OpenCode cannot be put to sleep yet".into()),
    }
    Ok(argv)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_owned).collect()
    }

    fn woken(provider: ProviderId, line: &str) -> Result<String, String> {
        let again = again(provider, &words(line))?;
        Ok(resumed(provider, &again, "id-1", "/s/id-1.jsonl", "/w")?.join(" "))
    }

    #[test]
    fn the_options_stay_and_the_first_prompt_does_not() {
        use ProviderId::*;
        for (provider, line, now) in [
            (Claude, "claude", "claude --resume id-1"),
            // Without it, it would stop at a question about the folder.
            (
                Agy,
                "agy --settings {\"trustedWorkspaces\":[\"/w\"]} -i hello",
                "agy --settings {\"trustedWorkspaces\":[\"/w\"]} --resume id-1",
            ),
            (
                Claude,
                "claude --dangerously-skip-permissions --model opus --effort high /review it",
                "claude --dangerously-skip-permissions --model opus --effort high --resume id-1",
            ),
            (
                Claude,
                "claude --resume old --permission-mode=plan -c --add-dir ../a /b --verbose -- x",
                "claude --permission-mode=plan --add-dir ../a /b --verbose --resume id-1",
            ),
            (
                Claude,
                "/opt/claude --session-id u -n name --mcp-config a.json",
                "/opt/claude --mcp-config a.json --resume id-1",
            ),
            (
                Claude,
                "/home/u/.local/share/claude/versions/2.1.3 --some-new-switch --other",
                "claude --some-new-switch --other --resume id-1",
            ),
            (
                Codex,
                "node /x/node_modules/codex/bin/codex.js --no-daemon -m gpt -C ../w fix it",
                "codex resume --no-daemon -m gpt -C /w id-1",
            ),
            (
                Codex,
                "codex resume --yolo -c model=x 0199-old",
                "codex resume --yolo -c model=x -C /w id-1",
            ),
            (
                Agy,
                "agy --dangerously-skip-permissions -model=pro --conversation old -i hello",
                "agy --dangerously-skip-permissions -model=pro --resume id-1",
            ),
            (
                Pi,
                "node /usr/lib/node_modules/pi/pi --model deepseek/x -nt --session old",
                "pi -nt --session /s/id-1.jsonl",
            ),
        ] {
            assert_eq!(woken(provider, line).as_deref(), Ok(now), "{line}");
        }
    }

    #[test]
    fn what_would_not_be_the_same_agent_is_refused() {
        use ProviderId::*;
        for (provider, line) in [
            (Claude, "claude -p hello"),
            (Claude, "claude --worktree"),
            (Claude, "claude agents"),
            // It may belong to the option, or be the first prompt.
            (Claude, "claude --some-new-option value"),
            // It may be a secret.
            (Claude, "claude --some-new-token=abc"),
            (Codex, "codex --remote ws://host"),
            (Codex, "codex exec hello"),
            (Codex, "codex -anever"),
            (Codex, "codex -sdanger-full-access --search"),
            (Agy, "agy --hub"),
            (Pi, "pi --no-session"),
            (OpenCode, "opencode"),
            // These would have to be stored.
            (Pi, "pi --api-key sk-1"),
            (Claude, "claude --settings {\"env\":{}}"),
            (Agy, "agy --settings {\"model\":\"x\",\"apiKey\":\"k\"}"),
            (Agy, "agy --settings {broken"),
            (Codex, "codex -c model_providers.x.api_key=1"),
        ] {
            assert!(woken(provider, line).is_err(), "{line}");
        }
        let one = again(Claude, &words("claude")).unwrap();
        for id in ["", "-x", "a b", "../x"] {
            assert!(resumed(Claude, &one, id, "", "").is_err(), "{id}");
        }
    }
    #[test]
    fn an_empty_value_belongs_to_its_option() {
        let given = |argv: &[&str]| {
            let argv: Vec<String> = argv.iter().map(|word| word.to_string()).collect();
            let again = again(ProviderId::Claude, &argv)?;
            resumed(ProviderId::Claude, &again, "id-1", "", "/w")
        };
        for option in ["--system-prompt", "--tools"] {
            let woken = given(&["claude", option, ""]).unwrap();
            assert_eq!(woken, ["claude", option, "", "--resume", "id-1"]);
        }
        // It would take `--resume` for its value.
        for line in [
            &["claude", "--system-prompt"][..],
            &["claude", "--verbose", "--tools"],
            &["claude", "--tools", "--verbose"],
            &["claude", "--name"],
        ] {
            assert!(given(line).is_err(), "{line:?}");
        }
    }

    /// The next launch would be without them.
    #[test]
    fn options_of_the_interpreter_keep_it_awake() {
        for (provider, line) in [
            (ProviderId::Codex, "node --max-old-space-size=9 /x/codex.js"),
            (ProviderId::Pi, "node --require ./own.js /x/pi -nt"),
            (ProviderId::Claude, "bun --smol /x/claude --verbose"),
        ] {
            assert!(woken(provider, line).is_err(), "{line}");
        }
    }

    /// pi writes its title over its command. macOS still tells how many words there were.
    #[test]
    fn options_that_it_hides_are_not_left_out() {
        let hidden = |blank: usize| {
            let words = std::iter::once("pi").chain(std::iter::repeat_n("", blank));
            again(
                ProviderId::Pi,
                &words.map(str::to_owned).collect::<Vec<_>>(),
            )
        };
        assert!(hidden(2).is_err());
        // `node` and its script.
        assert_eq!(hidden(1).is_ok(), cfg!(target_os = "macos"));
        assert_eq!(hidden(0).is_ok(), cfg!(target_os = "macos"));
    }
}
