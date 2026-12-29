//! Whitelisted launch metadata (config-dir env vars + skip-permission CLI flags)
//! for persisted agent restoration and history resume commands.
use std::{collections::BTreeMap, path::Path};

use serde::{Deserialize, Serialize};

use crate::{
    ProviderId,
    detect::{flag_takes_value, provider_command_index, split_args_fallback},
    expand_tilde,
};

const MAX_ENV_PATH_LEN: usize = 4096;

/// Whitelisted launch overrides saved for a persisted agent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchSpec {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
}

/// Whitelisted config-directory environment variables already read by each
/// provider in `axon-providers`. Never captures arbitrary environment variables.
pub const fn config_dir_env_keys(provider: ProviderId) -> &'static [&'static str] {
    match provider {
        ProviderId::Claude => &["CLAUDE_CONFIG_DIR"],
        ProviderId::Codex => &["CODEX_HOME"],
        ProviderId::Pi => &["PI_CODING_AGENT_DIR", "PI_CODING_AGENT_SESSION_DIR"],
        ProviderId::OpenCode => &["XDG_CONFIG_HOME"],
        ProviderId::Agy => &[],
    }
}

/// Validates a native session ID for safe inclusion in resume argv / commands.
pub fn valid_native_session_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && !id.contains("..")
        && !id.ends_with(".jsonl")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub(crate) fn normalize_env_path(raw: &str, home: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    if (trimmed == "~" || trimmed.starts_with("~/")) && home.trim().is_empty() {
        return None;
    }
    let expanded = expand_tilde(trimmed, home.trim());
    if !expanded.starts_with('/')
        || expanded.len() > MAX_ENV_PATH_LEN
        || expanded.chars().any(char::is_control)
    {
        return None;
    }
    Some(expanded)
}

fn valid_abs_env_path(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_ENV_PATH_LEN
        && value.starts_with('/')
        && !value.chars().any(char::is_control)
        && Path::new(value).is_absolute()
}

/// Extracts ONLY whitelisted config-dir env vars and skip-permission CLI flags
/// from a live running agent process. Never guesses or adds absent flags.
pub fn extract_launch_spec(
    provider: ProviderId,
    argv: &[String],
    fallback_args: &str,
    raw_env: &BTreeMap<String, String>,
    fallback_home: &str,
) -> LaunchSpec {
    let home = raw_env
        .get("HOME")
        .map(String::as_str)
        .filter(|h| !h.trim().is_empty())
        .unwrap_or(fallback_home);

    let mut env = BTreeMap::new();
    for &key in config_dir_env_keys(provider) {
        if let Some(val) = raw_env.get(key)
            && let Some(norm) = normalize_env_path(val, home)
        {
            env.insert(key.to_owned(), norm);
        }
    }

    let owned: Vec<String>;
    let (tokens, exact_argv): (&[String], bool) = if !argv.is_empty() {
        (argv, true)
    } else {
        owned = split_args_fallback(fallback_args);
        (&owned, false)
    };

    let mut has_claude_danger = false;
    let mut has_claude_allow_danger = false;
    let mut has_claude_bypass_mode = false;
    let mut has_agy_danger = false;
    let mut has_codex_bypass = false;
    let mut has_codex_approval_never = false;
    let mut has_pi_approve = false;
    let mut has_opencode_auto = false;

    if let Some(cmd_idx) = provider_command_index(tokens) {
        let mut i = cmd_idx + 1;
        let mut saw_positional = false;
        while i < tokens.len() {
            let tok = &tokens[i];
            if tok == "--" {
                break;
            }
            if tok.starts_with('-') && tok.len() > 1 {
                if let Some((flag_part, val_part)) = tok.split_once('=') {
                    let flag_lower = flag_part.to_ascii_lowercase();
                    match provider {
                        ProviderId::Claude if flag_lower == "--permission-mode" => {
                            if val_part == "bypassPermissions" {
                                has_claude_bypass_mode = true;
                            }
                        }
                        ProviderId::Codex
                            if flag_lower == "--ask-for-approval" || flag_part == "-a" =>
                        {
                            if val_part.eq_ignore_ascii_case("never") {
                                has_codex_approval_never = true;
                            }
                        }
                        ProviderId::Pi if flag_lower == "--agent-dir" => {
                            if let Some(norm) = normalize_env_path(val_part, home) {
                                env.insert("PI_CODING_AGENT_DIR".into(), norm);
                            }
                        }
                        ProviderId::Pi if flag_lower == "--session-dir" => {
                            if let Some(norm) = normalize_env_path(val_part, home) {
                                env.insert("PI_CODING_AGENT_SESSION_DIR".into(), norm);
                            }
                        }
                        _ => {}
                    }
                    i += 1;
                    continue;
                }

                let flag_lower = tok.to_ascii_lowercase();
                match provider {
                    ProviderId::Claude => match flag_lower.as_str() {
                        "--dangerously-skip-permissions" => {
                            has_claude_danger = true;
                            i += 1;
                            continue;
                        }
                        "--allow-dangerously-skip-permissions" => {
                            has_claude_allow_danger = true;
                            i += 1;
                            continue;
                        }
                        "--permission-mode" => {
                            if tokens.get(i + 1).map(String::as_str) == Some("bypassPermissions") {
                                has_claude_bypass_mode = true;
                            }
                            i += 2;
                            continue;
                        }
                        _ => {}
                    },
                    ProviderId::Agy => {
                        if flag_lower == "--dangerously-skip-permissions" {
                            has_agy_danger = true;
                            i += 1;
                            continue;
                        }
                    }
                    ProviderId::Codex => match flag_lower.as_str() {
                        "--dangerously-bypass-approvals-and-sandbox" | "--yolo" => {
                            has_codex_bypass = true;
                            i += 1;
                            continue;
                        }
                        "--ask-for-approval" | "-a" => {
                            if tokens
                                .get(i + 1)
                                .is_some_and(|v| v.eq_ignore_ascii_case("never"))
                            {
                                has_codex_approval_never = true;
                            }
                            i += 2;
                            continue;
                        }
                        _ => {}
                    },
                    ProviderId::Pi => match flag_lower.as_str() {
                        "--approve" | "-a" => {
                            has_pi_approve = true;
                            i += 1;
                            continue;
                        }
                        "--agent-dir" => {
                            if let Some(val) = tokens.get(i + 1)
                                && let Some(norm) = normalize_env_path(val, home)
                            {
                                env.insert("PI_CODING_AGENT_DIR".into(), norm);
                            }
                            i += 2;
                            continue;
                        }
                        "--session-dir" => {
                            if let Some(val) = tokens.get(i + 1)
                                && let Some(norm) = normalize_env_path(val, home)
                            {
                                env.insert("PI_CODING_AGENT_SESSION_DIR".into(), norm);
                            }
                            i += 2;
                            continue;
                        }
                        _ => {}
                    },
                    ProviderId::OpenCode => {
                        if flag_lower == "--auto" {
                            has_opencode_auto = true;
                            i += 1;
                            continue;
                        }
                    }
                }

                if flag_takes_value(provider, tok) || flag_takes_value(provider, &flag_lower) {
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }

            if !saw_positional {
                saw_positional = true;
                let lower = tok.to_ascii_lowercase();
                let is_known_subcmd = provider == ProviderId::Codex && lower == "resume";
                if !exact_argv && !is_known_subcmd {
                    break;
                }
            }
            i += 1;
        }
    }

    let mut args = Vec::new();
    match provider {
        ProviderId::Claude => {
            if has_claude_danger {
                args.push("--dangerously-skip-permissions".into());
            }
            if has_claude_allow_danger {
                args.push("--allow-dangerously-skip-permissions".into());
            }
            if has_claude_bypass_mode {
                args.push("--permission-mode".into());
                args.push("bypassPermissions".into());
            }
        }
        ProviderId::Agy => {
            if has_agy_danger {
                args.push("--dangerously-skip-permissions".into());
            }
        }
        ProviderId::Codex => {
            if has_codex_bypass {
                args.push("--dangerously-bypass-approvals-and-sandbox".into());
            }
            if has_codex_approval_never {
                args.push("--ask-for-approval".into());
                args.push("never".into());
            }
        }
        ProviderId::Pi => {
            if has_pi_approve {
                args.push("--approve".into());
            }
        }
        ProviderId::OpenCode => {
            if has_opencode_auto {
                args.push("--auto".into());
            }
        }
    }

    LaunchSpec { env, args }
}

/// Validates that `spec` contains ONLY whitelisted config-dir env vars (with
/// safe absolute paths) and canonical whitelisted skip-permission CLI flags.
pub fn validate_launch_spec(provider: ProviderId, spec: &LaunchSpec) -> Result<(), String> {
    let allowed_keys = config_dir_env_keys(provider);
    for (k, v) in &spec.env {
        if !allowed_keys.contains(&k.as_str()) {
            return Err(format!("non-whitelisted launch env key: {k}"));
        }
        if !valid_abs_env_path(v) {
            return Err(format!("invalid launch env path for {k}"));
        }
    }

    let mut i = 0usize;
    let mut seen_danger = false;
    let mut seen_allow_danger = false;
    let mut seen_bypass_mode = false;
    let mut seen_codex_bypass = false;
    let mut seen_codex_never = false;
    let mut seen_pi_approve = false;
    let mut seen_opencode_auto = false;

    while i < spec.args.len() {
        let arg = spec.args[i].as_str();
        match provider {
            ProviderId::Claude => match arg {
                "--dangerously-skip-permissions" if !seen_danger => {
                    seen_danger = true;
                    i += 1;
                }
                "--allow-dangerously-skip-permissions" if !seen_allow_danger => {
                    seen_allow_danger = true;
                    i += 1;
                }
                "--permission-mode"
                    if !seen_bypass_mode
                        && spec.args.get(i + 1).map(String::as_str)
                            == Some("bypassPermissions") =>
                {
                    seen_bypass_mode = true;
                    i += 2;
                }
                _ => return Err(format!("non-whitelisted launch arg for claude: {arg}")),
            },
            ProviderId::Agy => match arg {
                "--dangerously-skip-permissions" if !seen_danger => {
                    seen_danger = true;
                    i += 1;
                }
                _ => return Err(format!("non-whitelisted launch arg for agy: {arg}")),
            },
            ProviderId::Codex => match arg {
                "--dangerously-bypass-approvals-and-sandbox" if !seen_codex_bypass => {
                    seen_codex_bypass = true;
                    i += 1;
                }
                "--ask-for-approval"
                    if !seen_codex_never
                        && spec.args.get(i + 1).map(String::as_str) == Some("never") =>
                {
                    seen_codex_never = true;
                    i += 2;
                }
                _ => return Err(format!("non-whitelisted launch arg for codex: {arg}")),
            },
            ProviderId::Pi => match arg {
                "--approve" if !seen_pi_approve => {
                    seen_pi_approve = true;
                    i += 1;
                }
                _ => return Err(format!("non-whitelisted launch arg for pi: {arg}")),
            },
            ProviderId::OpenCode => match arg {
                "--auto" if !seen_opencode_auto => {
                    seen_opencode_auto = true;
                    i += 1;
                }
                _ => return Err(format!("non-whitelisted launch arg for opencode: {arg}")),
            },
        }
    }
    Ok(())
}

/// Builds the exact direct-exec `argv` for restoring a persisted agent.
pub fn resume_argv(
    provider: ProviderId,
    native_session_id: &str,
    spec: &LaunchSpec,
) -> Result<Vec<String>, String> {
    if !valid_native_session_id(native_session_id) {
        return Err("invalid native session id for resume".into());
    }
    validate_launch_spec(provider, spec)?;
    let mut argv = Vec::with_capacity(3 + spec.args.len());
    match provider {
        ProviderId::Claude => {
            argv.push("claude".into());
            argv.extend(spec.args.iter().cloned());
            argv.push("--resume".into());
            argv.push(native_session_id.into());
        }
        ProviderId::Agy => {
            argv.push("agy".into());
            argv.extend(spec.args.iter().cloned());
            argv.push("--resume".into());
            argv.push(native_session_id.into());
        }
        ProviderId::Codex => {
            argv.push("codex".into());
            argv.push("resume".into());
            argv.extend(spec.args.iter().cloned());
            argv.push(native_session_id.into());
        }
        ProviderId::Pi => {
            argv.push("pi".into());
            argv.extend(spec.args.iter().cloned());
            argv.push("--session".into());
            argv.push(native_session_id.into());
        }
        ProviderId::OpenCode => {
            argv.push("opencode".into());
            argv.extend(spec.args.iter().cloned());
            argv.push("--session".into());
            argv.push(native_session_id.into());
        }
    }
    Ok(argv)
}

fn is_bare_safe_path(value: &str) -> bool {
    !value.is_empty()
        && value.starts_with('/')
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.' | b'+' | b'@' | b':')
        })
}

fn shell_quote_env_value(value: &str) -> String {
    if is_bare_safe_path(value) {
        return value.to_owned();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for ch in value.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Formats a shell-safe resume command string (for `GET /v1/persisted` and
/// `GET /v1/history/sessions`). Byte-for-byte identical to `resume_command`
/// when `spec` is empty.
pub fn format_resume_command(
    provider: ProviderId,
    native_session_id: &str,
    spec: &LaunchSpec,
) -> Option<String> {
    let argv = resume_argv(provider, native_session_id, spec).ok()?;
    let mut parts = Vec::with_capacity(spec.env.len() + argv.len());
    for (k, v) in &spec.env {
        parts.push(format!("{k}={}", shell_quote_env_value(v)));
    }
    parts.extend(argv);
    Some(parts.join(" "))
}

const SHARED_RESUME: &str = "codex resume ";
const OWN_RESUME: &str = "codex --no-daemon resume ";

/// The command that resumes this conversation of Codex in a process of its own.
/// None if it is not what `format_resume_command` gives for the history, which
/// stays as it is: older clients and nodes accept nothing else.
pub fn own_process_command(command: &str) -> Option<String> {
    let id = command.rsplit(' ').next()?;
    let env = command.strip_suffix(id)?.strip_suffix(SHARED_RESUME)?;
    valid_history_resume_command(ProviderId::Codex, id, command)
        .then(|| format!("{env}{OWN_RESUME}{id}"))
}

/// Parses leading whitelisted `KEY=VAL ` prefixes from a history `resumeCommand`
/// and verifies strict round-trip equality with `format_resume_command`. Codex
/// may have a process of its own.
pub fn valid_history_resume_command(
    provider: ProviderId,
    native_session_id: &str,
    command: &str,
) -> bool {
    if provider == ProviderId::Codex
        && let Some(env) =
            (command.strip_suffix(native_session_id)).and_then(|rest| rest.strip_suffix(OWN_RESUME))
    {
        let shared = format!("{env}{SHARED_RESUME}{native_session_id}");
        return valid_history_resume_command(provider, native_session_id, &shared);
    }
    let Some(base) = format_resume_command(provider, native_session_id, &LaunchSpec::default())
    else {
        return false;
    };
    if command == base {
        return true;
    }
    let allowed = config_dir_env_keys(provider);
    if allowed.is_empty() {
        return false;
    }

    let mut rest = command;
    let mut env = BTreeMap::new();
    while !rest.is_empty() {
        if rest == base {
            break;
        }
        let Some(eq) = rest.find('=') else {
            return false;
        };
        let key = &rest[..eq];
        if !allowed.contains(&key) || env.contains_key(key) {
            return false;
        }
        let after_eq = &rest[eq + 1..];
        let (value, next_rest) = if let Some(mut quoted) = after_eq.strip_prefix('\'') {
            let mut decoded = String::new();
            let tail = loop {
                let Some(idx) = quoted.find('\'') else {
                    return false;
                };
                decoded.push_str(&quoted[..idx]);
                let after_quote = &quoted[idx + 1..];
                if let Some(escaped) = after_quote.strip_prefix("\\''") {
                    decoded.push('\'');
                    quoted = escaped;
                } else {
                    break after_quote;
                }
            };
            (decoded, tail)
        } else {
            let end = after_eq.find(' ').unwrap_or(after_eq.len());
            let bare = &after_eq[..end];
            if !is_bare_safe_path(bare) {
                return false;
            }
            (bare.to_owned(), &after_eq[end..])
        };

        if !valid_abs_env_path(&value) {
            return false;
        }
        env.insert(key.to_owned(), value);
        let Some(after_space) = next_rest.strip_prefix(' ') else {
            return false;
        };
        rest = after_space;
    }

    if rest != base || env.is_empty() {
        return false;
    }
    let spec = LaunchSpec {
        env,
        args: Vec::new(),
    };
    format_resume_command(provider, native_session_id, &spec).as_deref() == Some(command)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_s(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn extracts_only_whitelisted_env_and_skip_permission_flags() {
        let raw_env = BTreeMap::from([
            ("HOME".into(), "/home/u".into()),
            ("CLAUDE_CONFIG_DIR".into(), "~/.claude-work".into()),
            ("ANTHROPIC_API_KEY".into(), "sk-ant-secret".into()),
            ("PATH".into(), "/usr/bin".into()),
            ("CODEX_HOME".into(), "/home/u/.codex-alt".into()),
        ]);

        // Claude: keeps CLAUDE_CONFIG_DIR (expanded) + skip-permission flags; drops secrets & other providers.
        let spec = extract_launch_spec(
            ProviderId::Claude,
            &vec_s(&[
                "claude",
                "--model",
                "opus",
                "--dangerously-skip-permissions",
                "--permission-mode=bypassPermissions",
                "--effort",
                "high",
            ]),
            "",
            &raw_env,
            "/home/u",
        );
        assert_eq!(
            spec.env,
            BTreeMap::from([("CLAUDE_CONFIG_DIR".into(), "/home/u/.claude-work".into())])
        );
        assert_eq!(
            spec.args,
            vec_s(&[
                "--dangerously-skip-permissions",
                "--permission-mode",
                "bypassPermissions",
            ])
        );
        assert_eq!(
            resume_argv(ProviderId::Claude, "sess-1", &spec).unwrap(),
            vec_s(&[
                "claude",
                "--dangerously-skip-permissions",
                "--permission-mode",
                "bypassPermissions",
                "--resume",
                "sess-1",
            ])
        );

        // Claude without skip-permission flags: NEVER adds them; ignores flag-like value of --name or after --.
        let spec_plain = extract_launch_spec(
            ProviderId::Claude,
            &vec_s(&[
                "claude",
                "--name",
                "--dangerously-skip-permissions",
                "--",
                "--dangerously-skip-permissions",
            ]),
            "",
            &BTreeMap::new(),
            "/home/u",
        );
        assert!(spec_plain.env.is_empty());
        assert!(spec_plain.args.is_empty());
        assert_eq!(
            format_resume_command(ProviderId::Claude, "sess-1", &spec_plain).as_deref(),
            Some("claude --resume sess-1")
        );

        // Agy: with and without --dangerously-skip-permissions; ignores all env vars.
        let agy_skip = extract_launch_spec(
            ProviderId::Agy,
            &vec_s(&["agy", "--dangerously-skip-permissions", "--model", "gemini"]),
            "",
            &raw_env,
            "/home/u",
        );
        assert!(agy_skip.env.is_empty());
        assert_eq!(agy_skip.args, vec_s(&["--dangerously-skip-permissions"]));
        assert_eq!(
            format_resume_command(ProviderId::Agy, "conv-1", &agy_skip).as_deref(),
            Some("agy --dangerously-skip-permissions --resume conv-1")
        );

        let agy_plain =
            extract_launch_spec(ProviderId::Agy, &vec_s(&["agy"]), "", &raw_env, "/home/u");
        assert!(agy_plain.args.is_empty());
        assert_eq!(
            format_resume_command(ProviderId::Agy, "conv-1", &agy_plain).as_deref(),
            Some("agy --resume conv-1")
        );

        // Codex: CODEX_HOME + --yolo normalized to --dangerously-bypass-approvals-and-sandbox + -a never.
        let codex_spec = extract_launch_spec(
            ProviderId::Codex,
            &vec_s(&["codex", "--yolo", "-a", "never", "--full-auto"]),
            "",
            &raw_env,
            "/home/u",
        );
        assert_eq!(
            codex_spec.env,
            BTreeMap::from([("CODEX_HOME".into(), "/home/u/.codex-alt".into())])
        );
        assert_eq!(
            codex_spec.args,
            vec_s(&[
                "--dangerously-bypass-approvals-and-sandbox",
                "--ask-for-approval",
                "never",
            ])
        );
        assert_eq!(
            resume_argv(ProviderId::Codex, "cid-1", &codex_spec).unwrap(),
            vec_s(&[
                "codex",
                "resume",
                "--dangerously-bypass-approvals-and-sandbox",
                "--ask-for-approval",
                "never",
                "cid-1",
            ])
        );

        // Pi: --agent-dir / --session-dir override env + -a normalized to --approve.
        let pi_spec = extract_launch_spec(
            ProviderId::Pi,
            &vec_s(&[
                "node",
                "/usr/local/bin/pi",
                "--agent-dir",
                "~/pi-custom",
                "--session-dir=/tmp/pi sess",
                "-a",
            ]),
            "",
            &BTreeMap::from([("HOME".into(), "/home/u".into())]),
            "/home/u",
        );
        assert_eq!(
            pi_spec.env,
            BTreeMap::from([
                ("PI_CODING_AGENT_DIR".into(), "/home/u/pi-custom".into()),
                ("PI_CODING_AGENT_SESSION_DIR".into(), "/tmp/pi sess".into()),
            ])
        );
        assert_eq!(pi_spec.args, vec_s(&["--approve"]));
        assert_eq!(
            format_resume_command(ProviderId::Pi, "pi-1", &pi_spec).as_deref(),
            Some(
                "PI_CODING_AGENT_DIR=/home/u/pi-custom PI_CODING_AGENT_SESSION_DIR='/tmp/pi sess' pi --approve --session pi-1"
            )
        );

        // OpenCode: XDG_CONFIG_HOME + --auto.
        let oc_spec = extract_launch_spec(
            ProviderId::OpenCode,
            &vec_s(&["opencode", "--auto"]),
            "",
            &BTreeMap::from([("XDG_CONFIG_HOME".into(), "/home/u/.cfg".into())]),
            "/home/u",
        );
        assert_eq!(
            oc_spec.env,
            BTreeMap::from([("XDG_CONFIG_HOME".into(), "/home/u/.cfg".into())])
        );
        assert_eq!(oc_spec.args, vec_s(&["--auto"]));
        assert_eq!(
            format_resume_command(ProviderId::OpenCode, "oc-1", &oc_spec).as_deref(),
            Some("XDG_CONFIG_HOME=/home/u/.cfg opencode --auto --session oc-1")
        );
    }

    #[test]
    fn a_conversation_of_codex_can_have_its_own_process() {
        for (shared, own) in [
            ("codex resume t-1", "codex --no-daemon resume t-1"),
            (
                "CODEX_HOME=/a codex resume t-1",
                "CODEX_HOME=/a codex --no-daemon resume t-1",
            ),
            (
                "CODEX_HOME='/a codex resume b' codex resume t-1",
                "CODEX_HOME='/a codex resume b' codex --no-daemon resume t-1",
            ),
        ] {
            assert_eq!(own_process_command(shared).as_deref(), Some(own));
            for command in [shared, own] {
                assert!(valid_history_resume_command(
                    ProviderId::Codex,
                    "t-1",
                    command
                ));
                assert!(!valid_history_resume_command(
                    ProviderId::Codex,
                    "t-2",
                    command
                ));
            }
        }
        // The user or a client wrote these.
        for command in [
            "codex",
            "codex resume",
            "codex resume --last",
            "codex --no-daemon resume t-1",
            "codex resume t-1 go",
            "codex  resume t-1",
            "FOO=1 codex resume t-1",
            "CODEX_HOME=a codex resume t-1",
            "cd /a; codex resume t-1",
            "claude --resume t-1",
        ] {
            assert_eq!(own_process_command(command), None, "{command}");
        }
        for command in [
            "codex --no-daemon --no-daemon resume t-1",
            "codex resume --no-daemon t-1",
            "FOO=1 codex --no-daemon resume t-1",
            "id; codex --no-daemon resume t-1",
        ] {
            assert!(!valid_history_resume_command(
                ProviderId::Codex,
                "t-1",
                command
            ));
        }
    }

    #[test]
    fn valid_history_resume_command_enforces_strict_whitelist_and_quoting() {
        assert!(valid_history_resume_command(
            ProviderId::Claude,
            "s1",
            "claude --resume s1"
        ));
        assert!(valid_history_resume_command(
            ProviderId::Claude,
            "s1",
            "CLAUDE_CONFIG_DIR=/home/u/.claude-work claude --resume s1"
        ));
        assert!(valid_history_resume_command(
            ProviderId::Claude,
            "s1",
            "CLAUDE_CONFIG_DIR='/home/u/my claude' claude --resume s1"
        ));
        assert!(valid_history_resume_command(
            ProviderId::Claude,
            "s1",
            "CLAUDE_CONFIG_DIR='/home/u/bob'\\''s claude' claude --resume s1"
        ));
        assert!(valid_history_resume_command(
            ProviderId::Codex,
            "s1",
            "CODEX_HOME=/home/u/.codex-alt codex resume s1"
        ));
        assert!(valid_history_resume_command(
            ProviderId::Pi,
            "s1",
            "PI_CODING_AGENT_DIR=/tmp/a PI_CODING_AGENT_SESSION_DIR='/tmp/b c' pi --session s1"
        ));

        for bad in [
            "LD_PRELOAD=/tmp/x.so claude --resume s1",
            "CODEX_HOME=/tmp/x claude --resume s1",
            "CLAUDE_CONFIG_DIR=relative/dir claude --resume s1",
            "CLAUDE_CONFIG_DIR=/tmp/a;id claude --resume s1",
            "CLAUDE_CONFIG_DIR=$(id) claude --resume s1",
            "CLAUDE_CONFIG_DIR=/tmp/a claude --dangerously-skip-permissions --resume s1",
            "CLAUDE_CONFIG_DIR='/tmp/unclosed claude --resume s1",
            "CLAUDE_CONFIG_DIR=/tmp/a CLAUDE_CONFIG_DIR=/tmp/b claude --resume s1",
            "CLAUDE_CONFIG_DIR='/tmp/safe' claude --resume s1", // non-canonical quoting
        ] {
            assert!(
                !valid_history_resume_command(ProviderId::Claude, "s1", bad),
                "must reject: {bad}"
            );
        }
        assert!(!valid_history_resume_command(
            ProviderId::Agy,
            "s1",
            "CLAUDE_CONFIG_DIR=/tmp/a agy --resume s1"
        ));
    }
}
