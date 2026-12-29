//! Foreground classification is independent of which adapters are installed.
use crate::{DetectContext, DetectResult, ProcNode, ProviderId};
use regex::Regex;
use std::{collections::HashMap, sync::LazyLock};

pub struct DetectSignature {
    pub provider_id: ProviderId,
    pub label: &'static str,
    pub comm: Regex,
    pub args: Regex,
}

fn pattern(s: &str) -> Regex {
    Regex::new(s).expect("static process signature")
}

static WRAPPER: LazyLock<Regex> = LazyLock::new(|| {
    pattern(r"^(node|nodejs|bun|deno|python3?|bash|sh|\d+\.\d+\.\d+(?:[-+.\w]*)?)$")
});
static SHELL: LazyLock<Regex> =
    LazyLock::new(|| pattern(r"^-?(bash|zsh|fish|sh|dash|ksh|tcsh|csh|nu|pwsh)$"));
static PI_RPC_ENTRY: LazyLock<Regex> = LazyLock::new(|| pattern(r"(?i)^rpc-entry(?:\.[cm]?js)?$"));

fn basename_lower(token: &str) -> String {
    token
        .rsplit('/')
        .next()
        .unwrap_or(token)
        .to_ascii_lowercase()
}

/// Quote-aware fallback tokenizer used only when exact OS `argv` is unavailable
/// (e.g. flattened `ps` command lines or unit tests that only set `args`).
pub(crate) fn split_args_fallback(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some('\\') if quote == Some('"') => {
                if let Some(next) = chars.next() {
                    cur.push(next);
                }
            }
            Some(_) => cur.push(ch),
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch == '\\' => {
                if let Some(next) = chars.next() {
                    cur.push(next);
                }
            }
            None if ch.is_whitespace() => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            None => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn is_wrapper_exe(base: &str) -> bool {
    matches!(
        base,
        "node" | "nodejs" | "bun" | "deno" | "python" | "python3" | "bash" | "sh"
    )
}

fn wrapper_option_takes_value(base: &str, flag: &str) -> bool {
    match base {
        "node" | "nodejs" => matches!(
            flag,
            "-r" | "--require"
                | "--import"
                | "--loader"
                | "--experimental-loader"
                | "--conditions"
                | "-C"
                | "--env-file"
                | "--env-file-if-exists"
                | "-e"
                | "--eval"
                | "-p"
                | "--print"
        ),
        "bun" => matches!(flag, "-r" | "--preload" | "--cwd" | "--env-file" | "-e"),
        "deno" => matches!(flag, "-c" | "--config" | "--import-map" | "--env-file"),
        "python" | "python3" => matches!(flag, "-c" | "-m" | "-W" | "-X"),
        "bash" | "sh" => matches!(flag, "-c" | "-o" | "+o"),
        _ => false,
    }
}

/// Find the index of the provider entrypoint token in `tokens`, skipping
/// `env` prefixes, `KEY=VALUE` assignments, and runtime wrapper executables + flags.
pub(crate) fn provider_command_index(tokens: &[String]) -> Option<usize> {
    let mut i = 0;
    while i < tokens.len() {
        let tok = &tokens[i];
        let base = basename_lower(tok);
        if base == "env" {
            i += 1;
            while i < tokens.len() {
                let t = &tokens[i];
                if t == "--" {
                    i += 1;
                    break;
                }
                if t == "-u" || t == "--unset" || t == "-C" || t == "--chdir" || t == "-S" {
                    i += 2;
                    continue;
                }
                if t.starts_with('-') || (t.contains('=') && !t.starts_with('=')) {
                    i += 1;
                    continue;
                }
                break;
            }
            continue;
        }
        if is_wrapper_exe(&base) {
            i += 1;
            while i < tokens.len() {
                let t = &tokens[i];
                if t == "--" {
                    i += 1;
                    break;
                }
                if t.starts_with('-') {
                    if !t.contains('=') && wrapper_option_takes_value(&base, t) {
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
                break;
            }
            return (i < tokens.len()).then_some(i);
        }
        return Some(i);
    }
    None
}

pub(crate) fn flag_takes_value(provider: ProviderId, flag: &str) -> bool {
    match provider {
        ProviderId::Claude => matches!(
            flag,
            "-m" | "--model"
                | "--fallback-model"
                | "--agent"
                | "--agents"
                | "--system-prompt"
                | "--append-system-prompt"
                | "--system-prompt-file"
                | "--append-system-prompt-file"
                | "--permission-mode"
                | "--settings"
                | "--setting-sources"
                | "--mcp-config"
                | "--session-id"
                | "-r"
                | "--resume"
                | "--add-dir"
                | "--allowedtools"
                | "--allowed-tools"
                | "--disallowedtools"
                | "--disallowed-tools"
                | "--tools"
                | "--output-format"
                | "--input-format"
                | "--max-turns"
                | "--max-budget-usd"
                | "--effort"
                | "--betas"
                | "--plugin-dir"
                | "--file"
                | "-w"
                | "--worktree"
                | "--from-pr"
                | "-n"
                | "--name"
                | "--debug-file"
                | "--json-schema"
                | "--cwd"
                | "--dir"
        ),
        ProviderId::Codex => matches!(
            flag,
            "-m" | "--model"
                | "-c"
                | "--config"
                | "-p"
                | "--profile"
                | "-C"
                | "--cd"
                | "-s"
                | "--sandbox"
                | "-a"
                | "--ask-for-approval"
                | "-i"
                | "--image"
                | "--add-dir"
                | "--enable"
                | "--disable"
                | "--local-provider"
                | "--cwd"
        ),
        ProviderId::Pi => matches!(
            flag,
            "--model"
                | "--provider"
                | "--models"
                | "--mode"
                | "--session"
                | "--session-dir"
                | "--session-id"
                | "--append-system-prompt"
                | "--system-prompt"
                | "--thinking"
                | "--tools"
                | "-e"
                | "--extension"
                | "--skill"
                | "--prompt-template"
                | "--theme"
                | "--api-key"
        ),
        ProviderId::Agy => matches!(
            flag,
            "-m" | "--model"
                | "-c"
                | "--config"
                | "--profile"
                | "--cwd"
                | "--dir"
                | "-r"
                | "--resume"
                | "--session"
                | "--session-id"
                | "--workspace"
                | "--mode"
                | "--settings"
                | "--prompt-interactive"
                | "--conversation"
                | "--agent"
                | "--effort"
                | "--project"
                | "--add-dir"
        ),
        ProviderId::OpenCode => matches!(
            flag,
            "-m" | "--model"
                | "-c"
                | "--config"
                | "--agent"
                | "-s"
                | "--session"
                | "--port"
                | "--hostname"
                | "--log-level"
                | "--cwd"
        ),
    }
}

fn is_batch_flag(provider: ProviderId, flag_lower: &str) -> bool {
    if matches!(flag_lower, "-h" | "--help" | "-v" | "--version") {
        return true;
    }
    match provider {
        ProviderId::Pi => matches!(flag_lower, "-p" | "--print" | "--list-models" | "--export"),
        ProviderId::Claude => matches!(flag_lower, "-p" | "--print" | "--bg" | "--background"),
        ProviderId::Codex => false,
        ProviderId::Agy => matches!(flag_lower, "-p" | "--print" | "--prompt" | "--hub"),
        ProviderId::OpenCode => false,
    }
}

fn is_batch_subcommand(provider: ProviderId, sub_lower: &str) -> bool {
    match provider {
        ProviderId::Pi => {
            PI_RPC_ENTRY.is_match(&basename_lower(sub_lower))
                || matches!(
                    sub_lower,
                    "install" | "remove" | "uninstall" | "update" | "list" | "auth" | "mcp"
                )
        }
        ProviderId::Claude => matches!(
            sub_lower,
            "attach"
                | "logs"
                | "stop"
                | "rm"
                | "agents"
                | "mcp"
                | "config"
                | "doctor"
                | "update"
                | "upgrade"
                | "install"
                | "uninstall"
                | "migrate-installer"
                | "setup-token"
                | "auth"
                | "login"
                | "logout"
                | "plugin"
                | "plugins"
                | "api-key"
        ),
        ProviderId::Codex => matches!(
            sub_lower,
            "exec"
                | "e"
                | "review"
                | "login"
                | "logout"
                | "auth"
                | "mcp"
                | "mcp-server"
                | "plugin"
                | "app-server"
                | "remote-control"
                | "completion"
                | "update"
                | "doctor"
                | "sandbox"
                | "debug"
                | "queue"
                | "archive"
                | "delete"
                | "migrate-rollouts"
                | "migrate-nfs-db"
                | "unarchive"
                | "exec-server"
                | "features"
                | "apply"
                | "a"
                | "cloud"
                | "execpolicy"
                | "help"
        ),
        ProviderId::Agy => matches!(
            sub_lower,
            "acp"
                | "agent"
                | "agents"
                | "changelog"
                | "conversations"
                | "exec"
                | "run"
                | "help"
                | "install"
                | "login"
                | "logout"
                | "auth"
                | "mcp"
                | "config"
                | "doctor"
                | "update"
                | "upgrade"
                | "version"
        ),
        ProviderId::OpenCode => matches!(
            sub_lower,
            "run"
                | "serve"
                | "web"
                | "acp"
                | "auth"
                | "agent"
                | "models"
                | "stats"
                | "export"
                | "import"
                | "github"
                | "mcp"
                | "upgrade"
                | "uninstall"
                | "debug"
        ),
    }
}

fn is_batch_invocation(provider: ProviderId, proc: &ProcNode) -> bool {
    let owned: Vec<String>;
    let (tokens, exact_argv): (&[String], bool) = if !proc.argv.is_empty() {
        (&proc.argv, true)
    } else {
        owned = split_args_fallback(&proc.args);
        (&owned, false)
    };
    let Some(cmd_idx) = provider_command_index(tokens) else {
        return false;
    };
    if provider == ProviderId::Pi && PI_RPC_ENTRY.is_match(&basename_lower(&tokens[cmd_idx])) {
        return true;
    }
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
                if provider == ProviderId::Pi
                    && flag_lower == "--mode"
                    && matches!(val_part.to_ascii_lowercase().as_str(), "json" | "rpc")
                {
                    return true;
                }
                if is_batch_flag(provider, &flag_lower) {
                    return true;
                }
                i += 1;
                continue;
            }
            let flag_lower = tok.to_ascii_lowercase();
            if provider == ProviderId::Pi && flag_lower == "--mode" {
                if let Some(val) = tokens.get(i + 1)
                    && matches!(val.to_ascii_lowercase().as_str(), "json" | "rpc")
                {
                    return true;
                }
                i += 2;
                continue;
            }
            if is_batch_flag(provider, &flag_lower) {
                return true;
            }
            if flag_takes_value(provider, tok) || flag_takes_value(provider, &flag_lower) {
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if !saw_positional {
            saw_positional = true;
            let lower = tok.to_ascii_lowercase();
            if is_batch_subcommand(provider, &lower) {
                return true;
            }
            // Without exact OS argv, a flattened prompt string (e.g. `claude 解释 -h 参数`)
            // splits into multiple tokens; stop scanning once the first non-subcommand
            // positional argument starts so prompt words cannot trigger flags.
            if !exact_argv {
                break;
            }
        }
        i += 1;
    }
    false
}

const PI_ARGS: &str = concat!(
    r"(?i)@(?:earendil-works|mariozechner)/pi-coding-agent\b",
    r"|(?:^|[/\s])pi-coding-agent(?:[/\s]|$)",
    r"|^\S*(?:node|nodejs|bun|deno)\s+(?:--?\S+\s+)*(?:\S*/)?pi(?:\.[cm]?js)?(?:\s|$)",
    // Its title takes the place of the arguments. On macOS the name remains node.
    r"|^pi\s*$",
);

fn build(provider_id: ProviderId, label: &'static str, comm: &str, args: &str) -> DetectSignature {
    DetectSignature {
        provider_id,
        label,
        comm: pattern(comm),
        args: pattern(args),
    }
}

pub static SIGNATURES: LazyLock<[DetectSignature; 5]> = LazyLock::new(|| {
    [
        build(
            ProviderId::Agy,
            "agy",
            r"(?i)^(?:agy|antigravity)$",
            r"(?i)(?:^|[/\s])(?:agy|antigravity)(?:\s|$)|antigravity-cli",
        ),
        build(
            ProviderId::Claude,
            "Claude Code",
            r"(?i)^claude$",
            r"(?i)(?:^|[/\s])claude(?:\s|$)|@anthropic-ai/claude-code",
        ),
        build(
            ProviderId::Codex,
            "Codex",
            r"(?i)^codex(?:-(?:linux|darwin|aarch64|x86_64|arm64|macos|cli).*)?$",
            r"(?i)(?:^|[/\s])codex(?:\.js)?(?:\s|$)|@openai/codex",
        ),
        build(
            ProviderId::Pi,
            "Pi",
            r"(?i)^pi(?:-(?:linux|darwin|macos|aarch64|x86_64|arm64|coding-agent).*)?$",
            PI_ARGS,
        ),
        build(
            ProviderId::OpenCode,
            "OpenCode",
            r"(?i)^opencode$",
            r"(?i)(?:^|[/\s])opencode(?:\s|$)|@opencode-ai|opencode-ai",
        ),
    ]
});

pub fn signature(id: ProviderId) -> &'static DetectSignature {
    SIGNATURES
        .iter()
        .find(|s| s.provider_id == id)
        .expect("signature for every provider")
}

fn tty(name: &str) -> Option<&str> {
    let name = name.trim();
    match name.strip_prefix("/dev/").unwrap_or(name) {
        "" | "?" | "??" | "-" => None,
        name => Some(name),
    }
}
fn foreground(p: &ProcNode, pane_tty: &str) -> bool {
    !p.stat.starts_with(['T', 't', 'Z'])
        && p.stat.contains('+')
        && tty(&p.tty).is_some_and(|t| Some(t) == tty(pane_tty))
        && p.holds_tty != Some(false)
}

/// Whether this program runs others that are named in its arguments.
pub fn is_wrapper(name: &str) -> bool {
    WRAPPER.is_match(name)
}

pub fn is_bare_shell(fg_command: &str, tree: &[ProcNode], pane_tty: &str) -> bool {
    SHELL.is_match(fg_command.trim())
        && tree
            .iter()
            .filter(|p| foreground(p, pane_tty))
            .all(|p| SHELL.is_match(&p.comm))
}

fn depth(mut pid: u32, root: u32, parents: &HashMap<u32, u32>) -> u32 {
    let mut hops = 0;
    while pid != root && hops < 50 {
        let Some(&parent) = parents.get(&pid) else {
            break;
        };
        if parent == pid {
            break;
        }
        pid = parent;
        hops += 1;
    }
    hops
}

pub fn detect_foreground_agent(ctx: &DetectContext, sig: &DetectSignature) -> Option<DetectResult> {
    score(ctx, std::slice::from_ref(sig))
}

/// Ties prefer signature order, then lower PID, independent of ps row order.
pub fn detect_best_signature(ctx: &DetectContext) -> Option<DetectResult> {
    score(ctx, &*SIGNATURES)
}

fn score(ctx: &DetectContext, signatures: &[DetectSignature]) -> Option<DetectResult> {
    let result = |sig: &DetectSignature, pid, confidence| DetectResult {
        provider_id: sig.provider_id,
        confidence,
        label: sig.label.into(),
        pid,
    };
    if ctx.process_tree.is_empty() {
        return signatures
            .iter()
            .find(|sig| sig.comm.is_match(ctx.fg_command.trim()))
            .map(|sig| result(sig, 0, 0.90));
    }
    let parents = ctx.process_tree.iter().map(|p| (p.pid, p.ppid)).collect();
    let mut best = None;
    for p in ctx
        .process_tree
        .iter()
        .filter(|p| foreground(p, &ctx.pane_tty))
    {
        let wrapper = WRAPPER.is_match(&p.comm);
        for (order, sig) in signatures.iter().enumerate() {
            let base: u32 = if sig.comm.is_match(&p.comm) {
                95
            } else if wrapper && sig.args.is_match(&p.args) {
                92
            } else {
                continue;
            };
            if is_batch_invocation(sig.provider_id, p) {
                continue;
            }
            let points = base
                .saturating_sub(5 * depth(p.pid, ctx.pane_pid, &parents))
                .max(55);
            let rank = (std::cmp::Reverse(points), order, p.pid);
            best = Some(best.map_or(rank, |prior| rank.min(prior)));
        }
    }
    best.map(|(std::cmp::Reverse(points), order, pid)| {
        result(&signatures[order], pid, f64::from(points) / 100.0)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ProviderId::*;
    fn proc(pid: u32, comm: &str, args: &str) -> ProcNode {
        ProcNode {
            pid,
            ppid: pid - 1,
            pgid: 1,
            tty: "pts/1".into(),
            stat: "Ss+".into(),
            comm: comm.into(),
            args: args.into(),
            argv: Vec::new(),
            holds_tty: None,
            tty_raw: None,
            modes: None,
        }
    }
    fn context(tree: Vec<ProcNode>) -> DetectContext {
        DetectContext {
            pane_pid: 1,
            pane_tty: "/dev/pts/1".into(),
            process_tree: tree,
            ..Default::default()
        }
    }
    #[test]
    fn comm_and_wrappers() {
        for (comm, args, provider, score) in [
            ("antigravity", "", Agy, 0.95),
            ("CLAUDE", "", Claude, 0.95),
            ("codex-x86_64", "", Codex, 0.95),
            ("pi-linux", "", Pi, 0.95),
            ("opencode", "", OpenCode, 0.95),
            ("node", "node /bin/agy", Agy, 0.92),
            ("2.1.326", "/bin/claude", Claude, 0.92),
            ("bun", "bun @openai/codex", Codex, 0.92),
            ("nodejs", "nodejs /bin/pi.js", Pi, 0.92),
            ("node", "pi      ", Pi, 0.92),
            ("python3", "python3 @opencode-ai", OpenCode, 0.92),
        ] {
            let hit = detect_best_signature(&context(vec![proc(1, comm, args)])).unwrap();
            assert_eq!((hit.provider_id, hit.confidence), (provider, score));
        }
        assert!(detect_best_signature(&context(vec![proc(1, "vim", "vim /bin/agy")])).is_none());
        // As the document window starts it: the path is not in the arguments of the shell.
        let editor = context(vec![
            proc(1, "sh", "/bin/sh -c nvim -- \"$@\" || { code=$?; } /bin/sh"),
            proc(2, "nvim", "nvim -- /w/.claude/claude plan.md"),
            proc(3, "nvim", "nvim --embed -- /w/.claude/claude plan.md"),
        ]);
        assert!(detect_best_signature(&editor).is_none());
    }
    #[test]
    fn skip_unusable_rows_even_when_fg_command_matches() {
        for (stat, tty) in [
            ("T+", "pts/1"),
            ("t+", "pts/1"),
            ("Z+", "pts/1"),
            ("S", "pts/1"),
            ("", "pts/1"),
            ("S+", "pts/2"),
            ("S+", "?"),
            ("S+", "??"),
            ("S+", "-"),
            ("S+", ""),
        ] {
            let mut p = proc(2, "claude", "");
            p.tty = tty.into();
            p.stat = stat.into();
            let mut ctx = context(vec![p]);
            ctx.fg_command = "claude".into();
            assert!(detect_best_signature(&ctx).is_none());
            assert!(is_bare_shell("-zsh", &ctx.process_tree, &ctx.pane_tty));
        }
        assert!(!is_bare_shell("bash", &[proc(1, "less", "")], "pts/1"));
        let mut pipe_child = proc(2, "jq", "jq .");
        pipe_child.holds_tty = Some(false);
        assert!(is_bare_shell(
            "bash",
            &[proc(1, "bash", ""), pipe_child],
            "pts/1"
        ));
        assert!(!is_bare_shell("less", &[], "pts/1"));
        assert!(is_bare_shell("nu", &[proc(1, "-nu", "")], "pts/1"));
    }
    #[test]
    fn tty_whitespace_is_normalized_before_matching() {
        let mut ctx = context(vec![proc(2, "agy", "")]);
        ctx.pane_tty = " \t/dev/pts/1\n".into();
        ctx.process_tree[0].tty = " pts/1 ".into();
        assert_eq!(detect_best_signature(&ctx).unwrap().provider_id, Agy);
        assert!(!is_bare_shell("zsh", &ctx.process_tree, &ctx.pane_tty));
        for invalid in [" \n", " ? ", " /dev/??\n", " -\t"] {
            assert!(tty(invalid).is_none());
        }
    }
    #[test]
    fn pi_interactive_only() {
        for arg in [
            "-p hello",
            "--print",
            "--mode json",
            "--mode=rpc",
            "install x",
            "remove",
            "uninstall",
            "update",
            "list",
            "auth",
            "mcp",
            "rpc-entry",
            "/bin/rpc-entry.mjs",
            "--help",
        ] {
            for (comm, prefix) in [
                ("pi", "pi"),
                ("node", "node /tools/pi.js"),
                ("bun", "bun @earendil-works/pi-coding-agent/cli.js"),
            ] {
                let args = format!("{prefix} {arg}");
                assert!(
                    detect_best_signature(&context(vec![proc(1, comm, &args)])).is_none(),
                    "{args}"
                );
            }
        }
    }
    #[test]
    fn depth_cycles_floor_and_ties() {
        let mut ctx = context(vec![
            proc(2, "node", "node /bin/claude"),
            proc(3, "agy", ""),
        ]);
        let hit = detect_best_signature(&ctx).unwrap();
        assert_eq!((hit.pid, hit.confidence), (2, 0.87));
        ctx.process_tree = (2..15)
            .map(|pid| proc(pid, "sh", ""))
            .chain([proc(15, "agy", "")])
            .collect();
        assert_eq!(detect_best_signature(&ctx).unwrap().confidence, 0.55);
        ctx.process_tree[0].ppid = 15;
        assert_eq!(detect_best_signature(&ctx).unwrap().confidence, 0.55);
        ctx.process_tree = vec![proc(2, "claude", ""), proc(4, "agy", "")];
        ctx.process_tree[1].ppid = 1;
        for _ in 0..2 {
            assert_eq!(detect_best_signature(&ctx).unwrap().provider_id, Agy);
            ctx.process_tree.reverse();
        }
    }
    #[test]
    fn registry_only_claims_supported_agents() {
        let registry = crate::default_registry();
        let mut ctx = context(vec![]);
        ctx.fg_command = "codex".into();
        assert_eq!(detect_best_signature(&ctx).unwrap().confidence, 0.9);
        assert_eq!(registry.all().len(), 5);
        assert_eq!(registry.detect_best(&ctx).unwrap().provider_id, Codex);
        ctx.fg_command = "opencode".into();
        assert_eq!(registry.detect_best(&ctx).unwrap().provider_id, OpenCode);
        ctx.fg_command = "pi".into();
        assert_eq!(registry.detect_best(&ctx).unwrap().provider_id, Pi);
        ctx.fg_command = "bash".into();
        assert_eq!(registry.detect_best(&ctx), None);
        ctx.fg_command = "claude".into();
        assert_eq!(registry.detect_best(&ctx).unwrap().provider_id, Claude);
    }

    #[test]
    fn excludes_batch_and_admin_invocations_for_all_providers() {
        for (comm, args) in [
            ("claude", "claude -p 'hello'"),
            ("claude", "claude --print 'hello'"),
            ("claude", "claude --bg"),
            ("claude", "claude mcp list"),
            ("claude", "claude doctor"),
            ("2.1.358", "/bin/claude -p 'summarize'"),
            ("codex", "codex exec 'fix tests'"),
            ("codex", "codex e 'fix tests'"),
            ("codex", "codex review --uncommitted"),
            ("codex", "codex mcp list"),
            ("codex", "codex login"),
            ("codex", "codex --version"),
            ("agy", "agy -p 'hello'"),
            ("agy", "agy --print 'hello'"),
            ("agy", "agy --hub"),
            ("agy", "agy acp"),
            ("agy", "agy login"),
            ("opencode", "opencode run 'fix bug'"),
            ("opencode", "opencode serve"),
            ("opencode", "opencode auth"),
        ] {
            assert!(
                detect_best_signature(&context(vec![proc(1, comm, args)])).is_none(),
                "expected batch/admin command to be excluded: {args}"
            );
        }
        // Interactive invocations across all providers remain detected.
        for (comm, args, expected) in [
            ("claude", "claude --resume abc", Claude),
            ("codex", "codex", Codex),
            ("codex", "codex resume --last", Codex),
            ("codex", "codex fork --last", Codex),
            ("agy", "agy -r conv-1", Agy),
            ("agy", "agy -i 'hello'", Agy),
            ("opencode", "opencode", OpenCode),
            ("pi", "pi", Pi),
        ] {
            let hit = detect_best_signature(&context(vec![proc(1, comm, args)]));
            assert_eq!(
                hit.map(|h| h.provider_id),
                Some(expected),
                "expected interactive command to be detected: {args}"
            );
        }
    }

    #[test]
    fn positional_argv_batch_detection_ignores_prompt_text_and_catches_flagged_subcommands() {
        let proc_argv = |pid: u32, comm: &str, argv: &[&str]| ProcNode {
            pid,
            ppid: pid - 1,
            pgid: 1,
            tty: "pts/1".into(),
            stat: "Ss+".into(),
            comm: comm.into(),
            args: argv.join(" "),
            argv: argv.iter().map(|s| (*s).to_owned()).collect(),
            holds_tty: None,
            tty_raw: None,
            modes: None,
        };

        // Prompts mentioning flags or subcommand words must remain interactive.
        for (comm, argv, expected) in [
            ("claude", &["claude", "解释 -h 参数"][..], Claude),
            (
                "claude",
                &["claude", "-m", "sonnet", "解释 -p 参数"][..],
                Claude,
            ),
            ("claude", &["claude", "--", "-p"][..], Claude),
            (
                "codex",
                &["codex", "-m", "gpt-5", "help me write exec sql"][..],
                Codex,
            ),
            (
                "codex",
                &["codex", "-p", "prod", "explain review"][..],
                Codex,
            ),
            (
                "pi",
                &["pi", "--model", "sonnet", "explain --print flag"][..],
                Pi,
            ),
            (
                "agy",
                &["agy", "-m", "neon", "explain --hub and run"][..],
                Agy,
            ),
            (
                "opencode",
                &["opencode", "explain run command"][..],
                OpenCode,
            ),
        ] {
            let hit = detect_best_signature(&context(vec![proc_argv(1, comm, argv)]));
            assert_eq!(
                hit.map(|h| h.provider_id),
                Some(expected),
                "prompt text must not be treated as batch: {argv:?}"
            );
        }

        // Flattened ps fallback without argv must also ignore flags inside prompt text.
        assert_eq!(
            detect_best_signature(&context(vec![proc(1, "claude", "claude 解释 -h 参数")]))
                .map(|h| h.provider_id),
            Some(Claude)
        );
        assert_eq!(
            detect_best_signature(&context(vec![proc(1, "claude", "claude \"解释 -h 参数\"")]))
                .map(|h| h.provider_id),
            Some(Claude)
        );

        // Batch subcommands AFTER value-taking flags must be caught in both argv and fallback modes.
        for (comm, argv) in [
            ("codex", &["codex", "-m", "gpt-5", "exec", "fix bug"][..]),
            (
                "codex",
                &["codex", "-c", "foo=bar", "review", "--uncommitted"][..],
            ),
            ("codex", &["codex", "--model=gpt-5", "exec", "hi"][..]),
            (
                "opencode",
                &["opencode", "-m", "anthropic/claude", "run", "hi"][..],
            ),
            ("claude", &["claude", "-m", "sonnet", "-p", "summarize"][..]),
            ("claude", &["claude", "-m", "sonnet", "mcp", "list"][..]),
            ("pi", &["pi", "--provider", "google", "--mode", "json"][..]),
            ("pi", &["pi", "--mode=rpc"][..]),
            (
                "node",
                &["node", "--max-old-space-size=4096", "/opt/pi/rpc-entry.js"][..],
            ),
            ("agy", &["agy", "-m", "neon", "exec", "do thing"][..]),
        ] {
            assert!(
                detect_best_signature(&context(vec![proc_argv(1, comm, argv)])).is_none(),
                "expected batch argv to be excluded: {argv:?}"
            );
            let joined = argv.join(" ");
            assert!(
                detect_best_signature(&context(vec![proc(1, comm, &joined)])).is_none(),
                "expected batch fallback args to be excluded: {joined}"
            );
        }
    }
}
