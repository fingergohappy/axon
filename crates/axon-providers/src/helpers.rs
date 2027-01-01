//! The programs that an agent runs for itself: the servers that its settings name, and
//! what it is made of. Everything else below it may work for the user.
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::{EnvMap, ProviderId};

/// Language servers have no settings that name them in one place, but everybody knows them.
const LANGUAGE_SERVERS: &[&str] = &[
    "bash-language-server",
    "basedpyright-langserver",
    "clangd",
    "csharp-ls",
    "elixir-ls",
    "gopls",
    "intelephense",
    "jdtls",
    "kotlin-language-server",
    "kotlin-lsp",
    "lua-language-server",
    "marksman",
    "pylsp",
    "pyright-langserver",
    "ruby-lsp",
    "ruff-lsp",
    "rust-analyzer",
    "solargraph",
    "sourcekit-lsp",
    "svelteserver",
    "taplo",
    "terraform-ls",
    "tsserver",
    "typescript-language-server",
    "vscode-css-language-server",
    "vscode-eslint-language-server",
    "vscode-html-language-server",
    "vscode-json-language-server",
    "yaml-language-server",
    "zls",
];

/// These run something else, and `npx` changes how it is called.
const RUNNERS: &[&str] = &["npx", "pnpx", "bunx", "uvx", "pipx"];

/// Without what they run, these say nothing.
const INTERPRETERS: &[&str] = &[
    "node", "bun", "deno", "npm", "npx", "pnpm", "pnpx", "bunx", "yarn", "uv", "uvx", "pipx",
    "python", "python3", "ruby", "java", "docker", "podman", "sh", "bash", "zsh", "env",
];

/// The command of a server, as the settings of an agent have it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Server {
    program: String,
    args: Vec<String>,
}

/// What an agent may have started for itself.
#[derive(Debug, Clone)]
pub struct Helpers {
    provider: ProviderId,
    servers: Vec<Server>,
}

fn base(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// A program that has given itself a title has all of it in one word.
fn words(argv: &[String]) -> Vec<&str> {
    argv.iter().flat_map(|a| a.split_whitespace()).collect()
}

/// Whether this program has nothing to do but to start one other, which it was told, and
/// to wait for its end: `npx`, `uvx` and the like, and a shell with a single command. If
/// it is a helper, so is its only child, whatever that is called.
pub fn only_starts(argv: &[String]) -> bool {
    let all = words(argv);
    let Some(mut program) = all.first().map(|word| base(word)) else {
        return false;
    };
    if matches!(program, "sh" | "bash" | "dash" | "zsh") {
        let line = match argv {
            [_, option, line, ..] if option == "-c" => line,
            _ => return false,
        };
        return !line.contains(['&', '|', ';', '\n', '`', '(', '<', '>']);
    }
    let mut rest = &all[1..];
    if matches!(program, "node" | "bun")
        && let Some(script) = rest.first().map(|word| base(word))
    {
        let script = script.split_once('.').map_or(script, |(name, _)| name);
        let script = script.trim_end_matches("-cli");
        if matches!(script, "npm" | "npx" | "pnpm" | "pnpx" | "yarn") {
            (program, rest) = (script, &rest[1..]);
        }
    }
    let verbs: &[&str] = match program {
        "npx" | "pnpx" | "bunx" | "uvx" => return true,
        "npm" => &["exec", "x", "run", "run-script", "start"],
        "pnpm" | "yarn" => &["dlx", "exec", "run", "start"],
        "bun" => &["x"],
        "uv" => &["run", "uvx"],
        "pipx" => &["run"],
        _ => return false,
    };
    // Options may stand before it, some of them with a word of their own.
    rest.iter()
        .take_while(|word| **word != "--")
        .any(|word| verbs.contains(word))
}

/// The map of servers in there, and only that: other settings name commands, too.
fn servers_in(all: &Value, root: Option<&Path>) -> Vec<Server> {
    let expand = |text: &str| match root {
        Some(root) => text.replace("${CLAUDE_PLUGIN_ROOT}", &root.to_string_lossy()),
        None => text.to_owned(),
    };
    let one = |server: &Value| {
        let args = server["args"].as_array().into_iter().flatten();
        Some(Server {
            program: expand(server["command"].as_str()?),
            args: args.filter_map(Value::as_str).map(expand).collect(),
        })
    };
    let maps = all.as_object().into_iter();
    maps.flat_map(|map| map.values()).filter_map(one).collect()
}

fn json(path: &Path) -> Value {
    std::fs::read(path)
        .ok()
        .and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_default()
}

/// Where Claude keeps this: its own folder, or files beside it.
fn of_claude(config: Option<&str>, home: &Path, cwd: &Path, argv: &[String]) -> Vec<Server> {
    let folder = config.map_or_else(|| home.join(".claude"), PathBuf::from);
    let own = match config {
        Some(_) => folder.join(".claude.json"),
        None => home.join(".claude.json"),
    };
    let own = json(&own);
    let mut all = servers_in(&own["mcpServers"], None);
    let projects = cwd
        .ancestors()
        .map(|dir| dir.to_string_lossy().into_owned());
    for dir in projects {
        all.extend(servers_in(&own["projects"][&dir]["mcpServers"], None));
        let shared = json(&Path::new(&dir).join(".mcp.json"));
        all.extend(servers_in(&shared["mcpServers"], None));
    }
    let given = argv.iter().skip_while(|arg| *arg != "--mcp-config").skip(1);
    for given in given.take_while(|arg| !arg.starts_with("--")) {
        let set = serde_json::from_str(given).unwrap_or_else(|_| json(&cwd.join(given)));
        all.extend(servers_in(&set["mcpServers"], None));
    }
    let plugins = json(&folder.join("plugins/installed_plugins.json"));
    let plugins = plugins["plugins"].as_object().into_iter();
    let copies = plugins.flat_map(|p| p.values()).filter_map(Value::as_array);
    for copy in copies.flatten() {
        let Some(root) = copy["installPath"].as_str().map(PathBuf::from) else {
            continue;
        };
        for (file, name) in [(".mcp.json", "mcpServers"), (".lsp.json", "lspServers")] {
            let set = json(&root.join(file));
            // Some have the servers at the top.
            let set = if set[name].is_object() {
                &set[name]
            } else {
                &set
            };
            all.extend(servers_in(set, Some(&root)));
        }
        let about = json(&root.join(".claude-plugin/plugin.json"));
        for name in ["mcpServers", "lspServers"] {
            all.extend(servers_in(&about[name], Some(&root)));
        }
    }
    all
}

fn of_codex(config: Option<&str>, home: &Path) -> Vec<Server> {
    let folder = config.map_or_else(|| home.join(".codex"), PathBuf::from);
    let raw = std::fs::read_to_string(folder.join("config.toml")).unwrap_or_default();
    let set: toml::Table = raw.parse().unwrap_or_default();
    let set = set.get("mcp_servers").map(serde_json::to_value);
    set.and_then(Result::ok)
        .map(|set| servers_in(&set, None))
        .unwrap_or_default()
}

fn of_agy(home: &Path, cwd: &Path) -> Vec<Server> {
    let gemini = home.join(".gemini");
    let files = [
        gemini.join("config/mcp_config.json"),
        gemini.join("antigravity-cli/mcp_config.json"),
        gemini.join("antigravity-cli/settings.json"),
        gemini.join("settings.json"),
        cwd.join(".gemini/settings.json"),
        cwd.join(".agents/mcp_config.json"),
    ];
    files
        .iter()
        .flat_map(|file| servers_in(&json(file)["mcpServers"], None))
        .collect()
}

impl Helpers {
    /// Of an agent with this command, which runs in `cwd`. `env` is its own. Reads files,
    /// so not for a thread that others wait for.
    pub fn of(provider: ProviderId, argv: &[String], cwd: &str, env: &EnvMap) -> Self {
        let home = env.get("HOME").map(PathBuf::from).unwrap_or_default();
        let cwd = Path::new(cwd);
        let config = |name: &str| env.get(name).map(String::as_str).filter(|v| !v.is_empty());
        let servers = match provider {
            ProviderId::Claude => of_claude(config("CLAUDE_CONFIG_DIR"), &home, cwd, argv),
            ProviderId::Codex => of_codex(config("CODEX_HOME"), &home),
            ProviderId::Agy => of_agy(&home, cwd),
            _ => vec![],
        };
        Self { provider, servers }
    }

    /// Whether this is a part of the agent, which can start its helpers, too.
    pub fn is_part(&self, argv: &[String]) -> bool {
        let words = words(argv);
        let word = |at: usize| words.get(at).map(|word| base(word)).unwrap_or_default();
        self.provider == ProviderId::Codex
            && (word(0) == "codex-code-mode-host" || word(0) == "codex" && word(1) == "app-server")
    }

    /// Whether this is certainly one of them.
    pub fn knows(&self, argv: &[String]) -> bool {
        let words = words(argv);
        let Some(program) = words.first().map(|word| base(word)) else {
            return false;
        };
        let script = words.get(1).map(|word| base(word)).unwrap_or_default();
        if self.is_part(argv) {
            return true;
        }
        let is_run = INTERPRETERS.contains(&program);
        let script = script.trim_end_matches(".js").trim_end_matches(".mjs");
        if LANGUAGE_SERVERS.contains(&program) || is_run && LANGUAGE_SERVERS.contains(&script) {
            return true;
        }
        self.servers.iter().any(|server| {
            let name = base(&server.program);
            let is_runner = RUNNERS.contains(&name);
            let is_it = program == name || is_run && script == name;
            let is_run = is_runner && (is_run || program.starts_with("npm"));
            let mut wanted = (server.args.iter())
                .filter(|arg| !matches!(arg.as_str(), "-y" | "--yes" | "--"))
                // Only the agent knows what it has put there.
                .filter(|arg| !arg.contains("${"))
                .peekable();
            if wanted.peek().is_none() && INTERPRETERS.contains(&name) {
                return false;
            }
            // In their order, whatever is between them.
            let mut rest = argv.iter().map(String::as_str).chain(words.iter().copied());
            let mut has = |arg: &String| rest.any(|word| word == arg);
            (is_it || is_run) && wanted.all(&mut has)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_owned).collect()
    }

    #[test]
    fn a_runner_only_starts_what_it_was_told() {
        // As they were seen with real servers.
        for line in [
            "npm exec @playwright/mcp@latest --headless",
            "node /usr/bin/npx -y chrome-mcp@latest",
            "/v/uv tool uvx mcp-server-time",
            "/v/uv tool run mcp-server-time",
            "/v/uv run --with mcp-server-time python -m mcp_server_time",
            "uv --directory /srv/mcp run server.py",
            "/v/node /v/pnpm/bin/pnpm dlx some-mcp",
        ] {
            assert!(only_starts(&words(line)), "{line}");
        }
        let shell = |line: &str| ["sh", "-c", line].map(str::to_owned);
        assert!(only_starts(&shell("mcp-server --stdio")));
        for line in ["make & serve", "a; b", "a && b", "x $(y)"] {
            assert!(!only_starts(&shell(line)), "{line}");
        }
        for line in [
            "node server.js",
            "python3 -m some_mcp",
            "npm install",
            "npm exec-other",
            "uv pip install run-it",
            "bash start.sh",
            "docker run image",
            "",
        ] {
            assert!(!only_starts(&words(line)), "{line}");
        }
    }

    #[test]
    fn only_what_the_settings_name_belongs_to_the_agent() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path();
        let write = |file: &str, text: String| {
            let path = home.join(file);
            std::fs::create_dir_all(path.parent().unwrap())?;
            std::fs::write(path, text)
        };
        let plugin = home.join("store/lsp");
        write(
            ".claude.json",
            r#"{"mcpServers":{"a":{"command":"npx","args":["-y","chrome-mcp@latest","--quiet"]},
                "http":{"type":"http","url":"https://x"}},
              "hooks":{"Stop":{"command":"my-build"}},
              "projects":{"/other":{"mcpServers":{"b":{"command":"other-mcp"}}}}}"#
                .into(),
        )?;
        write(
            "work/.mcp.json",
            r#"{"mcpServers":{"c":{"command":"python3","args":["tools/serve.py","${TOKEN}"]},
                "d":{"command":"/opt/bin/notes-mcp"},"e":{"command":"node"}}}"#
                .into(),
        )?;
        write(
            ".claude/plugins/installed_plugins.json",
            serde_json::json!({"plugins":{"x@y":[{"installPath":plugin}]}}).to_string(),
        )?;
        write(
            "store/lsp/.lsp.json",
            r#"{"z":{"command":"${CLAUDE_PLUGIN_ROOT}/run","args":["--stdio"]}}"#.into(),
        )?;
        write(
            ".codex/config.toml",
            "[mcp_servers.s]\ncommand=\"uvx\"\nargs=[\"some-mcp\"]\n".into(),
        )?;
        write(
            ".gemini/config/mcp_config.json",
            r#"{"mcpServers":{"g":{"command":"npx","args":["-y","devtools-mcp"]}}}"#.into(),
        )?;
        let env: EnvMap = [("HOME".to_owned(), home.display().to_string())].into();
        let cwd = home.join("work/deep").display().to_string();
        let of = |provider| Helpers::of(provider, &[], &cwd, &env);
        let claude = of(ProviderId::Claude);
        let title = ["npm exec chrome-mcp@latest --quiet".to_owned()];
        assert!(claude.knows(&title));
        for line in [
            "node /usr/bin/npx -y chrome-mcp@latest --quiet",
            "python3 tools/serve.py abc",
            "/opt/bin/notes-mcp",
            "node /opt/bin/notes-mcp",
            "/usr/bin/gopls serve",
            "node /x/typescript-language-server.js --stdio",
            &format!("{}/run --stdio", plugin.display()),
        ] {
            assert!(claude.knows(&words(line)), "{line}");
        }
        for line in [
            "python3 -m http.server 8787",
            "python3 serve.py",
            "node server.js",
            "npm exec vite",
            "npx -y chrome-mcp@latest",
            "my-build",
            "other-mcp",
            "codex app-server",
            "claude -p work",
            "vim notes-mcp",
            "",
        ] {
            assert!(!claude.knows(&words(line)), "{line}");
        }
        let codex = of(ProviderId::Codex);
        assert!(codex.knows(&words("/v/codex-code-mode-host --listen grpc+stdio://")));
        assert!(codex.knows(&words("codex app-server --listen")));
        assert!(codex.knows(&words("uv uvx some-mcp")));
        assert!(!codex.knows(&words("codex exec work")));
        let agy = of(ProviderId::Agy);
        assert!(agy.knows(&words("npm exec devtools-mcp --more")));
        assert!(!agy.knows(&words("python3 -m http.server")));
        let given = words("claude --mcp-config {\"mcpServers\":{\"i\":{\"command\":\"in-line\"}}}");
        let given = Helpers::of(ProviderId::Claude, &given, &cwd, &env);
        assert!(given.knows(&words("in-line")));
        Ok(())
    }
}
