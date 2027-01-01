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

/// What a script is run with if it is started by its name.
const FOR_SCRIPTS: &[&str] = &["node", "bun", "deno", "python", "python3", "ruby"];

impl Server {
    /// Whether these are the words of `prefix` and then its own. Only the agent knows what
    /// it has put in the place of a variable.
    fn is(&self, argv: &[&str], prefix: &[&str], skipped: usize) -> bool {
        let own = words(&self.args);
        let wanted = prefix.iter().chain(&own[skipped..]);
        argv.len() == prefix.len() + own.len() - skipped
            && (argv.iter().zip(wanted)).all(|(word, own)| word == own || own.contains("${"))
    }

    /// Whether this process was started with its command, as it is or in the one way in
    /// which a launcher changes that. No other process counts, even with the same words.
    fn is_run_by(&self, argv: &[&str]) -> bool {
        let Some((program, rest)) = argv.split_first() else {
            return false;
        };
        let (program, name) = (base(program), base(&self.program));
        let says_something =
            (self.args.iter()).any(|arg| !arg.contains("${") && !arg.starts_with('-'));
        if INTERPRETERS.contains(&name) && !says_something {
            return false;
        }
        let is_script = FOR_SCRIPTS.contains(&program)
            && rest.first().is_some_and(|script| base(script) == name);
        let options = (self.args.iter())
            .take_while(|arg| matches!(arg.as_str(), "-y" | "--yes" | "--"))
            .count();
        program == name && self.is(rest, &[], 0)
            || is_script && self.is(&rest[1..], &[], 0)
            || name == "npx" && program == "npm" && self.is(rest, &["exec"], options)
            || name == "uvx" && program == "uv" && self.is(rest, &["tool", "uvx"], 0)
    }

    /// Whether its command only starts one other, and waits for its end. Each of these was
    /// looked at with real servers.
    fn is_launched(&self) -> bool {
        match base(&self.program) {
            "npx" | "uvx" | "uv" => true,
            "pnpm" => self.args.first().is_some_and(|verb| verb == "dlx"),
            _ => false,
        }
    }
}

/// A shell with a single command, which some launchers put in between.
fn is_single_command(argv: &[String]) -> bool {
    matches!(argv, [shell, option, line, ..]
        if matches!(base(shell), "sh" | "bash" | "dash" | "zsh") && option == "-c"
            && !line.contains(['&', '|', ';', '\n', '`', '(', '<', '>']))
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
        let script = script.trim_end_matches(".js").trim_end_matches(".mjs");
        LANGUAGE_SERVERS.contains(&program)
            || FOR_SCRIPTS.contains(&program) && LANGUAGE_SERVERS.contains(&script)
            || self.servers.iter().any(|server| server.is_run_by(&words))
    }

    /// Whether this is the launcher of one of them, or the shell of such a launcher: its
    /// only child is a helper, too, whatever that is called. What is above it has to be
    /// looked at as well.
    pub fn only_starts(&self, argv: &[String]) -> bool {
        let words = words(argv);
        is_single_command(argv)
            || (self.servers.iter()).any(|server| server.is_launched() && server.is_run_by(&words))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_owned).collect()
    }

    #[test]
    fn a_launcher_counts_only_as_it_is_in_the_settings() {
        let of = |command: &str| {
            let all = words(command);
            let (program, args) = all.split_first().unwrap();
            Helpers {
                provider: ProviderId::Claude,
                servers: vec![Server {
                    program: program.clone(),
                    args: args.to_vec(),
                }],
            }
        };
        // As they were seen with real servers.
        for (command, seen) in [
            ("npx -y a-mcp --flag", "npm exec a-mcp --flag"),
            ("npx -y a-mcp --flag", "node /usr/bin/npx -y a-mcp --flag"),
            ("uvx a-mcp", "/v/uv tool uvx a-mcp"),
            ("uv tool run a-mcp", "/v/uv tool run a-mcp"),
            (
                "uv run --with a-mcp python -m a",
                "/v/uv run --with a-mcp python -m a",
            ),
            ("pnpm dlx a-mcp", "/v/node /v/bin/pnpm dlx a-mcp"),
        ] {
            let helpers = of(command);
            assert!(helpers.knows(&words(seen)), "{seen}");
            assert!(helpers.only_starts(&words(seen)), "{seen}");
        }
        // The same words, but a task of the user.
        for other in [
            "npm run a-mcp --flag",
            "npm start a-mcp --flag",
            "npm exec a-mcp --flag more",
            "npm exec a-mcp",
            "node a-mcp --flag",
            "make -y a-mcp --flag",
            "python3 -m x -y a-mcp --flag",
            "pnpm run a-mcp --flag",
        ] {
            let helpers = of("npx -y a-mcp --flag");
            assert!(!helpers.knows(&words(other)), "{other}");
            assert!(!helpers.only_starts(&words(other)), "{other}");
        }
        assert!(!of("npx -y ${WHAT}").knows(&words("npm exec vite")));
        // It is the server itself, but what it starts can be anything.
        for command in ["npm run serve", "pnpm start", "bunx a-mcp", "node a.js"] {
            assert!(of(command).knows(&words(command)), "{command}");
            assert!(!of(command).only_starts(&words(command)), "{command}");
        }
        let shell = |line: &str| ["sh", "-c", line].map(str::to_owned);
        assert!(of("x").only_starts(&shell("mcp-server --stdio")));
        for line in ["make & serve", "a; b", "a && b", "x $(y)"] {
            assert!(!of("x").only_starts(&shell(line)), "{line}");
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
            "node tools/serve.py abc",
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
        assert!(codex.knows(&words("uv tool uvx some-mcp")));
        assert!(!codex.knows(&words("codex exec work")));
        let agy = of(ProviderId::Agy);
        assert!(agy.knows(&words("npm exec devtools-mcp")));
        assert!(!agy.knows(&words("python3 -m http.server")));
        let given = words("claude --mcp-config {\"mcpServers\":{\"i\":{\"command\":\"in-line\"}}}");
        let given = Helpers::of(ProviderId::Claude, &given, &cwd, &env);
        assert!(given.knows(&words("in-line")));
        Ok(())
    }
}
