//! The programs that an agent runs for itself: the servers that its settings name, and
//! what it is made of. Everything else below it may work for the user.
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::{EnvMap, ProviderId};

/// The command of a server, as the settings of an agent have it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Server {
    program: String,
    args: Vec<String>,
    /// Where it is started, if not where the agent is.
    cwd: String,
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

/// What a script is run with if it is started by its name.
const FOR_SCRIPTS: &[&str] = &["node", "bun", "deno", "python", "python3", "ruby"];

impl Server {
    /// With whole paths, for an agent that runs in `cwd`. None: what it starts depends on
    /// a variable or a folder that nobody knows here, so no process counts as this one.
    fn settled(mut self, cwd: &Path) -> Option<Self> {
        let dir = cwd.join(&self.cwd);
        if (self.args.iter().chain([&self.program])).any(|word| word.contains("${")) {
            return None;
        }
        if self.program.contains('/') {
            self.program = dir.join(&self.program).to_str()?.to_owned();
        }
        for arg in self.args.iter_mut().filter(|arg| !arg.starts_with('-')) {
            let path = dir.join(&*arg);
            if path.is_file() {
                *arg = path.to_str()?.to_owned();
            }
        }
        let script = self.args.first().filter(|arg| !arg.starts_with('-'));
        let is_unknown = FOR_SCRIPTS.contains(&base(&self.program))
            && script.is_some_and(|script| !script.starts_with('/'));
        (!is_unknown).then_some(self)
    }

    /// Whether this process in `cwd` was started with just this command. No other process
    /// counts, even with the same words, or a program of the same name somewhere else. One
    /// that has given itself a title is not known, nor one that a launcher has started.
    fn is_run_by(&self, argv: &[String], cwd: &Path) -> bool {
        let is =
            |word: &str, own: &str| word == own || own.starts_with('/') && cwd.join(word) == *own;
        let has_args = |rest: &[String]| {
            rest.len() == self.args.len()
                && rest.iter().zip(&self.args).all(|(word, own)| is(word, own))
        };
        match argv {
            [program, rest @ ..] if is(program, &self.program) => has_args(rest),
            // The system starts a script with its interpreter.
            [interpreter, script, rest @ ..] => {
                self.program.starts_with('/')
                    && FOR_SCRIPTS.contains(&base(interpreter))
                    && is(script, &self.program)
                    && has_args(rest)
            }
            _ => false,
        }
    }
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
            cwd: expand(server["cwd"].as_str().unwrap_or_default()),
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
        let servers = servers.into_iter().filter_map(|one| one.settled(cwd));
        Self {
            provider,
            servers: servers.collect(),
        }
    }

    /// Whether `agent` has started this process as a part of itself. Only Codex has one: the
    /// program beside it that runs code, and that it always starts in the same way. The
    /// server that all its terminals share is none: others may use it.
    pub fn is_part(&self, agent: &[String], argv: &[String]) -> bool {
        let (ProviderId::Codex, [agent, ..], [program, listen, url]) = (self.provider, agent, argv)
        else {
            return false;
        };
        let real = |path: &str| {
            let path = Path::new(path);
            path.is_absolute().then(|| path.canonicalize().ok())?
        };
        (real(agent).filter(|agent| agent.ends_with("codex"))).is_some_and(|agent| {
            real(program) == Some(agent.with_file_name("codex-code-mode-host"))
        }) && listen == "--listen"
            && url == "grpc+stdio://"
    }

    /// Whether a process that `agent` has started is the agent itself. Only the package of
    /// Codex has a script that does so: it hands over all that it was given, and the program
    /// lies in a package of the same publisher.
    pub fn is_agent_of(&self, agent: &[String], argv: &[String]) -> bool {
        let (ProviderId::Codex, [node, script, given @ ..], [program, rest @ ..]) =
            (self.provider, agent, argv)
        else {
            return false;
        };
        let real = |path: &str| Path::new(path).canonicalize().ok();
        let (Some(script), Some(program)) = (real(script), real(program)) else {
            return false;
        };
        let publisher = script.ancestors().nth(3);
        base(node) == "node"
            && given == rest
            && script.ends_with("@openai/codex/bin/codex.js")
            && publisher.is_some_and(|dir| program.starts_with(dir))
            && program
                .components()
                .any(|part| part.as_os_str() == "vendor")
            && program.ends_with("codex")
    }

    /// Whether this process, which runs in `cwd`, is certainly one of its servers.
    pub fn knows(&self, argv: &[String], cwd: &str) -> bool {
        (self.servers.iter()).any(|server| server.is_run_by(argv, Path::new(cwd)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &str) -> Vec<String> {
        line.split(' ').map(str::to_owned).collect()
    }

    /// Each word as it was started, and not what it looks like in a list of processes.
    #[test]
    fn only_the_very_command_of_the_settings_counts() {
        let of = |program: &str, args: &[&str]| Helpers {
            provider: ProviderId::Claude,
            servers: Vec::from_iter(
                Server {
                    program: program.into(),
                    args: args.iter().map(|arg| arg.to_string()).collect(),
                    cwd: String::new(),
                }
                .settled(Path::new("/w")),
            ),
        };
        let knows = |helpers: &Helpers, argv: &[&str]| {
            let argv: Vec<String> = argv.iter().map(|word| word.to_string()).collect();
            helpers.knows(&argv, "/w")
        };
        let helpers = of("a-mcp", &["--name", "two words"]);
        assert!(knows(&helpers, &["a-mcp", "--name", "two words"]));
        for other in [
            &["a-mcp", "--name", "two", "words"][..],
            &["a-mcp --name two words"],
            &["/project/a-mcp", "--name", "two words"],
            &["node", "/project/a-mcp", "--name", "two words"],
            &["a-mcp", "--name"],
        ] {
            assert!(!knows(&helpers, other), "{other:?}");
        }
        // What a launcher becomes, and what it starts, is not certain.
        let helpers = of("npx", &["-y", "b-mcp"]);
        for other in [
            &["npm exec b-mcp"][..],
            &["node", "/usr/bin/npx", "-y", "b-mcp"],
            &["b-mcp"],
        ] {
            assert!(!knows(&helpers, other), "{other:?}");
        }
    }

    /// A path in the settings means this one file, and not any other of the same name.
    #[test]
    fn a_program_of_the_same_name_is_another_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (home, work) = (dir.path().join("home"), dir.path().join("work"));
        for file in ["mcp/server.js", "other/server.js", "mcp/serve"] {
            let path = work.join(file);
            std::fs::create_dir_all(path.parent().unwrap())?;
            std::fs::write(path, "")?;
        }
        std::fs::create_dir_all(&home)?;
        let env: EnvMap = [("HOME".to_owned(), home.display().to_string())].into();
        let cwd = work.display().to_string();
        let below = |name: &str| format!("{cwd}/{name}");
        let of = |server: Value| -> anyhow::Result<Helpers> {
            let all = serde_json::json!({"mcpServers":{"x":server}});
            std::fs::write(home.join(".claude.json"), all.to_string())?;
            Ok(Helpers::of(ProviderId::Claude, &[], &cwd, &env))
        };
        let node = |script: &str| vec!["node".to_owned(), script.to_owned(), "--x".into()];
        for script in ["mcp/server.js", &below("mcp/server.js")] {
            let known = of(serde_json::json!({"command":"node","args":[script,"--x"]}))?;
            assert!(known.knows(&node(&below("mcp/server.js")), "/"));
            assert!(known.knows(&node("mcp/server.js"), &cwd));
            assert!(known.knows(&node("server.js"), &below("mcp")));
            assert!(!known.knows(&node(&below("other/server.js")), "/"));
            assert!(!known.knows(&node("server.js"), &below("other")));
            assert!(!known.knows(&node("mcp/server.js"), "/"));
        }
        // The program itself, also if the system starts an interpreter for it.
        let known = of(serde_json::json!({"command":below("mcp/serve"),"args":["--x"]}))?;
        let one = |program: String| vec![program, "--x".into()];
        assert!(known.knows(&one(below("mcp/serve")), "/"));
        assert!(known.knows(&node(&below("mcp/serve")), "/"));
        assert!(!known.knows(&one("/project/serve".into()), "/"));
        assert!(!known.knows(&node("/project/serve"), "/"));
        // What nobody can tell from here is not known.
        for (command, args) in [
            ("node", ["${DIR}/server.js", "--x"]),
            ("${DIR}/serve", ["a", "--x"]),
            ("node", ["gone.js", "--x"]),
        ] {
            let known = of(serde_json::json!({"command":command,"args":args}))?;
            let same: Vec<String> = [command, args[0], args[1]].map(str::to_owned).into();
            assert!(!known.knows(&same, &cwd), "{command} {args:?}");
        }
        Ok(())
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
            r#"{"mcpServers":{"c":{"command":"python3","args":["tools/serve.py","abc"]},
                "d":{"command":"/opt/bin/notes-mcp"},"e":{"command":"node"}}}"#
                .into(),
        )?;
        write(
            ".claude/plugins/installed_plugins.json",
            serde_json::json!({"plugins":{"x@y":[{"installPath":plugin}]}}).to_string(),
        )?;
        write(
            "store/lsp/.lsp.json",
            r#"{"z":{"command":"${CLAUDE_PLUGIN_ROOT}/run","args":["--stdio"]},
                "go":{"command":"gopls","args":["serve"]}}"#
                .into(),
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
        write("work/deep/tools/serve.py", String::new())?;
        let of = |provider| Helpers::of(provider, &[], &cwd, &env);
        let claude = of(ProviderId::Claude);
        for line in [
            "npx -y chrome-mcp@latest --quiet",
            "python3 tools/serve.py abc",
            "/opt/bin/notes-mcp",
            "node /opt/bin/notes-mcp",
            "gopls serve",
            &format!("{}/run --stdio", plugin.display()),
        ] {
            assert!(claude.knows(&words(line), &cwd), "{line}");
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
            // The name alone does not tell who has started it, nor for what.
            "/usr/bin/gopls serve",
            "gopls check main.go",
            "node /work/tsserver.js build",
            "pyright-langserver --stdio",
            "codex app-server",
            "claude -p work",
            "vim notes-mcp",
            "",
        ] {
            assert!(!claude.knows(&words(line), &cwd), "{line}");
        }
        let codex = of(ProviderId::Codex);
        assert!(!codex.knows(&words("codex app-server --listen"), &cwd));
        assert!(codex.knows(&words("uvx some-mcp"), &cwd));
        assert!(!codex.knows(&words("codex exec work"), &cwd));
        let agy = of(ProviderId::Agy);
        assert!(agy.knows(&words("npx -y devtools-mcp"), &cwd));
        assert!(!agy.knows(&words("python3 -m http.server"), &cwd));
        let given = words("claude --mcp-config {\"mcpServers\":{\"i\":{\"command\":\"in-line\"}}}");
        let given = Helpers::of(ProviderId::Claude, &given, &cwd, &env);
        assert!(given.knows(&words("in-line"), &cwd));
        Ok(())
    }
}
