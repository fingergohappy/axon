//! Start an attached pane using the surrounding tmux workspace for naming.
use crate::{
    Create, attach,
    client::{ApiClient, NamePatchFailed},
};
use anyhow::{Result, ensure};
use axon_proto::address::PaneKey;
use clap::Args;
use std::{
    env,
    ffi::OsStr,
    io::{self, IsTerminal},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

#[derive(Args)]
pub(crate) struct Wrap {
    #[command(flatten)]
    create: Create,
    /// Leave the pane display name unset, even if --name is supplied.
    #[arg(long)]
    no_name: bool,
    /// Detach key sequence (e.g. ctrl-], ctrl-q, none).
    #[arg(long, default_value = "ctrl-]")]
    detach_key: String,
    /// Allow nesting inside an existing Axon pane.
    #[arg(long)]
    force: bool,
    /// Command and arguments (defaults to $SHELL).
    #[arg(trailing_var_arg = true)]
    cmd: Vec<String>,
}

struct Tmux {
    session: String,
    window: String,
    pane: u32,
    panes: u32,
}

impl Tmux {
    fn parse(output: &str) -> Option<Self> {
        let mut fields = output.trim_end_matches(['\r', '\n']).split('\t');
        let session = fields.next()?;
        let window = fields.next()?;
        let _index = fields.next()?.parse::<u32>().ok()?;
        let pane = fields.next()?.parse().ok()?;
        let panes = fields.next()?.parse().ok()?;
        if fields.next().is_some()
            || session.contains(char::is_control)
            || window.contains(char::is_control)
        {
            return None;
        }
        Some(Self {
            session: session.trim().into(),
            window: window.trim().into(),
            pane,
            panes,
        })
    }

    async fn probe() -> Option<Self> {
        env::var_os("TMUX").filter(|s| !s.is_empty())?;
        let mut tmux = Command::new("tmux");
        tmux.args(["display-message", "-p"]);
        if let Some(pane) = env::var_os("TMUX_PANE").filter(|s| !s.is_empty()) {
            tmux.arg("-t").arg(pane);
        }
        tmux.arg("#S\t#W\t#I\t#P\t#{window_panes}")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let output = timeout(Duration::from_secs(1), tmux.output())
            .await
            .ok()?
            .ok()?;
        if !output.status.success() {
            return None;
        }
        Self::parse(std::str::from_utf8(&output.stdout).ok()?)
    }
}

fn basename(path: &Path) -> Option<&str> {
    let name = path.file_name()?.to_str()?.trim();
    (!name.is_empty() && !name.contains(char::is_control)).then_some(name)
}

fn generic_shell(name: &str) -> bool {
    matches!(
        name.trim_start_matches('-'),
        "sh" | "bash" | "zsh" | "fish" | "dash" | "ksh" | "nu" | "pwsh" | "tmux"
    )
}

impl Wrap {
    pub(crate) fn check_nested(&self, pane_id: Option<&OsStr>) -> Result<()> {
        ensure!(
            self.force || pane_id.is_none_or(OsStr::is_empty),
            "already inside an Axon pane (AXON_PANE_ID is set), use --force to wrap again"
        );
        Ok(())
    }

    fn naming_cwd(&self, local: bool) -> Option<PathBuf> {
        match (local, self.create.cwd.as_deref()) {
            (false, raw) => raw.map(PathBuf::from),
            (true, None) => env::current_dir().ok(),
            (true, Some(raw)) => {
                let Ok(expanded) = axon_mesh::expand(raw) else {
                    return Some(PathBuf::from(raw));
                };
                let path = PathBuf::from(expanded);
                // absolute() leaves ".." intact. Resolve a trailing parent
                // through the filesystem without renaming ordinary symlinks.
                if path.ends_with("..") {
                    return Some(path.canonicalize().unwrap_or(path));
                }
                Some(path)
            }
        }
    }

    fn infer_names(&mut self, tmux: Option<&Tmux>, cwd: Option<&Path>) {
        self.create.session.get_or_insert_with(|| {
            tmux.map(|t| t.session.as_str())
                .filter(|name| !name.is_empty())
                .unwrap_or("default")
                .into()
        });
        let window = self.create.window.get_or_insert_with(|| {
            let base = tmux
                .map(|t| t.window.as_str())
                .filter(|name| !name.is_empty() && !generic_shell(name))
                .or_else(|| cwd.and_then(basename))
                .or_else(|| self.cmd.first().and_then(|cmd| basename(Path::new(cmd))))
                .unwrap_or("work");
            match tmux {
                Some(t) if t.panes > 1 => format!("{base}.{}", t.pane),
                _ => base.into(),
            }
        });
        if self.no_name {
            self.create.name = None;
        } else if self.create.name.is_none() {
            let auto: String = window.trim().chars().take(128).collect();
            self.create.name = (!auto.is_empty()).then_some(auto);
        }
    }

    pub(crate) async fn run(mut self, api: &ApiClient, node: &str) -> Result<()> {
        let detach = attach::parse_detach_key(&self.detach_key)?;
        ensure!(
            io::stdin().is_terminal(),
            "wrap requires a terminal on stdin"
        );
        // Do not forward a local directory name or shell path to another machine.
        let local = !api.is_remote()
            && self
                .create
                .host
                .as_deref()
                .is_none_or(|h| h.trim().eq_ignore_ascii_case(node));
        let cwd = self.naming_cwd(local);
        self.infer_names(Tmux::probe().await.as_ref(), cwd.as_deref());
        let argv = if !self.cmd.is_empty() {
            Some(self.cmd)
        } else if local {
            env::var("SHELL")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|s| vec![s])
        } else {
            None
        };
        let key = match api.create(node, self.create, None, argv).await {
            Ok(key) => key,
            Err(err) => {
                // A remote command can finish even before the follow-up PATCH.
                if let Some(NamePatchFailed(key)) = err.downcast_ref()
                    && already_exited(api, key).await
                {
                    eprintln!("Created {key} (exited)");
                    return Ok(());
                }
                return Err(err);
            }
        };
        eprintln!("Created {key}");
        match attach::attach(&api.attach_endpoint(), key.clone(), detach, false).await {
            Ok(attach::AttachEnd::Detached) => {
                let id = key.pane_id().strip_prefix("p-").unwrap_or(key.pane_id());
                let short = id.get(..8).unwrap_or(id);
                eprintln!("Detached from {key} (reattach: axon attach {short})");
            }
            Ok(attach::AttachEnd::Closed) => {}
            Err(err) => {
                if !err.is::<attach::PaneUnavailable>() || !already_exited(api, &key).await {
                    return Err(err);
                }
            }
        }
        Ok(())
    }
}

// The shim can close before Subscribe or before Exited reaches the client.
// Only a complete, online snapshot establishes absence.
async fn already_exited(api: &ApiClient, key: &PaneKey) -> bool {
    timeout(Duration::from_secs(2), async {
        while let Ok(topo) = api.topology().await {
            if topo
                .hosts
                .iter()
                .any(|h| h.id == key.node_id() && h.online && h.snapshot_complete)
                && !topo.panes.iter().any(|p| p.key == *key)
            {
                return true;
            }
            sleep(Duration::from_millis(100)).await;
        }
        false
    })
    .await
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command as Action};
    use clap::Parser;

    fn wrap(args: &[&str]) -> Wrap {
        let cli =
            Cli::try_parse_from(["axon", "wrap"].into_iter().chain(args.iter().copied())).unwrap();
        let Action::Wrap(options) = cli.command else {
            unreachable!()
        };
        options
    }

    fn names(args: &[&str], probe: Option<&str>, cwd: Option<&str>) -> Create {
        let mut wrap = wrap(args);
        let tmux = probe.and_then(Tmux::parse);
        wrap.infer_names(tmux.as_ref(), cwd.map(Path::new));
        wrap.create
    }

    #[test]
    fn tmux_names_keep_unicode_spaces_dots_and_split_index() {
        let single = names(
            &[],
            Some("工程 团队\t前端 api.v2\t7\t1\t1\n"),
            Some("/other"),
        );
        assert_eq!(single.session.as_deref(), Some("工程 团队"));
        assert_eq!(single.window.as_deref(), Some("前端 api.v2"));
        assert_eq!(single.name, single.window);
        let split = names(&[], Some("s\tbackend\t7\t1\t3\n"), None);
        assert_eq!(split.window.as_deref(), Some("backend.1"));
        assert_eq!(split.name, split.window);
    }

    #[test]
    fn only_automatic_display_names_are_limited_to_128_scalars() {
        let long = "界".repeat(129);
        let c = names(&[], Some(&format!("dev\t{long}\t0\t0\t1")), None);
        assert_eq!(c.window.as_ref(), Some(&long));
        assert_eq!(c.name.unwrap(), "界".repeat(128));

        let base = "窗".repeat(127);
        let c = names(&[], Some(&format!("dev\t{base}\t0\t1\t2")), None);
        assert_eq!(c.window.unwrap(), format!("{base}.1"));
        assert_eq!(c.name.unwrap(), format!("{base}."));

        // Explicit --name must reach validation intact, even if too long.
        assert_eq!(names(&["--name", &long], None, None).name, Some(long));
        assert_eq!(names(&["--window", "  "], None, None).name, None);
    }

    #[test]
    fn directory_fallback_respects_target_and_cwd() {
        let infer = |args: &[&str], local| {
            let mut w = wrap(args);
            let cwd = w.naming_cwd(local);
            w.infer_names(None, cwd.as_deref());
            assert_eq!(w.create.name, w.create.window);
            w.create.window.unwrap()
        };
        assert_eq!(infer(&["--cwd", "/tmp/本地 项目"], true), "本地 项目");
        let here = env::current_dir().unwrap();
        assert_eq!(infer(&["--cwd", "."], true), basename(&here).unwrap());
        assert_eq!(
            infer(&["--cwd", ".."], true),
            basename(here.parent().unwrap()).unwrap()
        );

        assert_eq!(
            infer(&["--host", "b", "--cwd", "~/code/远端.api"], false),
            "远端.api"
        );
        assert_eq!(infer(&["--host", "b", "--cwd", ".", "cat"], false), "cat");
        assert_eq!(infer(&["--host", "b", "/bin/cat"], false), "cat");
        assert_eq!(infer(&["--host", "b"], false), "work");
    }

    #[test]
    fn generic_shells_use_directory_even_in_splits() {
        for shell in [
            "sh", "bash", "zsh", "fish", "dash", "ksh", "nu", "pwsh", "tmux",
        ] {
            for prefix in ["", "-"] {
                let probe = format!("dev\t{prefix}{shell}\t8\t0\t2\n");
                let c = names(&["/bin/cat"], Some(&probe), Some("/tmp/服务 api.v2/"));
                assert_eq!(c.window.as_deref(), Some("服务 api.v2.0"), "{probe:?}");
                assert_eq!(c.name, c.window);
            }
        }
    }

    #[test]
    fn fallback_to_directory_then_command_then_work() {
        for probe in [None, Some(""), Some("bad\tdata"), Some("\t\t0\t1\t1\n")] {
            let c = names(&["/bin/cat"], probe, Some("/tmp/project"));
            assert_eq!(c.session.as_deref(), Some("default"));
            assert_eq!(c.window.as_deref(), Some("project"));
            assert_eq!(c.name, c.window);
        }
        for cwd in [None, Some(""), Some("/")] {
            let c = names(&["/bin/cat", "--name", "ignored"], None, cwd);
            assert_eq!(c.window.as_deref(), Some("cat"));
            assert_eq!(c.name, c.window);
            let shell = names(&[], None, cwd);
            assert_eq!(shell.window.as_deref(), Some("work"));
            assert_eq!(shell.name, shell.window);
        }
    }

    #[test]
    fn explicit_names_win_and_no_name_suppresses_display_name() {
        let tmux = Some("s\tw\t3\t0\t2\n");
        let c = names(
            &[
                "--session",
                "团队",
                "--window",
                "api.v2",
                "--name",
                "代码 审查",
            ],
            tmux,
            None,
        );
        assert_eq!(c.session.as_deref(), Some("团队"));
        assert_eq!(c.window.as_deref(), Some("api.v2"));
        assert_eq!(c.name.as_deref(), Some("代码 审查"));
        let c = names(&["--window", "manual"], tmux, None);
        assert_eq!(c.name.as_deref(), Some("manual"));
        for args in [&["--no-name"][..], &["--name", "ignored", "--no-name"]] {
            let c = names(args, tmux, None);
            assert_eq!(c.window.as_deref(), Some("w.0"));
            assert_eq!(c.name, None);
        }
    }

    #[test]
    fn nesting_requires_force_and_detach_key_is_configurable() {
        let nested = Some(OsStr::new("p-123"));
        let default = wrap(&[]);
        assert!(default.check_nested(None).is_ok());
        assert!(default.check_nested(Some(OsStr::new(""))).is_ok());
        assert!(default.check_nested(nested).is_err());
        assert!(wrap(&["--force"]).check_nested(nested).is_ok());
        assert_eq!(default.detach_key, "ctrl-]");
        assert!(default.cmd.is_empty());
        for key in ["off", "none"] {
            let options = wrap(&["--detach-key", key, "sh", "-c", "echo ok"]);
            assert_eq!(options.cmd, ["sh", "-c", "echo ok"]);
            assert_eq!(attach::parse_detach_key(&options.detach_key).unwrap(), None);
        }
    }
}
