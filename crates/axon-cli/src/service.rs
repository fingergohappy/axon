use anyhow::{Context, Result, bail, ensure};
use axon_providers::hook_fs::atomic_write;
use clap::Subcommand;
use std::{
    env, fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const LOG_DIR: &str = ".local/state/axon";
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const BOOTOUT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Subcommand)]
pub(super) enum Action {
    /// Install and start this executable with the selected configuration.
    Install,
    /// Stop and remove the managed service, preserving configuration and state.
    Uninstall,
    Start,
    Stop,
    Restart,
    Status,
}

#[derive(Clone, Copy)]
enum Manager {
    Systemd,
    /// The user, and whether the daemon goes before the programs in its panes.
    Launchd(u32, bool),
}

/// Without this launchd holds the daemon and its shims below the programs that the
/// user starts elsewhere, and a key waits for all of those that are busy.
const PROCESS_TYPE: &str = "  <key>ProcessType</key><string>Interactive</string>\n";

/// Files of older versions have no process type. One that somebody has chosen
/// stays.
fn with_process_type(plist: &str, is_first: bool) -> String {
    const NEXT: &str = "  <key>AbandonProcessGroup</key>";
    if !is_first {
        plist.replace(PROCESS_TYPE, "")
    } else if plist.contains("<key>ProcessType</key>") {
        plist.into()
    } else {
        plist.replacen(NEXT, &format!("{PROCESS_TYPE}{NEXT}"), 1)
    }
}

pub(super) fn run(action: Action, config: Option<PathBuf>) -> Result<()> {
    let home = PathBuf::from(env::var("HOME")?);
    ensure!(home.is_absolute(), "service requires an absolute HOME");
    let config = config.or_else(axon_mesh::config_from_env);
    let manager = match env::consts::OS {
        "linux" => Manager::Systemd,
        "macos" => {
            // The daemon reports a file that it cannot read.
            let is_first = axon_mesh::load_config(config.as_deref())
                .map_or(true, |(config, _)| config.cpu_priority);
            // SAFETY: getuid takes no arguments and has no preconditions.
            Manager::Launchd(unsafe { libc::getuid() }, is_first)
        }
        _ => bail!("unsupported service manager"),
    };
    let current_path = env::var("PATH").ok();
    if action == Action::Install {
        // The hooks are extra: the service must start without them, too.
        match crate::setup::prepare(&home.join(LOG_DIR), &home) {
            Ok(true) => println!(
                "The daemon installs the hooks and skills of your agents. To remove them: axon setup --uninstall"
            ),
            Ok(false) => println!("Agent hooks and skills are off. To install them: axon setup"),
            Err(error) => eprintln!("warning: no agent hooks: {error:#}"),
        }
    }
    manager.apply(
        action,
        &home,
        &env::current_exe()?,
        config.as_deref(),
        current_path.as_deref(),
        std::thread::sleep,
        execute,
    )
}

fn execute(program: &str, args: &[&str], deadline: Option<Instant>) -> Result<i32> {
    let mut command = Command::new(program);
    command.args(args);
    let status = if let Some(deadline) = deadline {
        // launchctl print may itself stall. Bound it by the same deadline as
        // the poll loop and reap the child before returning on timeout.
        let mut child = command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("executing {program}"))?;
        loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                let _ = child.kill();
                child.wait()?;
                bail!("timed out waiting for {program}");
            }
            std::thread::sleep(left.min(Duration::from_millis(5)));
        }
    } else {
        command
            .status()
            .with_context(|| format!("executing {program}"))?
    };
    status
        .code()
        .with_context(|| format!("{program} terminated by signal"))
}

impl Manager {
    fn file(self) -> (&'static str, &'static str) {
        match self {
            Self::Systemd => (
                ".config/systemd/user/axon.service",
                "# axon managed service",
            ),
            Self::Launchd(..) => (
                "Library/LaunchAgents/com.axon.daemon.plist",
                "<!-- axon managed service -->",
            ),
        }
    }

    fn service_path(self, binary: &Path, current_path: Option<&str>) -> Result<String> {
        let mut entries: Vec<String> = Vec::new();
        let mut push_dir = |raw: &str| {
            let trimmed = if raw.len() > 1 {
                raw.trim_end_matches('/')
            } else {
                raw
            };
            if trimmed.is_empty()
                || !trimmed.starts_with('/')
                || trimmed.chars().any(char::is_control)
            {
                return;
            }
            if !entries.iter().any(|existing| existing == trimmed) {
                entries.push(trimmed.to_owned());
            }
        };

        for dir in current_path.unwrap_or("").split(':') {
            push_dir(dir);
        }

        let expanded_binary = axon_mesh::expand(binary.to_str().context("invalid service path")?)?;
        ensure!(
            !expanded_binary.contains(char::is_control),
            "control character in service path"
        );
        if let Some(parent) = Path::new(&expanded_binary).parent().and_then(Path::to_str) {
            push_dir(parent);
        }

        let fallbacks: &[&str] = match self {
            Self::Launchd(..) => &[
                "/opt/homebrew/bin",
                "/usr/local/bin",
                "/usr/bin",
                "/bin",
                "/usr/sbin",
                "/sbin",
            ],
            Self::Systemd => &["/usr/local/bin", "/usr/bin", "/bin"],
        };
        for dir in fallbacks {
            push_dir(dir);
        }
        Ok(entries.join(":"))
    }

    fn render(
        self,
        home: &Path,
        binary: &Path,
        config: Option<&Path>,
        current_path: Option<&str>,
    ) -> Result<String> {
        let path = |p: &Path| -> Result<String> {
            let s = axon_mesh::expand(p.to_str().context("invalid service path")?)?;
            ensure!(
                !s.contains(char::is_control),
                "control character in service path"
            );
            Ok(s)
        };
        let mut argv = vec![path(binary)?];
        if let Some(config) = config {
            argv.extend(["--config".into(), path(config)?]);
        }
        let svc_path = self.service_path(binary, current_path)?;

        // Keep the deployable examples and the installed services in sync.
        Ok(match self {
            Self::Systemd => {
                let quoted = argv
                    .iter()
                    .map(|arg| {
                        let escaped = arg
                            .replace('\\', "\\\\")
                            .replace('"', "\\\"")
                            .replace('%', "%%")
                            .replace('$', "$$");
                        format!("\"{escaped}\"")
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                // systemd Environment= expands % specifiers and C/quote escapes, not $VAR.
                let escaped_path = svc_path
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
                    .replace('%', "%%");
                include_str!("../../../deploy/axon.service")
                    .replace(
                        "Environment=\"PATH=/usr/local/bin:/usr/bin:/bin\"",
                        &format!("Environment=\"PATH={escaped_path}\""),
                    )
                    .replace("\"/usr/local/bin/axon\"", &quoted)
            }
            Self::Launchd(_, is_first) => {
                let xml = |arg: &str| {
                    let escaped = arg
                        .replace('&', "&amp;")
                        .replace('<', "&lt;")
                        .replace('>', "&gt;")
                        .replace('"', "&quot;")
                        .replace('\'', "&apos;");
                    format!("<string>{escaped}</string>")
                };
                let log = path(&home.join(LOG_DIR).join("daemon.log"))?;
                let strings = argv
                    .iter()
                    .map(|arg| xml(arg))
                    .collect::<Vec<_>>()
                    .join("\n    ");
                with_process_type(include_str!("../../../deploy/com.axon.daemon.plist"), is_first)
                    .replace(
                        "<string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>",
                        &xml(&svc_path),
                    )
                    .replace(
                        "<string>/Users/example/.local/state/axon/daemon.log</string>",
                        &xml(&log),
                    )
                    .replace("<string>/usr/local/bin/axon</string>", &strings)
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn apply(
        self,
        action: Action,
        home: &Path,
        binary: &Path,
        config: Option<&Path>,
        current_path: Option<&str>,
        mut sleep: impl FnMut(Duration),
        mut exec: impl FnMut(&str, &[&str], Option<Instant>) -> Result<i32>,
    ) -> Result<()> {
        use Action::*;
        let (file, marker) = self.file();
        let path = home.join(file);
        let installed = match fs::symlink_metadata(&path) {
            Ok(meta) => {
                ensure!(
                    meta.is_file() && fs::read_to_string(&path)?.lines().any(|l| l == marker),
                    "refusing to manage unowned service {}",
                    path.display()
                );
                true
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        // launchd reads the file only when it loads the job.
        let mut has_new_file = action == Install && installed;
        if action == Install {
            let body = self.render(home, binary, config, current_path)?;
            if matches!(self, Self::Launchd(..)) {
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(home.join(LOG_DIR))?;
            }
            atomic_write(&path, body.as_bytes(), 0o644, installed)?;
        } else if !installed {
            if action == Uninstall {
                return Ok(());
            }
            bail!("service not installed at {}", path.display());
        } else if action == Restart
            && let Self::Launchd(_, is_first) = self
        {
            let old = fs::read_to_string(&path)?;
            let new = with_process_type(&old, is_first);
            has_new_file = old != new;
            if has_new_file {
                atomic_write(&path, new.as_bytes(), 0o644, true)?;
            }
        }

        match self {
            Self::Systemd => {
                let mut ctl = |args: &[&str]| -> Result<()> {
                    let code = exec("systemctl", &[&["--user"][..], args].concat(), None)?;
                    ensure!(
                        code == 0,
                        "systemctl --user {} exited with {code}",
                        args.join(" ")
                    );
                    Ok(())
                };
                let unit = "axon.service";
                match action {
                    Install => {
                        ctl(&["daemon-reload"])?;
                        ctl(&["enable", unit])?;
                        ctl(&[if installed { "restart" } else { "start" }, unit])
                    }
                    Uninstall => {
                        ctl(&["disable", "--now", unit])?;
                        fs::remove_file(path)?;
                        ctl(&["daemon-reload"])
                    }
                    Start => ctl(&["start", unit]),
                    Stop => ctl(&["stop", unit]),
                    Restart => ctl(&["restart", unit]),
                    Status => ctl(&["status", "--no-pager", unit]),
                }
            }
            Self::Launchd(uid, _) => {
                let domain = format!("gui/{uid}");
                let target = format!("{domain}/com.axon.daemon");
                let file = path.to_str().context("invalid LaunchAgent path")?;
                let mut ctl = |args: &[&str], deadline| -> Result<bool> {
                    let code = exec("launchctl", args, deadline)?;
                    // A stopped KeepAlive job is unloaded. launchctl reports
                    // service-not-found (113) or ESRCH for an absent job.
                    if code == 113
                        || (matches!(args[0], "bootout" | "print") && code == libc::ESRCH)
                    {
                        return Ok(false);
                    }
                    ensure!(code == 0, "launchctl {} exited with {code}", args[0]);
                    Ok(true)
                };
                match action {
                    Stop | Uninstall => {
                        ctl(&["bootout", &target], None)?;
                        if action == Uninstall {
                            fs::remove_file(path)?;
                        }
                    }
                    Status => ensure!(ctl(&["print", &target], None)?, "service not loaded"),
                    Install | Start | Restart => {
                        if has_new_file && ctl(&["bootout", &target], None)? {
                            // bootout returns before launchd has removed the old job.
                            let deadline = Instant::now() + BOOTOUT_TIMEOUT;
                            let mut remaining = BOOTOUT_TIMEOUT;
                            while ctl(&["print", &target], Some(deadline))? {
                                let delay = POLL_INTERVAL
                                    .min(remaining)
                                    .min(deadline.saturating_duration_since(Instant::now()));
                                ensure!(
                                    !delay.is_zero(),
                                    "timed out waiting for launchd to unload {target}"
                                );
                                sleep(delay);
                                remaining -= delay;
                            }
                        }
                        let loaded = match action {
                            Start => ctl(&["kickstart", &target], None)?,
                            Restart if !has_new_file => ctl(&["kickstart", "-k", &target], None)?,
                            _ => false,
                        };
                        if !loaded {
                            ensure!(
                                ctl(&["bootstrap", &domain, file], None)?,
                                "failed to load service"
                            );
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Action::*;
    use clap::Parser;
    use std::os::unix::fs::symlink;

    #[test]
    fn systemd_arguments_and_shim_lifetime() {
        let unit = Manager::Systemd
            .render(
                Path::new("/home/example"),
                Path::new(r#"/opt/a b/"c\d%h/axon"#),
                Some(Path::new("/data/$HOME %n.toml")),
                Some("/home/example/.asdf/shims:/opt/tools/$bin %u:/usr/bin/"),
            )
            .unwrap();
        for line in [
            "# axon managed service",
            r#"Environment="PATH=/home/example/.asdf/shims:/opt/tools/$bin %%u:/usr/bin:/opt/a b/\"c\\d%%h:/usr/local/bin:/bin""#,
            r#"ExecStart="/opt/a b/\"c\\d%%h/axon" "--config" "/data/$$HOME %%n.toml" daemon"#,
            "KillMode=process",
            "OOMScoreAdjust=0",
            "OOMPolicy=continue",
            "Restart=always",
            "RestartSec=3",
        ] {
            assert!(unit.lines().any(|l| l == line), "{unit}");
        }
        assert!(
            Manager::Systemd
                .render(
                    Path::new("/home/example"),
                    Path::new("/a\nExecStart=/bin/sh"),
                    None,
                    None,
                )
                .is_err()
        );
    }

    #[test]
    fn launchd_arguments_and_shim_lifetime() {
        let plist = Manager::Launchd(501, true)
            .render(
                Path::new("/Users/A&B"),
                Path::new("/opt/it's <here>/axon"),
                Some(Path::new("/data/a&b\".toml")),
                Some("/Users/A&B/.asdf/shims:/Users/A&B/.local/bin:/usr/bin"),
            )
            .unwrap();
        for fragment in [
            "<!-- axon managed service -->",
            "<string>/opt/it&apos;s &lt;here&gt;/axon</string>",
            "<string>--config</string>",
            "<string>/data/a&amp;b&quot;.toml</string>",
            "<string>daemon</string>",
            "<key>PATH</key>\n    <string>/Users/A&amp;B/.asdf/shims:/Users/A&amp;B/.local/bin:/usr/bin:/opt/it&apos;s &lt;here&gt;:/opt/homebrew/bin:/usr/local/bin:/bin:/usr/sbin:/sbin</string>",
            "<key>RunAtLoad</key><true/>",
            "<key>KeepAlive</key><true/>",
            "<key>ProcessType</key><string>Interactive</string>",
            "<key>AbandonProcessGroup</key><true/>",
            "<key>StandardOutPath</key>\n  <string>/Users/A&amp;B/.local/state/axon/daemon.log</string>",
            "<key>StandardErrorPath</key>\n  <string>/Users/A&amp;B/.local/state/axon/daemon.log</string>",
        ] {
            assert!(plist.contains(fragment), "{plist}");
        }
    }

    #[test]
    fn service_path_filters_invalid_dedups_and_falls_back() {
        let path = Manager::Launchd(501, true)
            .service_path(
                Path::new("/Users/example/.local/bin/axon"),
                Some(
                    ":.:relative/bin:/bad\n/dir:/Users/example/.local/bin/:/Users/example/.asdf/shims:/Users/example/.asdf/shims:/usr/bin",
                ),
            )
            .unwrap();
        assert_eq!(
            path,
            "/Users/example/.local/bin:/Users/example/.asdf/shims:/usr/bin:/opt/homebrew/bin:/usr/local/bin:/bin:/usr/sbin:/sbin"
        );

        let systemd_fallback = Manager::Systemd
            .service_path(Path::new("/home/example/.local/bin/axon"), None)
            .unwrap();
        assert_eq!(
            systemd_fallback,
            "/home/example/.local/bin:/usr/local/bin:/usr/bin:/bin"
        );

        let launchd_fallback = Manager::Launchd(501, true)
            .service_path(Path::new("/usr/local/bin/axon"), None)
            .unwrap();
        assert_eq!(
            launchd_fallback,
            "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"
        );
    }

    #[test]
    fn service_lifecycle() -> Result<()> {
        for (manager, file) in [
            (Manager::Systemd, ".config/systemd/user/axon.service"),
            (
                Manager::Launchd(501, true),
                "Library/LaunchAgents/com.axon.daemon.plist",
            ),
        ] {
            let home = tempfile::tempdir()?;
            let path = home.path().join(file);
            let mut calls = vec![];
            for name in ["install", "status", "restart", "stop", "start", "uninstall"] {
                let crate::Command::Service(action) =
                    crate::Cli::try_parse_from(["axon", "service", name])?.command
                else {
                    panic!("service subcommand expected")
                };
                manager.apply(
                    action,
                    home.path(),
                    Path::new("/bin/axon"),
                    None,
                    None,
                    |_| panic!("unexpected wait"),
                    |program, args, _| {
                        calls.push(format!("{program} {}", args.join(" ")));
                        // After bootout the unloaded job must be bootstrapped.
                        Ok(if args[0] == "kickstart" && action == Start {
                            113
                        } else {
                            0
                        })
                    },
                )?;
                assert_eq!(path.exists(), action != Uninstall);
            }
            match manager {
                Manager::Systemd => assert_eq!(
                    calls,
                    [
                        "systemctl --user daemon-reload",
                        "systemctl --user enable axon.service",
                        "systemctl --user start axon.service",
                        "systemctl --user status --no-pager axon.service",
                        "systemctl --user restart axon.service",
                        "systemctl --user stop axon.service",
                        "systemctl --user start axon.service",
                        "systemctl --user disable --now axon.service",
                        "systemctl --user daemon-reload",
                    ]
                ),
                Manager::Launchd(..) => {
                    let bootstrap = format!("launchctl bootstrap gui/501 {}", path.display());
                    assert_eq!(
                        calls,
                        [
                            &bootstrap,
                            "launchctl print gui/501/com.axon.daemon",
                            "launchctl kickstart -k gui/501/com.axon.daemon",
                            "launchctl bootout gui/501/com.axon.daemon",
                            "launchctl kickstart gui/501/com.axon.daemon",
                            &bootstrap,
                            "launchctl bootout gui/501/com.axon.daemon",
                        ]
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn stalled_print_cannot_outlive_poll_budget() {
        let deadline = Instant::now() + Duration::from_millis(20);
        let error = execute("/bin/sleep", &["5"], Some(deadline)).unwrap_err();
        assert!(error.to_string().contains("timed out"));
    }

    #[test]
    fn launchd_reinstall_waits_for_unload() -> Result<()> {
        let home = tempfile::tempdir()?;
        let manager = Manager::Launchd(501, true);
        let path = home.path().join(manager.file().0);
        let binary = Path::new("/bin/axon");
        manager.apply(
            Install,
            home.path(),
            binary,
            None,
            None,
            |_| panic!(),
            |_, _, _| Ok(0),
        )?;
        assert!(home.path().join(LOG_DIR).is_dir());
        let mut commands = vec![];
        let mut delays = vec![];
        let mut replies = [0, 0, 0, 113, 0].into_iter();
        manager.apply(
            Install,
            home.path(),
            binary,
            None,
            None,
            |delay| delays.push(delay),
            |program, args, _| {
                assert_eq!(program, "launchctl");
                commands.push(args.join(" "));
                Ok(replies.next().unwrap())
            },
        )?;
        assert_eq!(
            commands,
            [
                "bootout gui/501/com.axon.daemon",
                "print gui/501/com.axon.daemon",
                "print gui/501/com.axon.daemon",
                "print gui/501/com.axon.daemon",
                &format!("bootstrap gui/501 {}", path.display()),
            ]
        );
        assert_eq!(delays, [Duration::from_millis(100); 2]);
        Ok(())
    }

    /// An update replaces the binary and restarts, and does not install again.
    #[test]
    fn launchd_restart_brings_an_old_file_up_to_date() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join(Manager::Launchd(501, true).file().0);
        let run = |action, is_first| -> Result<Vec<String>> {
            let mut commands = vec![];
            Manager::Launchd(501, is_first).apply(
                action,
                home.path(),
                Path::new("/bin/axon"),
                None,
                Some("/my/own/path"),
                |_| panic!("unexpected wait"),
                |_, args, _| {
                    commands.push(args[0].to_owned());
                    Ok(if args[0] == "print" { 113 } else { 0 })
                },
            )?;
            Ok(commands)
        };
        run(Install, false)?;
        let old = fs::read_to_string(&path)?;
        assert!(!old.contains("ProcessType") && old.contains("/my/own/path"));
        let reload = ["bootout", "print", "bootstrap"];
        assert_eq!(run(Restart, true)?, reload);
        let new = fs::read_to_string(&path)?;
        assert_eq!(new.replacen(PROCESS_TYPE, "", 1), old);
        assert_eq!(run(Restart, true)?, ["kickstart"]);
        // Switched off, and a type that somebody has chosen.
        assert_eq!(run(Restart, false)?, reload);
        assert_eq!(fs::read_to_string(&path)?, old);
        let own = new.replace("Interactive", "Adaptive");
        fs::write(&path, &own)?;
        for is_first in [true, false] {
            assert_eq!(run(Restart, is_first)?, ["kickstart"]);
            assert_eq!(fs::read_to_string(&path)?, own);
        }
        Ok(())
    }

    #[test]
    fn launchd_reinstall_does_not_bootstrap_on_timeout_or_print_failure() -> Result<()> {
        let home = tempfile::tempdir()?;
        let manager = Manager::Launchd(501, true);
        let binary = Path::new("/bin/axon");
        manager.apply(
            Install,
            home.path(),
            binary,
            None,
            None,
            |_| panic!(),
            |_, _, _| Ok(0),
        )?;
        for (code, expected, waited) in [
            (0, "timed out", BOOTOUT_TIMEOUT),
            (5, "exited with 5", Duration::ZERO),
        ] {
            let mut elapsed = Duration::ZERO;
            let error = manager
                .apply(
                    Install,
                    home.path(),
                    binary,
                    None,
                    None,
                    |delay| elapsed += delay,
                    |_, args, _| match args[0] {
                        "bootout" => Ok(0),
                        "print" => Ok(code),
                        other => panic!("unexpected {other}"),
                    },
                )
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            assert_eq!(elapsed, waited);
        }
        Ok(())
    }

    #[test]
    fn preserves_unmanaged_files_symlinks_and_failed_uninstalls() -> Result<()> {
        for manager in [Manager::Systemd, Manager::Launchd(501, true)] {
            let home = tempfile::tempdir()?;
            let path = home.path().join(manager.file().0);
            let binary = Path::new("/bin/axon");
            fs::create_dir_all(path.parent().unwrap())?;
            let user = format!("custom {}", manager.file().1);
            fs::write(&path, &user)?;
            for action in [Install, Uninstall] {
                assert!(
                    manager
                        .apply(
                            action,
                            home.path(),
                            binary,
                            None,
                            None,
                            |_| panic!(),
                            |_, _, _| panic!()
                        )
                        .is_err()
                );
                assert_eq!(fs::read_to_string(&path)?, user);
            }
            fs::remove_file(&path)?;
            let other = home.path().join("other");
            fs::write(&other, manager.file().1)?;
            symlink(&other, &path)?;
            assert!(
                manager
                    .apply(
                        Install,
                        home.path(),
                        binary,
                        None,
                        None,
                        |_| panic!(),
                        |_, _, _| panic!()
                    )
                    .is_err()
            );
            assert!(path.is_symlink());
            fs::remove_file(&path)?;
            manager.apply(
                Install,
                home.path(),
                binary,
                None,
                None,
                |_| panic!(),
                |_, _, _| Ok(0),
            )?;
            assert!(
                manager
                    .apply(
                        Uninstall,
                        home.path(),
                        binary,
                        None,
                        None,
                        |_| panic!(),
                        |_, _, _| Ok(1)
                    )
                    .is_err()
            );
            assert!(path.exists());
        }
        Ok(())
    }
}
