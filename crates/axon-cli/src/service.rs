use anyhow::{Context, Result, anyhow, bail, ensure};
use axon_proto::config::NodeConfig;
use axon_providers::hook_fs::atomic_write;
use clap::Subcommand;
use std::{
    env, fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

mod swap;
mod windows;
pub(super) use swap::Service;

const LOG_DIR: &str = ".local/state/axon";
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const LAUNCH_AGENT: &str = "Library/LaunchAgents/com.axon.daemon.plist";
/// launchd kills a daemon that does not end, 5 s after it has asked it to stop on
/// macOS 27, and according to its manual after 20. An hour would be no answer.
const RELOAD_TIMEOUT: Duration = Duration::from_secs(60);
/// launchctl itself can hang.
const LAUNCHCTL_TIMEOUT: Duration = Duration::from_secs(10);
/// So many times launchd may refuse a file while no old job is in the way.
const REFUSALS: u32 = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Subcommand)]
pub(super) enum Action {
    /// Install and start this executable with the selected configuration.
    Install,
    /// Stop and remove the managed service, preserving configuration and state.
    Uninstall {
        /// Also end the windows and what runs in them.
        #[arg(long)]
        end_windows: bool,
    },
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
const PROCESS_TYPE: &str = "<key>ProcessType</key><string>Interactive</string>";

/// Files of older versions have no process type. One that somebody has chosen
/// stays. None if the file has no place for it that is known here.
fn with_process_type(plist: &str, is_first: bool) -> Option<String> {
    const KEY: &str = "<key>ProcessType</key>";
    let has_type = plist.find(KEY);
    if is_first {
        if has_type.is_some() {
            return Some(plist.into());
        }
        // The end of the outermost one.
        let end = plist.rfind("</dict>")?;
        let rest: String = plist[end..].split_whitespace().collect();
        let line = plist[..end].rfind('\n').map_or(0, |at| at + 1);
        let at = if plist[line..end].trim().is_empty() {
            line
        } else {
            end
        };
        let (before, after) = plist.split_at(at);
        return (rest == "</dict></plist>").then(|| format!("{before}  {PROCESS_TYPE}\n{after}"));
    }
    let Some(start) = has_type else {
        return Some(plist.into());
    };
    let value = plist[start + KEY.len()..].trim_start();
    let Some(after) = value.strip_prefix("<string>Interactive</string>") else {
        return Some(plist.into());
    };
    let before = plist[..start].trim_end_matches([' ', '\t']);
    let after = after.trim_start_matches([' ', '\t']);
    Some(format!(
        "{before}{}",
        after.strip_prefix('\n').unwrap_or(after)
    ))
}

/// The configuration that the daemon of this file reads, if not the usual one.
fn config_of(plist: &str) -> Option<PathBuf> {
    let strings = |text: &str| -> Vec<String> {
        let values = text.split("<string>").skip(1);
        let values = values.filter_map(|value| Some(value.split_once("</string>")?.0));
        values.map(unescape).collect()
    };
    let after = |key: &str| Some(plist.split_once(&format!("<key>{key}</key>"))?.1);
    let args = after("ProgramArguments").and_then(|text| text.split_once("</array>"));
    let mut args = strings(args.unwrap_or_default().0).into_iter();
    while let Some(arg) = args.next() {
        if arg == "--config" {
            return args.next().map(PathBuf::from);
        }
        if let Some(path) = arg.strip_prefix("--config=") {
            return Some(path.into());
        }
    }
    let of_env = strings(after("AXON_CONFIG")?).into_iter().next()?;
    (!of_env.is_empty()).then(|| of_env.into())
}

/// The same for a unit of systemd.
fn config_of_unit(unit: &str) -> Option<PathBuf> {
    let value = |key: &'static str| {
        let lines = unit.lines();
        lines.filter_map(move |line| {
            line.trim()
                .strip_prefix(key)?
                .trim_start()
                .strip_prefix('=')
        })
    };
    let mut args = value("ExecStart").flat_map(words);
    while let Some(arg) = args.next() {
        if arg == "--config" {
            return args.next().map(PathBuf::from);
        }
        if let Some(path) = arg.strip_prefix("--config=") {
            return Some(path.into());
        }
    }
    let mut set = value("Environment").flat_map(words);
    let of_env = set.find_map(|set| Some(set.strip_prefix("AXON_CONFIG=")?.to_owned()))?;
    (!of_env.is_empty()).then(|| of_env.into())
}

/// As systemd splits them.
fn words(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut quote = None;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' | '\'' if quote == Some(c) => quote = None,
            '"' | '\'' if quote.is_none() => {
                quote = Some(c);
                word.get_or_insert_default();
            }
            c if c.is_whitespace() && quote.is_none() => words.extend(word.take()),
            _ => {
                let is_double = matches!(c, '%' | '$') && chars.peek() == Some(&c);
                let c = match c == '\\' || is_double {
                    true => chars.next().unwrap_or(c),
                    false => c,
                };
                word.get_or_insert_default().push(c);
            }
        }
    }
    words.extend(word);
    words
}

fn unescape(text: &str) -> String {
    let text = text.replace("&lt;", "<").replace("&gt;", ">");
    let text = text.replace("&quot;", "\"").replace("&apos;", "'");
    text.replace("&amp;", "&")
}

/// Whether the daemon goes before the programs in its panes.
fn is_first(action: Action, home: &Path, config: Option<&Path>) -> bool {
    let of_file = || config_of(&fs::read_to_string(home.join(LAUNCH_AGENT)).ok()?);
    let config = match action {
        Action::Install => config.map(Path::to_owned),
        // Another one, or none, may be set where this runs.
        _ => of_file().or_else(|| Some(home.join(".config/axon/config.toml"))),
    };
    // The daemon reports a file that it cannot read.
    axon_mesh::load_config(config.as_deref()).map_or(true, |(config, _)| config.cpu_priority)
}

pub(super) fn run(action: Action, config: Option<PathBuf>) -> Result<()> {
    let home = PathBuf::from(env::var("HOME")?);
    ensure!(home.is_absolute(), "service requires an absolute HOME");
    let config = config.or_else(axon_mesh::config_from_env);
    let manager = match env::consts::OS {
        "linux" => Manager::Systemd,
        "macos" => {
            let is_first = is_first(action, &home, config.as_deref());
            // SAFETY: getuid takes no arguments and has no preconditions.
            Manager::Launchd(unsafe { libc::getuid() }, is_first)
        }
        _ => bail!("unsupported service manager"),
    };
    if matches!(manager, Manager::Systemd) {
        check_systemd(&home, action)?;
    }
    // Before the file that names it is gone.
    let settings = manager.settings(&home, config.as_deref());
    let ends_later = matches!(action, Action::Uninstall { .. }) && manager.is_loaded(&home);
    let current_path = env::var("PATH").ok();
    if action == Action::Install {
        write_default_config(config.as_deref());
        // The hooks are extra: the service must start without them, too.
        match crate::setup::prepare(&home.join(LOG_DIR), &home) {
            Ok(true) => println!(
                "The daemon installs the hooks and skills of your agents. To remove them: axon setup --uninstall"
            ),
            Ok(false) => println!("Agent hooks and skills are off. To install them: axon setup"),
            Err(error) => eprintln!("warning: no agent hooks: {error:#}"),
        }
    }
    let result = manager.apply(
        action,
        &home,
        &env::current_exe()?,
        config.as_deref(),
        current_path.as_deref(),
        std::thread::sleep,
        execute,
    );
    if matches!(manager, Manager::Systemd)
        && (result.is_ok() || !matches!(action, Action::Install))
        && let Some(user) = ends_at_logout(action, loginctl)
    {
        eprintln!(
            "When you log out of this machine, systemd stops Axon and every window. To keep them running: sudo loginctl enable-linger {user}"
        );
    }
    result?;
    match action {
        Action::Status => {
            match settings {
                Ok(settings) => {
                    let (problems, language) =
                        crate::client::state_of_daemon(&settings.unix_socket);
                    for problem in problems {
                        eprintln!("warning: {problem}");
                    }
                    if let Some(language) = language {
                        println!(
                            "Language of notifications and other texts for you: {}. To change it: `language` in config.toml, \"en\" or \"zh\"",
                            language.code()
                        );
                    }
                }
                Err(error) => eprintln!("warning: {error:#}"),
            }
            Ok(())
        }
        Action::Uninstall { end_windows } => {
            windows::after_uninstall(settings, end_windows, ends_later)
        }
        _ => Ok(()),
    }
}

fn manager_of_this_system() -> Option<Manager> {
    match env::consts::OS {
        "linux" => Some(Manager::Systemd),
        "macos" => Some(Manager::Launchd(0, true)),
        _ => None,
    }
}

/// Whether `axon service install` has been here.
pub(super) fn is_installed() -> bool {
    let (Some(home), Some(manager)) = (env::var_os("HOME"), manager_of_this_system()) else {
        return false;
    };
    let (file, marker) = manager.file();
    fs::read_to_string(Path::new(&home).join(file))
        .is_ok_and(|text| text.lines().any(|line| line == marker))
}

/// What a new user gets to edit. It changes nothing.
const DEFAULT_CONFIG: &str = include_str!("../../../deploy/config.default.toml");

/// With the name that this machine has now, so that another host name does not
/// change it. A database keeps the name that it has.
pub(super) fn default_config() -> String {
    let now = NodeConfig::default();
    let owner =
        axon_mesh::expand(&now.db_path).and_then(|path| Ok(axon_dispatch::Store::owner_of(path)?));
    match owner {
        Ok(owner) => with_name(&owner.unwrap_or(now.node_id)),
        // The daemon will tell what is wrong with it.
        Err(_) => DEFAULT_CONFIG.into(),
    }
}

fn with_name(name: &str) -> String {
    DEFAULT_CONFIG.replace("# node_id = \"alpha\"", &format!("node_id = \"{name}\""))
}

/// Only in the usual place: a wrong `--config` must not become a new file. The
/// daemon runs without the file, too.
pub(super) fn write_default_config(config: Option<&Path>) {
    if config.is_some() || axon_mesh::config_from_env().is_some() {
        return;
    }
    let Ok(path) = axon_mesh::config_path(None) else {
        return;
    };
    // A link that leads nowhere belongs to somebody.
    if fs::symlink_metadata(&path).is_ok() {
        return;
    }
    match atomic_write(&path, default_config().as_bytes(), 0o600, false) {
        Ok(()) => eprintln!("The settings are in {}", path.display()),
        Err(error) => eprintln!("warning: cannot write {}: {error:#}", path.display()),
    }
}

/// Without a session of systemd every command would fail with a riddle.
fn check_systemd(home: &Path, action: Action) -> Result<()> {
    let is_installed = home.join(Manager::Systemd.file().0).exists();
    if action != Action::Install && !is_installed {
        return Ok(());
    }
    let answer = Command::new("systemctl")
        .args(["--user", "show-environment"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if answer.is_ok_and(|status| status.success()) {
        return Ok(());
    }
    // As systemctl itself finds out.
    let runs = Path::new("/run/systemd/system").exists();
    bail!(no_systemd(runs));
}

fn no_systemd(runs: bool) -> &'static str {
    match runs {
        true => {
            "this shell has no systemd session, as after su or sudo. Log in as the user itself, for example with ssh, and run this again. Or run Axon without a service, in a terminal that stays open: axon daemon"
        }
        false => {
            "this system does not run systemd, so there is no service to manage. Axon is installed and works without it. Run it in a terminal that stays open, for example in tmux: axon daemon"
        }
    }
}

/// For whoever finds no daemon.
pub(super) fn how_to_start() -> &'static str {
    match is_installed() {
        true => "To start it: axon service start. If it does not stay: axon service status",
        false => {
            "To start it, now and after every login: axon service install. Or only in this terminal: axon daemon"
        }
    }
}

/// The end of a sentence, for whoever has to start the daemon or start it again.
pub(super) fn how_to_restart() -> &'static str {
    match is_installed() {
        true => "run: axon service restart",
        false => "stop `axon daemon` if it runs, and start it again: axon daemon",
    }
}

/// The user, if systemd ends the daemon and all panes as soon as they log out. An
/// installation first tries to change that, which a desktop often allows.
fn ends_at_logout(
    action: Action,
    mut loginctl: impl FnMut(&[&str]) -> Option<String>,
) -> Option<String> {
    if !matches!(action, Action::Install | Action::Status) {
        return None;
    }
    // SAFETY: getuid takes no arguments and has no preconditions.
    let uid = unsafe { libc::getuid() }.to_string();
    let user_without = |loginctl: &mut dyn FnMut(&[&str]) -> Option<String>| {
        let shown = loginctl(&["show-user", &uid, "--property=Name", "--property=Linger"])?;
        let value = |key| shown.lines().find_map(|line| line.strip_prefix(key));
        // Nothing is known of a user who is not logged in.
        (value("Linger=")? == "no").then(|| value("Name=").unwrap_or("$USER").to_owned())
    };
    let user = user_without(&mut loginctl)?;
    if action == Action::Install {
        loginctl(&["--no-ask-password", "enable-linger", &uid]);
        return user_without(&mut loginctl);
    }
    Some(user)
}

/// What it prints, if it succeeds in time.
fn loginctl(args: &[&str]) -> Option<String> {
    let mut child = Command::new("loginctl")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while child.try_wait().ok()?.is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let out = child.wait_with_output().ok()?;
    (out.status.success()).then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Between unloading and loading there is no daemon. While this lives, neither
/// Ctrl-C nor a lost connection leaves it like that, here and for launchctl.
struct Uninterrupted([(libc::c_int, libc::sighandler_t); 3]);

impl Uninterrupted {
    fn begin() -> Self {
        Self([libc::SIGHUP, libc::SIGINT, libc::SIGTERM].map(|signal| {
            // SAFETY: ignoring a signal has no preconditions.
            (signal, unsafe { libc::signal(signal, libc::SIG_IGN) })
        }))
    }
}

impl Drop for Uninterrupted {
    fn drop(&mut self) {
        for (signal, before) in self.0 {
            // SAFETY: this is what was there before.
            unsafe { libc::signal(signal, before) };
        }
    }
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
            Self::Launchd(..) => (LAUNCH_AGENT, "<!-- axon managed service -->"),
        }
    }

    /// Those of the installed service, which can be others than those of this
    /// shell. Without a service, those of this shell.
    fn settings(self, home: &Path, config: Option<&Path>) -> Result<NodeConfig> {
        let (file, marker) = self.file();
        let text = fs::read_to_string(home.join(file)).unwrap_or_default();
        if !text.lines().any(|line| line == marker) {
            return Ok(axon_mesh::load_config(config)?.0);
        }
        let named = match self {
            Self::Systemd => config_of_unit(&text),
            Self::Launchd(..) => config_of(&text),
        };
        let usual = home.join(".config/axon/config.toml");
        // The usual one need not exist.
        if named.is_none() && !usual.exists() {
            return Ok(axon_mesh::config_from(&usual, "")?.0);
        }
        Ok(axon_mesh::load_config(Some(&named.unwrap_or(usual)))?.0)
    }

    /// Whether launchd has the job of this file, and so ends the daemon after the
    /// answer. systemctl answers when it has ended.
    fn is_loaded(self, home: &Path) -> bool {
        let Self::Launchd(uid, _) = self else {
            return false;
        };
        if !home.join(LAUNCH_AGENT).exists() {
            return false;
        }
        let target = format!("gui/{uid}/com.axon.daemon");
        let deadline = Some(Instant::now() + LAUNCHCTL_TIMEOUT);
        execute("launchctl", &["print", &target], deadline).is_ok_and(|code| code == 0)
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
                    .context("the template has no place for the process type")?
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
        sleep: impl FnMut(Duration),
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
        // launchd reads the file only when it loads the job. This is what it has
        // now, if that is something else.
        let mut old_file = match action == Install && installed {
            true => Some(fs::read_to_string(&path)?),
            false => None,
        };
        // From the new file until launchd has read it.
        let mut _uninterrupted = None;
        if action == Install {
            let body = self.render(home, binary, config, current_path)?;
            if old_file.is_some() && matches!(self, Self::Launchd(..)) {
                _uninterrupted = Some(Uninterrupted::begin());
            }
            if matches!(self, Self::Launchd(..)) {
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(home.join(LOG_DIR))?;
            }
            atomic_write(&path, body.as_bytes(), 0o644, installed)?;
        } else if !installed {
            if matches!(action, Uninstall { .. }) {
                return Ok(());
            }
            bail!("service not installed at {}", path.display());
        } else if action == Restart
            && let Self::Launchd(_, is_first) = self
        {
            let old = fs::read_to_string(&path)?;
            match with_process_type(&old, is_first) {
                Some(new) if new != old => {
                    _uninterrupted = Some(Uninterrupted::begin());
                    atomic_write(&path, new.as_bytes(), 0o644, true)?;
                    old_file = Some(old);
                }
                Some(_) => {}
                None => eprintln!(
                    "warning: the form of {} is not known, so it stays as it is. For fast typing on a busy Mac, add this before the last </dict> and run it again:\n  {PROCESS_TYPE}",
                    path.display()
                ),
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
                    Uninstall { .. } => {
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
                    Stop | Uninstall { .. } => {
                        ctl(&["bootout", &target], None)?;
                        if matches!(action, Uninstall { .. }) {
                            fs::remove_file(path)?;
                        }
                    }
                    Status => ensure!(ctl(&["print", &target], None)?, "service not loaded"),
                    Install | Restart if old_file.is_some() => {
                        let old = old_file.unwrap_or_default();
                        let old = || atomic_write(&path, old.as_bytes(), 0o644, true);
                        reload(&target, &domain, file, old, ctl, sleep)?;
                    }
                    Install | Start | Restart => {
                        // Of a daemon that does not end, this takes some 10 s.
                        let deadline = Some(Instant::now() + RELOAD_TIMEOUT);
                        let loaded = match action {
                            Start => ctl(&["kickstart", &target], deadline)?,
                            Restart => ctl(&["kickstart", "-k", &target], deadline)?,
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

/// Takes the job out and loads it again from its file. In between there is no
/// daemon, so no failure on the way ends this before the job is back.
fn reload(
    target: &str,
    domain: &str,
    file: &str,
    put_old_file_back: impl Fn() -> Result<()>,
    mut ctl: impl FnMut(&[&str], Option<Instant>) -> Result<bool>,
    mut sleep: impl FnMut(Duration),
) -> Result<()> {
    let mut ctl = |args: &[&str]| ctl(args, Some(Instant::now() + LAUNCHCTL_TIMEOUT));
    let start = Instant::now();
    let mut waited = Duration::ZERO;
    let mut unloaded = ctl(&["bootout", target]);
    let (mut refusals, mut why) = (0, None);
    let mut is_old_file = false;
    while waited.max(start.elapsed()) < RELOAD_TIMEOUT {
        // bootout returns before launchd has removed the job, which it does when
        // the daemon has ended.
        let is_there = ctl(&["print", target]);
        if unloaded.is_err() && !matches!(is_there, Ok(false)) {
            unloaded = ctl(&["bootout", target]);
        }
        // Without an answer it may be there or not, so it is worth a try.
        if !matches!(is_there, Ok(true)) {
            match ctl(&["bootstrap", domain, file]) {
                Ok(true) if is_old_file => {
                    let why = why.unwrap_or_else(|| anyhow!("unknown error"));
                    return Err(why.context(format!(
                        "launchd does not take the new {file}. The daemon runs again, with the file as it was before"
                    )));
                }
                Ok(true) => return Ok(()),
                Ok(false) => why = Some(anyhow!("there is no {domain}")),
                Err(error) => why = Some(error),
            }
            // As long as the old job is there, that says nothing about the file.
            refusals += u32::from(is_there.is_ok());
            if refusals == REFUSALS && !is_old_file {
                is_old_file = put_old_file_back().is_ok();
            }
        }
        sleep(POLL_INTERVAL);
        waited += POLL_INTERVAL;
    }
    let why = why.or(unloaded.err());
    let why = why.unwrap_or_else(|| anyhow!("the old daemon has not ended"));
    let file = file.replace('\'', r"'\''");
    Err(why.context(format!(
        "THE AXON DAEMON MAY NOT BE RUNNING. Your panes go on, but nothing reaches them until you run this:\n\n  launchctl bootout {target}; sleep 6; launchctl bootstrap {domain} '{file}'\n"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use Action::*;
    use clap::Parser;
    use std::{cell::RefCell, collections::HashMap, os::unix::fs::symlink};

    const UNINSTALL: Action = Uninstall { end_windows: false };

    #[test]
    fn the_first_configuration_changes_nothing() {
        let first: NodeConfig = DEFAULT_CONFIG.parse().unwrap();
        assert!(first == NodeConfig::default());
        let named: NodeConfig = with_name("beta").parse().unwrap();
        let node_id = "beta".to_owned();
        assert!(named == NodeConfig { node_id, ..first });
    }

    #[test]
    fn the_settings_are_those_of_the_installed_service() {
        let home = tempfile::tempdir().unwrap();
        // Without a name in the file it is the one in the database of the user.
        const ALONE: &str = "AXON_TEST_HAS_ITS_OWN_HOME";
        if env::var_os(ALONE).is_none() {
            let name = "service::tests::the_settings_are_those_of_the_installed_service";
            let mut again = Command::new(env::current_exe().unwrap());
            again.args(["--exact", name]).env("HOME", home.path());
            let done = again.env(ALONE, "1").output().unwrap();
            let said = String::from_utf8_lossy(&done.stdout);
            assert!(done.status.success() && said.contains("1 passed"), "{said}");
            return;
        }
        let odd = home.path().join("an \"odd\" 100%$ \\ name.toml");
        fs::write(&odd, "node_id = 'odd'").unwrap();
        let shell = home.path().join("shell.toml");
        fs::write(&shell, "node_id = 'shell'").unwrap();
        for manager in [Manager::Systemd, Manager::Launchd(501, true)] {
            let name = || Some(manager.settings(home.path(), Some(&shell)).ok()?.node_id);
            let file = home.path().join(manager.file().0);
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            assert_eq!(name().as_deref(), Some("shell"));
            let install = |config: Option<&Path>| {
                let text = manager.render(home.path(), Path::new("/bin/axon"), config, None);
                fs::write(&file, text.unwrap()).unwrap();
            };
            install(Some(&odd));
            assert_eq!(name().as_deref(), Some("odd"));
            // The usual one, which need not exist.
            install(None);
            assert_eq!(name(), Some(NodeConfig::default().node_id));
            let usual = home.path().join(".config/axon/config.toml");
            fs::create_dir_all(usual.parent().unwrap()).unwrap();
            fs::write(&usual, "node_id = 'usual'").unwrap();
            assert_eq!(name().as_deref(), Some("usual"));
            fs::write(&usual, "node_id = ").unwrap();
            assert_eq!(name(), None);
            fs::remove_file(&usual).unwrap();
        }
        let unit = "Environment=A=1 \"AXON_CONFIG=/a b.toml\"\nExecStart=/bin/axon daemon";
        assert_eq!(config_of_unit(unit), Some("/a b.toml".into()));
    }

    #[test]
    fn without_systemd_the_user_hears_of_the_other_way() {
        for runs in [true, false] {
            assert!(no_systemd(runs).ends_with("axon daemon"));
        }
        let home = tempfile::tempdir().unwrap();
        // Nothing to manage, so nothing to complain about.
        assert!(check_systemd(home.path(), UNINSTALL).is_ok());
    }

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
    fn who_logs_out_hears_of_it_before() {
        // Whether lingering is on, and whether the user may turn it on.
        let run = |action, on: bool, may: bool| {
            let (on, mut asked) = (RefCell::new(on), false);
            let user = ends_at_logout(action, |args| match args {
                ["show-user", _, ..] => Some(format!(
                    "Name=neo\nLinger={}\n",
                    if *on.borrow() { "yes" } else { "no" }
                )),
                ["--no-ask-password", "enable-linger", _] => {
                    asked = true;
                    on.replace(may);
                    may.then(String::new)
                }
                _ => panic!("{args:?}"),
            });
            (user, asked)
        };
        let neo = || Some("neo".to_owned());
        assert_eq!(run(Install, true, true), (None, false));
        assert_eq!(run(Install, false, true), (None, true));
        assert_eq!(run(Install, false, false), (neo(), true));
        // Only an installation changes something.
        assert_eq!(run(Status, false, true), (neo(), false));
        assert_eq!(run(Status, true, true), (None, false));
        assert_eq!(run(Restart, false, true), (None, false));
        assert_eq!(run(UNINSTALL, false, true), (None, false));
        // Without systemd-logind there is nothing to say.
        assert_eq!(ends_at_logout(Install, |_| None), None);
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
                assert_eq!(path.exists(), !matches!(action, Uninstall { .. }));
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
        assert_eq!(new.replacen(&format!("  {PROCESS_TYPE}\n"), "", 1), old);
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

    /// What the n-th call of this name answers instead.
    type Fails = fn(&str, u32) -> Option<Result<i32>>;

    /// launchd with a daemon that needs some time to end. The clock goes on with
    /// each wait.
    struct Launchd {
        now: Duration,
        takes: Duration,
        /// Until when the job is there, once it is to go.
        leaves: Option<Duration>,
        is_loaded: bool,
        /// The calls so far by their name.
        calls: HashMap<String, u32>,
        fails: Fails,
        refuses: &'static str,
    }

    impl Launchd {
        fn call(&mut self, args: &[&str]) -> Result<i32> {
            let count = self.calls.entry(args[0].into()).or_default();
            *count += 1;
            if let Some(answer) = (self.fails)(args[0], *count) {
                return answer;
            }
            if self.leaves.is_some_and(|at| self.now >= at) {
                (self.is_loaded, self.leaves) = (false, None);
            }
            Ok(match args[0] {
                "print" if self.is_loaded => 0,
                "bootout" if self.is_loaded => {
                    self.leaves = Some(self.now + self.takes);
                    0
                }
                "print" | "bootout" => 113,
                "bootstrap" if self.is_loaded => 5,
                "bootstrap" if fs::read_to_string(args[2])?.contains(self.refuses) => 5,
                "bootstrap" => {
                    self.is_loaded = true;
                    0
                }
                other => panic!("unexpected {other}"),
            })
        }
    }

    /// An update of a daemon whose file has no process type yet.
    fn update(
        takes: u64,
        fails: Fails,
        refuses: &'static str,
    ) -> Result<(Launchd, String, Result<()>)> {
        let home = tempfile::tempdir()?;
        let run = |action, is_first, launchd: &RefCell<Launchd>| {
            Manager::Launchd(501, is_first).apply(
                action,
                home.path(),
                Path::new("/bin/axon"),
                None,
                None,
                |pause| launchd.borrow_mut().now += pause,
                |_, args, _| launchd.borrow_mut().call(args),
            )
        };
        let launchd = RefCell::new(Launchd {
            now: Duration::ZERO,
            takes: Duration::from_secs(takes),
            leaves: None,
            is_loaded: false,
            calls: HashMap::new(),
            fails: |_, _| None,
            refuses: "nothing",
        });
        run(Install, false, &launchd)?;
        launchd.borrow_mut().calls.clear();
        (launchd.borrow_mut().fails, launchd.borrow_mut().refuses) = (fails, refuses);
        let result = run(Restart, true, &launchd);
        let file = fs::read_to_string(home.path().join(LAUNCH_AGENT))?;
        Ok((launchd.into_inner(), file, result))
    }

    #[test]
    fn launchd_has_the_daemon_again_whatever_happens_on_the_way() -> Result<()> {
        // 5 s are what launchd gives it, and the version before this takes 12.
        for takes in [0, 5, 6, 12, 25, 50] {
            let (launchd, file, result) = update(takes, |_, _| None, "nothing")?;
            result?;
            assert!(launchd.is_loaded && file.contains(PROCESS_TYPE));
            assert!(launchd.leaves.is_none(), "still the old one");
            assert!(launchd.now <= Duration::from_secs(takes + 1));
        }
        // Neither does it take the new file back while the old daemon ends, nor
        // forget to ask that one again.
        for bootout in [1, 3] {
            let fails: Fails = match bootout {
                1 => |name, _| (name == "print").then_some(Ok(5)),
                _ => |name, n| (name == "print" || name == "bootout" && n < 3).then_some(Ok(5)),
            };
            let (launchd, file, result) = update(12, fails, "nothing")?;
            result?;
            assert!(launchd.is_loaded && launchd.leaves.is_none());
            assert!(file.contains(PROCESS_TYPE), "the old file is back");
            assert_eq!(launchd.calls["bootout"], bootout);
        }
        let fails: [Fails; 5] = [
            |name, n| (name == "bootout" && n < 3).then_some(Ok(5)),
            |name, n| (name == "bootout" && n < 3).then(|| bail!("timed out")),
            |name, _| (name == "print").then_some(Ok(5)),
            |name, _| (name == "print").then(|| bail!("timed out")),
            |name, n| (name == "bootstrap" && n < 20).then_some(Ok(37)),
        ];
        for (n, fails) in fails.into_iter().enumerate() {
            let (launchd, file, result) = update(3, fails, "nothing")?;
            assert!(result.is_ok(), "{n}: {result:?}");
            assert!(launchd.is_loaded && launchd.leaves.is_none(), "{n}");
            assert!(file.contains(PROCESS_TYPE), "{n}");
        }
        Ok(())
    }

    /// Alone in its process, for signals are for all of it.
    #[test]
    fn only_a_reload_cannot_be_interrupted() {
        let name = "service::tests::signals_during_a_reload_and_a_restart";
        let status = Command::new(env::current_exe().unwrap())
            .args([name, "--exact", "--ignored"])
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    #[ignore = "run by the test before this one"]
    fn signals_during_a_reload_and_a_restart() -> Result<()> {
        // Another test may have ignored them just when it started this process.
        for signal in [libc::SIGHUP, libc::SIGINT, libc::SIGTERM] {
            // SAFETY: the default has no preconditions.
            unsafe { libc::signal(signal, libc::SIG_DFL) };
        }
        let is_ignored = || {
            [libc::SIGHUP, libc::SIGINT, libc::SIGTERM].map(|signal| {
                // SAFETY: only reads what there is, into a structure of its own.
                unsafe {
                    let mut now: libc::sigaction = std::mem::zeroed();
                    assert_eq!(libc::sigaction(signal, std::ptr::null(), &mut now), 0);
                    now.sa_sigaction == libc::SIG_IGN
                }
            })
        };
        let home = tempfile::tempdir()?;
        let run = |action, is_first, fails: bool| {
            let mut calls = vec![];
            let result = Manager::Launchd(501, is_first).apply(
                action,
                home.path(),
                Path::new("/bin/axon"),
                None,
                None,
                |_| {},
                |_, args, deadline| {
                    let ignored = is_ignored();
                    assert!(ignored.iter().all(|i| *i == ignored[0]));
                    calls.push((args[0].to_owned(), ignored[0], deadline.is_some()));
                    ensure!(!fails, "launchctl hangs");
                    Ok(if args[0] == "print" { 113 } else { 0 })
                },
            );
            assert_eq!(result.is_ok(), !fails);
            assert_eq!(is_ignored(), [false; 3], "as before");
            Ok::<_, anyhow::Error>(calls)
        };
        let call = |name: &str, ignored, has_limit| (name.to_owned(), ignored, has_limit);
        let reload = ["bootout", "print", "bootstrap"].map(|name| call(name, true, true));
        assert_eq!(
            run(Install, false, false)?,
            [call("bootstrap", false, false)]
        );
        assert_eq!(run(Install, false, false)?, reload);
        assert_eq!(run(Restart, true, false)?, reload);
        assert_eq!(run(Restart, true, false)?, [call("kickstart", false, true)]);
        assert_eq!(run(Start, true, false)?, [call("kickstart", false, true)]);
        assert_eq!(run(Restart, true, true)?, [call("kickstart", false, true)]);
        Ok(())
    }

    #[test]
    fn launchd_gets_the_old_file_if_it_does_not_take_the_new_one() -> Result<()> {
        let (launchd, file, result) = update(1, |_, _| None, "ProcessType")?;
        let error = format!("{:#}", result.unwrap_err());
        assert!(
            error.contains("with the file as it was before") && error.contains("exited with 5")
        );
        assert!(launchd.is_loaded && !file.contains("ProcessType"));
        Ok(())
    }

    #[test]
    fn without_a_daemon_the_user_is_told_what_to_run() -> Result<()> {
        let (launchd, _, result) = update(1, |_, _| None, "axon managed")?;
        assert!(!launchd.is_loaded && launchd.now >= Duration::from_secs(50));
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("MAY NOT BE RUNNING"), "{error}");
        let command = error.lines().find(|l| l.starts_with("  launchctl"));
        let command = command.context("no command")?;
        assert!(
            command.contains("; launchctl bootstrap gui/501 '/"),
            "{error}"
        );
        assert!(command.ends_with("com.axon.daemon.plist'"), "{error}");
        // The shell reads it.
        let status = Command::new("sh").args(["-n", "-c", command]).status()?;
        assert!(status.success());
        Ok(())
    }

    #[test]
    fn a_launch_agent_is_changed_whatever_its_indentation() -> Result<()> {
        let own = Manager::Launchd(501, false).render(
            Path::new("/Users/example"),
            Path::new("/bin/axon"),
            None,
            None,
        )?;
        let tabs = own.replace("  ", "\t").replace("><", ">\n\t<");
        let one_line = own.replace('\n', "");
        let words = |text: &str| text.split_whitespace().collect::<String>();
        for old in [
            &own,
            &tabs,
            &one_line,
            &own.replace("AbandonProcessGroup", "Nice"),
        ] {
            let new = with_process_type(old, true).context("no place")?;
            let (before, after) = new.split_once(PROCESS_TYPE).context("nothing added")?;
            assert!(words(after) == "</dict></plist>", "{new}");
            assert!(!before.contains("ProcessType"));
            assert_eq!(with_process_type(&new, true).as_ref(), Some(&new));
            let back = with_process_type(&new, false).unwrap();
            assert_eq!(words(&back), words(old));
            // As another program would write it.
            let spread = new.replace("</key><string>I", "</key>\n\t<string>I");
            let back = with_process_type(&spread, false).unwrap();
            assert_eq!(words(&back), words(old));
        }
        assert_eq!(with_process_type("<plist><array/></plist>", true), None);
        assert_eq!(with_process_type("<!-- </dict> -->", true), None);
        Ok(())
    }

    #[test]
    fn a_restart_heeds_the_configuration_of_the_service() -> Result<()> {
        let home = tempfile::tempdir()?;
        let config = home.path().join("a & 'b'.toml");
        fs::write(&config, "node_id = \"a\"\ncpu_priority = false\n")?;
        let install = |config| -> Result<String> {
            let plist = Manager::Launchd(501, true).render(
                home.path(),
                Path::new("/bin/axon"),
                config,
                None,
            )?;
            let path = home.path().join(LAUNCH_AGENT);
            fs::create_dir_all(path.parent().unwrap())?;
            fs::write(path, &plist)?;
            Ok(plist)
        };
        let plist = install(Some(&config))?;
        assert_eq!(config_of(&plist).as_ref(), Some(&config));
        assert!(!is_first(Restart, home.path(), None));
        // Installed without one, it has nothing to do with the one given here.
        assert_eq!(config_of(&install(None)?), None);
        assert!(is_first(Restart, home.path(), Some(&config)));
        assert!(!is_first(Install, home.path(), Some(&config)));
        let usual = home.path().join(".config/axon/config.toml");
        fs::create_dir_all(usual.parent().unwrap())?;
        fs::copy(&config, usual)?;
        assert!(!is_first(Restart, home.path(), None));

        let with_env = plist.replace("--config", "--other").replace(
            "<key>PATH</key>",
            "<key>AXON_CONFIG</key><string>/env.toml</string><key>PATH</key>",
        );
        assert_eq!(config_of(&with_env), Some("/env.toml".into()));
        let joined = plist.replace("--config</string>\n    <string>", "--config=");
        assert_eq!(config_of(&joined), Some(config));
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
            for action in [Install, UNINSTALL] {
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
                        UNINSTALL,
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
