//! Stops the installed service and starts it again, for an update that puts
//! another program in its place in between.
use super::{LAUNCHCTL_TIMEOUT, Manager, POLL_INTERVAL, RELOAD_TIMEOUT, Uninterrupted, execute};
use anyhow::{Context, Result, anyhow, bail, ensure};
use axon_proto::config::NodeConfig;
use std::{
    env, fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const UNIT: &str = "axon.service";
/// systemd kills what does not end after 90 s.
const SYSTEMCTL_TIMEOUT: Duration = Duration::from_secs(100);

pub(crate) struct Service {
    manager: Manager,
    file: PathBuf,
    pub(crate) settings: NodeConfig,
}

impl Service {
    /// None if `axon service install` has not been here.
    pub(crate) fn installed(config: Option<&Path>) -> Result<Option<Self>> {
        if !super::is_installed() {
            return Ok(None);
        }
        let home = PathBuf::from(env::var("HOME")?);
        let manager = match env::consts::OS {
            "linux" => Manager::Systemd,
            // SAFETY: getuid takes no arguments and has no preconditions.
            "macos" => Manager::Launchd(unsafe { libc::getuid() }, true),
            _ => bail!("unsupported service manager"),
        };
        Ok(Some(Self {
            manager,
            file: home.join(manager.file().0),
            settings: manager.settings(&home, config)?,
        }))
    }

    /// Neither Ctrl-C nor a lost connection ends this process while it lives.
    pub(crate) fn uninterrupted() -> impl Drop {
        Uninterrupted::begin()
    }

    /// Returns when no daemon has the database any more.
    pub(crate) fn stop(&self) -> Result<()> {
        match self.manager {
            Manager::Systemd => systemctl(&["stop", UNIT])?,
            Manager::Launchd(uid, _) => {
                let target = format!("gui/{uid}/com.axon.daemon");
                launchctl(&["bootout", &target])?;
                // It answers before it has removed the job.
                let is_gone = || Ok(!launchctl(&["print", &target])?);
                wait(is_gone).context("launchd does not end the daemon")?;
            }
        }
        let is_free = || is_free(&self.settings.unix_socket);
        wait(is_free).context("another Axon daemon runs, which is not the service")
    }

    pub(crate) fn start(&self) -> Result<()> {
        match self.manager {
            Manager::Systemd => {
                // After some failures it does not start a unit any more.
                let _ = systemctl(&["reset-failed", UNIT]);
                systemctl(&["start", UNIT])
            }
            Manager::Launchd(uid, _) => {
                let domain = format!("gui/{uid}");
                let file = self.file.to_str().context("invalid LaunchAgent path")?;
                let mut why = anyhow!("there is no {domain}");
                let start = || match launchctl(&["bootstrap", &domain, file]) {
                    Ok(is_done) => Ok(is_done),
                    Err(error) => {
                        why = error;
                        Ok(false)
                    }
                };
                wait(start).map_err(|_| why.context("launchd does not start the daemon"))
            }
        }
    }
}

/// A daemon holds this lock as long as it runs.
fn is_free(socket: &str) -> Result<bool> {
    let dir = Path::new(socket).parent().context("no socket directory")?;
    match fs::File::open(dir) {
        Ok(dir) => match dir.try_lock() {
            Ok(()) => Ok(true),
            Err(fs::TryLockError::WouldBlock) => Ok(false),
            Err(fs::TryLockError::Error(error)) => Err(error.into()),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error.into()),
    }
}

fn wait(mut is_done: impl FnMut() -> Result<bool>) -> Result<()> {
    let start = Instant::now();
    loop {
        let last = is_done();
        if matches!(last, Ok(true)) {
            return Ok(());
        }
        if start.elapsed() > RELOAD_TIMEOUT {
            return last.and_then(|_| bail!("no end after {} s", RELOAD_TIMEOUT.as_secs()));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn systemctl(args: &[&str]) -> Result<()> {
    let deadline = Some(Instant::now() + SYSTEMCTL_TIMEOUT);
    let code = execute("systemctl", &[&["--user"][..], args].concat(), deadline)?;
    ensure!(
        code == 0,
        "systemctl --user {} exited with {code}",
        args.join(" ")
    );
    Ok(())
}

/// False if there is no such job.
fn launchctl(args: &[&str]) -> Result<bool> {
    let code = execute("launchctl", args, Some(Instant::now() + LAUNCHCTL_TIMEOUT))?;
    match code {
        0 => Ok(true),
        113 => Ok(false),
        libc::ESRCH if args[0] != "bootstrap" => Ok(false),
        _ => bail!("launchctl {} exited with {code}", args[0]),
    }
}
