//! `axon update`: loads the newest version, checks it and puts it in the place
//! of this one. Until the last step nothing has changed, and if the new version
//! does not start, the program and the database are as they were.
mod source;

use crate::{
    client::{ApiClient, Endpoint},
    service::{self, Service},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use axon_mesh::update::{self, Kind, Lock, Notes, Progress, Reason, Stage};
use source::{Source, Version};
use std::{
    env, fs, io,
    io::{Read, Write},
    os::{
        fd::RawFd,
        unix::fs::{DirBuilderExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// A new version may have to change the database first.
const START_LIMIT: Duration = Duration::from_secs(60);
const VERSION_LIMIT: Duration = Duration::from_secs(20);
const MAX_PROGRAM: u64 = 300 << 20;
const POLL: Duration = Duration::from_millis(100);
/// A version that has worked for so long does not go back any more.
const SETTLED: Duration = Duration::from_secs(10 * 60);

#[derive(clap::Args)]
pub(crate) struct Options {
    /// Started by the daemon, for a client. The number is its lock.
    #[arg(long, hide = true, value_name = "FD")]
    unattended: Option<RawFd>,
}

/// Where the program of the daemon is, and whether it can replace it itself.
pub(crate) fn introduce_daemon() {
    let (Ok(exe), Some(home)) = (env::current_exe(), env::var_os("HOME")) else {
        return;
    };
    let kind = match update::kind_of(&exe, Path::new(&home)) {
        // Without a service nothing would start the new one.
        Kind::Own if !service::is_installed() => Kind::Other,
        kind => kind,
    };
    update::runs_from(exe, kind);
}

/// What an update that was cut off has left would take back the work of days if
/// somebody came upon it later.
pub(crate) fn settle_later(db: PathBuf) {
    let Ok(exe) = env::current_exe() else {
        return;
    };
    std::thread::spawn(move || {
        let notes = Notes::beside(&db.to_string_lossy());
        loop {
            std::thread::sleep(SETTLED);
            let Some(backup) = Backup::left(&exe, &db) else {
                return;
            };
            // Whoever has the lock can need it.
            if let Ok(Some(_lock)) = notes.lock() {
                backup.done();
                return;
            }
        }
    });
}

/// Half of what is there can be of the other version, and the new one would change
/// the only database that the old one can read.
pub(crate) fn ensure_whole(db: &Path) -> Result<()> {
    let backup = Backup::left(&env::current_exe()?, db);
    ensure!(
        !backup.is_some_and(|backup| backup.is_half_back()),
        "an update was cut off while the old version came back. Run this to go on: axon update"
    );
    Ok(())
}

/// The daemon ends and starts several times while an update runs, and nobody else
/// may do that then. No update begins as long as the answer lives.
pub(crate) fn keep_out(config: Option<&Path>) -> Result<Option<Lock>> {
    let Ok(Some(service)) = Service::installed(config) else {
        return Ok(None);
    };
    let notes = Notes::beside(&service.settings.db_path);
    if !notes.dir.is_dir() {
        return Ok(None);
    }
    let lock = notes.lock()?;
    ensure!(
        lock.is_some(),
        "Axon is being updated. Try again after that"
    );
    Ok(lock)
}

impl Options {
    pub(crate) fn run(self, config: Option<PathBuf>) -> Result<()> {
        let is_worker = env::var("AXON_PANE_KEY")
            .ok()
            .and_then(|key| key.parse().ok())
            .is_some_and(|key: axon_proto::address::PaneKey| key.is_worker());
        ensure!(!is_worker, "a headless worker does not update Axon");
        let home = PathBuf::from(env::var("HOME")?);
        let exe = env::current_exe()?;
        let kind = update::kind_of(&exe, &home);
        ensure!(
            kind == Kind::Own || self.unattended.is_none() && kind != Kind::Other,
            "this program is {}. Update it the way it was installed",
            exe.display()
        );
        let service = Service::installed(config.as_deref())?;
        let db_path = match &service {
            Some(service) => service.settings.db_path.clone(),
            None => axon_mesh::load_config(config.as_deref())?.0.db_path,
        };
        let notes = Notes::beside(&db_path);
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&notes.dir)?;
        let _lock = match self.unattended {
            Some(fd) => notes.take_over(fd)?,
            None => {
                let lock = notes
                    .lock()?
                    .context("another `axon update` or `axon service` runs")?;
                notes.forget_log();
                lock
            }
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut update = Update {
            source: Source::official(),
            runtime,
            exe,
            kind,
            service,
            db: db_path.into(),
            notes,
            version: String::new(),
        };
        update.note(Stage::Downloading, None);
        let result = update.run();
        match &result {
            Ok(()) => update.note(Stage::Done, None),
            Err(error) => update.note(Stage::Failed, Some(error)),
        }
        result
    }
}

struct Update {
    source: Source,
    runtime: tokio::runtime::Runtime,
    exe: PathBuf,
    kind: Kind,
    service: Option<Service>,
    db: PathBuf,
    notes: Notes,
    version: String,
}

impl Update {
    fn note(&self, stage: Stage, error: Option<&anyhow::Error>) {
        let progress = Progress {
            stage,
            version: self.version.clone(),
            reason: error.map(reason_of),
            error: error.map(|error| format!("{error:#}")).unwrap_or_default(),
        };
        // An update goes on without its notes, but not without the user knowing.
        if let Err(error) = self.notes.write(&progress) {
            eprintln!("warning: cannot note how the update goes: {error:#}");
        }
    }

    fn run(&mut self) -> Result<()> {
        self.finish_last()?;
        let latest = self.runtime.block_on(self.source.latest())?;
        self.version = latest.to_string();
        if !latest.is_newer_than(update::version()) {
            self.version = update::version().into();
            println!("Axon {} is the newest version", self.version);
            return self.renew_daemon();
        }
        println!("Axon {} → {latest}", update::version());
        self.note(Stage::Downloading, None);
        match self.kind {
            Kind::Own => self.replace(latest)?,
            Kind::Deb | Kind::Rpm => {
                self.install_package(latest)?;
                self.renew_daemon()?;
            }
            Kind::Other => unreachable!("refused above"),
        }
        println!("Axon {latest} is installed");
        Ok(())
    }

    /// An update that was cut off has stopped the service, and nothing starts it
    /// again. If the user has stopped it, there is no backup.
    fn finish_last(&mut self) -> Result<()> {
        self.version = update::version().into();
        let Some(service) = self.service.as_ref().filter(|_| self.kind == Kind::Own) else {
            return Ok(());
        };
        let Some(backup) = Backup::left(&self.exe, &self.db) else {
            return Ok(());
        };
        if let Some(runs) = self.running(service) {
            if runs == self.version {
                backup.done();
            }
            return Ok(());
        }
        println!("The last update was cut off");
        self.note(Stage::Installing, None);
        let _whole = Service::uninterrupted();
        let started = match backup.is_half_back() {
            true => Err(anyhow!("the last update was cut off on its way back")),
            false => service
                .start()
                .and_then(|()| self.wait_for(service, update::version())),
        };
        match started {
            Ok(()) => {
                backup.done();
                Ok(())
            }
            Err(error) if backup.program.exists() => Err(self.go_back(service, &backup, error)),
            Err(error) => Err(error),
        }
    }

    /// The file can be newer than the daemon that runs, above all after a
    /// package manager was here.
    fn renew_daemon(&self) -> Result<()> {
        let Some(service) = &self.service else {
            return Ok(());
        };
        let runs = self.running(service);
        if runs.is_none_or(|runs| runs == self.version) {
            return Ok(());
        }
        self.note(Stage::Installing, None);
        let _whole = Service::uninterrupted();
        let stopped = service.stop().map(drop);
        started_after(stopped, service)?;
        self.wait_for(service, &self.version)
    }

    fn replace(&self, version: Version) -> Result<()> {
        let target = target();
        let dir = format!("axon-v{version}-{target}");
        let wanted = format!("{dir}.tar.gz");
        let package = self.source.package(version, |name| name == wanted);
        let (_, package) = self.runtime.block_on(package)?;
        self.note(Stage::Installing, None);
        let bin = self.exe.parent().context("no folder")?;
        let new = unpack(&package, &format!("{dir}/axon"), bin)?;
        drop(package);
        ensure_version(&new, version)?;
        let Some(service) = &self.service else {
            new.persist(&self.exe)?;
            sync(bin);
            println!("If a daemon runs, {}", service::how_to_restart());
            return Ok(());
        };

        // From here on something is missing until the end.
        let _whole = Service::uninterrupted();
        let is_well = self.running(service).is_some();
        let backup = service.stop().and_then(|_stopped| {
            let backup = Backup::new(&self.exe, &self.db, is_well)?;
            if let Err(error) = new.persist(&self.exe) {
                backup.done();
                return Err(error.into());
            }
            sync(bin);
            Ok(backup)
        });
        let backup = match backup {
            Ok(backup) => backup,
            Err(error) => return started_after(Err(error), service),
        };
        let started = service.start();
        let started = started.and_then(|()| self.wait_for(service, &version.to_string()));
        let Err(error) = started else {
            backup.done();
            return Ok(());
        };
        Err(self.go_back(service, &backup, error))
    }

    /// Tells why, and what has become of it.
    fn go_back(&self, service: &Service, backup: &Backup, error: anyhow::Error) -> anyhow::Error {
        let error = error.context(Reason::Start);
        eprintln!("{error:#}\nThe old version comes back");
        // While the new one still runs, its database must not be touched.
        let back = service.stop().and_then(|_stopped| backup.put_back());
        let is_torn = |error: &anyhow::Error| error.downcast_ref::<Torn>().is_some();
        let started = match back {
            Err(torn) if is_torn(&torn) => Err(torn),
            back => started_after(back, service),
        };
        let back = started.and_then(|()| self.wait_for(service, &version_of(&self.exe)?));
        match back {
            Ok(()) => error,
            Err(back) => error.context(format!(
                "THE OLD VERSION IS NOT BACK EITHER: {back:#}. If they are still there, {} and {} are what it had",
                backup.program.display(),
                backup.dir.display()
            )),
        }
    }

    fn install_package(&self, version: Version) -> Result<()> {
        let version_text = version.to_string();
        let arch = match (self.kind, env::consts::ARCH) {
            (Kind::Deb, "x86_64") => "amd64",
            (Kind::Deb, "aarch64") => "arm64",
            (_, arch) => arch,
        };
        let is_wanted = |name: &str| match self.kind {
            Kind::Deb => name == format!("axon_{version_text}_{arch}.deb"),
            _ => {
                name.starts_with(&format!("axon-{version_text}-"))
                    && name.ends_with(&format!(".{arch}.rpm"))
            }
        };
        let package = self.source.package(version, is_wanted);
        let (name, package) = self.runtime.block_on(package)?;
        let dir = tempfile::Builder::new().prefix("axon-update-").tempdir()?;
        let file = dir.path().join(&name);
        fs::write(&file, &package)?;
        let (query, installer): (&[&str], &str) = match self.kind {
            Kind::Deb => (
                &[
                    "dpkg-deb",
                    "--show",
                    "--showformat",
                    "${Package} ${Version} ${Architecture} 1",
                ],
                "apt",
            ),
            _ => (
                &[
                    "rpm",
                    "-qp",
                    "--qf",
                    "%{NAME} %{VERSION} %{ARCH} %{RELEASE}",
                ],
                "dnf",
            ),
        };
        let shown = Command::new(query[0])
            .args(&query[1..])
            .arg(&file)
            .output()?;
        let shown = String::from_utf8_lossy(&shown.stdout).into_owned();
        // The release of a test version begins with 0, and its version is the same.
        let release = shown.strip_prefix(&format!("axon {version} {arch} "));
        ensure!(
            release.is_some_and(|release| !release.starts_with("0.")),
            anyhow!("the package calls itself {shown:?}").context(Reason::Signature)
        );
        drop(dir);
        self.note(Stage::Installing, None);
        // SAFETY: geteuid takes no arguments and has no preconditions.
        let is_root = unsafe { libc::geteuid() } == 0;
        let sudo = if is_root { "" } else { "sudo " };
        println!("$ {sudo}{installer} install -y {name}");
        let status = install_as_root(is_root, installer, &name, &package)?;
        ensure!(
            status.success(),
            "{sudo}{installer} install has failed: {status}"
        );
        ensure_version(&self.exe, version).context("the package is not installed")
    }

    fn running(&self, service: &Service) -> Option<String> {
        let ask = async {
            let api = ApiClient::new(Endpoint::Local {
                socket: service.settings.unix_socket.clone(),
                fallback_token: None,
            })?;
            let answer = tokio::time::timeout(Duration::from_secs(5), api.get("/v1/health"));
            answer.await?
        };
        let answer = self.runtime.block_on(ask).ok()?;
        answer["version"].as_str().map(str::to_owned)
    }

    fn wait_for(&self, service: &Service, version: &str) -> Result<()> {
        let start = Instant::now();
        let limit = start_limit();
        let mut last = None;
        while start.elapsed() < limit {
            last = self.running(service);
            if last.as_deref() == Some(version) {
                return Ok(());
            }
            std::thread::sleep(POLL);
        }
        match last {
            Some(other) => bail!("the daemon that runs is {other}, not {version}"),
            None => bail!("Axon {version} does not answer after {} s", limit.as_secs()),
        }
    }
}

/// What was checked goes to root through a pipe. A file could be another one by
/// the time that the user has typed the password.
fn install_as_root(
    is_root: bool,
    installer: &str,
    name: &str,
    package: &[u8],
) -> Result<ExitStatus> {
    const SCRIPT: &str = r#"set -eu
dir=$(mktemp -d /tmp/axon-update.XXXXXXXX)
trap 'rm -r "$dir"' EXIT
trap 'exit 1' INT TERM
chmod 755 "$dir"
cat > "$dir/$2"
chmod 644 "$dir/$2"
"$1" install -y "$dir/$2""#;
    let mut command = Command::new(if is_root { "sh" } else { "sudo" });
    if !is_root {
        command.arg("sh");
    }
    let mut child = command
        .args(["-c", SCRIPT, "axon-update", installer, name])
        .stdin(Stdio::piped())
        .spawn()?;
    // Without the password nobody reads it. The status says so.
    let sent = child.stdin.take().context("no input")?.write_all(package);
    let status = child.wait()?;
    if status.success() {
        sent?;
    }
    Ok(status)
}

/// The service runs again, whatever has happened, and that is what is told.
fn started_after(what: Result<()>, service: &Service) -> Result<()> {
    match (what, service.start()) {
        (Ok(()), started) => started,
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(start)) => {
            Err(error.context(format!("the daemon does not start either: {start:#}")))
        }
    }
}

fn start_limit() -> Duration {
    #[cfg(feature = "update-test")]
    if let Some(limit) = env::var("AXON_TEST_UPDATE_LIMIT")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return Duration::from_secs(limit);
    }
    START_LIMIT
}

/// The names of the packages.
fn target() -> String {
    let system = match env::consts::OS {
        "macos" => "apple-darwin",
        // Runs with every C library.
        _ => "unknown-linux-musl",
    };
    format!("{}-{system}", env::consts::ARCH)
}

/// One file of the package, beside the one that it will replace. No other file
/// is written, whatever is in the package.
fn unpack(package: &[u8], member: &str, dir: &Path) -> Result<tempfile::TempPath> {
    let mut new = tempfile::Builder::new()
        .prefix(".axon-new-")
        .tempfile_in(dir)
        .with_context(|| format!("cannot write to {}", dir.display()))?;
    let mut tar = Command::new("tar")
        .args(["-xzOf", "-", member])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .context("cannot run tar")?;
    let mut input = tar.stdin.take().context("no input")?;
    let output = tar.stdout.take().context("no output")?;
    let copied = std::thread::scope(|scope| {
        // tar can end before it has read everything.
        scope.spawn(move || input.write_all(package));
        let copied = io::copy(&mut output.take(MAX_PROGRAM), new.as_file_mut());
        if copied.is_err() {
            let _ = tar.kill();
        }
        copied
    });
    let status = tar.wait()?;
    let size = copied.with_context(|| format!("cannot write to {}", dir.display()))?;
    ensure!(
        status.success() && size > 0 && size < MAX_PROGRAM,
        "the package has no {member}"
    );
    let file = new.as_file();
    file.set_permissions(fs::Permissions::from_mode(0o755))?;
    file.sync_all()?;
    // Closed, or the system would not run it.
    Ok(new.into_temp_path())
}

/// The signature does not cover the name of the file, which can be that of
/// another version. It also has to run here.
fn ensure_version(program: &Path, version: Version) -> Result<()> {
    let said = version_of(program).context("the new program does not run here")?;
    ensure!(
        said == version.to_string(),
        "the new program says that it is {said:?}, not {version}"
    );
    Ok(())
}

fn version_of(program: &Path) -> Result<String> {
    let mut child = Command::new(program)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let start = Instant::now();
    while child.try_wait()?.is_none() {
        if start.elapsed() > VERSION_LIMIT {
            let _ = child.kill();
            let _ = child.wait();
            bail!("{} does not answer", program.display());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let out = child.wait_with_output()?;
    ensure!(
        out.status.success(),
        "{}: {}",
        program.display(),
        out.status
    );
    let said = String::from_utf8_lossy(&out.stdout);
    // Before the version there is a name, which is up to that program.
    Ok(said
        .split_whitespace()
        .next_back()
        .unwrap_or_default()
        .into())
}

/// After a power failure the old file could be back.
fn sync(dir: &Path) {
    let _ = fs::File::open(dir).and_then(|dir| dir.sync_all());
}

/// The old program and its database, taken while no daemon runs.
struct Backup {
    program: PathBuf,
    place: PathBuf,
    dir: PathBuf,
    db: PathBuf,
}

/// The second one has what is not in the first one yet.
const DB_FILES: [&str; 2] = ["", "-wal"];

/// The program is of one version and the database of the other. Nobody may start
/// that, and the next update goes on from there.
#[derive(Debug)]
struct Torn;

impl std::fmt::Display for Torn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the program and the database do not fit together, so the daemon stays off until `axon update` has worked")
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut path = path.as_os_str().to_owned();
    path.push(suffix);
    path.into()
}

impl Backup {
    fn at(program: &Path, db: &Path) -> Self {
        Self {
            program: program.with_file_name(".axon-old"),
            place: program.into(),
            dir: db.with_file_name(".axon-update-backup"),
            db: db.into(),
        }
    }

    /// Of an update that was cut off.
    fn left(program: &Path, db: &Path) -> Option<Self> {
        let backup = Self::at(program, db);
        backup.dir.is_dir().then_some(backup)
    }

    /// Some of it is in its place again, and some may not be.
    fn is_half_back(&self) -> bool {
        self.program.exists() && self.new_db().exists()
    }

    /// `is_well` if the daemon has answered until now.
    fn new(program: &Path, db: &Path, is_well: bool) -> Result<Self> {
        let backup = Self::at(program, db);
        // Those of an update that was cut off. If no daemon runs since then, they
        // can be the last ones that are whole.
        match is_well && !backup.is_half_back() {
            true => backup.done(),
            false => backup.set_aside()?,
        }
        let taken = backup.take();
        if taken.is_err() {
            backup.done();
        }
        taken
            .context("cannot keep the old version")
            .map(|()| backup)
    }

    fn take(&self) -> Result<()> {
        fs::DirBuilder::new().mode(0o700).create(&self.dir)?;
        for suffix in DB_FILES {
            let file = with_suffix(&self.db, suffix);
            // Shares the blocks where the file system can, and then takes no time.
            match fs::copy(&file, self.copy_of(suffix)) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    if suffix.is_empty() {
                        fs::write(self.had_none(), "")?;
                    }
                }
                copied => {
                    copied
                        .and_then(|_| fs::File::open(self.copy_of(suffix))?.sync_all())
                        .with_context(|| format!("cannot copy {}", file.display()))?;
                }
            }
        }
        sync(&self.dir);
        // The same file, so that it takes no room.
        fs::hard_link(&self.place, &self.program)?;
        for file in [&self.dir, &self.program] {
            sync(file.parent().unwrap_or(Path::new("/")));
        }
        Ok(())
    }

    fn copy_of(&self, suffix: &str) -> PathBuf {
        self.dir.join(format!("db{suffix}"))
    }

    /// Says that there was no database, and not that it is back already.
    fn had_none(&self) -> PathBuf {
        self.dir.join("none")
    }

    /// Here the database of the new version goes while the old one comes back.
    fn new_db(&self) -> PathBuf {
        self.dir.join("new")
    }

    /// Only while no daemon runs. If it fails, all is as it was before, or `Torn`.
    /// After it was cut off, it can be done again.
    fn put_back(&self) -> Result<()> {
        self.put_back_by(
            |from, to, stays| match stays && fs::hard_link(from, to).is_ok() {
                true => Ok(()),
                false => fs::rename(from, to),
            },
        )
    }

    fn put_back_by(&self, mut put: impl FnMut(&Path, &Path, bool) -> io::Result<()>) -> Result<()> {
        let copy = self.copy_of("");
        let has_copy = copy.exists();
        if has_copy {
            // This also makes one file of the two.
            let whole = axon_dispatch::Store::begin_epoch(&copy);
            if let Err(error) = whole.and_then(|()| Ok(fs::File::open(&copy)?.sync_all()?)) {
                // Better a database that others have to read twice than none.
                eprintln!("warning: the events keep their old numbers: {error}");
            }
        }
        let new = self.new_db();
        // If it was cut off after this, the one in its place is the old one.
        let is_back = !has_copy && !self.had_none().exists();
        ensure!(
            !is_back || new.join("db").exists(),
            "there is no database in {}",
            self.dir.display()
        );
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&new)?;
        let aside = |suffix| {
            (
                with_suffix(&self.db, suffix),
                new.join(format!("db{suffix}")),
            )
        };
        let back = |suffix| (self.copy_of(suffix), with_suffix(&self.db, suffix));
        // The program comes last: the new one can read an old database, but not
        // the other way round.
        let steps = [
            aside(""),
            aside("-shm"),
            aside("-wal"),
            back(""),
            back("-wal"),
            (self.program.clone(), self.place.clone()),
        ];
        for (n, (from, to)) in steps.iter().enumerate() {
            if is_back && n < 3 {
                continue;
            }
            let is_program = *from == self.program;
            if is_program {
                self.sync();
            }
            // A daemon that found no database would begin a new one.
            let stays = n == 0 && has_copy;
            match put(from, to, stays) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound && !is_program => {}
                Err(error) => {
                    let error = anyhow::Error::from(error)
                        .context(format!("cannot put {} back", to.display()));
                    for (from, to) in steps[..n].iter().rev() {
                        match put(to, from, false) {
                            Err(torn) if torn.kind() != io::ErrorKind::NotFound => {
                                return Err(error.context(torn).context(Torn));
                            }
                            _ => {}
                        }
                    }
                    // It can still have the same file as the place of the database.
                    if let Err(torn) = fs::remove_dir_all(&new) {
                        return Err(error.context(torn).context(Torn));
                    }
                    self.sync();
                    return Err(error);
                }
            }
        }
        self.sync();
        self.done();
        Ok(())
    }

    fn sync(&self) {
        for file in [&self.db, &self.place] {
            sync(file.parent().unwrap_or(Path::new("/")));
        }
    }

    fn set_aside(&self) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let suffix = format!("-{}", now.unwrap_or_default().as_secs());
        for path in [&self.program, &self.dir] {
            let kept = with_suffix(path, &suffix);
            match fs::rename(path, &kept) {
                Ok(()) => eprintln!("kept from an earlier update: {}", kept.display()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error).with_context(|| format!("cannot keep {}", path.display()));
                }
            }
        }
        Ok(())
    }

    /// Nobody needs it any more. What the new version has written before the old
    /// one came back stays, until that happens again.
    fn done(&self) {
        let _ = fs::remove_file(&self.program);
        let new = self.new_db();
        if new.join("db").exists() {
            let kept = self.db.with_file_name(".axon-update-undone");
            let _ = fs::remove_dir_all(&kept);
            if let Err(error) = fs::rename(&new, &kept) {
                eprintln!("warning: cannot keep {}: {error}", new.display());
                return;
            }
            eprintln!(
                "the database of the new version is kept: {}",
                kept.display()
            );
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn reason_of(error: &anyhow::Error) -> Reason {
    if let Some(&reason) = error.downcast_ref::<Reason>() {
        return reason;
    }
    let of_io = |error: &io::Error| match error.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => Some(Reason::NoSpace),
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => {
            Some(Reason::NoPermission)
        }
        _ => None,
    };
    let mut causes = error.chain().filter_map(|cause| cause.downcast_ref());
    causes.find_map(of_io).unwrap_or(Reason::Other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    struct Place {
        home: tempfile::TempDir,
        program: PathBuf,
        db: PathBuf,
    }

    impl Place {
        /// With a database whose last words are only in the second file.
        fn new() -> (Self, Connection) {
            let home = tempfile::tempdir().unwrap();
            let (program, db) = (home.path().join("bin/axon"), home.path().join("db/axon.db"));
            for file in [&program, &db] {
                fs::create_dir(file.parent().unwrap()).unwrap();
            }
            fs::write(&program, "old").unwrap();
            let conn = Connection::open(&db).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
                 CREATE TABLE meta(log_epoch INTEGER); INSERT INTO meta VALUES(7);
                 CREATE TABLE words(word TEXT); INSERT INTO words VALUES('old');",
            )
            .unwrap();
            (Self { home, program, db }, conn)
        }

        /// The new version has made something else of both.
        fn change(&self) {
            fs::remove_file(&self.program).unwrap();
            fs::write(&self.program, "new").unwrap();
            for suffix in ["", "-wal", "-shm"] {
                fs::write(with_suffix(&self.db, suffix), "what is this").unwrap();
            }
        }

        /// A database of the new version, of which a part is only in the second file.
        fn change_well(&self) {
            fs::remove_file(&self.program).unwrap();
            fs::write(&self.program, "new").unwrap();
            let (other, _conn) = Self::new();
            let words = Connection::open(&other.db).unwrap();
            words.execute_batch("UPDATE words SET word='new'").unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let [from, to] = [&other.db, &self.db].map(|db| with_suffix(db, suffix));
                fs::copy(from, to).unwrap();
            }
        }

        /// What a daemon would find, without touching it.
        fn finds(&self, db: &Path) -> (String, String) {
            let dir = tempfile::tempdir().unwrap();
            let copy = dir.path().join("db");
            for suffix in DB_FILES {
                let _ = fs::copy(with_suffix(db, suffix), with_suffix(&copy, suffix));
            }
            let conn = Connection::open(&copy).unwrap();
            let sql = "SELECT word FROM words";
            let word = conn.query_row(sql, [], |r| r.get(0)).unwrap();
            (fs::read_to_string(&self.program).unwrap(), word)
        }

        fn undone(&self) -> PathBuf {
            self.db.with_file_name(".axon-update-undone/db")
        }

        fn names(&self, dir: &str) -> Vec<String> {
            let names = fs::read_dir(self.home.path().join(dir)).unwrap();
            let mut names: Vec<_> = names
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }

        fn word_and_epoch(&self) -> (String, i64) {
            let conn = Connection::open(&self.db).unwrap();
            conn.query_row("SELECT word,log_epoch FROM words,meta", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap()
        }
    }

    #[test]
    fn a_backup_brings_back_what_was_not_in_the_first_file_yet() {
        let (place, conn) = Place::new();
        assert!(fs::metadata(with_suffix(&place.db, "-wal")).unwrap().len() > 0);
        let backup = Backup::new(&place.program, &place.db, true).unwrap();
        drop(conn);
        place.change();
        backup.put_back().unwrap();
        assert_eq!(fs::read(&place.program).unwrap(), b"old");
        assert_eq!(place.names("bin"), ["axon"]);
        assert_eq!(place.names("db"), [".axon-update-undone", "axon.db"]);
        let (word, epoch) = place.word_and_epoch();
        assert_eq!(word, "old");
        assert!(epoch > 1_000_000_000_000, "{epoch}");
    }

    /// Without a new epoch it is still the old database, and the old program.
    #[test]
    fn a_backup_comes_back_even_if_it_cannot_be_changed() {
        let (place, conn) = Place::new();
        conn.execute_batch("ALTER TABLE meta RENAME TO other")
            .unwrap();
        let backup = Backup::new(&place.program, &place.db, true).unwrap();
        drop(conn);
        place.change();
        backup.put_back().unwrap();
        assert_eq!(fs::read(&place.program).unwrap(), b"old");
        let conn = Connection::open(&place.db).unwrap();
        let word: String = conn
            .query_row("SELECT word FROM words", [], |r| r.get(0))
            .unwrap();
        assert_eq!(word, "old");
    }

    #[test]
    fn the_last_whole_backup_is_not_thrown_away() {
        let (place, _conn) = Place::new();
        Backup::new(&place.program, &place.db, true).unwrap();
        // The daemon is well, so nobody needs that one.
        Backup::new(&place.program, &place.db, true).unwrap();
        assert_eq!(place.names("bin").len(), 2);
        Backup::new(&place.program, &place.db, false).unwrap();
        let kept = |names: Vec<String>, prefix: &str| {
            names.iter().filter(|name| name.starts_with(prefix)).count()
        };
        assert_eq!(kept(place.names("bin"), ".axon-old"), 2);
        assert_eq!(kept(place.names("db"), ".axon-update-backup"), 2);
    }

    /// The program and the database are always of the same version.
    #[test]
    fn whatever_fails_on_the_way_back_the_program_fits_to_the_database() {
        let pair = |word: &str| (word.to_owned(), word.to_owned());
        let mut steps = 0;
        for fails_at in 0.. {
            let (place, conn) = Place::new();
            let backup = Backup::new(&place.program, &place.db, true).unwrap();
            drop(conn);
            place.change_well();
            assert_eq!(place.finds(&place.db), pair("new"));
            let mut n = 0;
            let result = backup.put_back_by(|from, to, stays| {
                n += 1;
                match n - 1 == fails_at {
                    true => Err(io::ErrorKind::StorageFull.into()),
                    false if stays => fs::hard_link(from, to),
                    false => fs::rename(from, to),
                }
            });
            if n <= fails_at {
                assert!(result.is_ok());
                steps = n;
                break;
            }
            let error = result.unwrap_err();
            assert!(error.downcast_ref::<Torn>().is_none(), "{error:#}");
            assert_eq!(reason_of(&error), Reason::NoSpace);
            assert_eq!(place.finds(&place.db), pair("new"), "step {fails_at}");
            assert!(!backup.is_half_back());

            // It can still go back, and nothing is lost.
            backup.put_back().unwrap();
            assert_eq!(place.finds(&place.db), pair("old"), "step {fails_at}");
            assert_eq!(place.finds(&place.undone()).1, "new", "step {fails_at}");
            assert!(Backup::left(&place.program, &place.db).is_none());
        }
        assert_eq!(steps, 6);
    }

    /// Somebody has thrown it away. The old program could not read the new one.
    #[test]
    fn without_the_old_database_the_old_program_does_not_come_back() {
        let (place, conn) = Place::new();
        let backup = Backup::new(&place.program, &place.db, true).unwrap();
        drop(conn);
        place.change_well();
        fs::remove_file(backup.copy_of("")).unwrap();
        fs::remove_file(backup.copy_of("-wal")).unwrap();
        assert!(backup.put_back().is_err());
        assert_eq!(place.finds(&place.db), ("new".into(), "new".into()));
        assert!(!backup.is_half_back());
        fs::remove_dir_all(&backup.dir).unwrap();
        assert!(Backup::left(&place.program, &place.db).is_none());
    }

    /// As after a loss of power: nobody has put anything back.
    #[test]
    fn a_way_back_that_was_cut_off_goes_on() {
        for ends_at in 0..6 {
            let (place, conn) = Place::new();
            let backup = Backup::new(&place.program, &place.db, true).unwrap();
            drop(conn);
            place.change_well();
            let mut n = 0;
            let result = backup.put_back_by(|from, to, stays| {
                n += 1;
                match n > ends_at {
                    true => Err(io::ErrorKind::StorageFull.into()),
                    false if stays => fs::hard_link(from, to),
                    false => fs::rename(from, to),
                }
            });
            let error = result.unwrap_err();
            let is_torn = error.downcast_ref::<Torn>().is_some();
            assert_eq!(is_torn, ends_at > 0, "{ends_at}: {error:#}");
            assert!(place.db.exists(), "{ends_at}");

            let left = Backup::left(&place.program, &place.db).unwrap();
            assert_eq!(left.is_half_back(), is_torn, "{ends_at}");
            left.put_back().unwrap();
            assert_eq!(place.finds(&place.db).0, "old", "{ends_at}");
            assert_eq!(place.finds(&place.db).1, "old", "{ends_at}");
            assert_eq!(place.finds(&place.undone()).1, "new", "{ends_at}");
            assert!(Backup::left(&place.program, &place.db).is_none());
        }
    }

    #[test]
    fn a_database_that_only_the_new_version_had_does_not_stay_in_its_place() {
        let (place, conn) = Place::new();
        drop(conn);
        fs::remove_file(&place.db).unwrap();
        let backup = Backup::new(&place.program, &place.db, false).unwrap();
        place.change_well();
        backup.put_back().unwrap();
        assert_eq!(place.names("db"), [".axon-update-undone"]);
        assert_eq!(place.finds(&place.undone()), ("old".into(), "new".into()));
    }
}
