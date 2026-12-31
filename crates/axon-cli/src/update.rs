//! `axon update`: loads the newest version, checks it and puts it in the place
//! of this one. Until the last step nothing has changed, and if the new version
//! does not start, the program and the database are as they were.
mod source;

use crate::{
    client::{ApiClient, Endpoint},
    service::{self, Service},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use axon_mesh::update::{self, Kind, Notes, Progress, Reason, Stage};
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

/// The daemon ends and starts several times while an update runs, and nobody else
/// may do that then.
pub(crate) fn ensure_none_runs(config: Option<&Path>) -> Result<()> {
    let Ok(Some(service)) = Service::installed(config) else {
        return Ok(());
    };
    let notes = Notes::beside(&service.settings.db_path);
    let is_busy = notes.dir.is_dir() && notes.lock()?.is_none();
    ensure!(!is_busy, "Axon is being updated. Try again after that");
    Ok(())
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
                let lock = notes.lock()?.context("another update runs")?;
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
                backup.remove();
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
            backup.remove();
            return Ok(());
        };
        let error = error.context(Reason::Start);
        eprintln!("{error:#}\nThe old version comes back");
        // While the new one still runs, its database must not be touched.
        let back = service.stop().and_then(|_stopped| backup.put_back());
        let back =
            started_after(back, service).and_then(|()| self.wait_for(service, update::version()));
        match back {
            Ok(()) => Err(error),
            Err(back) => Err(error.context(format!(
                "THE OLD VERSION IS NOT BACK EITHER: {back:#}. If they are still there, {} and {} are what it had",
                backup.program.display(),
                backup.dir.display()
            ))),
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
    let mut child = Command::new(program)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .context("the new program does not run here")?;
    let start = Instant::now();
    while child.try_wait()?.is_none() {
        if start.elapsed() > VERSION_LIMIT {
            let _ = child.kill();
            let _ = child.wait();
            bail!("the new program does not answer");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let said = child.wait_with_output()?.stdout;
    let said = String::from_utf8_lossy(&said);
    // Before the version there is a name, which is up to that program.
    ensure!(
        said.split_whitespace().next_back() == Some(&version.to_string()),
        "the new program says that it is {:?}, not {version}",
        said.trim()
    );
    Ok(())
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

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut path = path.as_os_str().to_owned();
    path.push(suffix);
    path.into()
}

impl Backup {
    /// `is_well` if the daemon has answered until now.
    fn new(program: &Path, db: &Path, is_well: bool) -> Result<Self> {
        let parent = db.parent().context("no database folder")?;
        let backup = Self {
            program: program.with_file_name(".axon-old"),
            place: program.into(),
            dir: parent.join("update-backup"),
            db: db.into(),
        };
        // Those of an update that was cut off. If no daemon runs since then, they
        // can be the last ones that are whole.
        match is_well {
            true => backup.remove(),
            false => backup.set_aside()?,
        }
        let taken = backup.take();
        if taken.is_err() {
            backup.remove();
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
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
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

    /// Only while no daemon runs. First the database: the new program can read
    /// an old one, but not the other way round.
    fn put_back(&self) -> Result<()> {
        let is_done = |result: io::Result<()>| match result {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        };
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
        // These do not fit to the file of the other version.
        for suffix in ["-shm", "-wal"] {
            is_done(fs::remove_file(with_suffix(&self.db, suffix)))?;
        }
        is_done(fs::rename(
            self.copy_of("-wal"),
            with_suffix(&self.db, "-wal"),
        ))?;
        match has_copy {
            true => fs::rename(&copy, &self.db)?,
            false => is_done(fs::remove_file(&self.db))?,
        }
        sync(self.db.parent().unwrap_or(Path::new("/")));
        fs::rename(&self.program, &self.place)?;
        sync(self.place.parent().unwrap_or(Path::new("/")));
        let _ = fs::remove_dir_all(&self.dir);
        Ok(())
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

    fn remove(&self) {
        let _ = fs::remove_file(&self.program);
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
        assert_eq!(place.names("db"), ["axon.db"]);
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
        assert_eq!(place.names("db").first().unwrap(), "axon.db");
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
        assert_eq!(kept(place.names("db"), "update-backup"), 2);
    }
}
