//! What a daemon tells of its own version, and how another machine or a client
//! has it replaced. The work is done by `axon update` in a process of its own,
//! which outlives this daemon. Nobody chooses what it installs: a request says
//! no more than that there shall be an update.
use crate::{
    Api, Mesh,
    auth::Sender,
    headless::{Caller, explain_peer},
};
use anyhow::{Context, Result, ensure};
use axon_dispatch::Error;
use axon_providers::hook_fs::atomic_write;
use axum::{
    Extension, Json,
    extract::{Path as UrlPath, State},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs, io,
    os::{
        fd::{AsRawFd, FromRawFd, RawFd},
        unix::{
            fs::{MetadataExt, OpenOptionsExt},
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
    time::{Duration, Instant},
};

#[cfg(all(feature = "update-test", not(debug_assertions)))]
compile_error!("update-test takes the address and the key of updates from the environment");

/// Whoever looks whether an update runs holds the lock for a moment.
const LOCK_LIMIT: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(25);

/// How this program came to its place, and so what replaces it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    /// `~/.local/bin/axon`, whoever has put it there. Axon replaces it.
    Own,
    /// These need the password of the administrator: `axon update`.
    Deb,
    Rpm,
    /// Something else looks after it.
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Stage {
    Downloading,
    Installing,
    Done,
    Failed,
}

/// Why an update has failed, for a client that has words of its own for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Reason {
    Network,
    /// The package is not the one that was published.
    Signature,
    NoSpace,
    NoPermission,
    /// The new version did not start. The old one is back.
    Start,
    /// The process has ended without a word.
    Interrupted,
    Other,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Network => "the download has failed",
            Self::Signature => "the package is not the one that was published",
            Self::NoSpace => "the disk is full",
            Self::NoPermission => "no permission",
            Self::Start => "the new version does not start",
            Self::Interrupted => "the update was interrupted",
            Self::Other => "the update has failed",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub stage: Stage,
    /// The version that is to be installed, if it is known.
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<Reason>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

impl Progress {
    fn is_running(&self) -> bool {
        matches!(self.stage, Stage::Downloading | Stage::Installing)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Installed {
    pub version: String,
    pub kind: Kind,
    /// Of the last update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<Progress>,
}

#[cfg(not(feature = "update-test"))]
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// The tests write another version into a copy of the program.
#[cfg(feature = "update-test")]
pub fn version() -> &'static str {
    const PREFIX: &[u8] = b"AXON-TEST-VERSION=";
    const fn mark() -> [u8; 40] {
        let version = env!("CARGO_PKG_VERSION").as_bytes();
        let mut mark = [b' '; 40];
        let mut at = 0;
        while at < PREFIX.len() + version.len() {
            mark[at] = match at < PREFIX.len() {
                true => PREFIX[at],
                false => version[at - PREFIX.len()],
            };
            at += 1;
        }
        mark
    }
    #[used]
    static MARK: [u8; 40] = mark();
    static VERSION: OnceLock<String> = OnceLock::new();
    VERSION.get_or_init(|| {
        // SAFETY: a valid reference. The compiler must not know the value.
        let mark = unsafe { std::ptr::read_volatile(&raw const MARK) };
        let version = String::from_utf8_lossy(&mark[PREFIX.len()..]);
        version.trim_end().to_owned()
    })
}

/// `exe` as it was when the program started: later there can be another one.
pub fn kind_of(exe: &Path, home: &Path) -> Kind {
    let is_own = || -> io::Result<bool> {
        let dir = exe.parent().unwrap_or(Path::new("/")).canonicalize()?;
        Ok(exe.file_name().is_some_and(|name| name == "axon")
            && dir == home.join(".local/bin").canonicalize()?
            // A link belongs to whatever keeps the real file.
            && fs::symlink_metadata(exe)?.is_file())
    };
    if is_own().unwrap_or(false) {
        return Kind::Own;
    }
    if cfg!(not(target_os = "linux")) || !exe.starts_with("/usr") {
        return Kind::Other;
    }
    let owner = |program: &str, args: &[&str]| {
        let mut command = Command::new(program);
        let command = command.args(args).arg(exe).stdin(Stdio::null());
        let out = command.output().ok()?;
        let said = String::from_utf8_lossy(&out.stdout).into_owned();
        out.status.success().then_some(said)
    };
    if owner("/usr/bin/dpkg-query", &["-S"]).is_some_and(|said| said.starts_with("axon:")) {
        return Kind::Deb;
    }
    match owner("/usr/bin/rpm", &["-qf", "--qf", "%{NAME}"]).as_deref() {
        Some("axon") => Kind::Rpm,
        _ => Kind::Other,
    }
}

/// The notes of an update, beside the database.
#[derive(Clone, Debug)]
pub struct Notes {
    pub dir: PathBuf,
}

/// The old version, beside the database, until the new one has answered.
pub const BACKUP: &str = ".axon-update-backup";

/// While this lives, no other update can start.
pub struct Lock(fs::File);

impl Notes {
    pub fn beside(db_path: &str) -> Self {
        let dir = Path::new(db_path).parent().unwrap_or(Path::new("."));
        Self {
            dir: dir.to_owned(),
        }
    }

    fn progress_file(&self) -> PathBuf {
        self.dir.join("update.json")
    }

    fn log_file(&self) -> PathBuf {
        self.dir.join("update.log")
    }

    /// None if somebody else has it.
    pub fn lock(&self) -> Result<Option<Lock>> {
        let start = Instant::now();
        loop {
            match self.try_lock()? {
                None if start.elapsed() < LOCK_LIMIT => std::thread::sleep(POLL),
                None => return Ok(None),
                Some(lock) => {
                    // What it holds the lock for need not be an update, so the
                    // notes of the last one must not look like one that runs.
                    if let Some(last) = self.last().filter(Progress::is_running) {
                        self.write(&self.interrupted(last))?;
                    }
                    return Ok(Some(lock));
                }
            }
        }
    }

    /// Whether an update runs that may still put the database back as it was.
    pub(crate) fn may_go_back(&self) -> bool {
        self.dir.join(BACKUP).is_dir() && matches!(self.try_lock(), Ok(None))
    }

    fn try_lock(&self) -> Result<Option<Lock>> {
        let path = self.lock_file();
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .with_context(|| format!("cannot open {}", path.display()))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Lock(file))),
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }

    /// The lock of the daemon that has started this process, so that nobody else
    /// gets it in between.
    pub fn take_over(&self, fd: RawFd) -> Result<Lock> {
        // SAFETY: fcntl looks at the number and changes one flag.
        let is_open = fd > 2 && unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } != -1;
        ensure!(is_open, "there is no lock {fd}");
        // SAFETY: it is open, and only this process knows it by this number.
        let file = unsafe { fs::File::from_raw_fd(fd) };
        let (given, wanted) = (file.metadata()?, fs::metadata(self.lock_file())?);
        ensure!(
            (given.dev(), given.ino()) == (wanted.dev(), wanted.ino()),
            "{fd} is another file"
        );
        file.try_lock()?;
        Ok(Lock(file))
    }

    fn lock_file(&self) -> PathBuf {
        self.dir.join("update.lock")
    }

    pub fn write(&self, progress: &Progress) -> Result<()> {
        let text = serde_json::to_vec(progress)?;
        atomic_write(&self.progress_file(), &text, 0o600, true)
    }

    /// For an update in a terminal, which shows itself what happens.
    pub fn forget_log(&self) {
        let _ = fs::remove_file(self.log_file());
    }

    /// The last words of an update that has ended without its notes.
    fn last_words(&self) -> String {
        let log = fs::read(self.log_file()).unwrap_or_default();
        let log = String::from_utf8_lossy(&log[log.len().saturating_sub(4096)..]).into_owned();
        let mut lines = log.lines().map(str::trim).filter(|line| !line.is_empty());
        lines.next_back().unwrap_or_default().into()
    }

    fn last(&self) -> Option<Progress> {
        serde_json::from_slice(&fs::read(self.progress_file()).ok()?).ok()
    }

    fn interrupted(&self, last: Progress) -> Progress {
        Progress {
            stage: Stage::Failed,
            version: last.version,
            reason: Some(Reason::Interrupted),
            error: self.last_words(),
        }
    }

    pub fn read(&self) -> Option<Progress> {
        let progress = self.last()?;
        match progress.is_running() && matches!(self.try_lock(), Ok(Some(_))) {
            true => Some(self.interrupted(progress)),
            false => Some(progress),
        }
    }
}

struct Program {
    exe: PathBuf,
    kind: Kind,
}

static PROGRAM: OnceLock<Program> = OnceLock::new();

/// Called once by the daemon, before anything can have replaced its file.
pub fn runs_from(exe: PathBuf, kind: Kind) {
    let _ = PROGRAM.set(Program { exe, kind });
}

type Peer = Option<Extension<Sender>>;

fn installed(m: &Mesh) -> Installed {
    Installed {
        version: version().into(),
        kind: PROGRAM.get().map_or(Kind::Other, |program| program.kind),
        update: Notes::beside(&m.config.db_path).read(),
    }
}

fn route(host: &str) -> String {
    format!("/peer/v1/machines/{host}/update")
}

pub(crate) async fn show(
    State(m): State<Mesh>,
    peer: Peer,
    UrlPath(host): UrlPath<String>,
) -> Api<Installed> {
    if m.remote_host(peer, &host)? {
        let answer = m.get(&host, &route(&host)).await;
        return Ok(Json(
            answer.map_err(|error| explain_peer(&host, "updates", error))?,
        ));
    }
    Ok(Json(
        tokio::task::spawn_blocking(move || installed(&m)).await?,
    ))
}

pub(crate) async fn start(
    State(m): State<Mesh>,
    peer: Peer,
    caller: Caller,
    UrlPath(host): UrlPath<String>,
    // A web page cannot send JSON to another place without asking there first.
    Json(_): Json<serde_json::Value>,
) -> Api<Installed> {
    // Without a token anybody on this machine gets here, above all a worker.
    if m.config.auth_token.is_empty() && caller.is_none() && peer.is_none() {
        return Err(Error::Forbidden.into());
    }
    m.refuse_worker(caller, None).await?;
    if m.remote_host(peer, &host)? {
        let answer = m.post(&host, &route(&host), &json!({})).await;
        return Ok(Json(
            answer.map_err(|error| explain_peer(&host, "updates", error))?,
        ));
    }
    let installed = tokio::task::spawn_blocking(move || -> Result<_> {
        let notes = Notes::beside(&m.config.db_path);
        let Some(program) = PROGRAM.get().filter(|program| program.kind == Kind::Own) else {
            return Err(Error::Conflict("Axon cannot replace this program by itself").into());
        };
        // A second click changes nothing.
        let is_other = match notes.lock()? {
            Some(lock) => begin(program, &notes, lock).map(|()| false)?,
            None => !notes.read().is_some_and(|update| update.is_running()),
        };
        if is_other {
            return Err(Error::Conflict("Axon is being restarted. Try again after that").into());
        }
        Ok(installed(&m))
    })
    .await??;
    Ok(Json(installed))
}

fn begin(program: &Program, notes: &Notes, lock: Lock) -> Result<()> {
    let log = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(notes.log_file())?;
    // What the last one said is not about this one.
    notes.write(&Progress {
        stage: Stage::Downloading,
        version: String::new(),
        reason: None,
        error: String::new(),
    })?;
    let fd = lock.0.as_raw_fd();
    let mut command = Command::new(&program.exe);
    command
        .args(["update", "--unattended", &fd.to_string()])
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    // SAFETY: both are async-signal-safe and touch no shared state. This process
    // ends the daemon and must not end with it, and it keeps the lock.
    unsafe {
        command.pre_exec(move || {
            match libc::setsid() == -1 || libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                true => Err(io::Error::last_os_error()),
                false => Ok(()),
            }
        });
    }
    let mut child = command
        .spawn()
        .with_context(|| format!("cannot run {}", program.exe.display()))?;
    std::thread::spawn(move || child.wait());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_file_in_the_folder_of_the_user_is_our_own() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let bin = home.join(".local/bin");
        let elsewhere = home.join("build");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&elsewhere).unwrap();
        for dir in [&bin, &elsewhere] {
            fs::write(dir.join("axon"), "").unwrap();
        }
        fs::write(bin.join("other"), "").unwrap();
        assert_eq!(kind_of(&bin.join("axon"), home), Kind::Own);
        assert_eq!(kind_of(&bin.join("other"), home), Kind::Other);
        assert_eq!(kind_of(&elsewhere.join("axon"), home), Kind::Other);

        // The folder may be a link, the program not.
        std::os::unix::fs::symlink(&bin, home.join("link")).unwrap();
        assert_eq!(kind_of(&home.join("link/axon"), home), Kind::Own);
        fs::remove_file(bin.join("axon")).unwrap();
        std::os::unix::fs::symlink(elsewhere.join("axon"), bin.join("axon")).unwrap();
        assert_eq!(kind_of(&bin.join("axon"), home), Kind::Other);
    }

    #[test]
    fn the_lock_goes_from_the_daemon_to_the_update() {
        let dir = tempfile::tempdir().unwrap();
        let notes = Notes {
            dir: dir.path().to_owned(),
        };
        let lock = notes.lock().unwrap().unwrap();
        // As the process that is started has it.
        let fd = std::os::fd::IntoRawFd::into_raw_fd(lock.0.try_clone().unwrap());
        let taken = notes.take_over(fd).unwrap();
        drop(lock);
        assert!(notes.lock().unwrap().is_none(), "it was free in between");
        drop(taken);
        assert!(notes.lock().unwrap().is_some());

        let other = fs::File::create(dir.path().join("other")).unwrap();
        let fd = std::os::fd::IntoRawFd::into_raw_fd(other);
        for fd in [-1, 0, 2, 9999, fd] {
            assert!(notes.take_over(fd).is_err(), "{fd}");
        }
    }

    #[test]
    fn an_update_that_has_ended_without_a_word_has_failed() {
        let dir = tempfile::tempdir().unwrap();
        let notes = Notes {
            dir: dir.path().to_owned(),
        };
        assert_eq!(notes.read(), None);
        let lock = notes.lock().unwrap().unwrap();
        assert!(notes.lock().unwrap().is_none(), "two updates at once");
        let progress = Progress {
            stage: Stage::Installing,
            version: "1.2.3".into(),
            reason: None,
            error: String::new(),
        };
        notes.write(&progress).unwrap();
        assert_eq!(notes.read(), Some(progress.clone()));
        drop(lock);
        // A program that another test starts just now has a copy of it for a moment.
        while notes.try_lock().unwrap().is_none() {
            std::thread::sleep(POLL);
        }
        fs::write(notes.log_file(), "Axon 1 → 2\nError: no luck\n\n").unwrap();
        let after = notes.read().unwrap();
        assert_eq!(
            (after.stage, after.reason),
            (Stage::Failed, Some(Reason::Interrupted))
        );
        assert_eq!(after.error, "Error: no luck");
        let done = Progress {
            stage: Stage::Done,
            ..progress
        };
        notes.write(&done).unwrap();
        assert_eq!(notes.read(), Some(done));
    }
}
