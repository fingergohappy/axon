//! What a daemon tells of its own version, and how another machine or a client
//! has it replaced. The work is done by `axon update` in a process of its own,
//! which outlives this daemon. Nobody chooses what it installs: a request says
//! no more than that there shall be an update.
use crate::{
    Api, Mesh,
    auth::Sender,
    headless::{Caller, explain_peer},
};
use anyhow::{Context, Result};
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
    os::unix::{fs::OpenOptionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

#[cfg(all(feature = "update-test", not(debug_assertions)))]
compile_error!("update-test takes the address and the key of updates from the environment");

/// Until the process has shown that it works.
const START_LIMIT: Duration = Duration::from_secs(5);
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

/// While this lives, no other update can start.
pub struct Lock(#[allow(dead_code)] fs::File);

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
                lock => return Ok(lock),
            }
        }
    }

    fn try_lock(&self) -> Result<Option<Lock>> {
        let path = self.dir.join("update.lock");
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

    pub fn write(&self, progress: &Progress) -> Result<()> {
        let text = serde_json::to_vec(progress)?;
        atomic_write(&self.progress_file(), &text, 0o600, true)
    }

    pub fn clear(&self) {
        let _ = fs::remove_file(self.progress_file());
    }

    pub fn read(&self) -> Option<Progress> {
        let text = fs::read(self.progress_file()).ok()?;
        let mut progress: Progress = serde_json::from_slice(&text).ok()?;
        let is_running = matches!(progress.stage, Stage::Downloading | Stage::Installing);
        if is_running && matches!(self.try_lock(), Ok(Some(_))) {
            progress.stage = Stage::Failed;
            progress.reason = Some(Reason::Interrupted);
        }
        Some(progress)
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
) -> Api<Installed> {
    m.refuse_worker(caller, None).await?;
    if m.remote_host(peer, &host)? {
        let answer = m.post(&host, &route(&host), &json!({})).await;
        return Ok(Json(
            answer.map_err(|error| explain_peer(&host, "updates", error))?,
        ));
    }
    // Until the process of the first request holds the lock.
    static STARTS: Mutex<()> = Mutex::new(());
    let installed = tokio::task::spawn_blocking(move || -> Result<_> {
        let _one = STARTS.lock().unwrap();
        let notes = Notes::beside(&m.config.db_path);
        let Some(program) = PROGRAM.get().filter(|program| program.kind == Kind::Own) else {
            return Err(Error::Conflict("Axon cannot replace this program by itself").into());
        };
        // A second click changes nothing.
        if notes.lock()?.is_some() {
            begin(program, &notes)?;
        }
        Ok(installed(&m))
    })
    .await??;
    Ok(Json(installed))
}

fn begin(program: &Program, notes: &Notes) -> Result<()> {
    let log = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(notes.log_file())?;
    // What the last one said is not about this one.
    notes.clear();
    let mut command = Command::new(&program.exe);
    command
        .args(["update", "--unattended"])
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    // SAFETY: setsid is async-signal-safe and touches no shared state. This
    // process ends the daemon, and must not end with it.
    unsafe {
        command.pre_exec(|| match libc::setsid() {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        });
    }
    let mut child = command
        .spawn()
        .with_context(|| format!("cannot run {}", program.exe.display()))?;
    let start = Instant::now();
    while start.elapsed() < START_LIMIT {
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        if notes.read().is_some() {
            break;
        }
        std::thread::sleep(POLL);
    }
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
        let after = notes.read().unwrap();
        assert_eq!(
            (after.stage, after.reason),
            (Stage::Failed, Some(Reason::Interrupted))
        );
        let done = Progress {
            stage: Stage::Done,
            ..progress
        };
        notes.write(&done).unwrap();
        assert_eq!(notes.read(), Some(done));
    }
}
