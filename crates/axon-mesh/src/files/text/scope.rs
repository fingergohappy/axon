//! Which files are there for a client: those in the workspaces, but no keys.
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::OnceLock,
};

use anyhow::{Context, Result};
use axon_proto::{config::NodeConfig, v1::ERR_PROTECTED_PATH};

use crate::rest::error;

/// The file that Axon has its configuration from.
pub(crate) static CONFIG: OnceLock<PathBuf> = OnceLock::new();

pub(super) struct Scope {
    /// As the configuration has them, or the home directory. No other path is
    /// ever opened as a root.
    pub roots: Vec<PathBuf>,
    /// Whether the configuration has them.
    pub is_chosen: bool,
    /// Neither read nor written, with everything in them.
    pub closed: Vec<PathBuf>,
    /// Only read.
    pub read_only: Vec<PathBuf>,
}

impl Scope {
    /// Fails if it cannot tell what is closed.
    pub fn new(config: &NodeConfig) -> Result<Self> {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let home = home.filter(|h| h.is_absolute()).context("missing HOME")?;
        let mut closed: Vec<_> = [".ssh", ".gnupg", ".config/axon", ".local/state/axon"]
            .map(|name| home.join(name))
            .into();
        // Programs that start by themselves are in there.
        let read_only = match cfg!(target_os = "macos") {
            true => vec![home.join("Library")],
            false => Vec::new(),
        };
        // Both can be in any folder, also in one with other files.
        if let Some(config) = CONFIG.get() {
            closed.extend([config.clone(), config.with_file_name("peers.toml")]);
        }
        let database = Path::new(&config.db_path);
        if let Some(state) = database.parent() {
            closed.extend([state.to_owned(), state.join("file-writes")]);
        }
        for end in ["", "-wal", "-shm", "-journal"] {
            closed.push(format!("{}{end}", config.db_path).into());
        }
        // The same path as the one that the key is read from.
        closed.extend(crate::tls::key_path(config)?);
        closed.extend(crate::push::apns_key_path(config)?);
        let roots: Vec<_> = config
            .allowed_workspaces
            .iter()
            .map(PathBuf::from)
            .collect();
        let is_chosen = !roots.is_empty();
        Ok(Self {
            roots: if is_chosen { roots } else { vec![home] },
            is_chosen,
            closed,
            read_only,
        })
    }

    /// The rules for one request. A path can be written in several ways, but a
    /// file has one number. A closed folder is only open as a workspace if the
    /// configuration has it by this name, not because a link leads there.
    pub fn guard(&self, root: &Path, is_write: bool) -> Result<Guard> {
        let read_only = self.read_only.iter().filter(|_| is_write);
        let closed = self.closed.iter().chain(read_only);
        let mut guard = Guard::default();
        for path in closed.filter(|path| !self.is_chosen || *path != root) {
            guard.close(path).map_err(|error| {
                tracing::warn!(?path, %error, "no file is open to clients, as this protected path cannot be looked at");
                refused("cannot tell which files are protected")
            })?;
        }
        Ok(guard)
    }
}

fn refused(message: &str) -> anyhow::Error {
    error(ERR_PROTECTED_PATH, message)
}

type Id = (u64, u64);

#[derive(Default)]
pub(super) struct Guard {
    files: Vec<Id>,
    /// Each in its folder, for a file that is not there yet or is replaced.
    names: Vec<(Id, OsString)>,
}

impl Guard {
    fn close(&mut self, path: &Path) -> io::Result<()> {
        self.files.extend(id_of(path)?);
        // Without the folder, there is no file and nobody can make one.
        if let (Some(folder), Some(name)) = (path.parent(), path.file_name()) {
            let names = id_of(folder)?.map(|folder| (folder, name.to_owned()));
            self.names.extend(names);
        }
        Ok(())
    }

    pub fn check(&self, file: &File) -> Result<()> {
        self.allow(!self.files.contains(&id(&file.metadata()?)))
    }

    /// Before it is opened or made.
    pub fn check_name(&self, folder: &File, name: &OsStr) -> Result<()> {
        let folder = id(&folder.metadata()?);
        let mut names = self.names.iter();
        // On macOS, other letters are the same file.
        self.allow(!names.any(|(f, n)| *f == folder && n.eq_ignore_ascii_case(name)))
    }

    fn allow(&self, is_open: bool) -> Result<()> {
        match is_open {
            true => Ok(()),
            false => Err(refused(
                "keys, system files and those of Axon itself are not for clients",
            )),
        }
    }
}

fn id(meta: &fs::Metadata) -> Id {
    (meta.dev(), meta.ino())
}

/// None if there is nothing. Any other error must not pass for that.
fn id_of(path: &Path) -> io::Result<Option<Id>> {
    match fs::metadata(path) {
        Ok(meta) => Ok(Some(id(&meta))),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}
