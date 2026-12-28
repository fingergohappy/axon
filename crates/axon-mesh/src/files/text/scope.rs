//! Which files are there for a client: those in the workspaces, but no keys.
use std::{
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::OnceLock,
};

use anyhow::Result;
use axon_proto::{config::NodeConfig, v1::ERR_PROTECTED_PATH};

use crate::rest::error;

/// The file that Axon has its configuration from.
pub(crate) static CONFIG: OnceLock<PathBuf> = OnceLock::new();

pub(super) struct Scope {
    pub roots: Vec<String>,
    /// Neither read nor written, with everything in them.
    pub closed: Vec<PathBuf>,
    /// Only read.
    pub read_only: Vec<PathBuf>,
}

impl Scope {
    pub fn new(config: &NodeConfig) -> Self {
        let mut closed = Vec::new();
        let mut read_only = Vec::new();
        if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
            for name in [".ssh", ".gnupg", ".config/axon", ".local/state/axon"] {
                closed.push(home.join(name));
            }
            // Programs that start by themselves are in there.
            if cfg!(target_os = "macos") {
                read_only.push(home.join("Library"));
            }
        }
        // Both can be in any folder, also in one with other files.
        if let Some(config) = CONFIG.get() {
            closed.extend([config.clone(), config.with_file_name("peers.toml")]);
        }
        let database = Path::new(&config.db_path);
        closed.extend(database.parent().map(PathBuf::from));
        for end in ["", "-wal", "-shm", "-journal"] {
            closed.push(format!("{}{end}", config.db_path).into());
        }
        for key in [&config.tls_key, &config.apns_key_path] {
            if !key.trim().is_empty() {
                closed.push(key.into());
            }
        }
        Self {
            roots: config.allowed_workspaces.clone(),
            closed,
            read_only,
        }
    }

    /// The rules for one request. A path can be written in several ways, but a
    /// file has one number. A root is what the user has chosen, so what is in
    /// it is only closed if it is below.
    pub fn guard(&self, root: &File, is_write: bool) -> io::Result<Guard> {
        let root = root.metadata()?;
        let read_only = self.read_only.iter().filter(|_| is_write);
        let closed = self.closed.iter().chain(read_only);
        let closed = closed.filter_map(|path| fs::metadata(path).ok());
        let closed = closed.map(|m| (m.dev(), m.ino()));
        Ok(Guard(
            closed
                .filter(|id| *id != (root.dev(), root.ino()))
                .collect(),
        ))
    }
}

pub(super) struct Guard(Vec<(u64, u64)>);

impl Guard {
    pub fn check(&self, file: &File) -> Result<()> {
        let meta = file.metadata()?;
        if self.0.contains(&(meta.dev(), meta.ino())) {
            return Err(error(
                ERR_PROTECTED_PATH,
                "keys, system files and those of Axon itself are not for clients",
            ));
        }
        Ok(())
    }
}
