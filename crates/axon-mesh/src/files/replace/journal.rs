//! Remembers which file is being replaced, for the case that Axon does not come
//! to its end: it was killed, or the power failed. The next start clears up.
use std::{
    ffi::{OsStr, OsString},
    fs::{self as std_fs, File},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::OnceLock,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Refusal, folder_to_disk, keep, lock, number, remove, settle, to_disk, version_of};
use crate::files::open_root;

/// Not set in tests, which have no daemon.
static FOLDER: OnceLock<PathBuf> = OnceLock::new();
/// The disk with the file may be back by then.
const PATIENCE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const READY: &[u8] = b"ready";

/// Never has any of the text. The files are told by their numbers, as the
/// numbers of devices can be others after a start of the system.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Note {
    pub folder: OsString,
    pub folder_id: u64,
    pub name: OsString,
    pub draft: OsString,
    pub draft_id: u64,
    /// None if there was no file.
    pub old_id: Option<u64>,
    /// None if it is replaced whatever is in it.
    pub base: Option<String>,
    pub new: String,
    pub max: u64,
}

impl Note {
    /// Whether the new text is under this name, as it was written.
    pub fn is_whole(&self, dir: &File, name: &OsStr) -> io::Result<bool> {
        Ok(number(dir, name)? == Some(self.draft_id)
            && version_of(dir, name, self.max)? == self.new)
    }
}

/// Goes away with the draft.
pub(super) struct Entry(PathBuf);

impl Entry {
    pub fn write(note: &Note) -> io::Result<Option<Self>> {
        #[cfg(test)]
        if let Some(folder) = super::tests::journal() {
            return Self::write_to(&folder, note).map(Some);
        }
        FOLDER
            .get()
            .map(|folder| Self::write_to(folder, note))
            .transpose()
    }

    pub(super) fn write_to(folder: &Path, note: &Note) -> io::Result<Self> {
        let mut options = File::options();
        let options = options.write(true).create_new(true).mode(0o600);
        let entry = Self(folder.join(format!("{}.json", Uuid::new_v4())));
        let mut file = options.open(&entry.0)?;
        file.write_all(format!("{}\n", serde_json::to_string(note)?).as_bytes())?;
        to_disk(&file)?;
        folder_to_disk(&File::open(folder)?)?;
        Ok(entry)
    }

    /// The draft is complete, and is going to take the place of the file. From
    /// then on, others can write into it, so the disk has to know that first.
    pub fn complete(&self) -> io::Result<()> {
        let mut file = File::options().append(true).open(&self.0)?;
        file.write_all(READY)?;
        to_disk(&file)
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let _ = std_fs::remove_file(&self.0);
    }
}

/// Once, before the first request. Clears up in the background, as a disk can
/// be slow, and the first write waits for it.
pub(crate) fn start(state: &Path) -> io::Result<()> {
    let folder = state.join("file-writes");
    std_fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&folder)?;
    // It is only new once, and no reason not to start.
    let _ = File::open(state).and_then(|state| folder_to_disk(&state));
    let turn = std::sync::mpsc::channel();
    let clear = folder.clone();
    std::thread::Builder::new()
        .name("file-writes".into())
        .spawn(move || {
            let _turn = lock();
            let _ = turn.0.send(());
            clear_up(&clear);
        })?;
    let _ = turn.1.recv();
    let _ = FOLDER.set(folder);
    Ok(())
}

pub(super) fn clear_up(folder: &Path) {
    for entry in std_fs::read_dir(folder).into_iter().flatten().flatten() {
        let path = entry.path();
        if let Err(error) = finish(&path) {
            tracing::warn!(?path, %error, "cannot clear up after a write that did not end, the next start tries again");
            let age = entry.metadata().and_then(|m| m.modified());
            let age = age.ok().and_then(|time| time.elapsed().ok());
            if age.is_none_or(|age| age < PATIENCE) {
                continue;
            }
        }
        let _ = std_fs::remove_file(path);
    }
}

/// After an error, everything is still there for the next time.
fn finish(entry: &Path) -> io::Result<()> {
    let text = std_fs::read(entry)?;
    let mut parts = text.splitn(2, |byte| *byte == b'\n');
    let note = parts.next().and_then(|n| serde_json::from_slice(n).ok());
    // Cut off, it is from before anything was written.
    let Some(note): Option<Note> = note else {
        return Ok(());
    };
    // Whatever is behind it, and be it a part of `READY`: others may have written.
    let is_ready = parts.next().is_some_and(|rest| !rest.is_empty());

    let dir = open_root(Path::new(&note.folder))?;
    if dir.metadata()?.ino() != note.folder_id {
        // Such as the one that a disk is mounted on.
        return Err(io::Error::other("another folder is there"));
    }
    let id = number(&dir, &note.draft)?;
    let kept = if id == Some(note.draft_id) {
        // It has not been in the place of the file, or not any more. A new file
        // can have both names.
        let is_ours =
            !is_ready || number(&dir, &note.name)? == id || note.is_whole(&dir, &note.draft)?;
        match is_ours {
            true => remove(&dir, &note.draft).map(|()| None)?,
            false => Some(keep(&dir, &note)?),
        }
    } else {
        let (answer, is_clear) = settle(&dir, &note);
        is_clear?;
        match answer {
            Err(Refusal::Kept { name, .. }) => Some(name),
            _ => None,
        }
    };
    if let Some(kept) = kept {
        let file = Path::new(&note.folder).join(&note.name);
        tracing::warn!(
            ?file,
            kept,
            "Axon ended while it wrote this file, and what somebody else wrote is kept next to it"
        );
    }
    // Before the entry goes away.
    folder_to_disk(&dir)
}
