//! Puts a new text in the place of a file. It goes into a file of its own next
//! to the old one and takes its place only when it is complete and on the disk,
//! so that there is a whole file at any moment.
//!
//! What somebody else writes at the same time is never deleted: it goes back
//! to its place or, if there is something else by then, stays next to it.
mod journal;

use std::{
    ffi::{OsStr, OsString},
    fs::{File, Metadata},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use rustix::{
    fs::{self, Access, AtFlags, FileType, Mode, OFlags, RenameFlags, Stat},
    io::Errno,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::regular;
pub(crate) use journal::start;
use journal::{Entry, Note};

#[derive(Debug)]
pub(super) enum Refusal {
    /// What is on the disk is not what the client knows, but this version, or
    /// none if there is no file any more.
    Changed(String),
    /// The same, and a text that somebody wrote at that moment could not go
    /// back to its place. It is next to it, under this name.
    Kept {
        version: String,
        name: String,
    },
    /// Or its owner, permissions or links could not be kept.
    NotWritable(&'static str),
    DiskFull,
    /// Axon ends. Nothing has changed.
    Stopping,
    Failed(io::Error),
}

impl From<io::Error> for Refusal {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => Self::DiskFull,
            io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => {
                Self::NotWritable("is read-only")
            }
            _ => Self::Failed(e),
        }
    }
}

impl From<Errno> for Refusal {
    fn from(e: Errno) -> Self {
        io::Error::from(e).into()
    }
}

const UNSAFE: Refusal = Refusal::NotWritable("is on a file system that cannot replace it safely");

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
static IS_STOPPING: AtomicBool = AtomicBool::new(false);

/// Two clients cannot both replace the same version. To be held from before the
/// file is read until it is replaced.
pub(super) fn turn() -> Result<MutexGuard<'static, ()>, Refusal> {
    let turn = lock();
    go_on()?;
    Ok(turn)
}

fn lock() -> MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
}

fn go_on() -> Result<(), Refusal> {
    match is_stopping() {
        true => Err(Refusal::Stopping),
        false => Ok(()),
    }
}

pub(super) fn is_stopping() -> bool {
    IS_STOPPING.load(Ordering::SeqCst)
}

/// From now on no file is replaced any more.
pub(crate) fn stop() {
    IS_STOPPING.store(true, Ordering::SeqCst);
}

/// Blocks until the one that was under way is replaced, or left as it was.
pub(crate) fn wait() {
    drop(lock());
}

/// None if there is more than `max`.
pub(super) fn content(file: &File, max: u64) -> io::Result<Option<Vec<u8>>> {
    let size = file.metadata()?.len();
    if size > max {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(size as usize);
    // It can have grown since.
    file.take(max + 1).read_to_end(&mut bytes)?;
    Ok((bytes.len() as u64 <= max).then_some(bytes))
}

/// The file to replace, opened.
pub(super) struct Old<'a> {
    pub dir: &'a File,
    /// The path of `dir`.
    pub folder: &'a Path,
    pub name: &'a OsStr,
    pub file: &'a File,
    /// From before its content was read.
    pub seen: Stat,
    /// Of the content. None replaces it whatever is in it now.
    pub version: Option<&'a str>,
    /// Larger is another version.
    pub max: u64,
}

impl Old<'_> {
    /// Whether the entry is still this file, with this content.
    fn is_there(&self) -> Result<(), Refusal> {
        let is_same = same(self.dir, Path::new(self.name), self.file);
        if is_same && self.version.is_none() {
            return Ok(());
        }
        let found = self.now();
        match is_same && self.version == Some(&found) {
            true => Ok(()),
            false => Err(Refusal::Changed(found)),
        }
    }

    /// Also when the same text was written again, or the permissions changed.
    fn is_untouched(&self) -> Result<(), Refusal> {
        match fs::statat(self.dir, self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(now) if self.version.is_none() || state(&now) == state(&self.seen) => Ok(()),
            _ => Err(Refusal::Changed(self.now())),
        }
    }

    fn now(&self) -> String {
        // An error must not keep the caller from an answer.
        version_of(self.dir, self.name, self.max).unwrap_or_default()
    }

    /// As far as that can be told before.
    pub fn can_be_replaced(&self) -> Result<(), Refusal> {
        if self.file.metadata()?.nlink() > 1 {
            return Err(Refusal::NotWritable("has other hard links"));
        }
        // A new file could take the place of a read-only one.
        match fs::accessat(self.dir, self.name, Access::WRITE_OK, AtFlags::EACCESS) {
            Ok(()) => Ok(()),
            // Someone has removed it just now.
            Err(Errno::NOENT) => Err(Refusal::Changed(String::new())),
            Err(e) => Err(e.into()),
        }
    }
}

/// Changes with each write.
fn state(s: &Stat) -> (i128, i128, i128, i128, i128) {
    (
        s.st_size as i128,
        s.st_mtime as i128,
        s.st_mtime_nsec as i128,
        s.st_ctime as i128,
        s.st_ctime_nsec as i128,
    )
}

/// Empty if it is gone, no file any more, larger than `max` or closed to us. With
/// an error, nobody knows what it is.
fn version_of(dir: &File, name: &OsStr, max: u64) -> io::Result<String> {
    let stat = match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Err(Errno::NOENT) => return Ok(String::new()),
        other => other?,
    };
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Ok(String::new());
    }
    let mut file = match regular(dir, Path::new(name)) {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) =>
        {
            return Ok(String::new());
        }
        other => other?.take(max + 1),
    };
    let mut hash = Sha256::new();
    let mut part = vec![0; 256 << 10];
    loop {
        match file.read(&mut part) {
            Ok(0) => break,
            Ok(n) => hash.update(&part[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            Err(e) => return Err(e),
        }
    }
    if file.limit() == 0 {
        return Ok(String::new());
    }
    Ok(format!("{:x}", hash.finalize()))
}

fn same(dir: &File, name: &Path, file: &File) -> bool {
    let entry = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW);
    let opened = fs::fstat(file);
    matches!((entry, opened), (Ok(a), Ok(b)) if a.st_ino == b.st_ino && a.st_dev == b.st_dev)
}

/// The number of the file under this name, if there is one.
fn number(dir: &File, name: &OsStr) -> io::Result<Option<u64>> {
    match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(stat.st_ino)),
        Err(Errno::NOENT) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn remove(dir: &File, name: &OsStr) -> io::Result<()> {
    match fs::unlinkat(dir, name, AtFlags::empty()) {
        Ok(()) | Err(Errno::NOENT) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

fn exchange(dir: &File, one: &OsStr, other: &OsStr) -> Result<(), Errno> {
    #[cfg(test)]
    tests::step()?;
    let done = fs::renameat_with(dir, one, dir, other, RenameFlags::EXCHANGE);
    #[cfg(test)]
    tests::step()?;
    done
}

/// What is not on the disk is gone after a power failure.
fn to_disk(file: &File) -> io::Result<()> {
    #[cfg(test)]
    tests::to_disk(file)?;
    file.sync_all()
}

/// The names in it. Some file systems cannot do that.
fn folder_to_disk(dir: &File) -> io::Result<()> {
    to_disk(dir).or_else(|e| match Errno::from_io_error(&e) {
        Some(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP | Errno::NOTTY) => Ok(()),
        _ => Err(e),
    })
}

/// Goes away again unless it has taken the place of the file.
struct Draft<'a> {
    dir: &'a File,
    file: File,
    note: Note,
    is_ours: bool,
    /// Goes away last.
    entry: Option<Entry>,
}

/// Where the text goes, and what is there now.
struct Target<'a> {
    dir: &'a File,
    folder: &'a Path,
    name: &'a OsStr,
    old: Option<&'a Old<'a>>,
    max: u64,
}

impl<'a> Draft<'a> {
    fn new(target: &Target<'a>, new: &str, mode: Mode) -> Result<Self, Refusal> {
        let dir = target.dir;
        let name = format!(".axon-{}.tmp", Uuid::new_v4());
        let flags =
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = File::from(fs::openat(dir, name.as_str(), flags, mode)?);
        let mut draft = Self {
            dir,
            note: Note {
                folder: target.folder.into(),
                folder_id: dir.metadata()?.ino(),
                name: target.name.into(),
                draft: name.into(),
                draft_id: file.metadata()?.ino(),
                old_id: target.old.map(|o| o.seen.st_ino),
                base: target.old.and_then(|o| o.version).map(str::to_owned),
                new: new.to_owned(),
                max: target.max,
            },
            file,
            is_ours: true,
            entry: None,
        };
        // Before there is anything to lose.
        draft.entry = Entry::write(&draft.note)?;
        Ok(draft)
    }

    /// Everything is written.
    fn complete(&self) -> Result<(), Refusal> {
        to_disk(&self.file)?;
        if let Some(entry) = &self.entry {
            entry.complete()?;
        }
        // The last chance to leave everything as it was.
        go_on()
    }

    /// Only what is on the disk is done. The next start looks at the rest.
    fn finish(&mut self, is_clear: io::Result<()>) {
        if let Err(e) = is_clear.and_then(|()| folder_to_disk(self.dir)) {
            tracing::warn!("cannot clear up after a write, the next start will: {e}");
            std::mem::forget(self.entry.take());
        }
    }
}

impl Drop for Draft<'_> {
    fn drop(&mut self) {
        if self.is_ours {
            self.finish(remove(self.dir, &self.note.draft));
        }
    }
}

/// `write` puts the text into the new file. It is apart for the tests. `new` is
/// the version of this text.
pub(super) fn replace(
    old: &Old,
    new: &str,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<File, Refusal> {
    old.can_be_replaced()?;
    let target = Target {
        dir: old.dir,
        folder: old.folder,
        name: old.name,
        old: Some(old),
        max: old.max,
    };
    let mut draft = Draft::new(&target, new, Mode::RUSR | Mode::WUSR)?;
    write(&mut draft.file)?;
    take_over(old.file, &old.file.metadata()?, &draft.file)?;
    draft.complete()?;
    // After it, nothing may fail any more.
    let file = draft.file.try_clone()?;

    // Once more, as late as possible.
    old.is_there()?;
    old.is_untouched()?;
    put_in_place(&mut draft)?;
    Ok(file)
}

/// Exchanges the draft with the file, and back again if that was not the
/// expected one after all. There is no safe way without this exchange.
fn put_in_place(draft: &mut Draft) -> Result<(), Refusal> {
    match exchange(draft.dir, &draft.note.draft, &draft.note.name) {
        Ok(()) => {
            // Now the draft is the old file, or what came between.
            draft.is_ours = false;
            let (answer, is_clear) = settle(draft.dir, &draft.note);
            draft.finish(is_clear);
            answer
        }
        // Someone has removed it just now.
        Err(Errno::NOENT) => Err(Refusal::Changed(String::new())),
        // Not every file system can do that.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => Err(UNSAFE),
        Err(e) => Err(e.into()),
    }
}

/// What the client gets to know, and whether nothing is left to do.
type Settled = (Result<(), Refusal>, io::Result<()>);

/// After the exchange: deletes the old file, but nothing else.
fn settle(dir: &File, note: &Note) -> Settled {
    try_to_settle(dir, note).unwrap_or_else(|e| {
        // Both are still there.
        let kept = Refusal::Kept {
            version: version_of(dir, &note.name, note.max).unwrap_or_default(),
            name: note.draft.to_string_lossy().into_owned(),
        };
        (Err(kept), Err(e))
    })
}

/// Changes nothing after an error.
fn try_to_settle(dir: &File, note: &Note) -> io::Result<Settled> {
    let Some(id) = number(dir, &note.draft)? else {
        return Ok((Ok(()), Ok(())));
    };
    let look = || fs::statat(dir, &note.draft, AtFlags::SYMLINK_NOFOLLOW).map(|s| state(&s));
    let before = look()?;
    let found = version_of(dir, &note.draft, note.max)?;
    let is_old = Some(id) == note.old_id
        && note.base.as_ref().is_none_or(|base| *base == found)
        && before == look()?;
    if is_old {
        // The new text is there, whatever comes of this.
        return Ok((Ok(()), remove(dir, &note.draft)));
    }
    // This one is not ours. Back with it, if nobody uses the new one yet.
    let is_back = note.is_whole(dir, &note.name)?
        && match exchange(dir, &note.draft, &note.name) {
            // Someone has removed the new one just now.
            Err(Errno::NOENT) => false,
            other => other.map(|()| true)?,
        };
    // Somebody can have written into it while it was there.
    if is_back && note.is_whole(dir, &note.draft)? {
        return Ok((Err(Refusal::Changed(found)), remove(dir, &note.draft)));
    }
    let name = keep(dir, note)?;
    let version = version_of(dir, &note.name, note.max).unwrap_or_default();
    Ok((Err(Refusal::Kept { version, name }), Ok(())))
}

/// Lets the user see the file that has the name of the draft now.
fn keep(dir: &File, note: &Note) -> io::Result<String> {
    let name = Path::new(&note.name);
    let id = Uuid::new_v4().simple().to_string();
    let id = format!("axon {}", &id[..8]);
    let mut kept = name.file_stem().unwrap_or_default().to_owned();
    kept.push(format!(" ({id})"));
    let mut short = OsString::from(id);
    if let Some(extension) = name.extension() {
        for name in [&mut kept, &mut short] {
            name.push(".");
            name.push(extension);
        }
    }
    let rename = |to: &OsStr| fs::renameat_with(dir, &note.draft, dir, to, RenameFlags::NOREPLACE);
    let kept = match rename(&kept) {
        Err(Errno::NAMETOOLONG) => rename(&short).map(|()| short),
        other => other.map(|()| kept),
    };
    Ok(kept?.to_string_lossy().into_owned())
}

/// Makes a file where there is none, with the permissions of any new file.
pub(super) fn create(
    (dir, folder, name): (&File, &Path, &OsStr),
    new: &str,
    max: u64,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<File, Refusal> {
    let target = Target {
        dir,
        folder,
        name,
        old: None,
        max,
    };
    let mut draft = Draft::new(&target, new, Mode::from_raw_mode(0o666))?;
    write(&mut draft.file)?;
    draft.complete()?;
    let file = draft.file.try_clone()?;
    let from = &draft.note.draft;
    let made = match fs::renameat_with(dir, from, dir, name, RenameFlags::NOREPLACE) {
        Ok(()) => {
            draft.is_ours = false;
            Ok(())
        }
        // Not every file system can do that. A link does not replace either,
        // and the draft goes away as always.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {
            match fs::linkat(dir, from, dir, name, AtFlags::empty()) {
                Err(Errno::PERM | Errno::NOSYS | Errno::NOTSUP) => return Err(UNSAFE),
                other => other,
            }
        }
        Err(e) => Err(e),
    };
    match made {
        Ok(()) => {
            draft.finish(Ok(()));
            Ok(file)
        }
        Err(Errno::EXIST) => {
            let found = version_of(dir, name, max).unwrap_or_default();
            Err(Refusal::Changed(found))
        }
        Err(e) => Err(e.into()),
    }
}

/// Gives the new file the owner, permissions and attributes of the old one.
fn take_over(old: &File, meta: &Metadata, new: &File) -> io::Result<()> {
    let fresh = new.metadata()?;
    if (fresh.uid(), fresh.gid()) != (meta.uid(), meta.gid()) {
        std::os::unix::fs::fchown(new, Some(meta.uid()), Some(meta.gid()))?;
    }
    attributes(old, new)?;
    #[cfg(target_os = "macos")]
    hide(meta, new)?;
    // Last: a change of the owner or the access list can change the mode.
    new.set_permissions(meta.permissions())?;
    let fresh = new.metadata()?;
    if (fresh.uid(), fresh.gid(), fresh.mode()) != (meta.uid(), meta.gid(), meta.mode()) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

/// What the Finder does not show stays like that.
#[cfg(target_os = "macos")]
fn hide(meta: &Metadata, new: &File) -> io::Result<()> {
    use std::os::{fd::AsRawFd, macos::fs::MetadataExt};
    let flags = meta.st_flags() & libc::UF_HIDDEN;
    // SAFETY: the descriptor is open.
    if flags != 0 && unsafe { libc::fchflags(new.as_raw_fd(), flags) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn attributes(old: &File, new: &File) -> io::Result<()> {
    use std::{os::fd::AsRawFd, ptr::null_mut, time::SystemTime};
    let what = libc::COPYFILE_ACL | libc::COPYFILE_XATTR;
    // SAFETY: both descriptors are open, and no state is passed.
    if unsafe { libc::fcopyfile(old.as_raw_fd(), new.as_raw_fd(), null_mut(), what) } != 0 {
        return Err(io::Error::last_os_error());
    }
    new.set_modified(SystemTime::now())
}

#[cfg(not(target_os = "macos"))]
fn attributes(old: &File, new: &File) -> io::Result<()> {
    const ACCESS: &[u8] = b"system.posix_acl_access";
    let mut has_access = false;
    // Without support for them there is nothing to copy.
    if let Ok(size) = fs::flistxattr_query(old) {
        let mut names = vec![0u8; size];
        let size = fs::flistxattr(old, &mut names[..])?;
        for name in names[..size].split(|&b| b == 0).filter(|n| !n.is_empty()) {
            let copied = (|| {
                let mut value = vec![0u8; fs::fgetxattr_query(old, name)?];
                let size = fs::fgetxattr(old, name, &mut value[..])?;
                fs::fsetxattr(new, name, &value[..size], fs::XattrFlags::empty())
            })();
            // Most others are not ours to set, and the system does it.
            if name == ACCESS {
                copied?;
                has_access = true;
            } else if name.starts_with(b"user.") {
                copied?;
            }
        }
    }
    if !has_access {
        // The directory can have given it one, which the old file does not have.
        match fs::fremovexattr(new, ACCESS) {
            Ok(()) | Err(Errno::NODATA | Errno::NOTSUP) => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
