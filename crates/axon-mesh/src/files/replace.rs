//! Puts a new text in the place of a file. It goes into a file of its own next
//! to the old one and takes its place only when it is complete and on the disk,
//! so that there is a whole file at any moment.
use std::{
    ffi::OsStr,
    fs::{File, Metadata},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::{Mutex, MutexGuard},
};

use axon_proto::auth::sha256_hex;
use rustix::{
    fs::{self, Access, AtFlags, Mode, OFlags, RenameFlags, Stat},
    io::Errno,
};
use uuid::Uuid;

use super::regular;

#[derive(Debug)]
pub(super) enum Refusal {
    /// What is on the disk is not what the client knows, but this version, or
    /// none if there is no file any more.
    Changed(String),
    /// Or its owner, permissions or links could not be kept.
    NotWritable(&'static str),
    DiskFull,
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

/// Two clients cannot both replace the same version. To be held from before the
/// file is read until it is replaced.
pub(super) fn turn() -> MutexGuard<'static, ()> {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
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
    fn is_at(&self, name: &Path) -> Result<(), Refusal> {
        let is_same = same(self.dir, name, self.file);
        let Some(version) = self.version else {
            return match is_same {
                true => Ok(()),
                false => Err(Refusal::Changed(version_of(self.dir, name, self.max))),
            };
        };
        let found = version_of(self.dir, name, self.max);
        if is_same && found == version {
            Ok(())
        } else {
            Err(Refusal::Changed(found))
        }
    }

    /// Also when the same text was written again, or the permissions changed.
    fn is_untouched(&self) -> Result<(), Refusal> {
        let times = |s: &Stat| (s.st_mtime, s.st_mtime_nsec, s.st_ctime, s.st_ctime_nsec);
        match fs::statat(self.dir, self.name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(now)
                if self.version.is_none()
                    || (times(&now), now.st_size) == (times(&self.seen), self.seen.st_size) =>
            {
                Ok(())
            }
            _ => {
                let found = version_of(self.dir, Path::new(self.name), self.max);
                Err(Refusal::Changed(found))
            }
        }
    }
}

/// Empty if it is gone, no file any more, or cannot be read. An error would keep
/// the caller from putting it back.
pub(super) fn version_of(dir: &File, name: &Path, max: u64) -> String {
    let bytes = regular(dir, name).and_then(|file| content(&file, max));
    bytes.ok().flatten().map_or_else(String::new, sha256_hex)
}

fn same(dir: &File, name: &Path, file: &File) -> bool {
    let entry = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW);
    let opened = fs::fstat(file);
    matches!((entry, opened), (Ok(a), Ok(b)) if a.st_ino == b.st_ino && a.st_dev == b.st_dev)
}

/// Goes away again unless it has taken the place of the file.
struct Draft<'a> {
    dir: &'a File,
    name: String,
    file: File,
    is_ours: bool,
}

impl<'a> Draft<'a> {
    fn new(dir: &'a File, mode: Mode) -> Result<Self, Refusal> {
        let name = format!(".axon-{}.tmp", Uuid::new_v4());
        let flags =
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = fs::openat(dir, name.as_str(), flags, mode)?.into();
        Ok(Self {
            dir,
            name,
            file,
            is_ours: true,
        })
    }

    /// It is there. Some file systems cannot sync a directory.
    fn finish(self) -> Result<File, Refusal> {
        let (dir, file) = (self.dir, self.file.try_clone()?);
        drop(self);
        if let Err(e) = dir.sync_all() {
            tracing::debug!("cannot sync the directory of a written file: {e}");
        }
        Ok(file)
    }
}

impl Drop for Draft<'_> {
    fn drop(&mut self) {
        if self.is_ours {
            let _ = fs::unlinkat(self.dir, self.name.as_str(), AtFlags::empty());
        }
    }
}

/// `write` puts the text into the new file. It is apart for the tests.
pub(super) fn replace(
    old: &Old,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<File, Refusal> {
    let Old {
        dir, name, file, ..
    } = *old;
    let meta = file.metadata()?;
    if meta.nlink() != 1 {
        return Err(Refusal::NotWritable("has other hard links"));
    }
    // A new file could take the place of a read-only one.
    fs::accessat(dir, name, Access::WRITE_OK, AtFlags::EACCESS)?;

    let mut draft = Draft::new(dir, Mode::RUSR | Mode::WUSR)?;
    write(&mut draft.file)?;
    take_over(file, &meta, &draft.file)?;
    draft.file.sync_all()?;

    // Once more, as late as possible.
    old.is_at(Path::new(name))?;
    old.is_untouched()?;
    put_in_place(&mut draft, old)?;
    draft.finish()
}

/// Exchanges the draft with the file, and back again if that was not the
/// expected one after all.
fn put_in_place(draft: &mut Draft, old: &Old) -> Result<(), Refusal> {
    let (dir, name) = (draft.dir, old.name);
    let from = draft.name.as_str();
    match fs::renameat_with(dir, from, dir, name, RenameFlags::EXCHANGE) {
        Ok(()) => {
            // Now the draft is the old file, or what came between.
            draft.is_ours = false;
            if let Err(changed) = old.is_at(Path::new(from)) {
                if same(dir, Path::new(name), &draft.file)
                    && fs::renameat_with(dir, from, dir, name, RenameFlags::EXCHANGE).is_ok()
                {
                    draft.is_ours = same(dir, Path::new(from), &draft.file);
                }
                return Err(changed);
            }
            draft.is_ours = true;
        }
        // Someone has removed it just now.
        Err(Errno::NOENT) => return Err(Refusal::Changed(String::new())),
        // Not every file system can do that.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {
            fs::renameat(dir, from, dir, name)?;
            draft.is_ours = false;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Makes a file where there is none, with the permissions of any new file.
pub(super) fn create(
    dir: &File,
    name: &OsStr,
    max: u64,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<File, Refusal> {
    let mut draft = Draft::new(dir, Mode::from_raw_mode(0o666))?;
    write(&mut draft.file)?;
    draft.file.sync_all()?;
    let from = draft.name.as_str();
    let made = match fs::renameat_with(dir, from, dir, name, RenameFlags::NOREPLACE) {
        Ok(()) => {
            draft.is_ours = false;
            Ok(())
        }
        // Not every file system can do that. A link does not replace either,
        // and the draft goes away as always.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {
            fs::linkat(dir, from, dir, name, AtFlags::empty())
        }
        Err(e) => Err(e),
    };
    match made {
        Ok(()) => draft.finish(),
        Err(Errno::EXIST) => Err(Refusal::Changed(version_of(dir, Path::new(name), max))),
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
    // Last: a change of the owner or the access list can change the mode.
    new.set_permissions(meta.permissions())?;
    let fresh = new.metadata()?;
    if (fresh.uid(), fresh.gid(), fresh.mode()) != (meta.uid(), meta.gid(), meta.mode()) {
        return Err(io::ErrorKind::PermissionDenied.into());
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
mod tests {
    use super::*;
    use std::io::Write;

    /// The last look at the file was fine, and then it changed.
    #[test]
    fn a_change_at_the_last_moment_is_put_back() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("a.md");
        let dir = File::open(folder.path()).unwrap();
        let one = sha256_hex("one");
        for (theirs, by_rename, version) in [
            ("theirs", false, Some(one.as_str())),
            (&"x".repeat(101), false, Some(&one)),
            // Another file, though with the same text.
            ("one", true, Some(&one)),
            ("theirs", true, None),
        ] {
            std::fs::write(&path, "one").unwrap();
            let file = File::open(&path).unwrap();
            let old = Old {
                dir: &dir,
                name: OsStr::new("a.md"),
                seen: fs::fstat(&file).unwrap(),
                file: &file,
                version,
                max: 100,
            };
            if by_rename {
                std::fs::write(folder.path().join("new"), theirs).unwrap();
                std::fs::rename(folder.path().join("new"), &path).unwrap();
            } else {
                std::fs::write(&path, theirs).unwrap();
            }
            let mut draft = Draft::new(&dir, Mode::RUSR | Mode::WUSR).unwrap();
            draft.file.write_all(b"mine").unwrap();
            assert!(put_in_place(&mut draft, &old).is_err());
            drop(draft);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), theirs);
            assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
        }
    }

    #[test]
    fn a_new_file_never_replaces_one() {
        let folder = tempfile::tempdir().unwrap();
        let dir = File::open(folder.path()).unwrap();
        let path = folder.path().join("a.md");
        let made = create(&dir, OsStr::new("a.md"), 100, |file| {
            file.write_all(b"mine")?;
            std::fs::write(&path, "theirs")
        });
        assert!(matches!(made, Err(Refusal::Changed(v)) if v == sha256_hex("theirs")));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "theirs");
        std::fs::remove_file(&path).unwrap();
        create(&dir, OsStr::new("a.md"), 100, |f| f.write_all(b"mine")).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "mine");
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
    }
}
