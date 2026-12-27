//! Writes a document back. The new text goes into a file of its own next to the
//! old one and takes its place only when it is complete and on the disk, so
//! that there is a whole document at any moment.
use std::{
    ffi::OsStr,
    fs::{File, Metadata},
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Mutex,
};

use anyhow::Result;
use axon_proto::{
    auth::sha256_hex,
    v1::{ERR_CONFLICT, ERR_DISK_FULL, ERR_DOCUMENT_NOT_WRITABLE, ErrorBody, ErrorResponse},
};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use rustix::{
    fs::{self, Access, AtFlags, Mode, OFlags, RenameFlags},
    io::Errno,
};
use uuid::Uuid;

use super::{Document, Opened, bad, content, error, open, regular, time};

/// What is on the disk is another version than the client knows: this one, or
/// none if there is no document any more.
#[derive(Debug, PartialEq)]
struct Changed(String);

/// Two clients cannot both replace the same version.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

pub(super) fn save(
    host_id: String,
    roots: &[PathBuf],
    raw: &str,
    version: &str,
    text: &[u8],
) -> Result<Response> {
    if version.is_empty() {
        return Err(bad("the version is missing"));
    }
    if std::str::from_utf8(text).is_err() {
        return Err(bad("the text is not UTF-8"));
    }
    let _guard = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let opened = open(roots, raw)?;
    match replace(&opened, version, text, |file| file.write_all(text))? {
        Ok(file) => Ok(Json(Document {
            host_id,
            path: opened.path,
            size: text.len() as u64,
            modified_at: time(file.metadata()?.modified()?),
            version: sha256_hex(text),
            content: None,
            lossy: false,
        })
        .into_response()),
        Err(Changed(version)) => {
            let error = ErrorBody {
                code: ERR_CONFLICT.into(),
                message: "the document has changed".into(),
                details: [("version".to_owned(), version.into())]
                    .into_iter()
                    .collect(),
            };
            Ok((StatusCode::CONFLICT, Json(ErrorResponse { error })).into_response())
        }
    }
}

fn not_writable(reason: &str) -> anyhow::Error {
    error(ERR_DOCUMENT_NOT_WRITABLE, reason)
}

fn failed(e: io::Error) -> anyhow::Error {
    match e.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => {
            error(ERR_DISK_FULL, "the disk is full")
        }
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => {
            not_writable("the document is read-only")
        }
        _ => e.into(),
    }
}

/// Goes away again unless it has taken the place of the document.
struct Draft<'a> {
    dir: &'a File,
    name: String,
    file: File,
    is_ours: bool,
}

impl Drop for Draft<'_> {
    fn drop(&mut self) {
        if self.is_ours {
            let _ = fs::unlinkat(self.dir, self.name.as_str(), AtFlags::empty());
        }
    }
}

/// `write` puts the text into the new file. It is apart for the tests.
fn replace(
    old: &Opened,
    version: &str,
    text: &[u8],
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<std::result::Result<File, Changed>> {
    let Opened {
        dir, name, file, ..
    } = old;
    let bytes = content(file)?;
    let found = sha256_hex(&bytes);
    // The client may not have got the answer to its first attempt.
    if bytes == text {
        return Ok(Ok(file.try_clone()?));
    }
    if found != version {
        return Ok(Err(Changed(found)));
    }
    if std::str::from_utf8(&bytes).is_err() {
        return Err(bad("this document is not UTF-8"));
    }
    let meta = file.metadata()?;
    if meta.nlink() != 1 {
        return Err(not_writable("the document has other hard links"));
    }
    // A new file could take the place of a read-only one.
    fs::accessat(dir, name, Access::WRITE_OK, AtFlags::EACCESS).map_err(|e| failed(e.into()))?;

    let draft_name = format!(".axon-{}.tmp", Uuid::new_v4());
    let flags = OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let draft = fs::openat(dir, draft_name.as_str(), flags, Mode::RUSR | Mode::WUSR);
    let mut draft = Draft {
        dir,
        file: draft.map_err(|e| failed(e.into()))?.into(),
        name: draft_name,
        is_ours: true,
    };
    write(&mut draft.file).map_err(failed)?;
    take_over(file, &meta, &draft.file).map_err(failed)?;
    draft.file.sync_all().map_err(failed)?;

    // Once more, as late as possible.
    if let Err(changed) = unchanged(dir, Path::new(name), version) {
        return Ok(Err(changed));
    }
    if let Err(changed) = put_in_place(&mut draft, name, version)? {
        return Ok(Err(changed));
    }
    let file = draft.file.try_clone()?;
    drop(draft);
    // The document is there. Some file systems cannot sync a directory.
    if let Err(e) = dir.sync_all() {
        tracing::debug!("cannot sync the directory of a document: {e}");
    }
    Ok(Ok(file))
}

/// Exchanges the draft with the document, and back again if that was not the
/// expected version after all.
fn put_in_place(
    draft: &mut Draft,
    name: &OsStr,
    version: &str,
) -> Result<std::result::Result<(), Changed>> {
    let dir = draft.dir;
    let from = draft.name.as_str();
    match fs::renameat_with(dir, from, dir, name, RenameFlags::EXCHANGE) {
        Ok(()) => {
            // Now the draft is the old document, or what came between.
            draft.is_ours = false;
            if let Err(changed) = unchanged(dir, Path::new(from), version) {
                if same(dir, Path::new(name), &draft.file)
                    && fs::renameat_with(dir, from, dir, name, RenameFlags::EXCHANGE).is_ok()
                {
                    draft.is_ours = same(dir, Path::new(from), &draft.file);
                }
                return Ok(Err(changed));
            }
            draft.is_ours = true;
        }
        // Someone has removed it just now.
        Err(Errno::NOENT) => return Ok(Err(Changed(String::new()))),
        // Not every file system can do that.
        Err(Errno::INVAL | Errno::NOSYS | Errno::NOTSUP) => {
            fs::renameat(dir, from, dir, name).map_err(|e| failed(e.into()))?;
            draft.is_ours = false;
        }
        Err(e) => return Err(failed(e.into())),
    }
    Ok(Ok(()))
}

fn unchanged(dir: &File, name: &Path, version: &str) -> std::result::Result<(), Changed> {
    let found = match regular(dir, name) {
        // One that cannot be read, or is too large, is not the one we know. An
        // error here would keep the caller from putting it back.
        Ok(file) => content(&file).map_or_else(|_| String::new(), |bytes| sha256_hex(&bytes)),
        // Gone, or no file any more. There is no version of that.
        Err(_) => String::new(),
    };
    if found == version {
        Ok(())
    } else {
        Err(Changed(found))
    }
}

fn same(dir: &File, name: &Path, file: &File) -> bool {
    let entry = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW);
    let opened = fs::fstat(file);
    matches!((entry, opened), (Ok(a), Ok(b)) if a.st_ino == b.st_ino && a.st_dev == b.st_dev)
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
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn version(text: &str) -> String {
        sha256_hex(text)
    }

    fn put(path: &Path, version: &str, text: &str) -> Result<StatusCode> {
        let path = path.to_str().unwrap();
        Ok(save("n".into(), &[], path, version, text.as_bytes())?.status())
    }

    fn refusal(path: &Path, version: &str, text: &str) -> String {
        put(path, version, text).unwrap_err().to_string()
    }

    /// Everything in the directory, so that no draft stays unnoticed.
    fn names(dir: &Path) -> Vec<String> {
        let entries = std::fs::read_dir(dir).unwrap();
        let mut names: Vec<_> = entries
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn replaces_only_the_version_the_client_knows() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, "one\r\n").unwrap();
        std::fs::set_permissions(&doc, PermissionsExt::from_mode(0o640)).unwrap();
        let before = std::fs::metadata(&doc).unwrap();
        assert_eq!(put(&doc, &version("one\r\n"), "two\r\n").unwrap(), 200);
        assert_eq!(std::fs::read(&doc).unwrap(), b"two\r\n");
        let after = std::fs::metadata(&doc).unwrap();
        assert_eq!(after.mode(), before.mode());
        assert_eq!((after.uid(), after.gid()), (before.uid(), before.gid()));

        assert_eq!(put(&doc, &version("one\r\n"), "three").unwrap(), 409);
        assert_eq!(std::fs::read(&doc).unwrap(), b"two\r\n");
        // The same once more, as after an answer that got lost.
        assert_eq!(put(&doc, &version("one\r\n"), "two\r\n").unwrap(), 200);
        assert_eq!(refusal(&doc, "", "x"), "the version is missing");
        assert_eq!(names(dir.path()), ["a.md"]);
    }

    #[test]
    fn writes_nothing_but_existing_markdown() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        for name in ["key.pem", "secret"] {
            std::fs::write(at(name), "x").unwrap();
        }
        symlink("secret", at("link.md")).unwrap();
        symlink(at("real.md"), at("other.md")).unwrap();
        for name in ["key.pem", "link.md"] {
            let error = refusal(&at(name), &version("x"), "y");
            assert_eq!(error, "not a Markdown document", "{name}");
        }
        assert_eq!(
            refusal(&at("new.md"), &version(""), "y"),
            "document not found"
        );
        std::fs::write(at("real.md"), "x").unwrap();
        let path = at("other.md");
        let outside = save(
            "n".into(),
            &[at("elsewhere")],
            path.to_str().unwrap(),
            &version("x"),
            b"y",
        );
        assert_eq!(outside.unwrap_err().to_string(), "outside workspace");
        // The link stays one.
        assert_eq!(put(&path, &version("x"), "y").unwrap(), 200);
        assert!(path.is_symlink());
        assert_eq!(std::fs::read(at("real.md")).unwrap(), b"y");
        assert_eq!(std::fs::read(at("secret")).unwrap(), b"x");
    }

    #[test]
    fn keeps_what_it_could_not_write_the_same_way() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, b"caf\xe9").unwrap();
        let latin = sha256_hex(b"caf\xe9");
        assert_eq!(refusal(&doc, &latin, "x"), "this document is not UTF-8");
        let error = save("n".into(), &[], doc.to_str().unwrap(), &latin, b"\xff");
        assert_eq!(error.unwrap_err().to_string(), "the text is not UTF-8");

        std::fs::write(&doc, "x").unwrap();
        std::fs::hard_link(&doc, dir.path().join("b.md")).unwrap();
        let error = refusal(&doc, &version("x"), "y");
        assert_eq!(error, "the document has other hard links");
        std::fs::remove_file(dir.path().join("b.md")).unwrap();

        // Root may write anyway.
        // SAFETY: it only returns a number.
        if unsafe { libc::geteuid() } != 0 {
            std::fs::set_permissions(&doc, PermissionsExt::from_mode(0o444)).unwrap();
            let error = refusal(&doc, &version("x"), "y");
            assert_eq!(error, "the document is read-only");
            std::fs::set_permissions(&doc, PermissionsExt::from_mode(0o644)).unwrap();
            std::fs::set_permissions(dir.path(), PermissionsExt::from_mode(0o555)).unwrap();
            let error = refusal(&doc, &version("x"), "y");
            std::fs::set_permissions(dir.path(), PermissionsExt::from_mode(0o755)).unwrap();
            assert_eq!(error, "the document is read-only");
        }
        assert_eq!(std::fs::read(&doc).unwrap(), b"x");
        assert_eq!(names(dir.path()), ["a.md"]);
    }

    #[test]
    fn a_full_disk_leaves_the_document_alone() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, "whole").unwrap();
        let opened = open(&[], doc.to_str().unwrap()).unwrap();
        let error = replace(&opened, &version("whole"), b"new text", |file| {
            file.write_all(b"new")?;
            Err(io::ErrorKind::StorageFull.into())
        });
        assert_eq!(error.unwrap_err().to_string(), "the disk is full");
        assert_eq!(std::fs::read(&doc).unwrap(), b"whole");
        assert_eq!(names(dir.path()), ["a.md"]);
    }

    #[test]
    fn a_change_while_it_writes_wins() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, "one").unwrap();
        // In place, and by a new file as most editors do it.
        for (n, by_rename) in [(1, false), (2, true)] {
            let before = std::fs::read_to_string(&doc).unwrap();
            let theirs = format!("theirs {n}");
            let opened = open(&[], doc.to_str().unwrap()).unwrap();
            let result = replace(&opened, &version(&before), b"mine", |file| {
                file.write_all(b"mine")?;
                if by_rename {
                    let new = dir.path().join("new");
                    std::fs::write(&new, &theirs)?;
                    std::fs::rename(new, &doc)
                } else {
                    std::fs::write(&doc, &theirs)
                }
            });
            assert_eq!(result.unwrap().unwrap_err(), Changed(version(&theirs)));
            assert_eq!(std::fs::read_to_string(&doc).unwrap(), theirs);
        }
        // Deleted meanwhile: it does not come back.
        let opened = open(&[], doc.to_str().unwrap()).unwrap();
        let result = replace(&opened, &version("theirs 2"), b"mine", |_| {
            std::fs::remove_file(&doc)
        });
        assert_eq!(result.unwrap().unwrap_err(), Changed(String::new()));
        assert!(names(dir.path()).is_empty());
    }

    /// The last look at the document was fine, and then it changed.
    #[test]
    fn a_change_at_the_last_moment_is_put_back() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        let large = "x".repeat(super::super::MAX_SIZE as usize + 1);
        for theirs in ["theirs", &large] {
            std::fs::write(&doc, theirs).unwrap();
            let opened = open(&[], doc.to_str().unwrap()).unwrap();
            std::fs::write(dir.path().join(".axon-1.tmp"), "mine").unwrap();
            let mut draft = Draft {
                dir: &opened.dir,
                name: ".axon-1.tmp".into(),
                file: File::open(dir.path().join(".axon-1.tmp")).unwrap(),
                is_ours: true,
            };
            let result = put_in_place(&mut draft, &opened.name, &version("one")).unwrap();
            assert!(result.is_err());
            drop(draft);
            assert_eq!(std::fs::read_to_string(&doc).unwrap(), theirs);
            assert_eq!(names(dir.path()), ["a.md"]);
        }
    }

    #[test]
    fn of_many_writers_one_wins_each_round() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, "0").unwrap();
        for round in 0..20 {
            let known = sha256_hex(std::fs::read(&doc).unwrap());
            let results: Vec<_> = std::thread::scope(|scope| {
                let writers: Vec<_> = (0..8)
                    .map(|n| {
                        let (doc, known) = (&doc, &known);
                        scope.spawn(move || {
                            let text = format!("{round}/{n} ").repeat(2000);
                            (put(doc, known, &text).unwrap(), text)
                        })
                    })
                    .collect();
                writers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            let won: Vec<_> = results.iter().filter(|(code, _)| *code == 200).collect();
            assert_eq!(won.len(), 1);
            assert_eq!(std::fs::read_to_string(&doc).unwrap(), won[0].1);
            assert!(
                results
                    .iter()
                    .all(|(code, _)| [200, 409].contains(&code.as_u16()))
            );
        }
        assert_eq!(names(dir.path()), ["a.md"]);
    }

    #[test]
    fn attributes_stay() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("a.md");
        std::fs::write(&doc, "one").unwrap();
        let name = if cfg!(target_os = "macos") {
            "com.example.tag"
        } else {
            "user.tag"
        };
        if fs::setxattr(&doc, name, b"red", fs::XattrFlags::empty()).is_err() {
            return;
        }
        let old = std::time::UNIX_EPOCH;
        File::open(&doc).unwrap().set_modified(old).unwrap();
        assert_eq!(put(&doc, &version("one"), "two").unwrap(), 200);
        let mut value = [0u8; 8];
        let size = fs::getxattr(&doc, name, &mut value[..]).unwrap();
        assert_eq!(&value[..size], b"red");
        assert!(std::fs::metadata(&doc).unwrap().modified().unwrap() > old);
    }
}
