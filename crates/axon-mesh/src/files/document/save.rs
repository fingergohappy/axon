//! Writes a document back.
use std::{
    fs::File,
    io::{self, Write},
    path::PathBuf,
};

use anyhow::Result;
use axon_proto::{
    auth::sha256_hex,
    v1::{ERR_BUSY, ERR_DISK_FULL, ERR_DOCUMENT_NOT_WRITABLE},
};
use axum::{
    Json,
    response::{IntoResponse, Response},
};
use rustix::fs;

use super::{Document, MAX_SIZE, Opened, bad, content, error, open, time};
use crate::files::{
    KEPT, conflict, conflict_with,
    replace::{self, Old, Refusal},
};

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
    let stopping = || error(ERR_BUSY, "Axon is stopping, try again");
    let _turn = replace::turn().map_err(|_| stopping())?;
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
        Err(Refusal::Changed(version)) => {
            Ok(conflict("the document has changed", "version", &version))
        }
        Err(Refusal::Kept { version, name }) => {
            let kept = opened.folder.join(name);
            let kept = kept.to_string_lossy();
            Ok(conflict_with(
                KEPT,
                &[("version", &version), ("kept", &kept)],
            ))
        }
        Err(Refusal::Stopping) => Err(stopping()),
        Err(Refusal::NotWritable(why)) => Err(error(
            ERR_DOCUMENT_NOT_WRITABLE,
            format!("the document {why}"),
        )),
        Err(Refusal::DiskFull) => Err(error(ERR_DISK_FULL, "the disk is full")),
        Err(Refusal::Failed(e)) => Err(e.into()),
    }
}

/// `write` puts the text into the new file. It is apart for the tests.
fn replace(
    old: &Opened,
    version: &str,
    text: &[u8],
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<std::result::Result<File, Refusal>> {
    let Opened {
        dir,
        folder,
        name,
        file,
        ..
    } = old;
    let seen = fs::fstat(file).map_err(io::Error::from)?;
    let bytes = content(file)?;
    // The client may not have got the answer to its first attempt.
    if bytes == text {
        return Ok(Ok(file.try_clone()?));
    }
    let found = sha256_hex(&bytes);
    if found != version {
        return Ok(Err(Refusal::Changed(found)));
    }
    if std::str::from_utf8(&bytes).is_err() {
        return Err(bad("this document is not UTF-8"));
    }
    let old = Old {
        dir,
        folder,
        name,
        file,
        seen,
        version: Some(version),
        max: MAX_SIZE,
    };
    Ok(replace::replace(&old, &sha256_hex(text), write))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use std::{
        os::unix::fs::{MetadataExt, PermissionsExt, symlink},
        path::Path,
    };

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
        assert!(matches!(error.unwrap(), Err(Refusal::DiskFull)));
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
            assert!(matches!(result.unwrap(), Err(Refusal::Changed(v)) if v == version(&theirs)));
            assert_eq!(std::fs::read_to_string(&doc).unwrap(), theirs);
        }
        // Deleted meanwhile: it does not come back.
        let opened = open(&[], doc.to_str().unwrap()).unwrap();
        let result = replace(&opened, &version("theirs 2"), b"mine", |_| {
            std::fs::remove_file(&doc)
        });
        assert!(matches!(result.unwrap(), Err(Refusal::Changed(v)) if v.is_empty()));
        assert!(names(dir.path()).is_empty());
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
