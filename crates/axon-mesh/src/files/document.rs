//! Markdown documents anywhere on this host, for a client that shows and edits
//! them. Nothing else can be read or written here: both the name asked for and
//! the file behind it have to be Markdown. The one exception are the pictures
//! that a document shows, see `picture`.
mod editor;
mod picture;
mod save;

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs::File,
    io::{self, Read},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_proto::{
    auth::sha256_hex,
    v1::{ERR_DOCUMENT_NOT_FOUND, ERR_PAYLOAD_TOO_LARGE},
};
use axum::{
    Json,
    body::to_bytes,
    extract::Request,
    http::Method,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, SecondsFormat, Utc};
use rustix::fs::{self, AtFlags, FileType};
use serde::Serialize;

use super::{Params, SKIPPED_DIRS, bad, children, error, open_root, regular, walk};
use crate::Mesh;

const MAX_SIZE: u64 = 4 << 20;
const MAX_LISTED: usize = 500;
const MAX_FOUND: usize = 5000;
const MAX_DEPTH: usize = 10;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Document {
    host_id: String,
    path: PathBuf,
    size: u64,
    modified_at: String,
    /// Changes with the content, and only with it.
    version: String,
    /// Left out when the client has this version already.
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    /// The file is not UTF-8, so `content` cannot be written back.
    lossy: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    /// Relative to the directory asked for.
    path: PathBuf,
    size: u64,
    modified_at: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Listing {
    host_id: String,
    path: PathBuf,
    entries: Vec<Entry>,
    /// There can be more than these.
    truncated: bool,
}

pub(super) async fn handle(
    m: &Mesh,
    action: &str,
    req: Request,
    params: Params,
) -> Result<Response> {
    let roots = m.config.allowed_workspaces.iter().map(PathBuf::from);
    let roots: Vec<_> = roots.collect();
    if action == "nvim" {
        return editor::start(m, roots, req, params).await;
    }
    let text = if req.method() == Method::PUT {
        let body = to_bytes(req.into_body(), MAX_SIZE as usize).await;
        Some(body.map_err(|_| too_large())?)
    } else {
        None
    };
    let action = action.to_owned();
    let host = m.config.node_id.clone();
    // Once it has begun, a client that goes away does not stop it.
    tokio::task::spawn_blocking(move || {
        let param = |key: &str| params.get(key).map_or("", String::as_str);
        let path = param("path");
        Ok(match (action.as_str(), text) {
            ("docs", _) => Json(listing(host, &roots, param("dir"))?).into_response(),
            ("picture", _) => picture::read(&roots, path, param("src"))?,
            (_, Some(text)) => save::save(host, &roots, path, param("version"), &text)?,
            _ => Json(read(host, &roots, path, param("known"))?).into_response(),
        })
    })
    .await?
}

/// Whether the name says Markdown.
pub(crate) fn is_document(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("md") || e.eq_ignore_ascii_case("markdown"))
}

fn missing() -> anyhow::Error {
    error(ERR_DOCUMENT_NOT_FOUND, "document not found")
}

fn allowed(roots: &[PathBuf], real: &Path) -> bool {
    let inside = |root: &PathBuf| root.canonicalize().is_ok_and(|root| real.starts_with(root));
    roots.is_empty() || roots.iter().any(inside)
}

/// The path as asked for, and the one without any links, which has to be in a
/// workspace if this host limits them.
fn locate(roots: &[PathBuf], raw: &str) -> Result<(PathBuf, PathBuf)> {
    let raw = raw.trim();
    if raw.is_empty() || raw.chars().any(char::is_control) {
        return Err(bad("invalid path"));
    }
    let path = if raw == "~" || raw.starts_with("~/") {
        PathBuf::from(crate::expand(raw)?)
    } else {
        PathBuf::from(raw)
    };
    if !path.is_absolute() {
        return Err(bad("the path must be absolute"));
    }
    let real = path.canonicalize().map_err(|e| match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => missing(),
        _ => bad("cannot read this path"),
    })?;
    if !allowed(roots, &real) {
        return Err(bad("outside workspace"));
    }
    let path = if path.components().any(|c| c == Component::ParentDir) {
        real.clone()
    } else {
        path.components().collect()
    };
    Ok((path, real))
}

/// Goes down from `/` again without following links, so that nobody can put
/// one into the path after the check.
fn below_root(real: &Path) -> Result<(File, &Path)> {
    Ok((open_root(Path::new("/"))?, real.strip_prefix("/")?))
}

struct Opened {
    /// As asked for.
    path: PathBuf,
    file: File,
    /// Where the file really is.
    dir: File,
    name: OsString,
}

fn open(roots: &[PathBuf], raw: &str) -> Result<Opened> {
    // Before anything is looked up: this is no way to find out which other files exist.
    if !is_document(Path::new(raw.trim())) {
        return Err(bad("not a Markdown document"));
    }
    let (path, real) = locate(roots, raw)?;
    if !is_document(&real) {
        return Err(bad("not a Markdown document"));
    }
    let failed = |e: io::Error| match e.kind() {
        io::ErrorKind::NotFound => missing(),
        _ => bad("cannot read this document"),
    };
    let (dir, name) = parent(&real).map_err(failed)?;
    let file = regular(&dir, Path::new(&name)).map_err(failed)?;
    Ok(Opened {
        path,
        file,
        dir,
        name,
    })
}

/// The directory of a file, opened, and the name of the file in it.
fn parent(real: &Path) -> io::Result<(File, OsString)> {
    let parent = real.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let name = real.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let relative = parent.strip_prefix("/").map_err(io::Error::other)?;
    let dir = walk(open_root(Path::new("/"))?, relative, false)?;
    Ok((dir, name.to_owned()))
}

fn too_large() -> anyhow::Error {
    error(ERR_PAYLOAD_TOO_LARGE, "document exceeds 4 MiB")
}

fn content(file: &File) -> Result<Vec<u8>> {
    if file.metadata()?.len() > MAX_SIZE {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    // It can have grown since.
    file.take(MAX_SIZE + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_SIZE {
        return Err(too_large());
    }
    Ok(bytes)
}

fn time(time: impl Into<DateTime<Utc>>) -> String {
    time.into().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn read(host_id: String, roots: &[PathBuf], raw: &str, known: &str) -> Result<Document> {
    let Opened { path, file, .. } = open(roots, raw)?;
    let modified_at = time(file.metadata()?.modified()?);
    let bytes = content(&file)?;
    let version = sha256_hex(&bytes);
    let size = bytes.len() as u64;
    let (content, lossy) = match String::from_utf8(bytes) {
        Ok(text) => (text, false),
        Err(e) => (String::from_utf8_lossy(e.as_bytes()).into_owned(), true),
    };
    Ok(Document {
        host_id,
        path,
        size,
        modified_at,
        content: (version != known).then_some(content),
        version,
        lossy,
    })
}

/// The documents below a directory, the latest first.
fn listing(host_id: String, roots: &[PathBuf], raw: &str) -> Result<Listing> {
    let (path, real) = locate(roots, raw)?;
    let (root, relative) = below_root(&real)?;
    let top = walk(root, relative, false).map_err(|_| bad("invalid directory"))?;
    let (entries, truncated) = search(&top, Instant::now() + Duration::from_secs(1), |link| {
        real.join(link)
            .canonicalize()
            .is_ok_and(|target| is_document(&target) && allowed(roots, &target))
    })?;
    Ok(Listing {
        host_id,
        path,
        entries,
        truncated,
    })
}

/// Level by level, so that in a huge tree the near ones are found.
/// `follows` tells which links lead to a document that can be read.
fn search(
    top: &File,
    deadline: Instant,
    follows: impl Fn(&Path) -> bool,
) -> Result<(Vec<Entry>, bool)> {
    let mut found = Vec::new();
    let mut truncated = false;
    let mut queue = VecDeque::from([PathBuf::new()]);
    'dirs: while let Some(base) = queue.pop_front() {
        // It can be gone by now, or not be ours to read.
        let Ok(dir) = walk(top.try_clone()?, &base, false) else {
            continue;
        };
        let Ok(names) = children(&dir, false) else {
            continue;
        };
        for (name, kind) in names {
            if Instant::now() >= deadline || found.len() >= MAX_FOUND {
                truncated = true;
                break 'dirs;
            }
            let path = base.join(&name);
            match kind {
                FileType::Directory if !SKIPPED_DIRS.contains(&name.as_str()) => {
                    if path.components().count() < MAX_DEPTH {
                        queue.push_back(path);
                    } else {
                        truncated = true;
                    }
                }
                // CLAUDE.md is often a link to AGENTS.md.
                FileType::RegularFile | FileType::Symlink if is_document(&path) => {
                    if kind == FileType::Symlink && !follows(&path) {
                        continue;
                    }
                    let Ok(stat) = fs::statat(&dir, &name, AtFlags::empty()) else {
                        continue;
                    };
                    if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile {
                        found.push((stat.st_mtime, path, stat.st_size as u64));
                    }
                }
                _ => (),
            }
        }
    }
    found.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    truncated |= found.len() > MAX_LISTED;
    found.truncate(MAX_LISTED);
    let entries = found.into_iter().map(|(seconds, path, size)| Entry {
        path,
        size,
        modified_at: time(DateTime::from_timestamp(seconds, 0).unwrap_or_default()),
    });
    Ok((entries.collect(), truncated))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn text(roots: &[PathBuf], path: &Path) -> Result<String> {
        Ok(read("n".into(), roots, path.to_str().unwrap(), "")?
            .content
            .unwrap())
    }

    fn refusal(roots: &[PathBuf], path: &Path) -> String {
        text(roots, path).unwrap_err().to_string()
    }

    #[test]
    fn reads_only_markdown_and_tells_versions_apart() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("计划 a.MD");
        std::fs::write(&doc, "# One\n").unwrap();
        let first = read("n".into(), &[], doc.to_str().unwrap(), "").unwrap();
        assert_eq!(first.content.as_deref(), Some("# One\n"));
        assert_eq!((first.path.as_path(), first.size), (doc.as_path(), 6));
        assert!(!first.lossy);
        let again = |known: &str| read("n".into(), &[], doc.to_str().unwrap(), known).unwrap();
        assert_eq!(again(&first.version).content, None);
        std::fs::write(&doc, "# Two\n").unwrap();
        let second = again(&first.version);
        assert_eq!(second.content.as_deref(), Some("# Two\n"));
        assert_ne!(second.version, first.version);
        std::fs::write(&doc, b"caf\xe9").unwrap();
        let latin = again("");
        assert!(latin.lossy && latin.content.unwrap().starts_with("caf"));

        for name in ["key.pem", "md", ".md"] {
            std::fs::write(dir.path().join(name), "secret").unwrap();
            assert_eq!(
                refusal(&[], &dir.path().join(name)),
                "not a Markdown document"
            );
        }
        std::fs::create_dir(dir.path().join("dir.md")).unwrap();
        assert_eq!(
            refusal(&[], &dir.path().join("dir.md")),
            "cannot read this document"
        );
        assert_eq!(
            refusal(&[], &dir.path().join("none.md")),
            "document not found"
        );
        // Nothing tells whether another file exists.
        assert_eq!(
            refusal(&[], &dir.path().join("none.pem")),
            "not a Markdown document"
        );
        assert_eq!(refusal(&[], &doc.join("below.md")), "document not found");
        assert_eq!(refusal(&[], Path::new("a.md")), "the path must be absolute");
        assert_eq!(refusal(&[], Path::new("/a\n.md")), "invalid path");
    }

    #[test]
    fn a_fifo_does_not_block() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("pipe.md");
        let status = std::process::Command::new("mkfifo").arg(&fifo).status();
        assert!(status.unwrap().success());
        assert_eq!(refusal(&[], &fifo), "cannot read this document");
    }

    #[test]
    fn size_is_limited() {
        let dir = tempfile::tempdir().unwrap();
        let doc = dir.path().join("big.md");
        std::fs::write(&doc, vec![b'a'; MAX_SIZE as usize]).unwrap();
        assert_eq!(text(&[], &doc).unwrap().len(), MAX_SIZE as usize);
        std::fs::write(&doc, vec![b'a'; MAX_SIZE as usize + 1]).unwrap();
        assert_eq!(refusal(&[], &doc), "document exceeds 4 MiB");
    }

    #[test]
    fn links_lead_only_to_markdown_inside_the_workspaces() {
        let dir = tempfile::tempdir().unwrap();
        let [inside, outside] = ["in", "out"].map(|name| dir.path().join(name));
        for path in [&inside, &outside] {
            std::fs::create_dir(path).unwrap();
            std::fs::write(path.join("a.md"), path.to_str().unwrap()).unwrap();
        }
        std::fs::write(outside.join("secret"), "x").unwrap();
        for (target, name) in [
            (inside.join("a.md"), "same.md"),
            (outside.join("a.md"), "other.md"),
            (outside.join("secret"), "secret.md"),
            (outside.clone(), "dir"),
        ] {
            symlink(target, inside.join(name)).unwrap();
        }
        let roots = [inside.clone()];
        assert_eq!(
            text(&roots, &inside.join("same.md")).unwrap(),
            inside.to_str().unwrap()
        );
        // The name with the link stays, so a later read follows it again.
        let linked = read(
            "n".into(),
            &roots,
            inside.join("same.md").to_str().unwrap(),
            "",
        );
        assert_eq!(linked.unwrap().path, inside.join("same.md"));
        for path in ["other.md", "dir/a.md", "../out/a.md"] {
            assert_eq!(refusal(&roots, &inside.join(path)), "outside workspace");
            assert!(text(&[], &inside.join(path)).is_ok(), "{path}");
        }
        assert_eq!(
            refusal(&[], &inside.join("secret.md")),
            "not a Markdown document"
        );
        symlink("a.md", inside.join("plain")).unwrap();
        assert_eq!(
            refusal(&[], &inside.join("../in/plain")),
            "not a Markdown document"
        );
        // Only what can be read is listed.
        let listed = |roots: &[PathBuf]| {
            let list = listing("n".into(), roots, inside.to_str().unwrap()).unwrap();
            let mut names: Vec<_> = list.entries.into_iter().map(|e| e.path).collect();
            names.sort();
            names
        };
        assert_eq!(listed(&roots), [Path::new("a.md"), Path::new("same.md")]);
        assert_eq!(
            listed(&[]),
            ["a.md", "other.md", "same.md"].map(PathBuf::from)
        );
        // The configured root can be a link itself.
        let alias = dir.path().join("alias");
        symlink(&inside, &alias).unwrap();
        assert!(text(std::slice::from_ref(&alias), &alias.join("a.md")).is_ok());
        assert!(text(&[alias], &inside.join("a.md")).is_ok());
    }

    #[test]
    fn lists_the_latest_first_and_skips_what_is_not_the_users() {
        let dir = tempfile::tempdir().unwrap();
        let at = |path: &str, seconds: u64| {
            let path = dir.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let file = File::create(path).unwrap();
            let time = std::time::UNIX_EPOCH + Duration::from_secs(seconds);
            file.set_modified(time).unwrap();
        };
        at("old.md", 100);
        at("docs/new.markdown", 300);
        at("docs/note.txt", 400);
        at("node_modules/pkg/README.md", 500);
        at(".git/x.md", 600);
        symlink("old.md", dir.path().join("link.md")).unwrap();
        symlink("gone.md", dir.path().join("dangling.md")).unwrap();
        symlink(dir.path(), dir.path().join("loop")).unwrap();
        let far = Instant::now() + Duration::from_secs(60);
        let top = open_root(dir.path()).unwrap();
        let (entries, truncated) = search(&top, far, |_| true).unwrap();
        let paths: Vec<_> = entries.iter().map(|e| e.path.to_str().unwrap()).collect();
        assert_eq!(paths, ["docs/new.markdown", "link.md", "old.md"]);
        assert_eq!(entries[0].modified_at, "1970-01-01T00:05:00.000Z");
        assert!(!truncated);
        assert!(search(&top, Instant::now(), |_| true).unwrap().1);
        assert_eq!(
            listing("n".into(), &[], dir.path().join("old.md").to_str().unwrap())
                .err()
                .unwrap()
                .to_string(),
            "invalid directory"
        );
    }
}
