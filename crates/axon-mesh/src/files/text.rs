//! Text files in the workspaces, for an editor on another machine. They are
//! told apart by content, not by name. The bytes stay as they are, and nothing
//! of them gets into a log or an error.
//!
//! No link is followed below a workspace, and hidden files are not written:
//! without configured workspaces, that is the home directory with its keys and
//! shell files.
use std::{
    ffi::OsString,
    fs::File,
    io::{self, Write},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use axon_proto::{
    auth::sha256_hex,
    v1::{
        ERR_BUSY, ERR_DISK_FULL, ERR_FILE_NOT_FOUND, ERR_FILE_NOT_READABLE, ERR_FILE_NOT_WRITABLE,
        ERR_FOLDER_NOT_FOUND, ERR_HASH_MISMATCH, ERR_HIDDEN_PATH, ERR_INVALID_EDITS,
        ERR_NOT_A_FILE, ERR_NOT_A_FOLDER, ERR_NOT_TEXT, ERR_OUTSIDE_WORKSPACE,
        ERR_PAYLOAD_TOO_LARGE, ERR_SYMBOLIC_LINK,
    },
};
use axum::{
    Json,
    body::{Bytes, to_bytes},
    extract::Request,
    http::{HeaderName, Method, header},
    response::{IntoResponse, Response},
};
use chrono::DateTime;
use rustix::fs::{self, AtFlags, FileType};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{
    MAX_UPLOAD, Params, bad, check_path, children, conflict, find, open_root, preview, regular,
    replace::{self, Old, Refusal},
    time, walk,
};
use crate::{Mesh, rest::error};

/// As much as MarkPad opens.
const MAX_SIZE: u64 = 20 << 20;
const MAX_LISTED: usize = 1000;
/// Terminals go first. Each of them reads and hashes up to `MAX_SIZE`.
static READERS: Semaphore = Semaphore::const_new(2);
/// So that writes to one file are in a row, whoever sends them.
static WRITER: Semaphore = Semaphore::const_new(1);
const PATIENCE: Duration = Duration::from_secs(10);

const SHA256: HeaderName = HeaderName::from_static("x-axon-sha256");
const SIZE: HeaderName = HeaderName::from_static("x-axon-size");
const OFFSET: HeaderName = HeaderName::from_static("x-axon-offset");
/// What a node that forwards the answer has to keep.
pub(crate) const HEADERS: [HeaderName; 3] = [SHA256, SIZE, OFFSET];

/// The path may still have the prefix of the API.
pub(crate) fn is_route(path: &str) -> bool {
    path.contains("/machines/") && (path.ends_with("/files") || path.ends_with("/files/list"))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Patch {
    path: String,
    /// Before the edits. Empty if there must be no file.
    base_sha256: String,
    edits: Vec<Edit>,
    /// After them.
    sha256: String,
}

/// Offset and length are bytes of the old file.
#[derive(Debug, Deserialize)]
struct Edit {
    offset: u64,
    length: u64,
    text: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Written {
    host_id: String,
    path: PathBuf,
    size: u64,
    modified_at: String,
    sha256: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    name: String,
    path: PathBuf,
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    modified_at: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Listing {
    host_id: String,
    path: PathBuf,
    entries: Vec<Entry>,
    /// There are more than these.
    truncated: bool,
}

pub(super) async fn handle(
    m: &Mesh,
    action: &str,
    req: Request,
    params: Params,
) -> Result<Response> {
    let host = m.config.node_id.clone();
    let roots = m.config.allowed_workspaces.clone();
    let method = req.method().clone();
    let is_list = action == "list";
    let param = |key: &str| params.get(key).cloned().unwrap_or_default();
    let path = param("path");
    // Once it has begun, a client that goes away does not stop it, and the next
    // one still has to wait.
    if method == Method::PUT || method == Method::PATCH {
        let limit = match method == Method::PUT {
            true => MAX_SIZE as usize,
            false => MAX_UPLOAD,
        };
        let body = to_bytes(req.into_body(), limit).await;
        let body = body.map_err(|_| too_large())?;
        let sha256 = param("sha256");
        let permit = turn(&WRITER).await?;
        return tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let written = if method == Method::PUT {
                overwrite(&roots, &path, &sha256, &body)
            } else {
                // The text of the error could have a part of the request.
                let patch = serde_json::from_slice(&body).map_err(|_| bad("invalid patch"))?;
                drop(body);
                edit(&roots, patch)
            };
            answer(host, written?)
        })
        .await?;
    }
    let permit = turn(&READERS).await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let param = |key: &str| params.get(key).map(String::as_str);
        if is_list {
            let hidden = param("showHidden");
            let hidden = hidden.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            let deadline = Instant::now() + Duration::from_secs(1);
            return Ok(Json(list(host, &roots, &path, hidden, deadline)?).into_response());
        }
        let number = |key: &str| {
            let number = param(key).map(str::parse::<u64>).transpose();
            number.map_err(|_| bad(&format!("invalid {key}")))
        };
        let (offset, limit) = (number("offset")?.unwrap_or(0), number("limit")?);
        read(&roots, &path, offset, limit, param("sha256"))
    })
    .await?
}

async fn turn(line: &'static Semaphore) -> Result<SemaphorePermit<'static>> {
    match tokio::time::timeout(PATIENCE, line.acquire()).await {
        Ok(permit) => Ok(permit?),
        Err(_) => Err(error(ERR_BUSY, "too many files at once, try again")),
    }
}

fn too_large() -> anyhow::Error {
    error(ERR_PAYLOAD_TOO_LARGE, "file exceeds 20 MiB")
}

fn not_text() -> anyhow::Error {
    error(ERR_NOT_TEXT, "the text is not UTF-8")
}

fn check_hash(hash: &str) -> Result<()> {
    if hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Ok(());
    }
    Err(bad("a sha256 has 64 lowercase hex digits"))
}

/// Where a file is, or would be.
struct Place {
    path: PathBuf,
    dir: File,
    name: OsString,
}

/// The root and the path in it.
fn locate(roots: &[String], raw: &str) -> Result<(PathBuf, PathBuf)> {
    if !raw.starts_with('/') && raw != "~" && !raw.starts_with("~/") {
        return Err(bad("the path must be absolute"));
    }
    // Without workspaces, the root is the home directory anyway.
    let path = match raw.starts_with('~') && !roots.is_empty() {
        true => crate::expand(raw)?,
        false => raw.to_owned(),
    };
    find(roots, &path)?.ok_or_else(|| error(ERR_OUTSIDE_WORKSPACE, "outside of the workspaces"))
}

/// Goes down one by one, to tell what is in the way.
fn descend(root: &Path, path: &Path) -> Result<File> {
    let mut dir = open_root(root).context("cannot open the workspace")?;
    for name in path.strip_prefix(root)?.components() {
        let name = Path::new(&name);
        dir = match walk(dir.try_clone()?, name, false) {
            Ok(next) => next,
            Err(e) => {
                return Err(match kind(&dir, name) {
                    Some(FileType::Symlink) => symbolic_link(),
                    Some(FileType::Directory) if e.kind() == io::ErrorKind::PermissionDenied => {
                        error(ERR_FILE_NOT_READABLE, "no permission to open the folder")
                    }
                    Some(FileType::Directory) => e.into(),
                    Some(_) => error(ERR_NOT_A_FOLDER, "a part of the path is not a folder"),
                    None => error(ERR_FOLDER_NOT_FOUND, "folder not found"),
                });
            }
        };
    }
    Ok(dir)
}

fn kind(dir: &File, name: &Path) -> Option<FileType> {
    let stat = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).ok()?;
    Some(FileType::from_raw_mode(stat.st_mode))
}

fn symbolic_link() -> anyhow::Error {
    error(ERR_SYMBOLIC_LINK, "the path has a symbolic link")
}

impl Place {
    fn new(roots: &[String], raw: &str) -> Result<Self> {
        let (root, path) = locate(roots, raw)?;
        let not_a_file = || error(ERR_NOT_A_FILE, "this is not a file");
        if path == root {
            return Err(not_a_file());
        }
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(not_a_file());
        };
        Ok(Self {
            dir: descend(&root, parent)?,
            name: name.to_owned(),
            path,
        })
    }

    fn to_write(roots: &[String], raw: &str) -> Result<Self> {
        let (_, path) = locate(roots, raw)?;
        let is_hidden = |part: Component| {
            // HFS+ ignores these characters in names.
            let ignored = |c: char| {
                matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
                    | '\u{206a}'..='\u{206f}' | '\u{feff}')
            };
            let part = part.as_os_str().to_string_lossy();
            part.trim_start_matches(ignored).starts_with('.')
        };
        if path.components().any(is_hidden) {
            return Err(error(ERR_HIDDEN_PATH, "hidden files are not written"));
        }
        Self::new(roots, raw)
    }

    /// None if there is nothing.
    fn open(&self) -> Result<Option<File>> {
        let name = Path::new(&self.name);
        let e = match regular(&self.dir, name) {
            Ok(file) => return Ok(Some(file)),
            Err(e) => e,
        };
        Err(match kind(&self.dir, name) {
            Some(FileType::Symlink) => symbolic_link(),
            Some(FileType::RegularFile) if e.kind() == io::ErrorKind::PermissionDenied => {
                error(ERR_FILE_NOT_READABLE, "no permission to read the file")
            }
            Some(FileType::RegularFile) => e.into(),
            Some(_) => error(ERR_NOT_A_FILE, "this is not a file"),
            None if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            None => e.into(),
        })
    }
}

fn read(
    roots: &[String],
    raw: &str,
    offset: u64,
    limit: Option<u64>,
    known: Option<&str>,
) -> Result<Response> {
    known.map_or(Ok(()), check_hash)?;
    if limit == Some(0) {
        return Err(bad("invalid limit"));
    }
    let missing = || error(ERR_FILE_NOT_FOUND, "file not found");
    let file = Place::new(roots, raw)?.open()?.ok_or_else(missing)?;
    let bytes = replace::content(&file, MAX_SIZE)?.ok_or_else(too_large)?;
    let sha256 = sha256_hex(&bytes);
    if known.is_some_and(|known| known != sha256) {
        return Ok(conflict("the file has changed", "sha256", &sha256));
    }
    if std::str::from_utf8(&bytes).is_err() {
        return Err(not_text());
    }
    let size = bytes.len() as u64;
    if offset > size {
        return Err(bad("the offset is behind the end of the file"));
    }
    let end = limit.map_or(size, |limit| offset.saturating_add(limit).min(size));
    // The whole file must not stay in memory while a part of it is sent.
    let part = match end - offset == size {
        true => Bytes::from(bytes),
        false => Bytes::copy_from_slice(&bytes[offset as usize..end as usize]),
    };
    let headers = [
        (header::CONTENT_TYPE, "text/plain; charset=utf-8".to_owned()),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
        (header::CACHE_CONTROL, "no-store".to_owned()),
        (SHA256, sha256),
        (SIZE, size.to_string()),
        (OFFSET, offset.to_string()),
    ];
    Ok((headers, part).into_response())
}

/// The file as it is now, unless something else is there than expected.
type Outcome = std::result::Result<(PathBuf, File, String), Refusal>;

fn answer(host_id: String, outcome: Outcome) -> Result<Response> {
    let (path, file, sha256) = match outcome {
        Ok(written) => written,
        Err(Refusal::Changed(sha256)) => {
            return Ok(conflict("the file has changed", "sha256", &sha256));
        }
        Err(Refusal::NotWritable(why)) => {
            let message = format!("the file {why}");
            return Err(error(ERR_FILE_NOT_WRITABLE, message));
        }
        Err(Refusal::DiskFull) => return Err(error(ERR_DISK_FULL, "the disk is full")),
        Err(Refusal::Failed(e)) => return Err(e.into()),
    };
    let meta = file.metadata()?;
    Ok(Json(Written {
        host_id,
        path,
        size: meta.len(),
        modified_at: time(meta.modified()?),
        sha256,
    })
    .into_response())
}

fn edit(roots: &[String], patch: Patch) -> Result<Outcome> {
    let base = patch.base_sha256.as_str();
    if !base.is_empty() {
        check_hash(base)?;
    }
    check_hash(&patch.sha256)?;
    let place = Place::to_write(roots, &patch.path)?;
    let _turn = replace::turn();
    let Some(file) = place.open()? else {
        if !base.is_empty() {
            return Ok(Err(Refusal::Changed(String::new())));
        }
        let text = apply(&[], &patch)?;
        let made = replace::create(&place.dir, &place.name, MAX_SIZE, |f| f.write_all(&text));
        return Ok(made.map(|file| (place.path, file, patch.sha256)));
    };
    // The file that is opened now is the one that is compared and replaced.
    let seen = fs::fstat(&file).map_err(io::Error::from)?;
    let bytes = replace::content(&file, MAX_SIZE)?.ok_or_else(too_large)?;
    let found = sha256_hex(&bytes);
    // The client may not have got the answer to its first attempt.
    if found == patch.sha256 {
        return Ok(Ok((place.path, file, found)));
    }
    if found != base {
        return Ok(Err(Refusal::Changed(found)));
    }
    if std::str::from_utf8(&bytes).is_err() {
        return Err(not_text());
    }
    let text = apply(&bytes, &patch)?;
    let old = Old {
        dir: &place.dir,
        name: &place.name,
        file: &file,
        seen,
        version: Some(base),
        max: MAX_SIZE,
    };
    let replaced = replace::replace(&old, |f| f.write_all(&text));
    Ok(replaced.map(|file| (place.path, file, patch.sha256)))
}

/// The new text, checked.
fn apply(old: &[u8], patch: &Patch) -> Result<Vec<u8>> {
    let invalid = || error(ERR_INVALID_EDITS, "edits must be in order and in the file");
    let mut text = Vec::with_capacity(old.len());
    let mut done = 0;
    let mut last = None;
    for edit in &patch.edits {
        let (Ok(start), Ok(length)) = (edit.offset.try_into(), edit.length.try_into()) else {
            return Err(invalid());
        };
        let start: usize = start;
        // Of two at the same place, it would be unclear which one goes first.
        if last.is_some_and(|last| start <= last) {
            return Err(invalid());
        }
        let end = start.checked_add(length).ok_or_else(invalid)?;
        text.extend_from_slice(old.get(done..start).ok_or_else(invalid)?);
        old.get(start..end).ok_or_else(invalid)?;
        text.extend_from_slice(edit.text.as_bytes());
        (done, last) = (end, Some(start));
    }
    text.extend_from_slice(&old[done..]);
    if text.len() as u64 > MAX_SIZE {
        return Err(too_large());
    }
    if sha256_hex(&text) != patch.sha256 {
        return Err(mismatch());
    }
    if std::str::from_utf8(&text).is_err() {
        return Err(not_text());
    }
    Ok(text)
}

fn mismatch() -> anyhow::Error {
    error(ERR_HASH_MISMATCH, "the result has another sha256")
}

/// Whatever is there now.
fn overwrite(roots: &[String], raw: &str, sha256: &str, text: &[u8]) -> Result<Outcome> {
    let found = sha256_hex(text);
    if !sha256.is_empty() {
        check_hash(sha256)?;
        if sha256 != found {
            return Err(mismatch());
        }
    }
    if std::str::from_utf8(text).is_err() {
        return Err(not_text());
    }
    let place = Place::to_write(roots, raw)?;
    let _turn = replace::turn();
    let written = match place.open()? {
        None => replace::create(&place.dir, &place.name, MAX_SIZE, |f| f.write_all(text)),
        Some(file) => {
            let old = Old {
                dir: &place.dir,
                name: &place.name,
                seen: fs::fstat(&file).map_err(io::Error::from)?,
                file: &file,
                version: None,
                max: MAX_SIZE,
            };
            replace::replace(&old, |f| f.write_all(text))
        }
    };
    Ok(written.map(|file| (place.path, file, found)))
}

/// Those that MarkPad opens.
const TEXTS: [&str; 21] = [
    "md", "markdown", "mdown", "mkd", "txt", "text", "log", "json", "yaml", "yml", "toml", "csv",
    "tsv", "ini", "conf", "cfg", "env", "xml", "tex", "rst", "org",
];

/// Folders and text files. After the deadline, files are no longer opened to
/// find out what they are.
fn list(
    host_id: String,
    roots: &[String],
    raw: &str,
    hidden: bool,
    deadline: Instant,
) -> Result<Listing> {
    let (root, path) = match raw.is_empty() {
        true => find(roots, "")?.context("no workspace")?,
        false => locate(roots, raw)?,
    };
    let dir = descend(&root, &path)?;
    let mut found = std::collections::BinaryHeap::new();
    let mut truncated = false;
    for (name, kind) in children(&dir, hidden)? {
        // Links cannot be opened here either.
        let is_file = match kind {
            FileType::Directory => false,
            FileType::RegularFile => true,
            _ => continue,
        };
        // The extension of .env is the name itself.
        let extension = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase());
        let is_other = extension.is_some_and(|e| !TEXTS.contains(&e.as_str()));
        if check_path(Path::new(&name)).is_err() || is_file && is_other {
            continue;
        }
        found.push((is_file, name.to_lowercase(), name));
        if found.len() > MAX_LISTED {
            found.pop();
            truncated = true;
        }
    }
    let mut entries = Vec::with_capacity(found.len());
    for (is_file, _, name) in found.into_sorted_vec() {
        // It can be gone by now.
        let Ok(stat) = fs::statat(&dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW) else {
            continue;
        };
        if is_file && !name.contains('.') {
            if Instant::now() >= deadline {
                truncated = true;
                continue;
            }
            if !regular(&dir, Path::new(&name)).is_ok_and(|file| looks_like_text(&file)) {
                continue;
            }
        }
        let modified = DateTime::from_timestamp(stat.st_mtime, stat.st_mtime_nsec as u32);
        let modified = modified.unwrap_or_default();
        entries.push(Entry {
            path: path.join(&name),
            name,
            kind: if is_file { "file" } else { "folder" },
            size: is_file.then_some(stat.st_size as u64),
            modified_at: time(modified),
        });
    }
    Ok(Listing {
        host_id,
        path,
        entries,
        truncated,
    })
}

fn looks_like_text(file: &File) -> bool {
    use io::Read;
    let mut start = Vec::new();
    if file.take(512).read_to_end(&mut start).is_err() || preview::binary(&start, "") {
        return false;
    }
    // The last character may go on.
    std::str::from_utf8(&start).map_or_else(|e| e.error_len().is_none(), |_| true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use serde_json::{Value, json};
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

    /// A workspace. The second path in the folder is outside of it.
    struct Fixture {
        _folder: tempfile::TempDir,
        root: PathBuf,
        outside: PathBuf,
        roots: Vec<String>,
    }

    fn fixture() -> Fixture {
        // Temporary folders are hidden by default.
        let folder = tempfile::Builder::new().prefix("axon").tempdir().unwrap();
        let base = folder.path().canonicalize().unwrap();
        let [root, outside] = ["work", "other"].map(|name| base.join(name));
        for path in [&root, &outside] {
            std::fs::create_dir(path).unwrap();
        }
        let roots = vec![root.to_str().unwrap().to_owned()];
        Fixture {
            _folder: folder,
            root,
            outside,
            roots,
        }
    }

    impl Fixture {
        fn write(&self, name: &str, text: impl AsRef<[u8]>) -> PathBuf {
            let path = self.root.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, text).unwrap();
            path
        }

        fn at(&self, name: &str) -> String {
            format!("{}/{name}", self.root.display())
        }

        fn read(&self, name: &str) -> (StatusCode, Value) {
            done(read(&self.roots, &self.at(name), 0, None, None))
        }

        fn patch(&self, name: &str, base: &str, new: &str, edits: Value) -> (StatusCode, Value) {
            let patch = json!({
                "path": self.at(name),
                "baseSha256": if base.is_empty() { String::new() } else { sha256_hex(base) },
                "edits": edits,
                "sha256": sha256_hex(new),
            });
            let patch = serde_json::from_value(patch).unwrap();
            done(edit(&self.roots, patch).and_then(|o| answer("n".into(), o)))
        }

        /// All of it in one edit.
        fn change(&self, name: &str, old: &str, new: &str) -> (StatusCode, Value) {
            let edits = json!([{"offset": 0, "length": old.len(), "text": new}]);
            self.patch(name, old, new, edits)
        }

        fn overwrite(&self, name: &str, text: &[u8]) -> (StatusCode, Value) {
            let outcome = overwrite(&self.roots, &self.at(name), "", text);
            done(outcome.and_then(|o| answer("n".into(), o)))
        }

        /// Everything, so that no draft stays unnoticed.
        fn names(&self) -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(&self.root)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }
    }

    fn body(response: Response) -> Vec<u8> {
        let body = to_bytes(response.into_body(), usize::MAX);
        futures_util::FutureExt::now_or_never(body)
            .unwrap()
            .unwrap()
            .into()
    }

    /// As the client gets it.
    fn done(result: Result<Response>) -> (StatusCode, Value) {
        let response = result.unwrap_or_else(crate::rest::failure);
        let status = response.status();
        let body = body(response);
        let json = serde_json::from_slice(&body);
        (
            status,
            json.unwrap_or_else(|_| String::from_utf8_lossy(&body).into()),
        )
    }

    fn assert_refused((status, body): (StatusCode, Value), expected: u16, code: &str) {
        assert_eq!(
            (status.as_u16(), &body["error"]["code"]),
            (expected, &json!(code)),
            "{body}"
        );
    }

    #[test]
    fn parts_join_to_the_same_bytes() {
        let f = fixture();
        let text = format!(
            "\u{feff}# 标题\r\n{}\r\nlf\ncr\r{}",
            "长行 ".repeat(3000),
            "没有换行结尾"
        );
        let path = f.write("a.md", &text);
        let path = path.to_str().unwrap();
        let hash = sha256_hex(&text);
        // 1000 bytes end within a character.
        for limit in [1000, 4096, 1 << 30] {
            let mut joined = Vec::new();
            let mut known = None;
            while joined.len() < text.len() {
                let offset = joined.len() as u64;
                let part = read(&f.roots, path, offset, Some(limit), known.as_deref()).unwrap();
                assert_eq!(part.status(), 200);
                assert_eq!(part.headers()[SHA256], hash);
                assert_eq!(part.headers()[SIZE], text.len().to_string());
                assert_eq!(part.headers()[OFFSET], offset.to_string());
                known = Some(hash.clone());
                joined.extend(body(part));
            }
            assert_eq!(joined, text.as_bytes());
        }
        assert_eq!(
            body(read(&f.roots, path, 0, None, None).unwrap()),
            text.as_bytes()
        );
        let end = read(&f.roots, path, text.len() as u64, None, None).unwrap();
        assert!(body(end).is_empty());

        // It changes between two parts.
        f.write("a.md", "new");
        let refused = done(read(&f.roots, path, 1000, Some(1000), Some(&hash)));
        assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex("new"));
        assert_refused(refused, 409, "conflict");
        for (offset, limit, known) in [(4, None, None), (0, Some(0), None), (0, None, Some("x"))] {
            assert_refused(
                done(read(&f.roots, path, offset, limit, known)),
                400,
                "bad_request",
            );
        }
        f.write("empty", "");
        assert_eq!(f.read("empty"), (StatusCode::OK, json!("")));
    }

    #[test]
    fn edits_give_exactly_the_new_text() {
        let f = fixture();
        let old = "\u{feff}一二三\r\nfour\r\nfive";
        let new = "\u{feff}〇一3三\r\nfour\r\nfive\r\n六";
        let path = f.write("a.md", old);
        std::fs::set_permissions(&path, PermissionsExt::from_mode(0o640)).unwrap();
        let edits = json!([
            {"offset": 3, "length": 0, "text": "〇"},
            {"offset": 6, "length": 3, "text": "3"},
            {"offset": old.len(), "length": 0, "text": "\r\n六"},
        ]);
        let (status, written) = f.patch("a.md", old, new, edits.clone());
        assert_eq!(status, 200, "{written}");
        assert_eq!(std::fs::read(&path).unwrap(), new.as_bytes());
        assert_eq!(written["sha256"], sha256_hex(new));
        assert_eq!(written["size"], new.len());
        assert_eq!(written["path"], path.to_str().unwrap());
        assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o640);
        // Once more, as after an answer that got lost.
        let inode = path.metadata().unwrap().ino();
        assert_eq!(f.patch("a.md", old, new, edits), (status, written));
        assert_eq!(path.metadata().unwrap().ino(), inode);

        let refused = f.change("a.md", old, "x");
        assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex(new));
        assert_refused(refused, 409, "conflict");
        // The edits do not lead to the text that the client expects.
        let edits = json!([{"offset": 0, "length": 0, "text": "y"}]);
        assert_refused(f.patch("a.md", new, "x", edits), 422, "hash_mismatch");
        // Half a character is left.
        let half = [&new.as_bytes()[..4], &new.as_bytes()[5..]].concat();
        let patch = Patch {
            path: f.at("a.md"),
            base_sha256: sha256_hex(new),
            edits: serde_json::from_value(json!([{"offset": 4, "length": 1, "text": ""}])).unwrap(),
            sha256: sha256_hex(half),
        };
        let refused = done(edit(&f.roots, patch).and_then(|o| answer("n".into(), o)));
        assert_refused(refused, 415, "not_text");
        for edits in [
            json!([{"offset": 9, "length": 3, "text": ""}, {"offset": 3, "length": 3, "text": ""}]),
            json!([{"offset": 3, "length": 6, "text": ""}, {"offset": 6, "length": 3, "text": ""}]),
            json!([{"offset": 3, "length": 0, "text": "a"}, {"offset": 3, "length": 0, "text": "b"}]),
            json!([{"offset": 3, "length": 1000, "text": ""}]),
            json!([{"offset": 1000, "length": 0, "text": ""}]),
            json!([{"offset": 1, "length": u64::MAX, "text": ""}]),
        ] {
            assert_refused(f.patch("a.md", new, "x", edits), 400, "invalid_edits");
        }
        assert_eq!(std::fs::read(&path).unwrap(), new.as_bytes());
        assert_eq!(f.names(), ["a.md"]);
    }

    #[test]
    fn new_files_do_not_replace_others() {
        let f = fixture();
        assert_eq!(f.change("new.md", "", "一").0, 200);
        assert_eq!(
            std::fs::read_to_string(f.root.join("new.md")).unwrap(),
            "一"
        );
        // With the permissions that any program would give it.
        let other = f.write("other", "");
        let mode = |name: &Path| name.metadata().unwrap().mode();
        assert_eq!(mode(&f.root.join("new.md")), mode(&other));

        let refused = f.change("new.md", "", "two");
        assert_eq!(refused.1["error"]["details"]["sha256"], sha256_hex("一"));
        assert_refused(refused, 409, "conflict");
        let refused = f.change("gone.md", "old", "new");
        assert_eq!(refused.1["error"]["details"]["sha256"], "");
        assert_refused(refused, 409, "conflict");
        assert_refused(f.change("none/a.md", "", "x"), 404, "folder_not_found");
        assert_refused(f.change("other/a.md", "", "x"), 415, "not_a_folder");
        assert_eq!(f.names(), ["new.md", "other"]);
    }

    #[test]
    fn overwriting_does_not_ask_what_was_there() {
        let f = fixture();
        assert_eq!(f.overwrite("a.md", b"one").0, 200);
        let path = f.root.join("a.md");
        std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
        for theirs in [&b"theirs"[..], b"\xff", &vec![b'x'; MAX_SIZE as usize + 1]] {
            std::fs::write(&path, theirs).unwrap();
            assert_eq!(f.overwrite("a.md", "二\r\n".as_bytes()).0, 200);
            assert_eq!(std::fs::read(&path).unwrap(), "二\r\n".as_bytes());
        }
        assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o600);
        assert_refused(f.overwrite("a.md", b"\xff"), 415, "not_text");
        let wrong = overwrite(&f.roots, &f.at("a.md"), &sha256_hex("x"), b"y");
        assert_refused(done(Err(wrong.unwrap_err())), 422, "hash_mismatch");
        assert_eq!(std::fs::read(&path).unwrap(), "二\r\n".as_bytes());
        assert_eq!(f.names(), ["a.md"]);
    }

    #[test]
    fn nothing_but_plain_text_files_in_the_workspace() {
        let f = fixture();
        f.write("real.md", "x");
        f.write("folder/a.md", "x");
        f.write("latin.txt", b"caf\xe9");
        std::fs::write(f.outside.join("a.md"), "x").unwrap();
        symlink("real.md", f.root.join("link.md")).unwrap();
        symlink("gone.md", f.root.join("dangling.md")).unwrap();
        symlink(&f.outside, f.root.join("escape")).unwrap();
        symlink("folder", f.root.join("near")).unwrap();
        let status = std::process::Command::new("mkfifo")
            .arg(f.root.join("pipe"))
            .status();
        assert!(status.unwrap().success());
        let _socket = std::os::unix::net::UnixListener::bind(f.root.join("socket")).unwrap();
        for (name, status, code) in [
            ("link.md", 403, "symbolic_link"),
            ("dangling.md", 403, "symbolic_link"),
            ("escape/a.md", 403, "symbolic_link"),
            ("near/a.md", 403, "symbolic_link"),
            ("folder", 415, "not_a_file"),
            ("", 415, "not_a_file"),
            ("pipe", 415, "not_a_file"),
            ("socket", 415, "not_a_file"),
            ("latin.txt", 415, "not_text"),
            ("../other/a.md", 400, "bad_request"),
            ("folder/../real.md", 400, "bad_request"),
            ("a\n.md", 400, "bad_request"),
        ] {
            assert_refused(f.read(name), status, code);
            if name != "latin.txt" {
                assert_refused(f.change(name, "x", "y"), status, code);
                assert_refused(f.overwrite(name, b"y"), status, code);
            }
        }
        assert_refused(f.read("none.md"), 404, "file_not_found");
        assert_refused(f.read("none/a.md"), 404, "folder_not_found");
        let latin = Patch {
            path: f.at("latin.txt"),
            base_sha256: sha256_hex(b"caf\xe9"),
            edits: Vec::new(),
            sha256: sha256_hex("x"),
        };
        assert_refused(
            done(Err(edit(&f.roots, latin).unwrap_err())),
            415,
            "not_text",
        );
        let outside = f.outside.join("a.md");
        let outside = outside.to_str().unwrap();
        for path in [outside, "/etc/passwd"] {
            let refused = done(read(&f.roots, path, 0, None, None));
            assert_refused(refused, 403, "outside_workspace");
            let refused = overwrite(&f.roots, path, "", b"y").unwrap_err();
            assert_refused(done(Err(refused)), 403, "outside_workspace");
        }
        for path in ["", "real.md", "~x/a.md"] {
            assert_refused(
                done(read(&f.roots, path, 0, None, None)),
                400,
                "bad_request",
            );
        }
        assert_eq!(std::fs::read(outside).unwrap(), b"x");
        assert_eq!(std::fs::read(f.root.join("real.md")).unwrap(), b"x");
        assert!(f.root.join("link.md").is_symlink());
    }

    #[test]
    fn hidden_files_are_read_but_not_written() {
        let f = fixture();
        for name in [".env", ".config/a.md", "a/.b/c.md"] {
            f.write(name, "x");
            assert_eq!(f.read(name), (StatusCode::OK, json!("x")));
            assert_refused(f.change(name, "x", "y"), 403, "hidden_path");
            assert_refused(f.overwrite(name, b"y"), 403, "hidden_path");
            assert_eq!(std::fs::read(f.root.join(name)).unwrap(), b"x");
        }
        assert_refused(f.overwrite(".new", b"y"), 403, "hidden_path");
        assert_refused(f.overwrite("\u{200c}.ssh/a", b"y"), 403, "hidden_path");
        assert_eq!(f.names(), [".config", ".env", "a"]);
    }

    #[test]
    fn what_cannot_be_kept_is_not_replaced() {
        let f = fixture();
        let path = f.write("a.md", "x");
        std::fs::hard_link(&path, f.root.join("b.md")).unwrap();
        assert_refused(f.change("a.md", "x", "y"), 403, "file_not_writable");
        assert_refused(f.overwrite("a.md", b"y"), 403, "file_not_writable");
        std::fs::remove_file(f.root.join("b.md")).unwrap();
        // Root may do everything.
        // SAFETY: it only returns a number.
        if unsafe { libc::geteuid() } != 0 {
            let mode = |path: &Path, mode| {
                std::fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
            };
            mode(&path, 0o444);
            assert_refused(f.change("a.md", "x", "y"), 403, "file_not_writable");
            assert_refused(f.overwrite("a.md", b"y"), 403, "file_not_writable");
            mode(&path, 0o000);
            assert_refused(f.read("a.md"), 403, "file_not_readable");
            mode(&path, 0o644);
            mode(&f.root, 0o555);
            let refused = [f.change("a.md", "x", "y"), f.change("new.md", "", "y")];
            mode(&f.root, 0o755);
            for refused in refused {
                assert_refused(refused, 403, "file_not_writable");
            }
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"x");
        assert_eq!(f.names(), ["a.md"]);
    }

    #[test]
    fn size_is_limited() {
        let f = fixture();
        let whole = "a".repeat(MAX_SIZE as usize);
        f.write("a.txt", &whole);
        assert_eq!(f.read("a.txt").0, 200);
        let edits = json!([{"offset": 0, "length": 0, "text": "b"}]);
        let refused = f.patch("a.txt", &whole, &format!("b{whole}"), edits);
        assert_refused(refused, 413, "payload_too_large");
        f.write("a.txt", format!("{whole}b"));
        assert_refused(f.read("a.txt"), 413, "payload_too_large");
        assert_refused(f.change("a.txt", "x", "y"), 413, "payload_too_large");
    }

    #[test]
    fn of_many_writers_one_wins_each_round() {
        let f = fixture();
        let path = f.write("a.md", "0");
        for round in 0..20 {
            let known = std::fs::read_to_string(&path).unwrap();
            let results: Vec<_> = std::thread::scope(|scope| {
                let writers: Vec<_> = (0..8)
                    .map(|n| {
                        let (f, known) = (&f, &known);
                        scope.spawn(move || {
                            let text = format!("{round}/{n} ").repeat(2000);
                            (f.change("a.md", known, &text).0, text)
                        })
                    })
                    .collect();
                writers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            let won: Vec<_> = results.iter().filter(|(code, _)| *code == 200).collect();
            assert_eq!(won.len(), 1);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), won[0].1);
        }
        assert_eq!(f.names(), ["a.md"]);
    }

    #[test]
    fn lists_folders_first_and_only_text() {
        let f = fixture();
        for name in [
            "b.MD", "A.txt", "Makefile", "x.png", "x.rs", ".env", "z/a.md", ".git/a",
        ] {
            f.write(name, "x");
        }
        f.write("program", b"\x7fELF\0\0");
        f.write("latin", b"caf\xe9 au lait");
        f.write("long", "中".repeat(1000));
        symlink("A.txt", f.root.join("link.txt")).unwrap();
        let far = Instant::now() + Duration::from_secs(60);
        let names = |hidden, deadline| {
            let list = list("n".into(), &f.roots, &f.at(""), hidden, deadline).unwrap();
            let names: Vec<_> = list.entries.into_iter().map(|e| e.name).collect();
            (names, list.truncated)
        };
        let plain = ["z", "A.txt", "b.MD", "long", "Makefile"].map(String::from);
        assert_eq!(names(false, far), (plain.to_vec(), false));
        let hidden = [".git", "z", ".env", "A.txt", "b.MD", "long", "Makefile"].map(String::from);
        assert_eq!(names(true, far), (hidden.to_vec(), false));
        // There was no time to look into those without an extension.
        let late = ["z", "A.txt", "b.MD"].map(String::from);
        assert_eq!(names(false, Instant::now()), (late.to_vec(), true));

        let list_of = |path: &str| {
            done(list("n".into(), &f.roots, path, false, far).map(|l| Json(l).into_response()))
        };
        let (_, top) = list_of("");
        assert_eq!(top["path"], f.root.to_str().unwrap());
        assert_eq!(top["entries"][0]["type"], "folder");
        assert_eq!(top["entries"][0].get("size"), None);
        assert_eq!(top["entries"][1]["type"], "file");
        assert_eq!(top["entries"][1]["size"], 1);
        assert_eq!(top["entries"][1]["path"], f.at("A.txt"));
        // As the answer to a write has it.
        let modified = f.root.join("A.txt").metadata().unwrap().modified().unwrap();
        assert_eq!(top["entries"][1]["modifiedAt"], time(modified));
        assert_refused(list_of(&f.at("none")), 404, "folder_not_found");
        assert_refused(list_of(&f.at("A.txt")), 415, "not_a_folder");
        assert_refused(
            list_of(f.outside.to_str().unwrap()),
            403,
            "outside_workspace",
        );

        for n in 0..=MAX_LISTED {
            f.write(&format!("z/{n:04}.txt"), "");
        }
        let many = list("n".into(), &f.roots, &f.at("z"), false, far).unwrap();
        assert!(many.truncated);
        assert_eq!(many.entries.len(), MAX_LISTED);
        assert_eq!(many.entries[0].name, "0000.txt");
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_turn_ends() {
        let line = Box::leak(Box::new(Semaphore::new(1)));
        let first = turn(line).await.unwrap();
        assert_refused(done(Err(turn(line).await.unwrap_err())), 503, "busy");
        drop(first);
        assert!(turn(line).await.is_ok());
    }
}
