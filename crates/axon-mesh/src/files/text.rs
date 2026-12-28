//! Text files in the workspaces, for an editor on another machine. They are
//! told apart by content, not by name. The bytes stay as they are, and nothing
//! of them gets into a log or an error.
//!
//! No link is followed below a workspace, and hidden files are not written:
//! without configured workspaces, that is the home directory with its shell files.
mod forward;
mod scope;
mod transfer;

use std::{
    ffi::OsString,
    fs::File,
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::Result;
use axon_proto::{
    auth::sha256_hex,
    v1::{
        ERR_BUSY, ERR_DISK_FULL, ERR_FILE_NOT_FOUND, ERR_FILE_NOT_READABLE, ERR_FILE_NOT_WRITABLE,
        ERR_FOLDER_NOT_FOUND, ERR_HASH_MISMATCH, ERR_HIDDEN_PATH, ERR_INVALID_EDITS,
        ERR_NOT_A_FILE, ERR_NOT_A_FOLDER, ERR_NOT_TEXT, ERR_OUTSIDE_WORKSPACE,
        ERR_PAYLOAD_TOO_LARGE, ERR_SYMBOLIC_LINK, ERR_WRITE_UNCERTAIN,
    },
};
use axum::{
    Json,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderName, Method, header},
    response::{IntoResponse, Response},
};
use chrono::DateTime;
use rustix::{
    fs::{self, AtFlags, FileType},
    io::Errno,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use super::{
    KEPT, bad, check_path, children, conflict, conflict_with, open_root, preview, regular,
    replace::{self, Old, Refusal},
    time, walk,
};
use crate::{
    Mesh,
    auth::BodyHash,
    rest::{error, unauthorized},
};
pub(crate) use forward::forward;
pub(crate) use scope::CONFIG;
use scope::{Guard, Scope};
use transfer::{apart, receive, room, turn};

/// As much as MarkPad opens.
const MAX_SIZE: u64 = 20 << 20;
/// The largest file with two bytes for each one of it, as for a line break.
const MAX_PATCH: usize = 41 << 20;
const MAX_LISTED: usize = 1000;
/// Terminals go first. Each of them reads and hashes up to `MAX_SIZE`.
static READERS: Semaphore = Semaphore::const_new(2);
/// So that writes to one file are in a row, whoever sends them.
static WRITER: Semaphore = Semaphore::const_new(1);

const SHA256: HeaderName = HeaderName::from_static("x-axon-sha256");
const SIZE: HeaderName = HeaderName::from_static("x-axon-size");
const OFFSET: HeaderName = HeaderName::from_static("x-axon-offset");
/// What a node that forwards the answer has to keep.
const HEADERS: [HeaderName; 3] = [SHA256, SIZE, OFFSET];

/// The path may still have the prefix of the API.
pub(crate) fn is_route(path: &str) -> bool {
    path.contains("/machines/") && (path.ends_with("/files") || path.ends_with("/files/list"))
}

/// Of the body. None for a request that has none.
fn limit_of(method: &Method) -> Option<usize> {
    match *method {
        Method::PUT => Some(MAX_SIZE as usize),
        Method::PATCH => Some(MAX_PATCH),
        _ => None,
    }
}

/// A plus is a plus here. Only forms use it for a space, and `a+b.md` must not
/// become `a b.md`.
fn pairs(query: &str) -> impl Iterator<Item = (String, String)> {
    let query = query.replace('+', "%2B");
    let pairs: Vec<_> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    pairs.into_iter()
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

pub(super) async fn handle(m: &Mesh, action: &str, req: Request) -> Result<Response> {
    let host = m.config.node_id.clone();
    // An empty one is as good as none.
    let params: super::Params = pairs(req.uri().query().unwrap_or_default())
        .filter(|(_, value)| !value.is_empty())
        .collect();
    let (parts, body) = req.into_parts();
    let path = params.get("path").cloned().unwrap_or_default();
    let is_list = action == "list";
    if path.is_empty() && !is_list && parts.method != Method::PATCH {
        return Err(bad("the path is missing"));
    }
    let scope = Scope::new(&m.config)?;
    if let Some(limit) = limit_of(&parts.method) {
        if replace::is_stopping() {
            return Err(stopping());
        }
        let is_patch = parts.method == Method::PATCH;
        // Of a patch, also its texts, and then the old file.
        let share = |n: usize| {
            if is_patch {
                2 * n + MAX_SIZE as usize
            } else {
                n
            }
        };
        let (body, memory) = receive(&parts.headers, body, limit, share).await?;
        let permit = turn(&WRITER, 1).await?;
        // Once it has begun, a client that goes away does not stop it, and the
        // next one still has to wait.
        return apart(move || {
            let _permits = (permit, memory);
            let hash = sha256_hex(&body);
            let claimed = parts.extensions.get::<BodyHash>();
            if claimed.is_some_and(|claimed| claimed.0 != hash) {
                return Ok(unauthorized());
            }
            let written = if is_patch {
                // The text of the error could have a part of the request.
                let patch = serde_json::from_slice(&body).map_err(|_| bad("invalid patch"))?;
                drop(body);
                edit(&scope, patch)
            } else {
                let wanted = params.get("sha256").map(String::as_str);
                overwrite(&scope, &path, wanted, &hash, &body)
            };
            answer(host, written?)
        })
        .await?;
    }
    let memory = room(if is_list { 0 } else { MAX_SIZE as usize }).await?;
    let permit = turn(&READERS, 1).await?;
    let found = apart(move || {
        let _permit = permit;
        let param = |key: &str| params.get(key).map(String::as_str);
        if is_list {
            let hidden = param("showHidden");
            let hidden = hidden.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            let limits = Limits::from(Instant::now());
            return Ok(Json(list(host, &scope, &path, hidden, limits)?).into_response());
        }
        let number = |key: &str| {
            let number = param(key).map(str::parse::<u64>).transpose();
            number.map_err(|_| bad(&format!("invalid {key}")))
        };
        let (offset, limit) = (number("offset")?.unwrap_or(0), number("limit")?);
        read(&scope, &path, offset, limit, param("sha256"))
    })
    .await??;
    let (mut parts, body) = found.into_parts();
    // It is in one piece already.
    let body = to_bytes(body, usize::MAX).await?;
    parts
        .headers
        .insert(header::CONTENT_LENGTH, body.len().into());
    Ok(Response::from_parts(parts, transfer::send(body, memory)))
}

fn stopping() -> anyhow::Error {
    error(ERR_BUSY, "Axon is stopping, try again")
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
    /// As the client has it, only for the answer.
    path: PathBuf,
    dir: File,
    /// The path of `dir`, for the next start.
    folder: PathBuf,
    name: OsString,
    guard: Guard,
}

/// What a client means by a path.
struct Target {
    /// As the configuration has it.
    root: PathBuf,
    /// Below the root.
    inner: PathBuf,
    /// As the client has it, only for the answer.
    path: PathBuf,
}

impl Target {
    fn of(scope: &Scope, raw: &str) -> Result<Self> {
        if !raw.starts_with('/') && raw != "~" && !raw.starts_with("~/") {
            return Err(bad("the path must be absolute"));
        }
        let path: PathBuf = Path::new(&crate::expand(raw)?).components().collect();
        check_path(&path)?;
        // Processes can report the real path of a workspace that is a link.
        let below = |root: &PathBuf| {
            let real = || below(&root.canonicalize().ok()?, &path);
            Some((root.clone(), below(root, &path).or_else(real)?))
        };
        // The innermost root.
        let found = scope.roots.iter().filter_map(below);
        let found = found.min_by_key(|(_, inner)| inner.components().count());
        let (root, inner) =
            found.ok_or_else(|| error(ERR_OUTSIDE_WORKSPACE, "outside of the workspaces"))?;
        Ok(Self { root, inner, path })
    }
}

/// The rest of the path, if it begins with the root. That can be in other
/// letters: macOS takes `/users` for `/Users`, and `é` for `e` with an accent.
/// Each name must be the same one, so a link that leads there is none.
fn below(root: &Path, path: &Path) -> Option<PathBuf> {
    let id = |path: &Path| {
        let meta = path.symlink_metadata().ok()?;
        Some((meta.dev(), meta.ino()))
    };
    let (mut ours, mut theirs) = (PathBuf::new(), PathBuf::new());
    let mut names = path.components();
    for name in root.components() {
        ours.push(name);
        theirs.push(names.next()?);
        if ours != theirs && id(&ours)? != id(&theirs)? {
            return None;
        }
    }
    Some(names.as_path().to_owned())
}

fn not_readable(what: &str) -> anyhow::Error {
    error(
        ERR_FILE_NOT_READABLE,
        format!("no permission to look into the {what}"),
    )
}

fn no_folder() -> anyhow::Error {
    error(ERR_FOLDER_NOT_FOUND, "folder not found")
}

/// Goes down one by one, to tell what is in the way.
fn descend(scope: &Scope, root: &Path, inner: &Path, is_write: bool) -> Result<(File, Guard)> {
    let mut dir = open_root(root).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => no_folder(),
        io::ErrorKind::PermissionDenied => not_readable("workspace"),
        _ => e.into(),
    })?;
    let guard = scope.guard(root, is_write)?;
    guard.check(&dir)?;
    for name in inner.components() {
        guard.check_name(&dir, name.as_os_str())?;
        let name = Path::new(&name);
        dir = match walk(dir.try_clone()?, name, false) {
            Ok(next) => next,
            Err(e) => {
                let is_denied = e.kind() == io::ErrorKind::PermissionDenied;
                return Err(match kind(&dir, name) {
                    Some(FileType::Symlink) => symbolic_link(),
                    Some(FileType::Directory) | None if is_denied => not_readable("folder"),
                    Some(FileType::Directory) => e.into(),
                    Some(_) => error(ERR_NOT_A_FOLDER, "a part of the path is not a folder"),
                    None => no_folder(),
                });
            }
        };
        guard.check(&dir)?;
    }
    Ok((dir, guard))
}

fn kind(dir: &File, name: &Path) -> Option<FileType> {
    let stat = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).ok()?;
    Some(FileType::from_raw_mode(stat.st_mode))
}

fn symbolic_link() -> anyhow::Error {
    error(ERR_SYMBOLIC_LINK, "the path has a symbolic link")
}

impl Place {
    fn new(scope: &Scope, raw: &str, is_write: bool) -> Result<Self> {
        let Target { root, inner, path } = Target::of(scope, raw)?;
        let is_hidden = |part: Component| {
            // HFS+ ignores these characters in names.
            let ignored = |c: char| {
                matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
                    | '\u{206a}'..='\u{206f}' | '\u{feff}')
            };
            let part = part.as_os_str().to_string_lossy();
            part.trim_start_matches(ignored).starts_with('.')
        };
        // The workspace itself is what the user has chosen, hidden or not.
        if is_write && inner.components().any(is_hidden) {
            return Err(error(ERR_HIDDEN_PATH, "hidden files are not written"));
        }
        let (Some(parent), Some(name)) = (inner.parent(), inner.file_name()) else {
            return Err(error(ERR_NOT_A_FILE, "this is not a file"));
        };
        let (dir, guard) = descend(scope, &root, parent, is_write)?;
        guard.check_name(&dir, name)?;
        Ok(Self {
            dir,
            folder: root.join(parent),
            guard,
            name: name.to_owned(),
            path,
        })
    }

    /// None if there is nothing.
    fn open(&self) -> Result<Option<File>> {
        let name = Path::new(&self.name);
        // First, as to open a pipe or a device can have an effect.
        match kind(&self.dir, name) {
            Some(FileType::RegularFile) | None => (),
            Some(FileType::Symlink) => return Err(symbolic_link()),
            Some(_) => return Err(error(ERR_NOT_A_FILE, "this is not a file")),
        }
        match regular(&self.dir, name) {
            Ok(file) => {
                self.guard.check(&file)?;
                Ok(Some(file))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Err(not_readable("file")),
            Err(e) => Err(e.into()),
        }
    }

    fn old<'a>(&'a self, file: &'a File, version: Option<&'a str>) -> io::Result<Old<'a>> {
        Ok(Old {
            dir: &self.dir,
            folder: &self.folder,
            name: &self.name,
            seen: fs::fstat(file)?,
            file,
            version,
            max: MAX_SIZE,
        })
    }

    fn create(&self, hash: &str, text: &[u8]) -> std::result::Result<File, Refusal> {
        let target = (&self.dir, self.folder.as_path(), self.name.as_os_str());
        replace::create(target, hash, MAX_SIZE, |f| f.write_all(text))
    }
}

/// The answer has the text in one piece.
fn read(
    scope: &Scope,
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
    let file = Place::new(scope, raw, false)?.open()?.ok_or_else(missing)?;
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
        true => bytes,
        false => bytes[offset as usize..end as usize].to_vec(),
    };
    let headers = [
        (header::CONTENT_TYPE, "text/plain; charset=utf-8".to_owned()),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_owned()),
        (header::CACHE_CONTROL, "no-store".to_owned()),
        (SHA256, sha256),
        (SIZE, size.to_string()),
        (OFFSET, offset.to_string()),
    ];
    Ok((headers, Body::from(part)).into_response())
}

/// The file as it is now, or what is in the way. The path is that of the file.
struct Outcome {
    path: PathBuf,
    sha256: String,
    file: std::result::Result<File, Refusal>,
}

fn answer(host_id: String, outcome: Outcome) -> Result<Response> {
    let Outcome { path, sha256, file } = outcome;
    let file = match file {
        Ok(file) => file,
        Err(Refusal::Changed(sha256)) => {
            return Ok(conflict("the file has changed", "sha256", &sha256));
        }
        Err(Refusal::Kept { version, name }) => {
            let kept = path.with_file_name(name);
            let details = [
                ("sha256", version.as_str()),
                ("kept", &kept.to_string_lossy()),
            ];
            return Ok(conflict_with(KEPT, &details));
        }
        Err(Refusal::NotWritable(why)) => {
            let message = format!("the file {why}");
            return Err(error(ERR_FILE_NOT_WRITABLE, message));
        }
        Err(Refusal::DiskFull) => return Err(error(ERR_DISK_FULL, "the disk is full")),
        Err(Refusal::Stopping) => return Err(stopping()),
        Err(Refusal::Failed(e)) => return Err(e.into()),
    };
    // The text is there by now.
    let meta = file
        .metadata()
        .and_then(|meta| Ok((meta.len(), meta.modified()?)));
    let (size, modified) =
        meta.map_err(|_| error(ERR_WRITE_UNCERTAIN, "cannot look at the file"))?;
    Ok(Json(Written {
        host_id,
        path,
        size,
        modified_at: time(modified),
        sha256,
    })
    .into_response())
}

fn edit(scope: &Scope, patch: Patch) -> Result<Outcome> {
    let base = patch.base_sha256.as_str();
    if !base.is_empty() {
        check_hash(base)?;
    }
    check_hash(&patch.sha256)?;
    let place = Place::new(scope, &patch.path, true)?;
    let file = edit_at(&place, &patch, base)?;
    Ok(Outcome {
        path: place.path,
        sha256: patch.sha256,
        file,
    })
}

fn edit_at(place: &Place, patch: &Patch, base: &str) -> Result<std::result::Result<File, Refusal>> {
    let _turn = match replace::turn() {
        Ok(turn) => turn,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let Some(file) = place.open()? else {
        if !base.is_empty() {
            return Ok(Err(Refusal::Changed(String::new())));
        }
        let text = apply(&[], patch)?;
        return Ok(place.create(&patch.sha256, &text));
    };
    // The file that is opened now is the one that is compared and replaced.
    let old = place.old(&file, Some(base))?;
    let bytes = replace::content(&file, MAX_SIZE)?.ok_or_else(too_large)?;
    let found = sha256_hex(&bytes);
    let is_done = found == patch.sha256;
    if found != base && !is_done {
        return Ok(Err(Refusal::Changed(found)));
    }
    if std::str::from_utf8(&bytes).is_err() {
        return Err(not_text());
    }
    // The client may not have got the answer to its first attempt. A request
    // that was wrong then is still wrong.
    if is_done {
        match found == base {
            // These edits change nothing, if they are right.
            true => drop(apply(&bytes, patch)?),
            false => {
                check_order(&patch.edits, size_before(&patch.edits, bytes.len())?)?;
            }
        }
        return Ok(old.can_be_replaced().and_then(|()| Ok(file.try_clone()?)));
    }
    let text = apply(&bytes, patch)?;
    drop(bytes);
    Ok(replace::replace(&old, &patch.sha256, |f| {
        f.write_all(&text)
    }))
}

fn invalid_edits() -> anyhow::Error {
    error(ERR_INVALID_EDITS, "edits must be in order and in the file")
}

/// Of a file that has this size after the edits.
fn size_before(edits: &[Edit], after: usize) -> Result<usize> {
    let sum = |of: fn(&Edit) -> u64| {
        edits
            .iter()
            .try_fold(0u64, |sum, edit| sum.checked_add(of(edit)))
    };
    let texts = sum(|edit| edit.text.len() as u64);
    let size = sum(|edit| edit.length)
        .zip(texts)
        .and_then(|(gone, new)| (after as u64).checked_add(gone)?.checked_sub(new));
    size.and_then(|size| size.try_into().ok())
        .ok_or_else(invalid_edits)
}

/// And the size of the file after them.
fn check_order(edits: &[Edit], size: usize) -> Result<u64> {
    let size = size as u64;
    let (mut done, mut after) = (0, size);
    let mut last = None;
    for edit in edits {
        let end = edit
            .offset
            .checked_add(edit.length)
            .ok_or_else(invalid_edits)?;
        // Of two at the same place, it would be unclear which one goes first.
        if last.is_some_and(|last| edit.offset <= last) || edit.offset < done || end > size {
            return Err(invalid_edits());
        }
        after = after - edit.length + edit.text.len() as u64;
        (done, last) = (end, Some(edit.offset));
    }
    Ok(after)
}

/// The new text, checked.
fn apply(old: &[u8], patch: &Patch) -> Result<Vec<u8>> {
    let after = check_order(&patch.edits, old.len())?;
    // Before it takes any memory.
    if after > MAX_SIZE {
        return Err(too_large());
    }
    let mut text = Vec::with_capacity(after as usize);
    let mut done = 0;
    for edit in &patch.edits {
        text.extend_from_slice(&old[done..edit.offset as usize]);
        text.extend_from_slice(edit.text.as_bytes());
        done = (edit.offset + edit.length) as usize;
    }
    text.extend_from_slice(&old[done..]);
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

/// Whatever is there now. The hash is that of the text.
fn overwrite(
    scope: &Scope,
    raw: &str,
    wanted: Option<&str>,
    hash: &str,
    text: &[u8],
) -> Result<Outcome> {
    if let Some(wanted) = wanted {
        check_hash(wanted)?;
        if wanted != hash {
            return Err(mismatch());
        }
    }
    if std::str::from_utf8(text).is_err() {
        return Err(not_text());
    }
    let place = Place::new(scope, raw, true)?;
    let file = match replace::turn() {
        Err(refusal) => Err(refusal),
        Ok(_turn) => match place.open()? {
            None => place.create(hash, text),
            Some(file) => replace::replace(&place.old(&file, None)?, hash, |f| f.write_all(text)),
        },
    };
    Ok(Outcome {
        path: place.path,
        sha256: hash.to_owned(),
        file,
    })
}

/// Those that MarkPad opens.
const TEXTS: [&str; 21] = [
    "md", "markdown", "mdown", "mkd", "txt", "text", "log", "json", "yaml", "yml", "toml", "csv",
    "tsv", "ini", "conf", "cfg", "env", "xml", "tex", "rst", "org",
];

/// A folder can have any number of files, and others wait for their turn.
struct Limits {
    /// Then files are no longer opened to find out what they are.
    look: Instant,
    /// Then there is no further one.
    end: Instant,
}

impl Limits {
    fn from(start: Instant) -> Self {
        Self {
            look: start + Duration::from_secs(1),
            end: start + Duration::from_secs(5),
        }
    }
}

/// Folders and text files.
fn list(
    host_id: String,
    scope: &Scope,
    raw: &str,
    hidden: bool,
    limits: Limits,
) -> Result<Listing> {
    let first = scope.roots.first().filter(|_| raw.is_empty());
    let Target { root, inner, path } = match first {
        Some(root) => Target {
            root: root.clone(),
            inner: PathBuf::new(),
            path: root.clone(),
        },
        None => Target::of(scope, raw)?,
    };
    let (dir, _) = descend(scope, &root, &inner, false)?;
    let mut found = std::collections::BinaryHeap::new();
    let mut truncated = false;
    let names = children(&dir, hidden).map_err(|e| match e.kind() {
        // It can be opened, but not searched.
        io::ErrorKind::PermissionDenied => not_readable("folder"),
        _ => e.into(),
    })?;
    for (name, kind) in names {
        if Instant::now() >= limits.end {
            truncated = true;
            break;
        }
        // Links cannot be opened here either.
        let is_file = match kind {
            FileType::Directory => false,
            FileType::RegularFile => true,
            _ => continue,
        };
        // The dot in front does not begin an extension.
        let extension = name.trim_start_matches('.').rsplit_once('.');
        let extension = extension.map_or("", |(_, e)| e).to_ascii_lowercase();
        let is_known = TEXTS.contains(&extension.as_str());
        if check_path(Path::new(&name)).is_err() || is_file && !is_known && !extension.is_empty() {
            continue;
        }
        let entry = (is_file, name.to_lowercase(), name);
        let is_full = found.len() == MAX_LISTED;
        if is_full && found.peek().is_some_and(|last| entry > *last) {
            truncated = true;
            continue;
        }
        if is_file && extension.is_empty() {
            if Instant::now() >= limits.look {
                truncated = true;
                continue;
            }
            // Before it takes the place of a text.
            if !regular(&dir, Path::new(&entry.2)).is_ok_and(|file| looks_like_text(&file)) {
                continue;
            }
        }
        if is_full {
            found.pop();
            truncated = true;
        }
        found.push(entry);
    }
    let mut entries = Vec::with_capacity(found.len());
    for (is_file, _, name) in found.into_sorted_vec() {
        let stat = match fs::statat(&dir, name.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            // Without the right to search it, the names say nothing.
            Err(Errno::ACCESS) => return Err(not_readable("folder")),
            // It is gone by now.
            Err(_) => continue,
        };
        let expected = match is_file {
            true => FileType::RegularFile,
            false => FileType::Directory,
        };
        if FileType::from_raw_mode(stat.st_mode) != expected {
            continue;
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
mod tests;
