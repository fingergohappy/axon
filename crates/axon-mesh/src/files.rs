//! Owner-local filesystem operations. Walk by descriptor, including for
//! creation: checking a canonical name and then reopening it is racy.
mod diff;
mod document;
mod media;
mod preview;
mod replace;
mod text;

use std::{
    collections::HashMap,
    fs::File,
    io,
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result};
use axon_dispatch::SessionRecord;
use axon_proto::v1::{
    ERR_BAD_REQUEST, ERR_CONFLICT, ERR_PAYLOAD_TOO_LARGE, ERR_SESSION_NOT_FOUND, ErrorBody,
    ErrorResponse,
};
use axum::{
    Json,
    body::to_bytes,
    extract::Request,
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, SecondsFormat, Utc};
use rustix::{
    fs::{self, AtFlags, Dir, FileType, Mode, OFlags},
    io::Errno,
};
use serde::Deserialize;
use serde_json::json;

use crate::{Mesh, rest::error};
pub(crate) use document::is_document;
pub(crate) use media::{
    FormParts, MAX_UPLOAD, clean, injected_text, label, multipart, old_injected_text, pane_upload,
    save,
};
pub(crate) use replace::{start as start_writing, stop as stop_writing, wait as wait_for_write};
pub(crate) use text::{CONFIG, forward, is_route as is_text_route};

type Params = HashMap<String, String>;

const KEPT: &str = "the file has changed, and what was written meanwhile is kept next to it";

/// What tools put there is not what the user looks for.
const SKIPPED_DIRS: [&str; 14] = [
    ".git",
    "node_modules",
    "DerivedData",
    ".build",
    "vendor",
    "target",
    "dist",
    ".next",
    "build",
    "Pods",
    ".cache",
    "__pycache__",
    ".venv",
    "venv",
];

pub(crate) async fn handle(
    m: &Mesh,
    record: Option<SessionRecord>,
    action: &str,
    media_id: Option<String>,
    req: Request,
) -> Result<Response> {
    if matches!(action, "files" | "list") {
        return text::handle(m, action, req).await;
    }
    let params: Params =
        url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    match action {
        "dirs" => return dirs(m, req, params).await,
        "doc" | "docs" | "picture" | "nvim" => {
            return document::handle(m, action, req, params).await;
        }
        "media" => {
            return media::serve(m, media_id.context("missing media id")?, req, params).await;
        }
        _ => {}
    }
    let record = record.ok_or_else(|| error(ERR_SESSION_NOT_FOUND, "session not found"))?;
    if action == "attachments" {
        return media::upload(m, record, req).await;
    }
    let session = record.session;
    if session.cwd.trim().is_empty() {
        return Err(bad("missing session cwd"));
    }
    let mesh = m.clone();
    let directory =
        tokio::task::spawn_blocking(move || open_workspace(&mesh, &session.cwd)).await??;
    match action {
        "file" => {
            tokio::task::spawn_blocking(move || preview::read(directory, session.id, params))
                .await?
        }
        "diff" => diff::compute(directory.1, session.id).await,
        _ => Err(bad("unknown action")),
    }
}

fn bad(msg: &str) -> anyhow::Error {
    error(ERR_BAD_REQUEST, msg)
}

/// With the version that is there now, for the client to decide.
fn conflict(message: &str, key: &str, version: &str) -> Response {
    conflict_with(message, &[(key, version)])
}

fn conflict_with(message: &str, details: &[(&str, &str)]) -> Response {
    let details = details.iter().map(|(k, v)| ((*k).into(), (*v).into()));
    let error = ErrorBody {
        code: ERR_CONFLICT.into(),
        message: message.into(),
        details: details.collect(),
    };
    (StatusCode::CONFLICT, Json(ErrorResponse { error })).into_response()
}

fn time(time: impl Into<DateTime<Utc>>) -> String {
    time.into().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn check_path(path: &Path) -> Result<()> {
    if path.components().any(|c| c == Component::ParentDir)
        || path
            .to_str()
            .is_none_or(|s| s.contains('\\') || s.chars().any(char::is_control))
    {
        return Err(bad("invalid path"));
    }
    Ok(())
}

// With configured roots, the first one is the initial directory for the
// browser. Never list the parent of an authorized root.
fn resolve(m: &Mesh, raw: &str) -> Result<(PathBuf, PathBuf)> {
    find(&m.config.allowed_workspaces, raw.trim())?.ok_or_else(|| bad("outside workspace"))
}

/// The root and the path, or none if it is outside of every root.
fn find(workspaces: &[String], raw: &str) -> Result<Option<(PathBuf, PathBuf)>> {
    let mut roots: Vec<_> = workspaces.iter().map(PathBuf::from).collect();
    if roots.is_empty() {
        roots.push(
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
                .context("missing HOME")?,
        );
    }
    let path: PathBuf = roots[0]
        .join(if raw == "~" {
            ""
        } else {
            raw.strip_prefix("~/").unwrap_or(raw)
        })
        .components()
        .collect();
    check_path(&path)?;
    let root = roots
        .iter()
        .filter(|r| path.starts_with(r))
        .max_by_key(|r| r.components().count())
        .cloned()
        // Process discovery can report the physical cwd even when the
        // configured workspace uses a symlink. Resolve trusted roots only.
        .or_else(|| {
            roots
                .iter()
                .filter_map(|r| r.canonicalize().ok())
                .filter(|r| path.starts_with(r))
                .max_by_key(|r| r.components().count())
        });
    Ok(root.map(|root| (root, path)))
}

pub(crate) fn workspace(m: &Mesh, cwd: &str) -> Result<String> {
    let (path, _) = open_workspace(m, cwd)?;
    Ok(path.to_string_lossy().into())
}

fn open_workspace(m: &Mesh, cwd: &str) -> Result<(PathBuf, File)> {
    let (root, path) = resolve(m, cwd)?;
    let relative = path.strip_prefix(&root)?;
    let dir = open_root(&root)
        .and_then(|dir| walk(dir, relative, false))
        .map_err(|_| bad("invalid workspace"))?;
    Ok((path, dir))
}

// Only call with a trusted configuration root. All children, including
// the session cwd and media directory, must go through walk or regular.
fn open_root(path: &Path) -> io::Result<File> {
    let flags = OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::RDONLY;
    Ok(fs::open(path, flags, Mode::empty())?.into())
}

fn walk(mut dir: File, rel: &Path, create: bool) -> io::Result<File> {
    let flags = OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::DIRECTORY | OFlags::RDONLY;
    for component in rel.components() {
        let Component::Normal(name) = component else {
            if component == Component::CurDir {
                continue;
            }
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let next = match fs::openat(&dir, name, flags, Mode::empty()) {
            Err(Errno::NOENT) if create => {
                match fs::mkdirat(&dir, name, Mode::RWXU) {
                    Ok(()) | Err(Errno::EXIST) => (),
                    Err(e) => return Err(e.into()),
                }
                fs::openat(&dir, name, flags, Mode::empty())?
            }
            other => other?,
        };
        dir = next.into();
    }
    Ok(dir)
}

fn regular(dir: &File, path: &Path) -> io::Result<File> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let dir = walk(dir.try_clone()?, parent, false)?;
    let flags =
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let f = File::from(fs::openat(dir, name, flags, Mode::empty())?);
    if !f.metadata()?.is_file() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(f)
}

fn children(dir: &File, hidden: bool) -> io::Result<impl Iterator<Item = (String, FileType)> + '_> {
    Ok(Dir::read_from(dir)?.flatten().filter_map(move |entry| {
        let name = entry.file_name().to_str().ok()?;
        if matches!(name, "." | "..") || (!hidden && name.starts_with('.')) {
            return None;
        }
        let ty = match entry.file_type() {
            FileType::Unknown => FileType::from_raw_mode(
                fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)
                    .ok()?
                    .st_mode,
            ),
            ty => ty,
        };
        Some((name.to_owned(), ty))
    }))
}

fn display(root: &Path, path: &Path) -> PathBuf {
    if path == root {
        return PathBuf::from("~");
    }
    Path::new("~").join(path.strip_prefix(root).unwrap_or(path))
}

async fn dirs(m: &Mesh, req: Request, params: Params) -> Result<Response> {
    #[derive(Deserialize)]
    struct Create {
        path: String,
    }
    let create = req.method() == Method::POST;
    let raw = if create {
        let bytes = to_bytes(req.into_body(), 64 << 10)
            .await
            .map_err(|_| error(ERR_PAYLOAD_TOO_LARGE, "directory request too large"))?;
        let post: Create =
            serde_json::from_slice(&bytes).map_err(|_| bad("invalid directory request"))?;
        if post.path.trim().is_empty() {
            return Err(bad("path is required"));
        }
        post.path
    } else {
        params.get("path").cloned().unwrap_or_default()
    };
    let hidden = params
        .get("showHidden")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let mesh = m.clone();
    tokio::task::spawn_blocking(move || directory(&mesh, &raw, create, hidden)).await?
}

fn directory(mesh: &Mesh, raw: &str, create: bool, hidden: bool) -> Result<Response> {
    let (root, path) = resolve(mesh, raw)?;
    let dir = open_root(&root)?;
    let relative = path.strip_prefix(&root)?;
    let dir = match walk(dir, relative, create) {
        Ok(d) => Some(d),
        Err(e) if !create && e.kind() == io::ErrorKind::NotFound => None,
        Err(_) => return Err(bad("invalid directory")),
    };
    if create {
        return Ok(
            Json(json!({"ok":true,"path":path,"displayPath":display(&root,&path)})).into_response(),
        );
    }
    let mut entries = Vec::new();
    if let Some(dir) = &dir {
        let mut names = std::collections::BinaryHeap::new();
        for (name, _) in children(dir, hidden)?.filter(|(_, ty)| *ty == FileType::Directory) {
            let Ok(child) = walk(dir.try_clone()?, Path::new(&name), false) else {
                continue;
            };
            let git = fs::statat(&child, ".git", AtFlags::SYMLINK_NOFOLLOW).is_ok_and(|st| {
                matches!(
                    FileType::from_raw_mode(st.st_mode),
                    FileType::Directory | FileType::RegularFile
                )
            });
            names.push((!git, name.to_lowercase(), name));
            if names.len() > 250 {
                names.pop();
            }
        }

        for (non_git, _, name) in names.into_sorted_vec() {
            let Ok(child) = walk(dir.try_clone()?, Path::new(&name), false) else {
                continue;
            };
            let has_subdirs = children(&child, hidden).is_ok_and(|it| {
                it.take(64)
                    .enumerate()
                    .any(|(i, (_, ty))| i == 63 || ty == FileType::Directory)
            });
            let child_path = path.join(&name);
            entries.push(json!({
                "name":name, "path":child_path, "displayPath":display(&root,&child_path),
                "isGitRepo":!non_git, "hasSubdirs":has_subdirs
            }));
        }
    }
    let parent = path
        .parent()
        .filter(|p| p.starts_with(&root))
        .unwrap_or(Path::new(""));
    Ok(Json(
        json!({"machineId":mesh.config.node_id,"path":path,"displayPath":display(&root,&path),
            "parentPath":parent,"homePath":root,"exists":dir.is_some(),"entries":entries}),
    )
    .into_response())
}
