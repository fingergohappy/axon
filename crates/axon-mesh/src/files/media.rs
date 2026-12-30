use anyhow::{Context, Result};
use axon_dispatch::{MediaService, SessionRecord};
use axon_proto::{
    address::PaneKey,
    v1::{Attachment, AttachmentKind, ERR_MEDIA_NOT_FOUND, ERR_PAYLOAD_TOO_LARGE},
};
use axum::{
    Json,
    body::{Body, to_bytes},
    extract::{FromRequest, Multipart, Request},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::stream;
use image::ImageReader;
use rustix::fs::{self, AtFlags, Mode, OFlags};
use serde_json::json;
use std::{
    fs::File,
    io::{Cursor, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use super::{Mesh, Params, bad, children, error, open_root, regular, walk};

pub(crate) const MAX_UPLOAD: usize = 64 << 20;
const MAX_FILE: usize = 20 << 20;
const MAX_COUNT: usize = 10;
/// Has a directory for each pane that got files while no agent ran in it.
const PANES: &str = "panes";

pub(crate) struct IncomingFile {
    name: String,
    mime: String,
    data: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum FormParts {
    Fields,
    Files,
    All,
}

pub(crate) async fn multipart(
    req: Request,
    collect: FormParts,
) -> Result<(Params, Vec<IncomingFile>)> {
    // Count the whole wire payload, including multipart overhead and any
    // epilogue a multipart parser might otherwise leave unread.
    let (parts, body) = req.into_parts();
    let raw = to_bytes(body, MAX_UPLOAD)
        .await
        .map_err(|_| error(ERR_PAYLOAD_TOO_LARGE, "request exceeds 64 MiB"))?;
    // Multer drains all immediately ready chunks into its scratch buffer.
    // Yield between slices so the routing pass never clones the whole body.
    let chunks = stream::unfold((raw, true), |(mut raw, first)| async move {
        if raw.is_empty() {
            return None;
        }
        // Supply the initial boundary immediately. Multer can otherwise
        // observe EOF before rechecking its buffer on a one-chunk body.
        if !first {
            tokio::task::yield_now().await;
        }
        let chunk = raw.split_to(raw.len().min(64 << 10));
        Some((Ok::<_, std::io::Error>(chunk), (raw, false)))
    });
    let req = Request::from_parts(parts, Body::from_stream(chunks));
    let mut form = Multipart::from_request(req, &())
        .await
        .map_err(|_| bad("invalid multipart request"))?;
    let mut fields = Params::new();
    let mut files = Vec::new();
    let mut count = 0;
    while let Some(mut f) = form
        .next_field()
        .await
        .map_err(|_| bad("invalid multipart field"))?
    {
        let key = f.name().unwrap_or_default().to_owned();
        if let Some(name) = f.file_name() {
            if !matches!(key.as_str(), "file" | "files") {
                return Err(bad("unexpected file field"));
            }
            count += 1;
            if count > MAX_COUNT {
                return Err(bad("maximum 10 files per request"));
            }
            if collect == FormParts::Fields {
                // Dropping the field lets next_field drain it without retaining its data.
                continue;
            }
            let name = sanitize(name);
            if let Some(content_type) = f.headers().get(header::CONTENT_TYPE)
                && content_type.to_str().is_err()
            {
                return Err(bad("invalid content type"));
            }
            let mime = f
                .content_type()
                .unwrap_or_default()
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            let mut data = Vec::new();
            while let Some(chunk) = f.chunk().await.map_err(|_| bad("invalid multipart data"))? {
                if data.len() + chunk.len() > MAX_FILE {
                    return Err(error(ERR_PAYLOAD_TOO_LARGE, "file exceeds 20 MiB"));
                }
                data.extend_from_slice(&chunk);
            }
            files.push(IncomingFile { name, mime, data });
        } else if collect != FormParts::Files {
            let value = f.text().await.map_err(|_| bad("invalid multipart text"))?;
            fields.insert(key, value);
        }
    }
    Ok((fields, files))
}

fn sanitize(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .trim_matches(['.', ' ']);
    let mut name = String::new();
    for c in base.chars().take(120) {
        if name.len() + c.len_utf8() > 200 {
            break;
        }
        name.push(if c.is_control() { '_' } else { c });
    }
    if name.is_empty() { "file".into() } else { name }
}

fn db_dir(m: &Mesh) -> Result<PathBuf> {
    let dir = Path::new(&m.config.db_path)
        .parent()
        .context("invalid db path")?;
    Ok(if dir.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        dir.to_owned()
    })
}

struct StagedFile {
    disk_name: String,
    name: String,
    mime: String,
    size: u64,
    dimensions: Option<(u32, u32)>,
}

// Armed before the first write. Cleanup uses the original descriptor even
// if another process moves or replaces the directory during registration.
struct Batch {
    dir: File,
    files: Vec<StagedFile>,
}

impl Drop for Batch {
    fn drop(&mut self) {
        for file in &self.files {
            if let Err(e) = fs::unlinkat(&self.dir, file.disk_name.as_str(), AtFlags::empty()) {
                tracing::warn!(error = %e, "failed to remove incomplete media file");
            }
        }
    }
}

fn stage(base: &Path, direction: &str, files: Vec<IncomingFile>) -> Result<Batch> {
    let dir = walk(open_root(base)?, &Path::new("media").join(direction), true)?;
    let mut batch = Batch {
        dir,
        files: Vec::with_capacity(files.len()),
    };
    for IncomingFile {
        name,
        mut mime,
        data,
    } in files
    {
        if mime.is_empty() || mime == "application/octet-stream" {
            mime = mime_guess::from_path(&name)
                .first_raw()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    if let Ok(format) = image::guess_format(&data) {
                        format.to_mime_type().into()
                    } else if !data.contains(&0) && std::str::from_utf8(&data).is_ok() {
                        "text/plain".into()
                    } else {
                        "application/octet-stream".into()
                    }
                });
        }
        if !mime.is_ascii() || HeaderValue::from_str(&mime).is_err() {
            return Err(bad("invalid content type"));
        }
        let dimensions = if mime.starts_with("image/") {
            ImageReader::new(Cursor::new(&data))
                .with_guessed_format()
                .ok()
                .and_then(|r| r.into_dimensions().ok())
        } else {
            None
        };
        let disk_name = format!("{}_{}", Uuid::new_v4(), name);
        let flags =
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let mut output = File::from(
            fs::openat(
                &batch.dir,
                disk_name.as_str(),
                flags,
                Mode::RUSR | Mode::WUSR,
            )
            .map_err(std::io::Error::from)?,
        );
        batch.files.push(StagedFile {
            disk_name,
            name,
            mime,
            size: data.len() as u64,
            dimensions,
        });
        output.write_all(&data)?;
    }
    Ok(batch)
}

pub(crate) async fn save(
    m: &Mesh,
    session_id: String,
    direction: &'static str,
    files: Vec<IncomingFile>,
) -> Result<Vec<Attachment>> {
    if files.is_empty() {
        return Ok(Vec::new());
    }
    if !matches!(direction, "inbox" | "outbox")
        || session_id
            .split_once(':')
            .is_none_or(|(owner, _)| owner != m.store.owner())
    {
        return Err(bad("invalid media owner"));
    }
    let base = db_dir(m)?;
    let media = base.join("media");
    let m = m.clone();
    // Finish the commit or rollback even if the HTTP client disconnects.
    tokio::spawn(async move {
        let mut batch =
            tokio::task::spawn_blocking(move || stage(&base, direction, files)).await??;
        let metadata: Vec<_> = batch
            .files
            .iter()
            .map(|f| {
                (
                    f.mime.clone(),
                    f.size,
                    format!("{direction}/{}", f.disk_name),
                )
            })
            .collect();
        let result = m
            .db(move |m| {
                let service = MediaService::new(m.store.clone());
                let files: Vec<_> = metadata
                    .iter()
                    .map(|(mime, size, path)| (mime.as_str(), *size, path.as_str()))
                    .collect();
                Ok(service.create_batch(&session_id, &files)?)
            })
            .await;
        let rows = match result {
            Ok(rows) => rows,
            Err(err) => {
                tokio::task::spawn_blocking(move || drop(batch)).await?;
                return Err(err);
            }
        };
        let files = std::mem::take(&mut batch.files);
        Ok(files
            .into_iter()
            .zip(rows)
            .map(|(file, row)| Attachment {
                url: format!("/v1/media/{}", row.id),
                id: row.id,
                name: file.name,
                local_path: media.join(row.storage_path).to_string_lossy().into_owned(),
                kind: if file.mime.starts_with("image/") {
                    AttachmentKind::Image
                } else {
                    AttachmentKind::File
                },
                mime_type: file.mime,
                width: file.dimensions.map(|d| d.0),
                height: file.dimensions.map(|d| d.1),
                size: row.size_bytes,
                created_at: row.created_at,
                source: None,
            })
            .collect())
    })
    .await?
}

/// What an agent gets for a message with files.
pub(crate) fn injected_text(text: &str, attachments: &[Attachment]) -> String {
    told_as(["Image", "File"], text, attachments)
}

/// The same from an older version. Conversations and queues still have it.
pub(crate) fn old_injected_text(text: &str, attachments: &[Attachment]) -> String {
    told_as(axon_proto::words::known::FILE_LINES, text, attachments)
}

fn told_as([image, file]: [&str; 2], text: &str, attachments: &[Attachment]) -> String {
    let mut lines = attachments
        .iter()
        .map(|att| {
            let kind = match att.kind {
                AttachmentKind::Image => image,
                AttachmentKind::File => file,
            };
            format!("{kind}: {}", att.local_path)
        })
        .collect::<Vec<_>>();
    if !text.trim().is_empty() {
        lines.push(text.trim().into());
    }
    lines.join("\n")
}

/// Stores files for a pane and returns their paths on this host, so a client
/// can paste them into a remote terminal. Bare shells have no agent session,
/// so these files get no media row or URL. They lie in a directory of the pane.
pub(crate) async fn pane_upload(m: &Mesh, key: &PaneKey, req: Request) -> Result<Response> {
    let (_, files) = multipart(req, FormParts::Files).await?;
    if files.is_empty() {
        return Err(bad("at least one file is required"));
    }
    let base = db_dir(m)?;
    let direction = format!("{PANES}/{}", key.pane_id());
    let paths = tokio::task::spawn_blocking(move || -> Result<Vec<String>> {
        let dir = std::path::absolute(&base)?.join("media").join(&direction);
        let mut batch = stage(&base, &direction, files)?;
        // Disarm the cleanup. The files are complete.
        Ok(std::mem::take(&mut batch.files)
            .iter()
            .map(|f| dir.join(&f.disk_name).to_string_lossy().into_owned())
            .collect())
    })
    .await??;
    Ok((StatusCode::CREATED, Json(json!({"localPaths":paths}))).into_response())
}

/// Delete the files of the panes that are gone.
pub(crate) async fn clean(m: &Mesh) -> Result<()> {
    // One that runs already would only be disturbed.
    static RUNNING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _running = RUNNING.lock().await;
    let base = db_dir(m)?;
    let (media, dirs) = tokio::task::spawn_blocking(move || -> Result<_> {
        let missing = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
        let media = match walk(open_root(&base)?, Path::new("media"), false) {
            Ok(dir) => dir,
            // Its rows can still be there.
            Err(e) if missing(&e) => return Ok((None, Vec::new())),
            Err(e) => return Err(e.into()),
        };
        let panes = match walk(media.try_clone()?, Path::new(PANES), false) {
            Ok(dir) => dir,
            Err(e) => {
                if !missing(&e) {
                    tracing::warn!(error = %e, "cannot read the files of the panes");
                }
                return Ok((Some(media), Vec::new()));
            }
        };
        let dirs = children(&panes, false)?.filter(|(_, kind)| kind.is_dir());
        let dirs = dirs.map(|(name, _)| name).collect();
        Ok((Some(media), dirs))
    })
    .await??;
    let (files, dirs) = m
        .db(move |m| {
            let service = MediaService::new(m.store.clone());
            let (boot, now) = (axon_mux::boot_id(), chrono::Utc::now().timestamp());
            Ok((
                service.of_gone_panes(&boot, now)?,
                service.gone_panes(&dirs, &boot, now)?,
            ))
        })
        .await?;
    if files.is_empty() && dirs.is_empty() {
        return Ok(());
    }
    let removed = tokio::task::spawn_blocking(move || {
        let Some(media) = media else {
            return files.into_iter().map(|(id, _)| id).collect();
        };
        for pane in &dirs {
            if let Err(error) = remove_dir(&media, &Path::new(PANES).join(pane)) {
                tracing::warn!(%error, pane, "cannot delete the files of a closed pane");
            }
        }
        let mut removed = Vec::new();
        for (id, path) in files {
            match unlink(&media, Path::new(&path), AtFlags::empty()) {
                Ok(()) => removed.push(id),
                Err(error) => tracing::warn!(%error, id, "cannot delete a file of a closed pane"),
            }
        }
        removed
    })
    .await?;
    if !removed.is_empty() {
        tracing::info!(files = removed.len(), "deleted the files of closed panes");
        m.db(move |m| Ok(MediaService::new(m.store.clone()).forget(&removed)?))
            .await?;
    }
    Ok(())
}

/// Below `media`, without following links. One that is gone already is fine.
fn unlink(media: &File, path: &Path, flags: AtFlags) -> std::io::Result<()> {
    let invalid = std::io::ErrorKind::InvalidInput;
    let (parent, name) = (
        path.parent().ok_or(invalid)?,
        path.file_name().ok_or(invalid)?,
    );
    let result =
        walk(media.try_clone()?, parent, false).and_then(|dir| Ok(fs::unlinkat(dir, name, flags)?));
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Axon puts only files in it. A directory is not from here, so it stays.
fn remove_dir(media: &File, path: &Path) -> std::io::Result<()> {
    let dir = walk(media.try_clone()?, path, false)?;
    let (dirs, files): (Vec<_>, Vec<_>) = children(&dir, true)?.partition(|(_, k)| k.is_dir());
    let mut result = Ok(());
    for (name, _) in files {
        result = result.and(unlink(&dir, Path::new(&name), AtFlags::empty()));
    }
    result?;
    if dirs.is_empty() {
        unlink(media, path, AtFlags::REMOVEDIR)?;
    }
    Ok(())
}

pub(super) async fn upload(m: &Mesh, record: SessionRecord, req: Request) -> Result<Response> {
    let (mut form, files) = multipart(req, FormParts::All).await?;
    if files.is_empty() {
        return Err(bad("at least one file is required"));
    }
    let inject = !form.get("inject").is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "false" | "0" | "no" | "off"
        )
    });
    let delivery = form
        .remove("delivery")
        .unwrap_or_default()
        .trim()
        .to_owned();
    if inject
        && !matches!(
            delivery.as_str(),
            "" | "auto" | "queue" | "cut_in" | "interrupt"
        )
    {
        return Err(bad("invalid delivery"));
    }
    let takes_draft = match form.remove("takesDraft").as_deref().map(str::trim) {
        None | Some("") => None,
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => return Err(bad("invalid takesDraft")),
    };
    let message_id = form.remove("messageId").unwrap_or_default();
    if inject
        && let Some(result) =
            crate::interaction::earlier_result(m, &record, &message_id, &delivery).await?
    {
        let result = crate::interaction::as_told(m, result).await;
        return Ok((StatusCode::CREATED, Json(result)).into_response());
    }
    let atts = save(m, record.session.id.clone(), "inbox", files).await?;
    let mut result = if inject {
        let message = crate::interaction::Message {
            id: message_id,
            text: form.remove("text").unwrap_or_default(),
            origin: form.remove("origin").unwrap_or_default(),
            attachments: atts.clone(),
            takes_draft,
        };
        let mesh = m.clone();
        tokio::spawn(
            async move { crate::interaction::deliver(&mesh, record, message, delivery).await },
        )
        .await??
    } else {
        json!({"session":record.session,"deliveryApplied":"uploaded_only","item":null,"queuedItem":null})
    };
    result = crate::interaction::as_told(m, result).await;
    if result.get("item").is_none() {
        result["item"] = serde_json::Value::Null;
    }
    if result.get("attachments").is_none() {
        result["attachments"] = json!(atts);
    }
    Ok((StatusCode::CREATED, Json(result)).into_response())
}

// Return [start,end) for a single byte range, including open-ended and suffix
// forms. Use saturating arithmetic for oversized numeric end offsets.
fn byte_range(value: &str, len: u64) -> Option<(u64, u64)> {
    let (unit, range) = value.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (left, right) = range.trim().split_once('-')?;
    let number = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| s.parse::<u64>().ok())
            .flatten()
    };
    let (start, end) = if left.is_empty() {
        (len.saturating_sub(number(right)?), len)
    } else {
        (
            number(left)?,
            if right.is_empty() {
                len
            } else {
                number(right)?.saturating_add(1).min(len)
            },
        )
    };
    (start < end).then_some((start, end))
}

pub(super) async fn serve(m: &Mesh, id: String, req: Request, p: Params) -> Result<Response> {
    let missing = || error(ERR_MEDIA_NOT_FOUND, "media not found");
    let (row, file) = m
        .db(move |m| {
            let row = MediaService::new(m.store.clone())
                .get(&id)?
                .ok_or_else(missing)?;
            let file = open_root(&db_dir(m)?)
                .and_then(|dir| walk(dir, Path::new("media"), false))
                .and_then(|dir| regular(&dir, Path::new(&row.storage_path)))
                .map_err(|_| missing())?;
            let meta = file.metadata()?;
            if meta.nlink() != 1 || meta.len() != row.size_bytes {
                return Err(missing());
            }
            Ok((row, file))
        })
        .await?;
    let size = row.size_bytes;
    let builder = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    let (status, start, end) = if let Some(value) = req.headers().get(header::RANGE) {
        let Some((start, end)) = value.to_str().ok().and_then(|r| byte_range(r, size)) else {
            return Ok(builder
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"error":{"code":"bad_request","message":"unsatisfiable range"}})
                        .to_string(),
                ))?);
        };
        (StatusCode::PARTIAL_CONTENT, start, end)
    } else {
        (StatusCode::OK, 0, size)
    };
    let mut file = tokio::fs::File::from_std(file);
    file.seek(std::io::SeekFrom::Start(start)).await?;
    let filename = row.storage_path.split_once('_').map_or("file", |(_, n)| n);
    let encoded: String = url::form_urlencoded::byte_serialize(filename.as_bytes()).collect();
    let disposition = if p
        .get("download")
        .is_some_and(|v| matches!(v.as_str(), "true" | "1" | "yes" | "on"))
    {
        "attachment"
    } else {
        "inline"
    };
    let mut builder = builder
        .status(status)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_str(&row.content_type)
                .ok()
                .filter(|h| h.to_str().is_ok())
                .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream")),
        )
        .header(header::CONTENT_LENGTH, end - start)
        .header(
            header::CACHE_CONTROL,
            "private, max-age=31536000, immutable",
        )
        .header(
            header::CONTENT_SECURITY_POLICY,
            "sandbox; default-src 'none'",
        )
        .header(
            header::CONTENT_DISPOSITION,
            format!(
                "{disposition}; filename*=UTF-8''{}",
                encoded.replace('+', "%20")
            ),
        );
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{}/{size}", end - 1),
        );
    }
    Ok(builder.body(Body::from_stream(ReaderStream::new(file.take(end - start))))?)
}

/// Shown for a message that has only files. Older versions wrote `[图片] a.png`,
/// `[文件] a.txt`, `[2 张图片] a.png 等` and `[2 个附件] a.txt 等`.
pub(crate) fn label(files: &[Attachment]) -> String {
    let Some(first) = files.first() else {
        return String::new();
    };
    let images = files.iter().all(|a| a.kind == AttachmentKind::Image);
    match (images, files.len()) {
        (true, 1) => format!("[Image] {}", first.name),
        (false, 1) => format!("[File] {}", first.name),
        (true, n) => format!("[{n} images] {}, …", first.name),
        (false, n) => format!("[{n} files] {}, …", first.name),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn routing_discards_large_file_before_following_fields() {
        let request = |mime: &str, size: usize| {
            let body = format!(
                "--boundary\r\nContent-Disposition: form-data; name=\"files\"; filename=\"large.txt\"\r\n\
                 Content-Type: {mime}\r\n\r\n{}\r\n--boundary\r\nContent-Disposition: form-data; name=\"sessionId\"\r\n\r\nowner:s\r\n--boundary--\r\n",
                "x".repeat(size)
            );
            Request::builder()
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=boundary",
                )
                .body(Body::from(body))
                .unwrap()
        };
        let (fields, files) = multipart(request("text/plain", 8), FormParts::All)
            .await
            .unwrap();
        assert_eq!(fields["sessionId"], "owner:s");
        assert_eq!(files[0].data.len(), 8);
        let (fields, files) = multipart(request("text/plain", 256 << 10), FormParts::Fields)
            .await
            .unwrap();
        assert_eq!(fields["sessionId"], "owner:s");
        assert!(files.is_empty());
        let (fields, files) = multipart(request("text/plain", 256 << 10), FormParts::Files)
            .await
            .unwrap();
        assert!(fields.is_empty());
        assert_eq!(files[0].data.len(), 256 << 10);
        assert!(
            multipart(request("text/文", 4), FormParts::All)
                .await
                .is_err()
        );
    }

    #[test]
    fn staging_failure_and_uncommitted_batch_remove_all_files() {
        let dir = tempfile::tempdir().unwrap();
        let inbox = dir.path().join("media/inbox");
        let file = |name: &str, mime: &str| IncomingFile {
            name: name.into(),
            mime: mime.into(),
            data: b"example".to_vec(),
        };
        let valid = || file("one.txt", "text/plain");
        // Simulate a failed second openat and invalid header metadata.
        for bad in [
            file("invalid\0", "text/plain"),
            file("two", "text/文"),
            file("two", "text/plain\r\nx: y"),
        ] {
            assert!(stage(dir.path(), "inbox", vec![valid(), bad]).is_err());
            assert_eq!(std::fs::read_dir(&inbox).unwrap().count(), 0);
        }
        let batch = stage(dir.path(), "inbox", vec![valid(), valid()]).unwrap();
        assert_eq!(std::fs::read_dir(&inbox).unwrap().count(), 2);
        // The rollback descriptor survives replacement of the visible path.
        let moved = dir.path().join("moved");
        std::fs::rename(&inbox, &moved).unwrap();
        drop(batch);
        assert_eq!(std::fs::read_dir(moved).unwrap().count(), 0);
    }

    #[test]
    fn files_are_told_in_english() {
        let file = |kind, name: &str| Attachment {
            id: "a".into(),
            kind,
            name: name.into(),
            mime_type: String::new(),
            size: 1,
            url: String::new(),
            local_path: format!("/m/{name}"),
            width: None,
            height: None,
            created_at: Default::default(),
            source: None,
        };
        let image = file(AttachmentKind::Image, "a b.png");
        let text = file(AttachmentKind::File, "c.txt");
        let both = [image.clone(), text.clone()];
        let told = injected_text(" look ", &both);
        assert_eq!(told, "Image: /m/a b.png\nFile: /m/c.txt\nlook");
        let told = old_injected_text(" look ", &both);
        assert_eq!(told, "图片在: /m/a b.png\n文件在: /m/c.txt\nlook");
        assert_eq!(injected_text(" ", &both[..1]), "Image: /m/a b.png");

        assert_eq!(label(&both[..1]), "[Image] a b.png");
        assert_eq!(label(&both[1..]), "[File] c.txt");
        assert_eq!(label(&[image.clone(), image]), "[2 images] a b.png, …");
        assert_eq!(label(&[text, both[0].clone()]), "[2 files] c.txt, …");
    }

    #[test]
    fn range_and_names() {
        assert_eq!(byte_range("bytes=0-3", 7), Some((0, 4)));
        assert_eq!(byte_range("bytes=-2", 7), Some((5, 7)));
        assert_eq!(byte_range("bytes=1-", 7), Some((1, 7)));
        assert_eq!(byte_range("bytes=3-18446744073709551615", 7), Some((3, 7)));
        for bad in [
            "bytes=-0",
            "bytes=7-",
            "bytes=3-2",
            "bytes=0-1,4-5",
            "bytes=+1-2",
        ] {
            assert_eq!(byte_range(bad, 7), None);
        }
        assert_eq!(sanitize("../../..\\a\nfile.md"), "a_file.md");
    }
}
