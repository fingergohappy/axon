use std::{
    collections::VecDeque,
    fs::File,
    io::{BufRead, BufReader, Cursor, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::{
    Json,
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use image::{ImageReader, codecs::jpeg::JpegEncoder, imageops::FilterType};
use rustix::fs::FileType;
use serde::Serialize;

use super::{Params, bad, check_path, children, regular, walk};

const EXACT: u64 = 2 << 20;
const LINE_BYTES: usize = 4096;

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Preview {
    session_id: String,
    path: PathBuf,
    display_path: PathBuf,
    file_name: String,
    kind: &'static str,
    language: &'static str,
    mime_type: String,
    size: u64,
    total_lines: i64,
    start_line: u64,
    end_line: u64,
    has_more_before: bool,
    has_more_after: bool,
    truncated_lines: bool,
    content: String,
    image_base64: Option<String>,
    candidates: Vec<PathBuf>,
}

fn search(
    dir: &File,
    base: &Path,
    name: &str,
    deadline: Instant,
    matches: &mut Vec<PathBuf>,
) -> Result<()> {
    let skip = [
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
    for (child, ty) in children(dir, true)? {
        if Instant::now() >= deadline || matches.len() >= 20 {
            break;
        }
        if ty == FileType::RegularFile && child == name {
            matches.push(base.join(child));
        } else if ty == FileType::Directory
            && base.components().count() < 12
            && !skip.contains(&child.as_str())
            && let Ok(sub) = walk(dir.try_clone()?, Path::new(&child), false)
        {
            search(&sub, &base.join(&child), name, deadline, matches)?;
        }
    }
    Ok(())
}

pub(super) fn read((cwd, dir): (PathBuf, File), session_id: String, p: Params) -> Result<Response> {
    let path = p.get("path").map(|s| s.trim()).unwrap_or_default();
    let path = path.strip_prefix("file://").unwrap_or(path);
    if path.is_empty() {
        return Err(bad("path is required"));
    }
    let raw = if path.starts_with("~/") {
        PathBuf::from(crate::expand(path)?)
    } else {
        PathBuf::from(path)
    };
    check_path(&raw)?;
    let rel = if raw.is_absolute() {
        raw.strip_prefix(&cwd)
            .map_err(|_| bad("outside session cwd"))?
    } else {
        &raw
    };
    let mut out = Preview {
        session_id,
        path: cwd.join(rel),
        display_path: rel.into(),
        file_name: rel
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned(),
        kind: "not_found",
        ..Preview::default()
    };
    if !path.contains('/') {
        let mut matches = Vec::new();
        search(
            &dir,
            Path::new(""),
            path,
            Instant::now() + Duration::from_millis(200),
            &mut matches,
        )?;
        matches.sort_by(|a, b| a.as_os_str().len().cmp(&b.as_os_str().len()).then(a.cmp(b)));
        if matches.len() > 1 {
            out.kind = "ambiguous";
            out.path = raw;
            out.candidates = matches;
            return Ok(Json(out).into_response());
        }
        if let Some(found) = matches.pop() {
            out.path = cwd.join(&found);
            out.display_path = found;
        }
    }
    let mut file = match regular(&dir, &out.display_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Json(out).into_response()),
        Err(_) => return Err(bad("invalid file")),
    };
    out.size = file.metadata()?.len();
    let mut sample = Vec::new();
    file.by_ref().take(512).read_to_end(&mut sample)?;
    file.rewind()?;
    let ext = out
        .path
        .extension()
        .unwrap_or_default()
        .to_string_lossy()
        .to_ascii_lowercase();
    out.mime_type = mime_guess::from_path(&out.path)
        .first_or_octet_stream()
        .essence_str()
        .into();
    out.kind = "binary";
    if matches!(ext.as_str(), "jpg" | "jpeg" | "gif" | "png" | "webp") {
        if let Some(data) = image_preview(file, out.size, &mut out.mime_type)? {
            out.kind = "image";
            out.image_base64 = Some(STANDARD.encode(data));
        }
    } else if !binary(&sample, &ext) {
        out.language = language(&ext, &out.file_name);
        out.kind = if out.language == "markdown" {
            "markdown"
        } else {
            "text"
        };
        out.mime_type = "text/plain; charset=utf-8".into();
        let number = |key: &str| {
            p.get(key)
                .and_then(|s| s.trim().parse::<u64>().ok())
                .filter(|n| *n > 0)
        };
        let start = number("startLine").unwrap_or_else(|| {
            number("highlightStart")
                .unwrap_or(1)
                .saturating_sub(30)
                .max(1)
        });
        let limit = number("limit").unwrap_or(200).min(400) as usize;
        let tail = p
            .get("mode")
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("tail"));
        lines(file, &mut out, start, limit, tail)?;
    }
    Ok(Json(out).into_response())
}

fn binary(bytes: &[u8], ext: &str) -> bool {
    let controls = bytes
        .iter()
        .filter(|&&b| b < 9 || (14..32).contains(&b))
        .count();
    let known = "pdf zip gz tar tgz xz bz2 7z rar dmg ipa apk exe dll so dylib o a wasm sqlite db \
                 class jar pyc mp4 mov mkv avi mp3 wav flac m4a ttf otf woff woff2 ico icns";
    bytes.contains(&0)
        || controls * 10 > bytes.len() * 3
        || known.split_whitespace().any(|b| b == ext)
}

fn language(ext: &str, name: &str) -> &'static str {
    match ext {
        "swift" => "swift",
        "go" => "go",
        "py" | "pyw" => "python",
        "ts" | "tsx" | "mts" | "cts" => "typescript",
        "js" | "jsx" | "mjs" | "cjs" => "javascript",
        "rs" => "rust",
        "json" | "jsonl" => "json",
        "yaml" | "yml" => "yaml",
        "toml" => "toml",
        "sh" | "bash" | "zsh" => "bash",
        "sql" => "sql",
        "html" | "htm" => "html",
        "css" | "scss" | "less" => "css",
        "c" | "h" => "c",
        "cc" | "cpp" | "cxx" | "hpp" | "hh" => "cpp",
        "java" => "java",
        "kt" | "kts" => "kotlin",
        "rb" => "ruby",
        "xml" | "plist" | "svg" => "xml",
        "md" | "markdown" => "markdown",
        _ if name.eq_ignore_ascii_case("makefile") || name.eq_ignore_ascii_case("gnumakefile") => {
            "bash"
        }
        _ => "text",
    }
}

// Bound both the retained part of a long line and the scan (a live log
// may keep growing while the request is in flight).
fn lines(mut file: File, out: &mut Preview, start: u64, limit: usize, tail: bool) -> Result<()> {
    let large = out.size > EXACT;
    let offset = if large && tail {
        out.size - (1 << 20)
    } else {
        0
    };
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file.take(out.size - offset));
    if offset > 0 {
        reader.skip_until(b'\n')?;
    }
    let mut kept = VecDeque::with_capacity(limit);
    let mut count = 0;
    let mut line = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        line.clear();
        if reader
            .by_ref()
            .take((LINE_BYTES + 1) as u64)
            .read_until(b'\n', &mut line)?
            == 0
        {
            break;
        }
        if Instant::now() > deadline {
            return Err(bad("file scan timed out"));
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        let truncated = line.len() > LINE_BYTES;
        if truncated {
            line.truncate(LINE_BYTES);
            reader.skip_until(b'\n')?;
            if let Err(err) = std::str::from_utf8(&line)
                && err.error_len().is_none()
            {
                line.truncate(err.valid_up_to());
            }
        }
        count += 1;
        if !tail && count < start {
            continue;
        }
        if kept.len() == limit {
            if tail {
                kept.pop_front();
            } else {
                out.has_more_after = true;
                if large {
                    break;
                }
                continue;
            }
        }
        kept.push_back((
            String::from_utf8_lossy(&line)
                .trim_end_matches('\r')
                .to_owned(),
            truncated,
        ));
    }
    let n = kept.len() as u64;
    out.start_line = if !tail {
        start
    } else if large {
        1
    } else {
        count - n + 1
    };
    out.end_line = if n > 0 { out.start_line + n - 1 } else { 0 };
    out.total_lines = if large { -1 } else { count as i64 };
    out.has_more_before = if tail {
        offset > 0 || count > n
    } else {
        start > 1 && n > 0
    };
    out.truncated_lines = kept.iter().any(|(_, trunc)| *trunc);
    out.content = kept
        .into_iter()
        .map(|(s, _)| s)
        .collect::<Vec<_>>()
        .join("\n");
    Ok(())
}

fn image_preview(f: File, size: u64, mime: &mut String) -> Result<Option<Vec<u8>>> {
    const MAX: u64 = 25 << 20;
    if size > MAX {
        return Ok(None);
    }
    let mut data = Vec::new();
    f.take(MAX + 1).read_to_end(&mut data)?;
    if data.len() <= 400 * 1024 {
        return Ok(Some(data));
    }
    if data.len() as u64 > MAX {
        return Ok(None);
    }
    let mut reader = ImageReader::new(Cursor::new(data)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(96 << 20);
    limits.max_image_width = Some(16384);
    limits.max_image_height = Some(16384);
    reader.limits(limits);
    let Ok(image) = reader.decode() else {
        return Ok(None);
    };
    for width in [1440, 1024, 768] {
        let scaled = image
            .resize(width.min(image.width()), 4096, FilterType::Triangle)
            .to_rgb8();
        for quality in [82, 70, 55] {
            let mut result = Vec::new();
            JpegEncoder::new_with_quality(&mut result, quality).encode_image(&scaled)?;
            if result.len() <= 380 * 1024 {
                *mime = "image/jpeg".into();
                return Ok(Some(result));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn large_webp_is_decoded_and_transcoded() {
        let mut noise = 42_u32;
        let image = image::RgbImage::from_fn(480, 480, |_, _| {
            noise = noise.wrapping_mul(1664525).wrapping_add(1013904223);
            let [_, r, g, b] = noise.to_le_bytes();
            image::Rgb([r, g, b])
        });
        let mut file = tempfile::tempfile().unwrap();
        image.write_to(&mut file, image::ImageFormat::WebP).unwrap();
        let size = file.metadata().unwrap().len();
        assert!(size > 400 * 1024);
        file.rewind().unwrap();
        let mut mime = "image/webp".to_owned();
        let preview = image_preview(file, size, &mut mime).unwrap().unwrap();
        assert_eq!(mime, "image/jpeg");
        assert_eq!(
            image::guess_format(&preview).unwrap(),
            image::ImageFormat::Jpeg
        );
        assert!(preview.len() <= 380 * 1024);
    }

    #[test]
    fn utf8_truncation_preserves_next_line_and_count() {
        let mut file = tempfile::tempfile().unwrap();
        write!(file, "{}界\r\nlater\r\nend", "a".repeat(LINE_BYTES - 1)).unwrap();
        let mut out = Preview {
            size: file.metadata().unwrap().len(),
            ..Default::default()
        };
        lines(file, &mut out, 1, 2, false).unwrap();
        assert_eq!(
            out.content,
            format!("{}\nlater", "a".repeat(LINE_BYTES - 1))
        );
        assert!(out.truncated_lines && out.has_more_after);
        assert_eq!((out.start_line, out.end_line, out.total_lines), (1, 2, 3));
    }

    #[test]
    fn tail_skips_partial_line_and_reports_unknown_count() {
        let mut file = tempfile::tempfile().unwrap();
        file.seek(SeekFrom::Start(EXACT + 1)).unwrap();
        file.write_all(b"\nleft\nright\n").unwrap();
        let mut out = Preview {
            size: file.metadata().unwrap().len(),
            ..Default::default()
        };
        lines(file, &mut out, 1, 2, true).unwrap();
        assert_eq!(out.content, "left\nright");
        assert!(out.has_more_before && !out.has_more_after);
        assert_eq!((out.start_line, out.end_line, out.total_lines), (1, 2, -1));
    }
}
