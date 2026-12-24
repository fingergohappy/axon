//! Complete JSONL records only. Offsets always count original bytes, including
//! blank lines, CRLF and invalid UTF-8, never the decoded strings.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::Path,
};

const CHUNK: u64 = 8 << 20;
pub(crate) const MAX_LINE: u64 = 32 << 20;
const HISTORY: u64 = 32 << 20;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct StreamCursor {
    pub file: String,
    pub offset: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_step_index: Option<i64>,
    pub mod_time_ns: i64,
    pub device: u64,
    pub inode: u64,
    pub fingerprint: String,
}

// In addition to inode changes, catch common truncate-and-regrow rewrites
// between polls. Bound verification I/O even on multi-gigabyte histories.
fn fingerprint(file: &mut File, offset: u64) -> io::Result<String> {
    let mut digest = Sha256::new();
    let mut buf = [0; 4096];
    for range in [
        0..offset.min(4096),
        offset.saturating_sub(4096).max(4096)..offset,
    ] {
        if !range.is_empty() {
            file.seek(SeekFrom::Start(range.start))?;
            let part = &mut buf[..(range.end - range.start) as usize];
            file.read_exact(part)?;
            digest.update(part);
        }
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn checkpoint(
    path: &Path,
    file: &mut File,
    meta: &Metadata,
    offset: u64,
) -> io::Result<StreamCursor> {
    Ok(StreamCursor {
        file: path.to_string_lossy().into_owned(),
        offset,
        last_step_index: None,
        mod_time_ns: meta
            .mtime()
            .saturating_mul(1_000_000_000)
            .saturating_add(meta.mtime_nsec()),
        device: meta.dev(),
        inode: meta.ino(),
        fingerprint: fingerprint(file, offset)?,
    })
}

fn last_complete_offset(file: &mut File, mut end: u64) -> io::Result<u64> {
    let mut buf = [0; 8192];
    while end > 0 {
        let start = end.saturating_sub(buf.len() as u64);
        file.seek(SeekFrom::Start(start))?;
        let part = &mut buf[..(end - start) as usize];
        file.read_exact(part)?;
        if let Some(i) = part.iter().rposition(|&b| b == b'\n') {
            return Ok(start + i as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

/// Start following an existing transcript without swallowing a partial final record.
pub fn anchor(path: &Path) -> io::Result<StreamCursor> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let offset = last_complete_offset(&mut file, meta.len())?;
    checkpoint(path, &mut file, &meta, offset)
}

// Keep original line starts until the provider has had a chance to hold
// pending steps. EOF without a newline never advances the cursor.
fn scan(
    file: &mut File,
    mut offset: u64,
    end: u64,
    budget: u64,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<String>, u64)> {
    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file.take(end - offset));
    let mut lines = Vec::new();
    let mut previous: Option<(u64, String)> = None;
    let mut buf = Vec::new();
    let stop = offset.saturating_add(budget);
    while offset < stop && offset < end {
        buf.clear();
        let n = reader.by_ref().take(MAX_LINE).read_until(b'\n', &mut buf)? as u64;
        if !buf.ends_with(b"\n") {
            if n == MAX_LINE && n < end - offset {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "transcript record exceeds 32 MiB",
                ));
            }
            break;
        }
        let line = String::from_utf8_lossy(&buf[..buf.len() - 1]);
        if !line.trim().is_empty() {
            if let Some((start, record)) = previous.take() {
                if pending(&record, true) {
                    return Ok((lines, start));
                }
                lines.push(record);
            }
            previous = Some((offset, line.trim_end_matches('\r').to_owned()));
        }
        offset += n;
    }
    if let Some((start, record)) = previous {
        // The last record in a bounded batch may not be the final record
        // in the file. A large pending step must not pin the cursor forever.
        let mut hold = pending(&record, false);
        if hold && offset >= stop && offset < end {
            let mut lookahead = reader.take(MAX_LINE);
            loop {
                buf.clear();
                lookahead.read_until(b'\n', &mut buf)?;
                if !buf.ends_with(b"\n") {
                    break;
                }
                if !buf.iter().all(u8::is_ascii_whitespace) {
                    hold = pending(&record, true);
                    break;
                }
            }
        }
        if hold {
            offset = start;
        } else {
            lines.push(record);
        }
    }
    Ok((lines, offset))
}

pub fn read_incremental(
    path: &Path,
    cursor: Option<&StreamCursor>,
) -> io::Result<(Vec<String>, StreamCursor)> {
    read_incremental_until(path, cursor, |_, _| false)
}

/// A missing cursor means byte zero. Provider-level initial attachment may
/// call `anchor` instead. The predicate receives the line and whether another
/// complete record follows (including one record of bounded lookahead).
pub fn read_incremental_until(
    path: &Path,
    cursor: Option<&StreamCursor>,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<String>, StreamCursor)> {
    let batch = read_batch_until(path, cursor, pending)?;
    Ok((batch.lines, batch.next))
}

/// File identity, size and scan boundary all come from the same open file.
/// Re-statting the path after a rename could describe a different generation.
pub(crate) struct IncrementalBatch {
    pub lines: Vec<String>,
    pub next: StreamCursor,
    pub file_len: u64,
    pub complete_from_start: bool,
}

pub(crate) fn adopt_moved_cursor(
    path: &Path,
    cursor: &StreamCursor,
) -> io::Result<Option<StreamCursor>> {
    if cursor.offset == 0 {
        return Ok(None);
    }
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    if cursor.offset > meta.len() {
        return Ok(None);
    }
    let same_inode = cursor.inode != 0 && cursor.inode == meta.ino() && cursor.device == meta.dev();
    let offset = if cursor.fingerprint.is_empty() {
        if !same_inode {
            return Ok(None);
        }
        last_complete_offset(&mut file, cursor.offset)?
    } else if fingerprint(&mut file, cursor.offset)? == cursor.fingerprint {
        cursor.offset
    } else {
        return Ok(None);
    };
    let mut next = checkpoint(path, &mut file, &meta, offset)?;
    next.last_step_index = cursor.last_step_index;
    Ok(Some(next))
}

pub(crate) fn read_batch_until(
    path: &Path,
    cursor: Option<&StreamCursor>,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<IncrementalBatch> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let same_file = cursor.filter(|c| {
        c.file == path.to_string_lossy()
            && (c.inode == 0 || (c.inode == meta.ino() && c.device == meta.dev()))
    });
    let start = match same_file.filter(|c| c.offset <= meta.len()) {
        // Legacy cursors sometimes pointed at EOF in the middle of a record.
        Some(c) if c.fingerprint.is_empty() => last_complete_offset(&mut file, c.offset)?,
        Some(c) if fingerprint(&mut file, c.offset)? == c.fingerprint => c.offset,
        _ => 0,
    };
    let (lines, offset) = scan(&mut file, start, meta.len(), CHUNK, pending)?;
    let mut next = checkpoint(path, &mut file, &meta, offset)?;
    next.last_step_index = same_file.and_then(|c| c.last_step_index);
    let complete_from_start = start == 0
        && (offset == meta.len() || offset >= last_complete_offset(&mut file, meta.len())?);
    Ok(IncrementalBatch {
        lines,
        next,
        file_len: meta.len(),
        complete_from_start,
    })
}

fn tail_start(file: &mut File, end: u64, window: u64) -> io::Result<u64> {
    if end <= window {
        return Ok(0);
    }
    // Include the preceding byte to retain a line exactly on the boundary.
    let start = end - window - 1;
    file.seek(SeekFrom::Start(start))?;
    Ok(start + BufReader::new(file.take(window + 1)).skip_until(b'\n')? as u64)
}

pub fn anchor_until(
    path: &Path,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<String>, StreamCursor)> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let end = last_complete_offset(&mut file, meta.len())?;
    let start = tail_start(&mut file, end, 4 << 20)?;
    let (lines, offset) = scan(&mut file, start, end, end - start, pending)?;
    Ok((lines, checkpoint(path, &mut file, &meta, offset)?))
}

/// A zero limit returns all complete, nonblank records in the history window.
pub fn read_tail(path: &Path, limit: usize) -> io::Result<Vec<String>> {
    let mut file = File::open(path)?;
    let end = file.metadata()?.len();
    let start = tail_start(&mut file, end, HISTORY)?;
    let (mut lines, _) = scan(&mut file, start, end, HISTORY, |_, _| false)?;
    if limit > 0 && lines.len() > limit {
        lines.drain(..lines.len() - limit);
    }
    Ok(lines)
}

pub(crate) fn save_cursors(path: &Path, doc: &impl Serialize) -> io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut tmp, doc)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn complete_raw_offsets_and_partial_utf8_across_appends() -> io::Result<()> {
        use std::io::Write;
        let home = TempDir::new()?;
        let path = home.path().join("chat.jsonl");
        fs::write(&path, b"\r\n\xff\n \nabc\r\n\xe4")?;
        let (lines, cursor) = read_incremental(&path, None)?;
        assert_eq!(lines, ["�", "abc"]);
        assert_eq!(cursor.offset, 11);
        assert_eq!(cursor, anchor(&path)?);
        assert_eq!(read_tail(&path, 1)?, ["abc"]);
        assert_eq!(
            read_incremental(&path, Some(&cursor))?,
            (vec![], cursor.clone())
        );
        let mut writer = fs::OpenOptions::new().append(true).open(&path)?;
        writer.write_all(b"\xb8\xad\n")?;
        let (lines, next) = read_incremental(&path, Some(&cursor))?;
        assert_eq!(lines, ["中"]);
        assert_eq!(next.offset, 15);
        assert_eq!(read_tail(&path, 0)?, ["�", "abc", "中"]);
        Ok(())
    }

    #[test]
    fn same_size_rewrite_rotation_path_change_and_empty_truncation() -> io::Result<()> {
        let home = TempDir::new()?;
        let path = home.path().join("chat.jsonl");
        fs::write(&path, "one\n")?;
        let cursor = anchor(&path)?;
        fs::write(&path, "two\n")?;
        let (lines, mut cursor) = read_incremental(&path, Some(&cursor))?;
        assert_eq!(lines, ["two"]);
        cursor.last_step_index = Some(9);
        let rotated = home.path().join("next.jsonl");
        fs::write(&rotated, "two\nnew\n")?;
        assert_eq!(read_incremental(&rotated, Some(&cursor))?.0, ["two", "new"]);
        fs::rename(rotated, &path)?;
        let (lines, cursor) = read_incremental(&path, Some(&cursor))?;
        assert_eq!(lines, ["two", "new"]);
        assert_eq!(cursor.last_step_index, None);
        fs::write(&path, "")?;
        assert_eq!(read_incremental(&path, Some(&cursor))?.1.offset, 0);
        Ok(())
    }

    #[test]
    fn cursor_save_replaces_private_file_atomically() -> io::Result<()> {
        let home = TempDir::new()?;
        let path = home.path().join("state/cursor.json");
        let mut cursor = StreamCursor::default();
        save_cursors(&path, &cursor)?;
        let original = File::open(&path)?;
        cursor.offset = 42;
        save_cursors(&path, &cursor)?;
        assert_ne!(original.metadata()?.ino(), path.metadata()?.ino());
        assert_eq!(path.metadata()?.mode() & 0o777, 0o600);
        let old: StreamCursor = serde_json::from_reader(original)?;
        assert_eq!(old.offset, 0);
        assert_eq!(
            serde_json::from_slice::<StreamCursor>(&fs::read(path)?)?,
            cursor
        );
        Ok(())
    }

    #[test]
    fn pending_step_at_batch_boundary_can_see_the_next_record() -> io::Result<()> {
        let home = TempDir::new()?;
        let path = home.path().join("chat.jsonl");
        fs::write(&path, "pending\n \ndone\n")?;
        let mut file = File::open(path)?;
        let end = file.metadata()?.len();
        let (lines, offset) = scan(&mut file, 0, end, 1, |_, later| !later)?;
        assert_eq!(lines, ["pending"]);
        assert_eq!(offset, 8);
        Ok(())
    }

    #[test]
    fn pending_tail_and_legacy_cursor() -> io::Result<()> {
        let home = TempDir::new()?;
        let path = home.path().join("chat.jsonl");
        fs::write(&path, "done\n \npending\r\n")?;
        let held = |s: &str, later: bool| s == "pending" && !later;
        let (lines, cursor) = anchor_until(&path, held)?;
        assert_eq!(lines, ["done"]);
        assert_eq!(cursor.offset, 7);
        let mut legacy: StreamCursor =
            serde_json::from_value(serde_json::json!({"file":path,"offset":7,"lastStepIndex":5}))?;
        fs::write(&path, "done\n \nfinished\r\n")?;
        let (lines, next) = read_incremental_until(&path, Some(&legacy), held)?;
        assert_eq!(lines, ["finished"]);
        assert_eq!(next.last_step_index, Some(5));
        legacy.offset = 10;
        assert_eq!(read_incremental(&path, Some(&legacy))?.0, ["finished"]);
        legacy.offset = 0;
        assert_eq!(
            read_incremental(&path, Some(&legacy))?.0,
            ["done", "finished"]
        );
        Ok(())
    }
}
