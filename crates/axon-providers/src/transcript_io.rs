//! Complete JSONL records only. Offsets always count original bytes, including
//! blank lines, CRLF and invalid UTF-8, never the decoded strings.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, SystemTime},
};
use tokio::sync::Semaphore;

const CHUNK: u64 = 8 << 20;
pub(crate) const MAX_LINE: u64 = 32 << 20;
const HISTORY: u64 = 32 << 20;
const PAGE_INIT_WINDOW: u64 = 2 << 20;
const PAGE_MAX_STEP: u64 = 16 << 20;
const MAX_TURN_LOOKBACK: u64 = 64 << 20;
const LARGE_READ: u64 = 4 << 20;

static FREED_HEAP: AtomicBool = AtomicBool::new(false);

/// Give memory back to the system if a large transcript was read since the
/// last call. glibc keeps freed blocks in the heap of every thread that read
/// one, which adds up to hundreds of megabytes in a long-running daemon.
/// Blocks for some milliseconds. Returns whether there was anything to do.
pub fn release_freed_heap() -> bool {
    if !FREED_HEAP.swap(false, Ordering::Relaxed) {
        return false;
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: malloc_trim has no preconditions and locks each heap itself.
    unsafe {
        libc::malloc_trim(0);
    }
    true
}

/// Histories that are read at the same time. One can take 64 MB while it is
/// parsed, and every pattern keeps the working memory of as many threads as have
/// ever used it at once. The search reads four at a time and has little time.
const READERS: usize = 4;

/// Read a page of a history on a thread of its own, when it is its turn.
pub(crate) async fn read_in_turn<T: Send + 'static>(
    read: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    static TURNS: Semaphore = Semaphore::const_new(READERS);
    let turn = TURNS.acquire().await?;
    tokio::task::spawn_blocking(move || {
        // Who asked may be gone, but the thread is still busy.
        let _turn = turn;
        read()
    })
    .await?
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawLine {
    pub offset: u64,
    pub text: String,
}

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
fn scan_indexed(
    file: &mut File,
    mut offset: u64,
    end: u64,
    budget: u64,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<RawLine>, u64)> {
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
                lines.push(RawLine {
                    offset: start,
                    text: record,
                });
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
            lines.push(RawLine {
                offset: start,
                text: record,
            });
        }
    }
    Ok((lines, offset))
}

#[cfg(test)]
fn scan(
    file: &mut File,
    offset: u64,
    end: u64,
    budget: u64,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<String>, u64)> {
    let (lines, next) = scan_indexed(file, offset, end, budget, pending)?;
    Ok((lines.into_iter().map(|l| l.text).collect(), next))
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
}

/// How long a file may take to be copied.
pub(crate) const COPY_TIME: Duration = Duration::from_secs(2);

/// `WouldBlock`: it is shorter, but may still be on its way.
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
        let is_new = |at: SystemTime| at.elapsed().is_ok_and(|age| age < COPY_TIME);
        return match meta.created() {
            Ok(at) if is_new(at) => Err(io::ErrorKind::WouldBlock.into()),
            _ => Ok(None),
        };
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

pub(crate) struct IncrementalBatchIndexed {
    pub lines: Vec<RawLine>,
    pub next: StreamCursor,
    pub file_len: u64,
    pub complete_from_start: bool,
}

pub(crate) fn read_batch_until_indexed(
    path: &Path,
    cursor: Option<&StreamCursor>,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<IncrementalBatchIndexed> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let same_file = cursor.filter(|c| {
        c.file == path.to_string_lossy()
            && (c.inode == 0 || (c.inode == meta.ino() && c.device == meta.dev()))
    });
    let mut known = None;
    let start = match same_file.filter(|c| c.offset <= meta.len()) {
        // Legacy cursors sometimes pointed at EOF in the middle of a record.
        Some(c) if c.fingerprint.is_empty() => last_complete_offset(&mut file, c.offset)?,
        Some(c) if fingerprint(&mut file, c.offset)? == c.fingerprint => {
            known = Some(&c.fingerprint);
            c.offset
        }
        _ => 0,
    };
    let (lines, offset) = scan_indexed(&mut file, start, meta.len(), CHUNK, pending)?;
    let mut next = checkpoint(path, &mut file, &meta, offset)?;
    if let Some(known) = known.filter(|_| offset == start) {
        // The file can have been rewritten just now. Nobody has read that yet.
        next.fingerprint.clone_from(known);
    }
    next.last_step_index = same_file.and_then(|c| c.last_step_index);
    let complete_from_start = start == 0
        && (offset == meta.len() || offset >= last_complete_offset(&mut file, meta.len())?);
    Ok(IncrementalBatchIndexed {
        lines,
        next,
        file_len: meta.len(),
        complete_from_start,
    })
}

pub(crate) fn read_incremental_indexed(
    path: &Path,
    cursor: Option<&StreamCursor>,
) -> io::Result<(Vec<RawLine>, StreamCursor)> {
    let batch = read_batch_until_indexed(path, cursor, |_, _| false)?;
    Ok((batch.lines, batch.next))
}

pub(crate) fn read_batch_until(
    path: &Path,
    cursor: Option<&StreamCursor>,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<IncrementalBatch> {
    let batch = read_batch_until_indexed(path, cursor, pending)?;
    Ok(IncrementalBatch {
        lines: batch.lines.into_iter().map(|l| l.text).collect(),
        next: batch.next,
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

pub(crate) fn anchor_until_indexed(
    path: &Path,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<RawLine>, StreamCursor)> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let end = last_complete_offset(&mut file, meta.len())?;
    let start = tail_start(&mut file, end, 4 << 20)?;
    let (lines, offset) = scan_indexed(&mut file, start, end, end - start, pending)?;
    Ok((lines, checkpoint(path, &mut file, &meta, offset)?))
}

pub fn anchor_until(
    path: &Path,
    pending: impl Fn(&str, bool) -> bool,
) -> io::Result<(Vec<String>, StreamCursor)> {
    let (lines, next) = anchor_until_indexed(path, pending)?;
    Ok((lines.into_iter().map(|l| l.text).collect(), next))
}

/// A zero limit returns all complete, nonblank records in the history window.
pub fn read_tail(path: &Path, limit: usize) -> io::Result<Vec<String>> {
    let mut file = File::open(path)?;
    let end = file.metadata()?.len();
    let start = tail_start(&mut file, end, HISTORY)?;
    let (mut lines, _) = scan_indexed(&mut file, start, end, HISTORY, |_, _| false)?;
    if limit > 0 && lines.len() > limit {
        lines.drain(..lines.len() - limit);
    }
    Ok(lines.into_iter().map(|l| l.text).collect())
}

fn read_single_line_at(
    file: &mut File,
    offset: u64,
    file_len: u64,
) -> io::Result<Option<(RawLine, u64)>> {
    if offset >= file_len {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = Vec::new();
    let n = BufReader::new(file.take((file_len - offset).min(MAX_LINE)))
        .read_until(b'\n', &mut buf)? as u64;
    if !buf.ends_with(b"\n") {
        return Ok(None);
    }
    let text = String::from_utf8_lossy(&buf[..buf.len() - 1])
        .trim_end_matches('\r')
        .to_owned();
    Ok(Some((RawLine { offset, text }, offset + n)))
}

fn parse_ts_secs(ts: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|dt| dt.timestamp())
}

fn entry_before_cursor(entry: &crate::ChatEntry, cursor: &crate::HistoryCursor) -> bool {
    use crate::HistoryCursor;
    match cursor {
        HistoryCursor::ByteOffset { offset, sub_index } => {
            match HistoryCursor::parse_source_id(&entry.source_id) {
                Some(HistoryCursor::ByteOffset {
                    offset: e_off,
                    sub_index: e_sub,
                }) => (e_off, e_sub) < (*offset, *sub_index),
                _ => false,
            }
        }
        HistoryCursor::StepIndex { step, sub_index } => {
            match HistoryCursor::parse_source_id(&entry.source_id) {
                Some(HistoryCursor::StepIndex {
                    step: e_step,
                    sub_index: e_sub,
                }) => (e_step, e_sub) < (*step, *sub_index),
                _ => false,
            }
        }
        HistoryCursor::Timestamp { ts, .. } => {
            parse_ts_secs(&entry.ts).is_none_or(|e_ts| e_ts <= *ts)
        }
    }
}

fn is_turn_reset(entry: &crate::ChatEntry) -> bool {
    entry.role == "user" || (entry.role == "assistant" && entry.is_final != Some(false))
}

/// Chunked backward JSONL reader that crosses arbitrary file sizes (>32 MiB)
/// while preserving whole-turn diff summaries across chunk boundaries.
pub(crate) fn paged_history<F>(
    path: &Path,
    before: Option<&crate::HistoryCursor>,
    limit: usize,
    cwd: &str,
    parse: F,
) -> io::Result<crate::HistoryPage>
where
    F: Fn(&[RawLine]) -> Vec<crate::ChatEntry>,
{
    use crate::{HistoryCursor, HistoryPage};
    let source = path.to_string_lossy().into_owned();
    let want = if limit == 0 { 20 } else { limit };
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let file_len = last_complete_offset(&mut file, meta.len())?;
    if file_len == 0 {
        return Ok(HistoryPage {
            source,
            ..Default::default()
        });
    }

    let mut anchor_ts = None;
    let mut active_end = file_len;
    if let Some(HistoryCursor::ByteOffset { offset, sub_index }) = before
        && *offset < file_len
        && let Some((line, line_end)) = read_single_line_at(&mut file, *offset, file_len)?
    {
        let parsed = parse(&[line]);
        anchor_ts = parsed
            .get(*sub_index)
            .or_else(|| parsed.first())
            .and_then(|e| parse_ts_secs(&e.ts));
        active_end = if *sub_index == 0 { *offset } else { line_end };
    }
    if active_end == 0 {
        return Ok(HistoryPage {
            source,
            anchor_ts,
            ..Default::default()
        });
    }

    let read_from = active_end;
    let mut window_start = active_end;
    let mut step = PAGE_INIT_WINDOW;
    let mut window: Vec<RawLine> = Vec::new();
    let mut parsed_window: Vec<crate::ChatEntry> = Vec::new();

    loop {
        if window_start == 0 {
            break;
        }
        let target = window_start.saturating_sub(step);
        let next_start = if target == 0 {
            0
        } else {
            let aligned = tail_start(&mut file, window_start, window_start - target)?;
            if aligned >= window_start {
                // Single line larger than `step`: double step and retry.
                step = step.saturating_mul(2).min(MAX_LINE);
                if target == 0 {
                    0
                } else {
                    continue;
                }
            } else {
                aligned
            }
        };
        let (mut chunk_lines, _) = scan_indexed(
            &mut file,
            next_start,
            window_start,
            window_start - next_start,
            |_, _| false,
        )?;
        window_start = next_start;
        step = step.saturating_mul(2).min(PAGE_MAX_STEP);

        // For StepIndex cursors, capture anchor_ts if this chunk holds the anchor.
        if let Some(HistoryCursor::StepIndex {
            step: target_step,
            sub_index: target_sub,
        }) = before
            && anchor_ts.is_none()
        {
            let probe = parse(&chunk_lines);
            if let Some(found) = probe.iter().find(|e| {
                HistoryCursor::parse_source_id(&e.source_id)
                    == Some(HistoryCursor::StepIndex {
                        step: *target_step,
                        sub_index: *target_sub,
                    })
            }) {
                anchor_ts = parse_ts_secs(&found.ts);
            }
            // If every entry in this chunk is strictly newer than target_step,
            // discard it so we don't accumulate newer chunks while seeking back.
            if !probe.is_empty()
                && probe
                    .iter()
                    .all(|e| !entry_before_cursor(e, before.unwrap()))
            {
                active_end = window_start;
                continue;
            }
        }
        if let Some(HistoryCursor::Timestamp { ts, .. }) = before {
            let probe = parse(&chunk_lines);
            if !probe.is_empty()
                && probe
                    .iter()
                    .all(|e| parse_ts_secs(&e.ts).is_some_and(|e_ts| e_ts > *ts))
            {
                active_end = window_start;
                continue;
            }
        }

        // Older lines go in front, so the window stays in chronological order.
        chunk_lines.append(&mut window);
        window = chunk_lines;
        parsed_window = parse(&window);

        let matching_indices: Vec<usize> = parsed_window
            .iter()
            .enumerate()
            .filter(|(_, e)| before.is_none_or(|c| entry_before_cursor(e, c)))
            .map(|(i, _)| i)
            .collect();

        let enough = matching_indices.len() > want;
        if window_start == 0 {
            break;
        }
        if !enough {
            continue;
        }

        // Check whole-turn boundary for the entries we will actually return.
        let page_indices = &matching_indices[matching_indices.len().saturating_sub(want)..];
        let first_final = page_indices.iter().copied().find(|&idx| {
            parsed_window[idx].role == "assistant" && parsed_window[idx].is_final != Some(false)
        });
        let turn_complete = match first_final {
            None => true,
            Some(final_idx) => parsed_window[..final_idx].iter().any(is_turn_reset),
        };
        let needs_lead_in = page_indices.first().is_some_and(|&idx| {
            idx == 0 && parsed_window[idx].role == "question" && parsed_window[idx].text.is_empty()
        });

        if (turn_complete && !needs_lead_in)
            || active_end.saturating_sub(window_start) >= MAX_TURN_LOOKBACK
        {
            break;
        }
    }

    drop(window);
    if read_from.saturating_sub(window_start) >= LARGE_READ {
        FREED_HEAP.store(true, Ordering::Relaxed);
    }
    crate::turn_diff::attach_summaries(&mut parsed_window, cwd);
    let mut filtered: Vec<crate::ChatEntry> = parsed_window
        .into_iter()
        .filter(|e| before.is_none_or(|c| entry_before_cursor(e, c)))
        .collect();
    let has_more = filtered.len() > want;
    if filtered.len() > want {
        filtered.drain(..filtered.len() - want);
    }
    Ok(HistoryPage {
        entries: filtered,
        has_more,
        source,
        anchor_ts,
    })
}

pub(crate) fn save_cursors(path: &Path, doc: &impl Serialize) -> io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    // The serializer would write every number and every quote by itself.
    io::Write::write_all(&mut tmp, &serde_json::to_vec(doc)?)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn histories_are_read_a_few_at_a_time() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NOW: AtomicUsize = AtomicUsize::new(0);
        static MOST: AtomicUsize = AtomicUsize::new(0);
        let ask = || {
            let mut asked = tokio::task::JoinSet::new();
            for _ in 0..16 {
                asked.spawn(read_in_turn(|| {
                    MOST.fetch_max(NOW.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(50));
                    NOW.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                }));
            }
            asked
        };
        // Clients that have gone do not make room for others.
        let gone = ask();
        while NOW.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(gone);
        let mut asked = ask();
        while let Some(done) = asked.join_next().await {
            done.unwrap().unwrap();
        }
        assert!((1..=READERS).contains(&MOST.load(Ordering::SeqCst)));
    }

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

    #[tokio::test]
    async fn poll_and_fetch_page_produce_identical_source_ids_for_all_four_providers() {
        use crate::{EnvMap, HistoryCursor, ProviderId, TranscriptRef};
        let home = TempDir::new().unwrap();
        let env = EnvMap::from([("HOME".into(), home.path().display().to_string())]);
        let registry = crate::default_registry();

        // 1. Claude (multi-entry assistant line: thinking + text + tool_use)
        let claude_file = home.path().join("claude.jsonl");
        fs::write(
            &claude_file,
            concat!(
                r#"{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"hello"}}"#,
                "\n",
                r#"{"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"thinking","thinking":"plan"},{"type":"text","text":"working"},{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"ls"}}],"stop_reason":"tool_use"}}"#,
                "\n",
                r#"{"type":"assistant","timestamp":"2026-01-01T00:00:03Z","message":{"role":"assistant","content":[{"type":"text","text":"done"}],"stop_reason":"end_turn"}}"#,
                "\n"
            ),
        )
        .unwrap();

        // 2. Codex
        let codex_file = home.path().join("codex.jsonl");
        fs::write(
            &codex_file,
            concat!(
                r#"{"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"id":"cdx-1","cwd":"/work"}}"#,
                "\n",
                r#"{"type":"event_msg","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"user_message","message":"hi codex"}}"#,
                "\n",
                r#"{"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok codex"}]}}"#,
                "\n"
            ),
        )
        .unwrap();

        // 3. Pi
        let pi_file = home.path().join("pi.jsonl");
        fs::write(
            &pi_file,
            concat!(
                r#"{"type":"session","id":"pi-1","cwd":"/work"}"#,
                "\n",
                r#"{"type":"message","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"hi pi"}}"#,
                "\n",
                r#"{"type":"message","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"ok pi"}],"stopReason":"stop"}}"#,
                "\n"
            ),
        )
        .unwrap();

        // 4. Agy (including atomic rewrite with shifted byte offsets but same step_index)
        let agy_file = home.path().join("agy.jsonl");
        let agy_lines = concat!(
            r#"{"step_index":1,"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","created_at":"2026-01-01T00:00:01Z","content":"hi agy"}"#,
            "\n",
            r#"{"step_index":2,"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","created_at":"2026-01-01T00:00:02Z","thinking":"think","content":"ok agy","tool_calls":[]}"#,
            "\n"
        );
        fs::write(&agy_file, agy_lines).unwrap();

        for (pid, path) in [
            (ProviderId::Claude, &claude_file),
            (ProviderId::Codex, &codex_file),
            (ProviderId::Pi, &pi_file),
            (ProviderId::Agy, &agy_file),
        ] {
            let provider = registry.get(pid).unwrap();
            let tref = TranscriptRef {
                transcript_path: path.display().to_string(),
                cwd: "/work".into(),
                ..Default::default()
            };
            let zero = StreamCursor {
                file: path.display().to_string(),
                ..Default::default()
            };
            let polled = provider
                .poll_transcript(&tref, Some(&zero), &env)
                .await
                .unwrap();
            let fetched = provider
                .fetch_history_page(&tref, None, 50, &env)
                .await
                .unwrap();
            assert!(!polled.entries.is_empty(), "{pid:?} poll empty");
            assert_eq!(polled.entries.len(), fetched.entries.len(), "{pid:?} len");
            let poll_ids: Vec<&str> = polled
                .entries
                .iter()
                .map(|e| e.source_id.as_str())
                .collect();
            let fetch_ids: Vec<&str> = fetched
                .entries
                .iter()
                .map(|e| e.source_id.as_str())
                .collect();
            assert!(poll_ids.iter().all(|id| !id.is_empty()), "{pid:?} empty id");
            assert_eq!(poll_ids, fetch_ids, "{pid:?} source_id mismatch");
            assert!(
                poll_ids
                    .iter()
                    .all(|id| HistoryCursor::parse_source_id(id).is_some()),
                "{pid:?} unparseable source_id"
            );
        }

        // Agy rewrite shifting byte offsets preserves s{step}:{sub} IDs.
        let agy = registry.get(ProviderId::Agy).unwrap();
        let agy_ref = TranscriptRef {
            transcript_path: agy_file.display().to_string(),
            cwd: "/work".into(),
            ..Default::default()
        };
        let before_ids: Vec<String> = agy
            .fetch_history_page(&agy_ref, None, 50, &env)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|e| e.source_id)
            .collect();
        fs::write(&agy_file, format!("          \n{agy_lines}")).unwrap();
        let after_ids: Vec<String> = agy
            .fetch_history_page(&agy_ref, None, 50, &env)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|e| e.source_id)
            .collect();
        assert_eq!(before_ids, after_ids);
    }

    #[tokio::test]
    async fn paged_history_crosses_32mb_window_and_preserves_whole_turn_diff_summary() {
        use crate::{EnvMap, HistoryCursor, ProviderId, TranscriptRef};
        use std::io::Write;
        let home = TempDir::new().unwrap();
        let path = home.path().join("huge-claude.jsonl");
        let mut f = File::create(&path).unwrap();

        // Turn 0 at byte 0 (will be > 33 MiB before EOF) with an Edit diff.
        writeln!(
            f,
            r#"{{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{{"role":"user","content":"first turn"}}}}"#
        )
        .unwrap();
        writeln!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"e0","name":"Edit","input":{{"file_path":"/work/early.rs","old_string":"a","new_string":"b"}}}}],"stop_reason":"tool_use"}}}}"#
        )
        .unwrap();
        writeln!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-01-01T00:00:03Z","message":{{"role":"assistant","content":[{{"type":"text","text":"early done"}}],"stop_reason":"end_turn"}}}}"#
        )
        .unwrap();

        // ~33 MiB of middle padding turns (ignored meta records + a few real turns).
        let pad = "x".repeat(250_000);
        for i in 0..136 {
            writeln!(
                f,
                r#"{{"type":"user","isMeta":true,"timestamp":"2026-01-01T00:01:00Z","message":{{"role":"user","content":"{i}:{pad}"}}}}"#
            )
            .unwrap();
        }

        // Recent turn whose Edit tool is separated from its final assistant by > 2.5 MiB
        // (crossing the initial 2 MiB backward chunk boundary).
        writeln!(
            f,
            r#"{{"type":"user","timestamp":"2026-01-01T01:00:01Z","message":{{"role":"user","content":"last turn"}}}}"#
        )
        .unwrap();
        writeln!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-01-01T01:00:02Z","message":{{"role":"assistant","content":[{{"type":"tool_use","id":"e1","name":"Edit","input":{{"file_path":"/work/late.rs","old_string":"old","new_string":"new"}}}}],"stop_reason":"tool_use"}}}}"#
        )
        .unwrap();
        for i in 0..11 {
            writeln!(
                f,
                r#"{{"type":"user","isMeta":true,"timestamp":"2026-01-01T01:00:03Z","message":{{"role":"user","content":"gap-{i}:{pad}"}}}}"#
            )
            .unwrap();
        }
        writeln!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-01-01T01:00:04Z","message":{{"role":"assistant","content":[{{"type":"text","text":"late done"}}],"stop_reason":"end_turn"}}}}"#
        )
        .unwrap();
        drop(f);
        assert!(fs::metadata(&path).unwrap().len() > (34 << 20));

        let claude = crate::default_registry().get(ProviderId::Claude).unwrap();
        let tref = TranscriptRef {
            transcript_path: path.display().to_string(),
            cwd: "/work".into(),
            ..Default::default()
        };
        let env = EnvMap::new();

        // Page 1 (limit=1) must still carry the whole-turn diff_summary from >2.5 MiB earlier!
        let p1 = claude
            .fetch_history_page(&tref, None, 1, &env)
            .await
            .unwrap();
        assert_eq!(p1.entries.len(), 1);
        assert_eq!(p1.entries[0].text, "late done");
        assert!(p1.has_more);
        let summary = p1.entries[0]
            .diff_summary
            .as_ref()
            .expect("whole-turn diff summary must survive 2 MiB chunk boundary");
        assert_eq!(summary.file_count, 1);
        assert_eq!(summary.files[0].path, "late.rs");

        // Page backwards all the way past the 32 MiB boundary to Turn 0 at byte 0!
        let mut cursor = HistoryCursor::parse_source_id(&p1.entries[0].source_id).unwrap();
        let mut all = p1.entries;
        let mut has_more = p1.has_more;
        while has_more {
            let page = claude
                .fetch_history_page(&tref, Some(&cursor), 2, &env)
                .await
                .unwrap();
            assert!(!page.entries.is_empty());
            cursor = HistoryCursor::parse_source_id(&page.entries[0].source_id).unwrap();
            has_more = page.has_more;
            let mut next = page.entries;
            next.extend(all);
            all = next;
        }
        assert_eq!(all[0].text, "first turn");
        let early_done = all.iter().find(|e| e.text == "early done").unwrap();
        assert_eq!(
            early_done.diff_summary.as_ref().unwrap().files[0].path,
            "early.rs"
        );
    }

    #[tokio::test]
    #[ignore]
    async fn bench_real_large_jsonl() {
        use crate::{EnvMap, HistoryCursor, ProviderId, TranscriptRef};
        use std::collections::HashSet;
        use std::time::Instant;

        let path = std::env::var("AXON_BENCH_JSONL")
            .expect("set AXON_BENCH_JSONL to a >100 MB Claude JSONL path");
        let size = fs::metadata(&path).unwrap().len();
        assert!(size > 100_000_000, "expected >100 MB file, got {size}");

        let claude = crate::default_registry().get(ProviderId::Claude).unwrap();
        let tref = TranscriptRef {
            transcript_path: path.clone(),
            cwd: "/".into(),
            ..Default::default()
        };
        let env = EnvMap::new();

        let t0 = Instant::now();
        let p1 = claude
            .fetch_history_page(&tref, None, 50, &env)
            .await
            .unwrap();
        let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert!(!p1.entries.is_empty());

        let mut seen: HashSet<String> = HashSet::new();
        for e in &p1.entries {
            assert!(
                seen.insert(e.source_id.clone()),
                "duplicate source_id {}",
                e.source_id
            );
        }

        let mut cursor = HistoryCursor::parse_source_id(&p1.entries[0].source_id).unwrap();
        let mut has_more = p1.has_more;
        let mut page_ms = Vec::new();
        for _ in 0..10 {
            if !has_more {
                break;
            }
            let start = Instant::now();
            let page = claude
                .fetch_history_page(&tref, Some(&cursor), 50, &env)
                .await
                .unwrap();
            page_ms.push(start.elapsed().as_secs_f64() * 1000.0);
            assert!(!page.entries.is_empty());
            for e in &page.entries {
                assert!(
                    seen.insert(e.source_id.clone()),
                    "duplicate source_id {}",
                    e.source_id
                );
            }
            cursor = HistoryCursor::parse_source_id(&page.entries[0].source_id).unwrap();
            has_more = page.has_more;
        }
        let avg_ms = page_ms.iter().sum::<f64>() / page_ms.len().max(1) as f64;
        let min_ms = page_ms.iter().copied().fold(f64::INFINITY, f64::min);
        let max_ms = page_ms.iter().copied().fold(0.0_f64, f64::max);
        eprintln!(
            "BENCH file_bytes={size} ({:.1} MiB) page1_entries={} page1_ms={first_ms:.2} back_pages={} back_avg_ms={avg_ms:.2} back_min_ms={min_ms:.2} back_max_ms={max_ms:.2} unique_ids={}",
            size as f64 / (1024.0 * 1024.0),
            p1.entries.len(),
            page_ms.len(),
            seen.len()
        );
    }
}
