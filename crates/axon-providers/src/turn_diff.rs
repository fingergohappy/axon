//! Tool requests describe intended edits. Counts include changes beyond the
//! preview limits, and do not imply the agent successfully wrote the files.
use crate::{ChatEntry, DiffFile, DiffHunk, DiffLine, DiffSummary};
use regex::Regex;
use std::{collections::HashSet, path::Path, sync::LazyLock};

pub const MAX_TURN_DIFF_LINES_PER_FILE: usize = 120;
pub const MAX_TURN_DIFF_FILES: usize = 12;

#[derive(Clone, Copy, Debug)]
pub struct EditReplacement<'a> {
    pub old_text: &'a str,
    pub new_text: &'a str,
}

fn normalized(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

#[derive(Default)]
struct Preview {
    file: DiffFile,
    stored: usize,
    old: usize,
    new: usize,
}

impl Preview {
    fn new(path: &str, status: &str) -> Self {
        Self {
            file: DiffFile {
                path: path.trim().into(),
                status: status.into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn hunk(&mut self, header: &str, old: usize, new: usize) {
        self.old = old;
        self.new = new;
        if self.stored < MAX_TURN_DIFF_LINES_PER_FILE {
            if self.file.hunks.last().is_some_and(|h| h.lines.is_empty()) {
                self.file.hunks.pop();
            }
            self.file.hunks.push(DiffHunk {
                header: header.into(),
                lines: vec![],
            });
        }
    }

    fn line(&mut self, prefix: char, text: &str) {
        let kind = match prefix {
            '+' => {
                self.file.additions += 1;
                "add"
            }
            '-' => {
                self.file.deletions += 1;
                "del"
            }
            ' ' => "ctx",
            _ => return,
        };
        if self.stored >= MAX_TURN_DIFF_LINES_PER_FILE {
            return;
        }
        if self.file.hunks.is_empty() {
            self.hunk("@@ -1 +1 @@", 1, 1);
        }
        self.file.hunks.last_mut().unwrap().lines.push(DiffLine {
            kind: kind.into(),
            old_line: (prefix != '+').then_some(self.old),
            new_line: (prefix != '-').then_some(self.new),
            text: format!("{prefix}{text}"),
        });
        self.stored += 1;
        self.old = self.old.saturating_add(usize::from(prefix != '+'));
        self.new = self.new.saturating_add(usize::from(prefix != '-'));
    }

    fn replacement(&mut self, a: &[&str], b: &[&str]) {
        let prefix = a.iter().zip(b).take_while(|(x, y)| x == y).count();
        let suffix = a[prefix..]
            .iter()
            .rev()
            .zip(b[prefix..].iter().rev())
            .take_while(|(x, y)| x == y)
            .count();
        let old = &a[prefix..a.len() - suffix];
        let new = &b[prefix..b.len() - suffix];
        if old.is_empty() && new.is_empty() {
            return;
        }
        let start = prefix.saturating_sub(2);
        let context = prefix - start + suffix.min(2);
        let n = start + 1;
        self.hunk(
            &format!(
                "@@ -{n},{} +{n},{} @@",
                context + old.len(),
                context + new.len()
            ),
            n,
            n,
        );
        for line in &a[start..prefix] {
            self.line(' ', line);
        }
        self.middle(old, new);
        for line in a[a.len() - suffix..].iter().take(2) {
            self.line(' ', line);
        }
    }

    // Longest common subsequence for small snippets. Bound quadratic work on
    // large replacements by treating the changed middle as a single block.
    fn middle(&mut self, a: &[&str], b: &[&str]) {
        let (m, n) = (a.len(), b.len());
        let (mut i, mut j) = (0, 0);
        if m > 0 && n > 0 && m.saturating_mul(n) <= 40_000 {
            let at = |i: usize, j: usize| i * (n + 1) + j;
            let mut lengths = vec![0; (m + 1) * (n + 1)];
            for i in (0..m).rev() {
                for j in (0..n).rev() {
                    lengths[at(i, j)] = if a[i] == b[j] {
                        lengths[at(i + 1, j + 1)] + 1
                    } else {
                        lengths[at(i + 1, j)].max(lengths[at(i, j + 1)])
                    };
                }
            }
            while i < m && j < n {
                if a[i] == b[j] {
                    self.line(' ', a[i]);
                    i += 1;
                    j += 1;
                } else if lengths[at(i + 1, j)] >= lengths[at(i, j + 1)] {
                    self.line('-', a[i]);
                    i += 1;
                } else {
                    self.line('+', b[j]);
                    j += 1;
                }
            }
        }
        for line in &a[i..] {
            self.line('-', line);
        }
        for line in &b[j..] {
            self.line('+', line);
        }
    }
}

pub fn build_edit_diff_file(path: &str, edits: &[EditReplacement<'_>]) -> Option<DiffFile> {
    let mut preview = Preview::new(path, "modified");
    if preview.file.path.is_empty() {
        return None;
    }
    for edit in edits {
        preview.replacement(
            &normalized(edit.old_text).lines().collect::<Vec<_>>(),
            &normalized(edit.new_text).lines().collect::<Vec<_>>(),
        );
    }
    (preview.stored > 0).then_some(preview.file)
}

pub fn build_write_diff_file(path: &str, content: &str, append: bool) -> Option<DiffFile> {
    let mut preview = Preview::new(path, if append { "modified" } else { "added" });
    if preview.file.path.is_empty() {
        return None;
    }
    let content = normalized(content);
    let len = content.lines().count();
    if len > 0 {
        preview.hunk(&format!("@@ -0,0 +1,{len} @@"), 0, 1);
        for line in content.lines() {
            preview.line('+', line);
        }
    }
    Some(preview.file)
}

fn patch_path<'a>(s: &'a str, prefix: &str) -> &'a str {
    let raw = s.split('\t').next().unwrap_or_default().trim();
    raw.strip_prefix(prefix).unwrap_or(raw)
}

pub fn parse_apply_patch(patch: &str) -> Vec<DiffFile> {
    static HEADER: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@").unwrap());
    let raw = normalized(patch);
    let codex = raw.lines().any(|s| {
        s.starts_with("*** Update File:")
            || s.starts_with("*** Add File:")
            || s.starts_with("*** Delete File:")
    });
    let mut files = vec![];
    let mut current = Preview::default();
    let mut pending_git_header = false;
    let mut in_hunk = false;
    let mut remaining = (0usize, 0usize);
    let mut lines = raw.lines().peekable();
    let flush = |cur: &mut Preview, files: &mut Vec<DiffFile>| {
        let mut file = std::mem::take(cur).file;
        if !file.path.is_empty() {
            file.hunks.retain(|h| !h.lines.is_empty());
            files.push(file);
        }
    };
    while let Some(line) = lines.next() {
        if codex {
            if line.starts_with("*** End Patch") {
                flush(&mut current, &mut files);
                continue;
            }
            if let Some((path, status)) = [
                ("*** Update File:", "modified"),
                ("*** Add File:", "added"),
                ("*** Delete File:", "deleted"),
            ]
            .into_iter()
            .find_map(|(p, s)| Some((line.strip_prefix(p)?, s)))
            {
                flush(&mut current, &mut files);
                current = Preview::new(path, status);
                continue;
            }
            if let Some(dest) = line.strip_prefix("*** Move to:")
                && !current.file.path.is_empty()
                && !dest.trim().is_empty()
            {
                current.file.status = "renamed".into();
                current.file.path = dest.trim().into();
            }
        } else if let Some((_, path)) = line
            .strip_prefix("diff --git a/")
            .and_then(|s| s.split_once(" b/"))
        {
            flush(&mut current, &mut files);
            current = Preview::new(path, "modified");
            pending_git_header = true;
            in_hunk = false;
            continue;
        } else if !in_hunk {
            if let Some(old) = line.strip_prefix("--- ")
                && let Some(new) = lines.peek().and_then(|s| s.strip_prefix("+++ "))
            {
                let old = patch_path(old, "a/");
                let new = patch_path(new, "b/");
                // Only the first ---/+++ pair completes an existing Git header.
                // A plain pair always starts a file, even after an empty one.
                if !pending_git_header {
                    flush(&mut current, &mut files);
                }
                pending_git_header = false;
                if new == "/dev/null" {
                    current = Preview::new(old, "deleted");
                } else if old == "/dev/null" {
                    current = Preview::new(new, "added");
                } else if current.file.path.is_empty() {
                    current = Preview::new(new, "modified");
                }
                lines.next();
                continue;
            }
            if line.starts_with("new file mode ") {
                current.file.status = "added".into();
            }
            if line.starts_with("deleted file mode ") {
                current.file.status = "deleted".into();
            }
            if let Some(dest) = line.strip_prefix("rename to ")
                && !current.file.path.is_empty()
            {
                current.file.status = "renamed".into();
                current.file.path = dest.trim().into();
            }
        }
        if current.file.path.is_empty() {
            continue;
        }
        if line.starts_with("@@") {
            if let Some(m) = HEADER.captures(line) {
                pending_git_header = false;
                let number = |i| {
                    m.get(i)
                        .and_then(|v| v.as_str().parse::<usize>().ok())
                        .unwrap_or(1)
                };
                remaining = (number(2), number(4));
                current.hunk(line, number(1), number(3));
                in_hunk = remaining != (0, 0);
            } else if codex {
                current.hunk(line, current.old.max(1), current.new.max(1));
            }
            continue;
        }
        if (codex || in_hunk)
            && let Some(prefix @ ('+' | '-' | ' ')) = line.chars().next()
        {
            current.line(prefix, &line[1..]);
            remaining.0 = remaining.0.saturating_sub(usize::from(prefix != '+'));
            remaining.1 = remaining.1.saturating_sub(usize::from(prefix != '-'));
            in_hunk = remaining != (0, 0);
        }
    }
    flush(&mut current, &mut files);
    files
}

/// Keep this accumulator across incremental polls for a single session.
#[derive(Default, Debug, Clone)]
pub struct TurnDiffAccumulator {
    paths: HashSet<String>,
    files: Vec<DiffFile>,
    additions: usize,
    deletions: usize,
}

impl TurnDiffAccumulator {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    pub fn add(&mut self, files: &[DiffFile]) {
        for f in files {
            let path = f.path.trim();
            if path.is_empty() {
                continue;
            }
            self.additions += f.additions;
            self.deletions += f.deletions;
            if self.paths.insert(path.to_owned()) && self.files.len() < MAX_TURN_DIFF_FILES {
                self.files.push(DiffFile {
                    path: path.into(),
                    status: if f.status.is_empty() {
                        "modified".into()
                    } else {
                        f.status.clone()
                    },
                    ..Default::default()
                });
            }
            let Some(file) = self.files.iter_mut().find(|file| file.path == path) else {
                continue;
            };
            file.additions += f.additions;
            file.deletions += f.deletions;
            if f.status == "deleted" {
                file.status = "deleted".into();
            }
            let mut left = MAX_TURN_DIFF_LINES_PER_FILE
                - file.hunks.iter().map(|h| h.lines.len()).sum::<usize>();
            for h in &f.hunks {
                if left == 0 {
                    break;
                }
                let n = h.lines.len().min(left);
                if n > 0 {
                    file.hunks.push(DiffHunk {
                        header: h.header.clone(),
                        lines: h.lines[..n].to_vec(),
                    });
                    left -= n;
                }
            }
        }
    }

    pub fn build(&self, cwd: &str) -> Option<DiffSummary> {
        let mut files = self.files.clone();
        for f in &mut files {
            let path = Path::new(&f.path);
            if path.is_absolute()
                && !cwd.trim().is_empty()
                && let Ok(rel) = path.strip_prefix(cwd.trim())
                && !rel.as_os_str().is_empty()
                && !rel
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
            {
                f.path = rel.to_string_lossy().into_owned();
            }
        }
        let first = &files.first()?.path;
        let mut summary = Path::new(first)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(first)
            .to_owned();
        let file_count = self.paths.len();
        if file_count > 1 {
            summary.push_str(&format!(" 等 {file_count} 个文件"));
        }
        Some(DiffSummary {
            summary,
            file_count,
            files,
            additions: self.additions,
            deletions: self.deletions,
        })
    }

    pub fn push(&mut self, entry: &mut ChatEntry, cwd: &str) {
        match entry.role.as_str() {
            "user" => self.reset(),
            "tool" => self.add(&entry.tool_diffs),
            "assistant" if entry.is_final != Some(false) => {
                if entry.diff_summary.is_none() {
                    entry.diff_summary = self.build(cwd);
                }
                self.reset();
            }
            _ => {}
        }
    }
}

pub fn attach_summaries(entries: &mut [ChatEntry], cwd: &str) {
    let mut acc = TurnDiffAccumulator::new();
    for entry in entries {
        acc.push(entry, cwd);
    }
}

/// Always collect before slicing. Even limit=1 can include a whole turn's diff.
pub(crate) fn history(mut entries: Vec<ChatEntry>, cwd: &str, limit: usize) -> Vec<ChatEntry> {
    attach_summaries(&mut entries, cwd);
    let keep = if limit == 0 { 20 } else { limit };
    entries.drain(..entries.len().saturating_sub(keep));
    entries
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replacement_keeps_context_and_counts_noncontiguous_changes() {
        let edit = EditReplacement {
            old_text: "skip\r\n1\r2\na\n  stable\nb\n3\n4\nlast",
            new_text: "skip\n1\n2\nA\n  stable\nB\n3\n4\nlast\n",
        };
        let file = build_edit_diff_file("demo", &[edit]).unwrap();
        assert_eq!((file.additions, file.deletions), (2, 2));
        let h = &file.hunks[0];
        assert_eq!(h.header, "@@ -2,7 +2,7 @@");
        assert_eq!(
            h.lines.iter().map(|l| l.text.as_str()).collect::<Vec<_>>(),
            [" 1", " 2", "-a", "+A", "   stable", "-b", "+B", " 3", " 4"]
        );
        assert_eq!(
            (h.lines[4].old_line, h.lines[4].new_line),
            (Some(5), Some(5))
        );
        assert!(
            build_edit_diff_file(
                "demo",
                &[EditReplacement {
                    old_text: "x",
                    new_text: "x\n"
                }]
            )
            .is_none()
        );
        assert!(build_write_diff_file(" ", "demo", false).is_none());
        assert_eq!(
            build_write_diff_file("demo", "", false).unwrap().status,
            "added"
        );
        assert_eq!(
            build_write_diff_file("demo", "\n", true).unwrap().additions,
            1
        );
    }

    #[test]
    fn codex_patch_tracks_moves_additions_deletions_and_large_previews() {
        let patch = format!(
            "*** Begin Patch\n*** Update File: a\n*** Move to: b\n@@\n line\n-old\n+new\n*** Add File: c\n{}*** Delete File: d\n*** End Patch\n",
            "+content\n".repeat(125)
        );
        let files = parse_apply_patch(&patch);
        assert_eq!(files.len(), 3);
        assert_eq!(files[0].path, "b");
        assert_eq!(files[0].status, "renamed");
        assert_eq!(files[0].hunks[0].lines[1].old_line, Some(2));
        assert_eq!(files[1].additions, 125);
        assert_eq!(files[1].hunks[0].lines.len(), 120);
        assert_eq!(files[2].status, "deleted");
        assert!(files[2].hunks.is_empty());
        assert!(parse_apply_patch("ordinary text +123").is_empty());
    }

    #[test]
    fn unified_git_and_plain_patches_use_real_offsets_and_hunk_limits() {
        let files = parse_apply_patch(
            "diff --git a/file name b/file name\r\n--- a/file name\n+++ b/file name\n@@ -19 +21,2 @@ fn\n--- removed\n+++ added\n+line2\n@@ -26,1 +29 @@\n ctx\ndiff --git a/x b/x\ndeleted file mode 100644\n--- a/x\n+++ /dev/null\n@@ -1 +0,0 @@\n-delete\n",
        );
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].path, "file name");
        assert_eq!((files[0].additions, files[0].deletions), (2, 1));
        assert_eq!(files[0].hunks[0].lines[0].old_line, Some(19));
        assert_eq!(files[0].hunks[0].lines[2].new_line, Some(22));
        assert_eq!(files[0].hunks[1].lines[0].old_line, Some(26));
        assert_eq!(files[1].status, "deleted");
        let plain = parse_apply_patch(
            "--- /dev/null\n+++ new.txt\n@@ -0,0 +1 @@\n+x\n--- old.txt\n+++ new2.txt\n@@ -1 +1 @@\n-y\n+z",
        );
        assert_eq!(plain.len(), 2);
        assert_eq!(plain[0].status, "added");
        assert_eq!(plain[1].path, "new2.txt");
    }

    #[test]
    fn plain_headers_keep_empty_files_separate_from_the_next_hunk() {
        let files = parse_apply_patch(
            "--- /dev/null\n+++ empty.txt\n--- old.txt\n+++ /dev/null\n--- a.txt\n+++ a.txt\n@@ -1 +1 @@\n-old\n+new\n",
        );
        assert_eq!(files.len(), 3);
        assert_eq!(files[0].path, "empty.txt");
        assert_eq!(files[0].status, "added");
        assert!(files[0].hunks.is_empty());
        assert_eq!(files[1].path, "old.txt");
        assert_eq!(files[1].status, "deleted");
        assert!(files[1].hunks.is_empty());
        assert_eq!(files[2].path, "a.txt");
        assert_eq!((files[2].additions, files[2].deletions), (1, 1));
    }

    #[test]
    fn git_rename_keeps_its_header_and_zero_length_hunk_ends_immediately() {
        let files = parse_apply_patch(
            "diff --git a/before b/after\nrename from before\nrename to after\n--- a/before\n+++ b/after\n@@ -0,0 +0,0 @@\n--- x\n+++ x\n@@ -1 +1 @@\n-a\n+b",
        );
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].status, "renamed");
        assert_eq!(files[0].path, "after");
        assert!(files[0].hunks.is_empty());
        assert_eq!(files[1].path, "x");
        assert_eq!((files[1].additions, files[1].deletions), (1, 1));
    }

    #[test]
    fn clipping_does_not_change_totals_or_turn_boundaries() {
        let mut acc = TurnDiffAccumulator::new();
        let file = build_write_diff_file("/work/src/a.rs", &"a\n".repeat(80), false).unwrap();
        acc.add(&[file.clone(), file]);
        for i in 0..13 {
            acc.add(&[build_write_diff_file(&i.to_string(), "line", false).unwrap()]);
        }
        let mut reply = ChatEntry {
            role: "assistant".into(),
            is_final: Some(false),
            ..Default::default()
        };
        acc.push(&mut reply, "/work");
        assert!(reply.diff_summary.is_none());
        reply.is_final = None;
        acc.push(&mut reply, "/work");
        let summary = reply.diff_summary.unwrap();
        assert_eq!(summary.summary, "a.rs 等 14 个文件");
        assert_eq!(
            (summary.file_count, summary.additions, summary.files.len()),
            (14, 173, 12)
        );
        assert_eq!(summary.files[0].path, "src/a.rs");
        assert_eq!(summary.files[0].hunks[1].lines.len(), 40);
        assert!(acc.build("").is_none());
        let old = "old\n".repeat(201);
        let new = "new\n".repeat(201);
        let file = build_edit_diff_file(
            "large",
            &[EditReplacement {
                old_text: &old,
                new_text: &new,
            }; 2],
        )
        .unwrap();
        assert_eq!((file.additions, file.deletions), (402, 402));
        assert_eq!(file.hunks.len(), 1);
        assert_eq!(file.hunks[0].lines.len(), 120);
        acc.add(&[file]);
        acc.push(
            &mut ChatEntry {
                role: "user".into(),
                ..Default::default()
            },
            "",
        );
        assert!(acc.build("").is_none());
    }
}
