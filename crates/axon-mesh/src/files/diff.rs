use std::{fs::File, io::Read, os::fd::AsRawFd, path::Path, process::Stdio, time::Duration};

use anyhow::{Context, Result};
use axon_proto::v1::{DiffFile, DiffHunk, DiffLine, ERR_PROVIDER_ERROR};
use axum::{
    Json,
    response::{IntoResponse, Response},
};
use serde_json::json;
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

use super::{error, regular};

const MAX_BYTES: usize = 2 << 20;
const MAX_FILES: usize = 128;
const MAX_LINES: usize = 10_000;
const MAX_UNTRACKED: usize = 256 << 10;

// All arguments are constants. The descriptor is still valid after fork and
// closes at exec. Do not inherit an ambient GIT_DIR, pager or external diff.
async fn git(dir: &File, args: &[&str], cap: usize) -> Result<Option<Vec<u8>>> {
    let mut cmd = Command::new("git");
    cmd.env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .args([
            "--no-pager",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.quotePath=false",
            "-c",
            "protocol.allow=never",
        ])
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0);
    let fd = dir.as_raw_fd();
    // SAFETY: fchdir is async-signal-safe. 'dir' remains borrowed until
    // spawn returns, and no Rust lock or path lookup runs in the child.
    unsafe {
        cmd.pre_exec(move || {
            if libc::fchdir(fd) == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
    }
    let mut child = cmd.spawn()?;
    let mut stdout = child
        .stdout
        .take()
        .context("missing git stdout")?
        .take((cap + 1) as u64);
    let mut data = Vec::new();
    stdout.read_to_end(&mut data).await?;
    if data.len() > cap {
        child.kill().await?;
        data.truncate(cap);
        if let Some(end) = data.iter().rposition(|b| *b == b'\n' || *b == 0) {
            data.truncate(end + 1);
        } else {
            data.clear();
        }
        return Ok(Some(data));
    }
    Ok(child.wait().await?.success().then_some(data))
}

pub(super) async fn compute(dir: File, session: String) -> Result<Response> {
    timeout(Duration::from_secs(8), inspect(dir, session))
        .await
        .map_err(|_| error(ERR_PROVIDER_ERROR, "git diff timed out"))?
}

async fn inspect(dir: File, session: String) -> Result<Response> {
    if git(&dir, &["rev-parse", "--is-inside-work-tree"], 128)
        .await?
        .as_deref()
        != Some(b"true\n")
    {
        return Ok(Json(json!({
            "sessionId": session, "isGitRepo": false, "branch": "",
            "files": [], "additions": 0, "deletions": 0,
        }))
        .into_response());
    }
    // --no-ext-diff and --no-textconv do not disable clean filters. A
    // configured clean/process driver could start a shell on a GET.
    if git(
        &dir,
        &[
            "config",
            "--name-only",
            "--get-regexp",
            r"^filter\..*\.(clean|process)$",
        ],
        4096,
    )
    .await?
    .is_some()
    {
        return Err(error(
            ERR_PROVIDER_ERROR,
            "repository requires an external clean filter",
        ));
    }
    let head = git(&dir, &["rev-parse", "--abbrev-ref", "HEAD"], 4096).await?;
    let branch = String::from_utf8_lossy(head.as_deref().unwrap_or(b"HEAD"))
        .trim()
        .to_owned();
    let mut args = vec![
        "diff",
        "--no-color",
        "--unified=3",
        "--no-ext-diff",
        "--no-textconv",
        "--ignore-submodules",
        "--relative",
        "--src-prefix=a/",
        "--dst-prefix=b/",
    ];
    args.push(if head.is_some() { "HEAD" } else { "--cached" });
    args.extend(["--", "."]);
    let patch = git(&dir, &args, MAX_BYTES)
        .await?
        .ok_or_else(|| error(ERR_PROVIDER_ERROR, "git diff failed"))?;
    let paths = git(
        &dir,
        &[
            "ls-files",
            "-z",
            "--others",
            "--exclude-standard",
            "--",
            ".",
        ],
        MAX_BYTES,
    )
    .await?
    .unwrap_or_default();
    tokio::task::spawn_blocking(move || {
        let mut files = parse(&String::from_utf8_lossy(&patch));
        untracked(&dir, &paths, &mut files, MAX_BYTES - patch.len());
        let additions = files.iter().map(|f| f.additions).sum::<usize>();
        let deletions = files.iter().map(|f| f.deletions).sum::<usize>();
        Ok(Json(json!({
            "sessionId": session, "isGitRepo": true, "branch": branch,
            "files": files, "additions": additions, "deletions": deletions,
        }))
        .into_response())
    })
    .await?
}

fn untracked(dir: &File, paths: &[u8], files: &mut Vec<DiffFile>, mut bytes: usize) {
    let mut budget = MAX_LINES.saturating_sub(
        files
            .iter()
            .flat_map(|f| &f.hunks)
            .map(|h| h.lines.len())
            .sum(),
    );
    for name in paths.split_inclusive(|b| *b == 0).take(MAX_FILES * 4) {
        if files.len() >= MAX_FILES || budget == 0 || bytes == 0 {
            break;
        }
        let Some(Ok(name)) = name.strip_suffix(&[0]).map(std::str::from_utf8) else {
            continue;
        };
        let Ok(file) = regular(dir, Path::new(name)) else {
            continue;
        };
        let cap = MAX_UNTRACKED.min(bytes);
        if !file.metadata().is_ok_and(|m| m.len() <= cap as u64) {
            continue;
        }
        let mut data = Vec::new();
        if file.take((cap + 1) as u64).read_to_end(&mut data).is_err() || data.len() > cap {
            continue;
        }
        bytes -= data.len();
        let Ok(content) = std::str::from_utf8(&data) else {
            continue;
        };
        if content.contains('\0') {
            continue;
        }
        let lines: Vec<_> = content
            .lines()
            .take(budget)
            .enumerate()
            .map(|(i, s)| DiffLine {
                kind: "add".into(),
                old_line: None,
                new_line: Some(i + 1),
                text: format!("+{s}"),
            })
            .collect();
        budget -= lines.len();
        let mut file = DiffFile {
            path: name.into(),
            status: "added".into(),
            additions: lines.len(),
            ..DiffFile::default()
        };
        if !lines.is_empty() {
            file.hunks.push(DiffHunk {
                header: format!("@@ -0,0 +1,{} @@", lines.len()),
                lines,
            });
        }
        files.push(file);
    }
}

fn parse(patch: &str) -> Vec<DiffFile> {
    let mut files = Vec::new();
    let (mut old, mut new) = (0, 0);
    for line in patch.lines().take(MAX_LINES) {
        if let Some(header) = line.strip_prefix("diff --git ") {
            if files.len() == MAX_FILES {
                break;
            }
            let path = header.split_once(" b/").map_or(header, |(_, path)| path);
            files.push(DiffFile {
                path: path.into(),
                status: "modified".into(),
                ..DiffFile::default()
            });
            continue;
        }
        let Some(file) = files.last_mut() else {
            continue;
        };
        if let Some(header) = line.strip_prefix("@@ -") {
            let Some((left, right)) = header.split_once(" +") else {
                continue;
            };
            let number = |s: &str| s.split([',', ' ']).next()?.parse::<usize>().ok();
            let (Some(a), Some(b)) = (number(left), number(right)) else {
                continue;
            };
            (old, new) = (a, b);
            file.hunks.push(DiffHunk {
                header: line.into(),
                lines: Vec::new(),
            });
            continue;
        }
        let Some(hunk) = file.hunks.last_mut() else {
            if line.starts_with("new file mode ") {
                file.status = "added".into();
            }
            if line.starts_with("deleted file mode ") {
                file.status = "deleted".into();
            }
            if let Some(name) = line.strip_prefix("rename to ") {
                file.status = "renamed".into();
                file.path = name.into();
            }
            if let Some(name) = line
                .strip_prefix("+++ b/")
                .or_else(|| line.strip_prefix("--- a/"))
            {
                file.path = name.trim_end_matches('\t').into();
            }
            continue;
        };
        let (kind, old_line, new_line) = match line.as_bytes().first() {
            Some(b'+') => {
                file.additions += 1;
                ("add", None, Some(new))
            }
            Some(b'-') => {
                file.deletions += 1;
                ("del", Some(old), None)
            }
            Some(b' ') => ("ctx", Some(old), Some(new)),
            _ => continue,
        };
        old += usize::from(old_line.is_some());
        new += usize::from(new_line.is_some());
        hunk.lines.push(DiffLine {
            kind: kind.into(),
            old_line,
            new_line,
            text: line.into(),
        });
    }
    files
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hunk_numbers_and_caps() {
        let patch = "diff --git a/test b/test\n@@ -5,2 +5,2 @@\n x\n-y\n+z\n";
        let files = parse(&patch.repeat(MAX_FILES + 1));
        assert_eq!(files.len(), MAX_FILES);
        let lines = &files[0].hunks[0].lines;
        assert_eq!((lines[1].old_line, lines[1].new_line), (Some(6), None));
        assert_eq!((lines[2].old_line, lines[2].new_line), (None, Some(6)));
        let files = parse(&format!("{patch}{}", "+x\n".repeat(MAX_LINES)));
        assert_eq!(files[0].hunks[0].lines.len(), MAX_LINES - 2);
    }
}
