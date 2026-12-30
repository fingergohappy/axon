use super::{field, first, home_dir};
use crate::{EnvMap, NativeSession, TranscriptRef};
use regex::Regex;
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    sync::LazyLock,
    time::SystemTime,
};

// A single Codex process can hold rollouts for both the main thread and its agents.
struct Meta {
    id: String,
    cwd: String,
    subagent: bool,
}

pub(crate) fn is_subagent_meta(payload: &Value) -> bool {
    !field(payload, "parent_thread_id").is_empty() || payload["source"].get("subagent").is_some()
}

fn metadata(path: &Path) -> Option<Meta> {
    let reader = BufReader::new(File::open(path).ok()?.take(1 << 20));
    for line in reader.lines().map_while(Result::ok).take(16) {
        let Ok(rec) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if rec["type"] == "session_meta" {
            let p = &rec["payload"];
            return Some(Meta {
                id: first(p, &["id", "session_id"]).into(),
                cwd: field(p, "cwd").into(),
                subagent: is_subagent_meta(p),
            });
        }
    }
    None
}

/// The subagent of that session that this file belongs to.
pub(super) fn subagent_of(path: &Path, session: &str) -> Option<String> {
    // The name tells it for nearly all, without a look into the file.
    let named = path.to_str().and_then(|p| ROLLOUT.captures(p));
    if session.is_empty() || named.is_some_and(|n| n[1].eq_ignore_ascii_case(session)) {
        return None;
    }
    let meta = metadata(path)?;
    (meta.subagent && !meta.id.eq_ignore_ascii_case(session)).then_some(meta.id)
}

// Newest date directories first. Do not follow links when searching a profile.
fn walk(dir: &Path, depth: u8, visit: &mut impl FnMut(PathBuf) -> bool) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(|e| std::cmp::Reverse(e.file_name()));
    for entry in entries {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() && depth > 0 {
            if walk(&entry.path(), depth - 1, visit) {
                return true;
            }
        } else if kind.is_file()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|s| s.starts_with("rollout-") && s.ends_with(".jsonl"))
            && visit(entry.path())
        {
            return true;
        }
    }
    false
}

fn by_id(root: &Path, id: &str) -> Option<PathBuf> {
    let suffix = format!("-{}.jsonl", id.to_ascii_lowercase());
    let mut found = None;
    walk(root, 4, &mut |path| {
        if path
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.to_ascii_lowercase().ends_with(&suffix))
            // A short suffix can also match the tail of an unrelated UUID.
            && (id.len() == 36 || metadata(&path).is_some_and(|m| m.id.eq_ignore_ascii_case(id)))
        {
            found = Some(path);
            return true;
        }
        false
    });
    found
}

fn by_cwd(root: &Path, cwd: &str) -> Option<(PathBuf, String)> {
    if cwd.trim().is_empty() {
        return None;
    }
    let mut candidates = Vec::new();
    walk(root, 4, &mut |path| {
        if let Ok(time) = path.metadata().and_then(|m| m.modified()) {
            candidates.push((std::cmp::Reverse(time), path));
        }
        candidates.len() >= 400
    });
    candidates.sort_by_key(|c| c.0);
    candidates.into_iter().find_map(|(_, path)| {
        let meta = metadata(&path)?;
        (!meta.subagent && meta.cwd == cwd).then_some((path, meta.id))
    })
}

/// See `AgentProvider::own_transcript`. Empty if it is not found.
pub(super) fn own_file(r: &TranscriptRef, env: &EnvMap) -> Option<PathBuf> {
    if !ROLLOUT.is_match(&r.transcript_path) {
        return None;
    }
    subagent_of(Path::new(&r.transcript_path), &r.session_id)?;
    let root = super::profile(&r.transcript_path, env)?.join("sessions");
    Some(by_id(&root, &r.session_id).unwrap_or_default())
}

pub(super) fn resolve(r: &TranscriptRef, env: &EnvMap, strict: bool) -> Option<PathBuf> {
    let own = own_file(r, env);
    let path = own.as_deref().unwrap_or(Path::new(&r.transcript_path));
    if path.is_file() {
        return Some(path.to_owned());
    }
    let root = home_dir(env)?.join("sessions");
    if !r.session_id.is_empty() {
        return by_id(&root, &r.session_id);
    }
    if strict || !r.transcript_path.is_empty() {
        return None;
    }
    by_cwd(&root, &r.cwd).map(|(p, _)| p)
}

static ROLLOUT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)/sessions/\d{4}/\d{2}/\d{2}/rollout-.*-([a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12})\.jsonl$").unwrap()
});
static LOCK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)/thread-writer-locks/([a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12})\.lock$")
        .unwrap()
});

/// The sessions of the user that a process holds. It keeps those it has left
/// with `/new`, and cannot be seen to have come back to one.
pub(super) fn held(files: &[PathBuf]) -> Vec<String> {
    let (mut held, mut subagents) = (Vec::new(), Vec::new());
    for path in files {
        let Some(s) = path.to_str() else { continue };
        if let Some(caps) = ROLLOUT.captures(s) {
            match metadata(path).is_some_and(|m| m.subagent) {
                true => subagents.push(caps[1].to_owned()),
                false => held.push(caps[1].to_owned()),
            }
        } else if let Some(caps) = LOCK.captures(s) {
            held.push(caps[1].to_owned());
        }
    }
    held.retain(|id| !subagents.contains(id));
    held
}

fn file_of<'a>(files: &'a [PathBuf], id: &str) -> Option<&'a Path> {
    files.iter().map(PathBuf::as_path).find(|path| {
        let caps = path.to_str().and_then(|s| ROLLOUT.captures(s));
        caps.is_some_and(|caps| caps[1].eq_ignore_ascii_case(id))
    })
}

pub(super) fn find_held(files: &[PathBuf], id: &str) -> Option<NativeSession> {
    if !held(files).iter().any(|held| held.eq_ignore_ascii_case(id)) {
        return None;
    }
    let file = file_of(files, id).map(|path| path.display().to_string());
    Some(NativeSession {
        session_id: id.into(),
        transcript_path: file.unwrap_or_default(),
    })
}

/// The latest conversation that has only a lock, and when that was created.
/// The first prompt gives it a file.
pub(super) fn without_prompt(files: &[PathBuf]) -> Option<(String, SystemTime)> {
    let locks = files.iter().filter_map(|path| {
        let id = LOCK.captures(path.to_str()?)?[1].to_owned();
        let began = path.metadata().ok()?.modified().ok()?;
        (file_of(files, &id).is_none()).then_some((path, id, began))
    });
    let (lock, id, began) = locks.max_by_key(|(.., began)| *began)?;
    // It may be an earlier one, or an agent of this one, whose file is closed.
    let home = lock.parent()?.parent()?;
    by_id(&home.join("sessions"), &id)
        .is_none()
        .then_some((id, began))
}

pub(super) fn native(
    files: Vec<PathBuf>,
    cwd: &str,
    fallback: bool,
    env: &EnvMap,
) -> Option<NativeSession> {
    // Codex refuses to resume a subagent, so none of them is the conversation of the user.
    let is_subagent = |path: &Path| metadata(path).is_some_and(|m| m.subagent);
    for path in &files {
        if let Some(s) = path.to_str()
            && let Some(caps) = ROLLOUT.captures(s)
            && path.is_file()
            && !is_subagent(path)
        {
            return Some(NativeSession {
                session_id: caps[1].into(),
                transcript_path: s.into(),
            });
        }
    }
    for path in &files {
        let Some(caps) = path.to_str().and_then(|s| LOCK.captures(s)) else {
            continue;
        };
        let session_id = caps[1].to_owned();
        // A profile inferred from the actual lock may differ from the daemon's.
        let rollout = path
            .parent()
            .and_then(Path::parent)
            .and_then(|p| by_id(&p.join("sessions"), &session_id))
            .or_else(|| by_id(&home_dir(env)?.join("sessions"), &session_id));
        if rollout.as_deref().is_some_and(is_subagent) {
            continue;
        }
        return Some(NativeSession {
            session_id,
            transcript_path: rollout.map(|p| p.display().to_string()).unwrap_or_default(),
        });
    }
    if !fallback {
        return None;
    }
    let (path, session_id) = by_cwd(&home_dir(env)?.join("sessions"), cwd)?;
    Some(NativeSession {
        session_id,
        transcript_path: path.display().to_string(),
    })
}
