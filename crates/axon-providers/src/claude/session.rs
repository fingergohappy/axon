use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};

use super::field;
use crate::{
    EnvMap, NativeSession, OwnState, OwnStatus, TranscriptRef, expand_tilde, get_env, user_home,
};

pub(super) fn sorted_paths(root: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<_> = fs::read_dir(root)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .collect();
    paths.sort();
    paths
}

fn custom_dir(env: &EnvMap) -> Option<PathBuf> {
    let custom = get_env(env, "CLAUDE_CONFIG_DIR").trim();
    if custom.is_empty()
        || ((custom == "~" || custom.starts_with("~/")) && user_home(env).is_empty())
    {
        return None;
    }
    std::path::absolute(expand_tilde(custom, user_home(env))).ok()
}

fn home(env: &EnvMap) -> Option<&Path> {
    let h = user_home(env);
    (!h.is_empty()).then(|| Path::new(h))
}

/// Include the default directory even before setup has created it. Ignore backups
/// and inactive .claude-* directories without either Claude settings file.
pub fn resolve_config_dirs(env: &EnvMap) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(h) = home(env) {
        dirs.push(h.join(".claude"));
    }
    dirs.extend(custom_dir(env));
    if let Some(h) = home(env) {
        dirs.extend(sorted_paths(h).into_iter().filter(|path| {
            path.file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix(".claude-"))
                .is_some_and(|suffix| !suffix.is_empty())
                && (path.join("settings.json").is_file() || path.join(".claude.json").is_file())
        }));
    }
    let mut seen = HashSet::new();
    dirs.retain(|dir| seen.insert(dir.canonicalize().unwrap_or_else(|_| dir.clone())));
    dirs
}

pub(super) fn config_for(transcript: &str, env: &EnvMap) -> Option<PathBuf> {
    Path::new(transcript)
        .ancestors()
        .skip(2)
        .take(6)
        .find(|path| path.ends_with("projects"))
        .and_then(Path::parent)
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_owned)
        .or_else(|| custom_dir(env))
        .or_else(|| home(env).map(|h| h.join(".claude")))
}

fn slug(cwd: &str) -> String {
    cwd.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

// Match exact cwd first across all profiles, then the same session in a different cwd.
fn by_id(dirs: &[PathBuf], slug: &str, id: &str) -> Option<PathBuf> {
    if id.is_empty() || id.contains('/') {
        return None;
    }
    let name = format!("{id}.jsonl");
    if !matches!(slug, "" | "." | "..") {
        for dir in dirs {
            let path = dir.join("projects").join(slug).join(&name);
            if path.is_file() {
                return Some(path);
            }
        }
    }
    dirs.iter()
        .flat_map(|dir| sorted_paths(&dir.join("projects")))
        .map(|project| project.join(&name))
        .find(|path| path.is_file())
}

fn newest(env: &EnvMap, cwd: &str) -> Option<PathBuf> {
    if cwd.is_empty() {
        return None;
    }
    let slug = slug(cwd);
    resolve_config_dirs(env)
        .into_iter()
        .flat_map(|dir| sorted_paths(&dir.join("projects").join(&slug)))
        .filter(|p| p.extension().is_some_and(|ext| ext == "jsonl") && p.is_file())
        .max_by_key(|p| p.metadata().and_then(|m| m.modified()).ok())
}

pub(super) fn resolve(r: &TranscriptRef, env: &EnvMap, strict: bool) -> Option<PathBuf> {
    if Path::new(&r.transcript_path).is_file() {
        return Some(r.transcript_path.clone().into());
    }
    if !r.session_id.is_empty() {
        return by_id(&resolve_config_dirs(env), &slug(&r.cwd), &r.session_id);
    }
    if strict || !r.transcript_path.is_empty() {
        return None;
    }
    newest(env, &r.cwd)
}

fn valid_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
}

fn from_metadata(pid: u32, start: Option<u64>, dirs: &[PathBuf]) -> Option<NativeSession> {
    for dir in dirs {
        let meta = super::read_json(&dir.join("sessions").join(format!("{pid}.json")));
        let id = field(&meta, "sessionId");
        if !valid_id(id) || !(meta["pid"].is_null() || meta["pid"] == pid) {
            continue;
        }
        if is_of(&meta, start) == Some(false) {
            continue;
        }
        let path = by_id(std::slice::from_ref(dir), &slug(field(&meta, "cwd")), id);
        return Some(NativeSession {
            session_id: id.to_owned(),
            transcript_path: path
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default(),
        });
    }
    None
}

fn from_open_files(dirs: &[PathBuf], files: Vec<PathBuf>) -> Option<NativeSession> {
    for path in files {
        let Some((_, suffix)) = path.to_str().and_then(|s| s.rsplit_once("/claude-")) else {
            continue;
        };
        let mut parts = suffix.split('/');
        if let (Some(uid), Some(slug), Some(id), Some("tasks")) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && uid.parse::<u32>().is_ok()
            && valid_id(id)
            && let Some(path) = by_id(dirs, slug, id)
        {
            return Some(NativeSession {
                session_id: id.to_owned(),
                transcript_path: path.to_string_lossy().into_owned(),
            });
        }
    }
    None
}

fn proc_start(pid: u32, env: &EnvMap) -> Option<u64> {
    let Some(root) = env.get("AXON_PROC_ROOT") else {
        return axon_mux::proc::read_start_time(pid);
    };
    // Linux stat comm may itself contain spaces and ')'. Start time is field 22.
    let bytes = fs::read(Path::new(root).join(pid.to_string()).join("stat")).ok()?;
    let end = bytes.iter().rposition(|&b| b == b')')?;
    std::str::from_utf8(&bytes[end + 1..])
        .ok()?
        .split_ascii_whitespace()
        .nth(19)?
        .parse()
        .ok()
}

/// What Claude has noted in `sessions/<pid>.json`, about 0.1 s after the fact.
/// The question about the folder comes before the file exists.
pub(super) async fn own_state(pid: u32, transcript: &str, env: &EnvMap) -> Option<OwnState> {
    let start = proc_start(pid, env)?;
    let its_own = config_of(pid, start, env).await;
    let (transcript, env) = (transcript.to_owned(), env.clone());
    tokio::task::spawn_blocking(move || {
        let dirs = match its_own {
            Some(dir) => vec![dir],
            None => {
                let known = match transcript.is_empty() {
                    true => None,
                    false => config_for(&transcript, &env),
                };
                known.into_iter().chain(resolve_config_dirs(&env)).collect()
            }
        };
        dirs.iter().find_map(|dir| {
            let meta = super::read_json(&dir.join("sessions").join(format!("{pid}.json")));
            // One without a stamp can be left from an earlier process.
            if meta["pid"] != pid || is_of(&meta, Some(start)) != Some(true) {
                return None;
            }
            let status = match field(&meta, "status") {
                // A command that it has started goes on in the background.
                "idle" | "shell" => OwnStatus::Idle,
                "busy" => OwnStatus::Busy,
                "waiting" => OwnStatus::Waiting,
                _ => return None,
            };
            let since = meta["statusUpdatedAt"].as_u64()?;
            Some(OwnState {
                session_id: field(&meta, "sessionId").to_owned(),
                status,
                since: std::time::UNIX_EPOCH + std::time::Duration::from_millis(since),
            })
        })
    })
    .await
    .ok()?
}

/// Whether the file is of the process that was started then. None if that
/// cannot be told.
///
/// On Linux Claude notes the clock ticks from `/proc`. On macOS it is what
/// `LC_ALL=C TZ=UTC ps -o lstart=` prints, while `start` is in microseconds.
/// Read in the program of 2.1.334, and compared for 251 processes of macOS.
fn is_of(meta: &serde_json::Value, start: Option<u64>) -> Option<bool> {
    let (stamped, start) = (&meta["procStart"], start?);
    if let Some(ticks) = stamped.as_u64() {
        return Some(ticks == start);
    }
    let text = stamped.as_str()?.trim();
    if let Ok(ticks) = text.parse::<u64>() {
        return Some(ticks == start);
    }
    let date = chrono::NaiveDateTime::parse_from_str(text, "%a %b %e %H:%M:%S %Y").ok()?;
    let start = i64::try_from(start / 1_000_000).ok()?;
    Some(date.and_utc().timestamp() == start)
}

/// The directory that this process uses, which does not change while it runs.
/// On macOS a program has to be started to find out, and this is asked often.
async fn config_of(pid: u32, start: u64, env: &EnvMap) -> Option<PathBuf> {
    static KNOWN: Mutex<BTreeMap<(u32, u64), PathBuf>> = Mutex::new(BTreeMap::new());
    if cfg!(not(target_os = "macos")) {
        return process_config(pid, env).await;
    }
    if let Some(dir) = KNOWN.lock().unwrap().get(&(pid, start)) {
        return Some(dir.clone());
    }
    let dir = process_config(pid, env).await?;
    let mut known = KNOWN.lock().unwrap();
    if known.len() >= 256 {
        known.clear();
    }
    known.insert((pid, start), dir.clone());
    Some(dir)
}

async fn process_config(pid: u32, env: &EnvMap) -> Option<PathBuf> {
    #[cfg(target_os = "macos")]
    if !env.contains_key("AXON_PROC_ROOT") {
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::process::Command::new("/bin/ps")
                .env_clear()
                .envs(env)
                .args(["eww", "-p", &pid.to_string(), "-o", "command="])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .ok()?
        .ok()?;
        if !output.status.success() {
            return None;
        }
        return parse_ps_config(&String::from_utf8_lossy(&output.stdout), env);
    }
    let root = env.get("AXON_PROC_ROOT").map_or("/proc", String::as_str);
    let bytes = tokio::fs::read(Path::new(root).join(pid.to_string()).join("environ"))
        .await
        .ok()?;
    let fields = bytes
        .split(|&b| b == 0)
        .filter_map(|item| std::str::from_utf8(item).ok());
    config_from_fields(fields, env)
}

#[cfg(any(target_os = "macos", test))]
fn parse_ps_config(stdout: &str, env: &EnvMap) -> Option<PathBuf> {
    // BSD ps joins fields with spaces. Split at the next assignment so that
    // ordinary spaces inside a profile path survive.
    static KEY: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"(?:^|\s)[A-Za-z_][A-Za-z0-9_]*=").unwrap());
    let mut keys = KEY.find_iter(stdout).peekable();
    keys.peek()?;
    let fields = std::iter::from_fn(|| {
        let start = keys.next()?.start();
        let end = keys.peek().map_or(stdout.len(), |m| m.start());
        Some(stdout[start..end].trim())
    });
    config_from_fields(fields, env)
}

fn config_from_fields<'a>(fields: impl Iterator<Item = &'a str>, env: &EnvMap) -> Option<PathBuf> {
    let (mut target_home, mut custom) = ("", "");
    for field in fields {
        match field.split_once('=') {
            Some(("HOME", value)) => target_home = value.trim(),
            Some(("CLAUDE_CONFIG_DIR", value)) => custom = value.trim(),
            _ => {}
        }
    }
    // Respect the caller's HOME even if the PID belongs to another account.
    if !target_home.is_empty() && Path::new(target_home) != Path::new(user_home(env)) {
        return None;
    }
    if custom.is_empty() {
        return home(env).map(|h| h.join(".claude"));
    }
    if !Path::new(custom).is_absolute() && custom != "~" && !custom.starts_with("~/") {
        return None;
    }
    let mut local = EnvMap::from([("HOME".into(), user_home(env).into())]);
    local.insert("CLAUDE_CONFIG_DIR".into(), custom.into());
    custom_dir(&local)
}

pub(super) async fn native(
    pid: u32,
    cwd: &str,
    fallback: bool,
    env: &EnvMap,
) -> Option<NativeSession> {
    if pid > 1 {
        let profile = process_config(pid, env).await;
        let injected = env.clone();
        let (session, dirs) = tokio::task::spawn_blocking(move || {
            let dirs = if let Some(profile) = profile {
                vec![profile]
            } else {
                let mut dirs = resolve_config_dirs(&injected);
                if let Some(custom) = custom_dir(&injected) {
                    dirs.sort_by_key(|d| d != &custom)
                }
                dirs
            };
            (from_metadata(pid, proc_start(pid, &injected), &dirs), dirs)
        })
        .await
        .ok()?;
        if session.is_some() {
            return session;
        }
        if let Some(files) = crate::open_files(pid, env).await
            && let Some(session) =
                tokio::task::spawn_blocking(move || from_open_files(&dirs, files))
                    .await
                    .ok()
                    .flatten()
        {
            return Some(session);
        }
    }
    if !fallback {
        return None;
    }
    let (env, cwd) = (env.clone(), cwd.to_owned());
    let path = tokio::task::spawn_blocking(move || newest(&env, &cwd))
        .await
        .ok()??;
    let session_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|stem| valid_id(stem))
        .unwrap_or_default()
        .to_owned();
    Some(NativeSession {
        session_id,
        transcript_path: path.to_string_lossy().into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_projects_path_uses_configured_profile() {
        let home = tempfile::tempdir().unwrap();
        let mut env = EnvMap::from([("HOME".into(), home.path().display().to_string())]);
        let path = "projects/demo/a.jsonl";
        assert_eq!(config_for(path, &env).unwrap(), home.path().join(".claude"));
        env.insert("CLAUDE_CONFIG_DIR".into(), "~/other".into());
        assert_eq!(config_for(path, &env).unwrap(), home.path().join("other"));
    }

    #[test]
    fn ps_extracts_process_profile_or_default() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let env = EnvMap::from([
            ("HOME".into(), root.display().to_string()),
            ("CLAUDE_CONFIG_DIR".into(), "~/daemon".into()),
        ]);
        let ps = format!("claude --resume HOME={} SHELL=/bin/sh", root.display());
        assert_eq!(parse_ps_config(&ps, &env).unwrap(), root.join(".claude"));
        let ps = format!("{ps} CLAUDE_CONFIG_DIR=~/work profile TERM=xterm\n");
        assert_eq!(
            parse_ps_config(&ps, &env).unwrap(),
            root.join("work profile")
        );
        assert!(parse_ps_config("claude HOME=other CLAUDE_CONFIG_DIR=~/x", &env).is_none());
        assert!(parse_ps_config("claude --resume", &env).is_none());
    }

    #[tokio::test]
    async fn readable_process_environment_takes_priority_over_daemon_profile() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let proc_root = root.join("proc");
        let env = EnvMap::from([
            ("HOME".into(), root.display().to_string()),
            ("AXON_PROC_ROOT".into(), proc_root.display().to_string()),
            ("CLAUDE_CONFIG_DIR".into(), "~/daemon".into()),
        ]);
        let default_id = "11111111-1111-1111-1111-111111111111";
        let daemon_id = "22222222-2222-2222-2222-222222222222";
        for (profile, id) in [(".claude", default_id), ("daemon", daemon_id)] {
            let sessions = root.join(profile).join("sessions");
            fs::create_dir_all(&sessions).unwrap();
            fs::write(
                sessions.join("5555.json"),
                format!(r#"{{"pid":5555,"sessionId":"{id}"}}"#),
            )
            .unwrap();
        }
        let proc = proc_root.join("5555");
        fs::create_dir_all(&proc).unwrap();
        assert_eq!(
            native(5555, "", false, &env).await.unwrap().session_id,
            daemon_id
        );
        fs::write(proc.join("environ"), format!("HOME={}\0", root.display())).unwrap();
        assert_eq!(
            native(5555, "", false, &env).await.unwrap().session_id,
            default_id
        );
        fs::remove_file(root.join(".claude/sessions/5555.json")).unwrap();
        assert!(native(5555, "", false, &env).await.is_none());
    }

    #[test]
    fn a_stamp_is_in_ticks_or_a_date() {
        let is = |stamp, start| is_of(&serde_json::json!({"procStart": stamp}), start);
        use serde_json::json;
        assert_eq!(is(json!("111222"), Some(111222)), Some(true));
        assert_eq!(is(json!(111222), Some(111223)), Some(false));
        // 2026-12-27 15:12:05 UTC in microseconds.
        let start = 1_798_384_325_678_901;
        for (stamp, expected) in [
            ("Sun Dec 27 15:12:05 2026", Some(true)),
            ("Sun Dec 27 15:12:06 2026", Some(false)),
            ("", None),
            ("some day", None),
        ] {
            assert_eq!(is(json!(stamp), Some(start)), expected, "{stamp}");
        }
        assert_eq!(is(json!(null), Some(start)), None);
        assert_eq!(
            is(json!("Fri Jan  2 00:00:00 1970"), Some(86_400_000_000)),
            Some(true)
        );
        assert_eq!(is(json!("111222"), None), None);
    }

    #[tokio::test]
    async fn the_state_is_only_read_from_the_file_of_this_process() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let proc = root.join("proc/5555");
        fs::create_dir_all(&proc).unwrap();
        let env = EnvMap::from([
            ("HOME".into(), root.display().to_string()),
            (
                "AXON_PROC_ROOT".into(),
                root.join("proc").display().to_string(),
            ),
        ]);
        let stat = "5555 (claude) S 1 5555 1 0 5555 0 0 0 0 0 0 0 0 0 20 0 1 0 7 0 0\n";
        fs::write(proc.join("stat"), stat).unwrap();
        let write = |dir: &str, stamp: &str, status: &str| {
            let dir = root.join(dir).join("sessions");
            fs::create_dir_all(&dir).unwrap();
            let text =
                format!(r#"{{"pid":5555,{stamp}"status":"{status}","statusUpdatedAt":7000}}"#);
            fs::write(dir.join("5555.json"), text).unwrap();
        };
        let status = async || own_state(5555, "", &env).await.map(|s| s.status);
        let stamp = r#""procStart":"7","#;
        // Not known which one it uses.
        write(".claude", stamp, "busy");
        assert_eq!(status().await, Some(OwnStatus::Busy));
        write(".claude", "", "busy");
        assert_eq!(status().await, None, "it may be of an earlier process");
        // It uses another one, and has written nothing there yet.
        write(".claude", stamp, "busy");
        let environ = format!("HOME={0}\0CLAUDE_CONFIG_DIR={0}/own\0", root.display());
        fs::write(proc.join("environ"), environ).unwrap();
        assert_eq!(status().await, None);
        write("own", stamp, "idle");
        assert_eq!(status().await, Some(OwnStatus::Idle));
    }

    #[tokio::test]
    async fn pid_reuse_and_task_fd_fallback() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let proc_root = root.join("proc");
        let env = EnvMap::from([
            ("HOME".into(), root.display().to_string()),
            ("AXON_PROC_ROOT".into(), proc_root.display().to_string()),
        ]);
        let dir = root.join("custom");
        let id = "11111111-1111-1111-1111-111111111111";
        fs::create_dir_all(dir.join("sessions")).unwrap();
        fs::write(
            dir.join("sessions/5555.json"),
            format!(r#"{{"pid":5555,"sessionId":"{id}","procStart":"111222"}}"#),
        )
        .unwrap();
        let proc = proc_root.join("5555");
        let fds = proc.join("fd");
        fs::create_dir_all(&fds).unwrap();
        fs::write(
            proc.join("environ"),
            format!("HOME={}\0CLAUDE_CONFIG_DIR=~/custom\0", root.display()),
        )
        .unwrap();
        let set_start = |tick| {
            fs::write(
                proc.join("stat"),
                format!(
                    "5555 (cl) aude) S 1 5555 1 0 5555 0 0 0 0 0 0 0 0 0 20 0 1 0 {tick} 0 0\n"
                ),
            )
            .unwrap()
        };
        set_start(111222);
        assert_eq!(native(5555, "", false, &env).await.unwrap().session_id, id);
        // An older version notes no status.
        assert_eq!(own_state(5555, "", &env).await, None);
        for (status, expected) in [
            ("idle", Some(OwnStatus::Idle)),
            ("shell", Some(OwnStatus::Idle)),
            ("busy", Some(OwnStatus::Busy)),
            ("waiting", Some(OwnStatus::Waiting)),
            ("something new", None),
        ] {
            let text = format!(
                r#"{{"pid":5555,"sessionId":"{id}","procStart":"111222","status":"{status}","statusUpdatedAt":7000}}"#
            );
            fs::write(dir.join("sessions/5555.json"), text).unwrap();
            let state = own_state(5555, "", &env).await;
            assert_eq!(state.as_ref().map(|s| s.status), expected, "{status}");
            let since = std::time::UNIX_EPOCH + std::time::Duration::from_secs(7);
            assert!(state.is_none_or(|s| s.since == since));
            set_start(1);
            assert_eq!(own_state(5555, "", &env).await, None, "another process");
            fs::remove_file(proc.join("stat")).unwrap();
            assert_eq!(own_state(5555, "", &env).await, None, "not known when");
            set_start(111222);
        }
        set_start(1);
        assert!(native(5555, "", false, &env).await.is_none());
        std::os::unix::fs::symlink(format!("/tmp/claude-99/demo/{id}/tasks"), fds.join("2"))
            .unwrap();
        let project = dir.join("projects/demo");
        fs::create_dir_all(&project).unwrap();
        let file = project.join(format!("{id}.jsonl"));
        fs::write(&file, "").unwrap();
        assert_eq!(
            native(5555, "", false, &env).await.unwrap().transcript_path,
            file.to_string_lossy()
        );
        fs::write(
            proc.join("environ"),
            "HOME=other\0CLAUDE_CONFIG_DIR=~/custom\0",
        )
        .unwrap();
        assert!(native(5555, "", false, &env).await.is_none());
    }
}
