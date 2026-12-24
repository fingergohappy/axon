use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};

use super::{agent_dir, config_dir, json_file, string};
use crate::{EnvMap, NativeSession, TranscriptRef, expand_tilde, get_env, user_home};

pub(crate) fn root(env: &EnvMap) -> Option<PathBuf> {
    let custom = get_env(env, "PI_CODING_AGENT_SESSION_DIR").trim();
    if !custom.is_empty() {
        return config_dir(custom, env);
    }
    let agent = agent_dir("", env)?;
    let settings = json_file(&agent.join("settings.json"));
    config_dir(string(&settings["sessionDir"]), env).or_else(|| Some(agent.join("sessions")))
}

fn cwd_dir(root: &Path, cwd: &str) -> Option<PathBuf> {
    if cwd.trim().is_empty() {
        return None;
    }
    let path = std::path::absolute(cwd).ok()?;
    let name = path
        .to_str()?
        .strip_prefix('/')?
        .replace(['/', '\\', ':'], "-");
    Some(root.join(format!("--{name}--")))
}

fn newest(dir: &Path, id: &str) -> Option<PathBuf> {
    let exact = format!("{}.jsonl", id.to_ascii_lowercase());
    let suffix = format!("_{exact}");
    fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?.to_ascii_lowercase();
            if !name.ends_with(".jsonl")
                || (!id.is_empty() && name != exact && !name.ends_with(&suffix))
            {
                return None;
            }
            let meta = entry.metadata().ok()?;
            if !meta.is_file() {
                return None;
            }
            Some((meta.modified().ok()?, entry.path()))
        })
        .max()
        .map(|(_, path)| path)
}

fn find(root: &Path, id: &str, cwd: &str) -> Option<PathBuf> {
    if let Some(path) = cwd_dir(root, cwd).and_then(|p| newest(&p, id)) {
        return Some(path);
    }
    if id.is_empty() {
        return None;
    }
    if let Some(path) = newest(root, id) {
        return Some(path);
    }
    fs::read_dir(root)
        .ok()?
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter_map(|e| newest(&e.path(), id))
        .max_by_key(|p| p.metadata().and_then(|m| m.modified()).ok())
}

pub(super) fn transcript(t: &TranscriptRef, env: &EnvMap, allow_cwd: bool) -> Option<PathBuf> {
    let path = Path::new(&t.transcript_path);
    if path.is_file() {
        return Some(path.to_owned());
    }
    if t.session_id.is_empty() && (!allow_cwd || !t.transcript_path.is_empty()) {
        return None;
    }
    find(&root(env)?, &t.session_id, &t.cwd)
}

fn header_id(path: &Path) -> Option<String> {
    if !path.is_file() {
        return None;
    }
    let line = BufReader::new(fs::File::open(path).ok()?.take(65536))
        .lines()
        .next()?
        .ok()?;
    let v: Value = serde_json::from_str(&line).ok()?;
    (v["type"] == "session").then(|| string(&v["id"]).to_owned())
}

fn session(path: &Path) -> NativeSession {
    let id = header_id(path)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            stem.split_once('_')
                .filter(|(prefix, _)| prefix.contains('T') && prefix.contains('-'))
                .map_or(stem, |(_, id)| id)
                .to_owned()
        });
    NativeSession {
        session_id: id,
        transcript_path: path.display().to_string(),
    }
}

// Pi may close the file between writes. Keep the process's explicit session
// and directory overrides even when no transcript descriptor is open.
#[derive(Default)]
struct ProcessSession {
    id: String,
    file: String,
    dirs: EnvMap,
}

fn parse_process<'a>(
    mut args: impl Iterator<Item = &'a str>,
    fields: impl Iterator<Item = &'a str>,
) -> ProcessSession {
    let mut process = ProcessSession::default();
    for field in fields {
        let Some((key, value)) = field.split_once('=') else {
            continue;
        };
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        match key {
            "PI_SESSION_ID" => process.id = value.into(),
            "PI_SESSION_FILE" => process.file = value.into(),
            "HOME" | "PI_CODING_AGENT_DIR" | "PI_CODING_AGENT_SESSION_DIR" => {
                process.dirs.insert(key.into(), value.into());
            }
            _ => {}
        }
    }
    if !process.file.is_empty() || !process.id.is_empty() {
        return process;
    }
    while let Some(token) = args.next() {
        if token == "--" {
            break;
        }
        let (key, value) = token.split_once('=').unwrap_or((token, ""));
        if !matches!(key, "--session" | "--session-id") {
            continue;
        }
        let value = if token == key {
            args.next().unwrap_or_default()
        } else {
            value
        };
        if key == "--session" && (value.ends_with(".jsonl") || value.contains('/')) {
            process.file = value.into();
        } else {
            process.id = value.into();
        }
        break;
    }
    process
}

#[cfg(any(target_os = "macos", test))]
fn parse_ps(stdout: &str) -> ProcessSession {
    // BSD ps flattens argv and environ. Split at assignments to preserve
    // spaces in environment paths and keep flags in env values out of argv.
    static KEY: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r"(?:^|\s)[A-Za-z_][A-Za-z0-9_]*=").unwrap());
    let mut keys = KEY.find_iter(stdout).peekable();
    let command = &stdout[..keys.peek().map_or(stdout.len(), |m| m.start())];
    let fields = std::iter::from_fn(|| {
        let start = keys.next()?.start();
        let end = keys.peek().map_or(stdout.len(), |m| m.start());
        Some(stdout[start..end].trim())
    });
    parse_process(command.split_ascii_whitespace(), fields)
}

async fn process_session(pid: u32, env: &EnvMap) -> Option<ProcessSession> {
    if pid <= 1 {
        return None;
    }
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
        return output
            .status
            .success()
            .then(|| parse_ps(&String::from_utf8_lossy(&output.stdout)));
    }
    let proc_root = env.get("AXON_PROC_ROOT").map_or("/proc", String::as_str);
    let proc = Path::new(proc_root).join(pid.to_string());
    let environ = tokio::fs::read(proc.join("environ"))
        .await
        .unwrap_or_default();
    let cmdline = tokio::fs::read(proc.join("cmdline"))
        .await
        .unwrap_or_default();
    fn fields(bytes: &[u8]) -> impl Iterator<Item = &str> {
        bytes
            .split(|&b| b == 0)
            .filter_map(|s| std::str::from_utf8(s).ok())
    }
    Some(parse_process(fields(&cmdline), fields(&environ)))
}

fn resolve(
    process: ProcessSession,
    files: &[PathBuf],
    cwd: &str,
    allow_cwd: bool,
    mut env: EnvMap,
) -> Option<NativeSession> {
    let ProcessSession { id, file, dirs } = process;
    env.extend(dirs);
    let home = user_home(&env);
    if !file.is_empty() && !(home.is_empty() && (file == "~" || file.starts_with("~/"))) {
        let path = Path::new(cwd).join(expand_tilde(&file, home));
        if path.is_absolute() {
            let mut found = session(&path);
            if !id.is_empty() {
                found.session_id = id;
            }
            return Some(found);
        }
    }
    let root = root(&env);
    let mut transcripts = files
        .iter()
        .filter(|p| p.extension().is_some_and(|ext| ext == "jsonl"));
    if !id.is_empty() {
        return Some(NativeSession {
            transcript_path: root
                .and_then(|r| find(&r, &id, cwd))
                .or_else(|| {
                    transcripts
                        .find(|p| header_id(p).as_deref() == Some(id.as_str()))
                        .cloned()
                })
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            session_id: id,
        });
    }
    if let Some(path) = transcripts.find(|p| {
        root.as_ref()
            .is_some_and(|r| p.starts_with(r) && p.is_file())
            || header_id(p).is_some_and(|id| !id.is_empty())
    }) {
        return Some(session(path));
    }
    if !allow_cwd {
        return None;
    }
    Some(session(&find(&root?, "", cwd)?))
}

pub(super) async fn native(
    pid: u32,
    cwd: &str,
    allow_cwd: bool,
    env: &EnvMap,
) -> Option<NativeSession> {
    let (process, files) = tokio::join!(process_session(pid, env), crate::open_files(pid, env));
    let (cwd, env) = (cwd.to_owned(), env.clone());
    tokio::task::spawn_blocking(move || {
        resolve(
            process.unwrap_or_default(),
            &files.unwrap_or_default(),
            &cwd,
            allow_cwd,
            env,
        )
    })
    .await
    .ok()?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ps_extracts_session_flags_and_environment_without_mixing_them() {
        let temp = tempfile::tempdir().unwrap();
        let env = EnvMap::from([("HOME".into(), temp.path().display().to_string())]);
        let ps = format!(
            "pi --session-id=live HOME={} PI_CODING_AGENT_DIR=~/agent profile PI_CODING_AGENT_SESSION_DIR=~/custom records TERM=xterm\n",
            temp.path().display()
        );
        let process = parse_ps(&ps);
        assert_eq!(process.id, "live");
        assert_eq!(process.dirs["PI_CODING_AGENT_DIR"], "~/agent profile");
        let records = temp.path().join("custom records");
        fs::create_dir(&records).unwrap();
        let file = records.join("stamp_live.jsonl");
        fs::write(&file, "").unwrap();
        let found = resolve(process, &[], "", false, env).unwrap();
        assert_eq!(found.transcript_path, file.to_string_lossy());

        assert_eq!(parse_ps("pi --session ~/live.jsonl").file, "~/live.jsonl");
        assert_eq!(parse_ps("pi --session=live").id, "live");
        let process = parse_ps(
            "pi --session-id stale PI_SESSION_ID=live PI_SESSION_FILE=~/my file.jsonl TERM=xterm",
        );
        assert_eq!(process.id, "live");
        assert_eq!(process.file, "~/my file.jsonl");
        assert!(parse_ps("pi -- --session ignored").id.is_empty());
        assert!(parse_ps("pi NOTE=example --session ignored").id.is_empty());
    }

    #[tokio::test]
    async fn target_home_and_directories_override_daemon_for_session_and_cwd() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let proc = root.join("42");
        fs::create_dir(&proc).unwrap();
        let target = root.join("target home");
        let agent = target.join("agent/sessions");
        fs::create_dir_all(&agent).unwrap();
        let file = agent.join("stamp_live.jsonl");
        fs::write(&file, r#"{"type":"session","id":"live"}"#).unwrap();
        let mut env = EnvMap::from([
            ("AXON_PROC_ROOT".into(), root.display().to_string()),
            ("HOME".into(), root.display().to_string()),
            ("PI_CODING_AGENT_DIR".into(), "~/daemon".into()),
        ]);
        let environ = format!("HOME={}\0PI_CODING_AGENT_DIR=~/agent\0", target.display());
        fs::write(proc.join("environ"), &environ).unwrap();
        let cwd = root.to_str().unwrap();
        for cmdline in [
            "pi\0--session\0~/agent/sessions/stamp_live.jsonl\0",
            "pi\0--session-id\0live\0",
        ] {
            fs::write(proc.join("cmdline"), cmdline).unwrap();
            let found = native(42, cwd, false, &env).await.unwrap();
            assert_eq!(found.session_id, "live");
            assert_eq!(found.transcript_path, file.to_string_lossy());
        }
        env.insert("PI_CODING_AGENT_SESSION_DIR".into(), "~/daemon".into());
        let dir = cwd_dir(&target.join("custom"), cwd).unwrap();
        fs::create_dir_all(&dir).unwrap();
        let custom = dir.join("live.jsonl");
        fs::copy(file, &custom).unwrap();
        fs::write(
            proc.join("environ"),
            format!("{environ}PI_CODING_AGENT_SESSION_DIR=~/custom\0"),
        )
        .unwrap();
        let found = native(42, cwd, false, &env).await.unwrap();
        assert_eq!(found.transcript_path, custom.to_string_lossy());

        fs::remove_file(proc.join("cmdline")).unwrap();
        assert!(native(42, cwd, false, &env).await.is_none());
        let found = native(42, cwd, true, &env).await.unwrap();
        assert_eq!(found.transcript_path, custom.to_string_lossy());
    }

    #[tokio::test]
    async fn open_transcript_header_works_without_home() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let env = EnvMap::from([("AXON_PROC_ROOT".into(), root.display().to_string())]);
        let fds = root.join("42/fd");
        fs::create_dir_all(&fds).unwrap();
        let file = root.join("opened.jsonl");
        std::os::unix::fs::symlink(&file, fds.join("5")).unwrap();
        fs::write(&file, r#"{"type":"message","id":"ignored"}"#).unwrap();
        let cwd = root.to_str().unwrap();
        assert!(native(42, cwd, false, &env).await.is_none());
        fs::write(root.join("42/cmdline"), "pi\0--session\0~/missing.jsonl\0").unwrap();
        assert!(native(42, cwd, false, &env).await.is_none());
        fs::write(&file, r#"{"type":"session","id":"active"}"#).unwrap();
        let found = native(42, cwd, false, &env).await.unwrap();
        assert_eq!(found.session_id, "active");
        assert_eq!(found.transcript_path, file.to_string_lossy());

        fs::write(root.join("42/cmdline"), "pi\0--session-id\0active\0").unwrap();
        let found = native(42, cwd, false, &env).await.unwrap();
        assert_eq!(found.transcript_path, file.to_string_lossy());
        fs::write(&file, r#"{"type":"session","id":"other"}"#).unwrap();
        let found = native(42, cwd, false, &env).await.unwrap();
        assert_eq!(found.session_id, "active");
        assert!(found.transcript_path.is_empty());
    }
}
