//! An injected map is the entire environment, never an overlay on this process.
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

pub type EnvMap = BTreeMap<String, String>;

pub fn get_env<'a>(env: &'a EnvMap, key: &str) -> &'a str {
    env.get(key).map(String::as_str).unwrap_or_default()
}

pub fn user_home(env: &EnvMap) -> &str {
    get_env(env, "HOME").trim()
}

pub fn expand_tilde(path: &str, home: &str) -> String {
    match path.trim() {
        "~" => home.into(),
        p if p.starts_with("~/") => Path::new(home)
            .join(p[2..].trim_start_matches('/'))
            .to_string_lossy()
            .into_owned(),
        p => p.into(),
    }
}

/// Open files used for PID-to-session resolution by both adapters.
/// The one value that all of them are.
pub(crate) fn only(mut values: impl Iterator<Item = String>) -> Option<String> {
    let first = values.next()?;
    values.all(|other| other == first).then_some(first)
}

/// Every file that a process has open and that is still there. None if any
/// could not be read: it may be the one that matters.
pub(crate) async fn all_open_files(pid: u32, env: &EnvMap) -> Option<Vec<PathBuf>> {
    let root = env.get("AXON_PROC_ROOT").cloned();
    tokio::task::spawn_blocking(move || {
        #[cfg(target_os = "macos")]
        if root.is_none() {
            let mut files = axon_mux::proc::all_open_file_paths(pid)?;
            files.retain(|file| file.exists());
            return Some(files);
        }
        let fds = Path::new(root.as_deref().unwrap_or("/proc")).join(format!("{pid}/fd"));
        let mut files = Vec::new();
        for entry in fs::read_dir(fds).ok()? {
            match fs::read_link(entry.ok()?.path()) {
                Ok(file) => files.push(file),
                // Closed since it was listed.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return None,
            }
        }
        files.retain(|file| file.exists());
        Some(files)
    })
    .await
    .ok()?
}

pub(crate) async fn open_files(pid: u32, env: &EnvMap) -> Option<Vec<PathBuf>> {
    let env = env.clone();
    tokio::task::spawn_blocking(move || open_files_now(pid, &env))
        .await
        .ok()?
}

/// The same on this thread. None if they could not be listed.
pub(crate) fn open_files_now(pid: u32, env: &EnvMap) -> Option<Vec<PathBuf>> {
    if pid <= 1 {
        return None;
    }
    let root = env.get("AXON_PROC_ROOT");
    #[cfg(target_os = "macos")]
    if root.is_none() {
        let mut targets = axon_mux::proc::open_file_paths(pid)?;
        targets.sort();
        return Some(targets);
    }
    let fd_dir = Path::new(root.map_or("/proc", String::as_str)).join(format!("{pid}/fd"));
    let mut targets: Vec<_> = fs::read_dir(fd_dir)
        .ok()?
        .flatten()
        .filter_map(|e| fs::read_link(e.path()).ok())
        .collect();
    targets.sort();
    Some(targets)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn injected_proc_root_returns_sorted_file_paths() {
        let root = tempfile::tempdir().unwrap();
        let env = EnvMap::from([
            ("HOME".into(), root.path().display().to_string()),
            ("AXON_PROC_ROOT".into(), root.path().display().to_string()),
        ]);
        let fds = root.path().join("42/fd");
        fs::create_dir_all(&fds).unwrap();
        let first = root.path().join("first file");
        let second = root.path().join("second");
        std::os::unix::fs::symlink(&second, fds.join("1")).unwrap();
        std::os::unix::fs::symlink(&first, fds.join("2")).unwrap();
        let expected = vec![first, second];
        assert_eq!(open_files(42, &env).await.unwrap(), expected);
        assert!(open_files(43, &env).await.is_none());
    }

    #[tokio::test]
    async fn open_files_of_a_real_process() {
        let env = EnvMap::new();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("会话 1.jsonl");
        let file = fs::File::create(&path).unwrap();
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .stdin(file.try_clone().unwrap())
            .spawn()
            .unwrap();
        for pid in [std::process::id(), child.id()] {
            let files = open_files(pid, &env).await.unwrap();
            assert!(files.contains(&path), "{files:?}");
            assert!(files.is_sorted());
        }
        assert_eq!(open_files(u32::MAX, &env).await, None);
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(open_files(child.id(), &env).await, None);
        let many: Vec<_> = (0..100).map(|_| file.try_clone().unwrap()).collect();
        let files = open_files(std::process::id(), &env).await.unwrap();
        assert!(files.iter().filter(|p| **p == path).count() > many.len());
    }
}
