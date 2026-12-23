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
pub(crate) async fn open_files(pid: u32, env: &EnvMap) -> Option<Vec<PathBuf>> {
    if pid <= 1 {
        return None;
    }
    #[cfg(target_os = "macos")]
    if !env.contains_key("AXON_PROC_ROOT") {
        let output = tokio::time::timeout(
            std::time::Duration::from_millis(2500),
            tokio::process::Command::new("/usr/sbin/lsof")
                .env_clear()
                .envs(env)
                .args(["-n", "-P", "-Fn", "-p", &pid.to_string()])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .ok()?
        .ok()?;
        return Some(lsof_paths(&output.stdout));
    }
    let root = env.get("AXON_PROC_ROOT").map_or("/proc", String::as_str);
    let fd_dir = Path::new(root).join(pid.to_string()).join("fd");
    tokio::task::spawn_blocking(move || {
        let mut targets: Vec<_> = fs::read_dir(fd_dir)
            .ok()?
            .flatten()
            .filter_map(|e| fs::read_link(e.path()).ok())
            .collect();
        targets.sort();
        Some(targets)
    })
    .await
    .ok()?
}

#[cfg(any(target_os = "macos", test))]
fn lsof_paths(stdout: &[u8]) -> Vec<PathBuf> {
    let mut targets: Vec<_> = String::from_utf8_lossy(stdout)
        .lines()
        .filter_map(|s| s.strip_prefix('n').map(PathBuf::from))
        .filter(|p| p.is_absolute())
        .collect();
    targets.sort();
    targets
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn proc_and_lsof_return_sorted_file_paths() {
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
        let stdout = format!(
            "p42\nn{}\nn127.0.0.1:443\nn{}\n",
            second.display(),
            first.display()
        );
        let expected = vec![first, second];
        assert_eq!(open_files(42, &env).await.unwrap(), expected);
        assert_eq!(lsof_paths(stdout.as_bytes()), expected);
        assert!(open_files(43, &env).await.is_none());
    }
}
