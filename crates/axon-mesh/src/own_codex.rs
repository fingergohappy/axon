//! By default Codex runs the agents of all its terminals in one process, and
//! the hooks from there cannot tell which pane they are for. What Axon resumes
//! itself gets a process of its own.
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Mutex,
    time::{Duration, SystemTime},
};

/// So long `codex --help` may take.
pub(crate) const LIMIT: Duration = Duration::from_secs(5);
/// The same right after the machine has started. Only agents in Codex wait for it.
pub(crate) const LIMIT_AT_START: Duration = Duration::from_secs(15);

/// What a client sends to resume a conversation from the history.
pub(crate) async fn resume_command(command: String) -> String {
    match axon_providers::own_process_command(&command) {
        Some(own) if is_possible(LIMIT).await => own,
        _ => command,
    }
}

/// Whether the Codex that a new pane finds can do it. Older ones refuse an
/// option that they do not know.
pub(crate) async fn is_possible(limit: Duration) -> bool {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let program = std::env::split_paths(&path)
        .map(|dir| dir.join("codex"))
        .find(|program| crate::headless::is_executable(program));
    match program {
        Some(program) => knows_option(&program, limit).await,
        None => false,
    }
}

async fn knows_option(program: &Path, limit: Duration) -> bool {
    // Only a yes is kept: behind a wrapper, an update changes no file here.
    static KNOWING: Mutex<BTreeSet<(PathBuf, SystemTime)>> = Mutex::new(BTreeSet::new());
    let Ok(changed) = std::fs::metadata(program).and_then(|meta| meta.modified()) else {
        return false;
    };
    let key = (program.to_owned(), changed);
    if KNOWING.lock().unwrap().contains(&key) {
        return true;
    }
    let mut help = tokio::process::Command::new(program);
    help.arg("--help").stdin(Stdio::null()).kill_on_drop(true);
    let help = tokio::time::timeout(limit, help.output()).await;
    let knows = help.is_ok_and(|out| {
        out.is_ok_and(|out| String::from_utf8_lossy(&out.stdout).contains("--no-daemon"))
    });
    if knows {
        KNOWING.lock().unwrap().insert(key);
    }
    knows
}

#[cfg(test)]
#[tokio::test]
async fn a_codex_is_asked_until_it_knows_the_option() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir()?;
    let program = dir.path().join("codex");
    let changed = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let install = |help: &str, changed| -> anyhow::Result<()> {
        std::fs::write(&program, format!("#!/bin/sh\necho '{help}'\n"))?;
        std::fs::set_permissions(&program, PermissionsExt::from_mode(0o755))?;
        Ok(std::fs::File::open(&program)?.set_modified(changed)?)
    };
    assert!(!knows_option(&program, LIMIT).await);
    install("--search", changed)?;
    assert!(!knows_option(&program, LIMIT).await);
    install("      --no-daemon", changed)?;
    assert!(knows_option(&program, LIMIT).await);
    // The same file is not asked again, another one is.
    install("--search", changed)?;
    assert!(knows_option(&program, LIMIT).await);
    install("--search", changed + Duration::from_secs(1))?;
    assert!(!knows_option(&program, LIMIT).await);
    Ok(())
}
