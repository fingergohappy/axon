//! The language of the texts for the user, settled when the daemon starts.

use std::{process::Stdio, time::Duration};

use axon_proto::language::{self, Language};
use axum::Json;
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

use crate::Api;

/// As in the configuration, or else that of the system.
pub async fn settle(configured: Option<Language>) {
    let (chosen, from) = match configured {
        Some(chosen) => (chosen, "config.toml"),
        None => match Language::of_env(|name| std::env::var(name).ok()) {
            Some(found) => found,
            None => of_mac().await.unwrap_or((Language::En, "default")),
        },
    };
    language::set(chosen);
    tracing::info!(
        language = chosen.code(),
        from,
        "language of the texts for the user"
    );
}

/// The service of a Mac gets no locale from launchd.
async fn of_mac() -> Option<(Language, &'static str)> {
    if cfg!(not(target_os = "macos")) {
        return None;
    }
    let mut defaults = Command::new("/usr/bin/defaults");
    defaults.args(["read", "-g", "AppleLanguages"]);
    let shown = output_of(defaults, Duration::from_secs(2)).await?;
    Some((
        Language::of_locale(first_language(&shown)?),
        "AppleLanguages",
    ))
}

/// What it prints, if it succeeds within this time. The daemon does not listen before
/// its language is settled, so nothing here may take longer.
async fn output_of(mut command: Command, limit: Duration) -> Option<String> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?.take(64 * 1024);
    let ends = async {
        let mut shown = Vec::new();
        stdout.read_to_end(&mut shown).await.ok()?;
        let is_success = child.wait().await.ok()?.success();
        is_success.then(|| String::from_utf8_lossy(&shown).into_owned())
    };
    let ended = timeout(limit, ends).await;
    if ended.is_err() {
        tracing::warn!("the system did not tell its languages in time");
        // Even this can hang, in the kernel. Then tokio reaps it later.
        let _ = timeout(Duration::from_secs(1), child.kill()).await;
    }
    ended.ok()?
}

/// `defaults` writes a list as `(\n    "zh-Hans-US",\n    en\n)`.
fn first_language(shown: &str) -> Option<&str> {
    shown
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
        .find(|word| !word.is_empty())
}

/// For `axon service status`: only the daemon knows what its system has told it.
pub(crate) async fn show() -> Api<Language> {
    Ok(Json(language::current()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shell(script: &str) -> Command {
        let mut shell = Command::new("/bin/sh");
        shell.args(["-c", script]);
        shell
    }

    #[tokio::test]
    async fn a_program_that_hangs_holds_nothing_up_and_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pid");
        let script = format!("echo zh; echo $$ > '{}'; exec sleep 60", file.display());
        let began = std::time::Instant::now();
        let shown = output_of(shell(&script), Duration::from_secs(1)).await;
        assert_eq!(shown, None);
        assert!(began.elapsed() < Duration::from_secs(5));
        let pid: i32 = std::fs::read_to_string(file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: signal 0 only asks whether there is such a process, also a zombie.
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "{pid} is still there");
    }

    #[tokio::test]
    async fn only_the_output_of_a_success_counts() {
        let limit = Duration::from_secs(10);
        let shown = output_of(shell("echo zh-Hans"), limit).await;
        assert_eq!(shown.as_deref(), Some("zh-Hans\n"));
        assert_eq!(output_of(shell("echo zh-Hans; exit 1"), limit).await, None);
        let missing = Command::new("/nowhere/defaults");
        assert_eq!(output_of(missing, limit).await, None);
    }

    #[test]
    fn the_first_language_of_a_mac_counts() {
        let of = |shown| first_language(shown).map(Language::of_locale);
        let chinese = "(\n    \"zh-Hans-US\",\n    \"en-US\"\n)\n";
        assert_eq!(of(chinese), Some(Language::Zh));
        assert_eq!(of("(\n    en,\n    \"zh-Hans\"\n)\n"), Some(Language::En));
        assert_eq!(of("(\n)\n"), None);
        assert_eq!(of(""), None);
    }
}
