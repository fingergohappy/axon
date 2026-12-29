use anyhow::{Context, Result, ensure};
use axon_providers::{
    EnvMap, HookInstallContext, HookInstallReport, ProviderId, default_registry, expand_tilde,
    get_env, hook_fs,
    skills::{self, SkillReport},
    user_home,
};
use clap::Args;
use serde_json::json;
use std::{
    collections::HashSet,
    env, fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Args)]
pub(super) struct Setup {
    #[arg(long,default_value="all",value_parser=["all","agy","claude","codex","pi","opencode"])]
    provider: String,
    #[arg(long)]
    uninstall: bool,
    #[arg(long, value_name = "PATH")]
    hook_script: Option<String>,
}

const UPKEEP_INTERVAL: Duration = Duration::from_secs(60);
const SCRIPT_NAME: &str = "axon-hook.sh";
const SCRIPT: &str = "#!/bin/sh\n# Managed by axon setup\nexec axon hook \"$@\"\n";
/// Claude wakes up if a hook ends with 2. An older axon does so too, because it
/// does not know the option, and would wake it again and again.
const WAIT_SCRIPT: &str = "#!/bin/sh
# Managed by axon setup
axon hook --wait \"$@\"
[ $? -eq 42 ] && exit 2
exit 0
";
const WAIT_HEAD: &str = "#!/bin/sh\n# Managed by axon setup\n";

impl Setup {
    fn script_path(&self, env: &EnvMap) -> Result<PathBuf> {
        let home = user_home(env);
        ensure!(
            Path::new(home).is_absolute(),
            "setup requires an absolute HOME"
        );
        let expand = |s| PathBuf::from(expand_tilde(s, home));
        let path = if let Some(script) = &self.hook_script {
            ensure!(!script.trim().is_empty(), "empty hook script path");
            expand(script)
        } else {
            let state = get_env(env, "AXON_STATE_DIR").trim();
            let xdg = get_env(env, "XDG_STATE_HOME").trim();
            let dir = if !state.is_empty() {
                expand(state)
            } else if !xdg.is_empty() {
                expand(xdg).join("axon")
            } else {
                Path::new(home).join(".local/state/axon")
            };
            dir.join(SCRIPT_NAME)
        };
        Ok(std::path::absolute(path)?)
    }

    pub(super) fn run(self) -> Result<()> {
        let registry = default_registry();
        let targets = if self.provider == "all" {
            registry.all().to_vec()
        } else {
            let id = serde_json::from_value(json!(self.provider))?;
            vec![registry.get(id).context("unregistered provider")?]
        };
        let active = targets.iter().any(|p| p.id() != ProviderId::OpenCode);
        let env = environment();
        let path = if active {
            self.script_path(&env)?
        } else {
            PathBuf::new()
        };
        let ctx = HookInstallContext {
            env,
            hook_script_path: path.to_str().context("non-UTF-8 hook script path")?.into(),
        };
        if active && !self.uninstall {
            install_script(&path).with_context(|| format!("installing {}", path.display()))?;
        }
        let ids: Vec<_> = targets
            .iter()
            .map(|p| p.id())
            .filter(|id| *id != ProviderId::OpenCode)
            .collect();
        let home = Path::new(user_home(&ctx.env));
        if active {
            // First: the daemon must not install again what is removed below.
            set_off(home, &ids, self.uninstall)?;
        }
        let mut configured = Vec::new();
        for provider in targets {
            let reports = if self.uninstall {
                provider.uninstall_hook(&ctx)
            } else {
                provider.install_hook(&ctx)
            };
            configured.extend(reports);
        }
        let finished = self.finish(active, &path, &ctx, &configured);
        let skills = if active {
            read_off(home).and_then(|off| skills::configure(&ctx, &ids, &off, !self.uninstall))
        } else {
            Ok(Vec::new())
        };
        // Printed last: a closed stdout ends the process.
        for r in &configured {
            println!(
                "{}",
                json!({"provider":r.provider_id,"action":r.action,"path":r.path,"note":r.note})
            );
        }
        for r in skills.iter().flatten() {
            let skill = Path::new(&r.path).file_name().unwrap_or_default();
            println!(
                "{}",
                json!({"skill":skill.to_string_lossy(),"action":r.action,"path":r.path,"note":r.note})
            );
        }
        finished?;
        ensure!(
            !skills?.iter().any(|r| r.action == "skipped"),
            "some skills were skipped, see reports"
        );
        Ok(())
    }

    fn finish(
        &self,
        active: bool,
        path: &Path,
        ctx: &HookInstallContext,
        configured: &[HookInstallReport],
    ) -> Result<()> {
        if active && managed(path)? {
            hook_fs::update_profiles(ctx, configured)?;
        }
        ensure!(
            !configured.iter().any(|r| r.action == "skipped"),
            "some hook configurations were skipped, see reports"
        );
        if active && self.uninstall && managed(path)? && !hook_fs::script_in_use(ctx) {
            fs::remove_file(path)?;
            let wait = wait_script(path);
            if is_script(&wait, WAIT_SCRIPT)? {
                fs::remove_file(wait)?;
            }
        }
        Ok(())
    }
}

fn wait_script(path: &Path) -> PathBuf {
    hook_fs::wait_script(&path.to_string_lossy()).into()
}

fn environment() -> EnvMap {
    [
        "HOME",
        "AXON_STATE_DIR",
        "XDG_STATE_HOME",
        "CLAUDE_CONFIG_DIR",
        "CODEX_HOME",
        "PI_CODING_AGENT_DIR",
    ]
    .into_iter()
    .filter_map(|name| env::var(name).ok().map(|value| (name.into(), value)))
    .collect()
}

/// The agents whose hooks the user removed. It belongs to the home directory
/// like their settings do, whatever state directory is in use.
fn off_file(home: &Path) -> PathBuf {
    home.join(".local/state/axon/hooks-off.json")
}

fn read_off(home: &Path) -> Result<Vec<ProviderId>> {
    let path = off_file(home);
    match fs::read(&path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("reading {}", path.display()))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e.into()),
    }
}

fn set_off(home: &Path, ids: &[ProviderId], off: bool) -> Result<()> {
    let old = read_off(home)?;
    let mut next = old.clone();
    next.retain(|id| !ids.contains(id));
    if off {
        next.extend(ids);
    }
    if next.is_empty() && !old.is_empty() {
        fs::remove_file(off_file(home))?;
    } else if next.len() != old.len() {
        let bytes = serde_json::to_vec(&next)?;
        hook_fs::atomic_write(&off_file(home), &bytes, 0o600, !old.is_empty())?;
    }
    Ok(())
}

/// Leaves the script for the daemon, which installs the hooks once it is there.
/// False if the user removed them all before.
pub(super) fn prepare(state_dir: &Path, home: &Path) -> Result<bool> {
    let off = read_off(home)?;
    if default_registry()
        .all()
        .iter()
        .all(|p| p.id() == ProviderId::OpenCode || off.contains(&p.id()))
    {
        return Ok(false);
    }
    install_script(&state_dir.join(SCRIPT_NAME))?;
    Ok(true)
}

/// Only with the script beside its own database does a daemon look after the
/// hooks: one that runs for a test must not touch the settings of the user.
fn maintain(state_dir: &Path, env: EnvMap) -> Result<(Vec<HookInstallReport>, Vec<SkillReport>)> {
    let script = state_dir.join(SCRIPT_NAME);
    if !managed(&script)? {
        return Ok((Vec::new(), Vec::new()));
    }
    install_script(&script)?;
    let off = read_off(Path::new(user_home(&env)))?;
    let ctx = HookInstallContext {
        env,
        hook_script_path: script
            .to_str()
            .context("non-UTF-8 hook script path")?
            .into(),
    };
    let reports = hook_fs::maintain(&ctx, &off);
    hook_fs::update_profiles(&ctx, &reports)?;
    Ok((reports, skills::maintain(&ctx, &off)?))
}

/// A new account or a new agent can turn up at any time.
pub(super) async fn keep_installed(db_path: PathBuf) {
    let Some(state_dir) = db_path.parent().map(Path::to_owned) else {
        return;
    };
    let mut warned = HashSet::new();
    loop {
        let dir = state_dir.clone();
        match tokio::task::spawn_blocking(move || maintain(&dir, environment())).await {
            Ok(Ok((hooks, skills))) => {
                let hooks = hooks
                    .into_iter()
                    .map(|r| ("hooks", r.path, r.action, r.note));
                let skills = skills
                    .into_iter()
                    .map(|r| ("skill", r.path, r.action.into(), r.note));
                for (what, path, action, note) in hooks.chain(skills) {
                    match action.as_str() {
                        "unchanged" | "kept" => {}
                        "skipped" => {
                            if warned.insert(format!("{path}: {note}")) {
                                tracing::warn!(%path, %note, "agent {what} not installed");
                            }
                        }
                        action => tracing::info!(%path, action, "agent {what} installed"),
                    }
                }
            }
            Ok(Err(error)) => {
                if warned.insert(format!("{error:#}")) {
                    tracing::warn!("cannot look after the agent hooks: {error:#}");
                }
            }
            Err(error) => tracing::warn!(%error, "cannot look after the agent hooks"),
        }
        tokio::time::sleep(UPKEEP_INTERVAL).await;
    }
}

fn managed(path: &Path) -> Result<bool> {
    is_script(path, SCRIPT)
}

fn is_script(path: &Path, content: &str) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(meta.is_file()
            && meta.len() == content.len() as u64
            && fs::read(path)? == content.as_bytes()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// With the one that waits for messages.
fn install_script(path: &Path) -> Result<()> {
    install(path, SCRIPT, managed(path)?)?;
    // The name is only ours, so one of another version is replaced.
    let wait = wait_script(path);
    let is_ours = fs::read(&wait).is_ok_and(|old| old.starts_with(WAIT_HEAD.as_bytes()));
    install(
        &wait,
        WAIT_SCRIPT,
        is_ours && wait.symlink_metadata()?.is_file(),
    )
}

fn install(path: &Path, content: &str, replace: bool) -> Result<()> {
    if is_script(path, content)? && path.metadata()?.permissions().mode() & 0o7777 == 0o700 {
        return Ok(());
    }
    ensure!(
        replace || !path.try_exists()?,
        "refusing to overwrite an unmanaged script"
    );
    hook_fs::atomic_write(path, content.as_bytes(), 0o700, replace)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    struct Home(tempfile::TempDir);
    impl Home {
        fn new(dirs: &[&str]) -> Self {
            let home = Self(tempfile::tempdir().unwrap());
            for dir in dirs {
                fs::create_dir_all(home.path(dir)).unwrap();
            }
            home
        }
        fn path(&self, rel: &str) -> PathBuf {
            self.0.path().join(rel)
        }
        fn state(&self) -> PathBuf {
            self.path(".local/state/axon")
        }
        fn prepare(&self) -> bool {
            prepare(&self.state(), self.0.path()).unwrap()
        }
        fn maintain(&self) -> Vec<(String, String)> {
            let env = [("HOME".into(), self.0.path().display().to_string())].into();
            let (hooks, _) = maintain(&self.state(), env).unwrap();
            hooks
                .into_iter()
                .map(|r| {
                    let path = Path::new(&r.path).strip_prefix(self.0.path()).unwrap();
                    (path.display().to_string(), r.action)
                })
                .collect()
        }
    }
    fn done(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(path, action)| (path.to_string(), action.to_string()))
            .collect()
    }

    #[test]
    fn hooks_follow_the_agents_in_use() {
        let home = Home::new(&[".claude", ".gemini/config"]);
        // No script: another daemon, or nobody asked for hooks here.
        assert!(home.maintain().is_empty());
        assert!(home.prepare());
        // ~/.gemini alone can belong to another tool.
        assert_eq!(
            home.maintain(),
            done(&[
                (".claude/skills/axon-inbox", "created"),
                (".claude/settings.json", "created"),
            ])
        );
        assert!(!home.path(".codex").exists() && !home.path(".pi").exists());

        for dir in [
            ".codex",
            ".pi/agent",
            ".gemini/antigravity-cli",
            ".claude-work",
        ] {
            fs::create_dir_all(home.path(dir)).unwrap();
        }
        fs::write(home.path(".claude-work/settings.json"), "{}").unwrap();
        assert_eq!(
            home.maintain(),
            done(&[
                (".gemini/config/hooks.json", "created"),
                (".claude/skills/axon-inbox", "unchanged"),
                (".claude/settings.json", "unchanged"),
                (".claude-work/skills/axon-inbox", "created"),
                (".claude-work/settings.json", "updated"),
                (".codex/hooks.json", "created"),
                (".pi/agent/extensions/axon-hook.ts", "created"),
            ])
        );
    }

    #[test]
    fn hooks_the_user_removed_stay_away() {
        let home = Home::new(&[".claude", ".codex"]);
        home.prepare();
        set_off(home.0.path(), &[ProviderId::Claude], true).unwrap();
        assert_eq!(home.maintain(), done(&[(".codex/hooks.json", "created")]));
        set_off(home.0.path(), &[ProviderId::Claude], false).unwrap();
        assert!(!off_file(home.0.path()).exists());
        assert_eq!(home.maintain().len(), 3);

        let home = Home::new(&[".claude"]);
        let all = [
            ProviderId::Agy,
            ProviderId::Claude,
            ProviderId::Codex,
            ProviderId::Pi,
        ];
        set_off(home.0.path(), &all, true).unwrap();
        assert!(!home.prepare() && home.maintain().is_empty());
    }

    #[test]
    fn hooks_of_another_script_or_order_are_not_changed() {
        let home = Home::new(&[".claude", ".pi/agent/extensions"]);
        home.prepare();
        home.maintain();
        let settings = home.path(".claude/settings.json");
        let mut doc: Value = serde_json::from_slice(&fs::read(&settings).unwrap()).unwrap();
        let theirs = json!({"hooks":[{"type":"command","command":"theirs"}]});
        doc["hooks"]["Stop"]
            .as_array_mut()
            .unwrap()
            .push(theirs.clone());
        fs::write(&settings, doc.to_string()).unwrap();
        assert!(home.maintain().iter().all(|r| r.1 == "unchanged"));

        for file in [
            settings.as_path(),
            &home.path(".pi/agent/extensions/axon-hook.ts"),
            &home.path(".claude/skills/axon-inbox/hooks/register.ts"),
        ] {
            let moved = fs::read_to_string(file)
                .unwrap()
                .replace("axon-hook.sh", "other.sh");
            fs::write(file, &moved).unwrap();
        }
        assert!(home.maintain().is_empty());
    }

    #[test]
    fn only_a_message_wakes_the_agent() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join(SCRIPT_NAME);
        let wait = wait_script(&script);
        fs::write(&wait, "echo mine").unwrap();
        assert!(install_script(&script).is_err());
        fs::write(&wait, format!("{WAIT_HEAD}of another version\n")).unwrap();
        install_script(&script).unwrap();
        install_script(&script).unwrap();
        // 2 is what an older axon says to an option that it does not know.
        for (code, wakes) in [(42, true), (2, false), (0, false), (127, false)] {
            let axon = dir.path().join("axon");
            fs::write(&axon, format!("#!/bin/sh\necho \"$*\" >&2\nexit {code}\n")).unwrap();
            fs::set_permissions(&axon, fs::Permissions::from_mode(0o700)).unwrap();
            let path = format!("{}:{}", dir.path().display(), env::var("PATH").unwrap());
            let run = std::process::Command::new(wait_script(&script))
                .args(["--provider", "claude"])
                .env("PATH", path)
                .output()
                .unwrap();
            assert_eq!(run.status.code(), Some(if wakes { 2 } else { 0 }), "{code}");
            assert_eq!(run.stderr, b"hook --wait --provider claude\n");
        }
    }
}
