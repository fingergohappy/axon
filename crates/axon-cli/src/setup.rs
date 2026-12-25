use anyhow::{Context, Result, ensure};
use axon_providers::{
    EnvMap, HookInstallContext, HookInstallReport, ProviderId, default_registry, expand_tilde,
    get_env, hook_fs, user_home,
};
use clap::Args;
use serde_json::json;
use std::{
    env, fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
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

const SCRIPT: &str = "#!/bin/sh\n# Managed by axon setup\nexec axon hook \"$@\"\n";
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
            dir.join("axon-hook.sh")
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
        let env: EnvMap = [
            "HOME",
            "AXON_STATE_DIR",
            "XDG_STATE_HOME",
            "CLAUDE_CONFIG_DIR",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
        ]
        .into_iter()
        .filter_map(|name| env::var(name).ok().map(|value| (name.into(), value)))
        .collect();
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
        // Printed last: a closed stdout ends the process.
        for r in &configured {
            println!(
                "{}",
                json!({"provider":r.provider_id,"action":r.action,"path":r.path,"note":r.note})
            );
        }
        finished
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
        }
        Ok(())
    }
}

fn managed(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(meta.is_file()
            && meta.len() == SCRIPT.len() as u64
            && fs::read(path)? == SCRIPT.as_bytes()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn install_script(path: &Path) -> Result<()> {
    let replace = managed(path)?;
    if replace && path.metadata()?.permissions().mode() & 0o7777 == 0o700 {
        return Ok(());
    }
    ensure!(
        replace || !path.try_exists()?,
        "refusing to overwrite an unmanaged script"
    );
    hook_fs::atomic_write(path, SCRIPT.as_bytes(), 0o700, replace)
}
