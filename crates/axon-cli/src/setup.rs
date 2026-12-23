use anyhow::{Context, Result, ensure};
use axon_providers::{
    EnvMap, HookInstallContext, ProviderId, default_registry, expand_tilde, get_env, hook_fs,
    user_home,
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
const PROVIDERS: [ProviderId; 5] = [
    ProviderId::Agy,
    ProviderId::Claude,
    ProviderId::Codex,
    ProviderId::Pi,
    ProviderId::OpenCode,
];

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
        let all = self.provider == "all";
        let ids = if all {
            PROVIDERS.to_vec()
        } else {
            vec![serde_json::from_value(json!(self.provider))?]
        };
        let mut targets = Vec::new();
        for id in ids {
            if let Some(provider) = registry.get(id) {
                targets.push(provider);
            } else {
                let note = "hook setup pending M6";
                println!(
                    "{}",
                    json!({"provider":id,"action":"skipped","path":"","note":note})
                );
                ensure!(all, "{}: {note}", self.provider);
            }
        }
        let env: EnvMap = [
            "HOME",
            "AXON_STATE_DIR",
            "XDG_STATE_HOME",
            "CLAUDE_CONFIG_DIR",
        ]
        .into_iter()
        .filter_map(|name| env::var(name).ok().map(|value| (name.into(), value)))
        .collect();
        let path = self.script_path(&env)?;
        let ctx = HookInstallContext {
            env,
            hook_script_path: path.to_str().context("non-UTF-8 hook script path")?.into(),
        };
        if !self.uninstall {
            install_script(&path).with_context(|| format!("installing {}", path.display()))?;
        }
        let mut failed = false;
        for provider in targets {
            let reports = if self.uninstall {
                provider.uninstall_hook(&ctx)
            } else {
                provider.install_hook(&ctx)
            };
            for r in reports {
                failed |= r.action == "skipped";
                println!(
                    "{}",
                    json!({"provider":r.provider_id,"action":r.action,"path":r.path,"note":r.note})
                );
            }
        }
        ensure!(
            !failed,
            "some hook configurations were skipped, see reports"
        );
        if self.uninstall && managed(&path)? && !hook_fs::script_in_use(&ctx) {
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
