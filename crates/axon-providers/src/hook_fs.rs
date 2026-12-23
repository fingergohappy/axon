//! Idempotent provider hook configuration. The shell assignment is an ownership
//! marker that survives copying a settings file or moving the hook script.
use crate::{
    HookInstallContext, HookInstallReport, ProviderId, claude::resolve_config_dirs, user_home,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
};

const MARKER: &str = "AXON_MANAGED_HOOK=1 ";
const AGY: &[&str] = &["SessionStart", "PreInvocation", "PostToolUse", "Stop"];
const CLAUDE: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
    "Notification",
    "Stop",
    "StopFailure",
    "SessionEnd",
];

fn command(path: &str, provider: &str) -> String {
    let path = path.replace('\'', r"'\''");
    format!("{MARKER}'{path}' --provider {provider}")
}

/// Do not infer ownership from names such as axon-hook.sh. A user may use
/// the same script in another command.
fn owned(handler: &Value, provider: &str) -> bool {
    handler["type"] == "command"
        && handler["command"].as_str().is_some_and(|s| {
            let Some(quoted) = s
                .strip_prefix(MARKER)
                .and_then(|s| s.strip_prefix('\''))
                .and_then(|s| s.strip_suffix(&format!("' --provider {provider}")))
            else {
                return false;
            };
            command(&quoted.replace(r"'\''", "'"), provider) == s
        })
}

fn paths(id: ProviderId, ctx: &HookInstallContext) -> Vec<PathBuf> {
    match id {
        ProviderId::Agy if !user_home(&ctx.env).is_empty() => {
            vec![Path::new(user_home(&ctx.env)).join(".gemini/config/hooks.json")]
        }
        ProviderId::Claude => resolve_config_dirs(&ctx.env)
            .into_iter()
            .map(|dir| dir.join("settings.json"))
            .collect(),
        _ => vec![],
    }
}

fn load(path: &Path) -> Result<Option<(Value, u32)>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    ensure!(meta.is_file(), "refusing non-regular file or symlink");
    let doc: Value = serde_json::from_slice(&fs::read(path)?).context("invalid JSON")?;
    ensure!(doc.is_object(), "expected JSON object");
    Ok(Some((doc, meta.permissions().mode() & 0o777)))
}

/// Write beside the target so that persist is a same-filesystem rename.
/// New files use no-clobber creation, including when a symlink races setup.
pub fn atomic_write(path: &Path, bytes: &[u8], mode: u32, replace: bool) -> Result<()> {
    let dir = path.parent().context("missing parent directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file()
        .set_permissions(fs::Permissions::from_mode(mode))?;
    tmp.as_file().sync_all()?;
    if replace {
        tmp.persist(path)?;
    } else {
        tmp.persist_noclobber(path)?;
    }
    Ok(())
}

fn group(event: &str, provider: &str, handlers: &[Value]) -> Value {
    match event {
        "PreToolUse" => json!({"matcher":"AskUserQuestion","hooks":handlers}),
        "PostToolUse" if provider == "agy" => json!({"matcher":"*","hooks":handlers}),
        _ => json!({"hooks":handlers}),
    }
}

fn strip(entries: &mut Vec<Value>, provider: &str, event: &str) {
    entries.retain_mut(|entry| {
        if owned(entry, provider) {
            return false;
        }
        let Some(hooks) = entry.get_mut("hooks").and_then(Value::as_array_mut) else {
            return true;
        };
        let before = hooks.len();
        hooks.retain(|h| !owned(h, provider));
        if !hooks.is_empty() || before == 0 {
            return true;
        }
        // Keep third-party group metadata even if our handler was the last one.
        *entry != group(event, provider, &[])
    });
}

fn merge(doc: &mut Value, id: ProviderId, path: &str, install: bool) -> Result<()> {
    let (provider, key, events) = match id {
        ProviderId::Agy => ("agy", "axon", AGY),
        ProviderId::Claude => ("claude", "hooks", CLAUDE),
        _ => bail!("unsupported provider"),
    };
    let obj = doc.as_object_mut().context("expected JSON object")?;
    if !install && !obj.contains_key(key) {
        return Ok(());
    }
    let hooks = obj
        .entry(key)
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .with_context(|| format!("{key} is not an object"))?;
    if install && id == ProviderId::Agy {
        ensure!(
            hooks.get("enabled").is_none_or(|v| *v == true),
            "existing axon group is disabled or invalid"
        );
        hooks.insert("enabled".into(), true.into());
    }
    let mut removed = false;
    for &event in events {
        if !install && !hooks.contains_key(event) {
            continue;
        }
        let entries = hooks
            .entry(event)
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .with_context(|| format!("{key}.{event} is not an array"))?;
        let before = entries.len();
        strip(entries, provider, event);
        if install {
            let handler = json!({"type":"command","command":command(path,provider),"timeout":5});
            entries.push(if id == ProviderId::Agy && event != "PostToolUse" {
                handler
            } else {
                group(event, provider, &[handler])
            });
        } else if before > 0 && entries.is_empty() {
            hooks.remove(event);
            removed = true;
        }
    }
    if removed
        && (hooks.is_empty()
            || id == ProviderId::Agy
                && hooks.len() == 1
                && hooks.get("enabled") == Some(&Value::Bool(true)))
    {
        obj.remove(key);
    }
    Ok(())
}

fn update(
    path: &Path,
    id: ProviderId,
    ctx: &HookInstallContext,
    install: bool,
) -> Result<&'static str> {
    ensure!(path.is_absolute(), "expected absolute config path");
    if install {
        ensure!(
            !ctx.hook_script_path.trim().is_empty(),
            "missing hook script path"
        );
    }
    let existing = load(path)?;
    let mut doc = existing
        .as_ref()
        .map(|(v, _)| v.clone())
        .unwrap_or_else(|| json!({}));
    merge(&mut doc, id, &ctx.hook_script_path, install)?;
    if existing.as_ref().is_some_and(|(v, _)| v == &doc) || (!install && existing.is_none()) {
        return Ok("unchanged");
    }
    let mut bytes = serde_json::to_vec_pretty(&doc)?;
    bytes.push(b'\n');
    let mode = existing.as_ref().map_or(0o600, |(_, mode)| *mode);
    atomic_write(path, &bytes, mode, existing.is_some())?;
    Ok(if !install {
        "removed"
    } else if existing.is_some() {
        "updated"
    } else {
        "created"
    })
}

pub(crate) fn configure(
    provider_id: ProviderId,
    ctx: &HookInstallContext,
    install: bool,
) -> Vec<HookInstallReport> {
    let targets = paths(provider_id, ctx);
    if targets.is_empty() {
        return vec![HookInstallReport {
            provider_id,
            path: String::new(),
            action: "skipped".into(),
            note: "no provider config directory available".into(),
        }];
    }
    targets
        .into_iter()
        .map(|target| {
            let (action, note) = match update(&target, provider_id, ctx, install) {
                Ok(action) => (action, String::new()),
                Err(err) => ("skipped", format!("{err:#}")),
            };
            HookInstallReport {
                provider_id,
                path: target.display().to_string(),
                action: action.into(),
                note,
            }
        })
        .collect()
}

/// Keep the shared wrapper whenever we cannot rule out another reference.
pub fn script_in_use(ctx: &HookInstallContext) -> bool {
    let escaped = ctx.hook_script_path.replace('\'', r"'\''");
    [ProviderId::Agy, ProviderId::Claude]
        .into_iter()
        .flat_map(|id| paths(id, ctx))
        .any(|path| match load(&path) {
            Err(_) => true,
            Ok(None) => false,
            Ok(Some((v, _))) => contains(&v, &escaped) || contains(&v, &ctx.hook_script_path),
        })
}

fn contains(v: &Value, needle: &str) -> bool {
    match v {
        Value::String(s) => s.contains(needle),
        Value::Object(m) => m.values().any(|v| contains(v, needle)),
        Value::Array(a) => a.iter().any(|v| contains(v, needle)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::default_registry;
    use std::os::unix::fs::{MetadataExt, symlink};

    fn context(root: &Path) -> HookInstallContext {
        HookInstallContext {
            env: [("HOME".into(), root.display().to_string())].into(),
            hook_script_path: root.join("a 'b; $c.sh").display().to_string(),
        }
    }

    #[test]
    fn install_repair_move_and_remove_preserve_foreign_hooks() {
        for (id, original) in [
            (
                ProviderId::Agy,
                json!({"axon":{"enabled":true,"other":1,"Stop":[{"command":"mine"}]},"siligod":{"enabled":true},"unrelated":42}),
            ),
            (
                ProviderId::Claude,
                json!({"model":"example","hooks":{"Stop":[{"hooks":[{"type":"command","command":"axon-hook.sh --provider claude"}],"other":true},{"hooks":[]}],"Foreign":{"custom":[]}}}),
            ),
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut ctx = context(root.path());
            let path = paths(id, &ctx).remove(0);
            let provider = default_registry().get(id).unwrap();
            assert_eq!(provider.uninstall_hook(&ctx)[0].action, "unchanged");
            assert!(!path.exists());
            assert_eq!(provider.install_hook(&ctx)[0].action, "created");
            assert!(script_in_use(&ctx));
            assert_eq!(provider.uninstall_hook(&ctx)[0].action, "removed");
            assert_eq!(load(&path).unwrap().unwrap().0, json!({}));
            fs::write(&path, original.to_string()).unwrap();
            assert_eq!(provider.install_hook(&ctx)[0].action, "updated");
            let inode = path.metadata().unwrap().ino();
            assert_eq!(provider.install_hook(&ctx)[0].action, "unchanged");
            assert_eq!(path.metadata().unwrap().ino(), inode);
            let old = ctx.clone();
            ctx.hook_script_path.push_str(".new");
            assert_eq!(provider.install_hook(&ctx)[0].action, "updated");
            let contents = load(&path).unwrap().unwrap().0;
            let name = if id == ProviderId::Agy {
                "agy"
            } else {
                "claude"
            };
            assert!(!contains(&contents, &command(&old.hook_script_path, name)));
            assert!(contains(&contents, &command(&ctx.hook_script_path, name)));
            assert!(script_in_use(&ctx));
            assert_eq!(provider.uninstall_hook(&ctx)[0].action, "removed");
            assert!(!script_in_use(&ctx));
            assert_eq!(load(&path).unwrap().unwrap().0, original);
            assert_eq!(provider.uninstall_hook(&ctx)[0].action, "unchanged");
        }
    }

    #[test]
    fn malformed_files_and_symlinks_are_never_replaced() {
        for id in [ProviderId::Claude, ProviderId::Agy] {
            let root = tempfile::tempdir().unwrap();
            let ctx = context(root.path());
            let p = default_registry().get(id).unwrap();
            let path = paths(id, &ctx).remove(0);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            for raw in [
                "{",
                "null",
                "[]",
                r#"{"axon":{"Stop":false},"hooks":{"Stop":false}}"#,
            ] {
                fs::write(&path, raw).unwrap();
                assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
                assert_eq!(p.uninstall_hook(&ctx)[0].action, "skipped");
                assert_eq!(fs::read_to_string(&path).unwrap(), raw);
            }
            fs::remove_file(&path).unwrap();
            symlink(root.path().join("missing"), &path).unwrap();
            assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
            assert!(path.is_symlink());
        }
    }

    #[test]
    fn remove_only_the_managed_handler_within_a_group() {
        let owned = json!({"type":"command","command":command("/old","claude")});
        let foreign = json!({"type":"command","command":"other"});
        let mut v = json!({"hooks":{"Stop":[{"hooks":[owned,foreign],"x":1}]}});
        merge(&mut v, ProviderId::Claude, "/new", false).unwrap();
        assert_eq!(v, json!({"hooks":{"Stop":[{"hooks":[foreign],"x":1}]}}));
    }
}
