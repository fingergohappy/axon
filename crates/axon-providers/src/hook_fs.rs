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
const AGY: &[&str] = &[
    "SessionStart",
    "PreInvocation",
    "PreToolUse",
    "PostToolUse",
    "Stop",
];
const CODEX: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
    "PermissionRequest",
    "Stop",
    "Interrupt",
    "SessionEnd",
];
const CLAUDE: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PermissionRequest",
    "PostToolUse",
    "PostToolUseFailure",
    "PostToolBatch",
    "Notification",
    "Stop",
    "StopFailure",
    "SubagentStop",
    "Interrupt",
    "SessionEnd",
];

/// After these a process waits for messages to Claude and wakes it. If one is
/// waiting already, the next ends at once.
const CLAUDE_WAITS: &[&str] = &["SessionStart", "Stop"];

const DAY: u32 = 24 * 60 * 60;

/// The script for them, next to that of the other hooks.
pub fn wait_script(path: &str) -> String {
    format!("{path}.wait")
}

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
        ProviderId::Codex => crate::codex::home_dir(&ctx.env)
            .map(|dir| dir.join("hooks.json"))
            .into_iter()
            .collect(),
        ProviderId::Claude => resolve_config_dirs(&ctx.env)
            .into_iter()
            .map(|dir| dir.join("settings.json"))
            .collect(),
        _ => vec![],
    }
}

pub(crate) fn check_parents(path: &Path, ctx: &HookInstallContext, min_depth: usize) -> Result<()> {
    let home = Path::new(user_home(&ctx.env));
    for (depth, p) in path.ancestors().skip(1).enumerate() {
        if depth >= min_depth && (p == home || !home.is_absolute() || !p.starts_with(home)) {
            break;
        }
        match fs::symlink_metadata(p) {
            Ok(meta) => ensure!(
                meta.is_dir(),
                "refusing symlink or non-directory {}",
                p.display()
            ),
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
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
    // Without this the old file can be back after a power failure.
    let _ = fs::File::open(dir).and_then(|dir| dir.sync_all());
    Ok(())
}

fn group(event: &str, provider: &str, handlers: &[Value]) -> Value {
    if provider == "codex" {
        let matcher = if event == "PreToolUse" {
            "request_user_input|request_user_input_async"
        } else {
            ""
        };
        return json!({"matcher":matcher,"hooks":handlers});
    }
    match event {
        "PreToolUse" if provider == "agy" => json!({"matcher":"ask_question","hooks":handlers}),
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

fn owned_count(entries: &[Value], provider: &str) -> usize {
    entries
        .iter()
        .flat_map(|e| std::iter::once(e).chain(e["hooks"].as_array().into_iter().flatten()))
        .filter(|h| owned(h, provider))
        .count()
}

fn merge(doc: &mut Value, id: ProviderId, path: &str, install: bool) -> Result<()> {
    let (provider, key, events) = match id {
        ProviderId::Agy => ("agy", "axon", AGY),
        ProviderId::Claude => ("claude", "hooks", CLAUDE),
        ProviderId::Codex => ("codex", "hooks", CODEX),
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
        if install {
            // This one waits for an answer that the user gives elsewhere.
            let asks = id == ProviderId::Claude && event == "PermissionRequest";
            let timeout = if asks { DAY } else { 5 };
            let handler =
                json!({"type":"command","command":command(path,provider),"timeout":timeout});
            let entry = if id == ProviderId::Agy && !matches!(event, "PreToolUse" | "PostToolUse") {
                handler
            } else {
                group(event, provider, &[handler])
            };
            let mut wanted = vec![entry];
            if id == ProviderId::Claude && CLAUDE_WAITS.contains(&event) {
                let command = command(&wait_script(path), provider);
                let handler =
                    json!({"type":"command","command":command,"asyncRewake":true,"timeout":DAY});
                wanted.push(group(event, provider, &[handler]));
            }
            // Leave them where they are. Another tool may want to be last as well.
            if wanted.iter().all(|w| entries.contains(w))
                && owned_count(entries, provider) == wanted.len()
            {
                continue;
            }
            strip(entries, provider, event);
            entries.extend(wanted);
            continue;
        }
        strip(entries, provider, event);
        if before > 0 && entries.is_empty() {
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
    if id == ProviderId::Codex {
        check_parents(path, ctx, 1)?;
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
    let mut reports: Vec<_> = targets
        .into_iter()
        .map(|target| {
            let result = update(&target, provider_id, ctx, install);
            report(provider_id, &target, result)
        })
        .collect();
    if provider_id == ProviderId::Claude {
        reports.extend(crate::claude::plugin::configure(ctx, install));
    }
    reports
}

pub(crate) fn report(
    provider_id: ProviderId,
    path: &Path,
    result: Result<&'static str>,
) -> HookInstallReport {
    let (action, note) = match result {
        Ok(action) => (action, String::new()),
        Err(err) => ("skipped", format!("{err:#}")),
    };
    HookInstallReport {
        provider_id,
        path: path.display().to_string(),
        action: action.into(),
        note,
    }
}

/// Install the hooks that are missing or out of date, without the user asking.
/// So leave out agents that were never used here, those in `off`, and hooks
/// that call another script.
pub fn maintain(ctx: &HookInstallContext, off: &[ProviderId]) -> Vec<HookInstallReport> {
    let mut reports = Vec::new();
    for id in [ProviderId::Agy, ProviderId::Claude, ProviderId::Codex] {
        if off.contains(&id) {
            continue;
        }
        for path in paths(id, ctx) {
            let used = match id {
                ProviderId::Agy => path.ancestors().nth(2).map(|p| p.join("antigravity-cli")),
                _ => path.parent().map(Path::to_owned),
            };
            if let Some(dir) = used
                && dir.is_dir()
                && !calls_another_script(&path, id, ctx)
            {
                if id == ProviderId::Claude {
                    reports.extend(crate::claude::plugin::maintain(&dir, ctx));
                }
                let result = update(&path, id, ctx, true);
                reports.push(report(id, &path, result));
            }
        }
    }
    if !off.contains(&ProviderId::Pi) {
        reports.extend(crate::pi::maintain_hook(ctx));
    }
    reports
}

fn calls_another_script(path: &Path, id: ProviderId, ctx: &HookInstallContext) -> bool {
    fn any(v: &Value, ours: &[String]) -> bool {
        match v {
            Value::String(s) => s.starts_with(MARKER) && !ours.contains(s),
            Value::Object(m) => m.values().any(|v| any(v, ours)),
            Value::Array(a) => a.iter().any(|v| any(v, ours)),
            _ => false,
        }
    }
    let provider = match id {
        ProviderId::Agy => "agy",
        ProviderId::Codex => "codex",
        _ => "claude",
    };
    let script = &ctx.hook_script_path;
    let ours = [script.clone(), wait_script(script)].map(|path| command(&path, provider));
    matches!(load(path), Ok(Some((doc, _))) if any(&doc, &ours))
}

// An override may be absent from a later setup invocation. Remember the
// non-default hook locations beside the wrapper and verify the actual files
// on uninstall. The index never authorizes writes to a recorded location.
#[derive(serde::Serialize, serde::Deserialize, Default, PartialEq)]
#[serde(deny_unknown_fields)]
struct Profiles {
    axon_managed_hook_profiles: std::collections::BTreeSet<PathBuf>,
}

fn profile_file(ctx: &HookInstallContext) -> PathBuf {
    PathBuf::from(format!("{}.axon-profiles.json", ctx.hook_script_path))
}

fn read_profiles(path: &Path) -> Result<Option<Profiles>> {
    let Some((doc, _)) = load(path)? else {
        return Ok(None);
    };
    let profiles: Profiles = serde_json::from_value(doc).context("unmanaged profile index")?;
    for p in &profiles.axon_managed_hook_profiles {
        ensure!(
            p.is_absolute()
                && (p.ends_with("hooks.json")
                    || p.ends_with("settings.json")
                    || p.ends_with("extensions/axon-hook.ts")),
            "invalid hook profile"
        );
    }
    Ok(Some(profiles))
}

fn json_in_use(path: &Path, ctx: &HookInstallContext) -> bool {
    let escaped = ctx.hook_script_path.replace('\'', r"'\''");
    match load(path) {
        Err(_) => true,
        Ok(None) => false,
        Ok(Some((v, _))) => contains(&v, &escaped) || contains(&v, &ctx.hook_script_path),
    }
}

fn profile_in_use(path: &Path, ctx: &HookInstallContext) -> bool {
    if path.ends_with("extensions/axon-hook.ts") {
        crate::pi::extension_in_use(path, ctx)
    } else if path.ends_with("settings.json") {
        // Claude supports directory aliases. Still reject a symlink at the file itself.
        json_in_use(path, ctx)
    } else {
        check_parents(path, ctx, 1).is_err() || json_in_use(path, ctx)
    }
}

/// Track successful custom installs even when a different provider failed.
/// A malformed or symlinked index must never cause a wrapper to be removed.
pub fn update_profiles(ctx: &HookInstallContext, reports: &[HookInstallReport]) -> Result<()> {
    let path = profile_file(ctx);
    let old = read_profiles(&path)?;
    let mut next = Profiles::default();
    let refs = &mut next.axon_managed_hook_profiles;
    if let Some(index) = &old {
        refs.extend(
            index
                .axon_managed_hook_profiles
                .iter()
                .filter(|p| profile_in_use(p, ctx))
                .cloned(),
        );
    }
    for report in reports {
        let key = match report.provider_id {
            ProviderId::Claude => "CLAUDE_CONFIG_DIR",
            ProviderId::Pi => "PI_CODING_AGENT_DIR",
            ProviderId::Codex => "CODEX_HOME",
            _ => continue,
        };
        if !crate::get_env(&ctx.env, key).trim().is_empty()
            && report.action != "skipped"
            // The settings of the same account are listed, and stand for it.
            && !Path::new(&report.path).ends_with(crate::claude::plugin::NAME)
            && profile_in_use(Path::new(&report.path), ctx)
        {
            refs.insert(PathBuf::from(&report.path));
        }
    }
    if refs.is_empty() {
        if old.is_some() {
            fs::remove_file(path)?;
        }
    } else if old.as_ref() != Some(&next) {
        atomic_write(
            &path,
            &serde_json::to_vec_pretty(&next)?,
            0o600,
            old.is_some(),
        )?;
    }
    Ok(())
}

/// Keep the shared wrapper whenever we cannot rule out another reference.
pub fn script_in_use(ctx: &HookInstallContext) -> bool {
    let mut defaults = ctx.clone();
    defaults.env.remove("CODEX_HOME");
    defaults.env.remove("PI_CODING_AGENT_DIR");
    let profiles = read_profiles(&profile_file(ctx));
    match profiles {
        Err(_) => return true,
        Ok(Some(p))
            if p.axon_managed_hook_profiles
                .iter()
                .any(|path| profile_in_use(path, ctx)) =>
        {
            return true;
        }
        _ => {}
    }
    [ctx, &defaults].into_iter().any(|cfg| {
        crate::pi::script_in_use(cfg)
            || paths(ProviderId::Codex, cfg)
                .iter()
                .any(|path| profile_in_use(path, ctx))
    }) || [ProviderId::Agy, ProviderId::Claude]
        .into_iter()
        .flat_map(|id| paths(id, ctx))
        .any(|path| json_in_use(&path, ctx))
        || crate::claude::plugin::script_in_use(ctx)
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
                ProviderId::Codex,
                json!({"hooks":{"Stop":[{"hooks":[{"type":"command","command":"other"}]}],"AnotherEvent":[{}]},"extra":true}),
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
            } else if id == ProviderId::Codex {
                "codex"
            } else {
                "claude"
            };
            if id == ProviderId::Claude {
                assert!(
                    contents["hooks"]["PostToolUseFailure"].is_array(),
                    "Claude hooks must include PostToolUseFailure"
                );
                let asks = &contents["hooks"]["PermissionRequest"][0]["hooks"][0];
                assert_eq!(asks["timeout"], DAY);
                let batch = &contents["hooks"]["PostToolBatch"][0]["hooks"][0];
                // It must not overtake the next request for permission.
                assert!(batch["async"].is_null() && batch["timeout"] == 5);
                let wait = command(&wait_script(&ctx.hook_script_path), name);
                for event in ["SessionStart", "Stop"] {
                    let groups = contents["hooks"][event].as_array().unwrap();
                    let handler = |g: &Value| g["hooks"][0]["command"] == wait;
                    assert_eq!(groups.iter().filter(|g| handler(g)).count(), 1, "{event}");
                }
            }
            if id == ProviderId::Agy {
                // agy ignores a handler for tools that is not in a group.
                let group = &contents["axon"]["PreToolUse"][0];
                assert_eq!(group["matcher"], "ask_question");
                assert!(group["hooks"][0]["command"].is_string());
            }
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
        for id in [ProviderId::Claude, ProviderId::Agy, ProviderId::Codex] {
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

    #[test]
    fn codex_declines_redirected_config_root() {
        let tmp = tempfile::tempdir().unwrap();
        let ctx = context(tmp.path());
        symlink(tmp.path(), tmp.path().join(".codex")).unwrap();
        let p = default_registry().get(ProviderId::Codex).unwrap();
        assert_eq!(p.install_hook(&ctx)[0].action, "skipped");
        assert_eq!(p.uninstall_hook(&ctx)[0].action, "skipped");
        assert!(!tmp.path().join("hooks.json").exists());
    }
}
