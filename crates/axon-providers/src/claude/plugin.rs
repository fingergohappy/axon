//! The plugin that hands messages on to Claude as prompts. Claude loads it by
//! itself from the folder of the skills.
use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};

use super::resolve_config_dirs;
use crate::{EnvMap, HookInstallContext, HookInstallReport, ProviderId, hook_fs};

pub(crate) const NAME: &str = "axon-inbox";
const MARKER: &str = "// axon managed Claude plugin";
const MODULE: &str = "hooks/register.ts";
const SOURCE: &str = include_str!("inbox.ts");
const HOOKS: &str = "{ \"modules\": [\"./register.ts\"] }\n";
const MANIFEST: &str = "{
  \"name\": \"axon-inbox\",
  \"version\": \"1.0.0\",
  \"description\": \"Hands messages from Axon on to Claude\"
}
";

/// Accounts may share one folder of skills.
fn folders(env: &EnvMap) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    resolve_config_dirs(env)
        .into_iter()
        .map(|dir| dir.join("skills"))
        .filter(|dir| seen.insert(dir.canonicalize().unwrap_or_else(|_| dir.clone())))
        .map(|dir| dir.join(NAME))
        .collect()
}

fn read(path: &Path) -> Result<Option<String>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            ensure!(meta.is_file(), "refusing non-regular file or symlink");
            ensure!(meta.len() <= 1 << 20, "file too large to manage");
            Ok(Some(fs::read_to_string(path)?))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Whether there is such a folder, and nothing else in its place.
fn is_folder(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            ensure!(meta.is_dir(), "refusing symlink or non-directory");
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// The module, if there is one. Fails if the folder is not ours.
fn load(folder: &Path) -> Result<Option<String>> {
    if !is_folder(folder)? {
        return Ok(None);
    }
    let hooks = folder.join("hooks");
    let has_hooks = is_folder(&hooks)?;
    is_folder(&folder.join(".claude-plugin"))?;
    let module = read(&folder.join(MODULE))?;
    if module.is_none() {
        // The first file of an installation was never finished.
        let count = |dir| Ok::<_, io::Error>(fs::read_dir(dir)?.count());
        if count(folder)? == usize::from(has_hooks) && (!has_hooks || count(&hooks)? == 0) {
            return Ok(None);
        }
    }
    ensure!(
        module
            .as_ref()
            .is_some_and(|text| text.lines().next() == Some(MARKER)),
        "plugin is not managed by axon"
    );
    Ok(module)
}

fn update(folder: &Path, ctx: &HookInstallContext, install: bool) -> Result<&'static str> {
    let old = load(folder)?;
    if !install {
        if old.is_none() {
            return Ok("unchanged");
        }
        // What tells that it is ours goes last.
        for file in [".claude-plugin/plugin.json", "hooks/hooks.json", MODULE] {
            match fs::remove_file(folder.join(file)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        for dir in [".claude-plugin", "hooks", ""] {
            // Another file in it is not ours.
            let _ = fs::remove_dir(folder.join(dir));
        }
        return Ok("removed");
    }
    let script = &ctx.hook_script_path;
    ensure!(
        Path::new(script).is_absolute() && !script.contains('\0'),
        "expected absolute hook script path"
    );
    let module = SOURCE.replace("__AXON_SCRIPT__", &serde_json::to_string(script)?);
    let mut changed = false;
    for (file, content) in [
        (MODULE, module.as_str()),
        ("hooks/hooks.json", HOOKS),
        (".claude-plugin/plugin.json", MANIFEST),
    ] {
        let path = folder.join(file);
        let current = read(&path)?;
        if current.as_deref() != Some(content) {
            hook_fs::atomic_write(&path, content.as_bytes(), 0o600, current.is_some())
                .with_context(|| format!("writing {file}"))?;
            changed = true;
        }
    }
    Ok(match (changed, old) {
        (false, _) => "unchanged",
        (true, None) => "created",
        (true, Some(_)) => "updated",
    })
}

pub(crate) fn configure(ctx: &HookInstallContext, install: bool) -> Vec<HookInstallReport> {
    folders(&ctx.env)
        .into_iter()
        .map(|dir| hook_fs::report(ProviderId::Claude, &dir, update(&dir, ctx, install)))
        .collect()
}

pub(crate) fn script_in_use(ctx: &HookInstallContext) -> bool {
    let script = serde_json::to_string(&ctx.hook_script_path).unwrap_or_default();
    folders(&ctx.env)
        .iter()
        .any(|dir| matches!(load(dir), Ok(Some(text)) if text.contains(&script)))
}

/// See `hook_fs::maintain`. `config`: the folder of an account. None if the
/// plugin there calls another script.
pub(crate) fn maintain(config: &Path, ctx: &HookInstallContext) -> Option<HookInstallReport> {
    let script = serde_json::to_string(&ctx.hook_script_path).unwrap_or_default();
    let dir = config.join("skills").join(NAME);
    if matches!(load(&dir), Ok(Some(text)) if !text.contains(&script)) {
        return None;
    }
    let result = update(&dir, ctx, true);
    Some(hook_fs::report(ProviderId::Claude, &dir, result))
}

#[test]
fn only_our_own_plugin_is_written_and_removed() {
    let home = tempfile::tempdir().unwrap();
    let ctx = HookInstallContext {
        env: [("HOME".into(), home.path().display().to_string())].into(),
        hook_script_path: "/s/a \"b\".sh".into(),
    };
    let path = |rel: &str| home.path().join(rel);
    let action = |install| {
        let reports = configure(&ctx, install);
        assert_eq!(reports.len(), 1);
        reports[0].action.clone()
    };
    // Two accounts with the same skills.
    fs::create_dir_all(path(".claude/skills")).unwrap();
    fs::create_dir_all(path(".claude-work")).unwrap();
    fs::write(path(".claude-work/settings.json"), "{}").unwrap();
    std::os::unix::fs::symlink(path(".claude/skills"), path(".claude-work/skills")).unwrap();
    assert_eq!(action(false), "unchanged");
    assert!(!script_in_use(&ctx));
    assert_eq!(action(true), "created");
    assert!(script_in_use(&ctx));
    assert_eq!(action(true), "unchanged");
    let module = path(".claude/skills/axon-inbox/hooks/register.ts");
    let text = fs::read_to_string(&module).unwrap();
    assert!(text.contains(r#"const script = "/s/a \"b\".sh""#));
    let manifest = path(".claude/skills/axon-inbox/.claude-plugin/plugin.json");
    fs::remove_file(manifest).unwrap();
    assert_eq!(action(true), "updated");

    // One that calls another script is left to who installed it.
    let mut other = ctx.clone();
    other.hook_script_path = "/other.sh".into();
    assert!(maintain(&path(".claude"), &other).is_none() && !script_in_use(&other));
    let report = maintain(&path(".claude"), &ctx).unwrap();
    assert_eq!(report.action, "unchanged");

    // Nothing is written or removed behind a link.
    let folder = path(".claude/skills/axon-inbox/.claude-plugin");
    fs::rename(&folder, path("moved")).unwrap();
    std::os::unix::fs::symlink(path("moved"), &folder).unwrap();
    for install in [true, false] {
        assert_eq!(action(install), "skipped");
    }
    assert!(path("moved/plugin.json").exists() && module.exists());
    fs::remove_file(&folder).unwrap();

    // An installation that got no further than its folders.
    fs::remove_dir_all(path(".claude/skills/axon-inbox")).unwrap();
    fs::create_dir_all(module.parent().unwrap()).unwrap();
    assert_eq!(action(true), "created");

    fs::write(path(".claude/skills/axon-inbox/notes.md"), "mine").unwrap();
    assert_eq!(action(false), "removed");
    assert!(!module.exists() && path(".claude/skills/axon-inbox/notes.md").exists());
    assert_eq!(
        (action(true), action(false)),
        ("skipped".into(), "skipped".into())
    );
}
