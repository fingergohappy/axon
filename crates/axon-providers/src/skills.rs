//! The skills that come with Axon, in the folders where the agents look for
//! them: one for each Claude account, and `~/.agents/skills`, which Codex, agy,
//! pi and opencode all read. With a copy for each of them they would be listed
//! twice.
//!
//! A skill is only written or removed as long as it is what Axon wrote.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    EnvMap, HookInstallContext, ProviderId, claude::resolve_config_dirs, hook_fs, user_home,
};

macro_rules! files {
    ($($file:literal,)*) => {
        &[$(($file, include_str!(concat!("../../../skills/", $file)))),*]
    };
}
const FILES: &[(&str, &str)] = files![
    "agent-crew/SKILL.md",
    "agent-crew/agents/openai.yaml",
    "agent-crew/scripts/crew-models.py",
    "agent-crew/scripts/tools/agy.py",
    "agent-crew/scripts/tools/codex.py",
    "agent-crew/scripts/tools/pi.py",
    "agent-crew/scripts/tools/zcode.py",
    "axon/SKILL.md",
    "axon-dispatch/SKILL.md",
    "axon-mac/SKILL.md",
    "axon-name/SKILL.md",
    "axon-name/agents/openai.yaml",
    "lane-lead/SKILL.md",
    "lane-lead/agents/openai.yaml",
    "ui-test-lead/SKILL.md",
];
/// The agents that read `~/.agents/skills` and are looked after by the daemon.
const SHARING: [ProviderId; 3] = [ProviderId::Agy, ProviderId::Codex, ProviderId::Pi];

/// The digest of each file of a skill.
type Digests = BTreeMap<String, String>;

/// What Axon wrote, by the folder of the skill. One that is listed and gone was
/// removed by the user.
#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
#[serde(deny_unknown_fields)]
struct Index {
    /// Tells the daemon that looks after them from another one.
    script: String,
    skills: BTreeMap<PathBuf, Digests>,
}

pub struct SkillReport {
    pub path: String,
    pub action: &'static str,
    pub note: String,
}

fn index_file(env: &EnvMap) -> PathBuf {
    Path::new(user_home(env)).join(".local/state/axon/skills.json")
}

fn read_index(path: &Path) -> Result<Index> {
    match fs::read(path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).with_context(|| format!("reading {}", path.display()))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Index::default()),
        Err(e) => Err(e.into()),
    }
}

fn write_index(path: &Path, old: &Index, new: &Index) -> Result<()> {
    if old == new {
        return Ok(());
    }
    if !new.skills.is_empty() {
        let replace = path.try_exists()?;
        return hook_fs::atomic_write(path, &serde_json::to_vec_pretty(new)?, 0o600, replace);
    }
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

/// Accounts may share one folder, and its name must not depend on whether it is
/// there already.
fn resolve(dir: &Path) -> PathBuf {
    match (dir.canonicalize(), dir.parent(), dir.file_name()) {
        (Ok(path), ..) => path,
        (_, Some(parent), Some(name)) => resolve(parent).join(name),
        _ => dir.to_owned(),
    }
}

fn shared(env: &EnvMap) -> PathBuf {
    resolve(&Path::new(user_home(env)).join(".agents/skills"))
}

fn is_used(id: ProviderId, env: &EnvMap) -> bool {
    match id {
        ProviderId::Agy => Some(Path::new(user_home(env)).join(".gemini/antigravity-cli")),
        ProviderId::Codex => crate::codex::home_dir(env),
        ProviderId::Pi => crate::pi::agent_dir("", env),
        _ => None,
    }
    .is_some_and(|dir| dir.is_dir())
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The digest of a file, if there is one. What is behind a link gets none that
/// could be ours.
fn current(folder: &Path, file: &str) -> io::Result<Option<String>> {
    let mut path = folder.to_owned();
    let mut parts = Path::new(file).components().peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let is_folder = parts.peek().is_some();
        if !(is_folder && meta.is_dir() || !is_folder && meta.is_file()) {
            return Ok(Some(String::new()));
        }
    }
    fs::read(path).map(|bytes| Some(digest(&bytes)))
}

fn write(path: &Path, text: &str, replace: bool) -> Result<()> {
    let mode = if text.starts_with("#!") { 0o700 } else { 0o600 };
    hook_fs::atomic_write(path, text.as_bytes(), mode, replace)
}

/// All of it or nothing, because an agent can look at any time.
fn create(folder: &Path, files: &[(&str, &str)]) -> Result<()> {
    let root = folder.parent().context("missing parent directory")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(root)?;
    let tmp = tempfile::Builder::new().prefix(".axon-").tempdir_in(root)?;
    let new = tmp.path().join("skill");
    for (file, text) in files {
        write(&new.join(file), text, false)?;
    }
    fs::rename(new, folder)?;
    Ok(())
}

fn remove(folder: &Path, file: &str) -> io::Result<()> {
    let path = folder.join(file);
    match fs::remove_file(&path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    for dir in path.ancestors().skip(1) {
        // Another file in it is not ours.
        if !dir.starts_with(folder) || fs::remove_dir(dir).is_err() {
            break;
        }
    }
    Ok(())
}

/// Brings one skill to these files, or removes it if there are none. `old`: what
/// is listed for it, and is replaced by the new list. `asked`: one that the
/// user removed comes back.
fn sync(
    folder: &Path,
    files: &[(&str, &str)],
    old: &mut Option<Digests>,
    asked: bool,
) -> Result<&'static str> {
    let new: Digests = files
        .iter()
        .map(|(file, text)| (file.to_string(), digest(text.as_bytes())))
        .collect();
    let removes = files.is_empty();
    let kept = |old: &mut Option<Digests>| {
        if removes {
            *old = None;
        }
        Ok("kept")
    };
    match fs::symlink_metadata(folder) {
        Ok(meta) if !meta.is_dir() => return kept(old),
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if removes {
                *old = None;
            }
            if removes || old.is_some() && !asked {
                return Ok("unchanged");
            }
            create(folder, files)?;
            *old = Some(new);
            return Ok("created");
        }
        Err(e) => return Err(e.into()),
    }
    let listed = old.clone().unwrap_or_default();
    let mut stale = Vec::new();
    for file in listed.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
        let (was, will) = (listed.get(file), new.get(file));
        let ours = match current(folder, file)? {
            // An update that was cut short has left some of both.
            Some(now) => {
                if Some(&now) != will {
                    stale.push(file);
                }
                Some(&now) == was || Some(&now) == will
            }
            None => {
                stale.push(file);
                removes || was.is_none() && old.is_some()
            }
        };
        if !ours {
            return kept(old);
        }
    }
    for file in &stale {
        match files.iter().find(|(name, _)| name == file) {
            Some((_, text)) => write(&folder.join(file), text, listed.contains_key(*file))?,
            None => remove(folder, file)?,
        }
    }
    let action = match (removes, stale.is_empty()) {
        (true, _) => "removed",
        (false, true) => "unchanged",
        (false, false) => "updated",
    };
    *old = (!removes).then_some(new);
    Ok(action)
}

/// The skills of this version, and those of another one that are listed there.
fn install(index: &mut Index, roots: BTreeSet<PathBuf>, asked: bool) -> Vec<SkillReport> {
    let mut wanted: BTreeMap<PathBuf, Vec<(&str, &str)>> = BTreeMap::new();
    for root in &roots {
        for (path, text) in FILES {
            let (name, file) = path.split_once('/').expect("a file of a skill");
            wanted
                .entry(root.join(name))
                .or_default()
                .push((file, text));
        }
        for folder in index.skills.keys().filter(|f| f.parent() == Some(root)) {
            wanted.entry(folder.clone()).or_default();
        }
    }
    apply(index, wanted, asked)
}

fn apply(
    index: &mut Index,
    wanted: BTreeMap<PathBuf, Vec<(&str, &str)>>,
    asked: bool,
) -> Vec<SkillReport> {
    let mut reports = Vec::new();
    for (folder, files) in wanted {
        let mut listed = index.skills.remove(&folder);
        let result = sync(&folder, &files, &mut listed, asked);
        let path = folder.display().to_string();
        if let Some(listed) = listed {
            index.skills.insert(folder, listed);
        }
        let (action, note) = match result {
            Ok("kept") => ("kept", "not from axon, or changed since".into()),
            Ok(action) => (action, String::new()),
            Err(err) => ("skipped", format!("{err:#}")),
        };
        reports.push(SkillReport { path, action, note });
    }
    reports
}

/// What the user asks for with `axon setup`. `off`: the agents that Axon stays
/// away from after this.
pub fn configure(
    ctx: &HookInstallContext,
    ids: &[ProviderId],
    off: &[ProviderId],
    installs: bool,
) -> Result<Vec<SkillReport>> {
    let env = &ctx.env;
    let path = index_file(env);
    let old = read_index(&path)?;
    let mut index = old.clone();
    let claude = ids.contains(&ProviderId::Claude);
    let sharing = ids.iter().any(|id| SHARING.contains(id));
    let reports = if installs {
        index.script = ctx.hook_script_path.clone();
        let mut roots = BTreeSet::new();
        if claude {
            roots.extend(claude_roots(env, false));
        }
        if sharing {
            roots.insert(shared(env));
        }
        install(&mut index, roots, true)
    } else {
        let shared = shared(env);
        let needed = SHARING
            .iter()
            .any(|id| !off.contains(id) && is_used(*id, env));
        // Also those of an account that is not in the environment now.
        let gone = index.skills.keys().filter(|folder| {
            if folder.starts_with(&shared) {
                sharing && !needed
            } else {
                claude
            }
        });
        let gone = gone.map(|folder| (folder.clone(), Vec::new())).collect();
        apply(&mut index, gone, true)
    };
    write_index(&path, &old, &index)?;
    Ok(reports)
}

fn claude_roots(env: &EnvMap, used: bool) -> impl Iterator<Item = PathBuf> {
    resolve_config_dirs(env)
        .into_iter()
        .filter(move |dir| !used || dir.is_dir())
        .map(|dir| resolve(&dir.join("skills")))
}

/// Without the user asking, for the agents in use. See `hook_fs::maintain`.
pub fn maintain(ctx: &HookInstallContext, off: &[ProviderId]) -> Result<Vec<SkillReport>> {
    let env = &ctx.env;
    let path = index_file(env);
    let old = read_index(&path)?;
    if !old.script.is_empty() && old.script != ctx.hook_script_path {
        return Ok(Vec::new());
    }
    let mut index = old.clone();
    index.script = ctx.hook_script_path.clone();
    let mut roots = BTreeSet::new();
    if !off.contains(&ProviderId::Claude) {
        roots.extend(claude_roots(env, true));
    }
    if SHARING
        .iter()
        .any(|id| !off.contains(id) && is_used(*id, env))
    {
        roots.insert(shared(env));
    }
    let reports = install(&mut index, roots, false);
    write_index(&path, &old, &index)?;
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    struct Home(tempfile::TempDir, HookInstallContext);
    impl Home {
        fn new(dirs: &[&str]) -> Self {
            let home = tempfile::tempdir().unwrap();
            for dir in dirs {
                fs::create_dir_all(home.path().join(dir)).unwrap();
            }
            let ctx = HookInstallContext {
                env: [("HOME".into(), home.path().display().to_string())].into(),
                hook_script_path: "/s/axon-hook.sh".into(),
            };
            Self(home, ctx)
        }
        fn path(&self, rel: &str) -> PathBuf {
            self.0.path().join(rel)
        }
        /// The skills with this result.
        fn maintain(&self, action: &str) -> Vec<String> {
            self.those(maintain(&self.1, &[]).unwrap(), action)
        }
        fn setup(&self, installs: bool, action: &str) -> Vec<String> {
            let ids = [ProviderId::Claude, ProviderId::Codex];
            let off: &[_] = if installs { &[] } else { &ids };
            self.those(configure(&self.1, &ids, off, installs).unwrap(), action)
        }
        fn those(&self, reports: Vec<SkillReport>, action: &str) -> Vec<String> {
            let home = self.0.path().canonicalize().unwrap();
            let found = reports.iter().filter(|r| r.action == action);
            found
                .map(|r| {
                    let path = Path::new(&r.path).strip_prefix(&home).unwrap();
                    path.display().to_string()
                })
                .collect()
        }
        /// As if another version had written this skill.
        fn list(&self, folder: &str, files: &[(&str, &str)]) {
            let path = index_file(&self.1.env);
            let mut index = read_index(&path).unwrap();
            let old = index.clone();
            let mut listed = Digests::new();
            for (file, text) in files {
                let path = self.path(folder).join(file);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, text).unwrap();
                listed.insert(file.to_string(), digest(text.as_bytes()));
            }
            let home = self.0.path().canonicalize().unwrap();
            index.skills.insert(home.join(folder), listed);
            write_index(&path, &old, &index).unwrap();
        }
    }

    #[test]
    fn every_skill_of_the_repository_is_in() {
        fn walk(dir: &Path, root: &Path, found: &mut Vec<String>) {
            for entry in fs::read_dir(dir).unwrap().map(|e| e.unwrap()) {
                let (path, meta) = (entry.path(), entry.metadata().unwrap());
                if meta.is_dir() {
                    walk(&path, root, found);
                    continue;
                }
                let name = path.strip_prefix(root).unwrap().display().to_string();
                let text = fs::read_to_string(&path).unwrap();
                let runs = meta.permissions().mode() & 0o100 != 0;
                assert_eq!(runs, text.starts_with("#!"), "{name}");
                found.push(name);
            }
        }
        let root = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../skills"));
        let mut found = Vec::new();
        walk(root, root, &mut found);
        found.sort();
        let mut listed: Vec<_> = FILES.iter().map(|(file, _)| file.to_string()).collect();
        listed.sort();
        assert_eq!(found, listed);
    }

    #[test]
    fn they_follow_the_agents_in_use_and_share_a_folder() {
        let home = Home::new(&[".claude-work", ".gemini/config"]);
        // ~/.gemini alone can belong to another tool.
        assert!(home.maintain("created").is_empty());
        assert!(!home.path(".claude").exists() && !home.path(".agents").exists());
        assert!(!index_file(&home.1.env).exists());

        fs::create_dir_all(home.path(".claude/skills")).unwrap();
        fs::write(home.path(".claude-work/settings.json"), "{}").unwrap();
        symlink(
            home.path(".claude/skills"),
            home.path(".claude-work/skills"),
        )
        .unwrap();
        fs::create_dir_all(home.path(".codex")).unwrap();
        fs::create_dir_all(home.path(".pi/agent")).unwrap();
        let created = home.maintain("created");
        assert_eq!(created.len(), 12);
        assert_eq!(created[0], ".agents/skills/agent-crew");
        assert_eq!(created[6], ".claude/skills/agent-crew");
        assert_eq!(home.maintain("unchanged").len(), 12);

        // The daemon with another script leaves them to this one.
        let mut other = home.1.clone();
        other.hook_script_path = "/other.sh".into();
        assert!(maintain(&other, &[]).unwrap().is_empty());
        let off = [ProviderId::Claude, ProviderId::Codex];
        let left = maintain(&home.1, &off).unwrap();
        assert_eq!(home.those(left, "unchanged").len(), 6);
    }

    #[test]
    fn what_the_user_made_changed_or_removed_stays_so() {
        let home = Home::new(&[".claude/skills/axon", "mine"]);
        fs::write(home.path(".claude/skills/axon/SKILL.md"), "mine").unwrap();
        fs::write(home.path("mine/SKILL.md"), "mine").unwrap();
        symlink(home.path("mine"), home.path(".claude/skills/lane-lead")).unwrap();
        assert_eq!(home.maintain("created").len(), 4);
        let theirs = [".claude/skills/axon", ".claude/skills/lane-lead"];
        assert_eq!(home.maintain("kept"), theirs);

        let changed = home.path(".claude/skills/agent-crew/scripts/tools/pi.py");
        fs::write(&changed, "changed").unwrap();
        fs::remove_dir_all(home.path(".claude/skills/axon-name")).unwrap();
        assert!(home.maintain("created").is_empty() && home.maintain("updated").is_empty());
        assert!(!home.path(".claude/skills/axon-name").exists());
        // Only the one that was removed comes back when the user asks for it.
        let created = home.setup(true, "created");
        assert_eq!(created[6..], [".claude/skills/axon-name"]);
        assert_eq!(fs::read_to_string(&changed).unwrap(), "changed");

        let kept = home.setup(false, "kept");
        assert_eq!(kept, [".claude/skills/agent-crew"]);
        assert!(!index_file(&home.1.env).exists());
        for file in ["agent-crew/SKILL.md", "axon/SKILL.md", "lane-lead/SKILL.md"] {
            assert!(home.path(".claude/skills").join(file).exists());
        }
        assert!(!home.path(".claude/skills/axon-name").exists());
        assert_eq!(
            fs::read_to_string(home.path("mine/SKILL.md")).unwrap(),
            "mine"
        );
    }

    #[test]
    fn a_new_version_replaces_what_the_old_one_wrote() {
        let home = Home::new(&[".claude"]);
        home.maintain("created");
        let folder = ".claude/skills/axon-name";
        home.list(folder, &[("SKILL.md", "old"), ("old/a.md", "a")]);
        home.list(".claude/skills/retired", &[("SKILL.md", "old")]);
        fs::write(home.path(".claude/skills/retired/notes.md"), "mine").unwrap();
        // The update was cut short after its first file.
        let yaml = home.path(folder).join("agents/openai.yaml");
        assert!(yaml.exists());
        assert_eq!(home.maintain("updated"), [folder]);
        assert!(!home.path(folder).join("old").exists());
        assert_eq!(home.maintain("unchanged").len(), 6);
        assert!(!home.path(".claude/skills/retired/SKILL.md").exists());
        assert!(home.path(".claude/skills/retired/notes.md").exists());

        // Nothing is written or removed behind a link.
        fs::rename(yaml.parent().unwrap(), home.path("moved")).unwrap();
        symlink(home.path("moved"), yaml.parent().unwrap()).unwrap();
        assert_eq!(home.maintain("kept"), [folder]);
        assert_eq!(home.setup(false, "kept"), [folder]);
        assert!(home.path("moved/openai.yaml").exists());

        // The same files without the list, as after `cp -R`.
        home.setup(true, "created");
        fs::remove_file(index_file(&home.1.env)).unwrap();
        assert_eq!(home.maintain("unchanged").len(), 5);
        assert_eq!(home.setup(false, "removed").len(), 5);
    }
}
