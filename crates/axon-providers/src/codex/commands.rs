use crate::{EnvMap, SlashCommand, commands::CommandList, user_home};
use axon_proto::words;
use std::{fs, path::Path};

pub(super) fn builtins() -> Vec<SlashCommand> {
    crate::commands::builtins(words::CODEX_COMMANDS)
}

pub(super) fn discover(cwd: &str, transcript: &str, env: &EnvMap) -> Vec<SlashCommand> {
    let dir = super::profile(transcript, env);
    let mut skills = CommandList::default();
    if !cwd.trim().is_empty() {
        skills.skills(&Path::new(cwd).join(".codex/skills"));
        skills.skills(&Path::new(cwd).join(".agents/skills"));
    }
    if let Some(root) = &dir {
        skills.skills(&root.join("skills"));
    }
    if !user_home(env).is_empty() {
        skills.skills(&Path::new(user_home(env)).join(".agents/skills"));
    }
    let mut commands = skills.finish();
    for skill in &mut commands {
        skill.cmd.replace_range(..1, "$");
    }

    let mut prompts = CommandList::default();
    if let Some(entries) = dir.and_then(|root| fs::read_dir(root.join("prompts")).ok()) {
        let mut entries: Vec<_> = entries.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let name = entry.file_name();
            let Some(stem) = name
                .to_str()
                .and_then(|s| s.strip_suffix(".md"))
                .map(str::trim)
            else {
                continue;
            };
            if !stem.is_empty()
                && !stem.starts_with('.')
                && !stem.eq_ignore_ascii_case("readme")
                && !stem.contains(char::is_control)
                && entry.path().is_file()
            {
                prompts.add(
                    format!("/prompts:{stem}"),
                    &entry.path(),
                    "prompt",
                    words::CUSTOM_CODEX_PROMPT.get(),
                );
            }
        }
    }
    commands.extend(prompts.finish());
    commands
}
