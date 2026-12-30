use axon_proto::words::{self, Word};
use std::{fs::File, io::Read, path::Path};

/// Whether this is one of these commands. With an argument they ask nothing.
pub(crate) fn is_one_of(command: &str, names: &[&str]) -> bool {
    names.contains(&command.trim())
}

/// Those that an agent has from the start, with what they do.
pub(crate) fn builtins(list: &[(&str, Word)]) -> Vec<crate::SlashCommand> {
    let command = |(cmd, about): &(&str, Word)| crate::SlashCommand {
        cmd: (*cmd).into(),
        description: (*about).into(),
        group: "builtin".into(),
    };
    list.iter().map(command).collect()
}

/// Stands for the pictures in a message. Older versions wrote `[图片]` and
/// `[图片 ×2]`.
pub(crate) fn picture_mark(count: usize) -> Option<String> {
    match count {
        0 => None,
        1 => Some("[Image]".into()),
        n => Some(format!("[{n} images]")),
    }
}

pub fn clip_line(s: &str, limit: usize) -> String {
    let limit = if limit == 0 { 80 } else { limit };
    let mut line = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().nth(limit).is_some() {
        line = line.chars().take(limit - 1).collect();
        line.push('…');
    }
    line
}

/// Read only the front matter. The body can contain private prompt text.
pub fn read_description(path: &Path) -> String {
    let Ok(file) = File::open(path) else {
        return String::new();
    };
    let mut buf = Vec::new();
    if file.take(16384).read_to_end(&mut buf).is_err() {
        return String::new();
    }
    let text = String::from_utf8_lossy(&buf);
    let mut lines = text.lines();
    if lines.next() != Some("---") {
        return String::new();
    }
    let mut header = lines.take_while(|s| *s != "---");
    let Some(value) = header.find_map(|line| line.strip_prefix("description:")) else {
        return String::new();
    };
    match value.trim() {
        "|" | ">" | "|-" | ">-" => {
            let folded = header
                .take_while(|s| s.is_empty() || s.starts_with([' ', '\t']))
                .collect::<Vec<_>>()
                .join(" ");
            clip_line(&folded, 70)
        }
        s => clip_line(s.trim_matches(['\'', '"']), 70),
    }
}

#[test]
fn descriptions_are_bounded_and_unicode_safe() {
    assert_eq!(clip_line("  你\t好 世界", 4), "你 好…");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("SKILL.md");
    std::fs::write(
        &path,
        "---\r\ndescription: >-\r\n  first\r\n  second\r\nname: other\r\n---\r\nbody",
    )
    .unwrap();
    assert_eq!(read_description(&path), "first second");
}

/// Project commands shadow user commands. Skills and prompts share a namespace.
#[derive(Default)]
pub(crate) struct CommandList {
    seen: std::collections::HashSet<String>,
    entries: Vec<crate::SlashCommand>,
}
impl CommandList {
    pub fn add(&mut self, cmd: String, path: &Path, group: &str, fallback: &str) {
        if !self.seen.insert(cmd.to_lowercase()) {
            return;
        }
        let description = read_description(path);
        self.entries.push(crate::SlashCommand {
            cmd,
            group: group.into(),
            description: if description.is_empty() {
                fallback.into()
            } else {
                description
            },
        })
    }
    pub fn skills(&mut self, root: &Path) {
        let Ok(dir) = std::fs::read_dir(root) else {
            return;
        };
        let mut entries: Vec<_> = dir.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let file = entry.path().join("SKILL.md");
            if !name.starts_with('.') && !name.contains(char::is_control) && file.is_file() {
                self.add(format!("/{name}"), &file, "skill", words::SKILL.get());
            }
        }
    }

    pub fn finish(self) -> Vec<crate::SlashCommand> {
        self.entries
    }
}
