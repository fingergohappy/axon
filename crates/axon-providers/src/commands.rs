use std::{fs::File, io::Read, path::Path};

/// Shared paste behavior for agents that submit with Enter and have no
/// separate immediate-send shortcut. Keep whitespace-only input intact.
pub(crate) fn paste(text: &str) -> crate::FormattedInput {
    let clean = text.replace("\r\n", "\n").replace('\r', "\n");
    let keys = clean.trim_end_matches([' ', '\t', '\n']);
    let keys = if keys.is_empty() { text } else { keys };
    let heavy = keys.contains('\n') || keys.len() > 400;
    crate::FormattedInput {
        keys: keys.into(),
        enter: true,
        enter_delay_ms: if heavy { 400 } else { 150 },
        ..Default::default()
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
                self.add(format!("/{name}"), &file, "skill", "Skill 快捷命令");
            }
        }
    }

    pub fn finish(self) -> Vec<crate::SlashCommand> {
        self.entries
    }
}
