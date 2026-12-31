use super::field;
use crate::{ModelFamilyOption as Family, ModelStateSnapshot as Snapshot, clip_line, kept::Kept};
use axon_proto::words;
use regex::Regex;
use serde_json::Value;
use std::{collections::HashSet, fs, path::Path, sync::LazyLock};

const EFFORTS: &[&str] = &[
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
    "max",
    "ultra",
    "persistent",
];

pub(super) fn effort(raw: &str) -> Option<String> {
    let s = raw.trim().to_ascii_lowercase();
    EFFORTS.contains(&s.as_str()).then_some(s)
}

fn defaults() -> Vec<String> {
    ["low", "medium", "high", "xhigh"].map(str::to_owned).into()
}

// Only scalar top-level assignments apply. Ignore profiles and MCP sections.
fn config(dir: &Path) -> (String, String) {
    let mut model = String::new();
    let mut level = String::new();
    let raw = fs::read_to_string(dir.join("config.toml")).unwrap_or_default();
    for line in raw.lines().map(str::trim) {
        if line.starts_with('[') {
            break;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let v = v
            .split('#')
            .next()
            .unwrap_or_default()
            .trim()
            .trim_matches(['"', '\''])
            .trim();
        match k.trim() {
            "model" => model = v.into(),
            "model_reasoning_effort" => level = effort(v).unwrap_or_default(),
            _ => {}
        }
    }
    (model, level)
}

fn catalog(dir: &Path) -> Vec<Family> {
    static KEPT: Kept<Vec<Family>> = Kept::new();
    let path = dir.join("models_cache.json");
    KEPT.get(dir, &[path], |read| families(&read[0]))
}

fn families(cache: &Value) -> Vec<Family> {
    let mut rows = Vec::new();
    let mut seen = HashSet::new();
    for model in cache["models"].as_array().into_iter().flatten() {
        let id = field(model, "slug");
        if id.is_empty() || !seen.insert(id.to_ascii_lowercase()) {
            continue;
        }
        let mut efforts = Vec::new();
        for level in model["supported_reasoning_levels"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let raw = level.as_str().unwrap_or_else(|| field(level, "effort"));
            if let Some(e) = effort(raw)
                && !efforts.contains(&e)
            {
                efforts.push(e);
            }
        }
        if efforts.is_empty() {
            efforts = defaults();
        }
        let default_effort = [field(model, "default_reasoning_level"), "medium", "high"]
            .into_iter()
            .find_map(|e| effort(e).filter(|s| efforts.contains(s)))
            .unwrap_or_else(|| efforts[0].clone());
        let description = match field(model, "description") {
            "" => words::model_efforts(efforts.join(" / ")),
            s => clip_line(s, 100),
        };
        let family = Family {
            id: id.into(),
            label: super::first(model, &["display_name", "slug"]).into(),
            description,
            default_effort,
            efforts,
            ..Default::default()
        };
        rows.push((
            model["visibility"] == "list",
            model["priority"].as_i64().unwrap_or(999),
            family,
        ));
    }
    if rows.iter().any(|r| r.0) {
        rows.retain(|r| r.0)
    }
    rows.sort_by_key(|r| r.1);
    rows.into_iter().map(|r| r.2).collect()
}

fn screen_model(screen: &str) -> Option<(String, String)> {
    static MODEL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            concat!(
                r"(?i)(?:Model changed to\s+([a-z0-9][a-z0-9 ._-]*?)",
                r"|^((?:gpt|o[134]|codex)[a-z0-9._-]*(?:\s+[a-z0-9._-]+){{0,2}}?))",
                r"(?:(?:\s+|\s*/\s*|\s*\()({})\)?)?(?:\s+for this conversation\.?)?$",
            ),
            EFFORTS.join("|"),
        ))
        .unwrap()
    });
    let clean = crate::usage::strip_ansi(screen);
    for line in clean
        .lines()
        .rev()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(16)
    {
        for part in line.split(['·', '|', '│']) {
            if let Some(caps) = MODEL.captures(part.trim()) {
                let id = caps.get(1).or_else(|| caps.get(2))?;
                let level = caps
                    .get(3)
                    .map(|m| m.as_str().to_ascii_lowercase())
                    .unwrap_or_default();
                return Some((id.as_str().to_owned(), level));
            }
        }
    }
    None
}

pub(super) fn inspect(screen: &str, dir: Option<&Path>) -> Snapshot {
    let (model, level) = dir.map(config).unwrap_or_default();
    let mut models = dir.map(catalog).unwrap_or_default();
    if models.is_empty() && !model.is_empty() {
        let mut efforts = defaults();
        if !level.is_empty() && !efforts.contains(&level) {
            efforts.push(level.clone());
        }
        models.push(Family {
            id: model.clone(),
            label: model.clone(),
            description: words::MODEL_FROM_CODEX_CONFIG.into(),
            efforts,
            default_effort: if level.is_empty() {
                "medium".into()
            } else {
                level.clone()
            },
            ..Default::default()
        });
    }
    let (id, current) = screen_model(screen).unwrap_or((model, String::new()));
    let family = models
        .iter()
        .find(|f| f.id.eq_ignore_ascii_case(&id) || f.label.eq_ignore_ascii_case(&id));
    Snapshot {
        current_model_label: family
            .map(|f| f.label.clone())
            .unwrap_or_else(|| id.clone()),
        current_family_id: family.map(|f| f.id.clone()).unwrap_or_default(),
        current_model_id: id,
        current_effort: if current.is_empty() { level } else { current },
        available_efforts: family.map(|f| f.efforts.clone()).unwrap_or_else(defaults),
        supports_model_switch: !models.is_empty(),
        supports_effort_switch: true,
        models,
        is_complete: false,
    }
}
