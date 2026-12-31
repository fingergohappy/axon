use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::{Arc, LazyLock},
};

use super::{
    field,
    session::{config_for, sorted_paths},
};
use crate::{EnvMap, ModelFamilyOption as Family, ModelStateSnapshot as Snapshot, kept::Kept};
use axon_proto::words;
use regex::Regex;
use serde_json::Value;

const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
fn efforts() -> Vec<String> {
    EFFORTS.map(String::from).into()
}
pub(super) fn effort(raw: &str) -> Option<String> {
    let e = raw.trim().to_ascii_lowercase();
    (e == "auto" || EFFORTS.contains(&e.as_str())).then_some(e)
}

fn title(id: &str) -> String {
    let mut name = id.to_owned();
    name[..1].make_ascii_uppercase();
    name
}

fn key(raw: &str) -> Option<(String, (u32, u32), String)> {
    static RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i-u)^claude-([a-z]+)-(\d+)(?:-(\d+))?").unwrap());
    let cap = RE.captures(raw)?;
    let family = cap[1].to_ascii_lowercase();
    let major = cap[2].parse().ok()?;
    let minor = cap.get(3).and_then(|m| m.as_str().parse().ok());
    let mut name = format!("Claude {} {major}", title(&family));
    if let Some(m) = minor {
        name.push_str(&format!(".{m}"))
    }
    Some((family, (major, minor.unwrap_or_default()), name))
}

fn from_settings(settings: &Value) -> Vec<Family> {
    let mut best = BTreeMap::new();
    for id in ["opus", "sonnet", "haiku"] {
        best.insert(id.to_owned(), ((0, 0), format!("Claude {}", title(id))));
    }
    if let Some(keys) = settings["modelSettings"].as_object() {
        for id in keys.keys() {
            if let Some((id, version, label)) = key(id)
                && best.get(&id).is_none_or(|(v, _)| version > *v)
            {
                best.insert(id, (version, label));
            }
        }
    }
    let mut models: Vec<_> = best
        .into_iter()
        .map(|(id, (_, label))| {
            let haiku = id == "haiku";
            let about = |text| words::with_remark(text, format_args!("/model {id}"));
            let description = match id.as_str() {
                "opus" => about(words::MODEL_OPUS.get()),
                "sonnet" => about(words::MODEL_SONNET.get()),
                "haiku" => about(words::MODEL_HAIKU.get()),
                "fable" => about(words::MODEL_FABLE.get()),
                _ => format!("/model {id}"),
            };
            let mut efforts = efforts();
            if haiku {
                efforts.truncate(3)
            }
            Family {
                id: id.clone(),
                short_label: title(&id),
                label,
                description,
                efforts,
                default_effort: if haiku { "medium" } else { "high" }.into(),
                ..Default::default()
            }
        })
        .collect();
    models.sort_by_key(|f| {
        ["opus", "fable", "sonnet", "haiku"]
            .iter()
            .position(|&id| id == f.id)
            .unwrap_or(4)
    });
    models
}

fn settings(dir: &Path) -> Arc<Value> {
    static KEPT: Kept<Arc<Value>> = Kept::new();
    let path = dir.join("settings.json");
    KEPT.get(dir, &[path], |mut read| Arc::new(read.remove(0)))
}

fn catalog(dir: &Path) -> Option<Vec<Family>> {
    static KEPT: Kept<Option<Vec<Family>>> = Kept::new();
    let mut files = sorted_paths(&dir.join("cache/model-catalog"));
    files.retain(|p| p.to_string_lossy().ends_with("-cc.json") && p.is_file());
    KEPT.get(dir, &files, |read| {
        let docs = files.iter().zip(read).filter_map(|(p, doc)| {
            doc["catalog"]["config"]["models"].as_array()?;
            Some((
                doc["fetchedAt"].as_i64().unwrap_or_default(),
                p.metadata().and_then(|m| m.modified()).ok(),
                doc,
            ))
        });
        let last = docs.max_by_key(|(stamp, modified, _)| (*stamp, *modified));
        last.and_then(|(.., doc)| families(&doc))
    })
}

fn families(doc: &Value) -> Option<Vec<Family>> {
    let models: Vec<_> = doc["catalog"]["config"]["models"]
        .as_array()?
        .iter()
        .filter(|m| {
            m["section"] == "main"
                && m["disabled"] != true
                && m["deprecated"] != true
                && !field(m, "id").is_empty()
        })
        .collect();
    if models.is_empty() {
        return None;
    }
    let mut counts = BTreeMap::new();
    for m in &models {
        *counts
            .entry(field(&m["runtime"], "family").to_ascii_lowercase())
            .or_insert(0usize) += 1;
    }
    Some(
        models
            .into_iter()
            .map(|m| {
                let runtime = &m["runtime"];
                let family = field(runtime, "family").to_ascii_lowercase();
                let raw = field(m, "id");
                let id = if !family.is_empty() && counts[&family] == 1 {
                    family
                } else {
                    raw.into()
                };
                let name = match field(m, "name") {
                    "" => key(raw)
                        .map(|(_, _, label)| label)
                        .unwrap_or_else(|| raw.into()),
                    n => n.into(),
                };
                let label = if name.to_ascii_lowercase().starts_with("claude ") {
                    name.clone()
                } else {
                    format!("Claude {name}")
                };
                let short_label = match field(m, "short_name") {
                    "" => name,
                    s => s.into(),
                };
                let description = match field(m, "description") {
                    "" => format!("/model {id}"),
                    d => words::with_remark(d, format_args!("/model {id}")),
                };
                let levels: Vec<_> = runtime["effort_levels"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(String::from)
                    .collect();
                Family {
                    id,
                    label,
                    short_label,
                    description,
                    efforts: if levels.is_empty() { efforts() } else { levels },
                    default_effort: effort(field(runtime, "default_effort"))
                        .unwrap_or_else(|| "high".into()),
                    ..Default::default()
                }
            })
            .collect(),
    )
}

fn match_id(models: &[Family], token: &str) -> Option<String> {
    if token.is_empty() {
        return None;
    }
    let prefix = format!("claude-{}-", token.to_ascii_lowercase());
    models
        .iter()
        .filter(|m| m.id != "default")
        .find(|m| m.id.eq_ignore_ascii_case(token) || m.short_label.eq_ignore_ascii_case(token))
        .or_else(|| {
            models
                .iter()
                .find(|m| m.id.to_ascii_lowercase().starts_with(&prefix))
        })
        .map(|m| m.id.clone())
}

fn screen_state(screen: &str, snap: &mut Snapshot) {
    static ANSI: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]").unwrap());
    static BANNER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:Claude\s+)?([a-z][a-z0-9]*)(?:\s+\d+(?:\.\d+)*)?(?:\s*\([^)]*\))?\s+with\s+(low|medium|high|xhigh|max|auto)\s+effort").unwrap()
    });
    static STATUS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)^(?:Claude\s+)?([a-z][a-z0-9]*)(?:\s+\d+(?:\.\d+)*)?(?:\s*\([^)]*\))?(?:\s*/\s*(low|medium|high|xhigh|max|auto))?$").unwrap()
    });
    let clean = ANSI.replace_all(screen, "");
    for line in clean
        .lines()
        .rev()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(14)
    {
        for seg in line.split(['|', '│']).map(str::trim) {
            if let Some(cap) = BANNER.captures(seg).or_else(|| STATUS.captures(seg))
                && let Some(id) = match_id(&snap.models, &cap[1])
            {
                snap.current_family_id = id;
                snap.current_effort = cap
                    .get(2)
                    .map(|m| m.as_str().to_ascii_lowercase())
                    .unwrap_or_default();
                if !BANNER.is_match(seg) {
                    snap.current_model_label =
                        seg.split('/').next().unwrap_or_default().trim().into()
                }
                return;
            }
        }
    }
}

fn tail_model(path: &str) -> Option<String> {
    if path.is_empty() {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    file.seek(SeekFrom::Start(len.saturating_sub(65536))).ok()?;
    let mut bytes = Vec::new();
    file.take(65536).read_to_end(&mut bytes).ok()?;
    bytes.split(|&b| b == b'\n').rev().find_map(|line| {
        let v: Value = serde_json::from_slice(line).ok()?;
        if v["isSidechain"] == true {
            return None;
        }
        [field(&v["message"], "model"), field(&v, "model")]
            .into_iter()
            .find(|m| m.starts_with("claude-"))
            .map(String::from)
    })
}

pub(super) fn inspect(screen: &str, transcript: &str, env: &EnvMap) -> Snapshot {
    let dir = config_for(transcript, env);
    let settings = dir.as_ref().map(|dir| settings(dir)).unwrap_or_default();
    let mut models = dir
        .as_deref()
        .and_then(catalog)
        .unwrap_or_else(|| from_settings(&settings));
    models.push(Family {
        id: "default".into(),
        label: words::MODEL_DEFAULT.into(),
        short_label: "Default".into(),
        description: words::with_remark(words::MODEL_RESET, "/model default"),
        efforts: efforts(),
        default_effort: "high".into(),
        ..Default::default()
    });
    let mut snap = Snapshot {
        models,
        available_efforts: efforts(),
        supports_model_switch: true,
        supports_effort_switch: true,
        ..Default::default()
    };
    screen_state(screen, &mut snap);
    if snap.current_family_id.is_empty() {
        let id = tail_model(transcript).unwrap_or_else(|| field(&settings, "model").into());
        snap.current_family_id = match_id(&snap.models, &id)
            .or_else(|| match_id(&snap.models, &key(&id)?.0))
            .unwrap_or_default();
        snap.current_model_id = id;
    }
    if let Some(m) = snap.models.iter().find(|m| m.id == snap.current_family_id) {
        if snap.current_model_label.is_empty() {
            snap.current_model_label = m.label.clone()
        }
        snap.available_efforts = m.efforts.clone();
    }
    if snap.current_effort.is_empty() {
        snap.current_effort = effort(field(&settings, "effortLevel")).unwrap_or_default()
    }
    snap
}
