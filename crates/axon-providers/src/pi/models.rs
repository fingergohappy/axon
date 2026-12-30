use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use axon_proto::words;
use regex::Regex;
use tokio::{io::AsyncReadExt, process::Command, sync::Mutex, time::timeout};

use super::{agent_dir, json_file, string, valid_token};
use crate::{
    EnvMap, ModelFamilyOption, ModelStateSnapshot, clip_line, get_env, usage::strip_ansi, user_home,
};

pub(super) const LEVELS: [&str; 7] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];
const TTL: Duration = Duration::from_secs(15 * 60);
const BACKOFF: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(PartialEq, Eq, Hash)]
struct Key {
    dir: PathBuf,
    home: String,
    path: String,
}

struct Entry {
    models: Vec<ModelFamilyOption>,
    next_probe: Instant,
}

type Slot = Arc<Mutex<Option<Entry>>>;

#[derive(Default)]
pub(super) struct Catalog(Mutex<HashMap<Key, Slot>>);

impl Catalog {
    pub(super) async fn get(&self, transcript: &str, env: &EnvMap) -> Vec<ModelFamilyOption> {
        self.get_with_timeout(transcript, env, TIMEOUT).await
    }

    async fn get_with_timeout(
        &self,
        transcript: &str,
        env: &EnvMap,
        deadline: Duration,
    ) -> Vec<ModelFamilyOption> {
        let Some(dir) = agent_dir(transcript, env) else {
            return vec![];
        };
        let key = Key {
            dir: dir.clone(),
            home: user_home(env).into(),
            path: get_env(env, "PATH").into(),
        };
        // Serialize warm-up and inspection for one agent. Other agents never
        // wait for this process, and cancellation releases the slot lock.
        let slot = self.0.lock().await.entry(key).or_default().clone();
        let mut state = slot.lock().await;
        if let Some(entry) = state.as_ref().filter(|e| e.next_probe > Instant::now()) {
            return entry.models.clone();
        }
        let raw = probe(env, &dir, deadline).await.unwrap_or_default();
        let stale = state.as_ref().map(|e| e.models.clone()).unwrap_or_default();
        let (models, ttl) = tokio::task::spawn_blocking(move || {
            let models = parse(&raw, &dir);
            if !models.is_empty() {
                return (models, TTL);
            }
            if !stale.is_empty() {
                return (stale, BACKOFF);
            }
            (fallback(&dir).into_iter().collect(), BACKOFF)
        })
        .await
        .unwrap_or((vec![], BACKOFF));
        *state = Some(Entry {
            next_probe: Instant::now() + ttl,
            models: models.clone(),
        });
        models
    }
}

async fn probe(env: &EnvMap, dir: &Path, deadline: Duration) -> Option<String> {
    if !Path::new(user_home(env)).is_absolute() || get_env(env, "PATH").trim().is_empty() {
        return None;
    }
    const CAP: u64 = 1 << 20;
    let mut child = Command::new("pi")
        .args(["--offline", "--list-models"])
        .env_clear()
        .envs(env)
        .env("PI_CODING_AGENT_DIR", dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut bytes = vec![];
    let read = async {
        let mut pipe = child.stdout.take()?.take(CAP + 1);
        if pipe.read_to_end(&mut bytes).await.ok()? > CAP as usize {
            return None;
        }
        child.wait().await.ok()
    };
    match timeout(deadline, read).await {
        Ok(Some(status)) if status.success() => Some(String::from_utf8_lossy(&bytes).into_owned()),
        Ok(Some(_)) => None,
        _ => {
            let _ = child.kill().await;
            None
        }
    }
}

#[derive(Default)]
struct Metadata {
    label: String,
    reasoning: Option<bool>,
    levels: HashMap<String, bool>,
}

fn metadata(dir: &Path) -> HashMap<String, Metadata> {
    let mut result = HashMap::new();
    for filename in ["models-store.json", "models.json"] {
        let doc = json_file(&dir.join(filename));
        let root = if filename == "models.json" {
            &doc["providers"]
        } else {
            &doc
        };
        let Some(providers) = root.as_object() else {
            continue;
        };
        for (provider, settings) in providers {
            let Some(models) = settings["models"].as_array() else {
                continue;
            };
            for model in models {
                let id = string(&model["id"]);
                if id.is_empty() {
                    continue;
                }
                let key = format!("{provider}/{id}").to_ascii_lowercase();
                let meta = result.entry(key).or_insert_with(Metadata::default);
                let name = string(&model["name"]);
                if !name.is_empty() {
                    meta.label = name.to_owned()
                }
                if let Some(v) = model["reasoning"].as_bool() {
                    meta.reasoning = Some(v)
                }
                if let Some(map) = model["thinkingLevelMap"].as_object() {
                    for (k, v) in map {
                        let k = k.trim().to_ascii_lowercase();
                        if LEVELS.contains(&k.as_str()) && (v.is_null() || !string(v).is_empty()) {
                            meta.levels.insert(k, !v.is_null());
                        }
                    }
                }
            }
        }
    }
    result
}

fn efforts(meta: &Metadata, reasoning: bool) -> Vec<String> {
    if !meta.reasoning.unwrap_or(reasoning) {
        return vec![];
    }
    // Null disables a level. With a mapping present, xhigh and max are opt-in.
    LEVELS
        .into_iter()
        .filter(|level| {
            meta.levels.is_empty()
                || meta
                    .levels
                    .get(*level)
                    .copied()
                    .unwrap_or(!matches!(*level, "xhigh" | "max"))
        })
        .map(String::from)
        .collect()
}

fn parse(raw: &str, dir: &Path) -> Vec<ModelFamilyOption> {
    static SEP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\t+|\s{2,}").unwrap());
    if raw.is_empty() {
        return vec![];
    }
    let meta = metadata(dir);
    let mut seen = HashSet::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut models = vec![];
    for line in strip_ansi(raw).lines() {
        let cols: Vec<_> = SEP.split(line.trim()).map(str::trim).collect();
        let [provider, id, ..] = cols.as_slice() else {
            continue;
        };
        if !valid_token(provider)
            || provider.starts_with('-')
            || !valid_token(id)
            || (provider.eq_ignore_ascii_case("provider") && id.eq_ignore_ascii_case("model"))
        {
            continue;
        }
        let full = format!("{provider}/{id}");
        let key = full.to_ascii_lowercase();
        if !seen.insert(key.clone()) {
            continue;
        }
        *counts.entry(id.to_ascii_lowercase()).or_default() += 1;
        let default = Metadata::default();
        let metadata = meta.get(&key).unwrap_or(&default);
        let reasoning = cols
            .get(4)
            .is_none_or(|v| v.eq_ignore_ascii_case("yes") || v.eq_ignore_ascii_case("true"));
        let efforts = efforts(metadata, reasoning);
        let default_effort = ["high", "medium"]
            .into_iter()
            .find(|e| efforts.iter().any(|s| s == e))
            .or_else(|| efforts.first().map(String::as_str))
            .unwrap_or_default()
            .to_owned();
        let mut desc = vec![*provider];
        if let Some(ctx) = cols.get(2) {
            desc.push(*ctx)
        }
        if efforts.is_empty() {
            desc.push(words::MODEL_DOES_NOT_THINK.get())
        }
        models.push(ModelFamilyOption {
            id: full,
            label: metadata.label.clone(),
            description: clip_line(&desc.join(" · "), 100),
            efforts,
            default_effort,
            ..Default::default()
        });
    }
    for model in &mut models {
        if model.label.is_empty()
            && let Some((provider, id)) = model.id.split_once('/')
        {
            model.label = if counts.get(&id.to_ascii_lowercase()).is_some_and(|n| *n > 1) {
                format!("{id} ({provider})")
            } else {
                id.into()
            };
        }
    }
    models
}

fn fallback(dir: &Path) -> Option<ModelFamilyOption> {
    let doc = json_file(&dir.join("settings.json"));
    let provider = string(&doc["defaultProvider"]);
    let id = string(&doc["defaultModel"]);
    if !valid_token(provider) || !valid_token(id) {
        return None;
    }
    let level = string(&doc["defaultThinkingLevel"]);
    Some(ModelFamilyOption {
        id: format!("{provider}/{id}"),
        label: id.into(),
        description: words::model_from_pi_settings(provider),
        efforts: LEVELS.map(String::from).into(),
        default_effort: if LEVELS.contains(&level) {
            level
        } else {
            "medium"
        }
        .into(),
        ..Default::default()
    })
}

pub(super) fn inspect(models: Vec<ModelFamilyOption>, screen: &str) -> ModelStateSnapshot {
    static THINKING: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?i)^(?:default\s+)?thinking level:\s*(\S+)$").unwrap());
    static MODEL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^model:\s*(\S+)$").unwrap());
    static FOOTER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)(?:\(([a-z0-9._/-]+)\)\s+)?([a-z0-9][a-z0-9._:/-]*)\s*[•·]\s*(?:thinking\s+)?(off|minimal|low|medium|high|xhigh|max)(?:\s*→.*)?$").unwrap()
    });
    static PLAIN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\(([a-z0-9._/-]+)\)\s+([a-z0-9][a-z0-9._:/-]*)$").unwrap()
    });
    let mut state = ModelStateSnapshot {
        supports_model_switch: !models.is_empty(),
        models,
        available_efforts: LEVELS.map(String::from).into(),
        ..Default::default()
    };
    for line in strip_ansi(screen)
        .lines()
        .rev()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(16)
    {
        if state.current_effort.is_empty()
            && let Some(c) = THINKING.captures(line)
        {
            let level = c[1].to_ascii_lowercase();
            if LEVELS.contains(&level.as_str()) {
                state.current_effort = level
            }
        }
        if state.current_model_id.is_empty() {
            if let Some(c) = MODEL.captures(line) {
                state.current_model_id = c[1].into()
            } else if let Some(c) = FOOTER
                .captures(line)
                .or_else(|| line.contains("%/").then(|| PLAIN.captures(line)).flatten())
                && !c[2].eq_ignore_ascii_case("no-model")
            {
                state.current_model_id = match c.get(1) {
                    Some(p) => format!("{}/{}", p.as_str(), &c[2]),
                    None => c[2].into(),
                };
                if state.current_effort.is_empty()
                    && let Some(level) = c.get(3)
                {
                    state.current_effort = level.as_str().to_ascii_lowercase()
                }
            }
        }
        if !state.current_model_id.is_empty() && !state.current_effort.is_empty() {
            break;
        }
    }
    let id = &state.current_model_id;
    let matched = state
        .models
        .iter()
        .find(|m| m.id.eq_ignore_ascii_case(id))
        .or_else(|| {
            state.models.iter().find(|m| {
                m.label.eq_ignore_ascii_case(id)
                    || m.id
                        .split_once('/')
                        .is_some_and(|(_, s)| s.eq_ignore_ascii_case(id))
            })
        });
    if let Some(family) = matched {
        state.current_model_id = family.id.clone();
        state.current_family_id = family.id.clone();
        state.current_model_label = family.label.clone();
        state.available_efforts = family.efforts.clone();
    } else {
        state.current_model_label = state.current_model_id.clone()
    }
    state.supports_effort_switch = !state.available_efforts.is_empty();
    state
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[tokio::test]
    async fn timeout_and_failure_back_off_then_retry_and_keep_stale_success() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let home = root.display().to_string();
        let env = EnvMap::from([
            ("HOME".into(), home.clone()),
            ("PATH".into(), home.clone()),
            ("PI_CODING_AGENT_DIR".into(), home),
        ]);
        let script = root.join("pi");
        let replace = |body: &str| {
            fs::write(
                &script,
                format!("#!/bin/sh\necho x >> \"$HOME/log\"\n{body}\n"),
            )
            .unwrap();
            fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        };
        fs::write(
            root.join("settings.json"),
            r#"{"defaultProvider":"stub","defaultModel":"fallback"}"#,
        )
        .unwrap();
        let catalog = Catalog::default();
        replace("while :; do :; done");
        let models = catalog
            .get_with_timeout("", &env, Duration::from_millis(1500))
            .await;
        assert_eq!(models[0].id, "stub/fallback");
        replace("echo 'demo  real'");
        assert_eq!(catalog.get("", &env).await, models);
        let slot = catalog.0.lock().await.values().next().unwrap().clone();
        {
            let mut state = slot.lock().await;
            let entry = state.as_mut().unwrap();
            assert!(
                entry.next_probe > Instant::now()
                    && entry.next_probe <= Instant::now() + Duration::from_secs(30)
            );
            entry.next_probe = Instant::now();
        }
        let success = catalog.get("", &env).await;
        assert_eq!(success[0].id, "demo/real");
        {
            let mut state = slot.lock().await;
            let entry = state.as_mut().unwrap();
            assert!(entry.next_probe > Instant::now() + Duration::from_secs(800));
            entry.next_probe = Instant::now();
        }
        replace("exit 1");
        assert_eq!(catalog.get("", &env).await, success);
        assert_eq!(catalog.get("", &env).await, success);
        assert_eq!(fs::read_to_string(root.join("log")).unwrap(), "x\nx\nx\n");
    }
}
