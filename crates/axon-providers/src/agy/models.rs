use std::collections::HashSet;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use axon_proto::words;
use regex::Regex;
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::timeout;

use super::choice::Choice;
use crate::{EnvMap, ModelFamilyOption, ModelStateSnapshot};

pub(super) const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
const TTL: Duration = Duration::from_secs(15 * 60);
const FAILURE_BACKOFF: Duration = Duration::from_secs(30);
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);
static ANSI: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\x1b\[[0-9;?]*[ -/]*[@-~]").unwrap());
static EFFORT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(.+?)\s*\((low|medium|high|xhigh|max)\)$").unwrap());
static ORCHESTRATOR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^orchestrator\s*\(([^)]+)\)$").unwrap());

#[derive(Default)]
pub(super) struct Catalog(Mutex<Option<Cache>>);

struct Cache {
    home: String,
    path: String,
    next_probe: Instant,
    models: Vec<ModelFamilyOption>,
}

impl Catalog {
    pub(super) async fn get(&self, env: &EnvMap) -> Vec<ModelFamilyOption> {
        let (Some(home), Some(path)) = (env.get("HOME"), env.get("PATH")) else {
            return vec![];
        };
        if home.is_empty() || path.is_empty() {
            return vec![];
        }
        // Serialize probes, including the warm-up, and keep stale results on transient failures.
        let mut cache = self.0.lock().await;
        if cache
            .as_ref()
            .is_some_and(|c| c.home != *home || c.path != *path)
        {
            *cache = None;
        }
        if let Some(c) = cache.as_ref().filter(|c| Instant::now() < c.next_probe) {
            return c.models.clone();
        }
        let models = probe(env, PROBE_TIMEOUT).await;
        let (models, ttl) = if models.is_empty() {
            (
                cache.take().map(|c| c.models).unwrap_or_default(),
                FAILURE_BACKOFF,
            )
        } else {
            (models, TTL)
        };
        *cache = Some(Cache {
            home: home.clone(),
            path: path.clone(),
            next_probe: Instant::now() + ttl,
            models: models.clone(),
        });
        models
    }
}

pub(super) async fn probe(env: &EnvMap, deadline: Duration) -> Vec<ModelFamilyOption> {
    use tokio::io::AsyncReadExt;

    const CAP: u64 = 1 << 20;
    let Ok(mut child) = Command::new("agy")
        // All that start in the same second have one log, and each one empties it. This is
        // asked just when an agy starts.
        .args(["--log-file", "/dev/null", "models"])
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
    else {
        return vec![];
    };
    let mut stdout = Vec::new();
    let read = async {
        let mut pipe = child.stdout.take()?.take(CAP + 1);
        if pipe.read_to_end(&mut stdout).await.ok()? > CAP as usize {
            return None;
        }
        child.wait().await.ok()
    };
    match timeout(deadline, read).await {
        Ok(Some(status)) if status.success() => parse_models(&String::from_utf8_lossy(&stdout)),
        Ok(Some(_)) => vec![],
        _ => {
            // Reap on timeouts and output overflow, even when this is a short-lived runtime.
            let _ = child.kill().await;
            vec![]
        }
    }
}

fn parse_models(raw: &str) -> Vec<ModelFamilyOption> {
    static LINE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^([a-z0-9][a-z0-9._-]{2,})(?:\t+|\s{2,})(.+)$").unwrap());
    static SLUG: LazyLock<Regex> = LazyLock::new(|| Regex::new("[^a-z0-9]+").unwrap());
    let mut seen = HashSet::new();
    let mut families: Vec<ModelFamilyOption> = vec![];
    for line in ANSI.replace_all(raw, "").lines() {
        let Some(caps) = LINE.captures(line.rsplit('\r').next().unwrap_or_default().trim()) else {
            continue;
        };
        let (id, label) = (&caps[1], caps[2].trim());
        if !seen.insert(id.to_owned()) {
            continue;
        }
        if let Some(c) = EFFORT.captures(label) {
            let base = c[1].trim();
            let effort = c[2].to_ascii_lowercase();
            let family = match families
                .iter_mut()
                .find(|f| f.label.eq_ignore_ascii_case(base) && !f.efforts.is_empty())
            {
                Some(f) => f,
                None => {
                    let key = base.to_ascii_lowercase();
                    let slug = SLUG.replace_all(&key, "-");
                    let slug = slug.trim_matches('-');
                    families.push(ModelFamilyOption {
                        id: if slug.is_empty() { id } else { slug }.into(),
                        label: base.into(),
                        ..Default::default()
                    });
                    families.last_mut().unwrap()
                }
            };
            if family
                .variant_ids
                .insert(effort.clone(), id.into())
                .is_none()
            {
                family.efforts.push(effort);
            }
        } else {
            families.push(ModelFamilyOption {
                id: id.into(),
                label: label.into(),
                description: words::MODEL_FIXED_EFFORT.into(),
                variant_ids: [("default".into(), id.into())].into(),
                ..Default::default()
            });
        }
    }
    for f in families.iter_mut().filter(|f| !f.efforts.is_empty()) {
        f.efforts
            .sort_by_key(|e| EFFORTS.iter().position(|&v| v == e));
        f.default_effort = ["high", "medium"]
            .into_iter()
            .find(|&e| f.variant_ids.contains_key(e))
            .unwrap_or(&f.efforts[0])
            .into();
        f.description = words::model_efforts(f.efforts.join(" / "));
    }
    families
}

pub(super) fn switch(family: &ModelFamilyOption, effort: &str) -> String {
    let effort = effort.trim().to_ascii_lowercase();
    let choices = match family.efforts.first() {
        None => ["default"; 3],
        Some(first) => [&*effort, &family.default_effort, first],
    };
    let id = choices
        .iter()
        .find_map(|&key| family.variant_ids.get(key).filter(|s| !s.is_empty()))
        .unwrap_or(&family.id);
    if id.is_empty() || id.contains(|ch: char| ch.is_whitespace() || ch.is_control()) {
        return String::new();
    }
    format!("/model {id}")
}

/// What the status line of agy says about the model.
#[derive(Clone, PartialEq)]
pub(super) struct Shown {
    model: String,
    /// What plans in an Orchestrator.
    planner: Option<String>,
}

/// The status line of agy is the last line of the screen. The user can have a
/// program that writes another one, which mostly begins with the model.
fn status_line(screen: &str, models: &[ModelFamilyOption]) -> Option<Shown> {
    static OWN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?:^|\s)[a-z-]+ · (Orchestrator · )?([^·]+) · (low|medium|high|xhigh|max)(?: ·|$)",
        )
        .unwrap()
    });
    let screen = ANSI.replace_all(screen, "");
    let lines = screen.lines().rev().map(str::trim);
    let mut lines = lines.filter(|s| !s.is_empty()).take(16);
    let last = lines.next()?;
    if let Some(caps) = OWN.captures(last) {
        let model = format!("{} ({})", caps[2].trim(), &caps[3]);
        return Some(match caps.get(1) {
            Some(_) => Shown {
                model: orchestrator(&caps[2]),
                planner: Some(model),
            },
            None => Shown {
                model,
                planner: None,
            },
        });
    }
    // Without a separator it may be an item of a menu, or text of a reply.
    std::iter::once(last).chain(lines).find_map(|line| {
        let (head, _) = line.split_once(['│', '|'])?;
        let head = head.trim_start_matches('●').trim();
        let is_model = EFFORT.is_match(head)
            || ORCHESTRATOR.is_match(head)
            || models.iter().any(|f| f.label.eq_ignore_ascii_case(head));
        is_model.then(|| Shown {
            model: head.into(),
            planner: None,
        })
    })
}

pub(super) fn is_orchestrator(model: &str) -> bool {
    ORCHESTRATOR.is_match(model)
}

/// As agy calls an Orchestrator with this planner.
fn orchestrator(planner: &str) -> String {
    let planner = planner.trim();
    let name = planner.strip_prefix("Gemini ").unwrap_or(planner);
    format!("Orchestrator ({name})")
}

pub(super) fn inspect(
    models: Vec<ModelFamilyOption>,
    screen: &str,
    path: &str,
    choice: &mut Choice,
    // Whether the log could be read.
    is_logged: bool,
) -> ModelStateSnapshot {
    let mut state = ModelStateSnapshot {
        supports_model_switch: !models.is_empty(),
        supports_effort_switch: true,
        available_efforts: EFFORTS[..3].iter().map(|s| s.to_string()).collect(),
        // Without the list there is no id for the name.
        is_complete: is_logged && !models.is_empty(),
        models,
        ..Default::default()
    };
    let line = status_line(screen, &state.models);
    if line.is_some() {
        choice.shown.clone_from(&line);
    }
    let shown = choice.shown.clone();
    let line = line.filter(|_| !is_logged).map(|line| line.model);
    let model = line.or_else(|| choice.model());
    let Some(mut model) = model.or_else(|| Some(shown.as_ref()?.model.clone())) else {
        return state;
    };
    let mut effort = None;
    if ORCHESTRATOR.is_match(&model) {
        let answered = choice.planner(path);
        let is_read = answered.is_ok();
        let answered = answered.ok().flatten();
        let label = answered.as_ref().and_then(|id| label_of(id, &state.models));
        let shown = shown.filter(|s| ORCHESTRATOR.is_match(&s.model));
        let planner = label.or_else(|| shown?.planner);
        if let Some(caps) = planner.as_ref().and_then(|p| EFFORT.captures(p)) {
            // The name in the log stays the same with any planner.
            model = orchestrator(&caps[1]);
            effort = Some(caps[2].to_ascii_lowercase());
        } else if !is_read || (answered.is_some() && state.models.is_empty()) {
            // There is a planner, but not known which one until the file or
            // the list of the models can be read.
            state.is_complete = false;
            state.supports_effort_switch = false;
            state.available_efforts.clear();
            return state;
        }
    }
    identify(&model, &mut state);
    if let Some(effort) = effort {
        state.current_effort = effort;
    }
    state.supports_effort_switch = !state.available_efforts.is_empty();
    state
}

/// Such as "Gemini Neon (high)" for the id of that model.
fn label_of(id: &str, models: &[ModelFamilyOption]) -> Option<String> {
    models.iter().find_map(|family| {
        let mut variants = family.variant_ids.iter();
        let (effort, _) = variants.find(|(_, v)| v.eq_ignore_ascii_case(id))?;
        Some(format!("{} ({effort})", family.label))
    })
}

fn with_effort(label: &str, effort: &str) -> String {
    let mut title = effort.to_owned();
    title[..1].make_ascii_uppercase();
    format!("{label} ({title})")
}

/// The one with this name or id: its family, its effort and its id.
fn find<'a>(
    query: &str,
    models: &'a [ModelFamilyOption],
) -> Option<(&'a ModelFamilyOption, &'a String, &'a String)> {
    let suffix = EFFORT.captures(query);
    let base = suffix
        .as_ref()
        .map_or(query, |c| c.get(1).unwrap().as_str().trim());
    models.iter().find_map(|family| {
        let (effort, id) = family.variant_ids.iter().find(|(effort, id)| {
            let has_effort = match &suffix {
                Some(c) => effort.eq_ignore_ascii_case(&c[2]),
                None => *effort == "default",
            };
            (base.eq_ignore_ascii_case(&family.label) && has_effort)
                || query.eq_ignore_ascii_case(id)
        })?;
        Some((family, effort, id))
    })
}

/// The id of the model with this name, only if it is in the list.
pub(super) fn id_of(name: &str, models: &[ModelFamilyOption]) -> Option<String> {
    find(name, models).map(|(_, _, id)| id.clone())
}

fn identify(query: &str, state: &mut ModelStateSnapshot) {
    if let Some((family, effort, id)) = find(query, &state.models) {
        state.current_model_id = id.clone();
        state.current_family_id = family.id.clone();
        state.available_efforts = family.efforts.clone();
        state.current_model_label = family.label.clone();
        if effort != "default" {
            state.current_effort = effort.clone();
            state.current_model_label = with_effort(&family.label, effort);
        }
        return;
    }
    let suffix = EFFORT.captures(query);
    let base = suffix
        .as_ref()
        .map_or(query, |c| c.get(1).unwrap().as_str().trim());
    // What is chosen is known even if the list of the models is not.
    state.current_model_label = base.into();
    if let Some(caps) = suffix {
        state.current_effort = caps[2].to_ascii_lowercase();
        state.current_model_label = with_effort(base, &state.current_effort);
    } else if let Some(caps) = ORCHESTRATOR.captures(query) {
        state.current_model_id = match caps[1].trim().to_ascii_lowercase().as_str() {
            "neon" => "gemini-pro-orchestrator-neon",
            "carbon" => "gemini-pro-orchestrator",
            _ => "",
        }
        .into();
        state.current_family_id = state.current_model_id.clone();
        state.available_efforts.clear();
    } else {
        state.current_model_id = query.into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentProvider, agy::AgyProvider};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use tempfile::TempDir;

    #[tokio::test]
    async fn failed_probes_back_off_with_or_without_a_stale_catalog() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().to_str().unwrap().to_owned();
        let env = EnvMap::from([("HOME".into(), root.clone()), ("PATH".into(), root)]);
        let exe = dir.path().join("agy");
        fs::write(
            &exe,
            r#"#!/bin/sh
echo "$*" >> "$HOME/count"
[ -f "$HOME/online" ] || exit 1
echo "sample  Sample"
"#,
        )
        .unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
        let count = || {
            fs::read_to_string(dir.path().join("count"))
                .unwrap()
                .lines()
                .count()
        };
        let catalog = Catalog::default();
        let start = Instant::now();
        let (first, second) = tokio::join!(catalog.get(&env), catalog.get(&env));
        // An agy that starts at the same time has the same log, and would lose what it wrote.
        let args = fs::read_to_string(dir.path().join("count")).unwrap();
        assert_eq!(args, "--log-file /dev/null models\n");
        assert!(first.is_empty() && second.is_empty());
        assert_eq!(count(), 1);
        let retry = catalog.0.lock().await.as_ref().unwrap().next_probe;
        assert!(retry >= start + Duration::from_secs(30));
        assert!(retry <= Instant::now() + Duration::from_secs(60));

        let online = dir.path().join("online");
        fs::write(&online, "").unwrap();
        assert!(catalog.get(&env).await.is_empty());
        catalog.0.lock().await.as_mut().unwrap().next_probe = Instant::now();
        let models = catalog.get(&env).await;
        assert_eq!(models[0].id, "sample");
        assert_eq!(count(), 2);

        fs::remove_file(&online).unwrap();
        catalog.0.lock().await.as_mut().unwrap().next_probe = Instant::now();
        assert_eq!(catalog.get(&env).await, models);
        assert_eq!(catalog.get(&env).await, models);
        assert_eq!(count(), 3);
    }

    #[test]
    fn model_inspection_yields_while_blocking_pool_is_busy() {
        let dir = TempDir::new().unwrap();
        let env = EnvMap::from([("HOME".into(), dir.path().to_str().unwrap().to_owned())]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || wait.recv());
            let provider = AgyProvider::default();
            let mut inspect =
                provider.inspect_model_state(0, "Orchestrator (Carbon) │ ctx", "", &env);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(inspect.as_mut().poll(&mut cx).is_pending());
            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            let state = inspect.await.unwrap();
            assert_eq!(state.current_model_id, "gemini-pro-orchestrator");
        });
    }
}
