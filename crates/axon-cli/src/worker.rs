//! `axon worker`: agents without a terminal, one process per turn.
use anyhow::{Context, Result, bail, ensure};
use axon_proto::{
    address::{ChannelId, PaneKey, is_worker_id},
    headless::{CreateWorkerRequest, WorkerSummary, WorkersResponse},
    v1::ProviderId,
    v2::{DispatchDeliveryMode, DispatchRequest},
};
use clap::{Args, Subcommand};
use reqwest::Method;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    client::{ApiClient, NotFound, target_host},
    field,
};

#[derive(Subcommand)]
pub(crate) enum Action {
    /// Start a headless worker on a task document and hand it the first turn.
    Spawn(Box<Spawn>),
    /// List headless workers across hosts.
    List {
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args)]
#[command(group(clap::ArgGroup::new("account").args(["profile", "provider"]).required(true)))]
pub(crate) struct Spawn {
    /// Task document on this machine, or the channel ID of a registered one.
    document: String,
    #[arg(default_value = "")]
    headline: String,
    /// Account from [worker_profiles.<name>] in the config of the target host.
    #[arg(long)]
    profile: Option<String>,
    /// Agent to run with its default account (claude, agy, codex or pi).
    #[arg(long, value_parser = ["claude", "agy", "codex", "pi"])]
    provider: Option<String>,
    /// Account directory on the target host for a one-off --provider run.
    #[arg(long, requires = "provider")]
    config_dir: Option<String>,
    /// Target host node ID (defaults to the connected daemon).
    #[arg(long)]
    host: Option<String>,
    /// Working directory on the target host (defaults to the current one on this host).
    #[arg(long)]
    cwd: Option<String>,
    /// Display name.
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    model: Option<String>,
    #[arg(long)]
    effort: Option<String>,
    /// End the turn after this many seconds and report BLOCKED. No limit by default.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    timeout: Option<u64>,
    /// Remind the sender after this many seconds without a model reply (at least 30 minutes while a tool runs).
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    stall_timeout: u64,
    /// Print the worker and the dispatch receipt as JSON.
    #[arg(long)]
    json: bool,
}

impl Action {
    pub(crate) async fn run(
        self,
        api: &ApiClient,
        node: &str,
        sender: Option<PaneKey>,
    ) -> Result<()> {
        match self {
            Self::Spawn(options) => options.run(api, node, sender).await,
            Self::List { host, json } => {
                let WorkersResponse {
                    mut workers,
                    missing,
                } = list(api).await?;
                if let Some(host) = host {
                    let host = target_host(node, Some(&host))?;
                    workers.retain(|w| w.worker_key.node_id() == host);
                }
                if json {
                    println!("{}", serde_json::to_string_pretty(&workers)?);
                } else if workers.is_empty() {
                    println!("No headless workers.");
                } else {
                    for w in &workers {
                        println!("{}", row(w));
                    }
                }
                if !missing.is_empty() {
                    eprintln!("No answer from {}.", missing.join(", "));
                }
                Ok(())
            }
        }
    }
}

fn row(w: &WorkerSummary) -> String {
    let account = match &w.profile {
        Some(profile) => format!(
            "{}/{profile}",
            axon_providers::headless::provider_name(w.provider)
        ),
        None => axon_providers::headless::provider_name(w.provider).to_owned(),
    };
    let mut line = format!(
        "{}  {:<12} {:<14} {}  {}",
        w.worker_key,
        w.state.as_str(),
        account,
        w.cwd,
        w.channel_id
    );
    if !w.name.is_empty() {
        line += &format!("  [{}]", w.name);
    }
    if w.queued > 0 {
        line += &format!("  +{} queued", w.queued);
    }
    if !w.last_error.is_empty() {
        line += &format!("  {}", w.last_error);
    }
    line
}

async fn list(api: &ApiClient) -> Result<WorkersResponse> {
    let data = api
        .control_request(Method::GET, "/workers", Value::Null)
        .await?;
    Ok(serde_json::from_value(data)?)
}

/// Host prefix in lower case and ID prefix, if `raw` can mean a worker.
pub(crate) fn parts(raw: &str) -> Option<(Option<String>, &str)> {
    let (host, id) = match raw.trim().split_once(':') {
        Some((host, id)) => (Some(host.to_ascii_lowercase()), id),
        None => (None, raw.trim()),
    };
    // `local:` and `native:` name a pane backend.
    let backend = matches!(host.as_deref(), Some("local" | "native"));
    (id.starts_with("w-") && !id.contains(['/', ':']) && !backend).then_some((host, id))
}

/// None means that no worker matches. `raw` can still name a pane then.
pub(crate) async fn resolve(api: &ApiClient, raw: &str) -> Result<Option<PaneKey>> {
    let Some((host, id)) = parts(raw) else {
        return Ok(None);
    };
    if let Some(host) = &host
        && is_worker_id(id)
    {
        return Ok(Some(format!("{host}:{id}").parse()?));
    }
    let listed = match list(api).await {
        Ok(listed) => listed,
        Err(error) if error.is::<NotFound>() => return Ok(None),
        Err(error) => return Err(error),
    };
    pick(raw, host.as_deref(), id, &listed)
}

fn pick(
    raw: &str,
    host: Option<&str>,
    id: &str,
    listed: &WorkersResponse,
) -> Result<Option<PaneKey>> {
    let found: Vec<_> = listed
        .workers
        .iter()
        .map(|worker| &worker.worker_key)
        .filter(|key| {
            key.pane_id().starts_with(id) && host.is_none_or(|host| key.node_id() == host)
        })
        .collect();
    // A short ID could also match on a host that did not answer.
    ensure!(
        host.is_some() || is_worker_id(id) && !found.is_empty() || listed.missing.is_empty(),
        "cannot resolve '{raw}' while {} does not answer; add the host, e.g. '<host>:{raw}'",
        listed.missing.join(", ")
    );
    match found[..] {
        [] => Ok(None),
        [key] => Ok(Some(key.clone())),
        _ => bail!(
            "'{raw}' matches several headless workers: {}",
            found
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

impl Spawn {
    async fn run(self, api: &ApiClient, node: &str, sender: Option<PaneKey>) -> Result<()> {
        let host = target_host(node, self.host.as_deref())?;
        let cwd = match self.cwd {
            // The target host expands its own ~.
            Some(dir) if host != node || api.is_remote() || dir.starts_with('~') => dir,
            Some(dir) => axon_mesh::expand(&dir)?,
            None => {
                ensure!(
                    host == node && !api.is_remote(),
                    "--cwd is required for a worker on another host"
                );
                std::env::current_dir()?
                    .to_str()
                    .context("invalid cwd")?
                    .to_owned()
            }
        };
        let channel = match self.document.parse::<ChannelId>() {
            Ok(id) => id,
            Err(_) => {
                let path = axon_mesh::expand(&self.document)?;
                let meta = api.post("/v1/channels", json!({"docPath": path})).await?;
                field(&meta, "channelId").parse()?
            }
        };
        let provider: Option<ProviderId> = self
            .provider
            .map(|name| serde_json::from_value(json!(name)))
            .transpose()?;
        let request = CreateWorkerRequest {
            profile: self.profile,
            provider,
            config_dir: self.config_dir,
            cwd,
            channel_id: channel.clone(),
            name: self.name,
            model: self.model,
            effort: self.effort,
            parent_pane_key: sender.clone(),
        };
        let worker: WorkerSummary = serde_json::from_value(
            api.control_request(
                Method::POST,
                &format!("/machines/{host}/workers"),
                json!(request),
            )
            .await?,
        )?;
        let key = worker.worker_key.clone();
        let id = Uuid::new_v4().to_string();
        let dispatch = DispatchRequest {
            dispatch_id: id.clone(),
            target: key.clone(),
            round: None,
            channel_id: Some(channel.clone()),
            doc_path: None,
            headline: self.headline,
            delivery_mode: DispatchDeliveryMode::Safe,
            stall_timeout_sec: self.stall_timeout,
            max_timeout_sec: self.timeout,
            idle_grace_sec: 30,
            sender_node_id: node.to_owned(),
            sender_pane_key: sender,
        };
        let sent = async {
            dispatch.validate()?;
            api.post("/v1/dispatch", json!(dispatch)).await
        };
        let receipt = sent.await.with_context(|| {
            format!(
                "worker {key} exists but got no task (dispatch {id}); retry with `axon dispatch {key} <document> --dispatch-id {id}` or remove it with `axon kill {key}`"
            )
        })?;
        if self.json {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({"worker": worker, "dispatch": receipt}))?
            );
        } else {
            println!("{key}");
            eprintln!(
                "dispatch {id}: {} | channel {channel}",
                field(&receipt, "status")
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(keys: &[&str], missing: &[&str]) -> WorkersResponse {
        let workers = keys
            .iter()
            .map(|key| {
                serde_json::from_value(json!({
                    "workerKey": key, "name": "", "provider": "codex", "cwd": "/",
                    "channelId": "a/c", "state": "running", "queued": 0,
                    "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
                }))
                .unwrap()
            })
            .collect();
        WorkersResponse {
            workers,
            missing: missing.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn a_target_that_can_name_a_pane_is_left_to_the_topology() {
        for raw in [
            "local:w-1",
            "Native:w-1",
            "a:local:w-1",
            "w-demo/win",
            "a:w-demo/win",
            "p-1",
        ] {
            assert_eq!(parts(raw), None, "{raw}");
        }
        assert_eq!(parts("FFL:w-1"), Some((Some("ffl".into()), "w-1")));
        assert_eq!(
            pick("w-demo", None, "w-demo", &listed(&[], &[])).unwrap(),
            None
        );
    }

    #[test]
    fn a_short_id_needs_every_host() {
        let (a, b) = ("a:w-0123456789abcdef", "b:w-01ffffffffffffff");
        let key = |raw: &str| Some(raw.parse::<PaneKey>().unwrap());
        let one = listed(&[a], &["b"]);
        assert!(pick("w-01", None, "w-01", &one).is_err());
        assert_eq!(pick("a:w-01", Some("a"), "w-01", &one).unwrap(), key(a));
        let id = "w-0123456789abcdef";
        assert_eq!(pick(id, None, id, &one).unwrap(), key(a));
        let both = listed(&[a, b], &[]);
        assert!(pick("w-01", None, "w-01", &both).is_err());
        assert_eq!(pick("w-01f", None, "w-01f", &both).unwrap(), key(b));
    }
}
