use crate::{RenamePane, client::ApiClient, target::resolve_pane_target};
use anyhow::{Context, Result, ensure};
use axon_proto::address::PaneBackend;
use clap::{Args, Subcommand};
use reqwest::multipart::{Form, Part};
use serde_json::json;
use std::{
    env,
    path::{Path, PathBuf},
};

#[derive(Args)]
pub(super) struct Target {
    /// Native pane (supports exact key, unique prefix, or [host:]session/window). Auto-detected inside an axon pane.
    #[arg(long)]
    pane: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Subcommand)]
pub(super) enum Action {
    /// Add a running agent to the SiliGo workbench.
    Join {
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        pin: bool,
    },
    /// Leave the workbench and keep the pane running.
    Leave {
        #[command(flatten)]
        target: Target,
    },
    /// Set or clear a pane's display name. Use rename NAME [--task TASK] [--pane PANE]
    /// [--json] to rename the SiliGo workbench title.
    #[command(group(clap::ArgGroup::new("change").args(["new_name", "clear"])
        .conflicts_with_all(["task", "pane", "json"])))]
    Rename {
        #[command(flatten)]
        rename: RenamePane,
        #[arg(long)]
        task: Option<String>,
        #[command(flatten)]
        target: Target,
    },
    /// Publish a message and optional files to the SiliGo timeline.
    Send {
        files: Vec<PathBuf>,
        #[arg(long)]
        text: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        silent: bool,
        #[arg(long)]
        no_attach: bool,
        #[command(flatten)]
        target: Target,
    },
}

fn is_markdown(path: &Path) -> bool {
    path.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("md") || e.eq_ignore_ascii_case("markdown"))
}

impl Action {
    pub(super) async fn run(self, api: &ApiClient, node: &str) -> Result<()> {
        if let Self::Rename { rename, .. } = &self
            && rename.is_pane_rename()
        {
            return rename.run(api, node).await;
        }
        let target = match &self {
            Self::Join { target, .. }
            | Self::Leave { target }
            | Self::Rename { target, .. }
            | Self::Send { target, .. } => target,
        };
        let json = target.json;
        let resolved = match &target.pane {
            Some(p) => {
                let topo = api.topology().await?;
                let key = resolve_pane_target(p, node, &topo)?;
                ensure!(
                    key.backend() == PaneBackend::Native,
                    "expected a native pane"
                );
                Some(key)
            }
            None => match env::var("AXON_PANE_KEY")
                .ok()
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    env::var("AXON_PANE_ID")
                        .ok()
                        .filter(|s| !s.is_empty())
                        .map(|p| {
                            if p.contains(':') {
                                p
                            } else {
                                format!("{node}:{p}")
                            }
                        })
                }) {
                Some(p) => {
                    let topo = api.topology().await?;
                    let key = resolve_pane_target(&p, node, &topo)?;
                    ensure!(
                        key.backend() == PaneBackend::Native,
                        "expected a native pane"
                    );
                    Some(key)
                }
                None if !api.is_remote() => None,
                None => anyhow::bail!("specify --pane in remote mode"),
            },
        };
        let control = |action: &str, name: Option<String>, task: Option<String>| {
            let mut body = json!({"action": action, "name": name, "taskTitle": task});
            if let Some(ref key) = resolved {
                body["machineId"] = json!(key.node_id());
                body["paneId"] = json!(key.pane_id());
            }
            body
        };
        let response = match self {
            Self::Join {
                name, task, pin, ..
            } => {
                let mut body = control("join", name, task);
                if pin {
                    body["pinned"] = json!(true);
                }
                api.agent_session(body).await?
            }
            Self::Rename { rename, task, .. } => {
                api.agent_session(control("rename", Some(rename.target), task))
                    .await?
            }
            Self::Leave { .. } => api.agent_session(control("leave", None, None)).await?,
            Self::Send {
                files,
                text,
                name,
                task,
                title,
                silent,
                no_attach,
                ..
            } => {
                ensure!(files.len() <= 10, "at most 10 files");
                ensure!(
                    !files.is_empty() || text.as_ref().is_some_and(|s| !s.trim().is_empty()),
                    "provide files or --text"
                );
                let mut form = Form::new()
                    .text("notify", (!silent).to_string())
                    .text("autoAttach", (!no_attach).to_string());
                if let Some(ref key) = resolved {
                    form = form
                        .text("machineId", key.node_id().to_owned())
                        .text("paneId", key.pane_id().to_owned());
                }
                for (k, v) in [
                    ("name", name),
                    ("taskTitle", task),
                    ("title", title),
                    ("text", text),
                ] {
                    if let Some(v) = v {
                        form = form.text(k, v);
                    }
                }
                let mut total = 0;
                let mut sources = Vec::new();
                for path in files {
                    let meta = tokio::fs::metadata(&path).await?;
                    ensure!(
                        meta.is_file() && meta.len() <= 20 << 20,
                        "expected a regular file of at most 20 MiB"
                    );
                    total += meta.len();
                    ensure!(total <= 64 << 20, "attachments exceed 64 MiB");
                    // A reader can open the document itself instead of the copy.
                    sources.push(
                        std::path::absolute(&path)?
                            .to_str()
                            .filter(|_| !api.is_remote() && is_markdown(&path))
                            .map(str::to_owned),
                    );
                    form = form.part("file", Part::file(path).await?);
                }
                if sources.iter().any(Option::is_some) {
                    form = form
                        .text("sourceHost", node.to_owned())
                        .text("sources", json!(sources).to_string());
                }
                api.agent_send_multipart(form).await?
            }
        };
        if json {
            println!("{response}");
        } else {
            println!(
                "{}",
                response["session"]["id"]
                    .as_str()
                    .context("missing session id")?
            );
        }
        Ok(())
    }
}

#[tokio::test]
async fn upload_preserves_non_json_error_status_and_body() {
    let response = tokio_tungstenite::tungstenite::http::Response::builder()
        .status(413)
        .body("length limit exceeded")
        .unwrap();
    let error = ApiClient::response(response.into())
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("413") && error.contains("length limit exceeded"),
        "{error}"
    );
}
