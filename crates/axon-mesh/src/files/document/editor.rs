//! Opens a document in the user's own Neovim, in a new window on this host.
use std::{path::PathBuf, process::Stdio, time::Duration};

use anyhow::Result;
use axon_proto::{address::validate_id, v1::ERR_EDITOR_NOT_FOUND};
use axum::{
    Json,
    body::to_bytes,
    extract::Request,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use super::{Params, bad, error, open};
use crate::{
    Mesh,
    panes::{Create, Destination},
    templates,
};

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Start {
    /// Where the window goes. Without one it is a session of its own.
    session_id: Option<String>,
}

pub(super) async fn start(
    m: &Mesh,
    roots: Vec<PathBuf>,
    req: Request,
    params: Params,
) -> Result<Response> {
    let body = to_bytes(req.into_body(), 4096).await;
    let body = body.map_err(|_| bad("invalid request"))?;
    let start = match body.is_empty() {
        true => Start::default(),
        false => serde_json::from_slice(&body).map_err(|_| bad("invalid request"))?,
    };
    let destination = match start.session_id {
        Some(id) => {
            validate_id(&id).map_err(|_| bad("invalid session"))?;
            Destination::Window(id)
        }
        None => Destination::Remembered {
            id: String::new(),
            name: "docs".into(),
        },
    };
    let path = tokio::task::spawn_blocking(move || {
        Ok::<_, anyhow::Error>(open(&roots, params.get("path").map_or("", String::as_str))?.path)
    })
    .await??;
    let shell = std::env::var("SHELL").unwrap_or_default();
    if !exists(&shell, "nvim").await {
        return Err(error(ERR_EDITOR_NOT_FOUND, "nvim is not installed"));
    }
    // The path is no part of the command line of the shell, where it could be
    // taken for the name of an agent.
    let (argv, env) = templates::launch(&shell, "nvim --", &path.to_string_lossy());
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let folder = path.parent().unwrap_or(&path).to_string_lossy();
    let create = Create::started(name.to_string(), argv, env, folder.into_owned(), None);
    let mesh = m.clone();
    let spawned = tokio::spawn(async move { mesh.spawn(create, destination).await });
    let mut started = spawned.await??;
    started["windowName"] = json!(name);
    Ok(Json(started).into_response())
}

/// Whether the shell of the user knows this command. Only that one has the
/// same path as the window will have.
async fn exists(shell: &str, command: &str) -> bool {
    let (runner, flags) = templates::runner(shell);
    let mut probe = tokio::process::Command::new(runner);
    probe
        .args([flags, &format!("command -v {command} >/dev/null 2>&1")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    // SAFETY: setsid is async-signal-safe. An interactive shell would otherwise
    // take the terminal of a daemon that runs in one.
    unsafe {
        probe.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let Ok(mut probe) = probe.spawn() else {
        return false;
    };
    let group = probe.id();
    match tokio::time::timeout(Duration::from_secs(5), probe.wait()).await {
        Ok(status) => status.is_ok_and(|s| s.success()),
        // Startup files that take this long say nothing about the command.
        Err(_) => {
            if let Some(group) = group {
                // SAFETY: the shell is not reaped yet, so the group is its own,
                // with all that the startup files began.
                unsafe { libc::kill(-(group as i32), libc::SIGKILL) };
            }
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::exists;

    #[tokio::test]
    async fn knows_whether_a_command_is_there() {
        for shell in ["/bin/bash", "/usr/bin/fish", ""] {
            assert!(exists(shell, "ls").await, "{shell}");
            assert!(!exists(shell, "no-such-command-here").await, "{shell}");
        }
    }
}
