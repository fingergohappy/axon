//! This command runs inside the provider's critical path. Bound the entire
//! operation (including reading an unterminated pipe) and never print payloads.
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{env, io::Read, path::PathBuf, time::Duration};

pub(super) fn deliver(config: Option<PathBuf>, provider: String) {
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    rt.block_on(async {
        // Leave a margin for process startup and shutdown within the 2s budget.
        let _ = tokio::time::timeout(Duration::from_millis(1900), post(config, provider)).await;
    });
    // A provider may have kept stdin open. Dropping a Runtime normally
    // waits for all blocking tasks, which would defeat the deadline.
    rt.shutdown_background();
}

async fn post(config: Option<PathBuf>, provider: String) -> Result<()> {
    let (socket, data) = tokio::task::spawn_blocking(move || -> Result<_> {
        let socket = match env::var("AXON_SOCK") {
            Ok(s) if !s.is_empty() && config.is_none() => s,
            _ => axon_mesh::load_config(config.as_deref())?.0.unix_socket,
        };
        const LIMIT: u64 = 8 * 1024 * 1024;
        let mut bytes = Vec::new();
        std::io::stdin()
            .lock()
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= LIMIT, "oversized hook");
        let raw: Value = serde_json::from_slice(&bytes)?;
        ensure!(raw.is_object(), "invalid hook");
        let mut body = json!({ "provider": provider, "payload": raw });
        for (key, alias, var) in [
            ("paneId", "pane_id", "AXON_PANE_ID"),
            ("instanceId", "instance_id", "AXON_INSTANCE_ID"),
        ] {
            let val = body["payload"][key]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| body["payload"][alias].as_str().filter(|s| !s.is_empty()))
                .map(str::to_owned)
                .or_else(|| env::var(var).ok().filter(|s| !s.is_empty()));
            if let Some(v) = val {
                body["payload"][key] = json!(v);
                body[key] = json!(v);
            }
        }
        Ok((socket, body))
    })
    .await??;
    reqwest::Client::builder()
        .unix_socket(socket)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post("http://localhost/internal/hook")
        .json(&data)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
