//! Local CLI and bearer-authenticated agent clients share resolution and
//! mutation semantics. Do not materialize multipart files until after routing.
use super::{sessions::Patch, *};
use axon_proto::address::{PaneBackend, PaneKey};
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Agent {
    session_id: String,
    machine_id: String,
    pane_id: String,
    action: String,
    text: String,
    auto_attach: Option<bool>,
    notify: Option<bool>,
    silent: bool,
    name: Option<String>,
    title: Option<String>,
    task_title: Option<String>,
    pinned: Option<bool>,
    muted: Option<bool>,
    /// The path of each file on `sourceHost`, or null, in the order of the files.
    sources: Vec<Option<String>>,
    source_host: String,
}

impl Agent {
    fn patch(&self, send: bool) -> Result<Patch> {
        let mut patch = Patch {
            short_title: self.name.clone().filter(|s| !s.trim().is_empty()),
            title: self.title.clone().filter(|s| !s.trim().is_empty()),
            task_title: self.task_title.clone().filter(|s| !s.trim().is_empty()),
            ..Default::default()
        };
        if send {
            patch.attached = self.auto_attach.unwrap_or(true).then_some(true);
        } else {
            match self.action.trim() {
                "attach" | "join" => {
                    patch.attached = Some(true);
                    patch.pinned = self.pinned;
                    patch.muted = self.muted;
                }
                "detach" | "leave" => {
                    patch = Patch {
                        attached: Some(false),
                        ..Default::default()
                    }
                }
                "rename" => ensure!(
                    patch.short_title.is_some()
                        || patch.title.is_some()
                        || patch.task_title.is_some(),
                    "missing name"
                ),
                _ => anyhow::bail!("unknown action"),
            }
        }
        Ok(patch)
    }
}

fn is_source(path: &str) -> bool {
    let file = std::path::Path::new(path);
    path.len() <= 4096
        && !path.chars().any(char::is_control)
        && file.is_absolute()
        && files::is_document(file)
}

async fn by_pane(m: &Mesh, id: &str) -> Result<SessionRecord> {
    let key = PaneKey::new(m.store.owner(), PaneBackend::Native, id)?;
    let pane = match m.sleeper(&key).await? {
        Some(_) => m.db(move |m| m.place(&key)).await?,
        None => m.live_pane(&key).await?,
    };
    let launch = pane.instance_id.to_string();
    let lookup = || {
        let launch = launch.clone();
        m.db(move |m| {
            Ok(SessionService::new(m.store.clone())
                .by_instance(&launch)?
                .filter(|r| r.active))
        })
    };
    if let Some(record) = lookup().await? {
        return Ok(record);
    }
    // A CLI invocation can beat the next periodic discovery tick.
    let mesh = m.clone();
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(mesh.sample_screen(pane))
    })
    .await??;
    lookup()
        .await?
        .ok_or_else(|| error(ERR_SESSION_NOT_FOUND, "no active agent in this pane"))
}

pub(super) async fn run(m: &Mesh, req: Request, send: bool) -> Result<Response> {
    let (parts, body) = req.into_parts();
    let form = send
        && parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .is_some_and(|s| s.starts_with("multipart/form-data"));
    let raw = read(
        body,
        if form {
            files::MAX_UPLOAD
        } else {
            auth::MAX_BODY
        },
    )
    .await?;
    let mut input: Agent = if form {
        let (fields, _) = files::multipart(
            Request::from_parts(parts.clone(), raw.clone().into()),
            files::FormParts::Fields,
        )
        .await?;
        let mut body = json!(fields);
        for k in ["autoAttach", "notify", "silent"] {
            if let Some(v) = body[k].as_str() {
                body[k] = json!(!matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "0" | "false" | "no" | "off"
                ));
            }
        }
        if let Some(v) = body["sources"].as_str() {
            body["sources"] = serde_json::from_str(v)?;
        }
        serde_json::from_value(body)?
    } else {
        serde_json::from_slice(&raw)?
    };
    for (v, key) in [
        (&mut input.pane_id, "x-siligo-pane-id"),
        (&mut input.session_id, "x-siligo-session-id"),
    ] {
        if !v.is_empty() {
            continue;
        }
        if parts.extensions.get::<auth::Sender>().is_some() {
            *v = url::form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.into_owned())
                .unwrap_or_default();
        } else if let Some(h) = parts.headers.get(key) {
            *v = h.to_str()?.to_owned();
        }
    }
    if input.session_id.is_empty() && input.pane_id.is_empty() {
        let caller_pid = parts
            .extensions
            .get::<axum::extract::ConnectInfo<crate::LocalPeer>>()
            .and_then(|c| c.0.pid);
        if let Some(pid) = caller_pid
            && let Some(pane) = m.db(move |m| m.caller_pane_sync(pid, false)).await?
        {
            input.machine_id = pane.pane_key.node_id().to_owned();
            input.pane_id = pane.pane_key.pane_id().to_owned();
        } else {
            return Err(error(
                ERR_BAD_REQUEST,
                "specify --pane outside an axon pane",
            ));
        }
    }
    let node = if !input.session_id.is_empty() {
        let node = owner(&input.session_id)?;
        ensure!(
            input.machine_id.is_empty() || input.machine_id == node,
            "owner mismatch"
        );
        node
    } else if !input.machine_id.is_empty() {
        &input.machine_id
    } else {
        m.store.owner()
    };
    if node != m.store.owner() {
        return relay(m, node, Request::from_parts(parts, raw.into())).await;
    }
    let patch = input.patch(send)?;
    let files = if form {
        files::multipart(
            Request::from_parts(parts, raw.into()),
            files::FormParts::Files,
        )
        .await?
        .1
    } else {
        vec![]
    };
    ensure!(
        !send || !files.is_empty() || !input.text.trim().is_empty(),
        "missing message"
    );
    let record = if input.session_id.is_empty() {
        by_pane(m, &input.pane_id).await?
    } else {
        let r = session(m, &input.session_id).await?;
        ensure!(
            input.pane_id.is_empty() || r.session.pane_id == input.pane_id,
            "pane mismatch"
        );
        r
    };
    let id = record.session.id;
    let mut attachments = files::save(m, id.clone(), "outbox", files).await?;
    if axon_proto::address::validate_node_name(&input.source_host).is_ok() {
        for (attachment, path) in attachments.iter_mut().zip(&input.sources) {
            attachment.source = path.clone().filter(|p| is_source(p)).map(|path| {
                let host_id = input.source_host.clone();
                AttachmentSource { host_id, path }
            });
        }
    }
    let result = m
        .db(move |m| {
            let mut r = active(m, &id)?;
            ensure!(r.run_id == record.run_id, "stale session");
            let edits = patch.apply(&mut r)?;
            let service = SessionService::new(m.store.clone());
            if !send {
                service.edit(&r, edits, None)?;
                return Ok(json!({"ok":true,"session":service.as_told(r.session)?}));
            }
            let mut markdown = input.text.trim().to_owned();
            if markdown.is_empty() {
                markdown = files::label(&attachments);
            }
            r.session.preview = axon_providers::clip_line(&markdown, 80);
            if r.session.attached {
                r.session.unread_count += 1;
            }
            let item = TimelineItem {
                id: Uuid::new_v4().to_string(),
                item_type: TimelineItemType::Assistant,
                origin: "axon_send".into(),
                markdown,
                attachments,
                is_final: Some(true),
                ts: Utc::now(),
                ..Default::default()
            };
            let notify = !input.silent && input.notify.unwrap_or(true);
            let seq = service.edit(&r, edits, Some((&item, notify)))?;
            if notify {
                m.enqueue(&r, crate::push::Notice::Message(&item.id, seq));
            }
            Ok(json!({
                "ok":true, "sessionId":id, "session":service.as_told(r.session)?,
                "item":item, "attachments":item.attachments
            }))
        })
        .await?;
    Ok((
        if send {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(result),
    )
        .into_response())
}
