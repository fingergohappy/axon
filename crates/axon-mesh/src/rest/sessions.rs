use super::*;
use crate::{
    panes::{self, Create, Destination},
    runtime::{self, transcript},
    workers::gate,
};
use axon_dispatch::{TimelineService, read_state::PaneEdits};
use axon_mux::Mux;
use axon_proto::address::{PaneBackend, PaneKey};
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Launch {
    provider: ProviderId,
    #[serde(default)]
    machine_id: String,
    #[serde(default)]
    pane_id: String,
    #[serde(default)]
    cwd: String,
    #[serde(default)]
    command: String,
    #[serde(default)]
    initial_prompt: String,
    #[serde(default)]
    title: String,
}

pub(super) async fn create(m: &Mesh, req: Request) -> Result<Response> {
    let (parts, body) = req.into_parts();
    let bytes = read(body, auth::MAX_BODY).await?;
    let launch: Launch = serde_json::from_slice(&bytes)?;
    if !launch.machine_id.is_empty() && launch.machine_id != m.store.owner() {
        return relay(
            m,
            &launch.machine_id,
            Request::from_parts(parts, bytes.into()),
        )
        .await;
    }
    let m = m.clone();
    tokio::spawn(async move { start(&m, launch).await }).await?
}

async fn start(m: &Mesh, req: Launch) -> Result<Response> {
    let command = match req.command.trim() {
        "" => runtime::provider(req.provider).as_str(),
        cmd => cmd,
    };
    ensure!(
        !command.chars().any(char::is_control),
        "invalid launch command"
    );
    if !req.initial_prompt.trim().is_empty() {
        interaction::checked_paste(req.initial_prompt.trim())?;
    }
    let mut dir = req.cwd;
    let existing = if req.pane_id.is_empty() {
        ensure!(!dir.trim().is_empty(), "cwd required");
        None
    } else {
        let key = PaneKey::new(m.store.owner(), PaneBackend::Native, &req.pane_id)?;
        let pane = m.live_pane(&key).await?;
        if dir.is_empty() {
            dir = m
                .local_topology()
                .await?
                .panes
                .into_iter()
                .find(|p| p.key == key)
                .context("pane unavailable")?
                .cwd;
        }
        Some(pane)
    };
    let cwd = m.db(move |m| files::workspace(m, &dir)).await?;
    let key = if let Some(p) = existing {
        let key = p.pane_key;
        let jobs = m.mux.inspect_pane_processes(key.pane_id()).await?;
        if !matches!(gate::foreground(&jobs), gate::Foreground::Shell) {
            return Err(error(ERR_CONFLICT, "pane is not a bare shell"));
        }
        let line = format!("cd '{}' && {command}\r", cwd.replace('\'', "'\\''"));
        interaction::input(m, &key, &p.instance_id, line.as_bytes()).await?;
        key
    } else {
        let created = m
            .spawn(
                Create::window(None, Some(command.to_owned()), Some(cwd.clone()), None),
                Destination::Legacy,
            )
            .await?;
        serde_json::from_value(created["paneKey"].clone())?
    };
    let record = m
        .db(move |m| {
            let pane = m.lookup(&key)?;
            let mut record = SessionService::new(m.store.clone())
                .by_instance(pane.instance_id.as_str())?
                .filter(|r| r.active)
                .unwrap_or(m.providers.new_session(&pane, req.provider)?);
            ensure!(
                record.session.provider == req.provider,
                "unexpected provider"
            );
            let s = &mut record.session;
            s.short_title = std::path::Path::new(&cwd)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(runtime::provider(s.provider).as_str())
                .to_owned();
            s.title = if req.title.trim().is_empty() {
                s.short_title.clone()
            } else {
                req.title.trim().to_owned()
            };
            s.cwd = cwd;
            s.attached = true;
            m.publish_session(&mut record, false, &[])?;
            Ok(record)
        })
        .await?;
    let s = if req.initial_prompt.trim().is_empty() {
        record.session
    } else {
        // The shell can still own the foreground immediately after exec.
        // Persist the initial prompt until the normal gate sees an idle agent.
        let id = record.session.id.clone();
        interaction::deliver(
            m,
            record,
            req.initial_prompt,
            "queue".into(),
            "iphone".into(),
            vec![],
        )
        .await?;
        session(m, &id).await?.session
    };
    Ok((StatusCode::CREATED, Json(json!({"session":s}))).into_response())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub(super) struct Patch {
    pub title: Option<String>,
    pub short_title: Option<String>,
    pub task_title: Option<String>,
    pub attached: Option<bool>,
    pub pinned: Option<bool>,
    pub muted: Option<bool>,
    pub unread_count: Option<u64>,
}

impl Patch {
    pub(super) fn apply(self, r: &mut SessionRecord) -> Result<PaneEdits> {
        ensure!(
            self.unread_count.unwrap_or(0) == 0,
            "unreadCount can only be reset"
        );
        for field in [&self.title, &self.short_title, &self.task_title]
            .into_iter()
            .flatten()
        {
            ensure!(
                !field.chars().any(char::is_control),
                "invalid session title"
            );
        }
        let title = self
            .title
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty());
        let short = self
            .short_title
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty());
        let task = self.task_title.as_deref().map(str::trim);
        let s = &mut r.session;
        let edits = PaneEdits {
            pin: self.pinned.is_some(),
            rename: title.is_some() || short.is_some() || task.is_some(),
            mark_read: self.unread_count == Some(0) || self.attached == Some(false),
        };
        if let Some(pin) = self.pinned {
            s.pinned = pin;
        }
        if let Some(v) = self.muted {
            s.muted = v;
        }
        if let Some(v) = self.attached {
            s.attached = v;
        }
        if edits.mark_read {
            s.unread_count = 0;
        }
        if edits.rename {
            // A complete title takes precedence over component edits.
            let title = title.map(str::to_owned).unwrap_or_else(|| {
                let short = short.unwrap_or(&s.short_title);
                let task = task.unwrap_or(&s.task_title);
                match (short, task) {
                    ("", task) => task.to_owned(),
                    (short, "") => short.to_owned(),
                    _ => format!("{short} · {task}"),
                }
            });
            ensure!(!title.is_empty(), "invalid session title");
            ensure!(title.chars().count() <= 128, "session title too long");
            axon_dispatch::apply_custom_name(s, Some(&title));
        }
        s.updated_at = Utc::now();
        Ok(edits)
    }
}

pub(super) async fn patch(m: &Mesh, id: String, body: Value) -> Result<Response> {
    let patch: Patch = serde_json::from_value(body)?;
    let s = m
        .db(move |m| {
            let mut r = active(m, &id)?;
            let edits = patch.apply(&mut r)?;
            SessionService::new(m.store.clone()).edit(&r, edits, None)?;
            Ok(r.session)
        })
        .await?;
    Ok(Json(json!({"session":s})).into_response())
}

pub(super) async fn delete(m: &Mesh, r: SessionRecord) -> Result<Response> {
    let m = m.clone();
    tokio::spawn(async move {
        let id = r.session.id.clone();
        let key = r.pane_key.parse::<PaneKey>()?;
        let _ = panes::close_checked(m.clone(), key, false, Some(r))
            .await
            .map_err(|e| e.0)?;
        let removed = id.clone();
        m.db(move |m| {
            let svc = SessionService::new(m.store.clone());
            if let Some(mut r) = svc.get(&removed)?.filter(|r| r.active) {
                r.active = false;
                m.publish_session(&mut r, false, &[])?;
            }
            Ok(())
        })
        .await?;
        Ok(Json(json!({"ok":true,"sessionId":id})).into_response())
    })
    .await?
}

#[derive(Deserialize, Default)]
struct Page {
    limit: Option<usize>,
    before: Option<String>,
}
pub(super) async fn timeline(m: &Mesh, r: SessionRecord, uri: &http::Uri) -> Result<Response> {
    let page = axum::extract::Query::<Page>::try_from_uri(uri)?.0;
    let limit = page.limit.unwrap_or(50).min(1000);
    ensure!(limit > 0, "invalid limit");
    let id = r.session.id.clone();
    let key = id.clone();
    let before = page.before.filter(|v| !v.is_empty());
    let first = before.is_none();
    let mut items = m
        .db(move |m| {
            Ok(TimelineService::new(m.store.clone()).list(&key, before.as_deref(), limit + 1)?)
        })
        .await?;
    if first
        && items.is_empty()
        && (!r.transcript_path.is_empty() || !r.native_session_id.is_empty())
    {
        let target = transcript::target(&r);
        let provider = m
            .providers
            .registry
            .get(target.provider_id)
            .context("unknown provider")?;
        // The adapters already offload file reads. Keep the DB permit free
        // and recheck the run after fetching history.
        if let Ok((entries, _)) = provider
            .fetch_history(&target.transcript, 1000, &m.providers.env)
            .await
            && !entries.is_empty()
        {
            let history = entries
                .into_iter()
                .map(transcript::timeline_item)
                .collect::<Result<Vec<_>>>()?;
            let key = id.clone();
            items = m
                .db(move |m| {
                    let current = active(m, &key)?;
                    ensure!(transcript::target(&current) == target, "stale run");
                    let timeline = TimelineService::new(m.store.clone());
                    timeline.seed(&key, &history)?;
                    Ok(timeline.list(&key, None, limit + 1)?)
                })
                .await?;
        }
    }
    let more = items.len() > limit;
    if more {
        items.remove(0);
    }
    Ok(Json(json!({"sessionId":id,"items":items,"hasMore":more})).into_response())
}
