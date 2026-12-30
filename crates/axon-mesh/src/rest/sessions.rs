use super::*;
use crate::{
    panes::{self, Create, Destination},
    runtime::{self, pages::Purpose, transcript},
    workers::gate,
};
use axon_dispatch::{AgentMessageService, TimelineService, read_state::PaneEdits};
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
        let message = interaction::Message {
            text: req.initial_prompt,
            origin: "iphone".into(),
            ..Default::default()
        };
        interaction::deliver(m, record, message, "queue".into()).await?;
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
            let sessions = SessionService::new(m.store.clone());
            sessions.edit(&r, edits, None)?;
            Ok(sessions.as_told(r.session)?)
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
    let before = page.before.filter(|v| !v.is_empty());
    let jsonl_before = before
        .as_deref()
        .and_then(|b| transcript::parse_jsonl_cursor(&id, b));

    // Read Axon-authored DB items and phone prompts in one short DB turn,
    // releasing the DB permit before any JSONL file I/O.
    let key = id.clone();
    let before_db = before.clone();
    let is_jsonl_cursor = jsonl_before.is_some();
    let pane = r.pane_key.clone();
    let (anchor_db, mut db_rows, db_has_more, phone_prompts, sent) = m
        .db(move |m| {
            let sent = AgentMessageService::new(m.store.clone()).sent_to(&pane)?;
            let tl = TimelineService::new(m.store.clone());
            let phone_prompts = tl.list_phone_prompts(&key, 500)?;
            if let Some(before_id) = before_db.as_deref()
                && !is_jsonl_cursor
            {
                let Some((anchor_ord, anchor_item)) = tl.get_with_ordinal(&key, before_id)? else {
                    return Ok((None, Vec::new(), false, phone_prompts, sent));
                };
                let rows = tl.list_with_ordinals(&key, Some(anchor_ord), limit + 1)?;
                let has_more = rows.len() > limit;
                Ok((
                    Some((anchor_ord, anchor_item)),
                    rows,
                    has_more,
                    phone_prompts,
                    sent,
                ))
            } else {
                let rows = tl.list_with_ordinals(&key, None, 5001)?;
                let has_more = rows.len() > 5000;
                Ok((None, rows, has_more, phone_prompts, sent))
            }
        })
        .await?;

    // Unknown or cross-session cursor returns an empty page.
    if before.is_some() && jsonl_before.is_none() && anchor_db.is_none() {
        return Ok(Json(json!({"sessionId":id,"items":[],"hasMore":false})).into_response());
    }

    // Reject a stale JSONL cursor from a previous conversation/run before
    // touching the new transcript file.
    if let Some((ref cursor_tag, _)) = jsonl_before {
        let expected_tag = transcript::conversation_tag(&r, &r.transcript_path);
        if (!r.native_session_id.is_empty() || !r.transcript_path.is_empty())
            && cursor_tag != &expected_tag
        {
            return Ok(Json(json!({"sessionId":id,"items":[],"hasMore":false})).into_response());
        }
    }

    let mut jsonl_items: Vec<TimelineItem> = Vec::new();
    let mut jsonl_has_more = false;
    let mut jsonl_anchor_ts: Option<i64> = None;

    if !r.transcript_path.is_empty() || !r.native_session_id.is_empty() {
        let target = transcript::target(&r);
        // A page that cannot be read is an empty one, but this is a mistake.
        let registry = &m.providers.registry;
        registry
            .get(target.provider_id)
            .context("unknown provider")?;
        let cursor = if let Some((_, c)) = jsonl_before.as_ref() {
            Some(c.clone())
        } else {
            anchor_db
                .as_ref()
                .map(|(_, item)| axon_providers::HistoryCursor::Timestamp {
                    ts: item.ts.timestamp().saturating_sub(1),
                    before_id: item.id.clone(),
                })
        };
        let dedup_slack = phone_prompts.len().min(200);
        let jsonl_limit = (limit + 1 + dedup_slack).min(1500);
        if let Ok(history) = m
            .providers
            .page(Purpose::Open, target, cursor, jsonl_limit)
            .await
        {
            let actual_tag = transcript::conversation_tag(&r, &history.source);
            if let Some((ref cursor_tag, _)) = jsonl_before
                && cursor_tag != &actual_tag
            {
                return Ok(Json(json!({"sessionId":id,"items":[],"hasMore":false})).into_response());
            }
            jsonl_has_more = history.has_more;
            jsonl_anchor_ts = history.anchor_ts;
            let fallback_ts = if history.source.is_empty() {
                r.session.updated_at
            } else {
                tokio::fs::metadata(&history.source)
                    .await
                    .ok()
                    .and_then(|meta| meta.modified().ok())
                    .map(chrono::DateTime::<Utc>::from)
                    .unwrap_or(r.session.updated_at)
            };
            let converted = history
                .entries
                .into_iter()
                .map(|e| transcript::timeline_item_at(&id, &actual_tag, e, fallback_ts))
                .collect::<Result<Vec<_>>>()?;
            jsonl_items = transcript::dedup_jsonl_against_phone_prompts(converted, &phone_prompts);
            crate::agent_messages::mark(&mut jsonl_items, &sent);
            if let Some((_, anchor)) = &anchor_db {
                let anchor_ts = anchor.ts.timestamp();
                jsonl_items.retain(|item| item.ts.timestamp() < anchor_ts);
            }
        }
    }

    // Filter DB items strictly before the cursor under the shared total order:
    // (eff_ts, kind_rank [0=DB, 1=JSONL], ord_or_idx).
    if let Some((anchor_ord, anchor)) = &anchor_db {
        let anchor_ts = anchor.ts.timestamp();
        db_rows.retain(|(ord, item)| (item.ts.timestamp(), *ord) < (anchor_ts, *anchor_ord));
    } else if jsonl_before.is_some() {
        let eff_anchor_ts =
            jsonl_anchor_ts.or_else(|| jsonl_items.last().map(|item| item.ts.timestamp()));
        if let Some(ts) = eff_anchor_ts {
            db_rows.retain(|(_, item)| item.ts.timestamp() <= ts);
        } else {
            db_rows.clear();
        }
    }

    // Merge DB and JSONL items chronologically while preserving intra-JSONL file order.
    let mut merged: Vec<((i64, u8, i64), TimelineItem)> =
        Vec::with_capacity(db_rows.len() + jsonl_items.len());
    for (ord, item) in db_rows {
        merged.push(((item.ts.timestamp(), 0u8, ord), item));
    }
    let mut prev_eff = i64::MIN;
    for (idx, item) in jsonl_items.into_iter().enumerate() {
        let eff_ts = prev_eff.max(item.ts.timestamp());
        prev_eff = eff_ts;
        merged.push(((eff_ts, 1u8, idx as i64), item));
    }
    merged.sort_by_key(|(key, _)| *key);

    let has_more = merged.len() > limit || jsonl_has_more || db_has_more;
    if merged.len() > limit {
        let drop_count = merged.len() - limit;
        merged.drain(..drop_count);
    }
    let items: Vec<TimelineItem> = merged.into_iter().map(|(_, item)| item).collect();
    Ok(Json(json!({"sessionId":id,"items":items,"hasMore":has_more})).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::search_fixture;
    use axon_dispatch::tree::PaneInstance;
    use axon_proto::v2::PaneLifecycleState;
    use std::io::Write;

    async fn fetch_page(
        mesh: &Mesh,
        record: &SessionRecord,
        qs: &str,
    ) -> Result<(Vec<TimelineItem>, bool)> {
        let uri: http::Uri = format!("/v1/sessions/{}/timeline?{qs}", record.session.id).parse()?;
        let resp = timeline(mesh, record.clone(), &uri).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 4 << 20).await?;
        let val: Value = serde_json::from_slice(&bytes)?;
        let items: Vec<TimelineItem> = serde_json::from_value(val["items"].clone())?;
        let has_more = val["hasMore"].as_bool().unwrap();
        Ok((items, has_more))
    }

    fn claude_session(mesh: &Mesh, path: &std::path::Path) -> Result<SessionRecord> {
        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p1".parse()?,
                instance_id: "i1".parse()?,
                window_id: "w1".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "op".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.transcript_path = path.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        Ok(record)
    }

    #[tokio::test]
    async fn timeline_merges_chronologically_dedups_phone_prompt_and_pages_cleanly() -> Result<()> {
        let (tmp, mesh) = search_fixture()?;
        let path = tmp.path().join("merge.jsonl");
        std::fs::write(
            &path,
            concat!(
                r#"{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"term-1"}}"#,
                "\n",
                r#"{"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"ans-1"}],"stop_reason":"end_turn"}}"#,
                "\n",
                r#"{"type":"user","timestamp":"2026-01-01T00:00:04Z","message":{"role":"user","content":"from phone"}}"#,
                "\n",
                r#"{"type":"assistant","timestamp":"2026-01-01T00:00:06Z","message":{"role":"assistant","content":[{"type":"text","text":"ans-2"}],"stop_reason":"end_turn"}}"#,
                "\n"
            ),
        )?;
        let record = claude_session(&mesh, &path)?;

        let tl = TimelineService::new(mesh.store.clone());
        // Phone prompt at 00:00:03Z (echoed in JSONL at 00:00:04Z) + axon_send at 00:00:05Z.
        tl.append(
            &record.session.id,
            &TimelineItem {
                id: "db-phone-1".into(),
                item_type: TimelineItemType::User,
                origin: "iphone".into(),
                text: "from phone".into(),
                ts: "2026-01-01T00:00:03Z".parse()?,
                ..Default::default()
            },
        )?;
        tl.append(
            &record.session.id,
            &TimelineItem {
                id: "db-send-1".into(),
                item_type: TimelineItemType::Assistant,
                origin: "axon_send".into(),
                markdown: "sent to phone".into(),
                ts: "2026-01-01T00:00:05Z".parse()?,
                ..Default::default()
            },
        )?;

        // Full view: 5 unique items (phone echo dropped), strictly chronological.
        let (full, has_more) = fetch_page(&mesh, &record, "limit=20").await?;
        assert!(!has_more);
        let summary: Vec<(&str, &str)> = full
            .iter()
            .map(|i| {
                (
                    i.origin.as_str(),
                    if !i.text.is_empty() {
                        i.text.as_str()
                    } else {
                        i.markdown.as_str()
                    },
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("terminal", "term-1"),
                ("", "ans-1"),
                ("iphone", "from phone"),
                ("axon_send", "sent to phone"),
                ("", "ans-2"),
            ]
        );

        // Paginate backward with limit=2 across DB and JSONL cursor boundaries.
        let mut collected: Vec<TimelineItem> = Vec::new();
        let mut before: Option<String> = None;
        loop {
            let qs = match &before {
                Some(b) => format!(
                    "limit=2&before={}",
                    url::form_urlencoded::byte_serialize(b.as_bytes()).collect::<String>()
                ),
                None => "limit=2".into(),
            };
            let (page, more) = fetch_page(&mesh, &record, &qs).await?;
            assert!(!page.is_empty());
            before = Some(page[0].id.clone());
            let mut next = page;
            next.extend(collected);
            collected = next;
            if !more {
                break;
            }
        }
        assert_eq!(
            collected.iter().map(|i| i.id.as_str()).collect::<Vec<_>>(),
            full.iter().map(|i| i.id.as_str()).collect::<Vec<_>>()
        );

        // Unknown cursor returns empty page.
        let (empty, more) = fetch_page(&mesh, &record, "limit=10&before=nonexistent-id").await?;
        assert!(empty.is_empty() && !more);
        Ok(())
    }

    /// The first message is from before an update of Axon, the second waited in the
    /// queue meanwhile, and the third came after it.
    #[tokio::test]
    async fn timeline_shows_a_picture_once_whichever_version_has_sent_it() -> Result<()> {
        let (tmp, mesh) = search_fixture()?;
        let path = tmp.path().join("pictures.jsonl");
        let sent = [
            ("[图片] a.png", "图片在: /m/a.png"),
            ("look", "图片在: /m/b.png\nlook"),
            ("[Image] c.png", "Image: /m/c.png"),
        ];
        let record = claude_session(&mesh, &path)?;
        let mut lines = String::new();
        for (n, (text, paste)) in sent.iter().enumerate() {
            let at = format!("2026-01-01T00:00:0{n}Z");
            let picture = paste.lines().next().unwrap().split_once(": ").unwrap().1;
            let item = serde_json::from_value(json!({
                "id": format!("db-{n}"), "type": "user", "origin": "iphone", "text": text, "ts": at,
                "attachments": [{"id": n.to_string(), "kind": "image", "name": "x.png", "size": 1,
                    "mimeType": "image/png", "url": "", "localPath": picture, "createdAt": at}]
            }))?;
            TimelineService::new(mesh.store.clone()).append(&record.session.id, &item)?;
            let line = json!({"type": "user", "timestamp": at,
                "message": {"role": "user", "content": paste}});
            lines += &format!("{line}\n");
        }
        std::fs::write(&path, lines)?;
        let (items, _) = fetch_page(&mesh, &record, "limit=20").await?;
        let shown: Vec<_> = items.iter().map(|i| (&*i.origin, &*i.text)).collect();
        assert_eq!(shown, sent.map(|(text, _)| ("iphone", text)));
        Ok(())
    }

    #[tokio::test]
    async fn timeline_tells_messages_of_agents_from_those_of_the_user() -> Result<()> {
        use axon_dispatch::dispatch::Delivery;
        use axon_proto::v1::AgentMessageKind::{Notice, Report, Task};
        let (tmp, mesh) = search_fixture()?;
        let pane: PaneKey = "a:p1".parse()?;
        let mut texts = vec![];
        for (id, headline) in [
            ("d-1", "typed into the box"),
            ("d-2", "for an idle agent"),
            ("d-3", "during a turn"),
            ("reply-1", "DONE: ready | axon channel read a/1"),
        ] {
            let req: axon_proto::v2::DispatchRequest = serde_json::from_value(json!({
                "dispatchId": id, "target": "a:p1", "channelId": "b/task", "round": 1,
                "headline": headline, "senderNodeId": "b", "senderPaneKey": "b:p9"
            }))?;
            texts.push(crate::workers::dispatch_pointer(&req)?);
            mesh.note_delivery(&Delivery::Dispatch(Box::new(req)));
        }
        let alert = "BLOCKED: [watchdog] processExited dispatch=d-9";
        let about: axon_proto::v2::WatchdogAlert = serde_json::from_value(json!({
            "dispatchId": "d-9", "paneKey": "b:p8", "kind": "processExited",
            "timestamp": Utc::now(), "tailLines": []
        }))?;
        mesh.note_alert(&pane, &about, alert);

        let plugin = json!({"kind": "plugin", "name": "axon-inbox"});
        let framed = format!("The axon-inbox plugin sent a message:\n{}", texts[1]);
        let user = |origin: &str, text: &str| {
            json!({"type": "user", "timestamp": Utc::now(), "origin": {"kind": origin},
                "message": {"role": "user", "content": text}})
        };
        let during_a_turn = |text: &str| {
            json!({"type": "attachment", "timestamp": Utc::now(), "attachment": {
                "type": "queued_command", "commandMode": "prompt", "origin": plugin, "prompt": text}})
        };
        let rows = [
            user("human", &texts[0]),
            json!({"type": "user", "timestamp": Utc::now(), "origin": plugin,
                "promptSource": "system", "turnOrigin": "system",
                "pluginPrompt": {"name": "axon-inbox", "text": texts[1]},
                "message": {"role": "user", "content": framed}}),
            during_a_turn(&texts[2]),
            during_a_turn(&texts[3]),
            during_a_turn(alert),
            user("human", "DONE: I have done it myself"),
        ];
        let path = tmp.path().join("agents.jsonl");
        let raw: String = rows.iter().map(|r| format!("{r}\n")).collect();
        std::fs::write(&path, raw)?;
        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: pane,
                instance_id: "i1".parse()?,
                window_id: "w1".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "op".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.transcript_path = path.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        let (items, _) = fetch_page(&mesh, &record, "limit=20").await?;
        let marks: Vec<_> = items
            .iter()
            .map(|i| i.agent_message.as_ref())
            .map(|m| m.map(|m| (m.kind, m.dispatch_id.as_str(), m.sender.as_str())))
            .collect();
        assert_eq!(
            marks,
            [
                Some((Task, "d-1", "b:p9")),
                Some((Task, "d-2", "b:p9")),
                Some((Task, "d-3", "b:p9")),
                Some((Report, "reply-1", "b:p9")),
                Some((Notice, "d-9", "b:p8")),
                None
            ],
            "{items:?}"
        );
        assert_eq!(items[1].text, texts[1]);
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_that_nobody_knows_is_an_error_and_not_an_empty_page() -> Result<()> {
        let (tmp, mut mesh) = search_fixture()?;
        let pane = PaneInstance {
            pane_key: "a:p1".parse()?,
            instance_id: "i1".parse()?,
            window_id: "w1".into(),
            pane_index: 0,
            lifecycle_state: PaneLifecycleState::Live,
            operation_id: "op".into(),
            boot_id: None,
            child_pid: None,
            child_start_time: None,
            control_gen: None,
            exit_code: None,
            exit_reason: None,
            final_offset: None,
            exited_at: None,
        };
        let mut record = mesh.providers.new_session(&pane, ProviderId::Claude)?;
        record.transcript_path = tmp.path().join("gone.jsonl").display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        // A file that is not there has no entries.
        assert!(fetch_page(&mesh, &record, "limit=1").await?.0.is_empty());
        let inner = std::sync::Arc::get_mut(&mut mesh.0).context("shared")?;
        inner.providers.registry = Default::default();
        let failed = fetch_page(&mesh, &record, "limit=1").await;
        assert_eq!(failed.unwrap_err().to_string(), "unknown provider");
        Ok(())
    }

    #[tokio::test]
    async fn timeline_paginates_past_32mb_window_via_rest_handler() -> Result<()> {
        let (tmp, mesh) = search_fixture()?;
        let path = tmp.path().join("huge.jsonl");
        let mut f = std::fs::File::create(&path)?;
        writeln!(
            f,
            r#"{{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{{"role":"user","content":"very-first"}}}}"#
        )?;
        let pad = "p".repeat(1 << 20);
        for i in 0..34 {
            writeln!(
                f,
                r#"{{"type":"progress","timestamp":"2026-01-01T00:01:{:02}Z","payload":"{pad}"}}"#,
                i % 60
            )?;
        }
        writeln!(
            f,
            r#"{{"type":"assistant","timestamp":"2026-01-01T01:00:00Z","message":{{"role":"assistant","content":[{{"type":"text","text":"very-last"}}],"stop_reason":"end_turn"}}}}"#
        )?;
        drop(f);
        assert!(std::fs::metadata(&path)?.len() > (34 << 20));

        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p2".parse()?,
                instance_id: "i2".parse()?,
                window_id: "w2".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "op".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.transcript_path = path.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let (p1, more1) = fetch_page(&mesh, &record, "limit=1").await?;
        assert_eq!(p1.len(), 1);
        assert_eq!(p1[0].markdown, "very-last");
        assert!(more1);

        let cursor = url::form_urlencoded::byte_serialize(p1[0].id.as_bytes()).collect::<String>();
        let (p2, more2) = fetch_page(&mesh, &record, &format!("limit=1&before={cursor}")).await?;
        assert_eq!(p2.len(), 1);
        assert_eq!(p2[0].text, "very-first");
        assert!(!more2);
        Ok(())
    }

    #[tokio::test]
    async fn conversation_switch_changes_item_ids_and_rejects_old_cursor_on_new_file() -> Result<()>
    {
        let (tmp, mesh) = search_fixture()?;
        let file1 = tmp.path().join("conv-1.jsonl");
        let file2 = tmp.path().join("conv-2.jsonl");
        let file2_moved = tmp.path().join("moved").join("conv-2.jsonl");
        std::fs::create_dir_all(file2_moved.parent().unwrap())?;
        let line = concat!(
            r#"{"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"same offset zero"}}"#,
            "\n",
            r#"{"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"reply"}],"stop_reason":"end_turn"}}"#,
            "\n"
        );
        std::fs::write(&file1, line)?;
        std::fs::write(&file2, line)?;
        std::fs::write(&file2_moved, line)?;

        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p3".parse()?,
                instance_id: "i3".parse()?,
                window_id: "w3".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "op".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.native_session_id = "conv-1".into();
        record.transcript_path = file1.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let (p1, _) = fetch_page(&mesh, &record, "limit=10").await?;
        assert_eq!(p1.len(), 2);
        let old_id_0 = p1[0].id.clone();
        let old_id_1 = p1[1].id.clone();

        // Simulate /clear or new rollout under the SAME sessions.id:
        // run_id + native_session_id + transcript_path rotate, byte offset 0 repeats.
        record.run_id = "run-after-clear".into();
        record.native_session_id = "conv-2".into();
        record.transcript_path = file2.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        let (p2, _) = fetch_page(&mesh, &record, "limit=10").await?;
        assert_eq!(p2.len(), 2);
        assert_ne!(
            p2[0].id, old_id_0,
            "new conversation must not collide on o0:0"
        );
        assert_ne!(p2[1].id, old_id_1);

        // Passing old conversation's cursor to the switched session must be rejected
        // (empty page) instead of applying the old offset to the new file.
        let stale_cursor =
            url::form_urlencoded::byte_serialize(old_id_1.as_bytes()).collect::<String>();
        let (stale_page, stale_more) =
            fetch_page(&mesh, &record, &format!("limit=10&before={stale_cursor}")).await?;
        assert!(stale_page.is_empty() && !stale_more);

        // Same native conversation moved to a new directory keeps identical IDs.
        record.transcript_path = file2_moved.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        let (p2_moved, _) = fetch_page(&mesh, &record, "limit=10").await?;
        assert_eq!(p2_moved[0].id, p2[0].id);
        assert_eq!(p2_moved[1].id, p2[1].id);
        Ok(())
    }

    #[tokio::test]
    async fn timeline_rest_endpoint_hydrates_resolved_and_expired_prompts() -> Result<()> {
        use axon_dispatch::ApprovalService;
        use axon_proto::topology::{AgentProvider, AgentState, PaneStateEvent};
        use axon_proto::v1::{
            ApprovalStatus, PendingApproval, PendingQuestion, QuestionStatus, TimelineItemType,
        };

        let (_tmp, mesh) = search_fixture()?;
        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p4".parse()?,
                instance_id: "i4".parse()?,
                window_id: "w4".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "op".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.session.status = SessionStatus::Waiting;
        let sessions = SessionService::new(mesh.store.clone());
        let approvals = ApprovalService::new(mesh.store.clone());
        let waiting_state = PaneStateEvent {
            pane_key: record.pane_key.parse()?,
            provider: AgentProvider::Claude,
            state: AgentState::Waiting,
            updated_at: Utc::now(),
            unread_done: false,
            hook_msg: String::new(),
        };
        let approval_item = TimelineItem {
            id: "appr-1".into(),
            item_type: TimelineItemType::Approval,
            ts: Utc::now(),
            text: String::new(),
            approval: Some(PendingApproval {
                perm_id: "perm-1".into(),
                session_id: record.session.id.clone(),
                command: "ls".into(),
                summary: "Run ls".into(),
                status: ApprovalStatus::Pending,
                created_at: Utc::now(),
                ..Default::default()
            }),
            ..Default::default()
        };
        sessions.ingest(&record, &waiting_state, false, &[approval_item])?;
        approvals.claim(&record.session.id, &record.run_id, "perm-1")?;
        approvals.resolve(
            &record.session.id,
            &record.run_id,
            "perm-1",
            ApprovalStatus::Approved,
        )?;

        let question_item = TimelineItem {
            id: "ask-1".into(),
            item_type: TimelineItemType::Question,
            ts: Utc::now(),
            text: String::new(),
            question: Some(PendingQuestion {
                ask_id: "q-1".into(),
                session_id: record.session.id.clone(),
                title: "Proceed?".into(),
                status: QuestionStatus::Pending,
                created_at: Utc::now(),
                ..Default::default()
            }),
            ..Default::default()
        };
        sessions.ingest(&record, &waiting_state, false, &[question_item])?;
        // Transitioning out of waiting expires pending prompts in DB.
        record.session.status = SessionStatus::Idle;
        let idle_state = PaneStateEvent {
            state: AgentState::Idle,
            ..waiting_state
        };
        sessions.ingest(&record, &idle_state, false, &[])?;

        let (items, _) = fetch_page(&mesh, &record, "limit=10").await?;
        assert_eq!(items.len(), 2);
        assert_eq!(
            items[0].approval.as_ref().unwrap().status,
            ApprovalStatus::Approved
        );
        assert!(items[0].approval.as_ref().unwrap().resolved_at.is_some());
        assert_eq!(
            items[1].question.as_ref().unwrap().status,
            QuestionStatus::ResolvedTerminal
        );
        assert!(items[1].question.as_ref().unwrap().resolved_at.is_some());
        Ok(())
    }
}
