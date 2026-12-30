use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use axon_proto::words;
use chrono::{SecondsFormat, Utc};
use serde_json::Value;

use super::{agent_dir, first, question_tool, string};
use crate::{
    HookInstallContext, HookInstallReport, NormalizedHookEvent, NormalizedHookEventType as Event,
    ProviderId, clip_line, hook_fs, parse_ask_questions,
};

pub(super) fn normalize(raw: &Value) -> Option<NormalizedHookEvent> {
    let mut questions = vec![];
    let tool = first(raw, &["tool_name", "toolName"]);
    let (kind, summary) = match first(raw, &["hook_event_name", "hookEventName"]) {
        "session_start" => (Event::SessionStart, ""),
        "user_prompt" | "before_agent_start" => (Event::UserPrompt, ""),
        "tool_call" if question_tool(tool) => {
            questions = parse_ask_questions(raw.get("tool_input").unwrap_or(&raw["input"]));
            if questions.is_empty() {
                return None;
            }
            (Event::Question, tool)
        }
        "tool_execution_end" | "tool_result" => (Event::ToolUse, tool),
        "agent_settled" | "agent_end" => (
            Event::TurnDone,
            if raw["aborted"] == true {
                "interrupted"
            } else {
                string(&raw["last_assistant_message"])
            },
        ),
        "ui_prompt_start" => {
            let (event, fallback) = match string(&raw["kind"]).to_ascii_lowercase().as_str() {
                "confirm" => (Event::Permission, words::AWAITS_CONFIRMATION),
                "select" | "input" | "editor" | "custom" => (Event::Waiting, words::AWAITS_INPUT),
                _ => return None,
            };
            (
                event,
                string(&raw["title"])
                    .lines()
                    .next()
                    .unwrap_or(fallback.get()),
            )
        }
        "error" => (
            Event::Error,
            first(raw, &["message", "error"])
                .lines()
                .next()
                .unwrap_or(words::TASK_FAILED.get()),
        ),
        "session_shutdown" => {
            let reason = string(&raw["reason"]);
            if matches!(
                reason.to_ascii_lowercase().as_str(),
                "reload" | "new" | "resume" | "fork"
            ) {
                return None;
            }
            (Event::SessionEnd, reason)
        }
        _ => return None,
    };
    Some(NormalizedHookEvent {
        provider_id: ProviderId::Pi,
        pane_id: first(raw, &["paneId", "pane_id"]).into(),
        session_id: first(raw, &["session_id", "sessionId"]).into(),
        transcript_path: first(raw, &["transcript_path", "transcriptPath"]).into(),
        cwd: string(&raw["cwd"]).into(),
        event_type: kind,
        summary: match kind {
            Event::TurnDone => summary.into(),
            _ => clip_line(summary, 120),
        },
        questions,
        fully_idle: None,
        first_step: None,
        ts: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
    })
}

const SOURCE: &str = include_str!("axon-hook.ts");
const MARKER: &str = "// axon managed pi extension";

fn target(ctx: &HookInstallContext) -> Option<PathBuf> {
    Some(agent_dir("", &ctx.env)?.join("extensions/axon-hook.ts"))
}

// Do not follow a redirected agent or extensions directory either.
fn load(path: &Path, ctx: &HookInstallContext) -> Result<Option<(String, u32)>> {
    hook_fs::check_parents(path, ctx, 2)?;
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(meta.is_file(), "refusing non-regular file or symlink");
    ensure!(meta.len() <= 1 << 20, "extension too large to manage");
    Ok(Some((
        fs::read_to_string(path)?,
        meta.permissions().mode() & 0o777,
    )))
}

pub(crate) fn script_in_use(ctx: &HookInstallContext) -> bool {
    let Some(path) = target(ctx) else {
        return false;
    };
    extension_in_use(&path, ctx)
}

pub(crate) fn extension_in_use(path: &Path, ctx: &HookInstallContext) -> bool {
    match load(path, ctx) {
        Err(_) => true,
        Ok(None) => false,
        Ok(Some((source, _))) => {
            let encoded = serde_json::Value::String(ctx.hook_script_path.clone()).to_string();
            source.contains(&encoded)
                || (source.lines().next() != Some(MARKER) && source.contains(&ctx.hook_script_path))
        }
    }
}

fn update(path: &Path, ctx: &HookInstallContext, install: bool) -> Result<&'static str> {
    let old = load(path, ctx)?;
    if let Some((source, _)) = &old {
        ensure!(
            source.lines().next() == Some(MARKER),
            "extension is not managed by axon"
        );
    }
    if !install {
        if old.is_none() {
            return Ok("unchanged");
        }
        fs::remove_file(path)?;
        return Ok("removed");
    }
    let script = &ctx.hook_script_path;
    ensure!(
        Path::new(script).is_absolute() && !script.contains('\0'),
        "expected absolute hook script path"
    );
    let source = SOURCE.replace("__AXON_SCRIPT__", &serde_json::to_string(script)?);
    if old.as_ref().is_some_and(|(s, _)| s == &source) {
        return Ok("unchanged");
    }
    hook_fs::atomic_write(
        path,
        source.as_bytes(),
        old.as_ref().map_or(0o600, |(_, mode)| *mode),
        old.is_some(),
    )?;
    Ok(if old.is_some() { "updated" } else { "created" })
}

pub(super) fn configure(ctx: &HookInstallContext, install: bool) -> Vec<HookInstallReport> {
    let path = target(ctx);
    let result = path
        .as_deref()
        .context("no Pi agent directory available")
        .and_then(|path| update(path, ctx, install));
    vec![hook_fs::report(
        ProviderId::Pi,
        &path.unwrap_or_default(),
        result,
    )]
}

/// See `hook_fs::maintain`.
pub(crate) fn maintain(ctx: &HookInstallContext) -> Option<HookInstallReport> {
    let path = target(ctx)?;
    if !path.ancestors().nth(2)?.is_dir() {
        return None;
    }
    if let Ok(Some((source, _))) = load(&path, ctx) {
        let script = serde_json::to_string(&ctx.hook_script_path).ok()?;
        if source.lines().next() == Some(MARKER) && !source.contains(&script) {
            return None;
        }
    }
    Some(hook_fs::report(
        ProviderId::Pi,
        &path,
        update(&path, ctx, true),
    ))
}
