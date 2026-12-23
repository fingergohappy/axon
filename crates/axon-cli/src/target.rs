//! Panes table formatting and short/fuzzy target resolution.
use anyhow::{Result, bail, ensure};
use axon_proto::{
    address::{PaneBackend, PaneKey, PaneTarget, validate_id, validate_node_name},
    topology::{AgentState, PaneSummary, TopologyResponse},
};
use std::collections::HashMap;
use unicode_width::UnicodeWidthStr;

fn state_label(state: AgentState, unread_done: bool) -> String {
    let base = match state {
        AgentState::Waiting => "waiting",
        AgentState::Running => "running",
        AgentState::Done => "done",
        AgentState::Idle => "idle",
    };
    if unread_done {
        format!("{base}*")
    } else {
        base.into()
    }
}

fn abbreviate_home(path: &str, home: Option<&str>) -> String {
    if path.is_empty() {
        return "-".into();
    }
    if let Some(home) = home.filter(|h| !h.is_empty()) {
        let trimmed = home.trim_end_matches('/');
        if !trimmed.is_empty() {
            if path == trimmed {
                return "~".into();
            }
            if let Some(rest) = path.strip_prefix(trimmed)
                && rest.starts_with('/')
            {
                return format!("~{rest}");
            }
        }
    }
    path.to_owned()
}

fn non_empty_or_dash(s: &str) -> String {
    if s.is_empty() {
        "-".into()
    } else {
        s.to_owned()
    }
}

pub(crate) fn format_panes_table(
    topo: &TopologyResponse,
    host_filter: Option<&str>,
    home: Option<&str>,
) -> String {
    let host_filter = host_filter.map(|h| h.trim().to_ascii_lowercase());
    let stale: HashMap<&str, bool> = topo
        .hosts
        .iter()
        .map(|h| (h.id.as_str(), !h.online || !h.snapshot_complete))
        .collect();

    let mut panes: Vec<&PaneSummary> = topo
        .panes
        .iter()
        .filter(|p| host_filter.as_deref().is_none_or(|h| p.key.node_id() == h))
        .collect();
    panes.sort_by(|a, b| {
        (
            a.key.node_id(),
            a.session.as_str(),
            a.window_index,
            a.pane_index,
            a.pane_id.as_str(),
        )
            .cmp(&(
                b.key.node_id(),
                b.session.as_str(),
                b.window_index,
                b.pane_index,
                b.pane_id.as_str(),
            ))
    });

    let headers = ["HOST", "PANE", "SESSION", "WINDOW", "AGENT", "STATE", "CWD"];
    let mut rows: Vec<[String; 7]> = Vec::with_capacity(panes.len());
    for p in panes {
        let host_id = p.key.node_id();
        let host_col = if stale.get(host_id).copied().unwrap_or(false) {
            format!("{host_id} (stale)")
        } else {
            host_id.to_owned()
        };
        let pane_col = match p.backend {
            PaneBackend::Native => p.pane_id.clone(),
            PaneBackend::Local => format!("local:{}", p.pane_id),
        };
        rows.push([
            host_col,
            pane_col,
            non_empty_or_dash(&p.session),
            non_empty_or_dash(&p.window_name),
            p.provider.as_str().to_owned(),
            state_label(p.state, p.unread_done),
            abbreviate_home(&p.cwd, home),
        ]);
    }

    let mut widths = [0usize; 7];
    for (i, h) in headers.iter().enumerate() {
        widths[i] = UnicodeWidthStr::width(*h);
    }
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(UnicodeWidthStr::width(cell.as_str()));
        }
    }

    let format_row = |cells: &[&str; 7]| -> String {
        let mut line = String::new();
        for (i, cell) in cells.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            line.push_str(cell);
            if i + 1 < cells.len() {
                let pad = widths[i].saturating_sub(UnicodeWidthStr::width(*cell));
                for _ in 0..pad {
                    line.push(' ');
                }
            }
        }
        line
    };

    let mut lines = Vec::with_capacity(rows.len() + 1);
    lines.push(format_row(&headers));
    for row in &rows {
        let refs = [
            row[0].as_str(),
            row[1].as_str(),
            row[2].as_str(),
            row[3].as_str(),
            row[4].as_str(),
            row[5].as_str(),
            row[6].as_str(),
        ];
        lines.push(format_row(&refs));
    }
    lines.join("\n")
}

fn format_candidates(raw: &str, matches: &[&PaneSummary]) -> String {
    let mut msg = format!("ambiguous target '{raw}' matches {} panes:", matches.len());
    for p in matches {
        let sw = format!(
            "{}/{}",
            non_empty_or_dash(&p.session),
            non_empty_or_dash(&p.window_name)
        );
        msg.push_str(&format!("\n  {}  {}  ({})", p.key, sw, p.provider.as_str()));
    }
    msg
}

pub(crate) fn resolve_pane_target(
    raw: &str,
    local_node: &str,
    topo: &TopologyResponse,
) -> Result<PaneKey> {
    let raw = raw.trim();
    ensure!(!raw.is_empty(), "target pane cannot be empty");

    let exact = raw
        .parse::<PaneTarget>()
        .ok()
        .and_then(|t| t.resolve(local_node).ok());
    if let Some(ref key) = exact
        && topo.panes.iter().any(|p| &p.key == key)
    {
        return Ok(key.clone());
    }

    // Form 1: [host:]session/window
    if raw.contains('/') {
        let (host_filter, sw) = match raw.split_once(':') {
            Some((h, rest)) if !h.contains('/') && rest.contains('/') => {
                (Some(h.to_ascii_lowercase()), rest)
            }
            _ => (None, raw),
        };
        let (sess, win) = sw
            .split_once('/')
            .filter(|(s, w)| !s.is_empty() && !w.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!("invalid target '{raw}' (expected [host:]session/window)")
            })?;
        let mut matches: Vec<&PaneSummary> = topo
            .panes
            .iter()
            .filter(|p| {
                host_filter.as_deref().is_none_or(|h| p.key.node_id() == h)
                    && p.session == sess
                    && p.window_name == win
            })
            .collect();
        matches.sort_by_key(|a| a.key.to_string());
        return match matches.len() {
            1 => Ok(matches[0].key.clone()),
            0 => bail!("no pane matching '{raw}'"),
            _ => bail!("{}", format_candidates(raw, &matches)),
        };
    }

    // Form 2: [host:][local:]<pane-id-prefix> (also matches hex suffix after "p-")
    let mut parts = raw.splitn(3, ':');
    let (host_filter, backend_filter, prefix) = match (parts.next(), parts.next(), parts.next()) {
        (Some(p), None, None) => (None, None, p),
        (Some(first), Some(second), None) if first.eq_ignore_ascii_case("local") => (
            Some(local_node.to_owned()),
            Some(PaneBackend::Local),
            second,
        ),
        (Some(first), Some(second), None) if first.eq_ignore_ascii_case("native") => (
            Some(local_node.to_owned()),
            Some(PaneBackend::Native),
            second,
        ),
        (Some(h), Some(p), None) => (Some(h.to_ascii_lowercase()), None, p),
        (Some(h), Some(b), Some(p)) if b.eq_ignore_ascii_case("local") => {
            (Some(h.to_ascii_lowercase()), Some(PaneBackend::Local), p)
        }
        (Some(h), Some(b), Some(p)) if b.eq_ignore_ascii_case("native") => {
            (Some(h.to_ascii_lowercase()), Some(PaneBackend::Native), p)
        }
        _ => bail!("invalid target '{raw}'"),
    };
    ensure!(!prefix.is_empty(), "invalid target '{raw}'");

    let mut matches: Vec<&PaneSummary> = topo
        .panes
        .iter()
        .filter(|p| {
            host_filter.as_deref().is_none_or(|h| p.key.node_id() == h)
                && backend_filter.is_none_or(|b| p.backend == b)
                && (p.pane_id.starts_with(prefix)
                    || p.pane_id
                        .strip_prefix("p-")
                        .is_some_and(|rest| rest.starts_with(prefix)))
        })
        .collect();
    matches.sort_by_key(|a| a.key.to_string());
    match matches.len() {
        1 => Ok(matches[0].key.clone()),
        0 => {
            if let Some(key) = exact {
                Ok(key)
            } else {
                bail!("no pane matching '{raw}'")
            }
        }
        _ => bail!("{}", format_candidates(raw, &matches)),
    }
}

pub(crate) fn resolve_session_target(
    host_opt: Option<&str>,
    raw_session: &str,
    local_node: &str,
    topo: &TopologyResponse,
) -> Result<(String, String)> {
    let raw_session = raw_session.trim();
    ensure!(!raw_session.is_empty(), "session cannot be empty");
    let (host, session_ref) = match (host_opt, raw_session.split_once(':')) {
        (Some(h), Some((embedded, rest))) => {
            let h = h.trim().to_ascii_lowercase();
            let embedded = embedded.trim().to_ascii_lowercase();
            ensure!(
                h == embedded,
                "conflicting hosts '--host {h}' and '{embedded}:...'"
            );
            (h, rest)
        }
        (Some(h), None) => (h.trim().to_ascii_lowercase(), raw_session),
        (None, Some((embedded, rest))) => (embedded.trim().to_ascii_lowercase(), rest),
        (None, None) => (local_node.to_owned(), raw_session),
    };
    validate_node_name(&host)?;
    ensure!(!session_ref.is_empty(), "session cannot be empty");

    let host_sessions: Vec<_> = topo.sessions.iter().filter(|s| s.host_id == host).collect();
    if let Some(exact) = host_sessions.iter().find(|s| s.session_id == session_ref) {
        return Ok((host, exact.session_id.clone()));
    }
    let by_name: Vec<_> = host_sessions
        .iter()
        .copied()
        .filter(|s| s.name == session_ref)
        .collect();
    match by_name.len() {
        1 => Ok((host, by_name[0].session_id.clone())),
        0 => {
            if validate_id(session_ref).is_ok() {
                Ok((host, session_ref.to_owned()))
            } else {
                bail!("no session matching '{session_ref}' on host '{host}'")
            }
        }
        n => {
            let mut msg =
                format!("ambiguous session '{session_ref}' on host '{host}' matches {n} sessions:");
            for s in by_name {
                msg.push_str(&format!(
                    "\n  {}  {} ({} windows)",
                    s.session_id, s.name, s.window_count
                ));
            }
            bail!("{msg}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::topology::{AgentProvider, HostSummary, SessionSummary};
    use chrono::Utc;

    fn sample_pane(
        key: &str,
        session: &str,
        window: &str,
        provider: AgentProvider,
        state: AgentState,
        unread_done: bool,
        cwd: &str,
    ) -> PaneSummary {
        let parsed: PaneKey = key.parse().unwrap();
        PaneSummary {
            pane_id: parsed.pane_id().into(),
            backend: parsed.backend(),
            key: parsed,
            instance_id: None,
            session: session.into(),
            window_id: "w-1".into(),
            window_index: 0,
            window_name: window.into(),
            pane_index: 0,
            window_pane_count: 1,
            pane_pid: 1,
            pane_tty: "pts/0".into(),
            fg_command: "sh".into(),
            cwd: cwd.into(),
            title: String::new(),
            provider,
            state,
            unread_done,
            done_rev: u64::from(unread_done),
            read_through: 0,
            hook_msg: String::new(),
            display_name: String::new(),
            dir_name: String::new(),
            summary: String::new(),
            ctx_pct: 0,
            model_id: String::new(),
            model_label: String::new(),
            quota_text: String::new(),
            quota_pct: 0,
            pinned: false,
            attached: false,
        }
    }

    fn sample_host(id: &str, online: bool, complete: bool) -> HostSummary {
        HostSummary {
            id: id.into(),
            label: id.into(),
            os: "linux".into(),
            online,
            snapshot_complete: complete,
            snapshot_rev: 1,
            log_epoch: 1,
            latest_seq: 1,
            rtt_ms: 1,
            error: String::new(),
            boot_id: "b".into(),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn panes_table_aligns_marks_stale_unread_and_abbreviates_home() {
        let topo = TopologyResponse {
            hosts: vec![
                sample_host("ffl", true, true),
                sample_host("mini", false, false),
            ],
            panes: vec![
                sample_pane(
                    "ffl:p-2382aaaa",
                    "demo",
                    "hello",
                    AgentProvider::Codex,
                    AgentState::Done,
                    true,
                    "/home/finger/code/axon",
                ),
                sample_pane(
                    "mini:p-9999bbbb",
                    "work",
                    "中文",
                    AgentProvider::Agy,
                    AgentState::Idle,
                    false,
                    "/home/finger2/other",
                ),
            ],
            ..Default::default()
        };
        let table = format_panes_table(&topo, None, Some("/home/finger"));
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.len(), 3, "{table}");
        assert!(lines[0].starts_with("HOST"), "{table}");
        assert!(lines[1].contains("ffl") && !lines[1].contains("(stale)"));
        assert!(lines[1].contains("done*"), "{table}");
        assert!(lines[1].contains("~/code/axon"), "{table}");
        assert!(lines[2].contains("mini (stale)"), "{table}");
        // Must NOT falsely abbreviate /home/finger2 when HOME is /home/finger.
        assert!(lines[2].contains("/home/finger2/other"), "{table}");

        let filtered = format_panes_table(&topo, Some("ffl"), Some("/home/finger"));
        assert_eq!(filtered.lines().count(), 2, "{filtered}");
    }

    #[test]
    fn short_target_resolution_and_fail_closed_disambiguation() {
        let topo = TopologyResponse {
            panes: vec![
                sample_pane(
                    "ffl:p-2382aaaa",
                    "demo",
                    "hello",
                    AgentProvider::Codex,
                    AgentState::Idle,
                    false,
                    "",
                ),
                sample_pane(
                    "mini:p-2382bbbb",
                    "demo",
                    "hello",
                    AgentProvider::Agy,
                    AgentState::Idle,
                    false,
                    "",
                ),
                sample_pane(
                    "ffl:p-7777cccc",
                    "work",
                    "main",
                    AgentProvider::Claude,
                    AgentState::Running,
                    false,
                    "",
                ),
            ],
            ..Default::default()
        };

        // Exact match wins immediately.
        assert_eq!(
            resolve_pane_target("ffl:p-2382aaaa", "ffl", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-2382aaaa"
        );
        // Host-scoped prefix and unique global prefix / bare hex suffix.
        assert_eq!(
            resolve_pane_target("ffl:p-2382", "mini", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-2382aaaa"
        );
        assert_eq!(
            resolve_pane_target("p-7777", "mini", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-7777cccc"
        );
        assert_eq!(
            resolve_pane_target("7777", "mini", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-7777cccc"
        );
        // [host:]session/window.
        assert_eq!(
            resolve_pane_target("ffl:demo/hello", "mini", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-2382aaaa"
        );
        assert_eq!(
            resolve_pane_target("work/main", "mini", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-7777cccc"
        );

        // Ambiguous prefix fails closed listing all candidates.
        let ambig_prefix = resolve_pane_target("2382", "ffl", &topo)
            .unwrap_err()
            .to_string();
        assert!(
            ambig_prefix.contains("ffl:p-2382aaaa")
                && ambig_prefix.contains("mini:p-2382bbbb")
                && ambig_prefix.contains("demo/hello")
                && ambig_prefix.contains("codex")
                && ambig_prefix.contains("agy"),
            "{ambig_prefix}"
        );

        // Ambiguous session/window fails closed listing all candidates.
        let ambig_sw = resolve_pane_target("demo/hello", "ffl", &topo)
            .unwrap_err()
            .to_string();
        assert!(
            ambig_sw.contains("ffl:p-2382aaaa") && ambig_sw.contains("mini:p-2382bbbb"),
            "{ambig_sw}"
        );

        // Exact nonexistent PaneTarget still passes through for daemon-side erroring.
        assert_eq!(
            resolve_pane_target("mini:missing", "ffl", &topo)
                .unwrap()
                .to_string(),
            "mini:missing"
        );
        // Nonexistent session/window fails cleanly.
        assert!(resolve_pane_target("nope/missing", "ffl", &topo).is_err());
    }

    #[test]
    fn session_target_resolution_supports_host_flag_and_prefix() {
        let topo = TopologyResponse {
            sessions: vec![
                SessionSummary {
                    host_id: "ffl".into(),
                    session_id: "uuid-1".into(),
                    name: "demo".into(),
                    window_count: 1,
                },
                SessionSummary {
                    host_id: "mini".into(),
                    session_id: "uuid-2".into(),
                    name: "demo".into(),
                    window_count: 2,
                },
            ],
            ..Default::default()
        };
        assert_eq!(
            resolve_session_target(Some("mini"), "demo", "ffl", &topo).unwrap(),
            ("mini".into(), "uuid-2".into())
        );
        assert_eq!(
            resolve_session_target(None, "mini:demo", "ffl", &topo).unwrap(),
            ("mini".into(), "uuid-2".into())
        );
        assert_eq!(
            resolve_session_target(None, "demo", "ffl", &topo).unwrap(),
            ("ffl".into(), "uuid-1".into())
        );
        assert!(resolve_session_target(Some("ffl"), "mini:demo", "ffl", &topo).is_err());
    }
}
