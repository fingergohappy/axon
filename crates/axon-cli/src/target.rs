//! Panes table/tree formatting and short/fuzzy target resolution.
use anyhow::{Result, bail, ensure};
use axon_proto::{
    address::{PaneBackend, PaneKey, PaneTarget, validate_id, validate_node_name},
    topology::{
        AgentState, HostSummary, PaneSummary, SessionSummary, TopologyResponse, WindowSummary,
    },
};
use std::collections::{BTreeSet, HashMap, HashSet};
use unicode_width::UnicodeWidthStr;

/// The process of a sleeping agent is not there, so it has no state of its own.
fn label(pane: &PaneSummary) -> String {
    match &pane.sleep {
        Some(sleep) if sleep.state == "failed" => "wake-failed".into(),
        Some(sleep) => sleep.state.clone(),
        None => state_label(pane.state, pane.unread_done),
    }
}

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

    let headers = [
        "HOST", "PANE", "SESSION", "WINDOW", "NAME", "AGENT", "STATE", "CWD",
    ];
    let mut rows = Vec::with_capacity(panes.len());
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
            non_empty_or_dash(&p.display_name),
            p.provider.as_str().to_owned(),
            label(p),
            abbreviate_home(&p.cwd, home),
        ]);
    }

    let mut widths = headers.map(UnicodeWidthStr::width);
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(UnicodeWidthStr::width(cell.as_str()));
        }
    }

    let format_row = |cells: &[&str; 8]| -> String {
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
        lines.push(format_row(&row.each_ref().map(String::as_str)));
    }
    lines.join("\n")
}

pub(crate) fn filter_topology_host(
    topo: &TopologyResponse,
    host_filter: Option<&str>,
) -> TopologyResponse {
    let Some(host) = host_filter
        .map(|h| h.trim().to_ascii_lowercase())
        .filter(|h| !h.is_empty())
    else {
        return topo.clone();
    };
    TopologyResponse {
        latest_seq: topo.latest_seq,
        cursors: topo
            .cursors
            .iter()
            .filter(|(k, _)| k.as_str() == host)
            .map(|(k, v)| (k.clone(), *v))
            .collect(),
        hosts: topo
            .hosts
            .iter()
            .filter(|h| h.id == host)
            .cloned()
            .collect(),
        sessions: topo
            .sessions
            .iter()
            .filter(|s| s.host_id == host)
            .cloned()
            .collect(),
        windows: topo
            .windows
            .iter()
            .filter(|w| w.host_id == host)
            .cloned()
            .collect(),
        panes: topo
            .panes
            .iter()
            .filter(|p| p.key.node_id() == host)
            .cloned()
            .collect(),
    }
}

fn format_tree_pane(p: &PaneSummary, is_active: bool, home: Option<&str>) -> String {
    let mut pane_id = match p.backend {
        PaneBackend::Native => p.pane_id.clone(),
        PaneBackend::Local => format!("local:{}", p.pane_id),
    };
    if !p.display_name.is_empty() && p.display_name != p.window_name {
        pane_id.push_str(&format!(" ({})", p.display_name));
    }
    let mut line = format!(
        "{pane_id}  {}  {}  {}",
        p.provider.as_str(),
        label(p),
        abbreviate_home(&p.cwd, home),
    );
    let mut flags = Vec::new();
    if is_active {
        flags.push("[active]");
    }
    if p.attached {
        flags.push("[attached]");
    }
    if p.pinned {
        flags.push("[pinned]");
    }
    if !flags.is_empty() {
        line.push_str("  ");
        line.push_str(&flags.join(" "));
    }
    line
}

pub(crate) fn format_topology_tree(
    topo: &TopologyResponse,
    host_filter: Option<&str>,
    home: Option<&str>,
) -> String {
    let filtered = filter_topology_host(topo, host_filter);
    let host_meta: HashMap<&str, &HostSummary> =
        filtered.hosts.iter().map(|h| (h.id.as_str(), h)).collect();

    let mut host_ids: BTreeSet<&str> = BTreeSet::new();
    for h in &filtered.hosts {
        host_ids.insert(h.id.as_str());
    }
    for s in &filtered.sessions {
        host_ids.insert(s.host_id.as_str());
    }
    for w in &filtered.windows {
        host_ids.insert(w.host_id.as_str());
    }
    for p in &filtered.panes {
        host_ids.insert(p.key.node_id());
    }

    if host_ids.is_empty() {
        return "(no hosts)".into();
    }

    let mut out: Vec<String> = Vec::new();
    for (host_idx, host_id) in host_ids.into_iter().enumerate() {
        if host_idx > 0 {
            out.push(String::new());
        }
        if let Some(h) = host_meta.get(host_id) {
            let mut parts: Vec<String> = Vec::new();
            parts.push(if h.online { "online" } else { "offline" }.into());
            if !h.snapshot_complete {
                parts.push("stale".into());
            }
            if !h.os.is_empty() {
                parts.push(h.os.clone());
            }
            if h.rtt_ms > 0 {
                parts.push(format!("{} ms", h.rtt_ms));
            }
            out.push(format!("{host_id} [{}]", parts.join(", ")));
        } else {
            out.push(format!("{host_id} [unknown]"));
        }

        let mut sessions: Vec<&SessionSummary> = filtered
            .sessions
            .iter()
            .filter(|s| s.host_id == host_id)
            .collect();
        sessions.sort_by(|a, b| {
            (a.name.as_str(), a.session_id.as_str()).cmp(&(b.name.as_str(), b.session_id.as_str()))
        });

        let mut name_counts: HashMap<&str, usize> = HashMap::new();
        for s in &sessions {
            *name_counts.entry(s.name.as_str()).or_insert(0) += 1;
        }

        let mut visited_panes: HashSet<&PaneKey> = HashSet::new();
        let mut session_blocks = Vec::with_capacity(sessions.len());

        for s in &sessions {
            let mut windows: Vec<&WindowSummary> = filtered
                .windows
                .iter()
                .filter(|w| w.host_id == host_id && w.session_id == s.session_id)
                .collect();
            windows.sort_by(|a, b| {
                (a.window_index, a.window_name.as_str(), a.window_id.as_str()).cmp(&(
                    b.window_index,
                    b.window_name.as_str(),
                    b.window_id.as_str(),
                ))
            });

            let mut win_blocks = Vec::with_capacity(windows.len());
            for w in windows {
                let mut panes: Vec<&PaneSummary> = filtered
                    .panes
                    .iter()
                    .filter(|p| p.key.node_id() == host_id && p.window_id == w.window_id)
                    .collect();
                panes.sort_by(|a, b| {
                    (a.pane_index, a.pane_id.as_str()).cmp(&(b.pane_index, b.pane_id.as_str()))
                });
                for p in &panes {
                    visited_panes.insert(&p.key);
                }
                win_blocks.push((w, panes));
            }
            session_blocks.push((*s, win_blocks));
        }

        let mut orphan_panes: Vec<&PaneSummary> = filtered
            .panes
            .iter()
            .filter(|p| p.key.node_id() == host_id && !visited_panes.contains(&p.key))
            .collect();
        orphan_panes.sort_by(|a, b| {
            (
                a.session.as_str(),
                a.window_index,
                a.pane_index,
                a.pane_id.as_str(),
            )
                .cmp(&(
                    b.session.as_str(),
                    b.window_index,
                    b.pane_index,
                    b.pane_id.as_str(),
                ))
        });

        if session_blocks.is_empty() && orphan_panes.is_empty() {
            out.push("└── (no sessions)".into());
            continue;
        }

        let total_branches = session_blocks.len() + usize::from(!orphan_panes.is_empty());
        for (s_idx, (session, win_blocks)) in session_blocks.into_iter().enumerate() {
            let is_last_branch = s_idx + 1 == total_branches;
            let s_branch = if is_last_branch {
                "└── "
            } else {
                "├── "
            };
            let s_prefix = if is_last_branch { "    " } else { "│   " };
            let s_name = non_empty_or_dash(&session.name);
            let dup = name_counts.get(session.name.as_str()).copied().unwrap_or(0) > 1;
            if dup {
                out.push(format!("{s_branch}{s_name} [id: {}]", session.session_id));
            } else {
                out.push(format!("{s_branch}{s_name}"));
            }

            if win_blocks.is_empty() {
                out.push(format!("{s_prefix}└── (no windows)"));
                continue;
            }
            let win_count = win_blocks.len();
            for (w_idx, (win, panes)) in win_blocks.into_iter().enumerate() {
                let is_last_win = w_idx + 1 == win_count;
                let w_branch = if is_last_win {
                    "└── "
                } else {
                    "├── "
                };
                let w_prefix = if is_last_win { "    " } else { "│   " };
                let w_name = non_empty_or_dash(&win.window_name);
                let count_suffix = if panes.len() > 1 {
                    format!(" ({} panes)", panes.len())
                } else {
                    String::new()
                };
                out.push(format!(
                    "{s_prefix}{w_branch}[{}] {w_name}{count_suffix}",
                    win.window_index
                ));
                let pane_count = panes.len();
                for (p_idx, p) in panes.into_iter().enumerate() {
                    let is_last_pane = p_idx + 1 == pane_count;
                    let p_branch = if is_last_pane {
                        "└── "
                    } else {
                        "├── "
                    };
                    let is_active = pane_count > 1 && p.pane_id == win.active_pane_id;
                    out.push(format!(
                        "{s_prefix}{w_prefix}{p_branch}{}",
                        format_tree_pane(p, is_active, home)
                    ));
                }
            }
        }

        if !orphan_panes.is_empty() {
            out.push("└── local".into());
            let orphan_count = orphan_panes.len();
            for (p_idx, p) in orphan_panes.into_iter().enumerate() {
                let p_branch = if p_idx + 1 == orphan_count {
                    "└── "
                } else {
                    "├── "
                };
                out.push(format!(
                    "    {p_branch}{}",
                    format_tree_pane(p, false, home)
                ));
            }
        }
    }

    out.join("\n")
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

fn is_full_pane_id(raw: &str) -> bool {
    raw.strip_prefix("p-")
        .is_some_and(|rest| rest.len() == 16 && rest.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn ensure_complete_for_hostless(raw: &str, topo: &TopologyResponse) -> Result<()> {
    // Only online hosts with an incomplete snapshot block hostless resolution.
    // Offline hosts do not block; their cached panes in `topo.panes` still
    // participate in ambiguity checking.
    let mut incomplete: Vec<&str> = topo
        .hosts
        .iter()
        .filter(|h| h.online && !h.snapshot_complete)
        .map(|h| h.id.as_str())
        .collect();
    if !incomplete.is_empty() {
        incomplete.sort_unstable();
        incomplete.dedup();
        bail!(
            "cannot resolve hostless target '{raw}' while host snapshot is incomplete ({}); specify a host prefix (e.g. '<host>:{raw}')",
            incomplete.join(", ")
        );
    }
    Ok(())
}

pub(crate) fn resolve_pane_target(
    raw: &str,
    local_node: &str,
    topo: &TopologyResponse,
) -> Result<PaneKey> {
    let raw = raw.trim();
    ensure!(!raw.is_empty(), "target pane cannot be empty");

    // A full 16-hex pane ID (`p-<16 hex>`) with a unique match in the topology
    // resolves directly even while another online host has an incomplete snapshot.
    if !raw.contains(':') && is_full_pane_id(raw) {
        let mut matches: Vec<&PaneSummary> =
            topo.panes.iter().filter(|p| p.pane_id == raw).collect();
        matches.sort_by_key(|a| a.key.to_string());
        match matches.len() {
            1 => return Ok(matches[0].key.clone()),
            0 => {}
            _ => bail!("{}", format_candidates(raw, &matches)),
        }
    }

    let is_complete_key = raw.parse::<PaneKey>().is_ok();
    let exact = raw
        .parse::<PaneTarget>()
        .ok()
        .and_then(|t| t.resolve(local_node).ok());
    if let Some(ref key) = exact
        && topo.panes.iter().any(|p| &p.key == key)
    {
        if !is_complete_key && !raw.contains(':') {
            ensure_complete_for_hostless(raw, topo)?;
        }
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
        if host_filter.is_none() {
            ensure_complete_for_hostless(raw, topo)?;
        }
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
    if host_filter.is_none() {
        ensure_complete_for_hostless(raw, topo)?;
    }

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
            launch_command: String::new(),
            started_at: None,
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
            persisted: false,
            parent_pane_key: None,
            attached: false,
            sleep: None,
            unsent: None,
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
        let mut topo = TopologyResponse {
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
        topo.panes[0].display_name = "核对任务".into();
        let table = format_panes_table(&topo, None, Some("/home/finger"));
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.len(), 3, "{table}");
        assert_eq!(
            lines[0].split_whitespace().collect::<Vec<_>>(),
            [
                "HOST", "PANE", "SESSION", "WINDOW", "NAME", "AGENT", "STATE", "CWD"
            ]
        );
        assert!(lines[1].contains("hello   核对任务  codex"), "{table}");
        assert!(lines[2].contains("中文    -         agy"), "{table}");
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

    #[test]
    fn topology_tree_formats_hierarchy_flags_stale_orphans_and_host_filter() {
        use axon_proto::layout::{SplitAxis, SplitTree};

        let mut p1 = sample_pane(
            "ffl:p-1111aaaa",
            "dev",
            "editor",
            AgentProvider::Codex,
            AgentState::Running,
            false,
            "/home/finger/code/axon",
        );
        p1.window_id = "w-split".into();
        p1.pane_index = 0;
        p1.window_pane_count = 2;
        p1.attached = true;

        let mut p2 = sample_pane(
            "ffl:p-2222bbbb",
            "dev",
            "editor",
            AgentProvider::Claude,
            AgentState::Done,
            true,
            "/home/finger/code/axon",
        );
        p2.window_id = "w-split".into();
        p2.pane_index = 1;
        p2.window_pane_count = 2;
        p2.pinned = true;

        let mut p3 = sample_pane(
            "ffl:p-3333cccc",
            "dev",
            "logs",
            AgentProvider::Shell,
            AgentState::Idle,
            false,
            "/home/finger",
        );
        p3.window_id = "w-dup".into();

        let mut orphan = sample_pane(
            "ffl:local:surf-1",
            "",
            "",
            AgentProvider::Agy,
            AgentState::Waiting,
            false,
            "/tmp/work",
        );
        orphan.window_id = "w-unlisted".into();

        let mut split_tree = SplitTree::new("p-1111aaaa".into());
        assert!(split_tree.split(
            "p-1111aaaa",
            "p-2222bbbb".into(),
            SplitAxis::Horizontal,
            0.5
        ));
        assert!(split_tree.focus("p-2222bbbb"));

        let mut mini_host = sample_host("mini", false, false);
        mini_host.os = "macos".into();
        mini_host.rtt_ms = 0;

        let topo = TopologyResponse {
            hosts: vec![sample_host("ffl", true, true), mini_host],
            sessions: vec![
                SessionSummary {
                    host_id: "ffl".into(),
                    session_id: "s-1".into(),
                    name: "dev".into(),
                    window_count: 1,
                },
                SessionSummary {
                    host_id: "ffl".into(),
                    session_id: "s-2".into(),
                    name: "dev".into(),
                    window_count: 1,
                },
            ],
            windows: vec![
                WindowSummary {
                    host_id: "ffl".into(),
                    session_id: "s-1".into(),
                    window_id: "w-split".into(),
                    window_index: 0,
                    window_name: "editor".into(),
                    split_tree,
                    pane_rects: vec![],
                    active_pane_id: "p-2222bbbb".into(),
                    window_width: 0,
                    window_height: 0,
                },
                WindowSummary {
                    host_id: "ffl".into(),
                    session_id: "s-2".into(),
                    window_id: "w-dup".into(),
                    window_index: 0,
                    window_name: "logs".into(),
                    split_tree: SplitTree::new("p-3333cccc".into()),
                    pane_rects: vec![],
                    active_pane_id: "p-3333cccc".into(),
                    window_width: 0,
                    window_height: 0,
                },
            ],
            panes: vec![p1, p2, p3, orphan],
            ..Default::default()
        };

        let tree = format_topology_tree(&topo, None, Some("/home/finger"));
        assert!(tree.contains("ffl [online, linux, 1 ms]"), "{tree}");
        assert!(tree.contains("mini [offline, stale, macos]"), "{tree}");
        assert!(tree.contains("dev [id: s-1]"), "{tree}");
        assert!(tree.contains("dev [id: s-2]"), "{tree}");
        assert!(tree.contains("[0] editor (2 panes)"), "{tree}");
        assert!(
            tree.contains("p-1111aaaa  codex  running  ~/code/axon  [attached]"),
            "{tree}"
        );
        assert!(
            tree.contains("p-2222bbbb  claude  done*  ~/code/axon  [active] [pinned]"),
            "{tree}"
        );
        assert!(tree.contains("p-3333cccc  shell  idle  ~"), "{tree}");
        assert!(tree.contains("└── local"), "{tree}");
        assert!(
            tree.contains("local:surf-1  agy  waiting  /tmp/work"),
            "{tree}"
        );
        assert!(tree.contains("└── (no sessions)"), "{tree}");

        // Host filter scopes both tree and JSON TopologyResponse.
        let mini_only = format_topology_tree(&topo, Some("MINI"), Some("/home/finger"));
        assert!(
            mini_only.contains("mini [offline, stale, macos]"),
            "{mini_only}"
        );
        assert!(!mini_only.contains("ffl ["), "{mini_only}");
        assert!(!mini_only.contains("p-1111aaaa"), "{mini_only}");

        let filtered = filter_topology_host(&topo, Some("ffl"));
        assert_eq!(filtered.hosts.len(), 1);
        assert_eq!(filtered.sessions.len(), 2);
        assert_eq!(filtered.windows.len(), 2);
        assert_eq!(filtered.panes.len(), 4);

        // Empty topology renders cleanly.
        assert_eq!(
            format_topology_tree(&TopologyResponse::default(), None, None),
            "(no hosts)"
        );
    }

    #[test]
    fn hostless_target_rejected_when_any_host_snapshot_is_incomplete() {
        let topo = TopologyResponse {
            hosts: vec![
                sample_host("ffl", true, true),
                sample_host("mini", true, false),
            ],
            panes: vec![sample_pane(
                "ffl:p-1111aaaa",
                "demo",
                "work",
                AgentProvider::Codex,
                AgentState::Idle,
                false,
                "",
            )],
            ..Default::default()
        };

        for hostless in ["demo/work", "p-1111", "1111", "p-1111aaaa"] {
            let err = resolve_pane_target(hostless, "ffl", &topo)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("mini") && err.contains("host prefix"),
                "expected incomplete-host error for '{hostless}', got: {err}"
            );
        }

        // Explicit host prefix and complete pane keys remain unaffected.
        assert_eq!(
            resolve_pane_target("ffl:demo/work", "ffl", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa"
        );
        assert_eq!(
            resolve_pane_target("ffl:p-1111", "ffl", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa"
        );
        assert_eq!(
            resolve_pane_target("ffl:p-1111aaaa", "ffl", &topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa"
        );
        assert_eq!(
            resolve_pane_target("mini:p-9999bbbb", "ffl", &topo)
                .unwrap()
                .to_string(),
            "mini:p-9999bbbb"
        );
    }

    #[test]
    fn offline_host_does_not_block_hostless_targets_and_full_pane_id_bypasses_incomplete() {
        // 1. Offline laptop (online=false, snapshot_complete=false) must NOT block
        // hostless commands, while its cached panes still participate in ambiguity checks.
        let offline_topo = TopologyResponse {
            hosts: vec![
                sample_host("ffl", true, true),
                sample_host("mbp", false, false),
            ],
            panes: vec![
                sample_pane(
                    "ffl:p-1111aaaa2222bbbb",
                    "demo",
                    "unique",
                    AgentProvider::Claude,
                    AgentState::Idle,
                    false,
                    "",
                ),
                sample_pane(
                    "ffl:p-3333cccc4444dddd",
                    "shared",
                    "work",
                    AgentProvider::Claude,
                    AgentState::Idle,
                    false,
                    "",
                ),
                sample_pane(
                    "mbp:p-5555eeee6666ffff",
                    "shared",
                    "work",
                    AgentProvider::Agy,
                    AgentState::Idle,
                    false,
                    "",
                ),
            ],
            ..Default::default()
        };
        assert_eq!(
            resolve_pane_target("demo/unique", "ffl", &offline_topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa2222bbbb"
        );
        assert_eq!(
            resolve_pane_target("p-1111", "ffl", &offline_topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa2222bbbb"
        );
        assert_eq!(
            resolve_pane_target("1111", "ffl", &offline_topo)
                .unwrap()
                .to_string(),
            "ffl:p-1111aaaa2222bbbb"
        );
        let ambig = resolve_pane_target("shared/work", "ffl", &offline_topo)
            .unwrap_err()
            .to_string();
        assert!(
            ambig.contains("ambiguous")
                && ambig.contains("ffl:p-3333cccc4444dddd")
                && ambig.contains("mbp:p-5555eeee6666ffff"),
            "{ambig}"
        );

        // 2. Online incomplete host still blocks short prefixes / session/window / unmatched
        // full IDs, EXCEPT a full 16-hex pane ID (`p-<16 hex>`) that uniquely matches.
        let incomplete_topo = TopologyResponse {
            hosts: vec![
                sample_host("ffl", true, true),
                sample_host("mini", true, false),
            ],
            panes: vec![
                sample_pane(
                    "ffl:p-0123456789abcdef",
                    "demo",
                    "local",
                    AgentProvider::Claude,
                    AgentState::Idle,
                    false,
                    "",
                ),
                sample_pane(
                    "mini:p-fedcba9876543210",
                    "demo",
                    "remote",
                    AgentProvider::Agy,
                    AgentState::Idle,
                    false,
                    "",
                ),
            ],
            ..Default::default()
        };
        assert_eq!(
            resolve_pane_target("p-0123456789abcdef", "ffl", &incomplete_topo)
                .unwrap()
                .to_string(),
            "ffl:p-0123456789abcdef"
        );
        assert_eq!(
            resolve_pane_target("p-fedcba9876543210", "ffl", &incomplete_topo)
                .unwrap()
                .to_string(),
            "mini:p-fedcba9876543210"
        );
        for blocked in [
            "demo/local",
            "p-0123",
            "0123456789abcdef",
            "p-aaaaaaaaaaaaaaaa",
        ] {
            let err = resolve_pane_target(blocked, "ffl", &incomplete_topo)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("mini") && err.contains("host prefix"),
                "expected incomplete-host error for '{blocked}', got: {err}"
            );
        }
    }
}
