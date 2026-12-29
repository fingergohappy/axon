//! Start an attached pane using the surrounding tmux workspace for naming.
use crate::{
    Create,
    attach::{self, AttachEnd},
    client::{ApiClient, HttpError, NamePatchFailed, NotFound, target_host},
};
use anyhow::{Result, ensure};
use axon_proto::{
    address::{PaneBackend, PaneKey},
    layout::SplitAxis,
};
use clap::Args;
use reqwest::Method;
use serde_json::json;
#[cfg(test)]
use std::collections::HashSet;
use std::{
    cmp::Reverse,
    env,
    ffi::OsStr,
    io::{self, IsTerminal, Write},
    ops::Range,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

#[derive(Args)]
pub(crate) struct Wrap {
    #[command(flatten)]
    create: Create,
    /// Leave the pane display name unset, even if --name is supplied.
    #[arg(long)]
    no_name: bool,
    /// Detach key sequence (e.g. ctrl-], ctrl-q, none).
    #[arg(long, default_value = "ctrl-]")]
    detach_key: String,
    /// Allow nesting inside an existing Axon pane.
    #[arg(long)]
    force: bool,
    /// If the local daemon is unavailable or stalls for >2s before creating a pane,
    /// exec the command/shell directly instead of blocking tmux.
    #[arg(long)]
    pub(crate) fallback: bool,
    /// Command and arguments (defaults to $SHELL).
    #[arg(trailing_var_arg = true)]
    cmd: Vec<String>,
}

struct Tmux {
    session: String,
    window: String,
    pane: u32,
    panes: u32,
}

impl Tmux {
    fn parse(output: &str) -> Option<Self> {
        let mut fields = output.trim_end_matches(['\r', '\n']).split('\t');
        let session = fields.next()?;
        let window = fields.next()?;
        let _index = fields.next()?.parse::<u32>().ok()?;
        let pane = fields.next()?.parse().ok()?;
        let panes = fields.next()?.parse().ok()?;
        if fields.next().is_some()
            || session.contains(char::is_control)
            || window.contains(char::is_control)
        {
            return None;
        }
        Some(Self {
            session: session.trim().into(),
            window: window.trim().into(),
            pane,
            panes,
        })
    }

    async fn probe(pane: Option<&str>) -> Option<Self> {
        env::var_os("TMUX").filter(|s| !s.is_empty())?;
        let format = "#S\t#W\t#I\t#P\t#{window_panes}";
        let output = match pane {
            Some(id) => tmux(&["display-message", "-p", "-t", id, format]).await?,
            None => tmux(&["display-message", "-p", format]).await?,
        };
        Self::parse(&output)
    }
}

async fn tmux(args: &[&str]) -> Option<String> {
    let mut child = Command::new("tmux");
    child
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    // Without an answer the pane gets other names, which nobody expects.
    let output = timeout(Duration::from_secs(5), child.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

fn valid_pane_id(id: &str) -> bool {
    id.strip_prefix('%')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

#[derive(Debug)]
struct TmuxPane<'a> {
    id: &'a str,
    x: Range<u32>,
    y: Range<u32>,
    key: Option<PaneKey>,
}

impl<'a> TmuxPane<'a> {
    fn parse(line: &'a str) -> Option<Self> {
        let mut fields = line.split('\t');
        let id = fields.next()?;
        // Widen before adding lengths and computing doubled centers.
        let mut number = || fields.next()?.parse::<u16>().ok().map(u32::from);
        let (left, top, width, height) = (number()?, number()?, number()?, number()?);
        let raw = fields.next()?;
        if fields.next().is_some() || !valid_pane_id(id) || width == 0 || height == 0 {
            return None;
        }
        // The current pane's geometry is useful even with a stale option.
        Some(Self {
            id,
            x: left..left + width,
            y: top..top + height,
            key: raw.parse().ok(),
        })
    }
}

// Derived ordering is the selection order, highest rank wins.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    Distant(Reverse<u64>),
    Adjacent {
        full: bool,
        second: bool,
        overlap: u32,
    },
}

fn rank(me: &TmuxPane, s: &TmuxPane) -> (Rank, SplitAxis) {
    use SplitAxis::{Horizontal, Vertical};
    for (axis, a, b, edge, other) in [
        (Horizontal, &me.x, &s.x, &me.y, &s.y),
        (Vertical, &me.y, &s.y, &me.x, &s.x),
    ] {
        let second = a.start == b.end + 1;
        let overlap = edge
            .end
            .min(other.end)
            .saturating_sub(edge.start.max(other.start));
        if (second || b.start == a.end + 1) && overlap > 0 {
            return (
                Rank::Adjacent {
                    full: edge == other,
                    second,
                    overlap,
                },
                axis,
            );
        }
    }
    let center_delta =
        |a: &Range<u32>, b: &Range<u32>| u64::from((a.start + a.end).abs_diff(b.start + b.end));
    let dx = center_delta(&me.x, &s.x);
    let dy = center_delta(&me.y, &s.y);
    (
        Rank::Distant(Reverse(dx * dx + dy * dy)),
        if dx >= dy { Horizontal } else { Vertical },
    )
}

fn ranked_split_targets(
    me: &TmuxPane,
    siblings: &[TmuxPane],
    target_host: &str,
) -> Vec<(PaneKey, SplitAxis)> {
    let mut ranked: Vec<_> = siblings
        .iter()
        .filter_map(|s| {
            let key = s.key.as_ref()?;
            if s.id == me.id || key.node_id() != target_host || key.backend() != PaneBackend::Native
            {
                return None;
            }
            let (rank, axis) = rank(me, s);
            Some(((rank, Reverse(s.id)), key.clone(), axis))
        })
        .collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0));
    ranked
        .into_iter()
        .map(|(_, key, axis)| (key, axis))
        .collect()
}

#[cfg(test)]
fn find_split_target(
    me: &TmuxPane,
    siblings: &[TmuxPane],
    live_panes: &HashSet<PaneKey>,
    target_host: &str,
) -> Option<(PaneKey, SplitAxis)> {
    ranked_split_targets(me, siblings, target_host)
        .into_iter()
        .find(|(key, _)| live_panes.contains(key))
}

async fn split_targets(pane: &str, host: &str) -> Vec<(PaneKey, SplitAxis)> {
    let Some(output) = tmux(&[
        "list-panes",
        "-t",
        pane,
        "-F",
        "#{pane_id}\t#{pane_left}\t#{pane_top}\t#{pane_width}\t#{pane_height}\t#{@axon_pane}",
    ])
    .await
    else {
        return Vec::new();
    };
    let panes: Vec<_> = output.lines().filter_map(TmuxPane::parse).collect();
    let Some(me) = panes.iter().find(|p| p.id == pane) else {
        return Vec::new();
    };
    ranked_split_targets(me, &panes, host)
}

fn basename(path: &Path) -> Option<&str> {
    let name = path.file_name()?.to_str()?.trim();
    (!name.is_empty() && !name.contains(char::is_control)).then_some(name)
}

fn generic_shell(name: &str) -> bool {
    matches!(
        name.trim_start_matches('-'),
        "sh" | "bash" | "zsh" | "fish" | "dash" | "ksh" | "nu" | "pwsh" | "tmux"
    )
}

impl Wrap {
    pub(crate) fn check_nested(&self, pane_id: Option<&OsStr>) -> Result<()> {
        ensure!(
            self.force || pane_id.is_none_or(OsStr::is_empty),
            "already inside an Axon pane (AXON_PANE_ID is set), use --force to wrap again"
        );
        Ok(())
    }

    fn naming_cwd(&self, local: bool) -> Option<PathBuf> {
        match (local, self.create.cwd.as_deref()) {
            (false, raw) => raw.map(PathBuf::from),
            (true, None) => env::current_dir().ok(),
            (true, Some(raw)) => {
                let Ok(expanded) = axon_mesh::expand(raw) else {
                    return Some(PathBuf::from(raw));
                };
                let path = PathBuf::from(expanded);
                // absolute() leaves ".." intact. Resolve a trailing parent
                // through the filesystem without renaming ordinary symlinks.
                if path.ends_with("..") {
                    return Some(path.canonicalize().unwrap_or(path));
                }
                Some(path)
            }
        }
    }

    fn infer_names(&mut self, tmux: Option<&Tmux>, cwd: Option<&Path>) {
        self.create.session.get_or_insert_with(|| {
            tmux.map(|t| t.session.as_str())
                .filter(|name| !name.is_empty())
                .unwrap_or("default")
                .into()
        });
        let window = self.create.window.get_or_insert_with(|| {
            let base = tmux
                .map(|t| t.window.as_str())
                .filter(|name| !name.is_empty() && !generic_shell(name))
                .or_else(|| cwd.and_then(basename))
                .or_else(|| self.cmd.first().and_then(|cmd| basename(Path::new(cmd))))
                .unwrap_or("work");
            base.into()
        });
        if self.no_name {
            self.create.name = None;
        } else if self.create.name.is_none() {
            let base = window.trim();
            let display = match tmux {
                Some(t) if t.panes > 1 && !base.is_empty() => format!("{base}.{}", t.pane),
                _ => base.to_owned(),
            };
            let auto: String = display.chars().take(128).collect();
            self.create.name = (!auto.is_empty()).then_some(auto);
        }
    }

    fn auto_split(&self, tmux: Option<&Tmux>) -> bool {
        self.create.session.is_none()
            && self.create.window.is_none()
            && tmux.is_some_and(|t| t.panes > 1)
    }

    async fn launch_with_probe(
        &self,
        api: &ApiClient,
        node: &str,
        pane: Option<&str>,
        probe: Option<Tmux>,
    ) -> Result<PaneKey> {
        let mut create = self.create.clone();
        if create.parent.is_none() {
            create.standalone = true;
        }
        // Do not forward a local directory name or shell path to another machine.
        let host = target_host(node, create.host.as_deref())?;
        let local = !api.is_remote() && host == node;
        let cwd = self.naming_cwd(local);
        let candidate = pane.filter(|_| self.auto_split(probe.as_ref()));
        let mut naming = Wrap {
            create,
            no_name: self.no_name,
            detach_key: self.detach_key.clone(),
            force: self.force,
            fallback: self.fallback,
            cmd: self.cmd.clone(),
        };
        naming.infer_names(probe.as_ref(), cwd.as_deref());
        let create = naming.create;
        let argv = if !self.cmd.is_empty() {
            Some(self.cmd.clone())
        } else if local {
            env::var("SHELL")
                .ok()
                .filter(|s| !s.is_empty())
                .map(|s| vec![s])
        } else {
            None
        };
        let splits = match candidate {
            Some(id) => split_targets(id, &host).await,
            None => Vec::new(),
        };
        Self::split_or_create(api, node, create, argv, splits).await
    }

    async fn split_or_create(
        api: &ApiClient,
        node: &str,
        create: Create,
        argv: Option<Vec<String>>,
        splits: Vec<(PaneKey, SplitAxis)>,
    ) -> Result<PaneKey> {
        for (target, axis) in splits {
            match api
                .split_pane(
                    node,
                    &target,
                    axis,
                    create.cwd.clone(),
                    argv.clone(),
                    create.name.clone(),
                    create.parent.as_deref(),
                    create.standalone,
                )
                .await
            {
                // Retry only a missing sibling. A 404 on the name PATCH means
                // the command has already started and must never be replayed.
                Err(err) if err.is::<NotFound>() && !err.is::<NamePatchFailed>() => {}
                result => return result,
            }
        }
        api.create(node, create, None, argv).await
    }

    fn fallback_argv(&self) -> Vec<String> {
        if !self.cmd.is_empty() {
            return self.cmd.clone();
        }
        let shell = env::var("SHELL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "/bin/sh".into());
        vec![shell]
    }

    pub(crate) fn allows_local_fallback(&self, remote_api: bool) -> bool {
        self.fallback && !remote_api && self.create.host.is_none()
    }

    fn build_fallback_command(&self) -> std::process::Command {
        let argv = self.fallback_argv();
        let mut cmd = std::process::Command::new(&argv[0]);
        cmd.args(&argv[1..]);
        if let Some(cwd) = &self.create.cwd {
            let expanded = axon_mesh::expand(cwd).unwrap_or_else(|_| cwd.clone());
            cmd.current_dir(expanded);
        }
        cmd
    }

    fn build_recovery_shell_command(&self) -> std::process::Command {
        let shell = env::var("SHELL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "/bin/sh".into());
        let mut cmd = std::process::Command::new(shell);
        if let Some(cwd) = &self.create.cwd {
            let expanded = axon_mesh::expand(cwd).unwrap_or_else(|_| cwd.clone());
            cmd.current_dir(expanded);
        }
        cmd
    }

    pub(crate) fn exec_fallback(&self, err: &anyhow::Error) -> anyhow::Error {
        let _ = writeln!(
            io::stderr(),
            "axon wrap fallback ({err}); starting shell directly"
        );
        self.build_fallback_command().exec().into()
    }

    pub(crate) fn exec_recovery_shell(&self, err: &anyhow::Error) -> anyhow::Error {
        let _ = writeln!(
            io::stderr(),
            "axon wrap: create status uncertain ({err}); NOT re-running command (check 'axon tree'); starting recovery shell"
        );
        self.build_recovery_shell_command().exec().into()
    }

    pub(crate) async fn run_with_client(self, api: &ApiClient) -> Result<()> {
        let detach = attach::parse_detach_key(&self.detach_key)?;
        ensure!(
            io::stdin().is_terminal(),
            "wrap requires a terminal on stdin"
        );
        let pane = env::var("TMUX_PANE")
            .ok()
            .filter(|id| valid_pane_id(id) && env::var_os("TMUX").is_some_and(|s| !s.is_empty()));
        let pane = pane.as_deref();
        let can_fallback = self.allows_local_fallback(api.is_remote());
        // Don't cancel an in-flight create on hangup: we need its key to close it.
        let mut signals = attach::Signals::listen()?;
        // Phase 1: check daemon reachability BEFORE issuing any create/split request.
        // Only this pre-create phase may fall back to local exec (and never when
        // targeting another host or remote URL).
        let preflight = async {
            let (node_res, probe) = tokio::join!(api.node_id(), Tmux::probe(pane));
            let node = node_res?;
            Ok::<_, anyhow::Error>((node, probe))
        };
        let (node, probe) = if can_fallback {
            match timeout(Duration::from_secs(2), preflight).await {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => return Err(self.exec_fallback(&err)),
                Err(_) => {
                    return Err(self.exec_fallback(&anyhow::anyhow!(
                        "timed out waiting for local axon daemon"
                    )));
                }
            }
        } else {
            preflight.await?
        };
        // Phase 2: if the daemon explicitly rejected create/split (pane was
        // definitely not created), fall back to the user's command. If the
        // outcome is uncertain (timeout/disconnect), never re-run the user's
        // command, but keep the tmux window alive with a recovery shell.
        let (node, key, patch_error) = match self.launch_with_probe(api, &node, pane, probe).await {
            Ok(key) => (node, key, None),
            Err(err) => {
                if let Some(NamePatchFailed(key)) = err.downcast_ref() {
                    let node = key.node_id().to_owned();
                    (node, key.clone(), Some(err))
                } else if can_fallback {
                    match classify_phase2_failure(&err) {
                        Phase2Action::FallbackUserCmd => return Err(self.exec_fallback(&err)),
                        Phase2Action::RecoveryShell => return Err(self.exec_recovery_shell(&err)),
                    }
                } else {
                    return Err(err);
                }
            }
        };
        let local = !api.is_remote() && key.node_id() == node;
        // stderr may be the same hung-up PTY. A failed diagnostic must not
        // prevent the DELETE or clearing the tmux option.
        let end = signals
            .run(async |detaching| {
                if let Some(err) = patch_error {
                    if already_exited(api, &key, local).await {
                        let _ = writeln!(io::stderr(), "Created {key} (exited)");
                        return Ok(AttachEnd::Exited);
                    }
                    return Err(err);
                }
                let _ = writeln!(io::stderr(), "Created {key}");
                if let Some(id) = pane {
                    tmux(&["set-option", "-p", "-t", id, "@axon_pane", &key.to_string()]).await;
                }
                match attach::session(
                    &api.attach_endpoint(),
                    key.clone(),
                    detach,
                    false,
                    detaching,
                )
                .await
                {
                    Err(err)
                        if err.is::<attach::PaneUnavailable>()
                            && already_exited(api, &key, local).await =>
                    {
                        Ok(AttachEnd::Exited)
                    }
                    result => result,
                }
            })
            .await;
        if matches!(end, Ok(AttachEnd::HostClosed))
            && let Err(err) = close_pane(api, &key).await
        {
            let _ = writeln!(io::stderr(), "Could not close {key}: {err}");
        }
        if let Some(id) = pane {
            tmux(&["set-option", "-pu", "-t", id, "@axon_pane"]).await;
        }
        if let AttachEnd::Detached = end? {
            let id = key.pane_id().strip_prefix("p-").unwrap_or(key.pane_id());
            let short = id.get(..8).unwrap_or(id);
            let _ = writeln!(
                io::stderr(),
                "Detached from {key} (reattach: axon attach {short})"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase2Action {
    FallbackUserCmd,
    RecoveryShell,
}

fn is_definite_not_created(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| {
            v.get("createOutcome")
                .and_then(serde_json::Value::as_str)
                .map(|s| s == "not_created")
        })
        .unwrap_or(false)
}

fn classify_phase2_failure(err: &anyhow::Error) -> Phase2Action {
    if err.is::<NamePatchFailed>() {
        return Phase2Action::RecoveryShell;
    }
    if let Some(http) = err.downcast_ref::<HttpError>()
        && is_definite_not_created(&http.body)
    {
        return Phase2Action::FallbackUserCmd;
    }
    if let Some(NotFound(body)) = err.downcast_ref::<NotFound>()
        && is_definite_not_created(body)
    {
        return Phase2Action::FallbackUserCmd;
    }
    Phase2Action::RecoveryShell
}

async fn close_pane(api: &ApiClient, key: &PaneKey) -> Result<()> {
    let path = format!("/panes/{key}");
    let request = api.control_request(Method::DELETE, &path, json!({"killTree": true}));
    let report = match timeout(Duration::from_secs(2), request).await? {
        Err(err) if err.is::<NotFound>() => return Ok(()),
        result => result?,
    };
    ensure!(report["partial"] == false, "incomplete shutdown: {report}");
    Ok(())
}

// The shim can close before Subscribe or before Exited reaches the client.
// Only a complete, online snapshot establishes absence.
async fn already_exited(api: &ApiClient, key: &PaneKey, local: bool) -> bool {
    timeout(Duration::from_secs(2), async {
        loop {
            let topo = if local {
                api.local_topology().await
            } else {
                api.topology().await
            };
            let Ok(topo) = topo else {
                break;
            };
            if topo
                .hosts
                .iter()
                .any(|h| h.id == key.node_id() && h.online && h.snapshot_complete)
                && !topo.panes.iter().any(|p| p.key == *key)
            {
                return true;
            }
            sleep(Duration::from_millis(100)).await;
        }
        false
    })
    .await
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command as Action};
    use clap::Parser;

    fn wrap(args: &[&str]) -> Wrap {
        let cli =
            Cli::try_parse_from(["axon", "wrap"].into_iter().chain(args.iter().copied())).unwrap();
        let Action::Wrap(options) = cli.command else {
            unreachable!()
        };
        options
    }

    fn names(args: &[&str], probe: Option<&str>, cwd: Option<&str>) -> Create {
        let mut wrap = wrap(args);
        let tmux = probe.and_then(Tmux::parse);
        wrap.infer_names(tmux.as_ref(), cwd.map(Path::new));
        wrap.create
    }

    #[test]
    fn list_panes_preserves_geometry_but_rejects_malformed_rows() {
        let me = TmuxPane::parse("%13\t8\t3\t40\t12\t").unwrap();
        assert_eq!((me.id, me.x, me.y, me.key), ("%13", 8..48, 3..15, None));
        let pane = TmuxPane::parse("%1\t0\t0\t80\t24\ta:p-1").unwrap();
        assert_eq!(pane.key.unwrap().to_string(), "a:p-1");
        for row in [
            "%1\t0\t0\t80\t24",
            "%1\t0\t0\t80\t24\ta:p-1\textra",
            "%x\t0\t0\t80\t24\t",
            "%1\t-1\t0\t80\t24\t",
            "%1\t0\t0\t0\t24\t",
            "%1\t0\t0\t80\t65536\t",
        ] {
            assert!(TmuxPane::parse(row).is_none(), "{row:?}");
        }
    }

    #[test]
    fn malformed_option_keeps_self_geometry_and_disqualifies_sibling() {
        let dirty = "%1\t0\t0\t80\t24\ta:bad/key";
        let sibling = "%2\t81\t0\t80\t24\ta:p1";
        assert_eq!(
            target(&format!("{dirty}\n{sibling}")),
            Some(("a:p1".into(), SplitAxis::Horizontal))
        );
        assert_eq!(target(&format!("{sibling}\n{dirty}")), None);
        assert!(
            TmuxPane::parse("%2\t81\t0\t80\t24\ta:p1\x1b")
                .unwrap()
                .key
                .is_none()
        );
    }

    // The first row is the new tmux pane, included in list-panes like its siblings.
    fn target(rows: &str) -> Option<(String, SplitAxis)> {
        let panes: Vec<_> = rows.lines().map(|s| TmuxPane::parse(s).unwrap()).collect();
        let live = ["a:p1", "a:p2", "a:p3", "b:p1", "a:local:p1"]
            .map(|s| s.parse().unwrap())
            .into();
        find_split_target(&panes[0], &panes, &live, "a").map(|(key, axis)| (key.to_string(), axis))
    }

    #[test]
    fn two_panes_split_on_either_side_of_the_border() {
        use SplitAxis::{Horizontal, Vertical};
        for (x, y, axis) in [(41, 0, Horizontal), (0, 13, Vertical)] {
            let origin = "%1\t0\t0\t40\t12\ta:p1";
            let offset = format!("%2\t{x}\t{y}\t40\t12\ta:p2");
            assert_eq!(
                target(&format!("{offset}\n{origin}")),
                Some(("a:p1".into(), axis))
            );
            assert_eq!(
                target(&format!("{origin}\n{offset}")),
                Some(("a:p2".into(), axis))
            );
        }
    }

    #[test]
    fn nested_splits_prefer_full_edges_then_second_then_overlap_then_id() {
        use SplitAxis::{Horizontal, Vertical};
        let me = "%4\t11\t21\t10\t20\t";
        let left = "%1\t0\t0\t10\t41\ta:p1";
        let above = "%2\t11\t0\t10\t20\ta:p2";
        // The left edge has twice the overlap, but only the upper pane fits exactly.
        assert_eq!(
            target(&format!("{me}\n{left}\n{above}")),
            Some(("a:p2".into(), Vertical))
        );
        // Four quadrants. Both edges fit, so prefer the longer left edge.
        assert_eq!(
            target(&format!(
                "{me}\n{above}\n%3\t0\t21\t10\t20\ta:p3\n%1\t0\t0\t10\t20\ta:p1"
            )),
            Some(("a:p3".into(), Horizontal))
        );
        let right = "%1\t22\t21\t10\t20\ta:p1";
        assert_eq!(
            target(&format!("{me}\n{right}\n{above}")),
            Some(("a:p2".into(), Vertical))
        );
        let middle = "%4\t11\t11\t10\t10\t";
        for rows in [
            "%3\t0\t11\t10\t10\ta:p3\n%12\t11\t0\t10\t10\ta:p1",
            "%12\t11\t0\t10\t10\ta:p1\n%3\t0\t11\t10\t10\ta:p3",
        ] {
            assert_eq!(
                target(&format!("{middle}\n{rows}")),
                Some(("a:p1".into(), Vertical))
            );
        }
    }

    #[test]
    fn only_live_native_siblings_on_target_host_participate_in_distance_fallback() {
        use SplitAxis::{Horizontal, Vertical};
        let rows = "%0\t42\t42\t20\t20\ta:p1\n%1\t21\t42\t20\t20\t\n%2\t42\t21\t20\t20\ta:gone\n%3\t63\t42\t20\t20\tb:p1\n%4\t42\t63\t20\t20\ta:local:p1";
        assert_eq!(target(rows), None);
        let distant = format!("{rows}\n%5\t0\t42\t20\t20\ta:p2\n%6\t0\t0\t20\t20\ta:p3");
        assert_eq!(target(&distant), Some(("a:p2".into(), Horizontal)));
        assert_eq!(
            target(&format!("{distant}\n%7\t42\t0\t20\t30\ta:p1")),
            Some(("a:p1".into(), Vertical))
        );
    }

    #[test]
    fn explicit_destination_skips_automatic_splits() {
        let tmux = Tmux::parse("dev\tbackend\t0\t0\t2").unwrap();
        assert!(wrap(&[]).auto_split(Some(&tmux)));
        for flag in ["--window", "--session"] {
            assert!(!wrap(&[flag, "dev"]).auto_split(Some(&tmux)));
        }
        assert!(!wrap(&[]).auto_split(None));
        assert!(!wrap(&[]).auto_split(Some(&Tmux { panes: 1, ..tmux })));
    }

    #[tokio::test]
    async fn only_split_post_404_can_replay_creation() {
        use crate::client::tests::with_responses;
        let post = "POST /internal/cli/panes/a:p1/split";
        let missing = r#"{"error":"pane missing"}"#;
        let created = r#"{"paneKey":"a:p2"}"#;
        let launch = async |api: &ApiClient| {
            Wrap::split_or_create(
                api,
                "a",
                wrap(&["--name", "backend.1"]).create,
                Some(vec!["/bin/sh".into()]),
                vec![("a:p1".parse().unwrap(), SplitAxis::Horizontal)],
            )
            .await
        };
        let key = with_responses(
            &[
                (post, "404 Not Found", missing),
                ("POST /v1/panes", "200 OK", created),
            ],
            launch,
        )
        .await
        .unwrap();
        assert_eq!(key.to_string(), "a:p2");

        // Stale first candidate falls through to second ranked candidate without creating a new window.
        let second = with_responses(
            &[
                (post, "404 Not Found", missing),
                (
                    "POST /internal/cli/panes/a:p9/split",
                    "200 OK",
                    r#"{"paneKey":"a:p3","displayName":"backend.1"}"#,
                ),
            ],
            async |api: &ApiClient| {
                Wrap::split_or_create(
                    api,
                    "a",
                    wrap(&["--name", "backend.1"]).create,
                    Some(vec!["/bin/sh".into()]),
                    vec![
                        ("a:p1".parse().unwrap(), SplitAxis::Horizontal),
                        ("a:p9".parse().unwrap(), SplitAxis::Vertical),
                    ],
                )
                .await
            },
        )
        .await
        .unwrap();
        assert_eq!(second.to_string(), "a:p3");

        let err = with_responses(
            &[
                (post, "200 OK", created),
                ("PATCH /internal/cli/panes/a:p2", "404 Not Found", missing),
            ],
            launch,
        )
        .await
        .unwrap_err();
        assert!(err.is::<NotFound>());
        assert_eq!(err.downcast_ref::<NamePatchFailed>().unwrap().0, key);

        let err = with_responses(&[(post, "409 Conflict", "conflict")], launch)
            .await
            .unwrap_err();
        assert!(err.to_string().starts_with("409 "), "{err}");
    }

    #[test]
    fn tmux_names_keep_unicode_spaces_dots_and_split_index() {
        let single = names(
            &[],
            Some("工程 团队\t前端 api.v2\t7\t1\t1\n"),
            Some("/other"),
        );
        assert_eq!(single.session.as_deref(), Some("工程 团队"));
        assert_eq!(single.window.as_deref(), Some("前端 api.v2"));
        assert_eq!(single.name, single.window);
        let split = names(&[], Some("s\tbackend\t7\t1\t3\n"), None);
        assert_eq!(split.window.as_deref(), Some("backend"));
        assert_eq!(split.name.as_deref(), Some("backend.1"));
    }

    #[test]
    fn only_automatic_display_names_are_limited_to_128_scalars() {
        let long = "界".repeat(129);
        let c = names(&[], Some(&format!("dev\t{long}\t0\t0\t1")), None);
        assert_eq!(c.window.as_ref(), Some(&long));
        assert_eq!(c.name.unwrap(), "界".repeat(128));

        let base = "窗".repeat(127);
        let c = names(&[], Some(&format!("dev\t{base}\t0\t1\t2")), None);
        assert_eq!(c.window.unwrap(), base);
        assert_eq!(c.name.unwrap(), format!("{base}."));

        // Explicit --name must reach validation intact, even if too long.
        assert_eq!(names(&["--name", &long], None, None).name, Some(long));
        assert_eq!(names(&["--window", "  "], None, None).name, None);
    }

    #[test]
    fn directory_fallback_respects_target_and_cwd() {
        let infer = |args: &[&str], local| {
            let mut w = wrap(args);
            let cwd = w.naming_cwd(local);
            w.infer_names(None, cwd.as_deref());
            assert_eq!(w.create.name, w.create.window);
            w.create.window.unwrap()
        };
        assert_eq!(infer(&["--cwd", "/tmp/本地 项目"], true), "本地 项目");
        let here = env::current_dir().unwrap();
        assert_eq!(infer(&["--cwd", "."], true), basename(&here).unwrap());
        assert_eq!(
            infer(&["--cwd", ".."], true),
            basename(here.parent().unwrap()).unwrap()
        );

        assert_eq!(
            infer(&["--host", "b", "--cwd", "~/code/远端.api"], false),
            "远端.api"
        );
        assert_eq!(infer(&["--host", "b", "--cwd", ".", "cat"], false), "cat");
        assert_eq!(infer(&["--host", "b", "/bin/cat"], false), "cat");
        assert_eq!(infer(&["--host", "b"], false), "work");
    }

    #[test]
    fn generic_shells_use_directory_even_in_splits() {
        for shell in [
            "sh", "bash", "zsh", "fish", "dash", "ksh", "nu", "pwsh", "tmux",
        ] {
            for prefix in ["", "-"] {
                let probe = format!("dev\t{prefix}{shell}\t8\t0\t2\n");
                let c = names(&["/bin/cat"], Some(&probe), Some("/tmp/服务 api.v2/"));
                assert_eq!(c.window.as_deref(), Some("服务 api.v2"), "{probe:?}");
                assert_eq!(c.name.as_deref(), Some("服务 api.v2.0"));
            }
        }
    }

    #[test]
    fn fallback_to_directory_then_command_then_work() {
        for probe in [None, Some(""), Some("bad\tdata"), Some("\t\t0\t1\t1\n")] {
            let c = names(&["/bin/cat"], probe, Some("/tmp/project"));
            assert_eq!(c.session.as_deref(), Some("default"));
            assert_eq!(c.window.as_deref(), Some("project"));
            assert_eq!(c.name, c.window);
        }
        for cwd in [None, Some(""), Some("/")] {
            let c = names(&["/bin/cat", "--name", "ignored"], None, cwd);
            assert_eq!(c.window.as_deref(), Some("cat"));
            assert_eq!(c.name, c.window);
            let shell = names(&[], None, cwd);
            assert_eq!(shell.window.as_deref(), Some("work"));
            assert_eq!(shell.name, shell.window);
        }
    }

    #[test]
    fn explicit_names_win_and_no_name_suppresses_display_name() {
        let tmux = Some("s\tw\t3\t0\t2\n");
        let c = names(
            &[
                "--session",
                "团队",
                "--window",
                "api.v2",
                "--name",
                "代码 审查",
            ],
            tmux,
            None,
        );
        assert_eq!(c.session.as_deref(), Some("团队"));
        assert_eq!(c.window.as_deref(), Some("api.v2"));
        assert_eq!(c.name.as_deref(), Some("代码 审查"));
        let c = names(&["--window", "manual"], tmux, None);
        assert_eq!(c.name.as_deref(), Some("manual.0"));
        for args in [&["--no-name"][..], &["--name", "ignored", "--no-name"]] {
            let c = names(args, tmux, None);
            assert_eq!(c.window.as_deref(), Some("w"));
            assert_eq!(c.name, None);
        }
    }

    #[test]
    fn nesting_requires_force_and_detach_key_is_configurable() {
        let nested = Some(OsStr::new("p-123"));
        let default = wrap(&[]);
        assert!(default.check_nested(None).is_ok());
        assert!(default.check_nested(Some(OsStr::new(""))).is_ok());
        assert!(default.check_nested(nested).is_err());
        assert!(wrap(&["--force"]).check_nested(nested).is_ok());
        assert_eq!(default.detach_key, "ctrl-]");
        assert!(default.cmd.is_empty());
        for key in ["off", "none"] {
            let options = wrap(&["--detach-key", key, "sh", "-c", "echo ok"]);
            assert_eq!(options.cmd, ["sh", "-c", "echo ok"]);
            assert_eq!(attach::parse_detach_key(&options.detach_key).unwrap(), None);
        }
    }

    #[test]
    fn fallback_disallowed_for_remote_host_and_honors_cwd() {
        let local = wrap(&["--fallback", "--cwd", "/tmp", "echo", "hi"]);
        assert!(local.allows_local_fallback(false));
        assert!(!local.allows_local_fallback(true));
        let cmd = local.build_fallback_command();
        assert_eq!(cmd.get_current_dir(), Some(Path::new("/tmp")));
        assert_eq!(cmd.get_program(), OsStr::new("echo"));

        let remote_host = wrap(&["--fallback", "--host", "mini", "echo", "hi"]);
        assert!(!remote_host.allows_local_fallback(false));
        assert!(!remote_host.allows_local_fallback(true));

        let no_fallback = wrap(&["--cwd", "/tmp", "echo", "hi"]);
        assert!(!no_fallback.allows_local_fallback(false));

        // #46 / #64: fail-closed Phase 2 classification — only an explicit
        // `createOutcome: "not_created"` permits re-running the user's command.
        let not_created_400: anyhow::Error = HttpError {
            status: reqwest::StatusCode::BAD_REQUEST,
            body: r#"{"error":"invalid working directory","createOutcome":"not_created"}"#.into(),
        }
        .into();
        assert_eq!(
            classify_phase2_failure(&not_created_400),
            Phase2Action::FallbackUserCmd
        );
        let not_created_404 = anyhow::Error::msg(NotFound(
            r#"{"error":"not found","createOutcome":"not_created"}"#.into(),
        ));
        assert_eq!(
            classify_phase2_failure(&not_created_404),
            Phase2Action::FallbackUserCmd
        );
        for uncertain in [
            anyhow::Error::from(HttpError {
                status: reqwest::StatusCode::GATEWAY_TIMEOUT,
                body: r#"{"error":"Gateway Timeout","createOutcome":"uncertain"}"#.into(),
            }),
            anyhow::Error::from(HttpError {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: r#"{"error":"Internal Server Error","createOutcome":"uncertain"}"#.into(),
            }),
            anyhow::Error::from(HttpError {
                status: reqwest::StatusCode::BAD_REQUEST,
                body: r#"{"error":"deadline has elapsed"}"#.into(),
            }),
            anyhow::Error::from(HttpError {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: "boom".into(),
            }),
            anyhow::anyhow!("patch failed").context(NamePatchFailed("alpha:p-1".parse().unwrap())),
            anyhow::anyhow!("connection reset by peer"),
        ] {
            assert_eq!(
                classify_phase2_failure(&uncertain),
                Phase2Action::RecoveryShell,
                "expected RecoveryShell for {uncertain:?}"
            );
        }
        let recovery = local.build_recovery_shell_command();
        assert_eq!(recovery.get_current_dir(), Some(Path::new("/tmp")));
        assert_ne!(recovery.get_program(), OsStr::new("echo"));
        assert_eq!(recovery.get_args().count(), 0);
    }

    #[tokio::test]
    async fn split_or_create_preserves_parent_pane_key_on_auto_split() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let body = r#"{"paneKey":"alpha:p-new","displayName":"demo"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
            req
        });
        let api = ApiClient::new(crate::client::Endpoint::Remote {
            base_url: format!("http://{addr}"),
            token: Some("tok".into()),
            quic_addr: None,
        })
        .unwrap();
        let mut create = wrap(&["--parent", "alpha:p-boss", "--name", "demo"]).create;
        create.cwd = Some("/tmp".into());
        let key = Wrap::split_or_create(
            &api,
            "alpha",
            create,
            None,
            vec![("alpha:p-sib".parse().unwrap(), SplitAxis::Horizontal)],
        )
        .await
        .unwrap();
        assert_eq!(key.to_string(), "alpha:p-new");
        let raw_req = server.await.unwrap();
        assert!(
            raw_req.contains("\"parentPaneKey\":\"alpha:p-boss\""),
            "expected parentPaneKey in split request: {raw_req}"
        );
    }
}
