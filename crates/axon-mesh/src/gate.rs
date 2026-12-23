//! Physical observations for admission and both M2 write barriers.
use std::time::Duration;

use async_trait::async_trait;
use axon_dispatch::{
    SessionService, WorkspaceTreeService,
    dispatch::{WriteOutcome, effective_gate},
};
use axon_mux::{DispatchWriteOutcome, InterruptKind, Mux, ProcessInfo};
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    v1::SessionStatus,
    v2::{DispatchDeliveryMode, GateObservation, GateState, PaneLifecycleState},
};
use axon_providers::{
    DetectContext, DetectResult, detect_best_signature, is_bare_shell,
    usage::{ScreenActivity, detect_screen_activity},
};
use chrono::Utc;
use tokio::time::timeout;

use crate::Mesh;

/// Optional higher-fidelity observation source, also usable in integration tests.
/// Return a fresh observation of this exact launch on every call.
#[async_trait]
pub trait Observer: Send + Sync {
    async fn observe(&self, key: &PaneKey, instance: &InstanceId) -> GateObservation;
}

impl Mesh {
    pub(crate) async fn gate(&self, key: &PaneKey, instance: &InstanceId) -> GateObservation {
        let unknown = || GateObservation {
            instance_id: instance.clone(),
            run_id: None,
            state: GateState::Unknown,
            source: "unverified".into(),
            observed_at: Utc::now(),
        };
        if key.backend() != PaneBackend::Native || key.node_id() != self.store.owner() {
            return unknown();
        }
        let sample = async {
            let physical = self.mux.observe_gate(key.pane_id()).await.ok()?;
            if &physical.instance_id != instance {
                return None;
            }
            if let Some(observer) = &self.observer {
                return Some(observer.observe(key, instance).await);
            }
            let processes = self.mux.inspect_pane_processes(key.pane_id()).await.ok()?;
            let screen = self.mux.peek_capture(key.pane_id(), 20, false).await.ok()?;
            let (source, state, run_id) = classify(&processes, &screen);
            Some(GateObservation {
                state,
                run_id,
                source: source.into(),
                observed_at: Utc::now(),
                ..physical
            })
        };
        let Ok(Some(mut gate)) = timeout(Duration::from_secs(1), sample).await else {
            return unknown();
        };
        // A close may have committed while process inspection was in progress.
        let id = instance.clone();
        let pane_key = key.clone();
        if gate.instance_id != *instance {
            return unknown();
        }
        let observed = self.observer.is_some();
        let Ok(mut gate) = self
            .db(move |m| {
                let pane = WorkspaceTreeService::new(m.store.clone()).instance(&id)?;
                anyhow::ensure!(
                    pane.pane_key == pane_key && pane.lifecycle_state == PaneLifecycleState::Live,
                    "stale instance"
                );
                // Hooks can veto an apparently safe screen, never authorize one.
                if !observed
                    && let Some(run) = &mut gate.run_id
                    && let Some(record) =
                        SessionService::new(m.store.clone()).by_instance(id.as_str())?
                    && record.active
                {
                    // A different agent can take the foreground on the same
                    // launch before the next provider scan retires old work.
                    anyhow::ensure!(
                        run.starts_with(&format!("{:?}-", record.session.provider)),
                        "foreground provider changed"
                    );
                    run.push(':');
                    run.push_str(&record.run_id);
                    gate.state = match (gate.state, record.session.status) {
                        (_, SessionStatus::Waiting) => GateState::Waiting,
                        (GateState::Idle, SessionStatus::Running) => GateState::Running,
                        (state, _) => state,
                    };
                }
                Ok(gate)
            })
            .await
        else {
            return unknown();
        };
        gate.state = effective_gate(&gate, Utc::now().timestamp());
        gate
    }

    pub(crate) async fn inject(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        pointer: &str,
        mode: DispatchDeliveryMode,
    ) -> WriteOutcome {
        use DispatchDeliveryMode::{CutIn, Interrupt};
        let instance = &initial.instance_id;
        let mut observe = || async {
            let mut gate = self.gate(key, instance).await;
            if gate.run_id != initial.run_id
                || (gate.state == GateState::Running && !matches!(mode, CutIn | Interrupt))
            {
                gate.state = GateState::Unknown;
            }
            gate
        };
        let mut interrupted = false;
        if mode == Interrupt && initial.state == GateState::Running {
            // send_interrupt addresses a pane by name only. Fence replacement
            // and recheck the launch under the same lock as spawn/reconnect.
            let _guard = self.lifecycle.lock().await;
            match observe().await.state {
                GateState::Running => {
                    if self
                        .mux
                        .send_interrupt(key.pane_id(), InterruptKind::Esc)
                        .await
                        .is_err()
                    {
                        return WriteOutcome::UnknownPartialWrite;
                    }
                    interrupted = true;
                }
                GateState::Unknown | GateState::Waiting => return WriteOutcome::ZeroWritten,
                _ => {}
            }
        }
        match self
            .mux
            .inject_dispatch(
                key.pane_id(),
                instance,
                pointer,
                Duration::from_millis(50),
                &mut observe,
            )
            .await
        {
            Ok(DispatchWriteOutcome::Delivered) => WriteOutcome::Delivered,
            // Zero paste bytes after Esc still changed the terminal. Never
            // repeat an interrupt on an automatic retry.
            Ok(DispatchWriteOutcome::ZeroWritten { .. }) if !interrupted => {
                WriteOutcome::ZeroWritten
            }
            _ => WriteOutcome::UnknownPartialWrite,
        }
    }
}

pub(crate) enum Foreground {
    Shell,
    Agent(DetectResult),
    Busy(DetectResult),
    Unknown,
}

/// Recognition and write admission share the same foreground fence. Scoring
/// alone could select the parent agent while a tool owns its terminal.
pub(crate) fn foreground(rows: &[ProcessInfo]) -> Foreground {
    use Foreground::*;
    let Some(root) = rows.first() else {
        return Unknown;
    };
    let tty = root.tty.trim_start_matches("/dev/");
    if matches!(tty, "" | "?" | "??" | "-") {
        return Unknown;
    }
    let mut jobs = rows.iter().filter(|p| {
        p.tty.trim_start_matches("/dev/") == tty && p.stat.contains('+') && !p.stat.starts_with('Z')
    });
    let Some(mut process) = jobs.next() else {
        return Unknown;
    };
    if process.stat.starts_with(['T', 't']) {
        return Unknown;
    }
    if is_bare_shell(&process.comm, rows, tty) {
        // An agent may hand its tty to a child shell. Only trust the
        // launcher's own shell as evidence that the agent exited.
        return if process.pid == root.pid && jobs.next().is_none() {
            Shell
        } else {
            Unknown
        };
    }
    // A shell launcher can share its foreground group with one direct child.
    // Exclude the launcher itself from matching "sh -c ...claude...".
    if is_bare_shell(&process.comm, &[], tty) {
        let Some(child) = jobs.next() else {
            return Unknown;
        };
        if child.ppid != process.pid || child.pgid != process.pgid {
            return Unknown;
        }
        process = child;
    }
    if process.stat.starts_with(['T', 't']) {
        return Unknown;
    }
    // Only a rooted foreground command, possibly launched by a shell,
    // may establish an input destination. Even a correctly named agent
    // can be a nested child launched as a tool.
    if process.pid != root.pid && !(process.ppid == root.pid && is_bare_shell(&root.comm, &[], tty))
    {
        return Unknown;
    }
    let ctx = DetectContext {
        pane_pid: root.pid,
        pane_tty: root.tty.clone(),
        fg_command: process.comm.clone(),
        process_tree: rows
            .iter()
            .filter(|row| row.pid == process.pid || !is_bare_shell(&row.comm, &[], tty))
            .cloned()
            .collect(),
        ..Default::default()
    };
    let Some(agent) = detect_best_signature(&ctx) else {
        return Unknown;
    };
    if agent.pid != process.pid {
        return Unknown;
    }
    let sig = axon_providers::signature(agent.provider_id);
    if !sig.comm.is_match(&process.comm) {
        // Keep interpreter options through the script or package name.
        // Its own arguments may mention an unrelated provider.
        let mut args = process.args.split_whitespace();
        let mut prefix = args.next().unwrap_or_default().to_owned();
        for arg in args {
            prefix.push(' ');
            prefix.push_str(arg);
            if !arg.starts_with('-') {
                break;
            }
        }
        if !sig.args.is_match(&prefix) {
            return Unknown;
        }
    }
    if jobs.next().is_some() {
        Busy(agent)
    } else {
        Agent(agent)
    }
}

fn classify(rows: &[ProcessInfo], screen: &str) -> (&'static str, GateState, Option<String>) {
    match foreground(rows) {
        Foreground::Unknown | Foreground::Busy(_) => ("process", GateState::Unknown, None),
        Foreground::Shell => ("shell", GateState::Unknown, None),
        Foreground::Agent(agent) => (
            "process",
            activity(screen, &agent.label),
            Some(format!("{:?}-{}", agent.provider_id, agent.pid)),
        ),
    }
}

pub(crate) fn activity(screen: &str, provider: &str) -> GateState {
    use GateState::*;
    let activity = detect_screen_activity(screen, provider);
    // Preserve M4's conservative approval and interrupt hints too.
    let text = screen.to_ascii_lowercase();
    if activity == ScreenActivity::Waiting
        || [
            "waiting for approval",
            "awaiting approval",
            "would you like to run",
            "do you want to proceed",
            "allow this action",
            "[y/n]",
            "(y/n)",
        ]
        .iter()
        .any(|s| text.contains(s))
    {
        return Waiting;
    }
    let running = [
        "esc to interrupt",
        "esc to cancel",
        "esc to stop",
        "ctrl+c to interrupt",
    ]
    .iter()
    .any(|s| text.contains(s));
    if running || activity == ScreenActivity::Working {
        Running
    } else {
        Idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use GateState::*;
    fn process(comm: &str) -> ProcessInfo {
        ProcessInfo {
            pid: 7,
            ppid: 1,
            pgid: 7,
            stat: "S+".into(),
            tty: "pts/1".into(),
            comm: comm.into(),
            args: comm.into(),
        }
    }
    #[test]
    fn shell_and_unverified_jobs_never_grant_admission() {
        assert_eq!(classify(&[], "").1, Unknown);
        assert_eq!(classify(&[process("bash")], "").0, "shell");
        for stat in ["T+", "S", "Z+"] {
            let mut stopped = process("codex");
            stopped.stat = stat.into();
            assert_eq!(classify(&[stopped], "").1, Unknown);
        }
        assert_eq!(
            classify(&[process("bash")], "Waiting for approval").0,
            "shell"
        );
        assert_eq!(classify(&[process("cat")], "").1, Unknown);
        for cmd in ["vim", "bash", "cargo"] {
            let mut child = process(cmd);
            child.ppid = 7;
            child.pid = 8;
            assert_eq!(classify(&[process("codex"), child], "").1, Unknown);
        }
        let mut cat = process("cat");
        cat.args = "cat transcript".into();
        assert_eq!(classify(&[cat], "").1, Unknown);
    }
    #[test]
    fn only_direct_foreground_child_and_approval_takes_precedence() {
        let mut jobs = [process("sh"), process("codex")];
        jobs[1].pid = 8;
        assert_eq!(classify(&jobs, "").1, Unknown);
        jobs[1].ppid = 7;
        assert_eq!(classify(&jobs, "").1, Idle);
        assert_eq!(classify(&jobs, "Esc to interrupt").1, Running);
        assert_eq!(
            classify(&jobs, "Esc to interrupt\nAllow this action?").1,
            Waiting
        );
        jobs[1].tty = "pts/2".into();
        assert_eq!(classify(&jobs, "").1, Unknown);
    }

    #[test]
    fn wrapper_signature_includes_options_and_stops_at_the_script() {
        use axon_providers::ProviderId;
        for (args, provider) in [
            (
                "node --max-old-space-size=4096 /usr/bin/pi.js",
                ProviderId::Pi,
            ),
            ("node --no-warnings /usr/bin/codex.js", ProviderId::Codex),
            (
                "node --no-warnings --trace-warnings /usr/bin/pi.js",
                ProviderId::Pi,
            ),
        ] {
            let mut wrapper = process("node");
            wrapper.args = args.into();
            assert!(
                matches!(foreground(&[wrapper]), Foreground::Agent(agent) if agent.provider_id == provider),
                "{args}"
            );
        }
        for (comm, args) in [
            ("python3", "python3 helper.py claude"),
            ("python3", "python3 -u -B helper.py claude"),
            ("node", "node --no-warnings helper.js /usr/bin/codex.js"),
        ] {
            let mut wrapper = process(comm);
            wrapper.args = args.into();
            assert_eq!(classify(&[wrapper], "").1, Unknown, "{args}");
        }
    }

    #[test]
    fn provider_signatures_and_overlay_keep_the_foreground_fence() {
        for name in ["antigravity", "claude", "codex-linux", "pi", "opencode"] {
            let job = process(name);
            assert_eq!(classify(&[job], "✻ Thinking…").1, Running);
        }
        let mut wrapper = process("node");
        wrapper.args = "node /usr/bin/codex.js".into();
        assert_eq!(
            classify(&[wrapper.clone()], "✻ Thinking…\nEnter to confirm").1,
            Waiting
        );
        wrapper.stat = "S".into();
        let mut child = process("sh");
        child.pid = 8;
        child.ppid = wrapper.pid;
        assert_eq!(classify(&[wrapper.clone(), child.clone()], "").0, "process");
        child.comm = "claude".into();
        assert_eq!(classify(&[wrapper, child], "").1, Unknown);
        let mut batch = process("pi");
        batch.args = "pi --print something".into();
        assert_eq!(classify(&[batch], "").1, Unknown);
    }
}
