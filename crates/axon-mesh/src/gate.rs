//! Physical observations for admission and both M2 write barriers.
use std::time::Duration;

use async_trait::async_trait;
use axon_dispatch::{
    WorkspaceTreeService,
    dispatch::{WriteOutcome, effective_gate},
};
use axon_mux::{DispatchWriteOutcome, InterruptKind, Mux, ProcessInfo};
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    v2::{DispatchDeliveryMode, GateObservation, GateState, PaneLifecycleState},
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
        if gate.instance_id != *instance
            || !self
                .db(move |m| {
                    let pane = WorkspaceTreeService::new(m.store.clone()).instance(&id)?;
                    Ok(pane.pane_key == pane_key
                        && pane.lifecycle_state == PaneLifecycleState::Live)
                })
                .await
                .unwrap_or(false)
        {
            return unknown();
        }
        gate.state = effective_gate(&gate, Utc::now().timestamp());
        gate
    }

    pub(super) async fn inject(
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

// Basic Phase 1 recognition. Unrelated commands, stopped jobs, detached
// processes and a bare shell cannot establish a trusted input destination.
fn classify(rows: &[ProcessInfo], screen: &str) -> (&'static str, GateState, Option<String>) {
    use GateState::*;
    let unknown = ("process", Unknown, None);
    let Some(root) = rows.first() else {
        return unknown;
    };
    if matches!(root.tty.as_str(), "" | "?" | "??" | "-") {
        return unknown;
    }
    let mut foreground = rows
        .iter()
        .filter(|p| p.tty == root.tty && p.stat.contains('+') && !p.stat.starts_with('Z'));
    let Some(mut process) = foreground.next() else {
        return unknown;
    };
    // With /bin/sh -c the launcher can share the child's foreground
    // process group. Only follow its direct child, never an arbitrary job.
    let shell = |name: &str| matches!(name, "sh" | "bash" | "dash" | "zsh" | "fish" | "ksh");
    if process.stat.starts_with('T') {
        return unknown;
    }
    if shell(&process.comm) {
        let Some(child) = foreground.next() else {
            return ("shell", Unknown, None);
        };
        if child.ppid != process.pid || child.pgid != process.pgid {
            return unknown;
        }
        process = child;
    }
    let name = process.comm.as_str();
    if !matches!(name, "agy" | "claude" | "codex" | "pi" | "opencode")
        || process.stat.starts_with('T')
        || foreground.next().is_some()
    {
        return unknown;
    }
    let text = screen.to_ascii_lowercase();
    if [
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
        return ("screen", Waiting, None);
    }
    let running = [
        "esc to interrupt",
        "esc to cancel",
        "esc to stop",
        "ctrl+c to interrupt",
    ]
    .iter()
    .any(|s| text.contains(s));
    (
        "process",
        if running { Running } else { Idle },
        Some(format!("{name}-{}", process.pid)),
    )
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
}
