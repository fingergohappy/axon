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
    usage::{
        InputBoxState, ScreenActivity, WorkingSignal, detect_screen_activity,
        detect_screen_activity_detail, has_input_prompt, inspect_input_box,
    },
};
use chrono::Utc;
use tokio::time::{Instant, sleep, timeout};

use crate::Mesh;

const PASTE_SUBMIT_DELAY: Duration = Duration::from_millis(50);
const ADMISSION_BUSY_GRACE: Duration = Duration::from_millis(150);
const SUBMIT_BUSY_GRACE: Duration = Duration::from_millis(250);
const BUSY_RETRY_POLL: Duration = Duration::from_millis(25);

fn needs_tty_fd_fill(rows: &[ProcessInfo]) -> bool {
    let Some(root) = rows.first() else {
        return false;
    };
    let tty = root.tty.trim_start_matches("/dev/");
    if matches!(tty, "" | "?" | "??" | "-") {
        return false;
    }
    let mut fg_count = 0usize;
    let mut missing_non_root = false;
    for p in rows {
        if p.tty.trim_start_matches("/dev/") == tty
            && p.stat.contains('+')
            && !p.stat.starts_with('Z')
        {
            fg_count += 1;
            if p.pid != root.pid && p.holds_tty.is_none() {
                missing_non_root = true;
            }
        }
    }
    fg_count > 1 && missing_non_root
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TransientBusy {
    run_id: String,
    screen_state: GateState,
}

fn same_run(initial: Option<&str>, current: Option<&str>, allow_initial_session: bool) -> bool {
    match (initial, current) {
        (Some(init), Some(curr)) if init == curr => true,
        (Some(init), Some(curr)) if allow_initial_session && !init.contains(':') => curr
            .strip_prefix(init)
            .is_some_and(|rest| rest.starts_with(':')),
        (None, None) => true,
        _ => false,
    }
}

async fn settle_busy<F, Fut>(
    grace: Duration,
    poll: Duration,
    mut sample: F,
    mut retryable: impl FnMut(&GateObservation, Option<&TransientBusy>) -> bool,
) -> GateObservation
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = (GateObservation, Option<TransientBusy>)>,
{
    let deadline = Instant::now() + grace;
    loop {
        let (gate, busy) = sample().await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !retryable(&gate, busy.as_ref()) || remaining.is_zero() {
            return gate;
        }
        sleep(poll.min(remaining)).await;
    }
}

/// Optional higher-fidelity observation source, also usable in integration tests.
/// Return a fresh observation of this exact launch on every call.
#[async_trait]
pub trait Observer: Send + Sync {
    async fn observe(&self, key: &PaneKey, instance: &InstanceId) -> GateObservation;
}

pub(crate) fn format_paste_for_shim(
    text: &str,
    allow_multiline: bool,
    shim_supports_multiline: bool,
) -> String {
    if allow_multiline && shim_supports_multiline {
        text.replace("\r\n", "\n")
            .replace(['\r', '\u{2028}', '\u{2029}'], "\n")
    } else {
        text.replace(['\n', '\r', '\t', '\u{2028}', '\u{2029}'], " ")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DraftPolicy {
    /// On dispatch admission, treat a user draft as busy (`Running`) so
    /// Safe/Auto/Queue dispatches queue cleanly instead of failing.
    DeferToRunning,
    /// Before pasting (`deliver_pane` and `Barrier::Paste`), block delivery so
    /// nothing is appended to the user's draft (even in CutIn/Interrupt mode).
    BlockPaste,
    /// After pasting (`Barrier::Submit`), our own pasted text is in the box.
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DeferBlockKind {
    Draft,
    PromptNotFound,
    RunningQuiet,
}

pub(crate) struct GateSample {
    pub(crate) gate: GateObservation,
    pub(crate) block_kind: Option<DeferBlockKind>,
    pub(crate) last_output_changed: Option<std::time::Instant>,
}

impl Mesh {
    pub(crate) async fn gate(&self, key: &PaneKey, instance: &InstanceId) -> GateObservation {
        self.gate_with_meta(key, instance).await.gate
    }

    pub(crate) async fn gate_with_meta(&self, key: &PaneKey, instance: &InstanceId) -> GateSample {
        let (gate, busy, meta, last_output_changed) = self
            .sample_gate(key, instance, DraftPolicy::BlockPaste)
            .await;
        let block_kind = if gate.state == GateState::Unknown && gate.run_id.is_some() {
            if meta.has_draft {
                Some(DeferBlockKind::Draft)
            } else if meta.activity != ScreenActivity::Waiting
                && meta.input_box == InputBoxState::PromptNotFound
            {
                Some(DeferBlockKind::PromptNotFound)
            } else {
                None
            }
        } else if gate.state == GateState::Running
            || (gate.state == GateState::Unknown && busy.is_some())
        {
            Some(DeferBlockKind::RunningQuiet)
        } else {
            None
        };
        GateSample {
            gate,
            block_kind,
            last_output_changed,
        }
    }

    pub(crate) async fn gate_settled(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
    ) -> GateObservation {
        settle_busy(
            ADMISSION_BUSY_GRACE,
            BUSY_RETRY_POLL,
            || async {
                let (gate, busy, _, _) = self
                    .sample_gate(key, instance, DraftPolicy::DeferToRunning)
                    .await;
                (gate, busy)
            },
            |gate, busy| {
                self.observer.is_none()
                    && gate.state == GateState::Unknown
                    && busy.is_some_and(|b| b.screen_state != GateState::Waiting)
            },
        )
        .await
    }

    async fn sample_gate(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        draft_policy: DraftPolicy,
    ) -> (
        GateObservation,
        Option<TransientBusy>,
        ScreenMeta,
        Option<std::time::Instant>,
    ) {
        let unknown = || GateObservation {
            instance_id: instance.clone(),
            run_id: None,
            state: GateState::Unknown,
            source: "unverified".into(),
            observed_at: Utc::now(),
        };
        if key.backend() != PaneBackend::Native || key.node_id() != self.store.owner() {
            return (unknown(), None, ScreenMeta::default(), None);
        }
        let sample = async {
            let physical = self.mux.observe_gate(key.pane_id()).await.ok()?;
            if &physical.instance_id != instance {
                return None;
            }
            if let Some(observer) = &self.observer {
                return Some((
                    observer.observe(key, instance).await,
                    None,
                    ScreenMeta::default(),
                    Duration::ZERO,
                    None,
                ));
            }
            let mut processes = self.mux.inspect_pane_processes(key.pane_id()).await.ok()?;
            if needs_tty_fd_fill(&processes) {
                processes = tokio::task::spawn_blocking(move || {
                    axon_mux::proc::fill_foreground_tty_fds(&mut processes);
                    processes
                })
                .await
                .ok()?;
            }
            let (screen, output_offset) = self
                .mux
                .capture_with_offset(key.pane_id(), 60, true)
                .await
                .ok()?;
            let (output_quiet, last_output_changed) =
                self.record_pane_output(instance, output_offset);
            let provider_label = match foreground(&processes) {
                Foreground::Agent(agent) | Foreground::Busy(agent) => agent.label,
                _ => String::new(),
            };
            let (source, state, run_id, busy) =
                classify_detailed(&processes, &screen, draft_policy);
            let screen_meta = ScreenMeta::from_screen(&screen, &provider_label);
            Some((
                GateObservation {
                    state,
                    run_id,
                    source: source.into(),
                    observed_at: Utc::now(),
                    ..physical
                },
                busy,
                screen_meta,
                output_quiet,
                Some(last_output_changed),
            ))
        };
        let (mut gate, mut busy, screen_meta, output_quiet, last_output_changed) =
            match timeout(Duration::from_secs(3), sample).await {
                Ok(Some(tuple)) => tuple,
                Ok(None) => {
                    tracing::warn!(
                        pane = %key,
                        instance = %instance,
                        "gate observation sample unavailable; returning unknown"
                    );
                    return (unknown(), None, ScreenMeta::default(), None);
                }
                Err(_) => {
                    tracing::warn!(
                        pane = %key,
                        instance = %instance,
                        "gate observation timed out after 3s; returning unknown"
                    );
                    return (unknown(), None, ScreenMeta::default(), None);
                }
            };
        // A close may have committed while process inspection was in progress.
        let id = instance.clone();
        let pane_key = key.clone();
        if gate.instance_id != *instance {
            return (unknown(), None, ScreenMeta::default(), None);
        }
        let observed = self.observer.is_some();
        let stale_spinner_threshold = Duration::from_secs(
            self.stale_spinner_quiet_secs
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        let candidate_stale_spinner = !observed
            && screen_meta.activity == ScreenActivity::Working
            && screen_meta.working_signal == Some(WorkingSignal::SpinnerOnly)
            && screen_meta.input_box == InputBoxState::Empty
            && output_quiet >= stale_spinner_threshold;
        let (mut gate, busy) = match self
            .db(move |m| {
                let pane = WorkspaceTreeService::new(m.store.clone()).instance(&id)?;
                anyhow::ensure!(
                    pane.pane_key == pane_key && pane.lifecycle_state == PaneLifecycleState::Live,
                    "stale instance"
                );
                // Hooks can veto an apparently safe screen, never authorize one.
                if !observed {
                    let record = SessionService::new(m.store.clone())
                        .by_instance(id.as_str())?
                        .filter(|r| r.active);
                    let auth_running = record
                        .as_ref()
                        .is_some_and(|r| m.is_authoritatively_running(&id, &r.run_id));
                    let stale_spinner = candidate_stale_spinner
                        && !auth_running
                        && busy.is_none()
                        && gate.run_id.is_some();
                    if stale_spinner && gate.state == GateState::Running {
                        gate.state = GateState::Idle;
                    }
                    if let Some(record) = record {
                        let db_age = Utc::now().timestamp() - record.session.updated_at.timestamp();
                        let db_waiting_active = record.session.status == SessionStatus::Waiting
                            && !screen_meta.dismisses_stale_waiting(db_age);
                        let db_running_veto = record.session.status == SessionStatus::Running
                            && (!stale_spinner || auth_running || db_age < 3);
                        if let Some(run) = &mut gate.run_id {
                            // A different agent can take the foreground on the same
                            // launch before the next provider scan retires old work.
                            anyhow::ensure!(
                                run.starts_with(&format!("{:?}-", record.session.provider)),
                                "foreground provider changed"
                            );
                            run.push(':');
                            run.push_str(&record.run_id);
                            gate.state = match (gate.state, record.session.status) {
                                (_, SessionStatus::Waiting) if db_waiting_active => {
                                    GateState::Waiting
                                }
                                (GateState::Idle, SessionStatus::Running) if db_running_veto => {
                                    GateState::Running
                                }
                                (state, _) => state,
                            };
                        } else if let Some(b) = &mut busy {
                            if !b
                                .run_id
                                .starts_with(&format!("{:?}-", record.session.provider))
                            {
                                busy = None;
                            } else {
                                b.run_id.push(':');
                                b.run_id.push_str(&record.run_id);
                                b.screen_state = match (b.screen_state, record.session.status) {
                                    (_, SessionStatus::Waiting) if db_waiting_active => {
                                        GateState::Waiting
                                    }
                                    (GateState::Idle, SessionStatus::Running) => GateState::Running,
                                    (state, _) => state,
                                };
                            }
                        }
                    }
                }
                Ok((gate, busy))
            })
            .await
        {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(
                    pane = %key,
                    instance = %instance,
                    %error,
                    "gate db verification failed; returning unknown"
                );
                return (unknown(), None, ScreenMeta::default(), None);
            }
        };
        gate.state = effective_gate(&gate, Utc::now().timestamp());
        (gate, busy, screen_meta, last_output_changed)
    }

    async fn observe_for_inject(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        mode: DispatchDeliveryMode,
        draft_policy: DraftPolicy,
    ) -> (GateObservation, Option<TransientBusy>) {
        use DispatchDeliveryMode::{CutIn, Interrupt};
        let (mut gate, busy, screen_meta, _) = self
            .sample_gate(key, &initial.instance_id, draft_policy)
            .await;
        let matches_run = same_run(
            initial.run_id.as_deref(),
            gate.run_id.as_deref(),
            self.observer.is_none(),
        );
        if !matches_run
            || (gate.state == GateState::Running && !matches!(mode, CutIn | Interrupt))
            || (mode == CutIn
                && self.observer.is_none()
                && !cut_in_allowed(gate.state, screen_meta))
        {
            gate.state = GateState::Unknown;
        } else if gate.run_id != initial.run_id {
            gate.run_id = initial.run_id.clone();
        }
        (gate, busy)
    }

    pub(crate) async fn inject(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        pointer: &str,
        mode: DispatchDeliveryMode,
    ) -> WriteOutcome {
        self.inject_with_multiline(key, initial, pointer, mode, false)
            .await
    }

    pub(crate) async fn inject_prompt(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        prompt: &str,
        mode: DispatchDeliveryMode,
    ) -> WriteOutcome {
        self.inject_with_multiline(key, initial, prompt, mode, true)
            .await
    }

    async fn inject_with_multiline(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        pointer: &str,
        mode: DispatchDeliveryMode,
        allow_multiline: bool,
    ) -> WriteOutcome {
        let prepared = format_paste_for_shim(
            pointer,
            allow_multiline,
            self.mux.supports_multiline_paste(key.pane_id()),
        );
        let pointer = prepared.as_str();
        use DispatchDeliveryMode::{CutIn, Interrupt};
        let instance = &initial.instance_id;
        let mut interrupted = false;
        if mode == Interrupt && initial.state == GateState::Running {
            // send_interrupt addresses a pane by name only. Fence replacement
            // and recheck the launch under the same lock as spawn/reconnect.
            let _guard = self.lifecycle.lock().await;
            match self
                .observe_for_inject(key, initial, mode, DraftPolicy::BlockPaste)
                .await
                .0
                .state
            {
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
        let mut barrier_index = 0usize;
        let mut observe = || {
            let (grace, draft_policy) = if barrier_index == 0 {
                (ADMISSION_BUSY_GRACE, DraftPolicy::BlockPaste)
            } else {
                (SUBMIT_BUSY_GRACE, DraftPolicy::Ignore)
            };
            barrier_index += 1;
            async move {
                settle_busy(
                    grace,
                    BUSY_RETRY_POLL,
                    || self.observe_for_inject(key, initial, mode, draft_policy),
                    |gate, busy| {
                        self.observer.is_none()
                            && gate.state == GateState::Unknown
                            && busy.is_some_and(|b| {
                                same_run(initial.run_id.as_deref(), Some(b.run_id.as_str()), true)
                                    && b.screen_state != GateState::Waiting
                                    && (b.screen_state != GateState::Running
                                        || matches!(mode, CutIn | Interrupt))
                            })
                    },
                )
                .await
            }
        };
        match self
            .mux
            .inject_dispatch(
                key.pane_id(),
                instance,
                pointer,
                PASTE_SUBMIT_DELAY,
                &mut observe,
            )
            .await
        {
            Ok(DispatchWriteOutcome::Delivered) => WriteOutcome::Delivered,
            // Zero paste bytes after Esc still changed the terminal. Never
            // repeat an interrupt on an automatic retry.
            Ok(DispatchWriteOutcome::ZeroWritten { reason, gate }) if !interrupted => {
                tracing::debug!(
                    pane = %key,
                    instance = %instance,
                    %reason,
                    gate_state = ?gate.state,
                    gate_source = %gate.source,
                    gate_run_id = ?gate.run_id,
                    initial_run_id = ?initial.run_id,
                    "dispatch write deferred with zero bytes written"
                );
                WriteOutcome::ZeroWritten
            }
            Ok(DispatchWriteOutcome::ZeroWritten { reason, gate }) => {
                tracing::warn!(
                    pane = %key,
                    instance = %instance,
                    %reason,
                    gate_state = ?gate.state,
                    gate_source = %gate.source,
                    gate_run_id = ?gate.run_id,
                    initial_run_id = ?initial.run_id,
                    "dispatch write zero-written after interrupt; marking unknown"
                );
                WriteOutcome::UnknownPartialWrite
            }
            Ok(DispatchWriteOutcome::UnknownPartialWrite { reason, gate }) => {
                tracing::warn!(
                    pane = %key,
                    instance = %instance,
                    %reason,
                    gate_state = ?gate.state,
                    gate_source = %gate.source,
                    gate_run_id = ?gate.run_id,
                    initial_run_id = ?initial.run_id,
                    "dispatch write outcome unknown after paste"
                );
                WriteOutcome::UnknownPartialWrite
            }
            Err(error) => {
                tracing::warn!(
                    pane = %key,
                    instance = %instance,
                    %error,
                    initial_run_id = ?initial.run_id,
                    "dispatch write transport error"
                );
                WriteOutcome::UnknownPartialWrite
            }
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
        p.tty.trim_start_matches("/dev/") == tty
            && p.stat.contains('+')
            && !p.stat.starts_with('Z')
            && p.holds_tty != Some(false)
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
        let prefix = if !process.argv.is_empty() {
            let mut prefix = process.argv[0].clone();
            for arg in &process.argv[1..] {
                prefix.push(' ');
                prefix.push_str(arg);
                if !arg.starts_with('-') {
                    break;
                }
            }
            prefix
        } else {
            let mut args = process.args.split_whitespace();
            let mut prefix = args.next().unwrap_or_default().to_owned();
            for arg in args {
                prefix.push(' ');
                prefix.push_str(arg);
                if !arg.starts_with('-') {
                    break;
                }
            }
            prefix
        };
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

#[derive(Debug, Clone, Copy)]
struct ScreenMeta {
    activity: ScreenActivity,
    working_signal: Option<WorkingSignal>,
    input_box: InputBoxState,
    has_prompt: bool,
    has_draft: bool,
    non_empty: bool,
}

impl Default for ScreenMeta {
    fn default() -> Self {
        Self {
            activity: ScreenActivity::default(),
            working_signal: None,
            input_box: InputBoxState::Empty,
            has_prompt: false,
            has_draft: false,
            non_empty: false,
        }
    }
}

impl ScreenMeta {
    fn from_screen(screen: &str, provider: &str) -> Self {
        let (raw, working_signal) = detect_screen_activity_detail(screen, provider);
        let box_state = inspect_input_box(screen, provider);
        Self {
            activity: raw,
            working_signal,
            input_box: box_state,
            has_prompt: has_input_prompt(screen, provider),
            has_draft: raw != ScreenActivity::Waiting && box_state == InputBoxState::Draft,
            non_empty: !axon_providers::usage::strip_ansi(screen).trim().is_empty(),
        }
    }

    fn dismisses_stale_waiting(&self, db_age_secs: i64) -> bool {
        if self.activity == ScreenActivity::Waiting {
            return false;
        }
        self.activity == ScreenActivity::Interrupted
            || self.has_draft
            || (self.activity == ScreenActivity::Idle && self.has_prompt && db_age_secs >= 2)
    }
}

fn cut_in_allowed(state: GateState, meta: ScreenMeta) -> bool {
    !(meta.has_draft || (state == GateState::Running && meta.non_empty && !meta.has_prompt))
}

fn classify_detailed(
    rows: &[ProcessInfo],
    screen: &str,
    draft_policy: DraftPolicy,
) -> (
    &'static str,
    GateState,
    Option<String>,
    Option<TransientBusy>,
) {
    match foreground(rows) {
        Foreground::Unknown => ("process", GateState::Unknown, None, None),
        Foreground::Shell => ("shell", GateState::Unknown, None, None),
        Foreground::Busy(agent) => (
            "process",
            GateState::Unknown,
            None,
            Some(TransientBusy {
                run_id: format!("{:?}-{}", agent.provider_id, agent.pid),
                screen_state: activity(screen, &agent.label),
            }),
        ),
        Foreground::Agent(agent) => {
            let mut state = activity(screen, &agent.label);
            if state == GateState::Idle
                && screen.trim().is_empty()
                && rows.first().and_then(|r| r.tty_raw) == Some(false)
            {
                state = GateState::Running;
            } else {
                let box_state = inspect_input_box(screen, &agent.label);
                if state == GateState::Idle
                    && matches!(
                        box_state,
                        InputBoxState::Draft | InputBoxState::PromptNotFound
                    )
                {
                    state = match draft_policy {
                        DraftPolicy::DeferToRunning => GateState::Running,
                        DraftPolicy::BlockPaste => GateState::Unknown,
                        DraftPolicy::Ignore => GateState::Idle,
                    };
                } else if state == GateState::Running
                    && box_state == InputBoxState::Draft
                    && draft_policy == DraftPolicy::BlockPaste
                {
                    state = GateState::Unknown;
                }
            }
            (
                "process",
                state,
                Some(format!("{:?}-{}", agent.provider_id, agent.pid)),
                None,
            )
        }
    }
}

#[cfg(test)]
fn classify(rows: &[ProcessInfo], screen: &str) -> (&'static str, GateState, Option<String>) {
    let (source, state, run_id, _) = classify_detailed(rows, screen, DraftPolicy::BlockPaste);
    (source, state, run_id)
}

pub(crate) fn activity(screen: &str, provider: &str) -> GateState {
    match detect_screen_activity(screen, provider) {
        ScreenActivity::Waiting => GateState::Waiting,
        ScreenActivity::Working => GateState::Running,
        ScreenActivity::Idle | ScreenActivity::Interrupted => GateState::Idle,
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
            argv: Vec::new(),
            holds_tty: None,
            tty_raw: None,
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

    fn observation(state: GateState, source: &str, run_id: Option<&str>) -> GateObservation {
        GateObservation {
            instance_id: InstanceId::new("inst-1").unwrap(),
            run_id: run_id.map(str::to_owned),
            state,
            source: source.into(),
            observed_at: Utc::now(),
        }
    }

    #[test]
    fn classify_detailed_reports_transient_busy_without_granting_gate() {
        let mut child = process("jq");
        child.pid = 8;
        child.ppid = 7;

        let (source, state, run_id, busy) = classify_detailed(
            &[process("agy"), child.clone()],
            "",
            DraftPolicy::BlockPaste,
        );
        assert_eq!(source, "process");
        assert_eq!(state, Unknown);
        assert_eq!(run_id, None);
        assert_eq!(
            busy,
            Some(TransientBusy {
                run_id: "Agy-7".into(),
                screen_state: Idle,
            })
        );

        let (_, state, _, busy) = classify_detailed(
            &[process("agy"), child],
            "Waiting for approval",
            DraftPolicy::BlockPaste,
        );
        assert_eq!(state, Unknown);
        assert_eq!(
            busy,
            Some(TransientBusy {
                run_id: "Agy-7".into(),
                screen_state: Waiting,
            })
        );

        let (source, state, run_id, busy) =
            classify_detailed(&[process("bash")], "", DraftPolicy::BlockPaste);
        assert_eq!(
            (source, state, run_id, busy),
            ("shell", Unknown, None, None)
        );

        let (source, state, run_id, busy) =
            classify_detailed(&[process("agy")], "", DraftPolicy::BlockPaste);
        assert_eq!(
            (source, state, run_id, busy),
            ("process", Idle, Some("Agy-7".into()), None)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn settle_busy_recovers_after_transient_statusline_child() {
        let mut calls = 0usize;
        let samples = std::collections::VecDeque::from([
            (
                observation(Unknown, "process", None),
                Some(TransientBusy {
                    run_id: "Agy-7:run1".into(),
                    screen_state: Idle,
                }),
            ),
            (
                observation(Unknown, "process", None),
                Some(TransientBusy {
                    run_id: "Agy-7:run1".into(),
                    screen_state: Idle,
                }),
            ),
            (observation(Idle, "process", Some("Agy-7:run1")), None),
        ]);
        let mut iter = samples.into_iter();
        let gate = settle_busy(
            SUBMIT_BUSY_GRACE,
            BUSY_RETRY_POLL,
            || {
                calls += 1;
                std::future::ready(iter.next().unwrap())
            },
            |gate, busy| {
                gate.state == Unknown
                    && busy.is_some_and(|b| b.run_id == "Agy-7:run1" && b.screen_state != Waiting)
            },
        )
        .await;
        assert_eq!(gate.state, Idle);
        assert_eq!(gate.run_id.as_deref(), Some("Agy-7:run1"));
        assert_eq!(calls, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn settle_busy_stops_immediately_on_shell_waiting_or_run_change_and_times_out_on_persistent_tool()
     {
        for (label, sample) in [
            ("shell", (observation(Unknown, "shell", None), None)),
            (
                "waiting",
                (
                    observation(Unknown, "process", None),
                    Some(TransientBusy {
                        run_id: "Agy-7:run1".into(),
                        screen_state: Waiting,
                    }),
                ),
            ),
            (
                "run_mismatch",
                (
                    observation(Unknown, "process", None),
                    Some(TransientBusy {
                        run_id: "Agy-9:run2".into(),
                        screen_state: Idle,
                    }),
                ),
            ),
        ] {
            let mut calls = 0usize;
            let gate = settle_busy(
                SUBMIT_BUSY_GRACE,
                BUSY_RETRY_POLL,
                || {
                    calls += 1;
                    std::future::ready(sample.clone())
                },
                |gate, busy| {
                    gate.state == Unknown
                        && busy
                            .is_some_and(|b| b.run_id == "Agy-7:run1" && b.screen_state != Waiting)
                },
            )
            .await;
            assert_eq!(gate.state, Unknown, "{label}");
            assert_eq!(calls, 1, "{label} must not retry");
        }

        let mut calls = 0usize;
        let gate = settle_busy(
            Duration::from_millis(120),
            BUSY_RETRY_POLL,
            || {
                calls += 1;
                std::future::ready((
                    observation(Unknown, "process", None),
                    Some(TransientBusy {
                        run_id: "Agy-7:run1".into(),
                        screen_state: Idle,
                    }),
                ))
            },
            |gate, busy| {
                gate.state == Unknown
                    && busy.is_some_and(|b| b.run_id == "Agy-7:run1" && b.screen_state != Waiting)
            },
        )
        .await;
        assert_eq!(gate.state, Unknown);
        assert!(calls >= 3, "expected bounded retries, got {calls}");
    }

    #[tokio::test(start_paused = true)]
    async fn settle_busy_respects_safe_vs_cut_in_when_busy_screen_is_running() {
        use DispatchDeliveryMode::{CutIn, Safe};
        let retry_for = |mode: DispatchDeliveryMode| {
            move |gate: &GateObservation, busy: Option<&TransientBusy>| {
                gate.state == Unknown
                    && busy.is_some_and(|b| {
                        b.run_id == "Agy-7:run1"
                            && b.screen_state != Waiting
                            && (b.screen_state != Running
                                || matches!(mode, CutIn | DispatchDeliveryMode::Interrupt))
                    })
            }
        };

        let mut safe_calls = 0usize;
        let safe_gate = settle_busy(
            SUBMIT_BUSY_GRACE,
            BUSY_RETRY_POLL,
            || {
                safe_calls += 1;
                std::future::ready((
                    observation(Unknown, "process", None),
                    Some(TransientBusy {
                        run_id: "Agy-7:run1".into(),
                        screen_state: Running,
                    }),
                ))
            },
            retry_for(Safe),
        )
        .await;
        assert_eq!(safe_gate.state, Unknown);
        assert_eq!(safe_calls, 1);

        let mut cut_in_calls = 0usize;
        let mut iter = [
            (
                observation(Unknown, "process", None),
                Some(TransientBusy {
                    run_id: "Agy-7:run1".into(),
                    screen_state: Running,
                }),
            ),
            (observation(Running, "process", Some("Agy-7:run1")), None),
        ]
        .into_iter();
        let cut_in_gate = settle_busy(
            SUBMIT_BUSY_GRACE,
            BUSY_RETRY_POLL,
            || {
                cut_in_calls += 1;
                std::future::ready(iter.next().unwrap())
            },
            retry_for(CutIn),
        )
        .await;
        assert_eq!(cut_in_gate.state, Running);
        assert_eq!(cut_in_calls, 2);
    }

    #[test]
    fn same_run_allows_initial_session_registration_but_rejects_rotation_drop_and_pid_collision() {
        assert!(same_run(Some("Codex-206"), Some("Codex-206"), true));
        assert!(same_run(Some("Codex-206"), Some("Codex-206:run1"), true));
        assert!(!same_run(Some("Codex-206"), Some("Codex-206:run1"), false));
        assert!(!same_run(Some("Codex-206"), Some("Codex-2060:run1"), true));
        assert!(!same_run(Some("Codex-206"), Some("Claude-206:run1"), true));
        assert!(same_run(
            Some("Codex-206:run1"),
            Some("Codex-206:run1"),
            true
        ));
        assert!(!same_run(
            Some("Codex-206:run1"),
            Some("Codex-206:run2"),
            true
        ));
        assert!(!same_run(Some("Codex-206:run1"), Some("Codex-206"), true));
        assert!(same_run(None, None, true));
        assert!(!same_run(Some("Codex-206"), None, true));
        assert!(!same_run(None, Some("Codex-206"), true));
    }

    #[test]
    fn pipe_only_child_does_not_block_agent_while_tty_child_still_blocks() {
        let agy = process("agy");
        let mut statusline = process("jq");
        statusline.pid = 8;
        statusline.ppid = 7;
        statusline.holds_tty = Some(false);
        let (source, state, run_id, busy) =
            classify_detailed(&[agy.clone(), statusline], "", DraftPolicy::BlockPaste);
        assert_eq!(source, "process");
        assert_eq!(state, Idle);
        assert_eq!(run_id.as_deref(), Some("Agy-7"));
        assert_eq!(busy, None);

        for holds in [Some(true), None] {
            let mut vim = process("vim");
            vim.pid = 9;
            vim.ppid = 7;
            vim.holds_tty = holds;
            let (_, state, run_id, busy) =
                classify_detailed(&[agy.clone(), vim], "", DraftPolicy::BlockPaste);
            assert_eq!(state, Unknown, "holds={holds:?}");
            assert_eq!(run_id, None, "holds={holds:?}");
            assert!(busy.is_some(), "holds={holds:?}");
        }
    }

    #[test]
    fn startup_readiness_holds_until_raw_tui_and_prompt_ready() {
        let mut agy = process("agy");
        agy.tty_raw = Some(false);
        assert_eq!(classify(&[agy.clone()], "").1, Running);

        agy.tty_raw = Some(true);
        assert_eq!(
            classify(&[agy.clone()], "Antigravity CLI 1.6.4\nOrchestrator (Neon)").1,
            Running
        );
        assert_eq!(
            classify(
                &[agy.clone()],
                "You are currently not signed in\nPress Enter to sign in"
            )
            .1,
            Waiting
        );
        assert_eq!(
            classify(
                &[agy],
                "Antigravity CLI 1.6.4\n────────────────────\n> Auto mode\n────────────────────\nctx 0%"
            )
            .1,
            Idle
        );
    }

    #[test]
    fn stale_approval_wording_in_completed_answer_does_not_block_idle_prompt() {
        let claude = process("claude");
        for prose in [
            "The CLI prompts with (y/n) before deleting files.",
            "Example: Do you want to proceed with the migration?",
            "Users must click Allow this action in the modal.",
            "Use [y/n] or waiting for approval in the docs.",
        ] {
            let screen = format!("{prose}\n────────────────────\n❯\n────────────────────\nctx 12%");
            assert_eq!(
                classify(std::slice::from_ref(&claude), &screen).1,
                Idle,
                "prose above idle prompt should be Idle: {prose}"
            );
        }
        // Active approval/working prompts without a returning idle prompt still classify properly.
        for waiting in [
            "Allow this action?",
            "Would you like to run cargo test",
            "Do you want to proceed",
            "Confirm [y/N]",
            "Continue (y/n)",
        ] {
            assert_eq!(
                classify(std::slice::from_ref(&claude), waiting).1,
                Waiting,
                "active prompt should be Waiting: {waiting}"
            );
        }
        assert_eq!(classify(&[claude], "Working (Esc to stop)").1, Running);
    }

    #[test]
    fn multiline_paste_respects_prompt_flag_and_shim_protocol_version() {
        let block = "fn main() {\r\n\tprintln!(\"hi\");\n}";
        // New shim + user prompt preserves \n and \t (normalizing \r\n -> \n).
        assert_eq!(
            format_paste_for_shim(block, true, true),
            "fn main() {\n\tprintln!(\"hi\");\n}"
        );
        // Legacy v1 shim flattens \n/\t to spaces so lines never glue together.
        assert_eq!(
            format_paste_for_shim(block, true, false),
            "fn main() {   println!(\"hi\"); }"
        );
        // Auto-generated dispatch/reply pointers stay single-line even on v2 shims.
        assert_eq!(
            format_paste_for_shim("[axon] dispatch=1\nheadline\tmore", false, true),
            "[axon] dispatch=1 headline more"
        );
    }

    #[test]
    fn screen_meta_dismisses_stale_waiting_on_esc_draft_or_aged_idle_prompt() {
        let esc = ScreenMeta::from_screen(
            "Interrupted by user\n────────────────────\n❯ \n────────────────────\n",
            "Claude Code",
        );
        assert!(esc.dismisses_stale_waiting(0));

        let draft = ScreenMeta::from_screen(
            "────────────────────\n❯ unfinished user text\n────────────────────\n",
            "Claude Code",
        );
        assert!(draft.dismisses_stale_waiting(0));

        let idle_prompt = ScreenMeta::from_screen(
            "────────────────────\n❯ \n────────────────────\n",
            "Claude Code",
        );
        assert!(!idle_prompt.dismisses_stale_waiting(1));
        assert!(idle_prompt.dismisses_stale_waiting(2));

        let waiting = ScreenMeta::from_screen(
            "Do you want to proceed?\nBash(cargo test)\n1. Yes\n2. No\n",
            "Claude Code",
        );
        assert!(!waiting.dismisses_stale_waiting(30));

        // #10: CutIn must refuse a non-empty Running screen when no input box is recognized.
        let modal_no_prompt =
            ScreenMeta::from_screen("⠋ Unknown modal dialog without prompt", "Claude Code");
        assert!(!cut_in_allowed(Running, modal_no_prompt));
        let running_with_prompt = ScreenMeta::from_screen(
            "⠋ Thinking...\n────────────────────\n❯ \n────────────────────\n",
            "Claude Code",
        );
        assert!(cut_in_allowed(Running, running_with_prompt));

        // #63: Pi divider input box counts as a recognized prompt for CutIn and draft detection.
        let pi_running = ScreenMeta::from_screen(
            "⠋ Thinking...\n────────────────────────────────────────\n\n────────────────────────────────────────\n~/code/axon\n$0.000 (sub) 0.0%/1.0M (auto)",
            "Pi",
        );
        assert!(pi_running.has_prompt);
        assert!(!pi_running.has_draft);
        assert!(cut_in_allowed(Running, pi_running));

        let pi_no_box = ScreenMeta::from_screen("⠋ Working without divider box", "Pi");
        assert!(!pi_no_box.has_prompt);
        assert!(!cut_in_allowed(Running, pi_no_box));
    }

    #[test]
    fn draft_policy_defers_admission_blocks_paste_and_allows_submit() {
        let claude = process("claude");
        let draft_screen =
            "────────────────────\n❯ half typed draft\n────────────────────\nctx 12%";
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                draft_screen,
                DraftPolicy::DeferToRunning
            )
            .1,
            Running
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                draft_screen,
                DraftPolicy::BlockPaste
            )
            .1,
            Unknown
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                draft_screen,
                DraftPolicy::Ignore
            )
            .1,
            Idle
        );

        // #45: 20-line draft + bottom status bar (prompt visible AND prompt scrolled off).
        let body20: String = (1..=20)
            .map(|i| format!("  draft line {i}: editing a long prompt"))
            .collect::<Vec<_>>()
            .join("\n");
        let footer =
            "────────────────────────────────────────\n  ~/code/axon | main | Opus | ctx 48%";
        for long_screen in [
            format!("────────────────────────────────────────\n❯ line 0\n{body20}\n{footer}"),
            format!("{body20}\n{footer}"),
        ] {
            assert_eq!(
                classify_detailed(
                    std::slice::from_ref(&claude),
                    &long_screen,
                    DraftPolicy::DeferToRunning
                )
                .1,
                Running,
                "long draft must defer admission: {long_screen}"
            );
            assert_eq!(
                classify_detailed(
                    std::slice::from_ref(&claude),
                    &long_screen,
                    DraftPolicy::BlockPaste
                )
                .1,
                Unknown,
                "long draft must block paste: {long_screen}"
            );
        }

        // PromptNotFound must NOT falsely dismiss a stale DB Waiting hook.
        let scrolled_meta = ScreenMeta::from_screen(&format!("{body20}\n{footer}"), "Claude Code");
        assert!(!scrolled_meta.dismisses_stale_waiting(30));

        // #63: Idle Pi and OpenCode must return Idle (NOT deferred to Running / Unknown),
        // while drafts and unrecognizable screens still defer/block.
        let pi = process("pi");
        let pi_idle = concat!(
            "────────────────────────────────────────\n",
            "\x1b[7m\x1b[39m \x1b[0m\n",
            "────────────────────────────────────────\n",
            "~/some/dir\n",
            "$0.000 (sub) 0.0%/1.0M (auto)   (google-ai-ultra) gemini-4-neon • high\n",
        );
        let pi_draft = concat!(
            "────────────────────────────────────────\n",
            "draft text not sent\n",
            "────────────────────────────────────────\n",
            "~/some/dir\n",
            "$0.000 (sub) 0.0%/1.0M (auto)\n",
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&pi),
                pi_idle,
                DraftPolicy::DeferToRunning
            )
            .1,
            Idle
        );
        assert_eq!(
            classify_detailed(std::slice::from_ref(&pi), pi_idle, DraftPolicy::BlockPaste).1,
            Idle
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&pi),
                pi_draft,
                DraftPolicy::DeferToRunning
            )
            .1,
            Running
        );
        assert_eq!(
            classify_detailed(std::slice::from_ref(&pi), pi_draft, DraftPolicy::BlockPaste).1,
            Unknown
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&pi),
                "unrecognized modal text",
                DraftPolicy::DeferToRunning
            )
            .1,
            Running
        );

        let opencode = process("opencode");
        let oc_idle = concat!(
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m   \x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;128;128;128mAsk anything... \"Fix broken tests\"\x1b[38;2;255;255;255m\x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m   \x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;92;156;245mBuild\x1b[38;2;128;128;128m · \x1b[38;2;238;238;238mGLM-5.3\x1b[38;2;128;128;128m · \x1b[38;2;245;167;66mhigh\x1b[0m\n",
            "             \x1b[38;2;92;156;245m╹\x1b[38;2;30;30;30m▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\x1b[38;2;255;255;255m\n",
            "             tab agents  ctrl+p commands\n",
        );
        let oc_draft = concat!(
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m   \x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;238;238;238mopencode draft text\x1b[38;2;255;255;255m\x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m   \x1b[48;2;10;10;10m\n",
            "             \x1b[38;2;92;156;245m┃\x1b[38;2;255;255;255m\x1b[48;2;30;30;30m  \x1b[38;2;92;156;245mBuild\x1b[38;2;128;128;128m · \x1b[38;2;238;238;238mGLM-5.3\x1b[38;2;128;128;128m · \x1b[38;2;245;167;66mhigh\x1b[0m\n",
            "             \x1b[38;2;92;156;245m╹\x1b[38;2;30;30;30m▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀\x1b[38;2;255;255;255m\n",
            "             tab agents  ctrl+p commands\n",
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&opencode),
                oc_idle,
                DraftPolicy::DeferToRunning
            )
            .1,
            Idle
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&opencode),
                oc_idle,
                DraftPolicy::BlockPaste
            )
            .1,
            Idle
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&opencode),
                oc_draft,
                DraftPolicy::DeferToRunning
            )
            .1,
            Running
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&opencode),
                oc_draft,
                DraftPolicy::BlockPaste
            )
            .1,
            Unknown
        );

        // #54: Running agent with a user draft must be blocked BEFORE Esc or paste
        // in both CutIn and Interrupt modes.
        let claude_running_draft = concat!(
            "✶ Working on refactor (esc to interrupt)\n",
            "────────────────────────────────────────\n",
            "❯ half typed follow-up question\n",
            "────────────────────────────────────────\n",
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                claude_running_draft,
                DraftPolicy::DeferToRunning
            )
            .1,
            Running
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                claude_running_draft,
                DraftPolicy::BlockPaste
            )
            .1,
            Unknown
        );
        assert_eq!(
            classify_detailed(
                std::slice::from_ref(&claude),
                claude_running_draft,
                DraftPolicy::Ignore
            )
            .1,
            Running
        );
        let running_draft_meta = ScreenMeta::from_screen(claude_running_draft, "Claude Code");
        assert!(running_draft_meta.has_draft);
        assert!(!cut_in_allowed(Running, running_draft_meta));
    }

    #[tokio::test]
    async fn cut_in_and_interrupt_defer_with_zero_bytes_when_running_agent_has_draft()
    -> anyhow::Result<()> {
        use axon_dispatch::WorkspaceTreeService;
        use axon_mux::{Mux, SpawnRequest};
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let fake_claude = dir.path().join("claude");
        let cat = std::fs::read("/bin/cat")?;
        std::fs::write(&fake_claude, cat)?;
        std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755))?;

        let mut cfg: crate::NodeConfig = format!(
            "node_id = \"origin\"\nlisten = \"127.0.0.1:0\"\nauth_token = \"tok\"\ncluster_secret = \"sec\"\nallowed_workspaces = [\"{}\"]\ndb_path = \"{}/axon.db\"\nunix_socket = \"{}/axon.sock\"\n",
            dir.path().display(),
            dir.path().display(),
            dir.path().display()
        )
        .parse()?;
        cfg.unix_socket = crate::expand(&cfg.unix_socket)?;
        cfg.db_path = crate::expand(&cfg.db_path)?;
        let store = axon_dispatch::Store::open(&cfg.db_path, &cfg.node_id)?;
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone())?;
        let expected_bin = std::env::current_exe()?
            .parent()
            .and_then(|p| p.parent())
            .map(|p| p.join("axon"));
        let axon_bin = std::env::var_os("CARGO_BIN_EXE_axon")
            .map(std::path::PathBuf::from)
            .filter(|p| p.is_file())
            .or_else(|| expected_bin.clone().filter(|p| p.is_file()))
            .unwrap_or_else(|| {
                panic!(
                    "missing axon binary at {:?}; build it first with `cargo build -p axon-cli` before running `cargo test -p axon-mesh`",
                    expected_bin
                )
            });
        let mux = axon_mux::NativePtyBackend::new(
            &cfg.node_id,
            dir.path().join("shims"),
            &cfg.unix_socket,
            axon_bin.to_string_lossy().into_owned(),
        )?;
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _worker) = Mesh::new(
            cfg,
            std::collections::HashMap::new(),
            store,
            channels,
            mux,
            stop_rx,
            None,
        )?;

        let tty_file = dir.path().join("tty.txt");
        let out_file = dir.path().join("in.bin");
        let tree = WorkspaceTreeService::new(mesh.store.clone());
        let pane = tree.create_initial_window(
            "s-1",
            Some("default"),
            "w-1",
            "draft-cutin",
            "p-draft-cutin",
            (80, 24),
        )?;
        let hello = mesh
            .mux
            .spawn_pane(SpawnRequest {
                pane_id: "p-draft-cutin".into(),
                instance_id: pane.instance_id.clone(),
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!(
                        "tty > '{}'; stty raw -echo; exec '{}' > '{}'",
                        tty_file.display(),
                        fake_claude.display(),
                        out_file.display()
                    ),
                ],
                cwd: Some(dir.path().to_path_buf()),
                cols: 80,
                rows: 24,
            })
            .await?;
        tree.mark_live(&hello)?;

        // Wait until fake_claude is running and tty path is written.
        let mut tty_path = String::new();
        for _ in 0..50 {
            if out_file.is_file()
                && let Ok(t) = std::fs::read_to_string(&tty_file)
                && !t.trim().is_empty()
            {
                tty_path = t.trim().to_owned();
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!tty_path.is_empty(), "fixture tty not ready");

        // Render a Running Claude screen with an uncommitted user draft.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().write(true).open(&tty_path)?;
            write!(
                f,
                "\x1b[2J\x1b[H✶ Working on task (esc to interrupt)\r\n────────────────────────────────────────\r\n❯ my uncommitted draft\r\n────────────────────────────────────────\r\n"
            )?;
            f.flush()?;
        }
        for _ in 0..40 {
            if mesh
                .mux
                .peek_capture("p-draft-cutin", 40, true)
                .await
                .unwrap_or_default()
                .contains("my uncommitted draft")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let initial = mesh.gate_settled(&pane.pane_key, &pane.instance_id).await;
        assert_eq!(initial.state, GateState::Running);

        let cut_in = mesh
            .inject(
                &pane.pane_key,
                &initial,
                "cut-in payload",
                DispatchDeliveryMode::CutIn,
            )
            .await;
        assert_eq!(cut_in, WriteOutcome::ZeroWritten);

        let interrupt = mesh
            .inject(
                &pane.pane_key,
                &initial,
                "interrupt payload",
                DispatchDeliveryMode::Interrupt,
            )
            .await;
        assert_eq!(interrupt, WriteOutcome::ZeroWritten);

        // Give the PTY a moment, then assert ZERO bytes (no Esc, no paste) reached fake_claude.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            std::fs::read(&out_file)?.is_empty(),
            "neither CutIn nor Interrupt may write Esc or paste bytes while draft is present"
        );

        let _ = mesh
            .mux
            .kill_pane_tree("p-draft-cutin", &pane.instance_id, Duration::from_secs(2))
            .await;
        Ok(())
    }
}
