//! Physical observations for admission and both M2 write barriers.
use std::time::Duration;

use async_trait::async_trait;
use axon_dispatch::{
    SessionRecord, SessionService, WorkspaceTreeService,
    dispatch::{WriteOutcome, effective_gate},
};
use axon_mux::{DispatchWriteOutcome, Mux, ProcessInfo, proc::TermModes};
use axon_proto::{
    address::{InstanceId, PaneBackend, PaneKey},
    v1::{SessionStatus, WaitsFor},
    v2::{DispatchDeliveryMode, GateObservation, GateState, PaneLifecycleState},
};
use axon_providers::{
    DetectContext, DetectResult, Menus, OwnState, OwnStatus, detect_best_signature, is_bare_shell,
};
use chrono::Utc;
use tokio::time::{Instant, sleep, timeout};

use crate::{
    Mesh,
    input_box::{Before, gives_back},
    way_out::{Need, Purpose},
};

const PASTE_SUBMIT_DELAY: Duration = Duration::from_millis(50);
const ADMISSION_BUSY_GRACE: Duration = Duration::from_millis(150);
const SUBMIT_BUSY_GRACE: Duration = Duration::from_millis(250);
const BUSY_RETRY_POLL: Duration = Duration::from_millis(25);
/// An agent notes its state in its file about 0.1 s after the fact.
const OWN_STATE_LATE: Duration = Duration::from_millis(500);
/// How long it must have noted that it rests until that counts for more than
/// what was reported.
const OWN_STATE_STEADY: Duration = Duration::from_secs(2);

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

/// The process of a pane that clients name it after.
pub(crate) fn in_front(rows: &[ProcessInfo]) -> Option<&ProcessInfo> {
    let tty = &rows.first()?.tty;
    let has_it =
        |r: &&ProcessInfo| r.tty == *tty && r.stat.contains('+') && r.holds_tty != Some(false);
    rows.iter().rev().find(has_it)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TransientBusy {
    run_id: String,
    state: GateState,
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
    /// The agent has not reported anything yet, or cannot.
    StateUnknown,
    RunningQuiet,
}

/// Whose message it is, which decides how sure the gate must be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sender {
    /// Another agent, or the daemon itself.
    Agent,
    User,
    /// The user wants it sent now. Then only a menu is in the way, neither a
    /// draft nor a state that nobody has reported.
    UserNow,
    /// The same, but the user was not asked whether a draft may go along.
    UserUnasked,
}

/// Why something that the user wants sent now cannot be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    Menu,
    /// Nothing tells whether there is one.
    MaybeMenu,
    Starting,
    /// Another program has the terminal for now.
    NotInFront,
    /// The agent was not seen there. It may have ended.
    NotFound,
    /// Keys are being pressed in the terminal.
    InUse,
    /// The input box holds text that nobody has sent.
    Draft,
    /// The same, for a client that has not asked the user about that text.
    TakesDraft,
    /// The agent has not reported yet whether it works.
    Unreported,
}

impl Refusal {
    pub(crate) fn waits_for(self) -> WaitsFor {
        match self {
            Self::Menu | Self::MaybeMenu => WaitsFor::Menu,
            Self::Starting | Self::Unreported => WaitsFor::Starting,
            Self::InUse => WaitsFor::Typing,
            Self::Draft | Self::TakesDraft => WaitsFor::Draft,
            Self::NotInFront | Self::NotFound => WaitsFor::Other,
        }
    }
}

pub(crate) struct GateSample {
    pub(crate) gate: GateObservation,
    pub(crate) block_kind: Option<DeferBlockKind>,
    /// The agent keeps messages that arrive during a turn.
    pub(crate) takes_input: bool,
    pub(crate) last_output_changed: Option<std::time::Instant>,
    /// A turn was under way for all that is known, but the agent draws nothing.
    /// That is good enough for the user alone.
    pub(crate) only_for_user: bool,
    /// Why nothing may be written now. None if that is up to the message.
    pub(crate) refusal: Option<Refusal>,
    pub(crate) sets_up: Option<Start>,
}

/// What `agent_state` has decided by, in the same order.
fn refusal_of(gate: &GateObservation, busy: bool, meta: &GateMeta) -> Option<Refusal> {
    match gate.state {
        GateState::Idle | GateState::Done | GateState::Running => None,
        GateState::Waiting => Some(Refusal::Menu),
        _ if gate.run_id.is_none() && busy => Some(Refusal::NotInFront),
        _ if gate.run_id.is_none() => Some(Refusal::NotFound),
        // What covers the box has to be closed first, whatever is in it.
        _ if meta.covered || meta.maybe_menu => Some(Refusal::MaybeMenu),
        _ if meta.has_draft => Some(Refusal::Draft),
        _ if meta.starting => Some(Refusal::Starting),
        _ => Some(Refusal::Unreported),
    }
}

impl Mesh {
    pub(crate) async fn gate(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        sender: Sender,
    ) -> GateObservation {
        self.gate_with_meta(key, instance, sender).await.gate
    }

    pub(crate) async fn gate_with_meta(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        sender: Sender,
    ) -> GateSample {
        let (gate, busy, meta, last_output_changed) = self
            .sample_gate(key, instance, DraftPolicy::BlockPaste, sender, false)
            .await;
        // The agent has not said that it shows a menu, so nobody else tells.
        let unreported_menu =
            gate.state == GateState::Waiting && meta.menu_open && !meta.waits && !meta.dialog_open;
        let is_unknown = gate.state == GateState::Unknown || unreported_menu;
        let block_kind = if is_unknown && gate.run_id.is_some() {
            if meta.has_draft {
                Some(DeferBlockKind::Draft)
            } else if !meta.state_known {
                Some(DeferBlockKind::StateUnknown)
            } else if unreported_menu {
                Some(DeferBlockKind::RunningQuiet)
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
        let refusal = refusal_of(&gate, busy.is_some(), &meta);
        GateSample {
            refusal,
            gate,
            block_kind,
            takes_input: meta.takes_input,
            last_output_changed,
            only_for_user: meta.only_for_user,
            sets_up: meta.sets_up,
        }
    }

    pub(crate) async fn gate_settled(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        sender: Sender,
    ) -> GateObservation {
        settle_busy(
            ADMISSION_BUSY_GRACE,
            BUSY_RETRY_POLL,
            || async {
                let (gate, busy, _, _) = self
                    .sample_gate(key, instance, DraftPolicy::DeferToRunning, sender, false)
                    .await;
                (gate, busy)
            },
            |gate, busy| {
                self.observer.is_none()
                    && gate.state == GateState::Unknown
                    && busy.is_some_and(|b| b.state != GateState::Waiting)
            },
        )
        .await
    }

    /// What Esc would do for a message of the user, or why it must not be
    /// pressed. This looks at everything anew, so ask right before pressing.
    pub(crate) async fn needs_esc(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        purpose: Purpose,
    ) -> std::result::Result<Need, Refusal> {
        let mut tries = 0..20;
        let (gate, meta) = loop {
            // Many calls deep, and it holds a lot.
            let sample = Box::pin(self.sample_gate(
                key,
                instance,
                DraftPolicy::BlockPaste,
                Sender::UserNow,
                true,
            ));
            let (gate, busy, meta, _) = sample.await;
            // The agent has just started a program that shares its terminal.
            if busy.is_none() || self.observer.is_some() || tries.next().is_none() {
                break (gate, meta);
            }
            tokio::time::sleep(ADMISSION_BUSY_GRACE).await;
        };
        let turn = match gate.state {
            GateState::Running => Need::Turn,
            _ => Need::Nothing,
        };
        if self.observer.is_some() {
            return Ok(turn);
        }
        let id = instance.clone();
        let record = self
            .db(move |m| Ok(SessionService::new(m.store.clone()).by_instance(id.as_str())?))
            .await;
        let Ok(Some(record)) = record else {
            return Err(Refusal::NotFound);
        };
        if gate.run_id.is_none() {
            return Err(match self.is_alive(key, &record).await {
                true => Refusal::NotInFront,
                false => Refusal::NotFound,
            });
        }
        if meta.starting {
            return Err(Refusal::Starting);
        }
        let has_request = self.has_request(&record).await;
        // What the user can answer elsewhere is refused only with an interrupt.
        if has_request && purpose != Purpose::Interrupt {
            return Err(Refusal::Menu);
        }
        let is_asking = has_request || meta.dialog_open || meta.dialog_closing;
        let covered = gate.state == GateState::Waiting
            || has_request
            || meta.dialog_open
            || meta.menu_unknown;
        let rests = meta.idle && meta.state_known && !is_asking && !meta.works;
        match purpose {
            Purpose::Interrupt if covered || meta.dialog_closing || meta.maybe_running => {
                Ok(Need::Menu)
            }
            Purpose::Interrupt => Ok(turn),
            Purpose::OwnMenu
                if !(meta.menu_open || meta.maybe_menu || is_asking)
                    && gate.state != GateState::Waiting =>
            {
                Ok(Need::Nothing)
            }
            Purpose::OwnMenu if rests && meta.own_menu && !meta.has_draft => Ok(Need::Menu),
            Purpose::SendNow if !covered => Ok(Need::Nothing),
            // Without hooks, or if Claude itself waits, that can be a request
            // that nobody else has heard of.
            Purpose::SendNow
                if rests
                    && (meta.own_menu
                        || meta.has_hooks && meta.own != Some(OwnStatus::Waiting)) =>
            {
                Ok(Need::Menu)
            }
            _ if meta.menu_unknown && !is_asking && gate.state != GateState::Waiting => {
                Err(Refusal::MaybeMenu)
            }
            _ => Err(Refusal::Menu),
        }
    }

    /// Whether the process of the agent runs, even if another one covers it.
    async fn is_alive(&self, key: &PaneKey, record: &SessionRecord) -> bool {
        let pid = record.process.split(':').next().unwrap_or_default();
        let rows = self.mux.inspect_pane_processes(key.pane_id()).await;
        rows.is_ok_and(|rows| {
            let mut rows = rows.iter();
            rows.any(|r| r.pid.to_string() == pid && !r.stat.starts_with('Z'))
        })
    }

    /// Why an ordinary message waits. None if the agent works, or if nothing is
    /// known to be in the way.
    pub(crate) async fn message_waits_for(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
    ) -> Option<Refusal> {
        let (gate, busy, meta, _) = self
            .sample_gate(
                key,
                instance,
                DraftPolicy::DeferToRunning,
                Sender::User,
                false,
            )
            .await;
        let is_asking = gate.state == GateState::Waiting || meta.dialog_open;
        let works = meta.works || meta.state_known && !meta.idle;
        match () {
            _ if gate.run_id.is_none() => busy.map(|_| Refusal::NotInFront),
            _ if is_asking => Some(Refusal::Menu),
            _ if works => None,
            _ if meta.starting => Some(Refusal::Starting),
            _ if meta.menu_open || meta.dialog_closing => Some(Refusal::Menu),
            _ if meta.menu_unknown || meta.maybe_menu => Some(Refusal::MaybeMenu),
            _ if meta.has_draft => Some(Refusal::Draft),
            _ if !meta.state_known => Some(Refusal::Unreported),
            _ => None,
        }
    }

    /// Why the user cannot have a message sent now. None if nothing is known to
    /// be in the way.
    pub(crate) async fn refusal(&self, key: &PaneKey, instance: &InstanceId) -> Option<Refusal> {
        let (gate, _, meta, _) = self
            .sample_gate(
                key,
                instance,
                DraftPolicy::BlockPaste,
                Sender::UserNow,
                true,
            )
            .await;
        if gate.state == GateState::Waiting || meta.dialog_open || meta.dialog_closing {
            Some(Refusal::Menu)
        } else if meta.starting {
            Some(Refusal::Starting)
        } else if meta.menu_unknown {
            Some(Refusal::MaybeMenu)
        } else {
            None
        }
    }

    /// What the agent has set its terminal to, after `offset` bytes of output.
    ///
    /// Shims that were started by an older version do not report it with the
    /// processes, and they live until their agent ends. Their snapshots are
    /// large, so one is taken only when there is new output.
    pub(crate) async fn terminal_modes(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        offset: u64,
        reported: Option<TermModes>,
        cursor_tells: bool,
    ) -> Option<TermModes> {
        // It was read before the output was counted, so there it only confirms.
        if reported.is_none_or(|m| cursor_tells && !m.cursor_shown) {
            let read = self.modes_read.lock().unwrap().get(instance).copied();
            if let Some((at, modes)) = read
                && at == offset
            {
                return Some(modes);
            }
        }
        let mut modes = match reported {
            Some(modes) if !cursor_tells || modes.cursor_shown => return Some(modes),
            Some(modes) => modes,
            None => self.modes_from_snapshot(key).await?,
        };
        let mut last = offset;
        // Some hide the cursor for a moment while they draw.
        for _ in 0..if cursor_tells { 4 } else { 0 } {
            if modes.cursor_shown {
                break;
            }
            sleep(BUSY_RETRY_POLL).await;
            let again = match reported {
                Some(_) => {
                    let processes = self.mux.inspect_pane_processes(key.pane_id()).await;
                    processes.ok().and_then(|p| p.first()?.modes)
                }
                None => match self.mux.capture_with_offset(key.pane_id(), 1, false).await {
                    Ok((_, now)) if now != last => {
                        last = now;
                        self.modes_from_snapshot(key).await
                    }
                    _ => None,
                },
            };
            modes = again.unwrap_or(modes);
        }
        let mut read = self.modes_read.lock().unwrap();
        // What was drawn since then belongs to these.
        read.insert(instance.clone(), (last, modes));
        Some(modes)
    }

    async fn modes_from_snapshot(&self, key: &PaneKey) -> Option<TermModes> {
        #[cfg(test)]
        self.snapshots
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let modes = self.mux.terminal_modes(key.pane_id());
        timeout(Duration::from_secs(1), modes).await.ok()?.ok()
    }

    #[allow(clippy::too_many_arguments)]
    async fn sample_gate(
        &self,
        key: &PaneKey,
        instance: &InstanceId,
        draft_policy: DraftPolicy,
        sender: Sender,
        // A turn does not keep the message waiting.
        may_join: bool,
    ) -> (
        GateObservation,
        Option<TransientBusy>,
        GateMeta,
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
            return (unknown(), None, GateMeta::default(), None);
        }
        let sample = async {
            let physical = self.mux.observe_gate(key.pane_id()).await.ok()?;
            if &physical.instance_id != instance {
                return None;
            }
            if let Some(observer) = &self.observer {
                let observed = observer.observe(key, instance).await;
                return Some((observed, None, (false, None, 0), None));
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
            // Only the amount of output matters here, never what it says.
            let (_, output_offset) = self
                .mux
                .capture_with_offset(key.pane_id(), 1, false)
                .await
                .ok()?;
            let (_, last_output_changed) = self.record_pane_output(instance, output_offset);
            #[cfg(test)]
            if let Some(other) = self.in_front.lock().unwrap().clone() {
                for row in &mut processes {
                    row.stat = row.stat.replace('+', "");
                }
                let root = &processes[0];
                let (ppid, tty) = (root.pid, root.tty.clone());
                processes.push(ProcessInfo { ppid, tty, ..other });
            }
            let (source, run_id, busy) = classify(&processes);
            // An agent that is ready for input reads single keys.
            let root = processes.first();
            let starting = root.and_then(|r| r.tty_raw) == Some(false);
            let modes = root.and_then(|r| r.modes);
            #[cfg(test)]
            let modes = modes.filter(|_| {
                let old = &self.old_shims;
                !old.load(std::sync::atomic::Ordering::Relaxed)
            });
            Some((
                GateObservation {
                    state: GateState::Unknown,
                    run_id,
                    source: source.into(),
                    observed_at: Utc::now(),
                    ..physical
                },
                busy,
                (starting, modes, output_offset),
                Some(last_output_changed),
            ))
        };
        let (mut gate, mut busy, (starting, modes, output_offset), last_output_changed) =
            match timeout(Duration::from_secs(3), sample).await {
                Ok(Some(tuple)) => tuple,
                Ok(None) => {
                    tracing::warn!(
                        pane = %key,
                        instance = %instance,
                        "gate observation sample unavailable; returning unknown"
                    );
                    return (unknown(), None, GateMeta::default(), None);
                }
                Err(_) => {
                    tracing::warn!(
                        pane = %key,
                        instance = %instance,
                        "gate observation timed out after 3s; returning unknown"
                    );
                    return (unknown(), None, GateMeta::default(), None);
                }
            };
        if gate.instance_id != *instance {
            return (unknown(), None, GateMeta::default(), None);
        }
        let observed = self.observer.is_some();
        // A close may have committed while process inspection was in progress.
        let id = instance.clone();
        let pane_key = key.clone();
        let record = self
            .db(move |m| {
                let pane = WorkspaceTreeService::new(m.store.clone()).instance(&id)?;
                anyhow::ensure!(
                    pane.pane_key == pane_key && pane.lifecycle_state == PaneLifecycleState::Live,
                    "stale instance"
                );
                let sessions = SessionService::new(m.store.clone());
                let record = sessions.by_instance(id.as_str())?.filter(|r| r.active);
                if let Some(record) = &record {
                    m.drop_settled(record, &id)?;
                }
                Ok(record)
            })
            .await;
        let evidence = match record {
            Ok(record) => self
                .input_draft(instance)
                .await
                .map(|draft| (record, draft)),
            Err(error) => Err(error),
        };
        let (record, draft) = match evidence {
            Ok(pair) => pair,
            Err(error) => {
                tracing::warn!(
                    pane = %key,
                    instance = %instance,
                    %error,
                    "gate db verification failed; returning unknown"
                );
                return (unknown(), None, GateMeta::default(), None);
            }
        };
        let mut meta = GateMeta::default();
        if !observed {
            meta.has_draft = draft.has_text || draft.interrupted;
            meta.starting = starting;
            meta.forced = matches!(sender, Sender::UserNow | Sender::UserUnasked);
            // Once the message is in the box, no other key gets there before Enter.
            meta.keeps_draft = sender == Sender::UserUnasked
                && draft_policy == DraftPolicy::BlockPaste
                // If that cannot be told, the message waits.
                && self.has_unsent_text(instance).await.unwrap_or(true);
            (meta.dialog_open, meta.dialog_closing) = {
                let dialogs = self.dialogs.lock().unwrap();
                (dialogs.is_open(instance), dialogs.is_closing(instance))
            };
            if let Some(record) = &record {
                let provider = self.providers.registry.get(record.session.provider);
                meta.has_draft =
                    draft.has_text || draft.interrupted && gives_back(provider.as_deref());
                // Agents without a report at the start would never get their
                // first message.
                // It may still be starting, or already work on a prompt from
                // its command line. Between the two checks of a delivery, the
                // text of the message appears.
                let quiet_for = |time| {
                    draft_policy == DraftPolicy::Ignore
                        || last_output_changed.is_some_and(|at| at.elapsed() >= time)
                };
                let menus = provider.as_ref().map_or(Menus::Unseen, |p| p.menus());
                let cursor_tells = menus == Menus::HideCursor;
                // An old shim is asked only if something may be written now.
                let needed = match cursor_tells {
                    true => {
                        modes.is_some()
                            || !record.state_known
                            || record.session.status != SessionStatus::Running
                            || meta.forced
                            || may_join
                    }
                    false => {
                        !record.state_known
                            && provider.as_ref().is_some_and(|p| p.is_ready_at_start(true))
                    }
                };
                let modes = match needed {
                    true => {
                        self.terminal_modes(key, instance, output_offset, modes, cursor_tells)
                            .await
                    }
                    false => None,
                };
                let run = gate.run_id.as_ref().or(busy.as_ref().map(|b| &b.run_id));
                let pid = run.and_then(|r| r.rsplit_once('-')?.1.parse().ok());
                let start = pid.and_then(|pid| self.new_start(record, pid));
                // Once the text is in the box, it is better sent than left there.
                if let Some(start) = start.filter(|_| draft_policy != DraftPolicy::Ignore) {
                    meta.sets_up = self.sets_up(start).await.then_some(start);
                    meta.starting |= meta.sets_up.is_some();
                }
                // It has just drawn, as it has set itself up. Work would show within a second.
                let draws = provider.as_ref().is_some_and(|p| p.always_draws_at_work());
                let silence = match start {
                    Some(_) if draws => Duration::from_secs(1),
                    _ => crate::runtime::screen::STOPPED_QUIET,
                };
                let own = match (&provider, pid) {
                    (Some(p), Some(pid)) => {
                        let env = &self.providers.env;
                        p.own_state(pid, &record.transcript_path, env).await
                    }
                    _ => None,
                };
                // Right after something was sent or pressed, it can be old.
                let own = own.filter(|_| !self.was_touched(instance, OWN_STATE_LATE));
                meta.own = own.as_ref().map(|o| o.status);
                self.look_after_refused(instance, own.as_ref(), cursor_tells, modes)
                    .await;
                // Whatever a hook has reported since, the file may not know yet.
                let is_news = own.as_ref().is_some_and(|o| {
                    let since = o.since.duration_since(std::time::UNIX_EPOCH);
                    let since = since.map_or(0, |t| t.as_millis() as i64);
                    record.hook_at.is_none_or(|at| at < since)
                });
                meta.works = is_news && meta.own == Some(OwnStatus::Busy);
                meta.rests = is_news
                    && !(meta.dialog_open || meta.dialog_closing)
                    && own.as_ref().is_some_and(|o| {
                        o.status == OwnStatus::Idle
                            && o.since.elapsed().is_ok_and(|t| t >= OWN_STATE_STEADY)
                    })
                    // Only an answer or the end of the turn settles a request.
                    && (record.session.status == SessionStatus::Idle
                        || !self.has_request(record).await);
                meta.idle = record.session.status == SessionStatus::Idle || meta.rests;
                meta.unused = !record.state_known
                    && record.session.status == SessionStatus::Idle
                    && quiet_for(silence)
                    && modes.is_some_and(|m| {
                        m.bracketed_paste
                            && provider
                                .as_ref()
                                .is_some_and(|p| p.is_ready_at_start(m.cursor_shown))
                    })
                    && run.is_some_and(|run| self.is_unused(record, instance, run));
                // A working agent redraws its clock every second. The longer
                // time is for one that waits for something before it draws.
                let quiet = self
                    .unreported_quiet_ms
                    .load(std::sync::atomic::Ordering::Relaxed);
                meta.settled = !record.state_known
                    && record.session.status != SessionStatus::Waiting
                    // The tasks of other agents wait for a report.
                    && (record.session.status == SessionStatus::Idle || sender != Sender::Agent)
                    && quiet_for(Duration::from_millis(quiet))
                    && modes.is_some_and(|m| {
                        m.bracketed_paste && self.shows_box(record, instance, menus, m)
                    });
                meta.only_for_user =
                    meta.settled && record.session.status == SessionStatus::Running;
                meta.state_known = record.state_known
                    || meta.unused
                    || meta.settled
                    || meta.rests
                    || meta.own == Some(OwnStatus::Busy);
                meta.waits = record.session.status == SessionStatus::Waiting && !meta.rests;
                meta.menu_open = cursor_tells && modes.is_some_and(|m| !m.cursor_shown)
                    || meta.own == Some(OwnStatus::Waiting);
                // Commands that were typed in the terminal, or sent from here.
                let (typed, sent, freed, opened) = {
                    let drafts = self.drafts.lock().unwrap();
                    drafts
                        .get(instance)
                        .map_or((false, false, false, None), |d| {
                            (
                                d.tracker.is_covered(),
                                d.may_be_in_a_menu(),
                                d.was_freed(),
                                d.untouched_command(),
                            )
                        })
                };
                // Only hooks tell of a request for permission. A session file
                // that says that a tool runs does not.
                let has_reported = self.has_reported(instance);
                // What the keys did before the daemon started is only known as
                // a draft, and what a turn has asked since then not at all.
                let has_hooks = has_reported
                    || record.hook_at.is_some()
                        && !draft.has_text
                        && record.session.status == SessionStatus::Idle;
                meta.has_hooks = has_hooks;
                let seen = meta.own.is_some();
                meta.menu_unknown = !freed
                    && match menus {
                        Menus::HideCursor => modes.is_none(),
                        _ if seen => false,
                        Menus::FromCommands => {
                            typed || sent || !has_hooks && !record.transcript_path.is_empty()
                        }
                        Menus::Unseen => typed || sent || !has_hooks,
                    };
                meta.maybe_running = !record.state_known
                    && !meta.rests
                    && !freed
                    && record.session.status == SessionStatus::Running;
                meta.maybe_menu = sent && !seen && !cursor_tells;
                meta.covered = typed || sent && meta.menu_unknown;
                meta.own_menu = opened.is_some_and(|at| match &own {
                    // It must be this menu that Claude waits for, and a request
                    // would have been reported.
                    Some(o) if o.status == OwnStatus::Waiting => {
                        let after = chrono::DateTime::<Utc>::from(o.since) - at;
                        has_hooks && (0..5_000).contains(&after.num_milliseconds())
                    }
                    _ => !typed,
                });
                if sent && meta.own.is_some_and(|s| s != OwnStatus::Waiting) {
                    self.no_menu(instance);
                }
                meta.takes_input = provider.is_some_and(|p| p.accepts_input_while_running())
                    // Something may have been asked while the daemon was away.
                    && (seen || has_reported && !sent)
                    && !meta.dialog_closing;
                let provider = format!("{:?}-", record.session.provider);
                if let Some(run) = gate
                    .run_id
                    .as_mut()
                    .or(busy.as_mut().map(|b| &mut b.run_id))
                {
                    // A different agent can take the foreground on the same
                    // launch before the next provider scan retires old work.
                    let pid = run.strip_prefix(&provider);
                    let same = record.process.split(':').next().filter(|p| !p.is_empty());
                    if pid.is_none() || same.is_some_and(|p| pid != Some(p)) {
                        return (unknown(), None, GateMeta::default(), None);
                    }
                    run.push(':');
                    run.push_str(&record.run_id);
                }
            }
            let state = match agent_state(record.as_ref(), meta.starting, meta, draft_policy) {
                // Whatever else was reported, a message would go into the dialog.
                _ if meta.dialog_open => GateState::Waiting,
                GateState::Idle | GateState::Done if meta.dialog_closing => GateState::Running,
                state => state,
            };
            if let Some(busy) = &mut busy {
                busy.state = state;
            } else if gate.run_id.is_some() {
                gate.state = state;
            }
        }
        gate.state = effective_gate(&gate, Utc::now().timestamp());
        (gate, busy, meta, last_output_changed)
    }

    /// Some if this agent was started just now. Nothing is read for that if its process is noted.
    pub(crate) fn new_start(&self, record: &SessionRecord, pid: u32) -> Option<Start> {
        let noted = (record.process.split_once(':'))
            .filter(|(noted, _)| noted.parse() == Ok(pid))
            .and_then(|(_, stamp)| stamp.parse().ok());
        let start = Start {
            provider: record.session.provider,
            pid,
            stamp: noted.or_else(|| axon_mux::proc::read_start_time(pid))?,
        };
        self.is_new(start).then_some(start)
    }

    fn is_new(&self, start: Start) -> bool {
        let limit = self.sets_up_ms.load(std::sync::atomic::Ordering::Relaxed);
        let age = axon_mux::proc::age(start.stamp);
        age.is_some_and(|age| age < Duration::from_millis(limit))
    }

    /// Whether what this agent is sent now would be answered by something else than what it was
    /// started with.
    pub(crate) async fn sets_up(&self, start: Start) -> bool {
        let program = self.providers.registry.get(start.provider);
        match program.filter(|_| self.is_new(start)) {
            Some(program) => !program.has_settled(start.pid, &self.providers.env).await,
            None => false,
        }
    }

    /// Returns as soon as it does what it was started with, or is no new one any more. False if
    /// it has ended, or the daemon is about to.
    pub(crate) async fn until_set_up(&self, start: Start) -> bool {
        loop {
            if *self.stop.borrow() || !axon_mux::proc::is_running(start.pid, start.stamp) {
                return false;
            }
            if !self.sets_up(start).await {
                return true;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Whether a dialog is there, or may still be there.
    pub(crate) fn has_dialog(&self, instance: &InstanceId) -> bool {
        let dialogs = self.dialogs.lock().unwrap();
        dialogs.is_open(instance) || dialogs.is_closing(instance)
    }

    /// Whether an agent that draws nothing and has not reported a state shows
    /// its input box, and no menu. Without hooks it can also ask for permission.
    ///
    /// Where the cursor does not tell, that is ruled out by the conversation: it
    /// only happens during a turn, which leaves a session file.
    fn shows_box(
        &self,
        record: &SessionRecord,
        instance: &InstanceId,
        menus: Menus,
        modes: TermModes,
    ) -> bool {
        match menus {
            Menus::HideCursor => modes.cursor_shown,
            Menus::FromCommands => {
                let drafts = self.drafts.lock().unwrap();
                let in_menu = drafts.get(instance).is_some_and(|d| d.may_be_in_a_menu());
                record.transcript_path.is_empty() && !in_menu
            }
            Menus::Unseen => false,
        }
    }

    /// Lets no request count that is settled, however that was done.
    /// Reports wait for the database too, so none is forgotten before it is
    /// stored.
    fn drop_settled(&self, record: &SessionRecord, instance: &InstanceId) -> anyhow::Result<()> {
        let sessions = SessionService::new(self.store.clone());
        let open = self.dialogs.lock().unwrap().requests(instance);
        for id in open {
            if sessions.is_settled(&record.session.id, &record.run_id, &id)? {
                self.dialogs.lock().unwrap().doubt(instance, &id);
            }
        }
        Ok(())
    }

    /// The user has refused a request in the terminal, which no agent reports.
    /// It is gone as soon as the agent is seen not to wait any more.
    async fn look_after_refused(
        &self,
        instance: &InstanceId,
        own: Option<&OwnState>,
        cursor_tells: bool,
        modes: Option<TermModes>,
    ) {
        let Some(at) = self.dialogs.lock().unwrap().refused_at(instance) else {
            return;
        };
        let since = chrono::DateTime::<Utc>::from;
        let is_over = match own {
            Some(own) => own.status != OwnStatus::Waiting && since(own.since) > at,
            // It has had the time to draw something else.
            None => {
                let shows_box = cursor_tells && modes.is_some_and(|m| m.cursor_shown);
                shows_box && Utc::now() - at > chrono::Duration::seconds(1)
            }
        };
        if !is_over {
            return;
        }
        let (id, own) = (instance.clone(), own.map(|o| o.status));
        let work = self.db(move |m| {
            let gone = {
                let mut dialogs = m.dialogs.lock().unwrap();
                // Another one may have come up and been refused since.
                if dialogs.refused_at(&id) != Some(at) {
                    return Ok(());
                }
                dialogs.drop_refused(&id)
            };
            let sessions = SessionService::new(m.store.clone());
            let Some(mut record) = sessions.by_instance(id.as_str())?.filter(|r| r.active) else {
                return Ok(());
            };
            for request in &gone {
                sessions.expire_prompt(&record.session.id, &record.run_id, request)?;
            }
            if m.dialogs.lock().unwrap().is_open(&id) {
                return Ok(());
            }
            m.dialog_closed(&id, false)?;
            record.session.status = match own {
                Some(OwnStatus::Idle) => SessionStatus::Idle,
                _ => SessionStatus::Running,
            };
            // The box is there during a turn too.
            record.state_known = own.is_some();
            m.publish_session(&mut record, false, &[])?;
            Ok(())
        });
        if let Err(error) = work.await {
            tracing::warn!(%instance, %error, "cannot note what the user has refused");
        }
    }

    /// The command that was just sent has opened no menu.
    pub(crate) fn no_menu(&self, instance: &InstanceId) {
        if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
            // Unless something was pressed after it.
            if draft.last_key < draft.commanded {
                draft.commanded = None;
            }
        }
        self.store_draft(instance);
    }

    /// Whether something was sent to the agent or pressed in it just now.
    fn was_touched(&self, instance: &InstanceId, within: Duration) -> bool {
        let sent = self.last_sent.lock().unwrap().get(instance).copied();
        let drafts = self.drafts.lock().unwrap();
        let draft = drafts.get(instance);
        let pressed = draft.and_then(|d| d.last_key.max(d.commanded));
        let within = chrono::Duration::from_std(within).unwrap_or_default();
        // The start of a conversation can be noted ahead of time.
        sent.max(pressed)
            .is_some_and(|at| (Utc::now() - at).abs() < within)
    }

    /// Whether this command can leave a menu open that would not be noticed.
    pub(crate) fn opens_unseen_menu(&self, instance: &InstanceId, command: &str) -> bool {
        let provider = self.provider_of(instance);
        provider.is_none_or(|p| p.menus() != Menus::HideCursor && p.opens_menu(command))
    }

    /// Whether this command is known to show a menu that Esc closes. One that
    /// the user has made can do anything, such as ask for a permission.
    fn shows_menu(&self, instance: &InstanceId, command: &str) -> bool {
        let provider = self.provider_of(instance);
        provider.is_some_and(|p| p.shows_menu(command))
    }

    fn provider_of(
        &self,
        instance: &InstanceId,
    ) -> Option<std::sync::Arc<dyn axon_providers::AgentProvider>> {
        let record = SessionService::new(self.store.clone()).by_instance(instance.as_str());
        let provider = record.ok().flatten()?.session.provider;
        self.providers.registry.get(provider)
    }

    /// When the agent has begun the conversation that it shows, if it was seen.
    fn conversation_began_at(
        &self,
        record: &SessionRecord,
        instance: &InstanceId,
    ) -> Option<chrono::DateTime<Utc>> {
        let drafts = self.drafts.lock().unwrap();
        let (id, at) = drafts.get(instance)?.conversation.as_ref()?;
        (*id == record.native_session_id).then_some(*at)
    }

    /// Nobody has sent anything to this agent since it was started, or since it
    /// began its conversation. What was sent before this daemon was started is
    /// not known.
    fn is_unused(&self, record: &SessionRecord, instance: &InstanceId, run: &str) -> bool {
        let started = run
            .rsplit_once('-')
            .and_then(|(_, pid)| axon_mux::proc::started_at(pid.parse().ok()?))
            .map(chrono::DateTime::<Utc>::from);
        let Some(started) = started else {
            return false;
        };
        // The start time can be off by a second.
        let second = chrono::Duration::seconds(1);
        let conversation = self.conversation_began_at(record, instance);
        let (first, may_have_reported) = match conversation {
            Some(at) if at > self.started && at > started + second => (at, true),
            // The command that started it ends with Enter as well. No agent
            // takes input that soon.
            _ if started > self.started - second => (started + second, false),
            _ => return false,
        };
        // Codex has a session id from the start, but no file before the first
        // prompt.
        record.transcript_path.is_empty()
            && (may_have_reported || !self.has_reported(instance))
            && self
                .last_sent
                .lock()
                .unwrap()
                .get(instance)
                .is_none_or(|sent| *sent < first)
    }

    async fn observe_for_inject(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        mode: DispatchDeliveryMode,
        draft_policy: DraftPolicy,
        sender: Sender,
    ) -> (GateObservation, Option<TransientBusy>) {
        use DispatchDeliveryMode::{CutIn, Interrupt};
        // An agent says only a moment after a message that it works on it. Once
        // the next text is in the box, it is better sent during that turn than
        // left there, where it would hold up all that follows.
        let may_run = matches!(mode, CutIn | Interrupt) || draft_policy == DraftPolicy::Ignore;
        let (mut gate, busy, _, _) = self
            .sample_gate(key, &initial.instance_id, draft_policy, sender, may_run)
            .await;
        let matches_run = same_run(
            initial.run_id.as_deref(),
            gate.run_id.as_deref(),
            self.observer.is_none(),
        );
        if !matches_run || (gate.state == GateState::Running && !may_run) {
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
        sender: Sender,
    ) -> WriteOutcome {
        let instance = &initial.instance_id;
        // Commands are not reported as prompts.
        let confirm = !pointer.starts_with('/') && self.expect_prompt_report(instance);
        let outcome = self
            .inject_with_multiline(key, initial, pointer, mode, false, sender)
            .await;
        if confirm
            && outcome == WriteOutcome::Delivered
            && !self.prompt_was_reported(instance, pointer).await
        {
            tracing::warn!(pane = %key, "the agent did not report the message that was sent to it");
            return WriteOutcome::UnknownPartialWrite;
        }
        outcome
    }

    /// For messages that nobody could settle later.
    pub(crate) async fn inject_unconfirmed(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        pointer: &str,
        mode: DispatchDeliveryMode,
    ) -> WriteOutcome {
        self.inject_with_multiline(key, initial, pointer, mode, false, Sender::Agent)
            .await
    }

    pub(crate) async fn inject_prompt(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        prompt: &str,
        mode: DispatchDeliveryMode,
        sender: Sender,
    ) -> WriteOutcome {
        // Forgets earlier prompts, which may have had the same words.
        self.expect_prompt_report(&initial.instance_id);
        let outcome = self
            .inject_with_multiline(key, initial, prompt, mode, true, sender)
            .await;
        // After a mere command the agent may still take nothing past the box.
        if outcome == WriteOutcome::Delivered && !axon_dispatch::dispatch::is_command(prompt) {
            self.courier.note_stop(&initial.instance_id, false);
        }
        outcome
    }

    async fn inject_with_multiline(
        &self,
        key: &PaneKey,
        initial: &GateObservation,
        pointer: &str,
        mode: DispatchDeliveryMode,
        allow_multiline: bool,
        sender: Sender,
    ) -> WriteOutcome {
        let prepared = format_paste_for_shim(
            pointer,
            allow_multiline,
            self.mux.supports_multiline_paste(key.pane_id()),
        );
        let pointer = prepared.as_str();
        // To end a turn is up to the user, who does that before the message is
        // written. For others it only means that the message need not wait.
        use DispatchDeliveryMode::{CutIn, Interrupt};
        let instance = &initial.instance_id;
        let Ok((_hand, None)) = self.hand(instance).await else {
            return WriteOutcome::ZeroWritten;
        };
        // What was stored before the daemon started may be in the box, too.
        let _ = self.input_draft(instance).await;
        let mut message = None;
        let mut barrier_index = 0usize;
        let mut observe = || {
            if barrier_index == 0 {
                // The terminal has just begun to hold back all other input.
                message = self.message_begins(instance, pointer);
            }
            let (grace, draft_policy) = if barrier_index == 0 {
                (ADMISSION_BUSY_GRACE, DraftPolicy::BlockPaste)
            } else {
                (SUBMIT_BUSY_GRACE, DraftPolicy::Ignore)
            };
            barrier_index += 1;
            async move {
                // Not even a message that may cut in.
                if self.has_dialog(instance) {
                    return GateObservation {
                        state: GateState::Unknown,
                        observed_at: Utc::now(),
                        ..initial.clone()
                    };
                }
                settle_busy(
                    grace,
                    BUSY_RETRY_POLL,
                    || self.observe_for_inject(key, initial, mode, draft_policy, sender),
                    |gate, busy| {
                        self.observer.is_none()
                            && gate.state == GateState::Unknown
                            && busy.is_some_and(|b| {
                                same_run(initial.run_id.as_deref(), Some(b.run_id.as_str()), true)
                                    && b.state != GateState::Waiting
                                    && (b.state != GateState::Running
                                        || matches!(mode, CutIn | Interrupt)
                                        || draft_policy == DraftPolicy::Ignore)
                            })
                    },
                )
                .await
            }
        };
        if axon_dispatch::dispatch::is_command(pointer) {
            // It may change what the agent does without asking.
            self.note_mode_key(instance, Utc::now());
        }
        let begins = Utc::now();
        let outcome = match self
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
            Ok(DispatchWriteOutcome::ZeroWritten { reason, gate }) => {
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
        };
        let before = message.map_or(Before::Nothing, |(_, before)| before);
        if let Some((id, _)) = message {
            let is_entered = outcome == WriteOutcome::Delivered;
            self.message_ended(instance, id, is_entered);
        }
        if outcome != WriteOutcome::ZeroWritten {
            self.sent_after_esc(instance, begins);
            // Behind other words it is none.
            let is_command =
                axon_dispatch::dispatch::is_command(pointer) && before != Before::Words;
            let at = if is_command { begins } else { Utc::now() };
            self.last_sent.lock().unwrap().insert(instance.clone(), at);
            if is_command {
                let (id, command) = (instance.clone(), pointer.to_owned());
                let (opens, shows_menu, gives_back) = self
                    .db(move |m| {
                        let shows_menu = m.shows_menu(&id, &command);
                        let gives_back = gives_back(m.provider_of(&id).as_deref());
                        Ok((m.opens_unseen_menu(&id, &command), shows_menu, gives_back))
                    })
                    .await
                    .unwrap_or((true, false, true));
                if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
                    if opens {
                        draft.commanded = Some(begins);
                    }
                    // It may have gone behind something that was in the box.
                    let is_alone = before == Before::Nothing && !(gives_back && draft.interrupted);
                    let is_known = sender != Sender::Agent && shows_menu && is_alone;
                    draft.phone_command = is_known.then_some(begins);
                }
                self.store_draft(instance);
            } else if let Some(draft) = self.drafts.lock().unwrap().get_mut(instance) {
                draft.phone_command = None;
            }
        }
        outcome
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

/// An agent that was just started.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Start {
    provider: axon_proto::v1::ProviderId,
    pid: u32,
    stamp: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct GateMeta {
    has_draft: bool,
    state_known: bool,
    /// Just started, shows its input box, and nothing was sent to it yet.
    unused: bool,
    /// Has not reported anything, but has shown its input box for a while and
    /// draws nothing.
    settled: bool,
    /// The same, but the stored status says that a turn is under way.
    only_for_user: bool,
    /// The stored status says that it waits for the user.
    waits: bool,
    starting: bool,
    /// It shows its input box, but does not do yet what it was started with.
    sets_up: Option<Start>,
    /// The user wants the message sent now.
    forced: bool,
    /// But somebody has typed text that must not go along.
    keeps_draft: bool,
    /// The terminal shows that a menu has the keyboard.
    menu_open: bool,
    /// Nothing tells whether a menu has the keyboard. Only used for messages
    /// that are forced.
    menu_unknown: bool,
    /// A command or a key has opened something over the box, as far as is known.
    covered: bool,
    /// The stored status says so, but nobody has reported it since the daemon
    /// started.
    maybe_running: bool,
    /// A command from here may have opened one. The others wait for that too.
    maybe_menu: bool,
    /// What the agent has noted about itself.
    own: Option<OwnStatus>,
    /// It has noted for a while that it rests, and nothing was reported since.
    rests: bool,
    /// It has noted that it works, and nothing was reported since.
    works: bool,
    /// No turn is under way for all that is known.
    idle: bool,
    /// Its hooks work, so they tell of a request.
    has_hooks: bool,
    /// If a menu is open, then a command from the phone has opened it, and
    /// nothing was pressed in the terminal since.
    own_menu: bool,
    takes_input: bool,
    dialog_open: bool,
    /// It was answered, but may still be there.
    dialog_closing: bool,
}

/// What the agent itself last reported. `starting` means that it has not
/// taken over its terminal yet.
fn agent_state(
    record: Option<&SessionRecord>,
    starting: bool,
    meta: GateMeta,
    draft_policy: DraftPolicy,
) -> GateState {
    // Nothing else can tell that this is over.
    if !meta.rests && record.is_some_and(|r| r.session.status == SessionStatus::Waiting) {
        return GateState::Waiting;
    }
    if meta.menu_open {
        return match draft_policy {
            // New messages wait in the queue until it is closed.
            DraftPolicy::DeferToRunning => GateState::Running,
            _ => GateState::Waiting,
        };
    }
    let reported = match record {
        Some(r) if meta.state_known => match r.session.status {
            _ if starting && draft_policy == DraftPolicy::DeferToRunning => GateState::Running,
            _ if starting => GateState::Unknown,
            _ if meta.rests => GateState::Idle,
            _ if meta.works || !r.state_known && meta.own == Some(OwnStatus::Busy) => {
                GateState::Running
            }
            // Without a report the stored status is only a guess.
            SessionStatus::Running if r.state_known => GateState::Running,
            _ => GateState::Idle,
        },
        _ => GateState::Unknown,
    };
    if meta.forced && record.is_some() {
        return match reported {
            _ if meta.menu_unknown || meta.keeps_draft => GateState::Unknown,
            GateState::Unknown if !starting => GateState::Idle,
            reported => reported,
        };
    }
    match draft_policy {
        // Wait in the queue until the agent reports, or the box is empty.
        DraftPolicy::DeferToRunning
            if meta.has_draft || meta.maybe_menu || reported == GateState::Unknown =>
        {
            GateState::Running
        }
        DraftPolicy::BlockPaste if meta.has_draft || meta.maybe_menu => GateState::Unknown,
        _ => reported,
    }
}

/// Who owns the terminal: evidence source, run and a transient child.
fn classify(rows: &[ProcessInfo]) -> (&'static str, Option<String>, Option<TransientBusy>) {
    let run = |agent: DetectResult| format!("{:?}-{}", agent.provider_id, agent.pid);
    match foreground(rows) {
        Foreground::Unknown => ("process", None, None),
        Foreground::Shell => ("shell", None, None),
        Foreground::Agent(agent) => ("process", Some(run(agent)), None),
        Foreground::Busy(agent) => (
            "process",
            None,
            Some(TransientBusy {
                run_id: run(agent),
                state: GateState::Unknown,
            }),
        ),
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
            modes: None,
        }
    }
    #[test]
    fn shell_and_unverified_jobs_never_grant_admission() {
        assert_eq!(classify(&[]).1, None);
        assert_eq!(classify(&[process("bash")]).0, "shell");
        for stat in ["T+", "S", "Z+"] {
            let mut stopped = process("codex");
            stopped.stat = stat.into();
            assert_eq!(classify(&[stopped]).1, None);
        }
        assert_eq!(classify(&[process("bash")]).0, "shell");
        assert_eq!(classify(&[process("cat")]).1, None);
        for cmd in ["vim", "bash", "cargo"] {
            let mut child = process(cmd);
            child.ppid = 7;
            child.pid = 8;
            assert_eq!(classify(&[process("codex"), child]).1, None);
        }
        let mut cat = process("cat");
        cat.args = "cat transcript".into();
        assert_eq!(classify(&[cat]).1, None);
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
            assert_eq!(classify(&[wrapper]).1, None, "{args}");
        }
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

    #[tokio::test(start_paused = true)]
    async fn settle_busy_recovers_after_transient_statusline_child() {
        let mut calls = 0usize;
        let samples = std::collections::VecDeque::from([
            (
                observation(Unknown, "process", None),
                Some(TransientBusy {
                    run_id: "Agy-7:run1".into(),
                    state: Idle,
                }),
            ),
            (
                observation(Unknown, "process", None),
                Some(TransientBusy {
                    run_id: "Agy-7:run1".into(),
                    state: Idle,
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
                    && busy.is_some_and(|b| b.run_id == "Agy-7:run1" && b.state != Waiting)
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
                        state: Waiting,
                    }),
                ),
            ),
            (
                "run_mismatch",
                (
                    observation(Unknown, "process", None),
                    Some(TransientBusy {
                        run_id: "Agy-9:run2".into(),
                        state: Idle,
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
                        && busy.is_some_and(|b| b.run_id == "Agy-7:run1" && b.state != Waiting)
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
                        state: Idle,
                    }),
                ))
            },
            |gate, busy| {
                gate.state == Unknown
                    && busy.is_some_and(|b| b.run_id == "Agy-7:run1" && b.state != Waiting)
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
                            && b.state != Waiting
                            && (b.state != Running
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
                        state: Running,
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
                    state: Running,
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
        let (source, run_id, busy) = classify(&[agy.clone(), statusline]);
        assert_eq!(source, "process");
        assert_eq!(run_id.as_deref(), Some("Agy-7"));
        assert_eq!(busy, None);

        for holds in [Some(true), None] {
            let mut vim = process("vim");
            vim.pid = 9;
            vim.ppid = 7;
            vim.holds_tty = holds;
            let (_, run_id, busy) = classify(&[agy.clone(), vim]);
            assert_eq!(run_id, None, "holds={holds:?}");
            assert!(busy.is_some(), "holds={holds:?}");
        }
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
    fn only_a_foreground_agent_gets_a_run() {
        let mut jobs = [process("sh"), process("codex")];
        jobs[1].pid = 8;
        assert_eq!(classify(&jobs), ("process", None, None));
        jobs[1].ppid = 7;
        assert_eq!(classify(&jobs), ("process", Some("Codex-8".into()), None));
        jobs[1].tty = "pts/2".into();
        assert_eq!(classify(&jobs), ("shell", None, None));

        for name in ["antigravity", "claude", "codex-linux", "pi", "opencode"] {
            assert!(classify(&[process(name)]).1.is_some(), "{name}");
        }
        let mut batch = process("pi");
        batch.args = "pi --print something".into();
        assert_eq!(classify(&[batch]).1, None);

        let mut child = process("jq");
        child.pid = 8;
        child.ppid = 7;
        let busy = TransientBusy {
            run_id: "Agy-7".into(),
            state: Unknown,
        };
        assert_eq!(
            classify(&[process("agy"), child]),
            ("process", None, Some(busy))
        );
    }

    #[test]
    fn state_comes_from_the_agent_and_drafts_hold_messages_back() {
        use DraftPolicy::*;
        use axon_proto::v1::SessionStatus as S;
        let mut record = crate::runtime::fixture();
        let known = |has_draft| GateMeta {
            has_draft,
            state_known: true,
            takes_input: false,
            ..Default::default()
        };
        for (status, starting, draft, expected) in [
            // [admission, before the paste, before Enter]
            (S::Idle, false, false, [Idle, Idle, Idle]),
            (S::Running, false, false, [Running, Running, Running]),
            (S::Waiting, false, false, [Waiting, Waiting, Waiting]),
            (S::Idle, true, false, [Running, Unknown, Unknown]),
            (S::Idle, false, true, [Running, Unknown, Idle]),
            (S::Running, false, true, [Running, Unknown, Running]),
            (S::Waiting, false, true, [Waiting, Waiting, Waiting]),
        ] {
            record.session.status = status;
            record.state_known = true;
            let states = [DeferToRunning, BlockPaste, Ignore]
                .map(|p| agent_state(Some(&record), starting, known(draft), p));
            assert_eq!(states, expected, "{status:?} {starting} {draft}");
        }
        // Without a report the stored status is only a default.
        record.session.status = S::Idle;
        record.state_known = false;
        for record in [Some(&record), None] {
            let states = [DeferToRunning, BlockPaste, Ignore]
                .map(|p| agent_state(record, false, GateMeta::default(), p));
            assert_eq!(states, [Running, Unknown, Unknown]);
        }
    }

    #[tokio::test]
    async fn cut_in_submits_to_a_running_agent_but_never_behind_a_draft() -> anyhow::Result<()> {
        use DispatchDeliveryMode::{CutIn, Interrupt, Safe};
        use axon_proto::v1::SessionStatus as S;
        let f = crate::agent_fixture::AgentFixture::new().await?;
        let (key, id) = (&f.pane.pane_key, &f.pane.instance_id);
        // What the screen says must not matter.
        f.draw("Do you want to proceed? (esc to interrupt)\n❯ not a draft\n")
            .await?;
        f.report(S::Running)?;
        let gate = f.mesh.gate_settled(key, id, Sender::User).await;
        assert_eq!(gate.state, Running);

        f.keys("my unsent text").await?;
        for mode in [CutIn, Interrupt] {
            let outcome = f
                .mesh
                .inject(key, &gate, "early", mode, Sender::Agent)
                .await;
            assert_eq!(outcome, WriteOutcome::ZeroWritten, "{mode:?}");
        }
        assert_eq!(f.received().await?, "");

        f.keys("\r").await?;
        assert_eq!(
            f.mesh
                .inject(key, &gate, "early", Safe, Sender::Agent)
                .await,
            WriteOutcome::ZeroWritten
        );
        assert_eq!(
            f.mesh.inject(key, &gate, "now", CutIn, Sender::Agent).await,
            WriteOutcome::Delivered
        );
        assert_eq!(f.received().await?, "\x1b[200~now\x1b[201~\r");

        f.report(S::Waiting)?;
        let waiting = f.mesh.gate_settled(key, id, Sender::User).await;
        assert_eq!(waiting.state, Waiting);
        assert_eq!(
            f.mesh.inject(key, &gate, "no", CutIn, Sender::Agent).await,
            WriteOutcome::ZeroWritten
        );
        f.close().await;
        Ok(())
    }
}
