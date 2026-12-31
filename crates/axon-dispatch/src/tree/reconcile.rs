use std::collections::{HashMap, HashSet};

use axon_proto::v2::{
    DispatchRequest, PaneLifecycleState::*, SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION,
    ShimExitRecord, ShimHandshake,
};
use rusqlite::{Transaction, params};
use serde_json::json;

use super::{
    PaneInstance, WorkspaceTreeService, emit_lifecycle, instance_row, load_instance, load_window,
    retire_window, save_window,
};
use crate::{Error, Result, dispatch::recover_applying, emit};

/// Only use these actions after commit. In particular, never kill unknown
/// shims, acknowledge conflicting records, or infer death from a missing socket.
#[derive(Debug, Default)]
pub struct ReconcileReport {
    pub live: Vec<PaneInstance>,
    pub retry_close: Vec<PaneInstance>,
    pub ack_exits: Vec<ShimExitRecord>,
    pub reboot_exited: Vec<PaneInstance>,
    pub unverified: Vec<PaneInstance>,
    pub unmatched_handshakes: Vec<ShimHandshake>,
    pub unmatched_exits: Vec<ShimExitRecord>,
    pub recovered_applying: usize,
    pub recovered_in_flight: usize,
    pub recovered_unknown_dispatches: Vec<DispatchRequest>,
}

impl WorkspaceTreeService {
    /// Accept a mux-authenticated handshake. A concurrent close wins over
    /// successful launch, so callers must check for Closing on return.
    pub fn mark_live(&self, hello: &ShimHandshake) -> Result<PaneInstance> {
        self.store.write(|tx| {
            accept_handshake(tx, hello)?.ok_or(Error::Conflict("unmatched shim handshake"))
        })
    }

    /// Like `mark_live` for each of them. Returns which were accepted. Nearly
    /// always all of them are known, and then nothing is written.
    pub fn mark_all_live(&self, hellos: &[&ShimHandshake]) -> Result<Vec<bool>> {
        let known = self.store.read(|tx| {
            let mut known = Vec::with_capacity(hellos.len());
            for hello in hellos {
                known.push(match matching(tx, hello)? {
                    Some(pane) => (pane.control_gen == Some(hello.control_gen)).then_some(true),
                    None => Some(false),
                });
            }
            Ok(known)
        })?;
        Ok(hellos
            .iter()
            .zip(known)
            .map(|(hello, known)| known.unwrap_or_else(|| self.mark_live(hello).is_ok()))
            .collect())
    }

    /// Safe to ACK the mux record after success, including an exact replay.
    pub fn record_exit(&self, record: &ShimExitRecord) -> Result<()> {
        self.store.write(|tx| record_exit_in_tx(tx, record))
    }

    /// The end of a pane whose shim has not told of it. A persisted agent comes
    /// back, as after a restart of the machine, so what waits for it stays.
    pub fn record_lost(&self, record: &ShimExitRecord) -> Result<()> {
        self.store.write(|tx| {
            tx.execute(
                "UPDATE persisted_agents SET pending_restore=1,updated_at=unixepoch()
                 WHERE instance_id=? AND restore_failed=0 AND trim(native_session_id)<>''",
                [record.instance_id.as_str()],
            )?;
            if !accept_exit(tx, record, "")? {
                return Err(Error::Conflict("unmatched shim exit"));
            }
            Ok(())
        })
    }

    /// Run before delivery workers start. Contradictory evidence is quarantined
    /// per instance and cannot prevent recovery of unrelated in-flight writes.
    pub fn reconcile_startup(
        &self,
        live_handshakes: &[ShimHandshake],
        exit_records: &[ShimExitRecord],
    ) -> Result<ReconcileReport> {
        self.reconcile_startup_for_boot("", live_handshakes, exit_records)
    }

    /// Startup reconciliation with the current OS boot ID. Non-exited instances
    /// known to belong to a prior boot cannot still be alive and are retired
    /// with `host_rebooted`, while same-boot unverified instances remain intact.
    pub fn reconcile_startup_for_boot(
        &self,
        current_boot_id: &str,
        live_handshakes: &[ShimHandshake],
        exit_records: &[ShimExitRecord],
    ) -> Result<ReconcileReport> {
        let mut counts = HashMap::new();
        let mut live_by_pane = HashMap::new();
        for h in live_handshakes {
            *counts.entry(&h.instance_id).or_insert(0usize) += 1;
            *live_by_pane.entry(&h.pane_id).or_insert(0usize) += 1;
        }
        for exit in exit_records {
            *counts.entry(&exit.instance_id).or_insert(0usize) += 1;
        }
        self.store.write(|tx| {
            crate::prompts::recover_claims(tx)?;
            let (recovered_applying, recovered_unknown_dispatches) = recover_applying(tx)?;
            let mut report = ReconcileReport {
                recovered_applying,
                recovered_unknown_dispatches,
                ..Default::default()
            };
            // Removing a leaf can renumber surviving panes. Compute the actions
            // to return to the caller against the resulting layout.
            for exit in exit_records {
                if counts[&exit.instance_id] == 1 && accept_exit(tx, exit, current_boot_id)? {
                    report.ack_exits.push(exit.clone());
                } else {
                    report.unmatched_exits.push(exit.clone());
                }
            }
            crate::dispatch::retire_exited_instances(
                tx,
                current_boot_id,
                chrono::Utc::now().timestamp(),
            )?;
            let mut verified = HashSet::new();
            for h in live_handshakes {
                if counts[&h.instance_id] == 1
                    && live_by_pane[&h.pane_id] == 1
                    && let Some(pane) = accept_handshake(tx, h)?
                {
                    verified.insert(h.instance_id.clone());
                    if pane.lifecycle_state == Closing {
                        report.retry_close.push(pane);
                    } else {
                        report.live.push(pane);
                    }
                } else {
                    report.unmatched_handshakes.push(h.clone());
                }
            }
            let remaining: Vec<PaneInstance> = {
                let mut stmt = tx.prepare(
                    "SELECT * FROM pane_instances WHERE lifecycle_state <> 'exited' ORDER BY pane_id",
                )?;
                let mut rows = stmt.query([])?;
                let mut items = Vec::new();
                while let Some(row) = rows.next()? {
                    items.push(instance_row(row)?);
                }
                items
            };
            for pane in remaining {
                if verified.contains(&pane.instance_id) {
                    continue;
                }
                let prior_boot = !current_boot_id.is_empty()
                    && pane
                        .boot_id
                        .as_deref()
                        .is_some_and(|boot| !boot.is_empty() && boot != current_boot_id);
                if prior_boot {
                    let synthetic = ShimExitRecord {
                        pane_id: pane.pane_key.pane_id().to_owned(),
                        instance_id: pane.instance_id.clone(),
                        exit_code: None,
                        exit_reason: "host_rebooted".into(),
                        final_offset: 0,
                        exited_at: chrono::Utc::now(),
                    };
                    if accept_exit(tx, &synthetic, current_boot_id)? {
                        let exited = load_instance(tx, &pane.instance_id)?.unwrap_or(pane);
                        report.reboot_exited.push(exited);
                        continue;
                    }
                }
                report.unverified.push(pane);
            }
            report.recovered_in_flight = crate::watchdog::recover_in_flight(tx)?;
            crate::watchdog::close_answered(tx, self.store.owner())?;
            Ok(report)
        })
    }
}

pub(crate) fn record_exit_in_tx(tx: &Transaction<'_>, record: &ShimExitRecord) -> Result<()> {
    if !accept_exit(tx, record, "")? {
        return Err(Error::Conflict("unmatched shim exit"));
    }
    Ok(())
}

/// The instance that this handshake is of, unless they contradict each other.
fn matching(tx: &Transaction<'_>, h: &ShimHandshake) -> Result<Option<PaneInstance>> {
    if h.validate().is_err()
        || h.min_protocol_version > SHIM_PROTOCOL_MAX_VERSION
        || h.max_protocol_version < SHIM_PROTOCOL_VERSION
        || h.boot_id.is_empty()
        || h.child_pid <= 1
        || h.child_start_time == 0
        || i64::try_from(h.child_start_time).is_err()
        || i64::try_from(h.control_gen).is_err()
    {
        return Ok(None);
    }
    let Some(pane) = load_instance(tx, &h.instance_id)? else {
        return Ok(None);
    };
    if pane.pane_key.pane_id() != h.pane_id
        || pane.lifecycle_state == Exited
        || pane.boot_id.as_ref().is_some_and(|boot| boot != &h.boot_id)
        || pane.child_pid.is_some_and(|pid| pid != h.child_pid)
        || pane
            .child_start_time
            .is_some_and(|start| start != h.child_start_time)
        || pane
            .control_gen
            .is_some_and(|generation| generation > h.control_gen)
    {
        return Ok(None);
    }
    Ok(Some(pane))
}

fn accept_handshake(tx: &Transaction<'_>, h: &ShimHandshake) -> Result<Option<PaneInstance>> {
    let Some(pane) = matching(tx, h)? else {
        return Ok(None);
    };
    if pane.control_gen == Some(h.control_gen) {
        return Ok(Some(pane));
    }
    tx.execute("UPDATE pane_instances SET boot_id=?1,child_pid=?2,child_start_time=?3,control_gen=?4,
                lifecycle_state=CASE WHEN lifecycle_state='creating' THEN 'live' ELSE lifecycle_state END,
                updated_at=unixepoch() WHERE instance_id=?5",
               params![h.boot_id,h.child_pid,h.child_start_time,h.control_gen,h.instance_id.as_str()])?;
    let updated = load_instance(tx, &h.instance_id)?.ok_or(Error::NotFound)?;
    emit_lifecycle(tx, &updated)?;
    Ok(Some(updated))
}

fn accept_exit(tx: &Transaction<'_>, exit: &ShimExitRecord, current_boot_id: &str) -> Result<bool> {
    let Some(pane) = load_instance(tx, &exit.instance_id)? else {
        return Ok(false);
    };
    if pane.pane_key.pane_id() != exit.pane_id || i64::try_from(exit.final_offset).is_err() {
        return Ok(false);
    }
    if pane.lifecycle_state == Exited {
        return Ok(pane.exit_code == exit.exit_code
            && pane.exit_reason.as_ref() == Some(&exit.exit_reason)
            && pane.final_offset == Some(exit.final_offset)
            && pane.exited_at == Some(exit.exited_at.timestamp()));
    }
    tx.execute(
        "UPDATE pane_instances SET lifecycle_state='exited',exit_code=?1,exit_reason=?2,
                final_offset=?3,exited_at=?4,updated_at=unixepoch() WHERE instance_id=?5",
        params![
            exit.exit_code,
            exit.exit_reason,
            exit.final_offset,
            exit.exited_at.timestamp(),
            exit.instance_id.as_str()
        ],
    )?;
    // Its window keeps the leaf, and what waits for it stays.
    if crate::sleep::accept_end(tx, &pane, exit)? {
        return Ok(true);
    }
    emit(
        tx,
        "pane.exited",
        json!({"paneKey":pane.pane_key,"instanceId":exit.instance_id,
        "exitCode":exit.exit_code,"reason":exit.exit_reason,"finalOffset":exit.final_offset}),
    )?;
    crate::dispatch::retire_exited_instance(
        tx,
        &pane.pane_key.to_string(),
        exit.instance_id.as_str(),
        current_boot_id,
        exit.exited_at.timestamp(),
    )?;

    // Explicit closes already detached the leaf. A spontaneous exit must also
    // update its current window, even if it was moved since the last handshake.
    if pane.lifecycle_state != Closing {
        match load_window(tx, &pane.window_id, None) {
            Ok(mut window) => {
                let tree = &mut window.summary.split_tree;
                if tree.remove(exit.pane_id.as_str()) {
                    save_window(tx, window)?;
                } else if tree.contains(exit.pane_id.as_str()) {
                    retire_window(tx, &window)?;
                } else {
                    return Err(Error::Conflict("missing pane in persisted window"));
                }
            }
            Err(Error::NotFound) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}
