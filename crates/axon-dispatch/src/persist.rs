//! Opt-in Agent persistence snapshots and reboot reconciliation.
use std::collections::{BTreeMap, HashSet};

use axon_proto::{
    address::PaneKey,
    v1::ProviderId,
    v2::{ShimExitRecord, ShimHandshake},
};
use rusqlite::{OptionalExtension, Row, Transaction, params};

use crate::{
    Error, Result, Store,
    read_state::{Change, MetaPatch},
    tree::PaneInstance,
};

pub(crate) const PANE_META_MIGRATION: &str = "
ALTER TABLE pane_meta ADD COLUMN persisted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE pane_meta ADD COLUMN persist_version INTEGER NOT NULL DEFAULT 0;
";

pub(crate) const SCHEMA: &str = "
CREATE TABLE persisted_agents (
    pane_key TEXT PRIMARY KEY NOT NULL,
    instance_id TEXT NOT NULL,
    boot_id TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL,
    session_name TEXT NOT NULL,
    window_id TEXT NOT NULL,
    window_name TEXT NOT NULL,
    window_index INTEGER NOT NULL,
    split_tree_json TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    pinned INTEGER NOT NULL DEFAULT 0,
    provider TEXT NOT NULL,
    native_session_id TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL DEFAULT '',
    pending_restore INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
) STRICT;
CREATE INDEX persisted_agents_pending
    ON persisted_agents(pending_restore, session_name, window_index);
";

pub(crate) const RESTORE_FAILURE_MIGRATION: &str = "
ALTER TABLE persisted_agents ADD COLUMN restored_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE persisted_agents ADD COLUMN restore_failed INTEGER NOT NULL DEFAULT 0;
";

pub(crate) const LAUNCH_CONFIG_MIGRATION: &str = "
ALTER TABLE persisted_agents ADD COLUMN launch_env_json TEXT NOT NULL DEFAULT '{}';
ALTER TABLE persisted_agents ADD COLUMN launch_args_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE persisted_agents ADD COLUMN restore_error TEXT NOT NULL DEFAULT '';
";

/// Window after reboot restore during which a non-zero exit is treated as a
/// fast restore failure (e.g. missing binary, unmounted dir, logged out) so
/// `persisted_agents` is preserved without infinite retry.
pub const FAST_RESTORE_FAIL_WINDOW_SECS: i64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitPersistOutcome {
    NotPersisted,
    Cleared,
    PreservedFailedRestore,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedAgentRow {
    pub pane_key: PaneKey,
    pub instance_id: String,
    pub boot_id: String,
    pub session_id: String,
    pub session_name: String,
    pub window_id: String,
    pub window_name: String,
    pub window_index: u32,
    pub split_tree_json: String,
    pub display_name: String,
    pub pinned: bool,
    pub provider: ProviderId,
    pub native_session_id: String,
    pub cwd: String,
    pub pending_restore: bool,
    pub updated_at: i64,
    pub restored_at: i64,
    pub restore_failed: bool,
    pub launch_env: BTreeMap<String, String>,
    pub launch_args: Vec<String>,
    pub restore_error: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconcilePersistReport {
    pub kept_live: usize,
    pub pending_restore: usize,
    pub without_conversation: usize,
    pub dropped_same_boot_exit: usize,
    pub adopted_restores: Vec<(PaneKey, String, PaneKey, axon_proto::address::InstanceId)>,
}

#[derive(Clone)]
pub struct PersistService(Store);

impl PersistService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    fn check(&self, key: &PaneKey) -> Result<()> {
        if key.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub fn upsert(&self, row: &PersistedAgentRow) -> Result<()> {
        self.check(&row.pane_key)?;
        self.0.write(|tx| upsert_in_tx(tx, row))
    }

    pub fn list(&self) -> Result<Vec<PersistedAgentRow>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                        window_id, window_name, window_index, split_tree_json,
                        display_name, pinned, provider, native_session_id, cwd,
                        pending_restore, updated_at, restored_at, restore_failed,
                        launch_env_json, launch_args_json, restore_error
                 FROM persisted_agents
                 ORDER BY pending_restore ASC, session_name ASC, window_index ASC, pane_key ASC",
            )?;
            stmt.query([])?.and_then(decode_row).collect()
        })
    }

    pub fn pending_restore(&self) -> Result<Vec<PersistedAgentRow>> {
        self.pending_restore_filtered(false)
    }

    pub fn pending_restore_filtered(&self, include_failed: bool) -> Result<Vec<PersistedAgentRow>> {
        self.0.read(|tx| {
            let sql = if include_failed {
                "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                        window_id, window_name, window_index, split_tree_json,
                        display_name, pinned, provider, native_session_id, cwd,
                        pending_restore, updated_at, restored_at, restore_failed,
                        launch_env_json, launch_args_json, restore_error
                 FROM persisted_agents
                 WHERE pending_restore = 1 OR restore_failed = 1
                 ORDER BY session_name ASC, window_index ASC, pane_key ASC"
            } else {
                "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                        window_id, window_name, window_index, split_tree_json,
                        display_name, pinned, provider, native_session_id, cwd,
                        pending_restore, updated_at, restored_at, restore_failed,
                        launch_env_json, launch_args_json, restore_error
                 FROM persisted_agents
                 WHERE pending_restore = 1
                 ORDER BY session_name ASC, window_index ASC, pane_key ASC"
            };
            let mut stmt = tx.prepare(sql)?;
            stmt.query([])?.and_then(decode_row).collect()
        })
    }

    pub fn get(&self, key: &PaneKey) -> Result<Option<PersistedAgentRow>> {
        self.check(key)?;
        self.0.read(|tx| {
            tx.query_row(
                "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                        window_id, window_name, window_index, split_tree_json,
                        display_name, pinned, provider, native_session_id, cwd,
                        pending_restore, updated_at, restored_at, restore_failed,
                        launch_env_json, launch_args_json, restore_error
                 FROM persisted_agents
                 WHERE pane_key = ?1",
                [key.to_string()],
                |r| decode_row(r).map_err(|_| rusqlite::Error::InvalidQuery),
            )
            .optional()
            .map_err(Into::into)
        })
    }

    pub fn update_launch_config(
        &self,
        key: &PaneKey,
        instance_id: &str,
        provider: ProviderId,
        launch_env: &BTreeMap<String, String>,
        launch_args: &[String],
    ) -> Result<bool> {
        self.check(key)?;
        let env_json = serde_json::to_string(launch_env)?;
        let args_json = serde_json::to_string(launch_args)?;
        self.0.write(|tx| {
            let changed = tx.execute(
                "UPDATE persisted_agents
                 SET launch_env_json = ?4,
                     launch_args_json = ?5,
                     updated_at = unixepoch()
                 WHERE pane_key = ?1
                   AND instance_id = ?2
                   AND provider = ?3
                   AND pending_restore = 0",
                params![
                    key.to_string(),
                    instance_id,
                    provider_str(provider),
                    env_json,
                    args_json
                ],
            )?;
            Ok(changed > 0)
        })
    }

    /// Clear persistence for a pane being intentionally closed (kill / close_split).
    pub fn clear_for_pane(&self, key: &PaneKey) -> Result<bool> {
        self.check(key)?;
        self.0.write(|tx| clear_for_pane_in_tx(tx, key))
    }

    /// Mark a persisted agent whose restore spawn failed as `restore_failed = 1`
    /// and `pending_restore = 0` on `current_boot_id` so subsequent same-boot
    /// daemon restarts do not loop forever while manual retry or a future reboot
    /// remains possible.
    pub fn mark_restore_failed(
        &self,
        key: &PaneKey,
        current_boot_id: &str,
        reason: &str,
    ) -> Result<()> {
        self.check(key)?;
        let err = reason.trim();
        self.0.write(|tx| {
            tx.execute(
                "UPDATE persisted_agents
                 SET restore_failed = 1,
                     pending_restore = 0,
                     restore_error = ?3,
                     boot_id = CASE WHEN ?2 <> '' THEN ?2 ELSE boot_id END,
                     updated_at = unixepoch()
                 WHERE pane_key = ?1",
                params![key.to_string(), current_boot_id, err],
            )?;
            Ok(())
        })
    }

    /// Clear persistence for a pane that exited cleanly during normal same-boot runtime.
    pub fn delete_for_instance(&self, instance_id: &str) -> Result<bool> {
        self.0.write(|tx| {
            let key_raw: Option<String> = tx
                .query_row(
                    "SELECT pane_key FROM persisted_agents WHERE instance_id=?1 AND pending_restore=0",
                    [instance_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(key_raw) = key_raw else {
                return Ok(false);
            };
            let key: PaneKey = key_raw.parse()?;
            clear_for_pane_in_tx(tx, &key)
        })
    }

    /// Handle a runtime shim exit for a persisted agent. If the pane was just
    /// restored and exited non-zero within `FAST_RESTORE_FAIL_WINDOW_SECS`,
    /// preserve the record with `restore_failed=1, pending_restore=0` instead
    /// of deleting it (avoiding data loss while preventing infinite retries).
    #[cfg(test)]
    pub(crate) fn handle_instance_exit(&self, exit: &ShimExitRecord) -> Result<ExitPersistOutcome> {
        self.0.write(|tx| instance_exit_in_tx(tx, exit))
    }

    /// The end of a pane, and what it means for the agent in it, at once. Otherwise
    /// its session would still be there for a moment.
    pub fn record_exit(&self, exit: &ShimExitRecord) -> Result<ExitPersistOutcome> {
        self.0.write(|tx| {
            crate::tree::record_exit_in_tx(tx, exit)?;
            instance_exit_in_tx(tx, exit)
        })
    }

    /// Delete a persisted agent record by pane key (for `DELETE /v1/persisted/{key}`).
    pub fn delete_by_key(&self, key: &PaneKey) -> Result<bool> {
        self.check(key)?;
        self.0.write(|tx| clear_for_pane_in_tx(tx, key))
    }

    /// Reconcile persisted agents right after daemon startup shim reconciliation.
    ///
    /// Rules:
    /// - If the shim is still live (`live`), keep `pending_restore = 0`.
    /// - If the shim exited cleanly on the SAME boot (`boot_id == current_boot_id`
    ///   and present in `ack_exits`), drop the persisted record (user closed it).
    /// - Otherwise (machine rebooted `boot_id != current_boot_id` even if OS sent
    ///   `SIGTERM`, or shim disappeared unverified):
    ///   - If `native_session_id` is empty, there is nothing to resume: say so.
    ///   - Else mark `pending_restore = 1` for auto-restore.
    pub fn reconcile_startup(
        &self,
        current_boot_id: &str,
        live: &[ShimHandshake],
        ack_exits: &[ShimExitRecord],
        unverified: &[PaneInstance],
    ) -> Result<ReconcilePersistReport> {
        let live_ids: HashSet<&str> = live.iter().map(|h| h.instance_id.as_str()).collect();
        let live_by_pane_id: std::collections::HashMap<&str, &ShimHandshake> = live
            .iter()
            .filter(|h| current_boot_id.is_empty() || h.boot_id == current_boot_id)
            .map(|h| (h.pane_id.as_str(), h))
            .collect();
        let unverified_ids: HashSet<&str> =
            unverified.iter().map(|p| p.instance_id.as_str()).collect();
        let exit_by_id: std::collections::HashMap<&str, &ShimExitRecord> = ack_exits
            .iter()
            .map(|e| (e.instance_id.as_str(), e))
            .collect();
        self.0.write(|tx| {
            let rows: Vec<PersistedAgentRow> = {
                let mut stmt = tx.prepare(
                    "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                            window_id, window_name, window_index, split_tree_json,
                            display_name, pinned, provider, native_session_id, cwd,
                            pending_restore, updated_at, restored_at, restore_failed,
                            launch_env_json, launch_args_json, restore_error
                     FROM persisted_agents",
                )?;
                stmt.query([])?
                    .and_then(decode_row)
                    .collect::<Result<Vec<_>>>()?
            };
            let mut report = ReconcilePersistReport::default();
            for row in rows {
                // It stays asleep. Waking it brings it back.
                if crate::sleep::is_of(tx, &row.pane_key.to_string(), &row.instance_id)? {
                    report.kept_live += 1;
                    continue;
                }
                if row.pending_restore {
                    if live_ids.contains(row.instance_id.as_str()) {
                        tx.execute(
                            "UPDATE persisted_agents
                             SET pending_restore=0, restore_failed=0, restore_error='', updated_at=unixepoch()
                             WHERE pane_key=?1",
                            [row.pane_key.to_string()],
                        )?;
                        report.kept_live += 1;
                        continue;
                    }
                    if let Some(h) = live_by_pane_id.get(row.pane_key.pane_id()) {
                        let live_meta: Option<(String, String, String, String, String, u32, String)> = tx
                            .query_row(
                                "SELECT p.pane_key, w.session_id, s.name, w.window_id, w.window_name,
                                        w.window_index, w.split_tree_json
                                 FROM pane_instances p
                                 JOIN windows w ON w.window_id = p.window_id
                                 JOIN workspace_sessions s ON s.session_id = w.session_id
                                 WHERE p.instance_id = ?1 AND p.lifecycle_state <> 'exited'",
                                [h.instance_id.as_str()],
                                |r| {
                                    Ok((
                                        r.get(0)?,
                                        r.get(1)?,
                                        r.get(2)?,
                                        r.get(3)?,
                                        r.get(4)?,
                                        r.get(5)?,
                                        r.get(6)?,
                                    ))
                                },
                            )
                            .optional()?;
                        if let Some((
                            pane_key_raw,
                            session_id,
                            session_name,
                            window_id,
                            window_name,
                            window_index,
                            split_tree_json,
                        )) = live_meta
                        {
                            let new_pane_key: PaneKey = pane_key_raw.parse()?;
                            let mut new_row = row.clone();
                            new_row.pane_key = new_pane_key.clone();
                            new_row.instance_id = h.instance_id.as_str().to_owned();
                            new_row.boot_id = if current_boot_id.is_empty() {
                                h.boot_id.clone()
                            } else {
                                current_boot_id.to_owned()
                            };
                            new_row.session_id = session_id;
                            new_row.session_name = session_name;
                            new_row.window_id = window_id;
                            new_row.window_name = window_name;
                            new_row.window_index = window_index;
                            new_row.split_tree_json = split_tree_json;
                            new_row.pending_restore = false;
                            new_row.restored_at = chrono::Utc::now().timestamp();
                            new_row.restore_failed = false;
                            new_row.restore_error.clear();
                            complete_restore_in_tx(tx, &row.pane_key, &new_row)?;
                            report.adopted_restores.push((
                                row.pane_key.clone(),
                                row.instance_id.clone(),
                                new_pane_key,
                                h.instance_id.clone(),
                            ));
                            report.kept_live += 1;
                            continue;
                        }
                    }
                    if row.native_session_id.trim().is_empty() {
                        without_conversation(tx, &row.pane_key)?;
                        report.without_conversation += 1;
                        continue;
                    }
                    report.pending_restore += 1;
                    continue;
                }
                if row.restore_failed {
                    // On a new machine reboot, allow a fresh restore attempt;
                    // on the same boot, keep restore_failed=1 so daemon restarts
                    // never infinite-retry.
                    if !current_boot_id.is_empty()
                        && row.boot_id != current_boot_id
                        && !row.native_session_id.trim().is_empty()
                    {
                        tx.execute(
                            "UPDATE persisted_agents
                             SET restore_failed=0, pending_restore=1, restore_error='', updated_at=unixepoch()
                             WHERE pane_key=?1",
                            [row.pane_key.to_string()],
                        )?;
                        report.pending_restore += 1;
                    }
                    continue;
                }
                if live_ids.contains(row.instance_id.as_str())
                    || (!current_boot_id.is_empty()
                        && row.boot_id == current_boot_id
                        && unverified_ids.contains(row.instance_id.as_str()))
                {
                    if row.boot_id.is_empty() && !current_boot_id.is_empty() {
                        tx.execute(
                            "UPDATE persisted_agents SET boot_id=?1, updated_at=unixepoch() WHERE pane_key=?2",
                            params![current_boot_id, row.pane_key.to_string()],
                        )?;
                    }
                    report.kept_live += 1;
                    continue;
                }
                let same_boot_exit = if !current_boot_id.is_empty() && row.boot_id == current_boot_id {
                    exit_by_id.get(row.instance_id.as_str()).copied()
                } else {
                    None
                };
                if let Some(exit) = same_boot_exit {
                    if is_fast_restore_failure(&row, exit) {
                        let reason = fast_restore_exit_reason(exit);
                        tx.execute(
                            "UPDATE persisted_agents
                             SET restore_failed=1, pending_restore=0, restore_error=?2, updated_at=unixepoch()
                             WHERE pane_key=?1",
                            params![row.pane_key.to_string(), reason],
                        )?;
                    } else {
                        clear_for_pane_in_tx(tx, &row.pane_key)?;
                        report.dropped_same_boot_exit += 1;
                    }
                    continue;
                }
                if row.native_session_id.trim().is_empty() {
                    without_conversation(tx, &row.pane_key)?;
                    report.without_conversation += 1;
                    continue;
                }
                tx.execute(
                    "UPDATE persisted_agents SET pending_restore=1, updated_at=unixepoch() WHERE pane_key=?1",
                    [row.pane_key.to_string()],
                )?;
                report.pending_restore += 1;
            }
            Ok(report)
        })
    }

    /// Retire dead previous-boot pane instances for a window that is being restored
    /// so old ghost panes do not linger beside the restored window.
    pub fn retire_previous_boot_window(
        &self,
        window_id: &str,
        current_boot_id: &str,
    ) -> Result<()> {
        self.0.write(|tx| {
            tx.execute(
                "UPDATE pane_instances
                 SET lifecycle_state='exited', exit_reason='reboot_restore',
                     exited_at=unixepoch(), updated_at=unixepoch()
                 WHERE window_id=?1 AND lifecycle_state <> 'exited'
                   AND (boot_id IS NULL OR boot_id <> ?2)",
                params![window_id, current_boot_id],
            )?;
            crate::dispatch::retire_exited_instances(
                tx,
                current_boot_id,
                chrono::Utc::now().timestamp(),
            )?;
            let remaining: i64 = tx.query_row(
                "SELECT (SELECT count(*) FROM pane_instances
                         WHERE window_id=?1 AND lifecycle_state <> 'exited')
                      + (SELECT count(*) FROM sleeping_agents WHERE window_id=?1)",
                [window_id],
                |r| r.get(0),
            )?;
            if remaining == 0 {
                let closed: Option<String> = tx
                    .query_row(
                        "UPDATE windows SET closed_at=unixepoch(), revision=revision+1
                         WHERE window_id=?1 AND closed_at IS NULL RETURNING session_id",
                        [window_id],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(session) = closed {
                    crate::tree::tell_if_closed(tx, &session)?;
                }
            }
            Ok(())
        })
    }

    /// Atomically transfer persistence from a restored previous-boot pane key to
    /// the newly spawned pane key, restore its `pane_meta` (`pinned`, `display_name`,
    /// `persisted = true`), and migrate any unclosed dispatches, outbox notifications,
    /// queued deliveries, and watchdog bindings to the restored pane key/instance.
    pub fn complete_restore(
        &self,
        old_pane_key: &PaneKey,
        new_row: &PersistedAgentRow,
    ) -> Result<()> {
        self.check(&new_row.pane_key)?;
        self.0
            .write(|tx| complete_restore_in_tx(tx, old_pane_key, new_row))
    }
}

fn instance_exit_in_tx(tx: &Transaction<'_>, exit: &ShimExitRecord) -> Result<ExitPersistOutcome> {
    let row = tx
        .query_row(
            "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                    window_id, window_name, window_index, split_tree_json,
                    display_name, pinned, provider, native_session_id, cwd,
                    pending_restore, updated_at, restored_at, restore_failed,
                    launch_env_json, launch_args_json, restore_error
             FROM persisted_agents
             WHERE instance_id=?1 AND pending_restore=0",
            [exit.instance_id.as_str()],
            |r| Ok(decode_row(r)),
        )
        .optional()?;
    let row = match row {
        None => return Ok(ExitPersistOutcome::NotPersisted),
        Some(Ok(row)) => row,
        // Nobody could restore it, and it must not keep the pane either.
        Some(Err(_)) => {
            let session: String = tx.query_row(
                "DELETE FROM persisted_agents WHERE instance_id=?1 AND pending_restore=0
                 RETURNING session_id",
                [exit.instance_id.as_str()],
                |r| r.get(0),
            )?;
            crate::tree::tell_if_closed(tx, &session)?;
            return Ok(ExitPersistOutcome::Cleared);
        }
    };
    // It sleeps, or did not wake up. Its pane is still there.
    if crate::sleep::is_of(tx, &row.pane_key.to_string(), &row.instance_id)? {
        return Ok(ExitPersistOutcome::NotPersisted);
    }
    if is_fast_restore_failure(&row, exit) {
        let reason = fast_restore_exit_reason(exit);
        tx.execute(
            "UPDATE persisted_agents
             SET restore_failed=1, pending_restore=0, restore_error=?2, updated_at=unixepoch()
             WHERE pane_key=?1",
            params![row.pane_key.to_string(), reason],
        )?;
        return Ok(ExitPersistOutcome::PreservedFailedRestore);
    }
    clear_for_pane_in_tx(tx, &row.pane_key)?;
    Ok(ExitPersistOutcome::Cleared)
}

/// It cannot come back. Whoever has persisted it expects to find it.
fn without_conversation(tx: &Transaction<'_>, key: &PaneKey) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET restore_failed=1, pending_restore=0, restore_error=?2, updated_at=unixepoch()
         WHERE pane_key=?1",
        params![key.to_string(), NO_CONVERSATION],
    )?;
    Ok(())
}

fn complete_restore_in_tx(
    tx: &Transaction<'_>,
    old_pane_key: &PaneKey,
    new_row: &PersistedAgentRow,
) -> Result<()> {
    let old_instance_id: Option<String> = tx
        .query_row(
            "SELECT instance_id FROM persisted_agents WHERE pane_key=?1",
            [old_pane_key.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    if old_pane_key != &new_row.pane_key {
        clear_for_pane_in_tx(tx, old_pane_key)?;
    }
    let mut restored_row = new_row.clone();
    if restored_row.restored_at == 0 {
        restored_row.restored_at = chrono::Utc::now().timestamp();
    }
    restored_row.restore_failed = false;
    restored_row.restore_error.clear();
    upsert_in_tx(tx, &restored_row)?;
    migrate_restored_pane_in_tx(
        tx,
        old_pane_key,
        old_instance_id.as_deref(),
        &new_row.pane_key,
        &new_row.instance_id,
    )?;
    let current = crate::read_state::load_in_tx(tx, &new_row.pane_key)?;
    let desired_name =
        (!new_row.display_name.trim().is_empty()).then(|| new_row.display_name.clone());
    let patch = MetaPatch {
        pinned: (new_row.pinned && !current.pinned).then_some(Change {
            expected_version: current.pin_version,
            value: true,
        }),
        custom_name: desired_name
            .filter(|name| current.custom_name.as_deref() != Some(name.as_str()))
            .map(|name| Change {
                expected_version: current.name_version,
                value: Some(name),
            }),
        persisted: (!current.persisted).then_some(Change {
            expected_version: current.persist_version,
            value: true,
        }),
    };
    if patch.pinned.is_some() || patch.custom_name.is_some() || patch.persisted.is_some() {
        crate::read_state::patch_in_tx(tx, &new_row.pane_key, patch)?;
    }
    Ok(())
}

fn migrate_restored_pane_in_tx(
    tx: &Transaction<'_>,
    old_pane_key: &PaneKey,
    old_instance_id: Option<&str>,
    new_pane_key: &PaneKey,
    new_instance_id: &str,
) -> Result<()> {
    let old_key = old_pane_key.to_string();
    let new_key = new_pane_key.to_string();

    // 1. Migrate target-side open dispatches (keep request_hash unchanged for idempotency).
    let target_rows: Vec<(String, String, String, Option<String>)> = {
        let mut stmt = tx.prepare(
            "SELECT dispatch_id, request_json, receipt_json, target_instance_id
             FROM dispatches
             WHERE watch_closed = 0
               AND (target_pane_key = ?1 OR (?2 IS NOT NULL AND target_instance_id = ?2))",
        )?;
        stmt.query_map(params![&old_key, old_instance_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (dispatch_id, req_raw, rec_raw, cur_inst) in target_rows {
        let mut req_v: serde_json::Value = serde_json::from_str(&req_raw)?;
        let mut rec_v: serde_json::Value = serde_json::from_str(&rec_raw)?;
        req_v["target"] = serde_json::json!(&new_key);
        let next_inst = match (cur_inst.as_deref(), old_instance_id) {
            (Some(cur), Some(old)) if cur == old => Some(new_instance_id.to_owned()),
            (Some(cur), None) if old_key != new_key => Some(cur.to_owned()),
            (None, _) => None,
            (Some(cur), _) => Some(cur.to_owned()),
        };
        if let Some(ref inst) = next_inst {
            rec_v["targetInstanceId"] = serde_json::json!(inst);
        }
        tx.execute(
            "UPDATE dispatches
             SET target_pane_key=?1, target_instance_id=?2,
                 request_json=?3, receipt_json=?4, updated_at=unixepoch()
             WHERE dispatch_id=?5",
            params![
                &new_key,
                next_inst.as_deref(),
                serde_json::to_string(&req_v)?,
                serde_json::to_string(&rec_v)?,
                &dispatch_id,
            ],
        )?;
        // Update pending watchdog_dedup alert paneKey if target key changed.
        if old_key != new_key {
            let alerts: Vec<(String, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT alert_kind, alert_json FROM watchdog_dedup
                     WHERE dispatch_id=?1 AND delivery_status NOT IN ('acked','failed')",
                )?;
                stmt.query_map([&dispatch_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for (kind, alert_raw) in alerts {
                if let Ok(mut alert_v) = serde_json::from_str::<serde_json::Value>(&alert_raw)
                    && alert_v["paneKey"].as_str() == Some(old_key.as_str())
                {
                    alert_v["paneKey"] = serde_json::json!(&new_key);
                    tx.execute(
                        "UPDATE watchdog_dedup SET alert_json=?1
                         WHERE dispatch_id=?2 AND alert_kind=?3",
                        params![serde_json::to_string(&alert_v)?, &dispatch_id, &kind],
                    )?;
                }
            }
        }
    }

    // 2. Migrate sender-side open dispatches and watchdog_state.sender_instance.
    let sender_rows: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT dispatch_id, request_json FROM dispatches
             WHERE watch_closed = 0 AND sender_pane_key = ?1",
        )?;
        stmt.query_map([&old_key], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (dispatch_id, req_raw) in sender_rows {
        if old_key != new_key {
            let mut req_v: serde_json::Value = serde_json::from_str(&req_raw)?;
            req_v["senderPaneKey"] = serde_json::json!(&new_key);
            tx.execute(
                "UPDATE dispatches SET sender_pane_key=?1, request_json=?2, updated_at=unixepoch()
                 WHERE dispatch_id=?3",
                params![&new_key, serde_json::to_string(&req_v)?, &dispatch_id],
            )?;
        }
        let state_raw: Option<String> = tx
            .query_row(
                "SELECT state_json FROM watchdog_state WHERE dispatch_id=?1",
                [&dispatch_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(raw) = state_raw
            && let Ok(mut state_v) = serde_json::from_str::<serde_json::Value>(&raw)
            && old_instance_id.is_none_or(|old| state_v["sender_instance"].as_str() == Some(old))
            && state_v["sender_instance"].is_string()
        {
            state_v["sender_instance"] = serde_json::json!(new_instance_id);
            tx.execute(
                "UPDATE watchdog_state SET state_json=?1 WHERE dispatch_id=?2",
                params![serde_json::to_string(&state_v)?, &dispatch_id],
            )?;
        }
    }

    // 3. Migrate pending reply_outbox notification targets, and the notes that
    // belong to the session file.
    if old_key != new_key {
        tx.execute(
            "UPDATE OR REPLACE agent_messages SET pane_key=?1 WHERE pane_key=?2",
            params![&new_key, &old_key],
        )?;
        tx.execute(
            "UPDATE reply_outbox SET notify_pane_key=?1, updated_at=unixepoch()
             WHERE notify_pane_key=?2 AND status='pending_owner'",
            params![&new_key, &old_key],
        )?;
    }

    // 4. Migrate queued delivery_queue items and paused_queues.
    if let Some(old_inst) = old_instance_id {
        tx.execute(
            "UPDATE delivery_queue SET pane_key=?1, instance_id=?2
             WHERE pane_key=?3 AND instance_id=?4 AND status='queued'",
            params![&new_key, new_instance_id, &old_key, old_inst],
        )?;
    }
    if old_key != new_key {
        let was_paused: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM paused_queues WHERE pane_key=?1)",
            [&old_key],
            |r| r.get(0),
        )?;
        if was_paused {
            tx.execute("INSERT OR IGNORE INTO paused_queues VALUES(?1)", [&new_key])?;
            tx.execute("DELETE FROM paused_queues WHERE pane_key=?1", [&old_key])?;
        }
    }

    // 5. The agent may have reported already, and there was nothing to take over
    // then. Otherwise its session takes the messages when it begins.
    let session = tx
        .query_row(
            "SELECT id, run_id FROM sessions WHERE active=1 AND pane_key=?1 AND instance_id=?2",
            [&new_key, new_instance_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    if let Some((id, run)) = session {
        crate::dispatch::adopt_prompts(tx, new_pane_key, new_instance_id, &id, &run)?;
    }
    Ok(())
}

pub(crate) fn upsert_in_tx(tx: &Transaction<'_>, row: &PersistedAgentRow) -> Result<()> {
    let launch_env_json = serde_json::to_string(&row.launch_env)?;
    let launch_args_json = serde_json::to_string(&row.launch_args)?;
    let before: Option<String> = tx
        .query_row(
            "SELECT session_id FROM persisted_agents WHERE pane_key=?",
            [row.pane_key.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    tx.execute(
        "INSERT INTO persisted_agents(
            pane_key, instance_id, boot_id, session_id, session_name,
            window_id, window_name, window_index, split_tree_json,
            display_name, pinned, provider, native_session_id, cwd,
            pending_restore, updated_at, restored_at, restore_failed,
            launch_env_json, launch_args_json, restore_error
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,unixepoch(),?16,?17,?18,?19,?20)
         ON CONFLICT(pane_key) DO UPDATE SET
            instance_id=excluded.instance_id,
            boot_id=excluded.boot_id,
            session_id=excluded.session_id,
            session_name=excluded.session_name,
            window_id=excluded.window_id,
            window_name=excluded.window_name,
            window_index=excluded.window_index,
            split_tree_json=excluded.split_tree_json,
            display_name=excluded.display_name,
            pinned=excluded.pinned,
            provider=excluded.provider,
            native_session_id=CASE
                WHEN excluded.native_session_id <> '' THEN excluded.native_session_id
                ELSE persisted_agents.native_session_id
            END,
            cwd=CASE
                WHEN excluded.cwd <> '' THEN excluded.cwd
                ELSE persisted_agents.cwd
            END,
            pending_restore=excluded.pending_restore,
            updated_at=excluded.updated_at,
            restored_at=excluded.restored_at,
            restore_failed=excluded.restore_failed,
            launch_env_json=excluded.launch_env_json,
            launch_args_json=excluded.launch_args_json,
            restore_error=excluded.restore_error",
        params![
            row.pane_key.to_string(),
            row.instance_id,
            row.boot_id,
            row.session_id,
            row.session_name,
            row.window_id,
            row.window_name,
            row.window_index,
            row.split_tree_json,
            row.display_name,
            row.pinned,
            provider_str(row.provider),
            row.native_session_id,
            row.cwd,
            row.pending_restore,
            row.restored_at,
            row.restore_failed,
            launch_env_json,
            launch_args_json,
            row.restore_error,
        ],
    )?;
    // It may have come back in another session of the same name.
    match before.filter(|id| *id != row.session_id) {
        Some(session) => crate::tree::tell_if_closed(tx, &session),
        None => Ok(()),
    }
}

pub const NO_CONVERSATION: &str =
    "it ended before its first turn, so there is no conversation to resume";

fn is_fast_restore_failure(row: &PersistedAgentRow, exit: &ShimExitRecord) -> bool {
    row.restored_at > 0
        && exit.exit_code != Some(0)
        && exit.exited_at.timestamp().saturating_sub(row.restored_at)
            <= FAST_RESTORE_FAIL_WINDOW_SECS
}

fn fast_restore_exit_reason(exit: &ShimExitRecord) -> String {
    match exit.exit_code {
        Some(code) => {
            if exit.exit_reason.is_empty() || exit.exit_reason == "exited" {
                format!(
                    "exited with code {code} within {FAST_RESTORE_FAIL_WINDOW_SECS}s of restore"
                )
            } else {
                format!(
                    "exited with code {code} ({}) within {FAST_RESTORE_FAIL_WINDOW_SECS}s of restore",
                    exit.exit_reason
                )
            }
        }
        None => {
            let reason = if exit.exit_reason.is_empty() {
                "unknown"
            } else {
                exit.exit_reason.as_str()
            };
            format!("terminated ({reason}) within {FAST_RESTORE_FAIL_WINDOW_SECS}s of restore")
        }
    }
}

pub(crate) fn clear_for_pane_in_tx(tx: &Transaction<'_>, key: &PaneKey) -> Result<bool> {
    let session: Option<String> = tx
        .query_row(
            "DELETE FROM persisted_agents WHERE pane_key=?1 RETURNING session_id",
            [key.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    let current = crate::read_state::load_in_tx(tx, key)?;
    if current.persisted {
        crate::read_state::patch_in_tx(
            tx,
            key,
            MetaPatch {
                persisted: Some(Change {
                    expected_version: current.persist_version,
                    value: false,
                }),
                ..Default::default()
            },
        )?;
    }
    if let Some(session) = &session {
        crate::tree::tell_if_closed(tx, session)?;
    }
    Ok(session.is_some())
}

pub(crate) fn sync_meta_in_tx(
    tx: &Transaction<'_>,
    key: &PaneKey,
    display_name: &str,
    pinned: bool,
    window_name: &str,
    session_name: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET display_name=?2,
             pinned=?3,
             window_name=CASE WHEN ?4 <> '' THEN ?4 ELSE window_name END,
             session_name=CASE WHEN ?5 <> '' THEN ?5 ELSE session_name END,
             updated_at=unixepoch()
         WHERE pane_key=?1 AND pending_restore=0",
        params![
            key.to_string(),
            display_name,
            pinned,
            window_name,
            session_name
        ],
    )?;
    Ok(())
}

pub(crate) fn sync_window_in_tx(
    tx: &Transaction<'_>,
    window_id: &str,
    window_name: &str,
    window_index: u32,
    split_tree_json: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET window_name=?2, window_index=?3, split_tree_json=?4, updated_at=unixepoch()
         WHERE window_id=?1 AND pending_restore=0",
        params![window_id, window_name, window_index, split_tree_json],
    )?;
    Ok(())
}

/// Follow a running pane into another window, so a reboot restores it there.
pub(crate) fn move_window_in_tx(
    tx: &Transaction<'_>,
    pane_id: &str,
    window_id: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET window_id=w.window_id, session_id=w.session_id, session_name=s.name,
             updated_at=unixepoch()
         FROM windows w JOIN workspace_sessions s USING(session_id)
         WHERE w.window_id=?2 AND persisted_agents.pending_restore=0
         AND persisted_agents.pane_key IN (SELECT pane_key FROM pane_instances
             WHERE pane_id=?1 AND lifecycle_state IN ('creating','live'))",
        params![pane_id, window_id],
    )?;
    Ok(())
}

pub(crate) fn sync_session_name_in_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    session_name: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET session_name=?2, updated_at=unixepoch()
         WHERE session_id=?1 AND pending_restore=0",
        params![session_id, session_name],
    )?;
    Ok(())
}

pub(crate) fn sync_session_info_in_tx(
    tx: &Transaction<'_>,
    pane_key: &str,
    instance_id: &str,
    provider: ProviderId,
    native_session_id: &str,
    has_file: bool,
    cwd: &str,
) -> Result<()> {
    // A conversation without a prompt cannot be resumed. Keep the one before.
    tx.execute(
        "UPDATE persisted_agents
         SET instance_id=?2,
             native_session_id=CASE
                 WHEN ?4 <> '' AND (?6 OR native_session_id='' OR provider<>?3) THEN ?4
                 ELSE native_session_id END,
             provider=?3,
             cwd=CASE WHEN ?5 <> '' THEN ?5 ELSE cwd END,
             updated_at=unixepoch()
         WHERE pane_key=?1 AND pending_restore=0",
        params![
            pane_key,
            instance_id,
            provider_str(provider),
            native_session_id,
            cwd,
            has_file
        ],
    )?;
    Ok(())
}

pub(crate) fn provider_str(p: ProviderId) -> &'static str {
    match p {
        ProviderId::Claude => "claude",
        ProviderId::Codex => "codex",
        ProviderId::Agy => "agy",
        ProviderId::Pi => "pi",
        ProviderId::OpenCode => "opencode",
    }
}

pub(crate) fn parse_provider(s: &str) -> Result<ProviderId> {
    match s {
        "claude" => Ok(ProviderId::Claude),
        "codex" => Ok(ProviderId::Codex),
        "agy" => Ok(ProviderId::Agy),
        "pi" => Ok(ProviderId::Pi),
        "opencode" => Ok(ProviderId::OpenCode),
        _ => Err(Error::Invalid("unknown persisted provider")),
    }
}

fn decode_row(r: &Row<'_>) -> Result<PersistedAgentRow> {
    let key_str: String = r.get(0)?;
    let provider_raw: String = r.get(11)?;
    let launch_env_raw: String = r.get(18)?;
    let launch_args_raw: String = r.get(19)?;
    let launch_env = serde_json::from_str(&launch_env_raw).unwrap_or_default();
    let launch_args = serde_json::from_str(&launch_args_raw).unwrap_or_default();
    Ok(PersistedAgentRow {
        pane_key: key_str.parse()?,
        instance_id: r.get(1)?,
        boot_id: r.get(2)?,
        session_id: r.get(3)?,
        session_name: r.get(4)?,
        window_id: r.get(5)?,
        window_name: r.get(6)?,
        window_index: r.get(7)?,
        split_tree_json: r.get(8)?,
        display_name: r.get(9)?,
        pinned: r.get(10)?,
        provider: parse_provider(&provider_raw)?,
        native_session_id: r.get(12)?,
        cwd: r.get(13)?,
        pending_restore: r.get(14)?,
        updated_at: r.get(15)?,
        restored_at: r.get(16)?,
        restore_failed: r.get(17)?,
        launch_env,
        launch_args,
        restore_error: r.get(20)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReadStateService, WorkspaceTreeService};
    use axon_proto::{
        layout::SplitTree,
        v2::{SHIM_PROTOCOL_VERSION, ShimExitRecord, ShimHandshake},
    };
    use chrono::Utc;

    fn sample_row(
        pane_key: &str,
        instance_id: &str,
        boot_id: &str,
        sid: &str,
    ) -> PersistedAgentRow {
        let key: PaneKey = pane_key.parse().unwrap();
        PersistedAgentRow {
            pane_key: key.clone(),
            instance_id: instance_id.into(),
            boot_id: boot_id.into(),
            session_id: "s1".into(),
            session_name: "demo".into(),
            window_id: "w1".into(),
            window_name: "win".into(),
            window_index: 0,
            split_tree_json: serde_json::to_string(&SplitTree::new(key.pane_id().to_owned()))
                .unwrap(),
            display_name: "my-agent".into(),
            pinned: true,
            provider: ProviderId::Agy,
            native_session_id: sid.into(),
            cwd: "/tmp".into(),
            pending_restore: false,
            updated_at: 0,
            restored_at: 0,
            restore_failed: false,
            launch_env: BTreeMap::new(),
            launch_args: Vec::new(),
            restore_error: String::new(),
        }
    }

    #[test]
    fn reconcile_distinguishes_live_same_boot_exit_empty_id_and_reboot() -> Result<()> {
        let store = Store::open(":memory:", "ffl")?;
        let persist = PersistService::new(store.clone());
        let read = ReadStateService::new(store.clone());

        let r_live = sample_row("ffl:p-live", "i-live", "boot-1", "sess-live");
        let r_same_exit = sample_row("ffl:p-exit", "i-exit", "boot-1", "sess-exit");
        let r_empty = sample_row("ffl:p-empty", "i-empty", "boot-0", "");
        let r_reboot_sigterm = sample_row("ffl:p-reboot", "i-reboot", "boot-0", "sess-reboot");
        for row in [&r_live, &r_same_exit, &r_empty, &r_reboot_sigterm] {
            persist.upsert(row)?;
            read.patch(
                &row.pane_key,
                MetaPatch {
                    persisted: Some(Change {
                        expected_version: 0,
                        value: true,
                    }),
                    ..Default::default()
                },
            )?;
        }

        let live = vec![ShimHandshake {
            pane_id: "p-live".into(),
            instance_id: "i-live".parse()?,
            boot_id: "boot-1".into(),
            child_pid: 123,
            child_start_time: 1,
            control_gen: 1,
            output_offset: 0,
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
        }];
        let ack_exits = vec![
            ShimExitRecord {
                pane_id: "p-exit".into(),
                instance_id: "i-exit".parse()?,
                exit_code: Some(0),
                exit_reason: "exited".into(),
                exited_at: Utc::now(),
                final_offset: 0,
            },
            // Even if OS SIGTERM wrote an exit record during shutdown on boot-0,
            // boot_id != boot-1 proves a reboot occurred and it must restore!
            ShimExitRecord {
                pane_id: "p-reboot".into(),
                instance_id: "i-reboot".parse()?,
                exit_code: None,
                exit_reason: "Terminated".into(),
                exited_at: Utc::now(),
                final_offset: 0,
            },
        ];

        let report = persist.reconcile_startup("boot-1", &live, &ack_exits, &[])?;
        assert_eq!(report.kept_live, 1);
        assert_eq!(report.dropped_same_boot_exit, 1);
        assert_eq!(report.without_conversation, 1);
        assert_eq!(report.pending_restore, 1);

        let pending = persist.pending_restore()?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].pane_key.to_string(), "ffl:p-reboot");
        assert!(!read.get(&r_same_exit.pane_key)?.persisted);
        let empty = persist.get(&r_empty.pane_key)?.unwrap();
        assert!(empty.restore_failed && empty.restore_error == NO_CONVERSATION);

        // Complete restore transfers metadata & persisted flag to new pane key.
        let tree = WorkspaceTreeService::new(store.clone());
        tree.create_session("s2", "demo")?;
        let new_pane = tree.create_window("s2", "w2", "win", "p-new")?;
        let mut new_row = sample_row(
            "ffl:p-new",
            new_pane.instance_id.as_str(),
            "boot-1",
            "sess-reboot",
        );
        new_row.session_id = "s2".into();
        new_row.window_id = "w2".into();
        persist.complete_restore(&r_reboot_sigterm.pane_key, &new_row)?;

        assert!(persist.pending_restore()?.is_empty());
        let new_meta = read.get(&new_pane.pane_key)?;
        assert!(new_meta.persisted);
        assert!(new_meta.pinned);
        assert_eq!(new_meta.custom_name.as_deref(), Some("my-agent"));
        assert!(!read.get(&r_reboot_sigterm.pane_key)?.persisted);
        Ok(())
    }

    #[test]
    fn complete_restore_migrates_open_dispatches_outbox_queue_and_watchdog_to_new_key() -> Result<()>
    {
        use crate::{
            DispatchService, OutboxService, WatchdogService, dispatch::WriteOutcome,
            tree::WorkspaceTreeService,
        };
        use axon_proto::v2::{
            ChannelAppendRequest, DispatchReceipt, DispatchRequest, DispatchStatus,
            GateObservation, GateState, SHIM_PROTOCOL_VERSION,
        };

        let store = Store::open(":memory:", "ffl")?;
        let tree = WorkspaceTreeService::new(store.clone());
        let persist = PersistService::new(store.clone());
        let dispatch = DispatchService::new(store.clone());
        let outbox = OutboxService::new(store.clone());
        let watchdog = WatchdogService::new(store.clone());

        tree.create_session("s1", "work")?;
        let old_pane = tree.create_window("s1", "w1", "agent", "p-old")?;
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "boot-0".into(),
            pane_id: "p-old".into(),
            instance_id: old_pane.instance_id.clone(),
            child_pid: 100,
            child_start_time: 10,
            output_offset: 0,
            control_gen: 1,
        })?;
        let old_row = sample_row(
            old_pane.pane_key.to_string().as_str(),
            old_pane.instance_id.as_str(),
            "boot-0",
            "sess-1",
        );
        persist.upsert(&old_row)?;

        let g_old = GateObservation {
            instance_id: old_pane.instance_id.clone(),
            run_id: Some("r1".into()),
            state: GateState::Idle,
            source: "hook".into(),
            observed_at: Utc::now(),
        };
        // 1. Target-side delivered dispatch + queued dispatch on old_pane.
        let d_target_delivered: DispatchRequest = serde_json::from_value(serde_json::json!({
            "dispatchId": "d-target-del",
            "target": old_pane.pane_key.to_string(),
            "round": 1,
            "channelId": "mini/ch1",
            "headline": "work",
            "senderNodeId": "mini",
            "senderPaneKey": "mini:p-lead"
        }))?;
        dispatch.submit(&d_target_delivered, Some(&g_old))?;
        let claim = dispatch.claim(&old_pane.pane_key, &g_old)?.unwrap();
        dispatch.finish(&claim, WriteOutcome::Delivered, 1000)?;

        let d_target_queued: DispatchRequest = serde_json::from_value(serde_json::json!({
            "dispatchId": "d-target-q",
            "target": old_pane.pane_key.to_string(),
            "round": 1,
            "channelId": "mini/ch2",
            "headline": "queued work",
            "senderNodeId": "mini",
            "senderPaneKey": "mini:p-lead"
        }))?;
        dispatch.submit(&d_target_queued, Some(&g_old))?;

        // 2. Sender-side remote dispatch + watchdog sender binding + reply_outbox pointing to old_pane.
        let d_sender: DispatchRequest = serde_json::from_value(serde_json::json!({
            "dispatchId": "d-sender",
            "target": "mini:p-worker",
            "round": 1,
            "channelId": "ffl/ch3",
            "headline": "remote work",
            "senderNodeId": "ffl",
            "senderPaneKey": old_pane.pane_key.to_string()
        }))?;
        dispatch.record_remote(
            &d_sender,
            &DispatchReceipt {
                dispatch_id: "d-sender".into(),
                status: DispatchStatus::Delivered,
                target_instance_id: Some("i-rem".parse()?),
                target_gate: Some(GateState::Idle),
                moves: 0,
            },
            1000,
        )?;
        watchdog.watch_sender("d-sender", &old_pane.instance_id)?;

        let report: ChannelAppendRequest = serde_json::from_value(serde_json::json!({
            "dispatchId": "d-sender",
            "round": 1,
            "sectionId": "sec-1",
            "kind": "report",
            "heading": "## Report",
            "body": "ok",
            "statusLine": "DONE: ok"
        }))?;
        outbox.enqueue(&"ffl/ch3".parse()?, &report, Some(&old_pane.pane_key), 1000)?;

        let messages = crate::AgentMessageService::new(store.clone());
        let task = crate::SentMessage {
            text: "a task".into(),
            sent_at: 1000,
            message: axon_proto::v1::AgentMessage {
                kind: axon_proto::v1::AgentMessageKind::Task,
                dispatch_id: "d-target-del".into(),
                sender: "mini:p-lead".into(),
            },
        };
        messages.note(&old_pane.pane_key, "d-target-del", &task)?;

        // Simulate reboot: reconcile_startup_for_boot retires old_pane as host_rebooted,
        // but MUST NOT discard queued delivery_queue items for this restorable persisted agent!
        let rec = tree.reconcile_startup_for_boot("boot-1", &[], &[])?;
        assert_eq!(rec.reboot_exited.len(), 1);
        assert_eq!(dispatch.pending(&old_pane.pane_key)?.len(), 1);
        assert_eq!(
            dispatch.receipt("d-target-q")?.status,
            DispatchStatus::Queued
        );

        // Restore into a DIFFERENT pane key `ffl:p-new` and fresh instance_id.
        let new_pane = tree.create_window("s1", "w2", "agent", "p-new")?;
        let mut new_row = sample_row(
            "ffl:p-new",
            new_pane.instance_id.as_str(),
            "boot-1",
            "sess-1",
        );
        new_row.session_id = "s1".into();
        new_row.window_id = "w2".into();
        persist.complete_restore(&old_pane.pane_key, &new_row)?;

        // Verify target-side dispatches migrated to new_pane + new instance_id.
        let (req_del, rec_del) = dispatch.lookup("d-target-del")?;
        assert_eq!(req_del.target, new_pane.pane_key);
        assert_eq!(
            rec_del.target_instance_id.as_ref(),
            Some(&new_pane.instance_id)
        );

        let (req_q, rec_q) = dispatch.lookup("d-target-q")?;
        assert_eq!(req_q.target, new_pane.pane_key);
        assert_eq!(
            rec_q.target_instance_id.as_ref(),
            Some(&new_pane.instance_id)
        );
        assert_eq!(dispatch.pending(&new_pane.pane_key)?.len(), 1);
        assert!(dispatch.pending(&old_pane.pane_key)?.is_empty());

        // Verify sender-side dispatch, watchdog sender_instance, and reply_outbox migrated!
        let (req_s, _) = dispatch.lookup("d-sender")?;
        assert_eq!(req_s.sender_pane_key.as_ref(), Some(&new_pane.pane_key));
        let due = outbox.due(1000, 10)?;
        assert_eq!(due[0].notify.as_ref(), Some(&new_pane.pane_key));
        let sender_inst: String = store.read(|tx| {
            let raw: String = tx.query_row(
                "SELECT state_json FROM watchdog_state WHERE dispatch_id='d-sender'",
                [],
                |r| r.get(0),
            )?;
            let v: serde_json::Value = serde_json::from_str(&raw)?;
            Ok(v["sender_instance"].as_str().unwrap_or("").to_owned())
        })?;
        assert_eq!(sender_inst, new_pane.instance_id.as_str());
        assert_eq!(messages.sent_to(&new_pane.pane_key.to_string())?, [task]);
        assert!(messages.sent_to(&old_pane.pane_key.to_string())?.is_empty());
        Ok(())
    }

    #[test]
    fn fast_nonzero_exit_after_restore_preserves_record_without_infinite_retry() -> Result<()> {
        let store = Store::open(":memory:", "ffl")?;
        let persist = PersistService::new(store.clone());
        let now = Utc::now();

        // 1. Freshly restored pane exiting with code 127 within 2s -> preserved with restore_failed=1.
        let mut r_fast_fail = sample_row("ffl:p-fail", "i-fail", "boot-1", "sess-fail");
        r_fast_fail.restored_at = now.timestamp();
        persist.upsert(&r_fast_fail)?;
        let outcome = persist.handle_instance_exit(&ShimExitRecord {
            pane_id: "p-fail".into(),
            instance_id: "i-fail".parse()?,
            exit_code: Some(127),
            exit_reason: "exited".into(),
            exited_at: now + chrono::Duration::seconds(2),
            final_offset: 0,
        })?;
        assert_eq!(outcome, ExitPersistOutcome::PreservedFailedRestore);
        let rows = persist.list()?;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].restore_failed);
        assert!(!rows[0].pending_restore);
        assert!(
            rows[0].restore_error.contains("code 127"),
            "expected exit code in restore_error, got: {:?}",
            rows[0].restore_error
        );
        // Auto-restore (include_failed=false) must NOT pick it up (no infinite retry).
        assert!(persist.pending_restore()?.is_empty());
        // Manual restore (include_failed=true) DOES pick it up.
        assert_eq!(persist.pending_restore_filtered(true)?.len(), 1);

        // Same-boot daemon restart must keep restore_failed=1 without auto-retry.
        let rep_same = persist.reconcile_startup("boot-1", &[], &[], &[])?;
        assert_eq!(rep_same.pending_restore, 0);
        assert!(persist.pending_restore()?.is_empty());

        // Next machine reboot (boot-2) resets restore_failed=0, pending_restore=1 and clears restore_error.
        let rep_reboot = persist.reconcile_startup("boot-2", &[], &[], &[])?;
        assert_eq!(rep_reboot.pending_restore, 1);
        let after_reboot = persist.pending_restore()?;
        assert_eq!(after_reboot.len(), 1);
        assert!(after_reboot[0].restore_error.is_empty());

        // 2. Freshly restored pane exiting cleanly (exit_code=0) within 2s -> deleted.
        let mut r_clean = sample_row("ffl:p-clean", "i-clean", "boot-1", "sess-clean");
        r_clean.restored_at = now.timestamp();
        persist.upsert(&r_clean)?;
        assert_eq!(
            persist.handle_instance_exit(&ShimExitRecord {
                pane_id: "p-clean".into(),
                instance_id: "i-clean".parse()?,
                exit_code: Some(0),
                exit_reason: "exited".into(),
                exited_at: now + chrono::Duration::seconds(2),
                final_offset: 0,
            })?,
            ExitPersistOutcome::Cleared
        );

        // 3. Long-running (>15s) or non-restored pane exiting non-zero (Ctrl-C 130) -> deleted.
        let mut r_long = sample_row("ffl:p-long", "i-long", "boot-1", "sess-long");
        r_long.restored_at = now.timestamp() - 60;
        persist.upsert(&r_long)?;
        assert_eq!(
            persist.handle_instance_exit(&ShimExitRecord {
                pane_id: "p-long".into(),
                instance_id: "i-long".parse()?,
                exit_code: Some(130),
                exit_reason: "exited".into(),
                exited_at: now,
                final_offset: 0,
            })?,
            ExitPersistOutcome::Cleared
        );

        let r_normal = sample_row("ffl:p-normal", "i-normal", "boot-1", "sess-normal");
        persist.upsert(&r_normal)?;
        assert_eq!(
            persist.handle_instance_exit(&ShimExitRecord {
                pane_id: "p-normal".into(),
                instance_id: "i-normal".parse()?,
                exit_code: Some(130),
                exit_reason: "exited".into(),
                exited_at: now,
                final_offset: 0,
            })?,
            ExitPersistOutcome::Cleared
        );
        Ok(())
    }

    #[test]
    fn reconcile_startup_keeps_same_boot_unverified_panes_live_without_duplicating() -> Result<()> {
        let store = Store::open(":memory:", "ffl")?;
        let persist = PersistService::new(store);
        let row = sample_row("ffl:p-unv", "i-unv", "boot-1", "sess-unv");
        persist.upsert(&row)?;
        let unverified = vec![PaneInstance {
            pane_key: "ffl:p-unv".parse()?,
            instance_id: "i-unv".parse()?,
            window_id: "w-1".into(),
            pane_index: 0,
            lifecycle_state: axon_proto::v2::PaneLifecycleState::Live,
            operation_id: "op-1".into(),
            boot_id: Some("boot-1".into()),
            child_pid: Some(1234),
            child_start_time: Some(5678),
            control_gen: Some(1),
            exit_code: None,
            exit_reason: None,
            final_offset: None,
            exited_at: None,
        }];
        let report = persist.reconcile_startup("boot-1", &[], &[], &unverified)?;
        assert_eq!(report.kept_live, 1);
        assert_eq!(report.pending_restore, 0);
        assert!(persist.pending_restore()?.is_empty());
        assert_eq!(persist.list()?.len(), 1);
        Ok(())
    }

    #[test]
    fn reconcile_startup_resumes_incomplete_pending_restore_and_adopts_spawned_shim() -> Result<()>
    {
        use crate::WorkspaceTreeService;
        use axon_proto::v2::{SHIM_PROTOCOL_MAX_VERSION, SHIM_PROTOCOL_VERSION};

        let store = Store::open(":memory:", "ffl")?;
        let persist = PersistService::new(store.clone());

        // Row 1: still pending_restore=1 from an interrupted previous startup (no live shim).
        let mut r_unrestored = sample_row("ffl:p-rem", "i-old-rem", "boot-1", "sess-rem");
        r_unrestored.pending_restore = true;
        persist.upsert(&r_unrestored)?;

        // Row 2: pending_restore=1, but spawn + mark_live already succeeded on boot-2 before crash!
        let mut r_spawned = sample_row("ffl:p-dup", "i-old-dup", "boot-1", "sess-dup");
        r_spawned.pending_restore = true;
        persist.upsert(&r_spawned)?;

        let tree = WorkspaceTreeService::new(store.clone());
        let created = tree.create_initial_window(
            "s-2",
            Some("work"),
            "w-2",
            "restored-win",
            "p-dup",
            (80, 24),
        )?;
        let live_h = ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_MAX_VERSION,
            boot_id: "boot-2".into(),
            pane_id: "p-dup".into(),
            instance_id: created.instance_id.clone(),
            child_pid: 4321,
            child_start_time: 99,
            control_gen: 1,
            output_offset: 0,
        };
        tree.mark_live(&live_h)?;

        let report = persist.reconcile_startup("boot-2", &[live_h], &[], &[])?;
        // Row 1 remains pending_restore and is counted in report.pending_restore so startup resumes it.
        assert_eq!(report.pending_restore, 1);
        // Row 2 is adopted as live without spawning a duplicate.
        assert_eq!(report.kept_live, 1);
        assert_eq!(report.adopted_restores.len(), 1);
        assert_eq!(report.adopted_restores[0].1, "i-old-dup");
        assert_eq!(report.adopted_restores[0].3, created.instance_id);

        let pending = persist.pending_restore()?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].pane_key.pane_id(), "p-rem");

        let all = persist.list()?;
        let adopted = all
            .iter()
            .find(|r| r.pane_key.pane_id() == "p-dup")
            .unwrap();
        assert!(!adopted.pending_restore);
        assert_eq!(adopted.instance_id, created.instance_id.as_str());
        assert_eq!(adopted.boot_id, "boot-2");
        Ok(())
    }
}
