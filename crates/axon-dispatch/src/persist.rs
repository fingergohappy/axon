//! Opt-in Agent persistence snapshots and reboot reconciliation.
use std::collections::HashSet;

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
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconcilePersistReport {
    pub kept_live: usize,
    pub pending_restore: usize,
    pub dropped_empty_session: usize,
    pub dropped_same_boot_exit: usize,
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
                        pending_restore, updated_at
                 FROM persisted_agents
                 ORDER BY pending_restore ASC, session_name ASC, window_index ASC, pane_key ASC",
            )?;
            stmt.query([])?.and_then(decode_row).collect()
        })
    }

    pub fn pending_restore(&self) -> Result<Vec<PersistedAgentRow>> {
        self.0.read(|tx| {
            let mut stmt = tx.prepare(
                "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                        window_id, window_name, window_index, split_tree_json,
                        display_name, pinned, provider, native_session_id, cwd,
                        pending_restore, updated_at
                 FROM persisted_agents
                 WHERE pending_restore = 1
                 ORDER BY session_name ASC, window_index ASC, pane_key ASC",
            )?;
            stmt.query([])?.and_then(decode_row).collect()
        })
    }

    /// Clear persistence for a pane being intentionally closed (kill / close_split).
    pub fn clear_for_pane(&self, key: &PaneKey) -> Result<bool> {
        self.check(key)?;
        self.0.write(|tx| clear_for_pane_in_tx(tx, key))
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
    ///   - If `native_session_id` is empty, drop it (no session to resume).
    ///   - Else mark `pending_restore = 1` for auto-restore.
    pub fn reconcile_startup(
        &self,
        current_boot_id: &str,
        live: &[ShimHandshake],
        ack_exits: &[ShimExitRecord],
        _unverified: &[PaneInstance],
    ) -> Result<ReconcilePersistReport> {
        let live_ids: HashSet<&str> = live.iter().map(|h| h.instance_id.as_str()).collect();
        let exit_ids: HashSet<&str> = ack_exits.iter().map(|e| e.instance_id.as_str()).collect();
        self.0.write(|tx| {
            let rows: Vec<PersistedAgentRow> = {
                let mut stmt = tx.prepare(
                    "SELECT pane_key, instance_id, boot_id, session_id, session_name,
                            window_id, window_name, window_index, split_tree_json,
                            display_name, pinned, provider, native_session_id, cwd,
                            pending_restore, updated_at
                     FROM persisted_agents
                     WHERE pending_restore = 0",
                )?;
                stmt.query([])?
                    .and_then(decode_row)
                    .collect::<Result<Vec<_>>>()?
            };
            let mut report = ReconcilePersistReport::default();
            for row in rows {
                if live_ids.contains(row.instance_id.as_str()) {
                    if row.boot_id.is_empty() && !current_boot_id.is_empty() {
                        tx.execute(
                            "UPDATE persisted_agents SET boot_id=?1, updated_at=unixepoch() WHERE pane_key=?2",
                            params![current_boot_id, row.pane_key.to_string()],
                        )?;
                    }
                    report.kept_live += 1;
                    continue;
                }
                let same_boot_exit = !current_boot_id.is_empty()
                    && row.boot_id == current_boot_id
                    && exit_ids.contains(row.instance_id.as_str());
                if same_boot_exit {
                    clear_for_pane_in_tx(tx, &row.pane_key)?;
                    report.dropped_same_boot_exit += 1;
                    continue;
                }
                if row.native_session_id.trim().is_empty() {
                    clear_for_pane_in_tx(tx, &row.pane_key)?;
                    report.dropped_empty_session += 1;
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
            crate::dispatch::retire_exited_instances(tx, chrono::Utc::now().timestamp())?;
            let remaining: i64 = tx.query_row(
                "SELECT count(*) FROM pane_instances
                 WHERE window_id=?1 AND lifecycle_state <> 'exited'",
                [window_id],
                |r| r.get(0),
            )?;
            if remaining == 0 {
                tx.execute(
                    "UPDATE windows SET closed_at=unixepoch(), revision=revision+1
                     WHERE window_id=?1 AND closed_at IS NULL",
                    [window_id],
                )?;
            }
            Ok(())
        })
    }

    /// Atomically transfer persistence from a restored previous-boot pane key to
    /// the newly spawned pane key and restore its `pane_meta` (`pinned`, `display_name`,
    /// `persisted = true`).
    pub fn complete_restore(
        &self,
        old_pane_key: &PaneKey,
        new_row: &PersistedAgentRow,
    ) -> Result<()> {
        self.check(&new_row.pane_key)?;
        self.0.write(|tx| {
            if old_pane_key != &new_row.pane_key {
                clear_for_pane_in_tx(tx, old_pane_key)?;
            }
            upsert_in_tx(tx, new_row)?;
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
        })
    }
}

pub(crate) fn upsert_in_tx(tx: &Transaction<'_>, row: &PersistedAgentRow) -> Result<()> {
    tx.execute(
        "INSERT INTO persisted_agents(
            pane_key, instance_id, boot_id, session_id, session_name,
            window_id, window_name, window_index, split_tree_json,
            display_name, pinned, provider, native_session_id, cwd,
            pending_restore, updated_at
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,unixepoch())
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
            updated_at=excluded.updated_at",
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
        ],
    )?;
    Ok(())
}

pub(crate) fn clear_for_pane_in_tx(tx: &Transaction<'_>, key: &PaneKey) -> Result<bool> {
    let removed = tx.execute(
        "DELETE FROM persisted_agents WHERE pane_key=?1",
        [key.to_string()],
    )? > 0;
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
    Ok(removed)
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
    cwd: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE persisted_agents
         SET instance_id=?2,
             provider=?3,
             native_session_id=CASE WHEN ?4 <> '' THEN ?4 ELSE native_session_id END,
             cwd=CASE WHEN ?5 <> '' THEN ?5 ELSE cwd END,
             updated_at=unixepoch()
         WHERE pane_key=?1 AND pending_restore=0",
        params![
            pane_key,
            instance_id,
            provider_str(provider),
            native_session_id,
            cwd
        ],
    )?;
    Ok(())
}

fn provider_str(p: ProviderId) -> &'static str {
    match p {
        ProviderId::Claude => "claude",
        ProviderId::Codex => "codex",
        ProviderId::Agy => "agy",
        ProviderId::Pi => "pi",
        ProviderId::OpenCode => "opencode",
    }
}

fn parse_provider(s: &str) -> Result<ProviderId> {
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
        assert_eq!(report.dropped_empty_session, 1);
        assert_eq!(report.pending_restore, 1);

        let pending = persist.pending_restore()?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].pane_key.to_string(), "ffl:p-reboot");
        assert!(!read.get(&r_same_exit.pane_key)?.persisted);
        assert!(!read.get(&r_empty.pane_key)?.persisted);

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
}
