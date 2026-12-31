//! Owner-local native workspace. Creation and close methods only commit intent.
//! The caller spawns or kills *after* commit, then supplies evidence from the mux.
//! A logical close detaches the leaf, but its instance remains addressable and
//! reserves the pane ID until the corresponding exit record has been committed.

use axon_proto::{
    address::{InstanceId, PaneKey, validate_id},
    layout::{LayoutError, SplitAxis, SplitTree},
    topology::{PaneBackend, SessionSummary, WindowSummary},
    v2::PaneLifecycleState,
};
use rusqlite::{OptionalExtension, Row, Transaction, params};
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::{Error, Result, Store, emit};

mod reconcile;
pub use reconcile::ReconcileReport;
pub(crate) use reconcile::record_exit_in_tx;
#[cfg(test)]
mod session_end_tests;
#[cfg(test)]
mod tests;

pub(crate) const SCHEMA: &str = "
CREATE TABLE workspace_sessions (
    session_id TEXT PRIMARY KEY NOT NULL,
    host_id TEXT NOT NULL,
    name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(session_id, host_id)
) STRICT;
CREATE TABLE windows (
    window_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL,
    host_id TEXT NOT NULL,
    window_index INTEGER NOT NULL,
    window_name TEXT NOT NULL,
    split_tree_json TEXT NOT NULL,
    window_width INTEGER NOT NULL DEFAULT 0,
    window_height INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision > 0),
    closed_at INTEGER,
    FOREIGN KEY (session_id, host_id) REFERENCES workspace_sessions(session_id, host_id),
    UNIQUE(session_id, window_index)
) STRICT;
CREATE TABLE pane_instances (
    instance_id TEXT PRIMARY KEY NOT NULL,
    pane_id TEXT NOT NULL,
    pane_key TEXT NOT NULL,
    window_id TEXT NOT NULL REFERENCES windows(window_id),
    pane_index INTEGER NOT NULL,
    backend TEXT NOT NULL CHECK(backend = 'native'),
    lifecycle_state TEXT NOT NULL CHECK(lifecycle_state IN ('creating','live','closing','exited')),
    operation_id TEXT NOT NULL,
    boot_id TEXT,
    child_pid INTEGER,
    child_start_time INTEGER,
    control_gen INTEGER,
    exit_code INTEGER,
    exit_reason TEXT,
    final_offset INTEGER,
    exited_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;
CREATE UNIQUE INDEX current_pane ON pane_instances(pane_id) WHERE lifecycle_state <> 'exited';
CREATE INDEX window_instances ON pane_instances(window_id, lifecycle_state);
";

/// A session is gone with its last window, but not its row: closed windows still
/// refer to it, and it says which name an old ID had. So nothing is lost if a window
/// comes after all. An agent that waits to come back keeps its session. One that never
/// had a window is new.
const IS_OPEN: &str = "(EXISTS(SELECT 1 FROM windows
                               WHERE session_id=s.session_id AND closed_at IS NULL)
     OR EXISTS(SELECT 1 FROM persisted_agents WHERE session_id=s.session_id)
     OR NOT EXISTS(SELECT 1 FROM windows WHERE session_id=s.session_id))";

/// Closed windows are never deleted, so a session can have very many of them.
pub(crate) const BY_SESSION: &str =
    "CREATE INDEX IF NOT EXISTS windows_by_session ON windows(session_id,closed_at);";

#[derive(Clone)]
pub struct WorkspaceTreeService {
    store: Store,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSnapshot {
    pub sessions: Vec<SessionSummary>,
    pub windows: Vec<WindowRecord>,
    /// Includes detached closing instances. Exited history is accessed by instance ID.
    pub pane_instances: Vec<PaneInstance>,
    /// Agents that were put to sleep. Their panes may have no instance.
    #[serde(skip)]
    pub sleepers: Vec<crate::sleep::Sleeper>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WindowRecord {
    #[serde(flatten)]
    pub summary: WindowSummary,
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PaneInstance {
    pub pane_key: PaneKey,
    pub instance_id: InstanceId,
    pub window_id: String,
    pub pane_index: u32,
    pub lifecycle_state: PaneLifecycleState,
    pub operation_id: String,
    pub boot_id: Option<String>,
    pub child_pid: Option<u32>,
    pub child_start_time: Option<u64>,
    pub control_gen: Option<u64>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
    pub final_offset: Option<u64>,
    pub exited_at: Option<i64>,
}

pub(crate) fn check_name(name: &str) -> Result<()> {
    if name.trim().is_empty() || name.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid workspace name"));
    }
    Ok(())
}

impl WorkspaceTreeService {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub fn snapshot(&self) -> Result<WorkspaceSnapshot> {
        self.store.read(snapshot)
    }

    /// Those that went with their last window, the latest first.
    pub fn closed_sessions(&self) -> Result<Vec<SessionSummary>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare_cached(&format!(
                "SELECT s.*,0 AS window_count FROM workspace_sessions s WHERE NOT {IS_OPEN}
                 ORDER BY (SELECT max(closed_at) FROM windows WHERE session_id=s.session_id) DESC,
                          s.rowid DESC"
            ))?;
            let rows = stmt.query_map([], session_row)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn instance(&self, id: &InstanceId) -> Result<PaneInstance> {
        self.store
            .read(|tx| load_instance(tx, id)?.ok_or(Error::NotFound))
    }

    /// The one that is in this pane or was the last one there.
    pub fn last_instance(&self, key: &PaneKey) -> Result<InstanceId> {
        self.store.read(|tx| {
            let sql = "SELECT instance_id FROM pane_instances WHERE pane_key=? ORDER BY rowid DESC";
            let id: Option<String> = tx
                .query_row(sql, [key.to_string()], |r| r.get(0))
                .optional()?;
            id.ok_or(Error::NotFound)?.parse().map_err(Into::into)
        })
    }

    pub fn stale_creating(&self, older_than_ts: i64) -> Result<Vec<PaneInstance>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare_cached(
                "SELECT * FROM pane_instances
                 WHERE lifecycle_state='creating' AND created_at<=?1
                 ORDER BY created_at, pane_id",
            )?;
            let mut rows = stmt.query([older_than_ts])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(instance_row(row)?);
            }
            Ok(out)
        })
    }

    pub fn closing_instances(&self) -> Result<Vec<PaneInstance>> {
        self.store.read(|tx| {
            let mut stmt = tx.prepare_cached(
                "SELECT * FROM pane_instances
                 WHERE lifecycle_state='closing'
                 ORDER BY updated_at, pane_id",
            )?;
            let mut rows = stmt.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(instance_row(row)?);
            }
            Ok(out)
        })
    }

    pub fn create_session(&self, session_id: &str, name: &str) -> Result<()> {
        validate_id(session_id)?;
        self.store
            .write(|tx| self.insert_session(tx, session_id, name))
    }

    fn insert_session(&self, tx: &Transaction<'_>, session_id: &str, name: &str) -> Result<()> {
        check_name(name)?;
        if tx.execute(
            "INSERT INTO workspace_sessions(session_id,host_id,name,created_at,updated_at)
                 VALUES (?1,?2,?3,unixepoch(),unixepoch()) ON CONFLICT DO NOTHING",
            params![session_id, self.store.owner(), name],
        )? == 0
        {
            return Err(Error::Conflict("session already exists"));
        }
        emit_session(tx, "session.created", session_id)
    }

    pub fn rename_session(&self, session_id: &str, name: &str) -> Result<()> {
        validate_id(session_id)?;
        check_name(name)?;
        self.store.write(|tx| {
            if tx.execute(
                &format!(
                    "UPDATE workspace_sessions AS s SET name=?2,updated_at=unixepoch()
                     WHERE session_id=?1 AND {IS_OPEN}"
                ),
                [session_id, name],
            )? == 0
            {
                return Err(Error::NotFound);
            }
            crate::persist::sync_session_name_in_tx(tx, session_id, name)?;
            crate::templates::sync_session_name_in_tx(tx, session_id, name)?;
            emit(
                tx,
                "session.renamed",
                json!({"sessionId":session_id,"name":name}),
            )
        })
    }

    /// The first revision is 1. Dimensions are unknown until the first resize.
    pub fn create_window(
        &self,
        session_id: &str,
        window_id: &str,
        name: &str,
        pane_id: &str,
    ) -> Result<PaneInstance> {
        self.create_initial_window(session_id, None, window_id, name, pane_id, (0, 0))
    }

    /// Persist the first layout and launch intent together. Supplying a
    /// session name creates a new workspace in this same transaction. One that
    /// was closed is there again.
    pub fn create_initial_window(
        &self,
        session_id: &str,
        session_name: Option<&str>,
        window_id: &str,
        name: &str,
        pane_id: &str,
        size: (u16, u16),
    ) -> Result<PaneInstance> {
        validate_id(session_id)?;
        validate_id(window_id)?;
        check_name(name)?;
        let key = PaneKey::new(self.store.owner(), PaneBackend::Native, pane_id)?;
        let layout = serde_json::to_string(&SplitTree::new(pane_id.to_owned()))?;
        self.store.write(|tx| {
            if let Some(session_name) = session_name {
                self.insert_session(tx, session_id, session_name)?;
            }
            let is_open = is_open(tx, session_id)?.ok_or(Error::NotFound)?;
            insert_window(
                tx,
                self.store.owner(),
                session_id,
                window_id,
                name,
                &layout,
                size,
            )?;
            if !is_open {
                emit_session(tx, "session.created", session_id)?;
            }
            let pane = reserve(tx, &key, window_id)?;
            emit_layout(tx, &load_window(tx, window_id, None)?)?;
            Ok(pane)
        })
    }

    pub fn split_pane(
        &self,
        window_id: &str,
        revision: u64,
        target: &str,
        new_id: &str,
        axis: SplitAxis,
        ratio: f64,
    ) -> Result<PaneInstance> {
        let key = PaneKey::new(self.store.owner(), PaneBackend::Native, new_id)?;
        self.store.write(|tx| {
            let mut window = load_window(tx, window_id, Some(revision))?;
            window.split(target, new_id, axis, ratio)?;
            let pane = reserve(tx, &key, window_id)?;
            save_window(tx, window)?;
            load_instance(tx, &pane.instance_id)?.ok_or(Error::NotFound)
        })
    }

    pub fn focus_pane(
        &self,
        window_id: &str,
        revision: u64,
        pane_id: &str,
    ) -> Result<WindowRecord> {
        validate_id(pane_id)?;
        self.store.write(|tx| {
            let mut window = load_window(tx, window_id, Some(revision))?;
            if !window.summary.split_tree.focus(pane_id) {
                return Err(Error::NotFound);
            }
            save_window(tx, window)
        })
    }

    pub fn rename_window(
        &self,
        window_id: &str,
        revision: u64,
        name: &str,
    ) -> Result<WindowRecord> {
        self.store
            .write(|tx| rename_window(tx, window_id, revision, name, None))
    }

    pub fn resize_window(
        &self,
        window_id: &str,
        revision: u64,
        width: u16,
        height: u16,
    ) -> Result<WindowRecord> {
        if width == 0 || height == 0 {
            return Err(Error::Invalid("expected positive dimensions"));
        }
        self.store.write(|tx| {
            let mut window = load_window(tx, window_id, Some(revision))?;
            window.summary.window_width = width;
            window.summary.window_height = height;
            save_window(tx, window)
        })
    }

    /// Both window IDs and their observed revisions are required. Moving within
    /// a window advances its revision only once. A source must retain a leaf.
    pub fn move_pane(
        &self,
        source: (&str, u64),
        destination: (&str, u64),
        pane_id: &str,
        target: &str,
        axis: SplitAxis,
        ratio: f64,
    ) -> Result<()> {
        validate_id(pane_id)?;
        self.store.write(|tx| {
            let mut src = load_window(tx, source.0, Some(source.1))?;
            src.remove(pane_id)?;
            if source.0 == destination.0 {
                if source.1 != destination.1 {
                    return Err(Error::RevisionConflict);
                }
                src.split(target, pane_id, axis, ratio)?;
                save_window(tx, src)?;
            } else {
                let mut dst = load_window(tx, destination.0, Some(destination.1))?;
                dst.split(target, pane_id, axis, ratio)?;
                relocate(tx, pane_id, source.0, destination.0)?;
                save_window(tx, src)?;
                save_window(tx, dst)?;
            }
            Ok(())
        })
    }

    /// Moves a split pane into a new window of the same session. The instance
    /// keeps its identity, so the process and its clients are not disturbed.
    pub fn break_pane(
        &self,
        source: (&str, u64),
        pane_id: &str,
        window_id: &str,
        name: &str,
    ) -> Result<WindowRecord> {
        validate_id(pane_id)?;
        validate_id(window_id)?;
        check_name(name)?;
        self.store.write(|tx| {
            let mut src = load_window(tx, source.0, Some(source.1))?;
            src.remove(pane_id)?;
            let layout = serde_json::to_string(&SplitTree::new(pane_id.to_owned()))?;
            let w = &src.summary;
            insert_window(
                tx,
                &w.host_id,
                &w.session_id,
                window_id,
                name,
                &layout,
                (w.window_width, w.window_height),
            )?;
            relocate(tx, pane_id, source.0, window_id)?;
            // The source goes first: a client must never see the pane twice.
            save_window(tx, src)?;
            let window = load_window(tx, window_id, None)?;
            save_window(tx, window)
        })
    }

    /// Gives the windows of these panes the order of the list, in the places that
    /// they have now. Other windows stay where they are.
    pub fn keep_order(&self, panes: &[PaneKey]) -> Result<()> {
        self.store.write(|tx| {
            let mut sessions: BTreeMap<String, Vec<(String, u32)>> = BTreeMap::new();
            for key in panes {
                let sql = "SELECT w.session_id,w.window_id,w.window_index FROM pane_instances p
                     JOIN windows w ON w.window_id=p.window_id AND w.closed_at IS NULL
                     WHERE p.pane_key=? AND p.lifecycle_state IN ('creating','live')";
                let found = tx.query_row(sql, [key.to_string()], |r| {
                    Ok((r.get::<_, String>(0)?, (r.get(1)?, r.get(2)?)))
                });
                if let Some((session, window)) = found.optional()? {
                    let windows = sessions.entry(session).or_default();
                    if !windows.contains(&window) {
                        windows.push(window);
                    }
                }
            }
            for windows in sessions
                .into_values()
                .filter(|all| !all.is_sorted_by_key(|w| w.1))
            {
                let mut places: Vec<_> = windows.iter().map(|window| window.1).collect();
                places.sort_unstable();
                // No two may have the same place in between.
                for (id, _) in &windows {
                    tx.execute(
                        "UPDATE windows SET window_index=window_index+1000000 WHERE window_id=?",
                        [id],
                    )?;
                }
                for ((id, _), place) in windows.iter().zip(places) {
                    tx.execute(
                        "UPDATE windows SET window_index=?1 WHERE window_id=?2",
                        params![place, id],
                    )?;
                    let window = load_window(tx, id, None)?;
                    save_window(tx, window)?;
                }
            }
            Ok(())
        })
    }

    /// None if there was no launch to end, because the agent sleeps.
    pub fn close_pane(
        &self,
        window_id: &str,
        revision: u64,
        pane_id: &str,
    ) -> Result<Option<PaneInstance>> {
        validate_id(pane_id)?;
        self.store.write(|tx| {
            let mut window = load_window(tx, window_id, Some(revision))?;
            window.remove(pane_id)?;
            let pane = match crate::sleep::forget(tx, pane_id)? {
                true => None,
                false => Some(begin_close(tx, window_id, pane_id)?),
            };
            save_window(tx, window)?;
            Ok(pane)
        })
    }

    /// Commits one closing intent per remaining leaf and retires the window.
    pub fn close_window(&self, window_id: &str, revision: u64) -> Result<Vec<PaneInstance>> {
        self.store.write(|tx| {
            let window = load_window(tx, window_id, Some(revision))?;
            let mut panes = Vec::new();
            for id in window.summary.split_tree.pane_ids() {
                if !crate::sleep::forget(tx, &id)? {
                    panes.push(begin_close(tx, window_id, &id)?);
                }
            }
            retire_window(tx, &window)?;
            Ok(panes)
        })
    }
}

impl WindowRecord {
    fn split(&mut self, target: &str, new_id: &str, axis: SplitAxis, ratio: f64) -> Result<()> {
        validate_id(target)?;
        let layout = &mut self.summary.split_tree;
        if !layout.contains(target) {
            return Err(Error::NotFound);
        }
        if !layout.split(target, new_id.into(), axis, ratio) {
            return Err(Error::Conflict("duplicate pane or split limit reached"));
        }
        Ok(())
    }

    fn remove(&mut self, id: &str) -> Result<()> {
        let layout = &mut self.summary.split_tree;
        if !layout.contains(id) {
            return Err(Error::NotFound);
        }
        if !layout.remove(id) {
            return Err(Error::Conflict("last pane requires close_window"));
        }
        Ok(())
    }

    fn refresh_layout(&mut self) -> Result<()> {
        let w = &mut self.summary;
        w.active_pane_id = w.split_tree.focused_pane_id.clone();
        w.pane_rects = match w.split_tree.compute_rects(w.window_width, w.window_height) {
            Ok(rects) => rects,
            Err(LayoutError::EmptyPane) => Vec::new(),
            Err(err) => return Err(err.into()),
        };
        Ok(())
    }
}

fn insert_window(
    tx: &Transaction<'_>,
    host_id: &str,
    session_id: &str,
    window_id: &str,
    name: &str,
    layout: &str,
    size: (u16, u16),
) -> Result<()> {
    if tx.execute(
        "INSERT INTO windows(window_id,session_id,host_id,
                             window_index,window_name,split_tree_json,window_width,window_height)
         VALUES (?1,?2,?3,(SELECT coalesce(max(window_index)+1,0)
                            FROM windows WHERE session_id=?2),?4,?5,?6,?7)
         ON CONFLICT(window_id) DO NOTHING",
        params![window_id, session_id, host_id, name, layout, size.0, size.1],
    )? == 0
    {
        return Err(Error::Conflict("window ID already used"));
    }
    Ok(())
}

/// Reassigns a running pane. The caller saves both windows afterwards, which
/// also refreshes the layout copied into the persisted agent.
fn relocate(tx: &Transaction<'_>, pane_id: &str, from: &str, to: &str) -> Result<()> {
    if tx.execute(
        "UPDATE pane_instances SET window_id=?1,updated_at=unixepoch()
         WHERE pane_id=?2 AND window_id=?3 AND lifecycle_state IN ('creating','live')",
        params![to, pane_id, from],
    )? + usize::from(crate::sleep::move_window(tx, pane_id, from, to)?)
        == 0
    {
        return Err(Error::NotFound);
    }
    crate::persist::move_window_in_tx(tx, pane_id, to)
}

fn window_row(r: &Row<'_>) -> Result<WindowRecord> {
    let mut record = WindowRecord {
        revision: r.get("revision")?,
        summary: WindowSummary {
            window_id: r.get("window_id")?,
            host_id: r.get("host_id")?,
            session_id: r.get("session_id")?,
            window_name: r.get("window_name")?,
            window_index: r.get("window_index")?,
            window_width: r.get("window_width")?,
            window_height: r.get("window_height")?,
            split_tree: serde_json::from_str(&r.get::<_, String>("split_tree_json")?)?,
            pane_rects: Vec::new(),
            active_pane_id: String::new(),
        },
    };
    record.refresh_layout()?;
    Ok(record)
}

fn load_window(tx: &Transaction<'_>, id: &str, expected: Option<u64>) -> Result<WindowRecord> {
    validate_id(id)?;
    let mut stmt = tx.prepare("SELECT * FROM windows WHERE window_id=?1")?;
    let mut rows = stmt.query([id])?;
    let row = rows.next()?.ok_or(Error::NotFound)?;
    let revision: u64 = row.get("revision")?;
    if expected.is_some_and(|value| value != revision) {
        return Err(Error::RevisionConflict);
    }
    if row.get::<_, Option<i64>>("closed_at")?.is_some() {
        return Err(Error::NotFound);
    }
    window_row(row)
}

pub(crate) fn rename_window(
    tx: &Transaction<'_>,
    window_id: &str,
    revision: u64,
    name: &str,
    target: Option<&PaneKey>,
) -> Result<WindowRecord> {
    check_name(name)?;
    let mut window = load_window(tx, window_id, Some(revision))?;
    if let Some(key) = target
        && (key.backend() != PaneBackend::Native
            || window.summary.host_id != key.node_id()
            || !window.summary.split_tree.contains(key.pane_id()))
    {
        return Err(Error::NotFound);
    }
    window.summary.window_name = name.into();
    let window = save_window(tx, window)?;
    emit(
        tx,
        "window.renamed",
        json!({"hostId":window.summary.host_id, "windowId":window_id,
               "windowName":name, "revision":window.revision}),
    )?;
    Ok(window)
}

fn emit_layout(tx: &Transaction<'_>, window: &WindowRecord) -> Result<()> {
    emit(tx, "pane.layout", serde_json::to_value(window)?)
}

fn save_window(tx: &Transaction<'_>, mut window: WindowRecord) -> Result<WindowRecord> {
    window.refresh_layout()?;
    let w = &window.summary;
    let split_tree_json = serde_json::to_string(&w.split_tree)?;
    if tx.execute(
        "UPDATE windows SET window_name=?1,window_width=?2,window_height=?3,
         split_tree_json=?4,revision=revision+1
         WHERE window_id=?5 AND revision=?6 AND closed_at IS NULL",
        params![
            w.window_name,
            w.window_width,
            w.window_height,
            &split_tree_json,
            w.window_id,
            window.revision
        ],
    )? != 1
    {
        return Err(Error::RevisionConflict);
    }
    window.revision += 1;
    tx.execute(
        "UPDATE pane_instances SET pane_index=leaf.key,updated_at=unixepoch()
         FROM json_each(?1) AS leaf WHERE window_id=?2 AND pane_id=leaf.value
         AND lifecycle_state IN ('creating','live') AND pane_index<>leaf.key",
        params![
            serde_json::to_string(&w.split_tree.pane_ids())?,
            w.window_id
        ],
    )?;
    crate::persist::sync_window_in_tx(
        tx,
        &w.window_id,
        &w.window_name,
        w.window_index,
        &split_tree_json,
    )?;
    emit_layout(tx, &window)?;
    Ok(window)
}

fn retire_window(tx: &Transaction<'_>, window: &WindowRecord) -> Result<()> {
    let id = &window.summary.window_id;
    if tx.execute(
        "UPDATE windows SET closed_at=unixepoch(),revision=revision+1
                   WHERE window_id=?1 AND revision=?2 AND closed_at IS NULL",
        params![id, window.revision],
    )? != 1
    {
        return Err(Error::RevisionConflict);
    }
    emit(
        tx,
        "window.closed",
        json!({"windowId":id,"revision":window.revision+1}),
    )?;
    tell_if_closed(tx, &window.summary.session_id)
}

/// None if there never was one with this ID.
fn is_open(tx: &Transaction<'_>, session_id: &str) -> Result<Option<bool>> {
    let sql = format!("SELECT {IS_OPEN} FROM workspace_sessions s WHERE session_id=?");
    let mut stmt = tx.prepare_cached(&sql)?;
    Ok(stmt.query_row([session_id], |r| r.get(0)).optional()?)
}

/// To be called right after one of its windows, or an agent that waited to come back,
/// is gone. The type `session.remove` is taken: it is about a conversation.
pub(crate) fn tell_if_closed(tx: &Transaction<'_>, session_id: &str) -> Result<()> {
    if is_open(tx, session_id)? == Some(false) {
        emit_session(tx, "session.closed", session_id)?;
    }
    Ok(())
}

fn emit_session(tx: &Transaction<'_>, kind: &str, session_id: &str) -> Result<()> {
    let sql = "SELECT host_id,name FROM workspace_sessions WHERE session_id=?";
    let (host, name): (String, String) =
        tx.query_row(sql, [session_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    emit(
        tx,
        kind,
        json!({"sessionId":session_id,"hostId":host,"name":name}),
    )
}

fn session_row(r: &Row<'_>) -> rusqlite::Result<SessionSummary> {
    Ok(SessionSummary {
        session_id: r.get("session_id")?,
        host_id: r.get("host_id")?,
        name: r.get("name")?,
        window_count: r.get("window_count")?,
    })
}

fn reserve(tx: &Transaction<'_>, key: &PaneKey, window_id: &str) -> Result<PaneInstance> {
    let id = InstanceId::fresh();
    if tx.execute(
        "INSERT INTO pane_instances(instance_id,pane_id,pane_key,window_id,pane_index,backend,lifecycle_state,
         operation_id,created_at,updated_at) VALUES (?1,?2,?3,?4,0,'native','creating',?5,unixepoch(),unixepoch())
         ON CONFLICT DO NOTHING",
        params![id.as_str(),key.pane_id(),key.to_string(),window_id,Uuid::new_v4().to_string()],
    )? == 0 {
        return Err(Error::Conflict("pane ID still in use"));
    }
    let pane = load_instance(tx, &id)?.ok_or(Error::NotFound)?;
    emit_lifecycle(tx, &pane)?;
    Ok(pane)
}

/// Another launch for a leaf whose last one has ended.
pub(crate) fn reserve_again(
    tx: &Transaction<'_>,
    key: &PaneKey,
    window_id: &str,
) -> Result<PaneInstance> {
    let window = load_window(tx, window_id, None)?;
    let ids = window.summary.split_tree.pane_ids();
    let index = ids.iter().position(|id| id == key.pane_id());
    let index = index.ok_or(Error::NotFound)?;
    let pane = reserve(tx, key, window_id)?;
    tx.execute(
        "UPDATE pane_instances SET pane_index=?1 WHERE instance_id=?2",
        params![index, pane.instance_id.as_str()],
    )?;
    load_instance(tx, &pane.instance_id)?.ok_or(Error::NotFound)
}

fn begin_close(tx: &Transaction<'_>, window_id: &str, pane_id: &str) -> Result<PaneInstance> {
    let mut stmt = tx.prepare("UPDATE pane_instances SET lifecycle_state='closing',operation_id=?1,updated_at=unixepoch()
                      WHERE window_id=?2 AND pane_id=?3 AND lifecycle_state IN ('creating','live') RETURNING *")?;
    let mut rows = stmt.query(params![Uuid::new_v4().to_string(), window_id, pane_id])?;
    let pane = instance_row(rows.next()?.ok_or(Error::NotFound)?)?;
    drop(rows);
    // Whoever closes it does not want it back, nor its session because of it.
    crate::persist::clear_for_pane_in_tx(tx, &pane.pane_key)?;
    emit_lifecycle(tx, &pane)?;
    Ok(pane)
}

fn emit_lifecycle(tx: &Transaction<'_>, pane: &PaneInstance) -> Result<()> {
    emit(
        tx,
        "pane.lifecycle",
        json!({"paneKey":pane.pane_key,"instanceId":pane.instance_id,
          "operationId":pane.operation_id,"lifecycleState":pane.lifecycle_state,"windowId":pane.window_id}),
    )
}

fn instance_row(r: &Row<'_>) -> Result<PaneInstance> {
    let state = r.get::<_, String>("lifecycle_state")?;
    Ok(PaneInstance {
        pane_key: r.get::<_, String>("pane_key")?.parse()?,
        instance_id: InstanceId::new(r.get::<_, String>("instance_id")?)?,
        window_id: r.get("window_id")?,
        pane_index: r.get("pane_index")?,
        lifecycle_state: serde_json::from_value(state.into())?,
        operation_id: r.get("operation_id")?,
        child_pid: r.get("child_pid")?,
        child_start_time: r.get("child_start_time")?,
        control_gen: r.get("control_gen")?,
        boot_id: r.get("boot_id")?,
        exit_code: r.get("exit_code")?,
        exit_reason: r.get("exit_reason")?,
        final_offset: r.get("final_offset")?,
        exited_at: r.get("exited_at")?,
    })
}

/// Whether this launch has not ended.
pub(crate) fn is_there(tx: &Transaction<'_>, id: &InstanceId) -> Result<bool> {
    let pane = load_instance(tx, id)?;
    Ok(pane.is_some_and(|p| p.lifecycle_state != PaneLifecycleState::Exited))
}

fn load_instance(tx: &Transaction<'_>, id: &InstanceId) -> Result<Option<PaneInstance>> {
    let mut stmt = tx.prepare_cached("SELECT * FROM pane_instances WHERE instance_id=?1")?;
    let mut rows = stmt.query([id.as_str()])?;
    rows.next()?.map(instance_row).transpose()
}

/// M4 supplies authenticated observations for external surfaces. Where the
/// tree has evidence, neither another launch nor a non-live instance may write.
pub(crate) fn allows_delivery(
    tx: &Transaction<'_>,
    key: &PaneKey,
    instance: &InstanceId,
) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT NOT EXISTS(
            SELECT 1 FROM pane_instances WHERE instance_id=?1
            AND (pane_key<>?2 OR lifecycle_state<>'live')
        ) AND NOT EXISTS(
            SELECT 1 FROM pane_instances WHERE pane_id=?3 AND pane_key=?2
            AND lifecycle_state<>'exited' AND instance_id<>?1
        ) AND NOT EXISTS(
            SELECT 1 FROM sleeping_agents WHERE instance_id=?1 AND state<>'waking'
        )",
        params![instance.as_str(), key.to_string(), key.pane_id()],
        |row| row.get(0),
    )?)
}

pub(crate) fn snapshot(tx: &Transaction<'_>) -> Result<WorkspaceSnapshot> {
    let mut result = WorkspaceSnapshot::default();
    let mut stmt = tx.prepare_cached(&format!(
        "SELECT s.*,(SELECT count(*) FROM windows
                     WHERE session_id=s.session_id AND closed_at IS NULL) AS window_count
         FROM workspace_sessions s WHERE {IS_OPEN} ORDER BY s.session_id"
    ))?;
    for row in stmt.query_map([], session_row)? {
        result.sessions.push(row?);
    }
    let mut stmt = tx.prepare(
        "SELECT * FROM windows WHERE closed_at IS NULL ORDER BY session_id,window_index",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        result.windows.push(window_row(row)?);
    }
    let mut stmt = tx.prepare(
        "SELECT * FROM pane_instances WHERE lifecycle_state <> 'exited'
                               ORDER BY window_id,pane_index,pane_id",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        result.pane_instances.push(instance_row(row)?);
    }
    result.sleepers = crate::sleep::list(tx)?;
    Ok(result)
}
