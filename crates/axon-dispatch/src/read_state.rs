//! Read receipts merge by revision. Metadata uses independent compare-and-swap
//! versions, so a stale rename cannot overwrite a newer pin (or vice versa).
use axon_proto::address::PaneKey;
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;

use crate::{Error, Result, Store, emit};

pub(crate) const SCHEMA: &str = "
CREATE TABLE pane_meta (
    pane_key TEXT PRIMARY KEY, done_rev INTEGER NOT NULL DEFAULT 0,
    read_through INTEGER NOT NULL DEFAULT 0 CHECK(read_through BETWEEN 0 AND done_rev),
    pinned INTEGER NOT NULL DEFAULT 0, custom_name TEXT,
    meta_version INTEGER NOT NULL DEFAULT 0, pin_version INTEGER NOT NULL DEFAULT 0,
    name_version INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL
) STRICT;";

pub(crate) const PARENT_PANE_MIGRATION: &str =
    "ALTER TABLE pane_meta ADD COLUMN parent_pane_key TEXT;";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaneMeta {
    pub pane_key: PaneKey,
    pub done_rev: u64,
    pub read_through: u64,
    pub pinned: bool,
    pub persisted: bool,
    pub custom_name: Option<String>,
    pub parent_pane_key: Option<PaneKey>,
    pub meta_version: u64,
    pub pin_version: u64,
    pub name_version: u64,
    pub persist_version: u64,
}

impl PaneMeta {
    pub fn unread_done(&self) -> bool {
        self.done_rev > self.read_through
    }
}

pub struct Change<T> {
    pub expected_version: u64,
    pub value: T,
}

#[derive(Default)]
pub struct MetaPatch {
    pub pinned: Option<Change<bool>>,
    /// Omit for unchanged. An explicit change with value None clears the name.
    pub custom_name: Option<Change<Option<String>>>,
    pub persisted: Option<Change<bool>>,
}

pub fn validate_display_name(name: &str) -> Result<()> {
    if name.trim().is_empty() || name.chars().count() > 128 || name.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid display name"));
    }
    Ok(())
}

/// Resolve both membership and revision under the same write lock as the edit.
/// A closing instance reserves its ID, but no longer shares the window.
fn single_pane_window(
    tx: &Transaction<'_>,
    key: &PaneKey,
) -> Result<Option<(String, u64, String)>> {
    Ok(tx
        .query_row(
            "SELECT w.window_id,w.revision,w.window_name
             FROM (SELECT window_id FROM pane_instances
                   WHERE pane_id=?1 AND pane_key=?2 AND lifecycle_state IN ('creating','live')
                   UNION SELECT window_id FROM sleeping_agents
                   WHERE pane_id=?1 AND pane_key=?2) p JOIN windows w USING(window_id)
             WHERE w.closed_at IS NULL AND (SELECT count(*) FROM (
                 SELECT pane_key FROM pane_instances
                 WHERE window_id=w.window_id AND lifecycle_state IN ('creating','live')
                 UNION SELECT pane_key FROM sleeping_agents WHERE window_id=w.window_id))=1",
            params![key.pane_id(), key.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?)
}

impl MetaPatch {
    fn apply_with_window(
        mut self,
        tx: &Transaction<'_>,
        meta: &mut PaneMeta,
        rename: Option<(&str, u64, &str)>,
    ) -> Result<()> {
        let key = &meta.pane_key;
        if let Some((id, revision, name)) = rename {
            let single = single_pane_window(tx, key)?;
            // A matching name cannot waive the target and revision checks.
            let unchanged = single.as_ref().is_some_and(|(current_id, rev, current)| {
                current_id == id && *rev == revision && current == name
            });
            if !unchanged {
                crate::tree::rename_window(tx, id, revision, name, Some(key))?;
            }
            // Explicit displayName (including clear) always wins for the pane.
            let trimmed = name.trim();
            if self.custom_name.is_none()
                && single.is_some()
                && validate_display_name(trimmed).is_ok()
            {
                self.custom_name = Some(Change {
                    expected_version: meta.name_version,
                    value: Some(trimmed.into()),
                });
            }
        } else if let Some(name) = self.custom_name.as_ref().and_then(|c| c.value.as_deref())
            && crate::tree::check_name(name).is_ok()
            && let Some((id, revision, current)) = single_pane_window(tx, key)?
            && current != name
        {
            crate::tree::rename_window(tx, &id, revision, name, Some(key))?;
        }
        self.apply(meta)
    }

    fn apply(self, meta: &mut PaneMeta) -> Result<()> {
        if let Some(name) = self.custom_name.as_ref().and_then(|c| c.value.as_deref()) {
            validate_display_name(name)?;
        }
        if self.pinned.is_none() && self.custom_name.is_none() && self.persisted.is_none() {
            return Ok(());
        }
        if let Some(change) = self.pinned {
            if change.expected_version != meta.pin_version {
                return Err(Error::Conflict("pin version"));
            }
            meta.pinned = change.value;
            meta.pin_version += 1;
        }
        if let Some(change) = self.custom_name {
            if change.expected_version != meta.name_version {
                return Err(Error::Conflict("name version"));
            }
            meta.custom_name = change.value;
            meta.name_version += 1;
        }
        if let Some(change) = self.persisted {
            if change.expected_version != meta.persist_version {
                return Err(Error::Conflict("persist version"));
            }
            meta.persisted = change.value;
            meta.persist_version += 1;
        }
        meta.meta_version += 1;
        Ok(())
    }
}

/// Which session fields were explicitly edited by a v1 client.
#[derive(Default)]
pub struct PaneEdits {
    pub pin: bool,
    pub rename: bool,
    pub mark_read: bool,
}

impl PaneEdits {
    pub(crate) fn apply(
        self,
        tx: &Transaction<'_>,
        key: &PaneKey,
        session: &axon_proto::v1::AgentSession,
    ) -> Result<()> {
        if self.pin || self.rename {
            update(tx, key, "pane.meta", None, |tx, meta| {
                MetaPatch {
                    pinned: self.pin.then_some(Change {
                        expected_version: meta.pin_version,
                        value: session.pinned,
                    }),
                    custom_name: self.rename.then(|| Change {
                        expected_version: meta.name_version,
                        value: (!session.title.is_empty()).then(|| session.title.clone()),
                    }),
                    persisted: None,
                }
                .apply_with_window(tx, meta, None)
            })?;
        }
        if self.mark_read {
            let done = load(tx, key)?.done_rev;
            update(tx, key, "pane.read", Some(done), |_, meta| {
                meta.read_through = done;
                Ok(())
            })?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ReadStateService(Store);
impl ReadStateService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    fn check(&self, key: &PaneKey) -> Result<()> {
        if key.node_id() != self.0.owner() {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub fn get(&self, key: &PaneKey) -> Result<PaneMeta> {
        self.check(key)?;
        self.0.read(|tx| load(tx, key))
    }

    pub fn mark_done(&self, key: &PaneKey) -> Result<PaneMeta> {
        self.check(key)?;
        self.0.write(|tx| mark_done(tx, key))
    }

    pub fn mark_read(&self, key: &PaneKey, through: u64) -> Result<PaneMeta> {
        self.update(key, "pane.read", Some(through), |_, meta| {
            // Never acknowledge a completion that the owner hasn't produced yet.
            meta.read_through = meta.read_through.max(through.min(meta.done_rev));
            Ok(())
        })
        .map(|(meta, _)| meta)
    }

    pub fn patch(&self, key: &PaneKey, patch: MetaPatch) -> Result<PaneMeta> {
        self.patch_with_window(key, patch, None)
    }

    /// Creation may already have assigned a distinct, explicit window name.
    pub fn set_initial_name(&self, key: &PaneKey, name: String) -> Result<PaneMeta> {
        self.set_initial_meta(key, Some(name), None)
    }

    /// Persist creation-time display name and/or parent pane lineage in one transaction.
    pub fn set_initial_meta(
        &self,
        key: &PaneKey,
        name: Option<String>,
        parent: Option<PaneKey>,
    ) -> Result<PaneMeta> {
        let parent = parent.filter(|p| p != key);
        if name.is_none() && parent.is_none() {
            return self.get(key);
        }
        self.update(key, "pane.meta", None, |_, meta| {
            if let Some(name) = name {
                MetaPatch {
                    custom_name: Some(Change {
                        expected_version: meta.name_version,
                        value: Some(name),
                    }),
                    pinned: None,
                    persisted: None,
                }
                .apply(meta)?;
            }
            if let Some(parent) = parent {
                meta.parent_pane_key = Some(parent);
            }
            Ok(())
        })
        .map(|(meta, _)| meta)
    }

    /// Apply the optional (window ID, revision, name) and pane changes in
    /// one transaction. A stale metadata version rolls back the layout too.
    pub fn patch_with_window(
        &self,
        key: &PaneKey,
        patch: MetaPatch,
        rename: Option<(&str, u64, &str)>,
    ) -> Result<PaneMeta> {
        self.patch_and_describe(key, patch, rename)
            .map(|(meta, _)| meta)
    }

    /// Also return the exact window name published in pane.meta.
    pub fn patch_and_describe(
        &self,
        key: &PaneKey,
        patch: MetaPatch,
        rename: Option<(&str, u64, &str)>,
    ) -> Result<(PaneMeta, String)> {
        self.update(key, "pane.meta", None, |tx, meta| {
            patch.apply_with_window(tx, meta, rename)
        })
    }

    fn update(
        &self,
        key: &PaneKey,
        kind: &str,
        through: Option<u64>,
        mutate: impl FnOnce(&Transaction<'_>, &mut PaneMeta) -> Result<()>,
    ) -> Result<(PaneMeta, String)> {
        self.check(key)?;
        self.0.write(|tx| update(tx, key, kind, through, mutate))
    }
}

pub(crate) fn load_in_tx(tx: &Transaction<'_>, key: &PaneKey) -> Result<PaneMeta> {
    load(tx, key)
}

pub(crate) fn patch_in_tx(
    tx: &Transaction<'_>,
    key: &PaneKey,
    patch: MetaPatch,
) -> Result<PaneMeta> {
    update(tx, key, "pane.meta", None, |tx, meta| {
        patch.apply_with_window(tx, meta, None)
    })
    .map(|(meta, _)| meta)
}

pub(crate) fn mark_done(tx: &Transaction<'_>, key: &PaneKey) -> Result<PaneMeta> {
    update(tx, key, "pane.done", None, |_, meta| {
        meta.done_rev += 1;
        Ok(())
    })
    .map(|(meta, _)| meta)
}

fn update(
    tx: &Transaction<'_>,
    key: &PaneKey,
    kind: &str,
    through: Option<u64>,
    mutate: impl FnOnce(&Transaction<'_>, &mut PaneMeta) -> Result<()>,
) -> Result<(PaneMeta, String)> {
    let old = load(tx, key)?;
    let mut m = old.clone();
    mutate(tx, &mut m)?;
    // A current receipt acknowledges the read even when already caught up.
    // A stale receipt must not produce a new event.
    if through.is_some_and(|rev| rev < old.read_through) {
        return Ok((m, String::new()));
    }
    tx.execute(
                "INSERT INTO pane_meta(pane_key,done_rev,read_through,pinned,persisted,custom_name,parent_pane_key,
                meta_version,pin_version,name_version,persist_version,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,unixepoch())
                ON CONFLICT(pane_key) DO UPDATE SET done_rev=excluded.done_rev,read_through=excluded.read_through,
                pinned=excluded.pinned,persisted=excluded.persisted,custom_name=excluded.custom_name,parent_pane_key=excluded.parent_pane_key,
                meta_version=excluded.meta_version,pin_version=excluded.pin_version,name_version=excluded.name_version,
                persist_version=excluded.persist_version,updated_at=excluded.updated_at",
                params![
                    key.to_string(),
                    m.done_rev,
                    m.read_through,
                    m.pinned,
                    m.persisted,
                    m.custom_name,
                    m.parent_pane_key.as_ref().map(ToString::to_string),
                    m.meta_version,
                    m.pin_version,
                    m.name_version,
                    m.persist_version
                ],
            )?;
    let mut payload = json!({
        "paneKey":key,"doneRev":m.done_rev,"readThrough":m.read_through,
        "unreadDone":m.unread_done(),"pinned":m.pinned,"persisted":m.persisted,
        "displayName":m.custom_name.as_deref().unwrap_or_default(),
        "metaVersion":m.meta_version,"pinVersion":m.pin_version,"nameVersion":m.name_version,
        "persistVersion":m.persist_version
    });
    if let Some(parent) = &m.parent_pane_key {
        payload["parentPaneKey"] = json!(parent);
    }
    if kind == "pane.read" {
        payload["readAt"] =
            json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    let mut window_name = String::new();
    if kind == "pane.meta" {
        let names = tx
            .query_row(
                "SELECT w.window_name,s.name FROM (
                         SELECT window_id FROM pane_instances
                         WHERE pane_key=?1 AND lifecycle_state IN ('creating','live')
                         UNION SELECT window_id FROM sleeping_agents WHERE pane_key=?1) p
                     JOIN windows w USING(window_id)
                     JOIN workspace_sessions s USING(session_id)",
                [key.to_string()],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?;
        let (window, session) = names.unwrap_or_default();
        payload["session"] = json!(session);
        payload["windowName"] = json!(window);
        window_name = window.clone();
        if m.persisted {
            crate::persist::sync_meta_in_tx(
                tx,
                key,
                m.custom_name.as_deref().unwrap_or_default(),
                m.pinned,
                &window,
                &session,
            )?;
        }
    }
    emit(tx, kind, payload)?;
    let pin = (old.pin_version != m.pin_version).then_some(m.pinned);
    let custom_name = (old.name_version != m.name_version).then_some(m.custom_name.as_deref());
    let read_done = through.is_some() && !m.unread_done();
    if pin.is_some() || custom_name.is_some() || read_done {
        crate::session::sync_pane(tx, key, pin, custom_name, read_done)?;
    }
    Ok((m, window_name))
}

const SELECT: &str = "SELECT pane_key,done_rev,read_through,pinned,persisted,custom_name,parent_pane_key,meta_version,pin_version,name_version,persist_version FROM pane_meta";

fn decode(r: &rusqlite::Row<'_>) -> Result<PaneMeta> {
    let parent = r
        .get::<_, Option<String>>(6)?
        .map(|raw| raw.parse())
        .transpose()?;
    Ok(PaneMeta {
        pane_key: r.get::<_, String>(0)?.parse()?,
        done_rev: r.get(1)?,
        read_through: r.get(2)?,
        pinned: r.get(3)?,
        persisted: r.get(4)?,
        custom_name: r.get(5)?,
        parent_pane_key: parent,
        meta_version: r.get(7)?,
        pin_version: r.get(8)?,
        name_version: r.get(9)?,
        persist_version: r.get(10)?,
    })
}

fn load(tx: &Transaction<'_>, key: &PaneKey) -> Result<PaneMeta> {
    let mut stmt = tx.prepare_cached(&format!("{SELECT} WHERE pane_key=?"))?;
    let mut rows = stmt.query([key.to_string()])?;
    match rows.next()? {
        Some(row) => decode(row),
        None => Ok(PaneMeta {
            pane_key: key.clone(),
            done_rev: 0,
            read_through: 0,
            pinned: false,
            persisted: false,
            custom_name: None,
            parent_pane_key: None,
            meta_version: 0,
            pin_version: 0,
            name_version: 0,
            persist_version: 0,
        }),
    }
}

pub(crate) fn snapshot(tx: &Transaction<'_>) -> Result<Vec<PaneMeta>> {
    let mut stmt = tx.prepare(&format!("{SELECT} ORDER BY pane_key"))?;
    stmt.query([])?.and_then(decode).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_proto::{topology::PaneMetaEvent, v2::ShimExitRecord};

    #[test]
    fn meta_for_local_and_exited_panes_has_empty_window_and_session() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let tree = crate::WorkspaceTreeService::new(store.clone());
        tree.create_session("s", "workspace")?;
        let pane = tree.create_window("s", "w", "editor", "p")?;
        tree.record_exit(&ShimExitRecord {
            pane_id: "p".into(),
            instance_id: pane.instance_id,
            exit_code: Some(0),
            exit_reason: "finished".into(),
            final_offset: 0,
            exited_at: chrono::Utc::now(),
        })?;
        for key in ["host:local:p".parse()?, pane.pane_key] {
            let cursor = store.cursor()?;
            svc.patch(
                &key,
                MetaPatch {
                    pinned: Some(Change {
                        expected_version: 0,
                        value: true,
                    }),
                    ..Default::default()
                },
            )?;
            let event = store.events_after(cursor.seq, 1)?.events.pop().unwrap();
            assert_eq!(event.event_type, "pane.meta");
            let meta: PaneMetaEvent = serde_json::from_value(event.payload)?;
            assert_eq!(meta.pane_key, key);
            assert!(meta.pinned);
            assert!(meta.window_name.is_empty() && meta.session.is_empty());
        }
        Ok(())
    }

    #[test]
    fn stale_pin_rolls_back_window_and_all_events() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let tree = crate::WorkspaceTreeService::new(store.clone());
        tree.create_session("s", "workspace")?;
        let key = tree.create_window("s", "w", "old", "p")?.pane_key;
        let cursor = store.cursor()?;
        let stale = MetaPatch {
            pinned: Some(Change {
                expected_version: 1,
                value: true,
            }),
            ..MetaPatch::default()
        };
        let rename = Some(("w", 1, "new"));
        assert!(matches!(
            svc.patch_with_window(&key, stale, rename),
            Err(Error::Conflict(_))
        ));
        assert_eq!(store.cursor()?, cursor);
        assert_eq!(tree.snapshot()?.windows[0].summary.window_name, "old");
        svc.patch_with_window(&key, MetaPatch::default(), rename)?;
        let events = store.v1_events_since(cursor.seq, 10)?.events;
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].event_type, "pane.layout");
        assert_eq!(events[1].event_type, "window.renamed");
        assert_eq!(events[1].payload["windowName"], "new");
        assert_eq!(events[2].event_type, "pane.meta");
        assert_eq!(events[2].payload["windowName"], "new");
        assert_eq!(events[2].payload["displayName"], "new");
        assert_eq!(events[2].payload["session"], "workspace");
        Ok(())
    }
    #[test]
    fn same_name_does_not_bypass_window_revision_or_target_checks() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let tree = crate::WorkspaceTreeService::new(store.clone());
        tree.create_session("s", "workspace")?;
        let key = tree.create_window("s", "w", "Editor", "p")?.pane_key;
        tree.create_window("s", "other", "Editor", "side")?;
        let before = store.cursor()?;
        let rename = |id, revision| {
            svc.patch_with_window(&key, MetaPatch::default(), Some((id, revision, "Editor")))
        };
        assert!(matches!(rename("w", 0), Err(Error::RevisionConflict)));
        assert!(matches!(rename("other", 1), Err(Error::NotFound)));
        assert_eq!(store.cursor()?, before);
        assert_eq!(svc.get(&key)?.custom_name, None);
        Ok(())
    }

    #[test]
    fn creating_sibling_shares_the_window_but_closing_sibling_does_not() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let tree = crate::WorkspaceTreeService::new(store);
        tree.create_session("s", "workspace")?;
        let key = tree.create_window("s", "w", "shared", "p")?.pane_key;
        tree.split_pane(
            "w",
            1,
            "p",
            "side",
            axon_proto::layout::SplitAxis::Horizontal,
            0.5,
        )?;
        let rename = |expected_version, name: &str| MetaPatch {
            custom_name: Some(Change {
                expected_version,
                value: Some(name.into()),
            }),
            ..Default::default()
        };
        svc.patch(&key, rename(0, "private"))?;
        assert_eq!(tree.snapshot()?.windows[0].summary.window_name, "shared");
        let meta = svc.patch_with_window(&key, MetaPatch::default(), Some(("w", 2, "both")))?;
        assert_eq!(meta.custom_name.as_deref(), Some("private"));
        assert_eq!(meta.name_version, 1);
        tree.close_pane("w", 3, "side")?;
        svc.patch(&key, rename(1, "alone"))?;
        assert_eq!(tree.snapshot()?.windows[0].summary.window_name, "alone");
        Ok(())
    }

    #[test]
    fn late_read_does_not_consume_a_new_completion() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let key = "host:p".parse()?;
        for _ in 0..8 {
            svc.mark_done(&key)?;
        }
        assert!(svc.mark_read(&key, 7)?.unread_done());
        assert_eq!(svc.mark_read(&key, 4)?.read_through, 7);
        assert_eq!(store.snapshot()?.cursor.seq, 9);
        assert!(!svc.mark_read(&key, 8)?.unread_done());
        assert!(!svc.mark_read(&key, 7)?.unread_done());
        assert!(svc.mark_done(&key)?.unread_done());
        svc.mark_read(&key, u64::MAX)?;
        assert!(svc.mark_done(&key)?.unread_done());
        assert!(matches!(
            svc.mark_done(&"peer:p".parse()?),
            Err(Error::Forbidden)
        ));
        Ok(())
    }

    #[test]
    fn independent_edits_merge_and_stale_batch_rolls_back() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let key = "host:local:p".parse()?;
        let pin = |expected_version, value| {
            Some(Change {
                expected_version,
                value,
            })
        };
        let name = |expected_version, value| {
            Some(Change {
                expected_version,
                value,
            })
        };
        svc.patch(
            &key,
            MetaPatch {
                pinned: pin(0, true),
                ..Default::default()
            },
        )?;
        let both = svc.patch(
            &key,
            MetaPatch {
                custom_name: name(0, Some("label".into())),
                ..Default::default()
            },
        )?;
        assert!(both.pinned);
        assert_eq!(both.custom_name.as_deref(), Some("label"));
        assert!(matches!(
            svc.patch(
                &key,
                MetaPatch {
                    pinned: pin(1, false),
                    custom_name: name(0, None),
                    ..Default::default()
                }
            ),
            Err(Error::Conflict(_))
        ));
        assert_eq!(store.snapshot()?.pane_meta, [both]);
        let cleared = svc.patch(
            &key,
            MetaPatch {
                pinned: pin(1, false),
                custom_name: name(1, None),
                ..Default::default()
            },
        )?;
        assert!(!cleared.pinned);
        assert_eq!(cleared.custom_name, None);
        assert_eq!(cleared.meta_version, 3);
        let c = store.cursor()?;
        let events = store.events_since("host", c.log_epoch, 0, 10)?.events;
        assert_eq!(events.len(), 3);
        assert_eq!(events[2].event_type, "pane.meta");
        assert_eq!(events[2].payload["pinned"], false);
        Ok(())
    }

    #[test]
    fn invalid_name_is_atomic_and_completion_has_a_distinct_event() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let key = "host:p".parse()?;
        for bad in ["", "  ", "\u{3000}", "a\nb", "a\x1bb"] {
            let patch = MetaPatch {
                custom_name: Some(Change {
                    expected_version: 0,
                    value: Some(bad.into()),
                }),
                pinned: Some(Change {
                    expected_version: 0,
                    value: true,
                }),
                persisted: None,
            };
            assert!(matches!(svc.patch(&key, patch), Err(Error::Invalid(_))));
        }
        assert!(!svc.get(&key)?.pinned);
        svc.clone().mark_done(&key)?;
        svc.mark_read(&key, 1)?;
        let events = store.v1_events_since(0, 10)?.events;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, "pane.done");
        assert_eq!(events[0].payload["unreadDone"], true);
        assert_eq!(events[1].event_type, "pane.read");
        assert_eq!(events[1].payload["unreadDone"], false);
        assert!(events[1].payload["readAt"].is_string());
        Ok(())
    }

    #[test]
    fn parent_pane_key_persists_in_meta_and_survives_edits() -> Result<()> {
        let store = Store::open(":memory:", "host")?;
        let svc = ReadStateService::new(store.clone());
        let child: PaneKey = "host:child".parse()?;
        let parent: PaneKey = "peer:lead".parse()?;
        // Self-parent is ignored.
        assert_eq!(
            svc.set_initial_meta(&child, None, Some(child.clone()))?
                .parent_pane_key,
            None
        );
        let cursor = store.cursor()?;
        let meta = svc.set_initial_meta(&child, Some("worker".into()), Some(parent.clone()))?;
        assert_eq!(meta.parent_pane_key.as_ref(), Some(&parent));
        assert_eq!(meta.custom_name.as_deref(), Some("worker"));
        let event = store.events_after(cursor.seq, 1)?.events.pop().unwrap();
        let wire: PaneMetaEvent = serde_json::from_value(event.payload)?;
        assert_eq!(wire.parent_pane_key.as_ref(), Some(&parent));
        assert_eq!(wire.display_name, "worker");
        // Subsequent pin edit preserves parent_pane_key.
        let pinned = svc.patch(
            &child,
            MetaPatch {
                pinned: Some(Change {
                    expected_version: 0,
                    value: true,
                }),
                ..Default::default()
            },
        )?;
        assert_eq!(pinned.parent_pane_key.as_ref(), Some(&parent));
        assert_eq!(
            store.snapshot()?.pane_meta[0].parent_pane_key.as_ref(),
            Some(&parent)
        );
        Ok(())
    }
}
