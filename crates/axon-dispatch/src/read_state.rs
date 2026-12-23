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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaneMeta {
    pub pane_key: PaneKey,
    pub done_rev: u64,
    pub read_through: u64,
    pub pinned: bool,
    pub custom_name: Option<String>,
    pub meta_version: u64,
    pub pin_version: u64,
    pub name_version: u64,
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
}

impl MetaPatch {
    fn apply(self, meta: &mut PaneMeta) -> Result<()> {
        if let Some(name) = self.custom_name.as_ref().and_then(|c| c.value.as_deref())
            && (name.trim().is_empty() || name.chars().any(char::is_control))
        {
            return Err(Error::Invalid("invalid custom name"));
        }
        if self.pinned.is_none() && self.custom_name.is_none() {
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
            update(tx, key, "pane.meta", None, |_, meta| {
                MetaPatch {
                    pinned: self.pin.then_some(Change {
                        expected_version: meta.pin_version,
                        value: session.pinned,
                    }),
                    custom_name: self.rename.then(|| Change {
                        expected_version: meta.name_version,
                        value: (!session.title.is_empty()).then(|| session.title.clone()),
                    }),
                }
                .apply(meta)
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
    }

    pub fn patch(&self, key: &PaneKey, patch: MetaPatch) -> Result<PaneMeta> {
        self.patch_with_window(key, patch, None)
    }

    /// Apply the optional (window ID, revision, name) and pane changes in
    /// one transaction. A stale metadata version rolls back the layout too.
    pub fn patch_with_window(
        &self,
        key: &PaneKey,
        patch: MetaPatch,
        rename: Option<(&str, u64, &str)>,
    ) -> Result<PaneMeta> {
        self.update(key, "pane.meta", None, |tx, meta| {
            if let Some((id, revision, name)) = rename {
                crate::tree::rename_window(tx, id, revision, name, Some(key))?;
            }
            patch.apply(meta)
        })
    }

    fn update(
        &self,
        key: &PaneKey,
        kind: &str,
        through: Option<u64>,
        mutate: impl FnOnce(&Transaction<'_>, &mut PaneMeta) -> Result<()>,
    ) -> Result<PaneMeta> {
        self.check(key)?;
        self.0.write(|tx| update(tx, key, kind, through, mutate))
    }
}

pub(crate) fn mark_done(tx: &Transaction<'_>, key: &PaneKey) -> Result<PaneMeta> {
    update(tx, key, "pane.done", None, |_, meta| {
        meta.done_rev += 1;
        Ok(())
    })
}

fn update(
    tx: &Transaction<'_>,
    key: &PaneKey,
    kind: &str,
    through: Option<u64>,
    mutate: impl FnOnce(&Transaction<'_>, &mut PaneMeta) -> Result<()>,
) -> Result<PaneMeta> {
    let old = load(tx, key)?;
    let mut m = old.clone();
    mutate(tx, &mut m)?;
    // A current receipt acknowledges the read even when already caught up.
    // A stale receipt must not produce a new event.
    if through.is_some_and(|rev| rev < old.read_through) {
        return Ok(m);
    }
    tx.execute(
                "INSERT INTO pane_meta(pane_key,done_rev,read_through,pinned,custom_name,
                meta_version,pin_version,name_version,updated_at) VALUES(?,?,?,?,?,?,?,?,unixepoch())
                ON CONFLICT(pane_key) DO UPDATE SET done_rev=excluded.done_rev,read_through=excluded.read_through,
                pinned=excluded.pinned,custom_name=excluded.custom_name,meta_version=excluded.meta_version,
                pin_version=excluded.pin_version,name_version=excluded.name_version,updated_at=excluded.updated_at",
                params![
                    key.to_string(),
                    m.done_rev,
                    m.read_through,
                    m.pinned,
                    m.custom_name,
                    m.meta_version,
                    m.pin_version,
                    m.name_version
                ],
            )?;
    let mut payload = json!({
        "paneKey":key,"doneRev":m.done_rev,"readThrough":m.read_through,
        "unreadDone":m.unread_done(),"pinned":m.pinned,"displayName":m.custom_name.as_deref().unwrap_or_default(),
        "metaVersion":m.meta_version,"pinVersion":m.pin_version,"nameVersion":m.name_version
    });
    if kind == "pane.read" {
        payload["readAt"] =
            json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    if kind == "pane.meta" {
        let names = tx
            .query_row(
                "SELECT w.window_name,s.name FROM pane_instances p JOIN windows w USING(window_id)
                     JOIN workspace_sessions s USING(session_id)
                     WHERE p.pane_key=? AND p.lifecycle_state IN ('creating','live')",
                [key.to_string()],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?;
        let (window, session) = names.unwrap_or_default();
        payload["session"] = json!(session);
        payload["windowName"] = json!(window);
    }
    emit(tx, kind, payload)?;
    let pin = (old.pin_version != m.pin_version).then_some(m.pinned);
    let custom_name = (old.name_version != m.name_version).then_some(m.custom_name.as_deref());
    let read_done = through.is_some() && !m.unread_done();
    if pin.is_some() || custom_name.is_some() || read_done {
        crate::session::sync_pane(tx, key, pin, custom_name, read_done)?;
    }
    Ok(m)
}

const SELECT: &str = "SELECT pane_key,done_rev,read_through,pinned,custom_name,meta_version,pin_version,name_version FROM pane_meta";

fn decode(r: &rusqlite::Row<'_>) -> Result<PaneMeta> {
    Ok(PaneMeta {
        pane_key: r.get::<_, String>(0)?.parse()?,
        done_rev: r.get(1)?,
        read_through: r.get(2)?,
        pinned: r.get(3)?,
        custom_name: r.get(4)?,
        meta_version: r.get(5)?,
        pin_version: r.get(6)?,
        name_version: r.get(7)?,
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
            custom_name: None,
            meta_version: 0,
            pin_version: 0,
            name_version: 0,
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
    fn stale_pin_rolls_back_window_and_both_events() -> Result<()> {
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
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, "pane.layout");
        assert_eq!(events[1].event_type, "pane.meta");
        assert_eq!(events[1].payload["windowName"], "new");
        assert_eq!(events[1].payload["session"], "workspace");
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
                custom_name: None,
            },
        )?;
        let both = svc.patch(
            &key,
            MetaPatch {
                pinned: None,
                custom_name: name(0, Some("label".into())),
            },
        )?;
        assert!(both.pinned);
        assert_eq!(both.custom_name.as_deref(), Some("label"));
        assert!(matches!(
            svc.patch(
                &key,
                MetaPatch {
                    pinned: pin(1, false),
                    custom_name: name(0, None)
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
}
