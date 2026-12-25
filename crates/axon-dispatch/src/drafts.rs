//! Which agents have unsent text in their input box. Kept across daemon
//! restarts, because the keys that put it there are not seen again.
use rusqlite::{OptionalExtension, params};

use crate::{Result, Store};

pub(crate) const SCHEMA: &str = "
CREATE TABLE input_drafts (
    instance_id TEXT PRIMARY KEY, has_text INTEGER NOT NULL, interrupted INTEGER NOT NULL
) STRICT;
";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InputDraft {
    pub has_text: bool,
    /// The user stopped a turn with Esc and has sent nothing since.
    pub interrupted: bool,
}

#[derive(Clone)]
pub struct DraftService(Store);

impl DraftService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    pub fn get(&self, instance_id: &str) -> Result<InputDraft> {
        self.0.read(|tx| {
            Ok(tx
                .query_row(
                    "SELECT has_text, interrupted FROM input_drafts WHERE instance_id=?",
                    [instance_id],
                    |r| {
                        Ok(InputDraft {
                            has_text: r.get(0)?,
                            interrupted: r.get(1)?,
                        })
                    },
                )
                .optional()?
                .unwrap_or_default())
        })
    }

    pub fn set(&self, instance_id: &str, draft: InputDraft) -> Result<()> {
        self.0.write(|tx| {
            if draft == InputDraft::default() {
                tx.execute(
                    "DELETE FROM input_drafts WHERE instance_id=?",
                    [instance_id],
                )?;
            } else {
                tx.execute(
                    "INSERT INTO input_drafts VALUES(?,?,?) ON CONFLICT(instance_id)
                     DO UPDATE SET has_text=excluded.has_text, interrupted=excluded.interrupted",
                    params![instance_id, draft.has_text, draft.interrupted],
                )?;
            }
            Ok(())
        })
    }

    /// Forget launches that have ended.
    pub fn prune(&self) -> Result<usize> {
        self.0.write(|tx| {
            Ok(tx.execute(
                "DELETE FROM input_drafts WHERE instance_id NOT IN
                 (SELECT instance_id FROM pane_instances WHERE lifecycle_state IN ('creating','live'))",
                [],
            )?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drafts_survive_a_restart_and_end_with_the_launch() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("state.db");
        let draft = InputDraft {
            has_text: true,
            interrupted: false,
        };
        let drafts = DraftService::new(Store::open(&file, "node")?);
        assert_eq!(drafts.get("i1")?, InputDraft::default());
        drafts.set("i1", draft)?;
        drop(drafts);
        let drafts = DraftService::new(Store::open(&file, "node")?);
        assert_eq!(drafts.get("i1")?, draft);
        assert_eq!(drafts.prune()?, 1);
        drafts.set("i1", draft)?;
        drafts.set("i1", InputDraft::default())?;
        assert_eq!(drafts.prune()?, 0);
        Ok(())
    }
}
