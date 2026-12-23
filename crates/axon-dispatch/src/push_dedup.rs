//! Owner-local claims. A network timeout cannot tell us whether APNs accepted
//! the push, so claims survive both delivery failures and process restarts.
use crate::{Error, Result, Store};
use rusqlite::params;

pub(crate) const SCHEMA: &str = "
CREATE TABLE push_dedup (
    session_id TEXT NOT NULL, event_key TEXT NOT NULL, device_id TEXT NOT NULL,
    created_at INTEGER NOT NULL, PRIMARY KEY(session_id,event_key,device_id)
) WITHOUT ROWID;
CREATE INDEX push_expiry ON push_dedup(created_at);
";

const TTL_SECS: i64 = 7 * 86400;

#[derive(Clone)]
pub struct PushDedupService(Store);

impl PushDedupService {
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Times are Unix seconds. Reclaim expired rows even between sweeps.
    pub fn try_claim(
        &self,
        session_id: &str,
        event_key: &str,
        device_id: &str,
        now: i64,
    ) -> Result<bool> {
        if [session_id, event_key, device_id]
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err(Error::Invalid("empty push identity"));
        }
        self.0.write(|tx| {
            Ok(tx.execute(
                "INSERT INTO push_dedup VALUES(?,?,?,?)
                 ON CONFLICT(session_id,event_key,device_id)
                 DO UPDATE SET created_at=excluded.created_at WHERE created_at<=?",
                params![
                    session_id,
                    event_key,
                    device_id,
                    now,
                    now.saturating_sub(TTL_SECS)
                ],
            )? == 1)
        })
    }

    pub fn cleanup(&self, now: i64) -> Result<usize> {
        self.0.write(|tx| {
            Ok(tx.execute(
                "DELETE FROM push_dedup WHERE created_at<=?",
                [now.saturating_sub(TTL_SECS)],
            )?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claims_survive_restart_and_expire_without_advancing_events() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state.db");
        let db = Store::open(&path, "node")?;
        let before = db.cursor()?;
        let claims = PushDedupService::new(db);
        assert!(claims.try_claim("s", "e", "d", 100)?);
        assert!(claims.try_claim("s", "e", "d2", 100)?);
        assert!(claims.try_claim("s", "e2", "d", 100)?);
        assert!(claims.try_claim("s2", "e", "d", 100)?);
        drop(claims);
        let db = Store::open(path, "node")?;
        let claims = PushDedupService::new(db.clone());
        assert!(!claims.try_claim("s", "e", "d", 99 + TTL_SECS)?);
        assert_eq!(claims.cleanup(99 + TTL_SECS)?, 0);
        assert!(claims.try_claim("s", "e", "d", 100 + TTL_SECS)?);
        assert_eq!(claims.cleanup(100 + TTL_SECS)?, 3);
        assert!(!claims.try_claim("s", "e", "d", 100 + TTL_SECS)?);
        assert_eq!(before, db.cursor()?);
        Ok(())
    }
}
