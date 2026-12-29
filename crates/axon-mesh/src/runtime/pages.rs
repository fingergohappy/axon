//! Reading pages of conversations for clients, a limited number at a time. One
//! can take 64 MB while it is parsed.
use super::Providers;
use anyhow::{Context, Result};
use axon_providers::{HistoryCursor, HistoryPage, watcher::WatchTarget};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Whoever asks waits only for others of the same kind. The checks before a
/// delivery do not wait at all: they read little, and once for each agent.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Purpose {
    /// Somebody looks at the conversation.
    Open,
    /// Has little time and reads several, some of which can take long.
    Search,
}

pub(crate) struct Readers {
    open: Arc<Semaphore>,
    search: Arc<Semaphore>,
    /// Those that somebody is reading or wants to read.
    files: Mutex<HashMap<String, Arc<Semaphore>>>,
}

impl Readers {
    const OPEN: usize = 4;
    /// A search reads four at a time.
    const SEARCH: usize = 8;
    /// A client that asks again and again for a slow one leaves room for others.
    const SAME_FILE: usize = 2;

    async fn turn(&self, purpose: Purpose, file: &str) -> Result<[OwnedSemaphorePermit; 2]> {
        let same = {
            let mut files = self.files.lock().unwrap();
            files.retain(|_, turns| Arc::strong_count(turns) > 1);
            let new = || Arc::new(Semaphore::new(Self::SAME_FILE));
            // A search must not make somebody wait who opens this one.
            let key = format!("{purpose:?} {file}");
            files.entry(key).or_insert_with(new).clone()
        };
        let all = match purpose {
            Purpose::Open => &self.open,
            Purpose::Search => &self.search,
        };
        // In this order nobody holds a turn while waiting for a file.
        let same = same.acquire_owned().await?;
        Ok([same, all.clone().acquire_owned().await?])
    }

    /// The reading goes on when who asked has gone, and so does its turn.
    async fn read<T: Send + 'static>(
        &self,
        purpose: Purpose,
        file: &str,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let asked = Instant::now();
        let turn = self.turn(purpose, file).await?;
        let waited = asked.elapsed();
        tokio::spawn(async move {
            let _turn = turn;
            let start = Instant::now();
            let result = read.await;
            tracing::debug!(?purpose, ?waited, took = ?start.elapsed(), "read a conversation");
            result
        })
        .await?
    }
}

impl Default for Readers {
    fn default() -> Self {
        Self {
            open: Arc::new(Semaphore::new(Self::OPEN)),
            search: Arc::new(Semaphore::new(Self::SEARCH)),
            files: Default::default(),
        }
    }
}

impl Providers {
    pub(crate) async fn page(
        &self,
        purpose: Purpose,
        target: WatchTarget,
        before: Option<HistoryCursor>,
        limit: usize,
    ) -> Result<HistoryPage> {
        let provider = self.registry.get(target.provider_id);
        let provider = provider.context("unknown provider")?;
        let (env, transcript) = (self.env.clone(), target.transcript);
        let file = match transcript.transcript_path.is_empty() {
            true => transcript.session_id.clone(),
            false => transcript.transcript_path.clone(),
        };
        let read = async move {
            provider
                .fetch_history_page(&transcript, before.as_ref(), limit, &env)
                .await
        };
        self.readers.read(purpose, &file, read).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Purpose::{Open, Search};
    use std::{future::pending, time::Duration};
    use tokio::time::timeout;

    const SOON: Duration = Duration::from_millis(50);

    /// Reads that never end, whose clients have gone.
    async fn abandon(readers: &Readers, purpose: Purpose, file: &str) {
        let read = readers.read(purpose, file, pending::<Result<()>>());
        assert!(timeout(SOON, read).await.is_err());
    }

    async fn is_read(readers: &Readers, purpose: Purpose, file: &str) -> bool {
        let read = readers.read(purpose, file, async { Ok(()) });
        timeout(SOON, read).await.is_ok_and(|r| r.is_ok())
    }

    #[tokio::test(start_paused = true)]
    async fn nobody_waits_for_another_purpose() {
        let readers = Readers::default();
        for n in 0..20 {
            abandon(&readers, Search, &format!("slow {n}")).await;
        }
        assert!(!is_read(&readers, Search, "small").await);
        for file in ["small", "slow 1"] {
            assert!(is_read(&readers, Open, file).await, "{file}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn asking_again_for_a_slow_one_leaves_room_for_others() {
        let readers = Readers::default();
        for _ in 0..20 {
            abandon(&readers, Open, "slow").await;
        }
        assert!(!is_read(&readers, Open, "slow").await);
        assert!(is_read(&readers, Open, "small").await);
        // There is a limit for all, which holds when the clients have gone.
        for n in 0..Readers::OPEN {
            abandon(&readers, Open, &format!("slow {n}")).await;
        }
        assert!(!is_read(&readers, Open, "small").await);
        // Who does not wait any more is forgotten.
        assert!(readers.files.lock().unwrap().len() <= Readers::OPEN + 1);
    }
}
