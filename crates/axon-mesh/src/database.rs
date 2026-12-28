//! One thread for all calls to the database, which run one after the other.
//!
//! There are several each second even if nobody does anything. On the threads
//! that tokio keeps for blocking work they woke one after the other, so that
//! none was idle long enough to end, and each kept memory from its busiest time.
use anyhow::{Context, Result, anyhow};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, mpsc},
};
use tokio::sync::{Semaphore, oneshot};

type Call = Box<dyn FnOnce() + Send>;
/// Or what a panic has left.
type Answer<T> = std::thread::Result<Result<T>>;

#[derive(Clone)]
pub(crate) struct Database {
    /// In the order in which they were asked for. Who has gone before its turn
    /// is left out.
    turn: Arc<Semaphore>,
    calls: mpsc::Sender<Call>,
}

impl Database {
    pub(crate) fn start() -> Result<Self> {
        let (calls, next) = mpsc::channel::<Call>();
        // Ends with the last sender.
        std::thread::Builder::new()
            .name("database".into())
            .spawn(move || next.into_iter().for_each(|call| call()))
            .context("no thread for the database")?;
        Ok(Self {
            turn: Arc::new(Semaphore::new(1)),
            calls,
        })
    }

    /// A call that has begun goes on when who asked has gone. A panic is an
    /// error of that call alone.
    pub(crate) async fn call<T: Send + 'static>(
        &self,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let answered = self.begin(call).await?;
        #[cfg(test)]
        let answered = holding_the_clock(answered);
        Self::end(answered.await)
    }

    async fn begin<T: Send + 'static>(
        &self,
        call: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<oneshot::Receiver<Answer<T>>> {
        let turn = self.turn.clone().acquire_owned().await?;
        let runtime = tokio::runtime::Handle::current();
        let (answer, answered) = oneshot::channel();
        let job = move || {
            let _runtime = runtime.enter();
            let result = catch_unwind(AssertUnwindSafe(call));
            drop(turn);
            let _ = answer.send(result);
        };
        self.calls
            .send(Box::new(job))
            .map_err(|_| anyhow!("the database thread has ended"))?;
        Ok(answered)
    }

    fn end<T>(answered: Result<Answer<T>, impl Into<anyhow::Error>>) -> Result<T> {
        let answer = answered.map_err(Into::into)?;
        answer.map_err(|_| anyhow!("a call to the database panicked"))?
    }

    /// Keeps all others waiting.
    #[cfg(test)]
    pub(crate) async fn hold(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(self.turn.clone().acquire_owned().await?)
    }

    /// Waits for all calls so far, and takes no more. The process may end then.
    pub(crate) async fn close(&self) {
        let _last = self.turn.acquire().await;
        self.turn.close();
    }
}

/// A paused clock stands still for blocking work of the runtime alone. It would
/// go on to the next timeout while the thread of the database works.
#[cfg(test)]
async fn holding_the_clock<T: Send + 'static>(
    answered: oneshot::Receiver<Answer<T>>,
) -> Result<Answer<T>> {
    Ok(tokio::task::spawn_blocking(move || answered.blocking_recv()).await??)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Mutex, time::Duration};

    #[tokio::test]
    async fn calls_keep_their_order_and_their_thread() {
        let database = Database::start().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let calls = (0..20).map(|n| {
            let seen = seen.clone();
            database.call(move || {
                // What it calls may need the runtime.
                tokio::runtime::Handle::current();
                seen.lock().unwrap().push((n, std::thread::current().id()));
                Ok(n)
            })
        });
        let results = futures_util::future::join_all(calls).await;
        assert!(results.into_iter().map(Result::unwrap).eq(0..20));
        let seen = seen.lock().unwrap();
        assert!(seen.iter().map(|(n, _)| *n).eq(0..20));
        assert!(seen.iter().all(|(_, thread)| *thread == seen[0].1));
    }

    #[tokio::test]
    async fn an_error_or_a_panic_is_only_for_its_call() {
        let database = Database::start().unwrap();
        let failed = database.call(|| Err::<(), _>(anyhow!("no such row"))).await;
        assert_eq!(failed.unwrap_err().to_string(), "no such row");
        let panicked = database.call(|| -> Result<()> { panic!("a bug") }).await;
        assert!(panicked.unwrap_err().to_string().contains("panicked"));
        assert_eq!(database.call(|| Ok(1)).await.unwrap(), 1);
    }

    /// Without what `call` does for the clock of a test.
    #[tokio::test]
    async fn the_answer_comes_as_it_does_in_the_daemon() {
        let database = Database::start().unwrap();
        let answered = database.begin(|| Ok(1)).await.unwrap();
        assert_eq!(Database::end(answered.await).unwrap(), 1);
        let answered = database.begin(|| Err::<(), _>(anyhow!("no such row")));
        let failed = Database::end(answered.await.unwrap().await);
        assert_eq!(failed.unwrap_err().to_string(), "no such row");
        let answered = database.begin(|| -> Result<()> { panic!("a bug") });
        let panicked = Database::end(answered.await.unwrap().await);
        assert!(panicked.unwrap_err().to_string().contains("panicked"));
        assert_eq!(database.call(|| Ok(2)).await.unwrap(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_paused_clock_does_not_go_on_during_a_call() {
        let database = Database::start().unwrap();
        let slow = database.call(|| {
            std::thread::sleep(Duration::from_millis(50));
            Ok(())
        });
        let done = tokio::time::timeout(Duration::from_secs(1), slow).await;
        done.unwrap().unwrap();
    }

    /// As when a client closes its connection, and then the daemon ends.
    #[tokio::test]
    async fn what_has_begun_is_finished_and_what_is_queued_is_not_lost() {
        let database = Database::start().unwrap();
        let done = Arc::new(Mutex::new(Vec::new()));
        let write = |name: &'static str| {
            let done = done.clone();
            database.call(move || {
                std::thread::sleep(Duration::from_millis(100));
                done.lock().unwrap().push(name);
                Ok(())
            })
        };
        let soon = Duration::from_millis(20);
        // The first has begun when its caller goes, the second has not.
        assert!(tokio::time::timeout(soon, write("begun")).await.is_err());
        assert!(tokio::time::timeout(soon, write("left")).await.is_err());
        let queued = async { write("queued").await.unwrap() };
        let end = async {
            tokio::task::yield_now().await;
            database.close().await;
            assert_eq!(*done.lock().unwrap(), ["begun", "queued"]);
        };
        tokio::join!(queued, end);
        assert!(write("late").await.is_err());
    }
}
