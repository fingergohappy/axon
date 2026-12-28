//! Keeps the memory of a daemon that runs for weeks close to what it needs.
use std::time::Duration;

/// How long a thread for blocking work waits for more. Each thread keeps up to
/// a thousand small blocks that it has freed, and each of those keeps a page.
/// The scan wakes the idle threads in turn, several times a second, so with the
/// usual ten seconds none of them ever ends: there remain as many as were once
/// busy at the same time. A new one costs less than a tenth of a millisecond.
pub const IDLE_THREAD: Duration = Duration::from_millis(100);

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    };

    #[test]
    fn threads_of_a_burst_end_although_work_goes_on() {
        let alive = Arc::new(AtomicUsize::new(0));
        let (starts, stops) = (alive.clone(), alive.clone());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .thread_keep_alive(IDLE_THREAD)
            .on_thread_start(move || _ = starts.fetch_add(1, Relaxed))
            .on_thread_stop(move || _ = stops.fetch_sub(1, Relaxed))
            .build()
            .unwrap();
        runtime.block_on(async {
            let sleep = |ms| move || std::thread::sleep(Duration::from_millis(ms));
            let burst: Vec<_> = (0..24)
                .map(|_| tokio::task::spawn_blocking(sleep(200)))
                .collect();
            for task in burst {
                task.await.unwrap();
            }
            assert!(alive.load(Relaxed) >= 24);
            // Each of them would get something to do within half a second.
            let start = std::time::Instant::now();
            while alive.load(Relaxed) > 8 {
                assert!(start.elapsed() < Duration::from_secs(5));
                tokio::task::spawn_blocking(sleep(0)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }
}
