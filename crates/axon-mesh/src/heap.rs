//! Keeps the memory of a daemon that runs for weeks close to what it needs.
use std::time::{Duration, Instant};

/// How long a thread for blocking work waits for more. Each thread keeps up to
/// a thousand small blocks that it has freed, and each of those keeps a page.
/// The scan wakes the idle threads in turn, several times a second, so with the
/// usual ten seconds none of them ever ends: there remain as many as were once
/// busy at the same time. A new one costs less than a tenth of a millisecond.
pub const IDLE_THREAD: Duration = Duration::from_millis(100);

/// How often the size is looked up, which costs some microseconds.
const LOOK: Duration = Duration::from_secs(1);
/// A release takes some milliseconds and locks one arena after the other.
const PAUSE: Duration = Duration::from_secs(5);
/// Growth that is worth a release.
const GROWTH: u64 = 16 << 20;

/// Decides when memory is given back. glibc keeps freed blocks for later, and
/// only what is at the end of an arena goes back to the system by itself.
#[derive(Default)]
struct Gauge {
    /// The least memory since the last release: what is really in use. Growth of
    /// that is not given back, so it must not be tried again and again.
    floor: u64,
    released: Option<Instant>,
}

impl Gauge {
    fn is_due(&mut self, used: u64, now: Instant) -> bool {
        self.floor = self.floor.min(used);
        let has_rested = self.released.is_none_or(|at| now - at >= PAUSE);
        has_rested && used - self.floor >= GROWTH
    }

    fn released(&mut self, used: u64, now: Instant) {
        self.floor = used;
        self.released = Some(now);
    }
}

/// Threads share a few arenas instead of having one each. A release gives back only
/// what lies between the blocks in use, not the end of an arena, so many arenas
/// leave much behind. Has an effect only on arenas that do not exist yet: call it
/// before any thread is started.
pub fn limit_arenas() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: mallopt only sets a number.
    unsafe {
        libc::mallopt(libc::M_ARENA_MAX, ARENAS);
    }
}

/// Two leave a little less behind, but four histories that are read at once then
/// wait for each other and take half as much time again.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const ARENAS: libc::c_int = 4;

/// Memory of this process that is not backed by a file. None where the
/// allocator is not glibc.
fn used() -> Option<u64> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let text = std::fs::read_to_string("/proc/self/statm").ok()?;
        let mut pages = text.split(' ').skip(1).map_while(|n| n.parse::<u64>().ok());
        let (resident, shared) = (pages.next()?, pages.next()?);
        // SAFETY: sysconf has no preconditions.
        let size = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
        Some(resident.saturating_sub(shared) * size)
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    None
}

/// Blocks while each arena is searched for free pages.
fn release() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: malloc_trim has no preconditions and locks each arena itself.
    unsafe {
        libc::malloc_trim(0);
    }
}

/// Never ends.
pub(crate) async fn watch() {
    let mut gauge = Gauge::default();
    loop {
        tokio::time::sleep(LOOK).await;
        let Some(before) = used() else {
            return std::future::pending().await;
        };
        if !gauge.is_due(before, Instant::now()) {
            continue;
        }
        let start = Instant::now();
        // Not on a thread that serves requests.
        let _ = tokio::task::spawn_blocking(release).await;
        let after = used().unwrap_or(before);
        gauge.released(after, Instant::now());
        let (took, before, after) = (start.elapsed(), before >> 10, after >> 10);
        tracing::debug!(?took, before, after, "gave memory back (kB)");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    };

    const MB: u64 = 1 << 20;

    /// Every block is small, and the last one keeps the arena from shrinking.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn small_blocks_of_another_thread_are_given_back() {
        let thread = std::thread::spawn(|| {
            let mut blocks: Vec<_> = (0..4096).map(|_| vec![1u8; 32 << 10]).collect();
            let last = blocks.pop();
            drop(blocks);
            last
        });
        let _last = thread.join().unwrap();
        let before = used().unwrap();
        release();
        let after = used().unwrap();
        // Other tests use memory at the same time.
        assert!(after + 64 * MB < before, "{before} -> {after}");
    }

    #[test]
    fn memory_is_given_back_after_it_has_grown() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut gauge = Gauge::default();
        // The start itself leaves something behind.
        assert!(gauge.is_due(60 * MB, at(0)));
        gauge.released(50 * MB, at(0));
        assert!(!gauge.is_due(65 * MB, at(100)));
        // The number of reads and their size do not matter.
        assert!(gauge.is_due(66 * MB, at(100)));
    }

    #[test]
    fn a_release_waits_for_the_last_one_to_be_some_time_ago() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut gauge = Gauge::default();
        gauge.released(50 * MB, at(0));
        assert!(!gauge.is_due(500 * MB, at(4)));
        assert!(gauge.is_due(500 * MB, at(5)));
    }

    #[test]
    fn memory_in_use_is_not_tried_again() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut gauge = Gauge::default();
        gauge.released(50 * MB, at(0));
        assert!(gauge.is_due(90 * MB, at(60)));
        // Nothing of it could be given back.
        gauge.released(90 * MB, at(60));
        assert!(!gauge.is_due(90 * MB, at(1000)));
        // It is no longer in use, and then there is new growth.
        assert!(!gauge.is_due(55 * MB, at(1001)));
        assert!(gauge.is_due(71 * MB, at(1002)));
    }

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
