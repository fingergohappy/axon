//! Keeps the memory of a daemon that runs for weeks close to what it needs.

#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
use std::time::{Duration, Instant};

/// How often the size is looked up, which costs some microseconds.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const LOOK: Duration = Duration::from_secs(1);
/// A release takes some milliseconds and locks one arena after the other.
#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
const PAUSE: Duration = Duration::from_secs(5);
/// Growth that is worth a release.
#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
const GROWTH: u64 = 16 << 20;
/// What was in use at that time is free later, and the size does not tell. So
/// it is tried again after 10 seconds, 20, and so on, until this.
#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
const LAST_TRY: Duration = Duration::from_secs(640);

/// Decides when memory is given back. glibc keeps freed blocks for later, and
/// only what is at the end of an arena goes back to the system by itself. It
/// can tell how much is free, but looks at every block for that.
#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
struct Gauge {
    /// The least memory since the last release.
    floor: u64,
    released: Instant,
    /// After the last release. None if there is no reason to try again.
    again: Option<Duration>,
}

#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
impl Gauge {
    fn new(now: Instant) -> Self {
        Self {
            floor: 0,
            released: now,
            again: None,
        }
    }

    fn is_due(&mut self, used: u64, now: Instant) -> bool {
        self.floor = self.floor.min(used);
        let since = now.saturating_duration_since(self.released);
        let has_grown = used - self.floor >= GROWTH && since >= PAUSE;
        if has_grown {
            self.again = Some(PAUSE);
        }
        has_grown || self.again.is_some_and(|again| since >= again)
    }

    fn released(&mut self, used: u64, now: Instant) {
        (self.floor, self.released) = (used, now);
        self.again = self.again.map(|t| t * 2).filter(|t| *t <= LAST_TRY);
    }
}

/// Threads share a few arenas instead of having one each. A release gives back only
/// what lies between the blocks in use, not the end of an arena, so many arenas
/// leave much behind. Whole files go back to the system at once. Has an effect only on arenas that do not exist yet: call it
/// before any thread is started.
pub fn limit_arenas() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: mallopt only sets a number.
    unsafe {
        libc::mallopt(libc::M_ARENA_MAX, ARENAS);
        // Otherwise glibc raises the first one to the largest block that was freed,
        // and then each arena keeps blocks of that size. The second one is what it
        // would come to by itself.
        libc::mallopt(libc::M_MMAP_THRESHOLD, LARGE);
        libc::mallopt(libc::M_TRIM_THRESHOLD, 64 << 20);
    }
}

/// Four leave some 7 MB less behind, but the threads of several searches then
/// wait for each other, which takes twice the time and almost twice the CPU.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const ARENAS: libc::c_int = 8;

/// Smaller blocks come and go too often for a mapping of their own.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const LARGE: libc::c_int = 4 << 20;

/// Memory of this process that no file backs.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn used() -> std::io::Result<u64> {
    let text = std::fs::read_to_string("/proc/self/statm")?;
    let mut pages = text.split(' ').skip(1).map_while(|n| n.parse::<u64>().ok());
    let (Some(resident), Some(shared)) = (pages.next(), pages.next()) else {
        return Err(std::io::ErrorKind::InvalidData.into());
    };
    // SAFETY: sysconf has no preconditions.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Ok(resident.saturating_sub(shared) * page.max(0) as u64)
}

/// Blocks while each arena is searched for free pages.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn release() {
    // SAFETY: malloc_trim has no preconditions and locks each arena itself.
    unsafe { libc::malloc_trim(0) };
}

/// Watches the memory of this process until its end, on a thread that serves
/// nothing else. For the daemon alone, which calls it once.
pub fn watch() -> std::io::Result<()> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    std::thread::Builder::new().name("heap".into()).spawn(|| {
        let mut gauge = Gauge::new(Instant::now());
        loop {
            std::thread::sleep(LOOK);
            // Perhaps there is no descriptor left at the moment.
            let Ok(before) = used() else { continue };
            let start = Instant::now();
            if !gauge.is_due(before, start) {
                continue;
            }
            release();
            let took = start.elapsed();
            let after = used().unwrap_or(before);
            gauge.released(after, Instant::now());
            let (before, after) = (before >> 10, after >> 10);
            tracing::debug!(?took, before, after, "gave memory back (kB)");
        }
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: u64 = 1 << 20;

    #[test]
    fn memory_is_given_back_when_it_has_grown() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut gauge = Gauge::new(start);
        assert!(!gauge.is_due(15 * MB, at(9)));
        assert!(!gauge.is_due(16 * MB, at(4)));
        assert!(gauge.is_due(16 * MB, at(9)));
        gauge.released(9 * MB, at(9));
        // Not at once after the last one.
        assert!(!gauge.is_due(90 * MB, at(13)));
        assert!(gauge.is_due(25 * MB, at(14)));
        gauge.released(20 * MB, at(14));
        // It has become less by itself, and more again.
        assert!(!gauge.is_due(4 * MB, at(20)));
        assert!(gauge.is_due(20 * MB, at(21)));
        // A clock that goes back is no reason to end.
        gauge.released(20 * MB, at(30));
        assert!(!gauge.is_due(90 * MB, at(29)));
    }

    #[test]
    fn it_is_tried_again_for_some_time_and_then_no_more() {
        let start = Instant::now();
        let mut gauge = Gauge::new(start);
        let mut tries = Vec::new();
        // In the middle of a read. The size never changes after that.
        for second in 5..100_000 {
            let now = start + Duration::from_secs(second);
            if gauge.is_due(140 * MB, now) {
                gauge.released(140 * MB, now);
                tries.push(second - 5);
            }
        }
        assert_eq!(tries, [0, 10, 30, 70, 150, 310, 630, 1270]);
        // Until it grows once more.
        let later = start + Duration::from_secs(200_000);
        assert!(gauge.is_due(156 * MB, later));
    }

    /// In a process of its own: other tests change the size of this one.
    #[test]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn what_a_long_read_leaves_is_given_back() {
        let name = "heap::tests::what_a_long_read_leaves_is_given_back_after_its_end";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([name, "--exact", "--ignored"])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{text}");
        assert!(text.contains("1 passed"), "{text}");
    }

    /// A read that takes longer than the time between two looks: many small
    /// blocks, all in use when memory is given back in the middle of it.
    #[test]
    #[ignore = "started by the test above"]
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn what_a_long_read_leaves_is_given_back_after_its_end() {
        // Threads get arenas of their own, and the last block of each stays.
        let blocks = std::thread::spawn(|| -> Vec<Vec<u8>> {
            (0..80_000).map(|_| vec![1u8; 1000]).collect()
        });
        let blocks = blocks.join().unwrap();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut gauge = Gauge::new(start);
        let look = |gauge: &mut Gauge, second| {
            let is_due = gauge.is_due(used().unwrap(), at(second));
            if is_due {
                release();
                gauge.released(used().unwrap(), at(second));
            }
            is_due
        };
        assert!(look(&mut gauge, 5));
        let during = used().unwrap();
        assert!(during >= 60 * MB, "{during}");
        let last = std::thread::spawn(move || {
            let mut blocks = blocks;
            blocks.pop()
        });
        let _last = last.join().unwrap();
        let end = used().unwrap();
        assert!(end + 16 * MB >= during, "it went by itself: {during} {end}");
        // Nobody reads any more.
        let tries = (6..60).filter(|second| look(&mut gauge, *second)).count();
        assert_eq!(tries, 2);
        let after = used().unwrap();
        assert!(after + 60 * MB <= during, "{during} {after}");
    }
}
