use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant, SystemTime},
};

/// The longest pause that a relay can ask for. Its limits are for one day.
const MAX_PAUSE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Clone, Copy)]
pub(super) struct Now {
    /// Goes on while the machine sleeps, but somebody can set it.
    wall: SystemTime,
    /// Nobody can set it, but it stands still while the machine sleeps.
    awake: Instant,
}

impl Now {
    pub(super) fn read() -> Self {
        Self {
            wall: SystemTime::now(),
            awake: Instant::now(),
        }
    }
}

struct Pause {
    since: Now,
    length: Duration,
}

impl Pause {
    /// Over as soon as either clock says so. A clock that was set back to
    /// before the pause says nothing about it, so it ends the pause as well.
    fn lasts(&self, now: Now) -> bool {
        now.awake.saturating_duration_since(self.since.awake) < self.length
            && now
                .wall
                .duration_since(self.since.wall)
                .is_ok_and(|passed| passed < self.length)
    }
}

/// Device tokens that the relay takes nothing for at present.
#[derive(Default)]
pub(super) struct Pauses(Mutex<HashMap<String, Pause>>);

impl Pauses {
    pub(super) fn contains(&self, token: &str, now: Now) -> bool {
        let pauses = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        pauses.get(token).is_some_and(|pause| pause.lasts(now))
    }

    pub(super) fn insert(&self, token: &str, length: Duration, now: Now) {
        let mut pauses = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        pauses.retain(|_, pause| pause.lasts(now));
        pauses.insert(
            token.to_owned(),
            Pause {
                since: now,
                length: length.min(MAX_PAUSE),
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    /// After `awake` of running and `asleep` of sleep.
    fn later(now: Now, awake: Duration, asleep: Duration) -> Now {
        Now {
            wall: now.wall + awake + asleep,
            awake: now.awake + awake,
        }
    }

    #[test]
    fn a_pause_ends_on_time_also_when_the_machine_slept() {
        let pauses = Pauses::default();
        let start = Now::read();
        pauses.insert("phone", 22 * HOUR, start);
        for (awake, asleep, paused) in [
            (0, 0, true),
            (21, 0, true),
            (22, 0, false),
            (2, 19, true),
            (2, 20, false),
            (0, 22, false),
        ] {
            let now = later(start, awake * HOUR, asleep * HOUR);
            assert_eq!(pauses.contains("phone", now), paused, "{awake} {asleep}");
            assert!(!pauses.contains("other", now));
        }
    }

    #[test]
    fn a_clock_that_is_set_back_never_makes_a_pause_longer() {
        let pauses = Pauses::default();
        let start = Now::read();
        pauses.insert("phone", Duration::MAX, start);
        let back = |now: Now, by: Duration| Now {
            wall: now.wall - by,
            ..now
        };
        // A day at most, whatever the relay asks for.
        assert!(pauses.contains("phone", later(start, 23 * HOUR, HOUR / 2)));
        assert!(!pauses.contains("phone", later(start, 24 * HOUR, Duration::ZERO)));
        // Back by less than what has passed: the other clock still counts.
        let day = later(start, 24 * HOUR, Duration::ZERO);
        assert!(!pauses.contains("phone", back(day, 10 * HOUR)));
        assert!(pauses.contains("phone", back(later(start, 20 * HOUR, HOUR), 10 * HOUR)));
        // Back to before the pause.
        assert!(!pauses.contains("phone", back(start, 72 * HOUR)));
    }

    #[test]
    fn pauses_that_are_over_are_forgotten() {
        let pauses = Pauses::default();
        let start = Now::read();
        pauses.insert("old", HOUR, start);
        pauses.insert("new", HOUR, later(start, Duration::ZERO, 2 * HOUR));
        let left = pauses.0.lock().unwrap();
        assert_eq!(left.keys().collect::<Vec<_>>(), ["new"]);
    }
}
