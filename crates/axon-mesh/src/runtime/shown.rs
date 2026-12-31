//! What only the processes of a pane tell: which program is in front, and where
//! a shell is. No event of its own tells clients when that changes, so the
//! regular look at the screens notices it and has the panes told again.
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use axon_proto::{address::InstanceId, v1::ProviderId};

/// A shell can run one command after another. Clients hear of a pane at once,
/// and then at most this often.
const PAUSE: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Shown {
    /// What it runs besides does not matter.
    Agent(ProviderId, u32),
    Shell {
        command: String,
        cwd: Option<String>,
    },
}

#[derive(Default)]
pub(crate) struct ShownPanes {
    told: HashMap<InstanceId, (Shown, Instant)>,
    /// Grows whenever there is something to tell.
    pub(crate) revision: u64,
}

impl ShownPanes {
    #[cfg(test)]
    pub(crate) fn pass_pause(&mut self) {
        self.told.values_mut().for_each(|(_, at)| *at -= PAUSE);
    }

    /// Takes all panes that there are, `None` for one that could not be read.
    /// Whether there is something to tell.
    pub(crate) fn look(&mut self, panes: Vec<(InstanceId, Option<Shown>)>, now: Instant) -> bool {
        let before = std::mem::take(&mut self.told);
        let mut is_new = false;
        for (id, shown) in panes {
            let old = before.get(&id);
            let next = match (shown, old) {
                (Some(shown), Some((last, at)))
                    if shown != *last && now.saturating_duration_since(*at) >= PAUSE =>
                {
                    is_new = true;
                    (shown, now)
                }
                (Some(shown), None) => {
                    is_new = true;
                    (shown, now)
                }
                // The next look finds it still different.
                (_, Some(old)) => old.clone(),
                (None, None) => continue,
            };
            self.told.insert(id, next);
        }
        self.revision += u64::from(is_new);
        is_new
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_is_told_once_and_a_busy_shell_only_from_time_to_time() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let shell = |command: &str| {
            Some(Shown::Shell {
                command: command.into(),
                cwd: Some("/w".into()),
            })
        };
        let agent = |pid| Some(Shown::Agent(ProviderId::Claude, pid));
        let mut panes = ShownPanes::default();
        let mut look =
            |shown: Option<Shown>, secs| panes.look(vec![("a".parse().unwrap(), shown)], at(secs));
        assert!(look(shell("zsh"), 0));
        assert!(!look(shell("zsh"), 1));
        // Right after it was told, a change waits, and is not forgotten.
        assert!(!look(shell("nvim"), 2));
        assert!(look(shell("nvim"), 5));
        assert!(!look(shell("nvim"), 20));
        // After a quiet time it is told at once.
        assert!(look(agent(7), 21));
        assert!(!look(None, 40), "it could not be read");
        assert!(!look(agent(7), 41));
        assert!(look(agent(8), 42), "another process of the same agent");
        // One command after another.
        let told = (50..80).filter(|i| look(shell(&i.to_string()), *i)).count();
        assert_eq!(told, 6);
        assert_eq!(panes.revision, 4 + 6);
        assert!(!panes.look(vec![], at(90)));
        assert!(panes.told.is_empty());
    }
}
