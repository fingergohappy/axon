//! Keeps typing fast while the machine is busy.
//!
//! What the user types to stays in the unit of the daemon: the daemon, the
//! shims, the shells, editors and agents in the panes. What those start, builds
//! and tests above all, goes to a scope of its own with a small share of the
//! CPU, and so do the agents without a terminal. The first group also gets a
//! short slice, which lets a thread run soon after it wakes, for the same share.
//!
//! On Linux this needs a daemon that systemd has started as a user service. No
//! process is ever stopped by it: the scope kills nothing when it ends.
//!
//! On macOS launchd holds a daemon and its shims below ordinary programs unless
//! the job is interactive. `axon service` sees to that, and nothing is left to
//! do here.
#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(test, target_os = "linux"))]
mod roles;
#[cfg(target_os = "linux")]
pub use linux::thread_started;
#[cfg(target_os = "linux")]
pub(crate) use linux::watch;

/// For a runtime of the daemon, whose idle threads end and are replaced.
#[cfg(not(target_os = "linux"))]
pub fn thread_started() {}

/// Never ends.
#[cfg(not(target_os = "linux"))]
pub(crate) async fn watch(_is_on: bool) {
    std::future::pending().await
}

#[cfg(test)]
mod tests;
