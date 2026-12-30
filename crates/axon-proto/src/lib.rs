//! Shared protocol models for Nekox v1 and axon v2 peer/dispatch messages.

pub mod address;
pub mod auth;
pub mod config;
pub mod headless;
pub mod language;
pub mod layout;
mod rfc3339_secs;
pub mod template;
pub mod term_frame;
pub mod topology;
pub mod v1;
pub mod v2;
pub mod words;

/// Returns the crate identifier for smoke testing the workspace scaffold.
pub fn crate_name() -> &'static str {
    "axon-proto"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-proto");
    }
}
