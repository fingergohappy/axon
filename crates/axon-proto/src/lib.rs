//! Shared protocol models for SiliGo v1 and axon v2 peer/dispatch messages.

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
