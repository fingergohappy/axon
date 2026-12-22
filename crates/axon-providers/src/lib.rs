//! Coding agent provider adapters (agy, claude, codex, pi, opencode) and process-tree scoring.

/// Returns the crate identifier for smoke testing the workspace scaffold.
pub fn crate_name() -> &'static str {
    "axon-providers"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-providers");
    }
}
