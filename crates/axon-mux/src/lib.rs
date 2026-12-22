//! Native PTY multiplexer abstraction (`NativePtyBackend` / `axon-shim`), `SplitTree` layout, process reaping, and `boot_id`.

/// Returns the crate identifier for smoke testing the workspace scaffold.
pub fn crate_name() -> &'static str {
    "axon-mux"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-mux");
    }
}
