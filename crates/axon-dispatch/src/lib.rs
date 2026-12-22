//! Cross-host task dispatch bus, channel document hosting, and delivery queue.

/// Returns the crate identifier for smoke testing the workspace scaffold.
pub fn crate_name() -> &'static str {
    "axon-dispatch"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-dispatch");
    }
}
