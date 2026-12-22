//! Decentralized peer-to-peer mesh routing, HMAC auth, and local bridges.

/// Returns the crate identifier for smoke testing the workspace scaffold.
pub fn crate_name() -> &'static str {
    "axon-mesh"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-mesh");
    }
}
