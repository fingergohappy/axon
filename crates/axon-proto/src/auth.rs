//! Authentication primitives shared by client, peer and hook handlers.
use std::fmt::Write;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;

pub const HEADER_NODE_ID: &str = "X-Axon-Node-ID";
pub const HEADER_TIMESTAMP: &str = "X-Axon-Timestamp";
pub const HEADER_NONCE: &str = "X-Axon-Nonce";
pub const HEADER_SIGNATURE: &str = "X-Axon-Signature";
pub const PEER_AUTH_VERSION: &str = "v1";
pub const PEER_AUTH_PURPOSE_RPC: &str = "rpc";
pub const PEER_AUTH_PURPOSE_STREAM: &str = "stream";
pub const DEFAULT_MAX_HMAC_SKEW_SECS: i64 = 300;

const SIGNATURE_PREFIX: &str = "sha256=";

/// A token empty after trimming disables client auth. Validate the configuration
/// before starting the listener to enforce the loopback restriction. Pass the
/// decoded query token only on routes that allow it (WS/media). A supplied
/// Bearer credential takes precedence, even when it fails verification.
pub fn check_bearer(
    expected: &str,
    authorization: Option<&str>,
    query_token: Option<&str>,
) -> bool {
    let expected = expected.trim();
    if expected.is_empty() {
        return true;
    }

    let header = authorization.unwrap_or_default().trim();
    let token = match header.split_once(' ') {
        Some((scheme, token)) if scheme.eq_ignore_ascii_case("bearer") => token,
        _ => query_token.unwrap_or_default(),
    };
    token.trim().as_bytes().ct_eq(expected.as_bytes()).into()
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum HmacError {
    #[error("HMAC secret is not configured")]
    EmptySecret,
    #[error("invalid timestamp header")]
    InvalidTimestamp,
    #[error("timestamp outside allowed skew")]
    TimestampSkew,
    #[error("signature must start with sha256=")]
    MissingPrefix,
    #[error("signature mismatch")]
    SignatureMismatch,
}

/// Lowercase SHA-256 hex digest of the exact bytes sent on the wire.
pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Concatenate the nine fields in argument order. Each is encoded as its
/// decimal UTF-8 byte length, a colon, then the unmodified value. Use the
/// raw request path and query, [`sha256_hex`] of the body and the same timestamp
/// header supplied to [`verify_hmac`]. Receivers must check nonce reuse separately.
#[allow(clippy::too_many_arguments)]
pub fn canonical_peer_message(
    version: &str,
    purpose: &str,
    sender_node: &str,
    target_node: &str,
    method: &str,
    path_and_query: &str,
    body_sha256: &str,
    timestamp: &str,
    nonce: &str,
) -> String {
    let mut message = String::new();
    for field in [
        version,
        purpose,
        sender_node,
        target_node,
        method,
        path_and_query,
        body_sha256,
        timestamp,
        nonce,
    ] {
        write!(message, "{}:{field}", field.len()).expect("writing to String cannot fail");
    }
    message
}

/// Sign exactly the caller's canonical message, including the timestamp.
pub fn compute_hmac(secret: &str, message: impl AsRef<[u8]>) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(message.as_ref());
    format!(
        "{SIGNATURE_PREFIX}{}",
        hex::encode(mac.finalize().into_bytes())
    )
}

/// Verify a signed message and Unix timestamp in seconds. A non-positive
/// max_skew selects the default ±300s window. As in siligod, the caller MUST
/// construct message using the received timestamp header to bind freshness
/// to the signature. The window alone cannot prevent replays within it.
pub fn verify_hmac(
    secret: &str,
    message: impl AsRef<[u8]>,
    sig_header: &str,
    ts_header: &str,
    now: i64,
    max_skew: i64,
) -> Result<(), HmacError> {
    if secret.trim().is_empty() {
        return Err(HmacError::EmptySecret);
    }
    let ts = ts_header
        .trim()
        .parse::<i64>()
        .map_err(|_| HmacError::InvalidTimestamp)?;
    let limit = if max_skew > 0 {
        max_skew
    } else {
        DEFAULT_MAX_HMAC_SKEW_SECS
    };
    if now.abs_diff(ts) > limit as u64 {
        return Err(HmacError::TimestampSkew);
    }

    let sig = sig_header.trim();
    if !sig.starts_with(SIGNATURE_PREFIX) {
        return Err(HmacError::MissingPrefix);
    }
    let expected = compute_hmac(secret, message);
    if !bool::from(sig.as_bytes().ct_eq(expected.as_bytes())) {
        return Err(HmacError::SignatureMismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_header_precedes_optional_query() {
        assert!(check_bearer("", None, None));
        assert!(check_bearer("test", Some("  BeArEr   test  "), None));
        assert!(check_bearer("test", None, Some(" test ")));
        assert!(check_bearer("test", Some("Basic other"), Some("test")));
        assert!(!check_bearer("test", Some("Bearer Test"), Some("test")));
        assert!(!check_bearer("test", Some("Bearer\ttest"), None));
        assert!(!check_bearer("test", Some("Bearers test"), None));
        assert!(!check_bearer("test", None, None));
        assert!(!check_bearer("test", None, Some("bad")));
    }

    #[test]
    fn bearer_trims_configured_and_supplied_tokens() {
        assert!(check_bearer(" \t ", None, None));
        assert!(check_bearer("\t test ", Some("Bearer test "), None));
        assert!(check_bearer(" test ", None, Some("  test ")));
        assert!(!check_bearer(" test ", Some("Bearer Test"), Some("test")));
    }

    #[test]
    fn rfc4231_case_2_and_wire_format() {
        assert_eq!(
            compute_hmac("Jefe", "what do ya want for nothing?"),
            "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn body_digest_uses_lowercase_hex_without_prefix() {
        assert_eq!(
            sha256_hex([]),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn peer_message_preserves_field_boundaries_and_utf8_bytes() {
        let message =
            canonical_peer_message("1", "a|b", "c", "d", "GET", "/?q=界", "", "01", ":\n");
        assert_eq!(message, "1:13:a|b1:c1:d3:GET7:/?q=界0:2:012::\n");
        assert_ne!(
            message,
            canonical_peer_message("1", "a", "b|c", "d", "GET", "/?q=界", "", "01", ":\n")
        );
    }

    #[test]
    fn peer_signature_binds_each_request_field() {
        let body = sha256_hex(b"{}");
        let fields = [
            PEER_AUTH_VERSION,
            PEER_AUTH_PURPOSE_RPC,
            "alpha",
            "beta",
            "POST",
            "/peer/v1/dispatch?x=1",
            &body,
            "500",
            "n1",
        ];
        let canonical = |parts: [&str; 9]| {
            let [
                version,
                purpose,
                sender,
                target,
                method,
                uri,
                digest,
                ts,
                nonce,
            ] = parts;
            canonical_peer_message(
                version, purpose, sender, target, method, uri, digest, ts, nonce,
            )
        };
        let sig = compute_hmac("test", canonical(fields));
        assert_eq!(
            verify_hmac("test", canonical(fields), &sig, fields[7], 500, 0),
            Ok(())
        );
        let changed_body = sha256_hex(b"{ }");
        let replacements = [
            "v2",
            PEER_AUTH_PURPOSE_STREAM,
            "other",
            "gamma",
            "GET",
            "/peer/v1/dispatch?x=2",
            &changed_body,
            "501",
            "n2",
        ];
        for (i, replacement) in replacements.into_iter().enumerate() {
            let mut changed = fields;
            changed[i] = replacement;
            assert_eq!(
                verify_hmac("test", canonical(changed), &sig, changed[7], 500, 0),
                Err(HmacError::SignatureMismatch),
                "changed field {i}"
            );
        }
    }

    #[test]
    fn timestamp_window_is_symmetric_inclusive_and_overflow_safe() {
        let sig = compute_hmac("test", "500\nbody");
        for now in [200, 500, 800] {
            assert_eq!(
                verify_hmac("test", "500\nbody", &sig, "500", now, 0),
                Ok(())
            );
        }
        for (now, limit) in [(199, -1), (801, 0), (502, 1), (i64::MIN, 0), (i64::MAX, 0)] {
            assert_eq!(
                verify_hmac("test", "500\nbody", &sig, "500", now, limit),
                Err(HmacError::TimestampSkew)
            );
        }
    }

    #[test]
    fn reject_bad_credentials_and_tampering() {
        use HmacError::*;
        let message = "500\nbody";
        let sig = compute_hmac("test", message);
        for (secret, body, header, ts, error) in [
            (" ", message, sig.as_str(), "500", EmptySecret),
            ("", message, &sig, "500", EmptySecret),
            ("test", message, &sig, "5e2", InvalidTimestamp),
            ("test", message, &sig, "", InvalidTimestamp),
            ("test", message, &sig[7..], "500", MissingPrefix),
            ("test", message, "sha256=00", "500", SignatureMismatch),
            ("test", "501\nbody", &sig, "501", SignatureMismatch),
            ("test", "500\nBody", &sig, "500", SignatureMismatch),
            ("other", message, &sig, "500", SignatureMismatch),
        ] {
            assert_eq!(verify_hmac(secret, body, header, ts, 500, 0), Err(error));
        }
    }
}
