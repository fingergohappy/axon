//! Resolve CLI targets once. Use canonical, validated addresses on the wire.
use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

pub use crate::topology::PaneBackend;

const MAX_NODE_LEN: usize = 24;
/// Byte limit for a single ID. Socket users must also bound the full path.
pub const MAX_ID_LEN: usize = 64;

/// Only automatic naming may substitute "node" for an empty result.
pub fn sanitize_node_name(raw: &str) -> String {
    normalized_node_name(raw).unwrap_or_else(|| "node".into())
}

pub(crate) fn normalized_node_name(raw: &str) -> Option<String> {
    let mut name = String::with_capacity(MAX_NODE_LEN);
    for ch in raw.trim().chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            name.push(ch);
        } else if !name.is_empty() && !name.ends_with('-') {
            name.push('-');
        }
        if name.len() == MAX_NODE_LEN {
            break;
        }
    }
    if name.ends_with('-') {
        name.pop();
    }
    (!name.is_empty()).then_some(name)
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AddressError {
    #[error("expected 1 to {MAX_ID_LEN} ASCII identifier bytes without a leading dash")]
    InvalidId,
    #[error("invalid target node")]
    InvalidNode,
    #[error("local and native are reserved node names")]
    ReservedNodeName,
    #[error("expected an absolute node:id or node:local:id")]
    InvalidPaneKey,
    #[error("expected a channel owner/id")]
    InvalidChannelId,
    #[error("expected [node:][native:|local:]id")]
    InvalidTarget,
}

/// Wire node IDs must already be canonical. Never normalize signed routes.
pub fn validate_node_name(name: &str) -> Result<(), AddressError> {
    if name.eq_ignore_ascii_case("local") || name.eq_ignore_ascii_case("native") {
        return Err(AddressError::ReservedNodeName);
    }
    if name.is_empty()
        || name.len() > MAX_NODE_LEN
        || name.starts_with('-')
        || name.ends_with('-')
        || name.contains("--")
        || !name
            .bytes()
            .all(|b| is_id_byte(b) && !b.is_ascii_uppercase())
    {
        return Err(AddressError::InvalidNode);
    }
    Ok(())
}

pub(crate) fn deserialize_node_name<'de, D: Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let name = String::deserialize(de)?;
    validate_node_name(&name).map_err(serde::de::Error::custom)?;
    Ok(name)
}

/// Safe single path component and command argument for pane/window/session IDs.
/// Preserve case and exclude option prefixes, dots, escapes and separators.
pub fn validate_id(id: &str) -> Result<(), AddressError> {
    if id.is_empty() || id.len() > MAX_ID_LEN || id.starts_with('-') || !id.bytes().all(is_id_byte)
    {
        return Err(AddressError::InvalidId);
    }
    Ok(())
}

pub(crate) fn deserialize_id<'de, D: Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let id = String::deserialize(de)?;
    validate_id(&id).map_err(serde::de::Error::custom)?;
    Ok(id)
}

fn is_id_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

/// Canonical native targets omit the backend. A two-part "local:id" always
/// names an adapter surface. Use "local:native:id" for a local native pane.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PaneTarget {
    node: Option<String>,
    backend: PaneBackend,
    id: String,
}

impl PaneTarget {
    pub fn resolve(&self, local_node_id: &str) -> Result<PaneKey, AddressError> {
        PaneKey::new(
            self.node().unwrap_or(local_node_id),
            self.backend,
            self.id(),
        )
    }

    pub fn node(&self) -> Option<&str> {
        self.node.as_deref()
    }

    pub fn backend(&self) -> PaneBackend {
        self.backend
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

impl FromStr for PaneTarget {
    type Err = AddressError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        use PaneBackend::{Local, Native};
        let mut parts = raw.splitn(3, ':');
        let first = parts.next().unwrap_or_default();
        let (node, backend, id) = match (first, parts.next(), parts.next()) {
            (id, None, None) => (None, Native, id),
            (prefix, Some(id), None) if prefix.eq_ignore_ascii_case("native") => (None, Native, id),
            (prefix, Some(id), None) if prefix.eq_ignore_ascii_case("local") => (None, Local, id),
            (node, Some(id), None) => (Some(node), Native, id),
            (node, Some(prefix), Some(id)) if prefix.eq_ignore_ascii_case("native") => {
                (Some(node), Native, id)
            }
            (node, Some(prefix), Some(id)) if prefix.eq_ignore_ascii_case("local") => {
                (Some(node), Local, id)
            }
            _ => return Err(AddressError::InvalidTarget),
        };
        validate_id(id)?;
        let node = match node {
            None => None,
            Some(name) if name.eq_ignore_ascii_case("local") => None,
            Some(name) => {
                // CLI accepts case differences, never lossy hostname sanitization.
                if name.len() > MAX_NODE_LEN {
                    return Err(AddressError::InvalidNode);
                }
                let node = name.to_ascii_lowercase();
                validate_node_name(&node)?;
                Some(node)
            }
        };
        Ok(Self {
            node,
            backend,
            id: id.into(),
        })
    }
}

impl fmt::Display for PaneTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(node) = &self.node {
            write!(f, "{node}:")?;
        }
        if self.backend == PaneBackend::Local {
            f.write_str("local:")?;
        }
        f.write_str(&self.id)
    }
}

/// Absolute, backend-qualified identity across gateways and persisted records.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PaneKey {
    node_id: String,
    backend: PaneBackend,
    pane_id: String,
}

impl PaneKey {
    pub fn new(
        node_id: impl Into<String>,
        backend: PaneBackend,
        pane_id: impl Into<String>,
    ) -> Result<Self, AddressError> {
        let node_id = node_id.into();
        let pane_id = pane_id.into();
        validate_node_name(&node_id)?;
        validate_id(&pane_id)?;
        Ok(Self {
            node_id,
            backend,
            pane_id,
        })
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }
    pub fn backend(&self) -> PaneBackend {
        self.backend
    }
    pub fn pane_id(&self) -> &str {
        &self.pane_id
    }

    /// Headless workers share this address space but own no PTY.
    pub fn is_worker(&self) -> bool {
        self.backend == PaneBackend::Native && is_worker_id(&self.pane_id)
    }

    pub fn fresh_worker(node_id: &str) -> Result<Self, AddressError> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        Self::new(node_id, PaneBackend::Native, format!("w-{}", &id[..16]))
    }
}

/// `w-` and 16 lowercase hex digits. Workspace panes are always allocated as
/// `p-`, so the full shape is checked only to leave imported IDs alone.
pub fn is_worker_id(id: &str) -> bool {
    id.strip_prefix("w-").is_some_and(|hex| {
        hex.len() == 16 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

impl FromStr for PaneKey {
    type Err = AddressError;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let (node, rest) = raw.split_once(':').ok_or(AddressError::InvalidPaneKey)?;
        match rest.strip_prefix("local:") {
            Some(id) => Self::new(node, PaneBackend::Local, id),
            None => Self::new(node, PaneBackend::Native, rest),
        }
    }
}

impl fmt::Display for PaneKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = match self.backend {
            PaneBackend::Native => "",
            PaneBackend::Local => "local:",
        };
        write!(f, "{}:{prefix}{}", self.node_id, self.pane_id)
    }
}

/// One launch of one pane. Allocate with fresh() for each spawn. Use new()
/// or FromStr only to restore an existing identity from storage or a handshake.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InstanceId(String);

impl InstanceId {
    pub fn fresh() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }

    pub fn new(id: impl Into<String>) -> Result<Self, AddressError> {
        let id = id.into();
        validate_id(&id)?;
        Ok(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for InstanceId {
    type Err = AddressError;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::new(raw)
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Two validated route segments. Never treat the whole value as a single
/// path component or decode percent escapes a second time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChannelId {
    owner_node_id: String,
    id: String,
}

impl ChannelId {
    pub fn new(
        owner_node_id: impl Into<String>,
        id: impl Into<String>,
    ) -> Result<Self, AddressError> {
        let owner_node_id = owner_node_id.into();
        let id = id.into();
        validate_node_name(&owner_node_id)?;
        validate_id(&id)?;
        Ok(Self { owner_node_id, id })
    }

    pub fn owner_node_id(&self) -> &str {
        &self.owner_node_id
    }
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl FromStr for ChannelId {
    type Err = AddressError;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let (owner, id) = raw.split_once('/').ok_or(AddressError::InvalidChannelId)?;
        Self::new(owner, id)
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.owner_node_id, self.id)
    }
}

// Keep the serde representation identical to the checked text grammar.
macro_rules! string_serde {
    ($ty:ty) => {
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
                String::deserialize(de)?
                    .parse()
                    .map_err(serde::de::Error::custom)
            }
        }
    };
}
string_serde!(PaneTarget);
string_serde!(PaneKey);
string_serde!(InstanceId);
string_serde!(ChannelId);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_byte_limit_reaches_all_address_types() {
        let max = "x".repeat(64);
        let too_long = format!("{max}x");
        assert_eq!(MAX_ID_LEN, 64);
        for (id, valid) in [(&max, true), (&too_long, false)] {
            assert_eq!(validate_id(id).is_ok(), valid);
            assert_eq!(InstanceId::new(id).is_ok(), valid);
            assert_eq!(ChannelId::new("edge", id).is_ok(), valid);
            let key = format!("edge:local:{id}");
            assert_eq!(key.parse::<PaneTarget>().is_ok(), valid);
            assert_eq!(key.parse::<PaneKey>().is_ok(), valid);
        }
    }

    #[test]
    fn cli_folds_case_but_rejects_lossy_node_aliases() {
        for (raw, canonical) in [
            ("EDGE:NATIVE:P1", "edge:P1"),
            ("Ed-Ge:LoCaL:P1", "ed-ge:local:P1"),
            ("LOCAL:LOCAL:P1", "local:P1"),
        ] {
            assert_eq!(raw.parse::<PaneTarget>().unwrap().to_string(), canonical);
        }
        for name in ["-edge", "edge-", "edge--1", "-edge-", "edge.1"] {
            for suffix in ["p1", "native:p1", "LOCAL:p1"] {
                let input = format!("{name}:{suffix}");
                assert_eq!(
                    input.parse::<PaneTarget>(),
                    Err(AddressError::InvalidNode),
                    "{input}"
                );
            }
        }
    }

    #[test]
    fn hostname_normalization() {
        assert_eq!(sanitize_node_name("  --A__B...c---D- "), "a__b-c-d");
        assert_eq!(sanitize_node_name(" -?! "), "node");
        assert_eq!(sanitize_node_name(&"A".repeat(25)), "a".repeat(24));
        assert_eq!(
            sanitize_node_name(&format!("{}-b", "a".repeat(23))),
            "a".repeat(23)
        );
    }

    #[test]
    fn canonical_targets_round_trip() {
        use PaneBackend::{Local, Native};
        for (input, node, backend, canonical) in [
            ("A_1", None, Native, "A_1"),
            ("native:A_1", None, Native, "A_1"),
            ("Edge:A_1", Some("edge"), Native, "edge:A_1"),
            ("EDGE:native:A_1", Some("edge"), Native, "edge:A_1"),
            ("local:A_1", None, Local, "local:A_1"),
            ("edge:local:A_1", Some("edge"), Local, "edge:local:A_1"),
            ("LOCAL:native:A_1", None, Native, "A_1"),
            ("local:local:A_1", None, Local, "local:A_1"),
        ] {
            let target: PaneTarget = input.parse().unwrap();
            assert_eq!(
                (target.node(), target.backend(), target.id()),
                (node, backend, "A_1")
            );
            assert_eq!(target.to_string(), canonical);
            assert_eq!(canonical.parse::<PaneTarget>().unwrap(), target);
        }
    }

    #[test]
    fn cli_expansion_and_absolute_wire_keys() {
        for (raw, canonical) in [
            ("p", "home:p"),
            ("native:p", "home:p"),
            ("local:p", "home:local:p"),
            ("LOCAL:p", "home:local:p"),
            ("local:native:p", "home:p"),
            ("local:local:p", "home:local:p"),
            ("Edge:p", "edge:p"),
            ("edge:native:p", "edge:p"),
            ("edge:local:p", "edge:local:p"),
        ] {
            let target: PaneTarget = raw.parse().unwrap();
            let key = target.resolve("home").unwrap();
            assert_eq!(key.to_string(), canonical);
            assert_eq!(serde_json::to_value(&key).unwrap(), canonical);
            assert_eq!(
                serde_json::from_value::<PaneKey>(canonical.into()).unwrap(),
                key
            );
            assert_eq!(key.pane_id(), "p");
            assert_eq!(key.backend(), target.backend());
            assert_eq!(key.node_id(), target.node().unwrap_or("home"));
        }
        for raw in [
            "p",
            "native:p",
            "local:p",
            "local:native:p",
            "native:local:p",
            "edge:native:p",
            "edge:local:",
            "edge:local:p:x",
            "edge:%12",
            "Edge:p",
            "a--b:p",
            ":p",
        ] {
            assert!(
                serde_json::from_value::<PaneKey>(raw.into()).is_err(),
                "{raw}"
            );
        }
        for name in ["local", "native", "LOCAL", "Native"] {
            assert_eq!(
                PaneKey::new(name, PaneBackend::Native, "p"),
                Err(AddressError::ReservedNodeName)
            );
            assert_eq!(
                ChannelId::new(name, "c"),
                Err(AddressError::ReservedNodeName)
            );
        }
        assert!("native:native:p".parse::<PaneTarget>().is_err());
        assert!(
            "p".parse::<PaneTarget>()
                .unwrap()
                .resolve("native")
                .is_err()
        );
    }

    #[test]
    fn instance_identity_and_two_segment_channels() {
        let id = InstanceId::fresh();
        assert_ne!(id, InstanceId::fresh());
        assert_eq!(id.as_str().parse::<InstanceId>().unwrap(), id);
        assert_eq!(
            serde_json::from_value::<InstanceId>(serde_json::to_value(&id).unwrap()).unwrap(),
            id
        );
        let channel = ChannelId::new("origin", "task_2").unwrap();
        assert_eq!(channel.owner_node_id(), "origin");
        assert_eq!(channel.id(), "task_2");
        assert_eq!(serde_json::to_value(&channel).unwrap(), "origin/task_2");
        assert_eq!(channel.to_string().parse::<ChannelId>().unwrap(), channel);
        for raw in ["", " ", "..", "a/b", "p%2F", "%252f", "-x", "p:q"] {
            assert!(serde_json::from_value::<InstanceId>(raw.into()).is_err());
            assert!(ChannelId::new("origin", raw).is_err());
        }
        for raw in [
            "owner",
            "/c",
            "owner/",
            "owner/c/d",
            "native/c",
            "a%2Fb/c",
            "a/..",
        ] {
            assert!(
                serde_json::from_value::<ChannelId>(raw.into()).is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn reject_unsafe_routes_and_components() {
        assert!(validate_id("s-0123_A").is_ok());
        for bad in [
            "",
            ".",
            "..",
            "../p",
            "p/q",
            "p\\q",
            "%12",
            "edge@%12",
            "--help",
            "p\n",
            " p",
            "p q",
            "p;",
            "$p",
            "\x60p\x60",
            "p*",
            "p&",
            "p\0",
            "界",
        ] {
            assert!(validate_id(bad).is_err(), "{bad:?}");
            for input in [
                bad.to_owned(),
                format!("edge:native:{bad}"),
                format!("local:{bad}"),
            ] {
                assert!(input.parse::<PaneTarget>().is_err(), "{input:?}");
            }
        }
        for bad in [
            ":p",
            "edge:",
            "edge::p",
            "-local-:p",
            "node:other:p",
            "edge:local:p:x",
            "a/b:p",
            "x@a:p",
            " x:p",
            "-:p",
            "abcdefghijklmnopqrstuvwxyz:p",
        ] {
            assert!(bad.parse::<PaneTarget>().is_err(), "{bad:?}");
        }
    }
}
