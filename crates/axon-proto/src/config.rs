//! Parse TOML with FromStr to apply defaults, normalize node names and validate.
//! Paths retain "~" until the daemon resolves them for its runtime user.

use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    net::{IpAddr, SocketAddr},
    str::FromStr,
};

use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use thiserror::Error;
use url::{Url, form_urlencoded};

use crate::{
    address::{
        AddressError, PaneKey, normalized_node_name, sanitize_node_name, validate_id,
        validate_node_name,
    },
    language::Language,
    v1::ProviderId,
};

pub const DEFAULT_MAX_HEADLESS_WORKERS: usize = 4;

/// Forwards to APNs for the App Store build of Nekox. See `deploy/push-relay`.
pub const DEFAULT_PUSH_RELAY_URL: &str =
    "https://nekox-push-relay.finger-private-121b45be.workers.dev";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    /// Names the key, never a value: that may be a credential.
    #[error("line {line}: {problem}")]
    InvalidToml { line: usize, problem: String },
    #[error("a machine name (node_id, id) needs at least one letter or digit")]
    EmptyNodeId,
    #[error("invalid machine name (node_id, id): {0}")]
    InvalidNodeId(#[from] AddressError),
    #[error("listen must not be empty")]
    EmptyListen,
    #[error(
        "other machines get in at this address, so auth_token must not be empty. To make one: axon pair"
    )]
    EmptyAuthTokenForRemoteListen,
    #[error("auth_token must not have leading or trailing whitespace")]
    InvalidAuthToken,
    #[error("db_path must not be empty")]
    EmptyDbPath,
    #[error("tls_cert and tls_key must be configured together")]
    IncompleteTls,
    #[error("quic_listen requires TLS (tls_cert and tls_key)")]
    QuicRequiresTls,
    #[error("quic_listen must be a host:port address")]
    InvalidQuicListen,
    #[error("question_answer_mode must be tui, chat, native or escape")]
    InvalidAnswerMode,
    #[error("duplicate peer ID {0}")]
    DuplicatePeer(String),
    #[error("peer {0} requires an HTTP(S) URL without credentials, query or fragment")]
    InvalidPeerUrl(String),
    #[error("max_headless_workers must be positive")]
    ZeroHeadlessWorkers,
    #[error("invalid worker profile name {0:?}")]
    InvalidWorkerProfile(String),
    #[error("peer {0} requires a host:port quic_addr with a nonzero port")]
    InvalidPeerQuicAddr(String),
}

fn parse<T: DeserializeOwned>(text: &str) -> Result<T, ConfigError> {
    toml::from_str(text).map_err(|error| {
        let start = error.span().map_or(0, |span| span.start.min(text.len()));
        let line = text.as_bytes()[..start]
            .iter()
            .filter(|b| **b == b'\n')
            .count();
        let source = text.lines().nth(line).unwrap_or_default();
        let is_syntax = text.parse::<toml::Table>().is_err();
        ConfigError::InvalidToml {
            line: line + 1,
            problem: match is_syntax {
                // The parser describes these without a word of the file.
                true => format!("this is not valid TOML: {}", error.message()),
                false => wrong_value(source, error.message()),
            },
        }
    })
}

/// From a message of serde, which quotes the value.
fn wrong_value(source: &str, message: &str) -> String {
    let mut quoted = message.split('`').skip(1).step_by(2);
    if message.starts_with("missing field") {
        return format!("the key `{}` is missing", quoted.next().unwrap_or_default());
    }
    if message.starts_with("unknown field") {
        let name = quoted.next().unwrap_or_default();
        return match closest(name, quoted) {
            Some(key) => format!("unknown key `{name}`. Did you mean `{key}`?"),
            None => format!("unknown key `{name}`"),
        };
    }
    let key = source.split_once('=').map(|(key, _)| key.trim());
    let is_key = |key: &&str| {
        let is_plain = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
        !key.is_empty() && key.bytes().all(is_plain)
    };
    let what = match key.filter(is_key) {
        Some(key) => format!("`{key}`"),
        None => "this value".into(),
    };
    match message.rsplit_once(", expected ") {
        Some((_, "usize")) => format!("{what} must be a whole number"),
        Some((_, expected)) => format!("{what} must be {expected}"),
        None => format!("{what} is not valid"),
    }
}

/// The known key that somebody most likely meant.
fn closest<'a>(name: &str, known: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    let changes = |key: &str| {
        let mut row: Vec<usize> = (0..=key.len()).collect();
        for (i, a) in name.bytes().enumerate() {
            let mut diagonal = std::mem::replace(&mut row[0], i + 1);
            for (j, b) in key.bytes().enumerate() {
                let above = row[j + 1];
                let other = usize::from(!a.eq_ignore_ascii_case(&b));
                row[j + 1] = (diagonal + other).min(above + 1).min(row[j] + 1);
                diagonal = above;
            }
        }
        row[key.len()]
    };
    // `token` for `auth_token`.
    let is_part = |key: &str| name.len() > 3 && key.split('_').any(|part| part == name);
    known
        .map(|key| (if is_part(key) { 1 } else { changes(key) }, key))
        .filter(|(count, _)| *count <= 1 + name.len() / 4)
        .min_by_key(|(count, _)| *count)
        .map(|(_, key)| key)
}

impl ConfigError {
    /// Where in this text the error is, counted from 1.
    pub fn line(&self, text: &str) -> Option<usize> {
        let find = |matches: &dyn Fn(&str) -> bool| Some(text.lines().position(matches)? + 1);
        let of_key = |key: &str| {
            find(&|line| {
                let rest = line.trim_start().strip_prefix(key);
                rest.is_some_and(|rest| rest.trim_start().starts_with('='))
            })
        };
        let of_peer = |id: &str| {
            let of = |line: &str| {
                let value = line.trim_start().strip_prefix("id")?.trim_start();
                let value = value.strip_prefix('=')?.split('#').next()?.trim();
                normalized_node_name(value.trim_matches(['"', '\'']))
            };
            find(&|line| of(line).as_deref() == Some(id))
        };
        match self {
            Self::InvalidToml { line, .. } => Some(*line),
            Self::EmptyNodeId | Self::InvalidNodeId(_) => of_key("node_id"),
            Self::EmptyListen => of_key("listen"),
            Self::EmptyAuthTokenForRemoteListen => {
                let is_local = |at: usize| {
                    let line = text.lines().nth(at - 1).unwrap_or_default();
                    let local = ["127.", "localhost", "[::1]"];
                    local.iter().any(|address| line.contains(address))
                };
                let of_remote = |key| of_key(key).filter(|at| !is_local(*at));
                of_remote("listen").or_else(|| of_remote("quic_listen"))
            }
            Self::InvalidAuthToken => of_key("auth_token"),
            Self::EmptyDbPath => of_key("db_path"),
            Self::IncompleteTls => of_key("tls_cert").or_else(|| of_key("tls_key")),
            Self::QuicRequiresTls | Self::InvalidQuicListen => of_key("quic_listen"),
            Self::InvalidAnswerMode => of_key("question_answer_mode"),
            Self::ZeroHeadlessWorkers => of_key("max_headless_workers"),
            Self::InvalidWorkerProfile(name) => {
                find(&|line| line.trim_start().starts_with('[') && line.contains(name.as_str()))
            }
            Self::DuplicatePeer(id) | Self::InvalidPeerUrl(id) | Self::InvalidPeerQuicAddr(id) => {
                of_peer(id)
            }
        }
    }
}

fn deserialize_node_id<'de, D: Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let raw = String::deserialize(de)?;
    // Leave unusable IDs empty for validate(), without the hostname fallback.
    Ok(normalized_node_name(&raw).unwrap_or_default())
}

fn validate_node_id(id: &str) -> Result<(), ConfigError> {
    if id.is_empty() {
        return Err(ConfigError::EmptyNodeId);
    }
    validate_node_name(id)?;
    Ok(())
}

fn default_node_id(hostname: &str) -> String {
    let id = sanitize_node_name(hostname.split('.').next().unwrap_or_default());
    if validate_node_name(&id).is_ok() {
        id
    } else {
        "node".into()
    }
}

// Never infer loopback from DNS, string prefixes or a URL parser's repairs.
// The private unix_socket is independent of this TCP listener.
fn is_loopback_listen(listen: &str) -> bool {
    let listen = listen.trim();
    if let Ok(addr) = listen.parse::<SocketAddr>() {
        return addr.ip().is_loopback();
    }
    if let Ok(ip) = listen.parse::<IpAddr>() {
        return ip.is_loopback();
    }
    match listen.split_once(':') {
        Some((host, port)) => {
            host.eq_ignore_ascii_case("localhost")
                && port.bytes().all(|b| b.is_ascii_digit())
                && port.parse::<u16>().is_ok()
        }
        None => listen.eq_ignore_ascii_case("localhost"),
    }
}

// Validate MagicDNS names without resolving them at configuration load time.
// SocketAddr handles IP literals, including the required brackets around IPv6.
fn quic_port(address: &str) -> Option<u16> {
    if let Ok(addr) = address.parse::<SocketAddr>() {
        return Some(addr.port());
    }
    let (host, port) = address.split_once(':')?;
    let host = host.strip_suffix('.').unwrap_or(host);
    if host.len() > 253
        || host.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        || !host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        || !port.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    port.parse().ok()
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeConfig {
    #[serde(deserialize_with = "deserialize_node_id")]
    pub node_id: String,
    pub listen: String,
    /// Optional UDP listener. An empty address disables QUIC.
    #[serde(default)]
    pub quic_listen: String,
    pub unix_socket: String,
    pub db_path: String,
    pub auth_token: String,
    pub cluster_secret: String,
    pub hook_secret: String,
    pub tls_cert: String,
    pub tls_key: String,
    #[serde(default)]
    pub apns_key_path: String,
    #[serde(default)]
    pub apns_key_id: String,
    #[serde(default)]
    pub apns_team_id: String,
    #[serde(default)]
    pub apns_bundle_id: String,
    #[serde(default)]
    pub apns_sandbox: bool,
    #[serde(default)]
    pub apns_endpoint: String,
    /// Empty for the default, "off" for none. See [`NodeConfig::push_relay`].
    #[serde(default)]
    pub push_relay_url: String,
    #[serde(default)]
    pub push_relay_token: String,
    #[serde(default)]
    pub bark_url: String,
    #[serde(default)]
    pub gemini_api_key: String,
    #[serde(default)]
    pub gemini_live_model: String,
    #[serde(default)]
    pub openai_api_key: String,
    pub public_url: String,
    pub question_answer_mode: String,
    /// Optional local workspace root allowlist for channel documents and uploads.
    /// An empty list imposes no directory restriction.
    #[serde(default)]
    pub allowed_workspaces: Vec<String>,
    /// Typing goes before the commands that run in panes. On Linux for a daemon
    /// under systemd. On macOS `axon service restart` applies a change.
    pub cpu_priority: bool,
    /// Headless turns running at once on this node. Further ones wait.
    pub max_headless_workers: usize,
    /// Named launch settings for headless workers, resolved on this node only.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub worker_profiles: BTreeMap<String, WorkerProfile>,
    /// Read again for every request, so a change needs no restart.
    #[serde(default)]
    pub approvals: Approvals,
    /// Of the texts for the user, as in notifications. None: that of the system.
    /// Older versions do not start with a key that they do not know, so nothing
    /// but the user writes this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<Language>,
}

/// Which agents are asked before the user, when an agent that they gave a task
/// wants permission or has a question. They can refuse, answer a question, or
/// pass it on to the user. They cannot allow anything.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Approvals {
    /// The panes of these agents. None by default.
    pub ask: Vec<PaneKey>,
    /// Seconds until the user is told of it anyway.
    pub wait: u64,
}

impl Default for Approvals {
    fn default() -> Self {
        Self {
            ask: Vec::new(),
            wait: 45,
        }
    }
}

impl Approvals {
    /// From the text of the whole configuration, whatever else is in it.
    pub fn read(text: &str) -> Result<Self, toml::de::Error> {
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct Part {
            approvals: Approvals,
        }
        toml::from_str::<Part>(text).map(|part| part.approvals)
    }

    /// Claude itself refuses a dangerous rm after 120 seconds, and the user needs
    /// some of them.
    pub fn wait_secs(&self) -> u64 {
        self.wait.clamp(10, 90)
    }
}

/// One account for headless workers. The daemon checks `env` against the
/// provider's configuration directory variables before every launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerProfile {
    pub provider: ProviderId,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl fmt::Debug for NodeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeConfig")
            .field("node_id", &self.node_id)
            .field("listen", &self.listen)
            .field("tls_enabled", &self.tls_enabled())
            .finish_non_exhaustive()
    }
}

impl Default for NodeConfig {
    fn default() -> Self {
        let hostname = hostname::get().unwrap_or_default();
        Self {
            node_id: default_node_id(&hostname.to_string_lossy()),
            listen: "127.0.0.1:7420".into(),
            quic_listen: String::new(),
            unix_socket: "~/.local/state/axon/axon.sock".into(),
            db_path: "~/.local/state/axon/axon.db".into(),
            auth_token: String::new(),
            cluster_secret: String::new(),
            hook_secret: String::new(),
            tls_cert: String::new(),
            tls_key: String::new(),
            apns_key_path: String::new(),
            apns_key_id: String::new(),
            apns_team_id: String::new(),
            apns_bundle_id: String::new(),
            apns_sandbox: false,
            apns_endpoint: String::new(),
            push_relay_url: String::new(),
            push_relay_token: String::new(),
            bark_url: String::new(),
            gemini_api_key: String::new(),
            gemini_live_model: String::new(),
            openai_api_key: String::new(),
            public_url: String::new(),
            question_answer_mode: "native".into(),
            allowed_workspaces: Vec::new(),
            cpu_priority: true,
            max_headless_workers: DEFAULT_MAX_HEADLESS_WORKERS,
            worker_profiles: BTreeMap::new(),
            approvals: Approvals::default(),
            language: None,
        }
    }
}

impl FromStr for NodeConfig {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let config: Self = parse(s)?;
        config.validate()?;
        Ok(config)
    }
}

impl NodeConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_node_id(&self.node_id)?;
        if self.listen.trim().is_empty() {
            return Err(ConfigError::EmptyListen);
        }
        if !self.auth_token.is_empty() && self.auth_token.trim() != self.auth_token {
            return Err(ConfigError::InvalidAuthToken);
        }
        if self.auth_token.is_empty() && !is_loopback_listen(&self.listen) {
            return Err(ConfigError::EmptyAuthTokenForRemoteListen);
        }
        if self.db_path.trim().is_empty() {
            return Err(ConfigError::EmptyDbPath);
        }
        if self.tls_cert.trim().is_empty() != self.tls_key.trim().is_empty() {
            return Err(ConfigError::IncompleteTls);
        }
        if !self.quic_listen.is_empty() {
            if !self.tls_enabled() {
                return Err(ConfigError::QuicRequiresTls);
            }
            if quic_port(&self.quic_listen).is_none() {
                return Err(ConfigError::InvalidQuicListen);
            }
            if self.auth_token.is_empty() && !is_loopback_listen(&self.quic_listen) {
                return Err(ConfigError::EmptyAuthTokenForRemoteListen);
            }
        }
        if !matches!(
            self.question_answer_mode.as_str(),
            "native" | "escape" | "tui" | "chat"
        ) {
            return Err(ConfigError::InvalidAnswerMode);
        }
        if self.max_headless_workers == 0 {
            return Err(ConfigError::ZeroHeadlessWorkers);
        }
        if let Some(name) = self
            .worker_profiles
            .keys()
            .find(|name| validate_id(name).is_err())
        {
            return Err(ConfigError::InvalidWorkerProfile(name.clone()));
        }
        Ok(())
    }

    pub fn tls_enabled(&self) -> bool {
        !self.tls_cert.trim().is_empty() && !self.tls_key.trim().is_empty()
    }

    /// The address and bearer token of the relay for phone notifications. The
    /// default one, which gets no token, serves only nodes on which nothing
    /// about pushing is set up, not even in part.
    pub fn push_relay(&self) -> Option<(&str, &str)> {
        match self.push_relay_url.trim() {
            "" => [
                &self.apns_key_path,
                &self.apns_key_id,
                &self.apns_team_id,
                &self.apns_bundle_id,
                &self.bark_url,
                &self.push_relay_token,
            ]
            .iter()
            .all(|v| v.trim().is_empty())
            .then_some((DEFAULT_PUSH_RELAY_URL, "")),
            url if url.eq_ignore_ascii_case("off") => None,
            url => Some((url, self.push_relay_token.trim())),
        }
    }

    /// As in siligod, pairing is unavailable when client authentication is off.
    /// The URI contains the credential and must not be logged.
    pub fn pairing_uri(&self) -> String {
        let token = self.auth_token.trim();
        if token.is_empty() {
            return String::new();
        }
        let mut base = self.public_url.trim().trim_end_matches('/').to_owned();
        if base.is_empty() {
            let scheme = if self.tls_enabled() { "https" } else { "http" };
            base = format!("{scheme}://{}", self.listen.trim());
        }
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("url", &base)
            .append_pair("token", token)
            .append_pair("name", &self.node_id)
            .finish();
        format!("nekox://pair?{query}")
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerEntry {
    #[serde(deserialize_with = "deserialize_node_id")]
    pub id: String,
    pub url: String,
    /// Optional QUIC endpoint, independent of the HTTP(S) URL.
    #[serde(default)]
    pub quic_addr: String,
}

impl fmt::Debug for PeerEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Even invalid, unvalidated endpoints can contain credentials.
        f.debug_struct("PeerEntry")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl PeerEntry {
    pub fn validate(&self) -> Result<(), ConfigError> {
        validate_node_id(&self.id)?;
        // Reject malformed authorities that a browser URL parser would repair.
        let valid = self.url.split_once("://").is_some_and(|(scheme, rest)| {
            (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
                && !rest.starts_with('/')
                && !self.url.contains('\\')
                && !self.url.contains(char::is_control)
                && !self.url.contains(char::is_whitespace)
                && Url::parse(&self.url).is_ok_and(|url| {
                    url.has_host()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                })
        });
        if !valid {
            return Err(ConfigError::InvalidPeerUrl(self.id.clone()));
        }
        if !self.quic_addr.is_empty() && matches!(quic_port(&self.quic_addr), None | Some(0)) {
            return Err(ConfigError::InvalidPeerQuicAddr(self.id.clone()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PeersConfig {
    pub peers: Vec<PeerEntry>,
}

impl FromStr for PeersConfig {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let config: Self = parse(s)?;
        config.validate()?;
        Ok(config)
    }
}

impl PeersConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut ids = HashSet::new();
        for peer in &self.peers {
            peer.validate()?;
            if !ids.insert(&peer.id) {
                return Err(ConfigError::DuplicatePeer(peer.id.clone()));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quic_is_opt_in_for_nodes_and_peers() {
        let node: NodeConfig = "listen='127.0.0.1:7420'".parse().unwrap();
        assert!(node.quic_listen.is_empty());
        let legacy = "[[peers]]\nid='edge'\nurl='https://edge.example'";
        let peers: PeersConfig = legacy.parse().unwrap();
        assert!(peers.peers[0].quic_addr.is_empty());
        for addr in [
            "edge-1.tailnet.ts.net:7421",
            "edge:7421",
            "[::1]:7421",
            "100.64.0.1:7421",
        ] {
            let peers: PeersConfig = format!("{legacy}\nquic_addr='{addr}'").parse().unwrap();
            assert_eq!(peers.peers[0].quic_addr, addr);
            assert_eq!(
                toml::to_string(&peers)
                    .unwrap()
                    .parse::<PeersConfig>()
                    .unwrap(),
                peers
            );
        }
        assert!(
            format!("{legacy}\nquic_addr='edge:0'")
                .parse::<PeersConfig>()
                .is_err()
        );
    }

    #[test]
    fn quic_requires_tls_and_checks_its_own_listener_for_auth() {
        let tls = "node_id='edge'\ntls_cert='cert.pem'\ntls_key='key.pem'";
        for addr in ["127.0.0.1:0", "[::1]:7421", "LOCALHOST:7421"] {
            let listen = format!("quic_listen='{addr}'");
            assert_eq!(
                listen.parse::<NodeConfig>(),
                Err(ConfigError::QuicRequiresTls)
            );
            let node: NodeConfig = format!("{listen}\n{tls}").parse().unwrap();
            assert_eq!(node.quic_listen, addr);
        }
        for addr in [
            "100.64.0.1:7421",
            "[::]:7421",
            "localhost.example:7421",
            "[::ffff:127.0.0.1]:7421",
        ] {
            let base = format!("{tls}\nquic_listen='{addr}'");
            assert_eq!(
                base.parse::<NodeConfig>(),
                Err(ConfigError::EmptyAuthTokenForRemoteListen),
                "{addr}"
            );
            let node: NodeConfig = format!("{base}\nauth_token='secret'").parse().unwrap();
            assert!(!format!("{node:?}").contains("secret"));
        }
    }

    #[test]
    fn invalid_quic_endpoints_are_rejected_without_logging_credentials() {
        for addr in [
            " ",
            ":7421",
            "peer",
            "peer:+1",
            "peer:65536",
            "peer..example:7421",
            "999.0.0.1:7421",
            "::1:7421",
            "user:secret@host:7421",
            "https://host:7421",
            "host:7421/path",
        ] {
            let node = NodeConfig {
                tls_cert: "cert.pem".into(),
                tls_key: "key.pem".into(),
                auth_token: "secret".into(),
                quic_listen: addr.into(),
                ..Default::default()
            };
            assert_eq!(
                node.validate(),
                Err(ConfigError::InvalidQuicListen),
                "{addr}"
            );
            let peer = PeerEntry {
                id: "edge".into(),
                url: "https://peer.example".into(),
                quic_addr: addr.into(),
            };
            assert_eq!(
                peer.validate(),
                Err(ConfigError::InvalidPeerQuicAddr("edge".into())),
                "{addr}"
            );
            assert!(!format!("{peer:?}").contains("secret"));
        }
    }

    #[test]
    fn defaults_allow_loopback_without_pairing() {
        let cfg: NodeConfig = "".parse().unwrap();
        assert!(!cfg.node_id.is_empty());
        assert_eq!(cfg.node_id, sanitize_node_name(&cfg.node_id));
        assert_eq!(cfg.listen, "127.0.0.1:7420");
        assert_eq!(cfg.db_path, "~/.local/state/axon/axon.db");
        assert_eq!(cfg.unix_socket, "~/.local/state/axon/axon.sock");
        assert_eq!(cfg.question_answer_mode, "native");
        assert!(cfg.allowed_workspaces.is_empty());
        assert!(!cfg.tls_enabled());
        assert!(cfg.pairing_uri().is_empty());
        assert_eq!("".parse::<PeersConfig>().unwrap().peers, []);
    }

    #[test]
    fn answer_modes_accept_current_and_legacy_names() {
        for mode in ["native", "tui", "escape", "chat"] {
            let cfg: NodeConfig = format!("question_answer_mode = '{mode}'").parse().unwrap();
            assert_eq!(cfg.question_answer_mode, mode);
        }
    }

    #[test]
    fn workspace_roots_round_trip_without_path_expansion() {
        let cfg: NodeConfig = "allowed_workspaces = ['~/code', '/srv/team space']"
            .parse()
            .unwrap();
        assert_eq!(cfg.allowed_workspaces, ["~/code", "/srv/team space"]);
        assert_eq!(
            toml::to_string(&cfg)
                .unwrap()
                .parse::<NodeConfig>()
                .unwrap(),
            cfg
        );
    }

    #[test]
    fn worker_profiles_are_optional_and_round_trip() {
        let cfg: NodeConfig = "".parse().unwrap();
        assert_eq!(cfg.max_headless_workers, 4);
        assert!(cfg.worker_profiles.is_empty());
        let cfg: NodeConfig = r#"
            max_headless_workers = 2
            [worker_profiles.cl]
            provider = "claude"
            [worker_profiles.clt]
            provider = "claude"
            env = { CLAUDE_CONFIG_DIR = "~/.claude-team" }
        "#
        .parse()
        .unwrap();
        assert_eq!(cfg.max_headless_workers, 2);
        assert!(cfg.worker_profiles["cl"].env.is_empty());
        assert_eq!(cfg.worker_profiles["clt"].provider, ProviderId::Claude);
        assert_eq!(
            cfg.worker_profiles["clt"].env["CLAUDE_CONFIG_DIR"],
            "~/.claude-team"
        );
        assert_eq!(
            toml::to_string(&cfg)
                .unwrap()
                .parse::<NodeConfig>()
                .unwrap(),
            cfg
        );
        assert_eq!(
            "max_headless_workers = 0".parse::<NodeConfig>(),
            Err(ConfigError::ZeroHeadlessWorkers)
        );
        for bad in [
            "[worker_profiles.'a b']\nprovider='claude'",
            "[worker_profiles.a]",
            "[worker_profiles.a]\nprovider='nope'",
            "[worker_profiles.a]\nprovider='claude'\ntoken='x'",
        ] {
            assert!(bad.parse::<NodeConfig>().is_err(), "{bad}");
        }
    }

    #[test]
    fn tls_and_pairing_encode_query_values() {
        let mut cfg: NodeConfig = r#"
            node_id = "Edge #1"
            auth_token = "demo+& ="
            cluster_secret = "sample-cluster"
            hook_secret = "sample-hook"
            tls_cert = "cert.pem"
            tls_key = "key.pem"
            apns_key_path = "private.p8"
            apns_endpoint = "https://push.example/private"
            push_relay_token = "private-relay-token"
            bark_url = "https://example.org/private-key"
            question_answer_mode = "escape"
        "#
        .parse()
        .unwrap();
        assert!(cfg.tls_enabled());
        assert_eq!(cfg.node_id, "edge-1");
        assert_eq!(
            cfg.pairing_uri(),
            "nekox://pair?url=https%3A%2F%2F127.0.0.1%3A7420&token=demo%2B%26+%3D&name=edge-1"
        );
        cfg.public_url = "https://proxy.example/path/".into();
        assert_eq!(
            cfg.pairing_uri(),
            "nekox://pair?url=https%3A%2F%2Fproxy.example%2Fpath&token=demo%2B%26+%3D&name=edge-1"
        );
        for secret in [
            &cfg.auth_token,
            &cfg.cluster_secret,
            &cfg.hook_secret,
            &cfg.apns_key_path,
            &cfg.apns_endpoint,
            &cfg.push_relay_token,
            &cfg.bark_url,
        ] {
            assert!(!format!("{cfg:?}").contains(secret));
        }
    }

    #[test]
    fn the_default_push_relay_serves_only_nodes_without_another_way_to_push() {
        let relay = |toml: &str| {
            let cfg: NodeConfig = toml.parse().unwrap();
            cfg.push_relay()
                .map(|(url, token)| (url.to_owned(), token.to_owned()))
        };
        let default = Some((DEFAULT_PUSH_RELAY_URL.to_owned(), String::new()));
        for unset in [
            "",
            "push_relay_url = ''",
            "push_relay_url = ' '\nbark_url = ' '",
            "apns_sandbox = true",
        ] {
            assert_eq!(relay(unset), default, "{unset}");
        }
        for other in [
            "push_relay_url = 'off'",
            "push_relay_url = ' OFF '\npush_relay_token = 'secret'",
            "apns_key_path = 'key.p8'\napns_key_id = 'K'\napns_team_id = 'T'\napns_bundle_id = 'B'",
            // Incomplete. The daemon reports it instead of using the relay.
            "apns_key_id = 'K'",
            "bark_url = 'https://bark.example/key'",
            // Of a relay whose address is missing.
            "push_relay_token = 'secret'",
        ] {
            assert_eq!(relay(other), None, "{other}");
        }
        let own = "push_relay_url = ' https://push.example/x '\npush_relay_token = ' secret '";
        for more in [
            "",
            "\napns_key_id = 'K'",
            "\nbark_url = 'https://bark.example/key'",
        ] {
            assert_eq!(
                relay(&format!("{own}{more}")),
                Some(("https://push.example/x".into(), "secret".into()))
            );
        }
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        use ConfigError::*;
        for (toml, error) in [
            ("listen = '  '", EmptyListen),
            ("db_path = ''", EmptyDbPath),
            ("node_id = '---'", EmptyNodeId),
            ("tls_cert = 'cert.pem'", IncompleteTls),
            ("tls_key = 'key.pem'\ntls_cert = ' '", IncompleteTls),
            ("question_answer_mode = 'auto'", InvalidAnswerMode),
        ] {
            assert_eq!(toml.parse::<NodeConfig>(), Err(error));
        }
        assert!("discover_tmux = true".parse::<NodeConfig>().is_err());
    }

    #[test]
    fn default_hostname_falls_back_for_unusable_or_reserved_names() {
        for hostname in ["", "---", "LOCAL.example", "--Native!.example"] {
            assert_eq!(default_node_id(hostname), "node");
        }
        assert_eq!(default_node_id("Edge-1.example"), "edge-1");
    }

    #[test]
    fn direct_construction_requires_canonical_node_ids() {
        for id in [
            "Edge #1",
            "EDGE",
            "edge--one",
            " local ",
            "--Native!",
            "-./",
            "  ",
        ] {
            let node = NodeConfig {
                node_id: id.into(),
                ..Default::default()
            };
            let peer = PeerEntry {
                id: id.into(),
                url: "https://peer.example".into(),
                quic_addr: String::new(),
            };
            let invalid = || ConfigError::InvalidNodeId(AddressError::InvalidNode);
            assert_eq!(node.validate(), Err(invalid()), "{id}");
            assert_eq!(peer.validate(), Err(invalid()), "{id}");
            assert_eq!(
                PeersConfig { peers: vec![peer] }.validate(),
                Err(invalid()),
                "{id}"
            );
        }
    }

    #[test]
    fn reserved_names_are_rejected_after_normalization() {
        let reserved = || ConfigError::InvalidNodeId(AddressError::ReservedNodeName);
        for id in ["local", "native"] {
            let node = NodeConfig {
                node_id: id.into(),
                ..Default::default()
            };
            assert_eq!(node.validate(), Err(reserved()));
            let peer = PeerEntry {
                id: id.into(),
                url: "https://peer.example".into(),
                quic_addr: String::new(),
            };
            assert_eq!(peer.validate(), Err(reserved()));
        }
        for id in ["local", "native", " LOCAL ", "--Native!"] {
            assert_eq!(
                format!("node_id = '{id}'").parse::<NodeConfig>(),
                Err(reserved())
            );
            assert_eq!(
                format!("[[peers]]\nid='{id}'\nurl='https://peer.example'").parse::<PeersConfig>(),
                Err(reserved())
            );
        }
    }

    #[test]
    fn token_padding_is_invalid_and_pairing_trims_unvalidated_tokens() {
        for listen in ["127.0.0.1:7420", "0.0.0.0:7420"] {
            for token in ["   ", " secret", "secret ", " secret "] {
                assert_eq!(
                    format!("listen = '{listen}'\nauth_token = '{token}'").parse::<NodeConfig>(),
                    Err(ConfigError::InvalidAuthToken)
                );
            }
        }
        let mut cfg = NodeConfig {
            auth_token: " \t ".into(),
            ..Default::default()
        };
        assert!(cfg.pairing_uri().is_empty());
        cfg.auth_token = " secret\t".into();
        assert!(cfg.pairing_uri().contains("&token=secret&"));
    }

    #[test]
    fn only_loopback_listeners_allow_empty_tokens() {
        for listen in [
            "127.0.0.1:7420",
            "127.255.255.255:0",
            "127.1.2.3",
            "[::1]:7420",
            "::1",
            "localhost",
            "LOCALHOST:7420",
        ] {
            let config = NodeConfig {
                node_id: "edge".into(),
                listen: listen.into(),
                ..Default::default()
            };
            assert_eq!(config.validate(), Ok(()), "{listen}");
        }
        for listen in [
            ":7420",
            "0.0.0.0:7420",
            "[::]:7420",
            "192.0.2.1:7420",
            "[::ffff:127.0.0.1]:7420",
            "edge:7420",
            "localhost.example:7420",
            "localhost:7420@edge:7420",
            "localhost:65536",
            "127.0.0.1.example:7420",
            "127.1:7420",
            "http://localhost:7420",
        ] {
            let base = format!("node_id = 'edge'\nlisten = '{listen}'");
            assert_eq!(
                format!("{base}\nauth_token = ''").parse::<NodeConfig>(),
                Err(ConfigError::EmptyAuthTokenForRemoteListen),
                "{listen}"
            );
        }
        assert!(
            "node_id='edge'\nlisten='[::]:7420'\nauth_token='test'"
                .parse::<NodeConfig>()
                .is_ok()
        );
    }

    #[test]
    fn peers_normalize_before_collision_checks() {
        let single = "[[peers]]\nid='Edge..One'\nurl='http://peer.example:7420'\n";
        let config: PeersConfig = single.parse().unwrap();
        assert_eq!(config.peers[0].id, "edge-one");
        let alias = "[[peers]]\nid='EDGE---ONE'\nurl='https://[::1]'\n";
        assert_eq!(
            format!("{single}{alias}").parse::<PeersConfig>(),
            Err(ConfigError::DuplicatePeer("edge-one".into()))
        );
        assert!(format!("{single}{single}").parse::<PeersConfig>().is_err());
        for id in ["", "   ", "-./"] {
            assert_eq!(
                format!("[[peers]]\nid='{id}'\nurl='https://peer.example'").parse::<PeersConfig>(),
                Err(ConfigError::EmptyNodeId)
            );
        }
    }

    #[test]
    fn peer_requires_http_authority() {
        for url in [
            "",
            "peer",
            "ftp://peer",
            "http:",
            "https://",
            "http:///path",
            "http://a b",
            "https://:80",
            "http://peer:65536",
            "http://peer\\path",
            "https://user@peer",
            "https://:password@peer",
            "https://user:password@peer",
            "https://peer/base?token=test",
            "https://peer/base#section",
            "https://peer?",
            "https://peer#",
        ] {
            let peer = PeerEntry {
                id: "edge".into(),
                url: url.into(),
                quic_addr: String::new(),
            };
            assert_eq!(
                peer.validate(),
                Err(ConfigError::InvalidPeerUrl("edge".into())),
                "{url}"
            );
        }
    }

    #[test]
    fn voice_config_fields_default_and_are_redacted_from_debug() {
        let legacy: NodeConfig = "node_id = 'hub'\n".parse().unwrap();
        assert!(legacy.gemini_api_key.is_empty());
        assert!(legacy.gemini_live_model.is_empty());
        assert!(legacy.openai_api_key.is_empty());

        let configured: NodeConfig = r#"
node_id = "hub"
gemini_api_key = "gem-secret-test-value"
gemini_live_model = "gemini-2.5-flash-native-audio-preview"
openai_api_key = "oai-secret-test-value"
"#
        .parse()
        .unwrap();
        assert_eq!(configured.gemini_api_key, "gem-secret-test-value");
        assert_eq!(
            configured.gemini_live_model,
            "gemini-2.5-flash-native-audio-preview"
        );
        assert_eq!(configured.openai_api_key, "oai-secret-test-value");
        let debug = format!("{configured:?}");
        assert!(!debug.contains("gem-secret-test-value"));
        assert!(!debug.contains("oai-secret-test-value"));
    }

    #[test]
    fn a_language_is_only_there_if_somebody_has_set_it() {
        let read = |text: &str| text.parse::<NodeConfig>().unwrap();
        let old = read("node_id = 'a'");
        assert_eq!(old.language, None);
        // An older version would not start with the key.
        assert!(!toml::to_string(&old).unwrap().contains("language"));
        assert_eq!(read("language = 'en'").language, Some(Language::En));
        assert_eq!(read("language = 'zh'").language, Some(Language::Zh));
    }

    #[test]
    fn a_wrong_file_is_explained_without_its_values() {
        let explain = |text: &str| {
            let error = text.parse::<NodeConfig>().unwrap_err();
            assert!(!format!("{error} {error:?}").contains("hunter2"), "{error}");
            (error.line(text), error.to_string())
        };
        for (text, line, expected) in [
            (
                "node_id = 'a'\nliste = '127.0.0.1:1'",
                2,
                "line 2: unknown key `liste`. Did you mean `listen`?",
            ),
            (
                "token = 'hunter2'",
                1,
                "line 1: unknown key `token`. Did you mean `auth_token`?",
            ),
            ("\n\nport = 7420", 3, "line 3: unknown key `port`"),
            (
                "cpu_priority = 'hunter2'",
                1,
                "line 1: `cpu_priority` must be a boolean",
            ),
            (
                "language = 'fr'",
                1,
                "line 1: `language` must be `en` or `zh`",
            ),
            (
                "# x\nauth_token = 7420",
                2,
                "line 2: `auth_token` must be a string",
            ),
            (
                "max_headless_workers = -1",
                1,
                "line 1: `max_headless_workers` must be a whole number",
            ),
            (
                "allowed_workspaces = [\n 'hunter2',\n 3]",
                3,
                "line 3: this value must be a string",
            ),
            (
                "[worker_profiles.x]\nprovider = 'claude'\nenvs = {}",
                3,
                "line 3: unknown key `envs`. Did you mean `env`?",
            ),
        ] {
            assert_eq!(explain(text), (Some(line), expected.to_owned()));
        }
        for text in [
            "a = 1\nauth_token = \"hunter2",
            "a = 1\nauth_token hunter2",
            "a = 1\nauth_token = hunter2",
            "a = 1\nauth_token = 'x' hunter2",
        ] {
            let (line, error) = explain(text);
            assert_eq!(line, Some(2), "{error}");
            assert!(error.contains("not valid TOML"), "{error}");
        }
        // These are wrong only as a whole.
        let (line, error) = explain("node_id = 'a'\n  listen='192.0.2.1:1'");
        assert!(line == Some(2) && error.contains("axon pair"), "{error}");
        let (line, _) = explain("\nquestion_answer_mode = 'hunter2'");
        assert_eq!(line, Some(2));
        let peers =
            "[[peers]]\nid = 'a'\nurl = 'http://a'\n[[peers]]\nid = 'B' # x\nurl = 'hunter2'";
        let error = peers.parse::<PeersConfig>().unwrap_err();
        assert_eq!(error, ConfigError::InvalidPeerUrl("b".into()));
        assert_eq!(error.line(peers), Some(5));
        let error = "[[peers]]\nid = 'a'".parse::<PeersConfig>().unwrap_err();
        assert!(error.to_string().contains("`url` is missing"), "{error}");
    }

    #[test]
    fn approvals_are_off_unless_somebody_is_named() {
        assert_eq!(
            Approvals::read("node_id = \"a\"").unwrap(),
            Approvals::default()
        );
        assert!(Approvals::default().ask.is_empty());
        assert_eq!(Approvals::default().wait_secs(), 45);
        let set = Approvals::read("x = 1\n[approvals]\nask = [\"a:p-0123456789abcdef\"]\nwait = 1")
            .unwrap();
        assert_eq!((set.ask.len(), set.wait_secs()), (1, 10));
        let long = Approvals::read("[approvals]\nwait = 1000").unwrap();
        assert_eq!(long.wait_secs(), 90);
        assert!(Approvals::read("[approvals]\nask = [\"nonsense\"]").is_err());
        assert!(Approvals::read("[approvals]\nallow = true").is_err());
    }
}
