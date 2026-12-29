//! Parse TOML with FromStr to apply defaults, normalize node names and validate.
//! Paths retain "~" until the daemon resolves them for its runtime user.

use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    net::{IpAddr, SocketAddr},
    str::FromStr,
};

use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;
use url::{Url, form_urlencoded};

use crate::{
    address::{
        AddressError, normalized_node_name, sanitize_node_name, validate_id, validate_node_name,
    },
    v1::ProviderId,
};

pub const DEFAULT_MAX_HEADLESS_WORKERS: usize = 4;

/// Forwards to APNs for the App Store build of SiliGo. See `deploy/push-relay`.
pub const DEFAULT_PUSH_RELAY_URL: &str =
    "https://siligo-push-relay.finger-private-121b45be.workers.dev";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    // Avoid propagating source lines that may contain credentials.
    #[error("invalid configuration TOML at byte {0}")]
    InvalidToml(usize),
    #[error("node identifier has no usable characters")]
    EmptyNodeId,
    #[error("invalid node identifier: {0}")]
    InvalidNodeId(#[from] AddressError),
    #[error("listen must not be empty")]
    EmptyListen,
    #[error("non-loopback listen requires a non-empty auth_token")]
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

impl From<toml::de::Error> for ConfigError {
    fn from(error: toml::de::Error) -> Self {
        Self::InvalidToml(error.span().map_or(0, |span| span.start))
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
        }
    }
}

impl FromStr for NodeConfig {
    type Err = ConfigError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let config: Self = toml::from_str(s)?;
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
        format!("siligo://pair?{query}")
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
        let config: Self = toml::from_str(s)?;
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
    fn answer_modes_accept_siligo_and_legacy_names() {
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
            "siligo://pair?url=https%3A%2F%2F127.0.0.1%3A7420&token=demo%2B%26+%3D&name=edge-1"
        );
        cfg.public_url = "https://proxy.example/path/".into();
        assert_eq!(
            cfg.pairing_uri(),
            "siligo://pair?url=https%3A%2F%2Fproxy.example%2Fpath&token=demo%2B%26+%3D&name=edge-1"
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
}
