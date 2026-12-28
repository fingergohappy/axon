//! The public listener is either TLS-only or plain for its entire lifetime.
//! A renewal changes the signing key for new handshakes, never open streams.
use crate::expand;
use anyhow::{Context, Result, ensure};
use axon_proto::config::NodeConfig;
use axum::serve::Listener;
use std::{
    env, fs, io,
    net::SocketAddr,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::{Instant, timeout},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        crypto::{CryptoProvider, ring},
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::{ClientHello, NoServerSessionStorage, ParsedCertificate, ResolvesServerCert},
        sign::CertifiedKey,
    },
    server::TlsStream,
};
use tokio_tungstenite::Connector;

#[expect(
    deprecated,
    reason = "M8 shares the ring provider with reqwest for musl builds"
)]
pub(super) fn provider() -> CryptoProvider {
    ring::default_provider()
}

#[derive(Debug, PartialEq)]
struct Stamp {
    modified: SystemTime,
    size: u64,
    device: u64,
    inode: u64,
}

fn stamp(path: &Path) -> Result<Stamp> {
    let meta = fs::metadata(path)?;
    ensure!(meta.is_file(), "expected regular TLS file");
    Ok(Stamp {
        modified: meta.modified()?,
        size: meta.len(),
        device: meta.dev(),
        inode: meta.ino(),
    })
}

fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)?.collect::<Result<Vec<_>, _>>()?;
    ensure!(!certs.is_empty(), "expected a PEM certificate");
    Ok(certs)
}

#[derive(Debug)]
struct Identity {
    cert: PathBuf,
    key: PathBuf,
}

impl Identity {
    fn stamps(&self) -> Result<[Stamp; 2]> {
        Ok([stamp(&self.cert)?, stamp(&self.key)?])
    }

    fn read(&self, stamps: &[Stamp; 2]) -> Result<Arc<CertifiedKey>> {
        let chain = certificates(&self.cert)?;
        for intermediate in chain.iter().skip(1) {
            ParsedCertificate::try_from(intermediate)?;
        }
        let key = PrivateKeyDer::from_pem_file(&self.key)?;
        // ring checks that the leaf and private key match, even if renewal
        // replaced only one of the two files before this handshake.
        let key = CertifiedKey::from_der(chain, key, &provider())?;
        ensure!(&self.stamps()? == stamps, "TLS files changed while loading");
        Ok(Arc::new(key))
    }
}

#[derive(Debug)]
struct Refresh {
    stamps: [Stamp; 2],
    retry_at: Option<Instant>,
}

/// Where the key is read from, if there is one.
pub(super) fn key_path(config: &NodeConfig) -> Result<Option<PathBuf>> {
    let path = &config.tls_key;
    (!path.trim().is_empty())
        .then(|| expand(path).map(PathBuf::from))
        .transpose()
}

const RETRY_DELAY: Duration = Duration::from_millis(250);

#[derive(Debug)]
pub(super) struct CertReloader {
    files: Identity,
    state: Arc<tokio::sync::Mutex<Refresh>>,
    current: Mutex<Arc<CertifiedKey>>,
}

impl CertReloader {
    fn new(config: &NodeConfig) -> Result<Self> {
        let files = Identity {
            cert: expand(&config.tls_cert)?.into(),
            key: key_path(config)?.context("missing TLS key")?,
        };
        let stamps = files.stamps()?;
        let current = Mutex::new(files.read(&stamps)?);
        Ok(Self {
            files,
            state: Arc::new(tokio::sync::Mutex::new(Refresh {
                stamps,
                retry_at: None,
            })),
            current,
        })
    }

    pub(super) async fn refresh(self: &Arc<Self>) {
        let mut state = self.state.clone().lock_owned().await;
        if state.retry_at.is_some_and(|at| Instant::now() < at) {
            return;
        }
        // Keep the permit with the blocking operation even if the handshake
        // times out. A slow filesystem must never accumulate parallel reads.
        let this = self.clone();
        let task = tokio::task::spawn_blocking(move || {
            let result = this.files.stamps().and_then(|stamps| {
                if stamps != state.stamps {
                    let key = this.files.read(&stamps)?;
                    *this.current.lock().unwrap() = key;
                    state.stamps = stamps;
                }
                Ok(())
            });
            state.retry_at = if result.is_ok() {
                None
            } else if state.retry_at.is_none() {
                // Allow the next handshake to pick up the second half of a
                // cert/key replacement immediately. Back off repeated errors.
                tracing::warn!("TLS renewal failed, keeping previous identity");
                Some(Instant::now())
            } else {
                Some(Instant::now() + RETRY_DELAY)
            };
        });
        if task.await.is_err() {
            tracing::warn!("TLS renewal task failed, keeping previous identity");
        }
    }
}

impl ResolvesServerCert for CertReloader {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current.lock().unwrap().clone())
    }
}

#[derive(Clone)]
pub(super) struct Acceptor {
    tls: TlsAcceptor,
    pub(super) reloader: Arc<CertReloader>,
}

pub(super) fn acceptor(config: &NodeConfig) -> Result<Option<Acceptor>> {
    if !config.tls_enabled() {
        return Ok(None);
    }
    let reloader =
        Arc::new(CertReloader::new(config).context("failed to load TLS certificate and key")?);
    let mut server = ServerConfig::builder_with_provider(Arc::new(provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(reloader.clone());
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    // Even clients with cached sessions must see the new certificate on
    // reconnect. Resumed sessions would skip authentication with the new key.
    server.session_storage = Arc::new(NoServerSessionStorage {});
    server.send_tls13_tickets = 0;
    Ok(Some(Acceptor {
        tls: TlsAcceptor::from(Arc::new(server)),
        reloader,
    }))
}

type Accepted = (TlsStream<TcpStream>, SocketAddr);

pub(super) struct TlsListener {
    tcp: TcpListener,
    acceptor: Acceptor,
    pending: JoinSet<Option<Accepted>>,
}

impl TlsListener {
    pub(super) fn new(tcp: TcpListener, acceptor: Acceptor) -> Self {
        Self {
            tcp,
            acceptor,
            pending: JoinSet::new(),
        }
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp.local_addr()
    }

    async fn accept(&mut self) -> Accepted {
        // A silent TCP client cannot serialize all handshakes. Dropping the
        // listener on shutdown also aborts any pending handshake tasks.
        loop {
            tokio::select! {
                result = self.pending.join_next(), if !self.pending.is_empty() => {
                    if let Some(Ok(Some(accepted))) = result {
                        return accepted;
                    }
                }
                (socket, addr) = Listener::accept(&mut self.tcp), if self.pending.len() < 128 => {
                    let acceptor = self.acceptor.clone();
                    self.pending.spawn(async move {
                        let handshake = async {
                            acceptor.reloader.refresh().await;
                            acceptor.tls.accept(socket).await
                        };
                        let stream = timeout(Duration::from_secs(8), handshake).await.ok()?.ok()?;
                        Some((stream, addr))
                    });
                }
            }
        }
    }
}

// Additional trust is confined to mesh clients. Keep standard WebPKI roots,
// chain validation and hostname verification for HTTPS and WSS alike.
fn extra_roots() -> Result<Vec<CertificateDer<'static>>> {
    match env::var_os("AXON_TLS_CA_FILE").filter(|v| !v.is_empty()) {
        Some(path) => certificates(Path::new(&path)).context("invalid AXON_TLS_CA_FILE"),
        None => Ok(Vec::new()),
    }
}

pub fn http_client_builder() -> Result<reqwest::ClientBuilder> {
    let mut client = reqwest::Client::builder();
    for root in extra_roots()? {
        client = client.add_root_certificate(reqwest::Certificate::from_der(&root)?);
    }
    Ok(client)
}

pub(super) fn ws_connector() -> Result<Option<Connector>> {
    let roots = extra_roots()?;
    if roots.is_empty() {
        return Ok(None);
    }
    Ok(Some(Connector::Rustls(Arc::new(client_config(roots)?))))
}

fn client_config(roots: Vec<CertificateDer<'static>>) -> Result<ClientConfig> {
    let mut store = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    for root in roots {
        store.add(root)?;
    }
    let config = ClientConfig::builder_with_provider(Arc::new(provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(store)
        .with_no_client_auth();
    Ok(config)
}

#[cfg(feature = "quic")]
pub(super) fn quic_client_config() -> Result<ClientConfig> {
    client_config(extra_roots()?)
}

#[cfg(test)]
mod tests;
