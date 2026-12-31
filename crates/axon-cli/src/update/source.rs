//! Where new versions come from, and whether they are what was published.
use anyhow::{Context, Result, anyhow, ensure};
use axon_mesh::update::Reason;
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, Response, Url, redirect::Policy};
use sha2::{Digest, Sha256};
use std::{fmt, time::Duration};

const REPOSITORY: &str = "https://github.com/fingergohappy/axon";
/// Of the pair with which every package is signed when it is published.
const KEY: &str = "6yDL0NbElNIiZiDTC7MPl2PhaZPEpn6NiepeN8efIKc=";
const SUMS: &str = "SHA256SUMS.txt";
/// The packages have some 10 MB, the other files a few hundred bytes.
const MAX_PACKAGE: usize = 100 << 20;
const MAX_TEXT: usize = 64 << 10;

/// As in the names of the releases. The published ones have three numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Version([u32; 3]);

impl Version {
    /// None for anything but `1.2.3`.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let number = |part: &str| {
            let is_plain =
                part.bytes().all(|b| b.is_ascii_digit()) && (part == "0" || !part.starts_with('0'));
            part.parse().ok().filter(|_| is_plain)
        };
        let mut parts = text.split('.');
        let version = [parts.next()?, parts.next()?, parts.next()?].map(number);
        match (version, parts.next()) {
            ([Some(a), Some(b), Some(c)], None) => Some(Self([a, b, c])),
            _ => None,
        }
    }

    /// Whether it is newer than this program, which can be a test version.
    pub(super) fn is_newer_than(self, running: &str) -> bool {
        let (numbers, test) = match running.split_once(['-', '+']) {
            Some((numbers, _)) => (numbers, running[numbers.len()..].starts_with('-')),
            None => (running, false),
        };
        match Self::parse(numbers) {
            Some(running) if test => self >= running,
            Some(running) => self > running,
            None => false,
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c] = self.0;
        write!(f, "{a}.{b}.{c}")
    }
}

pub(super) struct Source {
    base: String,
    key: Vec<u8>,
}

impl Source {
    #[cfg(not(feature = "update-test"))]
    pub(super) fn official() -> Self {
        Self::at(REPOSITORY, KEY)
    }

    #[cfg(feature = "update-test")]
    pub(super) fn official() -> Self {
        let of_test = |name: &str| std::env::var(name).ok();
        Self::at(
            &of_test("AXON_TEST_UPDATE_URL").unwrap_or(REPOSITORY.into()),
            &of_test("AXON_TEST_UPDATE_KEY").unwrap_or(KEY.into()),
        )
    }

    fn at(base: &str, key: &str) -> Self {
        Self {
            base: base.into(),
            key: STANDARD.decode(key).expect("a key in base64"),
        }
    }

    fn client(&self, redirects: Policy) -> Result<Client> {
        // Of these addresses only the one of a test is without TLS.
        let is_encrypted = self.base.starts_with("https://");
        // Not that of the mesh, which can trust an authority of its own.
        let client = Client::builder()
            .user_agent("axon")
            .https_only(is_encrypted)
            .redirect(redirects)
            .connect_timeout(Duration::from_secs(20))
            // Between two pieces: a slow line may take its time.
            .read_timeout(Duration::from_secs(60));
        Ok(client.build()?)
    }

    async fn get(client: &Client, url: &str) -> Result<Response> {
        let answer = client.get(url).send().await;
        answer.with_context(|| Reason::Network)
    }

    /// GitHub leads from this address to the newest release that is neither a
    /// draft nor a test version.
    pub(super) async fn latest(&self) -> Result<Version> {
        let client = self.client(Policy::none())?;
        let url = format!("{}/releases/latest", self.base);
        let answer = Self::get(&client, &url).await?;
        let place = answer.headers().get(reqwest::header::LOCATION);
        let place = place.and_then(|place| place.to_str().ok());
        let version = place.and_then(|place| {
            let tag = Url::parse(&format!("{}/releases/tag/v", self.base)).ok()?;
            let place = tag.join(place).ok()?;
            Version::parse(place.as_str().strip_prefix(tag.as_str())?)
        });
        version
            .with_context(|| format!("{url} names no version (HTTP {})", answer.status()))
            .context(Reason::Network)
    }

    /// The package that `is_wanted` finds in the list of the release, with its
    /// name. It stays in memory: what was checked is what gets installed.
    pub(super) async fn package(
        &self,
        version: Version,
        is_wanted: impl Fn(&str) -> bool,
    ) -> Result<(String, Vec<u8>)> {
        let client = self.client(Policy::limited(5))?;
        let load = async |name: &str, limit| {
            let url = format!("{}/releases/download/v{version}/{name}", self.base);
            let loaded = load(&client, &url, limit).await;
            loaded.with_context(|| format!("cannot load {url}"))
        };
        let sums = String::from_utf8(load(SUMS, MAX_TEXT).await?)?;
        let row = |line: &str| {
            let (sum, name) = line.split_once(char::is_whitespace)?;
            // sha256sum marks a binary file with an asterisk.
            Some((
                sum.to_owned(),
                name.trim_start().trim_start_matches('*').to_owned(),
            ))
        };
        let mut rows = sums.lines().filter_map(row);
        let (sum, name) = rows
            .find(|(_, name)| is_plain(name) && is_wanted(name))
            .with_context(|| format!("version {version} has no package for this machine"))?;
        let signature = load(&format!("{name}.sig"), MAX_TEXT).await?;
        let package = load(&name, MAX_PACKAGE).await?;
        ensure_published(&self.key, &package, &sum, &signature).with_context(|| name.clone())?;
        Ok((name, package))
    }
}

/// The name becomes part of an address and of a path.
fn is_plain(name: &str) -> bool {
    let is_plain = |b: u8| b.is_ascii_alphanumeric() || b"._-+~".contains(&b);
    name.starts_with("axon") && name.bytes().all(is_plain)
}

async fn load(client: &Client, url: &str, limit: usize) -> Result<Vec<u8>> {
    let mut answer = Source::get(client, url).await?;
    let status = answer.status();
    ensure!(
        status.is_success(),
        anyhow!("HTTP {status}").context(Reason::Network)
    );
    let mut bytes = Vec::new();
    while let Some(piece) = answer.chunk().await.context(Reason::Network)? {
        bytes.extend_from_slice(&piece);
        ensure!(bytes.len() <= limit, "more than {limit} bytes");
    }
    Ok(bytes)
}

/// The signature decides. The sum tells a damaged file from a foreign one.
fn ensure_published(key: &[u8], package: &[u8], sum: &str, signature: &[u8]) -> Result<()> {
    let have = Sha256::digest(package);
    let have: String = have.iter().map(|b| format!("{b:02x}")).collect();
    ensure!(
        have.eq_ignore_ascii_case(sum),
        anyhow!("the checksum is another one").context(Reason::Signature)
    );
    let signature = STANDARD.decode(signature.trim_ascii());
    let signature = signature.context("this is no signature");
    let is_right = |signature: Vec<u8>| {
        let key = ring::signature::UnparsedPublicKey::new(&ring::signature::ED25519, key);
        let checked = key.verify(package, &signature);
        checked.map_err(|_| anyhow!("the signature is not that of Axon"))
    };
    signature.and_then(is_right).context(Reason::Signature)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_mesh::update::Reason;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use std::{
        collections::HashMap,
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        sync::{Arc, Mutex},
    };

    const NAME: &str = "axon-v1.2.3-test.tar.gz";

    #[derive(Clone)]
    enum Answer {
        Bytes(Vec<u8>),
        /// Says so many bytes more than it sends.
        Cut(Vec<u8>),
        Redirect(String),
    }

    struct Releases {
        key: Ed25519KeyPair,
        files: Arc<Mutex<HashMap<String, Answer>>>,
        source: Source,
    }

    fn new_key() -> Ed25519KeyPair {
        let random = ring::rand::SystemRandom::new();
        let key = Ed25519KeyPair::generate_pkcs8(&random).unwrap();
        Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap()
    }

    impl Releases {
        fn new() -> Self {
            let key = new_key();
            let files: Arc<Mutex<HashMap<String, Answer>>> = Arc::default();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let served = files.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = stream.unwrap();
                    let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
                    let first = lines.next().unwrap().unwrap();
                    let path = first.split(' ').nth(1).unwrap().to_owned();
                    for line in lines {
                        if line.unwrap().is_empty() {
                            break;
                        }
                    }
                    let answer = served.lock().unwrap().get(&path).cloned();
                    let head = |status: &str, more: String| {
                        format!("HTTP/1.1 {status}\r\nConnection: close\r\n{more}\r\n\r\n")
                    };
                    let length = |n: usize| format!("Content-Length: {n}");
                    let (head, body) = match answer {
                        None => (head("404 Not Found", length(0)), vec![]),
                        Some(Answer::Bytes(b)) => (head("200 OK", length(b.len())), b),
                        Some(Answer::Cut(b)) => (head("200 OK", length(b.len() + 9)), b),
                        Some(Answer::Redirect(to)) => (
                            head("302 Found", format!("Location: {to}\r\n{}", length(0))),
                            vec![],
                        ),
                    };
                    let _ = stream.write_all(&[head.as_bytes(), &body].concat());
                }
            });
            let source = Source::at(&base, &STANDARD.encode(key.public_key()));
            let new = Self { key, files, source };
            new.put(NAME, Answer::Bytes(b"the package".into()));
            new.sign(NAME, b"the package", &new.key);
            new.list(&[(NAME, b"the package")]);
            new
        }

        fn put(&self, name: &str, answer: Answer) {
            let path = format!("/releases/download/v1.2.3/{name}");
            self.files.lock().unwrap().insert(path, answer);
        }

        fn sign(&self, name: &str, bytes: &[u8], key: &Ed25519KeyPair) {
            let signature = STANDARD.encode(key.sign(bytes)) + "\n";
            self.put(&format!("{name}.sig"), Answer::Bytes(signature.into()));
        }

        fn list(&self, files: &[(&str, &[u8])]) {
            let row = |(name, bytes): &(&str, &[u8])| {
                let sum = Sha256::digest(bytes);
                let sum: String = sum.iter().map(|b| format!("{b:02x}")).collect();
                format!("{sum}  {name}\n")
            };
            let rows: String = files.iter().map(row).collect();
            self.put(SUMS, Answer::Bytes(rows.into()));
        }

        fn load(&self) -> Result<Vec<u8>> {
            let version = Version::parse("1.2.3").unwrap();
            let package = self.source.package(version, |name| name == NAME);
            Ok(run(package)?.1)
        }

        fn refusal(&self) -> Option<Reason> {
            let error = self.load().expect_err("it was taken");
            error.downcast_ref::<Reason>().copied()
        }
    }

    fn run<T>(future: impl Future<Output = T>) -> T {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.unwrap().block_on(future)
    }

    #[test]
    fn only_newer_versions_count() {
        let version = |text| Version::parse(text).unwrap();
        assert!(version("0.10.0").is_newer_than("0.9.9"));
        assert!(version("1.0.0").is_newer_than("0.99.0"));
        assert!(version("0.5.0").is_newer_than("0.5.0-rc1"));
        for running in ["0.5.0", "0.5.1", "1.0.0", "0.5.0+own", "0.6.0-rc1", "what"] {
            assert!(!version("0.5.0").is_newer_than(running), "{running}");
        }
        for text in [
            "",
            "1.2",
            "1.2.3.4",
            "1.2.x",
            "1.2.+3",
            "01.2.3",
            "1.2.3-rc1",
            "1.2.3/..",
        ] {
            assert_eq!(Version::parse(text), None, "{text}");
        }
    }

    #[test]
    fn the_newest_version_is_where_the_address_leads() {
        let releases = Releases::new();
        let lead = |to: &str| {
            let to = Answer::Redirect(to.into());
            let mut files = releases.files.lock().unwrap();
            files.insert("/releases/latest".into(), to);
            drop(files);
            run(releases.source.latest()).ok().map(|v| v.to_string())
        };
        assert_eq!(lead("/releases/tag/v1.2.3").as_deref(), Some("1.2.3"));
        let whole = format!("{}/releases/tag/v2.0.1", releases.source.base);
        assert_eq!(lead(&whole).as_deref(), Some("2.0.1"));
        // Without any release, with one that has another kind of name, and
        // somewhere else.
        for place in [
            "/releases",
            "/releases/tag/v1.2.3-rc1",
            "/x/releases/tag/v1.2.3",
            "https://example.org/releases/tag/v1.2.3",
        ] {
            assert_eq!(lead(place), None, "{place}");
        }
    }

    #[test]
    fn a_package_with_the_right_signature_is_taken() {
        assert_eq!(Releases::new().load().unwrap(), b"the package");
    }

    #[test]
    fn a_foreign_package_is_refused() {
        let signature = Some(Reason::Signature);
        // Signed with another key.
        let releases = Releases::new();
        releases.sign(NAME, b"the package", &new_key());
        assert_eq!(releases.refusal(), signature);

        // Changed, with the old signature and a list that fits.
        let releases = Releases::new();
        releases.put(NAME, Answer::Bytes(b"the package!".into()));
        assert_eq!(releases.refusal(), signature);
        releases.list(&[(NAME, b"the package!")]);
        assert_eq!(releases.refusal(), signature);

        // No signature at all, or none that could be one.
        let releases = Releases::new();
        let signature_file = format!("{NAME}.sig");
        for text in ["", "yes", "AAAA"] {
            releases.put(&signature_file, Answer::Bytes(text.into()));
            assert_eq!(releases.refusal(), signature, "{text}");
        }
        let path = format!("/releases/download/v1.2.3/{signature_file}");
        releases.files.lock().unwrap().remove(&path);
        assert_eq!(releases.refusal(), Some(Reason::Network));
    }

    #[test]
    fn half_a_package_is_refused() {
        let releases = Releases::new();
        releases.put(NAME, Answer::Cut(b"the pack".into()));
        assert_eq!(releases.refusal(), Some(Reason::Network));
    }

    #[test]
    fn a_name_that_leads_elsewhere_is_no_package() {
        let releases = Releases::new();
        let evil = "axon/../../../evil";
        releases.list(&[(evil, b"the package")]);
        let version = Version::parse("1.2.3").unwrap();
        assert!(run(releases.source.package(version, |_| true)).is_err());
        releases.list(&[]);
        assert!(releases.load().is_err());
    }

    /// The key of a real release, and that no other can take its place.
    #[test]
    fn the_key_is_built_in() {
        assert_eq!(STANDARD.decode(KEY).unwrap().len(), 32);
        #[cfg(not(feature = "update-test"))]
        assert_eq!(Source::official().key, STANDARD.decode(KEY).unwrap());
    }
}
