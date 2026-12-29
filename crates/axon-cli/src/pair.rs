//! `axon pair`: the link and the QR code that connect a phone to this machine.
//!
//! Out of the box Axon has no token and listens on loopback only. In a terminal
//! this asks for an address and saves what is missing. Nekox for Mac reads the
//! link from a pipe, so without a terminal nothing is asked and nothing drawn.
use crate::service;
use anyhow::{Context, Result, bail, ensure};
use axon_proto::config::{ConfigError, NodeConfig, PeerEntry};
use axon_providers::hook_fs::atomic_write;
use clap::Args;
use qrcode::{Color, EcLevel, QrCode};
use serde_json::json;
use std::{
    fmt::Write as _,
    fs, io,
    io::{IsTerminal, Write as _},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use toml_edit::{DocumentMut, Item, Value};

const DEFAULT_PORT: u16 = 7420;
/// The daemon ends its work first, and then starts again.
const RESTART: Duration = Duration::from_secs(20);
/// Networks of virtual machines and containers, which no phone is in.
const VIRTUAL: [&str; 11] = [
    "docker", "podman", "br-", "bridge", "virbr", "veth", "vmnet", "cni", "flannel", "cali", "lxc",
];

#[derive(Args)]
pub(crate) struct Pair {
    /// What the phone calls this machine (default: node_id).
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    json: bool,
    /// Listen on this LAN or Tailscale address of the machine, and save it with a
    /// new auth_token if there is none. In a terminal, `axon pair` asks for it.
    #[arg(long, value_name = "IP")]
    address: Option<Ipv4Addr>,
}

/// An address of this machine that a phone may be able to reach.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Own {
    interface: String,
    ip: Ipv4Addr,
}

impl Own {
    fn is_tailscale(&self) -> bool {
        is_shared(self.ip)
            && ["tailscale", "utun", "ts"]
                .iter()
                .any(|name| self.interface.starts_with(name))
    }

    fn describe(&self) -> String {
        if self.is_tailscale() {
            "Tailscale: from anywhere, encrypted".into()
        } else {
            format!("{}: from this network only, not encrypted", self.interface)
        }
    }
}

/// 100.64.0.0/10, which Tailscale uses, and mobile networks, too.
fn is_shared(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    a == 100 && (64..128).contains(&b)
}

/// Every IPv4 address of this machine. None if the system does not tell.
fn addresses() -> Option<Vec<Own>> {
    let all = if_addrs::get_if_addrs().ok()?;
    let own = all.into_iter().filter_map(|i| match i.addr.ip() {
        IpAddr::V4(ip) => Some(Own {
            interface: i.name,
            ip,
        }),
        IpAddr::V6(_) => None,
    });
    Some(own.collect())
}

/// The ones to choose from: never a public one, Tailscale first.
fn choices(own: &[Own]) -> Vec<Own> {
    let mut list: Vec<Own> = own
        .iter()
        .filter(|own| own.is_tailscale() || own.ip.is_private())
        .filter(|own| !VIRTUAL.iter().any(|name| own.interface.starts_with(name)))
        .cloned()
        .collect();
    list.sort_by_key(|own| !own.is_tailscale());
    list
}

/// What the phone can do with `listen`.
#[derive(Debug, PartialEq, Eq)]
enum Reach {
    /// Only programs on this machine get there.
    Loopback,
    /// On all addresses, so the link needs one of them.
    All,
    /// The machine has had this address before.
    Gone,
    Yes,
}

fn reach(listen: &str, own: Option<&[Own]>) -> Reach {
    let listen = listen.trim();
    let host = listen.rsplit_once(':').map_or(listen, |(host, _)| host);
    let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() else {
        return match host.eq_ignore_ascii_case("localhost") {
            true => Reach::Loopback,
            false => Reach::Yes,
        };
    };
    match ip {
        ip if ip.is_loopback() => Reach::Loopback,
        ip if ip.is_unspecified() => Reach::All,
        IpAddr::V4(ip) if own.is_some_and(|own| own.iter().all(|own| own.ip != ip)) => Reach::Gone,
        _ => Reach::Yes,
    }
}

fn port(listen: &str) -> u16 {
    let port = listen.trim().rsplit_once(':').map(|(_, port)| port);
    port.and_then(|port| port.parse().ok())
        .filter(|port| *port != 0)
        .unwrap_or(DEFAULT_PORT)
}

fn host(url: &str) -> Option<String> {
    Some(url::Url::parse(url).ok()?.host_str()?.to_owned())
}

/// Sets these keys and leaves everything else as it is, comments, too.
fn with_values(text: &str, values: &[(&str, String)]) -> Result<String> {
    // The error of the parser quotes the line, and that may hold a secret.
    let mut file: DocumentMut = text.parse().ok().context("this is not valid TOML")?;
    for (key, value) in values {
        match file.get_mut(key).and_then(Item::as_value_mut) {
            Some(old) => {
                let decor = old.decor().clone();
                *old = Value::from(value.as_str());
                *old.decor_mut() = decor;
            }
            None => {
                file.insert(key, toml_edit::value(value.as_str()));
            }
        }
    }
    Ok(file.to_string())
}

/// The file has a secret now, so nobody else may read it.
fn save(path: &Path, values: &[(&str, String)]) -> Result<()> {
    let write = || {
        // A link, as of a folder with dotfiles, stays one.
        let (path, text, exists) = match fs::canonicalize(path) {
            Ok(path) => {
                let text = fs::read_to_string(&path)?;
                (path, text, true)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                (path.to_owned(), service::DEFAULT_CONFIG.to_owned(), false)
            }
            Err(e) => return Err(e.into()),
        };
        let text = with_values(&text, values)?;
        atomic_write(&path, text.as_bytes(), 0o600, exists)
    };
    write().with_context(|| format!("cannot save {}", path.display()))
}

/// 122 random bits. A longer one makes the QR code larger.
fn new_token() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// None at the end of the input.
fn ask(question: &str) -> Result<Option<String>> {
    let mut out = io::stdout();
    write!(out, "{question}")?;
    out.flush()?;
    let mut line = String::new();
    let count = io::stdin().read_line(&mut line)?;
    Ok((count > 0).then(|| line.trim().to_owned()))
}

fn agrees(question: &str) -> Result<bool> {
    let answer = ask(&format!("{question} [Y/n] "))?;
    Ok(answer.is_some_and(|a| matches!(a.to_ascii_lowercase().as_str(), "" | "y" | "yes")))
}

fn choose(listen: &str, reach: &Reach, list: &[Own]) -> Result<Ipv4Addr> {
    match reach {
        Reach::Loopback => println!(
            "Axon listens on {listen}, where only this machine gets in. Choose the address for your phone:\n"
        ),
        Reach::Gone => println!(
            "Axon should listen on {listen}, but this machine no longer has that address. Choose another one:\n"
        ),
        _ => println!("Choose the address that your phone connects to:\n"),
    }
    let width = list.iter().map(|own| own.ip.to_string().len()).max();
    let width = width.unwrap_or_default();
    for (at, own) in list.iter().enumerate() {
        println!(
            "  {}  {:width$}  {}",
            at + 1,
            own.ip.to_string(),
            own.describe()
        );
    }
    println!();
    loop {
        let answer = ask("Number (Enter to cancel): ")?.unwrap_or_default();
        ensure!(!answer.is_empty(), "canceled, nothing has changed");
        let at = answer.parse::<usize>().ok().and_then(|n| n.checked_sub(1));
        if let Some(own) = at.and_then(|at| list.get(at)) {
            return Ok(own.ip);
        }
    }
}

const NO_ADDRESS: &str = "this machine has no LAN or Tailscale address. Install Tailscale here and on the phone, then run axon pair again";

/// Of `--address`. Whoever really wants a public one can write it into the file.
fn check(ip: Ipv4Addr, own: Option<&[Own]>) -> Result<Ipv4Addr> {
    ensure!(
        ip.is_private() || is_shared(ip),
        "{ip} is no LAN or Tailscale address. Axon does not listen on the internet by itself"
    );
    if let Some(own) = own
        && own.iter().all(|own| own.ip != ip)
    {
        let list = choices(own);
        ensure!(!list.is_empty(), NO_ADDRESS);
        let list: Vec<_> = list.iter().map(|own| own.ip.to_string()).collect();
        bail!(
            "this machine does not have the address {ip}, but {}",
            list.join(", ")
        );
    }
    Ok(ip)
}

impl Pair {
    pub(crate) fn run(self, config: Option<PathBuf>, url: Option<String>) -> Result<()> {
        let path = axon_mesh::config_path(config.as_deref())?;
        let asks = !self.json && io::stdin().is_terminal() && io::stdout().is_terminal();
        let mut changed: Vec<&str> = Vec::new();

        let mut node = match axon_mesh::load_config(config.as_deref()) {
            Ok((node, _)) => node,
            // Somebody has set `listen` by hand and is only one step away.
            Err(e) if is_token_missing(&e) => {
                self.may_make_token(asks, &path)?;
                save(&path, &[("auth_token", new_token())])?;
                changed.push("auth_token");
                axon_mesh::load_config(config.as_deref())?.0
            }
            Err(e) => return Err(e),
        };

        let clean = |url: &str| url.trim().trim_end_matches('/').to_owned();
        let url = url.map(|url| clean(&url)).filter(|url| !url.is_empty());
        node.public_url = clean(&node.public_url);
        let own = addresses();
        let own = own.as_deref();
        let is_unreachable = match reach(&node.listen, own) {
            Reach::Loopback | Reach::All => url.is_none() && node.public_url.is_empty(),
            Reach::Gone => url.is_none(),
            Reach::Yes => false,
        };
        let address = match self.address {
            Some(ip) => Some(check(ip, own)?),
            None if is_unreachable && asks => {
                ensure!(!node.tls_enabled(), needs_name(&path));
                let list = choices(own.unwrap_or_default());
                ensure!(!list.is_empty(), NO_ADDRESS);
                Some(choose(&node.listen, &reach(&node.listen, own), &list)?)
            }
            None => None,
        };

        let mut values = Vec::new();
        if node.auth_token.is_empty() {
            // Who has chosen an address has seen what for.
            if address.is_none() {
                self.may_make_token(asks, &path)?;
            }
            node.auth_token = new_token();
            values.push(("auth_token", node.auth_token.clone()));
        }
        if let Some(ip) = address {
            let at = SocketAddr::from((ip, port(&node.listen)));
            let old = node.listen.trim().parse::<SocketAddr>();
            if reach(&node.listen, own) == Reach::All {
                node.public_url = format!("http://{at}");
                values.push(("public_url", node.public_url.clone()));
            } else {
                // It stays if it is another name for this machine.
                if let Ok(old) = old
                    && host(&node.public_url).is_some_and(|host| host == old.ip().to_string())
                {
                    node.public_url = format!("http://{at}");
                    values.push(("public_url", node.public_url.clone()));
                }
                if node.listen != at.to_string() {
                    node.listen = at.to_string();
                    values.push(("listen", node.listen.clone()));
                }
            }
        }
        if !values.is_empty() {
            save(&path, &values)?;
            changed.extend(values.iter().map(|(key, _)| *key));
        }

        if let Some(url) = url {
            node.public_url = url;
        } else if node.public_url.is_empty() {
            ensure!(!node.tls_enabled(), needs_name(&path));
            ensure!(
                reach(&node.listen, own) == Reach::Yes,
                "Axon listens on {} only, and public_url is not set, so a phone has no way in. Run `axon pair` in a terminal to choose an address, or name one of this machine: axon pair --address 192.168.1.20\nIf a proxy leads here, add its address at the top of {}: public_url = \"https://axon.example.com\"",
                node.listen,
                path.display()
            );
            node.public_url = format!("http://{}", node.listen.trim());
        }
        self.print(node, own, asks, &changed, &path, config)
    }

    fn may_make_token(&self, asks: bool, path: &Path) -> Result<()> {
        let path = path.display();
        if self.address.is_some() {
            return Ok(());
        }
        ensure!(
            asks,
            "a phone needs an auth_token to get in, and there is none. Run `axon pair` in a terminal, or `axon pair --address <LAN or Tailscale IP of this machine>`, and Axon makes one.\nBy hand: add auth_token = \"<long random text>\" at the top of {path}, then run axon service restart"
        );
        let question = format!(
            "A phone needs an auth_token to get in, and there is none. Make one and save it in {path}?"
        );
        ensure!(agrees(&question)?, "canceled, nothing has changed");
        Ok(())
    }

    fn print(
        self,
        mut node: NodeConfig,
        own: Option<&[Own]>,
        asks: bool,
        changed: &[&str],
        path: &Path,
        config: Option<PathBuf>,
    ) -> Result<()> {
        PeerEntry {
            id: node.node_id.clone(),
            url: node.public_url.clone(),
            quic_addr: String::new(),
        }
        .validate()
        .context("invalid public_url or --url")?;
        // pairing_uri uses the node ID only as the display label.
        if let Some(label) = &self.name {
            let label = label.trim();
            ensure!(!label.is_empty(), "empty --name");
            node.node_id = label.into();
        }

        let to = host(&node.public_url).unwrap_or_default();
        if reach(&to, None) == Reach::Loopback {
            eprintln!(
                "warning: the link leads to {}, which on a phone is the phone itself",
                node.public_url
            );
        } else if reach(&node.listen, own) == Reach::Loopback {
            eprintln!(
                "warning: Axon listens on {} only. {} works only if a proxy such as `tailscale serve` leads from there to here",
                node.listen, node.public_url
            );
        }
        if !changed.is_empty() {
            eprintln!("Saved {} in {}", changed.join(" and "), path.display());
        }
        if asks {
            get_running(&node, !changed.is_empty(), config)?;
        } else if !changed.is_empty() {
            eprintln!("Now {}", service::how_to_restart());
        }

        let uri = node.pairing_uri();
        if self.json {
            println!(
                "{}",
                json!({"uri": uri, "url": node.public_url, "name": node.node_id})
            );
            return Ok(());
        }
        if io::stdout().is_terminal() {
            draw(&uri);
        }
        println!("{uri}");
        if asks {
            eprintln!(
                "\nScan this in Nekox on the phone. Whoever has it controls the terminals of this machine."
            );
        }
        Ok(())
    }
}

fn is_token_missing(error: &anyhow::Error) -> bool {
    let error = error.downcast_ref::<axon_mesh::BadConfig>();
    error.is_some_and(|bad| bad.error == ConfigError::EmptyAuthTokenForRemoteListen)
}

fn needs_name(path: &Path) -> String {
    format!(
        "with tls_cert the phone needs the name that is in the certificate. Add it at the top of {}: public_url = \"https://<name>:7420\"",
        path.display()
    )
}

/// The daemon reads its configuration only when it starts.
fn get_running(node: &NodeConfig, is_new: bool, config: Option<PathBuf>) -> Result<()> {
    let is_service = service::is_installed();
    if is_new && is_service {
        if agrees("Restart Axon so that it takes effect? Your windows go on running.")? {
            service::run(service::Action::Restart, config.clone())?;
        } else {
            eprintln!("The phone gets in after: axon service restart");
            return Ok(());
        }
    } else if is_new {
        eprintln!("The phone gets in when you {}", service::how_to_restart());
        return Ok(());
    }
    let limit = if is_new { RESTART } else { Duration::ZERO };
    if !answers(&node.listen, limit) {
        let problems = crate::client::listener_problems(config.as_deref());
        for problem in &problems {
            eprintln!("warning: {problem}");
        }
        if !problems.is_empty() {
            return Ok(());
        }
        eprintln!(
            "warning: nothing answers on {}, so the phone cannot get in yet. {}",
            node.listen,
            match is_new {
                true => "To see why: axon service status".into(),
                false => format!("To start Axon, {}", service::how_to_restart()),
            }
        );
    }
    Ok(())
}

fn answers(listen: &str, limit: Duration) -> bool {
    let Ok(mut at) = listen
        .trim()
        .replace("localhost", "127.0.0.1")
        .parse::<SocketAddr>()
    else {
        return true;
    };
    if at.ip().is_unspecified() {
        at.set_ip(Ipv4Addr::LOCALHOST.into());
    }
    let start = Instant::now();
    loop {
        if TcpStream::connect_timeout(&at, Duration::from_secs(1)).is_ok() {
            return true;
        }
        if start.elapsed() >= limit {
            return false;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn draw(uri: &str) {
    // The link is there in any case.
    let Ok(code) = QrCode::with_error_correction_level(uri, EcLevel::L) else {
        return;
    };
    let (code, width) = picture(&code);
    match crate::attach::columns() {
        Some(columns) if columns < width => eprintln!(
            "This terminal has {columns} columns. The QR code needs {width}: make it wider and run this again.\n"
        ),
        _ => println!("{code}"),
    }
}

/// Black on white whatever the colors of the terminal are, two rows to a line.
fn picture(code: &QrCode) -> (String, usize) {
    const MARGIN: usize = 2;
    let size = code.width();
    let width = size + 2 * MARGIN;
    let colors = code.to_colors();
    let is_dark = |x: usize, y: usize| {
        let inside = (MARGIN..MARGIN + size).contains(&x) && (MARGIN..MARGIN + size).contains(&y);
        inside && colors[(y - MARGIN) * size + x - MARGIN] == Color::Dark
    };
    let mut text = String::new();
    for y in (0..width).step_by(2) {
        text.push_str("\x1b[38;5;16;48;5;231m");
        for x in 0..width {
            text.push(match (is_dark(x, y), is_dark(x, y + 1)) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            });
        }
        let _ = writeln!(text, "\x1b[0m");
    }
    (text, width)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(list: &[(&str, &str)]) -> Vec<Own> {
        list.iter()
            .map(|(interface, ip)| Own {
                interface: (*interface).into(),
                ip: ip.parse().unwrap(),
            })
            .collect()
    }

    #[test]
    fn a_public_or_virtual_address_is_never_offered() {
        let list = own(&[
            ("lo", "127.0.0.1"),
            ("eth0", "203.0.113.7"),
            ("wlan0", "192.168.1.20"),
            ("docker0", "172.17.0.1"),
            ("br-12ab", "172.18.0.1"),
            ("wwan0", "100.70.1.2"),
            ("tailscale0", "100.101.102.103"),
            ("enp3s0", "169.254.3.4"),
        ]);
        assert_eq!(
            choices(&list),
            own(&[("tailscale0", "100.101.102.103"), ("wlan0", "192.168.1.20")])
        );
        assert!(choices(&own(&[("eth0", "203.0.113.7")])).is_empty());
    }

    #[test]
    fn an_address_of_the_command_line_is_private_and_of_this_machine() {
        let list = own(&[("eth0", "203.0.113.7"), ("wlan0", "192.168.1.20")]);
        let check = |ip: &str| check(ip.parse().unwrap(), Some(&list));
        assert!(check("192.168.1.20").is_ok());
        for ip in ["203.0.113.7", "0.0.0.0", "127.0.0.1", "8.8.8.8"] {
            let error = check(ip).unwrap_err().to_string();
            assert!(error.contains("no LAN or Tailscale"), "{error}");
        }
        let error = check("192.168.1.21").unwrap_err().to_string();
        assert!(error.ends_with("but 192.168.1.20"), "{error}");
    }

    #[test]
    fn what_a_phone_can_reach() {
        let list = own(&[("wlan0", "192.168.1.20")]);
        for (listen, expected) in [
            ("127.0.0.1:7420", Reach::Loopback),
            ("[::1]:7420", Reach::Loopback),
            ("localhost:7420", Reach::Loopback),
            ("0.0.0.0:7420", Reach::All),
            ("[::]:7420", Reach::All),
            ("192.168.1.20:7420", Reach::Yes),
            ("192.168.1.19:7420", Reach::Gone),
            ("host.example:7420", Reach::Yes),
        ] {
            assert_eq!(reach(listen, Some(&list)), expected, "{listen}");
        }
        assert_eq!(reach("192.168.1.19:7420", None), Reach::Yes);
        assert_eq!(port("127.0.0.1:7500"), 7500);
        assert_eq!(port("127.0.0.1"), DEFAULT_PORT);
    }

    #[test]
    fn saving_keeps_comments_order_and_tables() {
        let text = "# mine\nnode_id = \"a\"\nauth_token = \"\" # soon\n\n# account\n[worker_profiles.x]\nprovider = \"claude\"\n";
        let values = [("auth_token", "t".into()), ("listen", "10.0.0.1:1".into())];
        assert_eq!(
            with_values(text, &values).unwrap(),
            "# mine\nnode_id = \"a\"\nauth_token = \"t\" # soon\nlisten = \"10.0.0.1:1\"\n\n# account\n[worker_profiles.x]\nprovider = \"claude\"\n"
        );
        let error = with_values("auth_token = 'secret", &values).unwrap_err();
        assert!(!format!("{error:#}").contains("secret"));
    }

    #[test]
    fn saving_keeps_a_link_and_closes_the_file() {
        use std::os::unix::fs::{MetadataExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let (file, link) = (dir.path().join("dotfile"), dir.path().join("config.toml"));
        fs::write(&file, "node_id = \"a\"").unwrap();
        symlink(&file, &link).unwrap();
        save(&link, &[("auth_token", "t".into())]).unwrap();
        assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
        let text = fs::read_to_string(&file).unwrap();
        assert_eq!(text, "node_id = \"a\"\nauth_token = \"t\"\n");
        assert_eq!(fs::metadata(&file).unwrap().mode() & 0o777, 0o600);

        let new = dir.path().join("new/config.toml");
        save(&new, &[("auth_token", "t".into())]).unwrap();
        let text = fs::read_to_string(&new).unwrap();
        assert!(text.contains("\nauth_token = \"t\"\n") && text.contains("# node_id"));
        assert_eq!(fs::metadata(&new).unwrap().mode() & 0o777, 0o600);
    }

    #[test]
    fn a_usual_link_fits_into_a_usual_terminal() {
        let node = NodeConfig {
            node_id: "macbook-pro".into(),
            auth_token: new_token(),
            public_url: "http://100.101.102.103:7420".into(),
            ..Default::default()
        };
        let code = QrCode::with_error_correction_level(node.pairing_uri(), EcLevel::L).unwrap();
        let (text, width) = picture(&code);
        assert!(width <= 80 && text.lines().count() < 24, "{width}");
    }
}
