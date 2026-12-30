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
    io::{IsTerminal, Read as _, Write as _},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use toml_edit::{DocumentMut, Item, Value};

const DEFAULT_PORT: u16 = 7420;
/// The daemon ends its work first, and then starts again.
const RESTART: Duration = Duration::from_secs(20);
const ASK_TAILSCALE: Duration = Duration::from_secs(3);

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

/// Where an address leads to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Net {
    /// It says itself that this address is its own.
    Tailscale,
    /// A private address of a real network card.
    Lan,
    /// A VPN, virtual machines, a mobile network, the internet. If in doubt, this.
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Own {
    interface: String,
    ip: Ipv4Addr,
    net: Net,
}

impl Own {
    fn describe(&self) -> String {
        if self.net == Net::Tailscale {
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
    let all = all.into_iter().filter(|i| i.is_oper_up());
    let all: Vec<_> = all
        .filter_map(|i| match i.addr.ip() {
            IpAddr::V4(ip) => Some((i.name, ip)),
            IpAddr::V6(_) => None,
        })
        .collect();
    // Others use the same range, and on macOS also the same names of interfaces.
    let tailscale = match all.iter().any(|(_, ip)| is_shared(*ip)) {
        true => ask_tailscale(),
        false => Vec::new(),
    };
    let own = all.into_iter().map(|(interface, ip)| {
        let net = if is_shared(ip) && tailscale.contains(&ip) {
            Net::Tailscale
        } else if ip.is_private() && is_card(&interface) {
            Net::Lan
        } else {
            Net::Other
        };
        Own { interface, ip, net }
    });
    Some(own.collect())
}

/// Its addresses on this machine. None at all if it does not run or answer.
fn ask_tailscale() -> Vec<Ipv4Addr> {
    let places = [
        "tailscale",
        "/usr/local/bin/tailscale",
        "/opt/homebrew/bin/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    ];
    let deadline = Instant::now() + ASK_TAILSCALE;
    let answers = places.iter().map(|program| output(program, deadline));
    let answer = answers.flatten().next().unwrap_or_default();
    answer
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect()
}

fn output(program: &str, deadline: Instant) -> Option<String> {
    let mut child = Command::new(program)
        .args(["ip", "-4"])
        // Without it the app for macOS may open its window.
        .env("TAILSCALE_BE_CLI", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(Some(_)) => return None,
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut text = String::new();
    child.stdout?.read_to_string(&mut text).ok()?;
    Some(text)
}

/// Whether this is Ethernet or Wi-Fi, with a cable or an antenna. Names of
/// virtual ones are without number, so only what is known to be real counts.
fn is_card(interface: &str) -> bool {
    if cfg!(target_os = "macos") {
        let number = interface.strip_prefix("en").unwrap_or_default();
        return !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit());
    }
    is_card_in(Path::new("/sys/class/net"), interface)
}

fn is_card_in(all: &Path, interface: &str) -> bool {
    const ETHERNET: &str = "1";
    let dir = all.join(interface);
    let read = |name: &str| fs::read_to_string(dir.join(name)).unwrap_or_default();
    let about = read("uevent");
    let kind = about.lines().find_map(|line| line.strip_prefix("DEVTYPE="));
    match kind {
        // Of a server at home, on top of a card. That of containers has none below.
        Some("bridge" | "bond" | "vlan") => {
            let below = fs::read_dir(&dir).into_iter().flatten().flatten();
            let below = below.filter_map(|entry| entry.file_name().into_string().ok());
            below
                .filter_map(|name| Some(name.strip_prefix("lower_")?.to_owned()))
                .any(|name| is_card_in(all, &name))
        }
        None | Some("wlan") => read("type").trim() == ETHERNET && dir.join("device").exists(),
        // Such as wwan: there are strangers in the network of the provider.
        Some(_) => false,
    }
}

/// The only ones that Axon listens on by itself, Tailscale first.
fn choices(own: &[Own]) -> Vec<Own> {
    let list = own.iter().filter(|own| own.net != Net::Other);
    let mut list: Vec<Own> = list.cloned().collect();
    list.sort_by_key(|own| own.net);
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

/// The text of the file, or None if there is none.
fn read(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("cannot read {}", path.display())),
    }
}

/// The file has a secret now, so nobody else may read it. `before` is what the
/// new values were made for: whatever else has changed the file goes first.
fn save(path: &Path, before: Option<&str>, values: &[(&str, String)]) -> Result<()> {
    let write = || {
        // A link, as of a folder with dotfiles, stays one.
        let target = match fs::canonicalize(path) {
            Ok(target) => target,
            Err(e) if e.kind() == io::ErrorKind::NotFound => path.to_owned(),
            Err(e) => return Err(e.into()),
        };
        // It belongs to this file and not to its successor. Who has waited for it
        // finds another text in that one.
        let lock = match before {
            Some(_) => Some(fs::File::open(&target)?),
            None => None,
        };
        if let Some(lock) = &lock {
            lock.lock()?;
            // A new file would take its place, whatever its mode is.
            let is_closed = lock.metadata()?.permissions().readonly()
                || fs::OpenOptions::new().append(true).open(&target).is_err();
            ensure!(
                !is_closed,
                "it is read-only. Make it writable, or add this yourself: {}",
                values
                    .iter()
                    .map(|(key, _)| *key)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        ensure!(
            read(&target)?.as_deref() == before,
            "somebody else has changed it in the meantime. Run this again"
        );
        let text = match before {
            Some(text) => with_values(text, values)?,
            None => with_values(&service::default_config(), values)?,
        };
        axon_mesh::config_from(path, &text)?;
        atomic_write(&target, text.as_bytes(), 0o600, before.is_some())
    };
    write().with_context(|| format!("nothing was saved in {}", path.display()))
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

/// What may well be Tailscale, but is not in the list.
fn left_out(own: &[Own]) -> String {
    let unsure = own
        .iter()
        .filter(|own| own.net == Net::Other && is_shared(own.ip));
    let unsure = unsure.map(|own| {
        format!(
            "\n{} ({}) is left out, because `tailscale ip -4` does not name it",
            own.ip, own.interface
        )
    });
    unsure.collect()
}

fn choose(listen: &str, reach: &Reach, list: &[Own], left_out: &str) -> Result<Ipv4Addr> {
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
    println!("{left_out}");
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

/// Of `--address`: the same ones that a terminal offers.
fn check(ip: Ipv4Addr, own: Option<&[Own]>, port: u16, path: &Path) -> Result<Ipv4Addr> {
    ensure!(
        ip.is_private() || is_shared(ip),
        "{ip} is no LAN or Tailscale address. Axon does not listen on the internet by itself"
    );
    let own =
        own.context("this system does not tell which addresses it has, so nothing is safe")?;
    let list = choices(own);
    if list.iter().any(|own| own.ip == ip) {
        return Ok(ip);
    }
    if let Some(own) = own.iter().find(|own| own.ip == ip) {
        let why = match is_shared(ip) {
            true => {
                "`tailscale ip -4` does not name it, and mobile networks and other VPNs have such addresses, too. If it is from Tailscale, start that and try again"
            }
            false => "that does not look like a network card, but like a VPN or virtual machines",
        };
        bail!(
            "Axon does not know who else is in the network of {ip} ({}): {why}.\nIf you are sure, set it yourself in {}: listen = \"{ip}:{port}\"",
            own.interface,
            path.display()
        );
    }
    ensure!(!list.is_empty(), NO_ADDRESS);
    let list: Vec<_> = list.iter().map(|own| own.ip.to_string()).collect();
    bail!(
        "this machine does not have the address {ip}, but {}",
        list.join(", ")
    )
}

impl Pair {
    pub(crate) fn run(self, config: Option<PathBuf>, url: Option<String>) -> Result<()> {
        let path = axon_mesh::config_path(config.as_deref())?;
        let asks = !self.json && io::stdin().is_terminal() && io::stdout().is_terminal();
        // Nothing is saved before all questions are answered and all is checked.
        let before = read(&path)?;
        let mut values = Vec::new();

        let mut node = match axon_mesh::load_config(config.as_deref()) {
            Ok((node, _)) => node,
            // Somebody has set `listen` by hand and is only one step away.
            Err(e) if is_token_missing(&e) => {
                self.may_make_token(asks, &path)?;
                values.push(("auth_token", new_token()));
                let text = with_values(before.as_deref().unwrap_or_default(), &values)?;
                axon_mesh::config_from(&path, &text)?.0
            }
            Err(e) => return Err(e),
        };

        let clean = |url: &str| url.trim().trim_end_matches('/').to_owned();
        let url = url.map(|url| clean(&url)).filter(|url| !url.is_empty());
        node.public_url = clean(&node.public_url);
        let own = addresses();
        let own = own.as_deref();
        let is_tls = node.tls_enabled();
        let old = node.listen.trim().parse::<SocketAddr>().ok();
        let leads_to_old = |url: &str| {
            let old = old.map(|old| old.ip().to_string());
            old.is_some() && host(url) == old
        };
        let now = reach(&node.listen, own);
        let is_unreachable = url.is_none()
            && match now {
                Reach::Loopback | Reach::All => node.public_url.is_empty(),
                // The certificate has a name, which stays when the address is back.
                Reach::Gone if is_tls => node.public_url.is_empty(),
                Reach::Gone => node.public_url.is_empty() || leads_to_old(&node.public_url),
                Reach::Yes => false,
            };
        let address = match self.address {
            Some(ip) => Some(check(ip, own, port(&node.listen), &path)?),
            None if is_unreachable && asks => {
                ensure!(!is_tls, needs_name(&path));
                let list = choices(own.unwrap_or_default());
                if list.is_empty() && now == Reach::Gone {
                    // Without a network there is no other one. The link is right again later.
                    None
                } else {
                    let left_out = left_out(own.unwrap_or_default());
                    ensure!(!list.is_empty(), "{NO_ADDRESS}{left_out}");
                    Some(choose(&node.listen, &now, &list, &left_out)?)
                }
            }
            None => None,
        };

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
            if is_tls {
                // Only its owner knows which names the certificate has.
                let name = host(url.as_deref().unwrap_or(&node.public_url));
                let is_other = |name: &String| name.parse::<IpAddr>().is_ok_and(|name| name != ip);
                ensure!(name.is_some_and(|name| !is_other(&name)), needs_name(&path));
            } else if now == Reach::All || leads_to_old(&node.public_url) {
                // Another name for this machine stays.
                node.public_url = format!("http://{at}");
                values.push(("public_url", node.public_url.clone()));
            }
            if now != Reach::All && node.listen != at.to_string() {
                node.listen = at.to_string();
                values.push(("listen", node.listen.clone()));
            }
        }

        if let Some(url) = url {
            node.public_url = url;
        } else if node.public_url.is_empty() {
            ensure!(!is_tls, needs_name(&path));
            let why = match reach(&node.listen, own) {
                Reach::Loopback => Some(format!("Axon listens on {} only", node.listen)),
                Reach::All => Some("Axon listens on all addresses of this machine".into()),
                Reach::Gone | Reach::Yes => None,
            };
            if let Some(why) = why {
                bail!(
                    "{why}, and public_url is not set, so a phone does not know the way in. Run `axon pair` in a terminal to choose an address, or name one of this machine: axon pair --address 192.168.1.20\nIf a proxy leads here, add its address at the top of {}: public_url = \"https://axon.example.com\"",
                    path.display()
                );
            }
            node.public_url = format!("http://{}", node.listen.trim());
        }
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

        if !values.is_empty() {
            save(&path, before.as_deref(), &values)?;
        }
        let changed: Vec<&str> = values.iter().map(|(key, _)| *key).collect();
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
        node: NodeConfig,
        own: Option<&[Own]>,
        asks: bool,
        changed: &[&str],
        path: &Path,
        config: Option<PathBuf>,
    ) -> Result<()> {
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
        } else if !asks && reach(&node.listen, own) == Reach::Gone {
            eprintln!(
                "warning: this machine does not have the address {} now. The link works when it is back",
                node.listen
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
        let (problems, _) = crate::client::state_of_daemon(&node.unix_socket);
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
        // On macOS [::] takes no IPv4.
        at.set_ip(match at.ip() {
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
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

    fn own(list: &[(&str, &str, Net)]) -> Vec<Own> {
        list.iter()
            .map(|(interface, ip, net)| Own {
                interface: (*interface).into(),
                ip: ip.parse().unwrap(),
                net: *net,
            })
            .collect()
    }

    /// As on a Mac with Tailscale and another VPN, and on a server with containers.
    fn mixed() -> Vec<Own> {
        own(&[
            ("lo", "127.0.0.1", Net::Other),
            ("eth0", "203.0.113.7", Net::Other),
            ("wlan0", "192.168.1.20", Net::Lan),
            ("docker0", "172.17.0.1", Net::Other),
            ("tun0", "10.8.0.6", Net::Other),
            ("utun5", "100.70.1.2", Net::Other),
            ("utun4", "100.101.102.103", Net::Tailscale),
        ])
    }

    #[test]
    fn the_command_line_takes_what_the_list_offers() {
        let all = mixed();
        let offered: Vec<_> = choices(&all).iter().map(|own| own.ip).collect();
        let offered_text: Vec<_> = offered.iter().map(Ipv4Addr::to_string).collect();
        assert_eq!(offered_text, ["100.101.102.103", "192.168.1.20"]);
        let check = |ip: Ipv4Addr| check(ip, Some(&all), 7420, Path::new("config.toml"));
        for own in &all {
            assert_eq!(check(own.ip).is_ok(), offered.contains(&own.ip), "{own:?}");
        }
        let error = |ip: &str| check(ip.parse().unwrap()).unwrap_err().to_string();
        for ip in ["203.0.113.7", "0.0.0.0", "127.0.0.1", "8.8.8.8"] {
            assert!(error(ip).contains("no LAN or Tailscale"));
        }
        assert!(error("192.168.1.21").ends_with("but 100.101.102.103, 192.168.1.20"));
        assert!(error("100.70.1.2").contains("`tailscale ip -4` does not name it"));
        assert!(error("10.8.0.6").contains("(tun0)"));
        assert!(error("10.8.0.6").ends_with("config.toml: listen = \"10.8.0.6:7420\""));
        assert!(left_out(&all).contains("100.70.1.2 (utun5)"));
        assert_eq!(left_out(&all).lines().count(), 2);
        // Without the list nothing is known to be safe.
        let ip = "192.168.1.20".parse().unwrap();
        assert!(super::check(ip, None, 7420, Path::new("config.toml")).is_err());
    }

    #[test]
    fn only_a_real_network_card_is_a_lan() {
        let all = tempfile::tempdir().unwrap();
        let make = |name: &str, number: &str, kind: &str, parts: &[&str]| {
            let dir = all.path().join(name);
            fs::create_dir(&dir).unwrap();
            fs::write(dir.join("type"), format!("{number}\n")).unwrap();
            fs::write(dir.join("uevent"), format!("{kind}\nINTERFACE={name}\n")).unwrap();
            for part in parts {
                fs::create_dir(dir.join(part)).unwrap();
            }
        };
        for (name, number, kind, parts, expected) in [
            ("enp3s0", "1", "", &["device"][..], true),
            ("wlp4s0", "1", "DEVTYPE=wlan", &["device"], true),
            ("veth1", "1", "", &[], false),
            ("tun0", "65534", "", &[], false),
            ("wg0", "65534", "DEVTYPE=wireguard", &[], false),
            ("wwan0", "1", "DEVTYPE=wwan", &["device"], false),
            ("flannel.1", "1", "DEVTYPE=vxlan", &["lower_enp3s0"], false),
            ("docker0", "1", "DEVTYPE=bridge", &["lower_veth1"], false),
            (
                "br0",
                "1",
                "DEVTYPE=bridge",
                &["lower_veth1", "lower_enp3s0"],
                true,
            ),
            ("br0.7", "1", "DEVTYPE=vlan", &["lower_br0"], true),
        ] {
            make(name, number, kind, parts);
            assert_eq!(is_card_in(all.path(), name), expected, "{name}");
        }
        assert!(!is_card_in(all.path(), "gone"));
    }

    #[test]
    fn only_a_quick_and_good_answer_of_tailscale_counts() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let ask = |script: &str| {
            let path = dir.path().join("tailscale");
            fs::write(&path, format!("#!/bin/sh\n{script}")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            output(
                path.to_str().unwrap(),
                Instant::now() + Duration::from_secs(1),
            )
        };
        // A process that another test starts at that moment can hold the file open.
        let good = (0..20).find_map(|_| ask("[ \"$1 $2\" = 'ip -4' ] && echo 100.101.102.103"));
        assert_eq!(good.as_deref(), Some("100.101.102.103\n"));
        assert_eq!(ask("echo 100.101.102.103; exit 1"), None);
        assert_eq!(ask("echo 100.101.102.103; exec sleep 20"), None);
        assert_eq!(output("/nowhere/tailscale", Instant::now()), None);
    }

    #[test]
    fn what_a_phone_can_reach() {
        let list = own(&[("wlan0", "192.168.1.20", Net::Lan)]);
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
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let (file, link) = (dir.path().join("dotfile"), dir.path().join("config.toml"));
        fs::write(&file, "node_id = \"a\"").unwrap();
        symlink(&file, &link).unwrap();
        let token = [("auth_token", "t".to_owned())];
        // Somebody else was faster.
        let error = save(&link, Some("node_id = \"b\""), &token).unwrap_err();
        assert!(format!("{error:#}").contains("in the meantime"));
        // Read-only stays read-only, although a new file could take its place.
        let before = "node_id = \"a\"";
        fs::set_permissions(&file, fs::Permissions::from_mode(0o400)).unwrap();
        let error = save(&link, Some(before), &token).unwrap_err();
        assert!(format!("{error:#}").contains("read-only"));
        // What no daemon would take is not written.
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        let bad = [("listen", "192.168.1.20:7420".to_owned())];
        assert!(save(&link, Some(before), &bad).is_err());
        assert_eq!(fs::read_to_string(&file).unwrap(), before);
        assert_eq!(fs::metadata(&file).unwrap().mode() & 0o777, 0o644);

        save(&link, Some(before), &token).unwrap();
        assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
        let text = fs::read_to_string(&file).unwrap();
        assert_eq!(text, "node_id = \"a\"\nauth_token = \"t\"\n");
        assert_eq!(fs::metadata(&file).unwrap().mode() & 0o777, 0o600);

        let new = dir.path().join("new/config.toml");
        save(&new, None, &token).unwrap();
        assert!(save(&new, None, &token).is_err());
        let text = fs::read_to_string(&new).unwrap();
        assert!(text.contains("\nauth_token = \"t\"\n") && text.contains("\nnode_id = \""));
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
