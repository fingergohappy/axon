mod agent;
mod attach;
mod hook;
mod service;
mod setup;

use anyhow::{Context, Result, ensure};
use axon_proto::{
    address::{ChannelId, PaneKey, PaneTarget},
    v2::DispatchRequest,
};
use clap::{Args, Parser, Subcommand};
use reqwest::{Client, Method};
use serde_json::{Value, json};
use std::{env, path::PathBuf, time::Duration};
use tokio::signal::unix::{SignalKind, signal};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about = "Native PTY host and peer dispatch")]
struct Cli {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Args)]
struct Create {
    #[arg(long)]
    session: Option<String>,
    #[arg(long)]
    window: Option<String>,
    #[arg(long)]
    cwd: Option<String>,
}
#[derive(Subcommand)]
enum Command {
    #[command(flatten)]
    Agent(agent::Action),
    #[command(hide = true)]
    Shim,
    Daemon,
    /// Manage the user service for this daemon.
    #[command(subcommand)]
    Service(service::Action),
    /// Print a credential-bearing pairing URI. Keep this output private.
    Pair {
        #[arg(long)]
        url: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Forward a provider hook from stdin over the private daemon socket.
    Hook {
        #[arg(long,value_parser=["agy","claude","codex","pi","opencode"])]
        provider: String,
    },
    /// Install or remove agent hooks without contacting the daemon.
    Setup(setup::Setup),
    Peers {
        #[arg(long)]
        json: bool,
    },
    Panes {
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        json: bool,
    },
    New {
        #[command(flatten)]
        create: Create,
        #[arg(long)]
        cmd: Option<String>,
    },
    Run {
        #[command(flatten)]
        create: Create,
        #[arg(required = true, trailing_var_arg = true)]
        cmd: Vec<String>,
    },
    Split {
        pane: PaneTarget,
        #[arg(long,value_parser=["horizontal","vertical"],default_value="horizontal")]
        axis: String,
        #[arg(long)]
        cwd: Option<String>,
        #[arg(long)]
        cmd: Option<String>,
    },
    Attach {
        target: PaneTarget,
    },
    Kill {
        target: PaneTarget,
    },
    Dispatch {
        target: PaneTarget,
        doc_path: String,
        #[arg(default_value = "")]
        headline: String,
        #[arg(long,default_value="safe",value_parser=["safe","auto","queue","cut_in","interrupt"])]
        mode: String,
        #[arg(long, default_value_t = 300)]
        stall_timeout: u64,
        #[arg(long)]
        timeout: Option<u64>,
        #[arg(long, default_value_t = 30)]
        idle_grace: u64,
        /// Preserve this UUID on a transport retry.
        #[arg(long)]
        dispatch_id: Option<Uuid>,
    },
    Reply {
        /// Sender pane, or "-" if the caller has no managed pane.
        target: String,
        #[arg(long)]
        section_id: Option<String>,
        channel_or_path: String,
        status: String,
        #[arg(long, default_value = "")]
        body: String,
        #[arg(long)]
        dispatch_id: Option<String>,
    },
    Channel {
        #[command(subcommand)]
        action: Channel,
    },
}
#[derive(Subcommand)]
enum Channel {
    /// Register an existing document or create it from a complete Markdown task.
    Create {
        doc_path: String,
        #[arg(long)]
        task: Option<String>,
    },
    Read {
        channel: ChannelId,
    },
    Append {
        channel: ChannelId,
        body: String,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        section_id: Option<String>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    // The shim builds its own single-thread runtime and emits the startup
    // handshake on stdout. No tracing or daemon runtime may precede it.
    if matches!(cli.command, Command::Shim) {
        return Ok(axon_mux::run_shim(serde_json::from_reader(
            std::io::stdin().lock(),
        )?)?);
    }
    if let Command::Hook { provider } = cli.command {
        hook::deliver(cli.config, provider);
        return Ok(());
    }
    if let Command::Service(action) = cli.command {
        return service::run(action, cli.config);
    }
    if let Command::Pair { url, name, json } = cli.command {
        let (mut config, _) = axon_mesh::load_config(cli.config.as_deref())?;
        ensure!(!config.auth_token.is_empty(), "pair requires auth_token");
        config.public_url = url
            .unwrap_or(config.public_url)
            .trim()
            .trim_end_matches('/')
            .into();
        ensure!(
            !config.public_url.is_empty(),
            "pair requires public_url or --url"
        );
        axon_proto::config::PeerEntry {
            id: config.node_id.clone(),
            url: config.public_url.clone(),
            quic_addr: String::new(),
        }
        .validate()
        .context("invalid public_url or --url")?;
        // pairing_uri uses the node ID only as the display label.
        if let Some(label) = name {
            let label = label.trim();
            ensure!(!label.is_empty(), "empty --name");
            config.node_id = label.into();
        }
        let uri = config.pairing_uri();
        if json {
            println!(
                "{}",
                json!({"uri": uri, "url": config.public_url, "name": config.node_id})
            );
        } else {
            println!("{uri}");
        }
        return Ok(());
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(run(cli))
}

struct Local(Client);
impl Local {
    async fn request(&self, method: Method, path: &str, data: Value) -> Result<Value> {
        let mut req = self.0.request(method, format!("http://localhost{path}"));
        if !data.is_null() {
            req = req.json(&data);
        }
        Self::response(req.send().await?).await
    }
    async fn response(res: reqwest::Response) -> Result<Value> {
        let status = res.status();
        let body = res.text().await?;
        ensure!(status.is_success(), "{status} {body}");
        Ok(serde_json::from_str(&body)?)
    }
    async fn get(&self, path: &str) -> Result<Value> {
        self.request(Method::GET, path, Value::Null).await
    }
    async fn post(&self, path: &str, body: Value) -> Result<Value> {
        self.request(Method::POST, path, body).await
    }
    async fn create(
        &self,
        c: Create,
        cmd: Option<String>,
        argv: Option<Vec<String>>,
    ) -> Result<PaneKey> {
        let request = json!({
            "session": c.session, "window": c.window, "cwd": cwd(c.cwd)?,
            "command": cmd, "argv": argv
        });
        let pane = self.post("/v1/panes", request).await?;
        Ok(serde_json::from_value(pane["paneKey"].clone())?)
    }
}
fn cwd(dir: Option<String>) -> Result<String> {
    match dir {
        Some(p) => axon_mesh::expand(&p),
        None => Ok(env::current_dir()?.to_str().context("invalid cwd")?.into()),
    }
}
fn rows(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}
fn field<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("-")
}
async fn run(cli: Cli) -> Result<()> {
    use Command::*;
    if let Setup(options) = cli.command {
        return options.run();
    }
    if matches!(cli.command, Daemon) {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .init();
        let (cfg, peers) =
            tokio::task::spawn_blocking(move || axon_mesh::load_config(cli.config.as_deref()))
                .await??;
        let mut term = signal(SignalKind::terminate())?;
        let mut int = signal(SignalKind::interrupt())?;
        return axon_mesh::serve(cfg, peers, None, async move {
            tokio::select! {_=term.recv()=>{},_=int.recv()=>{}}
        })
        .await;
    }
    let socket = match env::var("AXON_SOCK") {
        Ok(sock) if !sock.is_empty() && cli.config.is_none() => sock,
        _ => axon_mesh::load_config(cli.config.as_deref())?.0.unix_socket,
    };
    let api = Local(
        Client::builder()
            .unix_socket(socket.clone())
            .timeout(Duration::from_secs(15))
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
    );
    let node: String = serde_json::from_value(api.get("/internal/node").await?)?;
    let sender = || -> Result<Option<PaneKey>> {
        env::var("AXON_PANE_ID")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|id| Ok(id.parse::<PaneTarget>()?.resolve(&node)?))
            .transpose()
    };
    match cli.command {
        Agent(cmd) => cmd.run(&api, &node).await?,
        Daemon | Shim | Hook { .. } | Setup(_) | Service(_) | Pair { .. } => unreachable!(),
        Peers { json } => {
            let peers = api.get("/v1/peers").await?;
            if json {
                println!("{peers}");
            } else {
                for p in rows(&peers) {
                    println!(
                        "{}\t{}\t{} ms",
                        field(p, "id"),
                        if p["online"] == true {
                            "online"
                        } else {
                            "offline"
                        },
                        p["rttMs"]
                    );
                }
            }
        }
        Panes { host, json } => {
            let mut views = api.get("/v1/panes").await?;
            if let Some(host) = host {
                views
                    .as_array_mut()
                    .context("missing hosts")?
                    .retain(|p| p["nodeId"] == host);
            }
            if json {
                println!("{views}");
            } else {
                for view in rows(&views) {
                    let suffix = if view["snapshotComplete"] == true {
                        ""
                    } else {
                        " (stale)"
                    };
                    for p in rows(&view["snapshot"]["workspace"]["paneInstances"]) {
                        println!(
                            "{}\t{}\t{}{suffix}",
                            field(p, "paneKey"),
                            field(p, "windowId"),
                            field(p, "lifecycleState")
                        );
                    }
                    for s in rows(&view["surfaces"]) {
                        println!(
                            "{}:local:{}{suffix}",
                            field(view, "nodeId"),
                            field(s, "surfaceId")
                        );
                    }
                }
            }
        }
        New { create, cmd } => println!("{}", api.create(create, cmd, None).await?),
        Run { create, cmd } => {
            let key = api.create(create, None, Some(cmd)).await?;
            eprintln!("{key}");
            attach::attach(&socket, key).await?;
        }
        Split {
            pane,
            axis,
            cwd: dir,
            cmd,
        } => {
            let key = pane.resolve(&node)?;
            let cwd = if key.node_id() == node {
                dir.map(|d| axon_mesh::expand(&d)).transpose()?
            } else {
                dir
            };
            let request = json!({"axis":axis, "cwd":cwd, "command":cmd});
            let data = api
                .post(&format!("/internal/cli/panes/{key}/split"), request)
                .await?;
            println!("{}", field(&data, "paneKey"));
        }
        Attach { target } => attach::attach(&socket, target.resolve(&node)?).await?,
        Kill { target } => {
            let report = api
                .request(
                    Method::DELETE,
                    &format!("/internal/cli/panes/{}", target.resolve(&node)?),
                    json!({"killTree":true}),
                )
                .await?;
            ensure!(report["partial"] == false, "incomplete shutdown: {report}");
        }
        Dispatch {
            target,
            doc_path,
            headline,
            mode,
            stall_timeout,
            timeout,
            idle_grace,
            dispatch_id,
        } => {
            let id = dispatch_id.unwrap_or_else(Uuid::new_v4).to_string();
            let req = DispatchRequest {
                dispatch_id: id.clone(),
                target: target.resolve(&node)?,
                round: None,
                channel_id: None,
                doc_path: Some(axon_mesh::expand(&doc_path)?),
                headline,
                delivery_mode: serde_json::from_value(json!(mode))?,
                stall_timeout_sec: stall_timeout,
                max_timeout_sec: timeout,
                idle_grace_sec: idle_grace,
                sender_node_id: node.clone(),
                sender_pane_key: sender()?,
            };
            req.validate()?;
            let receipt = api
                .post("/v1/dispatch", json!(req))
                .await
                .with_context(|| format!("dispatch {id}"))?;
            println!("{receipt}");
        }
        Reply {
            target,
            channel_or_path,
            status,
            body,
            dispatch_id,
            section_id,
        } => {
            let target = if target == "-" {
                None
            } else {
                Some(target.parse::<PaneTarget>()?.resolve(&node)?)
            };
            let mut req = json!({
                "target": target, "senderPaneKey": sender()?,
                "report": {
                    "kind": "report", "heading": "## Report", "dispatchId": dispatch_id,
                    "body": body, "statusLine": status
                }
            });
            if let Some(id) = section_id {
                req["report"]["sectionId"] = json!(id);
            }
            if let Ok(id) = channel_or_path.parse::<ChannelId>() {
                req["channelId"] = json!(id);
            } else {
                req["docPath"] = json!(axon_mesh::expand(&channel_or_path)?);
            }
            println!("{}", api.post("/v1/reply", req).await?);
        }
        Command::Channel { action } => match action {
            self::Channel::Create { doc_path, task } => {
                let meta = api
                    .post(
                        "/v1/channels",
                        json!({"docPath":axon_mesh::expand(&doc_path)?,"task":task}),
                    )
                    .await?;
                println!("{}", field(&meta, "channelId"));
            }
            self::Channel::Read { channel } => {
                let doc = api.get(&format!("/v1/channels/{channel}")).await?;
                print!("{}", doc.as_str().context("invalid document")?);
            }
            self::Channel::Append {
                channel,
                body,
                status,
                section_id,
            } => {
                let (heading, kind) = if status.is_some() {
                    ("## Report", "report")
                } else {
                    ("## Follow-up", "follow_up")
                };
                let id = section_id.unwrap_or_else(|| Uuid::new_v4().to_string());
                let section = json!({
                    "sectionId": id, "heading": heading, "kind": kind,
                    "body": body, "statusLine": status
                });
                api.post(&format!("/v1/channels/{channel}/append"), section)
                    .await?;
                println!("{id}");
            }
        },
    }
    Ok(())
}
