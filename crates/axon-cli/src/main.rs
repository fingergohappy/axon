// First, so that its macros reach every module below.
#[macro_use]
mod output;

mod agent;
mod approval;
mod attach;
mod client;
mod history;
mod hook;
mod mac;
mod pair;
mod search;
mod service;
mod setup;
mod target;
mod template;
mod update;
mod worker;
mod wrap;

use anyhow::{Context, Result, ensure};
use axon_proto::{
    address::{ChannelId, PaneKey, PaneTarget},
    v2::DispatchRequest,
};
use clap::{Args, Parser, Subcommand};
use client::{ApiClient, resolve_endpoint};
use reqwest::Method;
use serde_json::{Value, json};
use std::{env, path::PathBuf};
use target::{
    filter_topology_host, format_panes_table, format_topology_tree, resolve_pane_target,
    resolve_session_target,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::oneshot,
};
use uuid::Uuid;

#[derive(Parser)]
#[command(version = axon_mesh::update::version(), about = "Native PTY host and peer dispatch")]
struct Cli {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// Direct remote daemon URL (e.g. https://host:7420), or pairing URL for `pair`. Also reads AXON_URL.
    #[arg(long, global = true)]
    url: Option<String>,
    /// Bearer token for direct remote daemon mode (also reads AXON_TOKEN).
    #[arg(long, global = true)]
    token: Option<String>,
    /// Optional QUIC UDP address (host:port) for direct remote attach (also reads AXON_QUIC_ADDR).
    #[arg(long, global = true)]
    quic_addr: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Clone)]
pub(crate) struct Create {
    /// Target host node ID (defaults to the connected daemon).
    #[arg(long)]
    pub(crate) host: Option<String>,
    #[arg(long)]
    pub(crate) session: Option<String>,
    #[arg(long)]
    pub(crate) window: Option<String>,
    #[arg(long)]
    pub(crate) cwd: Option<String>,
    /// Pane display name.
    #[arg(long)]
    pub(crate) name: Option<String>,
    /// Parent pane key or target (defaults to $AXON_PANE_KEY when running inside an Axon pane).
    #[arg(long)]
    pub(crate) parent: Option<String>,
    /// Do not inherit parentPaneKey from the current Axon pane environment.
    #[arg(long, alias = "no-parent", conflicts_with = "parent")]
    pub(crate) standalone: bool,
}

#[derive(Args)]
struct RenamePane {
    /// Target pane (exact key, unique prefix, or [host:]session/window).
    target: String,
    /// New pane display name.
    new_name: Option<String>,
    /// Clear the custom pane name.
    #[arg(long)]
    clear: bool,
}

impl RenamePane {
    fn is_pane_rename(&self) -> bool {
        self.new_name.is_some() || self.clear
    }

    fn patch(&self) -> Value {
        json!({"displayName": self.new_name.as_deref().unwrap_or_default()})
    }

    async fn run(&self, api: &ApiClient, node: &str) -> Result<()> {
        let key = resolve_target(api, node, &self.target).await?;
        let data = api
            .control_request(Method::PATCH, &format!("/panes/{key}"), self.patch())
            .await?;
        println!("{}", data["displayName"].as_str().unwrap_or_default());
        Ok(())
    }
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
    /// Replace Axon by its newest version. Windows and agents go on.
    Update(update::Options),
    /// Connect a phone: print a link with the token of this machine, in a terminal
    /// also as a QR code. Keep this output private.
    Pair(pair::Pair),
    /// Forward a provider hook from stdin over the private daemon socket.
    Hook {
        #[arg(long,value_parser=["agy","claude","codex","pi","opencode"])]
        provider: String,
        /// Wait for a message to the agent of this pane and print it.
        #[arg(long)]
        wait: bool,
        /// Also take what the user has written, and tell it apart.
        #[arg(long, requires = "wait")]
        json: bool,
    },
    /// Install or remove agent hooks without contacting the daemon.
    Setup(setup::Setup),
    /// Print the shell hook that reports typed command names. Add `eval "$(axon shell-init zsh)"` to ~/.zshrc.
    ShellInit {
        #[arg(value_parser=["zsh"])]
        shell: String,
    },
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
    /// Show the Host -> Session -> Window -> Pane hierarchy as a tree.
    Tree {
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Search pane metadata, terminal output and agent conversations across hosts.
    #[command(alias = "search")]
    Grep(search::Grep),
    /// Browse recent agent sessions or search their history across hosts.
    History(history::History),
    /// Create a pane on the local or a remote --host node.
    New {
        #[command(flatten)]
        create: Create,
        #[arg(long)]
        cmd: Option<String>,
    },
    /// Create a pane on the local or a remote --host node and attach to it.
    Run {
        #[command(flatten)]
        create: Create,
        /// Detach key sequence (e.g. ctrl-], ctrl-\, ctrl-q, none). Default: Ctrl+].
        #[arg(long, default_value = "ctrl-]")]
        detach_key: String,
        #[arg(required = true, trailing_var_arg = true)]
        cmd: Vec<String>,
    },
    /// Create and attach to a pane, inferring names from tmux or the working directory.
    Wrap(wrap::Wrap),
    /// Split an existing pane horizontally or vertically.
    Split {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        pane: String,
        #[arg(long,value_parser=["horizontal","vertical"],default_value="horizontal")]
        axis: String,
        #[arg(long)]
        cwd: Option<String>,
        #[arg(long)]
        cmd: Option<String>,
        /// Parent pane key or target (defaults to $AXON_PANE_KEY when running inside an Axon pane).
        #[arg(long)]
        parent: Option<String>,
        /// Do not inherit parentPaneKey from the current Axon pane environment.
        #[arg(long, alias = "no-parent", conflicts_with = "parent")]
        standalone: bool,
    },
    /// Attach interactively to a pane (default detach key: Ctrl+], customize with --detach-key).
    Attach {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Observe output without sending input or resizing the pane.
        #[arg(long)]
        read_only: bool,
        /// Detach key sequence (e.g. ctrl-], ctrl-\, ctrl-q, none). Default: Ctrl+].
        #[arg(long, default_value = "ctrl-]")]
        detach_key: String,
    },
    /// Kill a pane or headless worker and its process tree.
    Kill {
        /// Target pane (exact key, unique prefix, or [host:]session/window) or headless worker.
        target: String,
    },
    /// Read recent terminal output from a pane without taking the interactive lease, or the steps of a headless worker.
    Peek {
        /// Target pane (exact key, unique prefix, or [host:]session/window) or headless worker.
        target: String,
        /// Number of lines to capture (1..=2000).
        #[arg(long, default_value_t = 40)]
        lines: usize,
        /// Preserve ANSI escape sequences.
        #[arg(long)]
        ansi: bool,
    },
    /// Send an interrupt key (esc or ctrl_c, default: esc) to a pane.
    Interrupt {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Interrupt signal kind: esc (default) or ctrl_c.
        #[arg(long, default_value = "esc", value_parser = ["esc", "ctrl_c"])]
        kind: String,
    },
    /// End the process of an unused agent to free its memory. Its window and conversation stay.
    ///
    /// It goes on where it was when its window is opened or a message arrives.
    /// An agent that works, waits for an answer or has unsent text stays awake.
    #[command(group(clap::ArgGroup::new("what").args(["target", "auto"]).required(true)))]
    Sleep {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: Option<String>,
        /// Do that by itself after so long without use, e.g. 2h, 8h, 1d or 3d. `off`: never.
        #[arg(long, value_name = "TIME|off", value_parser = unused_for)]
        auto: Option<Unused>,
        /// The machine that --auto is for (default: this one).
        #[arg(long, requires = "auto")]
        host: Option<String>,
    },
    /// Start a sleeping agent again with its conversation.
    Wake {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Although its environment has changed. The refusal names the code of the change.
        #[arg(long, value_name = "CODE")]
        despite: Option<String>,
    },
    /// Move a split pane to a new or existing window without stopping it.
    MovePane {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Move beside this pane's window instead of opening a new one (same host).
        #[arg(long, conflicts_with = "window")]
        to: Option<String>,
        /// Name of the new window (default: the pane's name, then the old window's name).
        #[arg(long)]
        window: Option<String>,
    },
    /// Set or clear a pane's display name (alias for rename).
    #[command(override_usage = "axon rename-pane [OPTIONS] <TARGET> <NEW_NAME|--clear>")]
    #[command(group(clap::ArgGroup::new("change").args(["new_name", "clear"]).required(true)))]
    RenamePane(RenamePane),
    /// Rename a workspace session (accepts --host <node> <session> or <host>:<session>).
    RenameSession {
        /// Host node ID (optional if <SESSION> uses <host>:<session> form).
        #[arg(long)]
        host: Option<String>,
        /// Session ID or unique session name (optionally prefixed with <host>:).
        session: String,
        /// New session display name.
        new_name: String,
    },
    /// Rename the workspace window containing a pane.
    RenameWindow {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// New window name.
        new_name: String,
    },
    /// Enable or disable opt-in Agent persistence for a pane across reboots.
    Persist {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Disable persistence for this pane.
        #[arg(long)]
        off: bool,
        /// Output raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// List or restore persisted Agents across hosts.
    Restore {
        /// Restrict restore to a single host node ID.
        #[arg(long)]
        host: Option<String>,
        /// List persisted Agents instead of triggering restore.
        #[arg(long)]
        list: bool,
        /// Output raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// List or resolve quarantined (`unknown` / `in_flight`) deliveries blocking a pane.
    Queue {
        #[command(subcommand)]
        action: QueueAction,
    },
    /// List and edit templates: a command with a first prompt, kept per host.
    #[command(subcommand)]
    Template(template::Action),
    /// Start a template in a new window and print its pane key.
    Start(template::Start),
    /// Run an agent without a terminal, one process per turn.
    #[command(subcommand)]
    Worker(worker::Action),
    /// Decide about what an agent asks for while it works on your task.
    #[command(subcommand)]
    Approval(approval::Action),
    /// See and operate the desktop of a Mac, through the Nekox app there.
    Mac(mac::Mac),
    /// Send a task document to a pane, or the next turn to a headless worker.
    Dispatch {
        /// Target pane (exact key, unique prefix, or [host:]session/window) or headless worker.
        target: String,
        doc_path: String,
        #[arg(default_value = "")]
        headline: String,
        /// safe (same as auto): at once if the input box is empty, also during a
        /// turn if the agent keeps such messages. queue: after the turn.
        /// cut_in: during any turn. interrupt: the same, as only the user stops a turn.
        #[arg(long,default_value="safe",value_parser=["safe","auto","queue","cut_in","interrupt"])]
        mode: String,
        /// Report the target after this many seconds without output.
        #[arg(long, default_value_t = 300)]
        stall_timeout: u64,
        /// Report the target after this many seconds in total. A headless worker is also ended.
        #[arg(long)]
        timeout: Option<u64>,
        #[arg(long, default_value_t = 30)]
        idle_grace: u64,
        /// Preserve this UUID on a transport retry.
        #[arg(long)]
        dispatch_id: Option<Uuid>,
    },
    Reply {
        /// Sender pane (exact key, unique prefix, or [host:]session/window), or "-" if unmanaged.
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
enum QueueAction {
    /// List quarantined (`unknown` / `in_flight`) items blocking a pane.
    List {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Output raw JSON response.
        #[arg(long)]
        json: bool,
    },
    /// Resolve quarantined deliveries on a pane as delivered or discarded.
    #[command(group(clap::ArgGroup::new("resolution").args(["delivered", "discard"]).required(true)))]
    #[command(group(clap::ArgGroup::new("selector").args(["item_id", "dispatch_id", "all"]).required(true)))]
    Resolve {
        /// Target pane (exact key, unique prefix, or [host:]session/window).
        target: String,
        /// Mark matching quarantined item(s) as delivered.
        #[arg(long)]
        delivered: bool,
        /// Discard matching quarantined item(s) without claiming delivery.
        #[arg(long)]
        discard: bool,
        /// Resolve a specific delivery_queue item ID.
        #[arg(long)]
        item_id: Option<i64>,
        /// Resolve a specific dispatch ID (or watchdog alert for that dispatch).
        #[arg(long)]
        dispatch_id: Option<String>,
        /// Narrow resolution to a specific watchdog alert kind (e.g. processExited).
        #[arg(long)]
        alert_kind: Option<String>,
        /// Resolve all quarantined items/alerts on this pane.
        #[arg(long)]
        all: bool,
        /// Output raw JSON response.
        #[arg(long)]
        json: bool,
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
    /// Adopt external on-disk edits to a channel document so pending replies can proceed.
    Accept {
        /// Channel ID (`<owner>/<id>`) or local document path.
        target: String,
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
    if let Command::Hook {
        provider,
        wait,
        json,
    } = cli.command
    {
        if wait {
            std::process::exit(hook::wait(cli.config, provider, json));
        }
        hook::deliver(cli.config, provider);
        return Ok(());
    }
    if let Command::Service(action) = cli.command {
        let _lock = match action {
            service::Action::Status => None,
            _ => update::keep_out(cli.config.as_deref())?,
        };
        return service::run(action, cli.config);
    }
    if let Command::Update(options) = cli.command {
        return options.run(cli.config);
    }
    if let Command::Pair(options) = cli.command {
        return options.run(cli.config, cli.url);
    }
    let is_daemon = matches!(cli.command, Command::Daemon);
    if is_daemon {
        axon_mesh::heap::limit_arenas();
        axon_mesh::heap::watch()?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .on_thread_start(axon_mesh::priority::thread_started)
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(cli));
    if is_daemon {
        // To drop it would wait for a thread that hangs, for ever.
        runtime.shutdown_timeout(axon_mesh::LAST_THREADS);
    }
    result
}

/// Resolves when the daemon is asked to stop. From then on it has a fixed time,
/// even if its own runtime hangs: this has a thread of its own.
fn asked_to_stop() -> Result<oneshot::Receiver<()>> {
    let (tell, told) = oneshot::channel();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    let (mut term, mut int) = {
        let _context = runtime.enter();
        (
            signal(SignalKind::terminate())?,
            signal(SignalKind::interrupt())?,
        )
    };
    let wait = move || {
        runtime.block_on(async {
            tokio::select! {_=term.recv()=>{},_=int.recv()=>{}}
        });
        let _ = tell.send(());
        std::thread::sleep(axon_mesh::END_LIMIT);
        // SAFETY: neither has preconditions. The first ends the process, too, for
        // the log may be what hangs.
        unsafe { libc::alarm(1) };
        tracing::error!("the daemon did not end in time and is stopped now");
        unsafe { libc::_exit(1) }
    };
    std::thread::Builder::new()
        .name("signals".into())
        .spawn(wait)?;
    Ok(told)
}

fn rows(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

/// Seconds without use. None: never.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Unused(Option<i64>);

fn unused_for(raw: &str) -> Result<Unused, String> {
    if raw == "off" {
        return Ok(Unused(None));
    }
    let at = raw.char_indices().next_back().map_or(0, |(at, _)| at);
    let (count, unit) = raw.split_at(at);
    let unit = match unit {
        "m" => 60,
        "h" => 3600,
        "d" => 24 * 3600,
        _ => return Err("expected a time such as 30m, 8h or 3d, or off".into()),
    };
    let count = count
        .parse::<i64>()
        .ok()
        .filter(|n| (1..=10_000).contains(n));
    let count = count.ok_or("expected a time such as 30m, 8h or 3d, or off")?;
    Ok(Unused(Some(count * unit)))
}

fn field<'a>(v: &'a Value, key: &str) -> &'a str {
    v[key].as_str().unwrap_or("-")
}

async fn resolve_target(api: &ApiClient, node: &str, raw: &str) -> Result<PaneKey> {
    // Workers have no pane and therefore no place in the topology.
    if let Some(key) = worker::resolve(api, raw).await? {
        return Ok(key);
    }
    let topo = api.topology().await?;
    resolve_pane_target(raw, node, &topo).map_err(|error| {
        if worker::parts(raw).is_some() {
            anyhow::anyhow!("{error}, and no headless worker (see axon worker list)")
        } else {
            error
        }
    })
}

async fn run(cli: Cli) -> Result<()> {
    use Command::*;
    if let Setup(options) = cli.command {
        return options.run();
    }
    if let ShellInit { .. } = cli.command {
        print!("{}", include_str!("shell_init.zsh"));
        return Ok(());
    }
    if matches!(cli.command, Daemon) {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .init();
        let (cfg, peers) = tokio::task::spawn_blocking(move || {
            service::write_default_config(cli.config.as_deref());
            axon_mesh::load_config(cli.config.as_deref())
        })
        .await??;
        axon_mesh::language::settle(cfg.language).await;
        update::ensure_whole(cfg.db_path.as_ref())?;
        tokio::task::spawn_blocking(update::introduce_daemon).await?;
        let stop = asked_to_stop()?;
        update::settle_later(cfg.db_path.clone().into());
        tokio::spawn(setup::keep_installed(cfg.db_path.clone().into()));
        return axon_mesh::serve(cfg, peers, None, async move {
            let _ = stop.await;
        })
        .await;
    }

    hook::introduce(cli.config.clone()).await;
    if let Wrap(options) = &cli.command
        && let Err(err) = options.check_nested(env::var_os("AXON_PANE_ID").as_deref())
    {
        if options.allows_local_fallback(cli.url.is_some()) {
            return Err(options.exec_fallback(&err));
        }
        return Err(err);
    }
    let api = match resolve_endpoint(
        cli.url.as_deref(),
        cli.token.as_deref(),
        cli.quic_addr.as_deref(),
        cli.config.as_deref(),
    )
    .and_then(ApiClient::new)
    {
        Ok(api) => api,
        Err(err) => {
            if let Wrap(options) = &cli.command
                && options.allows_local_fallback(cli.url.is_some())
            {
                return Err(options.exec_fallback(&err));
            }
            return Err(err);
        }
    };
    if let Grep(options) = cli.command {
        return options.run(&api).await;
    }
    if let History(options) = cli.command {
        return options.run(&api).await;
    }
    if let Mac(options) = cli.command {
        return options.run(&api).await;
    }
    if let Wrap(options) = cli.command {
        return options.run_with_client(&api).await;
    }
    let node = api.node_id().await?;
    let sender = || -> Result<Option<PaneKey>> {
        // A headless worker has no pane ID: provider hooks must not take it
        // for a pane.
        if let Some(key) = env::var("AXON_PANE_KEY")
            .ok()
            .and_then(|key| key.parse::<PaneKey>().ok())
            .filter(PaneKey::is_worker)
        {
            return Ok(Some(key));
        }
        env::var("AXON_PANE_ID")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|id| Ok(id.parse::<PaneTarget>()?.resolve(&node)?))
            .transpose()
    };

    match cli.command {
        Agent(cmd) => cmd.run(&api, &node).await?,
        Daemon
        | Shim
        | Hook { .. }
        | Setup(_)
        | ShellInit { .. }
        | Service(_)
        | Update(_)
        | Pair(_)
        | Grep(_)
        | History(_)
        | Mac(_) => {
            unreachable!()
        }
        Peers { json } => {
            let peers = api.get("/v1/peers").await?;
            if json {
                println!("{peers}");
            } else {
                for p in rows(&peers) {
                    let is_online = p["online"] == true;
                    let state = if is_online { "online" } else { "offline" };
                    let id = field(p, "id");
                    let error = p["error"].as_str().filter(|e| !is_online && !e.is_empty());
                    let error = error.map(|error| format!("\t{error}"));
                    let error = error.unwrap_or_default();
                    println!("{id}\t{state}\t{} ms{error}", p["rttMs"]);
                }
                for problem in api.listener_problems().await {
                    eprintln!("warning: {problem}");
                }
            }
        }
        Panes { host, json } => {
            if json {
                let mut views = api.get("/v1/panes").await?;
                if let Some(host) = host {
                    views
                        .as_array_mut()
                        .context("missing hosts")?
                        .retain(|p| p["nodeId"] == host);
                }
                println!("{views}");
            } else {
                let topo = api.topology().await?;
                let home = env::var("HOME").ok();
                println!(
                    "{}",
                    format_panes_table(&topo, host.as_deref(), home.as_deref())
                );
            }
        }
        Tree { host, json } => {
            let topo = api.topology().await?;
            if json {
                let filtered = filter_topology_host(&topo, host.as_deref());
                println!("{}", serde_json::to_string_pretty(&filtered)?);
            } else {
                let home = env::var("HOME").ok();
                println!(
                    "{}",
                    format_topology_tree(&topo, host.as_deref(), home.as_deref())
                );
            }
        }
        New { create, cmd } => {
            let program = cmd.clone();
            let is_local = client::target_host(&node, create.host.as_deref())? == node;
            let created = api.create(&node, create, cmd, None).await;
            let program = program.as_deref().unwrap_or_default();
            if let Err(error) = &created
                && let Some(client::NamePatchFailed(key)) = error.downcast_ref()
            {
                // Perhaps there is nothing left to name.
                api.check_start(&node, key).await?;
            }
            let key = created.map_err(|error| api.explain_start(error, program, is_local))?;
            if !program.is_empty() {
                api.check_start(&node, &key).await?;
            }
            println!("{key}");
        }
        Run {
            create,
            detach_key,
            cmd,
        } => {
            let detach = attach::parse_detach_key(&detach_key)?;
            let program = cmd[0].clone();
            let is_local = client::target_host(&node, create.host.as_deref())? == node;
            let created = api.create(&node, create, None, Some(cmd)).await;
            let key = created.map_err(|error| api.explain_start(error, &program, is_local))?;
            eprintln!("{key}");
            attach::attach(&api.attach_endpoint(), key, detach, false).await?;
        }
        Wrap(_) => unreachable!("handled above"),
        Split {
            pane,
            axis,
            cwd: dir,
            cmd,
            parent,
            standalone,
        } => {
            let key = resolve_target(&api, &node, &pane).await?;
            let parent_key = api
                .resolve_parent(&node, parent.as_deref(), standalone, None)
                .await?;
            let cwd = if key.node_id() == node && !api.is_remote() {
                dir.map(|d| axon_mesh::expand(&d)).transpose()?
            } else {
                dir
            };
            let mut request = json!({"axis":axis, "cwd":cwd, "command":cmd});
            if let Some(parent_key) = parent_key {
                request["parentPaneKey"] = json!(parent_key);
            }
            let data = api
                .control_request(Method::POST, &format!("/panes/{key}/split"), request)
                .await?;
            println!("{}", field(&data, "paneKey"));
        }
        Attach {
            target,
            detach_key,
            read_only,
        } => {
            let detach = attach::parse_detach_key(&detach_key)?;
            let key = resolve_target(&api, &node, &target).await?;
            attach::attach(&api.attach_endpoint(), key, detach, read_only).await?;
        }
        Kill { target } => {
            let key = resolve_target(&api, &node, &target).await?;
            let report = api
                .control_request(
                    Method::DELETE,
                    &format!("/panes/{key}"),
                    json!({"killTree":true}),
                )
                .await?;
            ensure!(report["partial"] == false, "incomplete shutdown: {report}");
        }
        Peek {
            target,
            lines,
            ansi,
        } => {
            ensure!((1..=2000).contains(&lines), "--lines must be in 1..=2000");
            let key = resolve_target(&api, &node, &target).await?;
            let ansi_flag = u8::from(ansi);
            let data = api
                .control_request(
                    Method::GET,
                    &format!("/panes/{key}/peek?lines={lines}&ansi={ansi_flag}"),
                    Value::Null,
                )
                .await?;
            let text = data["text"].as_str().context("missing peek text")?;
            print!("{text}");
            if !text.is_empty() && !text.ends_with('\n') {
                println!();
            }
        }
        MovePane { target, to, window } => {
            let topo = api.topology().await?;
            let key = resolve_pane_target(&target, &node, &topo)?;
            let window_id = to
                .map(|raw| -> Result<String> {
                    let to = resolve_pane_target(&raw, &node, &topo)?;
                    if to.node_id() != key.node_id() {
                        anyhow::bail!("a pane cannot move to another host");
                    }
                    topo.panes
                        .iter()
                        .find(|p| p.key == to)
                        .map(|p| p.window_id.clone())
                        .context("destination window not found")
                })
                .transpose()?;
            let data = api
                .control_request(
                    Method::POST,
                    &format!("/panes/{key}/window"),
                    json!(axon_proto::topology::MovePaneRequest {
                        window_id,
                        window_name: window,
                    }),
                )
                .await?;
            println!("{}", field(&data, "windowName"));
        }
        Interrupt { target, kind } => {
            let key = resolve_target(&api, &node, &target).await?;
            api.control_request(
                Method::POST,
                &format!("/panes/{key}/interrupt"),
                json!({"kind": kind}),
            )
            .await?;
        }
        Sleep { target, auto, host } => {
            if let Some(Unused(after)) = auto {
                let host = host.unwrap_or(node);
                let path = format!("/machines/{host}/sleep");
                let body = json!({"after": after});
                api.control_request(Method::POST, &path, body).await?;
            } else if let Some(target) = target {
                let key = resolve_target(&api, &node, &target).await?;
                let path = format!("/panes/{key}/sleep");
                api.control_request(Method::POST, &path, json!({})).await?;
            }
        }
        Wake { target, despite } => {
            let key = resolve_target(&api, &node, &target).await?;
            let path = format!("/panes/{key}/wake");
            let body = json!({"despite": despite});
            let data = api.control_request(Method::POST, &path, body).await?;
            if data["sleep"] == "failed" {
                let why = field(&data, "error");
                match data["change"]["code"].as_str() {
                    Some(code) => anyhow::bail!(
                        "it does not wake up: {why}. To wake it all the same: axon wake {key} --despite {code}"
                    ),
                    None => anyhow::bail!("it does not wake up: {why}"),
                }
            }
        }
        RenamePane(options) => options.run(&api, &node).await?,
        RenameSession {
            host,
            session,
            new_name,
        } => {
            let topo = api.topology().await?;
            let (host, session_id) =
                resolve_session_target(host.as_deref(), &session, &node, &topo)?;
            let data = api
                .control_request(
                    Method::PATCH,
                    &format!("/machines/{host}/sessions/{session_id}"),
                    json!({"name": new_name}),
                )
                .await?;
            println!("{}", field(&data, "name"));
        }
        RenameWindow { target, new_name } => {
            let key = resolve_target(&api, &node, &target).await?;
            let data = api
                .control_request(
                    Method::PATCH,
                    &format!("/panes/{key}"),
                    json!({"windowName": new_name}),
                )
                .await?;
            println!("{}", field(&data, "windowName"));
        }
        Persist { target, off, json } => {
            let key = resolve_target(&api, &node, &target).await?;
            let data = api
                .control_request(
                    Method::PATCH,
                    &format!("/panes/{key}"),
                    json!({"persisted": !off}),
                )
                .await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&data)?);
            } else {
                let state = if data["persisted"].as_bool().unwrap_or(false) {
                    "persisted"
                } else {
                    "not persisted"
                };
                println!("{key}\t{state}");
            }
            if data["hasConversation"] == false {
                eprintln!(
                    "It has no conversation yet. Axon can bring it back after a restart only \
                     once it has begun its first turn."
                );
            }
        }
        Restore { host, list, json } => {
            if list {
                let data = api
                    .control_request(Method::GET, "/persisted", Value::Null)
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&data)?);
                } else {
                    let agents = data["agents"].as_array().cloned().unwrap_or_default();
                    if agents.is_empty() {
                        println!("No persisted agents.");
                    } else {
                        println!(
                            "{:<10} {:<16} {:<20} {:<16} {:<8} {:<24} CWD",
                            "HOST", "STATE", "SESSION/WINDOW", "NAME", "AGENT", "SESSION_ID"
                        );
                        for a in agents {
                            let host_id = field(&a, "hostId");
                            let st = field(&a, "state");
                            let sw =
                                format!("{}/{}", field(&a, "sessionName"), field(&a, "windowName"));
                            let name = {
                                let d = field(&a, "displayName");
                                if d.is_empty() { "-" } else { d }
                            };
                            let prov = field(&a, "provider");
                            let sid = {
                                let s = field(&a, "nativeSessionId");
                                if s.is_empty() { "(pending)" } else { s }
                            };
                            let cwd = field(&a, "cwd");
                            println!(
                                "{:<10} {:<16} {:<20} {:<16} {:<8} {:<24} {}",
                                host_id, st, sw, name, prov, sid, cwd
                            );
                            if let Some(err) = a["restoreError"].as_str().filter(|s| !s.is_empty())
                            {
                                println!("  error: {err}");
                            }
                        }
                    }
                }
            } else {
                let payload = match host {
                    Some(h) => json!({"host": h}),
                    None => json!({}),
                };
                let data = api
                    .control_request(Method::POST, "/restore", payload)
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&data)?);
                } else {
                    let restored = data["restored"].as_array().map_or(0, Vec::len);
                    let skipped = data["skipped"].as_u64().unwrap_or(0);
                    let failed = data["failed"].as_u64().unwrap_or(0);
                    println!("restored={restored} skipped={skipped} failed={failed}");
                    if let Some(keys) = data["restored"].as_array() {
                        for k in keys {
                            if let Some(s) = k.as_str() {
                                println!("  {s}");
                            }
                        }
                    }
                    if let Some(failures) = data["failures"].as_array() {
                        for f in failures {
                            let pane = field(f, "paneKey");
                            let reason = field(f, "reason");
                            if !pane.is_empty() || !reason.is_empty() {
                                println!("  FAILED {pane}: {reason}");
                            }
                        }
                    }
                }
            }
        }
        Command::Queue { action } => match action {
            QueueAction::List { target, json } => {
                let key = resolve_target(&api, &node, &target).await?;
                let data = api
                    .control_request(
                        Method::GET,
                        &format!("/panes/{key}/queue/unknown"),
                        Value::Null,
                    )
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&data)?);
                } else {
                    let items = data["items"].as_array().cloned().unwrap_or_default();
                    if items.is_empty() {
                        println!("No quarantined items on {key}.");
                    } else {
                        println!(
                            "{:<10} {:<8} {:<38} DETAIL",
                            "KIND", "ITEM_ID", "DISPATCH_ID"
                        );
                        for item in items {
                            let kind = field(&item, "kind");
                            let item_id = item["itemId"]
                                .as_i64()
                                .map_or_else(|| "-".into(), |v| v.to_string());
                            let dispatch_id = {
                                let d = field(&item, "dispatchId");
                                if d.is_empty() { "-" } else { d }
                            };
                            let detail = item["headline"]
                                .as_str()
                                .or_else(|| item["text"].as_str())
                                .or_else(|| item["alertKind"].as_str())
                                .unwrap_or("");
                            println!("{:<10} {:<8} {:<38} {}", kind, item_id, dispatch_id, detail);
                        }
                    }
                }
            }
            QueueAction::Resolve {
                target,
                delivered,
                discard: _,
                item_id,
                dispatch_id,
                alert_kind,
                all,
                json,
            } => {
                let key = resolve_target(&api, &node, &target).await?;
                let mut body = json!({
                    "action": if delivered { "delivered" } else { "discard" },
                    "all": all,
                });
                if let Some(id) = item_id {
                    body["itemId"] = json!(id);
                }
                if let Some(id) = dispatch_id {
                    body["dispatchId"] = json!(id);
                }
                if let Some(kind) = alert_kind {
                    body["alertKind"] = json!(kind);
                }
                let data = api
                    .control_request(Method::POST, &format!("/panes/{key}/queue/resolve"), body)
                    .await?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&data)?);
                } else {
                    println!(
                        "pane={} resolved={} remaining={}",
                        key,
                        data["resolved"].as_u64().unwrap_or(0),
                        data["remaining"].as_u64().unwrap_or(0)
                    );
                }
            }
        },
        Template(action) => action.run(&api, &node).await?,
        Start(options) => options.run(&api, &node, sender()?).await?,
        Worker(action) => action.run(&api, &node, sender()?).await?,
        Approval(action) => action.run(&api).await?,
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
            let key = resolve_target(&api, &node, &target).await?;
            let req = DispatchRequest {
                dispatch_id: id.clone(),
                target: key,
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
                Some(resolve_target(&api, &node, &target).await?)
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
            self::Channel::Accept { target } => {
                let meta = if let Ok(channel) = target.parse::<ChannelId>() {
                    api.post(&format!("/v1/channels/{channel}/accept"), json!({}))
                        .await?
                } else {
                    api.post(
                        "/v1/channels/accept",
                        json!({"docPath": axon_mesh::expand(&target)?}),
                    )
                    .await?
                };
                println!("{}", field(&meta, "channelId"));
            }
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_time_without_use_is_read() {
        for (raw, after) in [("off", None), ("2h", Some(7200)), ("3d", Some(259_200))] {
            assert_eq!(unused_for(raw), Ok(Unused(after)), "{raw}");
        }
        for raw in ["", "h", "0h", "-1h", "8", "8 h", "1w", "天"] {
            assert!(unused_for(raw).is_err(), "{raw:?}");
        }
        let parse = |args: &[&str]| Cli::try_parse_from([&["axon", "sleep"], args].concat());
        assert!(parse(&["window"]).is_ok() && parse(&["--auto", "1d", "--host", "b"]).is_ok());
        assert!(parse(&[]).is_err() && parse(&["window", "--auto", "1d"]).is_err());
    }

    #[test]
    fn rename_pane_help_shows_target_before_name_or_clear() {
        let Err(help) = Cli::try_parse_from(["axon", "rename-pane", "--help"]) else {
            panic!("expected rename-pane help");
        };
        assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(
            help.to_string()
                .contains("Usage: axon rename-pane [OPTIONS] <TARGET> <NEW_NAME|--clear>"),
            "{help}"
        );
    }

    #[test]
    fn rename_and_alias_patch_only_the_display_name() {
        for command in ["rename", "rename-pane"] {
            for (arg, expected) in [("测试 · build", "测试 · build"), ("--clear", "")] {
                let cli = Cli::try_parse_from(["axon", command, "mini:p-123", arg]).unwrap();
                let (Command::RenamePane(options)
                | Command::Agent(agent::Action::Rename {
                    rename: options, ..
                })) = cli.command
                else {
                    panic!("expected rename");
                };
                assert!(options.is_pane_rename());
                assert_eq!(options.target, "mini:p-123");
                assert_eq!(options.patch(), json!({"displayName": expected}));
            }
        }
    }

    #[test]
    fn rename_preserves_the_agent_syntax_and_rejects_mixed_arguments() {
        for args in [
            vec![],
            vec!["--task", "v2", "--pane", "mini:p-123", "--json"],
        ] {
            let cli =
                Cli::try_parse_from(["axon", "rename", "ship"].into_iter().chain(args)).unwrap();
            let Command::Agent(agent::Action::Rename { rename, .. }) = cli.command else {
                panic!("expected Nekox rename");
            };
            assert!(!rename.is_pane_rename());
            assert_eq!(rename.target, "ship");
        }
        assert!(Cli::try_parse_from(["axon", "rename-pane", "p-123"]).is_err());
        for command in ["rename", "rename-pane"] {
            assert!(Cli::try_parse_from(["axon", command, "p-123", "demo", "--clear"]).is_err());
        }
        for arg in ["demo", "--clear"] {
            assert!(Cli::try_parse_from(["axon", "rename", "p-123", arg, "--task", "v2"]).is_err());
            assert!(
                Cli::try_parse_from(["axon", "rename", "p-123", arg, "--pane", "p-456"]).is_err()
            );
            assert!(Cli::try_parse_from(["axon", "rename", "p-123", arg, "--json"]).is_err());
        }
    }

    #[test]
    fn queue_cli_validates_resolution_and_selector_groups() {
        assert!(Cli::try_parse_from(["axon", "queue", "list", "mini:p-1"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "axon",
                "queue",
                "resolve",
                "mini:p-1",
                "--delivered",
                "--all"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "axon",
                "queue",
                "resolve",
                "mini:p-1",
                "--discard",
                "--dispatch-id",
                "d-1"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["axon", "queue", "resolve", "mini:p-1", "--all"]).is_err());
        assert!(
            Cli::try_parse_from([
                "axon",
                "queue",
                "resolve",
                "mini:p-1",
                "--delivered",
                "--discard",
                "--all"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["axon", "queue", "resolve", "mini:p-1", "--discard"]).is_err()
        );
    }

    #[test]
    fn join_cli_accepts_pin_flag() {
        let cli = Cli::try_parse_from(["axon", "join", "--name", "demo", "--pin"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Agent(agent::Action::Join {
                pin: true,
                name: Some(ref n),
                ..
            }) if n == "demo"
        ));
    }
}
