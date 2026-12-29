//! What still runs when the service is gone. Every window has a process of its
//! own, which outlives the daemon, and after it nothing can show or end them.
use anyhow::{Context, Result, ensure};
use axon_mux::{Mux, NativePtyBackend};
use axon_proto::config::NodeConfig;
use std::{
    env, fs, io,
    io::{IsTerminal, Write},
    path::Path,
    time::{Duration, Instant},
};

const GRACE: Duration = Duration::from_secs(5);

/// `ends_later` if the daemon may still be about to end.
pub(super) fn after_uninstall(
    settings: Result<NodeConfig>,
    end: bool,
    ends_later: bool,
) -> Result<()> {
    let config = match settings {
        Ok(config) => config,
        Err(error) if end => {
            return Err(error.context("the service is gone, but no window was looked for"));
        }
        Err(error) => {
            eprintln!(
                "The service is gone. Whether windows still run cannot be told: {error:#}\nTo end them, correct that and run: axon service uninstall --end-windows"
            );
            return Ok(());
        }
    };
    // A little more than the daemon has.
    let limit = match ends_later {
        true => axon_mesh::END_LIMIT + Duration::from_secs(2),
        false => Duration::ZERO,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(finish(
        &config.node_id,
        Path::new(&config.unix_socket),
        end,
        limit,
        || {
            if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
                return Ok(false);
            }
            print!("End them, too? [y/N] ");
            io::stdout().flush()?;
            let mut answer = String::new();
            io::stdin().read_line(&mut answer)?;
            Ok(matches!(
                answer.trim().to_ascii_lowercase().as_str(),
                "y" | "yes"
            ))
        },
    ))
}

async fn finish(
    node: &str,
    socket: &Path,
    end: bool,
    limit: Duration,
    agrees: impl FnOnce() -> Result<bool>,
) -> Result<()> {
    let state = socket.parent().context("missing socket directory")?;
    let shims = state.join("shims");
    if !shims.is_dir() {
        return Ok(());
    }
    // A daemon that somebody has started by hand has this lock, and its windows.
    let lock = fs::File::open(state)?;
    let start = Instant::now();
    let mut is_free = lock.try_lock().is_ok();
    while !is_free && start.elapsed() < limit {
        tokio::time::sleep(Duration::from_millis(100)).await;
        is_free = lock.try_lock().is_ok();
    }
    if !is_free {
        eprintln!("Another Axon still runs here, started without the service. Its windows go on.");
        return Ok(());
    }
    let mux = NativePtyBackend::new(node, &shims, socket, env::current_exe()?)?;
    let live = mux.reconcile_shims().await?.live;
    if live.is_empty() {
        return Ok(());
    }
    let windows = match live.len() {
        1 => "1 window is".to_owned(),
        count => format!("{count} windows are"),
    };
    println!("{windows} still running, with the agents and shells in them.");
    if !end && !agrees()? {
        println!(
            "They go on. To see them again: axon service install. To end them: axon service uninstall --end-windows"
        );
        return Ok(());
    }
    let mut failed = 0;
    for shim in &live {
        let ended = mux.kill_pane_tree(&shim.pane_id, &shim.instance_id, GRACE);
        match ended.await {
            Ok(report) if !report.partial => {}
            Ok(report) => {
                failed += 1;
                eprintln!("{}: still there: {:?}", shim.pane_id, report.remaining);
            }
            Err(error) => {
                failed += 1;
                eprintln!("{}: {error}", shim.pane_id);
            }
        }
    }
    ensure!(
        failed == 0,
        "{failed} of {} windows did not end",
        live.len()
    );
    println!("All of them have ended.");
    Ok(())
}
