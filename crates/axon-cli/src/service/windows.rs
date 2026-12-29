//! What still runs when the service is gone. Every window has a process of its
//! own, which outlives the daemon, and after it nothing can show or end them.
use anyhow::{Context, Result, ensure};
use axon_mux::{Mux, NativePtyBackend};
use std::{
    env, fs, io,
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const GRACE: Duration = Duration::from_secs(5);

pub(super) fn after_uninstall(config: Option<PathBuf>, end: bool) -> Result<()> {
    let (config, _) = axon_mesh::load_config(config.as_deref())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(finish(
        &config.node_id,
        Path::new(&config.unix_socket),
        end,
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
    agrees: impl FnOnce() -> Result<bool>,
) -> Result<()> {
    let state = socket.parent().context("missing socket directory")?;
    let shims = state.join("shims");
    if !shims.is_dir() {
        return Ok(());
    }
    // A daemon that somebody has started by hand has this lock, and its windows.
    let lock = fs::File::open(state)?;
    // systemctl waits for the end of the one that it stops, launchctl does not.
    let limit = match cfg!(target_os = "macos") {
        true => axon_mesh::END_LIMIT,
        false => Duration::ZERO,
    };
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
