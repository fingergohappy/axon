//! Standalone integration entrypoint. The production CLI can use this same
//! stdin contract in its shim subcommand before starting a daemon runtime.
fn main() -> Result<(), axon_mux::MuxError> {
    let config = serde_json::from_reader(std::io::stdin().lock())?;
    axon_mux::run_shim(config)
}
