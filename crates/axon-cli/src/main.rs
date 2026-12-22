fn main() {
    println!(
        "axon {} — Decentralized Rust Agent Mesh & Dispatch Bus",
        env!("CARGO_PKG_VERSION")
    );
    println!();
    println!("Crates:");
    for name in [
        axon_proto::crate_name(),
        axon_mux::crate_name(),
        axon_providers::crate_name(),
        axon_dispatch::crate_name(),
        axon_mesh::crate_name(),
    ] {
        println!("  - {name}");
    }
}
