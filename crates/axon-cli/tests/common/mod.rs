use std::net::{SocketAddr, TcpStream};

/// Not one that the system chooses: it could give the same to somebody else
/// before the daemon takes it. Asks by connecting, because a process that
/// another test starts at that moment can inherit a listener and keep the port.
pub fn free_tcp() -> SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    loop {
        let n = std::process::id() * 100 + NEXT.fetch_add(1, Ordering::Relaxed);
        let addr = SocketAddr::from(([127, 0, 0, 1], 20_000 + (n % 12_000) as u16));
        if TcpStream::connect(addr).is_err() {
            return addr;
        }
    }
}
