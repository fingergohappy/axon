//! How long a key takes to come back while large files are written and read. For
//! a release build on a quiet machine:
//! `cargo test --release -p axon-cli --test mesh typing -- --ignored --nocapture`
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const KEYS: usize = 600;

/// Sorted, in ms.
fn keys(terminal: &mut Terminal) -> Vec<f64> {
    let mut took = Vec::new();
    for n in 0..KEYS {
        let key = [b'a' + (n % 26) as u8];
        let start = Instant::now();
        terminal.send(Payload::Input(key.to_vec()));
        terminal.expect(str::from_utf8(&key).unwrap());
        took.push(start.elapsed().as_secs_f64() * 1000.0);
        sleep(Duration::from_millis(15));
    }
    took.sort_by(f64::total_cmp);
    took
}

/// Begins to look for the most memory again.
fn forget_peak(node: &Node) {
    let pid = node.daemon.as_ref().unwrap().id();
    let _ = fs::write(format!("/proc/{pid}/clear_refs"), "5");
}

/// The most memory, and that of now, in MB. Only on Linux.
fn memory(node: &Node) -> String {
    let pid = node.daemon.as_ref().unwrap().id();
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let of = |key: &str| {
        let line = status.lines().find_map(|line| line.strip_prefix(key));
        line.and_then(|l| l.trim().trim_end_matches(" kB").parse::<u64>().ok())
            .map_or(0, |kb| kb >> 10)
    };
    format!("{} {}", of("VmHWM:"), of("VmRSS:"))
}

#[test]
#[ignore = "a measurement"]
fn typing_goes_on_while_files_are_moved() {
    let root = tempfile::tempdir().unwrap();
    let ports = [free_tcp(), free_tcp()];
    let peers: String = ["alpha", "beta"]
        .iter()
        .zip(&ports)
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let mut near = Node::configure(root.path(), "alpha", ports[0], &peers);
    let mut far = Node::configure(root.path(), "beta", ports[1], &peers);
    near.start();
    far.start();
    let panes = [near.agent(), far.agent()];
    let mut terminals = panes.map(|key| {
        let (terminal, _) = Terminal::open(&near, &key);
        terminal.0.get_ref().set_nodelay(true).unwrap();
        terminal
    });
    let text = "x".repeat(20 << 20);
    // Both nodes at once from as many clients.
    for clients in [0, 1, 4] {
        forget_peak(&near);
        forget_peak(&far);
        let has_ended = AtomicBool::new(false);
        let [moved, refused] = [0, 0].map(AtomicUsize::new);
        std::thread::scope(|scope| {
            for n in 0..clients * 2 {
                let owner = [&near, &far][n % 2];
                let url = format!("http://{}/v1/machines/{}/files", near.addr, owner.id);
                let url = format!("{url}?path={}/large{n}.md", owner.dir.display());
                let (http, text) = (&near.http, &text);
                let (has_ended, moved, refused) = (&has_ended, &moved, &refused);
                scope.spawn(move || {
                    while !has_ended.load(Ordering::Relaxed) {
                        let put = http.put(&url).bearer_auth(TOKEN).body(text.clone());
                        let get = http.get(&url).bearer_auth(TOKEN);
                        for request in [put, get] {
                            let request = request.timeout(Duration::from_secs(60));
                            let answer = request.send().unwrap();
                            let count = match answer.status().as_u16() {
                                200 => moved,
                                503 => refused,
                                other => panic!("{other}"),
                            };
                            answer.bytes().unwrap();
                            count.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
            sleep(Duration::from_secs(1));
            for (terminal, place) in terminals.iter_mut().zip(["near", "far"]) {
                let took = keys(terminal);
                let at = |share: f64| took[((KEYS - 1) as f64 * share) as usize];
                let p95 = at(0.95);
                println!(
                    "{place}: {} clients: p50 {:.2} p95 {p95:.2} p99 {:.2} max {:.2} ms",
                    clients * 2,
                    at(0.5),
                    at(0.99),
                    at(1.0)
                );
            }
            has_ended.store(true, Ordering::Relaxed);
        });
        println!(
            "moved {} files, refused {}, memory (most, now) near {} far {} MB",
            moved.into_inner(),
            refused.into_inner(),
            memory(&near),
            memory(&far)
        );
    }
}

#[test]
#[ignore = "a measurement"]
fn large_files_take_little_memory() {
    let root = tempfile::tempdir().unwrap();
    let ports = [free_tcp(), free_tcp()];
    let peers: String = ["alpha", "beta"]
        .iter()
        .zip(&ports)
        .map(|(id, p)| format!("[[peers]]\nid = \"{id}\"\nurl = \"http://{p}\"\n"))
        .collect();
    let mut near = Node::configure(root.path(), "alpha", ports[0], &peers);
    let mut far = Node::configure(root.path(), "beta", ports[1], &peers);
    near.start();
    far.start();
    let hash = axon_proto::auth::sha256_hex;
    // Each byte of it takes two in a patch.
    let [old, new] = ["\n", "\t"].map(|c| c.repeat(20 << 20));
    let url = format!("http://{}/v1/machines/beta/files", near.addr);
    let path = |n: usize| format!("{}/large{n}.md", far.dir.display());
    for clients in [1, 8] {
        for kind in ["PUT", "GET", "PATCH"] {
            // What is left of the one before goes back meanwhile.
            sleep(Duration::from_secs(12));
            forget_peak(&near);
            forget_peak(&far);
            let before = [&near, &far].map(memory);
            let start = Instant::now();
            let answers: Vec<_> = std::thread::scope(|scope| {
                let clients = (0..clients).map(|n| {
                    let request = match kind {
                        "PATCH" => near.http.patch(&url).json(&json!({
                            "path": path(n), "baseSha256": hash(&old), "sha256": hash(&new),
                            "edits": [{"offset": 0, "length": old.len(), "text": new}],
                        })),
                        "PUT" => near
                            .http
                            .put(format!("{url}?path={}", path(n)))
                            .body(old.clone()),
                        _ => near.http.get(format!("{url}?path={}", path(n))),
                    };
                    let request = request.bearer_auth(TOKEN).timeout(Duration::from_secs(60));
                    scope.spawn(move || {
                        let answer = request.send().unwrap();
                        let status = answer.status().as_u16();
                        answer.bytes().unwrap();
                        status
                    })
                });
                let clients: Vec<_> = clients.collect();
                clients.into_iter().map(|c| c.join().unwrap()).collect()
            });
            println!(
                "{clients} x {kind}: {answers:?} in {:?}, (most, now) gateway {} -> {}, owner {} -> {} MB",
                start.elapsed(),
                before[0],
                memory(&near),
                before[1],
                memory(&far),
            );
        }
    }
}
