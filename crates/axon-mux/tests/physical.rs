use axon_mux::{proc::read_start_time, *};
use axon_proto::{
    address::InstanceId,
    term_frame::{ALT_SCREEN, Payload, StreamStatus, Subscribe, TermFrame},
    v2::{GateObservation, GateState, ShimHandshake},
};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(8);
const SHORT: Duration = Duration::from_millis(50);
const TEE: &str = "stty raw -echo; printf READY; exec tee input";
const BIN: &str = env!("CARGO_BIN_EXE_axon-shim-harness");

#[path = "../../axon-cli/tests/common/guard.rs"]
mod guard;

struct Sandbox(guard::TestDir);
impl Sandbox {
    fn new() -> Self {
        Self(guard::TestDir::new(
            tempfile::Builder::new()
                .prefix("mux")
                .tempdir_in(std::env::temp_dir())
                .unwrap(),
        ))
    }
    fn path(&self) -> &Path {
        self.0.path()
    }
    fn backend(&self) -> NativePtyBackend {
        self.with(Path::new(BIN))
    }
    fn with(&self, program: &Path) -> NativePtyBackend {
        NativePtyBackend::new(
            "host",
            self.path().join("s"),
            self.path().join("axon.sock"),
            program,
        )
        .unwrap()
    }
    async fn start(&self, b: &NativePtyBackend, cmd: &str) -> ShimHandshake {
        let mut r = SpawnRequest::new("p", vec!["/bin/sh".into(), "-c".into(), cmd.into()]);
        r.cwd = Some(self.path().to_owned());
        let h = b.spawn_pane(r).await.unwrap();
        captured(b, "READY").await;
        h
    }
    async fn input(&self, want: &[u8]) {
        timeout(WAIT, async {
            while fs::read(self.path().join("input"))
                .unwrap_or_default()
                .len()
                < want.len()
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        sleep(SHORT).await;
        assert_eq!(
            fs::read(self.path().join("input")).unwrap_or_default(),
            want
        );
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        // Run independently of the test runtime even when unwinding a panic.
        let b = self.backend();
        let dir = self.path().join("s");
        let _ = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    if let Ok(r) = b.reconcile_shims().await {
                        for h in r.live {
                            let _ = b.kill_pane_tree(&h.pane_id, &h.instance_id, SHORT).await;
                        }
                    }
                    for _ in 0..200 {
                        if !fs::read_dir(&dir)
                            .unwrap()
                            .flatten()
                            .any(|f| f.path().extension().is_some_and(|e| e == "sock"))
                        {
                            return;
                        }
                        sleep(Duration::from_millis(10)).await;
                    }
                    panic!("shim did not stop")
                })
        })
        .join()
        .map_err(|_| assert!(std::thread::panicking(), "cleanup failed"));
    }
}

async fn captured(b: &NativePtyBackend, expected: &str) -> String {
    timeout(WAIT, async {
        loop {
            let got = b.peek_capture("p", 128, false).await.unwrap();
            if got.contains(expected) {
                return got;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn attach(b: &NativePtyBackend, owner: bool, cols: u16) -> Subscription {
    b.subscribe_stream(
        1,
        Subscribe {
            pane_key: "host:p".parse().unwrap(),
            cols,
            rows: 24,
            is_owner: owner,
            tells_shown: false,
        },
    )
    .await
    .unwrap()
}
async fn next(s: &mut Subscription) -> StreamFrame {
    let p = timeout(WAIT, s.recv()).await.unwrap().unwrap();
    assert_eq!(
        TermFrame::decode(&p.frame.encode().unwrap()).unwrap(),
        p.frame
    );
    p
}
async fn output(s: &mut Subscription, want: &[u8], mut offset: u64) -> u64 {
    let mut bytes = vec![];
    while bytes.len() < want.len() {
        let f = next(s).await;
        let Payload::Output(raw) = f.frame.payload else {
            panic!("unexpected snapshot")
        };
        offset += raw.len() as u64;
        assert_eq!(offset, f.end_offset);
        bytes.extend(raw);
    }
    assert_eq!(bytes, want);
    offset
}

#[tokio::test]
async fn reconnect_and_single_control_generation() {
    let t = Sandbox::new();
    let first = t.backend();
    let h = t.start(&first, TEE).await;
    assert_eq!(
        fs::metadata(t.path().join("s"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(t.path().join("s/p.sock"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    drop(first);
    let second = t.backend();
    let report = second.reconcile_shims().await.unwrap();
    assert!(report.isolated.is_empty(), "{report:?}");
    assert_eq!(report.live[0].child_pid, h.child_pid);
    assert!(report.live[0].control_gen > h.control_gen);
    let stale = attach(&second, true, 80).await;
    let third = t.backend();
    let resumed = third.reconcile_shims().await.unwrap();
    assert_eq!(resumed.live[0].instance_id, h.instance_id);
    assert!(resumed.live[0].control_gen > report.live[0].control_gen);
    assert!(stale.input(&stale.lease().unwrap(), b"bad").await.is_err());
    assert!(
        second
            .send_interrupt("p", InterruptKind::CtrlC)
            .await
            .is_err()
    );
    assert!(
        third
            .kill_pane_tree("p", &InstanceId::fresh(), SHORT)
            .await
            .is_err()
    );
    third.send_interrupt("p", InterruptKind::Esc).await.unwrap();
    t.input(b"\x1b").await;
    assert_eq!(
        third.observe_gate("p").await.unwrap().state,
        GateState::Unknown
    );
}

#[tokio::test]
async fn child_environment_isolated() {
    let t = Sandbox::new();
    let script = t.path().join("wrapper");
    fs::write(&script,format!("#!/bin/sh\nexport TMUX=outer TMUX_PANE=outer SILIGOD_TOKEN=outer SILIGOD_ANY=outer\nexec '{BIN}' \"$@\"\n")).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
    let b = t.with(&script);
    let h = t.start(&b, "env > env.txt; printf READY; exec cat").await;
    let env = fs::read_to_string(t.path().join("env.txt")).unwrap();
    assert!(!env.lines().any(|l| l.starts_with("TMUX=")
        || l.starts_with("TMUX_PANE=")
        || l.starts_with("SILIGOD_")));
    for var in [
        "AXON_PANE_ID=p".into(),
        "AXON_PANE_KEY=host:p".into(),
        format!("AXON_INSTANCE_ID={}", h.instance_id),
        format!("AXON_SOCK={}/axon.sock", t.path().display()),
    ] {
        assert!(env.lines().any(|l| l == var));
    }
}

#[tokio::test]
async fn lease_is_bound_to_subscription_and_generation() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, TEE).await;
    let mut a = attach(&b, true, 90).await;
    let old = a.lease().unwrap();
    let first = next(&mut a).await;
    let mut other = attach(&b, true, 60).await;
    let lease = other.lease().unwrap();
    assert!(lease.lease_gen > old.lease_gen);
    // Both clients use numeric stream 1. Even a copied lease must fail.
    assert!(other.input(&old, b"bad").await.is_err());
    assert!(other.resize_with_lease(&old, 61, 25).await.is_err());
    assert!(a.input(&lease, b"bad").await.is_err());
    let mut viewer = attach(&b, false, 44).await;
    assert_eq!(viewer.ack.lease_granted, Some(false));
    assert_eq!(viewer.ack.lease_gen, None);
    assert!(viewer.input(&old, b"bad").await.is_err());
    assert!(viewer.resize_with_lease(&lease, 44, 24).await.is_err());
    viewer.pause().await.unwrap();
    assert_eq!(viewer.resume().await.unwrap().lease_granted, Some(false));

    // Subscribe and an automatic viewport echo leave both grid and revision intact.
    let rev = first.geometry_rev;
    assert_grid(next(&mut other).await, 90, 24, rev);
    other.resize_with_lease(&lease, 60, 24).await.unwrap();
    assert_grid(snapshot(&b).await, 90, 24, rev);
    // A genuine drag transfers ownership. The former owner's echo cannot undo it.
    other.resize_with_lease(&lease, 99, 25).await.unwrap();
    assert_grid(next(&mut a).await, 99, 25, rev + 1);
    a.resize_with_lease(&old, 90, 24).await.unwrap();
    assert_grid(snapshot(&b).await, 99, 25, rev + 1);

    assert_eq!(other.pause().await.unwrap().lease_gen, None);
    assert!(other.input(&lease, b"stale").await.is_err());
    assert!(other.resize_with_lease(&lease, 50, 10).await.is_err());
    // Handoff itself does not resize. A repeated request by the new owner now applies.
    assert_grid(snapshot(&b).await, 99, 25, rev + 1);
    a.resize_with_lease(&old, 90, 24).await.unwrap();
    assert_grid(next(&mut a).await, 90, 24, rev + 2);
    other.resume().await.unwrap();
    let fresh = other.lease().unwrap();
    assert!(fresh.lease_gen > lease.lease_gen);
    assert!(other.input(&lease, b"stale").await.is_err());
    assert!(other.resize_with_lease(&lease, 50, 10).await.is_err());
    assert_grid(next(&mut other).await, 90, 24, rev + 2);
    other.resize_with_lease(&fresh, 99, 25).await.unwrap();
    assert_grid(snapshot(&b).await, 90, 24, rev + 2);
    drop(a);
    other.resize_with_lease(&fresh, 99, 25).await.unwrap();
    assert_grid(next(&mut other).await, 99, 25, rev + 3);
    other.input(&fresh, b"ok").await.unwrap();
    t.input(b"ok").await;
}

async fn snapshot(b: &NativePtyBackend) -> StreamFrame {
    let mut viewer = attach(b, false, 44).await;
    next(&mut viewer).await
}

fn assert_grid(frame: StreamFrame, cols: u16, rows: u16, rev: u64) {
    let Payload::HydrateSnapshot {
        cols: w, rows: h, ..
    } = frame.frame.payload
    else {
        panic!("expected snapshot");
    };
    assert_eq!((w, h, frame.geometry_rev), (cols, rows, rev));
}

#[tokio::test]
async fn concurrent_interactive_writes_keep_whole_frames() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, "stty raw -echo; printf READY; exec cat >input")
        .await;
    let a = attach(&b, true, 110).await;
    let other = attach(&b, true, 60).await;
    let (one, two) = (a.lease().unwrap(), other.lease().unwrap());
    // Both frames exceed the PTY queue, forcing partial writes.
    let x = vec![b'x'; 64 * 1024];
    let y = vec![b'y'; 64 * 1024];
    let (left, right) = tokio::join!(a.input(&one, &x), other.input(&two, &y));
    left.unwrap();
    right.unwrap();
    let path = t.path().join("input");
    timeout(WAIT, async {
        while fs::metadata(&path).map_or(0, |m| m.len()) < (x.len() + y.len()) as u64 {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    let actual = fs::read(path).unwrap();
    assert!(actual == [&x[..], &y[..]].concat() || actual == [y, x].concat());
}

#[tokio::test]
async fn only_duplicate_terminal_answers_are_suppressed() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, TEE).await;
    let mut a = attach(&b, true, 90).await;
    let other = attach(&b, true, 60).await;
    let (one, two) = (a.lease().unwrap(), other.lease().unwrap());
    let offset = next(&mut a).await.end_offset;
    let queries = b"\x1b[6n\x1b[?6n\x1b[c\x1b[5n\x1b[?u\x1b]11;?\x1b\\";
    let answers = b"\x1b[7;2R\x1b[?7;2R\x1b[?1;2c\x1b[0n\x1b[?3u\x1b]11;rgb:aa/bb/cc\x07";
    a.input(&one, queries).await.unwrap();
    output(&mut a, queries, offset).await;
    a.input(&one, answers).await.unwrap();
    other.input(&two, answers).await.unwrap();
    other.input(&two, b"\x1b[?1;2c").await.unwrap();
    other.input(&two, b"\x1b[1;2R").await.unwrap();
    let keys = "\x1b[A\x03\x1b[200~中文\x1b[201~".as_bytes();
    other.input(&two, keys).await.unwrap();
    let mixed = b"\x1b[7;2Rx";
    other.input(&two, mixed).await.unwrap();
    sleep(Duration::from_millis(550)).await;
    let shift_f3 = b"\x1b[1;2R";
    other.input(&two, shift_f3).await.unwrap();
    t.input(&[&queries[..], answers, keys, mixed, shift_f3].concat())
        .await;
}

#[tokio::test]
async fn control_input_keeps_the_interactive_lease_and_pty_size() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t
        .start(
            &b,
            "stty raw -echo; printf READY; dd bs=1 count=3 of=input 2>/dev/null; \
             stty size > size; exec tee -a input",
        )
        .await;
    let mut owner = attach(&b, true, 113).await;
    let lease = owner.lease().unwrap();
    let before = next(&mut owner).await;
    b.write_control_input("p", &h.instance_id, b"\x1b\x00\xff")
        .await
        .unwrap();
    owner.input(&lease, b"owner").await.unwrap();
    t.input(b"\x1b\x00\xffowner").await;
    assert_eq!(
        fs::read_to_string(t.path().join("size")).unwrap().trim(),
        "24 113"
    );

    let mut other = attach(&b, true, 51).await;
    assert!(other.lease().unwrap().lease_gen > lease.lease_gen);
    let after = next(&mut other).await;
    assert_eq!(after.geometry_rev, before.geometry_rev);
    assert!(matches!(
        after.frame.payload,
        Payload::HydrateSnapshot {
            cols: 113,
            rows: 24,
            ..
        }
    ));
}

#[tokio::test]
async fn control_input_rejects_invalid_bytes_instance_and_controller() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    let id = &h.instance_id;
    assert!(b.write_control_input("p", id, &[]).await.is_err());
    assert!(
        b.write_control_input("p", id, &vec![0; 1 << 20])
            .await
            .is_err()
    );
    assert!(
        b.write_control_input("p", &InstanceId::fresh(), b"wrong")
            .await
            .is_err()
    );
    let new = t.backend();
    let live = new.reconcile_shims().await.unwrap().live;
    assert!(live[0].control_gen > h.control_gen);
    assert!(b.write_control_input("p", id, b"old").await.is_err());
    new.write_control_input("p", id, b"ok").await.unwrap();
    t.input(b"ok").await;
    new.kill_pane_tree("p", id, SHORT).await.unwrap();
    assert!(new.write_control_input("p", id, b"dead").await.is_err());
}

#[tokio::test]
async fn atomic_cuts_and_transparent_output() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, TEE).await;
    let mut a = attach(&b, true, 80).await;
    let lease = a.lease().unwrap();
    let first = next(&mut a).await;
    let mut offset = first.end_offset;
    for (head, tail) in [
        (b"\xe4\xb8".as_slice(), b"\xad".as_slice()),
        (b"\x1b]52;c;secret\x07\x1b[?104", b"9hALT"),
    ] {
        a.input(&lease, head).await.unwrap();
        offset = output(&mut a, head, offset).await;
        let mut viewer = attach(&b, false, 80).await;
        assert!(
            timeout(Duration::from_millis(20), viewer.recv())
                .await
                .is_err()
        );
        a.input(&lease, tail).await.unwrap();
        offset = output(&mut a, tail, offset).await;
        let p = next(&mut viewer).await;
        assert_eq!(p.end_offset, offset);
        let Payload::HydrateSnapshot { raw_bytes, .. } = p.frame.payload else {
            panic!()
        };
        let text = String::from_utf8(raw_bytes).unwrap();
        assert!(text.contains('中'));
        if tail.len() > 1 {
            assert_ne!(p.frame.flags & ALT_SCREEN, 0);
            assert!(text.contains("ALT"));
            assert!(!text.contains("secret"));
        }
        for bytes in [
            b"\x1b".as_slice(),
            b"_Ga=T;AAAA\x1b\\\x1b]8;;url\x07X\x1b]133;A\x07",
        ] {
            a.input(&lease, bytes).await.unwrap();
            output(&mut viewer, bytes, offset).await;
            offset = output(&mut a, bytes, offset).await;
        }
    }
    a.input(&lease, b"\x1b[123;").await.unwrap();
    offset = output(&mut a, b"\x1b[123;", offset).await;
    let mut late = attach(&b, false, 80).await;
    assert_eq!(next(&mut late).await.end_offset, offset);
}

fn gates(h: &ShimHandshake, states: Vec<GateState>) -> impl GateObserver + use<> {
    let id = h.instance_id.clone();
    let mut iter = states.into_iter();
    move || {
        std::future::ready(GateObservation {
            instance_id: id.clone(),
            state: iter.next().unwrap(),
            run_id: None,
            source: "hook".into(),
            observed_at: chrono::Utc::now(),
        })
    }
}

#[tokio::test]
async fn two_write_barriers_and_queued_lease_revocation() {
    use DispatchWriteOutcome::*;
    use GateState::*;
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    let mut a = attach(&b, true, 80).await;
    let id = &h.instance_id;
    for state in [Waiting, Unknown] {
        let out = b
            .inject_dispatch("p", id, "abc", SHORT, &mut gates(&h, vec![state]))
            .await
            .unwrap();
        assert!(matches!(out, ZeroWritten { .. }));
    }
    let stale = b
        .inject_dispatch(
            "p",
            &InstanceId::fresh(),
            "abc",
            SHORT,
            &mut gates(&h, vec![Idle]),
        )
        .await
        .unwrap();
    assert!(matches!(stale, ZeroWritten { .. }));
    t.input(b"").await;
    let out = b
        .inject_dispatch(
            "p",
            id,
            "a\n\x1b[201~b\r\x03",
            SHORT,
            &mut gates(&h, vec![Idle, Waiting]),
        )
        .await
        .unwrap();
    assert!(matches!(out, UnknownPartialWrite { .. }));
    let paste = b"\x1b[200~a\nb\x1b[201~";
    t.input(paste).await;
    let writer = a.writer();
    let old = a.lease().unwrap();
    let mut observer = gates(&h, vec![Idle, Done]);
    let delivery = b.inject_dispatch("p", id, "cd", Duration::from_millis(350), &mut observer);
    let queued = async {
        t.input(&[paste.as_slice(), b"\x1b[200~cd\x1b[201~"].concat())
            .await;
        let (input, resize, _) = tokio::join!(
            writer.input(&old, b"bad"),
            writer.resize_with_lease(&old, 17, 18),
            async {
                sleep(SHORT).await;
                a.pause().await.unwrap();
            }
        );
        assert!(input.is_err() && resize.is_err());
    };
    let (result, _) = tokio::join!(delivery, queued);
    assert_eq!(result.unwrap(), Delivered);
    t.input(&[paste.as_slice(), b"\x1b[200~cd\x1b[201~\r"].concat())
        .await;
    let mut viewer = attach(&b, false, 80).await;
    assert_eq!(next(&mut viewer).await.geometry_rev, 0);
}

#[tokio::test]
async fn no_owner_answers_queries_and_owner_is_transparent() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, "stty raw -echo; printf 'READY\\033[5n'; exec tee input")
        .await;
    t.input(b"\x1b[0n").await;
    let owner = attach(&b, true, 80).await;
    owner
        .input(&owner.lease().unwrap(), b"\x1b[5n")
        .await
        .unwrap();
    t.input(b"\x1b[0n\x1b[5n").await;
}

/// Whoever finds nobody at the socket must find the record.
#[tokio::test]
async fn a_shim_listens_until_its_record_is_there() {
    for _ in 0..20 {
        let t = Sandbox::new();
        let b = t.backend();
        let h = t.start(&b, "printf READY; read line").await;
        drop(b);
        let dir = t.path().join("s");
        let (socket, exit) = (
            dir.join("p.sock"),
            dir.join(format!("p.{}.exit", h.instance_id)),
        );
        assert_eq!(unsafe { libc::kill(h.child_pid as i32, libc::SIGKILL) }, 0);
        timeout(WAIT, async {
            while std::os::unix::net::UnixStream::connect(&socket).is_ok() {
                // A Mac also refuses if too many wait to be accepted.
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(exit.exists());
    }
}

#[tokio::test]
async fn durable_exit_until_matching_ack() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t
        .start(
            &b,
            "stty raw -echo; printf READY; read x; printf FINAL; exit 17",
        )
        .await;
    let a = attach(&b, true, 80).await;
    a.input(&a.lease().unwrap(), b"\n").await.unwrap();
    drop(b);
    let b = t.backend();
    let path = t.path().join(format!("s/p.{}.exit", h.instance_id));
    timeout(WAIT, async {
        while !path.exists() {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    for _ in 0..2 {
        let r = b.reconcile_shims().await.unwrap();
        assert_eq!(r.exits[0].instance_id, h.instance_id);
        assert_eq!(r.exits[0].exit_code, Some(17));
        assert_eq!(r.exits[0].final_offset, 10);
    }
    assert!(b.ack_exit_record("p", &InstanceId::fresh()).await.is_err());
    b.ack_exit_record("p", &h.instance_id).await.unwrap();
    assert!(!path.exists());
    assert!(b.reconcile_shims().await.unwrap().exits.is_empty());
}

#[tokio::test]
async fn a_connected_shim_is_not_asked_again_too_soon_and_its_end_is_noticed() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t
        .start(
            &b,
            "stty raw -echo; printf READY; read x; printf MORE; read x; exit 3",
        )
        .await;
    let long = Duration::from_secs(600);
    let a = attach(&b, true, 80).await;
    let before = b.reconcile_shims().await.unwrap().live[0].output_offset;
    a.input(&a.lease().unwrap(), b"\n").await.unwrap();
    timeout(WAIT, async {
        while b.capture_with_offset("p", 5, false).await.unwrap().1 == before {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    // Whoever takes over the shim makes the last answer worthless.
    let other = t.backend();
    let theirs = other.reconcile_shims_within(long).await.unwrap();
    assert_eq!(theirs.live[0].output_offset, before + 4);
    // The shim answers the other one first, and then hangs up.
    timeout(WAIT, async {
        loop {
            let ours = b.reconcile_shims_within(long).await.unwrap();
            if ours.live[0].control_gen > theirs.live[0].control_gen {
                break;
            }
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    let a = attach(&b, true, 80).await;
    a.input(&a.lease().unwrap(), b"\n").await.unwrap();
    timeout(WAIT, async {
        loop {
            let r = b.reconcile_shims_within(long).await.unwrap();
            if let [exit] = &r.exits[..] {
                assert_eq!(
                    (&exit.instance_id, exit.exit_code),
                    (&h.instance_id, Some(3))
                );
                // It writes this down before it goes.
                if r.live.is_empty() {
                    break;
                }
            }
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn kill_waits_for_nested_pty_processes() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t
        .start(&b, "trap '' TERM HUP; sleep 60 & printf READY; wait")
        .await;
    let tree = b.inspect_pane_processes("p").await.unwrap();
    assert!(tree.len() >= 2);
    let report = b.kill_pane_tree("p", &h.instance_id, SHORT).await.unwrap();
    assert!(!report.partial, "{report:?}");
    for p in tree {
        assert!(read_start_time(p.pid).is_none());
    }
}

const FLOOD: &str = "stty raw -echo; printf READY; read x; dd if=/dev/zero bs=65536 count=40 2>/dev/null; printf FINISHED; exec cat";

#[tokio::test]
async fn lagged_stream_recovers_but_paused_stream_waits() {
    let t = Sandbox::new();
    let mut b = t.backend();
    b.ring_bytes = 32768;
    t.start(&b, FLOOD).await;
    let a = attach(&b, true, 80).await;
    let mut slow = attach(&b, false, 80).await;
    let mut paused = attach(&b, false, 80).await;
    let cut = next(&mut slow).await;
    next(&mut paused).await;
    paused.pause().await.unwrap();
    a.input(&a.lease().unwrap(), b"\n").await.unwrap();
    // The child must complete even though all subscribers have stopped reading.
    captured(&b, "FINISHED").await;
    let end = cut.end_offset + 65536 * 40 + 8;
    let mut last = cut.end_offset;
    let mut recovered = false;
    while last < end {
        let f = next(&mut slow).await;
        if matches!(f.frame.payload, Payload::HydrateSnapshot { .. }) {
            recovered = true;
        }
        last = f.end_offset;
    }
    assert!(recovered);
    assert_eq!(last, end);
    assert!(timeout(SHORT, paused.recv()).await.is_err());
    paused.resume().await.unwrap();
    let latest = next(&mut paused).await;
    assert!(matches!(
        latest.frame.payload,
        Payload::HydrateSnapshot { .. }
    ));
    assert_eq!(latest.end_offset, end);
}

fn rss(pid: u32) -> u64 {
    let out = std::process::Command::new("/bin/ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8(out.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn two_shims_idle_and_full_ring_rss() {
    let t = Sandbox::new();
    let u = Sandbox::new();
    let a = t.backend();
    let b = u.backend();
    let mut samples = vec![];
    for (dir, mux) in [(&t, &a), (&u, &b)] {
        let h = dir.start(mux, FLOOD).await;
        let process = mux.inspect_pane_processes("p").await.unwrap();
        assert_eq!(process[0].pid, h.child_pid);
        let pid = process[0].ppid;
        samples.push((pid, rss(pid)));
        mux.send_interrupt("p", InterruptKind::Esc).await.unwrap();
        let lease = attach(mux, true, 80).await;
        lease.input(&lease.lease().unwrap(), b"\n").await.unwrap();
        drop(lease);
        captured(mux, "FINISHED").await;
        assert!(mux.reconcile_shims().await.unwrap().live[0].output_offset >= 65536 * 40);
    }
    for (pid, idle) in samples {
        eprintln!(
            "shim {pid} idle {idle} KiB, full 2 MiB ring {} KiB",
            rss(pid)
        );
    }
}

#[tokio::test]
async fn incompatible_or_unknown_socket_is_isolated_and_duplicate_spawn_fails() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
    };
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    let path = t.path().join("s/x.sock");
    let fake = UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let mut bad = h.clone();
    bad.pane_id = "x".into();
    bad.min_protocol_version = 2;
    bad.max_protocol_version = 3;
    let serve = async {
        let (mut socket, _) = fake.accept().await.unwrap();
        let bytes = serde_json::to_vec(&bad).unwrap();
        socket.write_u32(bytes.len() as u32).await.unwrap();
        socket.write_all(&bytes).await.unwrap();
        assert!(socket.read_u8().await.is_err());
    };
    let (report, _) = tokio::join!(b.reconcile_shims(), serve);
    let report = report.unwrap();
    assert_eq!(report.isolated.len(), 1);
    assert!(path.exists());
    fs::remove_file(path).unwrap();
    // An incoming incompatible handshake and a replayed generation also
    // leave the active controller intact.
    for incompatible in [true, false] {
        let mut socket = UnixStream::connect(t.path().join("s/p.sock"))
            .await
            .unwrap();
        let mut bytes = vec![0; socket.read_u32().await.unwrap() as usize];
        socket.read_exact(&mut bytes).await.unwrap();
        let mut hello: ShimHandshake = serde_json::from_slice(&bytes).unwrap();
        if incompatible {
            hello.min_protocol_version = axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION + 1;
            hello.max_protocol_version = axon_proto::v2::SHIM_PROTOCOL_MAX_VERSION + 1;
            hello.control_gen += 1;
        }
        let packet = serde_json::to_vec(&serde_json::json!({"Control":hello})).unwrap();
        socket.write_u32(packet.len() as u32).await.unwrap();
        socket.write_all(&packet).await.unwrap();
        assert!(socket.read_u8().await.is_err());
    }
    for name in ["p", "../p"] {
        assert!(
            b.spawn_pane(SpawnRequest::new(name, vec!["/bin/false".into()]))
                .await
                .is_err()
        );
    }
    assert_eq!(read_start_time(h.child_pid), Some(h.child_start_time));
    b.send_interrupt("p", InterruptKind::CtrlC).await.unwrap();
    t.input(b"\x03").await;
}

#[tokio::test]
async fn natural_exit_also_reaps_hup_resistant_job() {
    let t = Sandbox::new();
    let b = t.backend();
    let h=t.start(&b,"stty raw -echo; trap '' HUP TERM; sleep 30 & echo $! > job; printf READY; read x; exit 13").await;
    let job = fs::read_to_string(t.path().join("job"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let stream = attach(&b, true, 80).await;
    stream.input(&stream.lease().unwrap(), b"\n").await.unwrap();
    let path = t.path().join(format!("s/p.{}.exit", h.instance_id));
    timeout(WAIT, async {
        while !path.exists() {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    assert!(read_start_time(job).is_none());
    let exits = b.reconcile_shims().await.unwrap().exits;
    assert_eq!(exits[0].exit_code, Some(13));
}

#[tokio::test]
async fn takeover_between_paste_and_submit_revokes_the_whole_queue() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    let a = attach(&b, true, 80).await;
    let lease = a.lease().unwrap();
    let mut observer = gates(&h, vec![GateState::Idle, GateState::Idle]);
    let delivery = b.inject_dispatch(
        "p",
        &h.instance_id,
        "doc",
        Duration::from_secs(2),
        &mut observer,
    );
    let new = t.backend();
    let takeover = async {
        t.input(b"\x1b[200~doc\x1b[201~").await;
        let (input, control, report) = tokio::join!(
            a.input(&lease, b"stale"),
            b.write_control_input("p", &h.instance_id, b"stale control"),
            async {
                sleep(SHORT).await;
                new.reconcile_shims().await.unwrap()
            }
        );
        assert!(input.is_err());
        assert!(control.is_err());
        assert_eq!(report.live.len(), 1);
    };
    let (outcome, ()) = tokio::join!(delivery, takeover);
    assert!(matches!(
        outcome.unwrap(),
        DispatchWriteOutcome::UnknownPartialWrite { .. }
    ));
    let owner = attach(&new, true, 80).await;
    owner.input(&owner.lease().unwrap(), b"new").await.unwrap();
    t.input(b"\x1b[200~doc\x1b[201~new").await;
}

#[tokio::test]
async fn dropped_stream_does_not_authorize_detached_writer() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, TEE).await;
    let stream = attach(&b, true, 80).await;
    let lease = stream.lease().unwrap();
    let writer = stream.writer();
    drop(stream);
    assert!(writer.input(&lease, b"stale").await.is_err());
    assert!(writer.resize_with_lease(&lease, 10, 5).await.is_err());
    t.input(&[]).await;
}

#[tokio::test]
async fn short_lived_child_keeps_final_watermark() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = b
        .spawn_pane(SpawnRequest::new(
            "p",
            vec!["/bin/sh".into(), "-c".into(), "printf done; exit 3".into()],
        ))
        .await
        .unwrap();
    let path = t.path().join(format!("s/p.{}.exit", h.instance_id));
    timeout(WAIT, async {
        while !path.exists() {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    let exits = b.reconcile_shims().await.unwrap().exits;
    assert_eq!(exits[0].exit_code, Some(3));
    assert_eq!(exits[0].final_offset, 4);
}

#[tokio::test]
async fn reconcile_refreshes_watermark_without_revoking_lease_or_dispatch() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    let mut stream = attach(&b, true, 80).await;
    let lease = stream.lease().unwrap();
    let mut end = next(&mut stream).await.end_offset;
    stream.input(&lease, b"probe").await.unwrap();
    end = output(&mut stream, b"probe", end).await;
    let report = b.reconcile_shims().await.unwrap();
    assert!(report.isolated.is_empty());
    assert_eq!(report.live[0].control_gen, h.control_gen);
    assert_eq!(report.live[0].output_offset, end);

    // Probe from both barriers while dispatch owns the pane write queue.
    let mut observer = || async {
        let report = b.reconcile_shims().await.unwrap();
        assert_eq!(report.live[0].control_gen, h.control_gen);
        GateObservation {
            state: GateState::Idle,
            ..b.observe_gate("p").await.unwrap()
        }
    };
    assert_eq!(
        b.inject_dispatch("p", &h.instance_id, "doc", SHORT, &mut observer)
            .await
            .unwrap(),
        DispatchWriteOutcome::Delivered
    );
    stream.input(&lease, b"after").await.unwrap();
    output(&mut stream, b"\x1b[200~doc\x1b[201~\rafter", end).await;
}

#[tokio::test]
async fn snapshot_deadline_does_not_cancel_shared_csi() {
    let t = Sandbox::new();
    let b = t.backend();
    t.start(&b, TEE).await;
    let mut owner = attach(&b, true, 80).await;
    let lease = owner.lease().unwrap();
    let begin = next(&mut owner).await.end_offset;
    owner.input(&lease, b"\x1b[31").await.unwrap();
    let cut = output(&mut owner, b"\x1b[31", begin).await;
    let mut late = attach(&b, false, 80).await;
    let partial = next(&mut late).await;
    assert!(matches!(
        partial.frame.payload,
        Payload::HydrateSnapshot { .. }
    ));
    assert_eq!(partial.end_offset, cut);
    owner.input(&lease, b"mHello").await.unwrap();
    output(&mut owner, b"mHello", cut).await;
    let mut fresh = attach(&b, false, 80).await;
    let Payload::HydrateSnapshot { raw_bytes, .. } = next(&mut fresh).await.frame.payload else {
        panic!()
    };
    let mut vt = vt100::Parser::new(24, 80, 0);
    vt.process(&raw_bytes);
    assert_eq!(vt.screen().contents(), "READYHello");
    for col in 5..10 {
        assert_eq!(
            vt.screen().cell(0, col).unwrap().fgcolor(),
            vt100::Color::Idx(1)
        );
    }
}

#[tokio::test]
async fn final_output_precedes_exited_and_stale_control_is_removed() {
    let t = Sandbox::new();
    let b = t.backend();
    let h=t.start(&b,"stty raw -echo; printf READY; read x; dd if=/dev/zero bs=1024 count=32 2>/dev/null; printf FINAL; exit 9").await;
    let mut owner = attach(&b, true, 80).await;
    let mut viewer = attach(&b, false, 80).await;
    let mut paused = attach(&b, false, 80).await;
    let cut = next(&mut owner).await.end_offset;
    assert_eq!(next(&mut viewer).await.end_offset, cut);
    next(&mut paused).await;
    paused.pause().await.unwrap();
    owner.input(&owner.lease().unwrap(), b"\n").await.unwrap();
    let mut tail = vec![0; 32768];
    tail.extend(b"FINAL");
    for (stream, active) in [
        (&mut owner, true),
        (&mut viewer, true),
        (&mut paused, false),
    ] {
        if active {
            output(stream, &tail, cut).await;
        }
        let p = next(stream).await;
        assert_eq!(p.end_offset, cut + tail.len() as u64);
        let Payload::StreamState(state) = p.frame.payload else {
            panic!()
        };
        assert_eq!(state.state, StreamStatus::Exited);
        assert_eq!(state.pane_key.unwrap().to_string(), "host:p");
        assert_eq!(state.instance_id.as_ref(), Some(&h.instance_id));
        assert!(state.reason.is_some());
        assert!(stream.lease().is_none());
    }
    timeout(WAIT, async {
        while t.path().join("s/p.sock").exists() {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    let report = b.reconcile_shims().await.unwrap();
    assert!(report.live.is_empty());
    assert_eq!(report.exits[0].final_offset, cut + tail.len() as u64);
    assert!(b.observe_gate("p").await.is_err());
}

#[tokio::test]
async fn service_term_fallback_and_startup_pipe_eof() {
    use std::process::Stdio;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for term in [None, Some(""), Some("dumb"), Some("screen-256color")] {
        let t = Sandbox::new();
        let b = t.backend();
        let request = SpawnRequest::new(
            "p",
            vec![
                "/bin/sh".into(),
                "-c".into(),
                "printf 'READY:%s' \"$TERM\"; exec cat".into(),
            ],
        );
        let cfg = ShimConfig {
            request,
            runtime_dir: t.path().join("s"),
            node_id: "host".into(),
            axon_sock: t.path().join("axon.sock"),
            ring_bytes: 32768,
        };
        let mut cmd = tokio::process::Command::new(BIN);
        cmd.env_remove("TERM");
        if let Some(value) = term {
            cmd.env("TERM", value);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(&cfg).unwrap())
            .await
            .unwrap();
        let mut bytes = Vec::new();
        timeout(WAIT, child.stdout.take().unwrap().read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let hello: ShimHandshake = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(hello.instance_id, cfg.request.instance_id);
        assert!(child.try_wait().unwrap().is_none());
        assert_eq!(b.reconcile_shims().await.unwrap().live.len(), 1);
        let expected = if term == Some("screen-256color") {
            "screen-256color"
        } else {
            "xterm-256color"
        };
        assert_eq!(captured(&b, "READY").await, format!("READY:{expected}"));
        b.kill_pane_tree("p", &hello.instance_id, SHORT)
            .await
            .unwrap();
        assert!(
            timeout(WAIT, child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
}

#[tokio::test]
async fn blocked_output_does_not_hold_exit_record_hostage() {
    let t = Sandbox::new();
    let b = t.backend();
    let h=t.start(&b,"stty raw -echo; printf READY; read x; dd if=/dev/zero bs=65536 count=40 2>/dev/null; printf FINAL").await;
    let mut slow = attach(&b, true, 80).await;
    let cut = next(&mut slow).await.end_offset;
    slow.input(&slow.lease().unwrap(), b"\n").await.unwrap();
    // Leave the output socket full. The exit record must still be published
    // while the connection exists, with the complete raw PTY watermark.
    timeout(WAIT, async {
        while t.path().join("s/p.sock").exists() {
            sleep(SHORT).await;
        }
    })
    .await
    .unwrap();
    let report = b.reconcile_shims().await.unwrap();
    assert_eq!(report.exits[0].instance_id, h.instance_id);
    assert_eq!(report.exits[0].final_offset, cut + 40 * 65536 + 5);
    drop(slow);
}

#[tokio::test]
async fn multiline_prompt_preserves_newlines_and_tabs_and_blocks_paste_breakout() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;
    assert!(b.supports_multiline_paste("p"));
    let mut gate = gates(&h, vec![GateState::Idle, GateState::Idle]);
    let payload = "```rust\r\nfn main() {\n\tprintln!(\"hi\");\x1b[201~evil\r\n}\n```";
    let outcome = b
        .inject_dispatch("p", &h.instance_id, payload, SHORT, &mut gate)
        .await
        .unwrap();
    assert_eq!(outcome, DispatchWriteOutcome::Delivered);
    let expected = b"\x1b[200~```rust\nfn main() {\n\tprintln!(\"hi\");evil\n}\n```\x1b[201~\r";
    t.input(expected).await;
}

#[tokio::test]
async fn a_snapshot_tells_the_modes_that_an_old_shim_does_not_report() {
    let t = Sandbox::new();
    let b = t.backend();
    // It draws what it receives.
    let h = t.start(&b, TEE).await;
    for (i, (draw, paste, cursor)) in [
        ("", false, true),
        ("\x1b[?2004h", true, true),
        ("\x1b[?25l", true, false),
        ("\x1b[?1049h", true, false),
        ("\x1b[?25h", true, true),
        ("\x1b[?2004l", false, true),
    ]
    .into_iter()
    .enumerate()
    {
        let text = format!("{draw}step{i}");
        b.write_control_input("p", &h.instance_id, text.as_bytes())
            .await
            .unwrap();
        captured(&b, &format!("step{i}")).await;
        let modes = b.terminal_modes("p").await.unwrap();
        let found = (modes.bracketed_paste, modes.cursor_shown);
        assert_eq!(found, (paste, cursor), "{draw:?}");
        let reported = b.inspect_pane_processes("p").await.unwrap()[0].modes;
        assert_eq!(reported, Some(modes), "{draw:?}");
    }
    // It has taken nothing away from a client that writes.
    let owner = attach(&b, true, 80).await;
    b.terminal_modes("p").await.unwrap();
    owner.input(&owner.lease().unwrap(), b"x").await.unwrap();
    b.kill_pane_tree("p", &h.instance_id, SHORT).await.unwrap();
    assert!(b.terminal_modes("p").await.is_err());
}

#[tokio::test]
async fn legacy_v1_shim_negotiates_v1_and_disables_multiline_paste() {
    use std::os::unix::process::CommandExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let t = Sandbox::new();
    let b = t.backend();
    let h = t.start(&b, TEE).await;

    // Spawn a real direct child with its own process group so `probe_or_attach`
    // verifies `ppid == peer_cred.pid()` and `pgid == child_pid`.
    let mut dummy = std::process::Command::new("/bin/sleep");
    dummy.arg("30");
    // SAFETY: pre_exec calls async-signal-safe setpgid(0, 0) in child before exec.
    unsafe {
        dummy.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut dummy_child = dummy.spawn().unwrap();
    let dummy_pid = dummy_child.id();
    let dummy_start = read_start_time(dummy_pid).unwrap();

    let path = t.path().join("s/v1.sock");
    let fake = tokio::net::UnixListener::bind(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let mut legacy = h.clone();
    legacy.pane_id = "v1".into();
    legacy.instance_id = "inst-v1".parse().unwrap();
    legacy.child_pid = dummy_pid;
    legacy.child_start_time = dummy_start;
    legacy.min_protocol_version = axon_proto::v2::SHIM_PROTOCOL_VERSION;
    legacy.max_protocol_version = axon_proto::v2::SHIM_PROTOCOL_VERSION;
    legacy.control_gen = 0;

    let serve = tokio::spawn(async move {
        let (mut socket, _) = fake.accept().await.unwrap();
        let bytes = serde_json::to_vec(&legacy).unwrap();
        socket.write_u32(bytes.len() as u32).await.unwrap();
        socket.write_all(&bytes).await.unwrap();
        let len = socket.read_u32().await.unwrap() as usize;
        let mut req_bytes = vec![0u8; len];
        socket.read_exact(&mut req_bytes).await.unwrap();
        let req: serde_json::Value = serde_json::from_slice(&req_bytes).unwrap();
        assert_eq!(req["Control"]["maxProtocolVersion"], 1);
        let token = serde_json::to_vec(&uuid::Uuid::new_v4()).unwrap();
        socket.write_u32(token.len() as u32).await.unwrap();
        socket.write_all(&token).await.unwrap();
        let _ = socket.read_u8().await;
    });

    let report = b.reconcile_shims().await.unwrap();
    assert!(
        report.live.iter().any(|x| x.pane_id == "v1"),
        "expected v1 shim in report.live: {report:?}"
    );
    assert!(b.supports_multiline_paste("p"));
    assert!(!b.supports_multiline_paste("v1"));
    #[cfg(target_os = "linux")]
    {
        // It hears of none of this: `fake` takes only one connection.
        let rows = b.inspect_pane_processes("v1").await.unwrap();
        assert_eq!((rows[0].pid, &*rows[0].args), (dummy_pid, "/bin/sleep 30"));
        assert_eq!(rows[0].modes, None);
        let rows = b.inspect_pane_processes("p").await.unwrap();
        assert_eq!(rows[0].tty_raw, Some(true));
        assert!(rows[0].modes.is_some());
    }

    b.kill_pane_tree("p", &h.instance_id, SHORT).await.unwrap();
    serve.abort();
    let _ = dummy_child.kill();
    let _ = dummy_child.wait();
    let _ = fs::remove_file(path);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn subreaper_reaps_adopted_orphans_without_stealing_root_exit_status() {
    use std::time::Instant;
    let t = Sandbox::new();
    let b = t.backend();
    // Double-fork a short-lived orphan that gets reparented to the shim (subreaper),
    // record its PID, then keep the root shell alive until we kill it.
    let h = t
        .start(
            &b,
            "(sh -c 'sleep 0.05 & echo $! > orphan.pid' &) ; printf READY; sleep 30",
        )
        .await;
    let orphan_file = t.path().join("orphan.pid");
    let deadline = Instant::now() + WAIT;
    let orphan_pid: u32 = loop {
        if let Ok(s) = fs::read_to_string(&orphan_file)
            && let Ok(pid) = s.trim().parse::<u32>()
        {
            break pid;
        }
        assert!(Instant::now() < deadline, "orphan.pid not written");
        sleep(Duration::from_millis(20)).await;
    };

    // Wait for the orphan to exit AND be reaped by the shim (no `/proc/<orphan_pid>` zombie).
    let deadline = Instant::now() + WAIT;
    loop {
        if !Path::new(&format!("/proc/{orphan_pid}")).exists() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "adopted orphan {orphan_pid} remained a zombie under shim"
        );
        sleep(Duration::from_millis(25)).await;
    }

    // Root process exit / kill_pane_tree still reports root_wait_status intact.
    let report = b.kill_pane_tree("p", &h.instance_id, SHORT).await.unwrap();
    assert!(report.root_wait_status.is_some());
}

/// How long it takes until nothing is left of these processes.
#[cfg(target_os = "linux")]
async fn gone_after(pids: &[u32]) -> Duration {
    let start = std::time::Instant::now();
    timeout(WAIT, async {
        while pids
            .iter()
            .any(|pid| Path::new(&format!("/proc/{pid}")).exists())
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    start.elapsed()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn orphans_that_end_together_are_all_waited_for_at_once() {
    let t = Sandbox::new();
    let b = t.backend();
    // They all end when the pipe closes, so most of their signals are lost.
    let cmd = "mkfifo gate
        for i in $(seq 40); do (sh -c 'echo $$ >> pids; read x < gate' &); done
        while [ $(wc -l < pids) -lt 40 ]; do sleep 0.02; done
        printf READY; read x; exec 9<> gate; exec 9>&-; sleep 30";
    let h = t.start(&b, cmd).await;
    let pids = fs::read_to_string(t.path().join("pids")).unwrap();
    let pids: Vec<u32> = pids.lines().map(|l| l.parse().unwrap()).collect();
    assert_eq!(pids.len(), 40);
    b.write_control_input("p", &h.instance_id, b"\r")
        .await
        .unwrap();
    // Less than the time between two looks without a signal.
    let time = gone_after(&pids).await;
    assert!(time < Duration::from_millis(1500), "{time:?}");
    b.kill_pane_tree("p", &h.instance_id, SHORT).await.unwrap();
}

#[tokio::test]
async fn an_end_is_noticed_at_once_and_a_quiet_shim_sleeps() {
    let t = Sandbox::new();
    let b = t.backend();
    let h = t
        .start(&b, "printf READY; read x; printf LAST; exit 7")
        .await;
    // Not right after a look without a signal, which comes every 3 seconds.
    sleep(Duration::from_millis(300)).await;
    #[cfg(target_os = "linux")]
    {
        let stat = fs::read_to_string(format!("/proc/{}/stat", h.child_pid)).unwrap();
        let shim = stat.rsplit(") ").next().unwrap().split(' ').nth(1).unwrap();
        let switches = || {
            let status = fs::read_to_string(format!("/proc/{shim}/status")).unwrap();
            let line = status.lines().find(|l| l.starts_with("voluntary_ctxt"));
            let count = line.unwrap().split_whitespace().last().unwrap();
            count.parse::<u32>().unwrap()
        };
        let before = switches();
        sleep(Duration::from_secs(1)).await;
        assert!(switches() - before < 6, "it wakes up for nothing");
    }
    let mut stream = attach(&b, false, 80).await;
    b.write_control_input("p", &h.instance_id, b"\r")
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let mut last = Vec::new();
    loop {
        match next(&mut stream).await.frame.payload {
            Payload::Output(bytes) => last.extend_from_slice(&bytes),
            Payload::StreamState(state) if state.state != StreamStatus::Connected => break,
            _ => {}
        }
    }
    assert!(start.elapsed() < Duration::from_millis(1500));
    assert!(String::from_utf8_lossy(&last).contains("LAST"));
    let exited = timeout(WAIT, async {
        loop {
            if let Some(record) = b.reconcile_shims().await.unwrap().exits.pop() {
                return record;
            }
            sleep(SHORT).await;
        }
    });
    assert_eq!(exited.await.unwrap().exit_code, Some(7));
}
