//! The daemon as a real service of systemd, under a name of its own.
use super::*;

fn systemctl(args: &[&str]) -> bool {
    let mut command = Command::new("systemctl");
    let output = command.arg("--user").args(args).output();
    output.is_ok_and(|o| o.status.success())
}

/// Stops the daemon. Its panes stay, and are for the node to end.
struct Unit(String);

impl Drop for Unit {
    fn drop(&mut self) {
        systemctl(&["stop", &format!("{}.service", self.0)]);
    }
}

impl Unit {
    /// `kind` tells the units of the tests apart. Programs in `bin` go first.
    fn start(node: &Node, kind: &str, bin: Option<&Path>) -> Self {
        let name = format!("axon-test-{kind}-{}", std::process::id());
        let path = env::var("PATH").unwrap();
        let path = match bin {
            Some(bin) => format!("{}:{path}", bin.display()),
            None => path,
        };
        let mut command = Command::new("systemd-run");
        command
            .args(["--user", "--quiet", "--collect", "--unit", &name])
            .args(["-p", "KillMode=process", "-p", "StandardError=null"])
            .arg(format!("--working-directory={}", node.dir.display()))
            .arg(format!("--setenv=HOME={}", node.dir.display()))
            .arg("--setenv=SHELL=/bin/sh")
            .arg(format!("--setenv=PATH={path}"))
            // In the order that `axon service install` writes.
            .args([AXON, "--config", "config.toml", "daemon"]);
        assert!(command.status().unwrap().success());
        let unit = Self(name);
        unit.wait(node);
        unit
    }

    fn wait(&self, node: &Node) {
        eventually("the daemon", || {
            let url = format!("http://{}/v1/health", node.addr);
            let answer = node.http.get(url).send();
            answer.is_ok_and(|r| r.status().is_success())
        });
    }

    fn restart(&self, node: &Node) {
        let before = self.daemon();
        assert!(systemctl(&["restart", &self.service()]));
        assert_ne!(self.daemon(), before);
        self.wait(node);
    }

    fn daemon(&self) -> u32 {
        let mut command = Command::new("systemctl");
        command.args(["--user", "show", "-P", "MainPID", &self.service()]);
        let output = command.output().unwrap().stdout;
        String::from_utf8(output).unwrap().trim().parse().unwrap()
    }

    fn service(&self) -> String {
        format!("{}.service", self.0)
    }

    fn scope(&self) -> String {
        format!("{}-commands.scope", self.0)
    }

    /// A pane with an agent and a command that it has started.
    fn pane(&self, node: &Node, seconds: u32) -> (PaneKey, u32, u32) {
        let command = format!("sleep {seconds} & exec ./codex");
        let key: PaneKey = node.cli(None, &["new", "--cmd", &command]).parse().unwrap();
        let agent = node.pane(&key).1;
        let find = || {
            let children = fs::read_to_string(format!("/proc/{agent}/task/{agent}/children"));
            let mut pids: Vec<u32> = children
                .unwrap_or_default()
                .split_whitespace()
                .map(|pid| pid.parse().unwrap())
                .collect();
            pids.retain(|pid| name(*pid) == "sleep");
            pids.pop()
        };
        eventually("the command", || find().is_some());
        (key, agent, find().unwrap())
    }
}

fn name(pid: u32) -> String {
    let name = fs::read_to_string(format!("/proc/{pid}/comm")).unwrap_or_default();
    name.trim().to_owned()
}

/// The last part of the control group.
fn group(pid: u32) -> String {
    let group = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
    group.trim().rsplit('/').next().unwrap().to_owned()
}

/// Of the first thread, or of all.
fn slices(pid: u32) -> Vec<u64> {
    let threads = fs::read_dir(format!("/proc/{pid}/task")).unwrap();
    let slice = |thread: u32| {
        let mut found = [0u64; 6];
        // SAFETY: the kernel writes no more than the 48 bytes that there are.
        let done = unsafe {
            libc::syscall(
                libc::SYS_sched_getattr,
                thread,
                found.as_mut_ptr(),
                48u32,
                0u32,
            )
        };
        (done == 0).then_some(found[3])
    };
    threads
        .filter_map(|t| slice(t.ok()?.file_name().to_str()?.parse().ok()?))
        .collect()
}

const SHORT: u64 = 100_000;

/// The control group of a process.
fn path_of(pid: u32) -> PathBuf {
    let cgroup = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    Path::new("/sys/fs/cgroup").join(cgroup.trim().trim_start_matches("0::/"))
}

fn weight(group: &Path) -> String {
    let weight = fs::read_to_string(group.join("cpu.weight")).unwrap();
    weight.trim().to_owned()
}

fn has_systemd() -> bool {
    let has_systemd = Path::new("/sys/fs/cgroup/cgroup.controllers").exists()
        && systemctl(&["show", "-P", "Version"]);
    if !has_systemd {
        eprintln!("no systemd for this user, skipping");
    }
    has_systemd
}

/// systemd refuses to make a group for the commands.
#[test]
fn what_cannot_be_done_for_the_commands_is_undone_for_the_terminals() {
    if !has_systemd() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let bin = root.path().join("bin");
    fs::create_dir(&bin).unwrap();
    let script = "#!/bin/sh\ncase \"$*\" in *StartTransientUnit*) exit 1;; esac\nPATH=/usr/bin:/bin exec busctl \"$@\"\n";
    fs::write(bin.join("busctl"), script).unwrap();
    fs::set_permissions(bin.join("busctl"), fs::Permissions::from_mode(0o755)).unwrap();
    let node = Node::configure(root.path(), "alpha", free_tcp(), "");
    let unit = Unit::start(&node, "undo", Some(&bin));
    let (daemon, group) = (unit.daemon(), path_of(unit.daemon()));
    let is_short = || slices(daemon).contains(&SHORT);
    eventually("the priority", || weight(&group) == "2000" && is_short());
    let command = "while :; do sleep 1; done & exec ./codex";
    let key: PaneKey = node.cli(None, &["new", "--cmd", command]).parse().unwrap();
    let agent = node.pane(&key).1;
    // Not at once, for one that fails may be an accident.
    let start = Instant::now();
    while weight(&group) != "100" {
        assert!(start.elapsed() < 4 * WAIT, "it goes on with half of it");
        sleep(POLL);
    }
    eventually("the usual slice", || {
        !is_short() && slices(agent).iter().all(|s| *s != SHORT)
    });
}

#[test]
fn commands_give_way_to_the_terminals_and_outlive_every_change() {
    if !has_systemd() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let node = Node::configure(root.path(), "alpha", free_tcp(), "");
    let unit = Unit::start(&node, "scope", None);
    let (service, scope) = (unit.service(), unit.scope());
    let (first, agent, command) = unit.pane(&node, 1001);
    let (second, _, other) = unit.pane(&node, 1002);
    let sorted = |reason: &str| {
        eventually(reason, || group(command) == scope && group(other) == scope);
        assert_eq!(group(agent), service, "{reason}");
        assert_eq!(group(unit.daemon()), service, "{reason}");
    };
    sorted("both commands in the scope");
    eventually("a short slice", || {
        slices(agent).iter().all(|s| *s == SHORT)
            && slices(unit.daemon()).iter().all(|s| *s == SHORT)
    });
    assert!(slices(command).iter().all(|s| *s != SHORT));
    // Threads that the daemon starts later have it as well, once they run.
    for _ in 0..5 {
        node.cli(None, &["tree"]);
        let is_short = || slices(unit.daemon()).iter().all(|s| *s == SHORT);
        assert!(
            is_short() || {
                sleep(POLL);
                is_short()
            }
        );
    }

    // While programs are started all the time, everything is still looked at:
    // here a thread that no event tells of.
    // Children of a thread with another slice start with the usual one, for good.
    let usual = [48u64, 1, 0, 0, 0, 0];
    // SAFETY: the kernel only reads the 48 bytes that there are.
    let done = unsafe { libc::syscall(libc::SYS_sched_setattr, agent, usual.as_ptr(), 0u32) };
    assert_eq!(done, 0);
    assert_ne!(slices(agent)[0], SHORT);
    let start = Instant::now();
    while slices(agent)[0] != SHORT {
        assert!(start.elapsed() < 2 * WAIT, "not looked at during a build");
        assert!(Command::new("/bin/true").status().unwrap().success());
        sleep(POLL);
    }

    // Panes from before the update, whose commands are still with the daemon.
    let high = path_of(agent);
    fs::write(high.join("cgroup.procs"), command.to_string()).unwrap();
    assert_eq!(group(command), service);
    unit.restart(&node);
    sorted("the same after a restart");

    // Whoever stops the scope does not stop the commands.
    assert!(systemctl(&["stop", &scope]));
    sleep(Duration::from_millis(300));
    assert_eq!([name(command), name(other)], ["sleep", "sleep"]);
    let (third, _, new) = unit.pane(&node, 1003);
    eventually("a command after that", || group(new) == scope);

    // A closed pane takes only its own along.
    node.cli(None, &["kill", &first.to_string()]);
    eventually("the end of its command", || name(command) != "sleep");
    assert_eq!([name(new), name(other)], ["sleep", "sleep"]);

    // The scope ends with the last command, and begins again with the next.
    for key in [&second, &third] {
        node.cli(None, &["kill", &key.to_string()]);
    }
    eventually("the end of the scope", || {
        !high.with_file_name(&scope).exists()
    });
    let (_, agent, command) = unit.pane(&node, 1004);
    eventually("a new scope", || group(command) == scope);

    // Switched off, all is as it was before.
    let config = node.dir.join("config.toml");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(&config, format!("cpu_priority = false\n{text}")).unwrap();
    unit.restart(&node);
    eventually("everything back", || group(command) == service);
    assert_eq!(name(command), "sleep");
    for pid in [agent, command, unit.daemon()] {
        assert!(slices(pid).iter().all(|s| *s != SHORT), "{}", name(pid));
    }
    assert_eq!(weight(&high), "100");
}
