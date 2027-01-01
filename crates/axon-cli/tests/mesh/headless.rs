//! Headless workers with a real daemon and real processes. The agent CLIs are
//! one shell script that speaks the JSON stream of whichever it is called as.
use super::*;

const FAKE: &str = r#"#!/bin/sh
me=${0##*/}
session=s-$$ prev= prompt=
for arg; do
  case $prev in resume|--resume|--session|--conversation) session=$arg ;; esac
  case $arg in -p=*) prompt=${arg#-p=} ;; esac
  prev=$arg
done
[ "$me" = agy ] || prompt=$(cat)
{
  echo "argv: $me $*"
  echo "account: ${CLAUDE_CONFIG_DIR-none}"
  echo "key: ${ANTHROPIC_API_KEY-none}"
  echo "pane: ${AXON_PANE_ID-none}"
  echo "cwd: $(pwd)"
  echo "prompt: $prompt"
  echo "=end="
} >> "$HOME/calls/${AXON_PANE_KEY#*:}"

begin() {
  case $me in
    claude) printf '{"type":"system","subtype":"init","session_id":"%s"}\n' "$session" ;;
    codex) printf '{"type":"thread.started","thread_id":"%s"}\n' "$session" ;;
    agy) printf '{"event":"init","conversation_id":"%s","init":{}}\n' "$session" ;;
    pi) printf '{"type":"session","version":3,"id":"%s"}\n' "$session" ;;
  esac
}
tool() {
  printf '{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"%s"}}]}}\n' "$1"
}
final() {
  case $me in
    claude)
      printf '{"type":"assistant","message":{"content":[{"type":"text","text":"%s"}]}}\n' "$1"
      printf '{"type":"result","subtype":"success","is_error":false,"result":"%s","usage":{"output_tokens":7}}\n' "$1" ;;
    codex)
      printf '{"type":"item.completed","item":{"id":"i","type":"agent_message","text":"%s"}}\n' "$1"
      printf '{"type":"turn.completed","usage":{"output_tokens":7}}\n' ;;
    agy) printf '{"event":"result","result":{"status":"SUCCESS","response":"%s"}}\n' "$1" ;;
    pi)
      printf '{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"%s"}],"stopReason":"stop"}}\n' "$1"
      printf '{"type":"agent_end"}\n' ;;
  esac
}
word() { printf '%s\n' "$prompt" | grep -o "$1=[^ ]*" | tail -1 | cut -d= -f2-; }

begin
case $(word RUN) in
  done) final 'All set.\n\n**DONE:** built it\n\n## Files\n/a/b' ;;
  ask) final 'QUESTION: A or B?' ;;
  crash) tool 'cargo build'; echo 'boom: api_key=sk-ant-REDACTED' >&2; exit 3 ;;
  hold)
    tool 'cargo test'
    n=0
    while [ ! -e "$HOME/release" ] && [ $n -lt 300 ]; do sleep 0.1; n=$((n + 1)); done
    final 'DONE: waited' ;;
  reply)
    "$FAKE_AXON" reply "$(word LEAD)" "$(word CHANNEL)" 'DONE: replied myself' \
      --dispatch-id "$(word ID)" --body proof >> "$HOME/reply.log" 2>&1
    final 'DONE: said twice' ;;
  nest)
    "$FAKE_AXON" dispatch "$(word LEAD)" "$HOME/docs/axon-channel/other.md" hi >> "$HOME/nested.log" 2>&1 \
      && echo ALLOWED >> "$HOME/nested.log"
    "$FAKE_AXON" worker spawn "$HOME/docs/axon-channel/other.md" hi --provider codex >> "$HOME/nested.log" 2>&1 \
      && echo ALLOWED >> "$HOME/nested.log"
    "$FAKE_AXON" new --cmd true >> "$HOME/nested.log" 2>&1 && echo ALLOWED >> "$HOME/nested.log"
    curl -s -o /dev/null -w '%{http_code}' --max-time 2 --unix-socket "$HOME/axon.sock" \
      -H 'Connection: Upgrade' -H 'Upgrade: websocket' -H 'Sec-WebSocket-Version: 13' \
      -H 'Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==' http://localhost/internal/adapter \
      > "$HOME/adapter.log"
    # An orphan without the variable is still in the session of the turn.
    ( (
      sleep 0.5
      env -u AXON_PANE_KEY "$FAKE_AXON" dispatch "$(word LEAD)" "$HOME/docs/axon-channel/other.md" hi \
        > "$HOME/orphan.tmp" 2>&1 && echo ALLOWED >> "$HOME/orphan.tmp"
      mv "$HOME/orphan.tmp" "$HOME/orphan.log"
    ) & )
    n=0
    while [ ! -e "$HOME/orphan.log" ] && [ $n -lt 100 ]; do sleep 0.1; n=$((n + 1)); done
    final 'DONE: tried' ;;
esac
"#;

fn root() -> crate::guard::TestDir {
    let dir = std::env::temp_dir().canonicalize().unwrap();
    crate::guard::TestDir::new(tempfile::tempdir_in(dir).unwrap())
}

pub(super) fn node(
    root: &Path,
    id: &'static str,
    addr: SocketAddr,
    peers: &str,
    extra: &str,
) -> Node {
    let node = Node::configure(root, id, addr, peers);
    fs::create_dir_all(node.dir.join("bin")).unwrap();
    fs::create_dir_all(node.dir.join("calls")).unwrap();
    for name in ["claude", "codex", "agy", "pi"] {
        let path = node.dir.join("bin").join(name);
        fs::write(&path, FAKE).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let config = node.dir.join("config.toml");
    let text = fs::read_to_string(&config).unwrap();
    fs::write(&config, format!("{text}{extra}")).unwrap();
    node
}

fn start(node: &mut Node) {
    start_with(node, &[]);
}

pub(super) fn start_with(node: &mut Node, more: &[(&str, &str)]) {
    let path = format!(
        "{}:{}",
        node.dir.join("bin").display(),
        std::env::var("PATH").unwrap()
    );
    let mut env = vec![
        ("PATH", &*path),
        ("FAKE_AXON", AXON),
        ("CLAUDE_CONFIG_DIR", "/account/of/the/daemon"),
        ("ANTHROPIC_API_KEY", "key-of-the-daemon"),
        ("AXON_WORKER_TOOL_QUIET_SECS", "1"),
    ];
    env.extend(more);
    node.start_with(&env);
}

pub(super) fn document(node: &Node, name: &str, task: &str) -> String {
    let path = node.dir.join(format!("docs/axon-channel/{name}.md"));
    fs::write(&path, format!("# {name}\n\n## Task\n\n{task}\n")).unwrap();
    path.to_str().unwrap().to_owned()
}

pub(super) fn spawn(node: &Node, lead: Option<&PaneKey>, doc: &str, options: &[&str]) -> PaneKey {
    let mut args = vec!["worker", "spawn", doc, "go"];
    args.extend(options);
    node.cli(lead, &args).parse().unwrap()
}

fn refused(node: &Node, args: &[&str]) -> String {
    let output = node.command().args(args).output().unwrap();
    assert!(!output.status.success(), "{args:?}: {output:?}");
    // The message arrives inside of a JSON body.
    String::from_utf8(output.stderr)
        .unwrap()
        .replace("\\\"", "\"")
}

fn calls(node: &Node, key: &PaneKey) -> Vec<String> {
    fs::read_to_string(node.dir.join("calls").join(key.pane_id()))
        .unwrap_or_default()
        .split_terminator("=end=\n")
        .map(str::to_owned)
        .collect()
}

fn reports(doc: &str) -> usize {
    fs::read_to_string(doc)
        .unwrap()
        .matches("\n## Report")
        .count()
}

pub(super) fn await_report(doc: &str, count: usize) -> String {
    eventually("worker report", || reports(doc) == count);
    fs::read_to_string(doc).unwrap()
}

fn state(node: &Node, key: &PaneKey) -> String {
    let rows: Vec<Value> =
        serde_json::from_str(&node.cli(None, &["worker", "list", "--json"])).unwrap();
    let row = rows
        .into_iter()
        .find(|row| row["workerKey"] == key.to_string())
        .unwrap();
    row["state"].as_str().unwrap().to_owned()
}

fn append(node: &Node, doc: &str, text: &str) -> String {
    let channel = node.cli(None, &["channel", "create", doc]);
    node.cli(None, &["channel", "append", &channel, text]);
    channel
}

fn worker_pid(node: &Node, key: &PaneKey) -> Option<(u32, u64)> {
    node.db()
        .query_row(
            "SELECT pid,start_time FROM headless_turns
             WHERE worker_key=? AND status='running' AND pid IS NOT NULL",
            [key.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .ok()
}

#[test]
fn headless_workers_report_resume_and_keep_accounts_apart() {
    let root = root();
    let mut a = node(
        root.path(),
        "a",
        free_tcp(),
        "",
        r#"
[worker_profiles.one]
provider = "claude"
env = { CLAUDE_CONFIG_DIR = "~/.claude-one" }
[worker_profiles.two]
provider = "claude"
env = { CLAUDE_CONFIG_DIR = "~/.claude-two" }
[worker_profiles.gone]
provider = "claude"
env = { CLAUDE_CONFIG_DIR = "~/.claude-gone" }
"#,
    );
    for dir in [".claude-one", ".claude-two"] {
        fs::create_dir(a.dir.join(dir)).unwrap();
    }
    start(&mut a);
    let lead = a.agent();
    let (mut screen, _) = Terminal::open(&a, &lead);

    // No account is ever guessed.
    let doc = document(&a, "refused", "RUN=done");
    let error = refused(&a, &["worker", "spawn", &doc, "x", "--profile", "nope"]);
    assert!(error.contains("\"nope\" is not configured on a"), "{error}");
    assert!(error.contains("gone, one, two"), "{error}");
    assert!(
        refused(&a, &["worker", "spawn", &doc, "x"]).contains("--profile"),
        "an account is required"
    );
    refused(
        &a,
        &[
            "worker",
            "spawn",
            &doc,
            "x",
            "--profile",
            "one",
            "--provider",
            "claude",
        ],
    );
    let error = refused(&a, &["worker", "spawn", &doc, "x", "--profile", "gone"]);
    assert!(error.contains("claude-gone"), "{error}");
    let error = refused(
        &a,
        &[
            "worker",
            "spawn",
            &doc,
            "x",
            "--provider",
            "agy",
            "--config-dir",
            "~/x",
        ],
    );
    assert!(error.contains("agy"), "{error}");
    assert_eq!(a.cli(None, &["worker", "list"]), "No headless workers.");

    // Every provider, side by side.
    let runs: Vec<_> = ["claude", "codex", "agy", "pi"]
        .into_iter()
        .map(|provider| {
            let doc = document(&a, provider, "RUN=done");
            let key = spawn(&a, Some(&lead), &doc, &["--provider", provider]);
            (provider, doc, key)
        })
        .collect();
    for (provider, doc, key) in &runs {
        let text = await_report(doc, 1);
        for part in ["DONE: built it", "### Files", "All set.", &key.to_string()] {
            assert!(text.contains(part), "{provider}: {part} in {text}");
        }
        let calls = calls(&a, key);
        assert_eq!(calls.len(), 1);
        // Each provider loses its own account variables of the daemon.
        let account = ["account: none", "key: none"]
            .iter()
            .filter(|_| *provider == "claude");
        for part in account.chain(&["pane: none", "RUN=done"]) {
            assert!(
                calls[0].contains(part),
                "{provider}: {part} in {}",
                calls[0]
            );
        }
        eventually("idle worker", || state(&a, key) == "idle_cold");
    }
    screen.expect("DONE: built it");

    // Two accounts of one provider, a question, and the answer.
    let accounts: Vec<_> = ["one", "two"]
        .into_iter()
        .map(|profile| {
            let doc = document(&a, &format!("ask-{profile}"), "RUN=ask FIRST");
            let key = spawn(&a, Some(&lead), &doc, &["--profile", profile]);
            (profile, doc, key)
        })
        .collect();
    for (profile, doc, key) in &accounts {
        await_report(doc, 1);
        eventually("waiting worker", || state(&a, key) == "waiting_lead");
        append(&a, doc, "Take A. RUN=done");
        a.cli(Some(&lead), &["dispatch", &key.to_string(), doc, "answer"]);
        await_report(doc, 2);
        let calls = calls(&a, key);
        assert_eq!(calls.len(), 2);
        let account = format!(
            "account: {}\n",
            a.dir.join(format!(".claude-{profile}")).display()
        );
        assert!(
            calls.iter().all(|call| call.contains(&account)),
            "{calls:?}"
        );
        assert!(!calls[0].contains("--resume"));
        assert!(calls[1].contains("--resume s-"), "{}", calls[1]);
        assert!(calls[1].contains("Take A.") && !calls[1].contains("FIRST"));
    }
    screen.expect("QUESTION: A or B?");

    let (_, doc, key) = &accounts[0];
    let target = key.to_string();
    let other = document(&a, "other", "RUN=done");
    assert!(refused(&a, &["dispatch", &target, &other, "x"]).contains("another channel"));
    assert!(refused(&a, &["dispatch", &target, doc, "x", "--mode", "cut_in"]).contains("cut into"));
    assert!(refused(&a, &["split", &target]).contains("headless worker"));
    let trace = a.cli(None, &["peek", key.pane_id()]);
    assert!(
        trace.contains("profile one") && trace.contains("■ DONE: built it"),
        "{trace}"
    );

    // A crash is reported with its reason, and without the credential.
    let doc = document(&a, "crash", "RUN=crash");
    let key = spawn(&a, Some(&lead), &doc, &["--profile", "one"]);
    let text = await_report(&doc, 1);
    assert!(
        text.contains("BLOCKED: [worker]") && text.contains("exit code 3"),
        "{text}"
    );
    assert!(
        text.contains("boom") && !text.contains("aaaabbbb"),
        "{text}"
    );
    eventually("failed worker", || state(&a, &key) == "failed");
    screen.expect("BLOCKED: [worker]");

    // A worker that replied on its own is not reported a second time.
    let id = Uuid::new_v4().to_string();
    let channel = a.cli(None, &["channel", "create", &doc]);
    append(
        &a,
        &doc,
        &format!("RUN=reply LEAD={lead} CHANNEL={channel} ID={id} "),
    );
    a.cli(
        Some(&lead),
        &[
            "dispatch",
            &key.to_string(),
            &doc,
            "again",
            "--dispatch-id",
            &id,
        ],
    );
    eventually("idle after its own reply", || {
        state(&a, &key) == "idle_cold"
    });
    let text = await_report(&doc, 2);
    let log = fs::read_to_string(a.dir.join("reply.log")).unwrap();
    assert!(text.contains("DONE: replied myself"), "{log}");
    assert!(!text.contains("said twice"), "{text}");
    // The same dispatch again starts nothing.
    a.cli(
        Some(&lead),
        &[
            "dispatch",
            &key.to_string(),
            &doc,
            "again",
            "--dispatch-id",
            &id,
        ],
    );
    assert_eq!(calls(&a, &key).len(), 2);

    // Workers hand out no work.
    let doc = document(&a, "nest", &format!("RUN=nest LEAD={lead} "));
    spawn(&a, Some(&lead), &doc, &["--provider", "claude"]);
    await_report(&doc, 1);
    let log = fs::read_to_string(a.dir.join("nested.log")).unwrap();
    assert!(!log.contains("ALLOWED"), "{log}");
    assert!(
        log.contains("cannot dispatch") && log.matches("cannot start windows").count() == 2,
        "{log}"
    );
    // Nor can it be the app that the calls of `axon mac` go to.
    let status = fs::read_to_string(a.dir.join("adapter.log")).unwrap();
    assert_eq!(status, "403");
    let log = fs::read_to_string(a.dir.join("orphan.log")).unwrap();
    assert!(
        log.contains("cannot dispatch") && !log.contains("ALLOWED"),
        "{log}"
    );
    a.cli(None, &["kill", &lead.to_string()]);
}

#[test]
fn headless_turns_queue_survive_restarts_and_can_be_ended() {
    let root = root();
    let mut a = node(
        root.path(),
        "a",
        free_tcp(),
        "",
        "max_headless_workers = 1\n",
    );
    start(&mut a);
    let lead = a.agent();
    let (mut screen, _) = Terminal::open(&a, &lead);
    let provider = ["--provider", "claude", "--stall-timeout", "1"];

    let docs = ["first", "second"].map(|name| document(&a, name, "RUN=hold"));
    let first = spawn(&a, Some(&lead), &docs[0], &provider);
    let second = spawn(&a, Some(&lead), &docs[1], &provider);
    assert_eq!(state(&a, &first), "running");
    assert!(calls(&a, &second).is_empty(), "only one slot");
    // Silence is reported, not punished.
    screen.expect("running Bash: cargo test");
    let (pid, started) = worker_pid(&a, &first).unwrap();
    for force in [false, true] {
        a.stop(force);
        assert!(axon_mux::is_running(pid, started));
        start(&mut a);
    }
    assert_eq!(worker_pid(&a, &first), Some((pid, started)));
    fs::write(a.dir.join("release"), "").unwrap();
    for (doc, key) in docs.iter().zip([&first, &second]) {
        assert!(await_report(doc, 1).contains("DONE: waited"));
        assert_eq!(calls(&a, key).len(), 1);
    }
    let trace = a.cli(None, &["peek", &first.to_string()]);
    assert_eq!(trace.matches("Bash: cargo test").count(), 1, "{trace}");
    fs::remove_file(a.dir.join("release")).unwrap();

    // An explicit limit ends the turn, and the slot is free again.
    let doc = document(&a, "limit", "RUN=hold");
    let limited = spawn(
        &a,
        Some(&lead),
        &doc,
        &["--provider", "claude", "--timeout", "1"],
    );
    assert!(await_report(&doc, 1).contains("BLOCKED: [worker] it took longer than --timeout 1 s"));
    eventually("ended worker", || state(&a, &limited) == "failed");

    let doc = document(&a, "kill", "RUN=hold");
    let killed = spawn(&a, Some(&lead), &doc, &provider);
    let mut running = None;
    eventually("running worker", || {
        running = worker_pid(&a, &killed);
        running.is_some()
    });
    let (pid, started) = running.unwrap();
    a.cli(None, &["kill", killed.pane_id()]);
    assert!(!axon_mux::is_running(pid, started));
    assert_eq!(state(&a, &killed), "stopped");
    assert!(await_report(&doc, 1).contains("axon kill"));
    assert!(refused(&a, &["dispatch", &killed.to_string(), &doc, "x"]).contains("stopped"));
    a.cli(None, &["kill", &lead.to_string()]);
}

#[test]
fn a_headless_worker_on_another_host_uses_the_accounts_of_that_host() {
    let root = root();
    let (at_a, at_b) = (free_tcp(), free_tcp());
    let peers = format!(
        "[[peers]]\nid = \"a\"\nurl = \"http://{at_a}\"\n\n[[peers]]\nid = \"b\"\nurl = \"http://{at_b}\"\n"
    );
    let mut a = node(root.path(), "a", at_a, &peers, "");
    let mut b = node(
        root.path(),
        "b",
        at_b,
        &peers,
        "[worker_profiles.there]\nprovider = \"claude\"\nenv = { CLAUDE_CONFIG_DIR = \"~/.there\" }\n",
    );
    fs::create_dir(b.dir.join(".there")).unwrap();
    start(&mut b);
    start(&mut a);
    eventually("peer online", || a.host("b")["online"] == true);
    let lead = a.agent();
    let (mut screen, _) = Terminal::open(&a, &lead);
    let doc = document(&a, "remote", "RUN=ask");

    let spawn_there = ["worker", "spawn", &doc, "x", "--host", "b", "--profile"];
    let error = refused(&a, &[&spawn_there[..], &["there"]].concat());
    assert!(error.contains("--cwd is required"), "{error}");
    let error = refused(&a, &[&spawn_there[..], &["here", "--cwd", "~"]].concat());
    assert!(error.contains("\"here\" is not configured on b"), "{error}");

    let options = ["--host", "b", "--profile", "there", "--cwd", "~"];
    let key = spawn(&a, Some(&lead), &doc, &options);
    assert_eq!(key.node_id(), "b");
    await_report(&doc, 1);
    screen.expect("QUESTION: A or B?");
    append(&a, &doc, "Take A. RUN=done");
    a.cli(Some(&lead), &["dispatch", key.pane_id(), &doc, "answer"]);
    await_report(&doc, 2);
    screen.expect("DONE: built it");
    let calls = calls(&b, &key);
    let account = format!("account: {}\n", b.dir.join(".there").display());
    assert!(
        calls.len() == 2 && calls.iter().all(|call| call.contains(&account)),
        "{calls:?}"
    );
    assert!(calls[1].contains("--resume s-"));
    let other = document(&a, "remote-other", "RUN=done");
    let error = refused(&a, &["dispatch", &key.to_string(), &other, "x"]);
    assert!(error.contains("another channel"), "{error}");
    assert!(
        a.cli(None, &["peek", &key.to_string()])
            .contains("DONE: built it")
    );
    a.cli(None, &["kill", &key.to_string()]);
    assert_eq!(state(&a, &key), "stopped");
    a.cli(None, &["kill", &lead.to_string()]);
}

#[test]
fn a_restart_finishes_a_kill_and_starts_what_was_only_claimed() {
    let root = root();
    let slots = "max_headless_workers = 1\n";
    let mut a = node(root.path(), "a", free_tcp(), "", slots);
    start(&mut a);
    let lead = a.agent();
    let docs = ["first", "second"].map(|name| document(&a, name, "RUN=hold"));
    let [first, second] =
        [0, 1].map(|at| spawn(&a, Some(&lead), &docs[at], &["--provider", "claude"]));
    let mut running = None;
    eventually("running worker", || {
        running = worker_pid(&a, &first);
        running.is_some()
    });
    let (pid, started) = running.unwrap();

    // The daemon dies after it stored the kill, and after it claimed a turn.
    a.stop(true);
    let db = rusqlite::Connection::open(a.dir.join("axon.db")).unwrap();
    for (sql, key) in [
        (
            "UPDATE headless_workers SET state='stopped' WHERE worker_key=?",
            &first,
        ),
        (
            "UPDATE headless_turns SET status='running',started_at=unixepoch() WHERE worker_key=?",
            &second,
        ),
    ] {
        assert_eq!(db.execute(sql, [key.to_string()]).unwrap(), 1);
    }
    drop(db);
    assert!(axon_mux::is_running(pid, started));
    start(&mut a);
    assert!(await_report(&docs[0], 1).contains("axon kill"));
    assert!(!axon_mux::is_running(pid, started));
    fs::write(a.dir.join("release"), "").unwrap();
    assert!(await_report(&docs[1], 1).contains("DONE: waited"));
    assert_eq!(calls(&a, &second).len(), 1);
    a.cli(None, &["kill", &lead.to_string()]);
}
