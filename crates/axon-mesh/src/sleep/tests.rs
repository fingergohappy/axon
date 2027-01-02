use std::os::unix::fs::PermissionsExt;

use axon_dispatch::DispatchService;
use axon_proto::{
    v1::SessionStatus,
    v2::{DispatchDeliveryMode, DispatchReceipt, DispatchRequest, DispatchStatus},
};

use axon_proto::term_frame::Payload;

use super::*;
use crate::{agent_fixture::AgentFixture, term::tests::Typist};

/// What Claude notes of itself, in the words of a shell.
fn notes_itself(dir: &str) -> String {
    let start = match cfg!(target_os = "macos") {
        true => "LC_ALL=C TZ=UTC ps -o lstart= -p $$",
        false => "cut -d' ' -f22 /proc/$$/stat",
    };
    format!(
        "printf '{{\"pid\":%s,\"sessionId\":\"talk\",\"procStart\":\"%s\",\"status\":\"idle\",\"statusUpdatedAt\":1}}' \
         $$ \"$({start})\" > '{dir}/config/sessions/'$$.json"
    )
}

/// A test that waits for ever keeps all others from their turn.
const LONG: Duration = Duration::from_secs(20);

const TALK: &str = r#"{"type":"user"}
{"type":"assistant"}
{"type":"permission-mode","permissionMode":"plan"}
"#;

/// An agent with a conversation, and the daemon at work.
struct Nap {
    f: AgentFixture,
    program: &'static str,
    work: tokio::task::JoinHandle<()>,
}

impl Drop for Nap {
    fn drop(&mut self) {
        self.work.abort();
    }
}

fn at_work(f: &AgentFixture) -> tokio::task::JoinHandle<()> {
    let mesh = f.mesh.clone();
    tokio::spawn(async move { mesh.workers().await })
}

impl Nap {
    async fn new() -> Result<Self> {
        Self::of("claude", ProviderId::Claude).await
    }

    async fn of(program: &'static str, provider: ProviderId) -> Result<Self> {
        Self::with(AgentFixture::of(program).await?, program, provider).await
    }

    async fn with(f: AgentFixture, program: &'static str, provider: ProviderId) -> Result<Self> {
        f.report(SessionStatus::Idle)?;
        let dir = f.dir().canonicalize()?;
        let name: String = (dir.to_string_lossy().chars())
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        let project = dir.join("config/projects").join(name);
        std::fs::create_dir_all(&project)?;
        let file = project.join("talk.jsonl");
        std::fs::write(&file, TALK)?;
        let sessions = SessionService::new(f.mesh.store.clone());
        let mut record = sessions
            .by_instance(f.pane.instance_id.as_str())?
            .context("no session")?;
        record.native_session_id = "talk".into();
        record.transcript_path = file.display().to_string();
        record.session.cwd = dir.display().to_string();
        record.session.provider = provider;
        sessions.upsert(&record)?;
        let pid = f.pane.child_pid.context("no process")?;
        let notes = notes_itself(&dir.display().to_string());
        let notes = notes.replace("$$", &pid.to_string());
        std::fs::create_dir_all(dir.join("config/sessions"))?;
        let done = std::process::Command::new("/bin/sh")
            .args(["-c", &notes])
            .status()?;
        anyhow::ensure!(done.success(), "no state");
        f.draw("the last picture").await?;
        let work = at_work(&f);
        Ok(Self { f, program, work })
    }

    /// The program that the next launch finds. It needs so long for its input box.
    fn install(&self, seconds: &str) -> Result<()> {
        let dir = self.f.dir().display().to_string();
        std::fs::create_dir_all(self.f.dir().join("real"))?;
        std::fs::create_dir_all(self.f.dir().join("config/sessions"))?;
        let program = self.program;
        let real = self.f.dir().join("real").join(program);
        if !real.exists() {
            crate::tests::copy_cat(&real)?;
        }
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> '{dir}/args'\necho $$ > '{dir}/pid'\nstty raw -echo\n\
             sleep {seconds}\n{}\nprintf '\\033[?2004h'\nexec '{dir}/real/{program}' >> '{dir}/again'\n",
            notes_itself(&dir)
        );
        let new = self.f.dir().join("new");
        std::fs::write(&new, script)?;
        std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755))?;
        Ok(std::fs::rename(new, self.f.dir().join(program))?)
    }

    async fn state(&self) -> Result<Option<SleepState>> {
        let row = self.f.mesh.sleeper(&self.f.pane.pane_key).await?;
        Ok(row.map(|row| row.state))
    }

    async fn until(&self, state: Option<SleepState>) -> Result<()> {
        for _ in 0..300 {
            if self.state().await? == state {
                return Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("it is {:?}, not {state:?}", self.state().await?)
    }

    async fn sleep_now(&self) -> Result<()> {
        self.f
            .mesh
            .sleep_now(&self.f.pane.pane_key, Wish::Asked)
            .await
    }

    async fn wake(&self) -> Result<Option<SleepState>> {
        self.f.mesh.wake(&self.f.pane.pane_key).await
    }

    /// What the second launch has received.
    async fn again(&self, wanted: &str) -> Result<String> {
        let mut text = String::new();
        for _ in 0..200 {
            text = std::fs::read_to_string(self.f.dir().join("again")).unwrap_or_default();
            if text.contains(wanted) {
                return Ok(text);
            }
            sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("{wanted:?} is not in {text:?}")
    }

    async fn launch(&self) -> Result<InstanceId> {
        Ok(self
            .f
            .mesh
            .live_pane(&self.f.pane.pane_key)
            .await?
            .instance_id)
    }

    async fn end(self) {
        let key = self.f.pane.pane_key.clone();
        let _ = crate::panes::close(self.f.mesh.clone(), key, false).await;
    }
}

#[tokio::test]
async fn it_sleeps_and_goes_on_in_the_same_place() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let pid = nap.f.pane.child_pid.context("no process")?;
    nap.sleep_now().await?;
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    assert!(axon_mux::read_start_time(pid).is_none());
    // Once more changes nothing.
    nap.sleep_now().await?;
    // The other agents are still looked after.
    let refreshed = mesh.sync_targets(false).await;
    assert!(
        !refreshed.is_err_and(|e| e.to_string().contains("asleep")),
        "a sleeping agent stops the refresh"
    );
    let view = mesh.local_topology().await?;
    let pane = view.panes.iter().find(|p| p.key == *key);
    let pane = pane.context("the pane is gone")?;
    let asleep = pane.sleep.as_ref().context("it is awake")?;
    assert_eq!(
        (asleep.state.as_str(), asleep.cols, asleep.rows),
        ("asleep", 80, 24)
    );
    assert_eq!(pane.window_name, "target");
    let kept = mesh.kept(key).await?.context("no row")?;
    assert!(without_colours(&kept.screen).contains("the last picture"));

    nap.install("0.5")?;
    assert_eq!(nap.wake().await?, Some(SleepState::Waking));
    assert_ne!(nap.launch().await?, nap.f.pane.instance_id);
    // Keys are not kept. Whoever sends them has to do that again.
    let why = mesh.keys_wake(key).await.expect_err("it takes keys");
    assert!(why.to_string().contains("waking up"), "{why}");
    // Its terminal opens once the agent can be typed to.
    assert!(!nap.f.dir().join("again").exists());
    let mut typist = Typist::of(mesh, key, false).await?;
    assert_eq!(nap.state().await?, None);
    mesh.keys_wake(key).await?;
    typist.types("abc\r")?;
    nap.again("abc\r").await?;
    let args = std::fs::read_to_string(nap.f.dir().join("args"))?;
    assert_eq!(args.trim(), "--permission-mode plan --resume talk");
    let windows = mesh.local_topology().await?.windows;
    assert_eq!(
        windows.iter().filter(|w| w.window_name == "target").count(),
        1
    );
    nap.end().await;
    Ok(())
}

#[tokio::test]
async fn it_stays_awake_while_somebody_uses_it() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key, id) = (&nap.f.mesh, &nap.f.pane.pane_key, &nap.f.pane.instance_id);
    let stays = async |why: &str| {
        let error = nap.sleep_now().await.expect_err("it sleeps").to_string();
        assert!(error.contains(why), "{error} is not {why}");
        assert_eq!(nap.state().await?, None);
        assert!(mesh.live_pane(key).await.is_ok());
        anyhow::Ok(())
    };
    let watch = mesh.watch(key, id);
    stays("it is shown").await?;
    drop(watch);
    // The phone shows the conversation, without a terminal.
    let sessions = SessionService::new(mesh.store.clone());
    let open = HashSet::from([record_id(&sessions, &nap)?]);
    let (_feed, mut phone) = crate::events::subscribe(mesh, "phone".into(), Some(open)).await?;
    stays("it is shown").await?;
    phone.foreground(false);
    nap.f.keys("text").await?;
    stays("text that nobody has sent").await?;
    // Nobody can tell what the box holds after this.
    nap.f.keys("\x15\x1b[A").await?;
    stays("text that nobody has sent").await?;
    mesh.settle_input(id, |d| d.tracker.emptied())?;
    nap.f.report(SessionStatus::Running)?;
    stays("works or waits").await?;
    nap.f.report(SessionStatus::Waiting)?;
    stays("works or waits").await?;
    nap.f.report(SessionStatus::Idle)?;
    // Its own hooks tell nothing else, but the conversation is gone.
    let record = sessions.by_instance(id.as_str())?.context("no session")?;
    let file = std::path::PathBuf::from(&record.transcript_path);
    let talk = std::fs::read(&file)?;
    std::fs::write(&file, "{\"type\":\"user\"}\n")?;
    stays("no conversation").await?;
    std::fs::write(&file, talk)?;
    nap.sleep_now().await?;
    nap.end().await;
    Ok(())
}

/// It is asked something at the moment when it falls asleep.
#[tokio::test]
async fn a_message_wakes_it_and_arrives() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = nap.f.mesh.clone();
    let pid = nap.f.pane.child_pid.context("no process")?;
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    nap.install("0")?;
    let ask = async {
        // It has been asked to end, so there is no way back.
        let limit = Instant::now() + LONG;
        while axon_mux::read_start_time(pid).is_some() {
            anyhow::ensure!(Instant::now() < limit, "it is not put to sleep");
            tokio::task::yield_now().await;
        }
        mesh.submit(&request).await
    };
    let (slept, receipt) = tokio::join!(nap.sleep_now(), ask);
    slept?;
    // Delivered, if it was awake again soon enough.
    assert!(matches!(
        receipt?.status,
        DispatchStatus::Queued | DispatchStatus::Delivered
    ));
    nap.again("dispatch=d-1").await?;
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

/// The same a moment earlier.
#[tokio::test]
async fn a_message_keeps_it_awake_and_arrives() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = nap.f.mesh.clone();
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    let (at, receipt) = tokio::sync::oneshot::channel();
    nap.at("a process before it ends", async move {
        let _ = at.send(mesh.submit(&request).await);
    });
    let why = nap.sleep_now().await.expect_err("it sleeps").to_string();
    assert!(why.contains("changed"), "{why}");
    assert_eq!(receipt.await??.status, DispatchStatus::Queued);
    assert_eq!(nap.state().await?, None);
    assert_eq!(nap.launch().await?, nap.f.pane.instance_id);
    let limit = Instant::now() + LONG;
    while !nap.f.received_now()?.contains("dispatch=d-1") {
        anyhow::ensure!(Instant::now() < limit, "it has not arrived");
        sleep(Duration::from_millis(50)).await;
    }
    nap.end().await;
    Ok(())
}

#[tokio::test]
async fn a_message_from_the_phone_wakes_it_and_arrives_once() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = &nap.f.mesh;
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_pane(&nap.f.pane.pane_key.to_string())?;
    let record = record.context("no session")?;
    let body = json!({"text":"good morning","messageId":"m-1","origin":"iphone"});
    // The phone tries again if the answer is late.
    for _ in 0..2 {
        let method = http::Method::POST;
        let (record, body) = (record.clone(), body.clone());
        let answer = crate::interaction::handle(mesh, record, "prompt", None, method, body).await?;
        assert_eq!(answer["session"]["id"], json!(record_id(&sessions, &nap)?));
    }
    nap.again("good morning").await?;
    nap.until(None).await?;
    sleep(Duration::from_millis(600)).await;
    let text = std::fs::read_to_string(nap.f.dir().join("again"))?;
    assert_eq!(text.matches("good morning").count(), 1, "{text:?}");
    nap.end().await;
    Ok(())
}

fn record_id(sessions: &SessionService, nap: &Nap) -> Result<String> {
    let record = sessions.by_pane(&nap.f.pane.pane_key.to_string())?;
    Ok(record.context("no session")?.session.id)
}

#[tokio::test]
async fn what_waits_is_kept_if_it_does_not_wake_up() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    // The program does not know its option, and ends.
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    assert_eq!(mesh.submit(&request).await?.status, DispatchStatus::Queued);
    nap.until(Some(SleepState::Failed)).await?;
    sleep(Duration::from_millis(800)).await;
    assert_eq!(nap.state().await?, Some(SleepState::Failed));
    let why = mesh.sleeper(key).await?.context("no row")?.error;
    assert_eq!(why, "it ended with code 1");
    let dispatches = DispatchService::new(mesh.store.clone());
    assert_eq!(dispatches.pending(key)?.len(), 1);
    let pane = mesh.local_topology().await?.panes;
    let pane = pane.iter().find(|p| p.key == *key).context("no pane")?;
    assert_eq!(
        pane.sleep.as_ref().map(|s| s.state.as_str()),
        Some("failed")
    );
    nap.install("0")?;
    assert_eq!(nap.wake().await?, Some(SleepState::Waking));
    nap.again("dispatch=d-1").await?;
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

#[tokio::test]
async fn only_an_unused_agent_is_put_to_sleep() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let service = SleepService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = sessions
        .by_instance(nap.f.pane.instance_id.as_str())?
        .context("no session")?;
    record.session.updated_at = Utc::now() - chrono::Duration::hours(9);
    sessions.upsert(&record)?;
    // Nobody has asked for it.
    mesh.sleep_unused().await?;
    service.set_sleeps_after(Some(8 * 3600))?;
    // How long it was not used before the daemon has known it cannot be told.
    mesh.sleep_unused().await?;
    assert_eq!(nap.state().await?, None);
    let long_ago = Utc::now().timestamp() - 9 * 3600;
    let forget = || -> Result<()> {
        let file = rusqlite_at(mesh)?;
        file.execute("UPDATE pane_use SET used_at=?", [long_ago])?;
        mesh.sleep.used.lock().unwrap().clear();
        Ok(())
    };
    forget()?;
    let watch = mesh.watch(key, &nap.f.pane.instance_id);
    mesh.sleep_unused().await?;
    assert_eq!(nap.state().await?, None);
    drop(watch);
    mesh.db(|_| Ok(())).await?;
    sleep(Duration::from_millis(100)).await;
    // It has just been looked at.
    mesh.sleep_unused().await?;
    assert_eq!(nap.state().await?, None);
    forget()?;
    mesh.sleep_unused().await?;
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    nap.end().await;
    Ok(())
}

fn rusqlite_at(mesh: &Mesh) -> Result<rusqlite::Connection> {
    Ok(rusqlite::Connection::open(&mesh.config.db_path)?)
}

fn row(pid: u32, ppid: u32, argv: &str) -> ProcessInfo {
    let argv: Vec<String> = argv.split(' ').map(str::to_owned).collect();
    ProcessInfo {
        pid,
        ppid,
        pgid: pid,
        stat: "S+".into(),
        tty: "pts/1".into(),
        comm: base(&argv[0]).into(),
        args: argv.join(" "),
        argv,
        holds_tty: None,
        tty_raw: None,
        modes: None,
    }
}

/// Helpers of a Claude with two MCP servers in its settings.
fn helpers() -> Result<Helpers> {
    let home = tempfile::tempdir()?;
    std::fs::write(
        home.path().join(".claude.json"),
        r#"{"mcpServers":{"x":{"command":"x-mcp","args":["--stdio"]},
            "y":{"command":"npx","args":["-y","y-mcp"]}}}"#,
    )?;
    let env: EnvMap = [("HOME".to_owned(), home.path().display().to_string())].into();
    Ok(Helpers::of(ProviderId::Claude, &[], "/w", &env))
}

#[test]
fn only_its_own_helpers_do_not_count_as_work() -> Result<()> {
    let known = helpers()?;
    let agent = row(10, 1, "claude");
    let with = |more: Vec<ProcessInfo>| [vec![agent.clone()], more].concat();
    let found = |rows: &[ProcessInfo]| child(rows, 10, &known).map(|p| p.pid);
    let mcp = with(vec![row(11, 10, "x-mcp --stdio")]);
    assert_eq!(found(&mcp), None);
    // What it does may be for the user, also if that has begun at once.
    for work in ["/opt/chrome --headless", "make", "node build.js"] {
        let rows = [mcp.clone(), vec![row(12, 11, work)]].concat();
        assert_eq!(found(&rows), Some(12), "{work}");
    }
    // Also the very command of a server, if the agent has not started it.
    let twice = [mcp.clone(), vec![row(12, 11, "x-mcp --stdio")]].concat();
    assert_eq!(found(&twice), Some(12));
    // A launcher gives itself a title, and what it starts can be anything.
    let npx = with(vec![
        row(11, 10, "npm exec y-mcp"),
        row(12, 11, "sh -c y-server"),
        row(
            13,
            12,
            "node /home/me/.npm/_npx/5b2d/node_modules/.bin/y-server",
        ),
    ]);
    assert_eq!(found(&npx), Some(11));
    // Anything else is work, however early it began and whoever has started it.
    for other in [
        "node server",
        "python3 -m http.server 8787",
        "zsh -c make",
        "npm exec vite",
        "claude -p work",
    ] {
        let rows = with(vec![row(11, 10, other)]);
        assert_eq!(found(&rows), Some(11), "{other}");
    }
    // A script of the user with the name of the server.
    let script = with(vec![
        row(11, 10, "npm run x-mcp --stdio"),
        row(12, 11, "node build.js"),
    ]);
    assert_eq!(found(&script), Some(11));
    let below = with(vec![row(11, 10, "make"), row(12, 11, "x-mcp --stdio")]);
    assert_eq!(found(&below), Some(11));
    // Axon's own hook waits for messages after each turn, in both ways to start it.
    let dir = tempfile::tempdir()?;
    let script = dir.path().join("axon-hook.sh.wait");
    let script = format!("/bin/sh {} --provider claude", script.display());
    std::fs::write(dir.path().join("axon-hook.sh.wait"), "#!/bin/sh\nmake\n")?;
    assert_eq!(found(&with(vec![row(11, 10, &script)])), Some(11));
    std::fs::write(
        dir.path().join("axon-hook.sh.wait"),
        "#!/bin/sh\n# Managed by axon setup\naxon hook --wait \"$@\"\n",
    )?;
    let mut waiting = with(vec![
        row(11, 10, &script),
        row(12, 11, "axon hook --wait --provider claude"),
        row(13, 10, "axon hook --provider claude --wait --json"),
    ]);
    assert_eq!(found(&waiting), None);
    // What runs below it is work all the same.
    waiting.push(row(14, 13, "make"));
    assert_eq!(found(&waiting), Some(14));
    // This one asks the user, and others only have a similar name.
    for other in [
        "axon hook --provider claude",
        "axon hook build --wait",
        "/bin/sh /s/axon-hook.sh.wait --provider claude",
        "axon dispatch --wait",
        "/bin/sh /s/axon-hook.sh --provider claude",
        "/bin/sh -c /s/axon-hook.sh.wait;make",
        "make axon-hook.sh.wait",
    ] {
        let rows = with(vec![row(11, 10, other)]);
        assert_eq!(found(&rows), Some(11), "{other}");
    }
    // Nobody knows who has started this one.
    let orphan = with(vec![row(20, 1, "x-mcp --stdio")]);
    assert_eq!(found(&orphan), Some(20));
    Ok(())
}

/// Whatever the agent has started keeps it awake, also if it is not in the group, the
/// session or the terminal of the agent any more. Both looks see it: the one before the
/// terminal is covered, and the one right before the agent ends.
#[tokio::test]
async fn both_looks_see_all_that_it_has_started() -> Result<()> {
    let f = AgentFixture::that_obeys("claude").await?;
    let nap = Nap::with(f, "claude", ProviderId::Claude).await?;
    let (orders, pid) = (nap.f.dir().join("orders"), nap.f.dir().join("child"));
    let work = format!("sh -c 'echo $$ > \"{}\"; exec sleep 300'", pid.display());
    let apart = match cfg!(target_os = "macos") {
        true => "perl -e 'use POSIX; POSIX::setsid(); exec @ARGV'",
        false => "setsid",
    };
    let quiet = "< /dev/null > /dev/null 2>&1";
    for (kind, order, reason) in [
        ("with the terminal", format!("{work} &"), "works or waits"),
        ("a child", format!("{work} {quiet} &"), "`sleep`"),
        (
            "in a group of its own",
            format!("set -m; {work} {quiet} & set +m"),
            "`sleep`",
        ),
        (
            "in a session of its own",
            format!("{apart} {work} {quiet} &"),
            "`sleep`",
        ),
        (
            "without its parent",
            format!("( {work} {quiet} & )"),
            "`sleep`",
        ),
    ] {
        let begins = {
            let (orders, pid) = (orders.clone(), pid.clone());
            move || async move {
                let _ = std::fs::remove_file(&pid);
                std::fs::write(&orders, order + "\n").unwrap();
                let limit = Instant::now() + LONG;
                loop {
                    let child = std::fs::read_to_string(&pid).unwrap_or_default();
                    let child = child.trim().parse::<u32>().unwrap_or_default();
                    let program = axon_mux::proc::argv(child).unwrap_or_default();
                    if program.first().is_some_and(|name| name == "sleep") {
                        return child;
                    }
                    assert!(Instant::now() < limit, "{kind}: it has not begun");
                    sleep(Duration::from_millis(5)).await;
                }
            }
        };
        let ends = async |child: u32| {
            unsafe { libc::kill(child as i32, libc::SIGKILL) };
            let limit = Instant::now() + LONG;
            while axon_mux::read_start_time(child).is_some() {
                anyhow::ensure!(Instant::now() < limit, "{kind}: it does not end");
                sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        };
        let child = begins.clone()().await;
        let why = nap.sleep_now().await.expect_err(kind).to_string();
        assert!(why.contains(reason), "{kind}: {why}");
        ends(child).await?;
        let (at, begun) = tokio::sync::oneshot::channel();
        nap.at("a process before it ends", async move {
            let _ = at.send(begins().await);
        });
        let why = nap.sleep_now().await.expect_err(kind).to_string();
        assert!(why.contains("changed"), "{kind}: {why}");
        assert_eq!(nap.state().await?, None, "{kind}");
        ends(begun.await?).await?;
    }
    nap.sleep_now().await?;
    nap.end().await;
    Ok(())
}

/// The planner and the executor of an Orchestrator have answered by turns.
#[tokio::test]
async fn an_orchestrator_is_one_again() -> Result<()> {
    let f = AgentFixture::that_obeys("agy").await?;
    std::fs::create_dir(f.dir().join("bin"))?;
    let list = f.dir().join("bin/agy");
    let models = "printf 'id-of-neon  Orchestrator (Neon)\\n'";
    std::fs::write(&list, format!("#!/bin/sh\n{models}\n"))?;
    std::fs::set_permissions(&list, std::fs::Permissions::from_mode(0o755))?;
    let nap = Nap::with(f, "agy", ProviderId::Agy).await?;
    let sessions = SessionService::new(nap.f.mesh.store.clone());
    let record = sessions.by_instance(nap.f.pane.instance_id.as_str())?;
    let mut record = record.context("no session")?;
    // Its hooks have told of this conversation.
    record.hook_at = Some(1);
    sessions.upsert(&record)?;
    let answers = ["exit_plan_mode", "enter_plan_mode", "exit_plan_mode", "x"].map(|tool| {
        let step = json!({"type":"PLANNER_RESPONSE","model":"gemini-4-neon-medium","tool_calls":[{"name":tool}]});
        format!("{step}\n")
    });
    let stays = async |reason: &str| {
        let why = nap.sleep_now().await.expect_err("it sleeps").to_string();
        assert!(why.contains(reason), "{why}");
    };
    // The system tells the start of a process only to about a second.
    let sql = "UPDATE sleep_settings SET value=0 WHERE name='mode_keys_since'";
    rusqlite_at(&nap.f.mesh)?.execute(sql, [])?;
    stays("which model was chosen").await;
    std::fs::write(&record.transcript_path, answers.concat())?;
    stays("its mode may have been changed").await;

    let pid = nap.f.pane.child_pid.context("no process")?;
    let start = axon_mux::proc::started_at(pid).context("no start")?;
    let start = chrono::DateTime::<chrono::Local>::from(start);
    let logs = nap.f.dir().join("antigravity-cli/log");
    std::fs::create_dir_all(&logs)?;
    let log = logs.join(start.format("cli-%Y%m%d_%H%M%S.log").to_string());
    let time = start.format("%m%d %H:%M:%S%.6f");
    let chosen = format!(
        "I{time}     323 model_config_manager.go:568] Propagating selected model override to backend: label=\"Orchestrator (Neon)\"\n"
    );
    let header = format!(
        "I{time}      82 server.go:4870] Starting language server process with pid {pid}\n"
    );
    std::fs::write(&log, format!("{header}{chosen}"))?;
    let order = format!("exec 7>> '{}'\n", log.display());
    std::fs::write(nap.f.dir().join("orders"), order)?;
    // Its input box is there, but it does not know its planner yet.
    nap.f.draw("\x1b[?2004h\nthe box").await?;
    let (key, id) = (&nap.f.pane.pane_key, &nap.f.pane.instance_id);
    let what = async || (nap.f.mesh.what_is_there(key, id, "talk", Duration::ZERO)).await;
    let early = what().await;
    if (chrono::Local::now() - start).num_seconds() < 9 {
        assert_eq!(early, There::Agent);
    }
    std::fs::write(&log, header + &chosen.repeat(3))?;
    let limit = Instant::now() + LONG;
    while what().await != There::Box {
        anyhow::ensure!(Instant::now() < limit, "{:?}", what().await);
        sleep(Duration::from_millis(50)).await;
    }
    let limit = Instant::now() + LONG;
    while let Err(why) = nap.sleep_now().await {
        anyhow::ensure!(Instant::now() < limit, "it stays awake: {why}");
        sleep(Duration::from_millis(50)).await;
    }
    nap.install("0")?;
    nap.wake().await?;
    let args = nap.f.dir().join("args");
    while !args.exists() {
        anyhow::ensure!(Instant::now() < limit + LONG, "it does not start");
        sleep(Duration::from_millis(50)).await;
    }
    let args = std::fs::read_to_string(args)?;
    assert_eq!(args.trim(), "--model id-of-neon --resume talk");
    nap.end().await;
    Ok(())
}

/// The script of its package has started the program of the agent. Anything else that has
/// its name, or the words of its command, is work.
#[test]
fn only_the_program_of_its_own_package_is_the_agent_itself() -> Result<()> {
    let home = tempfile::tempdir()?;
    let scope = home.path().canonicalize()?.join("node_modules/@openai");
    let script = scope.join("codex/bin/codex.js");
    let program = scope.join("codex/node_modules/@openai/codex-x/vendor/x/bin/codex");
    let another = home.path().join("vendor/codex");
    let link = home.path().join("codex");
    for file in [&script, &program, &another] {
        std::fs::create_dir_all(file.parent().context("no folder")?)?;
        std::fs::write(file, "")?;
    }
    std::os::unix::fs::symlink(&script, &link)?;
    let env: EnvMap = [("HOME".to_owned(), home.path().display().to_string())].into();
    let of = |provider| Helpers::of(provider, &[], "/w", &env);
    let (codex, claude) = (of(ProviderId::Codex), of(ProviderId::Claude));
    let found = |known: &Helpers, agent: String, own: String, more: &[&str]| {
        let mut rows = vec![row(10, 1, &agent), row(11, 10, &own)];
        rows.extend(more.iter().map(|line| row(12, 11, line)));
        child(&rows, 10, known).map(|p| p.pid)
    };
    let (program, another) = (program.display(), another.display());
    for script in [script.display(), link.display()] {
        let agent = || format!("node {script} resume x");
        let own = || format!("{program} resume x");
        assert_eq!(found(&codex, agent(), own(), &[]), None);
        assert_eq!(found(&codex, agent(), own(), &["make"]), Some(12));
        for other in [
            format!("{program} resume y"),
            format!("{another} resume x"),
            "codex resume x".into(),
        ] {
            assert_eq!(
                found(&codex, agent(), other.clone(), &[]),
                Some(11),
                "{other}"
            );
        }
        assert_eq!(found(&claude, agent(), own(), &[]), Some(11));
    }
    // Its first prompt is the name of a program.
    for (known, agent) in [(&claude, "claude make"), (&codex, "codex make")] {
        assert_eq!(
            found(known, agent.into(), "make".into(), &[]),
            Some(11),
            "{agent}"
        );
    }
    Ok(())
}

/// Codex runs code in a program of its own that lies beside it, and always starts it in the
/// same way. What only has that name, or that of Codex, is work.
#[test]
fn only_the_host_beside_it_is_a_part_of_codex() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path().canonicalize()?;
    for file in [
        "own/codex",
        "own/codex-code-mode-host",
        "other/codex",
        "other/codex-code-mode-host",
    ] {
        std::fs::create_dir_all(dir.join(file).parent().context("no folder")?)?;
        std::fs::write(dir.join(file), "")?;
    }
    std::os::unix::fs::symlink(dir.join("own/codex"), dir.join("codex"))?;
    let env: EnvMap = [("HOME".to_owned(), home.path().display().to_string())].into();
    let (own, dir) = (dir.join("own").display().to_string(), dir.display());
    let found = |provider, agent: &str, other: &str, more: &[&str]| {
        let mut rows = vec![row(10, 1, agent), row(11, 10, other)];
        rows.extend(more.iter().map(|line| row(12, 11, line)));
        child(&rows, 10, &Helpers::of(provider, &[], "/w", &env)).map(|p| p.pid)
    };
    let host = format!("{own}/codex-code-mode-host --listen grpc+stdio://");
    for agent in [format!("{own}/codex resume x"), format!("{dir}/codex")] {
        assert_eq!(
            found(ProviderId::Codex, &agent, &host, &[]),
            None,
            "{agent}"
        );
        assert_eq!(found(ProviderId::Codex, &agent, &host, &["make"]), Some(12));
        assert_eq!(found(ProviderId::Claude, &agent, &host, &[]), Some(11));
        for other in [
            format!("{dir}/other/codex-code-mode-host --listen grpc+stdio://"),
            "codex-code-mode-host --listen grpc+stdio://".into(),
            format!("{own}/codex-code-mode-host --listen grpc://127.0.0.1:80"),
            format!("{own}/codex-code-mode-host"),
            format!("{own}/codex app-server --listen unix:// --managed-daemon"),
            format!("{dir}/other/codex app-server"),
            "codex app-server".into(),
        ] {
            assert_eq!(
                found(ProviderId::Codex, &agent, &other, &[]),
                Some(11),
                "{other}"
            );
        }
    }
    // Nobody knows which one this is.
    assert_eq!(found(ProviderId::Codex, "codex", &host, &[]), Some(11));
    Ok(())
}

#[test]
fn a_shell_comes_back_as_it_was() {
    let words = |line: &str| -> Vec<String> { line.split(' ').map(str::to_owned).collect() };
    for plain in ["/usr/bin/zsh", "zsh -i", "bash --login -i"] {
        assert_eq!(plain_shell(&words(plain)), Some(words(plain)));
    }
    // There is no program of this name.
    assert_eq!(plain_shell(&words("-zsh")), Some(words("zsh -l")));
    for other in [
        "sh -c claude;make",
        "bash run.sh",
        "zsh -ic x",
        "make",
        "bash -s",
    ] {
        assert_eq!(plain_shell(&words(other)), None, "{other}");
    }
    let command = [
        "claude",
        "--name=it's",
        "--x",
        "a b",
        "{\"trust\":[\"/w\"]}",
    ]
    .map(String::from);
    let env = [("K".to_owned(), "$(v)".to_owned())].into();
    let argv = in_shell(&words("/usr/bin/zsh -i"), &env, &command).unwrap();
    assert_eq!(argv[..3], ["/usr/bin/zsh", "-i", "-ic"]);
    assert_eq!(
        argv[3],
        "env 'K=$(v)' claude '--name=it'\\''s' --x 'a b' '{\"trust\":[\"/w\"]}'; exec /usr/bin/zsh -i"
    );
    // The next time it is still known what the shell was.
    assert_eq!(plain_shell(&argv), Some(words("/usr/bin/zsh -i")));
    assert!(in_shell(&words("fish"), &env, &command).is_err());
}

#[test]
fn claude_starts_where_it_finds_its_conversation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let (top, deep) = (root.join("my.app"), root.join("my.app/src/x"));
    std::fs::create_dir_all(&deep)?;
    let name: String = (top.to_string_lossy().chars())
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let file = format!("/h/.claude/projects/{name}/talk.jsonl");
    let (deep, top) = (deep.to_string_lossy(), top.to_string_lossy());
    assert_eq!(claude_folder(&file, ["/", &deep]).as_deref(), Some(&*top));
    assert_eq!(claude_folder(&file, ["/", "/nowhere"]), None);
    Ok(())
}

/// Whoever writes and whoever puts it to sleep find each other.
#[tokio::test]
async fn nothing_is_given_to_one_that_falls_asleep() -> Result<()> {
    use crate::{courier::Route, mailbox::Kind};
    let nap = Nap::new().await?;
    let (mesh, id) = (&nap.f.mesh, &nap.f.pane.instance_id);
    let (hand, state) = mesh.hand(id).await?;
    assert_eq!(state, None);
    assert!(nap.sleep_now().await.is_err());
    drop(hand);
    // It has got a message and has not reported anything since.
    let long_ago = Utc::now() - chrono::Duration::hours(1);
    mesh.sleep
        .handed
        .lock()
        .unwrap()
        .insert(id.clone(), long_ago);
    let why = nap.sleep_now().await.expect_err("it sleeps").to_string();
    assert!(why.contains("works or waits"), "{why}");
    let sessions = SessionService::new(mesh.store.clone());
    let mut record = sessions.by_instance(id.as_str())?.context("no session")?;
    record.hook_at = Some(Utc::now().timestamp_millis());
    sessions.upsert(&record)?;
    // The turn that this message begins may be about to start.
    assert!(nap.sleep_now().await.is_err());
    record.hook_at = None;
    sessions.upsert(&record)?;
    assert!(nap.sleep_now().await.is_err());
    // An agent without hooks tells it by what it writes down.
    mesh.went_on(id, Utc::now() - chrono::Duration::minutes(1));
    nap.sleep_now().await?;
    assert_eq!(mesh.hand(id).await?.1, Some(SleepState::Asleep));
    let outcome = mesh.put(id, &Route::Mailbox, "news", true, Kind::News);
    assert_eq!(
        outcome.await,
        axon_dispatch::dispatch::WriteOutcome::ZeroWritten
    );
    nap.end().await;
    Ok(())
}

/// The daemon has stopped after it had noted that the agent is to end. If it had not
/// asked for it yet, the agent stays, and else there is no way back.
#[tokio::test]
async fn one_that_was_not_asked_to_end_stays() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let pane = mesh.live_pane(key).await?;
    let sleep = SleepService::new(mesh.store.clone());
    for is_asked in [false, true] {
        let Ready { bed, reported, .. } =
            mesh.bedtime(&pane).await?.map_err(anyhow::Error::from)?;
        sleep.begin(&bed, 1, Wish::Asked)?.map_err(Refused::from)?;
        if is_asked {
            assert!(!sleep.ask(&pane, Some(1))?, "a hook has come since");
            assert!(sleep.ask(&pane, reported)?);
            assert_eq!(sleep.stay(key, &pane.instance_id)?, Stay::Asked);
        }
        mesh.end_or_stay(key, &pane.instance_id).await?;
        if !is_asked {
            assert_eq!(nap.state().await?, None);
            assert_eq!(mesh.live_pane(key).await?.instance_id, pane.instance_id);
        }
    }
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    nap.end().await;
    Ok(())
}

/// What the phone does while the agent sleeps.
#[tokio::test]
async fn the_model_is_changed_once_it_is_awake() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0.5")?;
    mesh.awaken(key).await?;
    assert_eq!(nap.state().await?, None);
    // One that is awake is left alone.
    let id = nap.launch().await?;
    mesh.awaken(key).await?;
    assert_eq!(nap.launch().await?, id);
    nap.end().await;
    Ok(())
}

/// Its program is gone. The user is told so, and can try it again.
#[tokio::test]
async fn one_whose_program_is_gone_says_so() -> Result<()> {
    let nap = Nap::new().await?;
    let key = &nap.f.pane.pane_key;
    nap.sleep_now().await?;
    let kept = nap.f.mesh.kept(key).await?.context("no row")?;
    let program = &kept.launch.argv[0];
    std::fs::rename(program, format!("{program}.away"))?;
    for _ in 0..2 {
        nap.wake().await?;
        nap.until(Some(SleepState::Failed)).await?;
        let row = nap.f.mesh.sleeper(key).await?.context("no row")?;
        assert!(!row.error.is_empty());
    }
    nap.install("0")?;
    nap.wake().await?;
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

/// Its reply can be here before the news that it was woken for the dispatch.
#[tokio::test]
async fn a_reply_from_an_agent_that_was_woken_is_taken() -> Result<()> {
    let (_dir, gateway, _stop) =
        crate::peers::tests::node("gateway", "owner", "http://127.0.0.1:0".into())?;
    let request: DispatchRequest = serde_json::from_value(serde_json::json!({
        "dispatchId": "d-woken",
        "target": "owner:p-1",
        "channelId": "gateway/ch-1",
        "headline": "a task",
        "deliveryMode": "queue",
        "senderNodeId": "gateway",
    }))?;
    let receipt = |status, instance: &str| -> Result<DispatchReceipt> {
        Ok(DispatchReceipt {
            dispatch_id: request.dispatch_id.clone(),
            status,
            target_gate: None,
            target_instance_id: Some(instance.parse()?),
            moves: (instance == "woken").into(),
        })
    };
    let says = |node: &str, instance: &str| -> Result<_> {
        let notice = serde_json::json!({
            "task": [request, receipt(DispatchStatus::Delivered, instance)?],
            "notification": null,
        });
        Ok(crate::bus::notify_sender(
            axum::extract::State(gateway.clone()),
            axum::Extension(crate::auth::Sender(node.into())),
            axum::Json(serde_json::from_value(notice)?),
        ))
    };
    let service = DispatchService::new(gateway.store.clone());
    let queued = receipt(DispatchStatus::Queued, "asleep")?;
    gateway.origins().record(&request, &queued, None)?;
    // Only its own machine can say so.
    assert!(says("other", "woken")?.await.is_err());
    assert_eq!(service.receipt("d-woken")?.status, DispatchStatus::Queued);
    let _ = says("owner", "woken")?.await.map_err(|e| e.0)?;
    let now = service.receipt("d-woken")?;
    assert_eq!(now.status, DispatchStatus::Delivered);
    assert_eq!(now.target_instance_id, Some("woken".parse()?));
    Ok(())
}

#[tokio::test]
async fn a_key_that_changes_the_mode_is_noted() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, id) = (&nap.f.mesh, &nap.f.pane.instance_id);
    let begun = Some(chrono::Utc::now() - chrono::Duration::milliseconds(1));
    let sleep = SleepService::new(mesh.store.clone());
    mesh.note_input(id, b"text").await?;
    assert_eq!(mesh.drafts.lock().unwrap()[id].mode_key, None);
    // Also when it comes in two pieces, and whatever is open.
    nap.f.report(SessionStatus::Waiting)?;
    mesh.note_input(id, b"\x1b[").await?;
    mesh.note_input(id, b"Z").await?;
    let noted = mesh.drafts.lock().unwrap()[id].mode_key;
    assert!(noted >= begun);
    // The next daemon has to know it, too.
    nap.stored().await?;
    assert!(sleep.mode_key(id.as_str(), begun)?.is_some());
    // In one piece it is also a key of the dialog.
    mesh.drafts.lock().unwrap().get_mut(id).unwrap().dialog = Default::default();
    mesh.note_input(id, b"\x1b[Z").await?;
    let again = mesh.drafts.lock().unwrap()[id].mode_key;
    assert!(again > noted);
    let noted = again;
    nap.f.report(SessionStatus::Idle)?;
    mesh.note_input(id, b"\x15/permissions").await?;
    assert_eq!(mesh.drafts.lock().unwrap()[id].mode_key, noted);
    mesh.note_input(id, b"\r").await?;
    assert!(mesh.drafts.lock().unwrap()[id].mode_key > noted);
    Ok(())
}

impl Nap {
    fn at(&self, point: &'static str, change: impl Future<Output = ()> + Send + 'static) {
        let mut pauses = self.f.mesh.pauses.lock().unwrap();
        pauses.insert(point, Box::pin(change));
    }

    /// Until the database has every key that changes the mode.
    async fn stored(&self) -> Result<()> {
        let limit = Instant::now() + LONG;
        while (self.f.mesh).has_unstored_mode(&self.f.pane.instance_id) {
            anyhow::ensure!(Instant::now() < limit, "it is not stored");
            sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// The process of the second launch.
    async fn pid(&self) -> Result<u32> {
        let id = self.launch().await?;
        let tree = WorkspaceTreeService::new(self.f.mesh.store.clone());
        tree.instance(&id)?.child_pid.context("no process")
    }

    /// What Claude notes of itself changes.
    async fn notes(&self, from: &str, to: &str) -> Result<()> {
        let file = format!("config/sessions/{}.json", self.pid().await?);
        let file = self.f.dir().join(file);
        let text = std::fs::read_to_string(&file)?;
        anyhow::ensure!(text.contains(from), "{from} is not in {text}");
        Ok(std::fs::write(&file, text.replace(from, to))?)
    }

    fn written(&self) -> String {
        std::fs::read_to_string(self.f.dir().join("again")).unwrap_or_default()
    }

    /// What a client would ask about, for the launch that is there now.
    async fn typed(&self, conversation: &str) -> Result<Typed> {
        Ok(Typed {
            instance: self.launch().await?,
            conversation: conversation.into(),
        })
    }

    /// From a shell, and it asks something before it has an input box. Then it ends.
    async fn asks_at_start(&self) -> Result<()> {
        self.began_in_a_shell().await?;
        let program = self.f.dir().join("claude");
        std::fs::remove_file(&program)?;
        let script = "#!/bin/sh\necho 'trust it?'\nread answer\nexit 1\n";
        std::fs::write(&program, script)?;
        Ok(std::fs::set_permissions(
            &program,
            std::fs::Permissions::from_mode(0o755),
        )?)
    }

    async fn until_it_asks(&self) -> Result<()> {
        let (mux, pane) = (&self.f.mesh.mux, self.f.pane.pane_key.pane_id());
        let limit = Instant::now() + LONG;
        while !(mux.peek_capture(pane, 24, false).await).is_ok_and(|s| s.contains("trust it?")) {
            anyhow::ensure!(Instant::now() < limit, "it does not ask");
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }

    /// As if the user had started it from a shell.
    async fn began_in_a_shell(&self) -> Result<()> {
        let shell = vec![
            "/bin/bash".to_owned(),
            "--norc".into(),
            "--noprofile".into(),
        ];
        let env = &self.f.mesh.providers.env;
        let env = env_of_shell(&shell, env, "/", SHELL_WITHIN).await;
        let env = env.context("no shell")?;
        let kept = self.f.mesh.kept(&self.f.pane.pane_key).await?;
        let mut launch = kept.context("it is awake")?.launch;
        launch.shell = shell;
        launch.needs = compared_names()
            .filter(|name| env.contains_key(*name))
            .map(str::to_owned)
            .collect();
        self.set_launch(&launch)
    }

    fn set_launch(&self, launch: &Launch) -> Result<()> {
        let launch = serde_json::to_string(launch)?;
        rusqlite_at(&self.f.mesh)?.execute("UPDATE sleeping_agents SET launch_json=?", [launch])?;
        Ok(())
    }
}

/// Whoever wanted to end the first launch comes late, and finds the next one.
#[tokio::test]
async fn whoever_comes_late_does_not_end_the_next_launch() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key, first) = (&nap.f.mesh, &nap.f.pane.pane_key, &nap.f.pane.instance_id);
    nap.sleep_now().await?;
    nap.install("0.5")?;
    nap.wake().await?;
    let second = nap.launch().await?;
    mesh.end_or_stay(key, first).await?;
    assert_eq!(nap.state().await?, Some(SleepState::Waking));
    nap.until(None).await?;
    // It sleeps again, and has not been asked to end yet.
    let pane = mesh.live_pane(key).await?;
    let sleep = SleepService::new(mesh.store.clone());
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_instance(second.as_str())?;
    let mut record = record.context("no session")?;
    record.session.status = SessionStatus::Idle;
    record.state_known = true;
    sessions.upsert(&record)?;
    let bed = Bedtime {
        pane: pane.clone(),
        session_id: record.session.id,
        run_id: record.run_id,
        launch: Default::default(),
        cwd: "/w".into(),
        screen: String::new(),
        cols: 80,
        rows: 24,
    };
    sleep.begin(&bed, 1, Wish::Asked)?.map_err(Refused::from)?;
    mesh.end_or_stay(key, first).await?;
    assert_eq!(nap.state().await?, Some(SleepState::Ending));
    assert_eq!(nap.launch().await?, second);
    assert!(axon_mux::read_start_time(nap.pid().await?).is_some());
    nap.end().await;
    Ok(())
}

/// pi gives itself a title, so its command does not tell which conversation it has. Its
/// hook does.
#[tokio::test]
async fn one_that_hides_its_command_tells_its_conversation() -> Result<()> {
    let nap = Nap::of("pi", ProviderId::Pi).await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0")?;
    let kept = mesh.kept(key).await?.context("no row")?;
    nap.wake().await?;
    let id = nap.launch().await?;
    let limit = Instant::now() + LONG;
    while !nap.f.dir().join("again").exists() {
        anyhow::ensure!(Instant::now() < limit, "it does not start");
        sleep(Duration::from_millis(50)).await;
    }
    sleep(Duration::from_millis(600)).await;
    // Nobody knows yet where this would go.
    assert_eq!(nap.state().await?, Some(SleepState::Waking));
    assert!(!mesh.has_box_for(key, &nap.typed("talk").await?).await?);
    let tells = async |talk: &str| {
        let pane = mesh.live_pane(key).await?;
        let file = kept
            .launch
            .transcript
            .replace("talk.jsonl", &format!("{talk}.jsonl"));
        let hook = json!({"hook_event_name":"session_start","sessionId":talk,
            "paneId":key.pane_id(),"transcript_path":file});
        anyhow::ensure!(
            crate::runtime::hook_from(mesh, &pane, "pi", hook)?,
            "ignored"
        );
        anyhow::Ok(())
    };
    tells("talk").await?;
    nap.until(None).await?;
    let what = async || mesh.what_is_there(key, &id, "talk", Duration::ZERO).await;
    assert_eq!(what().await, There::Box);
    assert!(mesh.has_box_for(key, &nap.typed("talk").await?).await?);
    // The user has begun another one in it.
    tells("other").await?;
    assert_eq!(what().await, There::Moved);
    assert!(!mesh.has_box_for(key, &nap.typed("talk").await?).await?);
    nap.end().await;
    Ok(())
}

/// The user is told that, and not that something is wrong with its conversation.
#[tokio::test]
async fn one_that_hides_its_options_stays_awake() -> Result<()> {
    let nap = Nap::of("pi", ProviderId::Pi).await?;
    let mut rows = processes_of(&nap.f.pane).await?;
    rows[0].argv = ["pi", "", "", ""].map(str::to_owned).to_vec();
    let found = find(&rows).map_err(|why| anyhow::anyhow!(why))?;
    let why = again(&found).err().context("it could be started again")?;
    assert_eq!(why.code(), "options");
    nap.end().await;
    Ok(())
}

/// The shell greets the user before the agent and after it. Neither is why it ended.
#[test]
fn a_greeting_is_not_why_it_ended() {
    let screen = "Welcome to this machine\ncannot find that talk\n\n\
        Welcome to this machine\nme@here ~ $ ";
    assert_eq!(last_words(screen), Some("cannot find that talk"));
    assert_eq!(last_words("Welcome back\nWelcome back\n$ "), None);
}

/// The command that brings it back ends at once, and only the shell is left. That is
/// not the agent, so nobody writes to it, and nothing that waits is lost.
#[tokio::test]
async fn a_shell_without_its_agent_is_not_awake() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.began_in_a_shell().await?;
    let program = nap.f.dir().join("claude");
    std::fs::remove_file(&program)?;
    std::fs::write(
        &program,
        "#!/bin/sh\nsleep 0.5\necho 'cannot find that talk'\nexit 1\n",
    )?;
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))?;
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    assert_eq!(mesh.submit(&request).await?.status, DispatchStatus::Queued);
    nap.until(Some(SleepState::Failed)).await?;
    let why = mesh.sleeper(key).await?.context("no row")?.error;
    assert!(why.contains("cannot find that talk"), "{why}");
    assert_eq!(
        DispatchService::new(mesh.store.clone()).pending(key)?.len(),
        1
    );
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_pane(&key.to_string())?.context("no session")?;
    assert_eq!(record.native_session_id, "talk");

    nap.install("0.3")?;
    nap.wake().await?;
    nap.until(None).await?;
    nap.again("dispatch=d-1").await?;
    assert_eq!(nap.written().matches("dispatch=d-1").count(), 1);
    nap.end().await;
    Ok(())
}

/// The connection of whoever wakes it breaks off.
#[tokio::test]
async fn waking_goes_on_if_nobody_waits_for_it() -> Result<()> {
    let nap = Nap::new().await?;
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let (at, has_begun) = tokio::sync::oneshot::channel();
    nap.at("before it is started", async move {
        let _ = at.send(());
        sleep(Duration::from_millis(200)).await;
    });
    tokio::select! {
        woken = nap.wake() => anyhow::bail!("too early: {woken:?}"),
        begun = tokio::time::timeout(LONG, has_begun) => begun??,
    }
    assert_eq!(nap.state().await?, Some(SleepState::Waking));
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

/// While one looks at it, another one wakes it, and it is put to sleep again. What was
/// found out is not about this sleep, nor what the user has accepted.
#[tokio::test]
async fn one_that_was_awake_meanwhile_is_looked_at_again() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0")?;
    let kept = mesh.kept(key).await?.context("no row")?;
    let mut launch = kept.launch.clone();
    let missing = (COMPARED.iter()).find(|name| !mesh.providers.env.contains_key(**name));
    launch.needs.push((*missing.context("all are set")?).into());
    let change = mesh.env_change(&kept.row, &launch).await;
    let (change, _) = change.context("no change")?;
    let guard = mesh.lifecycle.lock().await;
    let (waker, accepted) = ((mesh.clone(), key.clone()), change.code.clone());
    let woken = tokio::spawn(async move { waker.0.wake_for(&waker.1, Some(accepted)).await });
    let limit = Instant::now() + LONG;
    while !mesh.sleep.starting.lock().unwrap().contains_key(key) {
        anyhow::ensure!(Instant::now() < limit, "nobody wakes it");
        sleep(Duration::from_millis(5)).await;
    }
    nap.set_launch(&launch)?;
    rusqlite_at(mesh)?.execute_batch(
        "UPDATE sessions SET instance_id='i-other' WHERE active=1;
         UPDATE sleeping_agents SET instance_id='i-other';",
    )?;
    drop(guard);
    assert_eq!(woken.await??, Some(SleepState::Failed));
    let row = mesh.sleeper(key).await?.context("no row")?;
    assert_eq!(row.change, Some(change));
    nap.end().await;
    Ok(())
}

/// Something has changed in its processes since it was looked at.
#[tokio::test]
async fn its_processes_are_looked_at_again_before_it_ends() -> Result<()> {
    let nap = Nap::new().await?;
    let pid = nap.f.pane.child_pid.context("no process")? as i32;
    let signal = move |signal| {
        // SAFETY: the process of this test, which nobody has waited for yet.
        unsafe { libc::kill(pid, signal) };
    };
    nap.at("a process before it ends", async move {
        signal(libc::SIGSTOP);
        sleep(Duration::from_millis(100)).await;
    });
    let slept = nap.sleep_now().await;
    signal(libc::SIGCONT);
    assert!(slept.is_err());
    assert_eq!(nap.state().await?, None);
    nap.sleep_now().await?;
    nap.end().await;
    Ok(())
}

/// The note that it was used is still on its way to the database.
#[tokio::test]
async fn one_that_was_just_used_is_not_unused() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let service = SleepService::new(mesh.store.clone());
    service.set_sleeps_after(Some(3600))?;
    let long_ago = Utc::now().timestamp() - 2 * 3600;
    let forget = || -> Result<()> {
        let file = rusqlite_at(mesh)?;
        file.execute("DELETE FROM pane_use", [])?;
        let row = (key.to_string(), long_ago);
        file.execute("INSERT INTO pane_use VALUES(?,?)", row)?;
        file.execute(
            "UPDATE sessions SET session_json=json_set(session_json,'$.updatedAt','2020-01-01T00:00:00Z')",
            [],
        )?;
        Ok(())
    };
    forget()?;
    let now = Utc::now().timestamp();
    mesh.sleep.used.lock().unwrap().insert(key.clone(), now);
    let why = mesh.sleep_now(key, Wish::Unused).await;
    assert!(why.expect_err("it sleeps").to_string().contains("changed"));
    assert_eq!(nap.state().await?, None);
    forget()?;
    mesh.sleep.used.lock().unwrap().clear();
    mesh.sleep_now(key, Wish::Unused).await?;
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    nap.end().await;
    Ok(())
}

/// A question comes up while a message is about to be written.
#[tokio::test]
async fn a_message_does_not_answer_a_question_that_comes_up() -> Result<()> {
    use crate::{courier::Route, mailbox::Kind};
    let nap = Nap::new().await?;
    let mesh = nap.f.mesh.clone();
    let id = nap.f.pane.instance_id.clone();
    let (asked, launch) = (mesh.clone(), id.clone());
    nap.at("a message in the hand", async move {
        let request = json!({"tool_name":"Bash","tool_input":{"command":"ls"}});
        let kind = axon_providers::NormalizedHookEventType::Permission;
        let mut dialogs = asked.dialogs.lock().unwrap();
        dialogs.report(&launch, kind, &request);
    });
    let _reader = mesh.mailboxes.full_reader(&id);
    let outcome = mesh.put(&id, &Route::Mailbox, "news", true, Kind::News);
    assert_eq!(
        outcome.await,
        axon_dispatch::dispatch::WriteOutcome::ZeroWritten
    );
    assert_eq!(nap.f.received().await?, "");
    nap.end().await;
    Ok(())
}

/// Another account or another path would go on with the conversation elsewhere.
#[tokio::test]
async fn another_environment_does_not_wake_it_by_itself() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0")?;
    let mut launch = mesh.kept(key).await?.context("no row")?.launch;
    launch.needs.push("ANTHROPIC_API_KEY".into());
    nap.set_launch(&launch)?;
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    assert_eq!(mesh.submit(&request).await?.status, DispatchStatus::Queued);
    // Also if the user only tries again: he may not have read why.
    let refused = async || -> Result<EnvChange> {
        nap.until(Some(SleepState::Failed)).await?;
        let view = mesh.local_topology().await?;
        let pane = view.panes.into_iter().find(|p| p.key == *key);
        let sleep = pane.and_then(|p| p.sleep).context("it is awake")?;
        sleep.change.context("it has failed for another reason")
    };
    for _ in 0..2 {
        assert_eq!(refused().await?.names, ["ANTHROPIC_API_KEY"]);
        let why = mesh.sleeper(key).await?.context("no row")?.error;
        assert!(
            why.ends_with("ANTHROPIC_API_KEY is not set any more"),
            "{why}"
        );
        nap.wake().await?;
    }
    let seen = refused().await?.code;
    // By now it is another change, which the user has not seen.
    launch.needs.push("OPENAI_API_KEY".into());
    nap.set_launch(&launch)?;
    let wake = |code: &str| mesh.wake_for(key, Some(code.to_owned()));
    assert_eq!(wake(&seen).await?, Some(SleepState::Failed));
    let now = refused().await?;
    assert_eq!(now.names, ["ANTHROPIC_API_KEY", "OPENAI_API_KEY"]);
    assert_ne!(now.code, seen);
    // The user has read that, and wants it.
    assert_eq!(wake(&now.code).await?, Some(SleepState::Waking));
    nap.again("dispatch=d-1").await?;
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

/// Whoever types to an agent that is awake does not wait for the database.
#[tokio::test]
async fn nobody_who_is_awake_waits_for_the_database() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key, id) = (&nap.f.mesh, &nap.f.pane.pane_key, &nap.f.pane.instance_id);
    let (busy, begun) = std::sync::mpsc::channel();
    let (free, held) = std::sync::mpsc::channel::<()>();
    let work = mesh.clone();
    let holder = tokio::spawn(async move {
        work.db(move |_| {
            let _ = busy.send(());
            let _ = held.recv_timeout(Duration::from_secs(20));
            Ok(())
        })
        .await
    });
    tokio::task::spawn_blocking(move || begun.recv_timeout(LONG)).await??;
    let ask = async {
        assert_eq!(mesh.hand(id).await?.1, None);
        assert!(mesh.sleeper(key).await?.is_none());
        assert_eq!(mesh.last_screen(key, 24, false).await?, None);
        assert_eq!(mesh.wake(key).await?, None);
        mesh.keys_wake(key).await?;
        mesh.hand_for_keys(key, id).await?;
        anyhow::Ok(())
    };
    let asked = tokio::time::timeout(Duration::from_secs(5), ask).await;
    let _ = free.send(());
    holder.await??;
    asked??;
    nap.end().await;
    Ok(())
}

/// As long as an update can put the database back, nothing happens that this one would
/// not know of.
#[tokio::test]
async fn an_update_that_may_go_back_comes_first() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = &nap.f.mesh;
    let notes = crate::update::Notes::beside(&mesh.config.db_path);
    let backup = notes.dir.join(crate::update::BACKUP);
    let a_while = Duration::from_millis(600);
    // One that was cut off has left this. Nobody goes back now.
    std::fs::create_dir(&backup)?;
    nap.sleep_now().await?;

    nap.install("0")?;
    let lock = notes.lock()?.context("no lock")?;
    // A message that is taken now would be gone with the new database.
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    let taken = tokio::time::timeout(a_while, mesh.submit(&request)).await;
    assert!(taken.is_err());
    let sessions = SessionService::new(mesh.store.clone());
    let record = sessions.by_pane(&nap.f.pane.pane_key.to_string())?;
    let record = record.context("no session")?;
    let body = json!({"text":"good morning","messageId":"m-1","origin":"iphone"});
    let post = http::Method::POST;
    let answer = crate::interaction::handle(mesh, record, "prompt", None, post, body);
    assert!(tokio::time::timeout(a_while, answer).await.is_err());
    let sql = "SELECT count(*) FROM delivery_queue";
    let queued = rusqlite_at(mesh)?.query_row(sql, [], |r| r.get::<_, i64>(0))?;
    assert_eq!(queued, 0);
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    assert!(tokio::time::timeout(a_while, nap.wake()).await.is_err());
    let key = &nap.f.pane.pane_key;
    let opens = tokio::time::timeout(a_while, Typist::of(mesh, key, false)).await;
    assert!(opens.is_err(), "it takes keys");
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    drop(lock);
    // It goes on by itself, although nobody waits for it any more.
    nap.until(None).await?;

    mesh.sleep.used.lock().unwrap().clear();
    let lock = notes.lock()?.context("no lock")?;
    let asked = tokio::time::timeout(a_while, nap.sleep_now()).await;
    assert!(asked.is_err());
    assert_eq!(nap.state().await?, None);
    // The new version has answered.
    std::fs::remove_dir(&backup)?;
    assert!(tokio::time::timeout(LONG, nap.sleep_now()).await.is_ok());
    drop(lock);
    nap.end().await;
    Ok(())
}

/// A variable that names the account or the server has another value, or the next launch
/// would get one that this one did not have. Values of secrets are not stored in any way.
#[tokio::test]
async fn another_account_or_server_is_noticed() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    let kept = mesh.kept(key).await?.context("no row")?;
    let (row, launch) = (&kept.row, &kept.launch);
    assert!(launch.checks.contains_key("HOME"), "{:?}", launch.checks);
    let home = std::env::var("HOME")?;
    let all = serde_json::to_string(&launch.checks)?;
    assert!(!all.contains(&home), "{all}");
    for name in COMPARED {
        assert!(!launch.checks.contains_key(*name), "{name}");
    }
    assert_eq!(mesh.env_change(row, launch).await, None);
    let change = async |edit: &dyn Fn(&mut Launch)| {
        let mut launch = launch.clone();
        edit(&mut launch);
        mesh.env_change(row, &launch).await.context("no change")
    };
    // As if it had been put to sleep with this one.
    let was = |value: &str| {
        let check = mesh.check_of("HOME", value);
        move |launch: &mut Launch| drop(launch.checks.insert("HOME".into(), check.clone().unwrap()))
    };
    let (first, why) = change(&was("/home/other")).await?;
    assert_eq!(first.names, ["HOME"]);
    assert!(why.ends_with("HOME has another value"), "{why}");
    // Its shell sets one now, which it did not have.
    let name = "CLAUDE_CONFIG_DIR";
    let files = nap.f.dir().join("sets");
    std::fs::write(&files, format!("export {name}=/other\n"))?;
    let shell = ["/bin/bash", "--rcfile", files.to_str().context("no path")?];
    let sets = |launch: &mut Launch| {
        launch.shell = shell.map(str::to_owned).to_vec();
        launch.needs.push("PATH".into());
        launch.env.remove(name);
    };
    let (other, why) = change(&sets).await?;
    assert_eq!(other.names, [name]);
    assert!(why.ends_with("is set now"), "{why}");
    assert_ne!(first.code, other.code);
    // The same one has yet another value. Of a secret, nobody can tell.
    let sets_it = async |name: &str, value: &str| {
        std::fs::write(&files, format!("export {name}={value}\n"))?;
        anyhow::Ok(change(&sets).await?.0.code)
    };
    assert_ne!(sets_it(name, "/third").await?, other.code);
    // Of a secret nothing is stored, but this daemon still sees that it is another one.
    let secret = "ANTHROPIC_API_KEY";
    let code = sets_it(secret, "a").await?;
    assert_eq!(sets_it(secret, "a").await?, code);
    assert_ne!(sets_it(secret, "b").await?, code);
    nap.end().await;
    Ok(())
}

/// Its shell does not say what it sets. That is not the same as no change.
#[tokio::test]
async fn an_environment_that_cannot_be_read_does_not_wake_it() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0")?;
    nap.began_in_a_shell().await?;
    let mut launch = mesh.kept(key).await?.context("no row")?.launch;
    let shell = std::mem::replace(&mut launch.shell, vec!["/no/such/bash".into()]);
    nap.set_launch(&launch)?;
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    assert_eq!(mesh.submit(&request).await?.status, DispatchStatus::Queued);
    nap.until(Some(SleepState::Failed)).await?;
    let row = mesh.sleeper(key).await?.context("no row")?;
    assert_eq!(row.error, "its environment cannot be read");
    assert_eq!(row.change.context("no change")?.names, [""; 0]);
    launch.shell = shell;
    nap.set_launch(&launch)?;
    assert_eq!(nap.wake().await?, Some(SleepState::Waking));
    nap.again("dispatch=d-1").await?;
    nap.until(None).await?;
    nap.end().await;
    Ok(())
}

/// The files of a shell can set something else in the folder of the agent.
#[tokio::test]
async fn a_shell_is_asked_in_the_folder_of_the_agent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path().canonicalize()?;
    std::fs::write(home.join(".bashrc"), "export OPENAI_BASE_URL=\"at $PWD\"\n")?;
    std::fs::create_dir(home.join("work"))?;
    let folder = home.join("work").display().to_string();
    let env: EnvMap = [
        ("HOME".to_owned(), home.display().to_string()),
        ("PATH".to_owned(), std::env::var("PATH")?),
    ]
    .into();
    let shell = ["/bin/bash".to_owned()];
    let found = env_of_shell(&shell, &env, &folder, SHELL_WITHIN).await;
    let found = found.context("no answer")?;
    assert_eq!(found["OPENAI_BASE_URL"], format!("at {folder}"));
    Ok(())
}

/// It was started with one conversation, and says since that it has another one.
#[tokio::test]
async fn its_own_word_counts_more_than_its_command() -> Result<()> {
    let nap = Nap::of("pi", ProviderId::Pi).await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let kept = mesh.kept(key).await?.context("no row")?;
    nap.wake().await?;
    let id = nap.launch().await?;
    let tells = |talk: &str| {
        let file = (kept.launch.transcript).replace("talk.jsonl", &format!("{talk}.jsonl"));
        json!({"hook_event_name":"session_start","sessionId":talk,
            "paneId":key.pane_id(),"transcript_path":file})
    };
    let sessions = SessionService::new(mesh.store.clone());
    let record = (sessions.by_instance(id.as_str())?).context("no session")?;
    // As its open files show it, without a word of its hooks.
    let has = |talk: &str| {
        let mut record = record.clone();
        (record.native_session_id, record.hook_at) = (talk.into(), None);
        sessions.upsert(&record)
    };
    // This is in every command that there is.
    has("pi")?;
    let what = async || mesh.what_is_there(key, &id, "pi", Duration::ZERO).await;
    let limit = Instant::now() + LONG;
    while what().await != There::Box {
        anyhow::ensure!(Instant::now() < limit, "{:?}", what().await);
        sleep(Duration::from_millis(50)).await;
    }
    has("walk")?;
    assert_eq!(what().await, There::Moved);
    has("pi")?;
    assert_eq!(what().await, There::Box);
    let pane = mesh.live_pane(key).await?;
    assert!(crate::runtime::hook_from(mesh, &pane, "pi", tells("walk"))?);
    assert_eq!(what().await, There::Moved);
    nap.end().await;
    Ok(())
}

/// The phone has written for its conversation. While it wakes up, another one begins.
#[tokio::test]
async fn a_message_does_not_go_to_another_conversation() -> Result<()> {
    let nap = Nap::of("pi", ProviderId::Pi).await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let kept = mesh.kept(key).await?.context("no row")?;
    let sessions = SessionService::new(mesh.store.clone());
    let record = || -> Result<SessionRecord> {
        let record = sessions.by_pane(&key.to_string())?;
        record.context("no session")
    };
    let body = json!({"text":"good morning","messageId":"m-1","origin":"iphone"});
    let method = http::Method::POST;
    crate::interaction::handle(mesh, record()?, "prompt", None, method, body).await?;
    nap.until(Some(SleepState::Waking)).await?;
    // That is known before its process is there.
    let limit = Instant::now() + LONG;
    while nap.launch().await.is_err() {
        anyhow::ensure!(Instant::now() < limit, "it is not started");
        sleep(Duration::from_millis(5)).await;
    }
    let pane = mesh.live_pane(key).await?;
    let file = (kept.launch.transcript).replace("talk.jsonl", "walk.jsonl");
    let hook = json!({"hook_event_name":"session_start","sessionId":"walk",
        "paneId":key.pane_id(),"transcript_path":file});
    assert!(crate::runtime::hook_from(mesh, &pane, "pi", hook)?);
    // It is there, and the user sees that it waits for a word of his.
    let session = record()?.session;
    assert!(session.queue_paused);
    assert_eq!(session.queue.len(), 1);
    SleepService::new(mesh.store.clone()).show(key, &pane.instance_id)?;
    nap.until(None).await?;
    sleep(Duration::from_millis(600)).await;
    assert_eq!(nap.written(), "");
    assert_eq!(record()?.session.queue.len(), 1);
    DispatchService::new(mesh.store.clone()).resume(key)?;
    mesh.notify.notify_one();
    nap.again("good morning").await?;
    nap.end().await;
    Ok(())
}

/// It asks something before it is up. The user answers in its terminal, and it ends. The
/// shell is the user's now, and nothing waits for ever.
#[tokio::test]
async fn an_answer_that_ends_it_leaves_the_shell_to_the_user() -> Result<()> {
    for restarts in [false, true] {
        an_answer_ends_it(restarts).await?;
    }
    Ok(())
}

async fn an_answer_ends_it(restarts: bool) -> Result<()> {
    let mut nap = Nap::new().await?;
    let key = &nap.f.pane.pane_key.clone();
    let mesh = &nap.f.mesh.clone();
    nap.sleep_now().await?;
    nap.asks_at_start().await?;
    nap.wake().await?;
    let id = nap.launch().await?;
    let sessions = SessionService::new(mesh.store.clone());
    for (n, text) in ["good morning", "and this"].into_iter().enumerate() {
        let record = sessions.by_pane(&key.to_string())?.context("no session")?;
        let body = json!({"text":text,"messageId":format!("m-{n}"),"origin":"iphone"});
        let method = http::Method::POST;
        crate::interaction::handle(mesh, record, "prompt", None, method, body).await?;
    }
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    assert_eq!(mesh.submit(&request).await?.status, DispatchStatus::Queued);
    nap.until_it_asks().await?;
    // Nobody can type to it before the user can see that.
    let soon = Duration::from_millis(300);
    assert!(
        tokio::time::timeout(soon, Typist::of(mesh, key, false))
            .await
            .is_err()
    );
    SleepService::new(mesh.store.clone()).show(key, &id)?;
    drop(tokio::time::timeout(LONG, Typist::of(mesh, key, false)).await??);
    mesh.keys_wake(key).await?;
    if restarts {
        nap.work.abort();
        let _ = (&mut nap.work).await;
    }
    let write = mesh.mux.write_control_input(key.pane_id(), &id, b"no\r");
    mesh.write_keys(&id, b"no\r", write).await?;
    if restarts {
        nap.f.restart().await?;
        nap.f.mesh.resume_sleepers().await?;
        nap.work = at_work(&nap.f);
    }
    let mesh = &nap.f.mesh.clone();
    nap.until(None).await?;
    let limit = Instant::now() + LONG;
    while mesh.wakes_up(&id) {
        anyhow::ensure!(Instant::now() < limit, "it is still followed");
        sleep(Duration::from_millis(20)).await;
    }
    // The same launch, with nothing in it but the shell.
    assert_eq!(nap.launch().await?, id);
    let rows = mesh.mux.inspect_pane_processes(key.pane_id()).await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    // Nothing was written there, and everybody hears that it was not delivered.
    let shown = mesh.mux.peek_capture(key.pane_id(), 24, false).await?;
    assert!(
        !shown.contains("dispatch=") && !shown.contains("morning"),
        "{shown}"
    );
    let dispatches = DispatchService::new(mesh.store.clone());
    assert!(dispatches.pending(key)?.is_empty());
    assert_eq!(
        dispatches.receipt("d-1")?.status,
        DispatchStatus::PaneNotFound
    );
    assert_eq!(
        nap.f.notices.drain_lost(),
        [axon_proto::words::these_not_delivered(2, "good morning")]
    );
    nap.end().await;
    Ok(())
}

/// Whoever asks a shell waits only for a while, or goes away. Neither the shell stays, nor
/// what its files have begun.
#[tokio::test]
async fn a_shell_that_does_not_answer_is_ended() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path().canonicalize()?;
    std::fs::write(
        home.join(".bashrc"),
        "echo $$ > ~/shell\nsleep 300 &\necho $! > ~/other\nwait\n",
    )?;
    let env: EnvMap = [
        ("HOME".to_owned(), home.display().to_string()),
        ("PATH".to_owned(), std::env::var("PATH")?),
    ]
    .into();
    let shell = ["/bin/bash".to_owned()];
    for is_left in [false, true] {
        let _ = std::fs::remove_file(home.join("other"));
        let pid = async |name: &str| -> Result<i32> {
            let limit = Instant::now() + LONG;
            loop {
                let text = std::fs::read_to_string(home.join(name)).unwrap_or_default();
                if text.ends_with('\n') {
                    return Ok(text.trim().parse()?);
                }
                anyhow::ensure!(Instant::now() < limit, "no {name}");
                sleep(Duration::from_millis(20)).await;
            }
        };
        let (shell, env) = (shell.clone(), env.clone());
        let within = if is_left {
            LONG
        } else {
            Duration::from_secs(2)
        };
        let asks = tokio::spawn(async move { env_of_shell(&shell, &env, "/", within).await });
        let pids = [pid("other").await?, pid("shell").await?];
        if is_left {
            asks.abort();
            assert!(asks.await.is_err());
        } else {
            assert!(asks.await?.is_none());
        }
        let limit = Instant::now() + Duration::from_secs(5);
        // SAFETY: signal 0 only asks whether it is there.
        while pids.iter().any(|pid| unsafe { libc::kill(*pid, 0) } == 0) {
            anyhow::ensure!(Instant::now() < limit, "{pids:?} are still there");
            sleep(Duration::from_millis(20)).await;
        }
    }
    Ok(())
}

/// Nor does a test that fails leave a launch that came after the first.
#[tokio::test]
async fn a_test_that_fails_leaves_no_later_launch() -> Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let test = tokio::spawn(async move {
        let nap = Nap::new().await.unwrap();
        nap.sleep_now().await.unwrap();
        nap.install("0").unwrap();
        nap.began_in_a_shell().await.unwrap();
        nap.wake().await.unwrap();
        let mux = &nap.f.mesh.mux;
        let rows = mux.inspect_pane_processes("p-target").await.unwrap();
        tx.send([rows[0].pid, rows[0].ppid]).unwrap();
        panic!("on purpose");
    });
    let pids = rx.await?;
    assert!(test.await.unwrap_err().is_panic());
    let ended = crate::agent_fixture::tests::all_end(pids).await;
    assert!(ended, "still running: {pids:?}");
    Ok(())
}

/// Shift+Tab, while another process writes to the database.
#[tokio::test]
async fn a_mode_key_does_not_wait_for_the_database() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, id) = (&nap.f.mesh, &nap.f.pane.instance_id);
    let mut typist = Typist::new(mesh, &nap.f.pane.pane_key).await?;
    typist.types("a")?;
    assert_eq!(nap.f.received().await?, "a");
    let begun = Some(Utc::now() - chrono::Duration::milliseconds(1));
    let other = rusqlite_at(mesh)?;
    other.execute_batch("BEGIN IMMEDIATE")?;
    for n in 1..4 {
        let pressed = Instant::now();
        typist.types("\x1b[Z")?;
        while nap.f.received_now()?.len() < 1 + 3 * n {
            anyhow::ensure!(pressed.elapsed() < LONG, "it is lost");
            sleep(Duration::from_millis(1)).await;
        }
        let took = pressed.elapsed();
        println!("Shift+Tab {n}: {:.1} ms", took.as_secs_f64() * 1000.0);
        assert!(took < Duration::from_millis(50), "{took:?}");
    }
    assert!(mesh.has_unstored_mode(id));
    other.execute_batch("ROLLBACK")?;
    nap.stored().await?;
    let stored = SleepService::new(mesh.store.clone()).mode_key(id.as_str(), begun)?;
    assert!(stored.is_some());
    Ok(())
}

/// As long as the next daemon would not know of it.
#[tokio::test]
async fn it_stays_awake_until_a_mode_key_is_stored() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, id) = (&nap.f.mesh, &nap.f.pane.instance_id);
    let unstored = mesh.sleep.unstored();
    unstored.lock().unwrap().insert(id.clone(), Utc::now());
    let why = nap.sleep_now().await.expect_err("it sleeps").to_string();
    assert!(why.contains("changed"), "{why}");
    unstored.lock().unwrap().clear();
    nap.sleep_now().await?;
    nap.end().await;
    Ok(())
}

/// Its terminal is covered first. A key that was on its way then, or anybody who wants it
/// after all, still finds it awake.
#[tokio::test]
async fn it_goes_on_if_it_is_wanted_within_the_last_second() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (nap.f.mesh.clone(), nap.f.pane.pane_key.clone());
    let late = Duration::from_millis(500);
    for wanted in ["a request", "its terminal", "a key"] {
        let mut typist = Typist::of(&mesh, &key, true).await?;
        let (m, k) = (mesh.clone(), key.clone());
        let (at, done) = tokio::sync::oneshot::channel();
        nap.at("a process before it ends", async move {
            tokio::spawn(async move {
                sleep(late).await;
                let is_done = match wanted {
                    "a request" => matches!(m.wake(&k).await, Ok(None)),
                    "its terminal" => typist.send(Payload::Shown(true), 0).is_ok(),
                    _ => typist.types("x").is_ok(),
                };
                let _ = at.send((typist, is_done));
            });
        });
        let why = nap.sleep_now().await.expect_err(wanted).to_string();
        assert!(why.contains("changed"), "{why}");
        let (mut typist, is_done) = done.await?;
        assert!(is_done, "{wanted}");
        assert_eq!(nap.state().await?, None, "{wanted}");
        assert_eq!(nap.launch().await?, nap.f.pane.instance_id);
        if wanted == "a request" {
            assert_eq!(nap.f.received_now()?, "");
        }
        typist.send(Payload::Shown(false), 0)?;
        let limit = Instant::now() + LONG;
        while mesh.is_watched(&nap.f.pane.instance_id) {
            anyhow::ensure!(Instant::now() < limit, "it is still shown");
            sleep(Duration::from_millis(20)).await;
        }
    }
    assert_eq!(nap.f.received().await?, "x");
    nap.end().await;
    Ok(())
}

/// Two terminals have it open, and a key comes from each. The first one cancels the sleep, so
/// the other finds nothing to cancel any more.
#[tokio::test]
async fn keys_from_two_terminals_both_arrive() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (nap.f.mesh.clone(), nap.f.pane.pane_key.clone());
    let id = nap.f.pane.instance_id.clone();
    let (at, done) = tokio::sync::oneshot::channel();
    nap.at("a process before it ends", async move {
        let hand = || async { mesh.hand_for_keys(&key, &id).await.is_ok() };
        let hands = futures_util::future::join_all((0..8).map(|_| hand())).await;
        let _ = at.send(hands);
    });
    nap.sleep_now().await.expect_err("it sleeps");
    assert_eq!(done.await?, [true; 8]);
    assert_eq!(nap.state().await?, None);
    // There is none without its agent.
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    assert!((mesh.hand_for_keys(key, &nap.f.pane.instance_id).await).is_err());
    nap.end().await;
    Ok(())
}

/// The terminal page of the iPhone asks for a conversation, here or over another computer. It
/// knows nothing of sleep.
#[tokio::test]
async fn the_terminal_of_the_phone_wakes_it() -> Result<()> {
    use crate::term::legacy::{Subscriptions, resolve};
    let nap = Nap::new().await?;
    let mesh = &nap.f.mesh;
    let sessions = SessionService::new(mesh.store.clone());
    let id = record_id(&sessions, &nap)?;
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let of = axum::extract::Path(id.clone());
    let found = resolve(axum::extract::State(mesh.clone()), of).await;
    let axum::Json((_, launch)) = found.map_err(|_| anyhow::anyhow!("no terminal"))?;
    assert_eq!(launch, nap.launch().await?);
    assert_ne!(launch, nap.f.pane.instance_id);
    nap.end().await;
    let nap = Nap::new().await?;
    let mesh = &nap.f.mesh;
    let id = record_id(&SessionService::new(mesh.store.clone()), &nap)?;
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let (mut terminals, mut frames) = Subscriptions::new();
    let ask = |kind: &str| json!({"type":kind,"sessionId":id,"cols":80,"rows":24,"text":"good"});
    terminals.handle(mesh, &ask("terminal.subscribe")).await?;
    loop {
        let frame = tokio::time::timeout(LONG, frames.recv()).await?;
        let Some(event) = frame.context("no connection")?.current() else {
            continue;
        };
        assert_ne!(event.event_type, "terminal.closed", "{}", event.payload);
        if event.payload["leaseGranted"] == true {
            break;
        }
    }
    terminals.handle(mesh, &ask("terminal.input")).await?;
    nap.again("good").await?;
    nap.end().await;
    Ok(())
}

/// The phone asks for a terminal until it is told how that has ended.
async fn told_to_the_phone(mesh: &Mesh, id: &str) -> Result<bool> {
    use crate::term::legacy::Subscriptions;
    let (mut terminals, mut frames) = Subscriptions::new();
    let ask = json!({"type":"terminal.subscribe","sessionId":id,"cols":80,"rows":24});
    terminals.handle(mesh, &ask).await?;
    loop {
        let frame = tokio::time::timeout(LONG, frames.recv()).await?;
        match frame.context("no connection")?.current() {
            Some(event) if event.event_type == "terminal.closed" => return Ok(false),
            Some(event) if event.payload["leaseGranted"] == true => return Ok(true),
            _ => {}
        }
    }
}

/// It ends right after each start, for example because an update does not know its options.
#[tokio::test]
async fn the_phone_starts_it_only_once() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = &nap.f.mesh;
    let id = record_id(&SessionService::new(mesh.store.clone()), &nap)?;
    nap.sleep_now().await?;
    let (dir, program) = (nap.f.dir(), nap.f.dir().join(nap.program));
    let script = format!(
        "#!/bin/sh\necho x >> '{}/starts'\nsleep 0.3\nexit 1\n",
        dir.display()
    );
    std::fs::write(dir.join("new"), script)?;
    std::fs::set_permissions(dir.join("new"), std::fs::Permissions::from_mode(0o755))?;
    std::fs::rename(dir.join("new"), program)?;
    let starts = || std::fs::read_to_string(dir.join("starts")).map(|all| all.lines().count());
    assert!(!told_to_the_phone(mesh, &id).await?);
    nap.until(Some(SleepState::Failed)).await?;
    sleep(Duration::from_secs(2)).await;
    assert_eq!(starts()?, 1);
    // Nor does it start one that has failed before.
    assert!(!told_to_the_phone(mesh, &id).await?);
    assert_eq!(starts()?, 1);
    nap.end().await;
    Ok(())
}

/// A computer or a message wakes it, and its process is not there yet.
#[tokio::test]
async fn the_phone_waits_for_one_that_somebody_else_wakes() -> Result<()> {
    let nap = Nap::new().await?;
    let mesh = nap.f.mesh.clone();
    let id = record_id(&SessionService::new(mesh.store.clone()), &nap)?;
    nap.sleep_now().await?;
    nap.install("0.3")?;
    let (at, answer) = tokio::sync::oneshot::channel();
    nap.at("before it is started", async move {
        let phone = tokio::spawn(async move { told_to_the_phone(&mesh, &id).await });
        sleep(Duration::from_millis(500)).await;
        let _ = at.send(phone);
    });
    assert_eq!(nap.wake().await?, Some(SleepState::Waking));
    assert!(answer.await?.await??, "the phone is told that it is closed");
    assert_eq!(
        std::fs::read_to_string(nap.f.dir().join("args"))?
            .lines()
            .count(),
        1
    );
    nap.end().await;
    Ok(())
}

/// Later than that there is no way back. The key is lost, and its stream says so. It never
/// gets to the next launch.
#[tokio::test]
async fn a_key_that_comes_too_late_goes_nowhere() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let mut typist = Typist::of(mesh, key, true).await?;
    let pid = nap.f.pane.child_pid.context("no process")?;
    let types = tokio::spawn(async move {
        while axon_mux::read_start_time(pid).is_some() {
            tokio::task::yield_now().await;
        }
        // The stream may have ended before.
        let _ = typist.types("lost");
        typist.end().await
    });
    nap.sleep_now().await?;
    assert_eq!(tokio::time::timeout(LONG, types).await??, "pane_asleep");
    assert_eq!(nap.f.received_now()?, "");
    nap.install("0")?;
    nap.wake().await?;
    nap.until(None).await?;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(nap.written(), "");
    nap.end().await;
    Ok(())
}

/// A client keeps what was typed for a sleeper until it hears that the program has it.
#[tokio::test]
async fn a_client_hears_when_its_text_is_written_and_only_then() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let mut typist = Typist::of(mesh, key, true).await?;
    // A key of its own before it, and another one behind it, which nobody confirms.
    typist.types("a")?;
    assert!(typist.is_written(7, "bc").await?);
    typist.types("d")?;
    assert!(typist.is_written(8, "").await?);
    assert_eq!(nap.f.received().await?, "abcd");
    nap.end().await;
    let nap = Nap::new().await?;
    let mut typist = Typist::of(&nap.f.mesh, &nap.f.pane.pane_key, true).await?;
    let pid = nap.f.pane.child_pid.context("no process")?;
    let types = tokio::spawn(async move {
        while axon_mux::read_start_time(pid).is_some() {
            tokio::task::yield_now().await;
        }
        typist.is_written(9, "lost").await.unwrap_or(false)
    });
    nap.sleep_now().await?;
    assert!(!tokio::time::timeout(LONG, types).await??);
    nap.end().await;
    Ok(())
}

/// A computer stays connected to all its panes, and tells which of them it shows. Of one
/// that does not tell nobody knows.
#[tokio::test]
async fn only_what_is_shown_stays_awake() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let settles = async |is_watched: bool| {
        let limit = Instant::now() + LONG;
        while mesh.is_watched(&nap.f.pane.instance_id) != is_watched {
            anyhow::ensure!(Instant::now() < limit, "not {is_watched}");
            sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    };
    let mut typist = Typist::of(mesh, key, false).await?;
    let why = nap.sleep_now().await.expect_err("it sleeps").to_string();
    assert!(why.contains("it is shown"), "{why}");
    // One that comes back in the background does not use it, nor does it then go on.
    typist.send(Payload::Shown(false), 0)?;
    settles(false).await?;
    mesh.sleep.used.lock().unwrap().clear();
    for payload in [Payload::Pause, Payload::Resume] {
        typist.send(payload, 0)?;
        // Otherwise the client would not tell any more what it shows.
        assert!(typist.state().await?.hears_shown);
    }
    drop(Typist::of(mesh, key, true).await?);
    sleep(Duration::from_millis(200)).await;
    assert!(!mesh.is_watched(&nap.f.pane.instance_id));
    assert!(mesh.sleep.used.lock().unwrap().is_empty());
    typist.send(Payload::Shown(true), 0)?;
    settles(true).await?;
    assert!(mesh.sleep.used.lock().unwrap().contains_key(key));
    typist.send(Payload::Shown(false), 0)?;
    settles(false).await?;
    // The user wants it from the window that shows it. That it is covered comes over another
    // connection than the wish, and a moment after it.
    typist.send(Payload::Shown(true), 0)?;
    settles(true).await?;
    let (slept, sent) = tokio::join!(nap.sleep_now(), async {
        sleep(Duration::from_millis(200)).await;
        typist.send(Payload::Shown(false), 0)
    });
    sent?;
    slept?;
    nap.end().await;
    Ok(())
}

/// A client asks before it sends what was typed meanwhile.
#[tokio::test]
async fn it_tells_whether_its_box_takes_text() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    let first = nap.typed("talk").await?;
    nap.sleep_now().await?;
    assert!(!mesh.has_box_for(key, &first).await?);
    nap.install("0.5")?;
    nap.wake().await?;
    let typed = nap.typed("talk").await?;
    // That takes until it is there.
    assert!(mesh.has_box_for(key, &typed).await?);
    nap.until(None).await?;
    let asked = Instant::now();
    assert!(!mesh.has_box_for(key, &first).await?);
    assert!(asked.elapsed() < BOX_WITHIN, "that launch has gone");
    assert!(!mesh.has_box_for(key, &nap.typed("walk").await?).await?);
    // Nobody can tell whether that is the one.
    assert!(mesh.has_box_for(key, &nap.typed("").await?).await.is_err());
    for (from, to, takes) in [
        ("\"idle\"", "\"busy\"", true),
        ("\"busy\"", "\"waiting\"", false),
        ("\"waiting\"", "\"idle\"", true),
        ("\"talk\"", "\"walk\"", false),
        ("\"walk\"", "\"talk\"", true),
    ] {
        nap.notes(from, to).await?;
        assert_eq!(mesh.has_box_for(key, &typed).await?, takes, "{to}");
    }
    // Somebody else has typed there.
    let mut typist = Typist::of(mesh, key, false).await?;
    typist.types("x")?;
    nap.again("x").await?;
    assert!(!mesh.has_box_for(key, &typed).await?);
    nap.end().await;
    Ok(())
}

/// It was seen asleep. Until the message is stored, it has woken up, and the user has ended
/// it. There is nobody to wait for, also if the user wants it to wait.
#[tokio::test]
async fn a_message_does_not_wait_in_a_shell() -> Result<()> {
    for delivery in ["queue", "auto"] {
        let nap = Nap::new().await?;
        let mesh = nap.f.mesh.clone();
        let key = nap.f.pane.pane_key.clone();
        nap.sleep_now().await?;
        nap.asks_at_start().await?;
        let record = SessionService::new(mesh.store.clone()).by_pane(&key.to_string())?;
        let record = record.context("no session")?;
        let nap = Arc::new(nap);
        let (user, at) = (nap.clone(), "it was seen asleep");
        nap.at(at, async move {
            let ends = async {
                user.wake().await?;
                user.until_it_asks().await?;
                let (mesh, id) = (&user.f.mesh, user.launch().await?);
                let key = &user.f.pane.pane_key;
                SleepService::new(mesh.store.clone()).show(key, &id)?;
                let write = (mesh.mux).write_control_input(key.pane_id(), &id, b"no\r");
                mesh.write_keys(&id, b"no\r", write).await?;
                user.until(None).await
            };
            ends.await.unwrap();
        });
        let body = json!({"text":"good morning","messageId":"m-1","origin":"iphone",
            "delivery":delivery});
        let method = http::Method::POST;
        let answer = crate::interaction::handle(&mesh, record, "prompt", None, method, body).await;
        assert!(answer.is_err(), "{delivery}: {answer:?}");
        let pending = DispatchService::new(mesh.store.clone()).pending(&key)?;
        assert!(pending.is_empty(), "{delivery}");
        let shown = mesh.mux.peek_capture(key.pane_id(), 24, false).await?;
        assert!(!shown.contains("morning"), "{shown}");
        let _ = crate::panes::close(mesh, key, false).await;
    }
    Ok(())
}
