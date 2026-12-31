use std::os::unix::fs::PermissionsExt;

use axon_dispatch::DispatchService;
use axon_proto::{
    v1::SessionStatus,
    v2::{DispatchDeliveryMode, DispatchReceipt, DispatchRequest, DispatchStatus},
};

use super::*;
use crate::agent_fixture::AgentFixture;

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

const TALK: &str = r#"{"type":"user"}
{"type":"assistant"}
{"type":"permission-mode","permissionMode":"plan"}
"#;

/// An agent with a conversation, and the daemon at work.
struct Nap {
    f: AgentFixture,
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
        let f = AgentFixture::new().await?;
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
        Ok(Self { f, work })
    }

    /// The program that the next launch finds. It needs so long for its input box.
    fn install(&self, seconds: &str) -> Result<()> {
        let dir = self.f.dir().display().to_string();
        std::fs::create_dir_all(self.f.dir().join("real"))?;
        std::fs::create_dir_all(self.f.dir().join("config/sessions"))?;
        let real = self.f.dir().join("real/claude");
        if !real.exists() {
            crate::tests::copy_cat(&real)?;
        }
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> '{dir}/args'\necho $$ > '{dir}/pid'\nstty raw -echo\n\
             sleep {seconds}\n{}\nprintf '\\033[?2004h'\nexec '{dir}/real/claude' >> '{dir}/again'\n",
            notes_itself(&dir)
        );
        let new = self.f.dir().join("new");
        std::fs::write(&new, script)?;
        std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755))?;
        Ok(std::fs::rename(new, self.f.dir().join("claude"))?)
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
        self.f.mesh.sleep_now(&self.f.pane.pane_key).await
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
    let row = mesh.sleeper(key).await?.context("no row")?;
    assert!(without_colours(&row.screen).contains("the last picture"));

    nap.install("0.5")?;
    assert_eq!(nap.wake().await?, Some(SleepState::Waking));
    let id = nap.launch().await?;
    assert_ne!(id, nap.f.pane.instance_id);
    // Text, Enter in the same piece, an arrow and a paste.
    let paste = "\x1b[200~two\nlines\x1b[201~";
    for keys in ["ab", "c\r", "\x1b[A", paste] {
        assert!(mesh.hold_keys(key, &id, keys.as_bytes()).await?);
    }
    assert!(!nap.f.dir().join("again").exists());
    nap.until(None).await?;
    nap.again(&format!("abc\r\x1b[A{paste}")).await?;
    assert!(!mesh.hold_keys(key, &id, b"x").await?);
    let args = std::fs::read_to_string(nap.f.dir().join("args"))?;
    assert_eq!(args.trim(), "--permission-mode plan --resume talk");
    // The text is known to stand there, so nothing is put behind it.
    assert!(mesh.has_unsent_text(&id).await?);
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
    let request = nap.f.dispatch("d-1", DispatchDeliveryMode::Safe)?;
    let ask = async {
        // Whatever comes first: it stays awake, or it is woken.
        while nap.state().await? != Some(SleepState::Ending) {
            tokio::task::yield_now().await;
        }
        nap.install("0")?;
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
    assert_eq!(nap.state().await?, None);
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
async fn a_restart_of_the_daemon_loses_no_key() -> Result<()> {
    let mut nap = Nap::new().await?;
    let key = nap.f.pane.pane_key.clone();
    nap.sleep_now().await?;
    nap.install("1.5")?;
    nap.wake().await?;
    let id = nap.launch().await?;
    assert!(nap.f.mesh.hold_keys(&key, &id, b"typed before\r").await?);
    nap.work.abort();
    let _ = (&mut nap.work).await;
    nap.f.restart().await?;
    nap.f.mesh.resume_sleepers().await?;
    nap.work = at_work(&nap.f);
    assert!(nap.f.mesh.hold_keys(&key, &id, b"and after").await?);
    nap.again("typed before\rand after").await?;
    nap.until(None).await?;
    let text = std::fs::read_to_string(nap.f.dir().join("again"))?;
    assert_eq!(text, "typed before\rand after");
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

#[test]
fn only_its_own_helpers_do_not_count_as_work() {
    let times = |times: &[(u32, i64)]| {
        let times: HashMap<u32, i64> = times.iter().copied().collect();
        move |pid: u32| chrono::DateTime::from_timestamp(*times.get(&pid)?, 0)
    };
    let agent = row(10, 1, "claude");
    let with = |more: Vec<ProcessInfo>| [vec![agent.clone()], more].concat();
    let found =
        |rows: &[ProcessInfo], when: &[(u32, i64)]| child(rows, 10, times(when)).map(|p| p.pid);
    // An MCP server through npx, which has loaded it first.
    let helpers = with(vec![
        row(11, 10, "npm exec x"),
        row(12, 11, "sh -c x"),
        row(13, 12, "node x"),
    ]);
    assert_eq!(
        found(&helpers, &[(10, 0), (11, 2), (12, 20), (13, 21)]),
        None
    );
    // A browser that it has opened since.
    assert_eq!(
        found(&helpers, &[(10, 0), (11, 2), (12, 20), (13, 900)]),
        Some(13)
    );
    let server = with(vec![row(11, 10, "node server")]);
    assert_eq!(found(&server, &[(10, 0), (11, 60)]), Some(11));
    // It is not known when it began.
    assert_eq!(found(&server, &[(10, 0)]), Some(11));
    // A command, however early.
    let command = with(vec![row(11, 10, "zsh -c make"), row(12, 11, "make")]);
    assert_eq!(found(&command, &[(10, 0), (11, 1), (12, 1)]), Some(11));
    // Axon's own hook waits for messages after each turn, in both ways to start it.
    let mut waiting = with(vec![
        row(11, 10, "/bin/sh /s/axon-hook.sh.wait --provider claude"),
        row(12, 11, "axon hook --wait --provider claude"),
        row(13, 10, "axon hook --provider claude --wait --json"),
    ]);
    let late = [(10, 0), (11, 900), (12, 900), (13, 900), (14, 901)];
    assert_eq!(found(&waiting, &late), None);
    // What runs below it is work all the same.
    waiting.push(row(14, 13, "make"));
    assert_eq!(found(&waiting, &late), Some(14));
    // This one asks the user, and others only have a similar name.
    for other in [
        "axon hook --provider claude",
        "axon dispatch --wait",
        "/bin/sh /s/axon-hook.sh --provider claude",
        "/bin/sh -c /s/axon-hook.sh.wait;make",
        "make axon-hook.sh.wait",
    ] {
        let rows = with(vec![row(11, 10, other)]);
        assert_eq!(found(&rows, &[(10, 0), (11, 900)]), Some(11), "{other}");
    }
    // Nobody knows who has started this one.
    let orphan = with(vec![row(20, 1, "node server")]);
    assert_eq!(found(&orphan, &[(10, 0), (20, 1)]), Some(20));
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
fn keys_are_written_one_by_one() {
    let all = |text: &'static str| -> Vec<&str> {
        let parts = strokes(text.as_bytes()).into_iter();
        parts.map(|s| std::str::from_utf8(s).unwrap()).collect()
    };
    assert_eq!(all("你好\r再来\x7f"), ["你好", "\r", "再来", "\x7f"]);
    assert_eq!(
        all("\x1b[1;5C\x1bOA\x1bb\x1b"),
        ["\x1b[1;5C", "\x1bOA", "\x1bb", "\x1b"]
    );
    // Enter within a paste is part of the text.
    let paste = "\x1b[200~a\rb\x1b[201~";
    assert_eq!(all("x\x1b[200~a\rb\x1b[201~\r"), ["x", paste, "\r"]);
    assert_eq!(all("\x1b[200~cut\r"), ["\x1b[200~cut\r"]);
    assert_eq!(all("\x1b\x1b\x1b[A"), ["\x1b", "\x1b", "\x1b[A"]);
    // Enter after text comes when that is no longer taken for a paste.
    assert!(pause_after(b"text") > Duration::from_millis(120));
    assert!(pause_after(b"\r") < pause_after(b"text"));
    // Enter after a paste waits, too.
    assert!(pause_after(PASTE.0) > Duration::from_millis(120));
    // A long paste arrives in pieces, and whole.
    let long = [
        PASTE.0,
        "喵".repeat(MOST_AT_ONCE).as_bytes(),
        PASTE.1,
        b"\r",
    ]
    .concat();
    let all = strokes(&long);
    assert_eq!(all.last(), Some(&&b"\r"[..]));
    let parts = pieces(all[0]);
    assert!(parts.len() > 3 && parts.iter().all(|part| part.len() <= MOST_AT_ONCE));
    assert!(parts.iter().all(|part| std::str::from_utf8(part).is_ok()));
    assert_eq!(parts.concat(), all[0]);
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
        let (bed, reported) = mesh.bedtime(&pane).await?.map_err(anyhow::Error::from)?;
        sleep.begin(&bed, 1)?.map_err(Refused::from)?;
        if is_asked {
            assert!(!sleep.ask(&pane, Some(1))?, "a hook has come since");
            assert!(sleep.ask(&pane, reported)?);
            assert!(!sleep.stay(key, &pane.instance_id)?);
        }
        mesh.end_or_stay(key).await?;
        if !is_asked {
            assert_eq!(nap.state().await?, None);
            assert_eq!(mesh.live_pane(key).await?.instance_id, pane.instance_id);
        }
    }
    assert_eq!(nap.state().await?, Some(SleepState::Asleep));
    nap.end().await;
    Ok(())
}

/// Its terminal is shown already, and the user types while the held keys are written.
#[tokio::test]
async fn new_keys_come_after_those_that_were_held() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    nap.install("1")?;
    nap.wake().await?;
    let id = nap.launch().await?;
    let sleep = SleepService::new(mesh.store.clone());
    assert!(mesh.hold_keys(key, &id, b"first\r").await?);
    sleep.show(key, &id)?;
    assert!(!mesh.hold_keys(key, &id, b"x").await?);
    // Until somebody's text has been sent, what is held waits.
    let keys = mesh.keys(&id);
    assert!(!mesh.may_drain(key, &id).await?);
    keys.written();
    // Nor does it begin while somebody finds out where his keys go.
    let turn = mesh.turn_to_type(&id).await.context("it is awake")?;
    let soon = Duration::from_millis(100);
    assert!(
        tokio::time::timeout(soon, mesh.may_drain(key, &id))
            .await
            .is_err()
    );
    drop(turn);
    assert!(mesh.may_drain(key, &id).await?);
    assert!(mesh.hold_keys(key, &id, b"second\r").await?);
    nap.until(None).await?;
    let typed = nap.again("second").await?;
    assert!(typed.find("first") < typed.find("second"), "{typed}");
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
    let row = nap.f.mesh.sleeper(key).await?.context("no row")?;
    let program = &row.launch.argv[0];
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

/// It ends while its keys are being written. Whoever does that has to stop.
#[tokio::test]
async fn nobody_waits_for_one_that_has_failed() -> Result<()> {
    let nap = Nap::new().await?;
    let (mesh, key) = (&nap.f.mesh, &nap.f.pane.pane_key);
    nap.sleep_now().await?;
    let row = mesh.sleeper(key).await?.context("no row")?;
    let id = row.instance_id.parse()?;
    let write = mesh.write_held(key, &id, true);
    assert!(tokio::time::timeout(Duration::from_secs(5), write).await??);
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
    // The next daemon has to know it, too, so it is stored before the key is written.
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
