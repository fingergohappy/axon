//! What a user reads from a real daemon in each language.
use super::{
    headless::{await_report, document, node, spawn, start_with},
    interaction::{ok, request},
    leads::{card, decide, session, set_leads, with_a_task},
    *,
};
use reqwest::Method;
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
};

type Pushes = Arc<Mutex<Vec<(String, String)>>>;

/// Takes notifications as Bark does. Returns its address and what has arrived.
fn bark() -> (String, Pushes) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/key", listener.local_addr().unwrap());
    let pushes = Pushes::default();
    let all = pushes.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut got = Vec::new();
            let mut part = [0; 4096];
            let body = loop {
                let count = stream.read(&mut part).unwrap();
                assert_ne!(count, 0, "the request ends early");
                got.extend_from_slice(&part[..count]);
                let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                if let Ok(body) = serde_json::from_slice::<Value>(&got[end + 4..]) {
                    break body;
                }
            };
            let text = |key: &str| body[key].as_str().unwrap().to_owned();
            all.lock().unwrap().push((text("title"), text("body")));
            let answer = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
            stream.write_all(answer.as_bytes()).unwrap();
        }
    });
    (url, pushes)
}

fn root() -> crate::guard::TestDir {
    crate::guard::TestDir::new(
        tempfile::Builder::new()
            .prefix("w")
            .tempdir_in(short_temp_dir())
            .unwrap(),
    )
}

/// With this line for the language in its configuration, or none.
fn configured(root: &Path, line: &str, extra: &str) -> Node {
    let node = node(&root.canonicalize().unwrap(), "b", free_tcp(), "", extra);
    let path = node.dir.join("config.toml");
    let text = fs::read_to_string(&path).unwrap();
    assert!(text.contains("language = \"en\"\n"));
    fs::write(&path, text.replace("language = \"en\"\n", line)).unwrap();
    node
}

struct Expected {
    done: &'static str,
    compact: &'static str,
    title: &'static str,
    note: &'static str,
    passed_on: &'static str,
    allowed: &'static str,
    exit: &'static str,
}

fn a_user_reads(language: &str, expected: Expected) {
    let root = root();
    let (url, pushes) = bark();
    let line = format!("language = {language:?}\n");
    let mut node = configured(root.path(), &line, &format!("bark_url = {url:?}\n"));
    // What is configured counts, not the system.
    let system = if language == "zh" {
        "en_US.UTF-8"
    } else {
        "zh_CN.UTF-8"
    };
    start_with(&mut node, &[("LC_ALL", system)]);
    let pushed = |what: &str, check: &dyn Fn(&str, &str) -> bool| {
        let until = Instant::now() + WAIT;
        loop {
            let all = pushes.lock().unwrap().clone();
            if all.iter().any(|(title, body)| check(title, body)) {
                return;
            }
            assert!(Instant::now() < until, "{what} is not among {all:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    };

    // A turn that ends without a word.
    let (worker, lead) = with_a_task(&node, &node, "x");
    pushed("the end of a turn", &|_, body| body == expected.done);

    let id = session(&node, &worker)["id"].as_str().unwrap().to_owned();
    let path = format!("sessions/{id}/commands");
    let commands = ok(request(&node, Method::GET, &path, Value::Null));
    let mut all = commands["commands"].as_array().unwrap().iter();
    let compact = all.find(|c| c["cmd"] == "/compact").unwrap();
    assert_eq!(compact["description"], expected.compact);

    // An approval that the agent which gave the task passes on.
    set_leads(&node, &[&lead.key], 60);
    worker.asks("one");
    let asked = lead.told(1);
    lead.axon(&format!("approval show {asked}"));
    let said = lead.axon(&format!("approval ask-user {asked} --note 'looks fine'"));
    assert!(said.contains("The user has it now"), "{said}");
    pushed("the approval", &|title, body| {
        title.contains(expected.title) && body == expected.note
    });
    let card = card(&node, "rm -rf one").unwrap();
    let summary = card["summary"].as_str().unwrap();
    assert!(summary.contains(expected.passed_on), "{summary}");
    decide(&node, &card, "allow");
    eventually("the decision is shown", || {
        node.logged("session.upsert", |e| {
            let preview = e["payload"]["session"]["preview"].as_str();
            preview.is_some_and(|text| text.starts_with(expected.allowed))
        })
    });

    // A headless worker that crashes.
    let doc = document(&node, "crash", "RUN=crash");
    spawn(&node, None, &doc, &["--provider", "codex"]);
    let report = await_report(&doc, 1);
    assert!(report.contains("\n## Report"), "{report}");
    assert!(report.contains(expected.exit), "{report}");
}

#[test]
fn a_user_reads_english() {
    a_user_reads(
        "en",
        Expected {
            done: "Done",
            compact: "Compact the context to free space",
            title: "Forwarded by ",
            note: "It says: looks fine",
            passed_on: "passed on by “",
            allowed: "Allowed: ",
            exit: "the process ended without a result (exit code 3)",
        },
    );
}

#[test]
fn a_user_reads_chinese() {
    a_user_reads(
        "zh",
        Expected {
            done: "已完成",
            compact: "压缩上下文，释放窗口空间",
            title: " 转来 · ",
            note: "它的判断：looks fine",
            passed_on: "派单的「",
            allowed: "已允许执行：",
            exit: "进程没有给出结果就退出了（退出码 3）",
        },
    );
}

/// As with every configuration from before there was this setting.
#[test]
fn without_a_setting_the_system_decides() {
    for (locale, expected) in [("zh_CN.UTF-8", "zh"), ("de_DE.UTF-8", "en"), ("C", "en")] {
        let root = root();
        let mut node = configured(root.path(), "", "");
        start_with(
            &mut node,
            &[("LC_ALL", ""), ("LC_MESSAGES", ""), ("LANG", locale)],
        );
        let http = Client::builder()
            .unix_socket(node.dir.join("axon.sock"))
            .no_proxy()
            .build()
            .unwrap();
        let answer = http
            .get("http://localhost/internal/language")
            .send()
            .unwrap();
        assert_eq!(answer.json::<String>().unwrap(), expected, "{locale}");
    }
}
