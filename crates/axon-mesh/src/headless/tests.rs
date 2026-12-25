use std::collections::BTreeMap;

use axon_proto::{headless::WorkerState, v1::ProviderId};
use axon_providers::headless::TurnResult;
use serde_json::json;

use super::{steps::Steps, text::*, *};

fn worker(session: Option<&str>, fed: usize) -> Worker {
    let at = chrono::DateTime::from_timestamp(0, 0).unwrap();
    Worker {
        summary: WorkerSummary {
            worker_key: "a:w-0123456789abcdef".parse().unwrap(),
            name: String::new(),
            provider: ProviderId::Claude,
            profile: Some("clt".into()),
            cwd: "/p".into(),
            channel_id: "a/c".parse().unwrap(),
            state: WorkerState::Running,
            queued: 0,
            parent_pane_key: None,
            provider_session_id: session.map(str::to_owned),
            model: None,
            effort: None,
            last_error: String::new(),
            created_at: at,
            updated_at: at,
        },
        instance_id: "i".parse().unwrap(),
        env: BTreeMap::new(),
        fed_sections: fed,
        steps_json: "[]".into(),
    }
}

fn turn(document: &str, headline: &str) -> Turn {
    Turn {
        request: serde_json::from_value(json!({
            "dispatchId": "d", "target": "a:w-0123456789abcdef", "channelId": "a/c",
            "headline": headline, "deliveryMode": "safe", "senderNodeId": "a"
        }))
        .unwrap(),
        document: document.into(),
        process: None,
        read_offset: 0,
        started_at: 0,
    }
}

fn done(text: &str) -> Verdict {
    let result = TurnResult {
        ok: true,
        final_text: text.into(),
        ..TurnResult::default()
    };
    verdict(Some(&result), &Ended::Exited("退出码 0".into()), "", "")
}

const DOC: &str = "# t\n\n## Task\n\nBUILD IT\n";

#[test]
fn a_resumed_turn_gets_everything_new_and_nothing_old() {
    let doc = format!(
        "{DOC}\n## Report\n\nQUESTION: a?\nworker `a:w-0123456789abcdef`\n\n## Follow-up\n\nUSE A\n\n## Follow-up\n\nALSO B\n"
    );
    let first = prompt(&worker(None, 0), &turn(&doc, "go")).text;
    for part in ["BUILD IT", "USE A", "ALSO B", "go", "a/c", "QUESTION: <"] {
        assert!(first.contains(part), "{part}");
    }
    let next = prompt(&worker(Some("s"), 1), &turn(&doc, "go on")).text;
    for part in ["USE A", "ALSO B", "go on"] {
        assert!(next.contains(part), "{part}");
    }
    for part in ["BUILD IT", "QUESTION: a?"] {
        assert!(!next.contains(part), "{part}");
    }
    // A shortened document cannot be continued by position.
    assert!(
        prompt(&worker(Some("s"), 9), &turn(&doc, ""))
            .text
            .contains("BUILD IT")
    );
    let nothing = prompt(&worker(Some("s"), 1), &turn(DOC, "try again")).text;
    assert!(nothing.contains("try again") && nothing.contains("Nothing was added"));
    assert!(
        prompt(&worker(None, 0), &turn(&doc, ""))
            .long
            .contains("axon channel read a/c")
    );
}

#[test]
fn the_status_is_found_on_any_line_outside_code() {
    for (text, status, state) in [
        ("DONE: ok", "DONE: ok", WorkerState::IdleCold),
        (
            "Looked at it.\n\n**DONE:** fixed `x`\nmore",
            "DONE: fixed `x`",
            WorkerState::IdleCold,
        ),
        ("**DONE: all**", "DONE: all", WorkerState::IdleCold),
        (
            "## QUESTION：甲还是乙",
            "QUESTION: 甲还是乙",
            WorkerState::WaitingLead,
        ),
        (
            "DONE: part one\nQUESTION: which db?",
            "QUESTION: which db?",
            WorkerState::WaitingLead,
        ),
        (
            "BLOCKED:\n\nno disk",
            "BLOCKED: no disk",
            WorkerState::WaitingLead,
        ),
        (
            "```\nQUESTION: sample\n```\nDONE: ok",
            "DONE: ok",
            WorkerState::IdleCold,
        ),
        ("# All good\nbye", "DONE: All good", WorkerState::IdleCold),
    ] {
        let verdict = done(text);
        assert_eq!(
            (verdict.status.as_str(), verdict.state),
            (status, state),
            "{text}"
        );
        assert!(verdict.error.is_empty());
    }
    assert!(done("All good").body.contains("按 DONE 处理"));
    assert!(!done("DONE: ok\nproof").body.contains("DONE: ok"));
}

#[test]
fn every_verdict_is_a_valid_report() {
    let broken = TurnResult {
        ok: false,
        final_text: "## half\n```".into(),
        error: "quota\nused up".into(),
        ..TurnResult::default()
    };
    let exited = Ended::Exited("退出码 3".into());
    let cases = [
        done("DONE: a\n\n## Files\n```rust\nfn x() {}"),
        done("   "),
        verdict(Some(&broken), &exited, "", "````\nboom"),
        verdict(None, &exited, "not signed in", "not signed in\nbye"),
        verdict(None, &Ended::TimedOut(9), "", ""),
        verdict(None, &Ended::Stopped, "", ""),
        verdict(None, &Ended::NotStarted("no binary".into()), "", ""),
    ];
    let dir = tempfile::tempdir().unwrap();
    let store = axon_dispatch::Store::open(dir.path().join("db"), "a").unwrap();
    for (i, case) in cases.iter().enumerate() {
        let report: ChannelAppendRequest = serde_json::from_value(json!({
            "sectionId": format!("s{i}"), "kind": "report", "heading": "## Report",
            "body": format!("{}{}", case.body, footer(&worker(None, 0), "9 output tokens", 61)),
            "statusLine": case.status
        }))
        .unwrap();
        OutboxService::new(store.clone())
            .enqueue(&"a/c".parse().unwrap(), &report, None, 1)
            .unwrap_or_else(|error| panic!("{error}: {case:?}"));
    }
    for case in &cases[1..] {
        assert!(case.status.starts_with("BLOCKED: [worker] "), "{case:?}");
        assert_eq!(case.state, WorkerState::Failed);
    }
    assert_eq!(cases[2].status, "BLOCKED: [worker] 运行出错：quota used up");
    assert!(cases[2].body.contains("### half"));
    assert!(cases[3].status.contains("退出码 3"));
    assert_eq!(cases[3].body.matches("not signed in").count(), 1);
}

#[test]
fn captured_errors_are_masked() {
    let secret = "api_key=sk-ant-REDACTED";
    let case = verdict(None, &Ended::Exited("退出码 1".into()), "", secret);
    assert!(!case.body.contains("aaaabbbbccccdddd"), "{}", case.body);
}

#[test]
fn the_trace_updates_tools_and_joins_deltas() {
    let mut steps = Steps::default();
    let tool = |done, is_error| WorkerEvent::ToolActivity {
        id: "1".into(),
        tool: "Bash".into(),
        summary: "cargo test".into(),
        done,
        is_error,
    };
    let say = |text: &str, is_delta| WorkerEvent::AssistantOutput {
        text: text.into(),
        is_delta,
    };
    steps.turn("go");
    steps.event(&tool(false, false));
    let shown = steps.render(&worker(Some("s"), 0), 40);
    assert!(shown.contains("… Bash: cargo test"), "{shown}");
    steps.event(&tool(true, true));
    steps.event(&say("DO", true));
    steps.event(&say("NE: x\ny", true));
    steps.event(&say("whole", false));
    steps.end("DONE: x");
    let steps = Steps::decode(&steps.encode());
    let shown = steps.render(&worker(Some("s"), 0), 40);
    assert!(shown.starts_with("claude · profile clt · running · /p\nchannel a/c\nsession s\n\n"));
    for part in [
        "▶ go",
        "✗ Bash: cargo test",
        "  DONE: x y\n",
        "  whole\n",
        "■ DONE: x",
    ] {
        assert!(shown.contains(part), "{part:?} in {shown}");
    }
    let short = steps.render(&worker(Some("s"), 0), 6);
    assert_eq!(short.lines().count(), 6);
    assert!(short.starts_with("claude") && short.ends_with("■ DONE: x"));
    for i in 0..200 {
        let mut steps = steps.clone();
        steps.turn(&i.to_string());
        assert!(steps.render(&worker(None, 0), 2000).lines().count() < 90);
    }
}

#[test]
fn a_stream_continues_after_a_restart_without_repeating_steps() {
    let line = |text: &str| {
        format!(
            "{{\"type\":\"assistant\",\"message\":{{\"content\":[{{\"type\":\"text\",\"text\":\"{text}\"}}]}}}}\n"
        )
    };
    let mut first = Stream::new(&worker(None, 0), &turn(DOC, ""));
    let bytes = format!("{}{}", line("one"), line("two"));
    // Cut in the middle of the second line.
    first.feed(&bytes.as_bytes()[..bytes.len() - 5]);
    assert_eq!(first.consumed, line("one").len() as u64);

    let mut worker = worker(None, 0);
    worker.steps_json = first.steps.encode();
    let mut resumed = turn(DOC, "");
    resumed.read_offset = first.consumed;
    let mut second = Stream::new(&worker, &resumed);
    second.feed(bytes.as_bytes());
    second.feed(line("three").trim_end().as_bytes());
    second.finish();
    let shown = second.steps.render(&worker, 40);
    for text in ["one", "two", "three"] {
        assert_eq!(shown.matches(text).count(), 1, "{shown}");
    }
    assert!(second.answered);
}
