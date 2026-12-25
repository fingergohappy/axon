use super::*;
use WorkerEvent::*;

fn run(provider: ProviderId, lines: &str) -> (StreamParser, Vec<WorkerEvent>) {
    let mut parser = StreamParser::new(provider);
    let events = lines.lines().flat_map(|l| parser.push_line(l)).collect();
    (parser, events)
}

fn request(provider: ProviderId) -> TurnRequest<'static> {
    TurnRequest {
        provider,
        session_id: None,
        model: None,
        effort: None,
        prompt: "do it",
        long_prompt: "read the document",
    }
}

fn argv(req: &TurnRequest<'_>) -> String {
    turn_command(req).unwrap().argv.join(" ")
}

#[test]
fn commands_bypass_permissions_and_resume() {
    use ProviderId::*;
    for (provider, first, resumed) in [
        (
            Claude,
            "claude -p --output-format stream-json --verbose --dangerously-skip-permissions \
             --disallowedTools AskUserQuestion",
            "claude -p --output-format stream-json --verbose --resume s-1 \
             --dangerously-skip-permissions --model m --effort high \
             --disallowedTools AskUserQuestion",
        ),
        (
            Codex,
            "codex exec --json --skip-git-repo-check --dangerously-bypass-approvals-and-sandbox",
            "codex exec resume s-1 --json --skip-git-repo-check \
             --dangerously-bypass-approvals-and-sandbox --model m --effort high",
        ),
        (
            Pi,
            "pi -p --mode json --approve",
            "pi -p --mode json --session s-1 --approve --model m --thinking high",
        ),
        (
            Agy,
            "agy --output-format stream-json --dangerously-skip-permissions -p=do it",
            "agy --output-format stream-json --conversation s-1 --dangerously-skip-permissions \
             --model m --effort high -p=do it",
        ),
    ] {
        let mut req = request(provider);
        assert_eq!(argv(&req), first);
        let stdin = turn_command(&req).unwrap().stdin;
        assert_eq!(stdin, if provider == Agy { "" } else { "do it" });
        req.session_id = Some("s-1");
        req.model = Some("m");
        req.effort = Some("high");
        assert_eq!(argv(&req), resumed);
    }
    assert!(turn_command(&request(OpenCode)).is_err());
}

#[test]
fn unsafe_values_never_reach_the_command_line() {
    for bad in ["", "-x", "a b", "a\n"] {
        let mut req = request(ProviderId::Claude);
        req.model = Some(bad);
        assert!(turn_command(&req).is_err(), "{bad:?}");
        req.model = None;
        req.session_id = Some(bad);
        assert!(turn_command(&req).is_err(), "{bad:?}");
    }
    let long = "x".repeat(MAX_ARGUMENT_PROMPT + 1);
    let mut req = request(ProviderId::Agy);
    req.prompt = &long;
    assert!(argv(&req).ends_with("-p=read the document"));
    req.prompt = "a\0b";
    assert!(argv(&req).ends_with("-p=ab"));
}

#[test]
fn accounts_are_whitelisted_and_isolated() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().to_str().unwrap();
    for dir in [".claude-a", ".claude-b"] {
        std::fs::create_dir(home.path().join(dir)).unwrap();
    }
    let env = |key: &str, value: &str| BTreeMap::from([(key.to_owned(), value.to_owned())]);
    let resolve = |provider, env| resolve_headless_env(provider, &env, root);
    let a = resolve(ProviderId::Claude, env("CLAUDE_CONFIG_DIR", "~/.claude-a")).unwrap();
    let b = resolve(ProviderId::Claude, env("CLAUDE_CONFIG_DIR", "~/.claude-b")).unwrap();
    assert_eq!(a["CLAUDE_CONFIG_DIR"], format!("{root}/.claude-a"));
    assert_ne!(a, b);
    assert!(resolve(ProviderId::Claude, BTreeMap::new()).is_ok());
    for (provider, env) in [
        (ProviderId::Claude, env("CLAUDE_CONFIG_DIR", "~/.missing")),
        (ProviderId::Claude, env("CLAUDE_CONFIG_DIR", "relative")),
        (ProviderId::Claude, env("CODEX_HOME", "~/.claude-a")),
        (ProviderId::Claude, env("LD_PRELOAD", "~/.claude-a")),
        (ProviderId::Agy, env("HOME", "~/.claude-a")),
        (ProviderId::OpenCode, BTreeMap::new()),
    ] {
        assert!(resolve(provider, env.clone()).is_err(), "{env:?}");
    }
    assert_eq!(
        config_dir_env(ProviderId::Codex, "~/c").unwrap(),
        env("CODEX_HOME", "~/c")
    );
    assert!(config_dir_env(ProviderId::Agy, "~/c").is_err());

    // No worker gets the identity or the account of whoever started the daemon,
    // not even that of another provider.
    for provider in [
        ProviderId::Claude,
        ProviderId::Codex,
        ProviderId::Agy,
        ProviderId::Pi,
    ] {
        for key in [
            "CLAUDE_CONFIG_DIR",
            "CODEX_HOME",
            "PI_CODING_AGENT_DIR",
            "CLAUDECODE",
            "CLAUDE_CODE_SESSION_ID",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "AXON_PANE_KEY",
            "AXON_CONFIG",
            "AXON_URL",
            "AXON_TOKEN",
            "SILIGOD_TOKEN",
            "TMUX_PANE",
        ] {
            assert!(!inherits_env(provider, key), "{provider:?} {key}");
        }
        for key in [
            "PATH",
            "HOME",
            "XDG_CONFIG_HOME",
            "HTTPS_PROXY",
            "DEEPSEEK_API_KEY",
        ] {
            assert!(inherits_env(provider, key), "{provider:?} {key}");
        }
        for key in [
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_BASE_URL",
            "OPENAI_API_KEY",
            "CODEX_API_KEY",
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
        ] {
            let kept = provider == ProviderId::Pi;
            assert_eq!(inherits_env(provider, key), kept, "{provider:?} {key}");
        }
    }
}

fn ok(text: &str, tokens: &str) -> WorkerEvent {
    TurnCompleted(TurnResult {
        ok: true,
        final_text: text.into(),
        error: String::new(),
        usage_summary: tokens.into(),
    })
}

fn tool(id: &str, tool: &str, summary: &str, done: bool, is_error: bool) -> WorkerEvent {
    ToolActivity {
        id: id.into(),
        tool: tool.into(),
        summary: summary.into(),
        done,
        is_error,
    }
}

fn say(text: &str, is_delta: bool) -> WorkerEvent {
    AssistantOutput {
        text: text.into(),
        is_delta,
    }
}

fn session(id: &str) -> WorkerEvent {
    SessionStarted {
        session_id: id.into(),
    }
}

#[test]
fn claude_stream() {
    let (parser, events) = run(
        ProviderId::Claude,
        r#"{"type":"system","subtype":"hook_started","session_id":"s-1"}
{"type":"system","subtype":"init","session_id":"s-1","model":"m"}
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"echo  hi\n","description":"Say hi"}}]},"parent_tool_use_id":null}
{"type":"rate_limit_event","rate_limit_info":{"status":"allowed"}}
{"type":"assistant","message":{"content":[{"type":"text","text":"inner"}]},"parent_tool_use_id":"t0"}
{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t1","content":"hi","is_error":true}]}}
{"type":"assistant","message":{"content":[{"type":"text","text":"DONE: hi"}]},"parent_tool_use_id":null}
{"type":"result","subtype":"success","is_error":false,"result":"DONE: hi","session_id":"s-1","usage":{"output_tokens":93}}"#,
    );
    assert_eq!(
        events,
        [
            session("s-1"),
            tool("t1", "Bash", "echo hi", false, false),
            tool("t1", "Bash", "echo hi", true, true),
            say("DONE: hi", false),
            ok("DONE: hi", "93 output tokens"),
        ]
    );
    assert!(parser.open_tool().is_none());

    let (parser, _) = run(
        ProviderId::Claude,
        r#"{"type":"result","subtype":"success","is_error":true,"result":"Invalid API key","session_id":"s-1"}"#,
    );
    let failed = parser.result().unwrap();
    assert!(!failed.ok);
    assert_eq!(failed.error, "Invalid API key");
    let (parser, _) = run(
        ProviderId::Claude,
        r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["no conversation found"],"session_id":"s-1"}"#,
    );
    assert_eq!(parser.result().unwrap().error, "no conversation found");
}

#[test]
fn agy_stream() {
    let (_, events) = run(
        ProviderId::Agy,
        r#"{"event":"init","conversation_id":"c-1","init":{"cwd":"/p"}}
{"event":"step_update","step_update":{"step_index":0,"state":"DONE","step_type":"user_input"}}
{"event":"step_update","step_update":{"step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"parameters":{"CommandLine":"echo hi"}}}}
{"event":"step_update","step_update":{"step_index":2,"state":"DONE","step_type":"tool","tool_name":"run_command","tool_info":{"parameters":{"CommandLine":"echo hi"},"output":"hi"}}}
{"event":"step_update","step_update":{"step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"DONE: "}}
{"event":"step_update","step_update":{"step_index":3,"state":"DONE","step_type":"agent_response","text_delta":"hi\n"}}
{"event":"result","result":{"conversation_id":"c-1","status":"SUCCESS","response":"DONE: hi\n","usage":{"output_tokens":9}}}"#,
    );
    assert_eq!(
        events,
        [
            session("c-1"),
            tool("2", "run_command", "echo hi", false, false),
            tool("2", "run_command", "echo hi", true, false),
            say("DONE: ", true),
            say("hi\n", true),
            ok("DONE: hi\n", "9 output tokens"),
        ]
    );
    let (parser, _) = run(
        ProviderId::Agy,
        r#"{"event":"result","result":{"conversation_id":"c-1","status":"ERROR","response":"","error":"quota"}}"#,
    );
    assert_eq!(parser.result().unwrap().error, "quota");
}

#[test]
fn codex_stream() {
    let (_, events) = run(
        ProviderId::Codex,
        r#"{"type":"thread.started","thread_id":"t-1"}
{"type":"turn.started"}
{"type":"item.completed","item":{"id":"item_0","type":"agent_message","text":"I will run it.","phase":"commentary"}}
{"type":"item.started","item":{"id":"item_1","type":"command_execution","command":"false","exit_code":null,"status":"in_progress"}}
{"type":"item.completed","item":{"id":"item_1","type":"command_execution","command":"false","exit_code":1,"status":"failed"}}
{"type":"item.completed","item":{"id":"item_2","type":"file_change","changes":[{"path":"a.rs","kind":"update"},{"path":"b.rs","kind":"add"}],"status":"completed"}}
{"type":"item.completed","item":{"id":"item_3","type":"agent_message","text":"DONE: hi","phase":"final_answer"}}
{"type":"turn.completed","usage":{"output_tokens":55}}"#,
    );
    assert_eq!(
        events,
        [
            session("t-1"),
            say("I will run it.", false),
            tool("item_1", "shell", "false", false, false),
            tool("item_1", "shell", "false", true, true),
            tool("item_2", "edit", "a.rs, b.rs", false, false),
            tool("item_2", "edit", "a.rs, b.rs", true, false),
            say("DONE: hi", false),
            ok("DONE: hi", "55 output tokens"),
        ]
    );
    // Versions without a phase answer with the last message.
    let (parser, _) = run(
        ProviderId::Codex,
        r#"{"type":"item.completed","item":{"id":"a","type":"agent_message","text":"first"}}
{"type":"item.completed","item":{"id":"b","type":"agent_message","text":"last"}}
{"type":"turn.completed","usage":{}}"#,
    );
    assert_eq!(parser.result().unwrap().final_text, "last");
    let (parser, _) = run(
        ProviderId::Codex,
        r#"{"type":"error","message":"stream disconnected, retrying"}
{"type":"turn.failed","error":{"message":"usage limit"}}"#,
    );
    let failed = parser.result().unwrap();
    assert!(!failed.ok);
    assert_eq!(failed.error, "usage limit");
}

#[test]
fn pi_stream() {
    let (_, events) = run(
        ProviderId::Pi,
        r#"{"type":"session","version":3,"id":"p-1","cwd":"/p"}
{"type":"agent_start"}
{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"go"}]}}
{"type":"message_end","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hm"}],"usage":{"output":5},"stopReason":"toolUse"}}
{"type":"tool_execution_start","toolCallId":"c1","toolName":"bash","args":{"command":"echo hi"}}
{"type":"tool_execution_end","toolCallId":"c1","toolName":"bash","isError":false}
{"type":"turn_end"}
{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"DONE: hi"}],"usage":{"output":4},"stopReason":"stop"}}
{"type":"turn_end"}
{"type":"agent_end"}
{"type":"agent_settled","aborted":false}"#,
    );
    assert_eq!(
        events,
        [
            session("p-1"),
            tool("c1", "bash", "echo hi", false, false),
            tool("c1", "bash", "echo hi", true, false),
            say("DONE: hi", false),
            ok("DONE: hi", "9 output tokens"),
        ]
    );
    // pi exits with 0 after this.
    let (parser, _) = run(
        ProviderId::Pi,
        r#"{"type":"message_end","message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":"sign-in expired"}}
{"type":"agent_end"}"#,
    );
    let failed = parser.result().unwrap();
    assert!(!failed.ok);
    assert_eq!(failed.error, "sign-in expired");
    // A retry after agent_end has not finished yet.
    let (parser, _) = run(
        ProviderId::Pi,
        "{\"type\":\"agent_end\"}\n{\"type\":\"agent_start\"}",
    );
    assert!(parser.result().is_none());
}

#[test]
fn a_stream_cut_short_has_no_result_but_keeps_a_reason() {
    let (parser, _) = run(
        ProviderId::Claude,
        "error: unknown option\n{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\
         \"tool_use\",\"id\":\"t\",\"name\":\"Bash\",\"input\":{\"command\":\"cargo test\"}}]}}\n{\"type\":",
    );
    assert!(parser.result().is_none());
    assert_eq!(parser.open_tool(), Some(("Bash", "cargo test")));
    assert!(parser.failure_hint().starts_with("error: unknown option"));
    let (parser, _) = run(
        ProviderId::Codex,
        r#"{"type":"error","message":"not signed in"}"#,
    );
    assert!(parser.result().is_none());
    assert_eq!(parser.failure_hint(), "not signed in");
}

#[test]
fn summaries_stay_on_one_short_line() {
    let long = tool_summary(&serde_json::json!({"command": "字".repeat(500)}));
    assert_eq!(long.chars().count(), MAX_SUMMARY_CHARS + 1);
    assert_eq!(tool_summary(&serde_json::json!({"other": 1})), "");
}

#[test]
fn an_api_error_is_not_an_answer() {
    let (parser, events) = run(
        ProviderId::Claude,
        r#"{"type":"assistant","message":{"model":"<synthetic>","content":[{"type":"text","text":"No such model"}]},"error":"model_not_found","is_api_error_message":true}
{"type":"result","subtype":"success","is_error":true,"result":"No such model"}"#,
    );
    let result = parser.result().unwrap();
    assert_eq!(
        (result.error.as_str(), result.final_text.as_str()),
        ("No such model", "")
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, AssistantOutput { .. }))
    );
}

#[test]
fn a_result_that_is_not_the_last_does_not_count() {
    let (parser, _) = run(
        ProviderId::Claude,
        r#"{"type":"result","subtype":"success","result":"DONE: early"}
{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t","name":"Bash","input":{}}]}}"#,
    );
    assert_eq!(parser.result(), None);
    let (parser, _) = run(ProviderId::Pi, r#"{"type":"agent_end","willRetry":true}"#);
    assert_eq!(parser.result(), None);
    let (parser, _) = run(
        ProviderId::Codex,
        r#"{"type":"item.completed","item":{"id":"1","type":"agent_message","phase":"commentary","text":"I will look"}}
{"type":"turn.completed"}"#,
    );
    assert_eq!(parser.result().unwrap().final_text, "");
}
