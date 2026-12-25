//! One-turn, non-interactive runs of the unmodified official CLIs and the
//! NDJSON each of them prints. Field names follow recorded output of
//! claude 2.1.358, agy 1.6.4, codex 0.180.0 and pi 1.10.0.
use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
};

use serde_json::Value;

use crate::{
    LaunchSpec, ProviderId, config_dir_env_keys,
    launch::{normalize_env_path, valid_native_session_id, validate_launch_spec},
};

/// Linux refuses a single argument of 128 KiB. Only agy takes its prompt as
/// an argument, so only agy needs the document pointer for larger ones.
const MAX_ARGUMENT_PROMPT: usize = 100_000;
const MAX_SUMMARY_CHARS: usize = 200;
const MAX_NOISE_LINES: usize = 8;

/// OpenCode has no verified single-turn JSON stream yet.
pub const fn headless_supported(provider: ProviderId) -> bool {
    !matches!(provider, ProviderId::OpenCode)
}

/// Resolve the account directories of a profile or a one-off request on the
/// node that will run the worker. Anything outside the whitelist is an error:
/// falling back would run the task under a different account.
pub fn resolve_headless_env(
    provider: ProviderId,
    raw: &BTreeMap<String, String>,
    home: &str,
) -> Result<BTreeMap<String, String>, String> {
    if !headless_supported(provider) {
        return Err(format!(
            "{} has no headless driver",
            provider_name(provider)
        ));
    }
    let mut env = BTreeMap::new();
    for (key, value) in raw {
        if !config_dir_env_keys(provider).contains(&key.as_str()) {
            return Err(format!(
                "{key} is not a configuration directory variable of {}",
                provider_name(provider)
            ));
        }
        let path = normalize_env_path(value, home)
            .ok_or_else(|| format!("{key} must be an absolute path or start with ~/"))?;
        if !Path::new(&path).is_dir() {
            return Err(format!("{key}: {path} is not a directory on this node"));
        }
        env.insert(key.clone(), path);
    }
    Ok(env)
}

/// The variable that `--config-dir` stands for.
pub fn config_dir_env(provider: ProviderId, dir: &str) -> Result<BTreeMap<String, String>, String> {
    let key = config_dir_env_keys(provider).first().ok_or_else(|| {
        format!(
            "{} has no configuration directory variable, so it cannot switch accounts",
            provider_name(provider)
        )
    })?;
    Ok(BTreeMap::from([((*key).to_owned(), dir.to_owned())]))
}

/// The daemon may have been started from an agent's shell. Neither that
/// agent's identity, nor any account or key it used, may leak into a worker:
/// an inherited key or base URL would silently replace the chosen sign-in.
/// The filter covers all providers, because a worker can call another CLI. pi
/// keeps keys and base URLs, which are how it reaches its model providers.
pub fn inherits_env(provider: ProviderId, key: &str) -> bool {
    const IDENTITY: [&str; 4] = ["AXON_", "SILIGOD_", "CLAUDE_CODE_", "TMUX"];
    const ACCOUNTS: [&str; 5] = [
        "ANTHROPIC_",
        "OPENAI_",
        "CODEX_",
        "GEMINI_",
        "GOOGLE_GENAI_",
    ];
    let any = |prefixes: &[&str]| prefixes.iter().any(|prefix| key.starts_with(prefix));
    // Without OpenCode: its XDG_CONFIG_HOME also belongs to git, gh and others.
    let config_dir = [
        ProviderId::Claude,
        ProviderId::Codex,
        ProviderId::Agy,
        ProviderId::Pi,
    ]
    .into_iter()
    .any(|provider| config_dir_env_keys(provider).contains(&key));
    !(key == "CLAUDECODE"
        || config_dir
        || any(&IDENTITY)
        || provider != ProviderId::Pi && (key == "GOOGLE_API_KEY" || any(&ACCOUNTS)))
}

pub struct TurnRequest<'a> {
    pub provider: ProviderId,
    /// Resume this session. None starts a new one.
    pub session_id: Option<&'a str>,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub prompt: &'a str,
    /// Replaces a prompt that does not fit on a command line.
    pub long_prompt: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TurnCommand {
    pub argv: Vec<String>,
    /// Empty when the prompt is already part of `argv`.
    pub stdin: String,
}

/// Every headless worker runs without permission prompts: nobody is there to
/// answer one.
fn bypass(provider: ProviderId) -> LaunchSpec {
    let flag = match provider {
        ProviderId::Claude | ProviderId::Agy => "--dangerously-skip-permissions",
        ProviderId::Codex => "--dangerously-bypass-approvals-and-sandbox",
        ProviderId::Pi => "--approve",
        ProviderId::OpenCode => "--auto",
    };
    LaunchSpec {
        args: vec![flag.into()],
        ..LaunchSpec::default()
    }
}

/// Model and effort become separate arguments and must not read as a flag.
pub fn valid_launch_option(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !value.starts_with('-')
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub fn turn_command(req: &TurnRequest<'_>) -> Result<TurnCommand, String> {
    let provider = req.provider;
    if !headless_supported(provider) {
        return Err(format!(
            "{} has no headless driver",
            provider_name(provider)
        ));
    }
    if req
        .session_id
        .is_some_and(|id| !valid_native_session_id(id))
    {
        return Err("invalid session ID for resume".into());
    }
    if [req.model, req.effort]
        .into_iter()
        .flatten()
        .any(|value| !valid_launch_option(value))
    {
        return Err("invalid model or effort".into());
    }
    let spec = bypass(provider);
    validate_launch_spec(provider, &spec)?;

    let mut argv = vec![provider_name(provider).to_owned()];
    let mut push = |args: &[&str]| argv.extend(args.iter().map(|&arg| arg.to_owned()));
    let mut stdin = req.prompt.replace('\0', "");
    let effort_flag = match provider {
        ProviderId::Pi => "--thinking",
        _ => "--effort",
    };
    match provider {
        ProviderId::Claude => {
            push(&["-p", "--output-format", "stream-json", "--verbose"]);
            if let Some(id) = req.session_id {
                push(&["--resume", id]);
            }
        }
        ProviderId::Codex => {
            push(&["exec"]);
            if let Some(id) = req.session_id {
                push(&["resume", id]);
            }
            push(&["--json", "--skip-git-repo-check"]);
        }
        ProviderId::Pi => {
            push(&["-p", "--mode", "json"]);
            if let Some(id) = req.session_id {
                push(&["--session", id]);
            }
        }
        ProviderId::Agy => {
            push(&["--output-format", "stream-json"]);
            if let Some(id) = req.session_id {
                push(&["--conversation", id]);
            }
        }
        ProviderId::OpenCode => unreachable!("rejected above"),
    }
    push(&spec.args.iter().map(String::as_str).collect::<Vec<_>>());
    if let Some(model) = req.model {
        push(&["--model", model]);
    }
    if let Some(effort) = req.effort {
        push(&[effort_flag, effort]);
    }
    match provider {
        // The tool list is variadic, so it has to stay last.
        ProviderId::Claude => push(&["--disallowedTools", "AskUserQuestion"]),
        ProviderId::Agy => {
            // A separate argument after -p would be read as a flag value.
            let prompt = if stdin.len() > MAX_ARGUMENT_PROMPT {
                req.long_prompt.replace('\0', "")
            } else {
                std::mem::take(&mut stdin)
            };
            stdin.clear();
            argv.push(format!("-p={prompt}"));
        }
        _ => {}
    }
    Ok(TurnCommand { argv, stdin })
}

pub fn provider_name(provider: ProviderId) -> &'static str {
    match provider {
        ProviderId::Agy => "agy",
        ProviderId::Claude => "claude",
        ProviderId::Codex => "codex",
        ProviderId::Pi => "pi",
        ProviderId::OpenCode => "opencode",
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerEvent {
    SessionStarted {
        session_id: String,
    },
    /// Reported twice per call: when it starts, and with `done` when it ends.
    ToolActivity {
        id: String,
        tool: String,
        summary: String,
        done: bool,
        is_error: bool,
    },
    AssistantOutput {
        text: String,
        is_delta: bool,
    },
    TurnCompleted(TurnResult),
    /// Supplied by the process owner, never by a parser.
    ProcessExited {
        code: Option<i32>,
        reason: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnResult {
    pub ok: bool,
    pub final_text: String,
    /// Empty on success.
    pub error: String,
    pub usage_summary: String,
}

/// Feed whole lines in order. Unknown events and fields are ignored, so a CLI
/// update that only adds output cannot break a running worker.
pub struct StreamParser {
    provider: ProviderId,
    session_id: Option<String>,
    /// Calls that started and have not ended, oldest first.
    open: Vec<(String, String, String)>,
    text: String,
    final_answer: Option<String>,
    error: String,
    pi_ended: bool,
    output_tokens: u64,
    noise: VecDeque<String>,
    result: Option<TurnResult>,
}

impl StreamParser {
    pub fn new(provider: ProviderId) -> Self {
        Self {
            provider,
            session_id: None,
            open: Vec::new(),
            text: String::new(),
            final_answer: None,
            error: String::new(),
            pi_ended: false,
            output_tokens: 0,
            noise: VecDeque::new(),
            result: None,
        }
    }

    /// Tool name and summary of the oldest unfinished call. A quiet stream is
    /// normal while one is running.
    pub fn open_tool(&self) -> Option<(&str, &str)> {
        self.open
            .first()
            .map(|(_, tool, summary)| (tool.as_str(), summary.as_str()))
    }

    /// A later result replaces an earlier one: claude continues after
    /// background work and then reports again.
    pub fn result(&self) -> Option<TurnResult> {
        self.result.clone().or_else(|| {
            // Older pi versions end without agent_settled.
            self.pi_ended.then(|| self.pi_result(false))
        })
    }

    /// Best explanation available when the stream ended without a result.
    pub fn failure_hint(&self) -> String {
        if self.error.is_empty() {
            self.noise.iter().cloned().collect::<Vec<_>>().join("\n")
        } else {
            self.error.clone()
        }
    }

    pub fn push_line(&mut self, line: &str) -> Vec<WorkerEvent> {
        let line = line.trim();
        if line.is_empty() {
            return Vec::new();
        }
        let Ok(event @ Value::Object(_)) = serde_json::from_str::<Value>(line) else {
            if self.noise.len() == MAX_NOISE_LINES {
                self.noise.pop_front();
            }
            self.noise.push_back(clip(line));
            return Vec::new();
        };
        let mut out = Vec::new();
        match self.provider {
            ProviderId::Claude => self.claude(&event, &mut out),
            ProviderId::Agy => self.agy(&event, &mut out),
            ProviderId::Codex => self.codex(&event, &mut out),
            ProviderId::Pi => self.pi(&event, &mut out),
            ProviderId::OpenCode => {}
        }
        out
    }

    fn session(&mut self, id: &Value, out: &mut Vec<WorkerEvent>) {
        if let Some(id) = id.as_str().filter(|id| valid_native_session_id(id))
            && self.session_id.as_deref() != Some(id)
        {
            self.session_id = Some(id.to_owned());
            out.push(WorkerEvent::SessionStarted {
                session_id: id.to_owned(),
            });
        }
    }

    fn start_tool(&mut self, id: &str, tool: &str, summary: String, out: &mut Vec<WorkerEvent>) {
        if self.open.iter().any(|(open, ..)| open == id) {
            return;
        }
        self.open
            .push((id.to_owned(), tool.to_owned(), summary.clone()));
        out.push(WorkerEvent::ToolActivity {
            id: id.to_owned(),
            tool: tool.to_owned(),
            summary,
            done: false,
            is_error: false,
        });
    }

    fn end_tool(&mut self, id: &str, is_error: bool, out: &mut Vec<WorkerEvent>) {
        if let Some(at) = self.open.iter().position(|(open, ..)| open == id) {
            let (id, tool, summary) = self.open.remove(at);
            out.push(WorkerEvent::ToolActivity {
                id,
                tool,
                summary,
                done: true,
                is_error,
            });
        }
    }

    fn say(text: &str, is_delta: bool, out: &mut Vec<WorkerEvent>) {
        if !text.is_empty() {
            out.push(WorkerEvent::AssistantOutput {
                text: text.to_owned(),
                is_delta,
            });
        }
    }

    fn complete(&mut self, result: TurnResult, out: &mut Vec<WorkerEvent>) {
        self.open.clear();
        self.result = Some(result.clone());
        out.push(WorkerEvent::TurnCompleted(result));
    }

    fn claude(&mut self, event: &Value, out: &mut Vec<WorkerEvent>) {
        let subagent = event["parent_tool_use_id"].is_string();
        let content = || event["message"]["content"].as_array().into_iter().flatten();
        match event["type"].as_str() {
            Some("system") if event["subtype"] == "init" => self.session(&event["session_id"], out),
            // Not from the model: the CLI words an API error like an answer.
            Some("assistant") if event["is_api_error_message"] == true => {}
            Some("assistant") => {
                // It goes on after a result, so that one was not the last.
                self.result = None;
                for block in content() {
                    match block["type"].as_str() {
                        Some("text") if !subagent => {
                            Self::say(block["text"].as_str().unwrap_or_default(), false, out);
                        }
                        Some("tool_use") => self.start_tool(
                            block["id"].as_str().unwrap_or_default(),
                            block["name"].as_str().unwrap_or("tool"),
                            tool_summary(&block["input"]),
                            out,
                        ),
                        _ => {}
                    }
                }
            }
            Some("user") => {
                for block in content().filter(|b| b["type"] == "tool_result") {
                    self.end_tool(
                        block["tool_use_id"].as_str().unwrap_or_default(),
                        block["is_error"] == true,
                        out,
                    );
                }
            }
            Some("result") => {
                self.session(&event["session_id"], out);
                let text = event["result"].as_str().unwrap_or_default().to_owned();
                let ok = event["subtype"] == "success" && event["is_error"] != true;
                let error = if ok {
                    String::new()
                } else {
                    event["errors"]
                        .as_array()
                        .map(|errors| {
                            errors
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join("; ")
                        })
                        .filter(|joined| !joined.is_empty())
                        .or_else(|| (!text.is_empty()).then(|| text.clone()))
                        .unwrap_or_else(|| event["subtype"].as_str().unwrap_or("failed").to_owned())
                };
                let usage = usage(event["usage"]["output_tokens"].as_u64());
                self.complete(
                    TurnResult {
                        ok,
                        final_text: if text == error { String::new() } else { text },
                        error,
                        usage_summary: usage,
                    },
                    out,
                );
            }
            _ => {}
        }
    }

    fn agy(&mut self, event: &Value, out: &mut Vec<WorkerEvent>) {
        match event["event"].as_str() {
            Some("init") => self.session(&event["conversation_id"], out),
            Some("step_update") => {
                let step = &event["step_update"];
                let id = step["step_index"].to_string();
                match step["step_type"].as_str() {
                    Some("tool") => {
                        let tool = step["tool_name"].as_str().unwrap_or("tool");
                        self.start_tool(
                            &id,
                            tool,
                            tool_summary(&step["tool_info"]["parameters"]),
                            out,
                        );
                        if let Some(state) = step["state"].as_str()
                            && !matches!(state, "ACTIVE" | "PENDING" | "QUEUED")
                        {
                            self.end_tool(&id, state != "DONE", out);
                        }
                    }
                    Some("agent_response") => {
                        Self::say(step["text_delta"].as_str().unwrap_or_default(), true, out);
                    }
                    _ => {}
                }
            }
            Some("result") => {
                let result = &event["result"];
                self.session(&result["conversation_id"], out);
                let ok = result["status"] == "SUCCESS";
                let error = if ok {
                    String::new()
                } else {
                    result["error"]
                        .as_str()
                        .filter(|error| !error.is_empty())
                        .or_else(|| result["status"].as_str())
                        .unwrap_or("failed")
                        .to_owned()
                };
                let usage = usage(result["usage"]["output_tokens"].as_u64());
                self.complete(
                    TurnResult {
                        ok,
                        final_text: result["response"].as_str().unwrap_or_default().to_owned(),
                        error,
                        usage_summary: usage,
                    },
                    out,
                );
            }
            _ => {}
        }
    }

    fn codex(&mut self, event: &Value, out: &mut Vec<WorkerEvent>) {
        let item = &event["item"];
        let id = item["id"].as_str().unwrap_or_default();
        let kind = item["type"].as_str().unwrap_or_default();
        match event["type"].as_str() {
            Some("thread.started") => self.session(&event["thread_id"], out),
            Some("item.started" | "item.updated") => {
                if let Some((tool, summary)) = codex_tool(kind, item) {
                    self.start_tool(id, &tool, summary, out);
                }
            }
            Some("item.completed") => match kind {
                "agent_message" => {
                    let text = item["text"].as_str().unwrap_or_default();
                    // Commentary announces the next step. It is not an answer.
                    // Older versions do not name the phase.
                    if item["phase"] == "final_answer" {
                        self.final_answer = Some(text.to_owned());
                    } else if item["phase"].is_null() {
                        text.clone_into(&mut self.text);
                    }
                    Self::say(text, false, out);
                }
                "error" => {
                    if let Some(message) = item["message"].as_str() {
                        message.clone_into(&mut self.error);
                    }
                }
                _ => {
                    if let Some((tool, summary)) = codex_tool(kind, item) {
                        // Some items are only ever reported as completed.
                        self.start_tool(id, &tool, summary, out);
                        let failed = item["status"] == "failed"
                            || item["exit_code"].as_i64().is_some_and(|code| code != 0);
                        self.end_tool(id, failed, out);
                    }
                }
            },
            // Also used for reconnect notices, so it never ends the turn.
            Some("error") => {
                if let Some(message) = event["message"].as_str() {
                    message.clone_into(&mut self.error);
                }
            }
            Some("turn.completed") => {
                let text = self
                    .final_answer
                    .take()
                    .unwrap_or_else(|| std::mem::take(&mut self.text));
                let usage = usage(event["usage"]["output_tokens"].as_u64());
                self.complete(
                    TurnResult {
                        ok: true,
                        final_text: text,
                        error: String::new(),
                        usage_summary: usage,
                    },
                    out,
                );
            }
            Some("turn.failed") => {
                let error = event["error"]["message"]
                    .as_str()
                    .filter(|error| !error.is_empty())
                    .unwrap_or(if self.error.is_empty() {
                        "turn failed"
                    } else {
                        &self.error
                    })
                    .to_owned();
                let text = std::mem::take(&mut self.text);
                self.complete(
                    TurnResult {
                        ok: false,
                        final_text: text,
                        error,
                        usage_summary: String::new(),
                    },
                    out,
                );
            }
            _ => {}
        }
    }

    fn pi(&mut self, event: &Value, out: &mut Vec<WorkerEvent>) {
        match event["type"].as_str() {
            Some("session") => self.session(&event["id"], out),
            Some("tool_execution_start") => self.start_tool(
                event["toolCallId"].as_str().unwrap_or_default(),
                event["toolName"].as_str().unwrap_or("tool"),
                tool_summary(&event["args"]),
                out,
            ),
            Some("tool_execution_end") => self.end_tool(
                event["toolCallId"].as_str().unwrap_or_default(),
                event["isError"] == true,
                out,
            ),
            Some("message_end") if event["message"]["role"] == "assistant" => {
                let message = &event["message"];
                let text = message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "text")
                    .filter_map(|part| part["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                self.output_tokens += message["usage"]["output"].as_u64().unwrap_or(0);
                // The process exits with 0 either way.
                self.error = match message["stopReason"].as_str() {
                    Some(reason @ ("error" | "aborted")) => message["errorMessage"]
                        .as_str()
                        .filter(|error| !error.is_empty())
                        .unwrap_or(reason)
                        .to_owned(),
                    _ => String::new(),
                };
                Self::say(&text, false, out);
                self.text = text;
                self.pi_ended = false;
            }
            Some("agent_start") => {
                self.pi_ended = false;
                self.result = None;
            }
            Some("agent_end") => self.pi_ended = event["willRetry"] != true,
            // turn_end follows every model call, agent_end can be retried.
            Some("agent_settled") => {
                let result = self.pi_result(event["aborted"] == true);
                self.complete(result, out);
            }
            _ => {}
        }
    }

    fn pi_result(&self, aborted: bool) -> TurnResult {
        let error = if aborted && self.error.is_empty() {
            "aborted".to_owned()
        } else {
            self.error.clone()
        };
        TurnResult {
            ok: error.is_empty(),
            final_text: self.text.clone(),
            error,
            usage_summary: usage(Some(self.output_tokens)),
        }
    }
}

fn usage(output_tokens: Option<u64>) -> String {
    output_tokens
        .filter(|&tokens| tokens > 0)
        .map(|tokens| format!("{tokens} output tokens"))
        .unwrap_or_default()
}

fn clip(text: &str) -> String {
    let mut line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some((at, _)) = line.char_indices().nth(MAX_SUMMARY_CHARS) {
        line.truncate(at);
        line.push('…');
    }
    line
}

/// The one argument that tells a reader what the call does.
fn tool_summary(input: &Value) -> String {
    const KEYS: [&str; 14] = [
        "command",
        "CommandLine",
        "file_path",
        "path",
        "AbsolutePath",
        "TargetFile",
        "notebook_path",
        "pattern",
        "Query",
        "query",
        "url",
        "Url",
        "description",
        "prompt",
    ];
    KEYS.iter()
        .find_map(|key| input[*key].as_str().filter(|text| !text.trim().is_empty()))
        .map(clip)
        .unwrap_or_default()
}

fn codex_tool(kind: &str, item: &Value) -> Option<(String, String)> {
    let text = |key: &str| clip(item[key].as_str().unwrap_or_default());
    Some(match kind {
        "command_execution" => ("shell".into(), text("command")),
        "file_change" => (
            "edit".into(),
            clip(
                &item["changes"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|change| change["path"].as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
        ),
        "mcp_tool_call" => ("mcp".into(), format!("{}/{}", text("server"), text("tool"))),
        "web_search" => ("web_search".into(), text("query")),
        // Wraps the command_execution item that carries the actual command.
        "tool_call" => (text("tool"), String::new()),
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
