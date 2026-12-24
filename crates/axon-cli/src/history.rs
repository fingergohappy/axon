//! Browse or search saved agent sessions through the control API.
use crate::{
    client::{ApiClient, target_host},
    search::{plain, snippet},
};
use anyhow::{Result, ensure};
use axon_proto::{topology::HistorySessionsResponse, v1::ProviderId};
use axon_providers::history::valid_resume_command;
use clap::Args;
use reqwest::Method;
use serde_json::Value;
use std::io::{self, IsTerminal, Write};
use url::form_urlencoded;

#[derive(Args)]
pub(crate) struct History {
    /// Case-insensitive literal text to find. Omit to browse recent sessions.
    query: Option<String>,
    /// Restrict results to one node.
    #[arg(long, value_parser = |raw: &str| target_host("", Some(raw)))]
    host: Option<String>,
    #[arg(long, value_parser = ["claude", "codex", "agy", "pi", "opencode"], ignore_case = true)]
    provider: Option<String>,
    /// Maximum number of sessions (1..=100).
    #[arg(
        short = 'n', long, value_name = "N", default_value_t = 20,
        value_parser = clap::value_parser!(u8).range(1..=100)
    )]
    limit: u8,
    /// Messages to preview per session (0..=10).
    #[arg(
        long, value_name = "N", default_value_t = 3,
        value_parser = clap::value_parser!(u8).range(0..=10)
    )]
    tail: u8,
    #[arg(long)]
    json: bool,
}

impl History {
    fn query_string(&self) -> String {
        let mut qs = form_urlencoded::Serializer::new(String::new());
        if let Some(query) = &self.query {
            qs.append_pair("q", query);
        }
        if let Some(host) = &self.host {
            qs.append_pair("host", host);
        }
        if let Some(provider) = &self.provider {
            qs.append_pair("provider", &provider.to_ascii_lowercase());
        }
        qs.append_pair("limit", &self.limit.to_string())
            .append_pair("tail", &self.tail.to_string());
        qs.finish()
    }

    pub(crate) async fn run(self, api: &ApiClient) -> Result<()> {
        let qs = self.query_string();
        let data = api
            .control_request(Method::GET, &format!("/history/sessions?{qs}"), Value::Null)
            .await?;
        let response = decode(data)?;
        if self.json {
            serde_json::to_writer(io::stdout().lock(), &response)?;
            writeln!(io::stdout().lock())?;
        } else {
            render(
                &response,
                io::stdout().is_terminal(),
                io::stdout().lock(),
                io::stderr().lock(),
            )?;
        }
        Ok(())
    }
}

fn decode(data: Value) -> Result<HistorySessionsResponse> {
    let response: HistorySessionsResponse = serde_json::from_value(data)?;
    // A direct --url target can supply commands without a local gateway check.
    ensure!(
        response.sessions.iter().all(valid_resume_command),
        "invalid resume command in session history"
    );
    Ok(response)
}

fn render(
    response: &HistorySessionsResponse,
    color: bool,
    mut out: impl Write,
    mut err: impl Write,
) -> io::Result<()> {
    if response.sessions.is_empty() {
        writeln!(out, "No sessions found.")?;
    }
    for session in &response.sessions {
        let provider = match session.provider {
            ProviderId::Claude => "claude",
            ProviderId::Codex => "codex",
            ProviderId::Agy => "agy",
            ProviderId::Pi => "pi",
            ProviderId::OpenCode => "opencode",
        };
        writeln!(
            out,
            "[{}] {provider}  {}  {}",
            plain(&session.host_id),
            session.updated_at.format("%Y-%m-%dT%H:%M:%SZ"),
            plain(&session.title),
        )?;
        if !session.cwd.is_empty() {
            writeln!(out, "  cwd: {}", plain(&session.cwd))?;
        }
        if !session.match_snippet.is_empty() {
            let matched = snippet(
                &session.match_snippet,
                session.match_start,
                session.match_end,
                color,
            );
            writeln!(out, "> {matched}")?;
        }
        for message in &session.last_messages {
            writeln!(out, "  {}: {}", plain(&message.role), plain(&message.text))?;
        }
        writeln!(out, "  {}", session.resume_command)?;
    }
    if response.truncated {
        writeln!(err, "History results truncated.")?;
    }
    for host in &response.hosts {
        if !host.online {
            writeln!(err, "Host {} offline.", plain(&host.host_id))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command};
    use clap::Parser;
    use serde_json::json;

    #[test]
    fn options_and_query_encoding() {
        let parse = |args: &[&str]| {
            let Command::History(options) =
                Cli::try_parse_from(["axon", "history"].into_iter().chain(args.iter().copied()))
                    .unwrap()
                    .command
            else {
                panic!("expected history")
            };
            options
        };
        let browse = parse(&[]);
        assert!(!browse.json);
        assert_eq!(browse.query_string(), "limit=20&tail=3");
        let options = parse(&[
            "中 +&=#?",
            "--host",
            " FFL ",
            "--provider",
            "OpenCode",
            "-n",
            "100",
            "--tail",
            "0",
            "--json",
        ]);
        assert!(options.json);
        assert_eq!(
            options.query_string(),
            "q=%E4%B8%AD+%2B%26%3D%23%3F&host=ffl&provider=opencode&limit=100&tail=0"
        );
        for (flag, value) in [
            ("--host", "a/b"),
            ("--host", " LOCAL "),
            ("--provider", "shell"),
            ("-n", "0"),
            ("--limit", "101"),
            ("--tail", "11"),
        ] {
            assert!(Cli::try_parse_from(["axon", "history", flag, value]).is_err());
        }
    }

    #[test]
    fn renders_history_and_checks_commands_from_remote_daemon() {
        let mut data = json!({
            "query":"中文","truncated":true,
            "hosts":[{"hostId":"b","online":false,"truncated":false,"error":"offline"}],
            "sessions":[{
                "hostId":"a","provider":"claude","nativeSessionId":"demo",
                "cwd":"/tmp\tproject","title":"demo\nchat","updatedAt":"2026-01-01T00:00:00Z",
                "resumeCommand":"claude --resume demo",
                "matchSnippet":"前\u{0085}中文后","matchStart":5,"matchEnd":11,
                "lastMessages":[{"role":"user","text":"hello"},{"role":"assistant","text":"ok\x1b[2J"}]
            }]
        });
        let response = decode(data.clone()).unwrap();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        render(&response, true, &mut out, &mut err).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            concat!(
                "[a] claude  2026-01-01T00:00:00Z  demo chat\n",
                "  cwd: /tmp project\n> 前 \x1b[1;31m中文\x1b[0m后\n",
                "  user: hello\n  assistant: ok [2J\n  claude --resume demo\n"
            )
        );
        assert_eq!(err, b"History results truncated.\nHost b offline.\n");
        data["sessions"][0]["resumeCommand"] = json!("claude --resume demo; echo injected");
        assert!(decode(data.clone()).is_err());
        data["sessions"][0]["nativeSessionId"] = json!("--dangerously-skip-permissions");
        data["sessions"][0]["resumeCommand"] =
            json!("claude --resume --dangerously-skip-permissions");
        assert!(decode(data).is_err());
    }
}
