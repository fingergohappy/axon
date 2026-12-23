//! Cluster search over the control API.
use crate::client::ApiClient;
use anyhow::Result;
use axon_proto::topology::{SearchHit, SearchHitKind, SearchResponse};
use clap::Args;
use reqwest::Method;
use serde_json::Value;
use std::io::{self, IsTerminal, Write};
use url::form_urlencoded;

#[derive(Args)]
pub(crate) struct Grep {
    query: String,
    /// Restrict the search to one node.
    #[arg(long, value_parser = |raw: &str| crate::client::target_host("", Some(raw)))]
    host: Option<String>,
    #[arg(
        long,
        default_value = "all",
        value_parser = ["all", "screen", "timeline", "meta"],
        ignore_case = true
    )]
    scope: String,
    /// Treat QUERY as a regular expression.
    #[arg(short = 'E', long)]
    regex: bool,
    #[arg(short = 's', long)]
    case_sensitive: bool,
    /// Lines of context around each screen match (0..=5).
    #[arg(
        short = 'C', long, value_name = "N", default_value_t = 1,
        value_parser = clap::value_parser!(u8).range(0..=5)
    )]
    context: u8,
    /// Maximum number of results (1..=200).
    #[arg(
        short = 'n', long, value_name = "N", default_value_t = 50,
        value_parser = clap::value_parser!(u8).range(1..=200)
    )]
    limit: u8,
    /// Search closed agent sessions as well.
    #[arg(long)]
    include_closed: bool,
    #[arg(long)]
    json: bool,
}

impl Grep {
    fn query_string(&self) -> String {
        let mut qs = form_urlencoded::Serializer::new(String::new());
        qs.append_pair("q", &self.query)
            .append_pair("scope", &self.scope)
            .append_pair("regex", &self.regex.to_string())
            .append_pair("caseSensitive", &self.case_sensitive.to_string())
            .append_pair("context", &self.context.to_string())
            .append_pair("limit", &self.limit.to_string())
            .append_pair("includeClosed", &self.include_closed.to_string());
        if let Some(host) = &self.host {
            qs.append_pair("host", host);
        }
        qs.finish()
    }

    pub(crate) async fn run(self, api: &ApiClient) -> Result<()> {
        let qs = self.query_string();
        let data = api
            .control_request(Method::GET, &format!("/search?{qs}"), Value::Null)
            .await?;
        if self.json {
            writeln!(io::stdout().lock(), "{data}")?;
        } else {
            let response = serde_json::from_value(data)?;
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

// Terminal output and messages may contain control sequences. Replace them
// after splitting at the byte offsets supplied by the server.
fn plain(text: &str) -> String {
    text.replace(char::is_control, " ")
}

fn snippet(hit: &SearchHit, color: bool) -> String {
    let text = &hit.snippet;
    let (start, end) = (hit.match_start, hit.match_end);
    if color
        && start < end
        && let Some(found) = text.get(start..end)
    {
        format!(
            "{}\x1b[1;31m{}\x1b[0m{}",
            plain(&text[..start]),
            plain(found),
            plain(&text[end..])
        )
    } else {
        plain(text)
    }
}

fn render(
    response: &SearchResponse,
    color: bool,
    mut out: impl Write,
    mut err: impl Write,
) -> io::Result<()> {
    if response.hits.is_empty() {
        writeln!(out, "No matches found.")?;
    }
    for hit in &response.hits {
        let tag = match hit.kind {
            SearchHitKind::Meta => "meta",
            SearchHitKind::Screen => "screen",
            SearchHitKind::Timeline => "chat",
        };
        let target = match &hit.pane_key {
            Some(key) => key.to_string(),
            None => plain(&hit.session_id),
        };
        write!(out, "[{tag}] {target}")?;
        if !hit.workspace_session.is_empty() || !hit.window_name.is_empty() {
            write!(
                out,
                " {}/{}",
                plain(&hit.workspace_session),
                plain(&hit.window_name)
            )?;
        }
        if hit.line_number > 0 {
            write!(out, ":{}", hit.line_number)?;
        } else if let Some(time) = hit.timestamp {
            write!(out, " {}", time.format("%Y-%m-%dT%H:%M:%SZ"))?;
        }
        let matched = snippet(hit, color);
        if hit.before.is_empty() && hit.after.is_empty() {
            writeln!(out, "  {matched}")?;
        } else {
            writeln!(out)?;
            for line in &hit.before {
                writeln!(out, "  {}", plain(line))?;
            }
            writeln!(out, "> {matched}")?;
            for line in &hit.after {
                writeln!(out, "  {}", plain(line))?;
            }
        }
    }
    if response.truncated {
        writeln!(err, "Search results truncated.")?;
    }
    for host in &response.hosts {
        if !host.online {
            writeln!(err, "Host {} offline.", host.host_id)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Command};
    use axon_proto::topology::SearchHostStatus;
    use clap::Parser;

    #[test]
    fn grep_options_and_query_encoding() {
        let Command::Grep(defaults) = Cli::try_parse_from(["axon", "grep", "q"]).unwrap().command
        else {
            panic!("expected grep");
        };
        assert!(!defaults.json);
        assert_eq!(
            defaults.query_string(),
            "q=q&scope=all&regex=false&caseSensitive=false&context=1&limit=50&includeClosed=false"
        );
        let Command::Grep(options) = Cli::try_parse_from([
            "axon",
            "search",
            "中 +&=#?",
            "--host",
            "b",
            "--scope",
            "screen",
            "-E",
            "-s",
            "-C",
            "0",
            "-n",
            "200",
            "--include-closed",
            "--json",
        ])
        .unwrap()
        .command
        else {
            panic!("expected grep");
        };
        assert!(options.json);
        assert_eq!(
            options.query_string(),
            concat!(
                "q=%E4%B8%AD+%2B%26%3D%23%3F&scope=screen&regex=true&caseSensitive=true",
                "&context=0&limit=200&includeClosed=true&host=b"
            )
        );
        for (flag, value) in [("-C", "6"), ("-n", "0"), ("-n", "201"), ("--scope", "chat")] {
            assert!(Cli::try_parse_from(["axon", "grep", "q", flag, value]).is_err());
        }
    }

    #[test]
    fn host_normalized_and_validated_before_request() {
        let parse = |host| Cli::try_parse_from(["axon", "grep", "q", "--host", host]);
        let Command::Grep(options) = parse(" FFL ").unwrap().command else {
            panic!("expected grep");
        };
        assert_eq!(options.host.as_deref(), Some("ffl"));
        assert!(options.query_string().ends_with("&host=ffl"));
        for invalid in [" ", "a/b", " LOCAL ", "native"] {
            assert!(parse(invalid).is_err());
        }
    }

    #[test]
    fn highlights_only_valid_utf8_ranges() {
        let mut hit = SearchHit {
            snippet: "前中文后".into(),
            match_start: 3,
            match_end: 9,
            ..Default::default()
        };
        assert_eq!(snippet(&hit, true), "前\x1b[1;31m中文\x1b[0m后");
        assert_eq!(snippet(&hit, false), "前中文后");
        for (start, end) in [(1, 9), (3, 8), (6, 6), (9, 3), (3, usize::MAX)] {
            hit.match_start = start;
            hit.match_end = end;
            assert_eq!(snippet(&hit, true), hit.snippet);
        }
    }

    #[test]
    fn renders_search_hits_and_context() {
        let pane = SearchHit {
            host_id: "a".into(),
            pane_key: Some("a:p".parse().unwrap()),
            workspace_session: "demo".into(),
            window_name: "code".into(),
            snippet: "cwd: /tmp".into(),
            ..Default::default()
        };
        let response = SearchResponse {
            hits: vec![
                pane.clone(),
                SearchHit {
                    kind: SearchHitKind::Screen,
                    line_number: 4,
                    snippet: "中文".into(),
                    before: vec!["before".into()],
                    after: vec!["after".into()],
                    ..pane
                },
                SearchHit {
                    kind: SearchHitKind::Timeline,
                    host_id: "b".into(),
                    session_id: "b:agent".into(),
                    timestamp: Some("2026-01-01T00:00:00Z".parse().unwrap()),
                    snippet: "hello\nworld\x1b[2J".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        render(&response, false, &mut out, &mut err).unwrap();
        assert!(err.is_empty());
        assert_eq!(
            String::from_utf8(out).unwrap(),
            concat!(
                "[meta] a:p demo/code  cwd: /tmp\n",
                "[screen] a:p demo/code:4\n  before\n> 中文\n  after\n",
                "[chat] b:agent 2026-01-01T00:00:00Z  hello world [2J\n"
            )
        );
    }

    #[test]
    fn empty_results_and_warnings_use_separate_streams() {
        let response = SearchResponse {
            truncated: true,
            hosts: vec![SearchHostStatus {
                host_id: "b".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        render(&response, false, &mut out, &mut err).unwrap();
        assert_eq!(out, b"No matches found.\n");
        assert_eq!(err, b"Search results truncated.\nHost b offline.\n");
    }
}
