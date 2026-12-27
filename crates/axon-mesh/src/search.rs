//! One-hop search. Each owner applies the same ordering and limit as the gateway.
use crate::{Api, Mesh, auth::Sender};
use anyhow::{Result, ensure};
use axon_dispatch::{Error, SessionRecord, SessionService};
use axon_mux::Mux;
use axon_proto::{
    address::PaneKey,
    topology::{
        PaneBackend, PaneSummary, SearchHit, SearchHitKind, SearchHostStatus, SearchResponse,
        SearchScope,
    },
    v1::TimelineItem,
};
use axum::{
    Extension, Json,
    extract::{Query, State},
};
use futures_util::{Stream, StreamExt, future::join_all, stream};
use regex::{Regex, RegexBuilder};
use serde::{
    Deserialize, Deserializer,
    de::{Error as _, IntoDeserializer},
};
use std::{cmp::Reverse, collections::HashMap, time::Duration};
use tokio::time::{Instant, timeout, timeout_at};

const PER_SOURCE: usize = 5;
const SNIPPET: usize = 240;
const JSONL_SEARCH_PER_SESSION: usize = 500;
const JSONL_SEARCH_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Params {
    q: String,
    #[serde(default, deserialize_with = "scope")]
    scope: SearchScope,
    host: Option<String>,
    #[serde(default, deserialize_with = "flag")]
    regex: bool,
    #[serde(default, alias = "case_sensitive", deserialize_with = "flag")]
    case_sensitive: bool,
    #[serde(default = "default_context")]
    context: usize,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default, alias = "include_closed", deserialize_with = "flag")]
    include_closed: bool,
}

fn default_context() -> usize {
    1
}
fn default_limit() -> usize {
    50
}

fn flag<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    match String::deserialize(d)?.as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(D::Error::custom("expected true, false, 1 or 0")),
    }
}

fn scope<'de, D: Deserializer<'de>>(d: D) -> Result<SearchScope, D::Error> {
    SearchScope::deserialize(
        String::deserialize(d)?
            .to_ascii_lowercase()
            .into_deserializer(),
    )
}

impl Params {
    fn matcher(&self) -> Result<Matcher> {
        ensure!(
            !self.q.trim().is_empty()
                && self.q.chars().count() <= 256
                && !self.q.chars().any(char::is_control),
            "invalid search query"
        );
        ensure!(self.context <= 5, "context must be 0..=5");
        ensure!((1..=200).contains(&self.limit), "limit must be 1..=200");
        let pattern = if self.regex {
            self.q.clone()
        } else {
            regex::escape(&self.q)
        };
        Ok(Matcher(
            RegexBuilder::new(&pattern)
                .case_insensitive(!self.case_sensitive)
                .size_limit(256 * 1024)
                .dfa_size_limit(256 * 1024)
                .build()
                .map_err(|_| Error::Invalid("invalid or oversized regex"))?,
        ))
    }

    fn valid_hit(&self, node: &str, hit: &SearchHit) -> bool {
        let valid_line = |s: &str| {
            s.len() <= SNIPPET * 4
                && s.chars().count() <= SNIPPET
                && !s.chars().any(char::is_control)
        };
        let in_scope = match self.scope {
            SearchScope::All => true,
            SearchScope::Screen => hit.kind == SearchHitKind::Screen,
            SearchScope::Meta => hit.kind == SearchHitKind::Meta,
            SearchScope::Timeline => hit.kind == SearchHitKind::Timeline,
        };
        let context = if hit.kind == SearchHitKind::Screen {
            self.context
        } else {
            0
        };
        in_scope
            && (self.include_closed || hit.active)
            && hit.host_id == node
            && hit.pane_key.as_ref().is_none_or(|k| k.node_id() == node)
            && (hit.session_id.is_empty()
                || hit
                    .session_id
                    .split_once(':')
                    .is_some_and(|(owner, id)| owner == node && !id.is_empty()))
            && hit.before.len() <= context
            && hit.after.len() <= context
            && valid_line(&hit.snippet)
            && hit.snippet.get(hit.match_start..hit.match_end).is_some()
            && hit
                .before
                .iter()
                .chain(&hit.after)
                .all(|line| valid_line(line))
    }

    fn peer_result(&self, node: &str, response: Result<SearchResponse>) -> SearchResponse {
        if let Ok(result) = response
            && result.query == self.q
            && result.hits.len() <= self.limit
            && matches!(&result.hosts[..], [host] if host.host_id == node && host.online && host.truncated == result.truncated)
            && result.hits.iter().all(|h| self.valid_hit(node, h))
        {
            return result;
        }
        SearchResponse {
            query: self.q.clone(),
            hosts: vec![SearchHostStatus {
                host_id: node.into(),
                error: "peer unavailable".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn peer_path(&self, owner: &str) -> String {
        let scope = match self.scope {
            SearchScope::All => "all",
            SearchScope::Screen => "screen",
            SearchScope::Meta => "meta",
            SearchScope::Timeline => "timeline",
        };
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("q", &self.q)
            .append_pair("host", owner)
            .append_pair("scope", scope)
            .append_pair("regex", &self.regex.to_string())
            .append_pair("caseSensitive", &self.case_sensitive.to_string())
            .append_pair("context", &self.context.to_string())
            .append_pair("limit", &self.limit.to_string())
            .append_pair("includeClosed", &self.include_closed.to_string())
            .finish();
        format!("/peer/v1/search?{query}")
    }
}

pub(super) async fn handle(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Query(p): Query<Params>,
) -> Api<SearchResponse> {
    let matcher = p.matcher()?;
    let single_hop = peer.is_some();
    if let Some(host) = &p.host
        && m.remote_host(peer, host)?
        && !m.peers.contains_key(host)
    {
        return Err(Error::NotFound.into());
    }
    Ok(Json(
        if single_hop || p.host.as_deref() == Some(m.store.owner()) {
            m.local_search(&p, matcher).await?
        } else {
            m.aggregate_search(&p, matcher).await?
        },
    ))
}

struct Matcher(Regex);

fn single_line(ch: char) -> char {
    if ch.is_control() { ' ' } else { ch }
}

impl Matcher {
    // Retain the start of a very wide match and highlight only its visible
    // part. Positions are byte indices; only the clipping budget counts chars.
    fn find(&self, prefix: &str, text: &str) -> Option<SearchHit> {
        let found = self.0.find(text)?;
        let budget = SNIPPET - prefix.chars().count();
        let width = found.as_str().chars().take(budget).count();
        // Use the spare room on the left if the match is near the end.
        let right = text[found.end()..]
            .chars()
            .take((budget - width).div_ceil(2))
            .count();
        let left = text[..found.start()]
            .char_indices()
            .rev()
            .take(budget - width - right)
            .last()
            .map_or(found.start(), |(i, _)| i);
        // A C1 control occupies two input bytes but only one output byte.
        // Advance both boundaries in the output, including for empty matches.
        let mut snippet = prefix.to_owned();
        let (mut match_start, mut match_end) = (prefix.len(), prefix.len());
        for (offset, ch) in text[left..].char_indices().take(budget) {
            snippet.push(single_line(ch));
            if left + offset < found.start() {
                match_start = snippet.len();
            }
            if left + offset < found.end() {
                match_end = snippet.len();
            }
        }
        Some(SearchHit {
            match_start,
            match_end,
            snippet,
            ..Default::default()
        })
    }

    fn meta(&self, pane: &PaneSummary) -> Option<SearchHit> {
        [
            ("displayName: ", &pane.display_name),
            ("window: ", &pane.window_name),
            ("session: ", &pane.session),
            ("cwd: ", &pane.cwd),
            ("title: ", &pane.title),
            ("fgCommand: ", &pane.fg_command),
            ("hookMsg: ", &pane.hook_msg),
        ]
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .find_map(|(prefix, v)| self.find(prefix, v))
    }

    fn screen(&self, text: &str, context: usize) -> (Vec<SearchHit>, bool) {
        let lines: Vec<_> = text.lines().collect();
        let nearby = |rows: &[&str]| {
            rows.iter()
                .map(|s| s.chars().take(SNIPPET).map(single_line).collect())
                .collect()
        };
        let mut hits = Vec::new();
        for (i, line) in lines.iter().enumerate().rev() {
            if let Some(mut hit) = self.find("", line) {
                if hits.len() == PER_SOURCE {
                    return (hits, true);
                }
                hit.kind = SearchHitKind::Screen;
                hit.line_number = i + 1;
                hit.before = nearby(&lines[i.saturating_sub(context)..i]);
                hit.after = nearby(&lines[i + 1..(i + 1 + context).min(lines.len())]);
                hits.push(hit);
            }
        }
        (hits, false)
    }

    fn item(&self, item: &TimelineItem) -> Option<SearchHit> {
        // v1 represents the approval title/detail as summary/command.
        [
            &item.text,
            &item.markdown,
            &item.summary,
            &item.step_text,
            &item.tool_name,
        ]
        .into_iter()
        .chain(item.items.iter().flat_map(|s| [&s.label, &s.detail]))
        .chain(item.approval.iter().flat_map(|a| [&a.summary, &a.command]))
        .chain(
            item.question
                .iter()
                .flat_map(|q| &q.questions)
                .chain(&item.questions)
                .map(|q| &q.question),
        )
        .filter(|s| !s.is_empty())
        .find_map(|s| self.find("", s))
    }
}

fn set_pane(hit: &mut SearchHit, pane: &PaneSummary) {
    hit.host_id = pane.key.node_id().to_owned();
    hit.pane_key = Some(pane.key.clone());
    hit.workspace_session.clone_from(&pane.session);
    hit.window_name.clone_from(&pane.window_name);
    hit.display_name.clone_from(&pane.display_name);
    hit.cwd.clone_from(&pane.cwd);
    hit.active = true;
}

fn rank(hits: &mut Vec<SearchHit>, limit: usize) -> bool {
    fn pane_order(key: &PaneKey) -> (u8, &str) {
        (key.backend() as u8, key.pane_id())
    }
    hits.sort_by(|a, b| {
        let priority = |h: &SearchHit| {
            (
                !h.active,
                h.kind,
                Reverse(h.timestamp),
                Reverse(h.line_number),
            )
        };
        priority(a)
            .cmp(&priority(b))
            .then_with(|| a.host_id.cmp(&b.host_id))
            .then_with(|| {
                a.pane_key
                    .as_ref()
                    .map(pane_order)
                    .cmp(&b.pane_key.as_ref().map(pane_order))
            })
            .then_with(|| a.session_id.cmp(&b.session_id))
            // Descending IDs also put the empty ID (session title) last.
            .then_with(|| b.item_id.cmp(&a.item_id))
    });
    let truncated = hits.len() > limit;
    hits.truncate(limit);
    truncated
}

/// What the stream gave until the deadline, and whether there was more to come.
async fn collect_until<T>(stream: impl Stream<Item = T>, deadline: Instant) -> (Vec<T>, bool) {
    let mut stream = std::pin::pin!(stream);
    let mut items = Vec::new();
    loop {
        match timeout_at(deadline, stream.next()).await {
            Ok(Some(item)) => items.push(item),
            Ok(None) => return (items, false),
            Err(_) => return (items, true),
        }
    }
}

#[derive(Default)]
struct TimelineMatches {
    counts: HashMap<String, usize>,
    hits: Vec<SearchHit>,
    truncated: bool,
}

impl TimelineMatches {
    fn visit(
        &mut self,
        matcher: &Matcher,
        panes: &HashMap<String, PaneSummary>,
        record: &SessionRecord,
        item: Option<&TimelineItem>,
    ) {
        let s = &record.session;
        let found = match item {
            Some(item) => matcher.item(item),
            None => [&s.title, &s.short_title, &s.task_title, &s.preview]
                .into_iter()
                .filter(|v| !v.is_empty())
                .find_map(|v| matcher.find("", v)),
        };
        let Some(mut hit) = found else { return };
        let count = self.counts.entry(s.id.clone()).or_default();
        if *count == PER_SOURCE {
            self.truncated = true;
            return;
        }
        *count += 1;
        if let Some(pane) = panes.get(&record.pane_key)
            && pane
                .instance_id
                .as_ref()
                .is_some_and(|id| id.as_str() == record.instance_id)
        {
            set_pane(&mut hit, pane);
        } else {
            hit.host_id.clone_from(&s.machine_id);
            hit.pane_key = record.pane_key.parse().ok();
        }
        if hit.display_name.is_empty() {
            hit.display_name.clone_from(&s.title);
        }
        if !s.cwd.is_empty() {
            hit.cwd.clone_from(&s.cwd);
        }
        hit.active = record.active;
        hit.kind = SearchHitKind::Timeline;
        hit.session_id.clone_from(&s.id);
        hit.timestamp = Some(s.updated_at);
        if let Some(item) = item {
            hit.item_id.clone_from(&item.id);
            if let Ok(serde_json::Value::String(kind)) = serde_json::to_value(item.item_type) {
                hit.item_type = kind;
            }
            hit.timestamp = Some(item.ts);
        }
        self.hits.push(hit);
    }
}

impl Mesh {
    async fn search_capture(&self, pane: &PaneSummary) -> Option<String> {
        if pane.backend != PaneBackend::Native {
            return None;
        }
        let id = pane.key.pane_id();
        let text = timeout(
            Duration::from_millis(500),
            self.mux.peek_capture(id, 2000, false),
        )
        .await
        .ok()?
        .ok()?;
        // A pane may have been replaced while waiting for its shim.
        let current = self.mux.observe_gate(id).await.ok()?;
        (pane.instance_id.as_ref() == Some(&current.instance_id)).then_some(text)
    }

    async fn local_search(&self, p: &Params, matcher: Matcher) -> Result<SearchResponse> {
        let panes = self.local_topology().await?.panes;
        let mut hits = Vec::new();
        let mut truncated = false;
        if p.scope != SearchScope::Timeline {
            let sessions: HashMap<_, _> = self
                .db(|m| {
                    Ok(SessionService::new(m.store.clone())
                        .list()?
                        .into_iter()
                        .map(|r| (r.pane_key, (r.instance_id, r.session.id)))
                        .collect())
                })
                .await?;
            let mut pane_overflow = false;
            let mut add = |pane: &PaneSummary, mut hit: SearchHit| {
                set_pane(&mut hit, pane);
                if let Some((instance, id)) = sessions.get(&pane.key.to_string())
                    && pane
                        .instance_id
                        .as_ref()
                        .is_some_and(|i| i.as_str() == instance)
                {
                    hit.session_id.clone_from(id);
                }
                hits.push(hit);
                if hits.len() >= 2 * p.limit {
                    truncated |= rank(&mut hits, p.limit);
                }
            };
            if matches!(p.scope, SearchScope::All | SearchScope::Meta) {
                for pane in &panes {
                    if let Some(hit) = matcher.meta(pane) {
                        add(pane, hit);
                    }
                }
            }
            if matches!(p.scope, SearchScope::All | SearchScope::Screen) {
                let captures = stream::iter(0..panes.len())
                    .map(|i| {
                        let pane = &panes[i];
                        async move { (pane, self.search_capture(pane).await) }
                    })
                    .buffer_unordered(8);
                tokio::pin!(captures);
                while let Some((pane, text)) = captures.next().await {
                    if let Some(text) = text {
                        let (matches, more) = matcher.screen(&text, p.context);
                        pane_overflow |= more;
                        for hit in matches {
                            add(pane, hit);
                        }
                    }
                }
            }
            truncated |= pane_overflow;
        }
        if matches!(p.scope, SearchScope::All | SearchScope::Timeline) {
            let closed = p.include_closed;
            let limit = p.limit;
            let rows = self
                .db(move |m| Ok(SessionService::new(m.store.clone()).scan_search(closed)?))
                .await?;
            // Read recent JSONL entries for active sessions outside the DB permit.
            let mut active_with_jsonl: Vec<SessionRecord> = rows
                .sessions
                .values()
                .filter(|r| {
                    r.active && (!r.transcript_path.is_empty() || !r.native_session_id.is_empty())
                })
                .cloned()
                .collect();
            active_with_jsonl.sort_by(|a, b| {
                Reverse(a.session.updated_at)
                    .cmp(&Reverse(b.session.updated_at))
                    .then_with(|| a.session.id.cmp(&b.session.id))
            });

            let mut jsonl_by_session: Vec<(String, Vec<TimelineItem>)> = Vec::new();
            let mut jsonl_timed_out = false;
            if !active_with_jsonl.is_empty() {
                let fetches = stream::iter(active_with_jsonl)
                    .map(|record| async move {
                        let target = crate::runtime::transcript::target(&record);
                        let provider = self.providers.registry.get(target.provider_id)?;
                        let page = provider
                            .fetch_history_page(
                                &target.transcript,
                                None,
                                JSONL_SEARCH_PER_SESSION,
                                &self.providers.env,
                            )
                            .await
                            .ok()?;
                        let fallback_ts = if page.source.is_empty() {
                            record.session.updated_at
                        } else {
                            tokio::fs::metadata(&page.source)
                                .await
                                .ok()
                                .and_then(|meta| meta.modified().ok())
                                .map(chrono::DateTime::<chrono::Utc>::from)
                                .unwrap_or(record.session.updated_at)
                        };
                        let conv_tag =
                            crate::runtime::transcript::conversation_tag(&record, &page.source);
                        let sid = record.session.id;
                        let items = page
                            .entries
                            .into_iter()
                            .filter_map(|e| {
                                crate::runtime::transcript::timeline_item_at(
                                    &sid,
                                    &conv_tag,
                                    e,
                                    fallback_ts,
                                )
                                .ok()
                            })
                            .collect::<Vec<_>>();
                        Some((sid, items))
                    })
                    .buffer_unordered(4);
                let (results, timed_out) =
                    collect_until(fetches, Instant::now() + JSONL_SEARCH_TIMEOUT).await;
                jsonl_timed_out = timed_out;
                jsonl_by_session = results
                    .into_iter()
                    .flatten()
                    .filter(|(_, items)| !items.is_empty())
                    .collect();
            }

            let timeline = tokio::task::spawn_blocking(move || -> Result<TimelineMatches> {
                let panes = panes.into_iter().map(|p| (p.key.to_string(), p)).collect();
                let mut result = TimelineMatches {
                    truncated: rows.truncated || jsonl_timed_out,
                    ..Default::default()
                };
                let mut visit = |record: &SessionRecord, item: Option<&TimelineItem>| {
                    result.visit(&matcher, &panes, record, item);
                    if result.hits.len() >= 2 * limit {
                        result.truncated |= rank(&mut result.hits, limit);
                    }
                };
                let mut phone_prompts_by_session: HashMap<String, Vec<TimelineItem>> =
                    HashMap::new();
                for (id, raw) in rows.items {
                    // An old closed session may be outside the session budget.
                    if let Some(record) = rows.sessions.get(&id) {
                        let item: TimelineItem = serde_json::from_str(&raw)?;
                        if item.item_type == axon_proto::v1::TimelineItemType::User
                            && !item.origin.is_empty()
                            && item.origin != "terminal"
                        {
                            phone_prompts_by_session
                                .entry(id.clone())
                                .or_default()
                                .push(item.clone());
                        }
                        visit(record, Some(&item));
                    }
                }
                for (id, items) in jsonl_by_session {
                    let Some(record) = rows.sessions.get(&id) else {
                        continue;
                    };
                    let deduped = match phone_prompts_by_session.get(&id) {
                        Some(prompts) => {
                            crate::runtime::transcript::dedup_jsonl_against_phone_prompts(
                                items, prompts,
                            )
                        }
                        None => items,
                    };
                    for item in deduped.into_iter().rev() {
                        visit(record, Some(&item));
                    }
                }
                for record in rows.sessions.values() {
                    visit(record, None);
                }
                Ok(result)
            })
            .await??;
            hits.extend(timeline.hits);
            truncated |= timeline.truncated;
        }
        truncated |= rank(&mut hits, p.limit);
        Ok(SearchResponse {
            query: p.q.clone(),
            hits,
            truncated,
            hosts: vec![SearchHostStatus {
                host_id: self.store.owner().into(),
                online: true,
                truncated,
                error: String::new(),
            }],
        })
    }

    async fn peer_search(&self, p: &Params, node: &str) -> SearchResponse {
        let response = self
            .get_with_timeout::<SearchResponse>(node, &p.peer_path(node), Duration::from_secs(5))
            .await;
        p.peer_result(node, response)
    }

    async fn aggregate_search(&self, p: &Params, matcher: Matcher) -> Result<SearchResponse> {
        if let Some(node) = &p.host {
            return Ok(self.peer_search(p, node).await);
        }
        let mut peers: Vec<_> = self.peers.keys().collect();
        peers.sort();
        let (local, remote) = tokio::join!(
            self.local_search(p, matcher),
            join_all(peers.into_iter().map(|node| self.peer_search(p, node)))
        );
        let mut response = local?;
        for part in remote {
            response.hits.extend(part.hits);
            response.hosts.extend(part.hosts);
            response.truncated |= part.truncated;
        }
        response.truncated |= rank(&mut response.hits, p.limit);
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::search_fixture as fixture;
    use axon_dispatch::{TimelineService, tree::PaneInstance};
    use axon_proto::{
        v1::{PendingApproval, ProviderId, StepItem},
        v2::PaneLifecycleState,
    };
    use axum::response::IntoResponse;
    use http::StatusCode;

    fn params(qs: &str) -> Params {
        Query::try_from_uri(&format!("/search?{qs}").parse().unwrap())
            .unwrap()
            .0
    }

    #[test]
    fn peer_result_rejects_any_hit_outside_request_bounds() {
        let mut p = params("q=x&scope=screen&context=1");
        let hit = SearchHit {
            kind: SearchHitKind::Screen,
            host_id: "b".into(),
            session_id: "b:id".into(),
            pane_key: Some("b:p".parse().unwrap()),
            active: true,
            line_number: 1,
            snippet: "x".into(),
            match_end: 1,
            before: vec!["前".into()],
            after: vec!["🦀".repeat(SNIPPET)],
            ..Default::default()
        };
        let response = |h| {
            Ok(SearchResponse {
                query: "x".into(),
                hits: vec![h],
                truncated: false,
                hosts: vec![SearchHostStatus {
                    host_id: "b".into(),
                    online: true,
                    ..Default::default()
                }],
            })
        };
        let rejected = |p: &Params, h: SearchHit| {
            let result = p.peer_result("b", response(h));
            assert!(result.hits.is_empty() && !result.truncated);
            assert_eq!(
                result.hosts,
                [SearchHostStatus {
                    host_id: "b".into(),
                    error: "peer unavailable".into(),
                    ..Default::default()
                }]
            );
        };
        assert_eq!(
            p.peer_result("b", response(hit.clone())).hits,
            std::slice::from_ref(&hit)
        );
        for mutate in [
            (|h: &mut SearchHit| h.before.push("extra".into())) as fn(&mut SearchHit),
            |h| h.after.push("extra".into()),
            |h| h.before[0] = "a".repeat(SNIPPET + 1),
            |h| h.after[0].push('x'),
            |h| h.snippet = "x".repeat(SNIPPET + 1),
            |h| h.snippet = "x\n".into(),
            |h| h.snippet = "字".into(),
            |h| h.active = false,
            |h| h.session_id = "b:".into(),
            |h| h.session_id = "a:id".into(),
            |h| h.pane_key = Some("a:p".parse().unwrap()),
        ] {
            let mut invalid = hit.clone();
            mutate(&mut invalid);
            rejected(&p, invalid);
        }
        p.context = 0;
        rejected(&p, hit.clone());
        p.context = 1;
        for (scope, kind) in [
            (SearchScope::Meta, SearchHitKind::Meta),
            (SearchScope::Timeline, SearchHitKind::Timeline),
        ] {
            let mut other = SearchHit {
                kind,
                line_number: 0,
                ..hit.clone()
            };
            p.scope = scope;
            rejected(&p, other.clone()); // context on a non-screen hit
            rejected(&p, hit.clone()); // wrong scope
            other.before.clear();
            other.after.clear();
            p.scope = SearchScope::Screen;
            rejected(&p, other);
        }
        p.scope = SearchScope::All;
        p.include_closed = true;
        let closed = SearchHit {
            kind: SearchHitKind::Timeline,
            active: false,
            line_number: 0,
            before: vec![],
            after: vec![],
            ..hit
        };
        assert_eq!(p.peer_result("b", response(closed.clone())).hits, [closed]);
    }

    #[test]
    fn rank_breaks_timestamp_and_backend_ties_before_truncating() {
        let timeline = |id: &str| SearchHit {
            kind: SearchHitKind::Timeline,
            timestamp: Some("2026-01-01T00:00:00Z".parse().unwrap()),
            item_id: id.into(),
            session_id: "a:s".into(),
            active: true,
            ..Default::default()
        };
        let meta = |key: &str| SearchHit {
            active: true,
            pane_key: Some(key.parse().unwrap()),
            ..Default::default()
        };
        let expected = vec![
            meta("a:p"),
            meta("a:local:p"),
            timeline("z"),
            timeline("a"),
            timeline(""),
        ];
        for mut hits in [expected.clone(), expected.iter().rev().cloned().collect()] {
            assert!(!rank(&mut hits, 5));
            assert_eq!(hits, expected);
            hits.reverse();
            assert!(rank(&mut hits, 3));
            assert_eq!(hits, expected[..3]);
        }
    }

    #[test]
    fn normalized_markdown_and_context_keep_utf8_ranges() -> Result<()> {
        let m = params("q=%E4%B8%AD.%E6%96%87&regex=1").matcher()?;
        let item = TimelineItem {
            markdown: "首\r\n行\u{85}\x1b中\u{9b}文\n尾".into(),
            ..Default::default()
        };
        let hit = m.item(&item).unwrap();
        assert_eq!(hit.snippet, "首  行  中 文 尾");
        assert_eq!(
            hit.snippet.get(hit.match_start..hit.match_end),
            Some("中 文")
        );
        let (hits, _) = m.screen("前\u{9b}\r\n\u{85}中\x1b文\r\n后\r\x1b", 1);
        assert_eq!(hits[0].before, ["前 "]);
        assert_eq!(hits[0].after, ["后  "]);
        let line = &hits[0];
        assert_eq!(
            line.snippet.get(line.match_start..line.match_end),
            Some("中 文")
        );
        for pattern in ["^", "a*", "$"] {
            let mut p = params("q=x&regex=1");
            p.q = pattern.into();
            let hit = p.matcher()?.find("title: ", "\u{85}甲\r\n").unwrap();
            assert!(!hit.snippet.chars().any(char::is_control));
            assert_eq!(hit.snippet.get(hit.match_start..hit.match_end), Some(""));
            assert_eq!(
                hit.match_start,
                if pattern == "$" {
                    hit.snippet.len()
                } else {
                    "title: ".len()
                }
            );
        }
        Ok(())
    }

    #[test]
    fn literal_regex_case_and_byte_offsets() -> Result<()> {
        let mut p = params("q=%C3%A9.%2B&scope=ScReEn&case_sensitive=0&include_closed=1");
        assert_eq!(p.scope, SearchScope::Screen);
        assert!(p.include_closed);
        let matcher = p.matcher()?;
        assert!(matcher.find("", "Éabc").is_none());
        let text = format!("{}É.+{}", "前".repeat(500), "后".repeat(500));
        let hit = matcher.find("displayName: ", &text).unwrap();
        assert!(hit.snippet.starts_with("displayName: 前"));
        assert_eq!(hit.snippet.chars().count(), SNIPPET);
        assert_eq!(&hit.snippet[hit.match_start..hit.match_end], "É.+");
        p.case_sensitive = true;
        assert!(p.matcher()?.find("", &text).is_none());
        p.regex = true;
        p.q = "中.+".into();
        let hit = p.matcher()?.find("", &"中文".repeat(500)).unwrap();
        assert_eq!(hit.snippet.chars().count(), SNIPPET);
        assert_eq!(
            &hit.snippet[hit.match_start..hit.match_end],
            "中文".repeat(120)
        );
        let short = format!("{}中末", "字".repeat(200));
        assert_eq!(p.matcher()?.find("", &short).unwrap().snippet, short);
        p.q = "$".into();
        let hit = p.matcher()?.find("", "中文").unwrap();
        assert_eq!((hit.match_start, hit.match_end), (6, 6));
        Ok(())
    }

    #[test]
    fn screen_limits_only_on_sixth_match_and_preserves_context() -> Result<()> {
        let m = params("q=hit").matcher()?;
        let (hits, more) = m.screen(&"hit\n".repeat(5), 0);
        assert_eq!(hits.len(), 5);
        assert!(
            !more
                && hits
                    .iter()
                    .all(|h| h.before.is_empty() && h.after.is_empty())
        );
        let (hits, more) = m.screen(&format!("{}before\nHIT\nafter", "hit\n".repeat(5)), 1);
        assert!(more);
        assert_eq!(
            hits.iter().map(|h| h.line_number).collect::<Vec<_>>(),
            [7, 5, 4, 3, 2]
        );
        assert_eq!(hits[0].before, ["before"]);
        assert_eq!(hits[0].after, ["after"]);
        Ok(())
    }

    #[test]
    fn nested_readable_fields_are_searched_individually() -> Result<()> {
        let m = params("q=target").matcher()?;
        for item in [
            TimelineItem {
                items: vec![StepItem {
                    detail: "target".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            TimelineItem {
                approval: Some(PendingApproval {
                    command: "target".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            TimelineItem {
                markdown: "target".into(),
                ..Default::default()
            },
        ] {
            assert_eq!(m.item(&item).unwrap().snippet, "target");
        }
        Ok(())
    }

    #[tokio::test]
    async fn validation_and_single_hop() -> Result<()> {
        let (_tmp, mesh) = fixture()?;
        let request = async |qs: &str, from_peer: bool| {
            let uri = format!("/search?{qs}").parse().unwrap();
            let peer = from_peer.then(|| Extension(Sender("b".into())));
            match Query::try_from_uri(&uri) {
                Ok(q) => handle(State(mesh.clone()), peer, q).await.into_response(),
                Err(e) => e.into_response(),
            }
        };
        for qs in [
            "",
            "q=+",
            "q=a%0A",
            "q=%00x",
            "q=x&scope=bad",
            "q=x&host=BAD",
            "q=x&regex=2",
            "q=x&context=6",
            "q=x&limit=0",
            "q=x&limit=201",
            "q=%5B&regex=true",
            "q=x%7B1000000%7D&regex=1",
            &format!("q={}", "a".repeat(257)),
        ] {
            assert_eq!(
                request(qs, false).await.status(),
                StatusCode::BAD_REQUEST,
                "{qs}"
            );
        }
        assert_eq!(
            request("q=x&host=c", false).await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            request("q=x&host=b", true).await.status(),
            StatusCode::FORBIDDEN
        );
        let resp = request("q=x", true).await;
        let result: SearchResponse =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 4096).await?)?;
        assert_eq!(result.hosts.len(), 1);
        assert_eq!(result.hosts[0].host_id, "a");
        Ok(())
    }

    #[tokio::test]
    async fn timeline_per_session_cap_and_scan_boundary() -> Result<()> {
        let (_tmp, mesh) = fixture()?;
        let record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p".parse()?,
                instance_id: "launch".parse()?,
                window_id: "w".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "spawn".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        let sessions = SessionService::new(mesh.store.clone());
        sessions.upsert(&record)?;
        let service = TimelineService::new(mesh.store.clone());
        let items: Vec<_> = (0..5000)
            .map(|i| TimelineItem {
                id: i.to_string(),
                text: if i == 0 {
                    "oldest"
                } else if i >= 4995 {
                    "needle"
                } else {
                    ""
                }
                .into(),
                ..Default::default()
            })
            .collect();
        for item in &items {
            service.append(&record.session.id, item)?;
        }
        let p = params("q=needle&scope=timeline");
        let result = mesh.local_search(&p, p.matcher()?).await?;
        assert_eq!(result.hits.len(), 5);
        assert!(!result.truncated);
        assert_eq!(result.hits[0].item_id, "4999");
        let mut matches = TimelineMatches::default();
        let matcher = p.matcher()?;
        for _ in 0..6 {
            matches.visit(&matcher, &HashMap::new(), &record, items.last());
        }
        assert!(matches.truncated);
        assert_eq!(matches.hits.len(), 5);
        service.append(
            &record.session.id,
            &TimelineItem {
                id: "5000".into(),
                ..Default::default()
            },
        )?;
        let oldest = params("q=oldest&scope=timeline");
        let result = mesh.local_search(&oldest, oldest.matcher()?).await?;
        assert!(result.hits.is_empty());
        assert!(result.truncated && result.hosts[0].truncated);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_session_does_not_cost_the_results_of_the_others() {
        let after = |ms| async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            ms
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let fetches = stream::iter([after(10), after(60_000), after(20)]).buffer_unordered(4);
        assert_eq!(collect_until(fetches, deadline).await, (vec![10, 20], true));

        let deadline = Instant::now() + Duration::from_secs(2);
        let fetches = stream::iter([after(20), after(10)]).buffer_unordered(4);
        assert_eq!(
            collect_until(fetches, deadline).await,
            (vec![10, 20], false)
        );
    }

    #[tokio::test]
    async fn every_active_session_is_searched_however_many_there_are() -> Result<()> {
        let (tmp, mesh) = fixture()?;
        let service = SessionService::new(mesh.store.clone());
        for n in 0..14 {
            let transcript = tmp.path().join(format!("{n}.jsonl"));
            let lines: String = (0..JSONL_SEARCH_PER_SESSION)
                .map(|i| {
                    let text = if i == 0 { "the-needle" } else { "hay" };
                    format!(
                        r#"{{"type":"assistant","timestamp":"2026-01-01T00:00:00Z","message":{{"role":"assistant","content":[{{"type":"text","text":"{text} {i}"}}],"stop_reason":"end_turn"}}}}"#
                    ) + "\n"
                })
                .collect();
            std::fs::write(&transcript, lines)?;
            let mut record = mesh.providers.new_session(
                &PaneInstance {
                    pane_key: format!("a:p{n}").parse()?,
                    instance_id: format!("launch{n}").parse()?,
                    window_id: "w".into(),
                    pane_index: 1,
                    lifecycle_state: PaneLifecycleState::Live,
                    operation_id: format!("spawn{n}"),
                    boot_id: None,
                    child_pid: None,
                    child_start_time: None,
                    control_gen: None,
                    exit_code: None,
                    exit_reason: None,
                    final_offset: None,
                    exited_at: None,
                },
                ProviderId::Claude,
            )?;
            record.transcript_path = transcript.display().to_string();
            service.upsert(&record)?;
        }
        let p = params("q=the-needle&scope=timeline&limit=200");
        let result = mesh.local_search(&p, p.matcher()?).await?;
        assert_eq!(result.hits.len(), 14);
        assert!(!result.truncated);
        Ok(())
    }

    #[tokio::test]
    async fn active_session_search_reads_jsonl_without_db_rows_and_respects_caps() -> Result<()> {
        let (tmp, mesh) = fixture()?;
        let transcript = tmp.path().join("active-claude.jsonl");
        let mut lines = String::new();
        for i in 0..8 {
            lines.push_str(&format!(
                r#"{{"type":"assistant","timestamp":"2026-01-01T00:00:{:02}Z","message":{{"role":"assistant","content":[{{"type":"text","text":"jsonl-needle-{i}"}}],"stop_reason":"end_turn"}}}}"#,
                i + 1
            ));
            lines.push('\n');
        }
        std::fs::write(&transcript, lines)?;

        let mut record = mesh.providers.new_session(
            &PaneInstance {
                pane_key: "a:p".parse()?,
                instance_id: "launch".parse()?,
                window_id: "w".into(),
                pane_index: 1,
                lifecycle_state: PaneLifecycleState::Live,
                operation_id: "spawn".into(),
                boot_id: None,
                child_pid: None,
                child_start_time: None,
                control_gen: None,
                exit_code: None,
                exit_reason: None,
                final_offset: None,
                exited_at: None,
            },
            ProviderId::Claude,
        )?;
        record.transcript_path = transcript.display().to_string();
        SessionService::new(mesh.store.clone()).upsert(&record)?;

        // Confirm zero rows in timeline_items, yet active session search finds JSONL hits
        // newest-first up to PER_SOURCE (5).
        let tl = TimelineService::new(mesh.store.clone());
        assert!(tl.list(&record.session.id, None, 10)?.is_empty());
        let p = params("q=jsonl-needle&scope=timeline");
        let result = mesh.local_search(&p, p.matcher()?).await?;
        assert_eq!(result.hits.len(), PER_SOURCE);
        assert!(result.truncated);
        assert!(result.hits[0].snippet.contains("jsonl-needle-7"));
        assert!(result.hits[0].item_id.starts_with("jsonl:"));

        // Closed session JSONL is not searched even with includeClosed=true.
        record.active = false;
        SessionService::new(mesh.store.clone()).upsert(&record)?;
        let closed_p = params("q=jsonl-needle&scope=timeline&includeClosed=true");
        let closed_res = mesh.local_search(&closed_p, closed_p.matcher()?).await?;
        assert!(closed_res.hits.is_empty());
        Ok(())
    }
}
