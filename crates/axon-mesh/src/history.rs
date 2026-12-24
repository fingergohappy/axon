//! One-hop transcript discovery. Only the owner reads paths or resolves live panes.
use crate::{Api, Mesh, auth::Sender, runtime};
use anyhow::{Result, ensure};
use axon_dispatch::{Error, SessionService};
use axon_proto::{
    topology::{HistorySession, HistorySessionsResponse, SearchHostStatus},
    v1::ProviderId,
};
use axon_providers::history::{scan, valid_resume_command};
use axum::{
    Extension, Json,
    extract::{Query, State},
};
use futures_util::future::join_all;
use serde::{Deserialize, Deserializer, de::IntoDeserializer};
use std::{cmp::Reverse, collections::HashMap, path::Path, time::Duration};

#[derive(Clone, Deserialize)]
pub(super) struct Params {
    #[serde(default)]
    q: String,
    #[serde(default, deserialize_with = "provider")]
    provider: Option<ProviderId>,
    host: Option<String>,
    #[serde(default = "default_limit")]
    limit: usize,
    #[serde(default = "default_tail")]
    tail: usize,
}

fn default_limit() -> usize {
    20
}
fn default_tail() -> usize {
    4
}

fn provider<'de, D: Deserializer<'de>>(de: D) -> Result<Option<ProviderId>, D::Error> {
    let name = String::deserialize(de)?.to_ascii_lowercase();
    ProviderId::deserialize(name.into_deserializer()).map(Some)
}

fn valid_line(text: &str, max: usize) -> bool {
    text.len() <= 4 * max && text.chars().count() <= max && !text.chars().any(char::is_control)
}

impl Params {
    fn peer_path(&self, node: &str) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query
            .append_pair("q", &self.q)
            .append_pair("host", node)
            .append_pair("limit", &self.limit.to_string())
            .append_pair("tail", &self.tail.to_string());
        if let Some(id) = self.provider {
            query.append_pair("provider", runtime::provider(id).as_str());
        }
        format!("/peer/v1/history/sessions?{}", query.finish())
    }

    fn valid_session(&self, node: &str, s: &HistorySession) -> bool {
        s.host_id == node
            && self.provider.is_none_or(|id| id == s.provider)
            && valid_resume_command(s)
            && s.active_pane_key
                .as_ref()
                .is_none_or(|key| key.node_id() == node)
            && valid_line(&s.title, 120)
            && valid_line(&s.cwd, 4096)
            && valid_line(&s.match_snippet, 240)
            && s.match_snippet.get(s.match_start..s.match_end).is_some()
            && if self.q.is_empty() {
                s.match_snippet.is_empty()
            } else {
                s.match_start < s.match_end
            }
            && s.last_messages.len() <= self.tail
            && s.last_messages.iter().all(|m| {
                matches!(m.role.as_str(), "user" | "assistant")
                    && !m.text.trim().is_empty()
                    && valid_line(&m.text, 240)
            })
    }

    fn peer_result(
        &self,
        node: &str,
        result: Result<HistorySessionsResponse>,
    ) -> HistorySessionsResponse {
        if let Ok(part) = result
            && part.query == self.q
            && part.sessions.len() <= self.limit
            && matches!(&part.hosts[..], [h] if h.host_id == node && h.online && h.error.is_empty() && h.truncated == part.truncated)
            && part.sessions.iter().all(|s| self.valid_session(node, s))
        {
            return part;
        }
        HistorySessionsResponse {
            query: self.q.clone(),
            hosts: vec![SearchHostStatus {
                host_id: node.into(),
                error: "peer unavailable".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }
}

pub(super) async fn handle(
    State(m): State<Mesh>,
    peer: Option<Extension<Sender>>,
    Query(mut p): Query<Params>,
) -> Api<HistorySessionsResponse> {
    ensure_params(&mut p)?;
    let single_hop = peer.is_some();
    if let Some(host) = &p.host
        && m.remote_host(peer, host)?
        && !m.peers.contains_key(host)
    {
        return Err(Error::NotFound.into());
    }
    let mut result = if single_hop || p.host.as_deref() == Some(m.store.owner()) {
        m.local_history(&p).await?
    } else if let Some(node) = &p.host {
        m.peer_history(&p, node).await
    } else {
        m.aggregate_history(&p).await?
    };
    rank(&mut result, p.limit);
    Ok(Json(result))
}

fn ensure_params(p: &mut Params) -> Result<()> {
    ensure!(valid_line(&p.q, 256), "invalid history query");
    ensure!((1..=100).contains(&p.limit), "limit must be 1..=100");
    ensure!(p.tail <= 10, "tail must be 0..=10");
    if p.q.trim().is_empty() {
        p.q.clear();
    }
    Ok(())
}

fn rank(response: &mut HistorySessionsResponse, limit: usize) {
    // Peer timestamps have second precision on the wire.
    fn order(s: &HistorySession) -> (Reverse<i64>, &str, &'static str, &str) {
        (
            Reverse(s.updated_at.timestamp()),
            &s.host_id,
            runtime::provider(s.provider).as_str(),
            &s.native_session_id,
        )
    }
    response.sessions.sort_by(|a, b| order(a).cmp(&order(b)));
    response.truncated |= response.sessions.len() > limit;
    response.sessions.truncate(limit);
}

impl Mesh {
    async fn local_history(&self, p: &Params) -> Result<HistorySessionsResponse> {
        let m = self.clone();
        let params = p.clone();
        let (mut files, truncated) = tokio::task::spawn_blocking(move || {
            scan(
                &m.providers.env,
                m.store.owner(),
                params.provider,
                &params.q,
                params.limit,
                params.tail,
            )
        })
        .await?;
        if !files.is_empty() {
            let records = self
                .db(|m| Ok(SessionService::new(m.store.clone()).list()?))
                .await?;
            if !records.is_empty() {
                let panes: HashMap<_, _> = self
                    .local_topology()
                    .await?
                    .panes
                    .into_iter()
                    .map(|pane| (pane.key.to_string(), pane))
                    .collect();
                // A pane key can be reused by a different launch between snapshots.
                for record in records {
                    let Some(pane) = panes.get(&record.pane_key) else {
                        continue;
                    };
                    if pane
                        .instance_id
                        .as_ref()
                        .is_none_or(|id| id.as_str() != record.instance_id)
                    {
                        continue;
                    }
                    for (session, path) in &mut files {
                        if session.provider == record.session.provider
                            && (session.native_session_id == record.native_session_id
                                || path.as_path() == Path::new(&record.transcript_path))
                        {
                            session
                                .active_pane_key
                                .get_or_insert_with(|| pane.key.clone());
                        }
                    }
                }
            }
        }
        Ok(HistorySessionsResponse {
            query: p.q.clone(),
            sessions: files.into_iter().map(|(session, _)| session).collect(),
            truncated,
            hosts: vec![SearchHostStatus {
                host_id: self.store.owner().into(),
                online: true,
                truncated,
                error: String::new(),
            }],
        })
    }

    async fn peer_history(&self, p: &Params, node: &str) -> HistorySessionsResponse {
        let result = self
            .get_with_timeout(node, &p.peer_path(node), Duration::from_millis(2500))
            .await;
        p.peer_result(node, result)
    }

    async fn aggregate_history(&self, p: &Params) -> Result<HistorySessionsResponse> {
        let mut peers: Vec<_> = self.peers.keys().collect();
        peers.sort();
        let (local, remote) = tokio::join!(
            self.local_history(p),
            join_all(peers.into_iter().map(|node| self.peer_history(p, node)))
        );
        let mut result = local?;
        for part in remote {
            result.sessions.extend(part.sessions);
            result.hosts.extend(part.hosts);
            result.truncated |= part.truncated;
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{WorkspaceTreeService, tests::search_fixture};
    use axon_proto::v2::{SHIM_PROTOCOL_VERSION, ShimHandshake};
    use axum::response::IntoResponse;
    use http::StatusCode;
    use serde_json::json;
    use std::{fs, sync::Arc};

    #[tokio::test]
    async fn validation_and_peer_isolation() -> Result<()> {
        let (_dir, mut mesh) = search_fixture()?;
        Arc::get_mut(&mut mesh.0).unwrap().providers.env.clear();
        let request = async |qs: &str, from_peer: bool| {
            let uri = format!("/history/sessions?{qs}").parse().unwrap();
            let peer = from_peer.then(|| Extension(Sender("b".into())));
            match Query::try_from_uri(&uri) {
                Ok(q) => handle(State(mesh.clone()), peer, q).await.into_response(),
                Err(e) => e.into_response(),
            }
        };
        for qs in [
            "q=%00",
            "q=%0Afoo",
            &format!("q={}", "a".repeat(257)),
            "provider=unknown",
            "provider=",
            "host=BAD",
            "limit=0",
            "limit=101",
            "tail=11",
            "tail=-1",
            "tail=x",
            "limit=2&limit=3",
        ] {
            assert_eq!(
                request(qs, false).await.status(),
                StatusCode::BAD_REQUEST,
                "{qs}"
            );
        }
        assert_eq!(
            request("host=c", false).await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            request("host=b", true).await.status(),
            StatusCode::FORBIDDEN
        );
        let resp = request("q=++&provider=OpenCode&limit=100&tail=0", true).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let result: HistorySessionsResponse =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 4096).await?)?;
        assert_eq!(result.query, "");
        assert_eq!(result.hosts.len(), 1);
        assert_eq!(result.hosts[0].host_id, "a");
        Ok(())
    }

    #[tokio::test]
    async fn active_pane_needs_live_instance_and_native_id_or_path() -> Result<()> {
        let (dir, mut mesh) = search_fixture()?;
        let env = &mut Arc::get_mut(&mut mesh.0).unwrap().providers.env;
        env.clear();
        env.insert("HOME".into(), dir.path().display().to_string());
        let project = dir.path().join(".claude/projects/work");
        fs::create_dir_all(&project)?;
        let path = project.join("native-id.jsonl");
        fs::write(
            &path,
            r#"{"type":"user","message":{"role":"user","content":"hello"}}"#,
        )?;
        let tree = WorkspaceTreeService::new(mesh.store.clone());
        let pane = tree.create_initial_window("s", Some("work"), "w", "win", "p", (80, 24))?;
        let service = SessionService::new(mesh.store.clone());
        let mut record = mesh.providers.new_session(&pane, ProviderId::Claude)?;
        record.native_session_id = "native-id".into();
        service.upsert(&record)?;
        let Query(p) = Query::<Params>::try_from_uri(&"/history/sessions".parse()?)?;
        assert_eq!((p.limit, p.tail), (20, 4));
        let active = async || {
            let result = mesh.local_history(&p).await.unwrap();
            assert_eq!(result.sessions.len(), 1);
            result.sessions[0].active_pane_key.clone()
        };
        assert_eq!(active().await, None);
        tree.mark_live(&ShimHandshake {
            min_protocol_version: SHIM_PROTOCOL_VERSION,
            max_protocol_version: SHIM_PROTOCOL_VERSION,
            boot_id: "boot".into(),
            pane_id: "p".into(),
            instance_id: pane.instance_id.clone(),
            child_pid: 123,
            child_start_time: 999,
            control_gen: 1,
            output_offset: 0,
        })?;
        assert_eq!(active().await.as_ref(), Some(&pane.pane_key));
        record.native_session_id.clear();
        service.upsert(&record)?;
        assert_eq!(active().await, None);
        record.transcript_path = path.display().to_string();
        service.upsert(&record)?;
        assert_eq!(active().await.as_ref(), Some(&pane.pane_key));
        record.session.provider = ProviderId::Pi;
        service.upsert(&record)?;
        assert_eq!(active().await, None);
        Ok(())
    }

    fn response() -> HistorySessionsResponse {
        serde_json::from_value(json!({
            "query":"字","truncated":false,
            "hosts":[{"hostId":"b","online":true,"truncated":false,"error":""}],
            "sessions":[{
                "hostId":"b","provider":"pi","nativeSessionId":"s1",
                "resumeCommand":"pi --session s1","activePaneKey":"b:p",
                "cwd":"/work","title":"汉字","updatedAt":"2026-01-01T00:00:00Z",
                "lastMessages":[{"role":"user","text":"汉字"}],
                "matchSnippet":"汉字","matchStart":3,"matchEnd":6
            }]
        }))
        .unwrap()
    }

    #[test]
    fn one_invalid_session_rejects_entire_peer() -> Result<()> {
        let Query(p) =
            Query::<Params>::try_from_uri(&"/?q=%E5%AD%97&provider=Pi&tail=1&limit=2".parse()?)?;
        let mut valid = response();
        valid.sessions.push(valid.sessions[0].clone());
        assert_eq!(p.peer_result("b", Ok(valid.clone())), valid);
        let rejected = |bad| {
            let result = p.peer_result("b", Ok(bad));
            assert!(result.sessions.is_empty());
            assert_eq!(result.hosts[0].error, "peer unavailable");
            assert!(!result.hosts[0].online);
        };
        for mutate in [
            (|s: &mut HistorySession| s.resume_command.push_str(" ; echo oops"))
                as fn(&mut HistorySession),
            |s| s.resume_command = "pi --session other".into(),
            |s| {
                s.native_session_id = "a$b".into();
                s.resume_command = "pi --session a$b".into();
            },
            |s| {
                s.provider = ProviderId::Agy;
                s.resume_command = "agy --resume s1".into();
            },
            |s| s.last_messages.push(s.last_messages[0].clone()),
            |s| s.last_messages[0].text.push('\u{85}'),
            |s| s.last_messages[0].text = "字".repeat(241),
            |s| s.last_messages[0].role = "system".into(),
            |s| s.host_id = "a".into(),
            |s| s.active_pane_key = Some("a:p".parse().unwrap()),
            |s| s.cwd.push('\n'),
            |s| s.title = "字".repeat(121),
            |s| s.match_snippet.push('\x1b'),
            |s| s.match_start = 1,
            |s| s.match_end = 7,
        ] {
            let mut bad = valid.clone();
            mutate(&mut bad.sessions[1]);
            rejected(bad);
        }
        // Matching the command string alone cannot rule out option or path injection.
        for id in [
            "--dangerously-skip-permissions",
            "-p",
            ".",
            "..",
            "a..b",
            "evil.jsonl",
            "_hidden",
        ] {
            let mut bad = valid.clone();
            bad.sessions[1].native_session_id = id.into();
            bad.sessions[1].resume_command = format!("pi --session {id}");
            rejected(bad);
        }
        let mut extra = valid.clone();
        extra.sessions.push(extra.sessions[0].clone());
        rejected(extra);
        valid.hosts[0].error = "spoofed".into();
        rejected(valid);
        Ok(())
    }

    #[test]
    fn deterministic_merge_before_truncation() {
        let mut result = response();
        let base = result.sessions[0].clone();
        for (host, provider, id) in [
            ("b", ProviderId::Pi, "s0"),
            ("b", ProviderId::Codex, "s2"),
            ("a", ProviderId::Pi, "s3"),
        ] {
            result.sessions.push(HistorySession {
                host_id: host.into(),
                provider,
                native_session_id: id.into(),
                ..base.clone()
            });
        }
        result.sessions.push(HistorySession {
            updated_at: "2026-02-01T00:00:00Z".parse().unwrap(),
            native_session_id: "new".into(),
            ..base
        });
        rank(&mut result, 4);
        assert!(result.truncated);
        assert_eq!(
            result
                .sessions
                .iter()
                .map(|s| s.native_session_id.as_str())
                .collect::<Vec<_>>(),
            ["new", "s3", "s2", "s0"]
        );
    }
}
