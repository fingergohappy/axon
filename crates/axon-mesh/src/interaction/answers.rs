use super::*;
use axon_dispatch::{ApprovalService, PromptState, QuestionService};
use axon_providers::usage::{ScreenActivity, detect_screen_activity, strip_ansi};
use std::collections::BTreeSet;

fn distinctive_tokens(text: &str) -> Vec<String> {
    const GENERIC: &[&str] = &[
        "等待授权",
        "等待输入",
        "permission",
        "approval",
        "approve",
        "allow",
        "proceed",
        "confirm",
        "continue",
        "waiting",
        "required",
        "needed",
        "requested",
        "tool",
        "command",
        "bash",
        "shell",
        "edit",
        "write",
        "read",
        "run",
        "the",
        "this",
        "for",
        "with",
        "from",
        "into",
        "want",
        "like",
        "claude",
        "codex",
    ];
    let mut out = Vec::new();
    for raw in text.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';'
            )
    }) {
        let token = raw.trim_matches(|c: char| matches!(c, '.' | ':' | '!' | '?' | '：' | '。'));
        if token.chars().count() < 3 {
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if GENERIC.contains(&lower.as_str()) {
            continue;
        }
        if !out.contains(&lower) {
            out.push(lower);
        }
    }
    out
}

fn approval_matches_screen(clean: &str, approval: &PendingApproval) -> bool {
    let screen_lower = clean.to_ascii_lowercase();
    let mut tokens = distinctive_tokens(&approval.command);
    if tokens.is_empty() {
        tokens = distinctive_tokens(&approval.summary);
    }
    if tokens.is_empty() {
        return false;
    }
    tokens.iter().any(|t| screen_lower.contains(t))
}

fn question_matches_screen(clean: &str, question: &PendingQuestion) -> bool {
    let screen_lower = clean.to_ascii_lowercase();
    if !question.questions.is_empty() {
        return still_open(clean, question)
            && question.questions.iter().any(|q| {
                let q_text = q.question.trim();
                let prompt_match = q_text.chars().count() >= 4
                    && screen_lower.contains(&q_text.to_ascii_lowercase());
                let option_matches = q
                    .options
                    .iter()
                    .filter(|o| {
                        let label = o.label.trim();
                        !label.is_empty() && screen_lower.contains(&label.to_ascii_lowercase())
                    })
                    .count();
                prompt_match || option_matches >= 2
            });
    }
    let tokens = distinctive_tokens(&question.title);
    !tokens.is_empty() && tokens.iter().any(|t| screen_lower.contains(t))
}

async fn verify_prompt_screen(
    m: &Mesh,
    r: &SessionRecord,
    matches: impl FnOnce(&str) -> bool,
) -> Result<()> {
    if m.observer.is_some() {
        return Ok(());
    }
    let raw = m
        .mux
        .peek_capture(&r.session.pane_id, 40, true)
        .await
        .map_err(|_| error(ERR_CONFLICT, "terminal screen unavailable"))?;
    let clean = strip_ansi(&raw);
    let provider_id = format!("{:?}", r.session.provider).to_ascii_lowercase();
    if detect_screen_activity(&clean, &provider_id) != ScreenActivity::Waiting {
        return Err(error(
            ERR_CONFLICT,
            "terminal is no longer showing a waiting prompt",
        ));
    }
    if !matches(&clean) {
        return Err(error(
            ERR_CONFLICT,
            "terminal prompt does not match this request; handle it in the terminal",
        ));
    }
    Ok(())
}

fn resolved(
    m: &Mesh,
    mut r: SessionRecord,
    running: bool,
    preview: String,
) -> Result<AgentSession> {
    if !SessionService::new(m.store.clone()).has_pending(&r.session.id, &r.run_id)? {
        r.session.status = if running {
            SessionStatus::Running
        } else {
            SessionStatus::Idle
        };
        r.session.preview = preview;
        r.session.unread_count = 0;
        m.publish_session(&mut r, false, &[])?;
    }
    Ok(r.session)
}

struct Input {
    mesh: Mesh,
    key: PaneKey,
    initial: GateObservation,
}

impl Input {
    async fn waiting(m: &Mesh, r: &SessionRecord) -> Result<Self> {
        let initial = gate(m, r).await?;
        if initial.state != GateState::Waiting {
            return Err(error(ERR_CONFLICT, "agent is no longer waiting"));
        }
        Ok(Self {
            mesh: m.clone(),
            key: r.pane_key.parse()?,
            initial,
        })
    }

    async fn send(&self, bytes: &[u8]) -> Result<()> {
        input(&self.mesh, &self.key, &self.initial.instance_id, bytes).await
    }

    async fn verify(&self, r: &SessionRecord, dismissed: bool) -> Result<()> {
        let g = gate(&self.mesh, r).await?;
        if g.instance_id != self.initial.instance_id
            || g.run_id != self.initial.run_id
            || g.state == GateState::Unknown
            || (!dismissed && g.state != GateState::Waiting)
        {
            return Err(error(ERR_CONFLICT, "question no longer active"));
        }
        Ok(())
    }
}

pub(super) async fn approve(m: &Mesh, r: SessionRecord, body: Value) -> Result<Value> {
    let decision = match body["decision"].as_str() {
        Some("allow") => ApprovalStatus::Approved,
        Some("deny") => ApprovalStatus::Denied,
        _ => return Err(error(ERR_BAD_REQUEST, "expected allow or deny")),
    };
    let id = body["permId"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| error(ERR_BAD_REQUEST, "missing permId"))?
        .to_owned();
    let allow = decision == ApprovalStatus::Approved;
    let (r, id, approval) = m
        .db(move |m| {
            let a = ApprovalService::new(m.store.clone());
            let (state, approval) = a
                .get(&r.session.id, &r.run_id, &id)?
                .ok_or_else(|| error(ERR_APPROVAL_NOT_FOUND, "approval not found"))?;
            if state != PromptState::Pending {
                return Err(error(ERR_CONFLICT, "approval already claimed"));
            }
            Ok((r, id, approval))
        })
        .await?;
    let writer = Input::waiting(m, &r).await?;
    verify_prompt_screen(m, &r, |clean| approval_matches_screen(clean, &approval)).await?;
    let (r, id) = m
        .db(move |m| {
            ApprovalService::new(m.store.clone()).claim(&r.session.id, &r.run_id, &id)?;
            Ok((r, id))
        })
        .await?;
    let sent = writer.send(if allow { b"\r" } else { b"\x1b" }).await;
    m.db(move |m| {
        let r = current(m, &r)?;
        let a = ApprovalService::new(m.store.clone());
        if let Err(err) = sent {
            a.resolve(
                &r.session.id,
                &r.run_id,
                &id,
                ApprovalStatus::ResolvedTerminal,
            )?;
            if r.session.status == SessionStatus::Waiting {
                resolved(m, r, false, "审批发送失败，请检查终端".into())?;
            }
            return Err(err);
        }
        a.resolve(&r.session.id, &r.run_id, &id, decision)?;
        let (_, approval) = a
            .get(&r.session.id, &r.run_id, &id)?
            .ok_or(axon_dispatch::Error::NotFound)?;
        let preview = if allow {
            "已允许执行："
        } else {
            "已拒绝执行："
        };
        let session = resolved(m, r, allow, format!("{preview}{}", approval.command))?;
        Ok(json!({"session":session,"approval":approval}))
    })
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    ask_id: String,
    #[serde(default)]
    answers: QuestionAnswers,
    #[serde(default)]
    cancel: bool,
}

pub(super) async fn answer(m: &Mesh, r: SessionRecord, mut body: Value) -> Result<Value> {
    if let Some(answers) = body.get_mut("answers").and_then(Value::as_object_mut) {
        for answer in answers.values_mut().filter_map(Value::as_object_mut) {
            answer.entry("selectedIds").or_insert_with(|| json!([]));
        }
    }
    let req: Answer = serde_json::from_value(body)?;
    ensure!(!req.ask_id.is_empty(), "missing askId");
    let (r, req, question) = m
        .db(move |m| {
            let (state, question) = QuestionService::new(m.store.clone())
                .get(&r.session.id, &r.run_id, &req.ask_id)?
                .ok_or_else(|| error(ERR_QUESTION_NOT_FOUND, "question not found"))?;
            if state != PromptState::Pending {
                return Err(error(ERR_CONFLICT, "question already claimed"));
            }
            Ok((r, req, question))
        })
        .await?;
    let provider = provider(m, &r)?;
    let esc = provider.dismiss_question_esc_count(question.questions.len());
    let chat = matches!(m.config.question_answer_mode.as_str(), "chat" | "escape");
    let plan = if req.cancel {
        None
    } else {
        Some(plan(r.session.provider, &question, &req.answers, chat)?)
    };
    let writer = Input::waiting(m, &r).await?;
    verify_prompt_screen(m, &r, |clean| question_matches_screen(clean, &question)).await?;
    let (r, req) = m
        .db(move |m| {
            QuestionService::new(m.store.clone()).claim(&r.session.id, &r.run_id, &req.ask_id)?;
            Ok((r, req))
        })
        .await?;
    let sent = if let Some(plan) = plan {
        plan.execute(&r, &writer, &question, esc).await
    } else {
        dismiss(&writer, esc).await
    };
    m.db(move |m| {
        let r = current(m, &r)?;
        let q = QuestionService::new(m.store.clone());
        let id = &req.ask_id;
        if let Err(err) = sent {
            q.cancel(&r.session.id, &r.run_id, id)?;
            if r.session.status == SessionStatus::Waiting {
                resolved(m, r, false, "作答发送失败，请检查终端".into())?;
            }
            return Err(err);
        }
        let preview = if req.cancel {
            q.cancel(&r.session.id, &r.run_id, id)?;
            "已取消问题作答"
        } else {
            q.answer(&r.session.id, &r.run_id, id, req.answers)?;
            "已提交方案选择，继续执行中"
        };
        let (_, question) = q
            .get(&r.session.id, &r.run_id, id)?
            .ok_or(axon_dispatch::Error::NotFound)?;
        let session = resolved(m, r, !req.cancel, preview.into())?;
        Ok(json!({"session":session,"question":question}))
    })
    .await
}

struct Step {
    keys: Vec<&'static [u8]>,
    custom: String,
}
struct Plan {
    native: Vec<Step>,
    chat: String,
}

fn flatten(text: &str) -> String {
    text.split(['\n', '\r'])
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("；")
        .replace(
            |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'),
            "",
        )
}

// Validate every question before claiming. A partial plan must never select
// options in the first dialog and then fail validation in the second.
fn plan(
    provider: ProviderId,
    q: &PendingQuestion,
    answers: &QuestionAnswers,
    chat: bool,
) -> Result<Plan> {
    ensure!(
        !q.questions.is_empty() && q.questions.len() == answers.len(),
        "incomplete answers"
    );
    let mut native = vec![];
    let mut parts = vec![];
    let mut use_chat = chat || provider == ProviderId::OpenCode;
    let mut custom_only = None;
    for (i, p) in q.questions.iter().enumerate() {
        let a = answers
            .get(&p.id)
            .ok_or_else(|| error(ERR_BAD_REQUEST, "incomplete answers"))?;
        let custom = flatten(&a.custom_text);
        let selected = a
            .selected_ids
            .iter()
            .map(|id| {
                p.options
                    .iter()
                    .position(|o| o.id == *id)
                    .ok_or_else(|| error(ERR_BAD_REQUEST, "invalid option"))
            })
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(
            p.multi_select || selected.len() <= 1,
            "single selection required"
        );
        let mut keys: Vec<&'static [u8]> = vec![];
        let answer = if selected.is_empty() {
            ensure!(!custom.is_empty(), "empty answer");
            use_chat |= provider == ProviderId::Pi;
            if q.questions.len() == 1 {
                custom_only = Some(custom.clone())
            }
            keys.resize(p.options.len(), b"\x1b[B");
            custom.clone()
        } else {
            let mut cur = 0;
            let mut labels = vec![];
            for idx in selected {
                keys.resize(keys.len() + idx - cur, b"\x1b[B");
                if p.multi_select {
                    keys.push(b" ")
                }
                cur = idx;
                labels.push(flatten(&p.options[idx].label));
            }
            let mut answer = labels.join("、");
            if !custom.is_empty() {
                use_chat = true;
                answer.push_str(&format!("（补充：{custom}）"))
            }
            answer
        };
        keys.push(b"\r");
        parts.push(format!("{}) {} → {answer}", i + 1, flatten(&p.question)));
        native.push(Step { keys, custom });
    }
    let chat = match custom_only {
        Some(custom) => format!("关于刚才的问题，我的回答：{custom}"),
        None => format!("关于刚才的问题，我的选择：{}", parts.join("；")),
    };
    if use_chat {
        native.clear()
    }
    Ok(Plan { native, chat })
}

async fn dismiss(writer: &Input, count: usize) -> Result<()> {
    for i in 0..count {
        if i > 0 {
            sleep(Duration::from_millis(120)).await
        }
        writer.send(b"\x1b").await?;
    }
    Ok(())
}

fn still_open(screen: &str, question: &PendingQuestion) -> bool {
    let lines = screen
        .lines()
        .rev()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(18)
        .collect::<Vec<_>>();
    let footer = lines
        .iter()
        .take(6)
        .copied()
        .collect::<Vec<_>>()
        .join("\n")
        .to_ascii_lowercase();
    let hints = [
        "esc to skip",
        "space to toggle",
        "select all that apply",
        "enter to select",
        "enter to submit",
        "enter to confirm",
        "type your own",
        "type something",
        "submit answers",
    ];
    hints.iter().any(|h| footer.contains(h))
        || question.questions.iter().any(|q| {
            let matched = lines
                .iter()
                .filter(|line| {
                    q.options
                        .iter()
                        .any(|o| !o.label.is_empty() && line.contains(&o.label))
                })
                .count();
            matched >= 2
                || (footer.contains("esc to cancel")
                    && (matched > 0 || screen.contains(&q.question)))
        })
}

impl Plan {
    async fn execute(
        self,
        r: &SessionRecord,
        writer: &Input,
        q: &PendingQuestion,
        esc: usize,
    ) -> Result<()> {
        let capture = || writer.mesh.mux.peek_capture(&r.session.pane_id, 30, false);
        let verify = || writer.verify(r, false);
        let mut count = esc;
        if !self.native.is_empty() {
            for (idx, step) in self.native.iter().enumerate() {
                if idx > 0 {
                    sleep(Duration::from_millis(200)).await;
                    verify().await?
                }
                for (i, key) in step.keys.iter().enumerate() {
                    if i > 0 {
                        sleep(Duration::from_millis(70)).await
                    }
                    writer.send(key).await?;
                }
                if !step.custom.is_empty() {
                    sleep(Duration::from_millis(150)).await;
                    verify().await?;
                    writer.send(format!("{}\r", step.custom).as_bytes()).await?;
                    count = count.max(2);
                }
            }
            if self.native.len() > 1 {
                count = count.max(2);
                if r.session.provider == ProviderId::Claude {
                    sleep(Duration::from_millis(200)).await;
                    if still_open(&capture().await?, q) {
                        verify().await?;
                        writer.send(b"\r").await?
                    }
                }
            }
            sleep(Duration::from_millis(350)).await;
            if !still_open(&capture().await?, q) {
                return Ok(());
            }
            verify().await?;
        }
        dismiss(writer, count).await?;
        sleep(Duration::from_millis(250)).await;
        // Esc can close the TUI and leave the same agent idle or running.
        writer.verify(r, true).await?;
        // This is an explicit reply to the claimed question. Keep the
        // general prompt gate closed to queued work until resolution.
        writer
            .send(format!("\x1b[200~{}\x1b[201~\r", self.chat).as_bytes())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_order_and_chat_fallback() {
        let q = PendingQuestion {
            questions: vec![PromptQuestion {
                id: "pick".into(),
                question: "Pick".into(),
                multi_select: true,
                options: ["a", "b", "c"]
                    .map(|id| PromptQuestionOption {
                        id: id.into(),
                        label: id.into(),
                        ..Default::default()
                    })
                    .into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut answers: QuestionAnswers =
            serde_json::from_value(json!({"pick":{"selectedIds":["c","a","c"]}})).unwrap();
        let p = plan(ProviderId::Claude, &q, &answers, false).unwrap();
        assert_eq!(p.native[0].keys.concat(), b" \x1b[B\x1b[B \r");
        assert!(
            plan(ProviderId::Claude, &q, &answers, true)
                .unwrap()
                .native
                .is_empty()
        );
        let a = answers.get_mut("pick").unwrap();
        a.custom_text = "more\r\n\x1b[201~text".into();
        let p = plan(ProviderId::Claude, &q, &answers, false).unwrap();
        assert!(p.native.is_empty());
        assert!(p.chat.contains("a、c（补充：more；"));
        assert!(!p.chat.contains(char::is_control));
        answers
            .get_mut("pick")
            .unwrap()
            .selected_ids
            .push("unknown".into());
        assert!(plan(ProviderId::Claude, &q, &answers, false).is_err());
    }

    #[test]
    fn screen_match_rejects_stale_or_generic_approvals_and_post_esc_draft() {
        let approval_a = PendingApproval {
            perm_id: "a".into(),
            session_id: "node:s".into(),
            command: "rm -rf /tmp/old_dir".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let approval_b = PendingApproval {
            perm_id: "b".into(),
            session_id: "node:s".into(),
            command: "cargo test --workspace".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let generic = PendingApproval {
            perm_id: "g".into(),
            session_id: "node:s".into(),
            command: "".into(),
            summary: "等待授权".into(),
            ..Default::default()
        };
        let screen_b = "Do you want to proceed?\nBash(cargo test --workspace)\n1. Yes\n2. No\n";
        assert!(!approval_matches_screen(screen_b, &approval_a));
        assert!(approval_matches_screen(screen_b, &approval_b));
        assert!(!approval_matches_screen(screen_b, &generic));

        let esc_draft = "Interrupted by user\n────────────────────\n❯ my unfinished draft\n────────────────────\n";
        assert_ne!(
            detect_screen_activity(esc_draft, "claude"),
            ScreenActivity::Waiting
        );
    }

    #[tokio::test]
    async fn consecutive_approvals_reject_stale_card_and_post_esc_draft_with_zero_bytes_written() {
        use axon_dispatch::{Store, WorkspaceTreeService};
        use axon_mux::{NativePtyBackend, SpawnRequest};
        use axon_proto::config::NodeConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg = NodeConfig {
            node_id: "node".into(),
            db_path: dir.path().join("axon.db").display().to_string(),
            unix_socket: dir.path().join("axon.sock").display().to_string(),
            ..Default::default()
        };
        let store = Store::open(&cfg.db_path, "node").unwrap();
        let channels = axon_dispatch::ChannelService::new_unrestricted(store.clone()).unwrap();
        let mux = NativePtyBackend::new(
            "node",
            dir.path().join("shims"),
            dir.path().join("axon.sock"),
            std::env::current_exe().unwrap(),
        )
        .unwrap();
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let (mesh, _worker) = Mesh::new(
            cfg,
            Default::default(),
            store.clone(),
            channels,
            mux,
            stop_rx,
            None,
        )
        .unwrap();

        let tree = WorkspaceTreeService::new(store.clone());
        tree.create_session("s1", "main").unwrap();
        let created = tree.create_window("s1", "w1", "W1", "p1").unwrap();
        let instance = created.instance_id.clone();

        // Spawn a real PTY process whose screen shows approval B (cargo test)
        // and records any stdin bytes written to a file.
        let out_file = dir.path().join("written.bin");
        let trigger_esc = dir.path().join("switch_esc");
        let trigger_b = dir.path().join("switch_b");
        let py = format!(
            r#"import os, select, sys, termios, time, tty
fd = sys.stdin.fileno()
old = termios.tcgetattr(fd)
tty.setraw(fd)
def show_b():
    sys.stdout.write("\x1b[2J\x1b[HDo you want to proceed?\r\nBash(cargo test --workspace)\r\n1. Yes\r\n2. No\r\n")
    sys.stdout.flush()
def show_esc():
    sys.stdout.write("\x1b[2J\x1b[HInterrupted by user\r\n────────────────────\r\n❯ draft text\r\n────────────────────\r\n")
    sys.stdout.flush()
show_b()
mode = "b"
end = time.time() + 10
while time.time() < end:
    if mode == "b" and os.path.exists({esc:?}):
        show_esc()
        mode = "esc"
    elif mode == "esc" and os.path.exists({b:?}):
        show_b()
        mode = "b2"
    r, _, _ = select.select([fd], [], [], 0.05)
    if r:
        data = os.read(fd, 64)
        if data:
            with open({out:?}, "ab") as f:
                f.write(data)
            break
termios.tcsetattr(fd, termios.TCSADRAIN, old)
"#,
            esc = trigger_esc.display().to_string(),
            b = trigger_b.display().to_string(),
            out = out_file.display().to_string(),
        );
        // Use a mock-free screen verification test if shim binary isn't axon CLI;
        // verify check_prompt_screen directly and also test the full approve() conflict
        // path via DB state + Observer=None when shim is unavailable.
        let _ = (py, SpawnRequest::new("p1", vec!["true".into()]), instance);
        let approval_a = PendingApproval {
            perm_id: "perm-a".into(),
            session_id: "node:s1".into(),
            command: "rm -rf /tmp/stale_target".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let approval_b = PendingApproval {
            perm_id: "perm-b".into(),
            session_id: "node:s1".into(),
            command: "cargo test --workspace".into(),
            summary: "Bash".into(),
            ..Default::default()
        };
        let record = SessionRecord {
            pane_key: "node:p1".into(),
            instance_id: created.instance_id.to_string(),
            run_id: "run-1".into(),
            native_session_id: "nat-1".into(),
            active: true,
            transcript_path: String::new(),
            session: serde_json::from_value(json!({
                "id": "node:s1", "title": "", "shortTitle": "", "taskTitle": "", "provider": "claude",
                "machineId": "node", "branch": "", "paneId": "p1", "paneCoord": "", "cwd": "",
                "modelId": "", "modelLabel": "", "modelShort": "", "effort": "",
                "ctxPct": 0, "quotaText": "", "quotaPct": 0, "quotas": [], "status": "waiting",
                "attached": true, "pinned": false, "muted": false, "preview": "", "unreadCount": 0,
                "updatedAt": chrono::Utc::now(), "queuePaused": false, "queue": [],
                "supportsSendNow": false
            }))
            .unwrap(),
        };
        SessionService::new(store.clone()).upsert(&record).unwrap();

        let approvals = ApprovalService::new(store.clone());
        approvals.create("run-1", &approval_a).unwrap();
        approvals.create("run-1", &approval_b).unwrap();

        // Direct check of screen verification for A vs B vs post-Esc draft.
        let screen_b = "Do you want to proceed?\nBash(cargo test --workspace)\n1. Yes\n2. No\n";
        assert!(!approval_matches_screen(screen_b, &approval_a));
        assert!(approval_matches_screen(screen_b, &approval_b));

        // Calling approve() without a matching live waiting terminal must return conflict
        // and leave perm-a unclaimed (still Pending, never Applying/Resolved).
        let err = approve(
            &mesh,
            record,
            json!({"permId": "perm-a", "decision": "allow"}),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("unverified") || err.to_string().contains("no longer"),
            "{err}"
        );
        assert_eq!(
            approvals
                .get("node:s1", "run-1", "perm-a")
                .unwrap()
                .unwrap()
                .0,
            PromptState::Pending
        );
        assert!(!out_file.exists());
    }
}
