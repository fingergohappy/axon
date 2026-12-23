use super::*;
use axon_dispatch::{ApprovalService, PromptState, QuestionService};
use std::collections::BTreeSet;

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
    let (r, id) = m
        .db(move |m| {
            let a = ApprovalService::new(m.store.clone());
            let (state, _) = a
                .get(&r.session.id, &r.run_id, &id)?
                .ok_or_else(|| error(ERR_APPROVAL_NOT_FOUND, "approval not found"))?;
            if state != PromptState::Pending {
                return Err(error(ERR_CONFLICT, "approval already claimed"));
            }
            Ok((r, id))
        })
        .await?;
    let writer = Input::waiting(m, &r).await?;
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
}
