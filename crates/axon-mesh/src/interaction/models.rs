use super::*;
use axon_dispatch::dispatch::WriteOutcome;
use axon_proto::{v2::DispatchDeliveryMode, words};
use axon_providers::ModelStateSnapshot;

pub(super) async fn commands(m: &Mesh, r: SessionRecord) -> Result<Value> {
    let p = provider(m, &r)?;
    let env = m.providers.env.clone();
    tokio::task::spawn_blocking(move || {
        let mut commands = p.builtin_commands();
        commands.extend(p.discover_commands(&r.session.cwd, &r.transcript_path, &env));
        let keys = p
            .shortcuts()
            .into_iter()
            .map(|s| s.label)
            .filter(|l| !l.is_empty())
            .collect::<Vec<_>>();
        let cap = p.send_now_capability(&env);
        let label = if cap.label.is_empty() {
            words::known::SEND_NOW
        } else {
            &cap.label
        };
        Ok(
            json!({"sessionId":r.session.id,"provider":r.session.provider,"commands":commands,
            "keys":keys,"supportsSendNow":cap.supports_trigger,"sendNowLabel":label}),
        )
    })
    .await?
}

fn catalog(s: &AgentSession, model: &ModelStateSnapshot) -> Value {
    let models = model
        .models
        .iter()
        .map(|f| {
            json!({"id":f.id,"label":f.label,"shortLabel":f.short_label,
        "description":f.description,"efforts":f.efforts,"defaultEffort":f.default_effort})
        })
        .collect::<Vec<_>>();
    json!({"sessionId":s.id,"provider":s.provider,"models":models,
        "currentModelId":s.model_id,"currentModelLabel":s.model_label,"currentEffort":s.effort,
        "ctxPct":s.ctx_pct,"ctxTokens":"","quotaText":s.quota_text,"quotaPct":s.quota_pct,"quotas":s.quotas,
        "supportsModelSwitch":model.supports_model_switch,"supportsEffortSwitch":model.supports_effort_switch})
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Switch {
    model_id: String,
    effort: String,
}

pub(super) async fn models(m: &Mesh, mut r: SessionRecord, body: Option<Value>) -> Result<Value> {
    let p = provider(m, &r)?;
    let s = &mut r.session;
    let screen = m
        .mux
        .peek_capture(&s.pane_id, 30, false)
        .await
        .unwrap_or_default();
    let snap = p
        .inspect_model_state(&s.pane_id, &screen, &r.transcript_path, &m.providers.env)
        .await
        .map_err(|_| error(ERR_PROVIDER_ERROR, "model inspection failed"))?;
    if !snap.current_model_id.is_empty() {
        s.model_id.clone_from(&snap.current_model_id)
    }
    if !snap.current_model_label.is_empty() {
        s.model_label.clone_from(&snap.current_model_label)
    }
    if !snap.current_effort.is_empty() {
        s.effort.clone_from(&snap.current_effort)
    }
    let Some(body) = body else {
        return Ok(catalog(s, &snap));
    };
    let req: Switch = serde_json::from_value(body)?;
    let id = req.model_id.trim();
    let effort = req.effort.trim();
    ensure!(
        !id.is_empty() || !effort.is_empty(),
        "missing modelId or effort"
    );
    let mut commands = vec![];
    let mut efforts = &snap.available_efforts;
    if !id.is_empty() {
        ensure!(snap.supports_model_switch, "model switching unsupported");
        let family = snap
            .models
            .iter()
            .find(|f| f.id == id)
            .ok_or_else(|| error(ERR_BAD_REQUEST, "unknown modelId"))?;
        s.model_id.clone_from(&family.id);
        s.model_label.clone_from(&family.label);
        s.model_short.clone_from(&family.short_label);
        efforts = &family.efforts;
        if !efforts.contains(&s.effort) {
            s.effort.clone_from(&family.default_effort)
        }
        commands.push(p.build_switch_model_command(family, effort));
    }
    let model_effort = s.effort.clone();
    if !effort.is_empty() {
        ensure!(
            snap.supports_effort_switch && efforts.iter().any(|s| s == effort),
            "unsupported effort"
        );
        s.effort = effort.to_string();
        if id.is_empty() || matches!(s.provider, ProviderId::Claude | ProviderId::Pi) {
            commands.push(p.build_switch_effort_command(effort));
        }
    }
    ensure!(
        commands
            .iter()
            .all(|c| !c.trim().is_empty() && !c.contains(char::is_control)),
        "unsupported switch"
    );
    let key = r.pane_key.parse()?;
    let mut g = gate(m, &r).await?;
    for (i, command) in commands.iter().enumerate() {
        if i > 0 {
            // Claude and Pi issue separate commands. Never repeat the first
            // one or send the second through a dialog or a replacement run.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
            loop {
                let next = gate(m, &r).await?;
                if next.run_id != g.run_id {
                    return Err(error(ERR_CONFLICT, "agent changed"));
                }
                g = next;
                if g.state != GateState::Running || tokio::time::Instant::now() >= deadline {
                    break;
                }
                sleep(Duration::from_millis(150)).await;
            }
        }
        if !matches!(g.state, GateState::Idle | GateState::Done) {
            return Err(error(ERR_CONFLICT, "agent not idle"));
        }
        if m.inject(&key, &g, command, DispatchDeliveryMode::Safe, Sender::User)
            .await
            != WriteOutcome::Delivered
        {
            return Err(error(ERR_PROVIDER_ERROR, "model command failed"));
        }
        // It names the model, so it asks nothing.
        m.no_menu(&g.instance_id);
        // Record each delivered command, even if the next one is blocked.
        let mut applied = r.clone();
        if i + 1 < commands.len() {
            applied.session.effort.clone_from(&model_effort);
        }
        let session = m
            .db(move |m| {
                let mut live = current(m, &applied)?;
                let s = &mut live.session;
                s.model_id = applied.session.model_id;
                s.model_label = applied.session.model_label;
                s.model_short = applied.session.model_short;
                s.effort = applied.session.effort;
                s.updated_at = chrono::Utc::now();
                SessionService::new(m.store.clone()).upsert(&live)?;
                Ok(live.session)
            })
            .await?;
        if i + 1 == commands.len() {
            return Ok(json!({"session":session,"catalog":catalog(&session,&snap)}));
        }
    }
    Err(error(ERR_BAD_REQUEST, "no switch command"))
}
