use super::*;
use crate::runtime::screen::update_model;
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
    if body.is_some() {
        m.awaken(&r.pane_key.parse()?).await?;
        r = since(m, &r).await?;
    }
    let p = provider(m, &r)?;
    let s = &mut r.session;
    let screen = m
        .mux
        .peek_capture(&s.pane_id, 30, false)
        .await
        .unwrap_or_default();
    let pid = r.process.split(':').next().and_then(|pid| pid.parse().ok());
    let pid = pid.unwrap_or_default();
    let mut snap = p
        .inspect_model_state(pid, &screen, &r.transcript_path, &m.providers.env)
        .await
        .map_err(|_| error(ERR_PROVIDER_ERROR, "model inspection failed"))?;
    update_model(s, &snap);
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
        if !family.efforts.contains(&s.effort) {
            s.effort.clone_from(&family.default_effort)
        }
        commands.push(p.build_switch_model_command(family, effort));
        // From here on it is about the new model.
        snap.available_efforts = family.efforts.clone();
        snap.supports_effort_switch = !snap.available_efforts.is_empty();
    }
    let model_effort = s.effort.clone();
    if !effort.is_empty() {
        ensure!(
            snap.supports_effort_switch && snap.available_efforts.iter().any(|s| s == effort),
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
        let is_other_model = !id.is_empty();
        let session = m
            .db(move |m| {
                let mut live = current(m, &applied)?;
                let s = &mut live.session;
                if is_other_model {
                    s.model_id = applied.session.model_id;
                    s.model_label = applied.session.model_label;
                    s.model_short = applied.session.model_short;
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_fixture::AgentFixture;
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

    /// An agy that shows this, and whose session has this model.
    async fn agy(screen: &str, label: &str) -> Result<(AgentFixture, SessionRecord)> {
        let mut f = AgentFixture::of("agy").await?;
        let bin = f.dir().join("bin");
        fs::create_dir(&bin)?;
        let exe = bin.join("agy");
        fs::write(
            &exe,
            "#!/bin/sh\nprintf 'sample-high  Sample (High)\\nsample-low  Sample (Low)\\norchestrator  Orchestrator (Neon)\\n'\n",
        )?;
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o700))?;
        let env = [
            ("HOME", f.dir().display().to_string()),
            ("PATH", bin.display().to_string()),
        ];
        let mesh = Arc::get_mut(&mut f.mesh.0).expect("nobody else has it");
        mesh.providers.env = env.map(|(k, v)| (k.to_owned(), v)).into();
        f.draw(screen).await?;
        f.mesh.sample_screen(f.pane.clone()).await?;
        let sessions = SessionService::new(f.mesh.store.clone());
        let mut record = sessions
            .by_instance(f.pane.instance_id.as_str())?
            .expect("a session");
        record.session.status = SessionStatus::Idle;
        record.state_known = true;
        record.session.model_id = "sample-high".into();
        record.session.model_label = label.into();
        record.session.effort = "high".into();
        f.mesh.note_status(&record)?;
        sessions.upsert(&record)?;
        Ok((f, record))
    }

    #[tokio::test]
    async fn from_an_orchestrator_to_a_model_with_an_effort() -> Result<()> {
        let bar = "Orchestrator (Neon) │ ctx 5%";
        let (f, record) = agy(bar, "Orchestrator (Neon)").await?;
        let now = models(&f.mesh, record.clone(), None).await?;
        assert_eq!(now["supportsEffortSwitch"], false, "{now}");
        let wish = json!({"modelId":"sample","effort":"low"});
        let result = models(&f.mesh, record, Some(wish)).await?;
        let catalog = &result["catalog"];
        assert_eq!(catalog["currentModelLabel"], "Sample", "{result}");
        assert_eq!(catalog["currentEffort"], "low");
        assert_eq!(catalog["supportsEffortSwitch"], true);
        assert!(f.received().await?.contains("/model sample-low"));
        f.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn another_effort_leaves_the_model() -> Result<()> {
        // Nothing on the screen tells the model.
        let (f, record) = agy("ready", "Sample (High)").await?;
        let result = models(&f.mesh, record, Some(json!({"effort":"low"}))).await?;
        let session = &result["session"];
        assert_eq!(session["modelLabel"], "Sample (High)", "{result}");
        assert_eq!(session["modelId"], "sample-high");
        assert_eq!(session["effort"], "low");
        assert!(f.received().await?.contains("/effort low"));
        f.close().await;
        Ok(())
    }
}
