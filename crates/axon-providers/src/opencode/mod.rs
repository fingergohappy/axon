//! Passive OpenCode support. No private database or hook is required.
use crate::{
    AgentProvider, ChatEntry, EnvMap, FormattedInput, HookInstallContext, HookInstallReport,
    ModelFamilyOption, ModelStateSnapshot, NativeSession, NormalizedHookEvent, ProviderId,
    SendNowInfo, Shortcut, SlashCommand, StreamCursor, TranscriptPollResult, TranscriptRef,
    commands::CommandList,
    get_env,
    shortcuts::{primary, with_controls},
    usage::strip_ansi,
    user_home,
};
use async_trait::async_trait;
use regex::Regex;
use std::{fs, path::Path, sync::LazyLock};

#[derive(Default)]
pub struct OpenCodeProvider;

fn discover(root: &Path, commands: &mut CommandList) {
    for folder in ["commands", "command"] {
        let Ok(entries) = fs::read_dir(root.join(folder)) else {
            continue;
        };
        let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
        paths.sort();
        for path in paths {
            if let Some(stem) = path
                .file_name()
                .and_then(|s| s.to_str())
                .and_then(|s| s.strip_suffix(".md"))
                && !stem.starts_with('.')
                && !stem.is_empty()
                && !stem.contains(char::is_whitespace)
                && !stem.contains(char::is_control)
                && path.is_file()
            {
                commands.add(format!("/{stem}"), &path, "prompt", "自定义命令");
            }
        }
    }
    commands.skills(&root.join("skills"));
}

#[async_trait]
impl AgentProvider for OpenCodeProvider {
    fn id(&self) -> ProviderId {
        ProviderId::OpenCode
    }
    fn display_name(&self) -> &'static str {
        "OpenCode"
    }
    fn shortcuts(&self) -> Vec<Shortcut> {
        with_controls([primary("tab", "Tab", "切换代理", "Tab", "tab agent")])
    }
    fn builtin_commands(&self) -> Vec<SlashCommand> {
        [
            ("/new", "新建会话"),
            ("/sessions", "切换会话"),
            ("/models", "选择模型"),
            ("/compact", "压缩上下文"),
            ("/init", "初始化项目说明"),
            ("/undo", "撤回上一条消息"),
            ("/redo", "重做撤回的消息"),
            ("/help", "显示帮助"),
        ]
        .into_iter()
        .map(|(cmd, description)| SlashCommand {
            cmd: cmd.into(),
            description: description.into(),
            group: "builtin".into(),
        })
        .collect()
    }
    fn discover_commands(&self, cwd: &str, _: &str, env: &EnvMap) -> Vec<SlashCommand> {
        let mut commands = CommandList::default();
        if !cwd.trim().is_empty() {
            discover(&Path::new(cwd).join(".opencode"), &mut commands);
        }
        let config = get_env(env, "XDG_CONFIG_HOME");
        if Path::new(config).is_absolute() {
            discover(&Path::new(config).join("opencode"), &mut commands);
        } else if !user_home(env).is_empty() {
            discover(
                &Path::new(user_home(env)).join(".config/opencode"),
                &mut commands,
            );
        }
        commands.finish()
    }
    fn normalize_hook(&self, _: &serde_json::Value) -> Option<NormalizedHookEvent> {
        None
    }
    async fn poll_transcript(
        &self,
        _: &TranscriptRef,
        _: Option<&StreamCursor>,
        _: &EnvMap,
    ) -> anyhow::Result<TranscriptPollResult> {
        Ok(Default::default())
    }
    async fn fetch_history(
        &self,
        _: &TranscriptRef,
        _: usize,
        _: &EnvMap,
    ) -> anyhow::Result<(Vec<ChatEntry>, String)> {
        Ok(Default::default())
    }
    async fn resolve_native_session(
        &self,
        _: &str,
        _: u32,
        _: &str,
        _: bool,
        _: &EnvMap,
    ) -> Option<NativeSession> {
        None
    }
    fn install_hook(&self, _: &HookInstallContext) -> Vec<HookInstallReport> {
        vec![HookInstallReport {
            provider_id: self.id(),
            path: String::new(),
            action: "unchanged".into(),
            note: "OpenCode uses passive detection and requires no hook".into(),
        }]
    }
    fn uninstall_hook(&self, ctx: &HookInstallContext) -> Vec<HookInstallReport> {
        self.install_hook(ctx)
    }
    fn format_input(&self, text: &str, _: bool, _: &EnvMap) -> FormattedInput {
        crate::commands::paste(text)
    }
    fn send_now_capability(&self, _: &EnvMap) -> SendNowInfo {
        SendNowInfo::default()
    }
    fn dismiss_question_esc_count(&self, _: usize) -> usize {
        1
    }
    async fn inspect_model_state(
        &self,
        _: &str,
        screen: &str,
        _: &str,
        _: &EnvMap,
    ) -> anyhow::Result<ModelStateSnapshot> {
        static MODEL: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)^[\s│┃•●▣]*(?:model\s*[:=]\s*|(?:build|plan)\s+(?:[·•]\s*)?)([\w./:+-]+(?: [\w.+-]+){0,4})").unwrap()
        });
        let clean = strip_ansi(screen);
        let mut state = ModelStateSnapshot::default();
        if let Some(m) = clean.lines().rev().take(12).find_map(|s| MODEL.captures(s)) {
            state.current_model_label = m[1].into();
            if !m[1].contains(' ') {
                state.current_model_id = m[1].into();
                state.current_family_id = m[1].into();
            }
        }
        Ok(state)
    }
    fn build_switch_model_command(&self, _: &ModelFamilyOption, _: &str) -> String {
        String::new()
    }
    fn build_switch_effort_command(&self, _: &str) -> String {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn passive_detection_has_no_transcript_or_config_side_effects() {
        let temp = tempfile::tempdir().unwrap();
        let env = EnvMap::from([("HOME".into(), temp.path().display().to_string())]);
        let ctx = HookInstallContext {
            env: env.clone(),
            ..Default::default()
        };
        let p = OpenCodeProvider;
        let t = TranscriptRef::default();
        assert!(
            p.normalize_hook(&serde_json::json!({"type":"Stop"}))
                .is_none()
        );
        assert_eq!(
            p.poll_transcript(&t, None, &env).await.unwrap(),
            TranscriptPollResult::default()
        );
        assert_eq!(
            p.fetch_history(&t, 0, &env).await.unwrap(),
            Default::default()
        );
        assert_eq!(p.resolve_native_session("", 42, "", true, &env).await, None);
        assert!(p.fetch_background_tasks(&t, &env).await.unwrap().is_empty());
        assert_eq!(p.install_hook(&ctx)[0].action, "unchanged");
        assert_eq!(p.uninstall_hook(&ctx), p.install_hook(&ctx));
        assert_eq!(temp.path().read_dir().unwrap().count(), 0);
        let state = p
            .inspect_model_state(
                "",
                "Model: outdated\n┃ Build · \x1b[32mvendor/model-x\x1b[0m · high",
                "",
                &env,
            )
            .await
            .unwrap();
        assert_eq!(state.current_model_id, "vendor/model-x");
        assert!(!state.supports_effort_switch && !state.supports_model_switch);
        assert!(p.build_switch_effort_command("low").is_empty());
        assert!(
            p.build_switch_model_command(&ModelFamilyOption::default(), "")
                .is_empty()
        );
        assert_eq!(p.format_input("one\r\ntwo", true, &env).keys, "one\ntwo");
        assert!(!p.send_now_capability(&env).supports_trigger);
        assert_eq!(p.dismiss_question_esc_count(3), 1);
    }
    #[test]
    fn local_commands_shadow_global_commands() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let env = EnvMap::from([("HOME".into(), root.display().to_string())]);
        for (path, name) in [
            (".opencode/commands", "local"),
            (".config/opencode/command", "global"),
        ] {
            let dir = root.join(path);
            fs::create_dir_all(&dir).unwrap();
            fs::write(
                dir.join("inspect.md"),
                format!("---\ndescription: {name}\n---\nprivate"),
            )
            .unwrap();
        }
        let dir = root.join(".config/opencode/skills/demo");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("SKILL.md"), "").unwrap();
        let discovered = OpenCodeProvider.discover_commands(root.to_str().unwrap(), "", &env);
        assert_eq!(discovered.len(), 2);
        assert_eq!(discovered[0].description, "local");
        assert_eq!(discovered[1].cmd, "/demo");
    }
}
