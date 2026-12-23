use crate::{
    AgentProvider, DetectContext, DetectResult, ProviderId, agy::AgyProvider,
    claude::ClaudeProvider, codex::CodexProvider, opencode::OpenCodeProvider, pi::PiProvider,
};
use std::sync::Arc;

/// Built before sharing with consumers. Registration order breaks score ties.
#[derive(Default, Clone)]
pub struct Registry(Vec<Arc<dyn AgentProvider>>);

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, provider: Arc<dyn AgentProvider>) {
        if let Some(slot) = self.0.iter_mut().find(|p| p.id() == provider.id()) {
            *slot = provider;
        } else {
            self.0.push(provider);
        }
    }

    pub fn get(&self, id: ProviderId) -> Option<Arc<dyn AgentProvider>> {
        self.0.iter().find(|p| p.id() == id).cloned()
    }

    pub fn all(&self) -> &[Arc<dyn AgentProvider>] {
        &self.0
    }

    pub fn detect_best(&self, ctx: &DetectContext) -> Option<DetectResult> {
        self.0
            .iter()
            .filter_map(|p| p.detect(ctx))
            .min_by(|a, b| b.confidence.total_cmp(&a.confidence))
    }
}

pub fn default_registry() -> Registry {
    let mut registry = Registry::new();
    registry.register(Arc::new(AgyProvider::default()));
    registry.register(Arc::new(ClaudeProvider));
    registry.register(Arc::new(CodexProvider));
    registry.register(Arc::new(PiProvider::default()));
    registry.register(Arc::new(OpenCodeProvider));
    registry
}
