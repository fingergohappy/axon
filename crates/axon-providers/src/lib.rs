//! Provider adapters and foreground process recognition. Only the application
//! captures the process environment. All provider lookups use the supplied map.
pub mod agy;
pub mod background_tasks;
pub mod claude;
pub mod codex;
pub mod commands;
pub mod detect;
pub mod env;
pub mod headless;
pub mod history;
pub mod hook_fs;
pub mod launch;
pub mod opencode;
pub mod pi;
pub mod plain;
pub mod questions;
pub mod registry;
pub mod shortcuts;
pub mod skills;
pub mod transcript_io;
pub mod turn_diff;
pub mod types;
pub mod usage;
pub mod watcher;

pub use background_tasks::BackgroundTaskTracker;
pub use commands::clip_line;
pub use detect::*;
pub use env::*;
pub use launch::*;
pub use plain::plain_line;
pub use questions::parse_ask_questions;
pub use registry::{Registry, default_registry};
pub use shortcuts::{COMMON_NAV_SHORTCUTS, default_shortcuts};
pub use transcript_io::{StreamCursor, release_freed_heap};
pub use turn_diff::TurnDiffAccumulator;
pub use types::*;
pub use watcher::TranscriptWatcher;

pub fn crate_name() -> &'static str {
    "axon-providers"
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn smoke() {
        assert_eq!(crate_name(), "axon-providers");
    }

    #[test]
    fn wire_keys_and_empty_collections() {
        use serde_json::{json, to_value};
        let entry = to_value(ChatEntry::default()).unwrap();
        for key in ["questions", "toolDiffs", "backgroundEvents"] {
            assert_eq!(entry[key], json!([]));
        }
        assert_eq!(entry["isError"], false);
        assert!(entry.get("isFinal").is_none());
        assert_eq!(
            to_value(ModelFamilyOption::default()).unwrap()["variantIds"],
            json!({})
        );
        assert_eq!(
            to_value(NormalizedHookEventType::TurnDone).unwrap(),
            "turn_done"
        );
        assert_eq!(to_value(ProviderId::OpenCode).unwrap(), "opencode");
    }
}
