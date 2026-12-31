//! Owner-local state. Clone a single Store across services. All public methods
//! are synchronous and return owned values after the transaction has ended.
//! Run startup reconciliation before starting delivery workers.
mod agent_messages;
pub mod channel;
pub mod dispatch;
mod drafts;
pub mod headless;
pub mod outbox;
pub mod persist;
mod projection;
mod prompts;
mod push_dedup;
pub mod read_state;
mod referrals;
mod registry;
mod session;
pub mod sleep;
mod store;
pub mod subagents;
pub mod templates;
pub mod tree;
pub mod watchdog;

pub use agent_messages::{AgentMessageService, SentMessage};
pub use channel::{ChannelService, RecoverReport};
pub use dispatch::{DISPATCH_FALLBACK_RETENTION_SECS, DispatchService};
pub use drafts::{DraftService, InputDraft};
pub use headless::HeadlessService;
pub use outbox::OutboxService;
pub use persist::{PersistService, PersistedAgentRow, ReconcilePersistReport};
pub use prompts::{ApprovalService, PromptState, QuestionService};
pub use push_dedup::PushDedupService;
pub use read_state::ReadStateService;
pub use referrals::{Outcome, Referral, ReferralService, ReferralState};
pub use registry::{DeviceService, MediaService};
pub use session::{
    AXON_TIMELINE_RETENTION_SECS, Request, SessionMark, SessionRecord, SessionService,
    TimelineService, apply_custom_name,
};
pub use sleep::SleepService;
use store::emit;
pub use store::{EVENT_RETENTION_SECS, Snapshot, Store, resync_event};
pub use templates::TemplateService;
pub use tree::WorkspaceTreeService;
pub use watchdog::WatchdogService;

pub fn crate_name() -> &'static str {
    "axon-dispatch"
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Address(#[from] axon_proto::address::AddressError),
    #[error(transparent)]
    Dispatch(#[from] axon_proto::v2::DispatchError),
    #[error(transparent)]
    Layout(#[from] axon_proto::layout::LayoutError),
    #[error("not found")]
    NotFound,
    #[error("forbidden")]
    Forbidden,
    #[error("invalid input: {0}")]
    Invalid(&'static str),
    #[error("conflict: {0}")]
    Conflict(&'static str),
    #[error(
        "the database {path} comes from a newer version of Axon (format {found}, this one knows up to {known}). Install that version again, or move the file away to start with an empty one"
    )]
    Newer {
        path: String,
        found: usize,
        known: usize,
    },
    #[error(
        "the database {path} belongs to the machine name {stored}, but the name is {owner} now. Set node_id = \"{stored}\" in config.toml, or move the file away to start with an empty one"
    )]
    Renamed {
        path: String,
        stored: String,
        owner: String,
    },
    #[error("stale window revision")]
    RevisionConflict,
    #[error("database connection poisoned")]
    Poisoned,
}

impl Error {
    /// Somebody else has held the database for too long.
    pub fn is_busy(&self) -> bool {
        use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked};
        let Self::Sql(error) = self else { return false };
        matches!(
            error.sqlite_error_code(),
            Some(DatabaseBusy | DatabaseLocked)
        )
    }
}

#[cfg(test)]
mod nekox_tests;
