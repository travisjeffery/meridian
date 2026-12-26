pub mod budget;
pub mod config;
pub mod events;
pub mod fsm;
pub mod ids;
pub mod scrub;

pub use budget::{BudgetEnvelope, BudgetError, BudgetUsage};
pub use config::{
    AuthConfig, ConfigError, DEFAULT_ALLOWED_SERVERS, FORBIDDEN_SERVERS, HarnessConfig, McpConfig,
    MeridianConfig, ServerConfig, is_forbidden_server, normalize_server_name,
};
pub use events::{EventActor, EventEnvelope, EventPayload, SecurityLayer};
pub use fsm::{ApprovalState, OutboxState, ToolState, TurnState, WorkerState};
pub use ids::{
    CallId, CasHash, EventId, MessageId, NodeId, OutboxIntentId, ThreadId, TimestampMs, TraceId,
    TurnId,
};
pub use scrub::SecretScrubber;

use serde::{Deserialize, Serialize};

/// Capability-based security taxonomy (fail-closed: unknown MCP tools default to W2WriteExternal).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum CapabilityClass {
    R0Pure = 0,
    R1ReadLocal = 1,
    R2ReadExternal = 2,
    W1WriteLocal = 3,
    W2WriteExternal = 4,
    XForbidden = 255,
}

impl CapabilityClass {
    pub fn is_read_only(self) -> bool {
        matches!(
            self,
            Self::R0Pure | Self::R1ReadLocal | Self::R2ReadExternal
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::R0Pure => "r0_pure",
            Self::R1ReadLocal => "r1_read_local",
            Self::R2ReadExternal => "r2_read_external",
            Self::W1WriteLocal => "w1_write_local",
            Self::W2WriteExternal => "w2_write_external",
            Self::XForbidden => "x_forbidden",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelTier {
    T0Fast,
    T1Balanced,
    T2Deep,
    T3Verifier,
}

impl ModelTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::T0Fast => "t0_fast",
            Self::T1Balanced => "t1_balanced",
            Self::T2Deep => "t2_deep",
            Self::T3Verifier => "t3_verifier",
        }
    }
}

impl Default for ModelTier {
    fn default() -> Self {
        Self::T1Balanced
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    AgyStreamJson,
    AgyAcp,
    PiJson,
    PiRpc,
    DirectHttp,
    Mock,
}

impl HarnessKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgyStreamJson => "agy_stream_json",
            Self::AgyAcp => "agy_acp",
            Self::PiJson => "pi_json",
            Self::PiRpc => "pi_rpc",
            Self::DirectHttp => "direct_http",
            Self::Mock => "mock",
        }
    }
}

impl Default for HarnessKind {
    fn default() -> Self {
        Self::AgyStreamJson
    }
}
