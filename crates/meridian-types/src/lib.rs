pub mod artifacts;
pub mod budget;
pub mod canonical;
pub mod config;
pub mod context;
pub mod dag;
pub mod decision;
pub mod events;
pub mod expiry;
pub mod fsm;
pub mod ids;
pub mod media;
pub mod memory;
pub mod notify;
pub mod proactive;
pub mod scrub;
pub mod watch;

pub use artifacts::{
    ArtifactRecord, BackupCasEntry, BackupManifest, CardAction, DecisionCardData, DecisionOption,
    DiffCardData, DiffHunk, DiffLine, FeedbackRecord, FeedbackSignalKind, IncidentCardData,
    IncidentLogExcerpt, MERIDIAN_CARD_MEDIA_TYPE, MeridianCard, ProvenanceArtifactRef,
    ProvenanceCompactionRef, ProvenanceEdge, ProvenanceEventNode, ProvenanceMcpEvidence,
    ProvenanceMemoryClaim, ProvenanceOutboxRecord, ProvenanceSlice, ReflectorProposalKind,
    ReflectorProposalRecord, ReflectorProposalStatus, RestoreVerificationReport, TableCardData,
    TableColumn,
};
pub use budget::{BudgetEnvelope, BudgetError, BudgetUsage};
pub use canonical::{
    canonical_json_bytes, canonical_json_string, canonicalize_json_str, derive_idempotency_key,
    is_high_risk_action, supports_remote_idempotency_key,
};
pub use config::{
    AuthConfig, CompactionConfig, ConfigError, DEFAULT_ALLOWED_SERVERS,
    DEFAULT_AUTO_TITLE_TIMEOUT_SECS, DEFAULT_COMPACTION_LLM_TIMEOUT_SECS,
    DEFAULT_COMPACTION_MAX_INPUT_CHARS, DEFAULT_DECISION_OPTIONS_TIMEOUT_SECS,
    DEFAULT_INBOX_EXPIRY_ANSWER_RECHECK_MAX_AGE_SECS, DEFAULT_INBOX_EXPIRY_EVAL_INTERVAL_SECS,
    DEFAULT_INBOX_EXPIRY_LOOKUP_TIMEOUT_SECS, DEFAULT_INBOX_EXPIRY_MODEL_CHECK_MIN_INTERVAL_SECS,
    DEFAULT_INBOX_EXPIRY_MODEL_CHECK_TIMEOUT_SECS, DEFAULT_INBOX_EXPIRY_MODEL_CHECKS_PER_HOUR,
    DEFAULT_INBOX_EXPIRY_SOURCE_CACHE_TTL_SECS, DEFAULT_INBOX_EXPIRY_UNDO_COOLDOWN_SECS,
    DEFAULT_SYSTEM_PROMPT_MAX_BYTES, FORBIDDEN_SERVERS, HarnessConfig, HarnessExecutionMode,
    HarnessPolicyOverride, HarnessRole, InboxExpiryConfig, InboxExpiryUndoSuppressionMode,
    MAX_SYSTEM_PROMPT_MAX_BYTES, McpConfig, MediaConfig, MediaEngineMode, MemoryConfig,
    MeridianConfig, ProactiveConfig, QuartermasterConfig, QuartermasterWatchOverride,
    ResolvedAgyModelConfig, ResolvedHarnessPolicyConfig, ServerConfig, SkillsConfig, SttConfig,
    TtsConfig, VALID_AGY_EFFORTS, WatchesConfig, WebConfig, WebSearchBackend, is_forbidden_server,
    is_forbidden_subprocess_env_var, is_harness_mcp_tool_pattern, normalize_server_name,
};
pub use context::{
    CasPointerStub, CompactionNode, KvCacheTelemetry, RecallCasMode, RecallCasRequest,
    RecallCasResponse, SkillDocument, SkillSummary, ToolSummary,
};
pub use dag::{
    CapabilityMask, CriticIssue, CriticVerdict, DeadLetterResolution, EdgeCondition,
    MAX_CRITIC_REVISIONS, MAX_WORKER_DEPTH, MergeReducer, ModelFamily, NodeKind, ReconcileOutcome,
    ToolInvocationSpec,
};
pub use decision::{
    DecisionCardPayload, DecisionChoice, DecisionDeliveryMode, DecisionDeliveryRecord,
    DecisionDeliveryStatus, DecisionFollowupView, DecisionOptionSource, DecisionReference,
    DerivedDecisionOptions, RecommendationSource,
};
pub use events::{EventActor, EventEnvelope, EventPayload, SecurityLayer, ThreadTitleSource};
pub use expiry::{
    ChangedSourceRecord, ConditionEvalStatus, ConditionEvaluationResult, ConditionOrigin,
    ConditionRole, DroppedReferenceRecord, InboxExpiryOutcome, InboxExpiryRecord, InboxExpiryView,
    MAX_VALIDITY_CONDITIONS_PER_ITEM, SourceStateObservation, ValidityCondition,
    ValidityConditionKind, default_resolved_states_for_source, validate_and_normalize_conditions,
};
pub use fsm::{ApprovalState, OutboxState, ToolState, TurnState, WorkerState};
pub use ids::{
    ArtifactId, CadenceId, CallId, CasHash, ClaimId, CompactionId, EdgeId, EntityId, EpisodeId,
    EventId, FeedbackId, LeaseId, MediaId, MessageId, NodeId, NotificationId, OutboxIntentId,
    ProactiveRunId, ProposalId, ReflectorProposalId, SentinelId, ThreadId, TimestampMs, TraceId,
    TurnId, WatchId,
};
pub use media::{MediaAttachmentDto, MediaAttachmentRecord, MediaKind};
pub use memory::{
    ConsolidationReport, EntityKind, MemoryClaim, MemoryEdge, MemoryEntity, MemoryEpisode,
    MemoryProposal, MemoryProposalStatus, MemorySearchHit, MemorySourceKind,
};
pub use notify::{
    NotificationCounts, NotificationFilterState, NotificationPolicyConfig, NotificationTarget,
    NotificationTriageAction, NotificationTriageState, NotificationUrgency,
    compute_tomorrow_9am_utc_ms, derive_notification_target, format_rfc3339_utc_ms,
    is_notification_effectively_active, is_snooze_expired, is_valid_safe_target_id,
    parse_rfc3339_to_ms, parse_target_key,
};
pub use proactive::{
    CadenceRecord, CadenceSpec, MisfirePolicy, ProactiveRunRecord, QuietHoursPolicy, ScheduleExpr,
    SentinelPredicate, SentinelProbeKind, SentinelRecord, SentinelSnooze, SentinelSpec,
    WakeBudgetConfig,
};
pub use scrub::SecretScrubber;
pub use watch::{
    WATCH_FOLLOW_UP_ALLOWED_TRIGGERS, WATCH_FOLLOW_UP_DEFAULT_MAX_RUNS,
    WATCH_FOLLOW_UP_DEFAULT_TRIGGERS, WATCH_FOLLOW_UP_HARD_MAX_RUNS,
    WATCH_FOLLOW_UP_MAX_PROMPT_BYTES, WatchKind, WatchObservation, WatchRecord, WatchSource,
    WatchState, WatchStatus, normalize_watch_follow_up_trigger, validate_watch_follow_up_config,
    watch_observation_matches_triggers,
};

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

pub use config::validate_agy_model_effort;
