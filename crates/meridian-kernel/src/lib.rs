pub mod compaction;
pub mod context;
pub mod dag;
pub mod decision;
pub mod directives;
pub mod expiry;
pub mod fsm;
pub mod mailbox;
pub mod policy;
pub mod proactive;
pub mod progressive;
pub mod provenance;
pub mod roles;
pub mod system_prompt;
pub mod title;
pub mod wheel;

pub use compaction::{
    COMPACTION_SECTION_HEADINGS, COMPACTION_SUMMARIZER_SYSTEM_PROMPT, CompactableTurnItem,
    CompactionPolicy, DEFAULT_PROTECT_RECENT_TOKENS, DEFAULT_PROTECT_RECENT_TURNS,
    MAX_STRUCTURED_SUMMARY_CHARS, PlannedCompaction, PrecomputedCompactionSummary,
    StructuredCompactionSummary, build_compaction_summarization_prompt, estimate_tokens_str,
    execute_recall_cas, extract_prior_summary_narrative, normalize_cas_hash_query,
    parse_and_validate_structured_summary, plan_compaction, plan_compaction_with_summary,
};
pub use context::{
    CompiledContext, ContextBudgetConfig, ContextBuildRequest, HistoryEntry, MerkleContextBuilder,
    PrefixCacheCheckpoint, RenderedTier0, TIER0_CLOSING_LINE, TIER0_IDENTITY_AND_SAFETY_CONTRACT,
    render_tier0_system,
};
pub use dag::{
    ReadinessStatus, TaskEdgeRecord, TaskNodeRecord, can_reach, collect_subtree_nodes,
    critical_path_lengths, evaluate_node_readiness, is_graph_acyclic,
    select_ready_nodes_to_dispatch,
};
pub use decision::{
    DECISION_OPTIONS_SYSTEM_PROMPT, apply_derived_options, build_decision_options_prompt,
    build_fallback_decision_payload, compute_decision_content_hash, detect_external_write_option,
    format_needs_me_answer_note, format_qm_decision_answer, merge_notification_answer_metadata,
    parse_helium_derived_options, parse_quartermaster_decision_row,
    parse_quartermaster_task_decision,
};
pub use directives::{
    BackgroundWorkClassification, DirectiveError, MAX_CONTINUATIONS_PER_TURN,
    MAX_DIRECTIVES_PER_TURN, MAX_QM_ANSWER_TEXT_CHARS, ModelDirective, ParsedModelReply,
    QuartermasterAction, QuartermasterDecisionAnswerRequest, QuartermasterDecisionListRequest,
    QuartermasterDispatchRequest, QuartermasterNoteRequest, QuartermasterTaskRequest,
    QuartermasterTaskStatus, QuartermasterTasksRequest, StagedQuartermasterDispatch,
    classify_multi_step_background_request, is_qm_slash_command, parse_model_directives,
    parse_qm_slash_command, render_directive_protocol_block, strip_model_directives,
    validate_actor, validate_agent, validate_candidates, validate_decision_id, validate_limit,
    validate_model, validate_qm_text, validate_repo, validate_task_id, validate_ttl, validate_via,
};
pub use expiry::{
    AggregatedExpiryEvaluation, ExpiryModelVerdict, INBOX_EXPIRY_MODEL_CHECK_SYSTEM_PROMPT,
    INFERENCE_RULE_VERSION, aggregate_condition_evaluations, apply_expiry_to_decision_card,
    build_changed_head_refresh_prompt, build_expiry_model_check_prompt, canonical_github_pr_slug,
    compute_changed_state_hash, compute_eval_fingerprint, dropped_references_still_visible,
    evaluate_condition_against_observation, evaluate_deadline_condition,
    extract_explicit_conditions_from_metadata, extract_linear_references_from_text,
    infer_validity_conditions, normalize_linear_issue_key, parse_expiry_model_check_response,
    parse_github_pr_url, parse_linear_issue_url, should_suppress_auto_clear,
};
pub use fsm::{
    ApprovalFsm, FsmError, OutboxFsm, ToolCallFsm, TurnFsm, WorkerFsm,
    validate_approval_transition, validate_outbox_transition, validate_tool_transition,
    validate_turn_transition, validate_worker_transition,
};
pub use mailbox::{DualLaneMailbox, LaneItem, MailboxError};
pub use policy::{CapabilityGuard, CapabilityLeaseRecord, PolicyDecision, SecurityViolationInfo};
pub use proactive::{
    CronSchedule, MisfireDecision, ProactiveError, SentinelStage1Decision, SentinelWatermark,
    WakeBudgetGuard, compute_next_cadence_fire_ms, default_seed_cadences, default_seed_sentinels,
    deterministic_jitter_ms, evaluate_sentinel_stage1, next_quiet_hours_end_ms,
    reconcile_cadence_misfire, validate_cadence_spec,
};
pub use progressive::{
    AUTO_LOAD_MAX_SKILLS, CatalogToolEntry, PRE_MOUNT_MAX_TOKENS, PRE_MOUNT_MAX_TOOLS,
    ProgressiveLoadError, ProgressiveToolCatalog, ServerDirectoryEntry, SkillRegistry,
    TIER0_MAX_TOKENS, TIER0_SKILL_CATALOG_MAX_DESC_CHARS, compact_server_directory,
    default_allowed_server_set, render_stage0_directory_block,
};
pub use provenance::{DEFAULT_PROVENANCE_MAX_HOPS, compute_provenance_slice, is_root_trigger};
pub use roles::{
    AgentRole, CRITIC_SYSTEM_PROMPT, EXPLORER_SYSTEM_PROMPT, PLANNER_SYSTEM_PROMPT,
    WORKER_SYSTEM_PROMPT, compose_critic_prompt, compose_explorer_prompt, compose_planner_prompt,
    compose_worker_prompt, resolve_agent_role, role_system_prompt,
};
pub use system_prompt::{
    FileFingerprint, LoadedSystemPrompt, SystemPromptLoadState, SystemPromptMetadata,
    load_system_prompt, stat_file_fingerprint,
};
pub use title::{
    AUTO_TITLE_MAX_CHARS, AUTO_TITLE_MAX_WORDS, AUTO_TITLE_MIN_WORDS, AUTO_TITLE_SYSTEM_PROMPT,
    DEFAULT_THREAD_TITLE, MANUAL_TITLE_MAX_CHARS, build_auto_title_prompt,
    derive_fallback_title_snippet, sanitize_auto_thread_title, sanitize_manual_thread_title,
};
pub use wheel::{
    ExpiredTimer, L0_SLOTS, L1_SLOTS, L2_SLOTS, L3_SLOTS, TimerToken, TimingWheel,
    TimingWheelStats, WHEEL_TICK_MS,
};

use meridian_types::{
    ApprovalState, ArtifactId, ArtifactRecord, BudgetEnvelope, BudgetError, BudgetUsage, CallId,
    CapabilityClass, CapabilityMask, CasHash, CasPointerStub, CompactionId, CompactionNode,
    CriticVerdict, DEFAULT_ALLOWED_SERVERS, DeadLetterResolution, DecisionDeliveryMode,
    DecisionDeliveryRecord, DecisionDeliveryStatus, EdgeCondition, EventActor, EventEnvelope,
    EventId, EventPayload, FeedbackId, FeedbackRecord, FeedbackSignalKind, HarnessKind,
    KvCacheTelemetry, LeaseId, MAX_CRITIC_REVISIONS, MAX_WORKER_DEPTH, MessageId, ModelFamily,
    ModelTier, NodeId, NodeKind, NotificationId, NotificationTriageAction, NotificationTriageState,
    NotificationUrgency, OutboxIntentId, OutboxState, ReconcileOutcome, ReflectorProposalId,
    ReflectorProposalKind, ReflectorProposalRecord, ReflectorProposalStatus, SecurityLayer,
    ThreadId, ThreadTitleSource, TimestampMs, ToolState, TraceId, TurnId, TurnState, WorkerState,
    canonicalize_json_str, derive_idempotency_key, derive_notification_target,
    format_rfc3339_utc_ms, is_forbidden_server, is_high_risk_action, is_snooze_expired,
    normalize_server_name, parse_target_key,
};
use serde::{Deserialize, Serialize};
use smallvec::{SmallVec, smallvec};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

pub const DEFAULT_APPROVAL_TTL_MS: i64 = 24 * 60 * 60 * 1000;
pub const HIGH_RISK_APPROVAL_TTL_MS: i64 = 30 * 60 * 1000;
pub const DEFAULT_OUTBOX_LEASE_TTL_MS: i64 = 30_000;
pub const MAX_OUTBOX_ATTEMPTS: u32 = 4;

/// Deterministic SplitMix64 PRNG for zero-IO reproducible ULID generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed ^ 0x9E37_79B9_7F4A_7C15,
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn next_u128_80bit(&mut self) -> u128 {
        let hi = (self.next_u64() & 0xFFFF) as u128;
        let lo = self.next_u64() as u128;
        (hi << 64) | lo
    }

    pub fn next_event_id(&mut self, now_ms: TimestampMs) -> EventId {
        EventId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_thread_id(&mut self, now_ms: TimestampMs) -> ThreadId {
        ThreadId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_turn_id(&mut self, now_ms: TimestampMs) -> TurnId {
        TurnId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_trace_id(&mut self, now_ms: TimestampMs) -> TraceId {
        TraceId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_message_id(&mut self, now_ms: TimestampMs) -> MessageId {
        MessageId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_call_id(&mut self, now_ms: TimestampMs) -> CallId {
        CallId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_node_id(&mut self, now_ms: TimestampMs) -> NodeId {
        NodeId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_intent_id(&mut self, now_ms: TimestampMs) -> OutboxIntentId {
        OutboxIntentId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_lease_id(&mut self, now_ms: TimestampMs) -> LeaseId {
        LeaseId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_notification_id(&mut self, now_ms: TimestampMs) -> NotificationId {
        NotificationId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_compaction_id(&mut self, now_ms: TimestampMs) -> CompactionId {
        CompactionId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_artifact_id(&mut self, now_ms: TimestampMs) -> ArtifactId {
        ArtifactId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_feedback_id(&mut self, now_ms: TimestampMs) -> FeedbackId {
        FeedbackId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }

    pub fn next_reflector_proposal_id(&mut self, now_ms: TimestampMs) -> ReflectorProposalId {
        ReflectorProposalId::from_parts(now_ms.max(0) as u64, self.next_u128_80bit())
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KernelError {
    #[error("thread not found: {0}")]
    ThreadNotFound(ThreadId),
    #[error("turn not found: {0}")]
    TurnNotFound(TurnId),
    #[error("tool call not found: {0}")]
    ToolCallNotFound(CallId),
    #[error("outbox intent not found: {0}")]
    IntentNotFound(OutboxIntentId),
    #[error("task node not found: {0}")]
    NodeNotFound(NodeId),
    #[error("capability lease not found: {0}")]
    LeaseNotFound(LeaseId),
    #[error("reflector proposal not found: {0}")]
    ReflectorProposalNotFound(ReflectorProposalId),
    #[error("notification not found: {0}")]
    NotificationNotFound(NotificationId),
    #[error("thread {thread_id} already has active turn {active_turn_id}")]
    ThreadBusy {
        thread_id: ThreadId,
        active_turn_id: TurnId,
    },
    #[error("approval {intent_id} is not pending review (current state: {state:?})")]
    ApprovalNotPending {
        intent_id: OutboxIntentId,
        state: ApprovalState,
    },
    #[error("approval {intent_id} has expired")]
    ApprovalExpired { intent_id: OutboxIntentId },
    #[error(
        "stale draft for {intent_id}: expected rev {expected_revision} hash {expected_hash}, current rev {actual_revision} hash {actual_hash}"
    )]
    StaleDraft {
        intent_id: OutboxIntentId,
        expected_hash: CasHash,
        actual_hash: CasHash,
        expected_revision: u32,
        actual_revision: u32,
    },
    #[error("WebAuthn passkey step-up required for high-risk intent {intent_id}")]
    StepUpRequired {
        intent_id: OutboxIntentId,
        payload_blake3: CasHash,
        revision: u32,
    },
    #[error("work graph cycle detected when adding edge {from} -> {to}")]
    CycleDetected { from: NodeId, to: NodeId },
    #[error("speculative execution is strictly limited to read-only nodes")]
    SpeculativeWriteForbidden,
    #[error("critic family must differ from generator family ({family:?})")]
    SameFamilyCriticForbidden { family: ModelFamily },
    #[error("standing capability lease rejected by policy: {0}")]
    LeasePolicyForbidden(String),
    #[error("fsm error: {0}")]
    Fsm(#[from] FsmError),
    #[error("budget error: {0}")]
    Budget(#[from] BudgetError),
    #[error("causal violation: parent {parent} not strictly earlier than child {child}")]
    CausalViolation { parent: EventId, child: EventId },
    #[error("invalid JSON payload: {0}")]
    InvalidJson(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRecord {
    pub thread_id: ThreadId,
    pub title: String,
    #[serde(default)]
    pub title_source: ThreadTitleSource,
    pub default_tier: ModelTier,
    pub harness_kind: HarnessKind,
    pub external_conversation_id: Option<String>,
    pub mounted_tools: Vec<String>,
    #[serde(default)]
    pub mounted_skills: Vec<String>,
    pub active_turn_id: Option<TurnId>,
    pub last_stream_seq: u64,
    pub last_event_id: Option<EventId>,
    pub created_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
    pub archived: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnRecord {
    pub turn_id: TurnId,
    pub thread_id: ThreadId,
    pub trace_id: TraceId,
    pub state: TurnState,
    pub budget: BudgetEnvelope,
    pub usage: BudgetUsage,
    pub revision_count: u8,
    pub prefix_hash_t0: Option<CasHash>,
    pub prefix_hash_t1: Option<CasHash>,
    pub prefix_hash_t2: Option<CasHash>,
    pub user_prompt: String,
    pub steering_directives: Vec<String>,
    pub last_event_id: Option<EventId>,
    pub reason: Option<String>,
    #[serde(default)]
    pub backgrounded: bool,
    #[serde(default)]
    pub backgrounded_at_ms: Option<TimestampMs>,
    #[serde(default)]
    pub worker_pgid: Option<i64>,
    pub started_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRecord {
    pub message_id: MessageId,
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub role: String,
    pub content_text: String,
    pub content_cas_hash: Option<CasHash>,
    pub harness_kind: Option<HarnessKind>,
    pub model: Option<String>,
    pub stream_seq: u64,
    pub created_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallRecord {
    pub call_id: CallId,
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub server: String,
    pub tool_name: String,
    pub capability_class: CapabilityClass,
    pub state: ToolState,
    pub args_json: String,
    pub output_preview: Option<String>,
    pub output_cas_hash: Option<CasHash>,
    pub error_text: Option<String>,
    pub attempts: u32,
    pub started_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboxIntentRecord {
    pub intent_id: OutboxIntentId,
    pub idempotency_key_hex: String,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub call_id: Option<CallId>,
    pub origin_event_id: EventId,
    pub server: String,
    pub tool_name: String,
    pub revision: u32,
    pub payload_blake3: CasHash,
    pub payload_json: String,
    pub payload_cas_hash: CasHash,
    pub preview_json: String,
    pub preview_card_cas_hash: CasHash,
    pub high_risk: bool,
    pub approval_state: ApprovalState,
    pub outbox_state: OutboxState,
    pub stepup_verified: bool,
    pub lease_owner: Option<String>,
    pub lease_expires_at_ms: Option<TimestampMs>,
    pub retry_after_ms: Option<TimestampMs>,
    pub attempts: u32,
    pub remote_ref: Option<String>,
    pub last_error: Option<String>,
    pub expires_at_ms: TimestampMs,
    pub created_at_ms: TimestampMs,
    pub updated_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CriticVerdictRecord {
    pub event_id: EventId,
    pub turn_id: TurnId,
    pub node_id: Option<NodeId>,
    pub generator_family: ModelFamily,
    pub critic_family: ModelFamily,
    pub revision_round: u8,
    pub verdict: CriticVerdict,
    pub occurred_at_ms: TimestampMs,
}

fn default_occurrence_count() -> u32 {
    1
}

fn default_metadata_json() -> String {
    "{}".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationRecord {
    pub notification_id: NotificationId,
    pub urgency: NotificationUrgency,
    pub channel: String,
    pub title: String,
    pub body: String,
    pub route: Option<String>,
    pub dedup_key: String,
    pub status: String,
    pub created_at_ms: TimestampMs,
    #[serde(default)]
    pub triage_state: NotificationTriageState,
    #[serde(default)]
    pub snoozed_until: Option<String>,
    #[serde(default)]
    pub resolved_at: Option<String>,
    #[serde(default)]
    pub target_key: Option<String>,
    #[serde(default)]
    pub target_kind: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub watch_id: Option<String>,
    #[serde(default)]
    pub thread_id: Option<ThreadId>,
    #[serde(default = "default_occurrence_count")]
    pub occurrence_count: u32,
    #[serde(default)]
    pub last_seen_at: Option<String>,
    #[serde(default = "default_metadata_json")]
    pub metadata_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityViolationRecord {
    pub event_id: EventId,
    pub attempted_server: String,
    pub attempted_tool: String,
    pub rule: String,
    pub layer: SecurityLayer,
    pub occurred_at_ms: TimestampMs,
}

/// Complete deterministic operational state of the Meridian kernel.
/// Reconstructible 100% from the append-only SQLite event log via `Kernel::apply_event`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KernelState {
    pub next_global_seq: u64,
    pub intent_nonce: u64,
    pub threads: BTreeMap<ThreadId, ThreadRecord>,
    pub turns: BTreeMap<TurnId, TurnRecord>,
    pub messages: BTreeMap<ThreadId, Vec<MessageRecord>>,
    pub compaction_nodes: BTreeMap<ThreadId, Vec<CompactionNode>>,
    pub tool_calls: BTreeMap<CallId, ToolCallRecord>,
    pub outbox_intents: BTreeMap<OutboxIntentId, OutboxIntentRecord>,
    pub capability_leases: BTreeMap<LeaseId, CapabilityLeaseRecord>,
    pub task_nodes: BTreeMap<NodeId, TaskNodeRecord>,
    pub task_edges: BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
    pub critic_verdicts: Vec<CriticVerdictRecord>,
    pub notifications: Vec<NotificationRecord>,
    pub artifacts: BTreeMap<ArtifactId, ArtifactRecord>,
    pub feedback_signals: Vec<FeedbackRecord>,
    pub reflector_proposals: BTreeMap<ReflectorProposalId, ReflectorProposalRecord>,
    pub causal_seq: BTreeMap<EventId, u64>,
    pub security_violations: Vec<SecurityViolationRecord>,
    pub allowed_servers: BTreeSet<String>,
    pub read_only_mode: bool,
    pub rng: DeterministicRng,
    /// Transient in-memory context bundles carried from `SubmitUserMessage` into
    /// `ToolCallCompleted` continuations for the same active turn. Excluded from
    /// serialization and `canonical_hash()` so event-log replay remains bit-identical.
    #[serde(skip)]
    pub active_turn_contexts: BTreeMap<TurnId, TurnContextBundle>,
}

impl KernelState {
    pub fn new(seed: u64, allowed_servers: BTreeSet<String>, read_only_mode: bool) -> Self {
        Self {
            next_global_seq: 1,
            intent_nonce: 0,
            threads: BTreeMap::new(),
            turns: BTreeMap::new(),
            messages: BTreeMap::new(),
            compaction_nodes: BTreeMap::new(),
            tool_calls: BTreeMap::new(),
            outbox_intents: BTreeMap::new(),
            capability_leases: BTreeMap::new(),
            task_nodes: BTreeMap::new(),
            task_edges: BTreeMap::new(),
            critic_verdicts: Vec::new(),
            notifications: Vec::new(),
            artifacts: BTreeMap::new(),
            feedback_signals: Vec::new(),
            reflector_proposals: BTreeMap::new(),
            causal_seq: BTreeMap::new(),
            security_violations: Vec::new(),
            allowed_servers,
            read_only_mode,
            rng: DeterministicRng::new(seed),
            active_turn_contexts: BTreeMap::new(),
        }
    }

    pub fn with_defaults(seed: u64) -> Self {
        let allowed = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        Self::new(seed, allowed, false)
    }

    /// Computes a deterministic BLAKE3 digest over all operational projections (excluding RNG state).
    pub fn canonical_hash(&self) -> CasHash {
        #[derive(Serialize)]
        struct CanonicalSnapshot<'a> {
            next_global_seq: u64,
            intent_nonce: u64,
            threads: &'a BTreeMap<ThreadId, ThreadRecord>,
            turns: &'a BTreeMap<TurnId, TurnRecord>,
            messages: &'a BTreeMap<ThreadId, Vec<MessageRecord>>,
            compaction_nodes: &'a BTreeMap<ThreadId, Vec<CompactionNode>>,
            tool_calls: &'a BTreeMap<CallId, ToolCallRecord>,
            outbox_intents: &'a BTreeMap<OutboxIntentId, OutboxIntentRecord>,
            capability_leases: &'a BTreeMap<LeaseId, CapabilityLeaseRecord>,
            task_nodes: &'a BTreeMap<NodeId, TaskNodeRecord>,
            task_edges: Vec<&'a TaskEdgeRecord>,
            critic_verdicts: &'a [CriticVerdictRecord],
            notifications: &'a [NotificationRecord],
            artifacts: &'a BTreeMap<ArtifactId, ArtifactRecord>,
            feedback_signals: &'a [FeedbackRecord],
            reflector_proposals: &'a BTreeMap<ReflectorProposalId, ReflectorProposalRecord>,
            security_violations: &'a [SecurityViolationRecord],
        }
        let snap = CanonicalSnapshot {
            next_global_seq: self.next_global_seq,
            intent_nonce: self.intent_nonce,
            threads: &self.threads,
            turns: &self.turns,
            messages: &self.messages,
            compaction_nodes: &self.compaction_nodes,
            tool_calls: &self.tool_calls,
            outbox_intents: &self.outbox_intents,
            capability_leases: &self.capability_leases,
            task_nodes: &self.task_nodes,
            task_edges: self.task_edges.values().collect(),
            critic_verdicts: &self.critic_verdicts,
            notifications: &self.notifications,
            artifacts: &self.artifacts,
            feedback_signals: &self.feedback_signals,
            reflector_proposals: &self.reflector_proposals,
            security_violations: &self.security_violations,
        };
        let bytes =
            serde_json::to_vec(&snap).expect("canonical snapshot serialization cannot fail");
        CasHash::from_bytes(&bytes)
    }
}

/// Declarative node spec for atomic `CreateWorkGraph` batch creation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkGraphNodeSpec {
    pub key: String,
    pub parent_key: Option<String>,
    pub priority: u8,
    pub group_id: Option<String>,
    pub node_kind: NodeKind,
    pub speculative: bool,
    pub require_verification: bool,
    pub budget_lease: BudgetEnvelope,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkGraphEdgeSpec {
    pub from_key: String,
    pub to_key: String,
    pub condition: EdgeCondition,
}

/// Pre-fetched deterministic context bundle supplied by the outer I/O shell on a live turn.
/// Keeps `Kernel::step` 100% Sans-IO deterministic while ensuring pinned profile claims,
/// bi-temporal memory snippets, mounted tool JSON schemas, and loaded skill docs flow into
/// the exact prompt dispatched to the harness and recorded in CAS / telemetry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnContextBundle {
    #[serde(default)]
    pub operator_instructions: Option<String>,
    #[serde(default)]
    pub skill_catalog_block: Option<String>,
    #[serde(default)]
    pub auto_load_skills: Vec<String>,
    #[serde(default)]
    pub pinned_profile_claims: Vec<String>,
    #[serde(default)]
    pub mounted_tool_schemas: Option<String>,
    #[serde(default)]
    pub loaded_skill_docs: Option<String>,
    #[serde(default)]
    pub retrieved_memory_snippets: Vec<String>,
    #[serde(default)]
    pub active_work_summary: Option<String>,
    #[serde(default)]
    pub context_budget: Option<ContextBudgetConfig>,
    #[serde(default)]
    pub prev_prefix_checkpoint: Option<PrefixCacheCheckpoint>,
}

#[derive(Debug, Clone)]
pub enum KernelInput {
    CreateThread {
        title: String,
        default_tier: ModelTier,
        harness_kind: HarnessKind,
    },
    /// Manually renames a thread and records provenance as `ThreadTitleSource::User` so
    /// asynchronous Helium auto-titling never overwrites it.
    RenameThread {
        thread_id: ThreadId,
        title: String,
    },
    /// Applies an asynchronously generated Helium thread title ONLY if the thread is still
    /// default-titled or holding the exact expected auto-derived fallback snippet.
    ApplyAutoThreadTitle {
        thread_id: ThreadId,
        title: String,
        expected_title: String,
    },
    ArchiveThread {
        thread_id: ThreadId,
    },
    LinkExternalConversation {
        thread_id: ThreadId,
        harness_kind: HarnessKind,
        external_conversation_id: String,
    },
    SubmitUserMessage {
        thread_id: ThreadId,
        text: String,
        attachment_hashes: Vec<CasHash>,
        budget: BudgetEnvelope,
        device_id: String,
        harness_override: Option<HarnessKind>,
        context: TurnContextBundle,
    },
    /// Starts a user turn directly in `Running` state without emitting `Effect::RunHarnessStep`
    /// (used for deterministic slash commands like `/qm` that execute via a local bridge).
    StartDirectTurn {
        thread_id: ThreadId,
        text: String,
        budget: BudgetEnvelope,
        device_id: String,
    },
    /// Records a completed or failed local bridge tool call (e.g. Quartermaster) on an active
    /// turn, enforcing tool-call budget limits and emitting provenance events.
    RecordBridgeToolCall {
        thread_id: ThreadId,
        turn_id: TurnId,
        server: String,
        tool: String,
        cap: CapabilityClass,
        args_json: String,
        succeeded: bool,
        output_preview: Option<String>,
        output_cas_hash: Option<CasHash>,
        error: Option<String>,
    },
    SteerTurn {
        thread_id: ThreadId,
        turn_id: TurnId,
        directive: String,
        preemptive: bool,
    },
    CancelTurn {
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
    },
    /// Promotes an active turn to background execution and posts a visible in-thread status notice.
    PromoteTurnToBackground {
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
        notice_text: String,
    },
    /// Links an active turn's spawned harness process group ID so crash recovery can reap orphans.
    LinkTurnProcess {
        thread_id: ThreadId,
        turn_id: TurnId,
        pgid: i64,
    },
    /// Records an inline system status notice (role = "system") attached to a specific turn.
    RecordTurnSystemNotice {
        thread_id: ThreadId,
        turn_id: TurnId,
        text: String,
        notice_kind: String,
    },
    RequestToolCall {
        thread_id: ThreadId,
        turn_id: TurnId,
        server: String,
        tool: String,
        cap: CapabilityClass,
        args_json: String,
    },
    ToolCallCompleted {
        thread_id: ThreadId,
        turn_id: TurnId,
        call_id: CallId,
        output_preview: String,
        output_cas_hash: Option<CasHash>,
        continue_turn: bool,
    },
    ToolCallFailed {
        thread_id: ThreadId,
        turn_id: TurnId,
        call_id: CallId,
        error: String,
        retryable: bool,
    },
    LlmStepFinished {
        thread_id: ThreadId,
        turn_id: TurnId,
        harness: HarnessKind,
        model: String,
        response_text: String,
        response_cas_hash: CasHash,
        input_tokens: u64,
        cached_input_tokens: u64,
        output_tokens: u64,
        cost_microdollars: u64,
        needs_continuation: bool,
    },
    LlmStepFailed {
        thread_id: ThreadId,
        turn_id: TurnId,
        error: String,
    },
    // =========================================================================
    // Sprint 2: Approvals, Outbox FSM & Standing Capability Leases
    // =========================================================================
    StageOutboxIntent {
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        call_id: Option<CallId>,
        server: String,
        tool: String,
        args_json: String,
        ttl_ms: Option<i64>,
    },
    /// Stages an OutboxIntent with an optional thread association and no turn binding
    /// (used by direct HTTP bridge endpoints and turn-completing staged dispatches).
    StageDetachedOutboxIntent {
        thread_id: Option<ThreadId>,
        server: String,
        tool: String,
        args_json: String,
        ttl_ms: Option<i64>,
    },
    EditApprovalDraft {
        intent_id: OutboxIntentId,
        new_args_json: String,
        note: Option<String>,
    },
    ApproveIntent {
        intent_id: OutboxIntentId,
        expected_payload_blake3: CasHash,
        expected_revision: u32,
        stepup_verified: bool,
        note: Option<String>,
    },
    RejectIntent {
        intent_id: OutboxIntentId,
        reason: Option<String>,
    },
    ExpireApprovals,
    ClaimOutboxLease {
        intent_id: OutboxIntentId,
        lease_owner: String,
        lease_ttl_ms: i64,
    },
    OutboxDispatchStarted {
        intent_id: OutboxIntentId,
        lease_owner: String,
    },
    OutboxConfirmed {
        intent_id: OutboxIntentId,
        remote_ref: Option<String>,
        output_preview: Option<String>,
        output_cas_hash: Option<CasHash>,
    },
    OutboxTransientFailure {
        intent_id: OutboxIntentId,
        error: String,
        supports_idempotency_key: bool,
        backoff_ms: i64,
    },
    OutboxUncertain {
        intent_id: OutboxIntentId,
        reason: String,
    },
    ClaimReconcileLease {
        intent_id: OutboxIntentId,
        lease_owner: String,
        lease_ttl_ms: i64,
    },
    OutboxReconcileResult {
        intent_id: OutboxIntentId,
        outcome: ReconcileOutcome,
        lease_owner: String,
        lease_ttl_ms: i64,
    },
    OutboxCompensationResult {
        intent_id: OutboxIntentId,
        succeeded: bool,
        error: Option<String>,
    },
    ResolveDeadLettered {
        intent_id: OutboxIntentId,
        resolution: DeadLetterResolution,
    },
    GrantCapabilityLease {
        server: String,
        tool_pattern: String,
        scope_json: String,
        max_uses: u32,
        expires_at_ms: TimestampMs,
        stepup_verified: bool,
    },
    RevokeCapabilityLease {
        lease_id: LeaseId,
    },
    PanicFreezeAllLeases,
    // =========================================================================
    // Sprint 2: Dynamic Task DAG, Isolated Workers & Cross-Family Critic
    // =========================================================================
    CreateWorkGraph {
        thread_id: ThreadId,
        turn_id: TurnId,
        nodes: Vec<WorkGraphNodeSpec>,
        edges: Vec<WorkGraphEdgeSpec>,
    },
    AddWorkGraphNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        parent_node_id: Option<NodeId>,
        priority: u8,
        group_id: Option<String>,
        node_kind: NodeKind,
        speculative: bool,
        require_verification: bool,
        budget_lease: BudgetEnvelope,
    },
    AddWorkGraphEdge {
        thread_id: ThreadId,
        turn_id: TurnId,
        from: NodeId,
        to: NodeId,
        condition: EdgeCondition,
    },
    DispatchWorkGraph {
        thread_id: ThreadId,
        turn_id: TurnId,
    },
    WorkerProcessStarted {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        worker_epoch: String,
        worker_pgid: Option<i64>,
    },
    WorkerNodeCompleted {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        output_preview: String,
        output_cas_hash: Option<CasHash>,
        budget_spent: BudgetUsage,
        generator_family: ModelFamily,
    },
    WorkerNodeFailed {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        error: String,
        timed_out: bool,
        budget_spent: BudgetUsage,
    },
    PromoteSpeculativeNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
    },
    CancelWorkGraphNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        reason: String,
    },
    SteerWorkGraphNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        directive: String,
    },
    SubmitCriticVerdict {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: Option<NodeId>,
        generator_family: ModelFamily,
        critic_family: ModelFamily,
        verdict: CriticVerdict,
    },
    RecordNotification {
        urgency: NotificationUrgency,
        channel: String,
        title: String,
        body: String,
        route: Option<String>,
        dedup_key: String,
        status: String,
        target_key: Option<String>,
        target_kind: Option<String>,
        target_id: Option<String>,
        watch_id: Option<String>,
        metadata_json: Option<String>,
        initial_triage_state: Option<NotificationTriageState>,
    },
    TriageNotification {
        notification_id: NotificationId,
        action: NotificationTriageAction,
        snoozed_until: Option<String>,
    },
    LinkNotificationThread {
        notification_id: NotificationId,
        thread_id: ThreadId,
    },
    ReconcileNotifications {
        target_key: Option<String>,
        watch_id: Option<String>,
    },
    RecordNotificationAnswer {
        notification_id: NotificationId,
        delivery_mode: DecisionDeliveryMode,
        delivery_status: DecisionDeliveryStatus,
        target_ref: Option<String>,
        selected_option_id: Option<String>,
        selected_option_label: Option<String>,
        answer_text: Option<String>,
        error: Option<String>,
    },
    AppendThreadNotice {
        thread_id: ThreadId,
        text: String,
        model: String,
    },
    RecordSecurityViolation {
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        server: String,
        tool: String,
        rule: String,
        layer: SecurityLayer,
    },
    CheckBudgetWallClock {
        thread_id: ThreadId,
        turn_id: TurnId,
    },
    // =========================================================================
    // Sprint 3: Lossless Compaction, Progressive Tools/Skills & Audit Events
    // =========================================================================
    MountThreadTools {
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        tool_ids: Vec<String>,
        reason: String,
    },
    LoadThreadSkill {
        thread_id: ThreadId,
        turn_id: Option<TurnId>,
        skill_id: String,
        reason: Option<String>,
    },
    CompactThreadContext {
        thread_id: ThreadId,
        force: bool,
        policy: Option<CompactionPolicy>,
        precomputed_summary: Option<PrecomputedCompactionSummary>,
    },
    RecordSprint3Event {
        thread_id: Option<ThreadId>,
        actor: EventActor,
        payload: EventPayload,
    },
    // =========================================================================
    // Sprint 4: Rich Artifacts, Feedback Signals & Weekly Reflector Proposals
    // =========================================================================
    PublishArtifact {
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        title: String,
        media_type: String,
        card_kind: Option<String>,
        cas_hash: CasHash,
        raw_bytes: u64,
        metadata_json: String,
        content_bytes: Option<Vec<u8>>,
    },
    RecordFeedback {
        thread_id: Option<ThreadId>,
        turn_id: Option<TurnId>,
        target_event_id: Option<EventId>,
        target_id: String,
        signal: FeedbackSignalKind,
        tag: Option<String>,
        note: Option<String>,
    },
    StageReflectorProposal {
        kind: ReflectorProposalKind,
        title: String,
        summary: String,
        target_skill_id: Option<String>,
        skill_diff_text: Option<String>,
        diff_cas_hash: Option<CasHash>,
        eval_case_json: Option<String>,
        eval_case_cas_hash: Option<CasHash>,
        source_feedback_ids: Vec<String>,
        baseline_pass_bps: u16,
        candidate_pass_bps: u16,
        sandbox_verified: bool,
    },
    DecideReflectorProposal {
        proposal_id: ReflectorProposalId,
        approved: bool,
        note: Option<String>,
    },
    CrashRecover,
}

/// Pure effects emitted by the kernel for the outer async I/O shell to execute.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    RunHarnessStep {
        thread_id: ThreadId,
        turn_id: TurnId,
        harness: HarnessKind,
        tier: ModelTier,
        external_conversation_id: Option<String>,
        compiled_prompt: String,
        tier0_system: String,
        user_message: String,
        planned_auto_skills: Vec<String>,
        prefix_hash_t0: CasHash,
        prefix_hash_t1: CasHash,
        prefix_hash_t2: CasHash,
        prompt_cas_hash: CasHash,
        telemetry: KvCacheTelemetry,
        prefix_checkpoint: PrefixCacheCheckpoint,
    },
    CancelScope {
        thread_id: ThreadId,
        turn_id: TurnId,
        reason: String,
    },
    ExecuteMcpTool {
        thread_id: ThreadId,
        turn_id: TurnId,
        call_id: CallId,
        server: String,
        tool: String,
        args_json: String,
    },
    PersistCasBlob {
        hash: CasHash,
        media_type: String,
        bytes: Vec<u8>,
    },
    DispatchOutbox {
        intent_id: OutboxIntentId,
    },
    ExecuteOutboxIntent {
        intent_id: OutboxIntentId,
        idempotency_key_hex: String,
        server: String,
        tool: String,
        payload_json: String,
        payload_blake3: CasHash,
        lease_owner: String,
    },
    ScheduleOutboxReconcile {
        intent_id: OutboxIntentId,
    },
    ReconcileOutboxIntent {
        intent_id: OutboxIntentId,
        idempotency_key_hex: String,
        server: String,
        tool: String,
        payload_json: String,
        created_at_ms: TimestampMs,
    },
    SpawnWorkerNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        depth: u8,
        node_kind: NodeKind,
        speculative: bool,
        budget_lease: BudgetEnvelope,
        steering_directives: Vec<String>,
    },
    CancelWorkerNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        worker_pgid: Option<i64>,
        reason: String,
    },
    SteerWorkerNode {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: NodeId,
        directive: String,
    },
    RunCritic {
        thread_id: ThreadId,
        turn_id: TurnId,
        node_id: Option<NodeId>,
        generator_family: ModelFamily,
        critic_family: ModelFamily,
        revision_round: u8,
        objective: String,
        output_preview: String,
    },
    Notify {
        urgency: NotificationUrgency,
        title: String,
        body: String,
        route: Option<String>,
        dedup_key: String,
        urgent: bool,
    },
}

#[derive(Debug, Clone, Default)]
pub struct StepOutcome {
    pub events: Vec<EventEnvelope>,
    pub effects: Vec<Effect>,
}

/// Pure deterministic Sans-IO Kernel.
pub struct Kernel;

impl Kernel {
    /// Pure state transition function: `Kernel::step(state, input, now) -> events + effects`.
    pub fn step(
        state: &mut KernelState,
        input: KernelInput,
        now_ms: TimestampMs,
    ) -> Result<StepOutcome, KernelError> {
        let mut out = StepOutcome::default();

        match input {
            KernelInput::CreateThread {
                title,
                default_tier,
                harness_kind,
            } => {
                let clean_title = if title.trim().is_empty() {
                    DEFAULT_THREAD_TITLE.to_string()
                } else {
                    title.trim().to_string()
                };
                let thread_id = state.rng.next_thread_id(now_ms);
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::System,
                    EventPayload::ThreadCreated {
                        title: clean_title,
                        default_tier,
                        harness_kind,
                    },
                )?;
            }

            KernelInput::RenameThread { thread_id, title } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let clean_title =
                    sanitize_manual_thread_title(&title).map_err(KernelError::InvalidInput)?;
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents = thread.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "user".to_string(),
                    },
                    EventPayload::ThreadTitleUpdated {
                        title: clean_title,
                        source: ThreadTitleSource::User,
                    },
                )?;
            }

            KernelInput::ApplyAutoThreadTitle {
                thread_id,
                title,
                expected_title,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                if thread.archived || !thread.title_source.allows_auto_title() {
                    return Ok(out);
                }
                if thread.title != expected_title && thread.title != DEFAULT_THREAD_TITLE {
                    return Ok(out);
                }
                let Some(clean_title) = sanitize_auto_thread_title(&title) else {
                    return Ok(out);
                };
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents = thread.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::Proactive {
                        source_id: "helium_auto_title".to_string(),
                    },
                    EventPayload::ThreadTitleUpdated {
                        title: clean_title,
                        source: ThreadTitleSource::AutoHelium,
                    },
                )?;
            }

            KernelInput::ArchiveThread { thread_id } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?;
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents = thread.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::System,
                    EventPayload::ThreadArchived { thread_id },
                )?;
            }

            KernelInput::LinkExternalConversation {
                thread_id,
                harness_kind,
                external_conversation_id,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?;
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents = thread.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::System,
                    EventPayload::ThreadExternalConversationLinked {
                        harness_kind,
                        external_conversation_id,
                    },
                )?;
            }

            KernelInput::SubmitUserMessage {
                thread_id,
                text,
                attachment_hashes,
                budget,
                device_id,
                harness_override,
                context,
            } => {
                if text.trim().is_empty() && attachment_hashes.is_empty() {
                    return Err(KernelError::InvalidInput(
                        "user message text cannot be empty".to_string(),
                    ));
                }
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                if let Some(active) = thread.active_turn_id {
                    return Err(KernelError::ThreadBusy {
                        thread_id,
                        active_turn_id: active,
                    });
                }

                let turn_id = state.rng.next_turn_id(now_ms);
                let trace_id = state.rng.next_trace_id(now_ms);
                let message_id = state.rng.next_message_id(now_ms);
                let initial_parents: SmallVec<[EventId; 2]> =
                    thread.last_event_id.into_iter().collect();

                let fsm_queued = TurnFsm::new(turn_id);

                let msg_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    initial_parents,
                    now_ms,
                    EventActor::User { device_id },
                    EventPayload::UserMessageReceived {
                        turn_id,
                        message_id,
                        text: text.clone(),
                        attachment_hashes,
                        budget,
                    },
                )?;

                let last_evt = msg_evt;
                let planned_auto_skills: Vec<String> = context
                    .auto_load_skills
                    .iter()
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .collect();
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let mut effective_loaded_skills = thread.mounted_skills.clone();
                for sid in &planned_auto_skills {
                    if !effective_loaded_skills.iter().any(|s| s == sid) {
                        effective_loaded_skills.push(sid.clone());
                    }
                }

                let fsm_planning = fsm_queued.dispatch();
                let plan_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    smallvec![last_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: TurnState::Queued,
                        to: TurnState::Planning,
                        reason: Some("dispatch_turn".to_string()),
                    },
                )?;

                let latest_compaction = state
                    .compaction_nodes
                    .get(&thread_id)
                    .and_then(|nodes| nodes.last())
                    .cloned();
                let compacted_up_to = latest_compaction
                    .as_ref()
                    .map(|c| c.span_end_seq)
                    .unwrap_or(0);

                let history: Vec<HistoryEntry> = state
                    .messages
                    .get(&thread_id)
                    .map(|msgs| {
                        msgs.iter()
                            .filter(|m| {
                                m.message_id != message_id
                                    && m.stream_seq > compacted_up_to
                                    && m.role != "system"
                            })
                            .map(|m| HistoryEntry {
                                role: m.role.clone(),
                                content: m.content_text.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                let ctx_req = ContextBuildRequest {
                    allowed_servers: &state.allowed_servers,
                    operator_instructions: context.operator_instructions.as_deref(),
                    skill_catalog_block: context.skill_catalog_block.as_deref(),
                    pinned_profile_claims: &context.pinned_profile_claims,
                    mounted_tools: &thread.mounted_tools,
                    mounted_tool_schemas: context.mounted_tool_schemas.as_deref(),
                    loaded_skills: &effective_loaded_skills,
                    loaded_skill_docs: context.loaded_skill_docs.as_deref(),
                    latest_compaction: latest_compaction.as_ref(),
                    history: &history,
                    retrieved_memory_snippets: &context.retrieved_memory_snippets,
                    active_work_summary: context.active_work_summary.as_deref(),
                    steers: &[],
                    current_user_message: &text,
                    now_ms,
                    budget: context.context_budget.unwrap_or_default(),
                };
                let compiled = MerkleContextBuilder::build_v3(
                    &ctx_req,
                    context.prev_prefix_checkpoint.as_ref(),
                );
                let prefix_checkpoint = PrefixCacheCheckpoint::from_compiled(&compiled);

                // Carry live turn context forward for any ToolCallCompleted continuation step
                // on this turn so post-tool synthesis sees pinned profile, retrieved memory,
                // mounted tool schemas, loaded skill docs, and the latest prefix checkpoint.
                let mut carried_ctx = context;
                carried_ctx.prev_prefix_checkpoint = Some(prefix_checkpoint.clone());
                state.active_turn_contexts.insert(turn_id, carried_ctx);

                out.effects.push(Effect::PersistCasBlob {
                    hash: compiled.prompt_cas_hash,
                    media_type: "text/plain; charset=utf-8".to_string(),
                    bytes: compiled.full_prompt.as_bytes().to_vec(),
                });

                let ctx_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    smallvec![plan_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ContextCompiled {
                        turn_id,
                        prefix_hash_t0: compiled.prefix_hash_t0,
                        prefix_hash_t1: compiled.prefix_hash_t1,
                        prefix_hash_t2: compiled.prefix_hash_t2,
                        prompt_cas_hash: compiled.prompt_cas_hash,
                        mounted_tools: thread.mounted_tools.clone(),
                    },
                )?;

                let _fsm_running = fsm_planning.plan_ready();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    smallvec![ctx_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: TurnState::Planning,
                        to: TurnState::Running,
                        reason: Some("plan_ready".to_string()),
                    },
                )?;

                let harness = harness_override.unwrap_or(thread.harness_kind);
                out.effects.push(Effect::RunHarnessStep {
                    thread_id,
                    turn_id,
                    harness,
                    tier: thread.default_tier,
                    external_conversation_id: thread.external_conversation_id,
                    compiled_prompt: compiled.full_prompt,
                    tier0_system: compiled.tier0_system,
                    user_message: text,
                    planned_auto_skills,
                    prefix_hash_t0: compiled.prefix_hash_t0,
                    prefix_hash_t1: compiled.prefix_hash_t1,
                    prefix_hash_t2: compiled.prefix_hash_t2,
                    prompt_cas_hash: compiled.prompt_cas_hash,
                    telemetry: compiled.telemetry,
                    prefix_checkpoint,
                });
            }

            KernelInput::StartDirectTurn {
                thread_id,
                text,
                budget,
                device_id,
            } => {
                if text.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "user message text cannot be empty".to_string(),
                    ));
                }
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                if let Some(active) = thread.active_turn_id {
                    return Err(KernelError::ThreadBusy {
                        thread_id,
                        active_turn_id: active,
                    });
                }

                let turn_id = state.rng.next_turn_id(now_ms);
                let trace_id = state.rng.next_trace_id(now_ms);
                let message_id = state.rng.next_message_id(now_ms);
                let initial_parents: SmallVec<[EventId; 2]> =
                    thread.last_event_id.into_iter().collect();

                let fsm_queued = TurnFsm::new(turn_id);
                let msg_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    initial_parents,
                    now_ms,
                    EventActor::User { device_id },
                    EventPayload::UserMessageReceived {
                        turn_id,
                        message_id,
                        text,
                        attachment_hashes: Vec::new(),
                        budget,
                    },
                )?;
                let fsm_planning = fsm_queued.dispatch();
                let plan_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    smallvec![msg_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: TurnState::Queued,
                        to: TurnState::Planning,
                        reason: Some("direct_bridge_turn".to_string()),
                    },
                )?;
                let _fsm_running = fsm_planning.plan_ready();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    smallvec![plan_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: TurnState::Planning,
                        to: TurnState::Running,
                        reason: Some("direct_bridge_ready".to_string()),
                    },
                )?;
            }

            KernelInput::RecordBridgeToolCall {
                thread_id,
                turn_id,
                server,
                tool,
                cap,
                args_json,
                succeeded,
                output_preview,
                output_cas_hash,
                error,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id || turn.state.is_terminal() {
                    return Ok(out);
                }
                let elapsed = now_ms.saturating_sub(turn.started_at_ms).max(0) as u64;
                let mut projected_usage = turn.usage;
                projected_usage.elapsed_wall_clock_ms =
                    projected_usage.elapsed_wall_clock_ms.max(elapsed);
                if let Err(budget_err) = projected_usage
                    .check_within(&turn.budget)
                    .and_then(|_| projected_usage.reserve_tool_call(&turn.budget))
                {
                    return Err(KernelError::Budget(budget_err));
                }

                let call_id = state.rng.next_call_id(now_ms);
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let req_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallRequested {
                        turn_id,
                        call_id,
                        server: server.clone(),
                        tool: tool.clone(),
                        cap,
                        args_json,
                    },
                )?;
                let disp_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    smallvec![req_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallTransition {
                        turn_id,
                        call_id,
                        server: server.clone(),
                        tool: tool.clone(),
                        cap,
                        from: ToolState::PendingPolicy,
                        to: ToolState::Dispatched,
                        output_preview: None,
                        output_cas_hash: None,
                        error: None,
                    },
                )?;
                let final_state = if succeeded {
                    ToolState::Succeeded
                } else {
                    ToolState::Failed
                };
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    smallvec![disp_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallTransition {
                        turn_id,
                        call_id,
                        server,
                        tool,
                        cap,
                        from: ToolState::Dispatched,
                        to: final_state,
                        output_preview,
                        output_cas_hash,
                        error,
                    },
                )?;
            }

            KernelInput::SteerTurn {
                thread_id,
                turn_id,
                directive,
                preemptive,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id || turn.state.is_terminal() {
                    return Err(KernelError::Fsm(FsmError::IllegalTurnTransition {
                        from: turn.state,
                        to: if preemptive {
                            TurnState::Interrupted
                        } else {
                            TurnState::Steering
                        },
                    }));
                }

                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let steer_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "control".to_string(),
                    },
                    EventPayload::SteeringInjected {
                        turn_id,
                        directive: directive.clone(),
                        preemptive,
                    },
                )?;

                if preemptive {
                    cancel_active_tools(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        steer_evt,
                        now_ms,
                        "preemptive_steer",
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        steer_evt,
                        now_ms,
                        "preemptive_steer",
                    )?;
                    cancel_active_nodes_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        steer_evt,
                        now_ms,
                        "preemptive_steer",
                    )?;
                    let cur_turn_state = state.turns[&turn_id].state;
                    if !cur_turn_state.is_terminal() {
                        emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![steer_evt],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::TurnStateChanged {
                                turn_id,
                                from: cur_turn_state,
                                to: TurnState::Interrupted,
                                reason: Some(format!("preemptive_steer: {directive}")),
                            },
                        )?;
                    }
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason: "preemptive_steer".to_string(),
                    });
                } else {
                    let prev_state = turn.state;
                    if matches!(prev_state, TurnState::Running | TurnState::WaitingWorkers) {
                        let s1 = emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![steer_evt],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::TurnStateChanged {
                                turn_id,
                                from: prev_state,
                                to: TurnState::Steering,
                                reason: Some("steer_soft".to_string()),
                            },
                        )?;
                        emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![s1],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::TurnStateChanged {
                                turn_id,
                                from: TurnState::Steering,
                                to: prev_state,
                                reason: Some("steer_incorporated".to_string()),
                            },
                        )?;
                    }
                    // Propagate soft steer to active workers in this turn
                    let active_nodes: Vec<NodeId> = state
                        .task_nodes
                        .values()
                        .filter(|n| n.turn_id == turn_id && n.is_active_execution())
                        .map(|n| n.node_id)
                        .collect();
                    for nid in active_nodes {
                        emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![steer_evt],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::WorkGraphNodeSteered {
                                turn_id,
                                node_id: nid,
                                directive: directive.clone(),
                            },
                        )?;
                        out.effects.push(Effect::SteerWorkerNode {
                            thread_id,
                            turn_id,
                            node_id: nid,
                            directive: directive.clone(),
                        });
                    }
                }
            }

            KernelInput::CancelTurn {
                thread_id,
                turn_id,
                reason,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id {
                    return Err(KernelError::TurnNotFound(turn_id));
                }
                if turn.state.is_terminal() {
                    return Ok(out);
                }
                validate_turn_transition(turn.state, TurnState::Interrupted)?;
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let cancel_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: turn.state,
                        to: TurnState::Interrupted,
                        reason: Some(reason.clone()),
                    },
                )?;
                cancel_active_tools(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    cancel_evt,
                    now_ms,
                    &reason,
                )?;
                supersede_pending_approvals_for_turn(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    cancel_evt,
                    now_ms,
                    &reason,
                )?;
                cancel_active_nodes_for_turn(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    cancel_evt,
                    now_ms,
                    &reason,
                )?;
                if turn.backgrounded {
                    let notice_id = state.rng.next_message_id(now_ms);
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![cancel_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::SystemNoticeRecorded {
                            turn_id,
                            message_id: notice_id,
                            text: format!("Background turn cancelled ({reason})."),
                            notice_kind: "background_cancelled".to_string(),
                        },
                    )?;
                }
                out.effects.push(Effect::CancelScope {
                    thread_id,
                    turn_id,
                    reason,
                });
            }

            KernelInput::PromoteTurnToBackground {
                thread_id,
                turn_id,
                reason,
                notice_text,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id || turn.state.is_terminal() || turn.backgrounded {
                    return Ok(out);
                }
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let bg_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnBackgrounded { turn_id, reason },
                )?;
                if !notice_text.trim().is_empty() {
                    let message_id = state.rng.next_message_id(now_ms);
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![bg_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::SystemNoticeRecorded {
                            turn_id,
                            message_id,
                            text: notice_text,
                            notice_kind: "background_promoted".to_string(),
                        },
                    )?;
                }
            }

            KernelInput::LinkTurnProcess {
                thread_id,
                turn_id,
                pgid,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id || turn.state.is_terminal() || pgid <= 0 {
                    return Ok(out);
                }
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnProcessLinked { turn_id, pgid },
                )?;
            }

            KernelInput::RecordTurnSystemNotice {
                thread_id,
                turn_id,
                text,
                notice_kind,
            } => {
                if text.trim().is_empty() {
                    return Ok(out);
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id {
                    return Err(KernelError::TurnNotFound(turn_id));
                }
                let parents: SmallVec<[EventId; 2]> = turn
                    .last_event_id
                    .or_else(|| state.threads.get(&thread_id).and_then(|t| t.last_event_id))
                    .into_iter()
                    .collect();
                let message_id = state.rng.next_message_id(now_ms);
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::System,
                    EventPayload::SystemNoticeRecorded {
                        turn_id,
                        message_id,
                        text,
                        notice_kind,
                    },
                )?;
            }

            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server,
                tool,
                cap,
                args_json,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.thread_id != thread_id || turn.state.is_terminal() {
                    return Err(KernelError::Fsm(FsmError::IllegalTurnTransition {
                        from: turn.state,
                        to: TurnState::Running,
                    }));
                }

                let elapsed = now_ms.saturating_sub(turn.started_at_ms).max(0) as u64;
                let mut projected_usage = turn.usage;
                projected_usage.elapsed_wall_clock_ms =
                    projected_usage.elapsed_wall_clock_ms.max(elapsed);

                if let Err(budget_err) = projected_usage
                    .check_within(&turn.budget)
                    .and_then(|_| projected_usage.reserve_tool_call(&turn.budget))
                {
                    let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                    let reason = budget_err.to_string();
                    let exh_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: turn.state,
                            to: TurnState::BudgetExhausted,
                            reason: Some(reason.clone()),
                        },
                    )?;
                    cancel_active_tools(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    cancel_active_nodes_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason,
                    });
                    return Ok(out);
                }

                let call_id = state.rng.next_call_id(now_ms);
                let tool_fsm = ToolCallFsm::new(call_id);
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();

                let req_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallRequested {
                        turn_id,
                        call_id,
                        server: server.clone(),
                        tool: tool.clone(),
                        cap,
                        args_json: args_json.clone(),
                    },
                )?;

                let guard =
                    CapabilityGuard::new(state.allowed_servers.clone(), state.read_only_mode);
                match guard.check_tool_call(&server, &tool, cap) {
                    PolicyDecision::Allow => {
                        let _dispatched = tool_fsm.dispatch();
                        emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![req_evt],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::ToolCallTransition {
                                turn_id,
                                call_id,
                                server: server.clone(),
                                tool: tool.clone(),
                                cap,
                                from: ToolState::PendingPolicy,
                                to: ToolState::Dispatched,
                                output_preview: None,
                                output_cas_hash: None,
                                error: None,
                            },
                        )?;
                        out.effects.push(Effect::ExecuteMcpTool {
                            thread_id,
                            turn_id,
                            call_id,
                            server,
                            tool,
                            args_json,
                        });
                    }
                    PolicyDecision::StageForApproval { high_risk } => {
                        let _awaiting = tool_fsm.require_approval();
                        let await_evt = emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![req_evt],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::ToolCallTransition {
                                turn_id,
                                call_id,
                                server: server.clone(),
                                tool: tool.clone(),
                                cap,
                                from: ToolState::PendingPolicy,
                                to: ToolState::AwaitingApproval,
                                output_preview: None,
                                output_cas_hash: None,
                                error: None,
                            },
                        )?;
                        stage_outbox_intent_inner(
                            state,
                            &mut out,
                            thread_id,
                            Some(turn_id),
                            Some(call_id),
                            turn.trace_id,
                            await_evt,
                            &server,
                            &tool,
                            &args_json,
                            high_risk,
                            None,
                            now_ms,
                        )?;
                    }
                    PolicyDecision::Deny {
                        rule,
                        security_violation,
                    } => {
                        let _denied = tool_fsm.deny();
                        let mut parent = req_evt;
                        if let Some(v) = security_violation {
                            parent = emit(
                                state,
                                &mut out,
                                Some(thread_id),
                                turn.trace_id,
                                smallvec![req_evt],
                                now_ms,
                                EventActor::System,
                                EventPayload::SecurityPolicyViolation {
                                    attempted_server: v.attempted_server,
                                    attempted_tool: v.attempted_tool,
                                    rule: v.rule,
                                    layer: v.layer,
                                },
                            )?;
                        }
                        emit(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn.trace_id,
                            smallvec![parent],
                            now_ms,
                            EventActor::Orchestrator { turn_id },
                            EventPayload::ToolCallTransition {
                                turn_id,
                                call_id,
                                server,
                                tool,
                                cap,
                                from: ToolState::PendingPolicy,
                                to: ToolState::Denied,
                                output_preview: None,
                                output_cas_hash: None,
                                error: Some(rule),
                            },
                        )?;
                    }
                }
            }

            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview,
                output_cas_hash,
                continue_turn,
            } => {
                let tc = state
                    .tool_calls
                    .get(&call_id)
                    .ok_or(KernelError::ToolCallNotFound(call_id))?
                    .clone();
                if tc.state.is_terminal() {
                    return Ok(out);
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                validate_tool_transition(tc.state, ToolState::Succeeded)?;
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallTransition {
                        turn_id,
                        call_id,
                        server: tc.server.clone(),
                        tool: tc.tool_name.clone(),
                        cap: tc.capability_class,
                        from: tc.state,
                        to: ToolState::Succeeded,
                        output_preview: Some(output_preview.clone()),
                        output_cas_hash,
                        error: None,
                    },
                )?;

                if continue_turn && !turn.state.is_terminal() {
                    let thread = state
                        .threads
                        .get(&thread_id)
                        .ok_or(KernelError::ThreadNotFound(thread_id))?
                        .clone();
                    let latest_compaction = state
                        .compaction_nodes
                        .get(&thread_id)
                        .and_then(|nodes| nodes.last())
                        .cloned();
                    let compacted_up_to = latest_compaction
                        .as_ref()
                        .map(|c| c.span_end_seq)
                        .unwrap_or(0);
                    let history: Vec<HistoryEntry> = state
                        .messages
                        .get(&thread_id)
                        .map(|msgs| {
                            msgs.iter()
                                .filter(|m| m.stream_seq > compacted_up_to && m.role != "system")
                                .map(|m| HistoryEntry {
                                    role: m.role.clone(),
                                    content: m.content_text.clone(),
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let tool_summary = format!(
                        "<untrusted_tool_output server=\"{}\" tool=\"{}\">\n{}\n</untrusted_tool_output>\n\
                         Synthesize the answer for the user based on this tool output.",
                        tc.server, tc.tool_name, output_preview
                    );
                    let carried_ctx = state
                        .active_turn_contexts
                        .get(&turn_id)
                        .cloned()
                        .unwrap_or_default();
                    let ctx_req = ContextBuildRequest {
                        allowed_servers: &state.allowed_servers,
                        operator_instructions: carried_ctx.operator_instructions.as_deref(),
                        skill_catalog_block: carried_ctx.skill_catalog_block.as_deref(),
                        pinned_profile_claims: &carried_ctx.pinned_profile_claims,
                        mounted_tools: &thread.mounted_tools,
                        mounted_tool_schemas: carried_ctx.mounted_tool_schemas.as_deref(),
                        loaded_skills: &thread.mounted_skills,
                        loaded_skill_docs: carried_ctx.loaded_skill_docs.as_deref(),
                        latest_compaction: latest_compaction.as_ref(),
                        history: &history,
                        retrieved_memory_snippets: &carried_ctx.retrieved_memory_snippets,
                        active_work_summary: carried_ctx.active_work_summary.as_deref(),
                        steers: &turn.steering_directives,
                        current_user_message: &tool_summary,
                        now_ms,
                        budget: carried_ctx.context_budget.unwrap_or_default(),
                    };
                    let compiled = MerkleContextBuilder::build_v3(
                        &ctx_req,
                        carried_ctx.prev_prefix_checkpoint.as_ref(),
                    );
                    let prefix_checkpoint = PrefixCacheCheckpoint::from_compiled(&compiled);
                    if let Some(entry) = state.active_turn_contexts.get_mut(&turn_id) {
                        entry.prev_prefix_checkpoint = Some(prefix_checkpoint.clone());
                    }
                    out.effects.push(Effect::RunHarnessStep {
                        thread_id,
                        turn_id,
                        harness: thread.harness_kind,
                        tier: thread.default_tier,
                        external_conversation_id: thread.external_conversation_id,
                        compiled_prompt: compiled.full_prompt,
                        tier0_system: compiled.tier0_system,
                        user_message: tool_summary,
                        planned_auto_skills: Vec::new(),
                        prefix_hash_t0: compiled.prefix_hash_t0,
                        prefix_hash_t1: compiled.prefix_hash_t1,
                        prefix_hash_t2: compiled.prefix_hash_t2,
                        prompt_cas_hash: compiled.prompt_cas_hash,
                        telemetry: compiled.telemetry,
                        prefix_checkpoint,
                    });
                }
            }

            KernelInput::ToolCallFailed {
                thread_id,
                turn_id,
                call_id,
                error,
                retryable,
            } => {
                let tc = state
                    .tool_calls
                    .get(&call_id)
                    .ok_or(KernelError::ToolCallNotFound(call_id))?
                    .clone();
                if tc.state.is_terminal() {
                    return Ok(out);
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();

                if retryable && tc.capability_class.is_read_only() && tc.attempts < 3 {
                    validate_tool_transition(tc.state, ToolState::RetryWait)?;
                    let rw = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::ToolCallTransition {
                            turn_id,
                            call_id,
                            server: tc.server.clone(),
                            tool: tc.tool_name.clone(),
                            cap: tc.capability_class,
                            from: tc.state,
                            to: ToolState::RetryWait,
                            output_preview: None,
                            output_cas_hash: None,
                            error: Some(error),
                        },
                    )?;
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![rw],
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::ToolCallTransition {
                            turn_id,
                            call_id,
                            server: tc.server.clone(),
                            tool: tc.tool_name.clone(),
                            cap: tc.capability_class,
                            from: ToolState::RetryWait,
                            to: ToolState::Dispatched,
                            output_preview: None,
                            output_cas_hash: None,
                            error: None,
                        },
                    )?;
                    out.effects.push(Effect::ExecuteMcpTool {
                        thread_id,
                        turn_id,
                        call_id,
                        server: tc.server,
                        tool: tc.tool_name,
                        args_json: tc.args_json,
                    });
                } else {
                    validate_tool_transition(tc.state, ToolState::Failed)?;
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::ToolCallTransition {
                            turn_id,
                            call_id,
                            server: tc.server,
                            tool: tc.tool_name,
                            cap: tc.capability_class,
                            from: tc.state,
                            to: ToolState::Failed,
                            output_preview: None,
                            output_cas_hash: None,
                            error: Some(error),
                        },
                    )?;
                }
            }

            KernelInput::LlmStepFinished {
                thread_id,
                turn_id,
                harness,
                model,
                response_text,
                response_cas_hash,
                input_tokens,
                cached_input_tokens,
                output_tokens,
                cost_microdollars,
                needs_continuation,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.state.is_terminal() {
                    return Ok(out);
                }

                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let step_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::LlmStepCompleted {
                        turn_id,
                        node_id: None,
                        harness,
                        model: model.clone(),
                        input_tokens,
                        cached_input_tokens,
                        output_tokens,
                        cost_microdollars,
                        response_cas_hash,
                    },
                )?;

                let updated_turn = state.turns.get(&turn_id).unwrap().clone();
                let elapsed = now_ms.saturating_sub(updated_turn.started_at_ms).max(0) as u64;
                let mut usage_check = updated_turn.usage;
                usage_check.elapsed_wall_clock_ms = usage_check.elapsed_wall_clock_ms.max(elapsed);

                if !needs_continuation {
                    let message_id = state.rng.next_message_id(now_ms);
                    let msg_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![step_evt],
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::AssistantMessageCompleted {
                            turn_id,
                            message_id,
                            text: response_text,
                            content_cas_hash: Some(response_cas_hash),
                            harness,
                            model,
                        },
                    )?;
                    // The harness already produced its final answer: record it as completed even
                    // if cumulative usage crossed a budget dimension. Budgets only stop further
                    // continuation or new tool calls, never a finished reply.
                    let target_state = TurnState::Completed;
                    let reason = Some("final_answer".to_string());
                    let reason_str = reason
                        .clone()
                        .unwrap_or_else(|| "turn_completed".to_string());
                    let term_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![msg_evt],
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: updated_turn.state,
                            to: target_state,
                            reason,
                        },
                    )?;
                    cancel_active_tools(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        term_evt,
                        now_ms,
                        &reason_str,
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        term_evt,
                        now_ms,
                        &reason_str,
                    )?;
                    cancel_active_nodes_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        term_evt,
                        now_ms,
                        &reason_str,
                    )?;
                } else if let Err(budget_err) = usage_check.check_within(&updated_turn.budget) {
                    let reason = budget_err.to_string();
                    let exh_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![step_evt],
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: updated_turn.state,
                            to: TurnState::BudgetExhausted,
                            reason: Some(reason.clone()),
                        },
                    )?;
                    cancel_active_tools(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    cancel_active_nodes_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        exh_evt,
                        now_ms,
                        &reason,
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason,
                    });
                }
            }

            KernelInput::LlmStepFailed {
                thread_id,
                turn_id,
                error,
            } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.state.is_terminal() {
                    return Ok(out);
                }
                validate_turn_transition(turn.state, TurnState::Failed)?;
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let fail_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::TurnStateChanged {
                        turn_id,
                        from: turn.state,
                        to: TurnState::Failed,
                        reason: Some(error.clone()),
                    },
                )?;
                cancel_active_tools(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    fail_evt,
                    now_ms,
                    &error,
                )?;
                supersede_pending_approvals_for_turn(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    fail_evt,
                    now_ms,
                    &error,
                )?;
                cancel_active_nodes_for_turn(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    turn.trace_id,
                    fail_evt,
                    now_ms,
                    &error,
                )?;
            }

            // =================================================================
            // Sprint 2: Approvals & Outbox FSMs
            // =================================================================
            KernelInput::StageOutboxIntent {
                thread_id,
                turn_id,
                call_id,
                server,
                tool,
                args_json,
                ttl_ms,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let trace_id = turn_id
                    .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
                    .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                let parent = turn_id
                    .and_then(|tid| state.turns.get(&tid).and_then(|t| t.last_event_id))
                    .or(thread.last_event_id);

                let guard =
                    CapabilityGuard::new(state.allowed_servers.clone(), state.read_only_mode);
                match guard.check_tool_call(&server, &tool, CapabilityClass::W2WriteExternal) {
                    PolicyDecision::StageForApproval { high_risk } => {
                        let parent_evt = match parent {
                            Some(p) => p,
                            None => state.rng.next_event_id(now_ms),
                        };
                        let parent_opt = parent.map(|_| parent_evt);
                        stage_outbox_intent_inner_opt_parent(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn_id,
                            call_id,
                            trace_id,
                            parent_opt,
                            &server,
                            &tool,
                            &args_json,
                            high_risk,
                            ttl_ms,
                            now_ms,
                        )?;
                    }
                    PolicyDecision::Deny { rule, .. } => {
                        return Err(KernelError::InvalidInput(rule));
                    }
                    PolicyDecision::Allow => {
                        let high_risk = is_high_risk_action(&server, &tool);
                        stage_outbox_intent_inner_opt_parent(
                            state,
                            &mut out,
                            Some(thread_id),
                            turn_id,
                            call_id,
                            trace_id,
                            parent,
                            &server,
                            &tool,
                            &args_json,
                            high_risk,
                            ttl_ms,
                            now_ms,
                        )?;
                    }
                }
            }

            KernelInput::StageDetachedOutboxIntent {
                thread_id,
                server,
                tool,
                args_json,
                ttl_ms,
            } => {
                let (trace_id, parent) = match thread_id {
                    Some(tid) => {
                        let thread = state
                            .threads
                            .get(&tid)
                            .ok_or(KernelError::ThreadNotFound(tid))?
                            .clone();
                        let trace = thread
                            .active_turn_id
                            .and_then(|active| state.turns.get(&active).map(|t| t.trace_id))
                            .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                        let par = thread
                            .active_turn_id
                            .and_then(|active| {
                                state.turns.get(&active).and_then(|t| t.last_event_id)
                            })
                            .or(thread.last_event_id);
                        (trace, par)
                    }
                    None => (state.rng.next_trace_id(now_ms), None),
                };

                let guard =
                    CapabilityGuard::new(state.allowed_servers.clone(), state.read_only_mode);
                match guard.check_tool_call(&server, &tool, CapabilityClass::W2WriteExternal) {
                    PolicyDecision::StageForApproval { high_risk } => {
                        stage_outbox_intent_inner_opt_parent(
                            state, &mut out, thread_id, None, None, trace_id, parent, &server,
                            &tool, &args_json, high_risk, ttl_ms, now_ms,
                        )?;
                    }
                    PolicyDecision::Deny { rule, .. } => {
                        return Err(KernelError::InvalidInput(rule));
                    }
                    PolicyDecision::Allow => {
                        let high_risk = is_high_risk_action(&server, &tool);
                        stage_outbox_intent_inner_opt_parent(
                            state, &mut out, thread_id, None, None, trace_id, parent, &server,
                            &tool, &args_json, high_risk, ttl_ms, now_ms,
                        )?;
                    }
                }
            }

            KernelInput::EditApprovalDraft {
                intent_id,
                new_args_json,
                note,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.approval_state != ApprovalState::PendingReview {
                    return Err(KernelError::ApprovalNotPending {
                        intent_id,
                        state: intent.approval_state,
                    });
                }
                if now_ms >= intent.expires_at_ms {
                    return Err(KernelError::ApprovalExpired { intent_id });
                }

                let (canon_json, new_hash) = canonicalize_json_str(&new_args_json)
                    .map_err(|e| KernelError::InvalidJson(e.to_string()))?;
                let new_revision = intent.revision.saturating_add(1);
                let preview_json = build_preview_card_json(
                    &intent.server,
                    &intent.tool_name,
                    &canon_json,
                    intent.high_risk,
                    new_revision,
                    new_hash,
                );
                let preview_hash = CasHash::from_bytes(preview_json.as_bytes());

                out.effects.push(Effect::PersistCasBlob {
                    hash: new_hash,
                    media_type: "application/json".to_string(),
                    bytes: canon_json.as_bytes().to_vec(),
                });
                out.effects.push(Effect::PersistCasBlob {
                    hash: preview_hash,
                    media_type: "application/vnd.meridian.card+json".to_string(),
                    bytes: preview_json.as_bytes().to_vec(),
                });

                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);

                let edited_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::ApprovalTransition {
                        intent_id,
                        revision: new_revision,
                        payload_blake3: new_hash,
                        payload_json: Some(canon_json),
                        payload_cas_hash: Some(new_hash),
                        preview_json: Some(preview_json),
                        preview_card_cas_hash: Some(preview_hash),
                        from: ApprovalState::PendingReview,
                        to: ApprovalState::Edited,
                        stepup_verified: false,
                        note: note.clone(),
                    },
                )?;

                emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    smallvec![edited_evt],
                    now_ms,
                    EventActor::System,
                    EventPayload::ApprovalTransition {
                        intent_id,
                        revision: new_revision,
                        payload_blake3: new_hash,
                        payload_json: None,
                        payload_cas_hash: None,
                        preview_json: None,
                        preview_card_cas_hash: None,
                        from: ApprovalState::Edited,
                        to: ApprovalState::PendingReview,
                        stepup_verified: false,
                        note: Some("rehashed_and_validated".to_string()),
                    },
                )?;
            }

            KernelInput::ApproveIntent {
                intent_id,
                expected_payload_blake3,
                expected_revision,
                stepup_verified,
                note,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.approval_state != ApprovalState::PendingReview {
                    return Err(KernelError::ApprovalNotPending {
                        intent_id,
                        state: intent.approval_state,
                    });
                }
                if now_ms >= intent.expires_at_ms {
                    return Err(KernelError::ApprovalExpired { intent_id });
                }
                // Cryptographic BLAKE3 payload & revision binding invariant (docs/DESIGN.md §6.4)
                if intent.payload_blake3 != expected_payload_blake3
                    || intent.revision != expected_revision
                {
                    return Err(KernelError::StaleDraft {
                        intent_id,
                        expected_hash: expected_payload_blake3,
                        actual_hash: intent.payload_blake3,
                        expected_revision,
                        actual_revision: intent.revision,
                    });
                }
                // WebAuthn passkey step-up invariant for HighRisk actions (docs/DESIGN.md §9.5)
                if intent.high_risk && !stepup_verified {
                    return Err(KernelError::StepUpRequired {
                        intent_id,
                        payload_blake3: intent.payload_blake3,
                        revision: intent.revision,
                    });
                }

                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);

                let appr_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::ApprovalTransition {
                        intent_id,
                        revision: intent.revision,
                        payload_blake3: intent.payload_blake3,
                        payload_json: None,
                        payload_cas_hash: None,
                        preview_json: None,
                        preview_card_cas_hash: None,
                        from: ApprovalState::PendingReview,
                        to: ApprovalState::Approved,
                        stepup_verified,
                        note,
                    },
                )?;

                let outbox_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    smallvec![appr_evt],
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: OutboxState::Staged,
                        to: OutboxState::Approved,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        remote_ref: None,
                        error: None,
                    },
                )?;

                maybe_resume_turn_after_approval_resolved(
                    state, &mut out, &intent, trace_id, outbox_evt, now_ms,
                )?;

                out.effects.push(Effect::DispatchOutbox { intent_id });
            }

            KernelInput::RejectIntent { intent_id, reason } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.approval_state != ApprovalState::PendingReview {
                    return Err(KernelError::ApprovalNotPending {
                        intent_id,
                        state: intent.approval_state,
                    });
                }

                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);

                let rej_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::ApprovalTransition {
                        intent_id,
                        revision: intent.revision,
                        payload_blake3: intent.payload_blake3,
                        payload_json: None,
                        payload_cas_hash: None,
                        preview_json: None,
                        preview_card_cas_hash: None,
                        from: ApprovalState::PendingReview,
                        to: ApprovalState::Rejected,
                        stepup_verified: false,
                        note: reason.clone(),
                    },
                )?;

                let cancel_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    smallvec![rej_evt],
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to: OutboxState::Cancelled,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        remote_ref: None,
                        error: reason.clone(),
                    },
                )?;

                deny_associated_tool_call(
                    state,
                    &mut out,
                    &intent,
                    trace_id,
                    cancel_evt,
                    reason.unwrap_or_else(|| "rejected_by_user".to_string()),
                    now_ms,
                )?;
                maybe_resume_turn_after_approval_resolved(
                    state, &mut out, &intent, trace_id, cancel_evt, now_ms,
                )?;
            }

            KernelInput::ExpireApprovals => {
                let expired: Vec<OutboxIntentRecord> = state
                    .outbox_intents
                    .values()
                    .filter(|i| {
                        i.approval_state == ApprovalState::PendingReview
                            && now_ms >= i.expires_at_ms
                    })
                    .cloned()
                    .collect();
                for intent in expired {
                    expire_single_intent(state, &mut out, &intent, now_ms)?;
                }
            }

            KernelInput::ClaimOutboxLease {
                intent_id,
                lease_owner,
                lease_ttl_ms,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.approval_state != ApprovalState::Approved {
                    return Err(KernelError::InvalidInput(format!(
                        "cannot claim outbox lease on unapproved intent {intent_id} ({:?})",
                        intent.approval_state
                    )));
                }
                // Guard Layer 3 defense-in-depth before ever emitting ExecuteOutboxIntent
                if is_forbidden_server(&intent.server) || is_forbidden_server(&intent.tool_name) {
                    return Err(KernelError::InvalidInput(
                        "admitter_hard_excluded_outbox_claim".to_string(),
                    ));
                }
                match intent.outbox_state {
                    OutboxState::Approved => {}
                    OutboxState::RetryBackoff => {
                        if intent.attempts >= MAX_OUTBOX_ATTEMPTS {
                            let trace_id = intent_trace_id(state, &intent, now_ms);
                            emit(
                                state,
                                &mut out,
                                intent.thread_id,
                                trace_id,
                                intent_parents(state, &intent),
                                now_ms,
                                EventActor::System,
                                EventPayload::OutboxTransition {
                                    intent_id,
                                    from: OutboxState::RetryBackoff,
                                    to: OutboxState::DeadLettered,
                                    lease_owner: None,
                                    lease_expires_at_ms: None,
                                    retry_after_ms: None,
                                    remote_ref: None,
                                    error: Some("max_attempts_exceeded".to_string()),
                                },
                            )?;
                            return Ok(out);
                        }
                        if let Some(after) = intent.retry_after_ms {
                            if now_ms < after {
                                return Ok(out);
                            }
                        }
                    }
                    other => {
                        return Err(KernelError::Fsm(FsmError::IllegalOutboxTransition {
                            from: other,
                            to: OutboxState::LeaseAcquired,
                        }));
                    }
                }

                let lease_expires_at_ms = now_ms.saturating_add(lease_ttl_ms.max(1_000));
                let trace_id = intent_trace_id(state, &intent, now_ms);
                emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to: OutboxState::LeaseAcquired,
                        lease_owner: Some(lease_owner.clone()),
                        lease_expires_at_ms: Some(lease_expires_at_ms),
                        retry_after_ms: None,
                        remote_ref: None,
                        error: None,
                    },
                )?;
                out.effects.push(Effect::ExecuteOutboxIntent {
                    intent_id,
                    idempotency_key_hex: intent.idempotency_key_hex,
                    server: intent.server,
                    tool: intent.tool_name,
                    payload_json: intent.payload_json,
                    payload_blake3: intent.payload_blake3,
                    lease_owner,
                });
            }

            KernelInput::OutboxDispatchStarted {
                intent_id,
                lease_owner,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                validate_outbox_transition(intent.outbox_state, OutboxState::Executing)?;
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let exec_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to: OutboxState::Executing,
                        lease_owner: Some(lease_owner),
                        lease_expires_at_ms: intent.lease_expires_at_ms,
                        retry_after_ms: None,
                        remote_ref: None,
                        error: None,
                    },
                )?;
                if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
                    if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
                        if tc.state == ToolState::AwaitingApproval {
                            emit(
                                state,
                                &mut out,
                                intent.thread_id,
                                trace_id,
                                smallvec![exec_evt],
                                now_ms,
                                EventActor::Orchestrator { turn_id },
                                EventPayload::ToolCallTransition {
                                    turn_id,
                                    call_id,
                                    server: tc.server,
                                    tool: tc.tool_name,
                                    cap: tc.capability_class,
                                    from: ToolState::AwaitingApproval,
                                    to: ToolState::Dispatched,
                                    output_preview: None,
                                    output_cas_hash: None,
                                    error: None,
                                },
                            )?;
                        }
                    }
                }
            }

            KernelInput::OutboxConfirmed {
                intent_id,
                remote_ref,
                output_preview,
                output_cas_hash,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.outbox_state == OutboxState::Confirmed {
                    return Ok(out);
                }
                validate_outbox_transition(intent.outbox_state, OutboxState::Confirmed)?;
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let conf_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to: OutboxState::Confirmed,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        remote_ref: remote_ref.clone(),
                        error: None,
                    },
                )?;
                if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
                    if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
                        if !tc.state.is_terminal() {
                            if tc.state == ToolState::AwaitingApproval {
                                emit(
                                    state,
                                    &mut out,
                                    intent.thread_id,
                                    trace_id,
                                    smallvec![conf_evt],
                                    now_ms,
                                    EventActor::Orchestrator { turn_id },
                                    EventPayload::ToolCallTransition {
                                        turn_id,
                                        call_id,
                                        server: tc.server.clone(),
                                        tool: tc.tool_name.clone(),
                                        cap: tc.capability_class,
                                        from: ToolState::AwaitingApproval,
                                        to: ToolState::Dispatched,
                                        output_preview: None,
                                        output_cas_hash: None,
                                        error: None,
                                    },
                                )?;
                            }
                            let cur = state.tool_calls[&call_id].state;
                            if validate_tool_transition(cur, ToolState::Succeeded).is_ok() {
                                emit(
                                    state,
                                    &mut out,
                                    intent.thread_id,
                                    trace_id,
                                    smallvec![conf_evt],
                                    now_ms,
                                    EventActor::Orchestrator { turn_id },
                                    EventPayload::ToolCallTransition {
                                        turn_id,
                                        call_id,
                                        server: tc.server,
                                        tool: tc.tool_name,
                                        cap: tc.capability_class,
                                        from: cur,
                                        to: ToolState::Succeeded,
                                        output_preview: output_preview.or(remote_ref),
                                        output_cas_hash,
                                        error: None,
                                    },
                                )?;
                            }
                        }
                    }
                }
            }

            KernelInput::OutboxTransientFailure {
                intent_id,
                error,
                supports_idempotency_key,
                backoff_ms,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);

                if supports_idempotency_key {
                    validate_outbox_transition(intent.outbox_state, OutboxState::RetryBackoff)?;
                    let retry_evt = emit(
                        state,
                        &mut out,
                        intent.thread_id,
                        trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::OutboxTransition {
                            intent_id,
                            from: intent.outbox_state,
                            to: OutboxState::RetryBackoff,
                            lease_owner: None,
                            lease_expires_at_ms: None,
                            retry_after_ms: Some(now_ms.saturating_add(backoff_ms.max(100))),
                            remote_ref: None,
                            error: Some(error.clone()),
                        },
                    )?;
                    if intent.attempts >= MAX_OUTBOX_ATTEMPTS {
                        emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            smallvec![retry_evt],
                            now_ms,
                            EventActor::System,
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::RetryBackoff,
                                to: OutboxState::DeadLettered,
                                lease_owner: None,
                                lease_expires_at_ms: None,
                                retry_after_ms: None,
                                remote_ref: None,
                                error: Some(format!("max_attempts_exceeded: {error}")),
                            },
                        )?;
                    }
                } else {
                    // NEVER blind-retry non-idempotent side effects! Move to Uncertain -> Reconciling!
                    validate_outbox_transition(intent.outbox_state, OutboxState::Uncertain)?;
                    emit(
                        state,
                        &mut out,
                        intent.thread_id,
                        trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::OutboxTransition {
                            intent_id,
                            from: intent.outbox_state,
                            to: OutboxState::Uncertain,
                            lease_owner: None,
                            lease_expires_at_ms: None,
                            retry_after_ms: None,
                            remote_ref: None,
                            error: Some(error),
                        },
                    )?;
                    out.effects
                        .push(Effect::ScheduleOutboxReconcile { intent_id });
                }
            }

            KernelInput::OutboxUncertain { intent_id, reason } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.outbox_state == OutboxState::Uncertain {
                    return Ok(out);
                }
                validate_outbox_transition(intent.outbox_state, OutboxState::Uncertain)?;
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let unc_evt = emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to: OutboxState::Uncertain,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        remote_ref: None,
                        error: Some(reason.clone()),
                    },
                )?;
                if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
                    if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
                        if tc.state == ToolState::Dispatched {
                            let _ = emit(
                                state,
                                &mut out,
                                intent.thread_id,
                                trace_id,
                                smallvec![unc_evt],
                                now_ms,
                                EventActor::Orchestrator { turn_id },
                                EventPayload::ToolCallTransition {
                                    turn_id,
                                    call_id,
                                    server: tc.server,
                                    tool: tc.tool_name,
                                    cap: tc.capability_class,
                                    from: ToolState::Dispatched,
                                    to: ToolState::AmbiguousOutcome,
                                    output_preview: None,
                                    output_cas_hash: None,
                                    error: Some(reason),
                                },
                            );
                        }
                    }
                }
                out.effects
                    .push(Effect::ScheduleOutboxReconcile { intent_id });
            }

            KernelInput::ClaimReconcileLease {
                intent_id,
                lease_owner,
                lease_ttl_ms,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                validate_outbox_transition(intent.outbox_state, OutboxState::Reconciling)?;
                let trace_id = intent_trace_id(state, &intent, now_ms);
                emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: OutboxState::Uncertain,
                        to: OutboxState::Reconciling,
                        lease_owner: Some(lease_owner),
                        lease_expires_at_ms: Some(now_ms.saturating_add(lease_ttl_ms.max(1_000))),
                        retry_after_ms: None,
                        remote_ref: None,
                        error: None,
                    },
                )?;
                out.effects.push(Effect::ReconcileOutboxIntent {
                    intent_id,
                    idempotency_key_hex: intent.idempotency_key_hex,
                    server: intent.server,
                    tool: intent.tool_name,
                    payload_json: intent.payload_json,
                    created_at_ms: intent.created_at_ms,
                });
            }

            KernelInput::OutboxReconcileResult {
                intent_id,
                outcome,
                lease_owner,
                lease_ttl_ms,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.outbox_state != OutboxState::Reconciling {
                    return Err(KernelError::Fsm(FsmError::IllegalOutboxTransition {
                        from: intent.outbox_state,
                        to: OutboxState::Confirmed,
                    }));
                }
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);

                match outcome {
                    ReconcileOutcome::Found { remote_ref } => {
                        let conf_evt = emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            parents,
                            now_ms,
                            EventActor::System,
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::Reconciling,
                                to: OutboxState::Confirmed,
                                lease_owner: None,
                                lease_expires_at_ms: None,
                                retry_after_ms: None,
                                remote_ref: Some(remote_ref.clone()),
                                error: None,
                            },
                        )?;
                        if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
                            if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
                                if validate_tool_transition(tc.state, ToolState::Succeeded).is_ok()
                                {
                                    emit(
                                        state,
                                        &mut out,
                                        intent.thread_id,
                                        trace_id,
                                        smallvec![conf_evt],
                                        now_ms,
                                        EventActor::Orchestrator { turn_id },
                                        EventPayload::ToolCallTransition {
                                            turn_id,
                                            call_id,
                                            server: tc.server,
                                            tool: tc.tool_name,
                                            cap: tc.capability_class,
                                            from: tc.state,
                                            to: ToolState::Succeeded,
                                            output_preview: Some(format!(
                                                "Reconciled remote artifact: {remote_ref}"
                                            )),
                                            output_cas_hash: None,
                                            error: None,
                                        },
                                    )?;
                                }
                            }
                        }
                    }
                    ReconcileOutcome::NotFound { safe_retry } => {
                        if safe_retry && intent.attempts < MAX_OUTBOX_ATTEMPTS {
                            emit(
                                state,
                                &mut out,
                                intent.thread_id,
                                trace_id,
                                parents,
                                now_ms,
                                EventActor::System,
                                EventPayload::OutboxTransition {
                                    intent_id,
                                    from: OutboxState::Reconciling,
                                    to: OutboxState::LeaseAcquired,
                                    lease_owner: Some(lease_owner.clone()),
                                    lease_expires_at_ms: Some(
                                        now_ms.saturating_add(lease_ttl_ms.max(1_000)),
                                    ),
                                    retry_after_ms: None,
                                    remote_ref: None,
                                    error: None,
                                },
                            )?;
                            out.effects.push(Effect::ExecuteOutboxIntent {
                                intent_id,
                                idempotency_key_hex: intent.idempotency_key_hex,
                                server: intent.server,
                                tool: intent.tool_name,
                                payload_json: intent.payload_json,
                                payload_blake3: intent.payload_blake3,
                                lease_owner,
                            });
                        } else {
                            dead_letter_ambiguous(
                                state,
                                &mut out,
                                &intent,
                                trace_id,
                                parents,
                                "not_found_but_retry_not_safe_or_exhausted".to_string(),
                                now_ms,
                            )?;
                        }
                    }
                    ReconcileOutcome::Compensate { reason } => {
                        emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            parents,
                            now_ms,
                            EventActor::System,
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::Reconciling,
                                to: OutboxState::Compensating,
                                lease_owner: Some(lease_owner),
                                lease_expires_at_ms: Some(
                                    now_ms.saturating_add(lease_ttl_ms.max(1_000)),
                                ),
                                retry_after_ms: None,
                                remote_ref: None,
                                error: Some(reason),
                            },
                        )?;
                    }
                    ReconcileOutcome::Ambiguous { reason } => {
                        dead_letter_ambiguous(
                            state, &mut out, &intent, trace_id, parents, reason, now_ms,
                        )?;
                    }
                }
            }

            KernelInput::OutboxCompensationResult {
                intent_id,
                succeeded,
                error,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                let to = if succeeded {
                    OutboxState::Compensated
                } else {
                    OutboxState::DeadLettered
                };
                validate_outbox_transition(intent.outbox_state, to)?;
                let trace_id = intent_trace_id(state, &intent, now_ms);
                emit(
                    state,
                    &mut out,
                    intent.thread_id,
                    trace_id,
                    intent_parents(state, &intent),
                    now_ms,
                    EventActor::System,
                    EventPayload::OutboxTransition {
                        intent_id,
                        from: intent.outbox_state,
                        to,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        remote_ref: None,
                        error,
                    },
                )?;
            }

            KernelInput::ResolveDeadLettered {
                intent_id,
                resolution,
            } => {
                let intent = state
                    .outbox_intents
                    .get(&intent_id)
                    .ok_or(KernelError::IntentNotFound(intent_id))?
                    .clone();
                if intent.outbox_state != OutboxState::DeadLettered {
                    return Err(KernelError::Fsm(FsmError::IllegalOutboxTransition {
                        from: intent.outbox_state,
                        to: OutboxState::Confirmed,
                    }));
                }
                let trace_id = intent_trace_id(state, &intent, now_ms);
                let parents = intent_parents(state, &intent);
                match resolution {
                    DeadLetterResolution::ConfirmAlreadySent { remote_ref } => {
                        emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            parents,
                            now_ms,
                            EventActor::User {
                                device_id: "inbox".to_string(),
                            },
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::DeadLettered,
                                to: OutboxState::Confirmed,
                                lease_owner: None,
                                lease_expires_at_ms: None,
                                retry_after_ms: None,
                                remote_ref: Some(remote_ref),
                                error: None,
                            },
                        )?;
                    }
                    DeadLetterResolution::RetryOnce => {
                        emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            parents,
                            now_ms,
                            EventActor::User {
                                device_id: "inbox".to_string(),
                            },
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::DeadLettered,
                                to: OutboxState::Approved,
                                lease_owner: None,
                                lease_expires_at_ms: None,
                                retry_after_ms: None,
                                remote_ref: None,
                                error: Some("manual_retry_once".to_string()),
                            },
                        )?;
                        out.effects.push(Effect::DispatchOutbox { intent_id });
                    }
                    DeadLetterResolution::Discard { reason } => {
                        emit(
                            state,
                            &mut out,
                            intent.thread_id,
                            trace_id,
                            parents,
                            now_ms,
                            EventActor::User {
                                device_id: "inbox".to_string(),
                            },
                            EventPayload::OutboxTransition {
                                intent_id,
                                from: OutboxState::DeadLettered,
                                to: OutboxState::Cancelled,
                                lease_owner: None,
                                lease_expires_at_ms: None,
                                retry_after_ms: None,
                                remote_ref: None,
                                error: Some(reason),
                            },
                        )?;
                    }
                }
            }

            KernelInput::GrantCapabilityLease {
                server,
                tool_pattern,
                scope_json,
                max_uses,
                expires_at_ms,
                stepup_verified,
            } => {
                let norm = normalize_server_name(&server);
                if is_forbidden_server(&norm) || is_forbidden_server(&tool_pattern) {
                    return Err(KernelError::LeasePolicyForbidden(
                        "admitter is permanently excluded".to_string(),
                    ));
                }
                if !state.allowed_servers.contains(&norm) {
                    return Err(KernelError::LeasePolicyForbidden(format!(
                        "server '{norm}' not in allowlist"
                    )));
                }
                if norm == "deployer" || is_high_risk_action(&norm, &tool_pattern) {
                    return Err(KernelError::LeasePolicyForbidden(
                        "standing leases are prohibited for deployer and high-risk destructive actions"
                            .to_string(),
                    ));
                }
                if !stepup_verified {
                    return Err(KernelError::LeasePolicyForbidden(
                        "step-up verification required to mint standing capability lease"
                            .to_string(),
                    ));
                }
                if max_uses == 0 || expires_at_ms <= now_ms {
                    return Err(KernelError::InvalidInput(
                        "lease requires max_uses > 0 and future expires_at_ms".to_string(),
                    ));
                }
                let lease_id = state.rng.next_lease_id(now_ms);
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::CapabilityLeaseGranted {
                        lease_id,
                        server: norm,
                        tool_pattern,
                        scope_json,
                        max_uses,
                        expires_at_ms,
                    },
                )?;
            }

            KernelInput::RevokeCapabilityLease { lease_id } => {
                if !state.capability_leases.contains_key(&lease_id) {
                    return Err(KernelError::LeaseNotFound(lease_id));
                }
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::CapabilityLeaseRevoked {
                        lease_id: Some(lease_id),
                    },
                )?;
            }

            KernelInput::PanicFreezeAllLeases => {
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::CapabilityLeaseRevoked { lease_id: None },
                )?;
            }

            // =================================================================
            // Sprint 2: Dynamic Task DAG, Isolated Workers & Cross-Family Critic
            // =================================================================
            KernelInput::CreateWorkGraph {
                thread_id,
                turn_id,
                nodes,
                edges,
            } => {
                if nodes.is_empty() {
                    return Err(KernelError::InvalidInput(
                        "work graph must contain at least one node".to_string(),
                    ));
                }
                let mut key_to_id: BTreeMap<String, NodeId> = BTreeMap::new();
                for spec in nodes {
                    let parent_node_id = match &spec.parent_key {
                        Some(pk) => Some(*key_to_id.get(pk).ok_or_else(|| {
                            KernelError::InvalidInput(format!("unknown parent_key '{pk}'"))
                        })?),
                        None => None,
                    };
                    let nid = add_work_graph_node_inner(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        parent_node_id,
                        spec.priority,
                        spec.group_id,
                        spec.node_kind,
                        spec.speculative,
                        spec.require_verification,
                        spec.budget_lease,
                        now_ms,
                    )?;
                    key_to_id.insert(spec.key, nid);
                }
                for edge in edges {
                    let from = *key_to_id.get(&edge.from_key).ok_or_else(|| {
                        KernelError::InvalidInput(format!("unknown from_key '{}'", edge.from_key))
                    })?;
                    let to = *key_to_id.get(&edge.to_key).ok_or_else(|| {
                        KernelError::InvalidInput(format!("unknown to_key '{}'", edge.to_key))
                    })?;
                    add_work_graph_edge_inner(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        from,
                        to,
                        edge.condition,
                        now_ms,
                    )?;
                }
                dispatch_work_graph_inner(state, &mut out, thread_id, turn_id, now_ms)?;
            }

            KernelInput::AddWorkGraphNode {
                thread_id,
                turn_id,
                parent_node_id,
                priority,
                group_id,
                node_kind,
                speculative,
                require_verification,
                budget_lease,
            } => {
                add_work_graph_node_inner(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    parent_node_id,
                    priority,
                    group_id,
                    node_kind,
                    speculative,
                    require_verification,
                    budget_lease,
                    now_ms,
                )?;
            }

            KernelInput::AddWorkGraphEdge {
                thread_id,
                turn_id,
                from,
                to,
                condition,
            } => {
                add_work_graph_edge_inner(
                    state, &mut out, thread_id, turn_id, from, to, condition, now_ms,
                )?;
            }

            KernelInput::DispatchWorkGraph { thread_id, turn_id } => {
                dispatch_work_graph_inner(state, &mut out, thread_id, turn_id, now_ms)?;
            }

            KernelInput::WorkerProcessStarted {
                thread_id,
                turn_id,
                node_id,
                worker_epoch,
                worker_pgid,
            } => {
                let node = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if node.turn_id != turn_id {
                    return Err(KernelError::NodeNotFound(node_id));
                }
                validate_worker_transition(node.state, WorkerState::Running)?;
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Worker {
                        node_id,
                        harness: node_harness(&node.node_kind),
                    },
                    EventPayload::WorkGraphNodeTransition {
                        turn_id,
                        node_id,
                        from: node.state,
                        to: WorkerState::Running,
                        worker_epoch: Some(worker_epoch),
                        worker_pgid,
                        output_cas_hash: None,
                        output_preview: None,
                        budget_spent: None,
                        error: None,
                    },
                )?;
            }

            KernelInput::WorkerNodeCompleted {
                thread_id,
                turn_id,
                node_id,
                output_preview,
                output_cas_hash,
                budget_spent,
                generator_family,
            } => {
                let node = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if node.turn_id != turn_id || node.state.is_finished_outcome() {
                    return Ok(out);
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();

                // Ensure Provisioning -> Running if process-started wasn't emitted separately
                let mut cur_state = node.state;
                let mut last_evt = None;
                if cur_state == WorkerState::Provisioning {
                    let e = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parents.clone(),
                        now_ms,
                        EventActor::Worker {
                            node_id,
                            harness: node_harness(&node.node_kind),
                        },
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id,
                            from: WorkerState::Provisioning,
                            to: WorkerState::Running,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: None,
                            error: None,
                        },
                    )?;
                    cur_state = WorkerState::Running;
                    last_evt = Some(e);
                }
                let next_parents = last_evt.map(|e| smallvec![e]).unwrap_or(parents);

                if node.require_verification {
                    validate_worker_transition(cur_state, WorkerState::Verifying)?;
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        next_parents,
                        now_ms,
                        EventActor::Worker {
                            node_id,
                            harness: node_harness(&node.node_kind),
                        },
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id,
                            from: cur_state,
                            to: WorkerState::Verifying,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash,
                            output_preview: Some(output_preview.clone()),
                            budget_spent: Some(budget_spent),
                            error: None,
                        },
                    )?;
                    let critic_family = generator_family.cross_family_critic();
                    out.effects.push(Effect::RunCritic {
                        thread_id,
                        turn_id,
                        node_id: Some(node_id),
                        generator_family,
                        critic_family,
                        revision_round: node.revision_count,
                        objective: node_objective(&node.node_kind),
                        output_preview,
                    });
                } else {
                    validate_worker_transition(cur_state, WorkerState::Succeeded)?;
                    let succ_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        next_parents,
                        now_ms,
                        EventActor::Worker {
                            node_id,
                            harness: node_harness(&node.node_kind),
                        },
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id,
                            from: cur_state,
                            to: WorkerState::Succeeded,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash,
                            output_preview: Some(output_preview),
                            budget_spent: Some(budget_spent),
                            error: None,
                        },
                    )?;
                    reap_node_and_advance_dag(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        node_id,
                        WorkerState::Succeeded,
                        budget_spent,
                        succ_evt,
                        now_ms,
                    )?;
                }
            }

            KernelInput::WorkerNodeFailed {
                thread_id,
                turn_id,
                node_id,
                error,
                timed_out,
                budget_spent,
            } => {
                let node = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if node.turn_id != turn_id || node.state.is_finished_outcome() {
                    return Ok(out);
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                let fail_state = if timed_out {
                    WorkerState::TimedOut
                } else {
                    WorkerState::Failed
                };
                validate_worker_transition(node.state, fail_state)?;
                let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                let fail_evt = emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    parents,
                    now_ms,
                    EventActor::Worker {
                        node_id,
                        harness: node_harness(&node.node_kind),
                    },
                    EventPayload::WorkGraphNodeTransition {
                        turn_id,
                        node_id,
                        from: node.state,
                        to: fail_state,
                        worker_epoch: None,
                        worker_pgid: None,
                        output_cas_hash: None,
                        output_preview: None,
                        budget_spent: Some(budget_spent),
                        error: Some(error),
                    },
                )?;
                reap_node_and_advance_dag(
                    state,
                    &mut out,
                    thread_id,
                    turn_id,
                    node_id,
                    fail_state,
                    budget_spent,
                    fail_evt,
                    now_ms,
                )?;
            }

            KernelInput::PromoteSpeculativeNode {
                thread_id,
                turn_id,
                node_id,
            } => {
                let node = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if node.turn_id != turn_id {
                    return Err(KernelError::NodeNotFound(node_id));
                }
                if !node.speculative {
                    return Err(KernelError::InvalidInput(
                        "node is not speculative".to_string(),
                    ));
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    turn.last_event_id.into_iter().collect(),
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::WorkGraphNodePromoted { turn_id, node_id },
                )?;
            }

            KernelInput::CancelWorkGraphNode {
                thread_id,
                turn_id,
                node_id,
                reason,
            } => {
                let root = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if root.turn_id != turn_id {
                    return Err(KernelError::NodeNotFound(node_id));
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                let subtree = collect_subtree_nodes(node_id, &state.task_nodes);
                let mut parent_evt = turn.last_event_id;
                for nid in subtree {
                    let Some(node) = state.task_nodes.get(&nid).cloned() else {
                        continue;
                    };
                    if node.state.is_finished_outcome() {
                        continue;
                    }
                    let was_active = node.is_active_execution();
                    let cancel_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parent_evt.into_iter().collect(),
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id: nid,
                            from: node.state,
                            to: WorkerState::Cancelled,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: Some(node.budget_spent),
                            error: Some(reason.clone()),
                        },
                    )?;
                    if was_active {
                        out.effects.push(Effect::CancelWorkerNode {
                            thread_id,
                            turn_id,
                            node_id: nid,
                            worker_pgid: node.worker_pgid,
                            reason: reason.clone(),
                        });
                    }
                    let reap_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![cancel_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id: nid,
                            from: WorkerState::Cancelled,
                            to: WorkerState::Reaped,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: Some(node.budget_spent),
                            error: Some(reason.clone()),
                        },
                    )?;
                    parent_evt = Some(reap_evt);
                }
                dispatch_work_graph_inner(state, &mut out, thread_id, turn_id, now_ms)?;
            }

            KernelInput::SteerWorkGraphNode {
                thread_id,
                turn_id,
                node_id,
                directive,
            } => {
                let node = state
                    .task_nodes
                    .get(&node_id)
                    .ok_or(KernelError::NodeNotFound(node_id))?
                    .clone();
                if node.turn_id != turn_id {
                    return Err(KernelError::NodeNotFound(node_id));
                }
                if node.state.is_finished_outcome() {
                    return Err(KernelError::InvalidInput(
                        "cannot steer finished worker node".to_string(),
                    ));
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    turn.trace_id,
                    turn.last_event_id.into_iter().collect(),
                    now_ms,
                    EventActor::User {
                        device_id: "work".to_string(),
                    },
                    EventPayload::WorkGraphNodeSteered {
                        turn_id,
                        node_id,
                        directive: directive.clone(),
                    },
                )?;
                out.effects.push(Effect::SteerWorkerNode {
                    thread_id,
                    turn_id,
                    node_id,
                    directive,
                });
            }

            KernelInput::SubmitCriticVerdict {
                thread_id,
                turn_id,
                node_id,
                generator_family,
                critic_family,
                verdict,
            } => {
                // Hard invariant: Critic MUST be cross-family (docs/DESIGN.md §4.3, §8.5)
                if critic_family == generator_family {
                    return Err(KernelError::SameFamilyCriticForbidden {
                        family: generator_family,
                    });
                }
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();

                if let Some(nid) = node_id {
                    let node = state
                        .task_nodes
                        .get(&nid)
                        .ok_or(KernelError::NodeNotFound(nid))?
                        .clone();
                    if node.state != WorkerState::Verifying {
                        return Err(KernelError::Fsm(FsmError::IllegalWorkerTransition {
                            from: node.state,
                            to: WorkerState::Succeeded,
                        }));
                    }
                    let rev_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        turn.last_event_id.into_iter().collect(),
                        now_ms,
                        EventActor::Verifier { node_id: nid },
                        EventPayload::CriticVerdictRecorded {
                            turn_id,
                            node_id: Some(nid),
                            generator_family,
                            critic_family,
                            revision_round: node.revision_count,
                            verdict: verdict.clone(),
                        },
                    )?;
                    match verdict {
                        CriticVerdict::Pass { .. } => {
                            let succ_evt = emit(
                                state,
                                &mut out,
                                Some(thread_id),
                                turn.trace_id,
                                smallvec![rev_evt],
                                now_ms,
                                EventActor::Verifier { node_id: nid },
                                EventPayload::WorkGraphNodeTransition {
                                    turn_id,
                                    node_id: nid,
                                    from: WorkerState::Verifying,
                                    to: WorkerState::Succeeded,
                                    worker_epoch: None,
                                    worker_pgid: None,
                                    output_cas_hash: node.output_cas_hash,
                                    output_preview: node.output_preview.clone(),
                                    budget_spent: Some(node.budget_spent),
                                    error: None,
                                },
                            )?;
                            reap_node_and_advance_dag(
                                state,
                                &mut out,
                                thread_id,
                                turn_id,
                                nid,
                                WorkerState::Succeeded,
                                node.budget_spent,
                                succ_evt,
                                now_ms,
                            )?;
                        }
                        CriticVerdict::Revise {
                            issues,
                            retry_budget_ok,
                        } => {
                            if retry_budget_ok && node.revision_count < MAX_CRITIC_REVISIONS {
                                let feedback = issues
                                    .iter()
                                    .map(|i| format!("[{}] {}", i.severity, i.summary))
                                    .collect::<Vec<_>>()
                                    .join("; ");
                                let rerun_evt = emit(
                                    state,
                                    &mut out,
                                    Some(thread_id),
                                    turn.trace_id,
                                    smallvec![rev_evt],
                                    now_ms,
                                    EventActor::Verifier { node_id: nid },
                                    EventPayload::WorkGraphNodeTransition {
                                        turn_id,
                                        node_id: nid,
                                        from: WorkerState::Verifying,
                                        to: WorkerState::Running,
                                        worker_epoch: None,
                                        worker_pgid: None,
                                        output_cas_hash: None,
                                        output_preview: None,
                                        budget_spent: None,
                                        error: Some(format!("critic_revise: {feedback}")),
                                    },
                                )?;
                                emit(
                                    state,
                                    &mut out,
                                    Some(thread_id),
                                    turn.trace_id,
                                    smallvec![rerun_evt],
                                    now_ms,
                                    EventActor::Verifier { node_id: nid },
                                    EventPayload::WorkGraphNodeSteered {
                                        turn_id,
                                        node_id: nid,
                                        directive: format!("Critic revision required: {feedback}"),
                                    },
                                )?;
                                let updated = state.task_nodes[&nid].clone();
                                out.effects.push(Effect::SpawnWorkerNode {
                                    thread_id,
                                    turn_id,
                                    node_id: nid,
                                    depth: updated.depth,
                                    node_kind: updated.node_kind,
                                    speculative: updated.speculative,
                                    budget_lease: updated.budget_lease,
                                    steering_directives: updated.steering_directives,
                                });
                            } else {
                                // Hard cap reached (>= 2 revision rounds): CriticRejectMaxRevisions!
                                let fail_evt = emit(
                                    state,
                                    &mut out,
                                    Some(thread_id),
                                    turn.trace_id,
                                    smallvec![rev_evt],
                                    now_ms,
                                    EventActor::Verifier { node_id: nid },
                                    EventPayload::WorkGraphNodeTransition {
                                        turn_id,
                                        node_id: nid,
                                        from: WorkerState::Verifying,
                                        to: WorkerState::Failed,
                                        worker_epoch: None,
                                        worker_pgid: None,
                                        output_cas_hash: None,
                                        output_preview: None,
                                        budget_spent: Some(node.budget_spent),
                                        error: Some("critic_reject_max_revisions".to_string()),
                                    },
                                )?;
                                reap_node_and_advance_dag(
                                    state,
                                    &mut out,
                                    thread_id,
                                    turn_id,
                                    nid,
                                    WorkerState::Failed,
                                    node.budget_spent,
                                    fail_evt,
                                    now_ms,
                                )?;
                            }
                        }
                        CriticVerdict::EscalateToUser {
                            reason,
                            risk_summary,
                        } => {
                            let fail_evt = emit(
                                state,
                                &mut out,
                                Some(thread_id),
                                turn.trace_id,
                                smallvec![rev_evt],
                                now_ms,
                                EventActor::Verifier { node_id: nid },
                                EventPayload::WorkGraphNodeTransition {
                                    turn_id,
                                    node_id: nid,
                                    from: WorkerState::Verifying,
                                    to: WorkerState::Failed,
                                    worker_epoch: None,
                                    worker_pgid: None,
                                    output_cas_hash: None,
                                    output_preview: None,
                                    budget_spent: Some(node.budget_spent),
                                    error: Some(format!("critic_escalated: {reason}")),
                                },
                            )?;
                            reap_node_and_advance_dag(
                                state,
                                &mut out,
                                thread_id,
                                turn_id,
                                nid,
                                WorkerState::Failed,
                                node.budget_spent,
                                fail_evt,
                                now_ms,
                            )?;
                            out.effects.push(Effect::Notify {
                                urgency: NotificationUrgency::P1Action,
                                title: "Critic Escalation".to_string(),
                                body: format!("{reason}: {risk_summary}"),
                                route: Some("/work".to_string()),
                                dedup_key: format!("critic-escalate-{nid}"),
                                urgent: true,
                            });
                        }
                    }
                } else {
                    // Turn-level Critic verdict
                    if turn.state != TurnState::Verifying {
                        return Err(KernelError::Fsm(FsmError::IllegalTurnTransition {
                            from: turn.state,
                            to: TurnState::Completed,
                        }));
                    }
                    let rev_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        turn.last_event_id.into_iter().collect(),
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::CriticVerdictRecorded {
                            turn_id,
                            node_id: None,
                            generator_family,
                            critic_family,
                            revision_round: turn.revision_count,
                            verdict: verdict.clone(),
                        },
                    )?;
                    let (target, reason) = match verdict {
                        CriticVerdict::Pass { notes, .. } => {
                            (TurnState::Completed, Some(format!("critic_pass: {notes}")))
                        }
                        CriticVerdict::Revise {
                            retry_budget_ok, ..
                        } if retry_budget_ok && turn.revision_count < MAX_CRITIC_REVISIONS => {
                            (TurnState::Running, Some("critic_revise".to_string()))
                        }
                        CriticVerdict::Revise { .. } => (
                            TurnState::WaitingApproval,
                            Some("critic_escalate_max_revisions".to_string()),
                        ),
                        CriticVerdict::EscalateToUser { reason, .. } => {
                            (TurnState::WaitingApproval, Some(reason))
                        }
                    };
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![rev_evt],
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: TurnState::Verifying,
                            to: target,
                            reason,
                        },
                    )?;
                }
            }

            KernelInput::RecordNotification {
                urgency,
                channel,
                title,
                body,
                route,
                dedup_key,
                status,
                target_key,
                target_kind,
                target_id,
                watch_id,
                metadata_json,
                initial_triage_state,
            } => {
                let eff_initial_state =
                    initial_triage_state.unwrap_or(NotificationTriageState::Open);
                let existing_id = if eff_initial_state != NotificationTriageState::Resolved {
                    target_key.as_deref().and_then(|tk| {
                        state
                            .notifications
                            .iter()
                            .filter(|n| {
                                n.target_key.as_deref() == Some(tk)
                                    && n.triage_state.is_collapsible()
                            })
                            .max_by(|a, b| {
                                a.created_at_ms
                                    .cmp(&b.created_at_ms)
                                    .then_with(|| a.notification_id.cmp(&b.notification_id))
                            })
                            .map(|n| n.notification_id)
                    })
                } else {
                    None
                };
                let notification_id =
                    existing_id.unwrap_or_else(|| state.rng.next_notification_id(now_ms));
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::System,
                    EventPayload::NotificationDispatched {
                        notification_id,
                        urgency,
                        channel,
                        title,
                        body,
                        route,
                        dedup_key,
                        status,
                        target_key,
                        target_kind,
                        target_id,
                        watch_id,
                        metadata_json,
                        initial_triage_state,
                    },
                )?;
            }

            KernelInput::TriageNotification {
                notification_id,
                action,
                snoozed_until,
            } => {
                if !state
                    .notifications
                    .iter()
                    .any(|n| n.notification_id == notification_id)
                {
                    return Err(KernelError::NotificationNotFound(notification_id));
                }
                let now_rfc = format_rfc3339_utc_ms(now_ms);
                let (triage_state, next_snoozed_until, resolved_at) = match action {
                    NotificationTriageAction::Acknowledge => {
                        (NotificationTriageState::Acknowledged, None, None)
                    }
                    NotificationTriageAction::Dismiss => {
                        (NotificationTriageState::Dismissed, None, None)
                    }
                    NotificationTriageAction::Reopen => (NotificationTriageState::Open, None, None),
                    NotificationTriageAction::Resolve => {
                        (NotificationTriageState::Resolved, None, Some(now_rfc))
                    }
                    NotificationTriageAction::Snooze => {
                        let until = snoozed_until.ok_or_else(|| {
                            KernelError::InvalidInput(
                                "snooze action requires snoozed_until".to_string(),
                            )
                        })?;
                        (NotificationTriageState::Snoozed, Some(until), None)
                    }
                };
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "triage".to_string(),
                    },
                    EventPayload::NotificationTriaged {
                        notification_id,
                        triage_state,
                        snoozed_until: next_snoozed_until,
                        resolved_at,
                    },
                )?;
            }

            KernelInput::LinkNotificationThread {
                notification_id,
                thread_id,
            } => {
                if !state
                    .notifications
                    .iter()
                    .any(|n| n.notification_id == notification_id)
                {
                    return Err(KernelError::NotificationNotFound(notification_id));
                }
                if !state.threads.contains_key(&thread_id) {
                    return Err(KernelError::ThreadNotFound(thread_id));
                }
                let trace_id = state.rng.next_trace_id(now_ms);
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "triage".to_string(),
                    },
                    EventPayload::NotificationThreadLinked {
                        notification_id,
                        thread_id,
                    },
                )?;
            }

            KernelInput::ReconcileNotifications {
                target_key,
                watch_id,
            } => {
                let any_match = state.notifications.iter().any(|n| {
                    n.triage_state.is_reconcilable()
                        && ((target_key.is_some() && n.target_key == target_key)
                            || (watch_id.is_some() && n.watch_id == watch_id))
                });
                if any_match {
                    let trace_id = state.rng.next_trace_id(now_ms);
                    let resolved_at = format_rfc3339_utc_ms(now_ms);
                    emit(
                        state,
                        &mut out,
                        None,
                        trace_id,
                        SmallVec::new(),
                        now_ms,
                        EventActor::System,
                        EventPayload::NotificationsReconciled {
                            target_key,
                            watch_id,
                            resolved_at,
                        },
                    )?;
                }
            }

            KernelInput::RecordNotificationAnswer {
                notification_id,
                delivery_mode,
                delivery_status,
                target_ref,
                selected_option_id,
                selected_option_label,
                answer_text,
                error,
            } => {
                if !state
                    .notifications
                    .iter()
                    .any(|n| n.notification_id == notification_id)
                {
                    return Err(KernelError::NotificationNotFound(notification_id));
                }
                let trace_id = state.rng.next_trace_id(now_ms);
                let now_rfc = format_rfc3339_utc_ms(now_ms);
                let resolved_at = if delivery_status == DecisionDeliveryStatus::Delivered {
                    Some(now_rfc.clone())
                } else {
                    None
                };
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    SmallVec::new(),
                    now_ms,
                    EventActor::User {
                        device_id: "decision_inbox".to_string(),
                    },
                    EventPayload::NotificationAnswered {
                        notification_id,
                        delivery_mode,
                        delivery_status,
                        target_ref,
                        selected_option_id,
                        selected_option_label,
                        answer_text,
                        error,
                        attempted_at: now_rfc,
                        resolved_at,
                    },
                )?;
            }

            KernelInput::AppendThreadNotice {
                thread_id,
                text,
                model,
            } => {
                if text.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "thread notice text cannot be empty".to_string(),
                    ));
                }
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let parents: SmallVec<[EventId; 2]> = thread.last_event_id.into_iter().collect();
                let latest_turn = state
                    .turns
                    .values()
                    .filter(|t| t.thread_id == thread_id)
                    .max_by_key(|t| t.started_at_ms)
                    .cloned();

                let (turn_id, trace_id, extra_parent) = if let Some(turn) = latest_turn {
                    (turn.turn_id, turn.trace_id, None)
                } else {
                    // Thread has no turns yet: create a completed system turn so the message
                    // satisfies the `messages.turn_id -> turns(turn_id)` FK cleanly.
                    let turn_id = state.rng.next_turn_id(now_ms);
                    let trace_id = state.rng.next_trace_id(now_ms);
                    let user_msg_id = state.rng.next_message_id(now_ms);
                    let (notice_label, notice_reason) = if model.starts_with("triage:") {
                        ("[triage context]", "triage_context")
                    } else {
                        ("[watch update]", "watch_notice")
                    };
                    let u_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        parents.clone(),
                        now_ms,
                        EventActor::System,
                        EventPayload::UserMessageReceived {
                            turn_id,
                            message_id: user_msg_id,
                            text: notice_label.to_string(),
                            attachment_hashes: Vec::new(),
                            budget: BudgetEnvelope::default(),
                        },
                    )?;
                    let plan_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        smallvec![u_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: TurnState::Queued,
                            to: TurnState::Planning,
                            reason: Some(notice_reason.to_string()),
                        },
                    )?;
                    let run_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        smallvec![plan_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: TurnState::Planning,
                            to: TurnState::Running,
                            reason: Some(notice_reason.to_string()),
                        },
                    )?;
                    let done_evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        smallvec![run_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: TurnState::Running,
                            to: TurnState::Completed,
                            reason: Some(notice_reason.to_string()),
                        },
                    )?;
                    (turn_id, trace_id, Some(done_evt))
                };

                let message_id = state.rng.next_message_id(now_ms);
                let content_cas_hash = CasHash::from_bytes(text.as_bytes());
                let msg_parents = extra_parent
                    .map(|p| smallvec![p])
                    .unwrap_or_else(|| parents.clone());
                emit(
                    state,
                    &mut out,
                    Some(thread_id),
                    trace_id,
                    msg_parents,
                    now_ms,
                    EventActor::System,
                    EventPayload::AssistantMessageCompleted {
                        turn_id,
                        message_id,
                        text,
                        content_cas_hash: Some(content_cas_hash),
                        harness: HarnessKind::Mock,
                        model,
                    },
                )?;
            }

            KernelInput::RecordSecurityViolation {
                thread_id,
                turn_id,
                server,
                tool,
                rule,
                layer,
            } => {
                let trace_id = turn_id
                    .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
                    .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                let parents: SmallVec<[EventId; 2]> = thread_id
                    .and_then(|th| state.threads.get(&th).and_then(|t| t.last_event_id))
                    .into_iter()
                    .collect();
                emit(
                    state,
                    &mut out,
                    thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::System,
                    EventPayload::SecurityPolicyViolation {
                        attempted_server: server,
                        attempted_tool: tool,
                        rule,
                        layer,
                    },
                )?;
            }

            KernelInput::CheckBudgetWallClock { thread_id, turn_id } => {
                let turn = state
                    .turns
                    .get(&turn_id)
                    .ok_or(KernelError::TurnNotFound(turn_id))?
                    .clone();
                if turn.state.is_terminal() {
                    return Ok(out);
                }
                let elapsed = now_ms.saturating_sub(turn.started_at_ms).max(0) as u64;
                if elapsed > turn.budget.max_wall_clock_ms {
                    let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                    let reason = format!(
                        "wall clock budget exceeded ({elapsed}ms > {}ms)",
                        turn.budget.max_wall_clock_ms
                    );
                    let evt = emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::Orchestrator { turn_id },
                        EventPayload::TurnStateChanged {
                            turn_id,
                            from: turn.state,
                            to: TurnState::BudgetExhausted,
                            reason: Some(reason.clone()),
                        },
                    )?;
                    cancel_active_tools(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        evt,
                        now_ms,
                        &reason,
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        evt,
                        now_ms,
                        &reason,
                    )?;
                    cancel_active_nodes_for_turn(
                        state,
                        &mut out,
                        thread_id,
                        turn_id,
                        turn.trace_id,
                        evt,
                        now_ms,
                        &reason,
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason,
                    });
                }
            }

            KernelInput::MountThreadTools {
                thread_id,
                turn_id,
                tool_ids,
                reason,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let trace_id = turn_id
                    .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
                    .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                let parents: SmallVec<[EventId; 2]> = thread.last_event_id.into_iter().collect();

                let mut clean_new = Vec::new();
                for tid in &tool_ids {
                    if is_forbidden_server(tid) {
                        return Err(KernelError::InvalidInput(format!(
                            "forbidden server in mount_tools: {tid}"
                        )));
                    }
                    if let Some((srv, _)) = tid.split_once('.') {
                        let norm = normalize_server_name(srv);
                        if !state.allowed_servers.contains(&norm) && norm != "meridian" {
                            return Err(KernelError::InvalidInput(format!(
                                "server '{norm}' not in allowlist"
                            )));
                        }
                    }
                    if !thread.mounted_tools.iter().any(|x| x == tid)
                        && !clean_new.iter().any(|x| x == tid)
                    {
                        clean_new.push(tid.clone());
                    }
                }

                if !clean_new.is_empty() {
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::ToolsMounted {
                            turn_id,
                            tool_ids: clean_new,
                            reason,
                        },
                    )?;
                }
            }

            KernelInput::LoadThreadSkill {
                thread_id,
                turn_id,
                skill_id,
                reason,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let clean = skill_id.trim().to_string();
                if clean.is_empty() {
                    return Err(KernelError::InvalidInput("skill_id cannot be empty".into()));
                }
                let is_update = reason.as_deref() == Some("updated");
                if is_update || !thread.mounted_skills.iter().any(|s| s == &clean) {
                    let trace_id = turn_id
                        .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
                        .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                    let parents: SmallVec<[EventId; 2]> = turn_id
                        .and_then(|tid| state.turns.get(&tid).and_then(|t| t.last_event_id))
                        .or(thread.last_event_id)
                        .into_iter()
                        .collect();
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::SkillLoaded {
                            turn_id,
                            skill_id: clean,
                            reason,
                        },
                    )?;
                }
            }

            KernelInput::CompactThreadContext {
                thread_id,
                force,
                policy,
                precomputed_summary,
            } => {
                let thread = state
                    .threads
                    .get(&thread_id)
                    .ok_or(KernelError::ThreadNotFound(thread_id))?
                    .clone();
                let parent_comp = state
                    .compaction_nodes
                    .get(&thread_id)
                    .and_then(|v| v.last())
                    .cloned();
                let compacted_up_to = parent_comp.as_ref().map(|c| c.span_end_seq).unwrap_or(0);

                let msgs: Vec<CompactableTurnItem> = state
                    .messages
                    .get(&thread_id)
                    .map(|list| {
                        list.iter()
                            .filter(|m| m.stream_seq > compacted_up_to)
                            .map(|m| CompactableTurnItem {
                                turn_id: m.turn_id,
                                stream_seq: m.stream_seq,
                                role: m.role.clone(),
                                source_label: m.model.clone().unwrap_or_else(|| m.role.clone()),
                                content: m.content_text.clone(),
                                cas_hash: m.content_cas_hash.unwrap_or_else(|| {
                                    CasHash::from_bytes(m.content_text.as_bytes())
                                }),
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                // Protect any turn referenced by an active PendingReview Outbox Intent
                let protected_turns: std::collections::HashSet<TurnId> = state
                    .outbox_intents
                    .values()
                    .filter(|i| {
                        i.thread_id == Some(thread_id)
                            && i.approval_state == ApprovalState::PendingReview
                    })
                    .filter_map(|i| i.turn_id)
                    .collect();

                let compaction_id = state.rng.next_compaction_id(now_ms);
                let pol = policy.unwrap_or_default();
                if let Some(planned) = plan_compaction_with_summary(
                    thread_id,
                    compaction_id,
                    parent_comp.as_ref(),
                    &msgs,
                    &protected_turns,
                    &pol,
                    force,
                    now_ms,
                    precomputed_summary.as_ref(),
                ) {
                    // Persist raw message blobs for the compacted span into CAS so pointer stubs
                    // are ALWAYS verbatim-recallable via meridian.recall_cas!
                    for item in &msgs[..planned.kept_items_start_index] {
                        out.effects.push(Effect::PersistCasBlob {
                            hash: item.cas_hash,
                            media_type: "text/plain; charset=utf-8".to_string(),
                            bytes: item.content.as_bytes().to_vec(),
                        });
                    }
                    let trace_id = state.rng.next_trace_id(now_ms);
                    let parents: SmallVec<[EventId; 2]> =
                        thread.last_event_id.into_iter().collect();
                    let stubs_json = serde_json::to_string(&planned.node.pointer_stubs)
                        .unwrap_or_else(|_| "[]".to_string());
                    out.effects.push(Effect::PersistCasBlob {
                        hash: planned.node.summary_cas_hash,
                        media_type: "application/json".to_string(),
                        bytes: planned.cas_blob_bytes,
                    });
                    emit(
                        state,
                        &mut out,
                        Some(thread_id),
                        trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::ContextCompacted {
                            compaction_id: planned.node.compaction_id,
                            parent_compaction_id: planned.node.parent_compaction_id,
                            span_start_seq: planned.node.span_start_seq,
                            span_end_seq: planned.node.span_end_seq,
                            compaction_cas_hash: planned.node.summary_cas_hash,
                            summary_text: planned.node.summary_text,
                            pointer_stubs_json: stubs_json,
                            tokens_before: planned.node.tokens_before,
                            tokens_after: planned.node.tokens_after,
                        },
                    )?;
                }
            }

            KernelInput::RecordSprint3Event {
                thread_id,
                actor,
                payload,
            } => {
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents: SmallVec<[EventId; 2]> = thread_id
                    .and_then(|tid| state.threads.get(&tid).and_then(|t| t.last_event_id))
                    .into_iter()
                    .collect();
                emit(
                    state, &mut out, thread_id, trace_id, parents, now_ms, actor, payload,
                )?;
            }

            KernelInput::PublishArtifact {
                thread_id,
                turn_id,
                title,
                media_type,
                card_kind,
                cas_hash,
                raw_bytes,
                metadata_json,
                content_bytes,
            } => {
                if title.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "artifact title cannot be empty".to_string(),
                    ));
                }
                if media_type.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "artifact media_type cannot be empty".to_string(),
                    ));
                }
                if let Some(bytes) = content_bytes {
                    out.effects.push(Effect::PersistCasBlob {
                        hash: cas_hash,
                        media_type: media_type.clone(),
                        bytes,
                    });
                }
                let artifact_id = state.rng.next_artifact_id(now_ms);
                let (trace_id, parents, actor) = if let Some(tid) = turn_id {
                    if let Some(turn) = state.turns.get(&tid) {
                        (
                            turn.trace_id,
                            turn.last_event_id.into_iter().collect(),
                            EventActor::Orchestrator { turn_id: tid },
                        )
                    } else {
                        (
                            state.rng.next_trace_id(now_ms),
                            thread_id
                                .and_then(|th| state.threads.get(&th).and_then(|t| t.last_event_id))
                                .into_iter()
                                .collect(),
                            EventActor::System,
                        )
                    }
                } else {
                    (
                        state.rng.next_trace_id(now_ms),
                        thread_id
                            .and_then(|th| state.threads.get(&th).and_then(|t| t.last_event_id))
                            .into_iter()
                            .collect(),
                        EventActor::System,
                    )
                };
                emit(
                    state,
                    &mut out,
                    thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    actor,
                    EventPayload::ArtifactPublished {
                        artifact_id,
                        turn_id,
                        title,
                        media_type,
                        card_kind,
                        cas_hash,
                        raw_bytes,
                        metadata_json,
                    },
                )?;
            }

            KernelInput::RecordFeedback {
                thread_id,
                turn_id,
                target_event_id,
                target_id,
                signal,
                tag,
                note,
            } => {
                if target_id.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "feedback target_id cannot be empty".to_string(),
                    ));
                }
                let feedback_id = state.rng.next_feedback_id(now_ms);
                let mut parents: SmallVec<[EventId; 2]> = SmallVec::new();
                if let Some(ev_id) = target_event_id {
                    if state.causal_seq.contains_key(&ev_id) {
                        parents.push(ev_id);
                    }
                }
                if parents.is_empty() {
                    if let Some(tid) = turn_id {
                        if let Some(p) = state.turns.get(&tid).and_then(|t| t.last_event_id) {
                            parents.push(p);
                        }
                    } else if let Some(th) = thread_id {
                        if let Some(p) = state.threads.get(&th).and_then(|t| t.last_event_id) {
                            parents.push(p);
                        }
                    }
                }
                let trace_id = turn_id
                    .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
                    .unwrap_or_else(|| state.rng.next_trace_id(now_ms));
                emit(
                    state,
                    &mut out,
                    thread_id,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "feedback".to_string(),
                    },
                    EventPayload::FeedbackRecorded {
                        feedback_id,
                        target_event_id,
                        target_id,
                        turn_id,
                        signal,
                        tag,
                        note,
                    },
                )?;
            }

            KernelInput::StageReflectorProposal {
                kind,
                title,
                summary,
                target_skill_id,
                skill_diff_text,
                diff_cas_hash,
                eval_case_json,
                eval_case_cas_hash,
                source_feedback_ids,
                baseline_pass_bps,
                candidate_pass_bps,
                sandbox_verified,
            } => {
                if title.trim().is_empty() {
                    return Err(KernelError::InvalidInput(
                        "reflector proposal title cannot be empty".to_string(),
                    ));
                }
                if let (Some(diff), Some(h)) = (&skill_diff_text, diff_cas_hash) {
                    out.effects.push(Effect::PersistCasBlob {
                        hash: h,
                        media_type: "text/x-diff; charset=utf-8".to_string(),
                        bytes: diff.as_bytes().to_vec(),
                    });
                }
                if let (Some(eval_json), Some(h)) = (&eval_case_json, eval_case_cas_hash) {
                    out.effects.push(Effect::PersistCasBlob {
                        hash: h,
                        media_type: "application/json".to_string(),
                        bytes: eval_json.as_bytes().to_vec(),
                    });
                }
                let proposal_id = state.rng.next_reflector_proposal_id(now_ms);
                let trace_id = state.rng.next_trace_id(now_ms);
                let mut parents: SmallVec<[EventId; 2]> = SmallVec::new();
                for fid in &source_feedback_ids {
                    if let Some(rec) = state
                        .feedback_signals
                        .iter()
                        .find(|f| f.feedback_id.to_string() == *fid)
                    {
                        if parents.len() < 2 && state.causal_seq.contains_key(&rec.event_id) {
                            parents.push(rec.event_id);
                        }
                    }
                }
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::Proactive {
                        source_id: "weekly_reflector".to_string(),
                    },
                    EventPayload::ReflectorProposalStaged {
                        proposal_id,
                        proposal_kind: kind,
                        title,
                        summary,
                        target_skill_id,
                        skill_diff_text,
                        diff_cas_hash,
                        eval_case_json,
                        eval_case_cas_hash,
                        source_feedback_ids,
                        baseline_pass_bps,
                        candidate_pass_bps,
                        sandbox_verified,
                    },
                )?;
            }

            KernelInput::DecideReflectorProposal {
                proposal_id,
                approved,
                note,
            } => {
                let prop = state
                    .reflector_proposals
                    .get(&proposal_id)
                    .ok_or(KernelError::ReflectorProposalNotFound(proposal_id))?
                    .clone();
                if prop.status != ReflectorProposalStatus::Pending {
                    return Err(KernelError::InvalidInput(format!(
                        "reflector proposal {proposal_id} is already {:?}",
                        prop.status
                    )));
                }
                let trace_id = state.rng.next_trace_id(now_ms);
                let parents: SmallVec<[EventId; 2]> =
                    if state.causal_seq.contains_key(&prop.origin_event_id) {
                        smallvec![prop.origin_event_id]
                    } else {
                        SmallVec::new()
                    };
                emit(
                    state,
                    &mut out,
                    None,
                    trace_id,
                    parents,
                    now_ms,
                    EventActor::User {
                        device_id: "inbox".to_string(),
                    },
                    EventPayload::ReflectorProposalDecided {
                        proposal_id,
                        approved,
                        note,
                    },
                )?;
            }

            KernelInput::CrashRecover => {
                state.active_turn_contexts.clear();
                // 1. Recover active task nodes (docs/DESIGN.md §6.2):
                // Any node in Provisioning / Running / Verifying from a prior epoch fails cleanly
                // and reaps its budget lease.
                let active_nodes: Vec<TaskNodeRecord> = state
                    .task_nodes
                    .values()
                    .filter(|n| n.is_active_execution())
                    .cloned()
                    .collect();
                for node in active_nodes {
                    if let Some(turn) = state.turns.get(&node.turn_id).cloned() {
                        let parents: SmallVec<[EventId; 2]> =
                            turn.last_event_id.into_iter().collect();
                        let fail_evt = emit(
                            state,
                            &mut out,
                            Some(turn.thread_id),
                            turn.trace_id,
                            parents,
                            now_ms,
                            EventActor::System,
                            EventPayload::WorkGraphNodeTransition {
                                turn_id: node.turn_id,
                                node_id: node.node_id,
                                from: node.state,
                                to: WorkerState::Failed,
                                worker_epoch: None,
                                worker_pgid: None,
                                output_cas_hash: None,
                                output_preview: None,
                                budget_spent: Some(node.budget_spent),
                                error: Some("daemon_restarted".to_string()),
                            },
                        )?;
                        emit(
                            state,
                            &mut out,
                            Some(turn.thread_id),
                            turn.trace_id,
                            smallvec![fail_evt],
                            now_ms,
                            EventActor::System,
                            EventPayload::WorkGraphNodeTransition {
                                turn_id: node.turn_id,
                                node_id: node.node_id,
                                from: WorkerState::Failed,
                                to: WorkerState::Reaped,
                                worker_epoch: None,
                                worker_pgid: None,
                                output_cas_hash: None,
                                output_preview: None,
                                budget_spent: Some(node.budget_spent),
                                error: Some("daemon_restarted".to_string()),
                            },
                        )?;
                    }
                }

                // 2. Recover active non-waiting turns (WaitingApproval turns stay parked cleanly!)
                let active_turns: Vec<TurnRecord> = state
                    .turns
                    .values()
                    .filter(|t| !t.state.is_terminal() && t.state != TurnState::WaitingApproval)
                    .cloned()
                    .collect();
                for turn in active_turns {
                    let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                    let evt = emit(
                        state,
                        &mut out,
                        Some(turn.thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::TurnStateChanged {
                            turn_id: turn.turn_id,
                            from: turn.state,
                            to: TurnState::Interrupted,
                            reason: Some("daemon_restarted".to_string()),
                        },
                    )?;
                    let notice_id = state.rng.next_message_id(now_ms);
                    let notice_text = if turn.backgrounded {
                        "Background turn interrupted: meridiand restarted while work was still running. Send your message again to resume or retry."
                    } else {
                        "Turn interrupted: meridiand restarted while this turn was in progress. Send your message again to retry."
                    };
                    emit(
                        state,
                        &mut out,
                        Some(turn.thread_id),
                        turn.trace_id,
                        smallvec![evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::SystemNoticeRecorded {
                            turn_id: turn.turn_id,
                            message_id: notice_id,
                            text: notice_text.to_string(),
                            notice_kind: "daemon_restart".to_string(),
                        },
                    )?;
                    cancel_active_tools(
                        state,
                        &mut out,
                        turn.thread_id,
                        turn.turn_id,
                        turn.trace_id,
                        evt,
                        now_ms,
                        "daemon_restarted",
                    )?;
                    supersede_pending_approvals_for_turn(
                        state,
                        &mut out,
                        turn.thread_id,
                        turn.turn_id,
                        turn.trace_id,
                        evt,
                        now_ms,
                        "daemon_restarted",
                    )?;
                }

                // 3. Recover Outbox Intents (docs/DESIGN.md §6.5):
                // - Approved -> re-emit Effect::DispatchOutbox (zero lost approvals!)
                // - RetryBackoff -> dead-letter if MAX_OUTBOX_ATTEMPTS reached; if already due
                //   re-emit Effect::DispatchOutbox (future retries stay in RetryBackoff for the
                //   periodic runtime ticker to claim once retry_after_ms <= now_ms).
                // - LeaseAcquired / Executing / Reconciling -> transition to Uncertain + Reconcile!
                //   (NEVER blindly retry mid-flight non-idempotent side effects!)
                let intents: Vec<OutboxIntentRecord> =
                    state.outbox_intents.values().cloned().collect();
                for intent in intents {
                    match intent.outbox_state {
                        OutboxState::Approved => {
                            out.effects.push(Effect::DispatchOutbox {
                                intent_id: intent.intent_id,
                            });
                        }
                        OutboxState::RetryBackoff => {
                            if intent.attempts >= MAX_OUTBOX_ATTEMPTS {
                                let trace_id = intent_trace_id(state, &intent, now_ms);
                                emit(
                                    state,
                                    &mut out,
                                    intent.thread_id,
                                    trace_id,
                                    intent_parents(state, &intent),
                                    now_ms,
                                    EventActor::System,
                                    EventPayload::OutboxTransition {
                                        intent_id: intent.intent_id,
                                        from: OutboxState::RetryBackoff,
                                        to: OutboxState::DeadLettered,
                                        lease_owner: None,
                                        lease_expires_at_ms: None,
                                        retry_after_ms: None,
                                        remote_ref: None,
                                        error: Some("max_attempts_exceeded".to_string()),
                                    },
                                )?;
                            } else if intent.approval_state == ApprovalState::Approved
                                && intent
                                    .retry_after_ms
                                    .map(|after| now_ms >= after)
                                    .unwrap_or(true)
                            {
                                out.effects.push(Effect::DispatchOutbox {
                                    intent_id: intent.intent_id,
                                });
                            }
                        }
                        OutboxState::LeaseAcquired
                        | OutboxState::Executing
                        | OutboxState::Reconciling => {
                            let trace_id = intent_trace_id(state, &intent, now_ms);
                            emit(
                                state,
                                &mut out,
                                intent.thread_id,
                                trace_id,
                                intent_parents(state, &intent),
                                now_ms,
                                EventActor::System,
                                EventPayload::OutboxTransition {
                                    intent_id: intent.intent_id,
                                    from: intent.outbox_state,
                                    to: OutboxState::Uncertain,
                                    lease_owner: None,
                                    lease_expires_at_ms: None,
                                    retry_after_ms: None,
                                    remote_ref: None,
                                    error: Some("daemon_restarted_mid_dispatch".to_string()),
                                },
                            )?;
                            out.effects.push(Effect::ScheduleOutboxReconcile {
                                intent_id: intent.intent_id,
                            });
                        }
                        OutboxState::Uncertain => {
                            out.effects.push(Effect::ScheduleOutboxReconcile {
                                intent_id: intent.intent_id,
                            });
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok(out)
    }

    /// Deterministically applies a committed `EventEnvelope` to `KernelState`.
    /// Enforces strict causal acyclicity (`parent.global_seq < child.global_seq`) and FSM validity.
    pub fn apply_event(state: &mut KernelState, event: &EventEnvelope) -> Result<(), KernelError> {
        for parent in &event.causal_parents {
            match state.causal_seq.get(parent) {
                Some(&pseq) if pseq < event.global_seq => {}
                _ => {
                    return Err(KernelError::CausalViolation {
                        parent: *parent,
                        child: event.event_id,
                    });
                }
            }
        }

        state.causal_seq.insert(event.event_id, event.global_seq);
        if event.global_seq >= state.next_global_seq {
            state.next_global_seq = event.global_seq + 1;
        }

        if let Some(tid) = event.thread_id {
            if let Some(thread) = state.threads.get_mut(&tid) {
                if let Some(sseq) = event.stream_seq {
                    thread.last_stream_seq = thread.last_stream_seq.max(sseq);
                }
                thread.last_event_id = Some(event.event_id);
                thread.updated_at_ms = event.occurred_at_ms;
            }
        }

        match &event.payload {
            EventPayload::ThreadCreated {
                title,
                default_tier,
                harness_kind,
            } => {
                let thread_id = event.thread_id.ok_or_else(|| {
                    KernelError::InvalidInput("ThreadCreated missing thread_id".into())
                })?;
                let title_source = if title == DEFAULT_THREAD_TITLE {
                    ThreadTitleSource::Default
                } else {
                    ThreadTitleSource::User
                };
                state.threads.insert(
                    thread_id,
                    ThreadRecord {
                        thread_id,
                        title: title.clone(),
                        title_source,
                        default_tier: *default_tier,
                        harness_kind: *harness_kind,
                        external_conversation_id: None,
                        mounted_tools: Vec::new(),
                        mounted_skills: Vec::new(),
                        active_turn_id: None,
                        last_stream_seq: event.stream_seq.unwrap_or(1),
                        last_event_id: Some(event.event_id),
                        created_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                        archived: false,
                    },
                );
            }

            EventPayload::ThreadTitleUpdated { title, source } => {
                if let Some(tid) = event.thread_id
                    && let Some(thread) = state.threads.get_mut(&tid)
                {
                    thread.title = title.clone();
                    thread.title_source = *source;
                    thread.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::ThreadArchived { thread_id } => {
                if let Some(thread) = state.threads.get_mut(thread_id) {
                    thread.archived = true;
                }
            }

            EventPayload::ThreadExternalConversationLinked {
                harness_kind,
                external_conversation_id,
            } => {
                if let Some(tid) = event.thread_id {
                    if let Some(thread) = state.threads.get_mut(&tid) {
                        thread.harness_kind = *harness_kind;
                        thread.external_conversation_id = Some(external_conversation_id.clone());
                    }
                }
            }

            EventPayload::UserMessageReceived {
                turn_id,
                message_id,
                text,
                budget,
                ..
            } => {
                let thread_id = event.thread_id.ok_or_else(|| {
                    KernelError::InvalidInput("UserMessageReceived missing thread_id".into())
                })?;
                if let Some(thread) = state.threads.get_mut(&thread_id) {
                    thread.active_turn_id = Some(*turn_id);
                    if thread.title == DEFAULT_THREAD_TITLE
                        && let Some(snippet) = derive_fallback_title_snippet(text)
                    {
                        thread.title = snippet;
                        thread.title_source = ThreadTitleSource::FallbackSnippet;
                    }
                }
                state.turns.insert(
                    *turn_id,
                    TurnRecord {
                        turn_id: *turn_id,
                        thread_id,
                        trace_id: event.trace_id,
                        state: TurnState::Queued,
                        budget: *budget,
                        usage: BudgetUsage::default(),
                        revision_count: 0,
                        prefix_hash_t0: None,
                        prefix_hash_t1: None,
                        prefix_hash_t2: None,
                        user_prompt: text.clone(),
                        steering_directives: Vec::new(),
                        last_event_id: Some(event.event_id),
                        reason: None,
                        backgrounded: false,
                        backgrounded_at_ms: None,
                        worker_pgid: None,
                        started_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                    },
                );
                state
                    .messages
                    .entry(thread_id)
                    .or_default()
                    .push(MessageRecord {
                        message_id: *message_id,
                        thread_id,
                        turn_id: *turn_id,
                        role: "user".to_string(),
                        content_text: text.clone(),
                        content_cas_hash: None,
                        harness_kind: None,
                        model: None,
                        stream_seq: event.stream_seq.unwrap_or(0),
                        created_at_ms: event.occurred_at_ms,
                    });
            }

            EventPayload::TurnStateChanged {
                turn_id,
                from,
                to,
                reason,
            } => {
                validate_turn_transition(*from, *to)?;
                let turn = state
                    .turns
                    .get_mut(turn_id)
                    .ok_or(KernelError::TurnNotFound(*turn_id))?;
                if turn.state != *from {
                    return Err(KernelError::Fsm(FsmError::IllegalTurnTransition {
                        from: turn.state,
                        to: *to,
                    }));
                }
                if *from == TurnState::Verifying && *to == TurnState::Running {
                    turn.revision_count = turn.revision_count.saturating_add(1);
                }
                turn.state = *to;
                turn.reason = reason.clone();
                turn.last_event_id = Some(event.event_id);
                turn.updated_at_ms = event.occurred_at_ms;
                let thread_id = turn.thread_id;
                if to.is_terminal() {
                    state.active_turn_contexts.remove(turn_id);
                    if let Some(thread) = state.threads.get_mut(&thread_id) {
                        if thread.active_turn_id == Some(*turn_id) {
                            thread.active_turn_id = None;
                        }
                    }
                }
            }

            EventPayload::TurnBackgrounded { turn_id, .. } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.backgrounded = true;
                    turn.backgrounded_at_ms = Some(event.occurred_at_ms);
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::TurnProcessLinked { turn_id, pgid } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.worker_pgid = Some(*pgid);
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::SystemNoticeRecorded {
                turn_id,
                message_id,
                text,
                notice_kind,
            } => {
                let thread_id = event.thread_id.ok_or_else(|| {
                    KernelError::InvalidInput("SystemNoticeRecorded missing thread_id".into())
                })?;
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state
                    .messages
                    .entry(thread_id)
                    .or_default()
                    .push(MessageRecord {
                        message_id: *message_id,
                        thread_id,
                        turn_id: *turn_id,
                        role: "system".to_string(),
                        content_text: text.clone(),
                        content_cas_hash: None,
                        harness_kind: None,
                        model: Some(format!("system:{notice_kind}")),
                        stream_seq: event.stream_seq.unwrap_or(0),
                        created_at_ms: event.occurred_at_ms,
                    });
            }

            EventPayload::SteeringInjected {
                turn_id, directive, ..
            } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.steering_directives.push(directive.clone());
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::ContextCompiled {
                turn_id,
                prefix_hash_t0,
                prefix_hash_t1,
                prefix_hash_t2,
                ..
            } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.prefix_hash_t0 = Some(*prefix_hash_t0);
                    turn.prefix_hash_t1 = Some(*prefix_hash_t1);
                    turn.prefix_hash_t2 = Some(*prefix_hash_t2);
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::LlmStepCompleted {
                turn_id,
                input_tokens,
                cached_input_tokens,
                output_tokens,
                cost_microdollars,
                ..
            } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    let elapsed = event
                        .occurred_at_ms
                        .saturating_sub(turn.started_at_ms)
                        .max(0) as u64;
                    turn.usage.record_llm_step(
                        *input_tokens,
                        *cached_input_tokens,
                        *output_tokens,
                        *cost_microdollars,
                        elapsed,
                    );
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::AssistantMessageCompleted {
                turn_id,
                message_id,
                text,
                content_cas_hash,
                harness,
                model,
            } => {
                let thread_id = event.thread_id.ok_or_else(|| {
                    KernelError::InvalidInput("AssistantMessageCompleted missing thread_id".into())
                })?;
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state
                    .messages
                    .entry(thread_id)
                    .or_default()
                    .push(MessageRecord {
                        message_id: *message_id,
                        thread_id,
                        turn_id: *turn_id,
                        role: "assistant".to_string(),
                        content_text: text.clone(),
                        content_cas_hash: *content_cas_hash,
                        harness_kind: Some(*harness),
                        model: Some(model.clone()),
                        stream_seq: event.stream_seq.unwrap_or(0),
                        created_at_ms: event.occurred_at_ms,
                    });
            }

            EventPayload::ToolCallRequested {
                turn_id,
                call_id,
                server,
                tool,
                cap,
                args_json,
            } => {
                let thread_id = event.thread_id.ok_or_else(|| {
                    KernelError::InvalidInput("ToolCallRequested missing thread_id".into())
                })?;
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    let _ = turn.usage.reserve_tool_call(&turn.budget);
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state.tool_calls.insert(
                    *call_id,
                    ToolCallRecord {
                        call_id: *call_id,
                        thread_id,
                        turn_id: *turn_id,
                        server: server.clone(),
                        tool_name: tool.clone(),
                        capability_class: *cap,
                        state: ToolState::PendingPolicy,
                        args_json: args_json.clone(),
                        output_preview: None,
                        output_cas_hash: None,
                        error_text: None,
                        attempts: 0,
                        started_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                    },
                );
            }

            EventPayload::ToolCallTransition {
                turn_id,
                call_id,
                from,
                to,
                output_preview,
                output_cas_hash,
                error,
                ..
            } => {
                validate_tool_transition(*from, *to)?;
                let tc = state
                    .tool_calls
                    .get_mut(call_id)
                    .ok_or(KernelError::ToolCallNotFound(*call_id))?;
                if tc.state != *from {
                    return Err(KernelError::Fsm(FsmError::IllegalToolTransition {
                        from: tc.state,
                        to: *to,
                    }));
                }
                tc.state = *to;
                if *to == ToolState::Dispatched {
                    tc.attempts = tc.attempts.saturating_add(1);
                }
                if output_preview.is_some() {
                    tc.output_preview = output_preview.clone();
                }
                if output_cas_hash.is_some() {
                    tc.output_cas_hash = *output_cas_hash;
                }
                if error.is_some() {
                    tc.error_text = error.clone();
                }
                tc.updated_at_ms = event.occurred_at_ms;

                if let Some(turn) = state.turns.get_mut(turn_id) {
                    if *to == ToolState::Succeeded || *to == ToolState::Failed {
                        turn.usage.settle_tool_call();
                    } else if *to == ToolState::Denied || *to == ToolState::Cancelled {
                        turn.usage.release_tool_reservation();
                    }
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            // =================================================================
            // Sprint 2: Work Graph, Critic, Approvals, Outbox & Leases Replay
            // =================================================================
            EventPayload::WorkGraphNodeAdded {
                turn_id,
                node_id,
                parent_node_id,
                depth,
                priority,
                group_id,
                node_kind,
                speculative,
                require_verification,
                budget_lease,
            } => {
                if *depth > MAX_WORKER_DEPTH {
                    return Err(KernelError::Budget(BudgetError::RecursionDepthExceeded {
                        depth: *depth,
                        limit: MAX_WORKER_DEPTH,
                    }));
                }
                if *speculative && !node_kind.is_speculatively_safe() {
                    return Err(KernelError::SpeculativeWriteForbidden);
                }
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state.task_nodes.insert(
                    *node_id,
                    TaskNodeRecord {
                        node_id: *node_id,
                        turn_id: *turn_id,
                        parent_node_id: *parent_node_id,
                        depth: *depth,
                        priority: *priority,
                        group_id: group_id.clone(),
                        node_kind: node_kind.clone(),
                        state: WorkerState::Pending,
                        outcome_state: None,
                        speculative: *speculative,
                        promoted: false,
                        require_verification: *require_verification,
                        revision_count: 0,
                        budget_lease: *budget_lease,
                        budget_spent: BudgetUsage::default(),
                        lease_carved: false,
                        worker_epoch: None,
                        worker_pgid: None,
                        output_cas_hash: None,
                        output_preview: None,
                        error_text: None,
                        steering_directives: Vec::new(),
                        updated_at_ms: event.occurred_at_ms,
                    },
                );
            }

            EventPayload::WorkGraphEdgeAdded {
                turn_id,
                from,
                to,
                condition,
            } => {
                if *from == *to || can_reach(&state.task_edges, *turn_id, *to, *from) {
                    return Err(KernelError::CycleDetected {
                        from: *from,
                        to: *to,
                    });
                }
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state.task_edges.insert(
                    (*from, *to),
                    TaskEdgeRecord {
                        turn_id: *turn_id,
                        from_node_id: *from,
                        to_node_id: *to,
                        condition: condition.clone(),
                        satisfied: false,
                    },
                );
            }

            EventPayload::WorkGraphEdgeSatisfied { from, to, .. } => {
                if let Some(edge) = state.task_edges.get_mut(&(*from, *to)) {
                    edge.satisfied = true;
                }
            }

            EventPayload::WorkGraphNodeTransition {
                turn_id,
                node_id,
                from,
                to,
                worker_epoch,
                worker_pgid,
                output_cas_hash,
                output_preview,
                budget_spent,
                error,
            } => {
                validate_worker_transition(*from, *to)?;
                let (lease_to_carve, settle_info) = {
                    let node = state
                        .task_nodes
                        .get_mut(node_id)
                        .ok_or(KernelError::NodeNotFound(*node_id))?;
                    if node.state != *from {
                        return Err(KernelError::Fsm(FsmError::IllegalWorkerTransition {
                            from: node.state,
                            to: *to,
                        }));
                    }
                    if *from == WorkerState::Verifying && *to == WorkerState::Running {
                        node.revision_count = node.revision_count.saturating_add(1);
                    }
                    node.state = *to;
                    if matches!(
                        *to,
                        WorkerState::Succeeded
                            | WorkerState::Failed
                            | WorkerState::TimedOut
                            | WorkerState::Cancelled
                            | WorkerState::Skipped
                    ) {
                        node.outcome_state = Some(*to);
                    }
                    if worker_epoch.is_some() {
                        node.worker_epoch = worker_epoch.clone();
                    }
                    if worker_pgid.is_some() {
                        node.worker_pgid = *worker_pgid;
                    }
                    if output_cas_hash.is_some() {
                        node.output_cas_hash = *output_cas_hash;
                    }
                    if output_preview.is_some() {
                        node.output_preview = output_preview.clone();
                    }
                    if let Some(sp) = budget_spent {
                        node.budget_spent = *sp;
                    }
                    if error.is_some() {
                        node.error_text = error.clone();
                    }
                    node.updated_at_ms = event.occurred_at_ms;

                    let carve = if *to == WorkerState::Provisioning && !node.lease_carved {
                        node.lease_carved = true;
                        Some(node.budget_lease)
                    } else {
                        None
                    };
                    let settle = if *to == WorkerState::Reaped && node.lease_carved {
                        node.lease_carved = false;
                        Some((node.budget_lease, node.budget_spent))
                    } else {
                        None
                    };
                    (carve, settle)
                };

                if let Some(turn) = state.turns.get_mut(turn_id) {
                    if let Some(lease) = lease_to_carve {
                        turn.usage.carve_lease(&turn.budget, &lease)?;
                    }
                    if let Some((lease, spent)) = settle_info {
                        turn.usage.settle_lease(&lease, &spent);
                    }
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::WorkGraphNodePromoted { node_id, .. } => {
                if let Some(node) = state.task_nodes.get_mut(node_id) {
                    node.promoted = true;
                    node.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::WorkGraphNodeSteered {
                node_id, directive, ..
            } => {
                if let Some(node) = state.task_nodes.get_mut(node_id) {
                    node.steering_directives.push(directive.clone());
                    node.updated_at_ms = event.occurred_at_ms;
                }
            }

            EventPayload::CriticVerdictRecorded {
                turn_id,
                node_id,
                generator_family,
                critic_family,
                revision_round,
                verdict,
            } => {
                if let Some(turn) = state.turns.get_mut(turn_id) {
                    turn.last_event_id = Some(event.event_id);
                    turn.updated_at_ms = event.occurred_at_ms;
                }
                state.critic_verdicts.push(CriticVerdictRecord {
                    event_id: event.event_id,
                    turn_id: *turn_id,
                    node_id: *node_id,
                    generator_family: *generator_family,
                    critic_family: *critic_family,
                    revision_round: *revision_round,
                    verdict: verdict.clone(),
                    occurred_at_ms: event.occurred_at_ms,
                });
            }

            EventPayload::OutboxIntentStaged {
                intent_id,
                turn_id,
                call_id,
                idempotency_key,
                server,
                tool,
                payload_json,
                payload_cas_hash,
                preview_json,
                preview_card_cas_hash,
                high_risk,
                expires_at_ms,
            } => {
                state.intent_nonce = state.intent_nonce.saturating_add(1);
                if let Some(tid) = turn_id {
                    if let Some(turn) = state.turns.get_mut(tid) {
                        turn.last_event_id = Some(event.event_id);
                        turn.updated_at_ms = event.occurred_at_ms;
                    }
                }
                state.outbox_intents.insert(
                    *intent_id,
                    OutboxIntentRecord {
                        intent_id: *intent_id,
                        idempotency_key_hex: hex::encode(idempotency_key),
                        thread_id: event.thread_id,
                        turn_id: *turn_id,
                        call_id: *call_id,
                        origin_event_id: event.event_id,
                        server: server.clone(),
                        tool_name: tool.clone(),
                        revision: 1,
                        payload_blake3: *payload_cas_hash,
                        payload_json: payload_json.clone(),
                        payload_cas_hash: *payload_cas_hash,
                        preview_json: preview_json.clone(),
                        preview_card_cas_hash: *preview_card_cas_hash,
                        high_risk: *high_risk,
                        approval_state: ApprovalState::Drafted,
                        outbox_state: OutboxState::Staged,
                        stepup_verified: false,
                        lease_owner: None,
                        lease_expires_at_ms: None,
                        retry_after_ms: None,
                        attempts: 0,
                        remote_ref: None,
                        last_error: None,
                        expires_at_ms: *expires_at_ms,
                        created_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                    },
                );
            }

            EventPayload::ApprovalTransition {
                intent_id,
                revision,
                payload_blake3,
                payload_json,
                payload_cas_hash,
                preview_json,
                preview_card_cas_hash,
                from,
                to,
                stepup_verified,
                ..
            } => {
                validate_approval_transition(*from, *to)?;
                let intent = state
                    .outbox_intents
                    .get_mut(intent_id)
                    .ok_or(KernelError::IntentNotFound(*intent_id))?;
                if intent.approval_state != *from {
                    return Err(KernelError::Fsm(FsmError::IllegalApprovalTransition {
                        from: intent.approval_state,
                        to: *to,
                    }));
                }
                intent.approval_state = *to;
                intent.revision = *revision;
                intent.payload_blake3 = *payload_blake3;
                if let Some(pj) = payload_json {
                    intent.payload_json = pj.clone();
                }
                if let Some(ph) = payload_cas_hash {
                    intent.payload_cas_hash = *ph;
                }
                if let Some(pvj) = preview_json {
                    intent.preview_json = pvj.clone();
                }
                if let Some(pvh) = preview_card_cas_hash {
                    intent.preview_card_cas_hash = *pvh;
                }
                if *stepup_verified {
                    intent.stepup_verified = true;
                }
                intent.updated_at_ms = event.occurred_at_ms;
            }

            EventPayload::OutboxTransition {
                intent_id,
                from,
                to,
                lease_owner,
                lease_expires_at_ms,
                retry_after_ms,
                remote_ref,
                error,
            } => {
                validate_outbox_transition(*from, *to)?;
                let intent = state
                    .outbox_intents
                    .get_mut(intent_id)
                    .ok_or(KernelError::IntentNotFound(*intent_id))?;
                if intent.outbox_state != *from {
                    return Err(KernelError::Fsm(FsmError::IllegalOutboxTransition {
                        from: intent.outbox_state,
                        to: *to,
                    }));
                }
                intent.outbox_state = *to;
                if *to == OutboxState::LeaseAcquired {
                    intent.attempts = intent.attempts.saturating_add(1);
                }
                intent.lease_owner = lease_owner.clone();
                intent.lease_expires_at_ms = *lease_expires_at_ms;
                intent.retry_after_ms = *retry_after_ms;
                if remote_ref.is_some() {
                    intent.remote_ref = remote_ref.clone();
                }
                if error.is_some() {
                    intent.last_error = error.clone();
                }
                intent.updated_at_ms = event.occurred_at_ms;
            }

            EventPayload::CapabilityLeaseGranted {
                lease_id,
                server,
                tool_pattern,
                scope_json,
                max_uses,
                expires_at_ms,
            } => {
                state.capability_leases.insert(
                    *lease_id,
                    CapabilityLeaseRecord {
                        lease_id: *lease_id,
                        server: server.clone(),
                        tool_pattern: tool_pattern.clone(),
                        scope_json: scope_json.clone(),
                        max_uses: *max_uses,
                        used_count: 0,
                        expires_at_ms: *expires_at_ms,
                        revoked: false,
                        created_at_ms: event.occurred_at_ms,
                    },
                );
            }

            EventPayload::CapabilityLeaseUsed { lease_id, .. } => {
                if let Some(lease) = state.capability_leases.get_mut(lease_id) {
                    lease.used_count = lease.used_count.saturating_add(1);
                }
            }

            EventPayload::CapabilityLeaseRevoked { lease_id } => match lease_id {
                Some(lid) => {
                    if let Some(lease) = state.capability_leases.get_mut(lid) {
                        lease.revoked = true;
                    }
                }
                None => {
                    for lease in state.capability_leases.values_mut() {
                        lease.revoked = true;
                    }
                }
            },

            EventPayload::NotificationDispatched {
                notification_id,
                urgency,
                channel,
                title,
                body,
                route,
                dedup_key,
                status,
                target_key,
                target_kind,
                target_id,
                watch_id,
                metadata_json,
                initial_triage_state,
            } => {
                let now_rfc = format_rfc3339_utc_ms(event.occurred_at_ms);
                let (resolved_kind, resolved_id, resolved_key) = if let Some(tk) = target_key {
                    if let Some(parsed) = parse_target_key(tk) {
                        (
                            target_kind.clone().or(Some(parsed.kind)),
                            target_id.clone().or(Some(parsed.id)),
                            Some(tk.clone()),
                        )
                    } else {
                        (target_kind.clone(), target_id.clone(), Some(tk.clone()))
                    }
                } else if let Some(parsed) = derive_notification_target(title, dedup_key) {
                    (
                        target_kind.clone().or(Some(parsed.kind)),
                        target_id.clone().or(Some(parsed.id)),
                        Some(parsed.key),
                    )
                } else {
                    (target_kind.clone(), target_id.clone(), None)
                };

                let eff_initial = initial_triage_state.unwrap_or(NotificationTriageState::Open);
                let existing_idx = state
                    .notifications
                    .iter()
                    .position(|n| n.notification_id == *notification_id)
                    .or_else(|| {
                        if target_key.is_some() && eff_initial != NotificationTriageState::Resolved
                        {
                            let tk = target_key.as_deref();
                            state
                                .notifications
                                .iter()
                                .enumerate()
                                .filter(|(_, n)| {
                                    n.target_key.as_deref() == tk && n.triage_state.is_collapsible()
                                })
                                .max_by(|(_, a), (_, b)| {
                                    a.created_at_ms
                                        .cmp(&b.created_at_ms)
                                        .then_with(|| a.notification_id.cmp(&b.notification_id))
                                })
                                .map(|(idx, _)| idx)
                        } else {
                            None
                        }
                    });

                if let Some(idx) = existing_idx {
                    let existing = &mut state.notifications[idx];
                    let severity_escalated = *urgency < existing.urgency;
                    let state_changed = dedup_key != &existing.dedup_key;
                    let snooze_expired = existing.triage_state == NotificationTriageState::Snoozed
                        && is_snooze_expired(
                            existing.snoozed_until.as_deref(),
                            event.occurred_at_ms,
                        );
                    if (existing.triage_state == NotificationTriageState::Snoozed
                        && (severity_escalated || state_changed || snooze_expired))
                        || (existing.triage_state == NotificationTriageState::Acknowledged
                            && (severity_escalated || state_changed))
                    {
                        existing.triage_state = NotificationTriageState::Open;
                        existing.snoozed_until = None;
                    }
                    existing.urgency = *urgency;
                    existing.channel = channel.clone();
                    existing.title = title.clone();
                    existing.body = body.clone();
                    existing.route = route.clone();
                    existing.dedup_key = dedup_key.clone();
                    existing.status = status.clone();
                    existing.resolved_at = None;
                    if let Some(tk) = resolved_key {
                        existing.target_key = Some(tk);
                    }
                    if let Some(tkind) = resolved_kind {
                        existing.target_kind = Some(tkind);
                    }
                    if let Some(tid) = resolved_id {
                        existing.target_id = Some(tid);
                    }
                    if let Some(wid) = watch_id {
                        existing.watch_id = Some(wid.clone());
                    }
                    existing.occurrence_count = existing.occurrence_count.saturating_add(1);
                    existing.last_seen_at = Some(now_rfc);
                    if let Some(meta) = metadata_json {
                        existing.metadata_json = meta.clone();
                    }
                } else {
                    let resolved_at = if eff_initial == NotificationTriageState::Resolved {
                        Some(now_rfc.clone())
                    } else {
                        None
                    };
                    state.notifications.push(NotificationRecord {
                        notification_id: *notification_id,
                        urgency: *urgency,
                        channel: channel.clone(),
                        title: title.clone(),
                        body: body.clone(),
                        route: route.clone(),
                        dedup_key: dedup_key.clone(),
                        status: status.clone(),
                        created_at_ms: event.occurred_at_ms,
                        triage_state: eff_initial,
                        snoozed_until: None,
                        resolved_at,
                        target_key: resolved_key,
                        target_kind: resolved_kind,
                        target_id: resolved_id,
                        watch_id: watch_id.clone(),
                        thread_id: None,
                        occurrence_count: 1,
                        last_seen_at: Some(now_rfc),
                        metadata_json: metadata_json.clone().unwrap_or_else(|| "{}".to_string()),
                    });
                }
            }

            EventPayload::NotificationTriaged {
                notification_id,
                triage_state,
                snoozed_until,
                resolved_at,
            } => {
                if let Some(n) = state
                    .notifications
                    .iter_mut()
                    .find(|n| n.notification_id == *notification_id)
                {
                    n.triage_state = *triage_state;
                    n.snoozed_until = snoozed_until.clone();
                    n.resolved_at = resolved_at.clone();
                }
            }

            EventPayload::NotificationThreadLinked {
                notification_id,
                thread_id,
            } => {
                if let Some(n) = state
                    .notifications
                    .iter_mut()
                    .find(|n| n.notification_id == *notification_id)
                {
                    n.thread_id = Some(*thread_id);
                }
            }

            EventPayload::NotificationsReconciled {
                target_key,
                watch_id,
                resolved_at,
            } => {
                for n in &mut state.notifications {
                    if n.triage_state.is_reconcilable()
                        && ((target_key.is_some() && n.target_key == *target_key)
                            || (watch_id.is_some() && n.watch_id == *watch_id))
                    {
                        n.triage_state = NotificationTriageState::Resolved;
                        n.snoozed_until = None;
                        n.resolved_at = Some(resolved_at.clone());
                    }
                }
            }

            EventPayload::NotificationAnswered {
                notification_id,
                delivery_mode,
                delivery_status,
                target_ref,
                selected_option_id,
                selected_option_label,
                answer_text,
                error,
                attempted_at,
                resolved_at,
            } => {
                if let Some(n) = state
                    .notifications
                    .iter_mut()
                    .find(|n| n.notification_id == *notification_id)
                {
                    let delivery = DecisionDeliveryRecord {
                        status: *delivery_status,
                        mode: *delivery_mode,
                        target_ref: target_ref.clone(),
                        selected_option_id: selected_option_id.clone(),
                        selected_option_label: selected_option_label.clone(),
                        answer_text: answer_text.clone(),
                        error: error.clone(),
                        attempted_at: Some(attempted_at.clone()),
                        delivered_at: resolved_at.clone(),
                    };
                    n.metadata_json =
                        merge_notification_answer_metadata(&n.metadata_json, &delivery);
                    if *delivery_status == DecisionDeliveryStatus::Delivered {
                        n.triage_state = NotificationTriageState::Resolved;
                        n.snoozed_until = None;
                        n.resolved_at = resolved_at.clone();
                    }
                }
            }

            EventPayload::SecurityPolicyViolation {
                attempted_server,
                attempted_tool,
                rule,
                layer,
            } => {
                state.security_violations.push(SecurityViolationRecord {
                    event_id: event.event_id,
                    attempted_server: attempted_server.clone(),
                    attempted_tool: attempted_tool.clone(),
                    rule: rule.clone(),
                    layer: *layer,
                    occurred_at_ms: event.occurred_at_ms,
                });
            }

            EventPayload::ToolsMounted { tool_ids, .. } => {
                if let Some(tid) = event.thread_id {
                    if let Some(thread) = state.threads.get_mut(&tid) {
                        for tool_id in tool_ids {
                            if !thread.mounted_tools.iter().any(|x| x == tool_id) {
                                thread.mounted_tools.push(tool_id.clone());
                            }
                        }
                    }
                }
            }

            EventPayload::SkillLoaded { skill_id, .. } => {
                if let Some(tid) = event.thread_id {
                    if let Some(thread) = state.threads.get_mut(&tid) {
                        if !thread.mounted_skills.iter().any(|x| x == skill_id) {
                            thread.mounted_skills.push(skill_id.clone());
                        }
                    }
                }
            }

            EventPayload::ContextCompacted {
                compaction_id,
                parent_compaction_id,
                span_start_seq,
                span_end_seq,
                compaction_cas_hash,
                summary_text,
                pointer_stubs_json,
                tokens_before,
                tokens_after,
            } => {
                if let Some(tid) = event.thread_id {
                    let pointer_stubs: Vec<CasPointerStub> =
                        serde_json::from_str(pointer_stubs_json).unwrap_or_default();
                    state
                        .compaction_nodes
                        .entry(tid)
                        .or_default()
                        .push(CompactionNode {
                            compaction_id: *compaction_id,
                            thread_id: tid,
                            parent_compaction_id: *parent_compaction_id,
                            span_start_seq: *span_start_seq,
                            span_end_seq: *span_end_seq,
                            summary_cas_hash: *compaction_cas_hash,
                            summary_text: summary_text.clone(),
                            pointer_stubs,
                            tokens_before: *tokens_before,
                            tokens_after: *tokens_after,
                            created_at_ms: event.occurred_at_ms,
                        });
                }
            }

            EventPayload::ArtifactPublished {
                artifact_id,
                turn_id,
                title,
                media_type,
                card_kind,
                cas_hash,
                raw_bytes,
                metadata_json,
            } => {
                state.artifacts.insert(
                    *artifact_id,
                    ArtifactRecord {
                        artifact_id: *artifact_id,
                        thread_id: event.thread_id,
                        turn_id: *turn_id,
                        origin_event_id: Some(event.event_id),
                        title: title.clone(),
                        media_type: media_type.clone(),
                        card_kind: card_kind.clone(),
                        cas_hash: *cas_hash,
                        raw_bytes: *raw_bytes,
                        metadata_json: metadata_json.clone(),
                        created_at_ms: event.occurred_at_ms,
                    },
                );
                if let Some(tid) = turn_id {
                    if let Some(turn) = state.turns.get_mut(tid) {
                        turn.last_event_id = Some(event.event_id);
                        turn.updated_at_ms = event.occurred_at_ms;
                    }
                }
            }

            EventPayload::FeedbackRecorded {
                feedback_id,
                target_event_id,
                target_id,
                turn_id,
                signal,
                tag,
                note,
            } => {
                state.feedback_signals.push(FeedbackRecord {
                    feedback_id: *feedback_id,
                    event_id: event.event_id,
                    target_event_id: *target_event_id,
                    target_id: target_id.clone(),
                    thread_id: event.thread_id,
                    turn_id: *turn_id,
                    signal: *signal,
                    tag: tag.clone(),
                    note: note.clone(),
                    created_at_ms: event.occurred_at_ms,
                });
            }

            EventPayload::ReflectorProposalStaged {
                proposal_id,
                proposal_kind,
                title,
                summary,
                target_skill_id,
                skill_diff_text,
                diff_cas_hash,
                eval_case_json,
                eval_case_cas_hash,
                source_feedback_ids,
                baseline_pass_bps,
                candidate_pass_bps,
                sandbox_verified,
            } => {
                state.reflector_proposals.insert(
                    *proposal_id,
                    ReflectorProposalRecord {
                        proposal_id: *proposal_id,
                        origin_event_id: event.event_id,
                        kind: *proposal_kind,
                        title: title.clone(),
                        summary: summary.clone(),
                        target_skill_id: target_skill_id.clone(),
                        skill_diff_text: skill_diff_text.clone(),
                        diff_cas_hash: *diff_cas_hash,
                        eval_case_json: eval_case_json.clone(),
                        eval_case_cas_hash: *eval_case_cas_hash,
                        source_feedback_ids: source_feedback_ids.clone(),
                        baseline_pass_bps: *baseline_pass_bps,
                        candidate_pass_bps: *candidate_pass_bps,
                        sandbox_verified: *sandbox_verified,
                        status: ReflectorProposalStatus::Pending,
                        review_note: None,
                        created_at_ms: event.occurred_at_ms,
                        reviewed_at_ms: None,
                    },
                );
            }

            EventPayload::ReflectorProposalDecided {
                proposal_id,
                approved,
                note,
            } => {
                if let Some(prop) = state.reflector_proposals.get_mut(proposal_id) {
                    prop.status = if *approved {
                        ReflectorProposalStatus::Promoted
                    } else {
                        ReflectorProposalStatus::Dismissed
                    };
                    prop.review_note = note.clone();
                    prop.reviewed_at_ms = Some(event.occurred_at_ms);
                }
            }

            EventPayload::MemoryClaimRecorded { .. }
            | EventPayload::MemoryClaimPinned { .. }
            | EventPayload::MemoryProposalSubmitted { .. }
            | EventPayload::MemoryProposalDecided { .. }
            | EventPayload::CadenceUpserted { .. }
            | EventPayload::CadenceFired { .. }
            | EventPayload::SentinelUpserted { .. }
            | EventPayload::SentinelEvaluated { .. } => {}
        }

        Ok(())
    }
}

// =============================================================================
// Internal Pure Kernel Helpers
// =============================================================================

#[allow(clippy::too_many_arguments)]
fn emit(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: Option<ThreadId>,
    trace_id: TraceId,
    causal_parents: SmallVec<[EventId; 2]>,
    occurred_at_ms: TimestampMs,
    actor: EventActor,
    payload: EventPayload,
) -> Result<EventId, KernelError> {
    let global_seq = state.next_global_seq;
    let stream_seq = thread_id.map(|tid| {
        state
            .threads
            .get(&tid)
            .map(|t| t.last_stream_seq + 1)
            .unwrap_or(1)
    });
    let event_id = state.rng.next_event_id(occurred_at_ms);
    let envelope = EventEnvelope {
        global_seq,
        event_id,
        thread_id,
        stream_seq,
        trace_id,
        causal_parents,
        occurred_at_ms,
        actor,
        payload,
    };
    Kernel::apply_event(state, &envelope)?;
    out.events.push(envelope);
    Ok(event_id)
}

fn build_preview_card_json(
    server: &str,
    tool: &str,
    canonical_payload_json: &str,
    high_risk: bool,
    revision: u32,
    payload_blake3: CasHash,
) -> String {
    let payload_val: serde_json::Value =
        serde_json::from_str(canonical_payload_json).unwrap_or(serde_json::Value::Null);
    let summary = format!(
        "{} draft for {server}.{tool} (rev {revision})",
        if high_risk { "High-risk" } else { "External" }
    );
    serde_json::json!({
        "card_type": "approval",
        "server": server,
        "tool": tool,
        "high_risk": high_risk,
        "revision": revision,
        "payload_blake3": payload_blake3.to_hex(),
        "summary": summary,
        "payload": payload_val,
    })
    .to_string()
}

#[allow(clippy::too_many_arguments)]
fn stage_outbox_intent_inner(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: Option<TurnId>,
    call_id: Option<CallId>,
    trace_id: TraceId,
    parent_event: EventId,
    server: &str,
    tool: &str,
    args_json: &str,
    high_risk: bool,
    ttl_ms: Option<i64>,
    now_ms: TimestampMs,
) -> Result<OutboxIntentId, KernelError> {
    stage_outbox_intent_inner_opt_parent(
        state,
        out,
        Some(thread_id),
        turn_id,
        call_id,
        trace_id,
        Some(parent_event),
        server,
        tool,
        args_json,
        high_risk,
        ttl_ms,
        now_ms,
    )
}

#[allow(clippy::too_many_arguments)]
fn stage_outbox_intent_inner_opt_parent(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: Option<ThreadId>,
    turn_id: Option<TurnId>,
    call_id: Option<CallId>,
    trace_id: TraceId,
    parent_event: Option<EventId>,
    server: &str,
    tool: &str,
    args_json: &str,
    high_risk: bool,
    ttl_ms: Option<i64>,
    now_ms: TimestampMs,
) -> Result<OutboxIntentId, KernelError> {
    let norm_server = normalize_server_name(server);
    let (canon_json, payload_blake3) =
        canonicalize_json_str(args_json).map_err(|e| KernelError::InvalidJson(e.to_string()))?;
    let intent_id = state.rng.next_intent_id(now_ms);
    let nonce = state.intent_nonce.saturating_add(1);
    let key_thread_id = thread_id.unwrap_or_else(|| ThreadId::from_parts(0, 0));
    let idempotency_key = derive_idempotency_key(
        key_thread_id,
        &norm_server,
        tool,
        canon_json.as_bytes(),
        nonce,
    );
    let preview_json = build_preview_card_json(
        &norm_server,
        tool,
        &canon_json,
        high_risk,
        1,
        payload_blake3,
    );
    let preview_hash = CasHash::from_bytes(preview_json.as_bytes());
    let effective_ttl = ttl_ms.unwrap_or(if high_risk {
        HIGH_RISK_APPROVAL_TTL_MS
    } else {
        DEFAULT_APPROVAL_TTL_MS
    });
    let expires_at_ms = now_ms.saturating_add(effective_ttl.max(1_000));

    // Persist CAS blobs BEFORE committing events (foreign-key integrity!)
    out.effects.push(Effect::PersistCasBlob {
        hash: payload_blake3,
        media_type: "application/json".to_string(),
        bytes: canon_json.as_bytes().to_vec(),
    });
    out.effects.push(Effect::PersistCasBlob {
        hash: preview_hash,
        media_type: "application/vnd.meridian.card+json".to_string(),
        bytes: preview_json.as_bytes().to_vec(),
    });

    let actor = match turn_id {
        Some(tid) => EventActor::Orchestrator { turn_id: tid },
        None => EventActor::System,
    };

    let staged_evt = emit(
        state,
        out,
        thread_id,
        trace_id,
        parent_event.into_iter().collect(),
        now_ms,
        actor.clone(),
        EventPayload::OutboxIntentStaged {
            intent_id,
            turn_id,
            call_id,
            idempotency_key,
            server: norm_server.clone(),
            tool: tool.to_string(),
            payload_json: canon_json,
            payload_cas_hash: payload_blake3,
            preview_json,
            preview_card_cas_hash: preview_hash,
            high_risk,
            expires_at_ms,
        },
    )?;

    let pending_evt = emit(
        state,
        out,
        thread_id,
        trace_id,
        smallvec![staged_evt],
        now_ms,
        EventActor::System,
        EventPayload::ApprovalTransition {
            intent_id,
            revision: 1,
            payload_blake3,
            payload_json: None,
            payload_cas_hash: None,
            preview_json: None,
            preview_card_cas_hash: None,
            from: ApprovalState::Drafted,
            to: ApprovalState::PendingReview,
            stepup_verified: false,
            note: Some("preview_rendered".to_string()),
        },
    )?;

    // Check narrowly scoped standing capability lease (NEVER for high-risk!)
    let matching_lease = if !high_risk {
        state
            .capability_leases
            .values()
            .find(|l| l.matches(&norm_server, tool, now_ms))
            .map(|l| l.lease_id)
    } else {
        None
    };

    if let Some(lease_id) = matching_lease {
        let used_evt = emit(
            state,
            out,
            thread_id,
            trace_id,
            smallvec![pending_evt],
            now_ms,
            EventActor::System,
            EventPayload::CapabilityLeaseUsed {
                lease_id,
                intent_id,
            },
        )?;
        let appr_evt = emit(
            state,
            out,
            thread_id,
            trace_id,
            smallvec![used_evt],
            now_ms,
            EventActor::System,
            EventPayload::ApprovalTransition {
                intent_id,
                revision: 1,
                payload_blake3,
                payload_json: None,
                payload_cas_hash: None,
                preview_json: None,
                preview_card_cas_hash: None,
                from: ApprovalState::PendingReview,
                to: ApprovalState::Approved,
                stepup_verified: false,
                note: Some(format!("standing_lease:{lease_id}")),
            },
        )?;
        emit(
            state,
            out,
            thread_id,
            trace_id,
            smallvec![appr_evt],
            now_ms,
            EventActor::System,
            EventPayload::OutboxTransition {
                intent_id,
                from: OutboxState::Staged,
                to: OutboxState::Approved,
                lease_owner: None,
                lease_expires_at_ms: None,
                retry_after_ms: None,
                remote_ref: None,
                error: None,
            },
        )?;
        out.effects.push(Effect::DispatchOutbox { intent_id });
    } else {
        if let Some(tid) = turn_id {
            if let Some(turn) = state.turns.get(&tid).cloned() {
                if matches!(turn.state, TurnState::Running | TurnState::WaitingWorkers) {
                    emit(
                        state,
                        out,
                        thread_id,
                        trace_id,
                        smallvec![pending_evt],
                        now_ms,
                        EventActor::Orchestrator { turn_id: tid },
                        EventPayload::TurnStateChanged {
                            turn_id: tid,
                            from: turn.state,
                            to: TurnState::WaitingApproval,
                            reason: Some(format!("awaiting_approval:{intent_id}")),
                        },
                    )?;
                }
            }
        }
        out.effects.push(Effect::Notify {
            urgency: NotificationUrgency::P1Action,
            title: if high_risk {
                format!("High-Risk Approval Required: {norm_server}.{tool}")
            } else {
                format!("Approval Needed: {norm_server}.{tool}")
            },
            body: format!(
                "Draft rev 1 ({}…) awaiting review in Meridian Inbox.",
                &payload_blake3.to_hex()[..12]
            ),
            route: Some(format!("/inbox/approval/{intent_id}")),
            dedup_key: format!("approval-{intent_id}"),
            urgent: high_risk,
        });
    }

    Ok(intent_id)
}

fn intent_trace_id(
    state: &mut KernelState,
    intent: &OutboxIntentRecord,
    now_ms: TimestampMs,
) -> TraceId {
    intent
        .turn_id
        .and_then(|tid| state.turns.get(&tid).map(|t| t.trace_id))
        .unwrap_or_else(|| state.rng.next_trace_id(now_ms))
}

fn intent_parents(state: &KernelState, intent: &OutboxIntentRecord) -> SmallVec<[EventId; 2]> {
    if let Some(tid) = intent.thread_id {
        if let Some(last) = state.threads.get(&tid).and_then(|t| t.last_event_id) {
            return smallvec![last];
        }
    }
    smallvec![intent.origin_event_id]
}

fn expire_single_intent(
    state: &mut KernelState,
    out: &mut StepOutcome,
    intent: &OutboxIntentRecord,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let trace_id = intent_trace_id(state, intent, now_ms);
    let parents = intent_parents(state, intent);
    let exp_evt = emit(
        state,
        out,
        intent.thread_id,
        trace_id,
        parents,
        now_ms,
        EventActor::System,
        EventPayload::ApprovalTransition {
            intent_id: intent.intent_id,
            revision: intent.revision,
            payload_blake3: intent.payload_blake3,
            payload_json: None,
            payload_cas_hash: None,
            preview_json: None,
            preview_card_cas_hash: None,
            from: ApprovalState::PendingReview,
            to: ApprovalState::Expired,
            stepup_verified: false,
            note: Some("ttl_elapsed".to_string()),
        },
    )?;
    let cancel_evt = emit(
        state,
        out,
        intent.thread_id,
        trace_id,
        smallvec![exp_evt],
        now_ms,
        EventActor::System,
        EventPayload::OutboxTransition {
            intent_id: intent.intent_id,
            from: intent.outbox_state,
            to: OutboxState::Cancelled,
            lease_owner: None,
            lease_expires_at_ms: None,
            retry_after_ms: None,
            remote_ref: None,
            error: Some("approval_expired".to_string()),
        },
    )?;
    deny_associated_tool_call(
        state,
        out,
        intent,
        trace_id,
        cancel_evt,
        "approval_expired".to_string(),
        now_ms,
    )?;
    maybe_resume_turn_after_approval_resolved(state, out, intent, trace_id, cancel_evt, now_ms)?;
    Ok(())
}

fn deny_associated_tool_call(
    state: &mut KernelState,
    out: &mut StepOutcome,
    intent: &OutboxIntentRecord,
    trace_id: TraceId,
    parent: EventId,
    reason: String,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
        if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
            if !tc.state.is_terminal()
                && validate_tool_transition(tc.state, ToolState::Denied).is_ok()
            {
                emit(
                    state,
                    out,
                    intent.thread_id,
                    trace_id,
                    smallvec![parent],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallTransition {
                        turn_id,
                        call_id,
                        server: tc.server,
                        tool: tc.tool_name,
                        cap: tc.capability_class,
                        from: tc.state,
                        to: ToolState::Denied,
                        output_preview: None,
                        output_cas_hash: None,
                        error: Some(reason),
                    },
                )?;
            }
        }
    }
    Ok(())
}

fn maybe_resume_turn_after_approval_resolved(
    state: &mut KernelState,
    out: &mut StepOutcome,
    intent: &OutboxIntentRecord,
    trace_id: TraceId,
    parent: EventId,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let Some(turn_id) = intent.turn_id else {
        return Ok(());
    };
    let Some(turn) = state.turns.get(&turn_id).cloned() else {
        return Ok(());
    };
    if turn.state != TurnState::WaitingApproval {
        return Ok(());
    }
    let any_other_pending = state
        .outbox_intents
        .values()
        .any(|i| i.turn_id == Some(turn_id) && i.approval_state == ApprovalState::PendingReview);
    if !any_other_pending {
        emit(
            state,
            out,
            intent.thread_id,
            trace_id,
            smallvec![parent],
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::TurnStateChanged {
                turn_id,
                from: TurnState::WaitingApproval,
                to: TurnState::Running,
                reason: Some("approval_resolved".to_string()),
            },
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn supersede_pending_approvals_for_turn(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    trace_id: TraceId,
    parent_event: EventId,
    now_ms: TimestampMs,
    reason: &str,
) -> Result<(), KernelError> {
    let pending: Vec<OutboxIntentRecord> = state
        .outbox_intents
        .values()
        .filter(|i| i.turn_id == Some(turn_id) && i.approval_state == ApprovalState::PendingReview)
        .cloned()
        .collect();
    for intent in pending {
        let sup_evt = emit(
            state,
            out,
            Some(thread_id),
            trace_id,
            smallvec![parent_event],
            now_ms,
            EventActor::System,
            EventPayload::ApprovalTransition {
                intent_id: intent.intent_id,
                revision: intent.revision,
                payload_blake3: intent.payload_blake3,
                payload_json: None,
                payload_cas_hash: None,
                preview_json: None,
                preview_card_cas_hash: None,
                from: ApprovalState::PendingReview,
                to: ApprovalState::Superseded,
                stepup_verified: false,
                note: Some(reason.to_string()),
            },
        )?;
        if intent.outbox_state == OutboxState::Staged {
            emit(
                state,
                out,
                Some(thread_id),
                trace_id,
                smallvec![sup_evt],
                now_ms,
                EventActor::System,
                EventPayload::OutboxTransition {
                    intent_id: intent.intent_id,
                    from: OutboxState::Staged,
                    to: OutboxState::Cancelled,
                    lease_owner: None,
                    lease_expires_at_ms: None,
                    retry_after_ms: None,
                    remote_ref: None,
                    error: Some(format!("superseded: {reason}")),
                },
            )?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn dead_letter_ambiguous(
    state: &mut KernelState,
    out: &mut StepOutcome,
    intent: &OutboxIntentRecord,
    trace_id: TraceId,
    parents: SmallVec<[EventId; 2]>,
    reason: String,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let dl_evt = emit(
        state,
        out,
        intent.thread_id,
        trace_id,
        parents,
        now_ms,
        EventActor::System,
        EventPayload::OutboxTransition {
            intent_id: intent.intent_id,
            from: intent.outbox_state,
            to: OutboxState::DeadLettered,
            lease_owner: None,
            lease_expires_at_ms: None,
            retry_after_ms: None,
            remote_ref: None,
            error: Some(reason.clone()),
        },
    )?;
    if let (Some(call_id), Some(turn_id)) = (intent.call_id, intent.turn_id) {
        if let Some(tc) = state.tool_calls.get(&call_id).cloned() {
            if !tc.state.is_terminal()
                && validate_tool_transition(tc.state, ToolState::Failed).is_ok()
            {
                let _ = emit(
                    state,
                    out,
                    intent.thread_id,
                    trace_id,
                    smallvec![dl_evt],
                    now_ms,
                    EventActor::Orchestrator { turn_id },
                    EventPayload::ToolCallTransition {
                        turn_id,
                        call_id,
                        server: tc.server,
                        tool: tc.tool_name,
                        cap: tc.capability_class,
                        from: tc.state,
                        to: ToolState::Failed,
                        output_preview: None,
                        output_cas_hash: None,
                        error: Some(format!("dead_lettered: {reason}")),
                    },
                );
            }
        }
    }
    out.effects.push(Effect::Notify {
        urgency: NotificationUrgency::P0Critical,
        title: format!(
            "Ambiguous Dispatch After Crash: {}.{}",
            intent.server, intent.tool_name
        ),
        body: format!(
            "Verify remotely before retrying ({reason}). Options in Inbox: Confirm Already Sent / Retry Once / Discard."
        ),
        route: Some(format!("/inbox/approval/{}", intent.intent_id)),
        dedup_key: format!("outbox-deadletter-{}", intent.intent_id),
        urgent: true,
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn add_work_graph_node_inner(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    parent_node_id: Option<NodeId>,
    priority: u8,
    group_id: Option<String>,
    mut node_kind: NodeKind,
    speculative: bool,
    require_verification: bool,
    budget_lease: BudgetEnvelope,
    now_ms: TimestampMs,
) -> Result<NodeId, KernelError> {
    let turn = state
        .turns
        .get(&turn_id)
        .ok_or(KernelError::TurnNotFound(turn_id))?
        .clone();
    if turn.thread_id != thread_id || turn.state.is_terminal() {
        return Err(KernelError::TurnNotFound(turn_id));
    }

    let (depth, parent_caps) = match parent_node_id {
        Some(pid) => {
            let parent = state
                .task_nodes
                .get(&pid)
                .ok_or(KernelError::NodeNotFound(pid))?;
            if parent.turn_id != turn_id {
                return Err(KernelError::NodeNotFound(pid));
            }
            (
                parent.depth.saturating_add(1),
                parent.node_kind.effective_caps(),
            )
        }
        None => (1u8, CapabilityMask::ORCHESTRATOR),
    };

    let depth_limit = turn.budget.max_recursion_depth.min(MAX_WORKER_DEPTH);
    if depth > depth_limit {
        return Err(KernelError::Budget(BudgetError::RecursionDepthExceeded {
            depth,
            limit: depth_limit,
        }));
    }

    // Enforce capability mask intersection: child worker can NEVER escalate beyond parent!
    if let NodeKind::Subagent { ref mut caps, .. } = node_kind {
        *caps = caps.intersect(parent_caps);
    }

    // Speculative execution rule: strictly read-only nodes only!
    if speculative && !node_kind.is_speculatively_safe() {
        return Err(KernelError::SpeculativeWriteForbidden);
    }

    // Enforce cross-family invariant on explicit Verifier nodes too
    if let NodeKind::Verifier {
        generator_family,
        critic_family,
        ..
    } = &node_kind
    {
        if generator_family == critic_family {
            return Err(KernelError::SameFamilyCriticForbidden {
                family: *generator_family,
            });
        }
    }

    let node_id = state.rng.next_node_id(now_ms);
    let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
    let add_evt = emit(
        state,
        out,
        Some(thread_id),
        turn.trace_id,
        parents,
        now_ms,
        EventActor::Orchestrator { turn_id },
        EventPayload::WorkGraphNodeAdded {
            turn_id,
            node_id,
            parent_node_id,
            depth,
            priority,
            group_id,
            node_kind,
            speculative,
            require_verification,
            budget_lease,
        },
    )?;

    if turn.state == TurnState::Running {
        emit(
            state,
            out,
            Some(thread_id),
            turn.trace_id,
            smallvec![add_evt],
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::TurnStateChanged {
                turn_id,
                from: TurnState::Running,
                to: TurnState::WaitingWorkers,
                reason: Some("spawn_subgraph".to_string()),
            },
        )?;
    }

    Ok(node_id)
}

#[allow(clippy::too_many_arguments)]
fn add_work_graph_edge_inner(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    from: NodeId,
    to: NodeId,
    condition: EdgeCondition,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let from_node = state
        .task_nodes
        .get(&from)
        .ok_or(KernelError::NodeNotFound(from))?;
    let to_node = state
        .task_nodes
        .get(&to)
        .ok_or(KernelError::NodeNotFound(to))?;
    if from_node.turn_id != turn_id || to_node.turn_id != turn_id {
        return Err(KernelError::InvalidInput(
            "edge endpoints must belong to the same turn".to_string(),
        ));
    }
    // Cycle detection (docs/DESIGN.md §5.2)
    if from == to || can_reach(&state.task_edges, turn_id, to, from) {
        return Err(KernelError::CycleDetected { from, to });
    }
    let turn = state
        .turns
        .get(&turn_id)
        .ok_or(KernelError::TurnNotFound(turn_id))?
        .clone();
    emit(
        state,
        out,
        Some(thread_id),
        turn.trace_id,
        turn.last_event_id.into_iter().collect(),
        now_ms,
        EventActor::Orchestrator { turn_id },
        EventPayload::WorkGraphEdgeAdded {
            turn_id,
            from,
            to,
            condition,
        },
    )?;
    Ok(())
}

fn dispatch_work_graph_inner(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let Some(turn) = state.turns.get(&turn_id).cloned() else {
        return Ok(());
    };
    if turn.state.is_terminal() {
        return Ok(());
    }

    // 1. Mark newly satisfied edges and propagate Ready / Skipped until fixed point
    loop {
        let mut progressed = false;

        // Mark individual satisfied edges for UI / SQLite projection
        let newly_satisfied: Vec<(NodeId, NodeId)> = state
            .task_edges
            .values()
            .filter(|e| e.turn_id == turn_id && !e.satisfied)
            .filter(|e| {
                state
                    .task_nodes
                    .get(&e.from_node_id)
                    .map(|src| {
                        dag::evaluate_single_edge(&e.condition, src.effective_outcome())
                            == ReadinessStatus::Ready
                    })
                    .unwrap_or(false)
            })
            .map(|e| (e.from_node_id, e.to_node_id))
            .collect();
        for (from, to) in newly_satisfied {
            let parents: SmallVec<[EventId; 2]> =
                state.turns[&turn_id].last_event_id.into_iter().collect();
            emit(
                state,
                out,
                Some(thread_id),
                turn.trace_id,
                parents,
                now_ms,
                EventActor::System,
                EventPayload::WorkGraphEdgeSatisfied { turn_id, from, to },
            )?;
            progressed = true;
        }

        let pending_ids: Vec<NodeId> = state
            .task_nodes
            .values()
            .filter(|n| n.turn_id == turn_id && n.state == WorkerState::Pending)
            .map(|n| n.node_id)
            .collect();

        for nid in pending_ids {
            match evaluate_node_readiness(nid, &state.task_nodes, &state.task_edges) {
                ReadinessStatus::Ready => {
                    let parents: SmallVec<[EventId; 2]> =
                        state.turns[&turn_id].last_event_id.into_iter().collect();
                    emit(
                        state,
                        out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id: nid,
                            from: WorkerState::Pending,
                            to: WorkerState::Ready,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: None,
                            error: None,
                        },
                    )?;
                    progressed = true;
                }
                ReadinessStatus::Unsatisfiable => {
                    let parents: SmallVec<[EventId; 2]> =
                        state.turns[&turn_id].last_event_id.into_iter().collect();
                    let skip_evt = emit(
                        state,
                        out,
                        Some(thread_id),
                        turn.trace_id,
                        parents,
                        now_ms,
                        EventActor::System,
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id: nid,
                            from: WorkerState::Pending,
                            to: WorkerState::Skipped,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: None,
                            error: Some("incoming_edge_unsatisfiable".to_string()),
                        },
                    )?;
                    emit(
                        state,
                        out,
                        Some(thread_id),
                        turn.trace_id,
                        smallvec![skip_evt],
                        now_ms,
                        EventActor::System,
                        EventPayload::WorkGraphNodeTransition {
                            turn_id,
                            node_id: nid,
                            from: WorkerState::Skipped,
                            to: WorkerState::Reaped,
                            worker_epoch: None,
                            worker_pgid: None,
                            output_cas_hash: None,
                            output_preview: None,
                            budget_spent: None,
                            error: Some("incoming_edge_unsatisfiable".to_string()),
                        },
                    )?;
                    progressed = true;
                }
                ReadinessStatus::Waiting => {}
            }
        }

        if !progressed {
            break;
        }
    }

    // 2. Pop from priority Ready Queue up to max_concurrent_workers, carving BudgetLease!
    let max_conc = state.turns[&turn_id].budget.max_concurrent_workers.max(1) as usize;
    let ready_to_spawn =
        select_ready_nodes_to_dispatch(turn_id, &state.task_nodes, &state.task_edges, max_conc);

    for nid in ready_to_spawn {
        let node = state.task_nodes[&nid].clone();
        let cur_turn = state.turns[&turn_id].clone();
        let mut test_usage = cur_turn.usage;
        if test_usage
            .carve_lease(&cur_turn.budget, &node.budget_lease)
            .is_err()
        {
            // Insufficient remaining budget right now (may free up after active workers refund!)
            continue;
        }
        let parents: SmallVec<[EventId; 2]> = cur_turn.last_event_id.into_iter().collect();
        emit(
            state,
            out,
            Some(thread_id),
            turn.trace_id,
            parents,
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::WorkGraphNodeTransition {
                turn_id,
                node_id: nid,
                from: WorkerState::Ready,
                to: WorkerState::Provisioning,
                worker_epoch: None,
                worker_pgid: None,
                output_cas_hash: None,
                output_preview: None,
                budget_spent: None,
                error: None,
            },
        )?;
        out.effects.push(Effect::SpawnWorkerNode {
            thread_id,
            turn_id,
            node_id: nid,
            depth: node.depth,
            node_kind: node.node_kind,
            speculative: node.speculative,
            budget_lease: node.budget_lease,
            steering_directives: node.steering_directives,
        });
    }

    // 3. If all nodes in this turn are terminal (`Reaped`), resume Turn WaitingWorkers -> Running!
    let turn_nodes: Vec<&TaskNodeRecord> = state
        .task_nodes
        .values()
        .filter(|n| n.turn_id == turn_id)
        .collect();
    if !turn_nodes.is_empty()
        && turn_nodes.iter().all(|n| n.state.is_terminal())
        && state.turns[&turn_id].state == TurnState::WaitingWorkers
    {
        let parents: SmallVec<[EventId; 2]> =
            state.turns[&turn_id].last_event_id.into_iter().collect();
        emit(
            state,
            out,
            Some(thread_id),
            turn.trace_id,
            parents,
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::TurnStateChanged {
                turn_id,
                from: TurnState::WaitingWorkers,
                to: TurnState::Running,
                reason: Some("all_required_nodes_terminal".to_string()),
            },
        )?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reap_node_and_advance_dag(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    node_id: NodeId,
    from_state: WorkerState,
    budget_spent: BudgetUsage,
    parent_event: EventId,
    now_ms: TimestampMs,
) -> Result<(), KernelError> {
    let trace_id = state.turns[&turn_id].trace_id;
    emit(
        state,
        out,
        Some(thread_id),
        trace_id,
        smallvec![parent_event],
        now_ms,
        EventActor::System,
        EventPayload::WorkGraphNodeTransition {
            turn_id,
            node_id,
            from: from_state,
            to: WorkerState::Reaped,
            worker_epoch: None,
            worker_pgid: None,
            output_cas_hash: None,
            output_preview: None,
            budget_spent: Some(budget_spent),
            error: None,
        },
    )?;
    dispatch_work_graph_inner(state, out, thread_id, turn_id, now_ms)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn cancel_active_nodes_for_turn(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    trace_id: TraceId,
    parent_event: EventId,
    now_ms: TimestampMs,
    reason: &str,
) -> Result<(), KernelError> {
    let open_nodes: Vec<TaskNodeRecord> = state
        .task_nodes
        .values()
        .filter(|n| n.turn_id == turn_id && !n.state.is_finished_outcome())
        .cloned()
        .collect();
    for node in open_nodes {
        let was_active = node.is_active_execution();
        let c_evt = emit(
            state,
            out,
            Some(thread_id),
            trace_id,
            smallvec![parent_event],
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::WorkGraphNodeTransition {
                turn_id,
                node_id: node.node_id,
                from: node.state,
                to: WorkerState::Cancelled,
                worker_epoch: None,
                worker_pgid: None,
                output_cas_hash: None,
                output_preview: None,
                budget_spent: Some(node.budget_spent),
                error: Some(reason.to_string()),
            },
        )?;
        if was_active {
            out.effects.push(Effect::CancelWorkerNode {
                thread_id,
                turn_id,
                node_id: node.node_id,
                worker_pgid: node.worker_pgid,
                reason: reason.to_string(),
            });
        }
        emit(
            state,
            out,
            Some(thread_id),
            trace_id,
            smallvec![c_evt],
            now_ms,
            EventActor::System,
            EventPayload::WorkGraphNodeTransition {
                turn_id,
                node_id: node.node_id,
                from: WorkerState::Cancelled,
                to: WorkerState::Reaped,
                worker_epoch: None,
                worker_pgid: None,
                output_cas_hash: None,
                output_preview: None,
                budget_spent: Some(node.budget_spent),
                error: Some(reason.to_string()),
            },
        )?;
    }
    Ok(())
}

fn node_harness(kind: &NodeKind) -> HarnessKind {
    match kind {
        NodeKind::Subagent { harness, .. } => *harness,
        _ => HarnessKind::Mock,
    }
}

fn node_objective(kind: &NodeKind) -> String {
    match kind {
        NodeKind::Subagent { objective, .. } => objective.clone(),
        NodeKind::LlmStep { prompt, .. } => prompt.clone(),
        NodeKind::ToolBatch { calls } => format!("Tool batch ({} calls)", calls.len()),
        NodeKind::BarrierMerge { .. } => "Barrier merge".to_string(),
        NodeKind::Verifier { rubric_id, .. } => format!("Verify ({rubric_id})"),
        NodeKind::ApprovalGate { intent_id } => format!("Approval gate {intent_id}"),
    }
}

#[allow(clippy::too_many_arguments)]
fn cancel_active_tools(
    state: &mut KernelState,
    out: &mut StepOutcome,
    thread_id: ThreadId,
    turn_id: TurnId,
    trace_id: TraceId,
    parent_event: EventId,
    now_ms: TimestampMs,
    reason: &str,
) -> Result<(), KernelError> {
    let active_calls: Vec<ToolCallRecord> = state
        .tool_calls
        .values()
        .filter(|tc| tc.turn_id == turn_id && !tc.state.is_terminal())
        .cloned()
        .collect();
    for tc in active_calls {
        // Leave already-executing W2 external tools in AmbiguousOutcome/Dispatched to reconcile safely
        if !tc.capability_class.is_read_only()
            && matches!(
                tc.state,
                ToolState::Dispatched | ToolState::AmbiguousOutcome
            )
        {
            continue;
        }
        let target = if tc.state == ToolState::PendingPolicy {
            ToolState::Denied
        } else {
            ToolState::Cancelled
        };
        if validate_tool_transition(tc.state, target).is_err() {
            continue;
        }
        emit(
            state,
            out,
            Some(thread_id),
            trace_id,
            smallvec![parent_event],
            now_ms,
            EventActor::Orchestrator { turn_id },
            EventPayload::ToolCallTransition {
                turn_id,
                call_id: tc.call_id,
                server: tc.server,
                tool: tc.tool_name,
                cap: tc.capability_class,
                from: tc.state,
                to: target,
                output_preview: None,
                output_cas_hash: None,
                error: Some(reason.to_string()),
            },
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::{CriticIssue, MergeReducer};

    fn setup_thread_and_turn(state: &mut KernelState) -> (ThreadId, TurnId) {
        let o1 = Kernel::step(
            state,
            KernelInput::CreateThread {
                title: "Test".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::AgyStreamJson,
            },
            1_000,
        )
        .unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        let _ = Kernel::step(
            state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Check cluster health".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "desktop".into(),
                harness_override: None,
                context: TurnContextBundle::default(),
            },
            2_000,
        )
        .unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
        (thread_id, turn_id)
    }

    #[test]
    fn approval_hash_binding_rejects_stale_draft_and_requires_stepup_for_high_risk() {
        let mut state = KernelState::with_defaults(42);
        let (thread_id, turn_id) = setup_thread_and_turn(&mut state);

        // 1. W2 Slack tool stages a PendingReview draft (never executes directly!)
        let o = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "slack".into(),
                tool: "conversations_add_message".into(),
                cap: CapabilityClass::W2WriteExternal,
                args_json: r##"{"text":"hello","channel":"#team-infra"}"##.into(),
            },
            2_500,
        )
        .unwrap();
        assert!(
            !o.effects
                .iter()
                .any(|e| matches!(e, Effect::ExecuteMcpTool { .. }))
        );
        let intent = state.outbox_intents.values().next().unwrap().clone();
        assert_eq!(intent.approval_state, ApprovalState::PendingReview);
        assert_eq!(intent.outbox_state, OutboxState::Staged);
        assert_eq!(intent.revision, 1);
        assert!(!intent.high_risk);

        // 2. Edit the draft -> revision bumps to 2 and BLAKE3 hash changes
        let old_hash = intent.payload_blake3;
        Kernel::step(
            &mut state,
            KernelInput::EditApprovalDraft {
                intent_id: intent.intent_id,
                new_args_json: r##"{"channel":"#team-infra","text":"updated message"}"##.into(),
                note: Some("tightened wording".into()),
            },
            2_600,
        )
        .unwrap();
        let updated = state.outbox_intents[&intent.intent_id].clone();
        assert_eq!(updated.revision, 2);
        assert_ne!(updated.payload_blake3, old_hash);

        // 3. Approving with stale rev 1 / old hash MUST fail with StaleDraft!
        let stale = Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: intent.intent_id,
                expected_payload_blake3: old_hash,
                expected_revision: 1,
                stepup_verified: false,
                note: None,
            },
            2_700,
        )
        .unwrap_err();
        assert!(matches!(stale, KernelError::StaleDraft { .. }));

        // 4. Approving with exact current rev 2 + BLAKE3 hash succeeds and emits DispatchOutbox
        let ok = Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: intent.intent_id,
                expected_payload_blake3: updated.payload_blake3,
                expected_revision: 2,
                stepup_verified: false,
                note: None,
            },
            2_800,
        )
        .unwrap();
        assert!(
            ok.effects
                .iter()
                .any(|e| matches!(e, Effect::DispatchOutbox { .. }))
        );
        assert_eq!(
            state.outbox_intents[&intent.intent_id].approval_state,
            ApprovalState::Approved
        );
        assert_eq!(
            state.outbox_intents[&intent.intent_id].outbox_state,
            OutboxState::Approved
        );

        // 5. High-risk deployer action MUST require WebAuthn step-up!
        let _ = Kernel::step(
            &mut state,
            KernelInput::StageOutboxIntent {
                thread_id,
                turn_id: Some(turn_id),
                call_id: None,
                server: "deployer".into(),
                tool: "applyProvision".into(),
                args_json: r#"{"env":"prod"}"#.into(),
                ttl_ms: None,
            },
            3_000,
        )
        .unwrap();
        let hr = state
            .outbox_intents
            .values()
            .find(|i| i.server == "deployer")
            .unwrap()
            .clone();
        assert!(hr.high_risk);
        let stepup_err = Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: hr.intent_id,
                expected_payload_blake3: hr.payload_blake3,
                expected_revision: hr.revision,
                stepup_verified: false,
                note: None,
            },
            3_100,
        )
        .unwrap_err();
        assert!(matches!(stepup_err, KernelError::StepUpRequired { .. }));

        // With stepup_verified = true it succeeds
        Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: hr.intent_id,
                expected_payload_blake3: hr.payload_blake3,
                expected_revision: hr.revision,
                stepup_verified: true,
                note: Some("faceid".into()),
            },
            3_200,
        )
        .unwrap();
        assert!(state.outbox_intents[&hr.intent_id].stepup_verified);
    }

    #[test]
    fn dag_cycle_detection_quorum_speculative_budget_and_critic_cap() {
        let mut state = KernelState::with_defaults(99);
        let (thread_id, turn_id) = setup_thread_and_turn(&mut state);

        let child_lease = BudgetEnvelope {
            max_input_tokens: 10_000,
            max_output_tokens: 2_000,
            max_cost_microdollars: 50_000,
            max_wall_clock_ms: 30_000,
            max_tool_calls: 4,
            max_recursion_depth: 3,
            max_concurrent_workers: 2,
        };

        // Speculative write node MUST be rejected
        let bad_spec = Kernel::step(
            &mut state,
            KernelInput::AddWorkGraphNode {
                thread_id,
                turn_id,
                parent_node_id: None,
                priority: 100,
                group_id: None,
                node_kind: NodeKind::Subagent {
                    harness: HarnessKind::PiRpc,
                    objective: "edit files".into(),
                    caps: CapabilityMask::WORKER_DEFAULT,
                    model_family: Some(ModelFamily::Claude),
                },
                speculative: true,
                require_verification: false,
                budget_lease: child_lease,
            },
            2_100,
        );
        assert!(matches!(
            bad_spec,
            Err(KernelError::SpeculativeWriteForbidden)
        ));

        // Build fan-out/fan-in Quorum(2 of 3) DAG with Critic verification on merge
        let created = Kernel::step(
            &mut state,
            KernelInput::CreateWorkGraph {
                thread_id,
                turn_id,
                nodes: vec![
                    WorkGraphNodeSpec {
                        key: "a".into(),
                        parent_key: None,
                        priority: 120,
                        group_id: Some("probes".into()),
                        node_kind: NodeKind::Subagent {
                            harness: HarnessKind::AgyAcp,
                            objective: "probe k8s".into(),
                            caps: CapabilityMask::READ_ONLY,
                            model_family: Some(ModelFamily::Gemini),
                        },
                        speculative: true,
                        require_verification: false,
                        budget_lease: child_lease,
                    },
                    WorkGraphNodeSpec {
                        key: "b".into(),
                        parent_key: None,
                        priority: 110,
                        group_id: Some("probes".into()),
                        node_kind: NodeKind::Subagent {
                            harness: HarnessKind::PiRpc,
                            objective: "probe grafana".into(),
                            caps: CapabilityMask::READ_ONLY,
                            model_family: Some(ModelFamily::Meta),
                        },
                        speculative: false,
                        require_verification: false,
                        budget_lease: child_lease,
                    },
                    WorkGraphNodeSpec {
                        key: "c".into(),
                        parent_key: None,
                        priority: 100,
                        group_id: Some("probes".into()),
                        node_kind: NodeKind::Subagent {
                            harness: HarnessKind::AgyStreamJson,
                            objective: "probe linear".into(),
                            caps: CapabilityMask::READ_ONLY,
                            model_family: Some(ModelFamily::Gemini),
                        },
                        speculative: false,
                        require_verification: false,
                        budget_lease: child_lease,
                    },
                    WorkGraphNodeSpec {
                        key: "merge".into(),
                        parent_key: None,
                        priority: 150,
                        group_id: None,
                        node_kind: NodeKind::BarrierMerge {
                            reducer: MergeReducer::Synthesize {
                                tier: ModelTier::T1Balanced,
                            },
                        },
                        speculative: false,
                        require_verification: true,
                        budget_lease: child_lease,
                    },
                ],
                edges: vec![
                    WorkGraphEdgeSpec {
                        from_key: "a".into(),
                        to_key: "merge".into(),
                        condition: EdgeCondition::Quorum {
                            group_id: "probes".into(),
                            min_succeeded: 2,
                        },
                    },
                    WorkGraphEdgeSpec {
                        from_key: "b".into(),
                        to_key: "merge".into(),
                        condition: EdgeCondition::Quorum {
                            group_id: "probes".into(),
                            min_succeeded: 2,
                        },
                    },
                    WorkGraphEdgeSpec {
                        from_key: "c".into(),
                        to_key: "merge".into(),
                        condition: EdgeCondition::Quorum {
                            group_id: "probes".into(),
                            min_succeeded: 2,
                        },
                    },
                ],
            },
            2_200,
        )
        .unwrap();

        let spawned: Vec<NodeId> = created
            .effects
            .iter()
            .filter_map(|e| match e {
                Effect::SpawnWorkerNode { node_id, .. } => Some(*node_id),
                _ => None,
            })
            .collect();
        assert_eq!(spawned.len(), 3);

        let merge_id = state
            .task_nodes
            .values()
            .find(|n| matches!(n.node_kind, NodeKind::BarrierMerge { .. }))
            .unwrap()
            .node_id;

        // Adding cycle merge -> spawned[0] MUST be rejected!
        let cyc = Kernel::step(
            &mut state,
            KernelInput::AddWorkGraphEdge {
                thread_id,
                turn_id,
                from: merge_id,
                to: spawned[0],
                condition: EdgeCondition::OnAny,
            },
            2_250,
        );
        assert!(matches!(cyc, Err(KernelError::CycleDetected { .. })));

        // Fail node 2, succeed nodes 0 & 1 -> Quorum(2 of 3) triggers merge!
        Kernel::step(
            &mut state,
            KernelInput::WorkerNodeFailed {
                thread_id,
                turn_id,
                node_id: spawned[2],
                error: "timeout".into(),
                timed_out: true,
                budget_spent: BudgetUsage::default(),
            },
            2_300,
        )
        .unwrap();
        Kernel::step(
            &mut state,
            KernelInput::WorkerNodeCompleted {
                thread_id,
                turn_id,
                node_id: spawned[0],
                output_preview: "k8s ok".into(),
                output_cas_hash: None,
                budget_spent: BudgetUsage {
                    input_tokens: 1_000,
                    output_tokens: 200,
                    cost_microdollars: 5_000,
                    ..Default::default()
                },
                generator_family: ModelFamily::Gemini,
            },
            2_400,
        )
        .unwrap();
        let after_second = Kernel::step(
            &mut state,
            KernelInput::WorkerNodeCompleted {
                thread_id,
                turn_id,
                node_id: spawned[1],
                output_preview: "grafana ok".into(),
                output_cas_hash: None,
                budget_spent: BudgetUsage {
                    input_tokens: 1_500,
                    output_tokens: 300,
                    cost_microdollars: 7_000,
                    ..Default::default()
                },
                generator_family: ModelFamily::Meta,
            },
            2_500,
        )
        .unwrap();
        assert!(after_second.effects.iter().any(|e| matches!(
            e,
            Effect::SpawnWorkerNode { node_id, .. } if *node_id == merge_id
        )));

        // Complete merge -> enters Verifying and emits cross-family RunCritic!
        let ver = Kernel::step(
            &mut state,
            KernelInput::WorkerNodeCompleted {
                thread_id,
                turn_id,
                node_id: merge_id,
                output_preview: "merged draft".into(),
                output_cas_hash: None,
                budget_spent: BudgetUsage::default(),
                generator_family: ModelFamily::Gemini,
            },
            2_600,
        )
        .unwrap();
        assert!(ver.effects.iter().any(|e| matches!(
            e,
            Effect::RunCritic {
                generator_family: ModelFamily::Gemini,
                critic_family: ModelFamily::Claude,
                ..
            }
        )));

        // Same-family critic verdict MUST be rejected!
        let same_fam = Kernel::step(
            &mut state,
            KernelInput::SubmitCriticVerdict {
                thread_id,
                turn_id,
                node_id: Some(merge_id),
                generator_family: ModelFamily::Gemini,
                critic_family: ModelFamily::Gemini,
                verdict: CriticVerdict::Pass {
                    confidence_bps: 9000,
                    notes: "ok".into(),
                },
            },
            2_650,
        );
        assert!(matches!(
            same_fam,
            Err(KernelError::SameFamilyCriticForbidden { .. })
        ));

        // 2 revision rounds allowed; 3rd Revise triggers hard cap -> Failed -> Reaped!
        for round in 0..3 {
            if round > 0 {
                Kernel::step(
                    &mut state,
                    KernelInput::WorkerNodeCompleted {
                        thread_id,
                        turn_id,
                        node_id: merge_id,
                        output_preview: format!("revised draft {round}"),
                        output_cas_hash: None,
                        budget_spent: BudgetUsage::default(),
                        generator_family: ModelFamily::Gemini,
                    },
                    2_700 + round * 100,
                )
                .unwrap();
            }
            Kernel::step(
                &mut state,
                KernelInput::SubmitCriticVerdict {
                    thread_id,
                    turn_id,
                    node_id: Some(merge_id),
                    generator_family: ModelFamily::Gemini,
                    critic_family: ModelFamily::Claude,
                    verdict: CriticVerdict::Revise {
                        issues: vec![CriticIssue {
                            severity: "high".into(),
                            summary: "missing evidence".into(),
                            suggestion: None,
                        }],
                        retry_budget_ok: true,
                    },
                },
                2_750 + round * 100,
            )
            .unwrap();
        }
        assert_eq!(state.task_nodes[&merge_id].revision_count, 2);
        assert_eq!(state.task_nodes[&merge_id].state, WorkerState::Reaped);
        assert_eq!(
            state.task_nodes[&merge_id].outcome_state,
            Some(WorkerState::Failed)
        );
        // All carved leases settled cleanly -> zero leaked reservations!
        assert_eq!(state.turns[&turn_id].usage.reserved_input_tokens, 0);
        assert_eq!(state.turns[&turn_id].usage.reserved_cost_microdollars, 0);
        assert_eq!(state.turns[&turn_id].state, TurnState::Running);
    }

    #[test]
    fn deterministic_step_and_replay_produce_identical_state_hash() {
        let mut state = KernelState::with_defaults(42);
        let mut log = Vec::new();

        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Test".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::AgyStreamJson,
            },
            1_000,
        )
        .unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();
        log.extend(o1.events);

        let o2 = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Check cluster health".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "desktop".into(),
                harness_override: None,
                context: TurnContextBundle::default(),
            },
            2_000,
        )
        .unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
        log.extend(o2.events);

        // admitter denied
        let o3 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "admitter".into(),
                tool: "request_access".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{}".into(),
            },
            2_500,
        )
        .unwrap();
        assert!(o3.effects.is_empty());
        assert_eq!(state.security_violations.len(), 1);
        log.extend(o3.events);

        // W2 write staged for approval
        let o4 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "slack".into(),
                tool: "conversations_add_message".into(),
                cap: CapabilityClass::W2WriteExternal,
                args_json: "{\"channel\":\"#general\",\"text\":\"hi\"}".into(),
            },
            2_600,
        )
        .unwrap();
        log.extend(o4.events);
        let intent = state.outbox_intents.values().next().unwrap().clone();

        // Approve & confirm outbox
        let o5 = Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id: intent.intent_id,
                expected_payload_blake3: intent.payload_blake3,
                expected_revision: 1,
                stepup_verified: false,
                note: None,
            },
            2_650,
        )
        .unwrap();
        log.extend(o5.events);

        let o6 = Kernel::step(
            &mut state,
            KernelInput::ClaimOutboxLease {
                intent_id: intent.intent_id,
                lease_owner: "worker-1".into(),
                lease_ttl_ms: 30_000,
            },
            2_700,
        )
        .unwrap();
        log.extend(o6.events);

        let o7 = Kernel::step(
            &mut state,
            KernelInput::OutboxDispatchStarted {
                intent_id: intent.intent_id,
                lease_owner: "worker-1".into(),
            },
            2_710,
        )
        .unwrap();
        log.extend(o7.events);

        let o8 = Kernel::step(
            &mut state,
            KernelInput::OutboxConfirmed {
                intent_id: intent.intent_id,
                remote_ref: Some("ts:1234.56".into()),
                output_preview: Some("posted".into()),
                output_cas_hash: None,
            },
            2_750,
        )
        .unwrap();
        log.extend(o8.events);

        let resp_hash = CasHash::from_bytes(b"Done.");
        let o9 = Kernel::step(
            &mut state,
            KernelInput::LlmStepFinished {
                thread_id,
                turn_id,
                harness: HarnessKind::AgyStreamJson,
                model: "agy-default".into(),
                response_text: "Done.".into(),
                response_cas_hash: resp_hash,
                input_tokens: 1000,
                cached_input_tokens: 800,
                output_tokens: 20,
                cost_microdollars: 100,
                needs_continuation: false,
            },
            3_500,
        )
        .unwrap();
        log.extend(o9.events);

        let mut replayed = KernelState::with_defaults(9999);
        for ev in &log {
            Kernel::apply_event(&mut replayed, ev).unwrap();
        }
        assert_eq!(state.canonical_hash(), replayed.canonical_hash());
    }

    #[test]
    fn crash_recover_handles_retry_backoff_due_future_and_exhausted() {
        let mut state = KernelState::with_defaults(1337);
        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "RetryBackoff Recovery".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        // Stage + approve an idempotent W2 intent
        Kernel::step(
            &mut state,
            KernelInput::StageOutboxIntent {
                thread_id,
                turn_id: None,
                call_id: None,
                server: "deployer".into(),
                tool: "createDRReadinessRun".into(),
                args_json: r#"{"region":"us-east-1"}"#.into(),
                ttl_ms: None,
            },
            2_000,
        )
        .unwrap();
        let intent = state.outbox_intents.values().next().unwrap().clone();
        let intent_id = intent.intent_id;

        Kernel::step(
            &mut state,
            KernelInput::ApproveIntent {
                intent_id,
                expected_payload_blake3: intent.payload_blake3,
                expected_revision: 1,
                stepup_verified: true,
                note: None,
            },
            2_100,
        )
        .unwrap();
        Kernel::step(
            &mut state,
            KernelInput::ClaimOutboxLease {
                intent_id,
                lease_owner: "worker-1".into(),
                lease_ttl_ms: 30_000,
            },
            2_200,
        )
        .unwrap();
        Kernel::step(
            &mut state,
            KernelInput::OutboxDispatchStarted {
                intent_id,
                lease_owner: "worker-1".into(),
            },
            2_210,
        )
        .unwrap();
        Kernel::step(
            &mut state,
            KernelInput::OutboxTransientFailure {
                intent_id,
                error: "503 temporary".into(),
                supports_idempotency_key: true,
                backoff_ms: 1_000,
            },
            2_300,
        )
        .unwrap();
        assert_eq!(
            state.outbox_intents[&intent_id].outbox_state,
            OutboxState::RetryBackoff
        );
        assert_eq!(state.outbox_intents[&intent_id].retry_after_ms, Some(3_300));
        assert_eq!(state.outbox_intents[&intent_id].attempts, 1);

        // 1. CrashRecover BEFORE retry_after_ms: keeps intent in RetryBackoff without premature dispatch
        let early_rec = Kernel::step(&mut state, KernelInput::CrashRecover, 2_800).unwrap();
        assert!(
            !early_rec
                .effects
                .iter()
                .any(|e| matches!(e, Effect::DispatchOutbox { intent_id: id } if *id == intent_id))
        );
        assert_eq!(
            state.outbox_intents[&intent_id].outbox_state,
            OutboxState::RetryBackoff
        );

        // 2. CrashRecover AT/AFTER retry_after_ms: re-emits Effect::DispatchOutbox
        let due_rec = Kernel::step(&mut state, KernelInput::CrashRecover, 3_300).unwrap();
        assert!(
            due_rec
                .effects
                .iter()
                .any(|e| matches!(e, Effect::DispatchOutbox { intent_id: id } if *id == intent_id))
        );

        // 3. Exhausted attempts in RetryBackoff -> CrashRecover dead-letters immediately
        let mut exhausted_state = state.clone();
        exhausted_state
            .outbox_intents
            .get_mut(&intent_id)
            .unwrap()
            .attempts = MAX_OUTBOX_ATTEMPTS;
        let exhausted_rec =
            Kernel::step(&mut exhausted_state, KernelInput::CrashRecover, 4_000).unwrap();
        assert!(
            !exhausted_rec
                .effects
                .iter()
                .any(|e| matches!(e, Effect::DispatchOutbox { intent_id: id } if *id == intent_id))
        );
        assert_eq!(
            exhausted_state.outbox_intents[&intent_id].outbox_state,
            OutboxState::DeadLettered
        );

        // 4. Normal path after CrashRecover re-dispatch: ClaimOutboxLease -> Executing -> Confirmed
        let claim2 = Kernel::step(
            &mut state,
            KernelInput::ClaimOutboxLease {
                intent_id,
                lease_owner: "worker-2".into(),
                lease_ttl_ms: 30_000,
            },
            3_350,
        )
        .unwrap();
        assert!(claim2.effects.iter().any(|e| matches!(
            e,
            Effect::ExecuteOutboxIntent { intent_id: id, .. } if *id == intent_id
        )));
        assert_eq!(state.outbox_intents[&intent_id].attempts, 2);
        Kernel::step(
            &mut state,
            KernelInput::OutboxDispatchStarted {
                intent_id,
                lease_owner: "worker-2".into(),
            },
            3_360,
        )
        .unwrap();
        Kernel::step(
            &mut state,
            KernelInput::OutboxConfirmed {
                intent_id,
                remote_ref: Some("dr-run-123".into()),
                output_preview: Some("ok".into()),
                output_cas_hash: None,
            },
            3_400,
        )
        .unwrap();
        assert_eq!(
            state.outbox_intents[&intent_id].outbox_state,
            OutboxState::Confirmed
        );
    }

    #[test]
    fn tool_completed_carries_forward_live_turn_context_into_build_v3() {
        let mut state = KernelState::with_defaults(777);
        let t_out = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Context Carryover".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        let thread_id = t_out.events[0].thread_id.unwrap();

        let bundle = TurnContextBundle {
            operator_instructions: None,
            skill_catalog_block: None,
            auto_load_skills: vec![],
            pinned_profile_claims: vec!["Travis prefers America/Toronto timestamps".into()],
            mounted_tool_schemas: Some(
                "kubernetes.pods_list: {\"type\":\"object\",\"properties\":{\"namespace\":{\"type\":\"string\"}}}"
                    .into(),
            ),
            loaded_skill_docs: Some("## Incident Triage Skill\nCheck pod restarts first.".into()),
            retrieved_memory_snippets: vec![
                "prod-core cluster runs on ca-central-1 since Dec 2026".into(),
            ],
            active_work_summary: Some("0 active background workers".into()),
            context_budget: None,
            prev_prefix_checkpoint: None,
        };

        let sub = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Inspect crashing pods".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "desktop".into(),
                harness_override: None,
                context: bundle,
            },
            2_000,
        )
        .unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
        let initial_t1_hash = sub
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::RunHarnessStep { prefix_hash_t1, .. } => Some(*prefix_hash_t1),
                _ => None,
            })
            .expect("initial harness step");

        Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "kubernetes".into(),
                tool: "pods_list".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: r#"{"namespace":"prod-core"}"#.into(),
            },
            2_200,
        )
        .unwrap();
        let call_id = state.tool_calls.keys().next().copied().unwrap();

        let cont = Kernel::step(
            &mut state,
            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview: "auth-proxy-7f9b8c CrashLoopBackOff restarts=7".into(),
                output_cas_hash: None,
                continue_turn: true,
            },
            2_500,
        )
        .unwrap();

        let (compiled_prompt, cont_t1_hash, telemetry) = cont
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::RunHarnessStep {
                    compiled_prompt,
                    prefix_hash_t1,
                    telemetry,
                    ..
                } => Some((compiled_prompt.clone(), *prefix_hash_t1, telemetry.clone())),
                _ => None,
            })
            .expect("continuation harness step");

        assert!(compiled_prompt.contains("Travis prefers America/Toronto timestamps"));
        assert!(compiled_prompt.contains("kubernetes.pods_list:"));
        assert!(compiled_prompt.contains("## Incident Triage Skill"));
        assert!(compiled_prompt.contains("prod-core cluster runs on ca-central-1"));
        assert!(compiled_prompt.contains("auth-proxy-7f9b8c CrashLoopBackOff"));
        assert_eq!(cont_t1_hash, initial_t1_hash);
        assert!(telemetry.t0_cache_hit);
        assert!(telemetry.t1_cache_hit);
    }

    #[test]
    fn sprint4_artifact_feedback_and_reflector_replay_equivalence() {
        let mut state = KernelState::with_defaults(909);
        let mut log = Vec::new();

        let s1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "S4 Replay".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        let thread_id = s1.events[0].thread_id.unwrap();
        log.extend(s1.events);

        let art_bytes = b"<html><body><h1>Dashboard</h1></body></html>";
        let art_hash = CasHash::from_bytes(art_bytes);
        let s2 = Kernel::step(
            &mut state,
            KernelInput::PublishArtifact {
                thread_id: Some(thread_id),
                turn_id: None,
                title: "Latency Dashboard".into(),
                media_type: "text/html".into(),
                card_kind: None,
                cas_hash: art_hash,
                raw_bytes: art_bytes.len() as u64,
                metadata_json: "{}".into(),
                content_bytes: Some(art_bytes.to_vec()),
            },
            2_000,
        )
        .unwrap();
        let art_evt = s2.events[0].event_id;
        let art_id = state.artifacts.keys().next().copied().unwrap();
        log.extend(s2.events);

        let s3 = Kernel::step(
            &mut state,
            KernelInput::RecordFeedback {
                thread_id: Some(thread_id),
                turn_id: None,
                target_event_id: Some(art_evt),
                target_id: art_id.to_string(),
                signal: FeedbackSignalKind::ThumbsDown,
                tag: Some("victorialogs".into()),
                note: Some("Filter by namespace=prod first".into()),
            },
            3_000,
        )
        .unwrap();
        let fb_id = state.feedback_signals[0].feedback_id;
        log.extend(s3.events);

        let diff_text = "--- a/skills/incident-triage.md\n+++ b/skills/incident-triage.md\n@@ -1 +1,2 @@\n+Always filter VictoriaLogs by namespace=prod first.\n";
        let diff_hash = CasHash::from_bytes(diff_text.as_bytes());
        let s4 = Kernel::step(
            &mut state,
            KernelInput::StageReflectorProposal {
                kind: ReflectorProposalKind::SkillPackDiff,
                title: "Filter prod namespace first".into(),
                summary: "Derived from user thumbs-down feedback".into(),
                target_skill_id: Some("incident-triage".into()),
                skill_diff_text: Some(diff_text.into()),
                diff_cas_hash: Some(diff_hash),
                eval_case_json: None,
                eval_case_cas_hash: None,
                source_feedback_ids: vec![fb_id.to_string()],
                baseline_pass_bps: 9600,
                candidate_pass_bps: 9800,
                sandbox_verified: true,
            },
            4_000,
        )
        .unwrap();
        let prop_id = state.reflector_proposals.keys().next().copied().unwrap();
        log.extend(s4.events);

        let s5 = Kernel::step(
            &mut state,
            KernelInput::DecideReflectorProposal {
                proposal_id: prop_id,
                approved: true,
                note: Some("Looks good".into()),
            },
            5_000,
        )
        .unwrap();
        log.extend(s5.events);

        assert_eq!(
            state.reflector_proposals[&prop_id].status,
            ReflectorProposalStatus::Promoted
        );

        let mut replayed = KernelState::with_defaults(12345);
        for ev in &log {
            Kernel::apply_event(&mut replayed, ev).unwrap();
        }
        assert_eq!(state.canonical_hash(), replayed.canonical_hash());
    }
}
