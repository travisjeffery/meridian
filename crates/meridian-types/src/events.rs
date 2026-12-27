use crate::artifacts::{FeedbackSignalKind, ReflectorProposalKind};
use crate::budget::{BudgetEnvelope, BudgetUsage};
use crate::dag::{CriticVerdict, EdgeCondition, ModelFamily, NodeKind};
use crate::decision::{DecisionDeliveryMode, DecisionDeliveryStatus};
use crate::fsm::{ApprovalState, OutboxState, ToolState, TurnState, WorkerState};
use crate::ids::{
    ArtifactId, CadenceId, CallId, CasHash, ClaimId, CompactionId, EntityId, EventId, FeedbackId,
    LeaseId, MessageId, NodeId, NotificationId, OutboxIntentId, ProposalId, ReflectorProposalId,
    SentinelId, ThreadId, TimestampMs, TraceId, TurnId,
};
use crate::memory::{EntityKind, MemorySourceKind};
use crate::notify::{NotificationTriageState, NotificationUrgency};
use crate::{CapabilityClass, HarnessKind, ModelTier};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub global_seq: u64,
    pub event_id: EventId,
    pub thread_id: Option<ThreadId>,
    pub stream_seq: Option<u64>,
    pub trace_id: TraceId,
    pub causal_parents: SmallVec<[EventId; 2]>,
    pub occurred_at_ms: TimestampMs,
    pub actor: EventActor,
    pub payload: EventPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventActor {
    User {
        device_id: String,
    },
    Orchestrator {
        turn_id: TurnId,
    },
    Worker {
        node_id: NodeId,
        harness: HarnessKind,
    },
    Verifier {
        node_id: NodeId,
    },
    Proactive {
        source_id: String,
    },
    System,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityLayer {
    ConfigBoot,
    Transport,
    ToolCall,
}

impl SecurityLayer {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConfigBoot => "config_boot",
            Self::Transport => "transport",
            Self::ToolCall => "tool_call",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadTitleSource {
    /// Thread created untitled or with the default `"New conversation"` title.
    #[default]
    Default,
    /// Auto-derived 60-character truncated snippet from the first user message.
    FallbackSnippet,
    /// Generated asynchronously by Helium after the first user turn.
    AutoHelium,
    /// Explicitly provided by the user (at creation or via manual rename).
    User,
}

impl ThreadTitleSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::FallbackSnippet => "fallback_snippet",
            Self::AutoHelium => "auto_helium",
            Self::User => "user",
        }
    }

    pub fn from_db_str(raw: &str) -> Option<Self> {
        match raw.trim() {
            "default" => Some(Self::Default),
            "fallback_snippet" => Some(Self::FallbackSnippet),
            "auto_helium" => Some(Self::AutoHelium),
            "user" => Some(Self::User),
            _ => None,
        }
    }

    /// Returns true if an asynchronous Helium auto-title is allowed to replace this title.
    pub fn allows_auto_title(self) -> bool {
        matches!(self, Self::Default | Self::FallbackSnippet)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventPayload {
    ThreadCreated {
        title: String,
        default_tier: ModelTier,
        harness_kind: HarnessKind,
    },
    ThreadTitleUpdated {
        title: String,
        source: ThreadTitleSource,
    },
    ThreadArchived {
        thread_id: ThreadId,
    },
    ThreadExternalConversationLinked {
        harness_kind: HarnessKind,
        external_conversation_id: String,
    },
    UserMessageReceived {
        turn_id: TurnId,
        message_id: MessageId,
        text: String,
        attachment_hashes: Vec<CasHash>,
        budget: BudgetEnvelope,
    },
    TurnStateChanged {
        turn_id: TurnId,
        from: TurnState,
        to: TurnState,
        reason: Option<String>,
    },
    TurnBackgrounded {
        turn_id: TurnId,
        reason: String,
    },
    TurnProcessLinked {
        turn_id: TurnId,
        pgid: i64,
    },
    SystemNoticeRecorded {
        turn_id: TurnId,
        message_id: MessageId,
        text: String,
        notice_kind: String,
    },
    SteeringInjected {
        turn_id: TurnId,
        directive: String,
        preemptive: bool,
    },
    ContextCompiled {
        turn_id: TurnId,
        prefix_hash_t0: CasHash,
        prefix_hash_t1: CasHash,
        prefix_hash_t2: CasHash,
        prompt_cas_hash: CasHash,
        mounted_tools: Vec<String>,
    },
    AssistantMessageCompleted {
        turn_id: TurnId,
        message_id: MessageId,
        text: String,
        content_cas_hash: Option<CasHash>,
        harness: HarnessKind,
        model: String,
    },
    LlmStepCompleted {
        turn_id: TurnId,
        node_id: Option<NodeId>,
        harness: HarnessKind,
        model: String,
        input_tokens: u64,
        cached_input_tokens: u64,
        output_tokens: u64,
        cost_microdollars: u64,
        response_cas_hash: CasHash,
    },
    ToolCallRequested {
        turn_id: TurnId,
        call_id: CallId,
        server: String,
        tool: String,
        cap: CapabilityClass,
        args_json: String,
    },
    ToolCallTransition {
        turn_id: TurnId,
        call_id: CallId,
        server: String,
        tool: String,
        cap: CapabilityClass,
        from: ToolState,
        to: ToolState,
        output_preview: Option<String>,
        output_cas_hash: Option<CasHash>,
        error: Option<String>,
    },
    // =========================================================================
    // Sprint 2: Dynamic Task DAG, Isolated Workers & Cross-Family Critic
    // =========================================================================
    WorkGraphNodeAdded {
        turn_id: TurnId,
        node_id: NodeId,
        parent_node_id: Option<NodeId>,
        depth: u8,
        priority: u8,
        group_id: Option<String>,
        node_kind: NodeKind,
        speculative: bool,
        require_verification: bool,
        budget_lease: BudgetEnvelope,
    },
    WorkGraphEdgeAdded {
        turn_id: TurnId,
        from: NodeId,
        to: NodeId,
        condition: EdgeCondition,
    },
    WorkGraphEdgeSatisfied {
        turn_id: TurnId,
        from: NodeId,
        to: NodeId,
    },
    WorkGraphNodeTransition {
        turn_id: TurnId,
        node_id: NodeId,
        from: WorkerState,
        to: WorkerState,
        worker_epoch: Option<String>,
        worker_pgid: Option<i64>,
        output_cas_hash: Option<CasHash>,
        output_preview: Option<String>,
        budget_spent: Option<BudgetUsage>,
        error: Option<String>,
    },
    WorkGraphNodePromoted {
        turn_id: TurnId,
        node_id: NodeId,
    },
    WorkGraphNodeSteered {
        turn_id: TurnId,
        node_id: NodeId,
        directive: String,
    },
    CriticVerdictRecorded {
        turn_id: TurnId,
        node_id: Option<NodeId>,
        generator_family: ModelFamily,
        critic_family: ModelFamily,
        revision_round: u8,
        verdict: CriticVerdict,
    },
    // =========================================================================
    // Sprint 2: Approvals, Outbox FSM & Standing Capability Leases
    // =========================================================================
    OutboxIntentStaged {
        intent_id: OutboxIntentId,
        turn_id: Option<TurnId>,
        call_id: Option<CallId>,
        idempotency_key: [u8; 32],
        server: String,
        tool: String,
        payload_json: String,
        payload_cas_hash: CasHash,
        preview_json: String,
        preview_card_cas_hash: CasHash,
        high_risk: bool,
        expires_at_ms: TimestampMs,
    },
    ApprovalTransition {
        intent_id: OutboxIntentId,
        revision: u32,
        payload_blake3: CasHash,
        payload_json: Option<String>,
        payload_cas_hash: Option<CasHash>,
        preview_json: Option<String>,
        preview_card_cas_hash: Option<CasHash>,
        from: ApprovalState,
        to: ApprovalState,
        stepup_verified: bool,
        note: Option<String>,
    },
    OutboxTransition {
        intent_id: OutboxIntentId,
        from: OutboxState,
        to: OutboxState,
        lease_owner: Option<String>,
        lease_expires_at_ms: Option<TimestampMs>,
        retry_after_ms: Option<TimestampMs>,
        remote_ref: Option<String>,
        error: Option<String>,
    },
    CapabilityLeaseGranted {
        lease_id: LeaseId,
        server: String,
        tool_pattern: String,
        scope_json: String,
        max_uses: u32,
        expires_at_ms: TimestampMs,
    },
    CapabilityLeaseUsed {
        lease_id: LeaseId,
        intent_id: OutboxIntentId,
    },
    CapabilityLeaseRevoked {
        /// None = Panic Freeze All Leases
        lease_id: Option<LeaseId>,
    },
    NotificationDispatched {
        notification_id: NotificationId,
        urgency: NotificationUrgency,
        channel: String,
        title: String,
        body: String,
        route: Option<String>,
        dedup_key: String,
        status: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        watch_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata_json: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_triage_state: Option<NotificationTriageState>,
    },
    NotificationTriaged {
        notification_id: NotificationId,
        triage_state: NotificationTriageState,
        snoozed_until: Option<String>,
        resolved_at: Option<String>,
    },
    NotificationThreadLinked {
        notification_id: NotificationId,
        thread_id: ThreadId,
    },
    NotificationsReconciled {
        target_key: Option<String>,
        watch_id: Option<String>,
        resolved_at: String,
    },
    NotificationAnswered {
        notification_id: NotificationId,
        delivery_mode: DecisionDeliveryMode,
        delivery_status: DecisionDeliveryStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_ref: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_option_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_option_label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        answer_text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        attempted_at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resolved_at: Option<String>,
    },
    SecurityPolicyViolation {
        attempted_server: String,
        attempted_tool: String,
        rule: String,
        layer: SecurityLayer,
    },
    // =========================================================================
    // Sprint 3: Lossless Compaction, Progressive Tools/Skills, Memory & Proactive
    // =========================================================================
    ContextCompacted {
        compaction_id: CompactionId,
        parent_compaction_id: Option<CompactionId>,
        span_start_seq: u64,
        span_end_seq: u64,
        compaction_cas_hash: CasHash,
        summary_text: String,
        pointer_stubs_json: String,
        tokens_before: u64,
        tokens_after: u64,
    },
    ToolsMounted {
        turn_id: Option<TurnId>,
        tool_ids: Vec<String>,
        reason: String,
    },
    SkillLoaded {
        turn_id: Option<TurnId>,
        skill_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    MemoryClaimRecorded {
        claim_id: ClaimId,
        entity_id: EntityId,
        entity_name: String,
        entity_kind: EntityKind,
        predicate: String,
        content_text: String,
        source_kind: MemorySourceKind,
        supersedes_claim_id: Option<ClaimId>,
        confidence_bps: u16,
        valid_from_ms: TimestampMs,
        valid_to_ms: Option<TimestampMs>,
    },
    MemoryClaimPinned {
        claim_id: ClaimId,
        pinned: bool,
    },
    MemoryProposalSubmitted {
        proposal_id: ProposalId,
        turn_id: Option<TurnId>,
        entity_name: String,
        entity_kind: EntityKind,
        predicate: String,
        content_text: String,
        source_kind: MemorySourceKind,
        confidence_bps: u16,
        valid_from_ms: TimestampMs,
        valid_to_ms: Option<TimestampMs>,
        supersedes_claim_id: Option<ClaimId>,
    },
    MemoryProposalDecided {
        proposal_id: ProposalId,
        approved: bool,
        approved_claim_id: Option<ClaimId>,
        note: Option<String>,
    },
    CadenceUpserted {
        cadence_id: CadenceId,
        name: String,
        spec_json: String,
        enabled: bool,
        next_fire_at_ms: Option<TimestampMs>,
    },
    CadenceFired {
        cadence_id: CadenceId,
        name: String,
        scheduled_for_ms: TimestampMs,
        dry_run: bool,
        status: String,
        summary: String,
    },
    SentinelUpserted {
        sentinel_id: SentinelId,
        name: String,
        spec_json: String,
        enabled: bool,
        next_poll_at_ms: Option<TimestampMs>,
    },
    SentinelEvaluated {
        sentinel_id: SentinelId,
        name: String,
        stage2_invoked: bool,
        consecutive_hits: u32,
        dedup_key: String,
        urgency: NotificationUrgency,
        dry_run: bool,
        summary: String,
    },
    // =========================================================================
    // Sprint 4: Rich Artifacts, Feedback Signals & Weekly Reflector Proposals
    // =========================================================================
    ArtifactPublished {
        artifact_id: ArtifactId,
        turn_id: Option<TurnId>,
        title: String,
        media_type: String,
        card_kind: Option<String>,
        cas_hash: CasHash,
        raw_bytes: u64,
        metadata_json: String,
    },
    FeedbackRecorded {
        feedback_id: FeedbackId,
        target_event_id: Option<EventId>,
        target_id: String,
        turn_id: Option<TurnId>,
        signal: FeedbackSignalKind,
        tag: Option<String>,
        note: Option<String>,
    },
    ReflectorProposalStaged {
        proposal_id: ReflectorProposalId,
        proposal_kind: ReflectorProposalKind,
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
    ReflectorProposalDecided {
        proposal_id: ReflectorProposalId,
        approved: bool,
        note: Option<String>,
    },
}

impl EventPayload {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::ThreadCreated { .. } => "thread_created",
            Self::ThreadTitleUpdated { .. } => "thread_title_updated",
            Self::ThreadArchived { .. } => "thread_archived",
            Self::ThreadExternalConversationLinked { .. } => "thread_external_conversation_linked",
            Self::UserMessageReceived { .. } => "user_message_received",
            Self::TurnStateChanged { .. } => "turn_state_changed",
            Self::TurnBackgrounded { .. } => "turn_backgrounded",
            Self::TurnProcessLinked { .. } => "turn_process_linked",
            Self::SystemNoticeRecorded { .. } => "system_notice_recorded",
            Self::SteeringInjected { .. } => "steering_injected",
            Self::ContextCompiled { .. } => "context_compiled",
            Self::AssistantMessageCompleted { .. } => "assistant_message_completed",
            Self::LlmStepCompleted { .. } => "llm_step_completed",
            Self::ToolCallRequested { .. } => "tool_call_requested",
            Self::ToolCallTransition { .. } => "tool_call_transition",
            Self::WorkGraphNodeAdded { .. } => "work_graph_node_added",
            Self::WorkGraphEdgeAdded { .. } => "work_graph_edge_added",
            Self::WorkGraphEdgeSatisfied { .. } => "work_graph_edge_satisfied",
            Self::WorkGraphNodeTransition { .. } => "work_graph_node_transition",
            Self::WorkGraphNodePromoted { .. } => "work_graph_node_promoted",
            Self::WorkGraphNodeSteered { .. } => "work_graph_node_steered",
            Self::CriticVerdictRecorded { .. } => "critic_verdict_recorded",
            Self::OutboxIntentStaged { .. } => "outbox_intent_staged",
            Self::ApprovalTransition { .. } => "approval_transition",
            Self::OutboxTransition { .. } => "outbox_transition",
            Self::CapabilityLeaseGranted { .. } => "capability_lease_granted",
            Self::CapabilityLeaseUsed { .. } => "capability_lease_used",
            Self::CapabilityLeaseRevoked { .. } => "capability_lease_revoked",
            Self::NotificationDispatched { .. } => "notification_dispatched",
            Self::NotificationTriaged { .. } => "notification_triaged",
            Self::NotificationThreadLinked { .. } => "notification_thread_linked",
            Self::NotificationsReconciled { .. } => "notifications_reconciled",
            Self::NotificationAnswered { .. } => "notification_answered",
            Self::SecurityPolicyViolation { .. } => "security_policy_violation",
            Self::ContextCompacted { .. } => "context_compacted",
            Self::ToolsMounted { .. } => "tools_mounted",
            Self::SkillLoaded { .. } => "skill_loaded",
            Self::MemoryClaimRecorded { .. } => "memory_claim_recorded",
            Self::MemoryClaimPinned { .. } => "memory_claim_pinned",
            Self::MemoryProposalSubmitted { .. } => "memory_proposal_submitted",
            Self::MemoryProposalDecided { .. } => "memory_proposal_decided",
            Self::CadenceUpserted { .. } => "cadence_upserted",
            Self::CadenceFired { .. } => "cadence_fired",
            Self::SentinelUpserted { .. } => "sentinel_upserted",
            Self::SentinelEvaluated { .. } => "sentinel_evaluated",
            Self::ArtifactPublished { .. } => "artifact_published",
            Self::FeedbackRecorded { .. } => "feedback_recorded",
            Self::ReflectorProposalStaged { .. } => "reflector_proposal_staged",
            Self::ReflectorProposalDecided { .. } => "reflector_proposal_decided",
        }
    }
}
