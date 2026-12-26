use crate::budget::BudgetEnvelope;
use crate::fsm::{ApprovalState, OutboxState, ToolState, TurnState, WorkerState};
use crate::ids::{
    CallId, CasHash, EventId, MessageId, NodeId, OutboxIntentId, ThreadId, TimestampMs, TraceId,
    TurnId,
};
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
    User { device_id: String },
    Orchestrator { turn_id: TurnId },
    Worker { node_id: NodeId, harness: HarnessKind },
    Verifier { node_id: NodeId },
    Proactive { source_id: String },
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventPayload {
    ThreadCreated {
        title: String,
        default_tier: ModelTier,
        harness_kind: HarnessKind,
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
    WorkGraphNodeTransition {
        node_id: NodeId,
        from: WorkerState,
        to: WorkerState,
        output_cas_hash: Option<CasHash>,
    },
    OutboxIntentStaged {
        intent_id: OutboxIntentId,
        idempotency_key: [u8; 32],
        server: String,
        tool: String,
        payload_cas_hash: CasHash,
        preview_card_cas_hash: CasHash,
        high_risk: bool,
        expires_at_ms: TimestampMs,
    },
    ApprovalTransition {
        intent_id: OutboxIntentId,
        revision: u32,
        payload_blake3: CasHash,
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
        remote_ref: Option<String>,
        error: Option<String>,
    },
    SecurityPolicyViolation {
        attempted_server: String,
        attempted_tool: String,
        rule: String,
        layer: SecurityLayer,
    },
}

impl EventPayload {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::ThreadCreated { .. } => "thread_created",
            Self::ThreadArchived { .. } => "thread_archived",
            Self::ThreadExternalConversationLinked { .. } => "thread_external_conversation_linked",
            Self::UserMessageReceived { .. } => "user_message_received",
            Self::TurnStateChanged { .. } => "turn_state_changed",
            Self::SteeringInjected { .. } => "steering_injected",
            Self::ContextCompiled { .. } => "context_compiled",
            Self::AssistantMessageCompleted { .. } => "assistant_message_completed",
            Self::LlmStepCompleted { .. } => "llm_step_completed",
            Self::ToolCallRequested { .. } => "tool_call_requested",
            Self::ToolCallTransition { .. } => "tool_call_transition",
            Self::WorkGraphNodeTransition { .. } => "work_graph_node_transition",
            Self::OutboxIntentStaged { .. } => "outbox_intent_staged",
            Self::ApprovalTransition { .. } => "approval_transition",
            Self::OutboxTransition { .. } => "outbox_transition",
            Self::SecurityPolicyViolation { .. } => "security_policy_violation",
        }
    }
}
