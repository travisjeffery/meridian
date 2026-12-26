pub mod context;
pub mod fsm;
pub mod mailbox;
pub mod policy;

pub use context::{CompiledContext, HistoryEntry, MerkleContextBuilder};
pub use fsm::{FsmError, ToolCallFsm, TurnFsm, validate_tool_transition, validate_turn_transition};
pub use mailbox::{DualLaneMailbox, LaneItem, MailboxError};
pub use policy::{CapabilityGuard, PolicyDecision, SecurityViolationInfo};

use meridian_types::{
    BudgetEnvelope, BudgetError, BudgetUsage, CallId, CapabilityClass, CasHash,
    DEFAULT_ALLOWED_SERVERS, EventActor, EventEnvelope, EventId, EventPayload, HarnessKind,
    MessageId, ModelTier, SecurityLayer, ThreadId, TimestampMs, ToolState, TraceId, TurnId,
    TurnState,
};
use serde::{Deserialize, Serialize};
use smallvec::{SmallVec, smallvec};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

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
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KernelError {
    #[error("thread not found: {0}")]
    ThreadNotFound(ThreadId),
    #[error("turn not found: {0}")]
    TurnNotFound(TurnId),
    #[error("tool call not found: {0}")]
    ToolCallNotFound(CallId),
    #[error("thread {thread_id} already has active turn {active_turn_id}")]
    ThreadBusy {
        thread_id: ThreadId,
        active_turn_id: TurnId,
    },
    #[error("fsm error: {0}")]
    Fsm(#[from] FsmError),
    #[error("budget error: {0}")]
    Budget(#[from] BudgetError),
    #[error("causal violation: parent {parent} not strictly earlier than child {child}")]
    CausalViolation { parent: EventId, child: EventId },
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRecord {
    pub thread_id: ThreadId,
    pub title: String,
    pub default_tier: ModelTier,
    pub harness_kind: HarnessKind,
    pub external_conversation_id: Option<String>,
    pub mounted_tools: Vec<String>,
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
    pub prefix_hash_t0: Option<CasHash>,
    pub prefix_hash_t1: Option<CasHash>,
    pub prefix_hash_t2: Option<CasHash>,
    pub user_prompt: String,
    pub steering_directives: Vec<String>,
    pub last_event_id: Option<EventId>,
    pub reason: Option<String>,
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
    pub threads: BTreeMap<ThreadId, ThreadRecord>,
    pub turns: BTreeMap<TurnId, TurnRecord>,
    pub messages: BTreeMap<ThreadId, Vec<MessageRecord>>,
    pub tool_calls: BTreeMap<CallId, ToolCallRecord>,
    pub causal_seq: BTreeMap<EventId, u64>,
    pub security_violations: Vec<SecurityViolationRecord>,
    pub allowed_servers: BTreeSet<String>,
    pub read_only_mode: bool,
    pub rng: DeterministicRng,
}

impl KernelState {
    pub fn new(seed: u64, allowed_servers: BTreeSet<String>, read_only_mode: bool) -> Self {
        Self {
            next_global_seq: 1,
            threads: BTreeMap::new(),
            turns: BTreeMap::new(),
            messages: BTreeMap::new(),
            tool_calls: BTreeMap::new(),
            causal_seq: BTreeMap::new(),
            security_violations: Vec::new(),
            allowed_servers,
            read_only_mode,
            rng: DeterministicRng::new(seed),
        }
    }

    pub fn with_defaults(seed: u64) -> Self {
        let allowed = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        Self::new(seed, allowed, true)
    }

    /// Computes a deterministic BLAKE3 digest over all operational projections (excluding RNG state).
    pub fn canonical_hash(&self) -> CasHash {
        #[derive(Serialize)]
        struct CanonicalSnapshot<'a> {
            next_global_seq: u64,
            threads: &'a BTreeMap<ThreadId, ThreadRecord>,
            turns: &'a BTreeMap<TurnId, TurnRecord>,
            messages: &'a BTreeMap<ThreadId, Vec<MessageRecord>>,
            tool_calls: &'a BTreeMap<CallId, ToolCallRecord>,
            security_violations: &'a [SecurityViolationRecord],
        }
        let snap = CanonicalSnapshot {
            next_global_seq: self.next_global_seq,
            threads: &self.threads,
            turns: &self.turns,
            messages: &self.messages,
            tool_calls: &self.tool_calls,
            security_violations: &self.security_violations,
        };
        let bytes = serde_json::to_vec(&snap).expect("canonical snapshot serialization cannot fail");
        CasHash::from_bytes(&bytes)
    }
}

#[derive(Debug, Clone)]
pub enum KernelInput {
    CreateThread {
        title: String,
        default_tier: ModelTier,
        harness_kind: HarnessKind,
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
        user_message: String,
        prefix_hash_t0: CasHash,
        prefix_hash_t1: CasHash,
        prefix_hash_t2: CasHash,
        prompt_cas_hash: CasHash,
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
                    "New conversation".to_string()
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

                // Typestate guard: Queued -> Planning -> Running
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
                        reason: Some("dispatch_turn".to_string()),
                    },
                )?;

                // Compile Merkle Prefix Context (Tiers 0..3)
                let history: Vec<HistoryEntry> = state
                    .messages
                    .get(&thread_id)
                    .map(|msgs| {
                        msgs.iter()
                            .filter(|m| m.message_id != message_id)
                            .map(|m| HistoryEntry {
                                role: m.role.clone(),
                                content: m.content_text.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                let compiled = MerkleContextBuilder::build(
                    &state.allowed_servers,
                    &thread.mounted_tools,
                    &history,
                    &[],
                    &text,
                    now_ms,
                );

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
                    user_message: text,
                    prefix_hash_t0: compiled.prefix_hash_t0,
                    prefix_hash_t1: compiled.prefix_hash_t1,
                    prefix_hash_t2: compiled.prefix_hash_t2,
                    prompt_cas_hash: compiled.prompt_cas_hash,
                });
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
                            from: turn.state,
                            to: TurnState::Interrupted,
                            reason: Some(format!("preemptive_steer: {directive}")),
                        },
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason: "preemptive_steer".to_string(),
                    });
                } else if turn.state == TurnState::Running {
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
                            from: TurnState::Running,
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
                            to: TurnState::Running,
                            reason: Some("steer_incorporated".to_string()),
                        },
                    )?;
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
                out.effects.push(Effect::CancelScope {
                    thread_id,
                    turn_id,
                    reason,
                });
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

                // Check wall clock and tool call budget before dispatching
                let elapsed = now_ms.saturating_sub(turn.started_at_ms).max(0) as u64;
                let mut projected_usage = turn.usage;
                projected_usage.elapsed_wall_clock_ms =
                    projected_usage.elapsed_wall_clock_ms.max(elapsed);

                if let Err(budget_err) = projected_usage
                    .check_within(&turn.budget)
                    .and_then(|_| projected_usage.reserve_tool_call(&turn.budget))
                {
                    let parents: SmallVec<[EventId; 2]> = turn.last_event_id.into_iter().collect();
                    emit(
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
                            reason: Some(budget_err.to_string()),
                        },
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason: budget_err.to_string(),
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
                    let history: Vec<HistoryEntry> = state
                        .messages
                        .get(&thread_id)
                        .map(|msgs| {
                            msgs.iter()
                                .map(|m| HistoryEntry {
                                    role: m.role.clone(),
                                    content: m.content_text.clone(),
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let tool_summary = format!(
                        "<untrusted_tool_output server=\"{}\" tool=\"{}\">\n{}\n</untrusted_tool_output>\n\
                         Synthesize the answer for the user based on this read-only tool output.",
                        tc.server, tc.tool_name, output_preview
                    );
                    let compiled = MerkleContextBuilder::build(
                        &state.allowed_servers,
                        &thread.mounted_tools,
                        &history,
                        &turn.steering_directives,
                        &tool_summary,
                        now_ms,
                    );
                    out.effects.push(Effect::RunHarnessStep {
                        thread_id,
                        turn_id,
                        harness: thread.harness_kind,
                        tier: thread.default_tier,
                        external_conversation_id: thread.external_conversation_id,
                        compiled_prompt: compiled.full_prompt,
                        user_message: tool_summary,
                        prefix_hash_t0: compiled.prefix_hash_t0,
                        prefix_hash_t1: compiled.prefix_hash_t1,
                        prefix_hash_t2: compiled.prefix_hash_t2,
                        prompt_cas_hash: compiled.prompt_cas_hash,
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
                    // Late arrival after cancel/interrupt: cleanly ignored!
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

                // Check budget after accounting for this step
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
                    let target_state = if usage_check.check_within(&updated_turn.budget).is_ok() {
                        TurnState::Completed
                    } else {
                        TurnState::BudgetExhausted
                    };
                    let reason = match usage_check.check_within(&updated_turn.budget) {
                        Ok(()) => Some("final_answer".to_string()),
                        Err(e) => Some(e.to_string()),
                    };
                    emit(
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
                } else if let Err(budget_err) = usage_check.check_within(&updated_turn.budget) {
                    emit(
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
                            reason: Some(budget_err.to_string()),
                        },
                    )?;
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason: budget_err.to_string(),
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
                emit(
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
                        reason: Some(error),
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
                    out.effects.push(Effect::CancelScope {
                        thread_id,
                        turn_id,
                        reason,
                    });
                }
            }

            KernelInput::CrashRecover => {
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
                }
            }
        }

        Ok(out)
    }

    /// Deterministically applies a committed `EventEnvelope` to `KernelState`.
    /// Enforces strict causal acyclicity (`parent.global_seq < child.global_seq`) and FSM validity.
    pub fn apply_event(state: &mut KernelState, event: &EventEnvelope) -> Result<(), KernelError> {
        // Verify causal acyclicity: every causal parent must already exist with strictly smaller global_seq.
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
                let thread_id = event
                    .thread_id
                    .ok_or_else(|| KernelError::InvalidInput("ThreadCreated missing thread_id".into()))?;
                state.threads.insert(
                    thread_id,
                    ThreadRecord {
                        thread_id,
                        title: title.clone(),
                        default_tier: *default_tier,
                        harness_kind: *harness_kind,
                        external_conversation_id: None,
                        mounted_tools: Vec::new(),
                        active_turn_id: None,
                        last_stream_seq: event.stream_seq.unwrap_or(1),
                        last_event_id: Some(event.event_id),
                        created_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                        archived: false,
                    },
                );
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
                    if thread.title == "New conversation" {
                        let snippet: String = text.trim().chars().take(60).collect();
                        if !snippet.is_empty() {
                            thread.title = snippet;
                        }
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
                        prefix_hash_t0: None,
                        prefix_hash_t1: None,
                        prefix_hash_t2: None,
                        user_prompt: text.clone(),
                        steering_directives: Vec::new(),
                        last_event_id: Some(event.event_id),
                        reason: None,
                        started_at_ms: event.occurred_at_ms,
                        updated_at_ms: event.occurred_at_ms,
                    },
                );
                state.messages.entry(thread_id).or_default().push(MessageRecord {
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
                turn.state = *to;
                turn.reason = reason.clone();
                turn.last_event_id = Some(event.event_id);
                turn.updated_at_ms = event.occurred_at_ms;
                let thread_id = turn.thread_id;
                if to.is_terminal() {
                    if let Some(thread) = state.threads.get_mut(&thread_id) {
                        if thread.active_turn_id == Some(*turn_id) {
                            thread.active_turn_id = None;
                        }
                    }
                }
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
                state.messages.entry(thread_id).or_default().push(MessageRecord {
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

            EventPayload::WorkGraphNodeTransition { .. }
            | EventPayload::OutboxIntentStaged { .. }
            | EventPayload::ApprovalTransition { .. }
            | EventPayload::OutboxTransition { .. } => {}
        }

        Ok(())
    }
}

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
        let target = if tc.state == ToolState::PendingPolicy {
            ToolState::Denied
        } else {
            ToolState::Cancelled
        };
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
            },
            2_000,
        )
        .unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
        log.extend(o2.events);

        // Request an admitter call -> must be denied with SecurityPolicyViolation and zero MCP effects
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

        // Request a W2 external write -> blocked cleanly in Sprint 1
        let o4 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "slack".into(),
                tool: "conversations_add_message".into(),
                cap: CapabilityClass::W2WriteExternal,
                args_json: "{\"channel\":\"#general\"}".into(),
            },
            2_600,
        )
        .unwrap();
        assert!(o4.effects.is_empty());
        log.extend(o4.events);

        // Request an R2 read -> dispatched
        let o5 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "kubernetes".into(),
                tool: "pods_list".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{}".into(),
            },
            2_700,
        )
        .unwrap();
        assert!(matches!(
            o5.effects.as_slice(),
            [Effect::ExecuteMcpTool { server, .. }] if server == "kubernetes"
        ));
        let call_id = match &o5.effects[0] {
            Effect::ExecuteMcpTool { call_id, .. } => *call_id,
            _ => unreachable!(),
        };
        log.extend(o5.events);

        let o6 = Kernel::step(
            &mut state,
            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview: "all pods Running".into(),
                output_cas_hash: None,
                continue_turn: false,
            },
            3_000,
        )
        .unwrap();
        log.extend(o6.events);

        let resp_hash = CasHash::from_bytes(b"All pods are healthy.");
        let o7 = Kernel::step(
            &mut state,
            KernelInput::LlmStepFinished {
                thread_id,
                turn_id,
                harness: HarnessKind::AgyStreamJson,
                model: "agy-default".into(),
                response_text: "All pods are healthy.".into(),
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
        log.extend(o7.events);

        // Replay from scratch into a clean KernelState and verify bit-identical hash
        let mut replayed = KernelState::with_defaults(9999);
        for ev in &log {
            Kernel::apply_event(&mut replayed, ev).unwrap();
        }
        assert_eq!(state.canonical_hash(), replayed.canonical_hash());
    }
}
