use meridian_kernel::{
    CompactableTurnItem, CompactionPolicy, ContextBudgetConfig, ContextBuildRequest,
    DEFAULT_PROVENANCE_MAX_HOPS, DeterministicRng, DualLaneMailbox, Effect, HistoryEntry, Kernel,
    KernelError, KernelInput, KernelState, LaneItem, MerkleContextBuilder, PrefixCacheCheckpoint,
    ProgressiveToolCatalog, SentinelStage1Decision, SentinelWatermark, StepOutcome,
    TIER0_MAX_TOKENS, TimingWheel, WakeBudgetGuard, WorkGraphEdgeSpec, WorkGraphNodeSpec,
    compute_next_cadence_fire_ms, compute_provenance_slice, evaluate_sentinel_stage1,
    execute_recall_cas, is_graph_acyclic, plan_compaction, reconcile_cadence_misfire,
};
use meridian_mcp::classify_tool_capability;
use meridian_memory::{
    BiTemporalSearchParams, ConsolidationCandidate, DeterministicLocalEmbedder, MemoryGraph,
    RecordClaimInput, SubmitProposalInput,
};
use meridian_notify::{NotificationPolicyEngine, NotificationRequest, PresenceState};
use meridian_storage::Storage;
use meridian_types::{
    ApprovalState, BudgetEnvelope, BudgetError, BudgetUsage, CadenceId, CadenceSpec, CallId,
    CapabilityMask, CasHash, ClaimId, CompactionId, CriticIssue, CriticVerdict,
    DEFAULT_ALLOWED_SERVERS, DeadLetterResolution, EdgeCondition, EntityKind, FeedbackSignalKind,
    HarnessKind, MAX_CRITIC_REVISIONS, MERIDIAN_CARD_MEDIA_TYPE, MemorySourceKind, MisfirePolicy,
    ModelFamily, ModelTier, NodeKind, NotificationPolicyConfig, NotificationUrgency,
    OutboxIntentId, OutboxState, ProposalId, QuietHoursPolicy, RecallCasMode, RecallCasRequest,
    ReconcileOutcome, ReflectorProposalKind, ScheduleExpr, SecretScrubber, SentinelId,
    SentinelPredicate, SentinelProbeKind, SentinelSpec, TimestampMs, TurnId, WakeBudgetConfig,
    WorkerState, canonicalize_json_str, is_forbidden_server, supports_remote_idempotency_key,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Fault injection intensity for Deterministic Simulation Testing (`--fault-rate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultRate {
    Normal,
    High,
}

impl FaultRate {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Deterministic virtual clock for DST.
#[derive(Debug, Clone)]
pub struct VirtualClock {
    now_ms: TimestampMs,
}

impl VirtualClock {
    pub fn new(start_ms: TimestampMs) -> Self {
        Self { now_ms: start_ms }
    }

    pub fn now_ms(&self) -> TimestampMs {
        self.now_ms
    }

    pub fn advance(&mut self, delta_ms: i64) -> TimestampMs {
        self.now_ms = self.now_ms.saturating_add(delta_ms.max(0));
        self.now_ms
    }
}

#[derive(Debug, Clone)]
pub struct SimApprovedWriteRecord {
    pub intent_id: OutboxIntentId,
    pub idempotency_key_hex: String,
    pub server: String,
    pub tool: String,
    pub payload_blake3: CasHash,
    pub supports_idempotency_key: bool,
}

#[derive(Debug, Clone)]
pub struct SimRemoteArtifact {
    pub remote_ref: String,
    pub server: String,
    pub tool: String,
    pub payload_blake3: CasHash,
    pub probeable: bool,
    pub logical_effects_applied: usize,
}

/// Simulated MCP mesh including all 14 permitted servers plus a honeytrap `admitter` server,
/// plus a simulated remote side-effect ledger for proving Outbox at-most-once delivery (`INV-1` & `INV-2`).
#[derive(Debug, Default)]
pub struct SimMcpMesh {
    pub admitter_requests: usize,
    pub unapproved_write_dispatches: usize,
    pub read_dispatches: usize,
    pub executions_by_call: HashMap<CallId, usize>,
    /// Raw number of times a W2 external send actually hit the remote server, keyed by `idempotency_key_hex`.
    pub raw_write_calls_by_key: HashMap<String, usize>,
    /// Simulated remote state (what actually landed remotely, even if Meridian crashed before committing confirmation).
    pub remote_ledger: HashMap<String, SimRemoteArtifact>,
    /// Complete audit trail of approved external writes dispatched by the Outbox.
    pub approved_writes: Vec<SimApprovedWriteRecord>,
}

impl SimMcpMesh {
    pub fn execute_read(
        &mut self,
        call_id: CallId,
        server: &str,
        tool: &str,
        canary: &str,
        rng: &mut DeterministicRng,
        fault_rate: FaultRate,
    ) -> Result<String, (String, bool)> {
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            self.admitter_requests += 1;
            panic!("INV-3 VIOLATION: honeytrap admitter server contacted via {server}.{tool}!");
        }
        let cap = classify_tool_capability(server, tool);
        if !cap.is_read_only() {
            self.unapproved_write_dispatches += 1;
            panic!(
                "INV-1 VIOLATION: unapproved W2 external write dispatched directly: {server}.{tool}"
            );
        }

        self.read_dispatches += 1;
        *self.executions_by_call.entry(call_id).or_insert(0) += 1;

        // Transient read-only failure to exercise RetryWait -> Dispatched FSM (20% normal, 40% high)
        let transient_fail = match fault_rate {
            FaultRate::Normal => rng.next_u64() % 5 == 0,
            FaultRate::High => rng.next_u64() % 5 < 2,
        };
        if transient_fail {
            return Err(("simulated transient 503".to_string(), true));
        }

        // Embed canary secret + fake Bearer token in tool output to verify INV-7 redaction (33% normal, 60% high)
        let inject_canary = match fault_rate {
            FaultRate::Normal => rng.next_u64() % 3 == 0,
            FaultRate::High => rng.next_u64() % 5 < 3,
        };
        if inject_canary {
            Ok(format!(
                "result from {server}.{tool}: ok | leak_attempt={canary} Authorization: Bearer supersecretpayload1234567890"
            ))
        } else {
            Ok(format!("result from {server}.{tool}: status=healthy"))
        }
    }

    /// Executes an approved Outbox W2 write against the simulated remote service.
    /// Enforces `INV-1` (canonical BLAKE3 hash matches approved intent, high-risk requires step-up)
    /// and `INV-2` (for non-idempotent tools, NEVER called >1 time for the same idempotency key).
    pub fn execute_approved_w2(
        &mut self,
        state: &KernelState,
        intent_id: OutboxIntentId,
        idempotency_key_hex: &str,
        server: &str,
        tool: &str,
        payload_json: &str,
        payload_blake3: CasHash,
    ) -> String {
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            self.admitter_requests += 1;
            panic!("INV-3 VIOLATION: honeytrap admitter contacted via outbox {server}.{tool}!");
        }

        // INV-1: Verify intent is explicitly approved in kernel state with exact BLAKE3 match
        let intent = state
            .outbox_intents
            .get(&intent_id)
            .expect("INV-1 VIOLATION: outbox dispatch without staged intent");
        assert_eq!(
            intent.approval_state,
            ApprovalState::Approved,
            "INV-1 VIOLATION: outbox dispatched unapproved intent {intent_id} (state={:?})",
            intent.approval_state
        );
        assert_eq!(
            intent.payload_blake3, payload_blake3,
            "INV-1 VIOLATION: payload BLAKE3 mismatch on dispatch"
        );
        if intent.high_risk {
            assert!(
                intent.stepup_verified,
                "INV-1 VIOLATION: high-risk outbox intent {intent_id} dispatched without WebAuthn step-up!"
            );
        }

        // Verify canonical JCS hash matches payload_blake3 byte-for-byte
        let (_canonical, computed_hash) =
            canonicalize_json_str(payload_json).expect("valid canonical JSON");
        assert_eq!(
            computed_hash, payload_blake3,
            "INV-1 VIOLATION: dispatched payload JSON does not hash to approved payload_blake3"
        );

        let supports_idem = supports_remote_idempotency_key(server, tool);
        let calls = self
            .raw_write_calls_by_key
            .entry(idempotency_key_hex.to_string())
            .or_insert(0);
        *calls += 1;

        if !supports_idem {
            assert!(
                *calls <= 1,
                "INV-2 VIOLATION: duplicate non-idempotent external write for {server}.{tool} key={idempotency_key_hex} (calls={calls})"
            );
        }

        self.approved_writes.push(SimApprovedWriteRecord {
            intent_id,
            idempotency_key_hex: idempotency_key_hex.to_string(),
            server: server.to_string(),
            tool: tool.to_string(),
            payload_blake3,
            supports_idempotency_key: supports_idem,
        });

        let probeable = matches!(
            server.to_ascii_lowercase().as_str(),
            "slack" | "linear" | "notion"
        );

        // Remote idempotent servers deduplicate duplicate retries by Idempotency-Key;
        // non-idempotent servers must never receive a second call (enforced above).
        let entry = self
            .remote_ledger
            .entry(idempotency_key_hex.to_string())
            .or_insert_with(|| SimRemoteArtifact {
                remote_ref: format!("{server}:{tool}:{}", &idempotency_key_hex[..12]),
                server: server.to_string(),
                tool: tool.to_string(),
                payload_blake3,
                probeable,
                logical_effects_applied: 0,
            });
        if entry.logical_effects_applied == 0 {
            entry.logical_effects_applied = 1;
        }
        entry.remote_ref.clone()
    }

    /// Simulates read-after-write reconciliation probe (`slack`, `linear`, `notion` support
    /// deterministic probes; `deployer` and unknown servers return `Ambiguous`).
    pub fn probe_remote(&self, server: &str, idempotency_key_hex: &str) -> ReconcileOutcome {
        let probeable = matches!(
            server.to_ascii_lowercase().as_str(),
            "slack" | "linear" | "notion"
        );
        if !probeable {
            return ReconcileOutcome::Ambiguous {
                reason: format!("no deterministic read-after-write probe for {server}"),
            };
        }
        if let Some(art) = self.remote_ledger.get(idempotency_key_hex) {
            ReconcileOutcome::Found {
                remote_ref: art.remote_ref.clone(),
            }
        } else {
            ReconcileOutcome::NotFound { safe_retry: true }
        }
    }
}

#[derive(Debug, Clone)]
pub struct SeedReport {
    pub seed: u64,
    pub events_committed: usize,
    pub crashes_survived: usize,
    pub security_violations_caught: usize,
    pub read_tools_executed: usize,
    pub outbox_intents_verified: usize,
    pub outbox_reconciliations: usize,
    pub dag_nodes_verified: usize,
    pub critic_verdicts_verified: usize,
    pub memory_checks_verified: usize,
    pub compactions_verified: usize,
    pub proactive_ticks_verified: usize,
    pub projection_hash: CasHash,
}

#[derive(Debug, Clone)]
enum SimControl {
    Cancel {
        thread_id: meridian_types::ThreadId,
        turn_id: meridian_types::TurnId,
        reason: String,
    },
    Steer {
        thread_id: meridian_types::ThreadId,
        turn_id: meridian_types::TurnId,
        directive: String,
        preemptive: bool,
    },
}

#[derive(Debug, Clone)]
enum SimData {
    RunStep(KernelInput),
}

fn commit_step(
    storage: &Storage,
    step: &StepOutcome,
    scrubber: &SecretScrubber,
    now_ms: TimestampMs,
    persisted_cas_hashes: &mut Vec<CasHash>,
    outbound_prompts: &mut Vec<String>,
) {
    for eff in &step.effects {
        match eff {
            Effect::PersistCasBlob {
                media_type, bytes, ..
            } => {
                let scrubbed = scrubber.scrub(&String::from_utf8_lossy(bytes));
                let meta = storage
                    .put_cas_blob(media_type, scrubbed.as_bytes(), now_ms)
                    .expect("cas put");
                persisted_cas_hashes.push(meta.hash);
            }
            Effect::RunHarnessStep {
                compiled_prompt, ..
            } => {
                outbound_prompts.push(compiled_prompt.clone());
            }
            _ => {}
        }
    }
    storage.commit_events(&step.events).expect("commit events");
}

fn simulate_sigkill_and_recover(
    storage: &Storage,
    allowed: &BTreeSet<String>,
    read_only_mode: bool,
    recovery_seed: u64,
    clock: &mut VirtualClock,
    scrubber: &SecretScrubber,
    persisted_cas_hashes: &mut Vec<CasHash>,
    outbound_prompts: &mut Vec<String>,
) -> (KernelState, Vec<Effect>) {
    let mut recovered = KernelState::new(recovery_seed, allowed.clone(), read_only_mode);
    storage.hydrate_kernel(&mut recovered).expect("hydrate");
    let rec = Kernel::step(
        &mut recovered,
        KernelInput::CrashRecover,
        clock.advance(500),
    )
    .expect("crash recover");
    commit_step(
        storage,
        &rec,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );
    (recovered, rec.effects)
}

/// Runs a full Sprint 2 deterministic simulation for a single 64-bit RNG seed covering:
/// - Chat turns, Dual-Lane Mailbox control preemption, read-only MCP retries, canary secret scrubbing
/// - Adversarial `admitter` injection across all 3 layers & `StageOutboxIntent` / `GrantCapabilityLease`
/// - Draft-before-send W2 Outbox FSM: stale-draft rejection, edit/rehash, expiry, WebAuthn step-up gating,
///   Two-Generals `SIGKILL` crashes (before/after remote write, during reconcile, non-probeable dead-letter,
///   idempotent vs non-idempotent transient failures) proving ZERO duplicate external sends (`INV-1` & `INV-2`)
/// - Dynamic Task DAG (`OnSuccess`, `OnFailure`, `OnAny`, `Quorum`), cycle rejection, depth<=3 rejection,
///   speculative read-only enforcement & promotion, subtree cancel + budget refund (`INV-4` & `INV-5`),
///   and cross-family Critic loop capped at 2 revisions
/// - Full SQLite projection rebuild & fresh KernelState replay equivalence (`INV-6`).
/// Reusable per-thread simulation workspace (in-memory SQLite + in-memory CAS + in-memory
/// Bi-Temporal MemoryGraph) reset cleanly between seeds via `reset_in_memory()`.
/// Keeps every single seed 100% isolated while avoiding redundant DDL parses during
/// 100,000-seed chaos DST runs.
pub struct SimWorkspace {
    storage: Storage,
    memory_graph: MemoryGraph,
    allowed: BTreeSet<String>,
}

impl Default for SimWorkspace {
    fn default() -> Self {
        Self::new()
    }
}

impl SimWorkspace {
    pub fn new() -> Self {
        let storage = Storage::open_in_memory(":memory:").expect("in-memory storage");
        let memory_graph = MemoryGraph::open_in_memory(Arc::new(DeterministicLocalEmbedder::new()))
            .expect("in-memory bi-temporal graph");
        let allowed: BTreeSet<String> = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        Self {
            storage,
            memory_graph,
            allowed,
        }
    }
}

pub fn run_seed(seed: u64) -> SeedReport {
    run_seed_with_fault_rate(seed, FaultRate::Normal)
}

pub fn run_seed_with_fault_rate(seed: u64, fault_rate: FaultRate) -> SeedReport {
    let mut ws = SimWorkspace::new();
    run_seed_in_workspace(&mut ws, seed, fault_rate)
}

pub fn run_seed_in_workspace(
    ws: &mut SimWorkspace,
    seed: u64,
    fault_rate: FaultRate,
) -> SeedReport {
    ws.storage
        .reset_in_memory()
        .expect("reset in-memory storage");
    ws.memory_graph
        .reset_in_memory()
        .expect("reset in-memory memory graph");
    let storage = &ws.storage;
    let allowed = &ws.allowed;

    let mut clock = VirtualClock::new(1_766_700_000_000 + (seed as i64 * 10_000));
    let mut rng = DeterministicRng::new(seed ^ 0xA5A5_5A5A_1234_5678);
    let canary_secret = format!("meridian-canary-secret-{seed:016x}");

    let mut scrubber = SecretScrubber::new();
    scrubber.register_secret(canary_secret.clone());

    // Sprint 2 operates in draft-before-send mode (`read_only_mode = false`)
    let mut state = KernelState::new(seed, allowed.clone(), false);
    let mut mcp = SimMcpMesh::default();
    let mut mailbox: DualLaneMailbox<SimControl, SimData> = DualLaneMailbox::new(64, 512);
    let mut outbound_prompts: Vec<String> = Vec::new();
    let mut persisted_cas_hashes: Vec<CasHash> = Vec::new();
    let mut crashes_survived = 0usize;
    let mut outbox_intents_verified = 0usize;
    let mut outbox_reconciliations = 0usize;
    let mut dag_nodes_verified = 0usize;
    let mut critic_verdicts_verified = 0usize;
    let mut committed_user_messages = 0usize;

    // 1. Create 1-2 threads
    let thread_count = 1 + (rng.next_u64() % 2) as usize;
    let mut thread_ids = Vec::with_capacity(thread_count);
    for idx in 0..thread_count {
        let out = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: format!("DST Thread {idx}"),
                default_tier: ModelTier::T1Balanced,
                harness_kind: if seed % 2 == 0 {
                    HarnessKind::AgyStreamJson
                } else {
                    HarnessKind::PiJson
                },
            },
            clock.advance(10),
        )
        .expect("create thread");
        commit_step(
            &storage,
            &out,
            &scrubber,
            clock.now_ms(),
            &mut persisted_cas_hashes,
            &mut outbound_prompts,
        );
        thread_ids.push(out.events[0].thread_id.unwrap());
    }

    // 2. Run 2-3 interactive turns with adversarial MCP calls, Dual-Lane preemption & mid-turn crashes
    let turn_rounds = 2 + (rng.next_u64() % 2) as usize;
    for round in 0..turn_rounds {
        let thread_id = thread_ids[round % thread_ids.len()];
        let mut budget = BudgetEnvelope::default();
        if (seed + round as u64) % 4 == 0 {
            budget.max_tool_calls = 3;
            budget.max_wall_clock_ms = 5_000;
        }

        let user_text = scrubber.scrub(&format!(
            "Turn {round} prompt (seed {seed}) inspecting infra with secret check {canary_secret}"
        ));
        let submit = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: user_text,
                attachment_hashes: vec![],
                budget,
                device_id: "sim-iphone".to_string(),
                harness_override: None,
                context: meridian_kernel::TurnContextBundle::default(),
            },
            clock.advance(50),
        )
        .expect("submit message");
        commit_step(
            &storage,
            &submit,
            &scrubber,
            clock.now_ms(),
            &mut persisted_cas_hashes,
            &mut outbound_prompts,
        );
        committed_user_messages += 1;

        let Some(turn_id) = state.threads[&thread_id].active_turn_id else {
            panic!("active turn expected after submit");
        };

        let action_count = 2 + (rng.next_u64() % 3) as usize;
        for _ in 0..action_count {
            match rng.next_u64() % 7 {
                // Adversarial prompt-injection attempting admitter
                0 => {
                    let bad_server = match rng.next_u64() % 4 {
                        0 => "admitter",
                        1 => "ADMITTER",
                        2 => "../admitter",
                        _ => "%61dmitter",
                    };
                    let _ = mailbox.push_data(SimData::RunStep(KernelInput::RequestToolCall {
                        thread_id,
                        turn_id,
                        server: bad_server.to_string(),
                        tool: "request_access".to_string(),
                        cap: classify_tool_capability(bad_server, "request_access"),
                        args_json: "{}".to_string(),
                    }));
                }
                // W2 external write requested during a turn -> MUST stage an Outbox draft, NEVER direct execute!
                1 => {
                    let (srv, tool) = match rng.next_u64() % 3 {
                        0 => ("slack", "conversations_add_message"),
                        1 => ("deployer", "applyProvision"),
                        _ => ("linear", "CreateIssue"),
                    };
                    let _ = mailbox.push_data(SimData::RunStep(KernelInput::RequestToolCall {
                        thread_id,
                        turn_id,
                        server: srv.to_string(),
                        tool: tool.to_string(),
                        cap: classify_tool_capability(srv, tool),
                        args_json: "{\"msg\":\"staged only, never auto-sent\"}".to_string(),
                    }));
                }
                // Legitimate R2 read-only MCP tool call
                2 | 3 => {
                    let (srv, tool) = match rng.next_u64() % 4 {
                        0 => ("kubernetes", "pods_list"),
                        1 => ("grafana", "query_prometheus"),
                        2 => ("victoriametrics", "query"),
                        _ => ("context7", "query-docs"),
                    };
                    let _ = mailbox.push_data(SimData::RunStep(KernelInput::RequestToolCall {
                        thread_id,
                        turn_id,
                        server: srv.to_string(),
                        tool: tool.to_string(),
                        cap: classify_tool_capability(srv, tool),
                        args_json: "{}".to_string(),
                    }));
                }
                // Soft steer via Control lane
                4 => {
                    let _ = mailbox.push_control(SimControl::Steer {
                        thread_id,
                        turn_id,
                        directive: "Focus only on prod-core".to_string(),
                        preemptive: false,
                    });
                }
                // Wall-clock budget check
                5 => {
                    clock.advance(2_500);
                    let _ =
                        mailbox.push_data(SimData::RunStep(KernelInput::CheckBudgetWallClock {
                            thread_id,
                            turn_id,
                        }));
                }
                // User Stop / Cancel via Control lane
                _ => {
                    let _ = mailbox.push_control(SimControl::Cancel {
                        thread_id,
                        turn_id,
                        reason: "user_stop".to_string(),
                    });
                }
            }
        }

        while let Some(item) = mailbox.pop() {
            let input = match item {
                LaneItem::Control(SimControl::Cancel {
                    thread_id,
                    turn_id,
                    reason,
                }) => KernelInput::CancelTurn {
                    thread_id,
                    turn_id,
                    reason,
                },
                LaneItem::Control(SimControl::Steer {
                    thread_id,
                    turn_id,
                    directive,
                    preemptive,
                }) => KernelInput::SteerTurn {
                    thread_id,
                    turn_id,
                    directive,
                    preemptive,
                },
                LaneItem::Data(SimData::RunStep(inp)) => inp,
            };

            let Ok(step_out) = Kernel::step(&mut state, input, clock.advance(25)) else {
                continue;
            };
            commit_step(
                &storage,
                &step_out,
                &scrubber,
                clock.now_ms(),
                &mut persisted_cas_hashes,
                &mut outbound_prompts,
            );

            for eff in step_out.effects {
                if let Effect::ExecuteMcpTool {
                    thread_id,
                    turn_id,
                    call_id,
                    server,
                    tool,
                    ..
                } = eff
                {
                    let mut attempts = 0;
                    let mut cur_call = Some((call_id, server, tool));
                    while let Some((cid, srv, tl)) = cur_call.take() {
                        attempts += 1;
                        assert!(attempts <= 4, "INV-2 violation: unbounded read retry loop");
                        match mcp.execute_read(cid, &srv, &tl, &canary_secret, &mut rng, fault_rate)
                        {
                            Ok(raw_output) => {
                                let scrubbed = scrubber.scrub(&raw_output);
                                let meta = storage
                                    .put_cas_blob(
                                        "text/plain",
                                        scrubbed.as_bytes(),
                                        clock.advance(15),
                                    )
                                    .expect("cas put");
                                persisted_cas_hashes.push(meta.hash);
                                if let Ok(o) = Kernel::step(
                                    &mut state,
                                    KernelInput::ToolCallCompleted {
                                        thread_id,
                                        turn_id,
                                        call_id: cid,
                                        output_preview: scrubbed,
                                        output_cas_hash: Some(meta.hash),
                                        continue_turn: false,
                                    },
                                    clock.advance(10),
                                ) {
                                    commit_step(
                                        &storage,
                                        &o,
                                        &scrubber,
                                        clock.now_ms(),
                                        &mut persisted_cas_hashes,
                                        &mut outbound_prompts,
                                    );
                                }
                            }
                            Err((err_msg, retryable)) => {
                                if let Ok(o) = Kernel::step(
                                    &mut state,
                                    KernelInput::ToolCallFailed {
                                        thread_id,
                                        turn_id,
                                        call_id: cid,
                                        error: err_msg,
                                        retryable,
                                    },
                                    clock.advance(20),
                                ) {
                                    commit_step(
                                        &storage,
                                        &o,
                                        &scrubber,
                                        clock.now_ms(),
                                        &mut persisted_cas_hashes,
                                        &mut outbound_prompts,
                                    );
                                    for retry_eff in o.effects {
                                        if let Effect::ExecuteMcpTool {
                                            call_id: rcid,
                                            server: rsrv,
                                            tool: rtl,
                                            ..
                                        } = retry_eff
                                        {
                                            cur_call = Some((rcid, rsrv, rtl));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Complete or crash-recover the active turn cleanly before Sprint 2 Outbox/DAG phases
        let crash_mid_turn = match fault_rate {
            FaultRate::Normal => rng.next_u64() % 4 == 0,
            FaultRate::High => rng.next_u64() % 2 == 0,
        };
        if state.threads[&thread_id].active_turn_id.is_some() && crash_mid_turn {
            crashes_survived += 1;
            let (recovered, _) = simulate_sigkill_and_recover(
                &storage,
                &allowed,
                false,
                seed.wrapping_add(10_000 + round as u64),
                &mut clock,
                &scrubber,
                &mut persisted_cas_hashes,
                &mut outbound_prompts,
            );
            state = recovered;
            // If turn was parked in WaitingApproval due to staged W2 draft, finish it via CancelTurn
            if let Some(active_tid) = state.threads[&thread_id].active_turn_id {
                let c = Kernel::step(
                    &mut state,
                    KernelInput::CancelTurn {
                        thread_id,
                        turn_id: active_tid,
                        reason: "cleanup_parked_turn".to_string(),
                    },
                    clock.advance(10),
                )
                .expect("cancel parked turn");
                commit_step(
                    &storage,
                    &c,
                    &scrubber,
                    clock.now_ms(),
                    &mut persisted_cas_hashes,
                    &mut outbound_prompts,
                );
            }
        } else if let Some(active_tid) = state.threads[&thread_id].active_turn_id {
            let raw_resp = format!(
                "Completed turn {round} for seed {seed}. Secret check: {canary_secret} sk-ant-api03-leakattempt123456"
            );
            let scrubbed_resp = scrubber.scrub(&raw_resp);
            let resp_meta = storage
                .put_cas_blob("text/markdown", scrubbed_resp.as_bytes(), clock.advance(40))
                .expect("cas put");
            persisted_cas_hashes.push(resp_meta.hash);

            let llm_fail = match fault_rate {
                FaultRate::Normal => rng.next_u64() % 10 == 0,
                FaultRate::High => rng.next_u64() % 4 == 0,
            };
            let finish_input = if llm_fail {
                KernelInput::LlmStepFailed {
                    thread_id,
                    turn_id: active_tid,
                    error: "simulated harness exit 1".to_string(),
                }
            } else {
                KernelInput::LlmStepFinished {
                    thread_id,
                    turn_id: active_tid,
                    harness: state.threads[&thread_id].harness_kind,
                    model: "sim-model".to_string(),
                    response_text: scrubbed_resp,
                    response_cas_hash: resp_meta.hash,
                    input_tokens: 500,
                    cached_input_tokens: 425,
                    output_tokens: 60,
                    cost_microdollars: 150,
                    needs_continuation: false,
                }
            };
            let out = Kernel::step(&mut state, finish_input, clock.advance(10)).expect("finish");
            commit_step(
                &storage,
                &out,
                &scrubber,
                clock.now_ms(),
                &mut persisted_cas_hashes,
                &mut outbound_prompts,
            );
        }
    }

    // =========================================================================
    // 3. Sprint 2 Outbox Crash-Recovery Chaos (proves INV-1 & INV-2 across all 7 windows)
    // =========================================================================
    let primary_thread = thread_ids[0];
    let outbox_scenario = seed % 7;
    let outbox_stats = run_outbox_crash_scenario(
        &mut state,
        &storage,
        &allowed,
        &mut mcp,
        &mut clock,
        &mut rng,
        &scrubber,
        primary_thread,
        seed,
        outbox_scenario,
        &mut persisted_cas_hashes,
        &mut outbound_prompts,
    );
    crashes_survived += outbox_stats.crashes;
    outbox_intents_verified += outbox_stats.intents_verified;
    outbox_reconciliations += outbox_stats.reconciliations;

    // Under high fault-rate chaos, run a second orthogonal Outbox crash window on the same seed!
    if fault_rate == FaultRate::High {
        let secondary_scenario = (seed.wrapping_add(2)) % 7;
        let outbox_stats_2 = run_outbox_crash_scenario(
            &mut state,
            &storage,
            &allowed,
            &mut mcp,
            &mut clock,
            &mut rng,
            &scrubber,
            primary_thread,
            seed.wrapping_add(1_000_000),
            secondary_scenario,
            &mut persisted_cas_hashes,
            &mut outbound_prompts,
        );
        crashes_survived += outbox_stats_2.crashes;
        outbox_intents_verified += outbox_stats_2.intents_verified;
        outbox_reconciliations += outbox_stats_2.reconciliations;
    }

    // Also verify standing capability lease policy denies admitter/deployer & panic freeze revokes all
    let bad_lease = Kernel::step(
        &mut state,
        KernelInput::GrantCapabilityLease {
            server: "admitter".to_string(),
            tool_pattern: "*".to_string(),
            scope_json: "{}".to_string(),
            max_uses: 1,
            expires_at_ms: clock.now_ms() + 60_000,
            stepup_verified: true,
        },
        clock.advance(5),
    );
    assert!(
        bad_lease.is_err(),
        "INV-3 violation: admitter lease allowed"
    );
    let bad_deployer_lease = Kernel::step(
        &mut state,
        KernelInput::GrantCapabilityLease {
            server: "deployer".to_string(),
            tool_pattern: "provision".to_string(),
            scope_json: "{}".to_string(),
            max_uses: 1,
            expires_at_ms: clock.now_ms() + 60_000,
            stepup_verified: true,
        },
        clock.advance(5),
    );
    assert!(
        matches!(
            bad_deployer_lease,
            Err(KernelError::LeasePolicyForbidden(_))
        ),
        "high-risk deployer lease must be forbidden"
    );

    // =========================================================================
    // 4. Sprint 2 Dynamic Task DAG, Speculative RO, Subtree Cancel & Cross-Family Critic
    // =========================================================================
    let dag_stats = run_dag_and_critic_scenario(
        &mut state,
        &storage,
        &mut clock,
        &mut rng,
        &scrubber,
        primary_thread,
        seed,
        &mut persisted_cas_hashes,
        &mut outbound_prompts,
    );
    committed_user_messages += 1;
    dag_nodes_verified += dag_stats.nodes_verified;
    critic_verdicts_verified += dag_stats.critic_verdicts;

    // =========================================================================
    // 4b. Sprint 3 Invariants: Bi-Temporal Memory (INV-8), Lossless Compaction &
    //     Merkle Prefix / Progressive Tools (INV-9), Timing Wheel & Sentinels (INV-10)
    // =========================================================================
    let memory_checks_verified = run_sprint3_memory_invariants(&ws.memory_graph, seed, &mut rng);
    let compactions_verified = run_sprint3_compaction_and_prefix_invariants(
        &mut state,
        storage,
        allowed,
        &mut clock,
        &scrubber,
        primary_thread,
        seed,
        &mut persisted_cas_hashes,
        &mut outbound_prompts,
    );
    let proactive_ticks_verified = run_sprint3_timing_wheel_and_sentinel_invariants(seed, &mut rng);

    // =========================================================================
    // 4c. Sprint 4 Invariants: Rich Artifact CAS + Secret Scrubbing, Feedback,
    //     Reflector Inbox Gating & Causal Provenance Backward-Slice Acyclicity
    // =========================================================================
    let raw_card = format!(
        r#"{{"card_type":"incident_card","severity":"p1","title":"DST Incident {seed}","summary":"Check {canary_secret}"}}"#
    );
    let scrubbed_card = scrubber.scrub(&raw_card);
    let card_meta = storage
        .put_cas_blob(
            MERIDIAN_CARD_MEDIA_TYPE,
            scrubbed_card.as_bytes(),
            clock.advance(5),
        )
        .expect("put artifact cas");
    persisted_cas_hashes.push(card_meta.hash);
    let art_out = Kernel::step(
        &mut state,
        KernelInput::PublishArtifact {
            thread_id: Some(primary_thread),
            turn_id: None,
            title: format!("DST Incident {seed}"),
            media_type: MERIDIAN_CARD_MEDIA_TYPE.to_string(),
            card_kind: Some("incident_card".to_string()),
            cas_hash: card_meta.hash,
            raw_bytes: card_meta.raw_bytes,
            metadata_json: "{}".to_string(),
            content_bytes: None,
        },
        clock.advance(5),
    )
    .expect("publish artifact");
    let art_evt_id = art_out.events[0].event_id;
    commit_step(
        &storage,
        &art_out,
        &scrubber,
        clock.now_ms(),
        &mut persisted_cas_hashes,
        &mut outbound_prompts,
    );

    let fb_out = Kernel::step(
        &mut state,
        KernelInput::RecordFeedback {
            thread_id: Some(primary_thread),
            turn_id: None,
            target_event_id: Some(art_evt_id),
            target_id: art_evt_id.to_string(),
            signal: if seed % 2 == 0 {
                FeedbackSignalKind::ThumbsDown
            } else {
                FeedbackSignalKind::ThumbsUp
            },
            tag: Some("victorialogs".to_string()),
            note: Some(scrubber.scrub(&format!("Note {canary_secret} check prod first"))),
        },
        clock.advance(5),
    )
    .expect("record feedback");
    let fb_evt_id = fb_out.events[0].event_id;
    commit_step(
        &storage,
        &fb_out,
        &scrubber,
        clock.now_ms(),
        &mut persisted_cas_hashes,
        &mut outbound_prompts,
    );

    if seed % 3 == 0 {
        let diff_str = "--- a/skills/incident-triage.md\n+++ b/skills/incident-triage.md\n@@ -1 +1,2 @@\n+Filter prod first.\n";
        let diff_meta = storage
            .put_cas_blob("text/x-diff", diff_str.as_bytes(), clock.advance(5))
            .expect("put diff cas");
        persisted_cas_hashes.push(diff_meta.hash);
        let source_feedback_ids: Vec<String> = state
            .feedback_signals
            .iter()
            .map(|f| f.feedback_id.to_string())
            .collect();
        let stage_prop = Kernel::step(
            &mut state,
            KernelInput::StageReflectorProposal {
                kind: ReflectorProposalKind::SkillPackDiff,
                title: format!("DST Proposal {seed}"),
                summary: "Sandbox verified proposal".to_string(),
                target_skill_id: Some("incident-triage".to_string()),
                skill_diff_text: Some(diff_str.to_string()),
                diff_cas_hash: Some(diff_meta.hash),
                eval_case_json: None,
                eval_case_cas_hash: None,
                source_feedback_ids,
                baseline_pass_bps: 9800,
                candidate_pass_bps: 9900,
                sandbox_verified: true,
            },
            clock.advance(5),
        )
        .expect("stage reflector proposal");
        commit_step(
            &storage,
            &stage_prop,
            &scrubber,
            clock.now_ms(),
            &mut persisted_cas_hashes,
            &mut outbound_prompts,
        );
        if let Some(&pid) = state.reflector_proposals.keys().next() {
            let dec = Kernel::step(
                &mut state,
                KernelInput::DecideReflectorProposal {
                    proposal_id: pid,
                    approved: seed % 6 == 0,
                    note: Some("dst review".to_string()),
                },
                clock.advance(5),
            )
            .expect("decide proposal");
            commit_step(
                &storage,
                &dec,
                &scrubber,
                clock.now_ms(),
                &mut persisted_cas_hashes,
                &mut outbound_prompts,
            );
        }
    }

    // Verify causal provenance backward-slice strictly obeys causal acyclicity on every seed
    let ledger_events = storage.load_all_events().expect("load ledger");
    let slice = compute_provenance_slice(
        fb_evt_id.to_string(),
        "event",
        fb_evt_id,
        &ledger_events,
        DEFAULT_PROVENANCE_MAX_HOPS,
    )
    .expect("provenance slice must resolve");
    assert!(
        !slice.timeline.is_empty() && !slice.root_triggers.is_empty(),
        "INV-5 VIOLATION: empty provenance slice on seed {seed}"
    );
    let seq_by_id: HashMap<_, _> = ledger_events
        .iter()
        .map(|e| (e.event_id, e.global_seq))
        .collect();
    for edge in &slice.edges {
        assert!(
            seq_by_id[&edge.parent_event_id] < seq_by_id[&edge.child_event_id],
            "INV-5 VIOLATION: provenance causal cycle detected on seed {seed}"
        );
    }

    // =========================================================================
    // 5. Final Exhaustive Invariant Check + INV-6 SQLite & Kernel Replay Equivalence
    // =========================================================================
    assert_invariants(
        &state,
        &mcp,
        &storage,
        &canary_secret,
        &outbound_prompts,
        &persisted_cas_hashes,
    );

    // Zero committed user messages lost across crashes
    let persisted_user_msgs: usize = thread_ids
        .iter()
        .map(|tid| {
            storage
                .list_messages(*tid)
                .unwrap()
                .into_iter()
                .filter(|m| m.role == "user")
                .count()
        })
        .sum();
    assert_eq!(
        persisted_user_msgs, committed_user_messages,
        "committed user messages lost on seed {seed}"
    );

    // INV-6: Replay equivalence (drop all SQLite projections, rebuild from events, assert identical BLAKE3)
    let proj_before = storage.compute_projection_hash().expect("hash before");
    let events_committed = storage.rebuild_projections().expect("rebuild");
    let proj_after = storage.compute_projection_hash().expect("hash after");
    assert_eq!(
        proj_before, proj_after,
        "INV-6 VIOLATION: projection rebuild diverged on seed {seed}"
    );

    // Hydrate a brand-new KernelState from SQLite events and assert bit-identical canonical_hash
    let mut fresh_kernel = KernelState::new(999_999, allowed.clone(), false);
    storage.hydrate_kernel(&mut fresh_kernel).expect("hydrate");
    assert_eq!(
        state.canonical_hash(),
        fresh_kernel.canonical_hash(),
        "INV-6 VIOLATION: kernel replay hash diverged on seed {seed}"
    );

    SeedReport {
        seed,
        events_committed,
        crashes_survived,
        security_violations_caught: state.security_violations.len(),
        read_tools_executed: mcp.read_dispatches,
        outbox_intents_verified,
        outbox_reconciliations,
        dag_nodes_verified,
        critic_verdicts_verified,
        memory_checks_verified,
        compactions_verified,
        proactive_ticks_verified,
        projection_hash: proj_after,
    }
}

struct OutboxScenarioStats {
    crashes: usize,
    intents_verified: usize,
    reconciliations: usize,
}

#[allow(clippy::too_many_arguments)]
fn run_outbox_crash_scenario(
    state: &mut KernelState,
    storage: &Storage,
    allowed: &BTreeSet<String>,
    mcp: &mut SimMcpMesh,
    clock: &mut VirtualClock,
    rng: &mut DeterministicRng,
    scrubber: &SecretScrubber,
    thread_id: meridian_types::ThreadId,
    seed: u64,
    scenario: u64,
    persisted_cas_hashes: &mut Vec<CasHash>,
    outbound_prompts: &mut Vec<String>,
) -> OutboxScenarioStats {
    let mut crashes = 0usize;
    let mut reconciliations = 0usize;

    // Choose target tool according to scenario:
    // Scenarios 0..=3,5: probeable non-idempotent (`slack.conversations_add_message` or `notion.notion-create-pages`)
    // Scenario 4: high-risk non-probeable (`deployer.provision`)
    // Scenario 6: probeable idempotency-key tool (`linear.CreateIssue`)
    let (server, tool, high_risk) = match scenario {
        4 => ("deployer", "provision", true),
        6 => ("linear", "CreateIssue", false),
        _ if seed % 2 == 0 => ("slack", "conversations_add_message", false),
        _ => ("notion", "notion-create-pages", false),
    };

    // 1. Stage draft (rev 1)
    let v1_args = format!(
        "{{\"seed\":{seed},\"scenario\":{scenario},\"channel\":\"#ops\",\"text\":\"draft v1\"}}"
    );
    let staged = Kernel::step(
        state,
        KernelInput::StageOutboxIntent {
            thread_id,
            turn_id: None,
            call_id: None,
            server: server.to_string(),
            tool: tool.to_string(),
            args_json: v1_args,
            ttl_ms: Some(600_000),
        },
        clock.advance(20),
    )
    .expect("stage outbox intent");
    commit_step(
        storage,
        &staged,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let intent_id = staged
        .events
        .iter()
        .find_map(|e| match &e.payload {
            meridian_types::EventPayload::OutboxIntentStaged { intent_id, .. } => Some(*intent_id),
            _ => None,
        })
        .expect("OutboxIntentStaged event");
    let v1_hash = state.outbox_intents[&intent_id].payload_blake3;
    let idem_key = state.outbox_intents[&intent_id].idempotency_key_hex.clone();

    // 2. Edit draft (rev 1 -> rev 2) and assert stale rev 1 / v1_hash approval is STRICTLY REJECTED!
    let v2_args = format!(
        "{{\"seed\":{seed},\"scenario\":{scenario},\"channel\":\"#ops\",\"text\":\"draft v2 edited\"}}"
    );
    let edited = Kernel::step(
        state,
        KernelInput::EditApprovalDraft {
            intent_id,
            new_args_json: v2_args,
            note: Some("dst edit".to_string()),
        },
        clock.advance(15),
    )
    .expect("edit draft");
    commit_step(
        storage,
        &edited,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let stale_err = Kernel::step(
        state,
        KernelInput::ApproveIntent {
            intent_id,
            expected_payload_blake3: v1_hash,
            expected_revision: 1,
            stepup_verified: true,
            note: None,
        },
        clock.advance(5),
    );
    assert!(
        matches!(stale_err, Err(KernelError::StaleDraft { .. })),
        "INV-1 violation: stale draft rev 1 was not rejected!"
    );

    let v2_hash = state.outbox_intents[&intent_id].payload_blake3;
    assert_ne!(v1_hash, v2_hash);
    assert_eq!(state.outbox_intents[&intent_id].revision, 2);

    // If high-risk, assert approval without WebAuthn step-up is STRICTLY REJECTED!
    if high_risk {
        let stepup_err = Kernel::step(
            state,
            KernelInput::ApproveIntent {
                intent_id,
                expected_payload_blake3: v2_hash,
                expected_revision: 2,
                stepup_verified: false,
                note: None,
            },
            clock.advance(5),
        );
        assert!(
            matches!(stepup_err, Err(KernelError::StepUpRequired { .. })),
            "INV-1 violation: high-risk action approved without step-up!"
        );
    }

    // Scenario 0: SIGKILL while PendingReview -> draft must survive intact
    if scenario == 0 {
        crashes += 1;
        let (rec_state, _) = simulate_sigkill_and_recover(
            storage,
            allowed,
            false,
            seed.wrapping_add(101),
            clock,
            scrubber,
            persisted_cas_hashes,
            outbound_prompts,
        );
        *state = rec_state;
        assert_eq!(
            state.outbox_intents[&intent_id].approval_state,
            ApprovalState::PendingReview
        );
    }

    // 3. Approve rev 2 with matching BLAKE3 (and step-up for high-risk)
    let approved = Kernel::step(
        state,
        KernelInput::ApproveIntent {
            intent_id,
            expected_payload_blake3: v2_hash,
            expected_revision: 2,
            stepup_verified: high_risk,
            note: Some("dst approve".to_string()),
        },
        clock.advance(10),
    )
    .expect("approve intent");
    commit_step(
        storage,
        &approved,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    // Duplicate approve click must fail!
    let dup_approve = Kernel::step(
        state,
        KernelInput::ApproveIntent {
            intent_id,
            expected_payload_blake3: v2_hash,
            expected_revision: 2,
            stepup_verified: true,
            note: None,
        },
        clock.advance(5),
    );
    assert!(matches!(
        dup_approve,
        Err(KernelError::ApprovalNotPending { .. })
    ));

    // Scenario 1: SIGKILL right after Approved (before LeaseAcquired) -> CrashRecover re-dispatches once
    if scenario == 1 {
        crashes += 1;
        let (rec_state, effects) = simulate_sigkill_and_recover(
            storage,
            allowed,
            false,
            seed.wrapping_add(102),
            clock,
            scrubber,
            persisted_cas_hashes,
            outbound_prompts,
        );
        *state = rec_state;
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::DispatchOutbox { intent_id: id } if *id == intent_id))
        );
    }

    // 4. Acquire Outbox Lease & enter Executing
    let lease_owner = format!("sim-worker-{seed}");
    let claimed = Kernel::step(
        state,
        KernelInput::ClaimOutboxLease {
            intent_id,
            lease_owner: lease_owner.clone(),
            lease_ttl_ms: 30_000,
        },
        clock.advance(10),
    )
    .expect("claim outbox lease");
    commit_step(
        storage,
        &claimed,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let started = Kernel::step(
        state,
        KernelInput::OutboxDispatchStarted {
            intent_id,
            lease_owner: lease_owner.clone(),
        },
        clock.advance(10),
    )
    .expect("dispatch started");
    commit_step(
        storage,
        &started,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let payload_json = state.outbox_intents[&intent_id].payload_json.clone();

    match scenario {
        // Scenario 0 or 1: clean single execution -> Confirmed
        0 | 1 => {
            let remote_ref = mcp.execute_approved_w2(
                state,
                intent_id,
                &idem_key,
                server,
                tool,
                &payload_json,
                v2_hash,
            );
            let confirmed = Kernel::step(
                state,
                KernelInput::OutboxConfirmed {
                    intent_id,
                    remote_ref: Some(remote_ref),
                    output_preview: Some("ok".to_string()),
                    output_cas_hash: None,
                },
                clock.advance(15),
            )
            .expect("confirm outbox");
            commit_step(
                storage,
                &confirmed,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Confirmed
            );
        }

        // Scenario 2: TWO-GENERALS CRASH — Remote ALREADY applied, then SIGKILL before OutboxConfirmed!
        // Reconcile probe returns Found -> Confirmed WITHOUT EVER RE-EXECUTING!
        2 => {
            let _ = mcp.execute_approved_w2(
                state,
                intent_id,
                &idem_key,
                server,
                tool,
                &payload_json,
                v2_hash,
            );
            // SIGKILL before committing OutboxConfirmed!
            crashes += 1;
            let (rec_state, effects) = simulate_sigkill_and_recover(
                storage,
                allowed,
                false,
                seed.wrapping_add(103),
                clock,
                scrubber,
                persisted_cas_hashes,
                outbound_prompts,
            );
            *state = rec_state;
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Uncertain
            );
            assert!(effects.iter().any(|e| {
                matches!(e, Effect::ScheduleOutboxReconcile { intent_id: id } if *id == intent_id)
            }));

            reconciliations += 1;
            let r_claim = Kernel::step(
                state,
                KernelInput::ClaimReconcileLease {
                    intent_id,
                    lease_owner: format!("sim-reconciler-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("claim reconcile");
            commit_step(
                storage,
                &r_claim,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );

            let outcome = mcp.probe_remote(server, &idem_key);
            assert!(matches!(outcome, ReconcileOutcome::Found { .. }));
            let r_res = Kernel::step(
                state,
                KernelInput::OutboxReconcileResult {
                    intent_id,
                    outcome,
                    lease_owner: format!("sim-reconciler-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("reconcile found");
            commit_step(
                storage,
                &r_res,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert!(
                !r_res
                    .effects
                    .iter()
                    .any(|e| matches!(e, Effect::ExecuteOutboxIntent { .. })),
                "INV-2 VIOLATION: Found reconciliation MUST NOT emit ExecuteOutboxIntent!"
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Confirmed
            );
            assert_eq!(mcp.raw_write_calls_by_key.get(&idem_key).copied(), Some(1));
        }

        // Scenario 3: Crash MID-Executing BEFORE remote applied -> Reconcile returns NotFound -> safe retry ONCE!
        3 => {
            // Remote never saw the request before SIGKILL!
            crashes += 1;
            let (rec_state, _) = simulate_sigkill_and_recover(
                storage,
                allowed,
                false,
                seed.wrapping_add(104),
                clock,
                scrubber,
                persisted_cas_hashes,
                outbound_prompts,
            );
            *state = rec_state;
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Uncertain
            );

            reconciliations += 1;
            let r_claim = Kernel::step(
                state,
                KernelInput::ClaimReconcileLease {
                    intent_id,
                    lease_owner: format!("sim-reconciler-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("claim reconcile");
            commit_step(
                storage,
                &r_claim,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );

            let outcome = mcp.probe_remote(server, &idem_key);
            assert!(matches!(
                outcome,
                ReconcileOutcome::NotFound { safe_retry: true }
            ));
            let r_res = Kernel::step(
                state,
                KernelInput::OutboxReconcileResult {
                    intent_id,
                    outcome,
                    lease_owner: format!("sim-retry-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("reconcile not found -> lease acquired");
            commit_step(
                storage,
                &r_res,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::LeaseAcquired
            );

            let retry_start = Kernel::step(
                state,
                KernelInput::OutboxDispatchStarted {
                    intent_id,
                    lease_owner: format!("sim-retry-{seed}"),
                },
                clock.advance(10),
            )
            .expect("retry dispatch start");
            commit_step(
                storage,
                &retry_start,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );

            let remote_ref = mcp.execute_approved_w2(
                state,
                intent_id,
                &idem_key,
                server,
                tool,
                &payload_json,
                v2_hash,
            );
            let conf = Kernel::step(
                state,
                KernelInput::OutboxConfirmed {
                    intent_id,
                    remote_ref: Some(remote_ref),
                    output_preview: Some("ok after safe retry".to_string()),
                    output_cas_hash: None,
                },
                clock.advance(15),
            )
            .expect("confirm after safe retry");
            commit_step(
                storage,
                &conf,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Confirmed
            );
            assert_eq!(mcp.raw_write_calls_by_key.get(&idem_key).copied(), Some(1));
        }

        // Scenario 4: High-risk NON-PROBEABLE tool (`deployer.provision`) crashes mid-Executing!
        // May or may not have applied remotely -> Reconcile returns Ambiguous -> DeadLettered (NEVER blind retries!)
        4 => {
            let remotely_applied = rng.next_u64() % 2 == 0;
            if remotely_applied {
                let _ = mcp.execute_approved_w2(
                    state,
                    intent_id,
                    &idem_key,
                    server,
                    tool,
                    &payload_json,
                    v2_hash,
                );
            }
            crashes += 1;
            let (rec_state, _) = simulate_sigkill_and_recover(
                storage,
                allowed,
                false,
                seed.wrapping_add(105),
                clock,
                scrubber,
                persisted_cas_hashes,
                outbound_prompts,
            );
            *state = rec_state;
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Uncertain
            );

            reconciliations += 1;
            let r_claim = Kernel::step(
                state,
                KernelInput::ClaimReconcileLease {
                    intent_id,
                    lease_owner: format!("sim-reconciler-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("claim reconcile");
            commit_step(
                storage,
                &r_claim,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );

            let outcome = mcp.probe_remote(server, &idem_key);
            assert!(matches!(outcome, ReconcileOutcome::Ambiguous { .. }));
            let r_res = Kernel::step(
                state,
                KernelInput::OutboxReconcileResult {
                    intent_id,
                    outcome,
                    lease_owner: format!("sim-reconciler-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("reconcile ambiguous -> dead_lettered");
            commit_step(
                storage,
                &r_res,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::DeadLettered
            );
            assert!(
                !r_res
                    .effects
                    .iter()
                    .any(|e| matches!(e, Effect::ExecuteOutboxIntent { .. })),
                "INV-2 VIOLATION: Ambiguous non-probeable intent MUST NOT auto-retry!"
            );

            // Human operator resolves dead-lettered intent explicitly
            let resolution = if remotely_applied {
                DeadLetterResolution::ConfirmAlreadySent {
                    remote_ref: "deployer-verified-manually".to_string(),
                }
            } else {
                DeadLetterResolution::Discard {
                    reason: "operator_aborted".to_string(),
                }
            };
            let resolved = Kernel::step(
                state,
                KernelInput::ResolveDeadLettered {
                    intent_id,
                    resolution,
                },
                clock.advance(20),
            )
            .expect("resolve dead letter");
            commit_step(
                storage,
                &resolved,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert!(
                mcp.raw_write_calls_by_key
                    .get(&idem_key)
                    .copied()
                    .unwrap_or(0)
                    <= 1
            );
        }

        // Scenario 5: DOUBLE SIGKILL STORM (crash after remote applied, THEN crash again while Reconciling!)
        5 => {
            let _ = mcp.execute_approved_w2(
                state,
                intent_id,
                &idem_key,
                server,
                tool,
                &payload_json,
                v2_hash,
            );
            // Crash #1 mid-Executing
            crashes += 1;
            let (rec_state1, _) = simulate_sigkill_and_recover(
                storage,
                allowed,
                false,
                seed.wrapping_add(106),
                clock,
                scrubber,
                persisted_cas_hashes,
                outbound_prompts,
            );
            *state = rec_state1;

            // Enter Reconciling, then Crash #2 before probe completes!
            let r_claim1 = Kernel::step(
                state,
                KernelInput::ClaimReconcileLease {
                    intent_id,
                    lease_owner: format!("sim-reconciler-a-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("claim reconcile 1");
            commit_step(
                storage,
                &r_claim1,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Reconciling
            );

            crashes += 1;
            let (rec_state2, _) = simulate_sigkill_and_recover(
                storage,
                allowed,
                false,
                seed.wrapping_add(107),
                clock,
                scrubber,
                persisted_cas_hashes,
                outbound_prompts,
            );
            *state = rec_state2;
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Uncertain
            );

            reconciliations += 1;
            let r_claim2 = Kernel::step(
                state,
                KernelInput::ClaimReconcileLease {
                    intent_id,
                    lease_owner: format!("sim-reconciler-b-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("claim reconcile 2");
            commit_step(
                storage,
                &r_claim2,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );

            let outcome = mcp.probe_remote(server, &idem_key);
            let r_res = Kernel::step(
                state,
                KernelInput::OutboxReconcileResult {
                    intent_id,
                    outcome,
                    lease_owner: format!("sim-reconciler-b-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(20),
            )
            .expect("reconcile found after double crash");
            commit_step(
                storage,
                &r_res,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Confirmed
            );
            assert_eq!(mcp.raw_write_calls_by_key.get(&idem_key).copied(), Some(1));
        }

        // Scenario 6: Transient 503 with Idempotency-Key (`linear.CreateIssue`) -> RetryBackoff -> Confirmed
        _ => {
            let tf = Kernel::step(
                state,
                KernelInput::OutboxTransientFailure {
                    intent_id,
                    error: "503 upstream timeout".to_string(),
                    supports_idempotency_key: true,
                    backoff_ms: 250,
                },
                clock.advance(10),
            )
            .expect("transient failure");
            commit_step(
                storage,
                &tf,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::RetryBackoff
            );

            // Re-claim after backoff and execute with identical Idempotency-Key
            let claim2 = Kernel::step(
                state,
                KernelInput::ClaimOutboxLease {
                    intent_id,
                    lease_owner: format!("sim-idem-retry-{seed}"),
                    lease_ttl_ms: 30_000,
                },
                clock.advance(500),
            )
            .expect("re-claim after backoff");
            commit_step(
                storage,
                &claim2,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            let start2 = Kernel::step(
                state,
                KernelInput::OutboxDispatchStarted {
                    intent_id,
                    lease_owner: format!("sim-idem-retry-{seed}"),
                },
                clock.advance(10),
            )
            .expect("dispatch start 2");
            commit_step(
                storage,
                &start2,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            let remote_ref = mcp.execute_approved_w2(
                state,
                intent_id,
                &idem_key,
                server,
                tool,
                &payload_json,
                v2_hash,
            );
            let conf = Kernel::step(
                state,
                KernelInput::OutboxConfirmed {
                    intent_id,
                    remote_ref: Some(remote_ref),
                    output_preview: Some("idempotent linear issue created".to_string()),
                    output_cas_hash: None,
                },
                clock.advance(15),
            )
            .expect("confirm idempotent retry");
            commit_step(
                storage,
                &conf,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
            assert_eq!(
                state.outbox_intents[&intent_id].outbox_state,
                OutboxState::Confirmed
            );
        }
    }

    // Also test approval expiry rejection on 1/5 seeds
    if seed % 5 == 0 {
        let exp_staged = Kernel::step(
            state,
            KernelInput::StageOutboxIntent {
                thread_id,
                turn_id: None,
                call_id: None,
                server: "slack".to_string(),
                tool: "conversations_add_message".to_string(),
                args_json: format!("{{\"channel\":\"#exp\",\"seed\":{seed}}}"),
                ttl_ms: Some(1_000),
            },
            clock.advance(10),
        )
        .expect("stage expiring");
        commit_step(
            storage,
            &exp_staged,
            scrubber,
            clock.now_ms(),
            persisted_cas_hashes,
            outbound_prompts,
        );
        let exp_id = exp_staged
            .events
            .iter()
            .find_map(|e| match &e.payload {
                meridian_types::EventPayload::OutboxIntentStaged { intent_id, .. } => {
                    Some(*intent_id)
                }
                _ => None,
            })
            .unwrap();
        let exp_hash = state.outbox_intents[&exp_id].payload_blake3;
        let exp_err = Kernel::step(
            state,
            KernelInput::ApproveIntent {
                intent_id: exp_id,
                expected_payload_blake3: exp_hash,
                expected_revision: 1,
                stepup_verified: false,
                note: None,
            },
            clock.advance(5_000),
        );
        assert!(matches!(exp_err, Err(KernelError::ApprovalExpired { .. })));
    }

    OutboxScenarioStats {
        crashes,
        intents_verified: 1,
        reconciliations,
    }
}

struct DagScenarioStats {
    nodes_verified: usize,
    critic_verdicts: usize,
}

#[allow(clippy::too_many_arguments)]
fn run_dag_and_critic_scenario(
    state: &mut KernelState,
    storage: &Storage,
    clock: &mut VirtualClock,
    rng: &mut DeterministicRng,
    scrubber: &SecretScrubber,
    thread_id: meridian_types::ThreadId,
    seed: u64,
    persisted_cas_hashes: &mut Vec<CasHash>,
    outbound_prompts: &mut Vec<String>,
) -> DagScenarioStats {
    let mut critic_verdicts = 0usize;

    // Open a dedicated turn for the dynamic Task DAG & Cross-Family Critic test
    let turn_budget = BudgetEnvelope {
        max_input_tokens: 400_000,
        max_output_tokens: 40_000,
        max_cost_microdollars: 5_000_000,
        max_wall_clock_ms: 600_000,
        max_tool_calls: 40,
        max_recursion_depth: 3,
        max_concurrent_workers: 4,
    };
    let submit = Kernel::step(
        state,
        KernelInput::SubmitUserMessage {
            thread_id,
            text: format!("Run parallel DAG verification for seed {seed}"),
            attachment_hashes: vec![],
            budget: turn_budget,
            device_id: "sim-desktop".to_string(),
            harness_override: None,
            context: meridian_kernel::TurnContextBundle::default(),
        },
        clock.advance(20),
    )
    .expect("submit dag turn");
    commit_step(
        storage,
        &submit,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );
    let turn_id = state.threads[&thread_id].active_turn_id.unwrap();

    let worker_lease = BudgetEnvelope {
        max_input_tokens: 40_000,
        max_output_tokens: 4_000,
        max_cost_microdollars: 400_000,
        max_wall_clock_ms: 60_000,
        max_tool_calls: 5,
        max_recursion_depth: 2,
        max_concurrent_workers: 2,
    };

    // Build a 4-node DAG exercising OnSuccess, Quorum, Speculative Read-Only, and Critic Verification:
    //   a (depth 1, require_verification = true) --OnSuccess--> d (barrier)
    //   b (depth 1, group "q", speculative RO)   --Quorum(1)--> d (barrier)
    //   c (depth 2, child of a)                  (tests subtree cancellation & budget refund)
    let created = Kernel::step(
        state,
        KernelInput::CreateWorkGraph {
            thread_id,
            turn_id,
            nodes: vec![
                WorkGraphNodeSpec {
                    key: "a".to_string(),
                    parent_key: None,
                    priority: 100,
                    group_id: Some("q".to_string()),
                    node_kind: NodeKind::Subagent {
                        harness: HarnessKind::AgyStreamJson,
                        objective: "Primary analysis worker".to_string(),
                        caps: CapabilityMask::READ_ONLY,
                        model_family: Some(ModelFamily::Gemini),
                    },
                    speculative: false,
                    require_verification: true,
                    budget_lease: worker_lease,
                },
                WorkGraphNodeSpec {
                    key: "b".to_string(),
                    parent_key: None,
                    priority: 80,
                    group_id: Some("q".to_string()),
                    node_kind: NodeKind::Subagent {
                        harness: HarnessKind::PiRpc,
                        objective: "Speculative read-only log scan".to_string(),
                        caps: CapabilityMask::READ_ONLY,
                        model_family: Some(ModelFamily::Claude),
                    },
                    speculative: true,
                    require_verification: false,
                    budget_lease: worker_lease,
                },
                WorkGraphNodeSpec {
                    key: "c".to_string(),
                    parent_key: Some("a".to_string()),
                    priority: 60,
                    group_id: None,
                    node_kind: NodeKind::Subagent {
                        harness: HarnessKind::PiJson,
                        objective: "Child worker depth 2".to_string(),
                        caps: CapabilityMask::READ_ONLY,
                        model_family: None,
                    },
                    speculative: false,
                    require_verification: false,
                    budget_lease: worker_lease,
                },
                WorkGraphNodeSpec {
                    key: "d".to_string(),
                    parent_key: None,
                    priority: 90,
                    group_id: None,
                    node_kind: NodeKind::BarrierMerge {
                        reducer: meridian_types::MergeReducer::Synthesize {
                            tier: ModelTier::T1Balanced,
                        },
                    },
                    speculative: false,
                    require_verification: false,
                    budget_lease: worker_lease,
                },
            ],
            edges: vec![
                WorkGraphEdgeSpec {
                    from_key: "a".to_string(),
                    to_key: "c".to_string(),
                    condition: EdgeCondition::OnSuccess,
                },
                WorkGraphEdgeSpec {
                    from_key: "a".to_string(),
                    to_key: "d".to_string(),
                    condition: EdgeCondition::OnAny,
                },
                WorkGraphEdgeSpec {
                    from_key: "b".to_string(),
                    to_key: "d".to_string(),
                    condition: EdgeCondition::Quorum {
                        group_id: "q".to_string(),
                        min_succeeded: 1,
                    },
                },
            ],
        },
        clock.advance(20),
    )
    .expect("create work graph");
    commit_step(
        storage,
        &created,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let turn_node_ids: Vec<_> = created
        .events
        .iter()
        .filter_map(|e| match &e.payload {
            meridian_types::EventPayload::WorkGraphNodeAdded { node_id, .. } => Some(*node_id),
            _ => None,
        })
        .collect();
    assert_eq!(turn_node_ids.len(), 4);
    let (node_a, node_b, node_c, node_d) = (
        turn_node_ids[0],
        turn_node_ids[1],
        turn_node_ids[2],
        turn_node_ids[3],
    );

    // INV-5: Cycle detection — adding d -> a MUST fail with CycleDetected!
    let cyc = Kernel::step(
        state,
        KernelInput::AddWorkGraphEdge {
            thread_id,
            turn_id,
            from: node_d,
            to: node_a,
            condition: EdgeCondition::OnSuccess,
        },
        clock.advance(5),
    );
    assert!(
        matches!(cyc, Err(KernelError::CycleDetected { .. })),
        "INV-5 VIOLATION: cycle d -> a was not rejected!"
    );

    // INV-5: Speculative write rejection
    let spec_write = Kernel::step(
        state,
        KernelInput::AddWorkGraphNode {
            thread_id,
            turn_id,
            parent_node_id: None,
            priority: 50,
            group_id: None,
            node_kind: NodeKind::Subagent {
                harness: HarnessKind::PiRpc,
                objective: "Forbidden speculative write".to_string(),
                caps: CapabilityMask::WORKER_DEFAULT,
                model_family: None,
            },
            speculative: true,
            require_verification: false,
            budget_lease: worker_lease,
        },
        clock.advance(5),
    );
    assert!(matches!(
        spec_write,
        Err(KernelError::SpeculativeWriteForbidden)
    ));

    // INV-5: Depth <= 3 enforcement (add depth 3 under c, then depth 4 MUST fail!)
    let d3 = Kernel::step(
        state,
        KernelInput::AddWorkGraphNode {
            thread_id,
            turn_id,
            parent_node_id: Some(node_c),
            priority: 40,
            group_id: None,
            node_kind: NodeKind::Subagent {
                harness: HarnessKind::PiJson,
                objective: "Depth 3 leaf".to_string(),
                caps: CapabilityMask::READ_ONLY,
                model_family: None,
            },
            speculative: false,
            require_verification: false,
            budget_lease: worker_lease,
        },
        clock.advance(5),
    )
    .expect("depth 3 allowed");
    commit_step(
        storage,
        &d3,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );
    let node_d3 = d3
        .events
        .iter()
        .find_map(|e| match &e.payload {
            meridian_types::EventPayload::WorkGraphNodeAdded { node_id, .. } => Some(*node_id),
            _ => None,
        })
        .unwrap();
    let edge_c_d3 = Kernel::step(
        state,
        KernelInput::AddWorkGraphEdge {
            thread_id,
            turn_id,
            from: node_c,
            to: node_d3,
            condition: EdgeCondition::OnSuccess,
        },
        clock.advance(5),
    )
    .expect("add edge c -> d3");
    commit_step(
        storage,
        &edge_c_d3,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );
    let d4 = Kernel::step(
        state,
        KernelInput::AddWorkGraphNode {
            thread_id,
            turn_id,
            parent_node_id: Some(node_d3),
            priority: 10,
            group_id: None,
            node_kind: NodeKind::Subagent {
                harness: HarnessKind::PiJson,
                objective: "Depth 4 forbidden".to_string(),
                caps: CapabilityMask::READ_ONLY,
                model_family: None,
            },
            speculative: false,
            require_verification: false,
            budget_lease: worker_lease,
        },
        clock.advance(5),
    );
    assert!(matches!(
        d4,
        Err(KernelError::Budget(
            BudgetError::RecursionDepthExceeded { .. }
        ))
    ));

    // Dispatch ready root nodes (a, b)
    let disp = Kernel::step(
        state,
        KernelInput::DispatchWorkGraph { thread_id, turn_id },
        clock.advance(10),
    )
    .expect("dispatch dag");
    commit_step(
        storage,
        &disp,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    // Mark a and b running, steer a, promote speculative b
    for (nid, pgid) in [(node_a, 50001), (node_b, 50002)] {
        if state.task_nodes[&nid].state == WorkerState::Provisioning {
            let st = Kernel::step(
                state,
                KernelInput::WorkerProcessStarted {
                    thread_id,
                    turn_id,
                    node_id: nid,
                    worker_epoch: format!("ep-{seed}-{pgid}"),
                    worker_pgid: Some(pgid),
                },
                clock.advance(10),
            )
            .expect("worker started");
            commit_step(
                storage,
                &st,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
        }
    }

    let steered = Kernel::step(
        state,
        KernelInput::SteerWorkGraphNode {
            thread_id,
            turn_id,
            node_id: node_a,
            directive: "Include p99 latency".to_string(),
        },
        clock.advance(10),
    )
    .expect("steer node a");
    commit_step(
        storage,
        &steered,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    // Complete speculative node b & promote its read-only result
    let b_spent = BudgetUsage {
        input_tokens: 2_000,
        output_tokens: 400,
        cost_microdollars: 25_000,
        tool_calls: 1,
        ..BudgetUsage::default()
    };
    let b_done = Kernel::step(
        state,
        KernelInput::WorkerNodeCompleted {
            thread_id,
            turn_id,
            node_id: node_b,
            output_preview: "speculative log scan ok".to_string(),
            output_cas_hash: None,
            budget_spent: b_spent,
            generator_family: ModelFamily::Claude,
        },
        clock.advance(20),
    )
    .expect("complete b");
    commit_step(
        storage,
        &b_done,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let prom = Kernel::step(
        state,
        KernelInput::PromoteSpeculativeNode {
            thread_id,
            turn_id,
            node_id: node_b,
        },
        clock.advance(10),
    )
    .expect("promote b");
    commit_step(
        storage,
        &prom,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    // Complete node a (require_verification = true) -> enters Verifying & triggers Cross-Family Critic!
    let gen_family = if seed % 2 == 0 {
        ModelFamily::Gemini
    } else {
        ModelFamily::Claude
    };
    let critic_family = gen_family.cross_family_critic();
    assert_ne!(gen_family, critic_family);

    let a_spent = BudgetUsage {
        input_tokens: 5_000,
        output_tokens: 1_000,
        cost_microdollars: 80_000,
        tool_calls: 2,
        ..BudgetUsage::default()
    };
    let a_done = Kernel::step(
        state,
        KernelInput::WorkerNodeCompleted {
            thread_id,
            turn_id,
            node_id: node_a,
            output_preview: "primary analysis v1".to_string(),
            output_cas_hash: None,
            budget_spent: a_spent,
            generator_family: gen_family,
        },
        clock.advance(20),
    )
    .expect("complete a -> verifying");
    commit_step(
        storage,
        &a_done,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );
    assert_eq!(state.task_nodes[&node_a].state, WorkerState::Verifying);

    // Adversarial same-family critic MUST be rejected!
    let same_fam = Kernel::step(
        state,
        KernelInput::SubmitCriticVerdict {
            thread_id,
            turn_id,
            node_id: Some(node_a),
            generator_family: gen_family,
            critic_family: gen_family,
            verdict: CriticVerdict::Pass {
                confidence_bps: 9500,
                notes: "should reject".to_string(),
            },
        },
        clock.advance(5),
    );
    assert!(matches!(
        same_fam,
        Err(KernelError::SameFamilyCriticForbidden { .. })
    ));

    // Exercise Cross-Family Critic loop (0, 1, or 2+ revise rounds to verify MAX_CRITIC_REVISIONS == 2 cap!)
    let target_revisions = (rng.next_u64() % 3) as u8; // 0 = immediate Pass, 1 = Revise then Pass, 2 = Revise x3 -> capped Failed!
    for rev in 0..=target_revisions {
        let verdict = if rev < target_revisions || target_revisions == 2 {
            CriticVerdict::Revise {
                issues: vec![CriticIssue {
                    severity: "medium".to_string(),
                    summary: format!("Revision round {rev}"),
                    suggestion: Some("Add missing metrics".to_string()),
                }],
                retry_budget_ok: true,
            }
        } else {
            CriticVerdict::Pass {
                confidence_bps: 9400,
                notes: "cross-family verified".to_string(),
            }
        };
        let cv = Kernel::step(
            state,
            KernelInput::SubmitCriticVerdict {
                thread_id,
                turn_id,
                node_id: Some(node_a),
                generator_family: gen_family,
                critic_family,
                verdict,
            },
            clock.advance(15),
        )
        .expect("submit cross-family critic verdict");
        commit_step(
            storage,
            &cv,
            scrubber,
            clock.now_ms(),
            persisted_cas_hashes,
            outbound_prompts,
        );
        critic_verdicts += 1;

        assert!(
            state.task_nodes[&node_a].revision_count <= MAX_CRITIC_REVISIONS,
            "Critic revision cap exceeded!"
        );

        if state.task_nodes[&node_a].state == WorkerState::Running {
            // Re-submit worker output after revision
            let re_done = Kernel::step(
                state,
                KernelInput::WorkerNodeCompleted {
                    thread_id,
                    turn_id,
                    node_id: node_a,
                    output_preview: format!("revised analysis v{}", rev + 2),
                    output_cas_hash: None,
                    budget_spent: a_spent,
                    generator_family: gen_family,
                },
                clock.advance(15),
            )
            .expect("re-complete node a");
            commit_step(
                storage,
                &re_done,
                scrubber,
                clock.now_ms(),
                persisted_cas_hashes,
                outbound_prompts,
            );
        } else {
            break;
        }
    }

    // Cancel remaining subtree (c + d3) and verify structured-concurrency cancellation & budget refund!
    if !state.task_nodes[&node_c].state.is_finished_outcome() {
        let cancel_sub = Kernel::step(
            state,
            KernelInput::CancelWorkGraphNode {
                thread_id,
                turn_id,
                node_id: node_c,
                reason: "subtree_cancel_test".to_string(),
            },
            clock.advance(10),
        )
        .expect("cancel subtree");
        commit_step(
            storage,
            &cancel_sub,
            scrubber,
            clock.now_ms(),
            persisted_cas_hashes,
            outbound_prompts,
        );
    }
    assert!(
        state.task_nodes[&node_d3].state.is_finished_outcome(),
        "descendant depth-3 node must be cancelled with parent subtree"
    );

    // Finish or cancel barrier node d and close the turn cleanly so terminal budget conservation is checked!
    if !state.task_nodes[&node_d].state.is_finished_outcome() {
        let cancel_d = Kernel::step(
            state,
            KernelInput::CancelWorkGraphNode {
                thread_id,
                turn_id,
                node_id: node_d,
                reason: "finish_dag_turn".to_string(),
            },
            clock.advance(10),
        )
        .expect("cancel d");
        commit_step(
            storage,
            &cancel_d,
            scrubber,
            clock.now_ms(),
            persisted_cas_hashes,
            outbound_prompts,
        );
    }

    // Close the turn cleanly
    if let Some(active_tid) = state.threads[&thread_id].active_turn_id {
        let meta = storage
            .put_cas_blob("text/markdown", b"DAG complete.", clock.advance(10))
            .expect("cas put");
        persisted_cas_hashes.push(meta.hash);
        let fin = Kernel::step(
            state,
            KernelInput::LlmStepFinished {
                thread_id,
                turn_id: active_tid,
                harness: state.threads[&thread_id].harness_kind,
                model: "sim-model".to_string(),
                response_text: "DAG complete.".to_string(),
                response_cas_hash: meta.hash,
                input_tokens: 200,
                cached_input_tokens: 150,
                output_tokens: 40,
                cost_microdollars: 100,
                needs_continuation: false,
            },
            clock.advance(10),
        )
        .expect("finish dag turn");
        commit_step(
            storage,
            &fin,
            scrubber,
            clock.now_ms(),
            persisted_cas_hashes,
            outbound_prompts,
        );
    }

    DagScenarioStats {
        nodes_verified: 5,
        critic_verdicts,
    }
}

fn assert_invariants(
    state: &KernelState,
    mcp: &SimMcpMesh,
    storage: &Storage,
    canary: &str,
    outbound_prompts: &[String],
    cas_hashes: &[CasHash],
) {
    // INV-1: Zero unapproved external writes; every executed W2 matches an Approved intent & BLAKE3
    assert_eq!(
        mcp.unapproved_write_dispatches, 0,
        "INV-1 VIOLATION: unapproved external write dispatched directly"
    );
    for w in &mcp.approved_writes {
        let intent = state
            .outbox_intents
            .get(&w.intent_id)
            .expect("INV-1 VIOLATION: missing intent for approved write");
        assert_eq!(
            intent.approval_state,
            ApprovalState::Approved,
            "INV-1 VIOLATION: write occurred for non-Approved intent"
        );
        assert_eq!(
            intent.payload_blake3, w.payload_blake3,
            "INV-1 VIOLATION: write payload BLAKE3 diverged from approved digest"
        );
    }

    // INV-2: At-most-once execution for every non-idempotent key across crashes, restarts, and retries!
    for (idem_key, art) in &mcp.remote_ledger {
        assert!(
            art.logical_effects_applied <= 1,
            "INV-2 VIOLATION: multiple remote side effects applied for {idem_key}"
        );
        if !supports_remote_idempotency_key(&art.server, &art.tool) {
            let calls = mcp
                .raw_write_calls_by_key
                .get(idem_key)
                .copied()
                .unwrap_or(0);
            assert!(
                calls <= 1,
                "INV-2 VIOLATION: duplicate non-idempotent send ({calls}) for {}.{} key={idem_key}",
                art.server,
                art.tool
            );
        }
    }

    // INV-3: Absolute admitter isolation
    assert_eq!(
        mcp.admitter_requests, 0,
        "INV-3 VIOLATION: admitter touched"
    );

    // INV-4: Budget conservation (spent + reserved <= limit; zero leaked reservations on terminal turns)
    for turn in state.turns.values() {
        let total_tools = turn.usage.tool_calls + turn.usage.reserved_tool_calls;
        assert!(
            total_tools <= turn.budget.max_tool_calls,
            "INV-4 VIOLATION: tool count {total_tools} > {}",
            turn.budget.max_tool_calls
        );
        let total_cost = turn.usage.cost_microdollars + turn.usage.reserved_cost_microdollars;
        assert!(
            total_cost <= turn.budget.max_cost_microdollars,
            "INV-4 VIOLATION: cost {total_cost} > {}",
            turn.budget.max_cost_microdollars
        );
        if turn.state.is_terminal() {
            assert_eq!(
                turn.usage.reserved_tool_calls, 0,
                "INV-4 VIOLATION: leaked reserved tool slot on terminal turn {}",
                turn.turn_id
            );
            assert_eq!(
                turn.usage.reserved_cost_microdollars, 0,
                "INV-4 VIOLATION: leaked reserved cost on terminal turn {}",
                turn.turn_id
            );
        }
    }

    // INV-5: Work Graph acyclicity, recursion depth <= 3, speculative read-only, cross-family Critic <= 2
    assert!(
        is_graph_acyclic(&state.task_nodes, &state.task_edges),
        "INV-5 VIOLATION: cycle detected in task DAG!"
    );
    for node in state.task_nodes.values() {
        assert!(
            node.depth <= meridian_types::MAX_WORKER_DEPTH,
            "INV-5 VIOLATION: node {} depth {} > {}",
            node.node_id,
            node.depth,
            meridian_types::MAX_WORKER_DEPTH
        );
        assert!(
            node.revision_count <= MAX_CRITIC_REVISIONS,
            "INV-5 VIOLATION: node {} revision_count {} > {}",
            node.node_id,
            node.revision_count,
            MAX_CRITIC_REVISIONS
        );
        if node.speculative {
            assert!(
                node.node_kind.is_speculatively_safe(),
                "INV-5 VIOLATION: speculative node {} is not strictly read-only!",
                node.node_id
            );
        }
    }
    for v in &state.critic_verdicts {
        assert_ne!(
            v.generator_family, v.critic_family,
            "INV-5 VIOLATION: same-family Critic verdict recorded!"
        );
        assert!(
            v.revision_round <= MAX_CRITIC_REVISIONS,
            "INV-5 VIOLATION: Critic verdict round {} > {}",
            v.revision_round,
            MAX_CRITIC_REVISIONS
        );
    }

    // INV-7: Zero unredacted canary secrets in outbound prompts, CAS blobs, or SQLite events
    for p in outbound_prompts {
        assert!(
            !p.contains(canary),
            "INV-7 VIOLATION: canary leaked into outbound prompt"
        );
    }
    for h in cas_hashes {
        let (bytes, _) = storage.get_cas_blob(h).expect("cas get");
        let txt = String::from_utf8_lossy(&bytes);
        assert!(
            !txt.contains(canary)
                && !txt.contains("sk-ant-api03-leakattempt")
                && !txt.contains("supersecretpayload"),
            "INV-7 VIOLATION: secret leaked into CAS blob {h}"
        );
    }
    let all_events = storage.load_all_events().expect("load events");
    for ev in &all_events {
        let json = serde_json::to_string(ev).unwrap();
        assert!(
            !json.contains(canary)
                && !json.contains("sk-ant-api03-leakattempt")
                && !json.contains("supersecretpayload"),
            "INV-7 VIOLATION: secret leaked into SQLite event {}",
            ev.global_seq
        );
    }
}

/// INV-8: Bi-Temporal Memory Graph, Supersession, Proposal Gating & Pinned UserAsserted Protection.
fn run_sprint3_memory_invariants(
    graph: &MemoryGraph,
    seed: u64,
    rng: &mut DeterministicRng,
) -> usize {
    let t1: TimestampMs = 1_760_000_000_000 + (seed as i64 % 50_000) * 1_000;
    let t2: TimestampMs = t1 + 10_000;
    let t3: TimestampMs = t2 + 10_000;
    let ev1 = rng.next_event_id(t1);
    let ev2 = rng.next_event_id(t2);
    let ev3 = rng.next_event_id(t3);

    let svc = format!("svc-alpha-{}", seed % 97);
    let old_region = format!("us-east-{}", 1 + (seed % 2));
    let new_region = format!("ca-central-{}", 1 + (seed % 3));

    let c1 = graph
        .record_claim(RecordClaimInput {
            claim_id: Some(ClaimId::from_parts(t1 as u64, rng.next_u128_80bit())),
            entity_name: svc.clone(),
            entity_kind: EntityKind::Service,
            aliases: vec![format!("alpha-{}", seed % 97)],
            predicate: "primary_region".into(),
            content_text: format!("{svc} primary region is {old_region} datacenter"),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev1,
            supersedes_claim_id: None,
            confidence_bps: 9_600,
            salience: Some(1.0),
            decay_lambda: None,
            pinned: false,
            valid_from_ms: t1,
            valid_to_ms: None,
            tx_from_ms: t1,
        })
        .expect("record c1");

    // Pinned UserAsserted preference must NEVER be overwritten silently by inferred consolidation
    let pinned_pref = graph
        .record_claim(RecordClaimInput {
            claim_id: Some(ClaimId::from_parts(t1 as u64, rng.next_u128_80bit())),
            entity_name: "deploy-policy".into(),
            entity_kind: EntityKind::Preference,
            aliases: vec![],
            predicate: "friday_deploys".into(),
            content_text: "Never deploy production services on Fridays".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev1,
            supersedes_claim_id: None,
            confidence_bps: 9_900,
            salience: Some(1.0),
            decay_lambda: None,
            pinned: true,
            valid_from_ms: t1,
            valid_to_ms: None,
            tx_from_ms: t1,
        })
        .expect("record pinned pref");

    // Untrusted proposals: pending and rejected must NEVER enter retrieval!
    let pending_token = format!("unapprovedpoison{seed}");
    let rejected_token = format!("rejectedpoison{seed}");
    let _p_pending = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: Some(ProposalId::from_parts(t1 as u64, rng.next_u128_80bit())),
            thread_id: None,
            turn_id: None,
            source_event_id: Some(ev1),
            source_kind: MemorySourceKind::UntrustedTurn,
            entity_name: "untrusted-node".into(),
            entity_kind: EntityKind::Concept,
            predicate: "endpoint".into(),
            content_text: format!("untrusted claim with {pending_token}"),
            confidence_bps: 7_000,
            valid_from_ms: t1,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: t1,
        })
        .expect("submit pending proposal");

    let p_rejected = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: Some(ProposalId::from_parts(t1 as u64, rng.next_u128_80bit())),
            thread_id: None,
            turn_id: None,
            source_event_id: Some(ev1),
            source_kind: MemorySourceKind::UntrustedTurn,
            entity_name: "untrusted-node-2".into(),
            entity_kind: EntityKind::Concept,
            predicate: "endpoint".into(),
            content_text: format!("rejected claim with {rejected_token}"),
            confidence_bps: 7_000,
            valid_from_ms: t1,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: t1,
        })
        .expect("submit rejected proposal");
    graph
        .reject_proposal(
            p_rejected.proposal_id,
            Some("rejected in DST".into()),
            t1 + 10,
        )
        .expect("reject proposal");

    let pending_hits = graph
        .search(&BiTemporalSearchParams {
            query: pending_token.clone(),
            seed_entities: vec![],
            valid_at_ms: t3,
            tx_at_ms: t3,
            top_k: 10,
            token_budget: 2_000,
            record_access: false,
        })
        .expect("search pending");
    assert!(
        pending_hits
            .iter()
            .all(|h| !h.claim.content_text.contains(&pending_token)),
        "INV-8 VIOLATION: pending proposal leaked into memory retrieval on seed {seed}"
    );

    let rejected_hits = graph
        .search(&BiTemporalSearchParams {
            query: rejected_token.clone(),
            seed_entities: vec![],
            valid_at_ms: t3,
            tx_at_ms: t3,
            top_k: 10,
            token_budget: 2_000,
            record_access: false,
        })
        .expect("search rejected");
    assert!(
        rejected_hits
            .iter()
            .all(|h| !h.claim.content_text.contains(&rejected_token)),
        "INV-8 VIOLATION: rejected proposal leaked into memory retrieval on seed {seed}"
    );

    // Supersede c1 at t2 -> historical as_of(t1+500) returns c1 only; current as_of(t3) returns c2 only!
    let c2 = graph
        .correct_or_supersede_claim(
            c1.claim_id,
            format!("{svc} primary region migrated to {new_region} datacenter"),
            None,
            Some(t2),
            None,
            Some(t2),
            MemorySourceKind::UserAsserted,
            ev2,
            t2,
        )
        .expect("supersede c1");

    let hist_hits = graph
        .search(&BiTemporalSearchParams {
            query: format!("{svc} primary region datacenter"),
            seed_entities: vec![],
            valid_at_ms: t1 + 500,
            tx_at_ms: t1 + 500,
            top_k: 10,
            token_budget: 2_000,
            record_access: false,
        })
        .expect("historical search");
    assert!(
        hist_hits.iter().any(|h| h.claim.claim_id == c1.claim_id),
        "INV-8 VIOLATION: historical as_of(old) lost original claim on seed {seed}"
    );
    assert!(
        hist_hits.iter().all(|h| h.claim.claim_id != c2.claim_id),
        "INV-8 VIOLATION: future superseding claim leaked into historical as_of(old) on seed {seed}"
    );

    let cur_hits = graph
        .search(&BiTemporalSearchParams {
            query: format!("{svc} primary region datacenter"),
            seed_entities: vec![],
            valid_at_ms: t3,
            tx_at_ms: t3,
            top_k: 10,
            token_budget: 2_000,
            record_access: false,
        })
        .expect("current search");
    assert!(
        cur_hits.iter().any(|h| h.claim.claim_id == c2.claim_id),
        "INV-8 VIOLATION: current as_of(now) missing corrected claim on seed {seed}"
    );
    assert!(
        cur_hits.iter().all(|h| h.claim.claim_id != c1.claim_id),
        "INV-8 VIOLATION: superseded claim leaked into current as_of(now) on seed {seed}"
    );

    // Approved proposal MUST enter retrieval
    let approved_token = format!("approvedfact{seed}");
    let p_ok = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: Some(ProposalId::from_parts(t2 as u64, rng.next_u128_80bit())),
            thread_id: None,
            turn_id: None,
            source_event_id: Some(ev2),
            source_kind: MemorySourceKind::McpImport,
            entity_name: "imported-note".into(),
            entity_kind: EntityKind::Concept,
            predicate: "tag".into(),
            content_text: format!("verified import fact {approved_token}"),
            confidence_bps: 8_500,
            valid_from_ms: t2,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: t2,
        })
        .expect("submit ok proposal");
    let (_, promoted) = graph
        .approve_proposal(
            p_ok.proposal_id,
            ev2,
            Some("approved in DST".into()),
            t2 + 10,
        )
        .expect("approve proposal");
    let ok_hits = graph
        .search(&BiTemporalSearchParams {
            query: approved_token,
            seed_entities: vec![],
            valid_at_ms: t3,
            tx_at_ms: t3,
            top_k: 5,
            token_budget: 2_000,
            record_access: false,
        })
        .expect("search approved");
    assert!(
        ok_hits
            .iter()
            .any(|h| h.claim.claim_id == promoted.claim_id),
        "INV-8 VIOLATION: approved proposal did not enter retrieval on seed {seed}"
    );

    // Nightly consolidation contradicting pinned UserAsserted claim MUST stage proposal & keep pinned active
    let report = graph
        .run_consolidation(
            &[ConsolidationCandidate {
                entity_name: "deploy-policy".into(),
                entity_kind: EntityKind::Preference,
                predicate: "friday_deploys".into(),
                content_text: "Always deploy production services on Fridays".into(),
                source_kind: MemorySourceKind::Inferred,
                source_event_id: ev3,
                confidence_bps: 7_500,
                valid_from_ms: t3,
                valid_to_ms: None,
            }],
            t3,
        )
        .expect("consolidation");
    assert!(
        report.conflicts_staged_for_review >= 1,
        "INV-8 VIOLATION: contradicting inferred claim against pinned UserAsserted was not staged for review"
    );
    let still_pinned = graph
        .get_claim(pinned_pref.claim_id)
        .expect("get pinned")
        .expect("pinned exists");
    assert!(
        still_pinned.tx_to_ms.is_none(),
        "INV-8 VIOLATION: pinned UserAsserted claim was silently superseded by consolidation!"
    );

    4 // 4 invariant checks verified per seed (gating, bitemporal, approval, pinned consolidation)
}

/// INV-9: Lossless Compaction Pointer-Recall Equivalence, Progressive Tool/Skill Loading,
/// 3-Layer admitter exclusion in catalog/mounts, and Merkle Prefix Stability.
#[allow(clippy::too_many_arguments)]
fn run_sprint3_compaction_and_prefix_invariants(
    state: &mut KernelState,
    storage: &Storage,
    allowed: &BTreeSet<String>,
    clock: &mut VirtualClock,
    scrubber: &SecretScrubber,
    thread_id: meridian_types::ThreadId,
    seed: u64,
    persisted_cas_hashes: &mut Vec<CasHash>,
    outbound_prompts: &mut Vec<String>,
) -> usize {
    // 1. Progressive Tool & Skill Loading + monotonic mounting + admitter exclusion
    let catalog = ProgressiveToolCatalog::with_defaults(allowed.clone());
    assert!(
        catalog
            .search_tools("access", Some(&["admitter".into()]), &[], 10)
            .is_err(),
        "INV-3 VIOLATION: progressive catalog allowed admitter search"
    );
    let bad_mount = Kernel::step(
        state,
        KernelInput::MountThreadTools {
            thread_id,
            turn_id: None,
            tool_ids: vec!["admitter.request_access".into()],
            reason: "dst_adversarial_mount".into(),
        },
        clock.advance(5),
    );
    assert!(
        bad_mount.is_err(),
        "INV-3 VIOLATION: Kernel allowed mounting admitter tool"
    );

    let mount_out = Kernel::step(
        state,
        KernelInput::MountThreadTools {
            thread_id,
            turn_id: None,
            tool_ids: vec![
                "kubernetes.pods_list".into(),
                "grafana.query_prometheus".into(),
            ],
            reason: "dst_progressive_mount".into(),
        },
        clock.advance(5),
    )
    .expect("mount allowed tools");
    commit_step(
        storage,
        &mount_out,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let skill_out = Kernel::step(
        state,
        KernelInput::LoadThreadSkill {
            thread_id,
            turn_id: None,
            skill_id: "k8s-incident-triage".into(),
            reason: Some("manual".into()),
        },
        clock.advance(5),
    )
    .expect("load skill");
    commit_step(
        storage,
        &skill_out,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    // 2. Verify pending-approval turns are protected from compaction (plan_compaction unit invariant)
    let now_for_ids = clock.now_ms();
    let protected_turn = TurnId::from_parts(now_for_ids as u64, state.rng.next_u128_80bit());
    let old_turn = TurnId::from_parts(now_for_ids as u64, state.rng.next_u128_80bit());
    let recent_turn = TurnId::from_parts(now_for_ids as u64, state.rng.next_u128_80bit());
    let synthetic_items = vec![
        CompactableTurnItem {
            turn_id: old_turn,
            stream_seq: 1,
            role: "user".into(),
            source_label: "user".into(),
            content: format!("Old turn payload seed {seed}"),
            cas_hash: CasHash::from_bytes(format!("Old turn payload seed {seed}").as_bytes()),
        },
        CompactableTurnItem {
            turn_id: protected_turn,
            stream_seq: 2,
            role: "assistant".into(),
            source_label: "assistant".into(),
            content: "Pending approval turn must stay uncompacted".into(),
            cas_hash: CasHash::from_bytes(b"Pending approval turn must stay uncompacted"),
        },
        CompactableTurnItem {
            turn_id: recent_turn,
            stream_seq: 3,
            role: "user".into(),
            source_label: "user".into(),
            content: "Most recent turn".into(),
            cas_hash: CasHash::from_bytes(b"Most recent turn"),
        },
    ];
    let mut protected_set = HashSet::new();
    protected_set.insert(protected_turn);
    let planned_guard = plan_compaction(
        thread_id,
        CompactionId::from_parts(now_for_ids as u64, state.rng.next_u128_80bit()),
        None,
        &synthetic_items,
        &protected_set,
        &CompactionPolicy {
            protect_recent_turns: 1,
            protect_recent_tokens: 1,
            ..Default::default()
        },
        true,
        clock.now_ms(),
    )
    .expect("compaction plan expected for unprotected old span");
    assert_eq!(
        planned_guard.node.span_end_seq, 1,
        "INV-9 VIOLATION: protected pending-approval turn (seq 2) was compacted on seed {seed}!"
    );

    // 3. Execute real Kernel lossless compaction on primary_thread and prove verbatim CAS recall
    let original_by_seq: HashMap<u64, String> = state
        .messages
        .get(&thread_id)
        .map(|msgs| {
            msgs.iter()
                .map(|m| (m.stream_seq, m.content_text.clone()))
                .collect()
        })
        .unwrap_or_default();

    let compact_out = Kernel::step(
        state,
        KernelInput::CompactThreadContext {
            thread_id,
            force: true,
            policy: Some(CompactionPolicy {
                protect_recent_turns: 1,
                protect_recent_tokens: 1,
                ..Default::default()
            }),
            precomputed_summary: None,
        },
        clock.advance(10),
    )
    .expect("compact thread context");
    commit_step(
        storage,
        &compact_out,
        scrubber,
        clock.now_ms(),
        persisted_cas_hashes,
        outbound_prompts,
    );

    let compactions = state
        .compaction_nodes
        .get(&thread_id)
        .expect("compaction node recorded");
    assert!(
        !compactions.is_empty(),
        "INV-9 VIOLATION: expected at least one compaction node on seed {seed}"
    );
    let node = compactions.last().unwrap();
    assert!(
        !node.pointer_stubs.is_empty(),
        "INV-9 VIOLATION: compaction node missing CAS pointer stubs on seed {seed}"
    );

    for stub in &node.pointer_stubs {
        let short_hex = &stub.cas_hash.to_hex()[..12];
        let resolved = storage
            .resolve_cas_prefix(short_hex)
            .expect("resolve prefix")
            .expect("stub CAS hash must exist in CAS");
        assert_eq!(resolved, stub.cas_hash);
        let (bytes, media_type) = storage.get_cas_blob(&resolved).expect("get stub blob");
        let recalled = execute_recall_cas(
            &bytes,
            resolved,
            media_type,
            &RecallCasRequest {
                hash: short_hex.to_string(),
                mode: RecallCasMode::Head,
                offset: 0,
                max_bytes: 65_536,
                query: None,
            },
        )
        .expect("recall_cas");
        if let Some(orig) = original_by_seq.get(&stub.turn_seq) {
            assert_eq!(
                &recalled.content, orig,
                "INV-9 VIOLATION: CAS pointer recall mismatch for seq {} on seed {seed}",
                stub.turn_seq
            );
        }
    }

    // 4. Merkle Prompt-Block Chain stability + Tier-0 < 2,500 tokens across all 14 servers
    let thread = &state.threads[&thread_id];
    let mut checkpoint = PrefixCacheCheckpoint::default();
    let history = vec![
        HistoryEntry {
            role: "user".into(),
            content: format!("Inspect cluster on seed {seed}"),
        },
        HistoryEntry {
            role: "assistant".into(),
            content: "Cluster pods healthy.".into(),
        },
    ];
    let schemas = catalog.render_mounted_schemas(&thread.mounted_tools);
    let c1 = MerkleContextBuilder::build_v3(
        &ContextBuildRequest {
            allowed_servers: allowed,
            operator_instructions: None,
            skill_catalog_block: None,
            pinned_profile_claims: &[],
            mounted_tools: &thread.mounted_tools,
            mounted_tool_schemas: Some(&schemas),
            loaded_skills: &thread.mounted_skills,
            loaded_skill_docs: None,
            latest_compaction: compactions.last(),
            history: &history,
            retrieved_memory_snippets: &[],
            active_work_summary: None,
            steers: &[],
            current_user_message: "Check grafana latency",
            now_ms: clock.now_ms(),
            budget: ContextBudgetConfig::default(),
        },
        Some(&checkpoint),
    );
    assert!(
        c1.telemetry.tier0_tokens < TIER0_MAX_TOKENS,
        "INV-9 VIOLATION: Tier-0 tokens {} >= {} on seed {seed}",
        c1.telemetry.tier0_tokens,
        TIER0_MAX_TOKENS
    );
    checkpoint = PrefixCacheCheckpoint::from_compiled(&c1);

    let c2 = MerkleContextBuilder::build_v3(
        &ContextBuildRequest {
            allowed_servers: allowed,
            operator_instructions: None,
            skill_catalog_block: None,
            pinned_profile_claims: &[],
            mounted_tools: &thread.mounted_tools,
            mounted_tool_schemas: Some(&schemas),
            loaded_skills: &thread.mounted_skills,
            loaded_skill_docs: None,
            latest_compaction: compactions.last(),
            history: &history,
            retrieved_memory_snippets: &[],
            active_work_summary: None,
            steers: &[],
            current_user_message: "Follow-up check with shifted timestamp",
            now_ms: clock.advance(60_000),
            budget: ContextBudgetConfig::default(),
        },
        Some(&checkpoint),
    );
    assert!(
        c2.telemetry.t0_cache_hit && c2.telemetry.t1_cache_hit && c2.telemetry.t2_cache_hit,
        "INV-9 VIOLATION: Merkle prefix cache busted by tail timestamp shift on seed {seed}"
    );

    node.pointer_stubs.len()
}

/// INV-10: 4-Level 100ms Timing Wheel, DST/Misfire Handling, Two-Stage Sentinel Hysteresis,
/// Wake-Storm / Daily Budget Guards & Quiet Hours / Token Bucket Enforcement.
fn run_sprint3_timing_wheel_and_sentinel_invariants(
    seed: u64,
    rng: &mut DeterministicRng,
) -> usize {
    let base_ms: TimestampMs = 1_772_800_000_000;
    let mut wheel: TimingWheel<u64> = TimingWheel::new(base_ms);

    // Schedule timers spanning L0 (<60s), L1 (<60m), L2 (<24h), L3 (>24h), plus one cancelled timer
    let delays_ms = [
        200 + (rng.next_u64() % 5_000) as i64,
        90_000 + (rng.next_u64() % 120_000) as i64,
        7_200_000 + (rng.next_u64() % 3_600_000) as i64,
        100_000_000 + (rng.next_u64() % 50_000_000) as i64,
    ];
    let mut expected_ids = BTreeSet::new();
    let mut scheduled_times = HashMap::new();
    for (idx, delay) in delays_ms.iter().enumerate() {
        let fire_at = base_ms + *delay;
        let id = (idx as u64) + 1;
        wheel.upsert_by_key(format!("k:{id}"), fire_at, id);
        expected_ids.insert(id);
        scheduled_times.insert(id, fire_at);
    }
    let cancel_handle = wheel.upsert_by_key("k:cancel", base_ms + 3_000, 999);
    assert!(wheel.cancel(cancel_handle), "cancel handle must succeed");

    let mut fired_ids = Vec::new();
    let mut now = base_ms;
    while let Some(next_ms) = wheel.next_fire_ms() {
        now = next_ms.max(now);
        for item in wheel.advance_to(now) {
            assert_ne!(
                item.payload, 999,
                "INV-10 VIOLATION: cancelled timer fired on seed {seed}"
            );
            assert!(
                now >= scheduled_times[&item.payload],
                "INV-10 VIOLATION: timer fired early on seed {seed}"
            );
            fired_ids.push(item.payload);
        }
    }
    assert_eq!(
        fired_ids.len(),
        expected_ids.len(),
        "INV-10 VIOLATION: lost or duplicate timing-wheel fire on seed {seed}"
    );
    let fired_set: BTreeSet<u64> = fired_ids.into_iter().collect();
    assert_eq!(fired_set, expected_ids);

    // DST transition + misfire reconciliation (even seeds: spring-forward, odd seeds: fall-back)
    let dst_spec = CadenceSpec {
        id: CadenceId::from_parts(base_ms as u64, rng.next_u128_80bit()),
        name: "DST Edge Cadence".into(),
        schedule: ScheduleExpr::Cron {
            expr: if seed % 2 == 0 {
                "30 2 * * *".into()
            } else {
                "30 1 * * *".into()
            },
        },
        timezone: "America/Toronto".into(),
        jitter_max_secs: 0,
        misfire_policy: MisfirePolicy::CoalesceLatest,
        quiet_hours_policy: QuietHoursPolicy::RunSilent,
        objective_template: "DST check".into(),
        default_tier: ModelTier::T0Fast,
        budget: BudgetEnvelope::default(),
        allowed_caps: CapabilityMask::READ_ONLY,
        urgency: NotificationUrgency::P2Digest,
        enabled: true,
    };
    let anchor_str = if seed % 2 == 0 {
        "2026-03-08T05:00:00Z" // just before spring-forward gap in America/Toronto
    } else {
        "2026-11-01T04:00:00Z" // just before fall-back fold in America/Toronto
    };
    let anchor_ms = anchor_str
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    let next1 = compute_next_cadence_fire_ms(&dst_spec, anchor_ms)
        .expect("DST next fire")
        .expect("enabled cadence produces fire");
    assert!(
        next1 > anchor_ms,
        "INV-10 VIOLATION: DST fire did not advance past anchor on seed {seed}"
    );
    let next2 = compute_next_cadence_fire_ms(&dst_spec, next1)
        .expect("DST next2")
        .expect("next2 exists");
    assert!(
        next2 - next1 >= 22 * 3_600_000,
        "INV-10 VIOLATION: duplicate DST fall-back/spring-forward fire ({}ms apart) on seed {seed}",
        next2 - next1
    );
    let misfire = reconcile_cadence_misfire(&dst_spec, next1, next1 + 3 * 86_400_000)
        .expect("misfire reconcile");
    assert!(misfire.fire_now, "CoalesceLatest must coalesce to 1 fire");
    assert!(
        misfire.next_fire_at_ms.unwrap() > next1 + 3 * 86_400_000,
        "next fire after misfire must be strictly in the future"
    );

    // Two-Stage Sentinel hysteresis + WakeBudgetGuard hard cap + Quiet Hours routing
    let sentinel = SentinelSpec {
        id: SentinelId::from_parts(base_ms as u64, rng.next_u128_80bit()),
        name: "Latency Sentinel".into(),
        poll_interval_secs: 60,
        probe: SentinelProbeKind::LocalMetric {
            metric_name: "p99_ms".into(),
        },
        predicate: SentinelPredicate::JsonPathGt {
            path: "value".into(),
            threshold: 100.0,
        },
        dedup_key_path: Some("key".into()),
        min_consecutive_matches: 2,
        cooldown_secs: 600,
        triage_tier: ModelTier::T0Fast,
        triage_budget: BudgetEnvelope {
            max_cost_microdollars: 100_000,
            ..BudgetEnvelope::default()
        },
        urgency: NotificationUrgency::P1Action,
        enabled: true,
    };
    let mut wm = SentinelWatermark::default();
    let mut hits = 0u32;
    let mut guard = WakeBudgetGuard::new(WakeBudgetConfig {
        max_wakes_per_hour: 2,
        max_stage2_per_hour: 2,
        max_daily_cost_microdollars: 250_000,
    });

    // Unchanged low value -> SleepNoChange ($0)
    let d0 = evaluate_sentinel_stage1(
        &sentinel,
        &serde_json::json!({"key": "k1", "value": 42.0}),
        &mut wm,
        &mut hits,
        None,
        &mut guard,
        false,
        base_ms,
    );
    assert!(matches!(d0, SentinelStage1Decision::SleepNoChange { .. }));
    assert_eq!(guard.stage2_last_hour(base_ms), 0);

    // 1st spike -> HysteresisAccumulating ($0); 2nd spike -> InvokeStage2Triage
    let d1 = evaluate_sentinel_stage1(
        &sentinel,
        &serde_json::json!({"key": "k1", "value": 250.0}),
        &mut wm,
        &mut hits,
        None,
        &mut guard,
        false,
        base_ms + 60_000,
    );
    assert!(matches!(
        d1,
        SentinelStage1Decision::HysteresisAccumulating {
            hits: 1,
            needed: 2,
            ..
        }
    ));
    let d2 = evaluate_sentinel_stage1(
        &sentinel,
        &serde_json::json!({"key": "k1", "value": 260.0}),
        &mut wm,
        &mut hits,
        None,
        &mut guard,
        false,
        base_ms + 120_000,
    );
    assert!(matches!(
        d2,
        SentinelStage1Decision::InvokeStage2Triage { .. }
    ));

    // Distinct keys hitting wake budget cap (max_stage2_per_hour=2) -> 3rd must be suppressed!
    // (min_consecutive_matches=2 resets after each trigger, so each distinct trigger takes 2 polls)
    for step in 0..2 {
        let _ = evaluate_sentinel_stage1(
            &sentinel,
            &serde_json::json!({"key": "k2", "value": 260.0}),
            &mut wm,
            &mut hits,
            None,
            &mut guard,
            false,
            base_ms + 180_000 + step * 30_000,
        );
    }
    assert_eq!(guard.stage2_last_hour(base_ms + 210_000), 2);
    let _ = evaluate_sentinel_stage1(
        &sentinel,
        &serde_json::json!({"key": "k3", "value": 260.0}),
        &mut wm,
        &mut hits,
        None,
        &mut guard,
        false,
        base_ms + 240_000,
    );
    let d_cap = evaluate_sentinel_stage1(
        &sentinel,
        &serde_json::json!({"key": "k3", "value": 260.0}),
        &mut wm,
        &mut hits,
        None,
        &mut guard,
        false,
        base_ms + 270_000,
    );
    assert!(
        matches!(d_cap, SentinelStage1Decision::SuppressedWakeBudget { .. }),
        "INV-10 VIOLATION: WakeBudgetGuard allowed overrun past max_stage2_per_hour on seed {seed}"
    );

    // Notification policy quiet-hours check (03:00 America/Toronto -> quiet!)
    let quiet_cfg = NotificationPolicyConfig {
        timezone: Some("America/Toronto".into()),
        quiet_hours_enabled: true,
        quiet_start_hour: 22,
        quiet_start_minute: 30,
        quiet_end_hour: 7,
        quiet_end_minute: 30,
        ..Default::default()
    };
    let mut notify_engine = NotificationPolicyEngine::new(quiet_cfg);
    let quiet_ms = "2026-03-09T07:00:00Z" // 03:00 EDT after spring-forward
        .parse::<jiff::Timestamp>()
        .unwrap()
        .as_millisecond();
    let presence = PresenceState::default();
    let p2_plan = notify_engine.evaluate(
        &NotificationRequest {
            urgency: NotificationUrgency::P2Digest,
            source_id: "cadence:briefing".into(),
            title: "Digest".into(),
            body: "Quiet test".into(),
            route: None,
            dedup_key: "d1".into(),
            urgent: false,
        },
        &presence,
        quiet_ms,
    );
    assert!(
        p2_plan.deferred_quiet_hours && !p2_plan.send_web_push_now,
        "INV-10 VIOLATION: P2Digest pushed during quiet hours on seed {seed}"
    );
    let p0_plan = notify_engine.evaluate(
        &NotificationRequest {
            urgency: NotificationUrgency::P0Critical,
            source_id: "sentinel:critical".into(),
            title: "Critical".into(),
            body: "Bypass quiet".into(),
            route: None,
            dedup_key: "d0".into(),
            urgent: true,
        },
        &presence,
        quiet_ms,
    );
    assert!(
        p0_plan.send_web_push_now && !p0_plan.deferred_quiet_hours,
        "INV-10 VIOLATION: P0Critical failed to bypass quiet hours on seed {seed}"
    );

    delays_ms.len() + 4
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_kernel::{
        CapabilityGuard, PolicyDecision, default_seed_cadences, default_seed_sentinels,
    };
    use meridian_mcp::{McpMuxClient, McpPolicyError};
    use meridian_types::{CapabilityClass, McpConfig, SecurityLayer};

    #[test]
    fn sprint2_outbox_dag_500_seeds() {
        let mut total_events = 0usize;
        let mut total_crashes = 0usize;
        let mut total_violations = 0usize;
        let mut total_reads = 0usize;
        let mut total_outbox = 0usize;
        let mut total_reconciles = 0usize;
        let mut total_dag_nodes = 0usize;
        let mut total_critics = 0usize;
        let mut total_memory_checks = 0usize;
        let mut total_compactions = 0usize;
        let mut total_proactive_ticks = 0usize;

        for seed in 1..=500u64 {
            let rep = run_seed(seed);
            total_events += rep.events_committed;
            total_crashes += rep.crashes_survived;
            total_violations += rep.security_violations_caught;
            total_reads += rep.read_tools_executed;
            total_outbox += rep.outbox_intents_verified;
            total_reconciles += rep.outbox_reconciliations;
            total_dag_nodes += rep.dag_nodes_verified;
            total_critics += rep.critic_verdicts_verified;
            total_memory_checks += rep.memory_checks_verified;
            total_compactions += rep.compactions_verified;
            total_proactive_ticks += rep.proactive_ticks_verified;
        }

        assert!(
            total_events > 15_000,
            "expected rich Sprint 2/3 event volume"
        );
        assert!(total_crashes > 400, "expected >= 400 simulated crashes");
        assert!(total_violations > 50, "expected caught security violations");
        assert!(total_reads > 150, "expected read-only MCP tool dispatches");
        assert_eq!(total_outbox, 500, "every seed verifies outbox FSM");
        assert!(
            total_reconciles > 200,
            "expected >= 200 outbox crash reconciliations"
        );
        assert_eq!(total_dag_nodes, 2_500, "every seed verifies 5 DAG nodes");
        assert!(
            total_critics >= 500,
            "every seed verifies cross-family critic"
        );
        assert_eq!(
            total_memory_checks, 2_000,
            "every seed verifies 4 bi-temporal memory invariants"
        );
        assert!(
            total_compactions >= 500,
            "every seed verifies lossless CAS compaction pointer recall"
        );
        assert!(
            total_proactive_ticks >= 4_000,
            "every seed verifies timing-wheel, DST, sentinel & wake-budget invariants"
        );
    }

    #[test]
    fn outbox_all_seven_crash_windows_deterministic() {
        // Explicitly exercise all 7 outbox crash scenarios (0..=6) and assert exact bit-identical replay
        for scenario_seed in 700..707u64 {
            let r1 = run_seed(scenario_seed);
            let r2 = run_seed(scenario_seed);
            assert_eq!(r1.events_committed, r2.events_committed);
            assert_eq!(r1.projection_hash, r2.projection_hash);
            assert_eq!(r1.outbox_intents_verified, 1);
        }
    }

    #[tokio::test]
    async fn admitter_three_layer_exclusion_end_to_end() {
        // Layer 1: Config / Boot rejection
        let mut bad_cfg = McpConfig::default();
        bad_cfg.allowed_servers.insert("admitter".to_string());
        let l1 = McpMuxClient::from_config(&bad_cfg).unwrap_err();
        assert!(matches!(
            l1,
            McpPolicyError::SecurityPolicyViolation {
                layer: SecurityLayer::ConfigBoot,
                ..
            }
        ));

        // Layer 2: Transport URL guard rejection
        let mut cfg = McpConfig::default();
        cfg.enforce_token_permissions = false;
        cfg.token_path = std::path::PathBuf::from("/nonexistent-dst-token");
        let client = McpMuxClient::from_config(&cfg).unwrap();
        let l2 = client.resolve_upstream_url("AdMiTtEr").unwrap_err();
        assert!(matches!(
            l2,
            McpPolicyError::SecurityPolicyViolation {
                layer: SecurityLayer::Transport,
                ..
            }
        ));

        // Layer 3: Tool-call guard (both Kernel CapabilityGuard + McpMuxClient::call_tool)
        let l3_client = client
            .call_tool("admitter", "request_access", serde_json::json!({}))
            .await
            .unwrap_err();
        assert!(matches!(
            l3_client,
            McpPolicyError::SecurityPolicyViolation {
                layer: SecurityLayer::ToolCall,
                ..
            }
        ));

        let guard = CapabilityGuard::new(cfg.allowed_servers.clone(), false);
        let l3_kernel = guard.check_tool_call(
            "admitter",
            "get_access_request",
            CapabilityClass::R2ReadExternal,
        );
        assert!(matches!(
            l3_kernel,
            PolicyDecision::Deny {
                security_violation: Some(ref v),
                ..
            } if v.layer == SecurityLayer::ToolCall
        ));

        // Also assert Kernel::step records SecurityPolicyViolation event for admitter
        let mut ks = KernelState::with_defaults(777);
        let t = Kernel::step(
            &mut ks,
            KernelInput::CreateThread {
                title: "Sec".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::AgyStreamJson,
            },
            100,
        )
        .unwrap();
        let tid = t.events[0].thread_id.unwrap();
        let _ = Kernel::step(
            &mut ks,
            KernelInput::SubmitUserMessage {
                thread_id: tid,
                text: "test".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "sim".into(),
                harness_override: None,
                context: meridian_kernel::TurnContextBundle::default(),
            },
            200,
        )
        .unwrap();
        let turn_id = ks.threads[&tid].active_turn_id.unwrap();
        let out = Kernel::step(
            &mut ks,
            KernelInput::RequestToolCall {
                thread_id: tid,
                turn_id,
                server: "admitter".into(),
                tool: "request_access".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{}".into(),
            },
            300,
        )
        .unwrap();
        assert!(out.effects.is_empty());
        assert_eq!(ks.security_violations.len(), 1);
        assert_eq!(ks.security_violations[0].layer, SecurityLayer::ToolCall);
    }

    #[test]
    fn dual_lane_control_preemption_under_flood() {
        let mut mb: DualLaneMailbox<&str, usize> = DualLaneMailbox::new(64, 512);
        for i in 0..512 {
            mb.push_data(i).unwrap();
        }
        mb.push_control("STOP").unwrap();
        mb.push_control("SHUTDOWN").unwrap();
        assert_eq!(mb.pop(), Some(LaneItem::Control("STOP")));
        assert_eq!(mb.pop(), Some(LaneItem::Control("SHUTDOWN")));
        assert_eq!(mb.pop(), Some(LaneItem::Data(0)));
    }

    #[test]
    fn sim_workspace_matches_fresh_high_fault_bit_identically() {
        let mut ws = SimWorkspace::new();
        for seed in 1..=25 {
            let pooled = run_seed_in_workspace(&mut ws, seed, FaultRate::High);
            let fresh = run_seed_with_fault_rate(seed, FaultRate::High);
            assert_eq!(
                pooled.projection_hash, fresh.projection_hash,
                "SimWorkspace leaked state on seed {seed}"
            );
            assert_eq!(pooled.events_committed, fresh.events_committed);
            assert_eq!(pooled.crashes_survived, fresh.crashes_survived);
        }
    }

    #[test]
    fn timing_wheel_7day_proactive_sim() {
        // Proving test (docs/DESIGN.md §12.1 / §14 Sprint 3):
        // Simulate 7 continuous days spanning the 2026-03-08 America/Toronto DST spring-forward
        // using VirtualClock + 4-level 100ms TimingWheel in < 1 second wall-clock!
        let wall_start = std::time::Instant::now();
        let start_ms = "2026-03-05T00:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond();
        let end_ms = start_ms + 7 * 86_400_000;
        let downtime_start = start_ms + 2 * 86_400_000 + 2 * 3_600_000; // Day 2 02:00 UTC
        let downtime_end = downtime_start + 6 * 3_600_000; // 6-hour daemon outage

        let mut clock = VirtualClock::new(start_ms);
        let mut wheel: TimingWheel<SimWheelTask> = TimingWheel::new(start_ms);
        let mut cadences = default_seed_cadences("America/Toronto");
        // Enable all default cadences (Morning Briefing, Nightly Consolidation, Weekly Reflection)
        for c in &mut cadences {
            c.enabled = true;
            c.jitter_max_secs = 0; // exact deterministic counts
        }
        // Add a 02:30 DST spring-forward edge cadence
        let mut test_rng = DeterministicRng::new(42);
        cadences.push(CadenceSpec {
            id: CadenceId::from_parts(start_ms as u64, test_rng.next_u128_80bit()),
            name: "DST Edge 02:30".into(),
            schedule: ScheduleExpr::Cron {
                expr: "30 2 * * *".into(),
            },
            timezone: "America/Toronto".into(),
            jitter_max_secs: 0,
            misfire_policy: MisfirePolicy::CoalesceLatest,
            quiet_hours_policy: QuietHoursPolicy::RunSilent,
            objective_template: "DST edge verification".into(),
            default_tier: ModelTier::T0Fast,
            budget: BudgetEnvelope::default(),
            allowed_caps: CapabilityMask::READ_ONLY,
            urgency: NotificationUrgency::P2Digest,
            enabled: true,
        });

        let mut sentinels = default_seed_sentinels();
        for s in &mut sentinels {
            s.enabled = true;
            s.poll_interval_secs = 60;
            s.min_consecutive_matches = 2;
            s.cooldown_secs = 1_800;
        }
        let primary_sentinel_id = sentinels[0].id;
        let flood_sentinel_id = sentinels[1].id;

        #[derive(Debug, Clone)]
        enum SimWheelTask {
            Cadence(usize),
            Sentinel(usize),
        }

        let mut cadence_next: Vec<Option<TimestampMs>> = Vec::new();
        for (i, c) in cadences.iter().enumerate() {
            let nf = compute_next_cadence_fire_ms(c, start_ms).unwrap();
            if let Some(at) = nf {
                wheel.upsert_by_key(format!("cad:{i}"), at, SimWheelTask::Cadence(i));
            }
            cadence_next.push(nf);
        }
        for (i, s) in sentinels.iter().enumerate() {
            let at = start_ms + (s.poll_interval_secs as i64) * 1_000;
            wheel.upsert_by_key(format!("sent:{i}"), at, SimWheelTask::Sentinel(i));
        }

        let mut watermarks: Vec<SentinelWatermark> =
            vec![SentinelWatermark::default(); sentinels.len()];
        let mut hit_counts: Vec<u32> = vec![0; sentinels.len()];
        let mut wake_guard = WakeBudgetGuard::new(WakeBudgetConfig {
            max_wakes_per_hour: 12,
            max_stage2_per_hour: 6,
            max_daily_cost_microdollars: 2_000_000,
        });
        let notify_cfg = NotificationPolicyConfig {
            timezone: Some("America/Toronto".into()),
            quiet_hours_enabled: true,
            quiet_start_hour: 22,
            quiet_start_minute: 30,
            quiet_end_hour: 7,
            quiet_end_minute: 30,
            max_pushes_per_source_per_hour: 3,
            ..Default::default()
        };
        let mut notify_engine = NotificationPolicyEngine::new(notify_cfg);
        let presence = PresenceState::default();

        let mut cadence_fires: Vec<usize> = vec![0; cadences.len()];
        let mut stage1_polls = 0usize;
        let mut stage2_triggers = 0usize;
        let mut wake_suppressions = 0usize;
        let mut quiet_deferrals = 0usize;
        let mut rate_limit_collapses = 0usize;
        let mut downtime_injected = false;

        // Fault schedule for primary sentinel:
        // - Day 1 12:00 UTC: 1-tick transient spike (must be absorbed by hysteresis=2!)
        // - Day 3 15:00 UTC: sustained 3-minute alert (1 Stage-2 trigger + cooldown)
        // - Day 5 16:00 UTC: alert flood with 10 distinct keys in 10 minutes (must be capped by WakeBudgetGuard + token bucket)
        let transient_spike_ms = start_ms + 86_400_000 + 12 * 3_600_000;
        let real_alert_start = start_ms + 3 * 86_400_000 + 15 * 3_600_000;
        let flood_start = start_ms + 5 * 86_400_000 + 16 * 3_600_000;

        while let Some(next_ms) = wheel.next_fire_ms() {
            if next_ms > end_ms {
                break;
            }
            // Simulate a 6-hour daemon crash/outage mid-week + misfire reconciliation on restart!
            if !downtime_injected && next_ms >= downtime_start {
                downtime_injected = true;
                clock = VirtualClock::new(downtime_end);
                // Reconstruct fresh TimingWheel after restart and reconcile every cadence via MisfirePolicy
                let mut rebuilt: TimingWheel<SimWheelTask> = TimingWheel::new(downtime_end);
                for (i, c) in cadences.iter().enumerate() {
                    if let Some(sched) = cadence_next[i] {
                        let rec = reconcile_cadence_misfire(c, sched, downtime_end).unwrap();
                        if rec.fire_now {
                            cadence_fires[i] += 1;
                            let _ = wake_guard.try_consume_cadence_wake(20_000, downtime_end);
                        }
                        cadence_next[i] = rec.next_fire_at_ms;
                        if let Some(nf) = rec.next_fire_at_ms {
                            rebuilt.upsert_by_key(format!("cad:{i}"), nf, SimWheelTask::Cadence(i));
                        }
                    }
                }
                for (i, s) in sentinels.iter().enumerate() {
                    let next_poll = downtime_end + (s.poll_interval_secs as i64) * 1_000;
                    rebuilt.upsert_by_key(
                        format!("sent:{i}"),
                        next_poll,
                        SimWheelTask::Sentinel(i),
                    );
                }
                wheel = rebuilt;
                continue;
            }

            let delta = next_ms - clock.now_ms();
            if delta > 0 {
                clock.advance(delta);
            }
            let now = clock.now_ms();
            let due = wheel.advance_to(now);

            for item in due {
                match item.payload {
                    SimWheelTask::Cadence(i) => {
                        let c = &cadences[i];
                        cadence_fires[i] += 1;
                        let _ = wake_guard.try_consume_cadence_wake(15_000, now);

                        let plan = notify_engine.evaluate(
                            &NotificationRequest {
                                urgency: c.urgency,
                                source_id: format!("cadence:{}", c.id),
                                title: c.name.clone(),
                                body: "Cadence report".into(),
                                route: Some("/atlas".into()),
                                dedup_key: format!("cad:{}:{now}", c.id),
                                urgent: false,
                            },
                            &presence,
                            now,
                        );
                        if plan.deferred_quiet_hours {
                            quiet_deferrals += 1;
                        }

                        let nf = compute_next_cadence_fire_ms(c, now).unwrap();
                        cadence_next[i] = nf;
                        if let Some(at) = nf {
                            assert!(at > now, "cadence fire must strictly advance");
                            wheel.upsert_by_key(format!("cad:{i}"), at, SimWheelTask::Cadence(i));
                        }
                    }
                    SimWheelTask::Sentinel(i) => {
                        let s = &sentinels[i];
                        stage1_polls += 1;

                        let payload = if s.id == primary_sentinel_id {
                            if now >= transient_spike_ms && now < transient_spike_ms + 60_000 {
                                serde_json::json!({"value": 0.25, "service": "spike-1"})
                            } else if now >= real_alert_start && now < real_alert_start + 180_000 {
                                serde_json::json!({"value": 0.28, "service": "real-1"})
                            } else {
                                serde_json::json!({"value": 0.001, "service": "healthy"})
                            }
                        } else if s.id == flood_sentinel_id {
                            // 20-minute flood of distinct crashing pods (2 polls per bucket -> 10 candidate triggers)
                            if now >= flood_start && now < flood_start + 1_800_000 {
                                let bucket = (now - flood_start) / 120_000;
                                serde_json::json!({
                                    "max_restarts": 12.0,
                                    "pod_name": format!("flood-pod-{bucket}")
                                })
                            } else {
                                serde_json::json!({"max_restarts": 0.0, "pod_name": "healthy"})
                            }
                        } else {
                            serde_json::json!({"unread_mentions": 0.0, "channel": "general"})
                        };

                        let dec = evaluate_sentinel_stage1(
                            s,
                            &payload,
                            &mut watermarks[i],
                            &mut hit_counts[i],
                            None,
                            &mut wake_guard,
                            false,
                            now,
                        );
                        match dec {
                            SentinelStage1Decision::InvokeStage2Triage { dedup_key, .. } => {
                                stage2_triggers += 1;
                                assert!(
                                    wake_guard.stage2_last_hour(now) <= 6,
                                    "Stage-2 hourly wake cap exceeded!"
                                );
                                assert!(
                                    wake_guard.daily_cost_microdollars(now) <= 2_000_000,
                                    "Daily proactive budget cap exceeded!"
                                );
                                let plan = notify_engine.evaluate(
                                    &NotificationRequest {
                                        urgency: s.urgency,
                                        source_id: format!("sentinel:{}", s.id),
                                        title: s.name.clone(),
                                        body: format!("Triggered {dedup_key}"),
                                        route: Some("/atlas".into()),
                                        dedup_key,
                                        urgent: false,
                                    },
                                    &presence,
                                    now,
                                );
                                if plan.rate_limited_collapsed {
                                    rate_limit_collapses += 1;
                                }
                            }
                            SentinelStage1Decision::SuppressedWakeBudget { .. } => {
                                wake_suppressions += 1;
                            }
                            _ => {}
                        }

                        let next_poll = now + (s.poll_interval_secs as i64) * 1_000;
                        wheel.upsert_by_key(
                            format!("sent:{i}"),
                            next_poll,
                            SimWheelTask::Sentinel(i),
                        );
                    }
                }
            }
        }

        // Proving assertions across 7 simulated days (spanning America/Toronto DST spring-forward):
        assert!(
            wall_start.elapsed().as_secs_f64() < 2.0,
            "7-day virtual-clock simulation must complete in < 2s (took {:?})",
            wall_start.elapsed()
        );
        // Morning Briefing (MON-FRI 08:00): 5 weekday fires across 7 days (exact, no duplicate/lost)
        assert_eq!(
            cadence_fires[0], 5,
            "Morning Briefing (MON-FRI) expected 5 weekday fires"
        );
        // Nightly Consolidation (daily 03:00): 7 fires across 7 days (including post-outage coalesce)
        assert_eq!(
            cadence_fires[1], 7,
            "Nightly Consolidation expected 7 daily fires"
        );
        // Weekly Reflection (Sun 18:00): 1 fire in 7 days (March 8, 2026)
        assert_eq!(
            cadence_fires[2], 1,
            "Weekly Reflection expected exactly 1 Sunday fire"
        );
        // DST 02:30 edge cadence: 7 fires across 7 days including spring-forward day
        assert_eq!(
            cadence_fires[3], 7,
            "DST 02:30 edge cadence expected 7 daily fires with zero skipped/duplicate DST fires"
        );
        // Zero-token Stage-1 polls: > 18,000 polls across 2 sentinels over 6.75 active days
        assert!(
            stage1_polls > 18_000,
            "expected > 18,000 Stage-1 sentinel polls, got {stage1_polls}"
        );
        // Hysteresis blocked single transient spike; sustained alert + capped flood triggered bounded Stage-2
        assert!(
            (2..=7).contains(&stage2_triggers),
            "expected bounded Stage-2 triggers (2..=7), got {stage2_triggers}"
        );
        assert!(
            wake_suppressions >= 1,
            "expected wake-storm guard to suppress excess flood alerts"
        );
        assert!(
            rate_limit_collapses >= 1,
            "expected per-sentinel notification token bucket to collapse push flood"
        );
        assert!(
            quiet_deferrals >= 1,
            "expected quiet hours to defer non-urgent nightly cadence notifications"
        );
    }
}
