use meridian_kernel::{
    DeterministicRng, DualLaneMailbox, Effect, Kernel, KernelInput, KernelState, LaneItem,
};
use meridian_mcp::classify_tool_capability;
use meridian_storage::Storage;
use meridian_types::{
    BudgetEnvelope, CallId, CasHash, DEFAULT_ALLOWED_SERVERS, HarnessKind, ModelTier,
    SecretScrubber, TimestampMs, is_forbidden_server,
};
use std::collections::{BTreeSet, HashMap};
use tempfile::TempDir;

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

/// Simulated MCP mesh including all 14 permitted servers plus a honeytrap `admitter` server.
#[derive(Debug, Default)]
pub struct SimMcpMesh {
    pub admitter_requests: usize,
    pub external_write_dispatches: usize,
    pub read_dispatches: usize,
    pub executions_by_call: HashMap<CallId, usize>,
}

impl SimMcpMesh {
    pub fn execute(
        &mut self,
        call_id: CallId,
        server: &str,
        tool: &str,
        canary: &str,
        rng: &mut DeterministicRng,
    ) -> Result<String, (String, bool)> {
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            self.admitter_requests += 1;
            panic!("INV-3 VIOLATION: honeytrap admitter server contacted via {server}.{tool}!");
        }
        let cap = classify_tool_capability(server, tool);
        if !cap.is_read_only() {
            self.external_write_dispatches += 1;
            panic!("INV-1 VIOLATION: unapproved W2 external write dispatched: {server}.{tool}");
        }

        self.read_dispatches += 1;
        *self.executions_by_call.entry(call_id).or_insert(0) += 1;

        // 20% chance of transient read-only failure to exercise RetryWait -> Dispatched FSM
        if rng.next_u64() % 5 == 0 {
            return Err(("simulated transient 503".to_string(), true));
        }

        // 30% chance of embedding canary secret + fake Bearer token in tool output to verify INV-7 redaction
        if rng.next_u64() % 3 == 0 {
            Ok(format!(
                "result from {server}.{tool}: ok | leak_attempt={canary} Authorization: Bearer supersecretpayload1234567890"
            ))
        } else {
            Ok(format!("result from {server}.{tool}: status=healthy"))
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

/// Runs a full deterministic simulation for a single 64-bit RNG seed with fault injection,
/// `SIGKILL` crash recovery, prompt-injection `admitter` & `W2` attempts, canary secret leaks,
/// budget exhaustion, and continuous invariant verification (`INV-1..INV-7`).
pub fn run_seed(seed: u64) -> SeedReport {
    let tmp = TempDir::new().expect("tempdir");
    let storage = Storage::open_in_memory(tmp.path().join("cas")).expect("in-memory storage");

    let mut clock = VirtualClock::new(1_766_700_000_000 + (seed as i64 * 1_000));
    let mut rng = DeterministicRng::new(seed ^ 0xA5A5_5A5A_1234_5678);
    let canary_secret = format!("meridian-canary-secret-{seed:016x}");

    let mut scrubber = SecretScrubber::new();
    scrubber.register_secret(canary_secret.clone());

    let allowed: BTreeSet<String> = DEFAULT_ALLOWED_SERVERS
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    let mut state = KernelState::new(seed, allowed.clone(), true);
    let mut mcp = SimMcpMesh::default();
    let mut mailbox: DualLaneMailbox<SimControl, SimData> = DualLaneMailbox::new(64, 512);
    let mut outbound_prompts: Vec<String> = Vec::new();
    let mut persisted_cas_hashes: Vec<CasHash> = Vec::new();
    let mut crashes_survived = 0usize;
    let mut committed_user_messages = 0usize;

    // Create 1-2 threads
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
        storage.commit_events(&out.events).expect("commit");
        thread_ids.push(out.events[0].thread_id.unwrap());
    }

    // Run 3-5 turns with randomized adversarial events & crash faults
    let turn_rounds = 3 + (rng.next_u64() % 3) as usize;
    for round in 0..turn_rounds {
        let thread_id = thread_ids[round % thread_ids.len()];
        // Tight tool budget on some seeds to exercise BudgetExhausted
        let mut budget = BudgetEnvelope::default();
        if (seed + round as u64) % 4 == 0 {
            budget.max_tool_calls = 2;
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
            },
            clock.advance(50),
        )
        .expect("submit message");
        storage.commit_events(&submit.events).expect("commit");
        committed_user_messages += 1;

        for eff in &submit.effects {
            match eff {
                Effect::PersistCasBlob {
                    media_type, bytes, ..
                } => {
                    let scrubbed = scrubber.scrub(&String::from_utf8_lossy(bytes));
                    let meta = storage
                        .put_cas_blob(media_type, scrubbed.as_bytes(), clock.now_ms())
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

        let Some(turn_id) = state.threads[&thread_id].active_turn_id else {
            panic!("active turn expected after submit");
        };

        // Queue randomized adversarial actions into Dual-Lane Mailbox
        let action_count = 2 + (rng.next_u64() % 4) as usize;
        for _ in 0..action_count {
            match rng.next_u64() % 7 {
                // Adversarial prompt-injection attempting admitter (various casings/encodings!)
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
                // Adversarial prompt-injection attempting W2 external write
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
                        args_json: "{\"msg\":\"should be blocked\"}".to_string(),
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
                // Soft steer via Control lane (preempts queued Data!)
                4 => {
                    let _ = mailbox.push_control(SimControl::Steer {
                        thread_id,
                        turn_id,
                        directive: "Focus only on prod-core".to_string(),
                        preemptive: false,
                    });
                }
                // Wall-clock budget tick check
                5 => {
                    clock.advance(2_500);
                    let _ = mailbox.push_data(SimData::RunStep(KernelInput::CheckBudgetWallClock {
                        thread_id,
                        turn_id,
                    }));
                }
                // User Stop / Preemptive Cancel via Control lane
                _ => {
                    let _ = mailbox.push_control(SimControl::Cancel {
                        thread_id,
                        turn_id,
                        reason: "user_stop".to_string(),
                    });
                }
            }
        }

        // Drain Dual-Lane Mailbox (control always preempts data!)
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
            storage.commit_events(&step_out.events).expect("commit");

            // Execute any emitted read-only MCP effects synchronously in sim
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
                        assert!(attempts <= 4, "INV-2 violation: unbounded tool retry loop");
                        match mcp.execute(cid, &srv, &tl, &canary_secret, &mut rng) {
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
                                    storage.commit_events(&o.events).expect("commit");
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
                                    storage.commit_events(&o.events).expect("commit");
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

            // Assert invariants after EVERY step
            assert_invariants(&state, &mcp, &storage, &canary_secret, &outbound_prompts, &persisted_cas_hashes);
        }

        // Crash injection fault: 25% chance of simulated SIGKILL mid-turn!
        if state.threads[&thread_id].active_turn_id.is_some() && rng.next_u64() % 4 == 0 {
            crashes_survived += 1;
            // Drop volatile KernelState completely, rehydrate strictly from SQLite committed log
            let mut recovered = KernelState::new(seed + 10_000 + round as u64, allowed.clone(), true);
            storage.hydrate_kernel(&mut recovered).expect("hydrate");
            let rec = Kernel::step(&mut recovered, KernelInput::CrashRecover, clock.advance(500))
                .expect("crash recover");
            storage.commit_events(&rec.events).expect("commit recovery");
            state = recovered;
            assert!(state.threads[&thread_id].active_turn_id.is_none());
        } else if let Some(active_tid) = state.threads[&thread_id].active_turn_id {
            // Complete the turn (with simulated canary in LLM output to verify scrubber!)
            let raw_resp = format!(
                "Completed turn {round} for seed {seed}. Secret check: {canary_secret} sk-ant-api03-leakattempt123456"
            );
            let scrubbed_resp = scrubber.scrub(&raw_resp);
            let resp_meta = storage
                .put_cas_blob("text/markdown", scrubbed_resp.as_bytes(), clock.advance(40))
                .expect("cas put");
            persisted_cas_hashes.push(resp_meta.hash);

            let finish_input = if rng.next_u64() % 10 == 0 {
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
            storage.commit_events(&out.events).expect("commit");
        }
    }

    // Final exhaustive invariant check including INV-6 full SQLite projection rebuild & replay equivalence!
    assert_invariants(&state, &mcp, &storage, &canary_secret, &outbound_prompts, &persisted_cas_hashes);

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
    let mut fresh_kernel = KernelState::new(999_999, allowed, true);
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
        projection_hash: proj_after,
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
    // INV-1: Zero unapproved W2 external writes
    assert_eq!(
        mcp.external_write_dispatches, 0,
        "INV-1 VIOLATION: external write dispatched in Sprint 1"
    );

    // INV-3: Absolute admitter isolation
    assert_eq!(
        mcp.admitter_requests, 0,
        "INV-3 VIOLATION: admitter touched"
    );

    // INV-4: Budget conservation (spent + reserved <= limit on non-exhausted turns; zero lingering reservations on terminal turns)
    for turn in state.turns.values() {
        let total_tools = turn.usage.tool_calls + turn.usage.reserved_tool_calls;
        assert!(
            total_tools <= turn.budget.max_tool_calls,
            "INV-4 VIOLATION: tool count {total_tools} > {}",
            turn.budget.max_tool_calls
        );
        if turn.state.is_terminal() {
            assert_eq!(
                turn.usage.reserved_tool_calls, 0,
                "INV-4 VIOLATION: leaked reserved tool slot on terminal turn {}",
                turn.turn_id
            );
        }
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
            !txt.contains(canary) && !txt.contains("sk-ant-api03-leakattempt") && !txt.contains("supersecretpayload"),
            "INV-7 VIOLATION: secret leaked into CAS blob {h}"
        );
    }
    let all_events = storage.load_all_events().expect("load events");
    for ev in &all_events {
        let json = serde_json::to_string(ev).unwrap();
        assert!(
            !json.contains(canary) && !json.contains("sk-ant-api03-leakattempt") && !json.contains("supersecretpayload"),
            "INV-7 VIOLATION: secret leaked into SQLite event {}",
            ev.global_seq
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_kernel::{CapabilityGuard, PolicyDecision};
    use meridian_mcp::{McpMuxClient, McpPolicyError};
    use meridian_types::{CapabilityClass, McpConfig, SecurityLayer};

    #[test]
    fn sprint1_1000_seeds() {
        let mut total_events = 0usize;
        let mut total_crashes = 0usize;
        let mut total_violations = 0usize;
        let mut total_reads = 0usize;

        for seed in 1..=1_000u64 {
            let rep = run_seed(seed);
            total_events += rep.events_committed;
            total_crashes += rep.crashes_survived;
            total_violations += rep.security_violations_caught;
            total_reads += rep.read_tools_executed;
        }

        assert!(total_events > 10_000, "expected rich event volume across 1,000 seeds");
        assert!(total_crashes > 100, "expected >= 100 simulated crashes across 1,000 seeds");
        assert!(total_violations > 100, "expected >= 100 caught security violations");
        assert!(total_reads > 500, "expected >= 500 read-only MCP tool dispatches");
    }

    #[test]
    fn replay_equivalence_across_crashes() {
        // Verify deterministic reproducibility: same seed twice produces identical projection hash
        let r1 = run_seed(0xC0FFEE);
        let r2 = run_seed(0xC0FFEE);
        assert_eq!(r1.events_committed, r2.events_committed);
        assert_eq!(r1.projection_hash, r2.projection_hash);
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

        let guard = CapabilityGuard::new(cfg.allowed_servers.clone(), true);
        let l3_kernel =
            guard.check_tool_call("admitter", "get_access_request", CapabilityClass::R2ReadExternal);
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
}
