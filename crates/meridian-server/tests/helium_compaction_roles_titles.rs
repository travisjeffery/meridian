use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use meridian_eval::{export_turn_tape, rerun_tape_offline};
use meridian_harness::{
    AgentHarness, HarnessCapabilities, HarnessError, HarnessEvent, HarnessRouter, MockHarness,
    StepRequest, StepUsage,
};
use meridian_kernel::{
    COMPACTION_SECTION_HEADINGS, CRITIC_SYSTEM_PROMPT, EXPLORER_SYSTEM_PROMPT, KernelState,
    PLANNER_SYSTEM_PROMPT, WORKER_SYSTEM_PROMPT, WorkGraphNodeSpec,
};
use meridian_mcp::McpMuxClient;
use meridian_server::{AppState, RuntimeHandle, build_router};
use meridian_storage::Storage;
use meridian_types::{
    BudgetEnvelope, CapabilityMask, CriticVerdict, EventPayload, HarnessExecutionMode, HarnessKind,
    HarnessPolicyOverride, HarnessRole, MeridianConfig, ModelFamily, ModelTier, NodeKind,
    SecretScrubber, ThreadId, ThreadTitleSource, TurnState,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

#[derive(Clone)]
enum FakeBehavior {
    Respond(String),
    Fail(String),
    SleepThenRespond {
        delay: Duration,
        text: String,
    },
    WaitNotifyThenRespond {
        notify: Arc<Notify>,
        text: String,
    },
    ByPrompt {
        compaction_text: String,
        title_text: String,
    },
}

#[derive(Clone)]
struct FakeHeliumHarness {
    kind: HarnessKind,
    behavior: FakeBehavior,
    captured: Arc<Mutex<Vec<StepRequest>>>,
    calls: Arc<AtomicUsize>,
}

impl FakeHeliumHarness {
    fn new(kind: HarnessKind, behavior: FakeBehavior) -> Self {
        Self {
            kind,
            behavior,
            captured: Arc::new(Mutex::new(Vec::new())),
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn captured_requests(&self) -> Vec<StepRequest> {
        self.captured.lock().unwrap().clone()
    }
}

#[async_trait]
impl AgentHarness for FakeHeliumHarness {
    fn kind(&self) -> HarnessKind {
        self.kind
    }

    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            supports_streaming: true,
            supports_conversation_resume: false,
            requires_api_key: false,
            read_only_enforced: true,
        }
    }

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.captured.lock().unwrap().push(req.clone());

        let text = match &self.behavior {
            FakeBehavior::Respond(t) => t.clone(),
            FakeBehavior::Fail(msg) => {
                return Err(HarnessError::ProcessFailed {
                    code: Some(1),
                    stderr: msg.clone(),
                });
            }
            FakeBehavior::SleepThenRespond { delay, text } => {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(HarnessError::Cancelled),
                    _ = tokio::time::sleep(*delay) => text.clone(),
                }
            }
            FakeBehavior::WaitNotifyThenRespond { notify, text } => {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(HarnessError::Cancelled),
                    _ = notify.notified() => text.clone(),
                }
            }
            FakeBehavior::ByPrompt {
                compaction_text,
                title_text,
            } => {
                if req.compiled_prompt.contains("<compacted_span_turns>") {
                    compaction_text.clone()
                } else {
                    title_text.clone()
                }
            }
        };

        let _ = tx
            .send(HarnessEvent::TextDelta {
                delta: text.clone(),
            })
            .await;
        Ok(StepUsage {
            harness: self.kind,
            model: req
                .model_override
                .unwrap_or_else(|| "gemini-helium-medium".to_string()),
            external_conversation_id: None,
            full_text: text,
            input_tokens: 120,
            cached_input_tokens: 0,
            output_tokens: 45,
            cost_microdollars: 10,
        })
    }
}

fn valid_structured_compaction_output() -> String {
    "## 1. User Requests, Corrections & Constraints\n\
     - Investigate auth-proxy TLS failures while keeping lossless CAS recall intact.\n\n\
     ## 2. Exact Identifiers (paths, SHAs, URLs, IDs, ports, config keys)\n\
     - FORENSIC_CAS_TOKEN_98421\n\
     - crates/meridian-kernel/src/compaction.rs\n\
     - 127.0.0.1:8787\n\n\
     ## 3. Completed Work & Verified Outcomes\n\
     - Captured diagnostic turns and stored verbatim payloads in CAS.\n\n\
     ## 4. Open Commitments & Next Steps\n\
     - Verify offline replay determinism via mrd replay-verify."
        .to_string()
}

fn zero_delay_mock_harness() -> Arc<MockHarness> {
    Arc::new(MockHarness::recording(Arc::new(Mutex::new(Vec::new()))))
}

fn test_config(tmp: &tempfile::TempDir) -> MeridianConfig {
    let mut cfg = MeridianConfig {
        data_dir: tmp.path().join("data"),
        ..Default::default()
    };
    cfg.mcp.token_path = tmp.path().join("no-token");
    cfg.harness.primary = HarnessKind::Mock;
    cfg
}

async fn wait_for_turn_completed(runtime: &RuntimeHandle, thread_id: ThreadId) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let turns = runtime.storage().list_turns(thread_id).unwrap();
        if let Some(last) = turns.last()
            && last.state.is_terminal()
        {
            assert_eq!(last.state, TurnState::Completed, "expected completed turn");
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for turn completion on thread {thread_id}");
}

async fn wait_for_thread_title(runtime: &RuntimeHandle, thread_id: ThreadId, expected_title: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Some(th) = runtime
            .storage()
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            && th.title == expected_title
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let current = runtime
        .storage()
        .list_threads(true)
        .unwrap()
        .into_iter()
        .find(|t| t.thread_id == thread_id)
        .map(|t| format!("{} ({:?})", t.title, t.title_source));
    panic!("timed out waiting for thread title '{expected_title}'; current={current:?}");
}

async fn seed_turns_for_compaction(runtime: &RuntimeHandle, thread_id: ThreadId) {
    for idx in 1..=4 {
        let msg = if idx == 1 {
            "Turn 1 forensic capture FORENSIC_CAS_TOKEN_98421 on port 8787 for auth-proxy TLS investigation."
                .to_string()
        } else {
            format!(
                "Turn {idx} diagnostic update: checking crates/meridian-kernel/src/compaction.rs details."
            )
        };
        runtime
            .submit_user_message(thread_id, msg, None, "test".into())
            .await
            .unwrap();
        wait_for_turn_completed(runtime, thread_id).await;
    }
}

#[tokio::test]
async fn helium_compaction_success_retains_all_cas_pointers_and_passes_proactive_model() {
    let tmp = tempdir().unwrap();
    let mut cfg = test_config(&tmp);
    cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
    cfg.harness.agy_effort = Some("xhigh".into());
    cfg.proactive.agy_model = Some("gemini-helium-medium".into());
    cfg.proactive.agy_effort = Some("medium".into());
    cfg.proactive.auto_title_enabled = false;
    cfg.compaction.llm_summary_enabled = true;
    cfg.compaction.llm_timeout_secs = 10;
    assert!(cfg.validate().is_ok());

    let fake_helium = FakeHeliumHarness::new(
        HarnessKind::Mock,
        FakeBehavior::Respond(valid_structured_compaction_output()),
    );
    let scrubber = Arc::new(SecretScrubber::new());
    let mut router =
        HarnessRouter::from_config_with_proactive(&cfg.harness, &cfg.proactive, scrubber.clone());
    router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
    router.register_helium_backend(Arc::new(fake_helium.clone()));

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime = RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber)
        .expect("spawn runtime");

    let thread_id = runtime
        .create_thread(
            "Helium Compaction Test".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    seed_turns_for_compaction(&runtime, thread_id).await;

    let nodes = runtime
        .compact_thread_context(thread_id, true)
        .await
        .expect("compact thread");
    assert_eq!(nodes.len(), 1);
    assert_eq!(fake_helium.call_count(), 1);

    let captured = fake_helium.captured_requests();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0].model_override.as_deref(),
        Some("gemini-helium-medium")
    );
    assert_eq!(captured[0].effort_override.as_deref(), Some("medium"));
    assert_eq!(captured[0].capability_mask, CapabilityMask::READ_ONLY);

    let node = &nodes[0];
    for heading in COMPACTION_SECTION_HEADINGS {
        assert!(
            node.summary_text.contains(&format!("## {heading}")),
            "compaction summary missing required section '{heading}':\n{}",
            node.summary_text
        );
    }
    assert!(node.summary_text.contains("FORENSIC_CAS_TOKEN_98421"));
    assert!(
        !node.pointer_stubs.is_empty(),
        "CAS pointer stubs must be preserved alongside the Helium summary"
    );
    for stub in &node.pointer_stubs {
        assert!(
            node.summary_text.contains(&stub.render_stub_line()),
            "every CAS pointer stub must remain rendered in summary_text"
        );
    }

    // Verify verbatim recall via `meridian.recall_cas` on the earliest compacted turn!
    let first_stub = &node.pointer_stubs[0];
    let (recalled_json, _, _) = runtime
        .atlas()
        .execute_builtin_tool(
            runtime.storage(),
            thread_id,
            "recall_cas",
            &json!({
                "hash": format!("b3_{}", &first_stub.cas_hash.to_hex()[..12]),
                "mode": "grep",
                "query": "FORENSIC_CAS_TOKEN_98421"
            }),
        )
        .expect("recall_cas must succeed");
    assert!(
        recalled_json.contains("FORENSIC_CAS_TOKEN_98421"),
        "verbatim compacted turn must be recallable via meridian.recall_cas"
    );

    runtime.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn helium_compaction_agy_stream_json_cli_passes_strict_flags_and_proactive_model() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempdir().unwrap();
    let argv_log = tmp.path().join("helium-compaction-argv.txt");
    let fake_agy = tmp.path().join("fake-helium-agy.sh");
    let summary_json = serde_json::json!({
        "event": "result",
        "result": {
            "status": "SUCCESS",
            "response": valid_structured_compaction_output()
        }
    })
    .to_string();
    std::fs::write(
        &fake_agy,
        format!(
            "#!/usr/bin/env sh\n\
             printf '%s\\n' \"$@\" > \"{}\"\n\
             printf '%s\\n' '{}'\n",
            argv_log.display(),
            summary_json.replace('\'', "'\\''")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut cfg = test_config(&tmp);
    cfg.harness.agy_bin = fake_agy.to_string_lossy().into_owned();
    // Even if chat/background are unsandboxed, Helium compaction MUST stay strict & sandboxed!
    cfg.harness.execution_mode = HarnessExecutionMode::Unsandboxed;
    cfg.harness.background = Some(HarnessPolicyOverride {
        execution_mode: Some(HarnessExecutionMode::Unsandboxed),
        ..Default::default()
    });
    cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
    cfg.proactive.agy_model = Some("gemini-helium-medium".into());
    cfg.proactive.agy_effort = Some("medium".into());
    cfg.proactive.auto_title_enabled = false;
    cfg.compaction.llm_summary_enabled = true;
    cfg.compaction.llm_timeout_secs = 10;
    assert!(cfg.validate().is_ok());

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let scrubber = Arc::new(SecretScrubber::new());
    let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();

    let thread_id = runtime
        .create_thread(
            "Fake Agy CLI Compaction".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    seed_turns_for_compaction(&runtime, thread_id).await;

    let nodes = runtime
        .compact_thread_context(thread_id, true)
        .await
        .unwrap();
    assert_eq!(nodes.len(), 1);
    for heading in COMPACTION_SECTION_HEADINGS {
        assert!(nodes[0].summary_text.contains(&format!("## {heading}")));
    }

    let argv_lines: Vec<String> = std::fs::read_to_string(&argv_log)
        .unwrap()
        .lines()
        .map(ToString::to_string)
        .collect();
    assert!(argv_lines.contains(&"--sandbox".to_string()));
    assert!(
        !argv_lines
            .iter()
            .any(|a| a.contains("dangerously-skip-permissions"))
    );
    let model_idx = argv_lines.iter().position(|a| a == "--model").unwrap();
    assert_eq!(argv_lines[model_idx + 1], "gemini-helium-medium");
    let effort_idx = argv_lines.iter().position(|a| a == "--effort").unwrap();
    assert_eq!(argv_lines[effort_idx + 1], "medium");
    let settings_idx = argv_lines.iter().position(|a| a == "--settings").unwrap();
    let settings: Value = serde_json::from_str(&argv_lines[settings_idx + 1]).unwrap();
    let deny: Vec<&str> = settings["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(deny.contains(&"mcp(*)"));
    assert!(deny.contains(&"command(*)"));

    runtime.shutdown().await;
}

#[tokio::test]
async fn helium_compaction_fallbacks_on_disabled_timeout_failure_and_malformed() {
    struct Case {
        name: &'static str,
        enabled: bool,
        timeout_secs: u64,
        behavior: FakeBehavior,
        expected_calls: usize,
    }

    let cases = vec![
        Case {
            name: "disabled_config",
            enabled: false,
            timeout_secs: 5,
            behavior: FakeBehavior::Respond(valid_structured_compaction_output()),
            expected_calls: 0,
        },
        Case {
            name: "timeout",
            enabled: true,
            timeout_secs: 1,
            behavior: FakeBehavior::SleepThenRespond {
                delay: Duration::from_secs(10),
                text: valid_structured_compaction_output(),
            },
            expected_calls: 1,
        },
        Case {
            name: "backend_failure",
            enabled: true,
            timeout_secs: 5,
            behavior: FakeBehavior::Fail("upstream 503 unavailable".into()),
            expected_calls: 1,
        },
        Case {
            name: "malformed_output",
            enabled: true,
            timeout_secs: 5,
            behavior: FakeBehavior::Respond(
                "## 1. User Requests, Corrections & Constraints\n- only one section".into(),
            ),
            expected_calls: 1,
        },
    ];

    for case in cases {
        let tmp = tempdir().unwrap();
        let mut cfg = test_config(&tmp);
        cfg.proactive.auto_title_enabled = false;
        cfg.compaction.llm_summary_enabled = case.enabled;
        cfg.compaction.llm_timeout_secs = case.timeout_secs;

        let fake_helium = FakeHeliumHarness::new(HarnessKind::Mock, case.behavior);
        let scrubber = Arc::new(SecretScrubber::new());
        let mut router = HarnessRouter::from_config_with_proactive(
            &cfg.harness,
            &cfg.proactive,
            scrubber.clone(),
        );
        router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
        router.register_helium_backend(Arc::new(fake_helium.clone()));

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();

        let thread_id = runtime
            .create_thread(
                format!("Fallback {}", case.name),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();
        seed_turns_for_compaction(&runtime, thread_id).await;

        let nodes = runtime
            .compact_thread_context(thread_id, true)
            .await
            .unwrap();
        assert_eq!(nodes.len(), 1, "case {} must still compact", case.name);
        assert_eq!(
            fake_helium.call_count(),
            case.expected_calls,
            "case {} unexpected helium call count",
            case.name
        );

        let node = &nodes[0];
        assert!(
            node.summary_text.starts_with("Lossless Compaction Summary"),
            "case {} should produce heuristic summary",
            case.name
        );
        assert!(
            !node
                .summary_text
                .contains("## 1. User Requests, Corrections & Constraints"),
            "case {} must fall back to heuristic summary rather than partial LLM text",
            case.name
        );
        assert!(
            !node.pointer_stubs.is_empty(),
            "case {} must retain all CAS pointer stubs",
            case.name
        );
        for stub in &node.pointer_stubs {
            assert!(node.summary_text.contains(&stub.render_stub_line()));
        }

        runtime.shutdown().await;
    }
}

#[tokio::test]
async fn replay_verify_and_offline_tape_determinism_with_stored_llm_summary_and_auto_title() {
    let tmp = tempdir().unwrap();
    let mut cfg = test_config(&tmp);
    cfg.proactive.agy_model = Some("gemini-helium-medium".into());
    cfg.proactive.agy_effort = Some("medium".into());
    cfg.proactive.auto_title_enabled = true;
    cfg.proactive.auto_title_timeout_secs = 10;
    cfg.compaction.llm_summary_enabled = true;
    cfg.compaction.llm_timeout_secs = 10;

    let fake_helium = FakeHeliumHarness::new(
        HarnessKind::Mock,
        FakeBehavior::ByPrompt {
            compaction_text: valid_structured_compaction_output(),
            title_text: "Investigate Auth Proxy TLS Errors".to_string(),
        },
    );
    let scrubber = Arc::new(SecretScrubber::new());
    let mut router =
        HarnessRouter::from_config_with_proactive(&cfg.harness, &cfg.proactive, scrubber.clone());
    router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
    router.register_helium_backend(Arc::new(fake_helium.clone()));

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime = RuntimeHandle::spawn_with_harness_router(
        cfg.clone(),
        storage.clone(),
        mcp,
        router,
        scrubber,
    )
    .unwrap();

    // Untitled thread -> first turn triggers async Helium auto-title!
    let thread_id = runtime
        .create_thread("".into(), ModelTier::T1Balanced, HarnessKind::Mock)
        .await
        .unwrap();
    seed_turns_for_compaction(&runtime, thread_id).await;
    wait_for_thread_title(&runtime, thread_id, "Investigate Auth Proxy TLS Errors").await;

    // Now compact with Helium 4-section summary!
    let compactions = runtime
        .compact_thread_context(thread_id, true)
        .await
        .unwrap();
    assert_eq!(compactions.len(), 1);
    assert!(
        compactions[0]
            .summary_text
            .contains("## 1. User Requests, Corrections & Constraints")
    );

    let calls_before_replay = fake_helium.call_count();
    assert_eq!(
        calls_before_replay, 2,
        "expected exactly 1 auto-title call + 1 compaction summary call"
    );

    runtime.shutdown().await;

    // 1. Exact `mrd replay-verify` projection rebuild determinism check (zero Helium calls!)
    let reopened = Storage::open(&cfg.data_dir).unwrap();
    let hash_before = reopened.compute_projection_hash().unwrap();
    let replayed_count = reopened.rebuild_projections().unwrap();
    assert!(replayed_count > 0);
    let hash_after = reopened.compute_projection_hash().unwrap();
    assert_eq!(
        hash_before, hash_after,
        "replay-verify projection hash must be bit-identical"
    );

    // Verify stored auto-title and stored LLM compaction summary survived replay verbatim
    let replayed_thread = reopened
        .list_threads(true)
        .unwrap()
        .into_iter()
        .find(|t| t.thread_id == thread_id)
        .unwrap();
    assert_eq!(replayed_thread.title, "Investigate Auth Proxy TLS Errors");
    assert_eq!(replayed_thread.title_source, ThreadTitleSource::AutoHelium);

    let replayed_comp = reopened.list_compaction_nodes(thread_id).unwrap();
    assert_eq!(replayed_comp.len(), 1);
    assert_eq!(replayed_comp[0].summary_text, compactions[0].summary_text);
    assert_eq!(replayed_comp[0].pointer_stubs, compactions[0].pointer_stubs);

    // 2. Pure kernel hydration from WAL
    let mut hydrated = KernelState::with_defaults(0);
    reopened.hydrate_kernel(&mut hydrated).unwrap();
    assert_eq!(
        hydrated.threads[&thread_id].title,
        "Investigate Auth Proxy TLS Errors"
    );
    assert_eq!(
        hydrated.threads[&thread_id].title_source,
        ThreadTitleSource::AutoHelium
    );
    assert_eq!(
        hydrated.compaction_nodes[&thread_id][0].summary_text,
        compactions[0].summary_text
    );

    // 3. Offline ReplayTape export + rerun_tape_offline (zero live MCP or LLM calls!)
    let tape = export_turn_tape(&reopened, &thread_id.to_string(), 9_000).unwrap();
    let report = rerun_tape_offline(&tape).unwrap();
    assert!(report.reproducible);
    assert_eq!(report.live_mcp_calls, 0);

    // Hard guarantee: replay NEVER re-invoked Helium!
    assert_eq!(
        fake_helium.call_count(),
        calls_before_replay,
        "replay must never invoke Helium"
    );
}

#[tokio::test]
async fn dag_role_prompts_cover_explorer_planner_worker_and_strict_read_only_critic() {
    let tmp = tempdir().unwrap();
    let mut cfg = test_config(&tmp);
    cfg.harness.primary = HarnessKind::AgyStreamJson;
    cfg.harness.fallback = HarnessKind::PiJson;
    // Stress-test critic strictness: even when chat & background are unsandboxed, Critic stays strict!
    cfg.harness.execution_mode = HarnessExecutionMode::Unsandboxed;
    cfg.harness.background = Some(HarnessPolicyOverride {
        execution_mode: Some(HarnessExecutionMode::Unsandboxed),
        ..Default::default()
    });
    cfg.proactive.auto_title_enabled = false;
    assert!(cfg.validate().is_ok());

    let scrubber = Arc::new(SecretScrubber::new());
    let mut router =
        HarnessRouter::from_config_with_proactive(&cfg.harness, &cfg.proactive, scrubber.clone());

    // Assert policy-layer invariant BEFORE swapping backends for recording fakes
    assert!(
        router
            .policy_for_role(HarnessRole::Critic)
            .is_strict_read_only(),
        "critic policy must remain strict & read-only even when background is unsandboxed"
    );
    let real_critic_agy = router
        .resolve_for_role(HarnessRole::Critic, Some(HarnessKind::AgyStreamJson))
        .unwrap();
    assert!(real_critic_agy.capabilities().read_only_enforced);
    let real_critic_pi = router
        .resolve_for_role(HarnessRole::Critic, Some(HarnessKind::PiJson))
        .unwrap();
    assert!(real_critic_pi.capabilities().read_only_enforced);

    let agy_fake = FakeHeliumHarness::new(
        HarnessKind::AgyStreamJson,
        FakeBehavior::Respond("completed step output with verified checks".into()),
    );
    let critic_fake = FakeHeliumHarness::new(
        HarnessKind::PiJson,
        FakeBehavior::Respond(
            r#"{"verdict":"pass","merge_verdict":"SAFE TO MERGE","confidence_bps":9400,"notes":"SAFE TO MERGE: verified against diff and tests"}"#
                .into(),
        ),
    );
    router.register_backend(HarnessKind::AgyStreamJson, Arc::new(agy_fake.clone()));
    router.register_backend(HarnessKind::PiJson, Arc::new(critic_fake.clone()));

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime = RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber)
        .expect("spawn runtime");

    let thread_id = runtime
        .create_thread(
            "Role Prompts DAG".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    let turn_id = runtime
        .start_direct_turn(thread_id, "execute role DAG".into(), "test".into())
        .await
        .unwrap();

    let node_budget = BudgetEnvelope {
        max_input_tokens: 50_000,
        max_output_tokens: 8_000,
        max_cost_microdollars: 100_000,
        max_wall_clock_ms: 60_000,
        max_tool_calls: 6,
        max_recursion_depth: 1,
        max_concurrent_workers: 1,
    };

    runtime
        .create_work_graph(
            thread_id,
            turn_id,
            vec![
                WorkGraphNodeSpec {
                    key: "explore".into(),
                    parent_key: None,
                    priority: 10,
                    group_id: None,
                    speculative: false,
                    require_verification: false,
                    node_kind: NodeKind::Subagent {
                        harness: HarnessKind::AgyStreamJson,
                        objective: "EXPLORE_TARGET: inspect compaction.rs".into(),
                        caps: CapabilityMask::READ_ONLY,
                        model_family: Some(ModelFamily::Gemini),
                    },
                    budget_lease: node_budget,
                },
                WorkGraphNodeSpec {
                    key: "plan".into(),
                    parent_key: None,
                    priority: 9,
                    group_id: None,
                    speculative: false,
                    require_verification: false,
                    node_kind: NodeKind::LlmStep {
                        tier: ModelTier::T1Balanced,
                        prompt: "PLAN_TARGET: design compaction rollout".into(),
                        model_family: Some(ModelFamily::Gemini),
                    },
                    budget_lease: node_budget,
                },
                WorkGraphNodeSpec {
                    key: "work".into(),
                    parent_key: None,
                    priority: 8,
                    group_id: None,
                    speculative: false,
                    require_verification: true,
                    node_kind: NodeKind::Subagent {
                        harness: HarnessKind::AgyStreamJson,
                        objective: "WORKER_TARGET: patch compaction fallback".into(),
                        caps: CapabilityMask::WORKER_DEFAULT,
                        model_family: Some(ModelFamily::Gemini),
                    },
                    budget_lease: node_budget,
                },
            ],
            vec![],
        )
        .await
        .unwrap();

    // Wait for all 3 DAG nodes + cross-family critic verdict to complete
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = runtime.work_snapshot().await.unwrap();
        if snap.critic_verdicts.len() == 1 && agy_fake.call_count() >= 3 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for DAG & critic; agy_calls={}, critic_calls={}, verdicts={}",
                agy_fake.call_count(),
                critic_fake.call_count(),
                snap.critic_verdicts.len()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let agy_reqs = agy_fake.captured_requests();
    let exp_req = agy_reqs
        .iter()
        .find(|r| r.user_message.contains("EXPLORE_TARGET"))
        .expect("explorer request captured");
    assert_eq!(exp_req.system_prompt, EXPLORER_SYSTEM_PROMPT);
    assert!(exp_req.compiled_prompt.contains(EXPLORER_SYSTEM_PROMPT));
    assert!(exp_req.capability_mask.is_read_only());

    let plan_req = agy_reqs
        .iter()
        .find(|r| r.user_message.contains("PLAN_TARGET"))
        .expect("planner request captured");
    assert_eq!(plan_req.system_prompt, PLANNER_SYSTEM_PROMPT);
    assert!(plan_req.compiled_prompt.contains(PLANNER_SYSTEM_PROMPT));
    assert!(plan_req.capability_mask.is_read_only());

    let worker_req = agy_reqs
        .iter()
        .find(|r| r.user_message.contains("WORKER_TARGET"))
        .expect("worker request captured");
    assert_eq!(worker_req.system_prompt, WORKER_SYSTEM_PROMPT);
    assert!(worker_req.compiled_prompt.contains(WORKER_SYSTEM_PROMPT));
    assert!(worker_req.capability_mask.allows_w1_local());

    // Critic ran cross-family (Claude via PiJson verifying Gemini worker) with strict READ_ONLY
    let critic_reqs = critic_fake.captured_requests();
    assert_eq!(critic_reqs.len(), 1);
    assert_eq!(critic_reqs[0].system_prompt, CRITIC_SYSTEM_PROMPT);
    assert!(
        critic_reqs[0]
            .compiled_prompt
            .contains(CRITIC_SYSTEM_PROMPT)
    );
    assert!(critic_reqs[0].compiled_prompt.contains("SAFE TO MERGE"));
    assert!(critic_reqs[0].compiled_prompt.contains("NEEDS CHANGES"));
    assert!(critic_reqs[0].compiled_prompt.contains("High|Medium|Low"));
    assert_eq!(critic_reqs[0].capability_mask, CapabilityMask::READ_ONLY);

    let snap = runtime.work_snapshot().await.unwrap();
    assert_eq!(snap.critic_verdicts.len(), 1);
    assert_ne!(
        snap.critic_verdicts[0].generator_family,
        snap.critic_verdicts[0].critic_family
    );
    assert!(matches!(
        snap.critic_verdicts[0].verdict,
        CriticVerdict::Pass { .. }
    ));

    runtime.shutdown().await;
}

#[tokio::test]
async fn helium_auto_title_success_sanitization_fallback_and_manual_rename_preservation() {
    // -------------------------------------------------------------------------
    // 1. Success path + sanitization + SSE `thread_updated` + non-blocking turn
    // -------------------------------------------------------------------------
    {
        let tmp = tempdir().unwrap();
        let mut cfg = test_config(&tmp);
        cfg.proactive.agy_model = Some("gemini-helium-medium".into());
        cfg.proactive.agy_effort = Some("medium".into());
        cfg.proactive.auto_title_enabled = true;
        cfg.proactive.auto_title_timeout_secs = 10;

        let fake_helium = FakeHeliumHarness::new(
            HarnessKind::Mock,
            FakeBehavior::SleepThenRespond {
                delay: Duration::from_millis(120),
                text: "\"**Debug Redis Connection Pool.**\"".into(),
            },
        );
        let scrubber = Arc::new(SecretScrubber::new());
        let mut router = HarnessRouter::from_config_with_proactive(
            &cfg.harness,
            &cfg.proactive,
            scrubber.clone(),
        );
        router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
        router.register_helium_backend(Arc::new(fake_helium.clone()));

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
        let mut sse_rx = runtime.subscribe_stream();

        let thread_id = runtime
            .create_thread("".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        runtime
            .submit_user_message(
                thread_id,
                "Why is our Redis connection pool timing out under load?".into(),
                None,
                "web".into(),
            )
            .await
            .unwrap();

        // Turn completes immediately (non-blocking — does not wait 120ms for Helium!).
        wait_for_turn_completed(&runtime, thread_id).await;

        // Async Helium arrives and updates title cleanly through WAL + SSE!
        wait_for_thread_title(&runtime, thread_id, "Debug Redis Connection Pool").await;
        let updated = runtime
            .storage()
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .unwrap();
        assert_eq!(updated.title_source, ThreadTitleSource::AutoHelium);

        // Confirm ThreadTitleUpdated WAL event was persisted and SSE thread_updated was broadcast
        let events = runtime.storage().load_all_events().unwrap();
        assert!(events.iter().any(|ev| {
            ev.thread_id == Some(thread_id)
                && matches!(
                    &ev.payload,
                    EventPayload::ThreadTitleUpdated { title, source }
                        if title == "Debug Redis Connection Pool"
                            && *source == ThreadTitleSource::AutoHelium
                )
        }));

        let mut saw_thread_updated = false;
        while let Ok(frame) = sse_rx.try_recv() {
            if frame.kind == "thread_updated" && frame.thread_id == Some(thread_id) {
                saw_thread_updated = true;
            }
        }
        assert!(saw_thread_updated, "expected SSE thread_updated frame");

        // Second turn must NOT re-trigger auto-titling
        runtime
            .submit_user_message(thread_id, "Follow-up question".into(), None, "web".into())
            .await
            .unwrap();
        wait_for_turn_completed(&runtime, thread_id).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(fake_helium.call_count(), 1);

        // Thread created with explicit custom title must NEVER invoke auto-titling
        let custom_tid = runtime
            .create_thread(
                "Triage: Explicit Custom Title".into(),
                ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();
        runtime
            .submit_user_message(custom_tid, "Check pod status".into(), None, "web".into())
            .await
            .unwrap();
        wait_for_turn_completed(&runtime, custom_tid).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(fake_helium.call_count(), 1);
        let custom_th = runtime
            .storage()
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == custom_tid)
            .unwrap();
        assert_eq!(custom_th.title, "Triage: Explicit Custom Title");
        assert_eq!(custom_th.title_source, ThreadTitleSource::User);

        runtime.shutdown().await;
    }

    // -------------------------------------------------------------------------
    // 2. Fallback paths: error, timeout, malformed output keep truncated snippet
    // -------------------------------------------------------------------------
    for (name, timeout_secs, behavior) in [
        (
            "error",
            5u64,
            FakeBehavior::Fail("helium unavailable".into()),
        ),
        (
            "timeout",
            1u64,
            FakeBehavior::SleepThenRespond {
                delay: Duration::from_secs(10),
                text: "Never Reached In Time".into(),
            },
        ),
        ("malformed", 5u64, FakeBehavior::Respond("Hi".into())),
    ] {
        let tmp = tempdir().unwrap();
        let mut cfg = test_config(&tmp);
        cfg.proactive.auto_title_enabled = true;
        cfg.proactive.auto_title_timeout_secs = timeout_secs;

        let fake_helium = FakeHeliumHarness::new(HarnessKind::Mock, behavior);
        let scrubber = Arc::new(SecretScrubber::new());
        let mut router = HarnessRouter::from_config_with_proactive(
            &cfg.harness,
            &cfg.proactive,
            scrubber.clone(),
        );
        router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
        router.register_helium_backend(Arc::new(fake_helium.clone()));

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();

        let thread_id = runtime
            .create_thread("".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        let prompt = "Investigate intermittent Kubernetes DNS resolution timeouts on node-4";
        let expected_snippet: String = prompt.chars().take(60).collect();

        runtime
            .submit_user_message(thread_id, prompt.into(), None, "web".into())
            .await
            .unwrap();
        wait_for_turn_completed(&runtime, thread_id).await;

        // Wait long enough for failure/timeout/sanitization rejection to settle
        tokio::time::sleep(Duration::from_millis(if timeout_secs == 1 {
            1200
        } else {
            150
        }))
        .await;

        let th = runtime
            .storage()
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .unwrap();
        assert_eq!(
            th.title, expected_snippet,
            "fallback case {name} must retain truncated fallback snippet"
        );
        assert_eq!(th.title_source, ThreadTitleSource::FallbackSnippet);

        runtime.shutdown().await;
    }

    // -------------------------------------------------------------------------
    // 3. Manual rename via PATCH /api/v1/threads/{id} is NEVER overwritten by late Helium
    // -------------------------------------------------------------------------
    {
        let tmp = tempdir().unwrap();
        let mut cfg = test_config(&tmp);
        cfg.proactive.auto_title_enabled = true;
        cfg.proactive.auto_title_timeout_secs = 10;

        let release = Arc::new(Notify::new());
        let fake_helium = FakeHeliumHarness::new(
            HarnessKind::Mock,
            FakeBehavior::WaitNotifyThenRespond {
                notify: release.clone(),
                text: "Late Helium Overwrite Attempt".into(),
            },
        );
        let scrubber = Arc::new(SecretScrubber::new());
        let mut router = HarnessRouter::from_config_with_proactive(
            &cfg.harness,
            &cfg.proactive,
            scrubber.clone(),
        );
        router.register_backend(HarnessKind::Mock, zero_delay_mock_harness());
        router.register_helium_backend(Arc::new(fake_helium.clone()));

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let thread_id = runtime
            .create_thread("".into(), ModelTier::T1Balanced, HarnessKind::Mock)
            .await
            .unwrap();
        runtime
            .submit_user_message(
                thread_id,
                "Audit Tailscale serve headers on desktop".into(),
                None,
                "web".into(),
            )
            .await
            .unwrap();
        wait_for_turn_completed(&runtime, thread_id).await;

        // Wait until async Helium task has started and is waiting on `release`
        let start_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while fake_helium.call_count() == 0 && tokio::time::Instant::now() < start_deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(fake_helium.call_count(), 1);

        // User manually renames the thread while Helium is still in flight!
        let patch_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PATCH)
                    .uri(format!("/api/v1/threads/{thread_id}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({ "title": "My Manual Ops Title" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_resp.status(), StatusCode::OK);
        let patch_json = json_body(patch_resp).await;
        assert_eq!(patch_json["thread"]["title"], "My Manual Ops Title");
        assert_eq!(patch_json["thread"]["title_source"], "user");

        // Now release the late Helium response -> MUST NOT overwrite user's manual title!
        release.notify_waiters();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let th = runtime
            .storage()
            .list_threads(true)
            .unwrap()
            .into_iter()
            .find(|t| t.thread_id == thread_id)
            .unwrap();
        assert_eq!(th.title, "My Manual Ops Title");
        assert_eq!(th.title_source, ThreadTitleSource::User);

        // PATCH validation: empty title -> 400, unknown thread -> 404
        let bad_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PATCH)
                    .uri(format!("/api/v1/threads/{thread_id}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "title": "   " }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

        let missing_tid = ThreadId::from_parts(999_999, 42);
        let not_found_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::PATCH)
                    .uri(format!("/api/v1/threads/{missing_tid}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "title": "Valid" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(not_found_resp.status(), StatusCode::NOT_FOUND);

        runtime.shutdown().await;
    }
}
