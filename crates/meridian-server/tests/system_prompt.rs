use axum::body::Body;
use axum::http::{Request, StatusCode};
use meridian_harness::{
    AgyAcpHarness, AgyStreamJsonHarness, HarnessRouter, MockHarness, PiJsonHarness, PiRpcHarness,
    StepRequest, has_forbidden_cli_flag,
};
use meridian_kernel::{
    ContextBudgetConfig, ContextBuildRequest, MerkleContextBuilder,
    TIER0_IDENTITY_AND_SAFETY_CONTRACT, TIER0_MAX_TOKENS, default_allowed_server_set,
};
use meridian_mcp::McpMuxClient;
use meridian_server::{AppState, RuntimeHandle, build_router};
use meridian_storage::Storage;
use meridian_types::{HarnessKind, MeridianConfig, ModelTier, SecretScrubber};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tower::ServiceExt;

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

async fn wait_for_captured_len(captured: &Arc<Mutex<Vec<StepRequest>>>, target: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if captured.lock().unwrap().len() >= target {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "timed out waiting for {target} captured harness request(s); got {}",
        captured.lock().unwrap().len()
    );
}

#[tokio::test]
async fn health_reports_system_prompt_metadata_never_leaks_body_and_supports_atomic_reload() {
    let tmp = tempdir().unwrap();
    let prompt_file = tmp.path().join("system-prompt.md");
    let secret_marker = "UNIQUE_OPERATOR_SENTINEL_V1_94281";
    std::fs::write(
        &prompt_file,
        format!("## Operator Voice\n{secret_marker}\nReport all times in America/Toronto."),
    )
    .unwrap();

    let mut cfg = MeridianConfig {
        data_dir: tmp.path().join("data"),
        system_prompt_file: Some(prompt_file.clone()),
        ..Default::default()
    };
    cfg.mcp.token_path = tmp.path().join("no-token");
    cfg.skills.skills_dir = tmp.path().join("empty-skills");
    std::fs::create_dir_all(&cfg.skills.skills_dir).unwrap();
    cfg.harness.primary = HarnessKind::Mock;
    assert!(cfg.validate().is_ok());

    let captured = Arc::new(Mutex::new(Vec::<StepRequest>::new()));
    let scrubber = Arc::new(SecretScrubber::new());
    let mut router = HarnessRouter::from_config(&cfg.harness, scrubber.clone());
    router.register_backend(
        HarnessKind::Mock,
        Arc::new(MockHarness::recording(captured.clone())),
    );
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime = RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber)
        .expect("spawn runtime");
    let app = build_router(AppState::new(runtime.clone()));

    // 1. /api/v1/health exposes path, loaded=true, sizes, and blake3 — NEVER prompt text
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let health = json_body(resp).await;
    assert_eq!(health["status"], "ok");
    assert_eq!(
        health["system_prompt_file"].as_str(),
        Some(prompt_file.to_string_lossy().as_ref())
    );
    assert_eq!(health["system_prompt_loaded"], true);
    assert!(health["system_prompt_bytes"].as_u64().unwrap() > 0);
    assert!(health["system_prompt_estimated_tokens"].as_u64().unwrap() > 0);
    let blake3_v1 = health["system_prompt_blake3"].as_str().unwrap().to_string();
    assert_eq!(blake3_v1.len(), 64);

    let health_serialized = serde_json::to_string(&health).unwrap();
    assert!(
        !health_serialized.contains(secret_marker),
        "unauthenticated /api/v1/health must NEVER expose system prompt contents"
    );

    // 2. Run Turn 1 and Turn 2 without changing file -> T0 hash stays invariant and includes V1
    let tid = runtime
        .create_thread(
            "Prompt Test".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    runtime
        .submit_user_message(tid, "first question".into(), None, "test".into())
        .await
        .unwrap();
    wait_for_captured_len(&captured, 1).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    runtime
        .submit_user_message(tid, "second question".into(), None, "test".into())
        .await
        .unwrap();
    wait_for_captured_len(&captured, 2).await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    {
        let reqs = captured.lock().unwrap();
        assert!(reqs[0].compiled_prompt.contains(secret_marker));
        assert!(
            reqs[0]
                .compiled_prompt
                .starts_with(TIER0_IDENTITY_AND_SAFETY_CONTRACT)
        );
        assert!(reqs[1].compiled_prompt.contains(secret_marker));
    }

    // 3. Atomically replace file on disk with V2 -> next turn reloads between turns
    let v2_marker = "UNIQUE_OPERATOR_SENTINEL_V2_77319";
    let tmp_swap = tmp.path().join("system-prompt.md.new");
    std::fs::write(
        &tmp_swap,
        format!("## Operator Voice\n{v2_marker}\nStay crisp."),
    )
    .unwrap();
    std::fs::rename(&tmp_swap, &prompt_file).unwrap();

    runtime
        .submit_user_message(tid, "third question".into(), None, "test".into())
        .await
        .unwrap();
    wait_for_captured_len(&captured, 3).await;

    {
        let reqs = captured.lock().unwrap();
        assert!(reqs[2].compiled_prompt.contains(v2_marker));
        assert!(!reqs[2].compiled_prompt.contains(secret_marker));
        assert!(
            reqs[2]
                .compiled_prompt
                .starts_with(TIER0_IDENTITY_AND_SAFETY_CONTRACT)
        );
    }

    let resp2 = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let health2 = json_body(resp2).await;
    assert_eq!(health2["system_prompt_loaded"], true);
    let blake3_v2 = health2["system_prompt_blake3"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(blake3_v1, blake3_v2);
    assert!(!serde_json::to_string(&health2).unwrap().contains(v2_marker));

    runtime.shutdown().await;
}

#[tokio::test]
async fn runtime_does_not_crash_on_missing_empty_or_over_cap_system_prompt_and_falls_back() {
    let tmp = tempdir().unwrap();
    let empty_skills = tmp.path().join("empty-skills");
    std::fs::create_dir_all(&empty_skills).unwrap();

    let missing_file = tmp.path().join("missing.md");
    let empty_file = tmp.path().join("empty.md");
    std::fs::write(&empty_file, "  \n ").unwrap();
    let over_cap_file = tmp.path().join("over-cap.md");
    std::fs::write(&over_cap_file, "X".repeat(256)).unwrap();

    let cases = [
        ("unset", None, 65_536usize),
        ("missing", Some(missing_file), 65_536usize),
        ("empty", Some(empty_file), 65_536usize),
        ("over_cap", Some(over_cap_file), 64usize),
    ];

    for (label, path, max_bytes) in cases {
        let mut cfg = MeridianConfig {
            data_dir: tmp.path().join(format!("data-{label}")),
            system_prompt_file: path.clone(),
            system_prompt_max_bytes: max_bytes,
            ..Default::default()
        };
        cfg.mcp.token_path = tmp.path().join("no-token");
        cfg.skills.skills_dir = empty_skills.clone();
        cfg.harness.primary = HarnessKind::Mock;
        assert!(cfg.validate().is_ok(), "case {label} config must validate");

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber)
            .unwrap_or_else(|e| panic!("case {label} must not crash runtime: {e}"));
        let app = build_router(AppState::new(runtime.clone()));

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = json_body(resp).await;
        assert_eq!(
            body["system_prompt_loaded"], false,
            "case {label} must report loaded=false"
        );
        assert_eq!(body["system_prompt_bytes"], 0);
        assert_eq!(body["system_prompt_estimated_tokens"], 0);
        if let Some(ref p) = path {
            assert_eq!(
                body["system_prompt_file"].as_str(),
                Some(p.to_string_lossy().as_ref())
            );
        } else {
            assert!(body["system_prompt_file"].is_null());
        }

        runtime.shutdown().await;
    }
}

#[test]
fn compiled_prompt_with_example_system_prompt_passes_agy_and_pi_without_tripping_forbidden_flag() {
    let example_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/system-prompt.example.md");
    let example_text = std::fs::read_to_string(&example_path).expect("read example prompt");
    let allowed = default_allowed_server_set();
    let compiled = MerkleContextBuilder::build_v3(
        &ContextBuildRequest {
            allowed_servers: &allowed,
            operator_instructions: Some(&example_text),
            skill_catalog_block: None,
            pinned_profile_claims: &[],
            mounted_tools: &[],
            mounted_tool_schemas: None,
            loaded_skills: &[],
            loaded_skill_docs: None,
            latest_compaction: None,
            history: &[],
            retrieved_memory_snippets: &[],
            active_work_summary: None,
            steers: &[],
            current_user_message: "Summarize cluster health.",
            now_ms: 1_766_700_000_000,
            budget: ContextBudgetConfig::default(),
        },
        None,
    );

    assert!(compiled.telemetry.tier0_tokens < TIER0_MAX_TOKENS);
    assert!(
        compiled
            .tier0_system
            .starts_with(TIER0_IDENTITY_AND_SAFETY_CONTRACT)
    );
    assert!(compiled.full_prompt.contains("## Autonomy & Approvals"));

    let req = StepRequest {
        thread_id: meridian_types::ThreadId::from_parts(10, 1),
        turn_id: meridian_types::TurnId::from_parts(10, 2),
        tier: ModelTier::T1Balanced,
        system_prompt: "You are Meridian, a local-first personal assistant.".into(),
        compiled_prompt: compiled.full_prompt.clone(),
        resumed_prompt: None,
        user_message: "Summarize cluster health.".into(),
        attachments: vec![],
        external_conversation_id: None,
        model_override: None,
        effort_override: None,
        timeout_secs: 30,
        idle_timeout_secs: None,
        scratch_cwd: PathBuf::from("/tmp"),
        capability_mask: meridian_types::CapabilityMask::READ_ONLY,
    };

    let scrubber = Arc::new(SecretScrubber::new());
    let agy = AgyStreamJsonHarness::new("agy".into(), None, None, scrubber.clone());
    let agy_args = agy.build_args(&req);
    assert!(
        !has_forbidden_cli_flag(&agy_args),
        "compiled prompt with example system prompt must never trip has_forbidden_cli_flag"
    );
    assert!(
        !agy_args
            .iter()
            .any(|a| a.contains("dangerously-skip-permissions")),
        "neither flags nor example prompt should contain the forbidden flag string"
    );
    let print_idx = agy_args.iter().position(|a| a == "--print").unwrap();
    assert!(agy_args[print_idx + 1].contains("## Communication"));

    let acp = AgyAcpHarness::new("agy".into(), scrubber.clone());
    let acp_args = acp.build_args_for_request(&req);
    assert!(!has_forbidden_cli_flag(&acp_args));

    let pi = PiJsonHarness::new("pi".into(), None, None, scrubber);
    let pi_args = pi.build_args(&req);
    assert!(pi_args.contains(&"--no-mcp".to_string()));
    assert!(pi_args.last().unwrap().contains("## Communication"));

    let pi_rpc_cmd = PiRpcHarness::build_prompt_command(&req);
    assert!(
        pi_rpc_cmd["message"]
            .as_str()
            .unwrap()
            .contains("## Communication")
    );
}
