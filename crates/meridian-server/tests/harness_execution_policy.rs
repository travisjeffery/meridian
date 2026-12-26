use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use meridian_kernel::WorkGraphNodeSpec;
use meridian_mcp::McpMuxClient;
use meridian_server::{AppState, RuntimeHandle, build_router};
use meridian_storage::Storage;
use meridian_types::{
    ApprovalState, BudgetEnvelope, CapabilityMask, HarnessExecutionMode, HarnessKind,
    HarnessPolicyOverride, MeridianConfig, ModelTier, NodeKind, SecretScrubber,
};
use serde_json::{Value, json};
use std::sync::Arc;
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

#[tokio::test]
async fn health_exposes_execution_mode_and_background_override_without_secrets() {
    let tmp = tempdir().unwrap();
    let mut cfg = MeridianConfig::default();
    cfg.data_dir = tmp.path().join("data");
    cfg.mcp.token_path = tmp.path().join("nonexistent-token");
    cfg.harness.execution_mode = HarnessExecutionMode::Liberal;
    cfg.harness.background = Some(HarnessPolicyOverride {
        execution_mode: Some(HarnessExecutionMode::Unsandboxed),
        ..Default::default()
    });
    cfg.harness.roles.insert(
        "critic".into(),
        HarnessPolicyOverride {
            execution_mode: Some(HarnessExecutionMode::Strict),
            ..Default::default()
        },
    );
    assert!(cfg.validate().is_ok());

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let scrubber = Arc::new(SecretScrubber::new());
    let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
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
    assert_eq!(body["status"], "ok");
    assert_eq!(body["execution_mode"], "liberal");
    assert_eq!(body["background_execution_mode"], "unsandboxed");
    assert_eq!(body["role_execution_modes"]["critic"], "strict");

    let serialized = serde_json::to_string(&body).unwrap();
    assert!(!serialized.contains("MCP_MUX_TOKEN"));
    assert!(!serialized.contains("inherit_env"));

    runtime.shutdown().await;
}

#[tokio::test]
async fn unsandboxed_mode_never_bypasses_w2_approvals_or_quartermaster_dispatch_gate() {
    let tmp = tempdir().unwrap();
    let mut cfg = MeridianConfig::default();
    cfg.data_dir = tmp.path().join("data");
    cfg.mcp.token_path = tmp.path().join("nonexistent-token");
    cfg.harness.primary = HarnessKind::Mock;
    cfg.harness.execution_mode = HarnessExecutionMode::Unsandboxed;
    cfg.quartermaster.enabled = true;
    cfg.quartermaster.require_approval_for_dispatch = true;
    assert!(cfg.validate().is_ok());

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let scrubber = Arc::new(SecretScrubber::new());
    let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
    let app = build_router(AppState::new(runtime.clone()));

    // 1. Health reports unsandboxed
    let h_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let h_json = json_body(h_resp).await;
    assert_eq!(h_json["execution_mode"], "unsandboxed");
    assert!(h_json.get("background_execution_mode").is_none());

    // 2. Create a thread and invoke a W2 external MCP write (Slack post) -> MUST stage for approval!
    let thread_id = runtime
        .create_thread(
            "Unsandboxed W2 Guard".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();

    let call_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/mcp/call")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "thread_id": thread_id.to_string(),
                        "server": "slack",
                        "tool": "conversations_add_message",
                        "arguments": { "channel_id": "C123", "text": "hello" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(call_resp.status(), StatusCode::ACCEPTED);
    let call_json = json_body(call_resp).await;
    assert_eq!(call_json["staged_for_approval"], true);

    // 3. Admitter call MUST STILL be forbidden in unsandboxed mode
    let adm_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/mcp/call")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "thread_id": thread_id.to_string(),
                        "server": "admitter",
                        "tool": "request_access",
                        "arguments": {}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(adm_resp.status(), StatusCode::FORBIDDEN);

    // 4. Quartermaster dispatch MUST STILL stage for approval when require_approval_for_dispatch = true
    let qm_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "id": "t-unsandboxed-check",
                        "thread_id": thread_id.to_string()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(qm_resp.status(), StatusCode::ACCEPTED);
    let qm_json = json_body(qm_resp).await;
    assert_eq!(qm_json["staged_for_approval"], true);

    let pending = runtime
        .storage()
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .unwrap();
    assert_eq!(pending.len(), 2);

    runtime.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn background_dag_worker_uses_background_policy_override() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempdir().unwrap();
    let argv_log = tmp.path().join("bg-agy-argv.txt");
    let fake_agy = tmp.path().join("fake-agy.sh");
    std::fs::write(
        &fake_agy,
        format!(
            "#!/usr/bin/env sh\n\
             printf '%s\\n' \"$@\" > \"{}\"\n\
             printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"bg-worker-done\"}}}}\\n'\n",
            argv_log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut cfg = MeridianConfig::default();
    cfg.data_dir = tmp.path().join("data");
    cfg.mcp.token_path = tmp.path().join("nonexistent-token");
    cfg.harness.primary = HarnessKind::Mock;
    cfg.harness.agy_bin = fake_agy.to_string_lossy().into_owned();
    // Interactive chat stays strict, while background DAG workers run unsandboxed!
    cfg.harness.execution_mode = HarnessExecutionMode::Strict;
    cfg.harness.background = Some(HarnessPolicyOverride {
        execution_mode: Some(HarnessExecutionMode::Unsandboxed),
        deny_commands: Some(vec!["terraform destroy".into()]),
        ..Default::default()
    });
    assert!(cfg.validate().is_ok());

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let scrubber = Arc::new(SecretScrubber::new());
    let runtime = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();

    let thread_id = runtime
        .create_thread(
            "BG Policy DAG".into(),
            ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    let turn_id = runtime
        .start_direct_turn(thread_id, "run bg test".into(), "test".into())
        .await
        .unwrap();

    runtime
        .create_work_graph(
            thread_id,
            turn_id,
            vec![WorkGraphNodeSpec {
                key: "bg-agy".into(),
                parent_key: None,
                priority: 1,
                group_id: None,
                speculative: false,
                require_verification: false,
                node_kind: NodeKind::Subagent {
                    harness: HarnessKind::AgyStreamJson,
                    objective: "verify background policy".into(),
                    caps: CapabilityMask::READ_ONLY,
                    model_family: None,
                },
                budget_lease: BudgetEnvelope::default(),
            }],
            vec![],
        )
        .await
        .unwrap();

    // Poll until the background fake_agy writes its argv file (within 5s)
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline && !argv_log.exists() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        argv_log.exists(),
        "background DAG worker must have spawned fake agy"
    );

    let argv_lines: Vec<String> = std::fs::read_to_string(&argv_log)
        .unwrap()
        .lines()
        .map(ToString::to_string)
        .collect();
    assert!(
        !argv_lines.contains(&"--sandbox".to_string()),
        "background worker in unsandboxed override must omit --sandbox, got: {argv_lines:?}"
    );
    assert!(
        !argv_lines
            .iter()
            .any(|a| a.contains("dangerously-skip-permissions")),
        "must never pass --dangerously-skip-permissions"
    );
    let settings_idx = argv_lines
        .iter()
        .position(|a| a == "--settings")
        .expect("--settings must be present");
    let settings: Value = serde_json::from_str(&argv_lines[settings_idx + 1]).unwrap();
    assert_eq!(settings["toolPermission"], "always-proceed");
    let deny: Vec<&str> = settings["permissions"]["deny"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(deny.contains(&"mcp(*)"));
    assert!(deny.contains(&"command(terraform destroy)"));

    runtime.shutdown().await;
}
