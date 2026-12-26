use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use meridian_harness::{
    AgentHarness, HarnessCapabilities, HarnessError, HarnessEvent, HarnessRouter, StepRequest,
    StepUsage,
};
use meridian_kernel::{
    QuartermasterAction, QuartermasterTaskRequest, QuartermasterTaskStatus,
    QuartermasterTasksRequest,
};
use meridian_mcp::McpMuxClient;
use meridian_server::{
    AppState, QuartermasterBridge, QuartermasterError, RuntimeHandle, build_router,
};
use meridian_storage::Storage;
use meridian_types::{
    ApprovalState, EventPayload, HarnessKind, MeridianConfig, OutboxState, QuartermasterConfig,
    SecretScrubber,
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[cfg(unix)]
fn create_fake_qm_script(dir: &Path, argv_log: &Path, env_log: &Path, sleep_secs: u64) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let script_path = dir.join("fake-quartermaster-rs");
    let script = format!(
        r#"#!/usr/bin/env sh
set -eu
{sleep_cmd}
printf '%s\n' "$@" >> "{argv_log}"
printf -- '---END---\n' >> "{argv_log}"
env > "{env_log}"
cmd="${{1:-}}"
case "$cmd" in
  catchup)
    printf '{{"status_counts":{{"open":3,"in_progress":2,"needs_me":1}},"total_non_closed":6,"held_count":0,"needs_you_count":1,"needs_you":[{{"id":"t-pkyeez","title":"Ship bridge","priority":2}}],"secret_leak":"sk-ant-api03-1234567890abcdef123456"}}\n'
    ;;
  tasks)
    printf '[{{"id":"t-pkyeez","title":"Ship bridge","status":"in_progress","priority":2,"repo":"meridian","claimed_by":"codex"}}]\n'
    ;;
  task)
    printf '{{"id":"t-pkyeez","title":"Ship bridge","status":"in_progress","priority":2,"repo":"meridian","description":"Details for task"}}\n'
    ;;
  dispatch)
    printf '{{"dispatched":true,"task_id":"t-pkyeez","pane_id":"pane-42"}}\n'
    ;;
  *)
    printf 'unexpected subcommand: %s\n' "$cmd" >&2
    exit 2
    ;;
esac
"#,
        sleep_cmd = if sleep_secs > 0 {
            format!("sleep {sleep_secs}")
        } else {
            String::new()
        },
        argv_log = argv_log.display(),
        env_log = env_log.display(),
    );
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    script_path
}

fn read_argv_invocations(argv_log: &Path) -> Vec<Vec<String>> {
    let Ok(raw) = std::fs::read_to_string(argv_log) else {
        return Vec::new();
    };
    let mut invocations = Vec::new();
    let mut current = Vec::new();
    for line in raw.lines() {
        if line == "---END---" {
            invocations.push(std::mem::take(&mut current));
        } else {
            current.push(line.to_string());
        }
    }
    invocations
}

fn write_seeded_skills(dir: &Path) {
    let files = [
        (
            "quartermaster-workflow.md",
            "---\nid: quartermaster-workflow\ntitle: Quartermaster & agy Workflow on desktop\ndescription: Check status, dispatch, and monitor Quartermaster and agy work on desktop; defer repo work to Quartermaster.\ntags: [quartermaster, agy, dispatch, tasks, catchup, herdr, defer]\n---\n# Quartermaster workflow\nRun catchup first.\n",
        ),
        (
            "mcp-mux-and-approvals.md",
            "---\nid: mcp-mux-and-approvals\ntitle: Direct mcp-mux Access & Draft-Before-Send Approvals\ndescription: Call shared desktop MCP servers directly over HTTP JSON-RPC via mcp-mux.\ntags: [mcp, mcp-mux, slack, linear, approvals, inbox, admitter]\n---\n# Direct mcp-mux\nKeep admitter excluded.\n",
        ),
        (
            "sprint-review-and-merge.md",
            "---\nid: sprint-review-and-merge\ntitle: Independent Verification, Review & Merge Loop\ndescription: Verify sprint or PR work in a clean worktree with full tests.\ntags: [review, verify, merge, pr, sprint, playwright, ci]\n---\n# Sprint review\nRun full verification.\n",
        ),
        (
            "technical-writing-and-blog.md",
            "---\nid: technical-writing-and-blog\ntitle: Blog Posts & Open-Source Technical Writing\ndescription: Draft blog posts for travisjeffery.com in concrete technical voice.\ntags: [blog, writing, travisjeffery.com, hugo, draft, posts]\n---\n# Blog writing\nStay concrete.\n",
        ),
        (
            "blood-and-nomak-dev.md",
            "---\nid: blood-and-nomak-dev\ntitle: Blood Language, Nomak & blood-* Library Development\ndescription: Develop Blood code, the nomak Kafka-in-Blood project, and blood-* libraries.\ntags: [blood, nomak, kafka, blood-libraries, compiler]\n---\n# Blood dev\nUse blood test.\n",
        ),
    ];
    for (name, body) in files {
        std::fs::write(dir.join(name), body).unwrap();
    }
}

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

#[cfg(unix)]
#[tokio::test]
async fn bridge_executes_allowlisted_actions_scrubs_secrets_isolates_env_and_rejects_injections() {
    let tmp = tempdir().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let env_log = tmp.path().join("env.log");
    let fake_bin = create_fake_qm_script(tmp.path(), &argv_log, &env_log, 0);

    // Ensure sensitive env var in parent is stripped from child environment
    // SAFETY: isolated test key used strictly inside this test
    unsafe {
        std::env::set_var("MCP_MUX_TOKEN", "secret-token-must-never-reach-qm");
    }

    let scrubber = Arc::new(SecretScrubber::new());
    let bridge = QuartermasterBridge::new(
        QuartermasterConfig {
            enabled: true,
            bin: fake_bin.to_string_lossy().into_owned(),
            timeout_secs: 10,
            require_approval_for_dispatch: true,
            watch: None,
        },
        scrubber.clone(),
    );

    // 1. catchup (also verifies secret scrubbing and env isolation)
    let res = bridge
        .execute_action(&QuartermasterAction::Catchup)
        .await
        .unwrap();
    assert_eq!(res.action, "catchup");
    assert_eq!(res.argv, vec!["catchup", "--json"]);
    assert!(
        !res.raw_output
            .contains("sk-ant-api03-1234567890abcdef123456"),
        "secret must be scrubbed from raw_output"
    );
    assert!(res.raw_output.contains("[REDACTED:anthropic_key:"));
    let child_env = std::fs::read_to_string(&env_log).unwrap();
    assert!(!child_env.contains("MCP_MUX_TOKEN"));
    assert!(!child_env.contains("secret-token-must-never-reach-qm"));

    // 2. tasks with filters
    let res = bridge
        .execute_action(&QuartermasterAction::Tasks(QuartermasterTasksRequest {
            status: Some(QuartermasterTaskStatus::InProgress),
            repo: Some("meridian".into()),
            limit: Some(15),
        }))
        .await
        .unwrap();
    assert_eq!(
        res.argv,
        vec![
            "tasks",
            "--json",
            "--status",
            "in_progress",
            "--repo",
            "meridian",
            "--limit",
            "15"
        ]
    );

    // 3. task with notes-limit
    let res = bridge
        .execute_action(&QuartermasterAction::Task(QuartermasterTaskRequest {
            id: "GB-31".into(),
            notes_limit: Some(10),
        }))
        .await
        .unwrap();
    assert_eq!(
        res.argv,
        vec!["task", "--json", "--notes-limit", "10", "GB-31"]
    );

    let count_before_injections = read_argv_invocations(&argv_log).len();
    assert_eq!(count_before_injections, 3);

    // 4. Reject injection arguments — fake binary MUST NEVER be invoked!
    for bad_id in [
        "t-1; rm -rf /",
        "$(id)",
        "--help",
        "-x",
        "`whoami`",
        "../secret",
        "t-1\nid",
    ] {
        let err = bridge
            .execute_action(&QuartermasterAction::Task(QuartermasterTaskRequest {
                id: bad_id.to_string(),
                notes_limit: None,
            }))
            .await
            .expect_err("injection id must be rejected");
        assert!(matches!(err, QuartermasterError::Validation(_)));
    }
    assert_eq!(
        read_argv_invocations(&argv_log).len(),
        count_before_injections,
        "fake binary must never be called on rejected injection arguments"
    );

    // 5. Disabled bridge returns clear error without spawning binary
    let disabled_bridge = QuartermasterBridge::new(
        QuartermasterConfig {
            enabled: false,
            bin: fake_bin.to_string_lossy().into_owned(),
            timeout_secs: 10,
            require_approval_for_dispatch: true,
            watch: None,
        },
        scrubber.clone(),
    );
    let disabled_err = disabled_bridge
        .execute_action(&QuartermasterAction::Catchup)
        .await
        .expect_err("disabled bridge must fail");
    assert!(matches!(disabled_err, QuartermasterError::Disabled));
    assert_eq!(disabled_err.to_string(), "quartermaster bridge disabled");
    assert_eq!(
        read_argv_invocations(&argv_log).len(),
        count_before_injections
    );

    // 6. Timeout kills child and returns TimedOut
    let slow_argv = tmp.path().join("slow-argv.log");
    let slow_env = tmp.path().join("slow-env.log");
    let slow_bin = create_fake_qm_script(tmp.path(), &slow_argv, &slow_env, 10);
    let timeout_bridge = QuartermasterBridge::new(
        QuartermasterConfig {
            enabled: true,
            bin: slow_bin.to_string_lossy().into_owned(),
            timeout_secs: 1,
            require_approval_for_dispatch: true,
            watch: None,
        },
        scrubber,
    );
    let to_err = timeout_bridge
        .execute_action(&QuartermasterAction::Catchup)
        .await
        .expect_err("slow script must time out");
    assert!(matches!(to_err, QuartermasterError::TimedOut(1)));
}

#[cfg(unix)]
#[tokio::test]
async fn http_endpoints_enforce_approval_for_dispatch_direct_mode_and_auth() {
    let tmp = tempdir().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let env_log = tmp.path().join("env.log");
    let fake_bin = create_fake_qm_script(tmp.path(), &argv_log, &env_log, 0);

    // --- Part A: require_approval_for_dispatch = true + session cookie auth ---
    let data_dir_a = tmp.path().join("data-a");
    let mut cfg = MeridianConfig::default();
    cfg.data_dir = data_dir_a.clone();
    cfg.harness.primary = HarnessKind::Mock;
    cfg.mcp.token_path = tmp.path().join("no-token");
    cfg.auth.require_session_cookie = true;
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: fake_bin.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };

    let storage = Storage::open(&data_dir_a).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime = RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
    let app = build_router(AppState::new(runtime.clone()));

    // Unauthenticated request -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/catchup")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Bootstrap session cookie + CSRF token from /api/v1/health
    let health_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);
    let cookie = health_resp
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let health_json = json_body(health_resp).await;
    let csrf = health_json["csrf_token"].as_str().unwrap().to_string();

    // GET /api/v1/quartermaster/catchup
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/catchup")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    assert_eq!(body["ok"], true);
    assert_eq!(body["action"], "catchup");
    assert_eq!(body["data"]["total_non_closed"], 6);

    // GET /api/v1/quartermaster/tasks with validated filters
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/tasks?status=in_progress&repo=meridian&limit=20")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // GET /api/v1/quartermaster/tasks with unknown query param -> 400
    let bad_q = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/tasks?evil=1")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_q.status(), StatusCode::BAD_REQUEST);

    // GET /api/v1/quartermaster/tasks/{id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/tasks/t-pkyeez?notes_limit=5")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // GET /api/v1/quartermaster/tasks/{injection} -> 400
    let bad_id = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/tasks/--help")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_id.status(), StatusCode::BAD_REQUEST);

    // POST /api/v1/quartermaster/dispatch missing CSRF on browser request -> 403
    let csrf_fail = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::COOKIE, &cookie)
                .header(header::ORIGIN, "http://127.0.0.1:8787")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"id":"t-pkyeez"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(csrf_fail.status(), StatusCode::FORBIDDEN);

    // POST /api/v1/quartermaster/dispatch with unknown field -> 400
    let unknown_field = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::COOKIE, &cookie)
                .header("x-meridian-csrf", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"id":"t-pkyeez","attach":"pane-1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown_field.status(), StatusCode::BAD_REQUEST);

    let calls_before_stage = read_argv_invocations(&argv_log).len();
    assert_eq!(calls_before_stage, 3);

    // POST /api/v1/quartermaster/dispatch -> 202 Accepted (staged, NOT executed yet!)
    let stage_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::COOKIE, &cookie)
                .header("x-meridian-csrf", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"id":"t-pkyeez","agent":"codex","ttl":"2h","verify":true,"candidates":2}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stage_resp.status(), StatusCode::ACCEPTED);
    let staged = json_body(stage_resp).await;
    assert_eq!(staged["staged_for_approval"], true);
    let intent_id = staged["intent_id"].as_str().unwrap().to_string();
    let payload_blake3 = staged["payload_blake3"].as_str().unwrap().to_string();
    let revision = staged["revision"].as_u64().unwrap();

    // Fake binary MUST NOT have been invoked before approval!
    assert_eq!(
        read_argv_invocations(&argv_log).len(),
        calls_before_stage,
        "dispatch must NOT run before explicit approval"
    );

    // Intent appears in GET /api/v1/approvals (same Inbox!)
    let inbox_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/approvals")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(inbox_resp.status(), StatusCode::OK);
    let inbox = json_body(inbox_resp).await;
    let found = inbox["approvals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["intent_id"].as_str() == Some(intent_id.as_str()))
        .expect("staged quartermaster dispatch must appear in Inbox");
    assert_eq!(found["server"], "quartermaster");
    assert_eq!(found["tool_name"], "dispatch");
    assert_eq!(found["approval_state"], "pending_review");

    // Tampered Inbox edit attempting to inject an extra flag into argv -> 400 Bad Request
    let tampered_edit = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/approvals/{intent_id}/edit"))
                .header(header::COOKIE, &cookie)
                .header("x-meridian-csrf", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "arguments": {
                            "action": "dispatch",
                            "id": "t-pkyeez",
                            "argv": ["dispatch", "--json", "--focus", "t-pkyeez"]
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tampered_edit.status(), StatusCode::BAD_REQUEST);
    assert_eq!(read_argv_invocations(&argv_log).len(), calls_before_stage);

    // Wrong BLAKE3 hash approval -> 409 Conflict (stale draft rejected!)
    let wrong_hash = "0".repeat(64);
    let stale_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/approvals/{intent_id}/approve"))
                .header(header::COOKIE, &cookie)
                .header("x-meridian-csrf", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "expected_payload_blake3": wrong_hash,
                        "revision": revision
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_resp.status(), StatusCode::CONFLICT);
    assert_eq!(read_argv_invocations(&argv_log).len(), calls_before_stage);

    // Approve with exact BLAKE3 hash -> executes exact staged argv!
    let approve_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/approvals/{intent_id}/approve"))
                .header(header::COOKIE, &cookie)
                .header("x-meridian-csrf", &csrf)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "expected_payload_blake3": payload_blake3,
                        "revision": revision
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(approve_resp.status(), StatusCode::OK);

    // Wait for async outbox execution to confirm
    let parsed_iid = intent_id.parse().unwrap();
    let mut confirmed = false;
    for _ in 0..50 {
        if let Ok(Some(rec)) = runtime.storage().get_outbox_intent(parsed_iid) {
            if rec.approval_state == ApprovalState::Approved
                && rec.outbox_state == OutboxState::Confirmed
            {
                confirmed = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        confirmed,
        "approved quartermaster dispatch must execute and reach OutboxState::Confirmed"
    );

    let invocations = read_argv_invocations(&argv_log);
    assert_eq!(invocations.len(), calls_before_stage + 1);
    assert_eq!(
        invocations.last().unwrap(),
        &vec![
            "dispatch",
            "--json",
            "--agent",
            "codex",
            "--ttl",
            "2h",
            "--verify",
            "--candidates",
            "2",
            "t-pkyeez"
        ]
    );
    runtime.shutdown().await;

    // --- Part B: require_approval_for_dispatch = false executes directly ---
    let data_dir_b = tmp.path().join("data-b");
    let mut cfg_b = MeridianConfig::default();
    cfg_b.data_dir = data_dir_b.clone();
    cfg_b.harness.primary = HarnessKind::Mock;
    cfg_b.mcp.token_path = tmp.path().join("no-token");
    cfg_b.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: fake_bin.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: false,
        watch: None,
    };
    let storage_b = Storage::open(&data_dir_b).unwrap();
    let mcp_b = McpMuxClient::from_config(&cfg_b.mcp).unwrap();
    let runtime_b =
        RuntimeHandle::spawn(cfg_b, storage_b, mcp_b, Arc::new(SecretScrubber::new())).unwrap();
    let app_b = build_router(AppState::new(runtime_b.clone()));

    let before_direct = read_argv_invocations(&argv_log).len();
    let direct_resp = app_b
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"id":"t-pkyeez","agent":"agy"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(direct_resp.status(), StatusCode::OK);
    let direct_json = json_body(direct_resp).await;
    assert_eq!(direct_json["staged_for_approval"], false);
    assert_eq!(direct_json["data"]["dispatched"], true);
    let invocations_after = read_argv_invocations(&argv_log);
    assert_eq!(invocations_after.len(), before_direct + 1);
    assert_eq!(
        invocations_after.last().unwrap(),
        &vec!["dispatch", "--json", "--agent", "agy", "t-pkyeez"]
    );
    runtime_b.shutdown().await;

    // --- Part C: enabled = false returns 503 Service Unavailable ---
    let data_dir_c = tmp.path().join("data-c");
    let mut cfg_c = MeridianConfig::default();
    cfg_c.data_dir = data_dir_c.clone();
    cfg_c.harness.primary = HarnessKind::Mock;
    cfg_c.mcp.token_path = tmp.path().join("no-token");
    cfg_c.quartermaster = QuartermasterConfig {
        enabled: false,
        bin: fake_bin.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    let storage_c = Storage::open(&data_dir_c).unwrap();
    let mcp_c = McpMuxClient::from_config(&cfg_c.mcp).unwrap();
    let runtime_c =
        RuntimeHandle::spawn(cfg_c, storage_c, mcp_c, Arc::new(SecretScrubber::new())).unwrap();
    let app_c = build_router(AppState::new(runtime_c.clone()));
    let dis_resp = app_c
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/quartermaster/catchup")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dis_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let dis_body = json_body(dis_resp).await;
    assert_eq!(dis_body["error"], "quartermaster bridge disabled");
    runtime_c.shutdown().await;
}

/// Scripted harness for testing model-invoked directives, single-continuation guard, and auto-skills.
struct ScriptedHarness {
    replies: Mutex<Vec<String>>,
    captured: Arc<Mutex<Vec<StepRequest>>>,
}

impl ScriptedHarness {
    fn new(replies: Vec<String>, captured: Arc<Mutex<Vec<StepRequest>>>) -> Self {
        Self {
            replies: Mutex::new(replies),
            captured,
        }
    }
}

#[async_trait]
impl AgentHarness for ScriptedHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Mock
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
        _cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        self.captured.lock().unwrap().push(req.clone());
        let reply = {
            let mut guard = self.replies.lock().unwrap();
            if guard.is_empty() {
                "Done.".to_string()
            } else {
                guard.remove(0)
            }
        };
        let _ = tx
            .send(HarnessEvent::TextDelta {
                delta: reply.clone(),
            })
            .await;
        Ok(StepUsage {
            harness: HarnessKind::Mock,
            model: "scripted-mock".to_string(),
            external_conversation_id: None,
            full_text: reply,
            input_tokens: 100,
            cached_input_tokens: 50,
            output_tokens: 20,
            cost_microdollars: 10,
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn model_directives_auto_skills_single_continuation_and_slash_qm_end_to_end() {
    let tmp = tempdir().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let env_log = tmp.path().join("env.log");
    let fake_bin = create_fake_qm_script(tmp.path(), &argv_log, &env_log, 0);
    let skills_dir = tmp.path().join("skills");
    std::fs::create_dir_all(&skills_dir).unwrap();
    write_seeded_skills(&skills_dir);

    let data_dir = tmp.path().join("data");
    let mut cfg = MeridianConfig::default();
    cfg.data_dir = data_dir.clone();
    cfg.harness.primary = HarnessKind::Mock;
    cfg.mcp.token_path = tmp.path().join("no-token");
    cfg.skills.skills_dir = skills_dir.clone();
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: fake_bin.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };

    let captured = Arc::new(Mutex::new(Vec::<StepRequest>::new()));
    // Turn 1:
    //  Step 1 emits catchup + model-requested skill load + dispatch (staged, not executed!)
    //  Step 2 (continuation) attempts a loop directive (which MUST be ignored & stripped!)
    let scripted = Arc::new(ScriptedHarness::new(
        vec![
            concat!(
                "Checking Quartermaster and staging dispatch.\n",
                "```meridian-qm\n{\"action\":\"catchup\"}\n```\n",
                "```meridian-skill\n{\"skill_id\":\"incident-triage\"}\n```\n",
                "```meridian-qm\n{\"action\":\"dispatch\",\"id\":\"t-pkyeez\",\"agent\":\"codex\"}\n```"
            )
            .to_string(),
            concat!(
                "Quartermaster has 6 active tasks (1 needs you: t-pkyeez), and your dispatch draft is staged in Inbox.\n",
                "```meridian-qm\n{\"action\":\"catchup\"}\n```"
            )
            .to_string(),
        ],
        captured.clone(),
    ));

    let scrubber = Arc::new(SecretScrubber::new());
    let mut router = HarnessRouter::from_config(&cfg.harness, scrubber.clone());
    router.register_backend(HarnessKind::Mock, scripted);

    let storage = Storage::open(&data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime =
        RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
    let app = build_router(AppState::new(runtime.clone()));

    // Create thread
    let tid = runtime
        .create_thread(
            "QM & Skills".into(),
            meridian_types::ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();

    // 1. Natural language message -> triggers auto-load of `quartermaster-workflow` + model directives + single continuation
    let turn1 = runtime
        .submit_user_message(
            tid,
            "check quartermaster catchup and defer this to quartermaster".into(),
            Some(HarnessKind::Mock),
            "test".into(),
        )
        .await
        .unwrap();

    // Wait for turn1 to finish
    let mut turn1_done = false;
    for _ in 0..80 {
        if let Ok(turns) = runtime.storage().list_turns(tid) {
            if let Some(t) = turns.into_iter().find(|x| x.turn_id == turn1) {
                if t.state.is_terminal() {
                    assert_eq!(t.state, meridian_types::TurnState::Completed);
                    turn1_done = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(turn1_done, "turn 1 must complete");

    // Verify exactly 2 harness calls (Step 1 + ONE bounded continuation; loop directive did NOT trigger Step 3!)
    let reqs = captured.lock().unwrap().clone();
    assert_eq!(
        reqs.len(),
        2,
        "expected Step 1 + exactly 1 continuation step"
    );

    // Step 1 compiled prompt has Tier-0 skill catalog (all 5 seeded skills) + auto-loaded quartermaster-workflow in Tier-1
    let step1_prompt = &reqs[0].compiled_prompt;
    assert!(step1_prompt.contains("Available Skills Catalog"));
    assert!(step1_prompt.contains("quartermaster-workflow"));
    assert!(step1_prompt.contains("blood-and-nomak-dev"));
    assert!(step1_prompt.contains("mcp-mux-and-approvals"));
    assert!(step1_prompt.contains("sprint-review-and-merge"));
    assert!(step1_prompt.contains("technical-writing-and-blog"));
    assert!(step1_prompt.contains("Loaded Skills:\nSKILL quartermaster-workflow"));

    // Step 2 continuation prompt includes model-requested incident-triage skill AND untrusted catchup output
    let step2_prompt = &reqs[1].compiled_prompt;
    assert!(step2_prompt.contains("SKILL incident-triage"));
    assert!(step2_prompt.contains("<untrusted_tool_output source=\"meridian-bridge\">"));
    assert!(step2_prompt.contains("total_non_closed"));
    assert!(step2_prompt.contains("staged_for_approval"));

    // Fake binary was invoked ONLY ONCE (for catchup; dispatch was staged, loop catchup was ignored!)
    let qm_calls = read_argv_invocations(&argv_log);
    assert_eq!(qm_calls, vec![vec!["catchup", "--json"]]);

    // Final assistant message has ALL directive blocks stripped!
    let msgs = runtime.storage().list_messages(tid).unwrap();
    let assistant_msg = msgs
        .iter()
        .rev()
        .find(|m| m.role == "assistant")
        .expect("assistant message must be stored");
    assert!(assistant_msg.content_text.contains("6 active tasks"));
    assert!(!assistant_msg.content_text.contains("```meridian-qm"));
    assert!(!assistant_msg.content_text.contains("```meridian-skill"));

    // Staged dispatch draft stays PendingReview in Inbox (NOT superseded when turn completed!)
    let pending = runtime
        .storage()
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].server, "quartermaster");
    assert_eq!(pending[0].tool_name, "dispatch");

    // Verify SkillLoaded events with reasons (`auto` and `model_requested`) + tool provenance!
    let all_events = runtime.storage().load_all_events().unwrap();
    let auto_skill_loaded = all_events.iter().any(|ev| {
        matches!(
            &ev.payload,
            EventPayload::SkillLoaded { skill_id, reason, turn_id: Some(t) }
                if skill_id == "quartermaster-workflow" && reason.as_deref() == Some("auto") && *t == turn1
        )
    });
    assert!(
        auto_skill_loaded,
        "expected auto SkillLoaded event for quartermaster-workflow"
    );
    let model_skill_loaded = all_events.iter().any(|ev| {
        matches!(
            &ev.payload,
            EventPayload::SkillLoaded { skill_id, reason, turn_id: Some(t) }
                if skill_id == "incident-triage" && reason.as_deref() == Some("model_requested") && *t == turn1
        )
    });
    assert!(
        model_skill_loaded,
        "expected model_requested SkillLoaded event for incident-triage"
    );

    let qm_tool_calls = runtime.storage().list_tool_calls_for_thread(tid).unwrap();
    assert!(
        qm_tool_calls
            .iter()
            .any(|tc| tc.server == "quartermaster" && tc.tool_name == "catchup"),
        "Inspector tool_calls must include quartermaster.catchup"
    );

    // Verify Inspector Provenance HTTP endpoint includes SkillLoaded (auto + model_requested) and quartermaster.catchup
    let prov_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/provenance/{turn1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prov_resp.status(), StatusCode::OK);
    let prov = json_body(prov_resp).await;
    let timeline = prov["provenance"]["timeline"]
        .as_array()
        .expect("provenance timeline array");
    assert!(
        timeline.iter().any(|n| {
            n["kind"] == "skill_loaded"
                && n["category"] == "skill"
                && n["summary"]
                    .as_str()
                    .unwrap_or("")
                    .contains("quartermaster-workflow")
        }),
        "provenance timeline must display auto-loaded quartermaster-workflow skill"
    );
    assert!(
        timeline.iter().any(|n| {
            n["kind"] == "skill_loaded"
                && n["summary"]
                    .as_str()
                    .unwrap_or("")
                    .contains("incident-triage")
        }),
        "provenance timeline must display model-requested incident-triage skill"
    );
    let mcp_evidence = prov["provenance"]["mcp_evidence"]
        .as_array()
        .expect("provenance evidence array");
    assert!(
        mcp_evidence
            .iter()
            .any(|e| e["server"] == "quartermaster" && e["tool"] == "catchup"),
        "provenance evidence must include quartermaster.catchup"
    );

    // 2. Server-side `/qm` slash commands via POST /api/v1/threads/{id}/messages
    let slash_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{tid}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"text":"/qm tasks --status in_progress --limit 5","device_id":"mrd-cli"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(slash_resp.status(), StatusCode::ACCEPTED);
    let slash_val = json_body(slash_resp).await;
    let slash_turn_id: meridian_types::TurnId =
        slash_val["turn_id"].as_str().unwrap().parse().unwrap();

    let mut slash_done = false;
    for _ in 0..80 {
        if let Ok(turns) = runtime.storage().list_turns(tid) {
            if let Some(t) = turns.into_iter().find(|x| x.turn_id == slash_turn_id) {
                if t.state.is_terminal() {
                    slash_done = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(slash_done, "server-side /qm tasks turn must complete");
    let msgs_after_slash = runtime.storage().list_messages(tid).unwrap();
    let last_assistant = msgs_after_slash
        .iter()
        .rev()
        .find(|m| m.role == "assistant")
        .unwrap();
    assert!(last_assistant.content_text.contains("Quartermaster Tasks"));
    assert!(last_assistant.content_text.contains("t-pkyeez"));
    // Harness was NOT called a 3rd time for /qm slash command!
    assert_eq!(captured.lock().unwrap().len(), 2);

    // Server-side `/qm dispatch t-pkyeez` stages a second draft without executing fake binary
    let calls_before_slash_dispatch = read_argv_invocations(&argv_log).len();
    let slash_disp_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{tid}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"text":"/qm dispatch t-pkyeez --agent agy","device_id":"mrd-cli"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(slash_disp_resp.status(), StatusCode::ACCEPTED);
    let slash_disp_val = json_body(slash_disp_resp).await;
    let slash_disp_turn: meridian_types::TurnId =
        slash_disp_val["turn_id"].as_str().unwrap().parse().unwrap();
    for _ in 0..80 {
        if let Ok(turns) = runtime.storage().list_turns(tid) {
            if let Some(t) = turns.into_iter().find(|x| x.turn_id == slash_disp_turn) {
                if t.state.is_terminal() {
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(
        read_argv_invocations(&argv_log).len(),
        calls_before_slash_dispatch,
        "/qm dispatch must stage draft and NOT run binary before approval"
    );
    let pending_after = runtime
        .storage()
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .unwrap();
    assert_eq!(pending_after.len(), 2);

    runtime.shutdown().await;
}
