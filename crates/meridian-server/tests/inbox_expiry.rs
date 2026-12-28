use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::Path as AxumPath;
use axum::http::{Method, Request, StatusCode, header};
use axum::routing::post;
use meridian_harness::{
    AgentHarness, HarnessCapabilities, HarnessError, HarnessEvent, HarnessRouter, StepRequest,
    StepUsage,
};
use meridian_mcp::McpMuxClient;
use meridian_server::runtime::NotificationMeta;
use meridian_server::{
    AppState, EvaluateOptions, RuntimeHandle, SourceLookupError, SourceStateAdapter, build_router,
    runtime,
};
use meridian_storage::Storage;
use meridian_types::{
    CapabilityMask, HarnessKind, InboxExpiryConfig, InboxExpiryUndoSuppressionMode, MeridianConfig,
    NotificationUrgency, QuartermasterConfig, SecretScrubber, SourceStateObservation,
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn read_json(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

fn read_lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .map(|s| s.lines().map(String::from).collect())
        .unwrap_or_default()
}

fn read_argv_log(path: &Path) -> Vec<Vec<String>> {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut current = Vec::new();
    for line in raw.lines() {
        if line == "---END---" {
            out.push(std::mem::take(&mut current));
        } else {
            current.push(line.to_string());
        }
    }
    out
}

#[derive(Clone)]
struct RecordingHeliumHarness {
    reply: Arc<Mutex<String>>,
    calls: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<StepRequest>>>,
    delay: Duration,
    fail: Arc<Mutex<bool>>,
}

impl RecordingHeliumHarness {
    fn new(reply: impl Into<String>) -> Self {
        Self {
            reply: Arc::new(Mutex::new(reply.into())),
            calls: Arc::new(AtomicUsize::new(0)),
            requests: Arc::new(Mutex::new(Vec::new())),
            delay: Duration::ZERO,
            fail: Arc::new(Mutex::new(false)),
        }
    }

    fn set_reply(&self, reply: impl Into<String>) {
        *self.reply.lock().unwrap() = reply.into();
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn recorded_requests(&self) -> Vec<StepRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl AgentHarness for RecordingHeliumHarness {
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
        _events_tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(req);
        if !self.delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(self.delay) => {}
                _ = cancel.cancelled() => return Err(HarnessError::Cancelled),
            }
        }
        if *self.fail.lock().unwrap() {
            return Err(HarnessError::Protocol("simulated helium error".into()));
        }
        Ok(StepUsage {
            full_text: self.reply.lock().unwrap().clone(),
            ..Default::default()
        })
    }
}

#[derive(Clone)]
struct MockSourceAdapter {
    kind: &'static str,
    states: Arc<Mutex<HashMap<String, Result<SourceStateObservation, String>>>>,
    calls: Arc<AtomicUsize>,
    delay: Duration,
}

impl MockSourceAdapter {
    fn new(kind: &'static str) -> Self {
        Self {
            kind,
            states: Arc::new(Mutex::new(HashMap::new())),
            calls: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
        }
    }

    fn set_obs(&self, target: &str, obs: SourceStateObservation) {
        self.states
            .lock()
            .unwrap()
            .insert(target.to_string(), Ok(obs));
    }

    fn set_err(&self, target: &str, msg: &str) {
        self.states
            .lock()
            .unwrap()
            .insert(target.to_string(), Err(msg.to_string()));
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl SourceStateAdapter for MockSourceAdapter {
    fn source_kind(&self) -> &'static str {
        self.kind
    }

    async fn fetch_state(
        &self,
        target: &str,
        timeout: Duration,
    ) -> Result<SourceStateObservation, SourceLookupError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() {
            if self.delay > timeout {
                tokio::time::sleep(timeout).await;
                return Err(SourceLookupError::TimedOut(timeout.as_millis() as u64));
            }
            tokio::time::sleep(self.delay).await;
        }
        let guard = self.states.lock().unwrap();
        match guard.get(target) {
            Some(Ok(obs)) => Ok(obs.clone()),
            Some(Err(msg)) => Err(SourceLookupError::Failed(msg.clone())),
            None => Err(SourceLookupError::Failed(format!("missing mock {target}"))),
        }
    }
}

fn base_cfg(dir: &Path) -> MeridianConfig {
    let mut cfg = MeridianConfig {
        data_dir: dir.to_path_buf(),
        ..Default::default()
    };
    cfg.harness.primary = HarnessKind::Mock;
    cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
    cfg.harness.agy_effort = Some("xhigh".into());
    cfg.proactive.agy_model = Some("gemini-helium-medium".into());
    cfg.proactive.agy_effort = Some("medium".into());
    cfg.proactive.decision_options_enabled = false;
    cfg.mcp.token_path = dir.join("no-token");
    cfg.auth.require_csrf = false;
    cfg.auth.require_session_cookie = false;
    cfg.auth.require_webauthn_stepup = false;
    cfg.notifications.enable_dbus = false;
    cfg.notifications.quiet_hours_enabled = false;
    cfg.quartermaster.enabled = false;
    cfg
}

fn spawn_with_helium(
    cfg: MeridianConfig,
    helium: RecordingHeliumHarness,
) -> (RuntimeHandle, axum::Router) {
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let scrubber = Arc::new(SecretScrubber::new());
    let mut router =
        HarnessRouter::from_config_with_proactive(&cfg.harness, &cfg.proactive, scrubber.clone());
    router.register_helium_backend(Arc::new(helium));
    let rt = RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
    let app = build_router(AppState::new(rt.clone()));
    (rt, app)
}

#[cfg(unix)]
fn write_stub_gh_script(dir: &Path, log: &Path, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("stub-gh");
    let script = format!(
        "#!/usr/bin/env sh\nset -eu\nprintf '%s\\n' \"$*\" >> \"{log}\"\n{body}\n",
        log = log.display(),
        body = body,
    );
    std::fs::write(&p, script).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

#[cfg(unix)]
fn write_stub_qm_script(dir: &Path, argv_log: &Path, status_file: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join("stub-qm");
    let script = format!(
        r#"#!/usr/bin/env sh
set -eu
for arg in "$@"; do
  printf '%s\n' "$arg" >> "{argv_log}"
done
printf -- '---END---\n' >> "{argv_log}"
status="$(cat "{status_file}" 2>/dev/null || echo needs_me)"
cmd="${{1:-}}"
case "$cmd" in
  task)
    task_id=""
    for arg in "$@"; do task_id="$arg"; done
    case "$task_id" in
      t-single1)
        printf '{{"id":"t-single1","title":"Review PR #40","status":"%s","notes":[{{"id":1,"seq":1,"actor":"reviewer","body":"STOP: high risk PR\\n- https://github.com/acme/repo/pull/40 @ 1111111111111111111111111111111111111111\\nQUESTION: Disposition acme/repo#40?\\nOPTIONS:\\n1. Approve acme/repo#40 at exact head (1111111111111111111111111111111111111111)\\n2. Skip and close"}}]}}\n' "$status"
        ;;
      t-multi1)
        printf '{{"id":"t-multi1","title":"Review PRs #51 and #52","status":"%s","notes":[{{"id":2,"seq":1,"actor":"reviewer","body":"- https://github.com/acme/repo/pull/51 @ aaaaaaa111111111111111111111111111111111\\n- https://github.com/acme/repo/pull/52 @ bbbbbbb222222222222222222222222222222222\\nQUESTION: Review acme/repo#51 and acme/repo#52?\\nOPTIONS:\\n1. Approve clean PRs\\n2. Skip and close"}}]}}\n' "$status"
        ;;
      t-plain1)
        printf '{{"id":"t-plain1","title":"Confirm rollout window","status":"%s","notes":[{{"id":3,"seq":1,"actor":"worker","body":"QUESTION: Should we roll out tonight?\\nOPTIONS:\\n1. Proceed tonight\\n2. Hold until tomorrow"}}]}}\n' "$status"
        ;;
      *)
        printf '{{"id":"%s","title":"Task %s","status":"%s","notes":[]}}\n' "$task_id" "$task_id" "$status"
        ;;
    esac
    ;;
  decision)
    printf '[]\n'
    ;;
  note)
    printf '{{"ok":true,"seq":2}}\n'
    ;;
  dispatch)
    printf '{{"dispatched":true}}\n'
    ;;
  *)
    exit 2
    ;;
esac
"#,
        argv_log = argv_log.display(),
        status_file = status_file.display(),
    );
    std::fs::write(&p, script).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

async fn spawn_mock_linear_mcp(
    issue_states: Arc<Mutex<HashMap<String, (&'static str, &'static str)>>>,
    called_tools: Arc<Mutex<Vec<(String, String)>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/{server}/mcp",
        post(
            move |AxumPath(server): AxumPath<String>, axum::Json(req): axum::Json<Value>| {
                let states = issue_states.clone();
                let log = called_tools.clone();
                async move {
                    let method = req["method"].as_str().unwrap_or("");
                    if method == "initialize" {
                        return axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
                        }));
                    }
                    if method == "tools/list" {
                        return axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "tools": [
                                    { "name": "get_issue", "description": "Read a Linear issue", "inputSchema": {} },
                                    { "name": "update_issue", "description": "Write a Linear issue", "inputSchema": {} }
                                ]
                            }
                        }));
                    }
                    if method == "tools/call" {
                        let tool = req["params"]["name"].as_str().unwrap_or("").to_string();
                        log.lock().unwrap().push((server.clone(), tool.clone()));
                        let id = req["params"]["arguments"]["id"]
                            .as_str()
                            .or_else(|| req["params"]["arguments"]["query"].as_str())
                            .unwrap_or("");
                        if let Some((st_type, st_name)) = states.lock().unwrap().get(id).copied() {
                            return axum::Json(json!({
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": {
                                    "content": [{
                                        "type": "text",
                                        "text": json!({
                                            "identifier": id,
                                            "title": format!("Issue {id}"),
                                            "state": { "type": st_type, "name": st_name }
                                        }).to_string()
                                    }]
                                }
                            }));
                        }
                        return axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": { "isError": true, "content": [{ "type": "text", "text": "not found" }] }
                        }));
                    }
                    axum::Json(json!({ "jsonrpc": "2.0", "id": 1, "result": {} }))
                }
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[cfg(unix)]
#[tokio::test]
async fn github_pr_merged_closed_approved_head_changed_zero_model_calls_and_no_external_writes() {
    let dir = tempdir().unwrap();
    let gh_log = dir.path().join("gh.log");
    let gh = write_stub_gh_script(
        dir.path(),
        &gh_log,
        r#"
case "$*" in
  *"pulls/10/reviews"*) printf '[]\n' ;;
  *"pulls/10"*) printf 'closed\ttrue\taaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n' ;;
  *"pulls/11/reviews"*) printf '[]\n' ;;
  *"pulls/11"*) printf 'closed\tfalse\tbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n' ;;
  *"pulls/12/reviews"*) printf '[{"user":{"login":"alice"},"state":"APPROVED"}]\n' ;;
  *"pulls/12"*) printf 'open\tfalse\tcccccccccccccccccccccccccccccccccccccccc\n' ;;
  *"pulls/13/reviews"*) printf '[]\n' ;;
  *"pulls/13"*) printf 'open\tfalse\tdddddddddddddddddddddddddddddddddddddddd\n' ;;
  *) exit 1 ;;
esac
"#,
    );

    let mut cfg = base_cfg(dir.path());
    cfg.proactive.decision_options_enabled = true;
    cfg.watches.gh_bin = gh.to_string_lossy().into_owned();
    let helium = RecordingHeliumHarness::new(
        r#"{"options":[{"label":"Re-review new head ddddddd","detail":"Previous review at 1111111 is stale","implies_external_write":false},{"label":"Skip and close","implies_external_write":false}],"recommended":1,"reason":"Re-review before approving new head"}"#,
    );
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    // 1. Merged PR -> auto-clears with reason
    let r_merged = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Review PR #10",
                            "body": "QUESTION: Review https://github.com/travisjeffery/meridian/pull/10?\nOPTIONS:\n1. Approve\n2. Skip"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_merged = r_merged["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Closed PR -> auto-clears with reason
    let r_closed = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Review PR #11",
                            "body": "QUESTION: Review travisjeffery/meridian#11?\nOPTIONS:\n1. Approve\n2. Skip"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_closed = r_closed["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Approved PR (review request) -> auto-clears because inferred resolved_when includes "approved"
    let r_approved = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Approve PR #12",
                            "body": "QUESTION: Approve travisjeffery/meridian#12 @ ccccccc?\nOPTIONS:\n1. Approve\n2. Skip"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_approved = r_approved["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 4. Open PR with changed head -> stays active, disables stale approval, triggers Helium refresh
    let r_changed = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Review PR #13",
                            "body": "QUESTION: Approve travisjeffery/meridian#13 @ 1111111111111111111111111111111111111111?\nOPTIONS:\n1. Approve PR at 1111111\n2. Skip and close"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_changed = r_changed["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    let report = rt.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(report.auto_cleared, 3);
    assert_eq!(report.changed, 1);
    assert_eq!(
        report.model_checks_run, 0,
        "source-state items must never invoke fallback expiry model check"
    );

    // Check active vs auto_cleared lists via GET /api/v1/notifications
    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 1);
    assert_eq!(list["counts"]["auto_cleared"], 3);

    let cleared = list["auto_cleared"].as_array().unwrap();
    assert_eq!(cleared.len(), 3);
    let by_id = |target: &str| {
        cleared
            .iter()
            .find(|n| n["notification_id"].as_str() == Some(target))
            .unwrap()
    };
    assert!(
        by_id(&id_merged)["expiry"]["clear_reason"]
            .as_str()
            .unwrap()
            .contains("already merged")
    );
    assert!(
        by_id(&id_closed)["expiry"]["clear_reason"]
            .as_str()
            .unwrap()
            .contains("already closed")
    );
    assert!(
        by_id(&id_approved)["expiry"]["clear_reason"]
            .as_str()
            .unwrap()
            .contains("already approved")
    );

    // Wait briefly for the async Helium changed-head refresh to populate refreshed options.
    let mut refreshed = false;
    for _ in 0..40 {
        let cur = read_json(
            app.clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/notifications?state=active")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        let card = cur["notifications"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["notification_id"].as_str() == Some(id_changed.as_str()))
            .unwrap();
        assert_eq!(card["expiry"]["outcome"], "changed");
        if card["expiry"]["options_refreshed"] == true {
            refreshed = true;
            assert!(
                card["decision"]["options"][0]["label"]
                    .as_str()
                    .unwrap()
                    .contains("Re-review new head")
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        refreshed,
        "changed head should trigger async Helium option refresh"
    );
    // Helium was called ONLY once (for the changed-head option refresh, never for the 3 resolved PRs)
    assert_eq!(helium.call_count(), 1);

    // Verify every `gh` invocation was strictly read-only `api repos/...` (zero write calls!)
    let gh_calls = read_lines(&gh_log);
    assert!(!gh_calls.is_empty());
    for line in &gh_calls {
        assert!(
            line.starts_with("api repos/"),
            "unexpected non-read-only gh invocation: {line}"
        );
        assert!(
            !line.contains("-X POST") && !line.contains("-X PATCH") && !line.contains("-X DELETE"),
            "write flag found in gh call: {line}"
        );
    }

    rt.shutdown().await;
}

#[tokio::test]
async fn linear_issue_done_and_canceled_via_readonly_mcp_only_no_writes_no_model_calls() {
    let dir = tempdir().unwrap();
    let states = Arc::new(Mutex::new(HashMap::from([
        ("ENG-101".to_string(), ("completed", "Done")),
        ("ENG-102".to_string(), ("canceled", "Canceled")),
        ("ENG-103".to_string(), ("started", "In Progress")),
    ])));
    let called_tools = Arc::new(Mutex::new(Vec::new()));
    let (mcp_url, server_handle) =
        spawn_mock_linear_mcp(states.clone(), called_tools.clone()).await;

    let mut cfg = base_cfg(dir.path());
    cfg.mcp.base_url = mcp_url;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    for (title, body) in [
        (
            "Linear ENG-101",
            "Check https://linear.app/acme/issue/ENG-101/fix-tls",
        ),
        ("Linear ENG-102", "Decision needed on ENG-102"),
        ("Linear ENG-103", "Still working on ENG-103"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({ "title": title, "body": body }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    let report = rt.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(report.auto_cleared, 2);
    assert_eq!(report.model_checks_run, 0);
    assert_eq!(
        helium.call_count(),
        0,
        "Linear checks must use zero model calls"
    );

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 1);
    assert_eq!(list["counts"]["auto_cleared"], 2);
    assert_eq!(list["notifications"][0]["title"], "Linear ENG-103");

    let cleared = list["auto_cleared"].as_array().unwrap();
    let reasons: Vec<String> = cleared
        .iter()
        .map(|c| c["expiry"]["clear_reason"].as_str().unwrap().to_string())
        .collect();
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("ENG-101") && r.contains("Done"))
    );
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("ENG-102") && r.contains("Canceled"))
    );

    // Verify ONLY read-only linear MCP calls happened and NEVER admitter or write tools.
    let calls = called_tools.lock().unwrap().clone();
    assert!(!calls.is_empty());
    for (srv, tool) in &calls {
        assert_eq!(srv, "linear");
        assert!(
            matches!(
                tool.as_str(),
                "get_issue" | "list_issues" | "RetrieveEntities"
            ),
            "unexpected MCP tool call: {srv}.{tool}"
        );
    }

    rt.shutdown().await;
    server_handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn quartermaster_closed_and_not_needs_me_auto_clear_without_external_writes() {
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("qm.argv");
    let status_file = dir.path().join("qm.status");
    std::fs::write(&status_file, "needs_me").unwrap();
    let qm_stub = write_stub_qm_script(dir.path(), &argv_log, &status_file);

    let mut cfg = base_cfg(dir.path());
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: qm_stub.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let t0 = runtime::now_ms();
    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-plain1",
        "Quartermaster task t-plain1 needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-plain1:needs_attention",
        false,
        t0,
        NotificationMeta {
            target_key: Some("quartermaster:t-plain1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-plain1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    // While status == needs_me -> stays active
    let r1 = rt.evaluate_inbox_expiry_once(t0 + 1_000).await;
    assert_eq!(r1.auto_cleared, 0);

    // Change QM status to in_progress (no longer needs_me) and advance past TTL -> auto-clears!
    std::fs::write(&status_file, "in_progress").unwrap();
    let r2 = rt.evaluate_inbox_expiry_once(t0 + 400_000).await;
    assert_eq!(r2.auto_cleared, 1);

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 0);
    assert_eq!(list["counts"]["auto_cleared"], 1);
    let cleared_id = list["auto_cleared"][0]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        list["auto_cleared"][0]["expiry"]["clear_reason"]
            .as_str()
            .unwrap()
            .contains("no longer needs_me")
    );

    // Undo auto-clear -> stays restored while status remains in_progress (no immediate re-clear!)
    let undo_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{cleared_id}/expiry/undo"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(undo_resp.status(), StatusCode::OK);

    // Re-evaluating with same status (in_progress) MUST NOT re-clear!
    let r3 = rt.evaluate_inbox_expiry_once(t0 + 800_000).await;
    assert_eq!(r3.auto_cleared, 0);
    let list_after_undo = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list_after_undo["counts"]["active"], 1);
    assert_eq!(list_after_undo["counts"]["auto_cleared"], 0);

    // Now transition QM task meaningfully to `closed` -> new state transition re-clears!
    std::fs::write(&status_file, "closed").unwrap();
    let r4 = rt.evaluate_inbox_expiry_once(t0 + 1_200_000).await;
    assert_eq!(r4.auto_cleared, 1);
    let list_closed = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list_closed["counts"]["auto_cleared"], 1);
    assert!(
        list_closed["auto_cleared"][0]["expiry"]["clear_reason"]
            .as_str()
            .unwrap()
            .contains("is closed")
    );

    // Verify ZERO write commands were issued to quartermaster-rs!
    let logged = read_argv_log(&argv_log);
    assert!(!logged.is_empty());
    for argv in &logged {
        let sub = argv.first().map(String::as_str).unwrap_or("");
        assert!(
            matches!(sub, "task" | "decision"),
            "unexpected QM command during expiry: {argv:?}"
        );
        assert_ne!(sub, "note");
        assert_ne!(sub, "dispatch");
    }
    assert_eq!(helium.call_count(), 0);

    rt.shutdown().await;
}

#[tokio::test]
async fn deadline_creator_supplied_conditions_and_undo_cooldown_mode() {
    let dir = tempdir().unwrap();
    let mut cfg = base_cfg(dir.path());
    cfg.inbox_expiry.undo_suppression_mode = InboxExpiryUndoSuppressionMode::Cooldown;
    cfg.inbox_expiry.undo_cooldown_secs = 600;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    // Create item with creator-supplied deadline
    let create_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Prep for architecture review",
                        "body": "Review RFC before the 15:00 meeting.",
                        "expires_at": "2026-12-27T15:00:00Z",
                        "expires_reason": "Meeting started at 15:00 UTC"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created = read_json(create_resp).await;
    let nid = created["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        created["notification"]["expiry"]["conditions_source"],
        "explicit"
    );

    let before_ms = meridian_types::parse_rfc3339_to_ms("2026-12-27T14:30:00Z").unwrap();
    let after_ms = meridian_types::parse_rfc3339_to_ms("2026-12-27T15:01:00Z").unwrap();

    // Before deadline -> active
    let r1 = rt.evaluate_inbox_expiry_once(before_ms).await;
    assert_eq!(r1.auto_cleared, 0);

    // After deadline -> auto-cleared with reason, zero model calls
    let r2 = rt.evaluate_inbox_expiry_once(after_ms).await;
    assert_eq!(r2.auto_cleared, 1);
    assert_eq!(helium.call_count(), 0);

    // Undo sets cooldown suppression
    let undo = rt
        .inbox_expiry()
        .undo_auto_clear(&rt, nid.parse().unwrap(), after_ms + 1_000)
        .await
        .unwrap();
    assert!(!undo.auto_cleared);

    // Inside cooldown -> stays active
    let r3 = rt.evaluate_inbox_expiry_once(after_ms + 60_000).await;
    assert_eq!(r3.auto_cleared, 0);

    // Past cooldown (600s) -> auto-clears again
    let r4 = rt.evaluate_inbox_expiry_once(after_ms + 700_000).await;
    assert_eq!(r4.auto_cleared, 1);

    // Reject admitter in creator-supplied conditions!
    let bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Bad",
                        "body": "Try admitter",
                        "validity_conditions": [{
                            "kind": "source_state",
                            "source": "admitter",
                            "target": "req-1",
                            "resolved_when": ["approved"]
                        }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn partial_resolution_drops_finished_ref_and_keeps_card_for_remaining() {
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("qm.argv");
    let status_file = dir.path().join("qm.status");
    std::fs::write(&status_file, "needs_me").unwrap();
    let qm_stub = write_stub_qm_script(dir.path(), &argv_log, &status_file);

    let mut cfg = base_cfg(dir.path());
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: qm_stub.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let gh_mock = MockSourceAdapter::new("github_pr");
    let now = runtime::now_ms();
    gh_mock.set_obs(
        "acme/repo#51",
        SourceStateObservation {
            normalized_state: "merged".into(),
            satisfied_states: vec!["merged".into(), "closed".into()],
            raw_state: Some("closed".into()),
            head_sha: Some("aaaaaaa111111111111111111111111111111111".into()),
            review_decision: None,
            detail: None,
            fetched_at_ms: now,
        },
    );
    gh_mock.set_obs(
        "acme/repo#52",
        SourceStateObservation {
            normalized_state: "open".into(),
            satisfied_states: vec![],
            raw_state: Some("open".into()),
            head_sha: Some("bbbbbbb222222222222222222222222222222222".into()),
            review_decision: Some("REVIEW_REQUIRED".into()),
            detail: None,
            fetched_at_ms: now,
        },
    );
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(gh_mock.clone()));

    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-multi1",
        "Quartermaster task t-multi1 needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-multi1:needs_attention",
        false,
        now,
        NotificationMeta {
            target_key: Some("quartermaster:t-multi1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-multi1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    let r1 = rt.evaluate_inbox_expiry_once(now + 1_000).await;
    assert_eq!(r1.auto_cleared, 0);
    assert_eq!(r1.partially_resolved, 1);

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 1);
    let card = &list["notifications"][0];
    // Finished reference (#51) is dropped from active references and noted in expiry
    let refs = card["decision"]["references"].as_array().unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0]["label"], "acme/repo#52");
    assert_eq!(card["expiry"]["outcome"], "partially_resolved");
    assert_eq!(
        card["expiry"]["dropped_references"][0]["target"],
        "acme/repo#51"
    );
    assert!(
        card["expiry"]["partial_resolution_note"]
            .as_str()
            .unwrap()
            .contains("acme/repo#51")
    );

    // Now finish #52 as well -> entire card auto-clears!
    gh_mock.set_obs(
        "acme/repo#52",
        SourceStateObservation {
            normalized_state: "approved".into(),
            satisfied_states: vec!["approved".into()],
            raw_state: Some("open".into()),
            head_sha: Some("bbbbbbb222222222222222222222222222222222".into()),
            review_decision: Some("APPROVED".into()),
            detail: None,
            fetched_at_ms: now + 400_000,
        },
    );
    let r2 = rt.evaluate_inbox_expiry_once(now + 400_000).await;
    assert_eq!(r2.auto_cleared, 1);

    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn recheck_on_answer_blocks_stale_and_changed_head_and_allows_valid_dispatch() {
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("qm.argv");
    let status_file = dir.path().join("qm.status");
    std::fs::write(&status_file, "needs_me").unwrap();
    let qm_stub = write_stub_qm_script(dir.path(), &argv_log, &status_file);

    let mut cfg = base_cfg(dir.path());
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: qm_stub.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    cfg.inbox_expiry.answer_recheck_max_age_secs = 0; // always fresh on answer
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let gh_mock = MockSourceAdapter::new("github_pr");
    let t0 = runtime::now_ms();
    // Start with PR #40 open at expected head 1111111...
    gh_mock.set_obs(
        "acme/repo#40",
        SourceStateObservation {
            normalized_state: "open".into(),
            satisfied_states: vec![],
            raw_state: Some("open".into()),
            head_sha: Some("1111111111111111111111111111111111111111".into()),
            review_decision: Some("REVIEW_REQUIRED".into()),
            detail: None,
            fetched_at_ms: t0,
        },
    );
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(gh_mock.clone()));

    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-single1",
        "Quartermaster task t-single1 needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-single1:needs_attention",
        false,
        t0,
        NotificationMeta {
            target_key: Some("quartermaster:t-single1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-single1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    let active = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_single = active["notifications"][0]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. Head changes right before user clicks Option 1 (Approve) -> 409 stale, NO note/dispatch!
    gh_mock.set_obs(
        "acme/repo#40",
        SourceStateObservation {
            normalized_state: "open".into(),
            satisfied_states: vec![],
            raw_state: Some("open".into()),
            head_sha: Some("9999999999999999999999999999999999999999".into()),
            review_decision: Some("REVIEW_REQUIRED".into()),
            detail: None,
            fetched_at_ms: t0 + 5_000,
        },
    );
    let resp_changed = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_single}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    let status_changed = resp_changed.status();
    let changed_json = read_json(resp_changed).await;
    assert_eq!(
        status_changed,
        StatusCode::CONFLICT,
        "unexpected response: {changed_json}"
    );
    assert_eq!(changed_json["stale"], true);
    assert_eq!(changed_json["stale_outcome"], "changed");
    assert!(
        changed_json["stale_reason"]
            .as_str()
            .unwrap()
            .contains("head changed")
    );
    // Option 1 must now be disabled on the returned card!
    assert_eq!(
        changed_json["notification"]["decision"]["options"][0]["disabled"],
        true
    );

    // 2. PR merges right before user clicks Option 2 -> 409 stale, auto-cleared, NO note/dispatch!
    gh_mock.set_obs(
        "acme/repo#40",
        SourceStateObservation {
            normalized_state: "merged".into(),
            satisfied_states: vec!["merged".into(), "closed".into()],
            raw_state: Some("closed".into()),
            head_sha: Some("9999999999999999999999999999999999999999".into()),
            review_decision: None,
            detail: None,
            fetched_at_ms: t0 + 10_000,
        },
    );
    let resp_merged = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_single}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"2"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_merged.status(), StatusCode::CONFLICT);
    let merged_json = read_json(resp_merged).await;
    assert_eq!(merged_json["stale"], true);
    assert_eq!(merged_json["stale_outcome"], "resolved");
    assert!(
        merged_json["stale_reason"]
            .as_str()
            .unwrap()
            .contains("already merged")
    );
    assert!(
        merged_json["notification"]["expiry"]["stale_on_answer_reason"]
            .as_str()
            .unwrap()
            .contains("already merged")
    );

    // Zero QM writes (`note` / `dispatch`) happened on stale answers!
    let logged_stale = read_argv_log(&argv_log);
    assert!(
        logged_stale
            .iter()
            .all(|a| !matches!(a.first().map(String::as_str), Some("note" | "dispatch"))),
        "stale answer must never write note or dispatch: {logged_stale:?}"
    );

    // 3. Valid item (`t-plain1` still needs_me) -> answer succeeds and immediately dispatches!
    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-plain1",
        "Quartermaster task t-plain1 needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-plain1:needs_attention",
        false,
        t0 + 20_000,
        NotificationMeta {
            target_key: Some("quartermaster:t-plain1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-plain1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;
    let active2 = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let id_plain = active2["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"] == "t-plain1")
        .unwrap()["notification_id"]
        .as_str()
        .unwrap()
        .to_string();

    let resp_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_plain}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let ok_json = read_json(resp_ok).await;
    assert_eq!(ok_json["delivery_status"], "delivered");

    // Wait briefly for immediate dispatch (PR #22 behavior preserved)
    let mut saw_dispatch = false;
    for _ in 0..40 {
        if read_argv_log(&argv_log)
            .iter()
            .any(|a| a.first().map(String::as_str) == Some("dispatch"))
        {
            saw_dispatch = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        saw_dispatch,
        "valid answer must preserve immediate dispatch"
    );

    rt.shutdown().await;
}

#[tokio::test]
async fn lookup_failure_and_timeout_leave_items_unchanged() {
    let dir = tempdir().unwrap();
    let mut cfg = base_cfg(dir.path());
    cfg.inbox_expiry.lookup_timeout_secs = 1;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    // Failing adapter
    let fail_gh = MockSourceAdapter::new("github_pr");
    fail_gh.set_err("acme/fail#1", "502 upstream error");
    rt.inbox_expiry().registry().register(Arc::new(fail_gh));

    // Timed-out adapter (delay > 1s timeout)
    let mut slow_lin = MockSourceAdapter::new("linear_issue");
    slow_lin.delay = Duration::from_secs(3);
    slow_lin.set_obs(
        "ENG-999",
        SourceStateObservation {
            normalized_state: "done".into(),
            satisfied_states: vec!["done".into()],
            raw_state: Some("Done".into()),
            head_sha: None,
            review_decision: None,
            detail: None,
            fetched_at_ms: runtime::now_ms(),
        },
    );
    rt.inbox_expiry().registry().register(Arc::new(slow_lin));

    for (title, body) in [
        ("Review fail PR", "Review acme/fail#1"),
        ("Linear timeout", "Check ENG-999"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({ "title": title, "body": body }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    let report = rt.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(report.auto_cleared, 0);
    assert_eq!(helium.call_count(), 0);

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 2);
    assert_eq!(list["counts"]["auto_cleared"], 0);

    rt.shutdown().await;
}

#[tokio::test]
async fn model_check_fallback_throttling_changed_context_hourly_cap_uncertain_and_readonly() {
    let dir = tempdir().unwrap();
    let mut cfg = base_cfg(dir.path());
    cfg.inbox_expiry.model_check_min_interval_secs = 3_600; // 1h per item
    cfg.inbox_expiry.model_checks_per_hour = 2; // global cap of 2/hour
    cfg.inbox_expiry.agy_model = Some("gemini-helium-medium".into());
    cfg.inbox_expiry.agy_effort = Some("medium".into());

    let helium = RecordingHeliumHarness::new(r#"{"verdict":"uncertain","reason":"not sure yet"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    // Create 3 prose-only items (no source_state, no deadline) linked to chat threads, plus
    // 1 item WITH a deadline (must NEVER trigger model check).
    let mut prose_ids = Vec::new();
    let mut thread_ids = Vec::new();
    for idx in 1..=3 {
        let tid = rt
            .create_thread(
                format!("Prose thread {idx}"),
                meridian_types::ModelTier::T1Balanced,
                HarnessKind::Mock,
            )
            .await
            .unwrap();
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": format!("Follow up on vendor quote #{idx}"),
                            "body": "Waiting to hear whether finance approved the quote."
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let j = read_json(resp).await;
        let nid = j["notification"]["notification_id"]
            .as_str()
            .unwrap()
            .to_string();
        rt.link_notification_thread(nid.parse().unwrap(), tid)
            .await
            .unwrap();
        prose_ids.push(nid);
        thread_ids.push(tid);
    }

    // Item with a future deadline -> must NEVER invoke model check even if thread changes.
    let dl_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Deadline item",
                        "body": "Meeting prep",
                        "expires_at": "2099-01-01T00:00:00Z"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let dl_id = read_json(dl_resp).await["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    let dl_tid = rt
        .create_thread(
            "Deadline thread".into(),
            meridian_types::ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    rt.link_notification_thread(dl_id.parse().unwrap(), dl_tid)
        .await
        .unwrap();
    rt.append_thread_notice(dl_tid, "Meeting was canceled!".into(), "user".into())
        .await
        .unwrap();

    let t0 = runtime::now_ms() + 10_000;

    // 1. No context change yet on prose items -> 0 model calls! (Deadline item also 0 calls!)
    let r0 = rt.evaluate_inbox_expiry_once(t0).await;
    assert_eq!(r0.model_checks_run, 0);
    assert_eq!(helium.call_count(), 0);

    // 2. Append new thread message to item 1 -> context changed -> model check runs, returns Uncertain -> stays active!
    rt.append_thread_notice(
        thread_ids[0],
        "Finance asked one follow-up question.".into(),
        "user".into(),
    )
    .await
    .unwrap();
    let n0 = rt
        .storage()
        .get_notification(prose_ids[0].parse().unwrap())
        .unwrap()
        .unwrap();
    let step1 = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n0, t0 + 1_000, EvaluateOptions::default())
        .await;
    assert!(step1.model_check_ran);
    assert!(
        !step1.record.auto_cleared,
        "uncertain result must leave item in place"
    );
    assert_eq!(helium.call_count(), 1);
    // Verify strict read-only capability mask + Helium model/effort
    let reqs = helium.recorded_requests();
    assert_eq!(reqs[0].capability_mask, CapabilityMask::READ_ONLY);
    assert_eq!(
        reqs[0].model_override.as_deref(),
        Some("gemini-helium-medium")
    );
    assert_eq!(reqs[0].effort_override.as_deref(), Some("medium"));

    // 3. Re-evaluating immediately with SAME context (even past min interval) -> 0 new calls!
    let step1_same = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n0, t0 + 5_000_000, EvaluateOptions::default())
        .await;
    assert!(!step1_same.model_check_ran);
    assert_eq!(helium.call_count(), 1);

    // 4. Context changes again on item 1 WITHIN min interval (1h) -> throttled (0 calls)!
    rt.append_thread_notice(
        thread_ids[0],
        "Finance approved and signed the quote.".into(),
        "user".into(),
    )
    .await
    .unwrap();
    let step1_throttled = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n0, t0 + 60_000, EvaluateOptions::default())
        .await;
    assert!(!step1_throttled.model_check_ran);
    assert_eq!(helium.call_count(), 1);

    // 5. Context changes on item 2 -> 2nd global call in this hour -> returns Resolved -> auto-clears!
    helium.set_reply(
        r#"{"verdict":"resolved","reason":"Finance approved the vendor quote in thread"}"#,
    );
    rt.append_thread_notice(
        thread_ids[1],
        "Finance approved quote #2 and sent PO.".into(),
        "user".into(),
    )
    .await
    .unwrap();
    let n1 = rt
        .storage()
        .get_notification(prose_ids[1].parse().unwrap())
        .unwrap()
        .unwrap();
    let step2 = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n1, t0 + 120_000, EvaluateOptions::default())
        .await;
    assert!(step2.model_check_ran);
    assert!(step2.record.auto_cleared);
    assert!(
        step2
            .record
            .clear_reason
            .as_deref()
            .unwrap()
            .contains("Finance approved")
    );
    assert_eq!(helium.call_count(), 2);

    // 6. Global hourly cap is 2; context changes on item 3 within same hour -> BLOCKED by global cap!
    rt.append_thread_notice(
        thread_ids[2],
        "Finance approved quote #3 too.".into(),
        "user".into(),
    )
    .await
    .unwrap();
    let n2 = rt
        .storage()
        .get_notification(prose_ids[2].parse().unwrap())
        .unwrap()
        .unwrap();
    let step3_capped = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n2, t0 + 180_000, EvaluateOptions::default())
        .await;
    assert!(
        !step3_capped.model_check_ran,
        "global hourly cap must block 3rd check"
    );
    assert!(!step3_capped.record.auto_cleared);
    assert_eq!(helium.call_count(), 2);

    // 7. After the 1h window rolls over, item 3 CAN run and clear!
    let step3_after = rt
        .inbox_expiry()
        .evaluate_notification(&rt, &n2, t0 + 4_000_000, EvaluateOptions::default())
        .await;
    assert!(step3_after.model_check_ran);
    assert!(step3_after.record.auto_cleared);
    assert_eq!(helium.call_count(), 3);

    rt.shutdown().await;
}

#[tokio::test]
async fn config_defaults_disabling_and_migration_0013_backfill_from_v12_schema() {
    // 1. Config defaults and validation
    let def = InboxExpiryConfig::default();
    assert!(def.enabled);
    assert!(def.model_check_enabled);
    assert_eq!(def.eval_interval_secs, 120);
    assert_eq!(def.source_cache_ttl_secs, 300);
    assert_eq!(def.model_check_min_interval_secs, 14_400);
    assert_eq!(def.model_checks_per_hour, 6);
    assert_eq!(
        def.undo_suppression_mode,
        InboxExpiryUndoSuppressionMode::UntilConditionChange
    );
    def.validate().unwrap();

    // Disabling via config prevents auto-clearing and skips adapter calls
    let dir_off = tempdir().unwrap();
    let mut cfg_off = base_cfg(dir_off.path());
    cfg_off.inbox_expiry.enabled = false;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt_off, app_off) = spawn_with_helium(cfg_off, helium.clone());
    let gh_off = MockSourceAdapter::new("github_pr");
    gh_off.set_obs(
        "acme/off#1",
        SourceStateObservation {
            normalized_state: "merged".into(),
            satisfied_states: vec!["merged".into()],
            raw_state: Some("closed".into()),
            head_sha: None,
            review_decision: None,
            detail: None,
            fetched_at_ms: runtime::now_ms(),
        },
    );
    rt_off
        .inbox_expiry()
        .registry()
        .register(Arc::new(gh_off.clone()));
    let _ = app_off
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Review PR",
                        "body": "Review acme/off#1",
                        "expires_at": "2020-01-01T00:00:00Z"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let rep_off = rt_off.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(rep_off.evaluated, 0);
    assert_eq!(rep_off.auto_cleared, 0);
    assert_eq!(gh_off.call_count(), 0);
    rt_off.shutdown().await;

    // 2. Additive migration from v12 schema -> v13 preserves existing rows & lazily backfills conditions!
    let dir_mig = tempdir().unwrap();
    let db_path = dir_mig.path().join("meridian.db");
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at_ms INTEGER NOT NULL
             ) STRICT;",
        )
        .unwrap();
        let m_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../migrations");
        for (ver, file) in [
            (1, "0001_initial.sql"),
            (2, "0002_sprint2.sql"),
            (3, "0003_sprint3.sql"),
            (4, "0004_sprint4.sql"),
            (5, "0005_watches.sql"),
            (6, "0006_watch_followups.sql"),
            (7, "0007_media_attachments.sql"),
            (8, "0008_notification_triage.sql"),
            (9, "0009_thread_title_source.sql"),
            (10, "0010_decision_inbox.sql"),
            (11, "0011_decision_followups.sql"),
            (12, "0012_turn_reliability.sql"),
        ] {
            let sql = std::fs::read_to_string(m_dir.join(file)).unwrap();
            if ver == 12 {
                conn.execute_batch(
                    "ALTER TABLE turns ADD COLUMN backgrounded INTEGER NOT NULL DEFAULT 0;
                     ALTER TABLE turns ADD COLUMN backgrounded_at_ms INTEGER;
                     ALTER TABLE turns ADD COLUMN worker_pgid INTEGER;",
                )
                .unwrap();
            }
            conn.execute_batch(&sql).unwrap();
            conn.execute(
                "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                params![ver],
            )
            .unwrap();
        }
        // Seed a pre-0013 open notification row referencing a GitHub PR
        conn.execute(
            "INSERT INTO notifications_log
             (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms,
              triage_state, target_key, target_kind, target_id, occurrence_count, last_seen_at, metadata_json)
             VALUES (?1, 'p1_action', 'inline', 'Review legacy PR', 'Please review acme/legacy#77',
                     '/inbox', 'legacy:pr:77', 'delivered', 1700000000000,
                     'open', 'github_pr:acme/legacy#77', 'github_pr', 'acme/legacy#77', 1,
                     '2023-11-14T22:13:20.000Z', '{}')",
            params!["01JH000000000000000000A077"],
        )
        .unwrap();
    }

    // Reopen through Storage -> applies migration 0013 cleanly without modifying existing rows
    let cfg_mig = base_cfg(dir_mig.path());
    let (rt_mig, app_mig) = spawn_with_helium(cfg_mig, helium.clone());

    let conn = Connection::open(&db_path).unwrap();
    let has_v13: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM schema_migrations WHERE version = 13",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_v13, 1);

    // Register mock PR adapter and verify the pre-0013 item gets backfilled inferred conditions & clears!
    let gh_legacy = MockSourceAdapter::new("github_pr");
    gh_legacy.set_obs(
        "acme/legacy#77",
        SourceStateObservation {
            normalized_state: "merged".into(),
            satisfied_states: vec!["merged".into(), "closed".into()],
            raw_state: Some("closed".into()),
            head_sha: None,
            review_decision: None,
            detail: None,
            fetched_at_ms: runtime::now_ms(),
        },
    );
    rt_mig
        .inbox_expiry()
        .registry()
        .register(Arc::new(gh_legacy));

    // GET /notifications lazily backfills inferred conditions on the existing v12 item
    let before_eval = read_json(
        app_mig
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(before_eval["notifications"].as_array().unwrap().len(), 1);
    assert_eq!(
        before_eval["notifications"][0]["expiry"]["conditions"][0]["target"],
        "acme/legacy#77"
    );

    let rep = rt_mig.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(rep.auto_cleared, 1);

    // Emit a new event-logged notification and verify replay determinism (`rebuild_projections`
    // stays bit-identical and preserves operational inbox_expiry_state rows).
    let _ = app_mig
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Replay check",
                        "body": "Ensure replay-verify remains deterministic",
                        "expires_at": "2099-01-01T00:00:00Z"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    // Delete the manually-seeded non-event row before running rebuild_projections so only
    // event-sourced rows exist in notifications_log, while operational inbox_expiry_state stays intact.
    conn.execute(
        "DELETE FROM notifications_log WHERE notification_id = '01JH000000000000000000A077'",
        [],
    )
    .unwrap();
    let hash_before = rt_mig.storage().compute_projection_hash().unwrap();
    let _ = rt_mig.storage().rebuild_projections().unwrap();
    let hash_after = rt_mig.storage().compute_projection_hash().unwrap();
    assert_eq!(hash_before, hash_after);
    assert!(
        rt_mig
            .storage()
            .get_inbox_expiry_state("01JH000000000000000000A077")
            .unwrap()
            .is_some(),
        "operational inbox_expiry_state must survive projection rebuild"
    );

    rt_mig.shutdown().await;
}

#[tokio::test]
async fn malformed_and_failed_model_checks_leave_item_in_place_and_refresh_endpoint_works() {
    let dir = tempdir().unwrap();
    let mut cfg = base_cfg(dir.path());
    cfg.inbox_expiry.model_check_min_interval_secs = 60;
    cfg.inbox_expiry.model_checks_per_hour = 10;

    let helium = RecordingHeliumHarness::new("this is not valid json at all");
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let tid = rt
        .create_thread(
            "Malformed test".into(),
            meridian_types::ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    let created = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Check vendor email",
                            "body": "Waiting on reply about contract terms."
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let nid = created["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    rt.link_notification_thread(nid.parse().unwrap(), tid)
        .await
        .unwrap();
    rt.append_thread_notice(tid, "Vendor replied with draft.".into(), "user".into())
        .await
        .unwrap();

    // 1. Trigger on-demand refresh endpoint -> malformed model output leaves item active
    let ref_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications/expiry/refresh")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "notification_id": nid }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ref_resp.status(), StatusCode::OK);
    let ref_json = read_json(ref_resp).await;
    assert_eq!(ref_json["model_check_ran"], true);
    assert_eq!(ref_json["notification"]["expiry"]["auto_cleared"], false);

    // 2. Simulate Helium error on a second item -> leaves item active
    *helium.fail.lock().unwrap() = true;
    let created2 = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": "Check contract addendum",
                            "body": "Waiting on legal confirmation."
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let nid2 = created2["notification"]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    let tid2 = rt
        .create_thread(
            "Error test".into(),
            meridian_types::ModelTier::T1Balanced,
            HarnessKind::Mock,
        )
        .await
        .unwrap();
    rt.link_notification_thread(nid2.parse().unwrap(), tid2)
        .await
        .unwrap();
    rt.append_thread_notice(tid2, "Legal signed off.".into(), "user".into())
        .await
        .unwrap();

    let batch_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/notifications/expiry/refresh")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), StatusCode::OK);
    let batch_json = read_json(batch_resp).await;
    assert_eq!(batch_json["report"]["auto_cleared"], 0);
    assert_eq!(batch_json["counts"]["active"], 2);

    rt.shutdown().await;
}

/// Live mcp-mux Linear server shape: no `get_issue`; `ListIssues` rejects `query`;
/// `RetrieveEntities` takes `entities: [{type, id}]` and returns YAML text plus
/// `structuredContent.entities[]` with a `status` name.
async fn spawn_live_shape_linear_mcp(
    issue_status: Arc<Mutex<HashMap<String, &'static str>>>,
    called_tools: Arc<Mutex<Vec<(String, String)>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/{server}/mcp",
        post(
            move |AxumPath(server): AxumPath<String>, axum::Json(req): axum::Json<Value>| {
                let states = issue_status.clone();
                let log = called_tools.clone();
                async move {
                    let method = req["method"].as_str().unwrap_or("");
                    if method == "initialize" {
                        return axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
                        }));
                    }
                    if method == "tools/list" {
                        return axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "tools": [
                                    { "name": "ListIssues", "inputSchema": {}, "annotations": { "readOnlyHint": true } },
                                    { "name": "RetrieveEntities", "inputSchema": {}, "annotations": { "readOnlyHint": true } },
                                    { "name": "UpdateIssue", "inputSchema": {} }
                                ]
                            }
                        }));
                    }
                    if method == "tools/call" {
                        let tool = req["params"]["name"].as_str().unwrap_or("").to_string();
                        log.lock().unwrap().push((server.clone(), tool.clone()));
                        if tool != "RetrieveEntities" {
                            return axum::Json(json!({
                                "jsonrpc": "2.0", "id": 1,
                                "result": { "isError": true, "content": [{ "type": "text", "text": "Input validation error: Unrecognized key" }] }
                            }));
                        }
                        let id = req["params"]["arguments"]["entities"][0]["id"]
                            .as_str()
                            .unwrap_or("")
                            .to_string();
                        let status = states.lock().unwrap().get(&id).copied();
                        let entities = match status {
                            Some(st) => json!([{ "type": "Issue", "identifier": id, "status": st, "title": format!("Issue {id}") }]),
                            None => json!([]),
                        };
                        let yaml = match status {
                            Some(st) => format!("entities:\n -\n  identifier: {id}\n  status: {st}\n"),
                            None => "entities: []\n".to_string(),
                        };
                        return axum::Json(json!({
                            "jsonrpc": "2.0", "id": 1,
                            "result": {
                                "content": [{ "type": "text", "text": yaml }],
                                "structuredContent": { "entities": entities }
                            }
                        }));
                    }
                    axum::Json(json!({ "jsonrpc": "2.0", "id": 1, "result": {} }))
                }
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), handle)
}

#[cfg(unix)]
#[tokio::test]
async fn linear_lookup_works_against_live_mcp_mux_retrieve_entities_shape() {
    let dir = tempdir().unwrap();
    let states = Arc::new(Mutex::new(HashMap::from([
        ("ENG-201".to_string(), "Done"),
        ("ENG-202".to_string(), "Canceled"),
        ("ENG-203".to_string(), "In Review"),
    ])));
    let called_tools = Arc::new(Mutex::new(Vec::new()));
    let (mcp_url, server_handle) =
        spawn_live_shape_linear_mcp(states.clone(), called_tools.clone()).await;

    let mut cfg = base_cfg(dir.path());
    cfg.mcp.base_url = mcp_url;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    for (title, body) in [
        ("Linear ENG-201", "Decision needed on ENG-201"),
        ("Linear ENG-202", "Decision needed on ENG-202"),
        ("Linear ENG-203", "Decision needed on ENG-203"),
        ("Linear ENG-204", "Decision needed on ENG-204"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/notifications")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({ "title": title, "body": body }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    let report = rt.evaluate_inbox_expiry_once(runtime::now_ms()).await;
    assert_eq!(
        report.auto_cleared, 2,
        "Done and Canceled Linear issues clear"
    );
    assert_eq!(report.model_checks_run, 0);

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        list["counts"]["active"], 2,
        "In Review and missing issues stay"
    );
    assert_eq!(list["counts"]["auto_cleared"], 2);

    let calls = called_tools.lock().unwrap().clone();
    assert!(!calls.is_empty());
    for (srv, tool) in &calls {
        assert_eq!(srv, "linear");
        assert_eq!(
            tool, "RetrieveEntities",
            "unexpected MCP tool call: {srv}.{tool}"
        );
    }

    rt.shutdown().await;
    server_handle.abort();
}

#[tokio::test]
async fn persisted_inferred_conditions_are_recomputed_for_pr_review_with_incidental_linear_key() {
    let dir = tempdir().unwrap();
    let cfg = base_cfg(dir.path());
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let gh_mock = MockSourceAdapter::new("github_pr");
    let now = runtime::now_ms();
    for slug in ["Oscilar/backend#19551", "Oscilar/backend#19529"] {
        gh_mock.set_obs(
            slug,
            SourceStateObservation {
                normalized_state: "approved".into(),
                satisfied_states: vec!["approved".into()],
                raw_state: Some("open".into()),
                head_sha: None,
                review_decision: Some("APPROVED".into()),
                fetched_at_ms: now,
                detail: None,
            },
        );
    }
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(gh_mock.clone()));
    let linear_mock = MockSourceAdapter::new("linear_issue");
    linear_mock.set_obs(
        "INF-2559",
        SourceStateObservation {
            normalized_state: "in_review".into(),
            satisfied_states: vec![],
            raw_state: Some("In Review".into()),
            head_sha: None,
            review_decision: None,
            fetched_at_ms: now,
            detail: None,
        },
    );
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(linear_mock.clone()));

    let card: meridian_types::DecisionCardPayload = serde_json::from_value(json!({
        "question": "How should we disposition backend#19551 and backend#19529?",
        "context_title": "PR review escalation (#team-infra-internal): backend#19551, backend#19529",
        "references": [
            {"label": "Oscilar/backend#19551", "url": "https://github.com/Oscilar/backend/pull/19551"},
            {"label": "Oscilar/backend#19529", "url": "https://github.com/Oscilar/backend/pull/19529"}
        ],
        "options": [
            {"id": "1", "number": 1, "label": "Approve listed clean high-risk PR(s) at exact head", "full_text": "Approve listed clean high-risk PR(s) at exact head", "recommended": false, "implies_external_write": true},
            {"id": "3", "number": 3, "label": "Skip and close", "full_text": "Skip and close", "recommended": true, "implies_external_write": false}
        ],
        "details": "1. Oscilar/backend#19551 — https://github.com/Oscilar/backend/pull/19551\n   - Title: INF-2559: give each flagged DSA customer's Feldera namespace a KMS key of its own\n2. Oscilar/backend#19529 — https://github.com/Oscilar/backend/pull/19529\n  Reason: verify #19528 was applied before merge.",
        "delivery_mode": "qm_task_note",
        "delivery_effect": "Records your answer",
        "delivery_target": "t-review9",
        "content_hash": "cardhash1",
        "deriving_options": false
    }))
    .unwrap();
    rt.storage()
        .upsert_decision_context_cache("quartermaster:t-review9", "quartermaster", &card, now, now)
        .unwrap();

    rt
        .emit_notification_with_meta(
            NotificationUrgency::P1Action,
            "watch:catchup",
            "Needs Attention: t-review9",
            "Quartermaster task t-review9 (PR review escalation (#team-infra-internal): backend#19551, backend#19529) needs your attention",
            Some("/inbox".into()),
            "watch:quartermaster:t-review9:needs_attention",
            false,
            now,
            NotificationMeta {
                target_key: Some("quartermaster:t-review9".into()),
                target_kind: Some("quartermaster".into()),
                target_id: Some("t-review9".into()),
                watch_id: None,
                metadata_json: Some(r#"{"state_key":"needs_attention","target_title":"PR review escalation (#team-infra-internal): backend#19551, backend#19529"}"#.into()),
                initial_triage_state: None,
                validity_conditions: None,
            },
        )
        .await;
    let nid: String = {
        let conn = Connection::open(dir.path().join("meridian.db")).unwrap();
        conn.query_row(
            "SELECT notification_id FROM notifications_log WHERE dedup_key = 'watch:quartermaster:t-review9:needs_attention'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };

    // Simulate a row persisted by the previous inference rule: the incidental Linear key
    // INF-2559 was stored as a reference condition, leaving the item partially resolved.
    let old_conditions = json!([
        {"id":"inferred:quartermaster_task:t-review9","role":"item_owner","origin":"inferred","kind":"source_state","source":"quartermaster_task","target":"t-review9","resolved_when":["closed","not_needs_me"],"label":"t-review9"},
        {"id":"inferred:github_pr:Oscilar/backend#19551","role":"reference","origin":"inferred","kind":"source_state","source":"github_pr","target":"Oscilar/backend#19551","resolved_when":["merged","closed","approved"],"label":"Oscilar/backend#19551"},
        {"id":"inferred:github_pr:Oscilar/backend#19529","role":"reference","origin":"inferred","kind":"source_state","source":"github_pr","target":"Oscilar/backend#19529","resolved_when":["merged","closed","approved"],"label":"Oscilar/backend#19529"},
        {"id":"inferred:linear_issue:INF-2559","role":"reference","origin":"inferred","kind":"source_state","source":"linear_issue","target":"INF-2559","resolved_when":["done","canceled"],"label":"INF-2559"}
    ]);
    {
        let conn = Connection::open(dir.path().join("meridian.db")).unwrap();
        conn.execute(
            "INSERT INTO inbox_expiry_state (notification_id, conditions_json, conditions_source, inferred_from_hash, outcome, evaluations_json, auto_cleared, dropped_references_json, changed_sources_json, updated_at_ms)
             VALUES (?1, ?2, 'inferred', 'legacyhash000000', 'partially_resolved', '[]', 0, '[]', '[]', ?3)
             ON CONFLICT(notification_id) DO UPDATE SET conditions_json = excluded.conditions_json, conditions_source = 'inferred', inferred_from_hash = 'legacyhash000000'",
            params![nid, old_conditions.to_string(), now],
        )
        .unwrap();
    }

    let report = rt.evaluate_inbox_expiry_once(now + 1_000).await;
    assert_eq!(
        report.auto_cleared, 1,
        "recomputed conditions should clear the review escalation"
    );
    let row = rt.storage().get_inbox_expiry_state(&nid).unwrap().unwrap();
    let stored = serde_json::to_value(&row.conditions).unwrap().to_string();
    assert!(
        !stored.contains("INF-2559"),
        "incidental Linear condition must be dropped: {stored}"
    );
    assert!(row.auto_cleared);

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list["counts"]["active"], 0);
    assert_eq!(helium.call_count(), 0);

    rt.shutdown().await;
}

#[tokio::test]
async fn failed_followup_cards_expire_retry_rechecks_and_undo_restores_without_reclear() {
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("qm.argv");
    let status_file = dir.path().join("qm.status");
    std::fs::write(&status_file, "needs_me").unwrap();
    let qm_stub = write_stub_qm_script(dir.path(), &argv_log, &status_file);

    let mut cfg = base_cfg(dir.path());
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: qm_stub.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    cfg.inbox_expiry.answer_recheck_max_age_secs = 0;
    let helium = RecordingHeliumHarness::new(r#"{"verdict":"resolved","reason":"unused"}"#);
    let (rt, app) = spawn_with_helium(cfg, helium.clone());

    let now = runtime::now_ms();
    let gh_mock = MockSourceAdapter::new("github_pr");
    let merged = |at: i64| SourceStateObservation {
        normalized_state: "merged".into(),
        satisfied_states: vec!["merged".into()],
        raw_state: Some("closed".into()),
        head_sha: Some("140a29220a19956503d2605ae0f54de838761fea".into()),
        review_decision: None,
        detail: None,
        fetched_at_ms: at,
    };
    let open = |at: i64| SourceStateObservation {
        normalized_state: "open".into(),
        satisfied_states: vec![],
        raw_state: Some("open".into()),
        head_sha: Some("140a29220a19956503d2605ae0f54de838761fea".into()),
        review_decision: Some("REVIEW_REQUIRED".into()),
        detail: None,
        fetched_at_ms: at,
    };
    gh_mock.set_obs("acme/backend#19546", merged(now));
    gh_mock.set_obs("acme/backend#19600", open(now));
    gh_mock.set_obs("acme/backend#19601", merged(now));
    gh_mock.set_obs("acme/backend#19602", merged(now));
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(gh_mock.clone()));
    let qm_mock = MockSourceAdapter::new("quartermaster_task");
    for t in ["t-fail1", "t-fail2", "t-work1", "t-appr1"] {
        qm_mock.set_obs(
            t,
            SourceStateObservation {
                normalized_state: "needs_me".into(),
                satisfied_states: vec![],
                raw_state: Some("needs_me".into()),
                head_sha: None,
                review_decision: None,
                detail: None,
                fetched_at_ms: now,
            },
        );
    }
    rt.inbox_expiry()
        .registry()
        .register(Arc::new(qm_mock.clone()));

    async fn seed(
        rt: &RuntimeHandle,
        dir: &Path,
        task: &str,
        pr: u32,
        followup_status: &str,
        now: i64,
    ) -> String {
        rt.emit_notification_with_meta(
            NotificationUrgency::P1Action,
            "watch:catchup",
            &format!("Needs Attention: {task}"),
            &format!(
                "Quartermaster task {task} (PR review escalation: backend#{pr}) needs your attention\n- https://github.com/acme/backend/pull/{pr} @ 140a29220a19956503d2605ae0f54de838761fea"
            ),
            Some("/inbox".into()),
            &format!("watch:quartermaster:{task}:needs_attention"),
            false,
            now,
            NotificationMeta {
                target_key: Some(format!("quartermaster:{task}")),
                target_kind: Some("quartermaster".into()),
                target_id: Some(task.into()),
                watch_id: None,
                metadata_json: Some(format!(
                    r#"{{"state_key":"needs_attention","target_title":"PR review escalation: backend#{pr}"}}"#
                )),
                initial_triage_state: None,
                validity_conditions: None,
            },
        )
        .await;
        let conn = Connection::open(dir.join("meridian.db")).unwrap();
        let nid: String = conn
            .query_row(
                "SELECT notification_id FROM notifications_log WHERE dedup_key = ?1",
                params![format!("watch:quartermaster:{task}:needs_attention")],
                |r| r.get(0),
            )
            .unwrap();
        // Answering resolves the notification; the failed/working follow-up keeps the card visible.
        conn.execute(
            "UPDATE notifications_log SET triage_state = 'resolved' WHERE notification_id = ?1",
            params![nid],
        )
        .unwrap();
        drop(conn);
        rt.storage()
            .upsert_decision_followup(&meridian_storage::DecisionFollowupRow {
                notification_id: nid.clone(),
                task_id: task.into(),
                status: followup_status.into(),
                intent_id: None,
                error_text: Some("remote check confirmed dispatch failed".into()),
                answer_text: Some("1. Approve listed clean high-risk PR(s) at exact head".into()),
                dismissed: false,
                created_at_ms: now,
                updated_at_ms: now,
            })
            .unwrap();
        nid
    }

    let stale_failed = seed(&rt, dir.path(), "t-fail1", 19546, "failed", now).await;
    let relevant_failed = seed(&rt, dir.path(), "t-fail2", 19600, "failed", now).await;
    let working = seed(&rt, dir.path(), "t-work1", 19601, "working", now).await;
    let awaiting = seed(
        &rt,
        dir.path(),
        "t-appr1",
        19602,
        "awaiting_dispatch_approval",
        now,
    )
    .await;

    // Stale inferred conditions persisted earlier, including an incidental Linear key, must be
    // recomputed when the failed follow-up card is evaluated.
    {
        let conn = Connection::open(dir.path().join("meridian.db")).unwrap();
        let stale_conditions = json!([
            {"id":"inferred:quartermaster_task:t-fail1","role":"item_owner","origin":"inferred","kind":"source_state","source":"quartermaster_task","target":"t-fail1","resolved_when":["closed","not_needs_me"],"label":"t-fail1"},
            {"id":"inferred:github_pr:acme/backend#19546","role":"reference","origin":"inferred","kind":"source_state","source":"github_pr","target":"acme/backend#19546","resolved_when":["merged","closed","approved"],"label":"acme/backend#19546"},
            {"id":"inferred:linear_issue:INF-4076","role":"reference","origin":"inferred","kind":"source_state","source":"linear_issue","target":"INF-4076","resolved_when":["done","canceled"],"label":"INF-4076"}
        ]);
        conn.execute(
            "INSERT INTO inbox_expiry_state (notification_id, conditions_json, conditions_source, inferred_from_hash, outcome, evaluations_json, auto_cleared, dropped_references_json, changed_sources_json, updated_at_ms)
             VALUES (?1, ?2, 'inferred', 'legacyhash000000', 'active', '[]', 0, '[]', '[]', ?3)
             ON CONFLICT(notification_id) DO UPDATE SET conditions_json = excluded.conditions_json, inferred_from_hash = 'legacyhash000000'",
            params![stale_failed, stale_conditions.to_string(), now],
        )
        .unwrap();
    }

    let list_before = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let active_ids = |list: &Value| -> Vec<String> {
        list["notifications"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["notification_id"].as_str().unwrap().to_string())
            .collect()
    };
    assert!(active_ids(&list_before).contains(&stale_failed));

    let _ = rt.evaluate_inbox_expiry_once(runtime::now_ms()).await;

    let row = rt
        .storage()
        .get_inbox_expiry_state(&stale_failed)
        .unwrap()
        .unwrap();
    let stored = serde_json::to_value(&row.conditions).unwrap().to_string();
    assert!(
        !stored.contains("INF-4076"),
        "stale incidental condition should be recomputed away: {stored}"
    );
    assert!(
        row.auto_cleared,
        "failed follow-up whose PR merged should auto-clear: {:?}",
        row.outcome
    );
    assert!(
        row.clear_reason.as_deref().unwrap_or("").contains("19546"),
        "clear reason should name the merged PR: {:?}",
        row.clear_reason
    );

    for (id, label) in [
        (&relevant_failed, "failed follow-up that is still relevant"),
        (&working, "follow-up worker running"),
        (&awaiting, "dispatch awaiting approval"),
    ] {
        let r = rt.storage().get_inbox_expiry_state(id).unwrap();
        assert!(
            !r.as_ref().is_some_and(|r| r.auto_cleared),
            "{label} must stay visible"
        );
    }

    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let ids = active_ids(&list);
    assert!(
        !ids.contains(&stale_failed),
        "auto-cleared failed follow-up left active list"
    );
    assert!(ids.contains(&relevant_failed));
    assert!(ids.contains(&working));
    assert!(ids.contains(&awaiting));
    let cleared_ids: Vec<String> = list["auto_cleared"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["notification_id"].as_str().unwrap().to_string())
        .collect();
    assert!(
        cleared_ids.contains(&stale_failed),
        "cleared failed follow-up should be listed under Cleared automatically: {cleared_ids:?}"
    );

    // Follow-up row itself is untouched by auto-clear.
    let fu = rt
        .storage()
        .get_decision_followup(&stale_failed)
        .unwrap()
        .unwrap();
    assert_eq!(fu.status, "failed");

    // Retry on the stale card rechecks first and does not dispatch.
    let dispatches_before = read_argv_log(&argv_log)
        .iter()
        .filter(|a| a.first().map(String::as_str) == Some("dispatch"))
        .count();
    let retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/api/v1/notifications/{stale_failed}/followup/retry"
                ))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::CONFLICT);
    let retry_body = read_json(retry).await;
    assert_eq!(retry_body["stale"], true, "{retry_body}");
    assert!(
        retry_body["stale_reason"]
            .as_str()
            .unwrap_or("")
            .contains("19546"),
        "{retry_body}"
    );
    let dispatches_after = read_argv_log(&argv_log)
        .iter()
        .filter(|a| a.first().map(String::as_str) == Some("dispatch"))
        .count();
    assert_eq!(
        dispatches_before, dispatches_after,
        "stale retry must not dispatch"
    );

    // Undo restores the failed follow-up card to the active Inbox and does not re-clear it.
    let undo = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{stale_failed}/expiry/undo"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(undo.status(), StatusCode::OK);
    let _ = rt
        .evaluate_inbox_expiry_once(runtime::now_ms() + 1_000)
        .await;
    let row = rt
        .storage()
        .get_inbox_expiry_state(&stale_failed)
        .unwrap()
        .unwrap();
    assert!(!row.auto_cleared, "undo must not be immediately re-cleared");
    let list = read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/notifications?state=active")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert!(
        active_ids(&list).contains(&stale_failed),
        "undo restores the card"
    );
    let restored = list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["notification_id"] == stale_failed.as_str())
        .unwrap();
    assert_eq!(restored["decision"]["followup"]["status"], "failed");

    // A retry after undo is still stale, so it is refused without dispatching, and the
    // undone card stays visible.
    let retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/api/v1/notifications/{stale_failed}/followup/retry"
                ))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::CONFLICT);
    let retry_body = read_json(retry).await;
    assert_eq!(retry_body["stale"], true, "{retry_body}");
    let row = rt
        .storage()
        .get_inbox_expiry_state(&stale_failed)
        .unwrap()
        .unwrap();
    assert!(
        !row.auto_cleared,
        "stale retry after undo must not undo the user's undo"
    );
    let dispatches_end = read_argv_log(&argv_log)
        .iter()
        .filter(|a| a.first().map(String::as_str) == Some("dispatch"))
        .count();
    assert_eq!(dispatches_before, dispatches_end);
    assert_eq!(helium.call_count(), 0);

    rt.shutdown().await;
}
