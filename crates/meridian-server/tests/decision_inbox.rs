use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use meridian_harness::{
    AgentHarness, HarnessCapabilities, HarnessError, HarnessEvent, HarnessRouter, StepRequest,
    StepUsage,
};
use meridian_kernel::{
    QuartermasterAction, QuartermasterDecisionAnswerRequest, QuartermasterDecisionListRequest,
    QuartermasterNoteRequest, parse_qm_slash_command,
};
use meridian_mcp::McpMuxClient;
use meridian_server::runtime::NotificationMeta;
use meridian_server::{
    AppState, QuartermasterBridge, QuartermasterError, RuntimeHandle, build_router, runtime,
};
use meridian_storage::Storage;
use meridian_types::{
    HarnessKind, MeridianConfig, NotificationUrgency, QuartermasterConfig, SecretScrubber,
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::tempdir;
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

#[cfg(unix)]
fn write_stub_qm_script(dir: &Path, argv_log: &Path, fail_once_marker: Option<&Path>) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let script_path = dir.join("stub-quartermaster-rs");
    let fail_once_block = if let Some(marker) = fail_once_marker {
        format!(
            r#"if [ -f "{marker}" ]; then
      rm -f "{marker}"
      printf 'simulated database lock timeout\n' >&2
      exit 1
    fi"#,
            marker = marker.display()
        )
    } else {
        String::new()
    };

    // Real note shapes modeled on t-miwc1n, t-946b2d, an open qm.decisions task, and a prose-only task.
    let script = format!(
        r#"#!/usr/bin/env sh
set -eu
for arg in "$@"; do
  printf '%s\n' "$arg" >> "{argv_log}"
done
printf -- '---END---\n' >> "{argv_log}"

cmd="${{1:-}}"
case "$cmd" in
  task)
    task_id=""
    for arg in "$@"; do
      task_id="$arg"
    done
    case "$task_id" in
      t-miwc1n)
        cat <<'JSON'
{{"id":"t-miwc1n","title":"PR review escalation (#infra-reviews): backend#19551, backend#19529","status":"needs_me","priority":2,"description":"Escalated from scheduled PR review sweep.","notes":[{{"id":60555,"seq":1,"actor":"reviewer","body":"CRITICAL: Two #infra-reviews PRs failed the scheduled low-risk auto-approval gate and await TJ's decision.\nSTOP: approving a high-risk PR as TJ\n\n- https://github.com/acme/backend/pull/19551 @ fef88ba27b0cc4cb03366bb8db0546c5f631990c\n  Reason: >400 lines (503), high-risk paths (deployer/internal/pulumi/**, *kms*), and confirmed P2 finding (doc mismatch on EBS CSI IAM grants).\n- https://github.com/acme/backend/pull/19529 @ 1f6aafc1302163912673a8f1385259f47136e73a\n  Reason: high-risk paths (*iam*, deployer/internal/pulumi/**), Radar P2 (resolved by assertion), and verify #19528 was applied before merge.\n\nQUESTION: How should we disposition backend#19551 and backend#19529?\nOPTIONS:\n1. Approve listed clean high-risk PR(s) at exact head (backend#19529 @ 1f6aafc1302163912673a8f1385259f47136e73a once #19528 apply & consent are accepted; backend#19551 only if P2 doc mismatch is waived)\n2. Post drafted findings comments (P2 EBS CSI IAM claim correction on backend#19551; optional prerequisite/import-removal note on backend#19529)\n3. Skip and close","created_at":"2026-12-25T05:02:46Z"}}],"total_notes":1}}
JSON
        ;;
      t-946b2d)
        cat <<'JSON'
{{"id":"t-946b2d","title":"PR review escalation (#infra-reviews): backend#19546","status":"needs_me","priority":2,"description":"Escalated from scheduled sweep.","notes":[{{"id":60514,"seq":1,"actor":"reviewer","body":"CRITICAL: STOP: approving a high-risk PR as TJ requires explicit human sign-off. The single open coworker PR from #infra-reviews failed the low-risk auto-approval gate and was NOT approved or commented on:\n- https://github.com/acme/backend/pull/19546 @ 140a29220a19956503d2605ae0f54de838761fea — No actionable findings (+31/-3, all 4 required checks green, Radar Risk Medium / 0 findings, 0 threads); failed low-risk gate on high-risk paths.\nQUESTION: Which action should be taken for acme/backend#19546 at exact head 140a29220a19956503d2605ae0f54de838761fea?\nOPTIONS:\n1. Approve listed clean high-risk PR(s) at exact head (acme/backend#19546 @ 140a29220a19956503d2605ae0f54de838761fea)\n2. Post drafted findings comments (none drafted — clean review, no actionable findings)\n3. Skip and close","created_at":"2026-12-24T20:02:16Z"}}],"total_notes":1}}
JSON
        ;;
      t-dec001)
        cat <<'JSON'
{{"id":"t-dec001","title":"Staging cache rollout choice","status":"needs_me","priority":2,"description":"Choose staging cache mode.","notes":[{{"id":701,"seq":1,"actor":"worker","body":"QUESTION: Which cache mode should staging use this week?\nOPTIONS:\n1. Keep in-memory LRU cache\n2. Enable Redis cluster cache\nRecommendation: 1 — Keep in-memory LRU cache until load test finishes","created_at":"2026-12-25T09:00:00Z"}}],"total_notes":1}}
JSON
        ;;
      t-prose1)
        cat <<'JSON'
{{"id":"t-prose1","title":"Holiday freeze cluster upgrade","status":"needs_me","priority":2,"description":"Cluster upgrade check.","notes":[{{"id":801,"seq":1,"actor":"worker","body":"Blocked waiting on decision: should we upgrade the staging cluster to v1.31 today or hold until after the holiday freeze ends on Jan 4?","created_at":"2026-12-26T10:00:00Z"}}],"total_notes":1}}
JSON
        ;;
      *)
        printf '{{"id":"%s","title":"Task %s","status":"needs_me","notes":[]}}\n' "$task_id" "$task_id"
        ;;
    esac
    ;;
  decision)
    sub="${{2:-}}"
    case "$sub" in
      list)
        if printf '%s\n' "$@" | grep -q "t-dec001"; then
          printf '[{{"id":"dec-a1b2c3d4e5f6","kind":"decide","task_id":"t-dec001","task_status":"needs_me","subject":"cache","class":-1,"state":"open","question":"Which cache mode should staging use this week?","opened_at":"2026-12-25T09:00:00Z"}}]\n'
        else
          printf '[]\n'
        fi
        ;;
      answer)
        {fail_once_block}
        printf '{{"id":"dec-a1b2c3d4e5f6","state":"answered","via":"meridian-inbox"}}\n'
        ;;
      *)
        printf 'unexpected decision subcommand: %s\n' "$sub" >&2
        exit 2
        ;;
    esac
    ;;
  note)
    {fail_once_block}
    printf '{{"ok":true,"seq":2}}\n'
    ;;
  dispatch)
    printf '{{"dispatched":true}}\n'
    ;;
  *)
    printf 'unexpected subcommand: %s\n' "$cmd" >&2
    exit 2
    ;;
esac
"#,
        argv_log = argv_log.display(),
        fail_once_block = fail_once_block,
    );

    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    script_path
}

static GH_ENV_RWLOCK: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

#[cfg(unix)]
struct GhEnvGuard {
    prev_bin: Option<String>,
    prev_lookups: Option<String>,
}

#[cfg(unix)]
impl GhEnvGuard {
    fn set(gh_bin: &Path, lookups: &str) -> Self {
        let prev_bin = std::env::var("MERIDIAN_GH_BIN").ok();
        let prev_lookups = std::env::var("MERIDIAN_GITHUB_LOOKUPS").ok();
        unsafe {
            std::env::set_var("MERIDIAN_GH_BIN", gh_bin);
            std::env::set_var("MERIDIAN_GITHUB_LOOKUPS", lookups);
        }
        Self {
            prev_bin,
            prev_lookups,
        }
    }
}

#[cfg(unix)]
impl Drop for GhEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.prev_bin {
                Some(v) => std::env::set_var("MERIDIAN_GH_BIN", v),
                None => std::env::remove_var("MERIDIAN_GH_BIN"),
            }
            match &self.prev_lookups {
                Some(v) => std::env::set_var("MERIDIAN_GITHUB_LOOKUPS", v),
                None => std::env::remove_var("MERIDIAN_GITHUB_LOOKUPS"),
            }
        }
    }
}

fn make_cfg(dir: &Path, qm_bin: &Path) -> MeridianConfig {
    let mut cfg = MeridianConfig {
        data_dir: dir.to_path_buf(),
        ..Default::default()
    };
    cfg.harness.primary = HarnessKind::Mock;
    cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
    cfg.harness.agy_effort = Some("xhigh".into());
    cfg.proactive.agy_model = Some("gemini-helium-medium".into());
    cfg.proactive.agy_effort = Some("medium".into());
    cfg.mcp.token_path = dir.join("no-token");
    cfg.auth.require_csrf = false;
    cfg.auth.require_session_cookie = false;
    cfg.auth.require_webauthn_stepup = false;
    cfg.notifications.enable_dbus = false;
    cfg.notifications.quiet_hours_enabled = false;
    cfg.quartermaster = QuartermasterConfig {
        enabled: true,
        bin: qm_bin.to_string_lossy().into_owned(),
        timeout_secs: 10,
        require_approval_for_dispatch: true,
        watch: None,
    };
    cfg
}

type RecordedModelOverrides = Vec<(Option<String>, Option<String>)>;

#[derive(Clone)]
struct StubHeliumHarness {
    reply: String,
    delay: Duration,
    calls: Arc<AtomicUsize>,
    seen_models: Arc<Mutex<RecordedModelOverrides>>,
}

impl StubHeliumHarness {
    fn new(reply: impl Into<String>, delay: Duration) -> Self {
        Self {
            reply: reply.into(),
            delay,
            calls: Arc::new(AtomicUsize::new(0)),
            seen_models: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn recorded_models(&self) -> Vec<(Option<String>, Option<String>)> {
        self.seen_models.lock().unwrap().clone()
    }
}

#[async_trait]
impl AgentHarness for StubHeliumHarness {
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
        self.seen_models
            .lock()
            .unwrap()
            .push((req.model_override.clone(), req.effort_override.clone()));
        if !self.delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(self.delay) => {}
                _ = cancel.cancelled() => return Err(HarnessError::Cancelled),
            }
        }
        Ok(StepUsage {
            full_text: self.reply.clone(),
            ..Default::default()
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn bridge_validates_and_executes_note_decision_list_and_decision_answer_argv_without_shell() {
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);

    let bridge = QuartermasterBridge::new(
        QuartermasterConfig {
            enabled: true,
            bin: stub.to_string_lossy().into_owned(),
            timeout_secs: 10,
            require_approval_for_dispatch: true,
            watch: None,
        },
        Arc::new(SecretScrubber::new()),
    );

    // 1. Valid decision list
    let list_res = bridge
        .execute_action(&QuartermasterAction::DecisionList(
            QuartermasterDecisionListRequest {
                task: Some("t-dec001".into()),
                all: false,
                limit: Some(10),
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        list_res.argv,
        vec![
            "decision", "list", "--json", "--task", "t-dec001", "--limit", "10"
        ]
    );

    // 2. Valid note (exact argv with -- separator)
    let note_res = bridge
        .execute_action(&QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "t-946b2d".into(),
            text: "NEEDS_ME ANSWERED: 3 Skip and close to question [12345678] by TJ via meridian inbox".into(),
            actor: Some("TJ".into()),
        }))
        .await
        .unwrap();
    assert_eq!(
        note_res.argv,
        vec![
            "note",
            "--json",
            "--actor",
            "TJ",
            "--",
            "t-946b2d",
            "NEEDS_ME ANSWERED: 3 Skip and close to question [12345678] by TJ via meridian inbox"
        ]
    );

    // 3. Valid decision answer (exact argv with --via and -- separator)
    let dec_res = bridge
        .execute_action(&QuartermasterAction::DecisionAnswer(
            QuartermasterDecisionAnswerRequest {
                id: "dec-a1b2c3d4e5f6".into(),
                answer: "1. Keep in-memory LRU cache".into(),
                actor: Some("TJ".into()),
                via: "meridian-inbox".into(),
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        dec_res.argv,
        vec![
            "decision",
            "answer",
            "--json",
            "--actor",
            "TJ",
            "--via",
            "meridian-inbox",
            "--",
            "dec-a1b2c3d4e5f6",
            "1. Keep in-memory LRU cache"
        ]
    );

    let logged = read_argv_log(&argv_log);
    assert_eq!(logged.len(), 3);
    assert_eq!(logged[1], note_res.argv);
    assert_eq!(logged[2], dec_res.argv);

    // 4. Reject invalid IDs, leading '-' injection, empty/overlong/NUL text — stub MUST NOT run!
    let overlong = "a".repeat(2001);
    let invalid_actions = vec![
        QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "-evil".into(),
            text: "ok".into(),
            actor: None,
        }),
        QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "t-946b2d; rm -rf /".into(),
            text: "ok".into(),
            actor: None,
        }),
        QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "t-946b2d".into(),
            text: "--flag-injection".into(),
            actor: None,
        }),
        QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "t-946b2d".into(),
            text: overlong.clone(),
            actor: None,
        }),
        QuartermasterAction::Note(QuartermasterNoteRequest {
            id: "t-946b2d".into(),
            text: "bad\0nul".into(),
            actor: None,
        }),
        QuartermasterAction::DecisionAnswer(QuartermasterDecisionAnswerRequest {
            id: "dec-short".into(),
            answer: "yes".into(),
            actor: None,
            via: "meridian-inbox".into(),
        }),
        QuartermasterAction::DecisionAnswer(QuartermasterDecisionAnswerRequest {
            id: "dec-ABCDEF123456".into(),
            answer: "yes".into(),
            actor: None,
            via: "meridian-inbox".into(),
        }),
        QuartermasterAction::DecisionAnswer(QuartermasterDecisionAnswerRequest {
            id: "dec-a1b2c3d4e5f6".into(),
            answer: "-leading-dash".into(),
            actor: None,
            via: "meridian-inbox".into(),
        }),
        QuartermasterAction::DecisionAnswer(QuartermasterDecisionAnswerRequest {
            id: "dec-a1b2c3d4e5f6".into(),
            answer: "ok".into(),
            actor: None,
            via: "--evil".into(),
        }),
    ];

    for bad in invalid_actions {
        let err = bridge
            .execute_action(&bad)
            .await
            .expect_err("invalid bridge action must be rejected");
        assert!(matches!(err, QuartermasterError::Validation(_)));
    }
    assert_eq!(
        read_argv_log(&argv_log).len(),
        3,
        "stub binary must never be executed on validation failures"
    );

    // 5. Model directives and /qm slash commands MUST NOT allow note or decision_answer.
    assert!(
        QuartermasterAction::from_json_value(&json!({"action": "note", "id": "t-1", "text": "hi"}))
            .is_err()
    );
    assert!(
        QuartermasterAction::from_json_value(
            &json!({"action": "decision_answer", "id": "dec-a1b2c3d4e5f6", "answer": "yes", "via": "cli"})
        )
        .is_err()
    );
    assert!(parse_qm_slash_command("/qm note t-1 hello").is_err());
    assert!(parse_qm_slash_command("/qm decision answer dec-a1b2c3d4e5f6 yes").is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn legacy_backfill_delivery_failure_retry_idempotency_approval_gate_and_replay() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let fail_marker = dir.path().join("fail-once");
    let stub = write_stub_qm_script(dir.path(), &argv_log, Some(&fail_marker));

    let cfg = make_cfg(dir.path(), &stub);
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt = RuntimeHandle::spawn(
        cfg.clone(),
        storage.clone(),
        mcp,
        Arc::new(SecretScrubber::new()),
    )
    .unwrap();
    let app = build_router(AppState::new(rt.clone()));
    let t0 = runtime::now_ms();

    // Seed legacy live-shape rows with metadata_json = "{}", watch_id = null, thread_id = null
    for (tid, title) in [
        (
            "t-miwc1n",
            "Quartermaster task `t-miwc1n` (PR review escalation) needs your attention",
        ),
        (
            "t-946b2d",
            "Quartermaster task `t-946b2d` (PR review escalation) needs your attention",
        ),
        (
            "t-dec001",
            "Quartermaster task `t-dec001` (Staging cache rollout choice) needs your attention",
        ),
    ] {
        rt.emit_notification_with_meta(
            NotificationUrgency::P1Action,
            "watch:catchup",
            &format!("Needs Attention: {tid}"),
            title,
            Some("/inbox".into()),
            &format!("watch:quartermaster:{tid}:needs_attention"),
            false,
            t0,
            NotificationMeta {
                target_key: Some(format!("quartermaster:{tid}")),
                target_kind: Some("quartermaster".into()),
                target_id: Some(tid.into()),
                watch_id: None,
                metadata_json: Some("{}".into()),
                initial_triage_state: None,
                validity_conditions: None,
            },
        )
        .await;
    }

    // Also emit a non-writable GitHub PR alert for Chat fallback testing
    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:gh",
        "Watch [CI Failed]: acme/service#42",
        "GitHub PR `acme/service#42` CI failed (cargo-clippy)",
        Some("/inbox".into()),
        "watch:github_pr:acme/service#42:ci_failed",
        false,
        t0 + 100,
        NotificationMeta {
            target_key: Some("github_pr:acme/service#42".into()),
            target_kind: Some("github_pr".into()),
            target_id: Some("acme/service#42".into()),
            watch_id: None,
            metadata_json: Some(json!({"blocker":"cargo-clippy (FAILURE)"}).to_string()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    // 1. First GET /api/v1/notifications lazily backfills legacy metadata "{}" rows
    let list1 = read_json(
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
    let items = list1["notifications"].as_array().unwrap();
    assert_eq!(items.len(), 4);

    let n_miwc = items
        .iter()
        .find(|n| n["target_id"].as_str() == Some("t-miwc1n"))
        .unwrap();
    assert_eq!(
        n_miwc["decision"]["question"],
        "How should we disposition backend#19551 and backend#19529?"
    );
    assert_eq!(n_miwc["decision"]["delivery_mode"], "qm_task_note");
    assert_eq!(n_miwc["decision"]["options"].as_array().unwrap().len(), 3);
    assert_eq!(n_miwc["decision"]["options"][2]["recommended"], true);
    assert_eq!(n_miwc["decision"]["options"][2]["label"], "Skip and close");

    let n_946 = items
        .iter()
        .find(|n| n["target_id"].as_str() == Some("t-946b2d"))
        .unwrap();
    let id_946 = n_946["notification_id"].as_str().unwrap().to_string();
    assert_eq!(n_946["decision"]["delivery_mode"], "qm_task_note");
    assert_eq!(
        n_946["decision"]["references"][0]["head_sha"],
        "140a29220a19956503d2605ae0f54de838761fea"
    );

    let n_dec = items
        .iter()
        .find(|n| n["target_id"].as_str() == Some("t-dec001"))
        .unwrap();
    let id_dec = n_dec["notification_id"].as_str().unwrap().to_string();
    assert_eq!(n_dec["decision"]["delivery_mode"], "qm_decision");
    assert_eq!(n_dec["decision"]["delivery_target"], "dec-a1b2c3d4e5f6");
    assert_eq!(n_dec["decision"]["options"][0]["recommended"], true);
    assert_eq!(
        n_dec["decision"]["recommendation_source"],
        "source_explicit"
    );

    let n_gh = items
        .iter()
        .find(|n| n["target_id"].as_str() == Some("acme/service#42"))
        .unwrap();
    let id_gh = n_gh["notification_id"].as_str().unwrap().to_string();
    assert_eq!(n_gh["decision"]["delivery_mode"], "chat_fallback");

    // 2. Second GET /api/v1/notifications hits decision_context_cache with ZERO extra stub calls!
    let calls_after_backfill = read_argv_log(&argv_log).len();
    let _list2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/notifications?state=active")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        read_argv_log(&argv_log).len(),
        calls_after_backfill,
        "cached notifications must not re-invoke quartermaster-rs on repeated Inbox reads"
    );

    // 3. Simulated delivery failure on t-946b2d -> 502, alert remains OPEN, retryable!
    std::fs::write(&fail_marker, "1").unwrap();
    let fail_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_946}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"3"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_resp.status(), StatusCode::BAD_GATEWAY);
    let fail_json = read_json(fail_resp).await;
    assert_eq!(fail_json["delivery_status"], "failed");
    assert_eq!(fail_json["notification"]["triage_state"], "open");
    assert!(
        fail_json["error"]
            .as_str()
            .unwrap()
            .contains("simulated database lock timeout")
    );

    // 4. Retry succeeds -> delivers canonical NEEDS_ME ANSWERED note & resolves notification
    let ok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_946}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"3"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let ok_json = read_json(ok_resp).await;
    assert_eq!(ok_json["delivery_status"], "delivered");
    assert_eq!(ok_json["already_delivered"], false);
    assert_eq!(ok_json["notification"]["triage_state"], "resolved");

    let note_calls: Vec<Vec<String>> = read_argv_log(&argv_log)
        .into_iter()
        .filter(|a| a.first().map(String::as_str) == Some("note"))
        .collect();
    // 1 failed + 1 succeeded = 2 total calls to note
    assert_eq!(note_calls.len(), 2);
    let last_note_argv = &note_calls[1];
    assert_eq!(last_note_argv[0], "note");
    assert_eq!(last_note_argv[1], "--json");
    assert_eq!(last_note_argv[2], "--actor");
    assert_eq!(last_note_argv[3], "TJ");
    assert_eq!(last_note_argv[4], "--");
    assert_eq!(last_note_argv[5], "t-946b2d");
    assert!(last_note_argv[6].starts_with("NEEDS_ME ANSWERED: 3 Skip and close to "));
    assert!(last_note_argv[6].ends_with(" by TJ via meridian inbox"));

    // 5. Idempotency (double submit): second submit MUST NOT call stub again!
    let dup_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_946}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"3"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_resp.status(), StatusCode::OK);
    let dup_json = read_json(dup_resp).await;
    assert_eq!(dup_json["already_delivered"], true);
    let note_calls_after_dup = read_argv_log(&argv_log)
        .into_iter()
        .filter(|a| a.first().map(String::as_str) == Some("note"))
        .count();
    assert_eq!(
        note_calls_after_dup, 2,
        "double-submit must be idempotent and never invoke quartermaster-rs note again"
    );

    // 6. Open qm.decisions row answers via `decision answer --via meridian-inbox`
    let dec_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_dec}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"option_id":"1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dec_resp.status(), StatusCode::OK);
    let dec_json = read_json(dec_resp).await;
    assert_eq!(dec_json["delivery_status"], "delivered");
    assert_eq!(dec_json["notification"]["triage_state"], "resolved");
    let dec_answer_argv = read_argv_log(&argv_log)
        .into_iter()
        .find(|a| {
            a.first().map(String::as_str) == Some("decision")
                && a.get(1).map(String::as_str) == Some("answer")
        })
        .expect("decision answer invocation recorded");
    assert_eq!(
        dec_answer_argv,
        vec![
            "decision",
            "answer",
            "--json",
            "--actor",
            "TJ",
            "--via",
            "meridian-inbox",
            "--",
            "dec-a1b2c3d4e5f6",
            "1. Keep in-memory LRU cache"
        ]
    );

    // 7. An Inbox answer dispatches its own task. An explicit Dispatch afterwards STILL stages an approval draft.
    let dispatch_calls_before = read_argv_log(&argv_log)
        .into_iter()
        .filter(|a| a.first().map(String::as_str) == Some("dispatch"))
        .count();
    assert!(
        dispatch_calls_before >= 1,
        "inbox answer should dispatch its task"
    );

    let stage_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"id":"t-946b2d"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stage_resp.status(), StatusCode::ACCEPTED);
    let stage_json = read_json(stage_resp).await;
    assert_eq!(stage_json["staged_for_approval"], true);
    let dispatch_calls_after = read_argv_log(&argv_log)
        .into_iter()
        .filter(|a| a.first().map(String::as_str) == Some("dispatch"))
        .count();
    assert_eq!(
        dispatch_calls_after, dispatch_calls_before,
        "approval gate must remain enforced for dispatch outside an Inbox answer"
    );

    // 8. Chat fallback for non-writable GitHub PR alert records fallback & returns thread handoff
    let fb_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id_gh}/answer"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"free_text":"Inspect clippy log and push a fix"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fb_resp.status(), StatusCode::OK);
    let fb_json = read_json(fb_resp).await;
    assert_eq!(fb_json["delivery_status"], "fallback");
    assert_eq!(fb_json["notification"]["triage_state"], "open");
    assert!(fb_json["chat_handoff"]["thread_id"].as_str().is_some());
    assert!(
        fb_json["chat_handoff"]["initial_message"]
            .as_str()
            .unwrap()
            .contains("Inspect clippy log and push a fix")
    );

    rt.shutdown().await;

    // 9. Replay determinism (`mrd replay-verify`): projection hash is bit-identical after rebuild!
    let reopened = Storage::open(&cfg.data_dir).unwrap();
    let hash_before = reopened.compute_projection_hash().unwrap();
    reopened.rebuild_projections().unwrap();
    let hash_after = reopened.compute_projection_hash().unwrap();
    assert_eq!(
        hash_before, hash_after,
        "NotificationAnswered event replay must be bit-identical"
    );
}

#[test]
fn additive_migration_0010_preserves_existing_v9_data() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("meridian.db");

    // Create a genuine v9 database populated with legacy notifications, threads, and watches.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                 version       INTEGER PRIMARY KEY,
                 applied_at_ms INTEGER NOT NULL
             ) STRICT;",
        )
        .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0001_initial.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0002_sprint2.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0003_sprint3.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0004_sprint4.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0005_watches.sql"))
            .unwrap();
        conn.execute_batch(include_str!("../../../migrations/0006_watch_followups.sql"))
            .unwrap();
        conn.execute_batch(include_str!(
            "../../../migrations/0007_media_attachments.sql"
        ))
        .unwrap();
        conn.execute_batch(include_str!(
            "../../../migrations/0008_notification_triage.sql"
        ))
        .unwrap();
        conn.execute_batch(include_str!(
            "../../../migrations/0009_thread_title_source.sql"
        ))
        .unwrap();
        for v in 1..=9 {
            conn.execute(
                "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                params![v],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO notifications_log
             (notification_id, urgency, channel, title, body, route, dedup_key, status, created_at_ms,
              triage_state, target_key, target_kind, target_id, metadata_json)
             VALUES (?1, 'p1_action', 'inline', 'Needs Attention: t-946b2d', 'Legacy body',
                     '/inbox', 'watch:quartermaster:t-946b2d:needs_attention', 'delivered', 1735000000000,
                     'open', 'quartermaster:t-946b2d', 'quartermaster', 't-946b2d', '{}')",
            params!["01JH000000000000000000N999"],
        )
        .unwrap();
    }

    // Open with current Storage -> applies migration 0010 additively without losing existing data.
    let storage = Storage::open(dir.path()).unwrap();
    let notifs = storage.list_notifications(10).unwrap();
    assert_eq!(notifs.len(), 1);
    assert_eq!(notifs[0].title, "Needs Attention: t-946b2d");
    assert_eq!(notifs[0].metadata_json, "{}");

    // Verify schema version 10 and all three additive tables are present.
    let conn = Connection::open(&db_path).unwrap();
    let v10: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM schema_migrations WHERE version = 10",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(v10, 1);
    for table in [
        "decision_context_cache",
        "decision_options_cache",
        "notification_decision_deliveries",
    ] {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                params![table],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1, "expected additive table {table}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn background_helium_derivation_caches_by_content_hash_and_falls_back_on_timeout() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    // --- Part A: Prose-only task triggers non-blocking Helium derivation, caches result ---
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub_qm = write_stub_qm_script(dir.path(), &argv_log, None);
    let mut cfg = make_cfg(dir.path(), &stub_qm);
    cfg.proactive.decision_options_enabled = true;
    cfg.proactive.decision_options_timeout_secs = 5;

    let stub_helium = StubHeliumHarness::new(
        r#"{"options":[{"label":"Hold upgrade until Jan 4","detail":"Avoids holiday freeze risk","implies_external_write":false},{"label":"Upgrade staging today","detail":"Proceed with v1.31 now","implies_external_write":true}],"recommended":1,"reason":"Reversible default during freeze"}"#,
        Duration::from_millis(80),
    );
    let scrubber = Arc::new(SecretScrubber::new());
    let mut router =
        HarnessRouter::from_config_with_proactive(&cfg.harness, &cfg.proactive, scrubber.clone());
    router.register_helium_backend(Arc::new(stub_helium.clone()));

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt = RuntimeHandle::spawn_with_harness_router(
        cfg.clone(),
        storage.clone(),
        mcp,
        router,
        scrubber,
    )
    .unwrap();
    let app = build_router(AppState::new(rt.clone()));
    let t0 = runtime::now_ms();

    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-prose1",
        "Quartermaster task `t-prose1` needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-prose1:needs_attention",
        false,
        t0,
        NotificationMeta {
            target_key: Some("quartermaster:t-prose1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-prose1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    // First GET returns promptly without blocking on the 80ms Helium call.
    let first = read_json(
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
    let first_card = &first["notifications"][0]["decision"];
    assert_eq!(first_card["options"].as_array().unwrap().len(), 0);
    assert_eq!(first_card["deriving_options"], true);

    // Wait briefly for async Helium background task to finish and cache options.
    let mut derived_card = Value::Null;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(30)).await;
        let next = read_json(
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
        if next["notifications"][0]["decision"]["options"]
            .as_array()
            .is_some_and(|a| a.len() == 2)
        {
            derived_card = next["notifications"][0]["decision"].clone();
            break;
        }
    }
    assert_eq!(derived_card["option_source"], "helium_derived");
    assert_eq!(
        derived_card["options"][0]["label"],
        "Hold upgrade until Jan 4"
    );
    assert_eq!(derived_card["options"][0]["recommended"], true);
    assert_eq!(derived_card["options"][1]["implies_external_write"], true);
    assert_eq!(stub_helium.call_count(), 1);

    // Verify [proactive] Helium model & effort were passed — NEVER Neon/xhigh!
    let models = stub_helium.recorded_models();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].0.as_deref(), Some("gemini-helium-medium"));
    assert_eq!(models[0].1.as_deref(), Some("medium"));

    // Subsequent GET uses content_hash cache with ZERO extra Helium calls!
    let _third = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/notifications?state=active")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stub_helium.call_count(), 1);
    rt.shutdown().await;

    // --- Part B: Timeout fallback keeps Inbox responsive and preserves question + free-text ---
    let dir_b = tempdir().unwrap();
    let argv_log_b = dir_b.path().join("argv.log");
    let stub_qm_b = write_stub_qm_script(dir_b.path(), &argv_log_b, None);
    let mut cfg_b = make_cfg(dir_b.path(), &stub_qm_b);
    cfg_b.proactive.decision_options_enabled = true;
    cfg_b.proactive.decision_options_timeout_secs = 1;

    let slow_helium = StubHeliumHarness::new(
        r#"{"options":[{"label":"Never arrives"}]}"#,
        Duration::from_secs(5),
    );
    let scrubber_b = Arc::new(SecretScrubber::new());
    let mut router_b = HarnessRouter::from_config_with_proactive(
        &cfg_b.harness,
        &cfg_b.proactive,
        scrubber_b.clone(),
    );
    router_b.register_helium_backend(Arc::new(slow_helium.clone()));

    let storage_b = Storage::open(&cfg_b.data_dir).unwrap();
    let mcp_b = McpMuxClient::from_config(&cfg_b.mcp).unwrap();
    let rt_b =
        RuntimeHandle::spawn_with_harness_router(cfg_b, storage_b, mcp_b, router_b, scrubber_b)
            .unwrap();
    let app_b = build_router(AppState::new(rt_b.clone()));

    rt_b.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-prose1",
        "Quartermaster task `t-prose1` needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-prose1:needs_attention",
        false,
        t0,
        NotificationMeta {
            target_key: Some("quartermaster:t-prose1".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-prose1".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    let started = Instant::now();
    let fast_resp = read_json(
        app_b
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
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "Inbox GET must never block on slow Helium derivation"
    );
    assert!(
        fast_resp["notifications"][0]["decision"]["question"]
            .as_str()
            .unwrap()
            .contains("upgrade the staging cluster")
    );

    // After 1s timeout expires, card cleanly clears deriving_options and stays usable for free-text reply.
    let mut cleared = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let check = read_json(
            app_b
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
        let dec = &check["notifications"][0]["decision"];
        if dec["deriving_options"] == false {
            assert_eq!(dec["options"].as_array().unwrap().len(), 0);
            assert!(
                dec["question"]
                    .as_str()
                    .unwrap()
                    .contains("upgrade the staging cluster")
            );
            cleared = true;
            break;
        }
    }
    assert!(
        cleared,
        "deriving_options must clear after timeout fallback"
    );
    rt_b.shutdown().await;
}

#[tokio::test]
async fn watch_poll_cache_keeps_open_qm_decision_routing() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let cfg = make_cfg(dir.path(), &stub);
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt = RuntimeHandle::spawn(
        cfg.clone(),
        storage.clone(),
        mcp,
        Arc::new(SecretScrubber::new()),
    )
    .unwrap();
    let app = build_router(AppState::new(rt.clone()));
    let t0 = runtime::now_ms();

    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        "Needs Attention: t-dec001",
        "Quartermaster task t-dec001 (Staging cache rollout choice) needs your attention",
        Some("/inbox".into()),
        "watch:quartermaster:t-dec001:needs_attention",
        false,
        t0,
        NotificationMeta {
            target_key: Some("quartermaster:t-dec001".into()),
            target_kind: Some("quartermaster".into()),
            target_id: Some("t-dec001".into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;

    let (watch, _) = storage
        .create_or_get_active_watch(&meridian_storage::CreateWatchInput {
            kind: meridian_types::WatchKind::Quartermaster,
            target: "t-dec001".into(),
            thread_id: None,
            source: meridian_types::WatchSource::Manual,
            label: None,
            title: None,
            poll_interval_secs: 60,
            expires_at_ms: t0 + 3_600_000,
            options_json: "{}".into(),
            now_ms: t0,
            follow_up_prompt: None,
            follow_up_on: vec![],
            follow_up_thread_id: None,
            follow_up_max_runs: 1,
        })
        .unwrap();

    // A watch poll refreshes the decision cache. It must include the open decision row,
    // otherwise the fresh cache hides it from the next Inbox load.
    rt.watches()
        .poll_watch_once(&rt, watch.watch_id, runtime::now_ms())
        .await
        .unwrap();
    let cached = storage
        .get_decision_context_cache("quartermaster:t-dec001")
        .unwrap()
        .expect("watch poll should warm the decision cache");
    assert_eq!(
        cached.payload.delivery_mode,
        meridian_types::DecisionDeliveryMode::QmDecision
    );
    assert_eq!(
        cached.payload.delivery_target.as_deref(),
        Some("dec-a1b2c3d4e5f6")
    );

    let list = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/notifications?state=active")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let list_json = read_json(list).await;
    let n = list_json["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"].as_str() == Some("t-dec001"))
        .unwrap();
    assert_eq!(n["decision"]["delivery_mode"], "qm_decision");
    assert_eq!(n["decision"]["delivery_target"], "dec-a1b2c3d4e5f6");
    rt.shutdown().await;
}

#[cfg(unix)]
fn write_stub_gh(dir: &Path, log: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script_path = dir.join("stub-gh");
    let script = format!(
        r#"#!/usr/bin/env sh
printf '%s\n' "$*" >> "{log}"
case "$*" in
  *pulls/19546*) printf 'closed\ttrue\t140a29220a19956503d2605ae0f54de838761fea\n' ;;
  *pulls/19551*) printf 'open\tfalse\tffffffffffffffffffffffffffffffffffffffff\n' ;;
  *pulls/19529*) printf 'open\tfalse\t1f6aafc1302163912673a8f1385259f47136e73a\n' ;;
  *) exit 1 ;;
esac
"#,
        log = log.display()
    );
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    script_path
}

#[cfg(unix)]
async fn spawn_inbox(dir: &Path, stub: &Path) -> (RuntimeHandle, axum::Router) {
    let cfg = make_cfg(dir, stub);
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt = RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
    let app = build_router(AppState::new(rt.clone()));
    (rt, app)
}

#[cfg(unix)]
async fn seed_qm(rt: &RuntimeHandle, tid: &str) {
    let t0 = runtime::now_ms();
    rt.emit_notification_with_meta(
        NotificationUrgency::P1Action,
        "watch:catchup",
        &format!("Needs Attention: {tid}"),
        &format!("Quartermaster task {tid} needs your attention"),
        Some("/inbox".into()),
        &format!("watch:quartermaster:{tid}:needs_attention"),
        false,
        t0,
        NotificationMeta {
            target_key: Some(format!("quartermaster:{tid}")),
            target_kind: Some("quartermaster".into()),
            target_id: Some(tid.into()),
            watch_id: None,
            metadata_json: Some("{}".into()),
            initial_triage_state: None,
            validity_conditions: None,
        },
    )
    .await;
}

#[cfg(unix)]
async fn get_active(app: &axum::Router) -> Value {
    read_json(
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
    .await
}

#[cfg(unix)]
async fn answer(app: &axum::Router, id: &str, body: &str) -> Value {
    read_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/notifications/{id}/answer"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await
}

#[cfg(unix)]
fn count_cmd(log: &Path, cmd: &str) -> usize {
    read_argv_log(log)
        .into_iter()
        .filter(|a| a.first().map(String::as_str) == Some(cmd))
        .count()
}

#[cfg(unix)]
#[tokio::test]
async fn answer_dispatches_worker_immediately_keeps_card_visible_and_is_idempotent() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-miwc1n").await;

    let list = get_active(&app).await;
    let card = list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"] == "t-miwc1n")
        .unwrap()
        .clone();
    let id = card["notification_id"].as_str().unwrap().to_string();
    let detail = card["decision"]["options"][0]["detail"]
        .as_str()
        .unwrap_or("");
    assert!(
        detail.contains("once"),
        "condition must remain on the option: {detail}"
    );
    assert!(
        detail.contains("only if"),
        "condition must remain on the option: {detail}"
    );

    let answered = answer(&app, &id, r#"{"option_id":"1"}"#).await;
    assert_eq!(answered["delivery_status"], "delivered");
    assert_eq!(count_cmd(&argv_log, "note"), 1);
    let list = get_active(&app).await;
    let shown = list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["notification_id"] == id.as_str())
        .expect("answered card stays visible while the worker is working");
    let fu = &shown["decision"]["followup"];
    assert_eq!(fu["task_id"], "t-miwc1n");
    assert_ne!(fu["status"], "awaiting_dispatch_approval");

    // Double submit does not write another note or dispatch again.
    let dup = answer(&app, &id, r#"{"option_id":"1"}"#).await;
    assert_eq!(dup["already_delivered"], true);
    assert_eq!(count_cmd(&argv_log, "note"), 1);
    let intents = rt
        .storage()
        .list_outbox_intents(None)
        .unwrap()
        .into_iter()
        .filter(|i| i.server == "quartermaster" && i.tool_name == "dispatch")
        .collect::<Vec<_>>();
    assert_eq!(intents.len(), 1);
    assert!(
        format!("{:?}", intents[0].approval_state).contains("Approved"),
        "{:?}",
        intents[0].approval_state
    );

    let mut dispatched = 0;
    for _ in 0..50 {
        dispatched = count_cmd(&argv_log, "dispatch");
        if dispatched > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(dispatched, 1, "inbox answer dispatches exactly once");

    let mut status = String::new();
    for _ in 0..50 {
        let list = get_active(&app).await;
        status = list["notifications"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["notification_id"] == id.as_str())
            .map(|n| {
                n["decision"]["followup"]["status"]
                    .as_str()
                    .unwrap_or("")
                    .to_string()
            })
            .unwrap_or_default();
        if status == "working" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(status, "working");
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn previously_answered_items_are_not_dispatched_on_startup_or_list() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-946b2d").await;
    let list = get_active(&app).await;
    let id = list["notifications"][0]["notification_id"]
        .as_str()
        .unwrap()
        .to_string();
    // Simulate an answer recorded before this feature: resolved, with no follow-up row.
    let conn = Connection::open(dir.path().join("meridian.db")).unwrap();
    conn.execute(
        "UPDATE notifications_log SET triage_state = 'resolved' WHERE notification_id = ?1",
        params![id],
    )
    .unwrap();
    drop(conn);
    rt.shutdown().await;

    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    let list = get_active(&app).await;
    assert!(
        list["notifications"]
            .as_array()
            .unwrap()
            .iter()
            .all(|n| n["notification_id"] != id.as_str()),
        "previously answered item must stay resolved"
    );
    assert_eq!(count_cmd(&argv_log, "dispatch"), 0);
    let staged = rt
        .storage()
        .list_outbox_intents(None)
        .unwrap()
        .into_iter()
        .filter(|i| i.tool_name == "dispatch")
        .count();
    assert_eq!(staged, 0, "no retroactive dispatch approval");
    assert!(rt.storage().list_decision_followups().unwrap().is_empty());
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn github_pr_state_is_shown_and_cached_before_answering() {
    let _gh_env_write = GH_ENV_RWLOCK.write().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let gh_log = dir.path().join("gh.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let gh = write_stub_gh(dir.path(), &gh_log);
    let _gh_env_guard = GhEnvGuard::set(&gh, "1");
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-946b2d").await;
    seed_qm(&rt, "t-miwc1n").await;
    let list = get_active(&app).await;
    let n946 = list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"] == "t-946b2d")
        .unwrap();
    let stale = n946["decision"]["references"][0]["stale_reason"]
        .as_str()
        .unwrap_or("");
    assert!(stale.contains("already merged"), "{stale}");
    let nmi = list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"] == "t-miwc1n")
        .unwrap();
    let refs = nmi["decision"]["references"].as_array().unwrap();
    let changed = refs
        .iter()
        .find(|r| r["label"].as_str().unwrap_or("").ends_with("#19551"))
        .unwrap();
    assert!(
        changed["stale_reason"]
            .as_str()
            .unwrap_or("")
            .contains("head changed"),
        "{changed}"
    );
    let conn = Connection::open(dir.path().join("meridian.db")).unwrap();
    let cached: i64 = conn
        .query_row("SELECT COUNT(*) FROM github_pr_state_cache", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(cached >= 3, "GitHub lookups are cached, got {cached}");
    rt.shutdown().await;
}

#[cfg(unix)]
fn followup_status(list: &Value, id: &str) -> String {
    list["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["notification_id"] == id)
        .and_then(|n| n["decision"]["followup"]["status"].as_str())
        .unwrap_or("")
        .to_string()
}

#[cfg(unix)]
async fn notification_id_for(app: &axum::Router, tid: &str) -> String {
    get_active(app).await["notifications"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["target_id"] == tid)
        .unwrap()["notification_id"]
        .as_str()
        .unwrap()
        .to_string()
}

#[cfg(unix)]
#[tokio::test]
async fn skip_dispatch_saves_answer_without_starting_a_worker() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-miwc1n").await;
    let id = notification_id_for(&app, "t-miwc1n").await;
    let answered = answer(&app, &id, r#"{"option_id":"1","skip_dispatch":true}"#).await;
    assert_eq!(answered["delivery_status"], "delivered");
    assert_eq!(count_cmd(&argv_log, "note"), 1);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        count_cmd(&argv_log, "dispatch"),
        0,
        "skip must not dispatch"
    );
    let list = get_active(&app).await;
    assert_eq!(followup_status(&list, &id), "answer_saved");
    let staged = rt
        .storage()
        .list_outbox_intents(None)
        .unwrap()
        .into_iter()
        .filter(|i| i.tool_name == "dispatch")
        .count();
    assert_eq!(staged, 0);
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_dispatch_endpoint_still_requires_approval() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/quartermaster/dispatch")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"id":"t-946b2d"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let json = read_json(resp).await;
    assert_eq!(json["staged_for_approval"], true);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        count_cmd(&argv_log, "dispatch"),
        0,
        "dispatch outside an Inbox answer stays approval-gated"
    );
    let pending = rt
        .storage()
        .list_outbox_intents(None)
        .unwrap()
        .into_iter()
        .filter(|i| {
            i.tool_name == "dispatch" && format!("{:?}", i.approval_state).contains("PendingReview")
        })
        .count();
    assert_eq!(pending, 1);
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn attached_worker_is_not_dispatched_again() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let text = std::fs::read_to_string(&stub).unwrap().replace(
        r#""id":"t-miwc1n","title""#,
        r#""id":"t-miwc1n","claim":{"claimed_by":"worker-1"},"title""#,
    );
    std::fs::write(&stub, text).unwrap();
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-miwc1n").await;
    let id = notification_id_for(&app, "t-miwc1n").await;
    let answered = answer(&app, &id, r#"{"option_id":"3"}"#).await;
    assert_eq!(answered["delivery_status"], "delivered");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        count_cmd(&argv_log, "dispatch"),
        0,
        "attached worker must not be dispatched again"
    );
    let list = get_active(&app).await;
    assert_eq!(followup_status(&list, &id), "worker_attached");
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn failed_dispatch_is_shown_and_retry_starts_the_worker() {
    let _gh_env_read = GH_ENV_RWLOCK.read().await;
    let dir = tempdir().unwrap();
    let argv_log = dir.path().join("argv.log");
    let stub = write_stub_qm_script(dir.path(), &argv_log, None);
    let marker = dir.path().join("dispatch-fail-once");
    std::fs::write(&marker, "1").unwrap();
    let text = std::fs::read_to_string(&stub).unwrap().replace(
        "  dispatch)\n",
        &format!(
            "  dispatch)\n    if [ -f \"{}\" ]; then\n      rm -f \"{}\"\n      printf 'simulated dispatch failure\\n' >&2\n      exit 1\n    fi\n",
            marker.display(),
            marker.display()
        ),
    );
    std::fs::write(&stub, text).unwrap();
    let (rt, app) = spawn_inbox(dir.path(), &stub).await;
    seed_qm(&rt, "t-946b2d").await;
    let id = notification_id_for(&app, "t-946b2d").await;
    let answered = answer(
        &app,
        &id,
        r#"{"free_text":"Hold until the apply is verified"}"#,
    )
    .await;
    assert_eq!(answered["delivery_status"], "delivered");
    let mut status = String::new();
    for _ in 0..50 {
        status = followup_status(&get_active(&app).await, &id);
        if status == "failed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        status, "failed",
        "dispatch failure must stay visible on the card"
    );

    let retry = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/notifications/{id}/followup/retry"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    let mut dispatched = 0;
    for _ in 0..50 {
        dispatched = count_cmd(&argv_log, "dispatch");
        if dispatched >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        dispatched >= 2,
        "retry should invoke dispatch again, got {dispatched}"
    );
    let mut status = String::new();
    for _ in 0..50 {
        status = followup_status(&get_active(&app).await, &id);
        if status == "working" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(status, "working");
    rt.shutdown().await;
}
