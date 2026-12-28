#![cfg(unix)]

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use meridian_mcp::McpMuxClient;
use meridian_server::{AppState, RuntimeHandle, build_router};
use meridian_storage::Storage;
use meridian_types::{
    ApprovalState, EventPayload, HarnessExecutionMode, HarnessKind, MeridianConfig, ModelTier,
    SecretScrubber, ThreadId, TurnState,
};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tower::ServiceExt;

fn write_exec(path: &Path, content: &str) {
    std::fs::write(path, content).expect("write script");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("chmod +x");
}

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

fn base_isolated_config(tmp: &Path, fake_agy: &Path) -> MeridianConfig {
    let mut cfg = MeridianConfig {
        data_dir: tmp.join("data"),
        ..MeridianConfig::default()
    };
    cfg.skills.skills_dir = tmp.join("skills");
    std::fs::create_dir_all(&cfg.skills.skills_dir).unwrap();
    cfg.mcp.token_path = tmp.join("no-token");
    cfg.harness.primary = HarnessKind::AgyStreamJson;
    cfg.harness.agy_bin = fake_agy.to_string_lossy().into_owned();
    cfg.harness.execution_mode = HarnessExecutionMode::Unsandboxed;
    cfg.proactive.seed_defaults = false;
    cfg.proactive.auto_title_enabled = false;
    cfg.watches.enabled = false;
    cfg.notifications.enable_dbus = false;
    cfg.quartermaster.enabled = true;
    cfg.quartermaster.require_approval_for_dispatch = true;
    cfg
}

async fn wait_until<F>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("condition not met within {:?}", timeout);
}

#[tokio::test]
async fn background_promotion_queues_followups_supports_queue_and_turn_cancel_and_drains_cleanly() {
    let tmp = tempdir().unwrap();
    let gate_file = tmp.path().join("release-turn1");
    let gate_cancel = tmp.path().join("release-turn3");
    let count_file = tmp.path().join("call-count.txt");
    let active_lock = tmp.path().join("active.lock");
    let overlap_flag = tmp.path().join("overlap.txt");
    let fake_agy = tmp.path().join("fake-agy.sh");

    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             if [ -f \"{active}\" ]; then echo OVERLAP >> \"{overlap}\"; fi\n\
             touch \"{active}\"\n\
             trap 'rm -f \"{active}\"' EXIT\n\
             n=0\n\
             if [ -f \"{count}\" ]; then n=$(cat \"{count}\"); fi\n\
             n=$((n + 1))\n\
             printf '%s' \"$n\" > \"{count}\"\n\
             printf '{{\"event\":\"init\",\"conversation_id\":\"conv-bg-queue\"}}\\n'\n\
             if [ \"$n\" = \"1\" ]; then\n\
               while [ ! -f \"{gate1}\" ]; do\n\
                 printf '{{\"event\":\"tool_use\",\"name\":\"working\"}}\\n'\n\
                 sleep 0.2\n\
               done\n\
               printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"BG_TURN1_DONE\"}}}}\\n'\n\
             elif [ \"$n\" = \"2\" ]; then\n\
               printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"QUEUED_TURN2_DONE\"}}}}\\n'\n\
             else\n\
               while [ ! -f \"{gate3}\" ]; do\n\
                 printf '{{\"event\":\"tool_use\",\"name\":\"cancellable\"}}\\n'\n\
                 sleep 0.2\n\
               done\n\
               printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"SHOULD_BE_CANCELLED\"}}}}\\n'\n\
             fi\n",
            active = active_lock.display(),
            overlap = overlap_flag.display(),
            count = count_file.display(),
            gate1 = gate_file.display(),
            gate3 = gate_cancel.display(),
        ),
    );

    let mut cfg = base_isolated_config(tmp.path(), &fake_agy);
    cfg.harness.background_promote_after_secs = 1;
    cfg.harness.turn_idle_timeout_secs = 10;
    cfg.harness.turn_max_duration_secs = 30;

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime =
        RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new())).unwrap();
    let app = build_router(AppState::new(runtime.clone()));

    let thread_id = runtime
        .create_thread(
            "Background & Queue".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();

    // 1. Start Turn 1 via HTTP POST /messages
    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "text": "Slow foreground turn" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::ACCEPTED);
    let r1_json = json_body(r1).await;
    assert_eq!(r1_json["queued"], false);
    let turn1_id = r1_json["turn_id"].as_str().unwrap().to_string();

    // Wait for automatic background promotion after ~1s
    wait_until(Duration::from_secs(6), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id.to_string() == turn1_id && t.backgrounded)
    })
    .await;

    // Verify in-thread system notice was recorded
    let msgs_bg = storage.list_messages(thread_id).unwrap();
    assert!(
        msgs_bg
            .iter()
            .any(|m| m.role == "system" && m.content_text.contains("background")),
        "expected system notice when turn moved to background, got: {msgs_bg:?}"
    );

    // 2. While Turn 1 is running in background, send two follow-up messages -> both queue FIFO
    let q1_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "text": "Follow-up #1" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(q1_resp.status(), StatusCode::ACCEPTED);
    let q1_json = json_body(q1_resp).await;
    assert_eq!(q1_json["queued"], true);
    assert_eq!(q1_json["queue_position"], 1);

    let q2_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "text": "Follow-up #2 to cancel" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(q2_resp.status(), StatusCode::ACCEPTED);
    let q2_json = json_body(q2_resp).await;
    assert_eq!(q2_json["queued"], true);
    assert_eq!(q2_json["queue_position"], 2);
    let q2_id = q2_json["queue_id"].as_str().unwrap().to_string();

    // Thread detail exposes queued_messages visibly
    let detail_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/threads/{thread_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let detail_json = json_body(detail_resp).await;
    assert_eq!(detail_json["queued_messages"].as_array().unwrap().len(), 2);

    // Cancel follow-up #2 via DELETE /queue/{queue_id}
    let del_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/api/v1/threads/{thread_id}/queue/{q2_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);
    assert_eq!(storage.list_queued_messages(thread_id).unwrap().len(), 1);

    // Confirm follow-up #1 has NOT overlapped Turn 1
    assert_eq!(std::fs::read_to_string(&count_file).unwrap().trim(), "1");

    // 3. Release Turn 1 -> Turn 1 finishes and queued follow-up #1 drains automatically!
    std::fs::write(&gate_file, "go").unwrap();
    wait_until(Duration::from_secs(8), || {
        let msgs = storage.list_messages(thread_id).unwrap_or_default();
        msgs.iter()
            .any(|m| m.content_text.contains("BG_TURN1_DONE"))
            && msgs
                .iter()
                .any(|m| m.content_text.contains("QUEUED_TURN2_DONE"))
    })
    .await;

    assert!(
        !overlap_flag.exists(),
        "queued follow-up must NEVER overlap the running background turn"
    );
    assert!(storage.list_queued_messages(thread_id).unwrap().is_empty());

    // 4. Start Turn 3, wait for background promotion, then cancel via POST /turns/{turn_id}/cancel
    let r3 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id}/messages"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "text": "Cancellable background turn" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::ACCEPTED);
    let turn3_id = json_body(r3).await["turn_id"].as_str().unwrap().to_string();

    wait_until(Duration::from_secs(6), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id.to_string() == turn3_id && t.backgrounded)
    })
    .await;

    let cancel_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/api/v1/threads/{thread_id}/turns/{turn3_id}/cancel"
                ))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "reason": "user_cancelled_bg" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::OK);

    wait_until(Duration::from_secs(6), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id.to_string() == turn3_id && t.state == TurnState::Interrupted)
    })
    .await;

    let final_msgs = storage.list_messages(thread_id).unwrap();
    assert!(
        final_msgs.iter().any(
            |m| m.role == "system" && m.model.as_deref() == Some("system:background_cancelled")
        ),
        "expected cancellation system notice in thread"
    );

    runtime.shutdown().await;
}

#[tokio::test]
async fn daemon_restart_reports_interrupted_turn_in_thread_clears_queue_and_unblocks_chat() {
    let tmp = tempdir().unwrap();
    let started_flag = tmp.path().join("started");
    let fake_agy = tmp.path().join("hang-agy.sh");
    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             touch \"{}\"\n\
             printf '{{\"event\":\"init\",\"conversation_id\":\"conv-restart\"}}\\n'\n\
             if [ \"$1\" = \"--fast\" ]; then exit 0; fi\n\
             sleep 30\n",
            started_flag.display()
        ),
    );

    let mut cfg = base_isolated_config(tmp.path(), &fake_agy);
    cfg.harness.background_promote_after_secs = 1;
    cfg.harness.turn_idle_timeout_secs = 60;
    cfg.harness.turn_max_duration_secs = 120;

    let storage1 = Storage::open(&cfg.data_dir).unwrap();
    let mcp1 = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt1 = RuntimeHandle::spawn(
        cfg.clone(),
        storage1.clone(),
        mcp1,
        Arc::new(SecretScrubber::new()),
    )
    .unwrap();

    let thread_id = rt1
        .create_thread(
            "Restart Resilience".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();
    let turn1_id = rt1
        .submit_user_message(
            thread_id,
            "Long work before restart".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();

    // Wait until backgrounded and process started
    wait_until(Duration::from_secs(6), || {
        started_flag.exists()
            && storage1
                .list_turns(thread_id)
                .unwrap_or_default()
                .into_iter()
                .any(|t| t.turn_id == turn1_id && t.backgrounded)
    })
    .await;

    // Queue a follow-up before restart
    let q_res = rt1
        .submit_or_queue_user_message(
            thread_id,
            "Queued before restart".into(),
            Vec::new(),
            None,
            "test".into(),
            false,
        )
        .await
        .unwrap();
    assert!(matches!(
        q_res,
        meridian_server::runtime::SubmitMessageResult::Queued { .. }
    ));

    // Simulate daemon shutdown & restart with a fast responding binary for post-restart turn
    rt1.shutdown().await;
    drop(storage1);

    let fast_agy = tmp.path().join("fast-agy.sh");
    write_exec(
        &fast_agy,
        "#!/usr/bin/env sh\n\
         printf '{\"event\":\"result\",\"result\":{\"status\":\"SUCCESS\",\"response\":\"POST_RESTART_OK\"}}\\n'\n",
    );
    cfg.harness.agy_bin = fast_agy.to_string_lossy().into_owned();

    let storage2 = Storage::open(&cfg.data_dir).unwrap();
    let mcp2 = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt2 =
        RuntimeHandle::spawn(cfg, storage2.clone(), mcp2, Arc::new(SecretScrubber::new())).unwrap();

    // Verify turn 1 is Interrupted, thread is NOT stuck, restart notice is in thread, queue cleared
    let thread = storage2
        .list_threads(true)
        .unwrap()
        .into_iter()
        .find(|t| t.thread_id == thread_id)
        .unwrap();
    assert_eq!(
        thread.active_turn_id, None,
        "thread must not remain stuck after restart"
    );
    let t1 = storage2
        .list_turns(thread_id)
        .unwrap()
        .into_iter()
        .find(|t| t.turn_id == turn1_id)
        .unwrap();
    assert_eq!(t1.state, TurnState::Interrupted);
    assert_eq!(t1.reason.as_deref(), Some("daemon_restarted"));

    let msgs = storage2.list_messages(thread_id).unwrap();
    assert!(
        msgs.iter()
            .any(|m| m.role == "system" && m.content_text.contains("restarted")),
        "expected daemon restart notice in thread messages, got: {msgs:?}"
    );
    assert!(storage2.list_queued_messages(thread_id).unwrap().is_empty());

    // Thread is immediately usable for a new turn
    rt2.submit_user_message(thread_id, "Are you back?".into(), None, "test".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage2
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("POST_RESTART_OK"))
    })
    .await;

    rt2.shutdown().await;
}

#[tokio::test]
async fn multi_step_request_routes_to_background_worker_with_long_limit_and_keeps_qm_gates() {
    let tmp = tempdir().unwrap();
    let call_log = tmp.path().join("worker-calls.txt");
    let fake_agy = tmp.path().join("worker-agy.sh");
    // Sleep 2.2s (> legacy turn_timeout_secs=1) while reporting progress to prove worker is NOT
    // clamped to turn_timeout_secs!
    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             echo \"CALLED\" >> \"{}\"\n\
             printf '{{\"event\":\"init\",\"conversation_id\":\"conv-worker\"}}\\n'\n\
             sleep 1.1\n\
             printf '{{\"event\":\"tool_use\",\"name\":\"cargo_build\"}}\\n'\n\
             sleep 1.1\n\
             printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"WORKER_BATCH_COMPLETE\"}}}}\\n'\n",
            call_log.display()
        ),
    );

    let mut cfg = base_isolated_config(tmp.path(), &fake_agy);
    // Legacy turn_timeout_secs intentionally tiny; worker must use worker_max_duration_secs (set to 3600s here)!
    cfg.harness.turn_timeout_secs = 1;
    cfg.harness.worker_idle_timeout_secs = 600;
    cfg.harness.worker_max_duration_secs = 3_600;
    cfg.harness.background_promote_after_secs = 120;

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime =
        RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new())).unwrap();

    let thread_id = runtime
        .create_thread(
            "Blood Batch".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();

    // 1. Reproduce the real failure request ("build the next 10 Blood packages")
    let turn_id = runtime
        .submit_user_message(
            thread_id,
            "Build the next 10 Blood packages and test them".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();

    // Immediately backgrounded with a Meridian Subagent work graph node carrying 3600s wall clock!
    let snap = runtime.work_snapshot().await.unwrap();
    let worker_node = snap
        .nodes
        .iter()
        .find(|n| n.turn_id == turn_id)
        .expect("multi-step request must spawn a Meridian background worker node");
    assert_eq!(worker_node.budget_lease.max_wall_clock_ms, 3_600_000);

    // Wait for worker (> 2.2s) to finish and post result back to the SAME thread!
    wait_until(Duration::from_secs(10), || {
        storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.role == "assistant" && m.content_text.contains("WORKER_BATCH_COMPLETE"))
    })
    .await;

    let turn_rec = storage
        .list_turns(thread_id)
        .unwrap()
        .into_iter()
        .find(|t| t.turn_id == turn_id)
        .unwrap();
    assert!(turn_rec.backgrounded);
    assert_eq!(turn_rec.state, TurnState::Completed);

    // 2. Read-only question with a count ("List the next 10 Blood packages?") stays foreground!
    let ro_turn_id = runtime
        .submit_user_message(
            thread_id,
            "List the next 10 Blood packages?".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();
    wait_until(Duration::from_secs(10), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id == ro_turn_id && t.state == TurnState::Completed)
    })
    .await;
    let snap_after = runtime.work_snapshot().await.unwrap();
    assert!(
        !snap_after.nodes.iter().any(|n| n.turn_id == ro_turn_id),
        "read-only question must NOT spawn a background worker"
    );

    // 3. Quartermaster dispatch approval gate & /qm restrictions remain strictly enforced
    let qm_dispatch_turn = runtime
        .submit_user_message(
            thread_id,
            "/qm dispatch t-fake-test-task".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();
    wait_until(Duration::from_secs(5), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id == qm_dispatch_turn && t.state == TurnState::Completed)
    })
    .await;
    let staged = storage
        .list_outbox_intents(Some(ApprovalState::PendingReview))
        .unwrap();
    assert!(
        staged
            .iter()
            .any(|i| i.server == "quartermaster" && i.tool_name == "dispatch"),
        "require_approval_for_dispatch must remain enforced"
    );
    // /qm note must still be rejected
    let qm_note_turn = runtime
        .submit_user_message(
            thread_id,
            "/qm note t-fake-test-task hello".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();
    wait_until(Duration::from_secs(5), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id == qm_note_turn && t.state == TurnState::Completed)
    })
    .await;
    let note_reply = storage
        .list_messages(thread_id)
        .unwrap()
        .into_iter()
        .find(|m| m.turn_id == qm_note_turn && m.role == "assistant")
        .unwrap();
    assert!(
        note_reply.content_text.contains("Quartermaster Error"),
        "/qm note must remain forbidden, got: {}",
        note_reply.content_text
    );

    runtime.shutdown().await;
}

#[tokio::test]
async fn model_bg_directive_hands_off_to_meridian_background_worker() {
    let tmp = tempdir().unwrap();
    let count_file = tmp.path().join("bg-dir-count.txt");
    let fake_agy = tmp.path().join("bg-dir-agy.sh");
    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             n=0\n\
             if [ -f \"{count}\" ]; then n=$(cat \"{count}\"); fi\n\
             n=$((n + 1))\n\
             printf '%s' \"$n\" > \"{count}\"\n\
             if [ \"$n\" = \"1\" ]; then\n\
               printf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"```meridian-bg\\n{{\\\"objective\\\":\\\"Complete deep refactor\\\",\\\"summary\\\":\\\"Handing off refactor to background worker.\\\"}}\\n```\"}}}}'\n\
             else\n\
               printf '%s\\n' '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"DIRECTIVE_BG_WORKER_RESULT\"}}}}'\n\
             fi\n",
            count = count_file.display()
        ),
    );

    let cfg = base_isolated_config(tmp.path(), &fake_agy);
    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime =
        RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new())).unwrap();

    let thread_id = runtime
        .create_thread(
            "Model BG Directive".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();
    let turn_id = runtime
        .submit_user_message(
            thread_id,
            "Please help with this project".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();

    wait_until(Duration::from_secs(8), || {
        storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.role == "assistant" && m.content_text.contains("DIRECTIVE_BG_WORKER_RESULT"))
    })
    .await;

    let turn_rec = storage
        .list_turns(thread_id)
        .unwrap()
        .into_iter()
        .find(|t| t.turn_id == turn_id)
        .unwrap();
    assert!(turn_rec.backgrounded);
    assert_eq!(turn_rec.state, TurnState::Completed);

    runtime.shutdown().await;
}

#[tokio::test]
async fn resumed_agy_conversation_delivers_only_new_or_changed_context_across_restarts_and_tracks_skill_loaded_accurately()
 {
    let tmp = tempdir().unwrap();
    let calls_dir = tmp.path().join("calls");
    std::fs::create_dir_all(&calls_dir).unwrap();
    let fail_next_flag = tmp.path().join("fail-next");
    let fake_agy = tmp.path().join("record-agy.sh");

    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             n=$(ls \"{calls}\"/*.prompt 2>/dev/null | wc -l | tr -d ' ')\n\
             n=$((n + 1))\n\
             conv=\"\"\n\
             prompt=\"\"\n\
             prev=\"\"\n\
             for a in \"$@\"; do\n\
               if [ \"$prev\" = \"--conversation\" ]; then conv=\"$a\"; fi\n\
               if [ \"$prev\" = \"--print\" ]; then prompt=\"$a\"; fi\n\
               prev=\"$a\"\n\
             done\n\
             printf '%s' \"$conv\" > \"{calls}/call-$n.conv\"\n\
             printf '%s' \"$prompt\" > \"{calls}/call-$n.prompt\"\n\
             if [ -f \"{fail_flag}\" ]; then\n\
               rm -f \"{fail_flag}\"\n\
               echo 'simulated failure' >&2\n\
               exit 1\n\
             fi\n\
             printf '{{\"event\":\"init\",\"conversation_id\":\"conv-resumed-123\"}}\\n'\n\
             printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"REPLY_CALL_%s\"}}}}\\n' \"$n\"\n",
            calls = calls_dir.display(),
            fail_flag = fail_next_flag.display(),
        ),
    );

    let mut cfg = base_isolated_config(tmp.path(), &fake_agy);
    let sys_prompt_path = tmp.path().join("system-prompt.md");
    std::fs::write(&sys_prompt_path, "OPERATOR_INSTRUCTIONS_V1").unwrap();
    cfg.system_prompt_file = Some(sys_prompt_path.clone());

    // Create skills matching the failure evidence (`blood-and-nomak-dev` & `quartermaster-workflow`)
    let blood_skill = cfg.skills.skills_dir.join("blood-and-nomak-dev.md");
    std::fs::write(
        &blood_skill,
        "---\nid: blood-and-nomak-dev\ntitle: Blood and Nomak Dev\ndescription: Blood language and nomak build workflow\ntags: [blood, nomak, packages]\n---\nBLOOD_SKILL_BODY_V1: use /data/src/blood and ~/.blood/bin/blood.\n",
    )
    .unwrap();
    let qm_skill = cfg.skills.skills_dir.join("quartermaster-workflow.md");
    std::fs::write(
        &qm_skill,
        "---\nid: quartermaster-workflow\ntitle: Quartermaster Workflow\ndescription: Quartermaster task workflow\ntags: [quartermaster, tasks]\n---\nQM_SKILL_BODY_V1: inspect quartermaster tasks cleanly.\n",
    )
    .unwrap();
    let fail_skill = cfg.skills.skills_dir.join("failing-delivery-skill.md");
    std::fs::write(
        &fail_skill,
        "---\nid: failing-delivery-skill\ntitle: Failing Delivery Skill\ndescription: Skill used to verify failed delivery\ntags: [failytrigger99]\n---\nFAIL_SKILL_BODY_NEVER_LOADED\n",
    )
    .unwrap();

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt1 = RuntimeHandle::spawn(
        cfg.clone(),
        storage.clone(),
        mcp,
        Arc::new(SecretScrubber::new()),
    )
    .unwrap();

    let thread_id = rt1
        .create_thread(
            "Resumed Context".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();

    // Helper to count skill_loaded events for a given skill_id on thread_id
    let count_skill_loaded = |st: &Storage, tid: ThreadId, sid: &str| -> usize {
        st.load_all_events()
            .unwrap()
            .into_iter()
            .filter(|ev| {
                ev.thread_id == Some(tid)
                    && matches!(&ev.payload, EventPayload::SkillLoaded { skill_id, .. } if skill_id == sid)
            })
            .count()
    };

    // Turn 1: fresh conversation, no skill triggered
    rt1.submit_user_message(thread_id, "Hello Meridian".into(), None, "test".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("REPLY_CALL_1"))
    })
    .await;
    assert_eq!(
        std::fs::read_to_string(calls_dir.join("call-1.conv")).unwrap(),
        ""
    );
    assert!(
        std::fs::read_to_string(calls_dir.join("call-1.prompt"))
            .unwrap()
            .contains("OPERATOR_INSTRUCTIONS_V1")
    );
    assert_eq!(
        count_skill_loaded(&storage, thread_id, "blood-and-nomak-dev"),
        0
    );

    // Turn 2: resumed conversation triggering BOTH blood-and-nomak-dev & quartermaster-workflow!
    rt1.submit_user_message(
        thread_id,
        "Check blood packages and quartermaster status".into(),
        None,
        "test".into(),
    )
    .await
    .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("REPLY_CALL_2"))
    })
    .await;
    assert_eq!(
        std::fs::read_to_string(calls_dir.join("call-2.conv")).unwrap(),
        "conv-resumed-123"
    );
    let p2 = std::fs::read_to_string(calls_dir.join("call-2.prompt")).unwrap();
    assert!(
        p2.contains("BLOOD_SKILL_BODY_V1"),
        "Turn 2 resumed prompt MUST include newly matched blood-and-nomak-dev skill, got: {p2}"
    );
    assert!(
        p2.contains("QM_SKILL_BODY_V1"),
        "Turn 2 resumed prompt MUST include newly matched quartermaster-workflow skill, got: {p2}"
    );
    assert!(
        !p2.contains("OPERATOR_INSTRUCTIONS_V1"),
        "Turn 2 resumed prompt must NOT resend unchanged system prompt"
    );
    assert_eq!(
        count_skill_loaded(&storage, thread_id, "blood-and-nomak-dev"),
        1
    );
    assert_eq!(
        count_skill_loaded(&storage, thread_id, "quartermaster-workflow"),
        1
    );

    // Turn 3: resumed conversation with NO new context -> unchanged skills NOT resent!
    rt1.submit_user_message(thread_id, "Any blood updates?".into(), None, "test".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("REPLY_CALL_3"))
    })
    .await;
    let p3 = std::fs::read_to_string(calls_dir.join("call-3.prompt")).unwrap();
    assert!(
        !p3.contains("BLOOD_SKILL_BODY_V1"),
        "unchanged skill must not be resent on Turn 3"
    );
    assert!(
        !p3.contains("QM_SKILL_BODY_V1"),
        "unchanged skill must not be resent on Turn 3"
    );
    assert!(!p3.contains("OPERATOR_INSTRUCTIONS_V1"));

    // Simulate daemon restart (delivery ledger MUST persist in SQLite across restart!)
    rt1.shutdown().await;
    drop(storage);

    let storage2 = Storage::open(&cfg.data_dir).unwrap();
    let mcp2 = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let rt2 = RuntimeHandle::spawn(
        cfg.clone(),
        storage2.clone(),
        mcp2,
        Arc::new(SecretScrubber::new()),
    )
    .unwrap();

    // Turn 4 (after restart, still nothing changed) -> still does NOT resend unchanged skills!
    rt2.submit_user_message(
        thread_id,
        "Still checking blood".into(),
        None,
        "test".into(),
    )
    .await
    .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage2
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("REPLY_CALL_4"))
    })
    .await;
    let p4 = std::fs::read_to_string(calls_dir.join("call-4.prompt")).unwrap();
    assert!(
        !p4.contains("BLOOD_SKILL_BODY_V1"),
        "persisted delivery ledger across restart must avoid resending unchanged skills, got: {p4}"
    );

    // Now edit blood-and-nomak-dev.md, edit system-prompt.md, AND pin a new memory claim!
    std::fs::write(
        &blood_skill,
        "---\nid: blood-and-nomak-dev\ntitle: Blood and Nomak Dev\ndescription: Blood language and nomak build workflow\ntags: [blood, nomak, packages]\n---\nBLOOD_SKILL_BODY_V2_UPDATED\n",
    )
    .unwrap();
    std::fs::write(&sys_prompt_path, "OPERATOR_INSTRUCTIONS_V2_UPDATED").unwrap();
    let app2 = build_router(AppState::new(rt2.clone()));
    let mem_resp = app2
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/memory/claims")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "entity_name": "Travis",
                        "entity_kind": "person",
                        "predicate": "prefers",
                        "content_text": "NEW_PINNED_MEMORY_V2",
                        "pinned": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mem_resp.status(), StatusCode::CREATED);

    // Turn 5: resumed conversation delivers ONLY the changed skill, changed system prompt, and new memory!
    rt2.submit_user_message(thread_id, "Check blood again".into(), None, "test".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage2
            .list_messages(thread_id)
            .unwrap_or_default()
            .iter()
            .any(|m| m.content_text.contains("REPLY_CALL_5"))
    })
    .await;
    let p5 = std::fs::read_to_string(calls_dir.join("call-5.prompt")).unwrap();
    assert!(
        p5.contains("BLOOD_SKILL_BODY_V2_UPDATED"),
        "updated skill body must be sent: {p5}"
    );
    assert!(
        p5.contains("OPERATOR_INSTRUCTIONS_V2_UPDATED"),
        "updated system prompt must be sent: {p5}"
    );
    assert!(
        p5.contains("NEW_PINNED_MEMORY_V2"),
        "new pinned memory must be sent: {p5}"
    );
    assert!(
        !p5.contains("QM_SKILL_BODY_V1"),
        "unchanged quartermaster-workflow skill must NOT be resent on Turn 5"
    );

    // Turn 6: harness fails when delivering failing-delivery-skill -> skill_loaded MUST NOT be logged!
    std::fs::write(&fail_next_flag, "1").unwrap();
    let fail_turn = rt2
        .submit_user_message(
            thread_id,
            "Trigger failytrigger99 now".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();
    wait_until(Duration::from_secs(6), || {
        storage2
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id == fail_turn && t.state == TurnState::Failed)
    })
    .await;
    assert_eq!(
        count_skill_loaded(&storage2, thread_id, "failing-delivery-skill"),
        0,
        "skill_loaded must NOT be emitted when harness failed before delivery"
    );

    rt2.shutdown().await;
}

#[tokio::test]
async fn long_token_heavy_turn_with_final_answer_is_not_budget_exhausted() {
    let tmp = tempdir().unwrap();
    let fake_agy = tmp.path().join("heavy-agy.sh");
    // Reports far more usage than the old chat budget (200k input, 32k output, $0.50) and
    // stays silent inside a tool call for ~2s.
    write_exec(
        &fake_agy,
        "#!/usr/bin/env sh\n\
         printf '{\"event\":\"init\",\"conversation_id\":\"conv-heavy\"}\\n'\n\
         printf '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-heavy\",\"step_index\":3,\"state\":\"ACTIVE\",\"step_type\":\"tool\",\"tool_name\":\"run_command\"}}\\n'\n\
         sleep 2\n\
         printf '{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"conv-heavy\",\"step_index\":3,\"state\":\"DONE\",\"step_type\":\"tool\",\"tool_name\":\"run_command\"}}\\n'\n\
         printf '{\"event\":\"result\",\"result\":{\"conversation_id\":\"conv-heavy\",\"status\":\"SUCCESS\",\"response\":\"HEAVY_TURN_FINAL_ANSWER\",\"usage\":{\"input_tokens\":9000000,\"output_tokens\":900000,\"cache_read_tokens\":4000000}}}\\n'\n",
    );

    let mut cfg = base_isolated_config(tmp.path(), &fake_agy);
    // Defaults: 4h chat ceiling, 8h worker ceiling.
    assert_eq!(cfg.harness.turn_max_duration_secs, 14_400);
    assert_eq!(cfg.harness.worker_max_duration_secs, 28_800);
    cfg.harness.turn_idle_timeout_secs = 1;
    cfg.harness.background_promote_after_secs = 0;

    let chat = meridian_types::BudgetEnvelope::for_chat_turn(cfg.harness.turn_max_duration_secs);
    assert!(chat.max_input_tokens >= 9_000_000);
    assert!(chat.max_output_tokens >= 900_000);
    assert_eq!(chat.max_wall_clock_ms, 14_400_000);
    let worker =
        meridian_types::BudgetEnvelope::for_background_worker(cfg.harness.worker_max_duration_secs);
    assert!(worker.max_input_tokens >= chat.max_input_tokens);
    assert_eq!(worker.max_wall_clock_ms, 28_800_000);

    let storage = Storage::open(&cfg.data_dir).unwrap();
    let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
    let runtime =
        RuntimeHandle::spawn(cfg, storage.clone(), mcp, Arc::new(SecretScrubber::new())).unwrap();
    let thread_id = runtime
        .create_thread(
            "Heavy turn".into(),
            ModelTier::T1Balanced,
            HarnessKind::AgyStreamJson,
        )
        .await
        .unwrap();
    let turn_id = runtime
        .submit_user_message(
            thread_id,
            "Do a long token-heavy job".into(),
            None,
            "test".into(),
        )
        .await
        .unwrap();

    wait_until(Duration::from_secs(15), || {
        storage
            .list_turns(thread_id)
            .unwrap_or_default()
            .into_iter()
            .any(|t| t.turn_id == turn_id && t.state.is_terminal())
    })
    .await;

    let turn_rec = storage
        .list_turns(thread_id)
        .unwrap()
        .into_iter()
        .find(|t| t.turn_id == turn_id)
        .unwrap();
    assert_eq!(
        turn_rec.state,
        TurnState::Completed,
        "token-heavy turn with a final answer must complete, got {:?}",
        turn_rec.state
    );
    assert!(
        storage
            .list_messages(thread_id)
            .unwrap()
            .iter()
            .any(|m| m.role == "assistant" && m.content_text.contains("HEAVY_TURN_FINAL_ANSWER"))
    );
    runtime.shutdown().await;
}
