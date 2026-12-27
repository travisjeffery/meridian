#![cfg(unix)]

use meridian_harness::agy::AgyStreamJsonHarness;
use meridian_harness::pi::{PiJsonHarness, PiRpcHarness};
use meridian_harness::{AgentHarness, HarnessError, HarnessEvent, HarnessPolicy, StepRequest};
use meridian_types::{
    CapabilityMask, HarnessExecutionMode, ModelTier, ResolvedHarnessPolicyConfig, SecretScrubber,
    ThreadId, TurnId,
};
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn write_exec(path: &std::path::Path, content: &str) {
    std::fs::write(path, content).expect("write fake harness script");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("chmod +x");
}

fn unsandboxed_policy(meridian_url: Option<String>) -> HarnessPolicy {
    let policy = HarnessPolicy::from_resolved(ResolvedHarnessPolicyConfig {
        execution_mode: HarnessExecutionMode::Unsandboxed,
        ..Default::default()
    });
    match meridian_url {
        Some(url) => policy.with_meridian_url(Some(url)),
        None => policy,
    }
}

fn base_req(scratch: std::path::PathBuf) -> StepRequest {
    StepRequest {
        thread_id: ThreadId::from_parts(1, 1),
        turn_id: TurnId::from_parts(1, 2),
        tier: ModelTier::T1Balanced,
        system_prompt: "You are Meridian.".into(),
        compiled_prompt: "FULL_CONTEXT_WITH_SKILLS_AND_MEMORIES\n\nUser: hi".into(),
        user_message: "hi".into(),
        resumed_prompt: None,
        attachments: Vec::new(),
        external_conversation_id: None,
        model_override: None,
        effort_override: None,
        timeout_secs: 15,
        idle_timeout_secs: Some(5),
        scratch_cwd: scratch,
        capability_mask: CapabilityMask::READ_ONLY,
    }
}

#[tokio::test]
async fn agy_idle_timeout_resets_on_progress_and_passes_print_timeout_zero() {
    let tmp = tempdir().unwrap();
    let argv_file = tmp.path().join("argv.txt");
    let fake_agy = tmp.path().join("fake-agy.sh");
    // Emits active tool_use progress every 0.4s for ~1.6s, exceeding the 1s idle timeout
    // while continuously making progress, then finishes cleanly.
    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             printf '%s\\n' \"$@\" > \"{}\"\n\
             printf '{{\"event\":\"init\",\"conversation_id\":\"conv-idle-ok\"}}\\n'\n\
             sleep 0.4\n\
             printf '{{\"event\":\"step_update\",\"step_update\":{{\"step_type\":\"tool\",\"state\":\"ACTIVE\",\"tool_name\":\"read_file\"}}}}\\n'\n\
             sleep 0.4\n\
             printf '{{\"event\":\"step_update\",\"step_update\":{{\"step_type\":\"tool\",\"state\":\"ACTIVE\",\"tool_name\":\"run_command\"}}}}\\n'\n\
             sleep 0.4\n\
             printf '{{\"event\":\"message\",\"role\":\"assistant\",\"content\":\"progress_complete\",\"delta\":true}}\\n'\n\
             sleep 0.4\n\
             printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"progress_complete\"}}}}\\n'\n",
            argv_file.display()
        ),
    );

    let harness = AgyStreamJsonHarness::with_policy(
        fake_agy.to_string_lossy().into_owned(),
        None,
        None,
        Arc::new(SecretScrubber::new()),
        unsandboxed_policy(None),
    );

    let mut req = base_req(tmp.path().join("scratch"));
    std::fs::create_dir_all(&req.scratch_cwd).unwrap();
    req.idle_timeout_secs = Some(1);
    req.timeout_secs = 15;

    let (tx, mut rx) = mpsc::channel::<HarnessEvent>(64);
    let drain = tokio::spawn(async move {
        let mut status_count = 0usize;
        while let Some(ev) = rx.recv().await {
            if matches!(ev, HarnessEvent::Status { .. }) {
                status_count += 1;
            }
        }
        status_count
    });

    let usage = harness
        .execute_step(req, tx, CancellationToken::new())
        .await
        .expect("active progress should reset idle timeout and succeed");
    let status_count = drain.await.unwrap();

    assert_eq!(usage.full_text, "progress_complete");
    assert_eq!(
        usage.external_conversation_id.as_deref(),
        Some("conv-idle-ok")
    );
    assert!(
        status_count >= 2,
        "expected tool_use progress status events, got {status_count}"
    );

    let argv = std::fs::read_to_string(&argv_file).unwrap();
    let lines: Vec<&str> = argv.lines().collect();
    let pt_idx = lines
        .iter()
        .position(|l| *l == "--print-timeout")
        .expect("--print-timeout must be passed");
    assert_eq!(
        lines.get(pt_idx + 1).copied(),
        Some("0s"),
        "agy must be invoked with --print-timeout 0s so Meridian manages idle + ceiling timeouts"
    );
    assert!(
        !lines.contains(&"--sandbox"),
        "unsandboxed mode must omit --sandbox"
    );
    assert!(
        !lines.contains(&"--dangerously-skip-permissions"),
        "never pass --dangerously-skip-permissions"
    );
}

#[tokio::test]
async fn agy_fails_with_idle_timeout_when_stalled_and_overall_ceiling_when_runaway() {
    let tmp = tempdir().unwrap();

    // 1. Silent hang -> IdleTimedOut
    let stall_agy = tmp.path().join("stall-agy.sh");
    write_exec(
        &stall_agy,
        "#!/usr/bin/env sh\n\
         printf '{\"event\":\"init\",\"conversation_id\":\"conv-stall\"}\\n'\n\
         sleep 10\n",
    );
    let stall_harness = AgyStreamJsonHarness::with_policy(
        stall_agy.to_string_lossy().into_owned(),
        None,
        None,
        Arc::new(SecretScrubber::new()),
        unsandboxed_policy(None),
    );
    let mut req1 = base_req(tmp.path().join("scratch1"));
    std::fs::create_dir_all(&req1.scratch_cwd).unwrap();
    req1.idle_timeout_secs = Some(1);
    req1.timeout_secs = 20;
    let (tx1, _rx1) = mpsc::channel(16);
    let err1 = stall_harness
        .execute_step(req1, tx1, CancellationToken::new())
        .await
        .expect_err("stalled agy must fail with IdleTimedOut");
    assert!(
        matches!(err1, HarnessError::IdleTimedOut { idle_secs: 1, .. }),
        "expected IdleTimedOut, got: {err1:?}"
    );

    // 2. Chatty infinite runaway -> overall ceiling TimedOut
    let runaway_agy = tmp.path().join("runaway-agy.sh");
    write_exec(
        &runaway_agy,
        "#!/usr/bin/env sh\n\
         while true; do\n\
           printf '{\"event\":\"tool_use\",\"name\":\"loop\"}\\n'\n\
           sleep 0.25\n\
         done\n",
    );
    let runaway_harness = AgyStreamJsonHarness::with_policy(
        runaway_agy.to_string_lossy().into_owned(),
        None,
        None,
        Arc::new(SecretScrubber::new()),
        unsandboxed_policy(None),
    );
    let mut req2 = base_req(tmp.path().join("scratch2"));
    std::fs::create_dir_all(&req2.scratch_cwd).unwrap();
    req2.idle_timeout_secs = Some(10);
    req2.timeout_secs = 2;
    let (tx2, _rx2) = mpsc::channel(32);
    let err2 = runaway_harness
        .execute_step(req2, tx2, CancellationToken::new())
        .await
        .expect_err("runaway active agy must stop at overall ceiling");
    assert!(
        matches!(err2, HarnessError::TimedOut(2)),
        "expected overall ceiling TimedOut(2), got: {err2:?}"
    );
}

#[tokio::test]
async fn unsandboxed_forwards_user_env_strips_secrets_and_pi_receives_full_context() {
    let tmp = tempdir().unwrap();
    let env_log = tmp.path().join("env.txt");
    let settings_copy = tmp.path().join("settings-copy.json");
    let fake_agy = tmp.path().join("env-agy.sh");
    write_exec(
        &fake_agy,
        &format!(
            "#!/usr/bin/env sh\n\
             env > \"{}\"\n\
             prev=\"\"\n\
             for a in \"$@\"; do\n\
               if [ \"$prev\" = \"--settings\" ]; then printf '%s' \"$a\" > \"{}\"; fi\n\
               prev=\"$a\"\n\
             done\n\
             printf '{{\"event\":\"result\",\"result\":{{\"status\":\"SUCCESS\",\"response\":\"env_ok\"}}}}\\n'\n",
            env_log.display(),
            settings_copy.display()
        ),
    );

    // Inject both safe runtime vars and forbidden secrets into parent env temporarily
    // SAFETY: scoped test process env manipulation for subprocess isolation check.
    unsafe {
        std::env::set_var("XDG_RUNTIME_DIR", "/run/user/1000");
        std::env::set_var("MCP_MUX_TOKEN", "super-secret-mux-token-never-leak");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "aws-secret-never-leak");
    }

    let harness = AgyStreamJsonHarness::with_policy(
        fake_agy.to_string_lossy().into_owned(),
        None,
        None,
        Arc::new(SecretScrubber::new()),
        unsandboxed_policy(Some("http://127.0.0.1:8788".into())),
    );
    let req = base_req(tmp.path().join("scratch"));
    std::fs::create_dir_all(&req.scratch_cwd).unwrap();
    let (tx, _rx) = mpsc::channel(16);
    harness
        .execute_step(req, tx, CancellationToken::new())
        .await
        .expect("env probe agy succeeds");

    let env_txt = std::fs::read_to_string(&env_log).unwrap();
    assert!(env_txt.contains("XDG_RUNTIME_DIR=/run/user/1000"));
    assert!(env_txt.contains("MERIDIAN_URL=http://127.0.0.1:8788"));
    assert!(env_txt.contains("PATH="));
    assert!(!env_txt.contains("MCP_MUX_TOKEN"));
    assert!(!env_txt.contains("super-secret-mux-token-never-leak"));
    assert!(!env_txt.contains("AWS_SECRET_ACCESS_KEY"));

    let settings: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&settings_copy).unwrap()).unwrap();
    assert_eq!(settings["toolPermission"], "always-proceed");
    assert_eq!(settings["allowNonWorkspaceAccess"], true);
    assert!(
        settings["permissions"]["deny"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "mcp(*)")
    );

    // Verify pi fallback (supports_conversation_resume == false) omits --no-tools in unsandboxed,
    // keeps --no-mcp and --exclude-tools mcp__*, and delivers full compiled_prompt (skills + memories).
    let pi_argv = tmp.path().join("pi-argv.txt");
    let fake_pi = tmp.path().join("fake-pi.sh");
    write_exec(
        &fake_pi,
        &format!(
            "#!/usr/bin/env sh\n\
             printf '%s\\n' \"$@\" > \"{}\"\n\
             printf '{{\"type\":\"message_end\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"pi_ok\"}}]}}}}\\n'\n",
            pi_argv.display()
        ),
    );
    let pi_harness = PiJsonHarness::with_policy(
        fake_pi.to_string_lossy().into_owned(),
        Some("meta".into()),
        Some("muse-spark-1.2".into()),
        Arc::new(SecretScrubber::new()),
        unsandboxed_policy(None),
    );
    assert!(!pi_harness.capabilities().supports_conversation_resume);
    assert_eq!(
        unsandboxed_policy(None).mode(),
        HarnessExecutionMode::Unsandboxed
    );
    let mut pi_req = base_req(tmp.path().join("scratch-pi"));
    std::fs::create_dir_all(&pi_req.scratch_cwd).unwrap();
    pi_req.external_conversation_id = Some("ignored-by-non-resuming-pi".into());
    pi_req.resumed_prompt = Some("DELTA_ONLY_PROMPT".into());
    let (ptx, _prx) = mpsc::channel(16);
    let pi_res = pi_harness
        .execute_step(pi_req.clone(), ptx, CancellationToken::new())
        .await
        .expect("pi json step succeeds");
    assert_eq!(pi_res.full_text, "pi_ok");

    let pi_args = std::fs::read_to_string(&pi_argv).unwrap();
    assert!(pi_args.contains("--no-mcp"));
    assert!(pi_args.contains("mcp__*"));
    assert!(!pi_args.contains("--no-tools"));
    assert!(
        pi_args.contains("FULL_CONTEXT_WITH_SKILLS_AND_MEMORIES"),
        "non-resuming pi must receive full compiled_prompt, got: {pi_args}"
    );

    // And if any pi path ever resumes, PiRpcHarness::build_prompt_command_with_resume uses resumed_prompt!
    let rpc_resumed = PiRpcHarness::build_prompt_command_with_resume(&pi_req, true);
    assert_eq!(rpc_resumed["message"], "DELTA_ONLY_PROMPT");
    let rpc_fresh = PiRpcHarness::build_prompt_command_with_resume(&pi_req, false);
    assert_eq!(rpc_fresh["message"], pi_req.compiled_prompt);
}
