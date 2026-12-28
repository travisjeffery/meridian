pub use crate::policy::AGY_READ_ONLY_SETTINGS_JSON;
use crate::policy::HarnessPolicy;
use crate::process::{apply_isolated_env_with_extra_and_url, kill_process_group_and_reap};
use crate::{
    AgentHarness, HarnessAttachment, HarnessCapabilities, HarnessError, HarnessEvent, StepRequest,
    StepUsage,
};
use async_trait::async_trait;
use meridian_types::{HarnessKind, SecretScrubber};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Primary chat & worker adapter using `agy --output-format stream-json`.
/// Verified flags against `agy 1.6.1 --help`:
/// - `--output-format stream-json`
/// - `--disable-slash-commands`
/// - `--sandbox` (included in `strict` and `liberal` modes; omitted in `unsandboxed`)
/// - `--settings <policy-derived JSON>` (always includes `"mcp(*)"` in `permissions.deny`)
/// - `--print-timeout <N>s`
/// - `--conversation <id>` (optional resume)
/// - `--model <model>` / `--effort <effort>` (optional)
/// - `--print <prompt>` (takes prompt value directly)
/// NEVER passes `--dangerously-skip-permissions`.
#[derive(Clone)]
pub struct AgyStreamJsonHarness {
    binary: String,
    default_model: Option<String>,
    default_effort: Option<String>,
    scrubber: Arc<SecretScrubber>,
    policy: HarnessPolicy,
}

impl AgyStreamJsonHarness {
    pub fn new(
        binary: String,
        default_model: Option<String>,
        default_effort: Option<String>,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        Self::with_policy(
            binary,
            default_model,
            default_effort,
            scrubber,
            HarnessPolicy::strict(),
        )
    }

    pub fn with_policy(
        binary: String,
        default_model: Option<String>,
        default_effort: Option<String>,
        scrubber: Arc<SecretScrubber>,
        policy: HarnessPolicy,
    ) -> Self {
        Self {
            binary,
            default_model,
            default_effort,
            scrubber,
            policy,
        }
    }

    pub fn policy(&self) -> &HarnessPolicy {
        &self.policy
    }

    pub fn default_model(&self) -> Option<&str> {
        self.default_model.as_deref()
    }

    pub fn default_effort(&self) -> Option<&str> {
        self.default_effort.as_deref()
    }

    /// Builds exact CLI args for `agy`. Exposed for invariant testing (verifies zero forbidden flags).
    pub fn build_args(&self, req: &StepRequest) -> Vec<String> {
        let translated = self.policy.translate_agy_stream_json();
        let mut args = vec![
            "--output-format".to_string(),
            "stream-json".to_string(),
            "--disable-slash-commands".to_string(),
        ];
        if translated.sandbox {
            args.push("--sandbox".to_string());
        }
        args.push("--settings".to_string());
        args.push(translated.settings_json);
        // Disable agy's fixed wall-clock print timeout (`0s` = wait until turn completes);
        // Meridian enforces both the idle (no-progress) timeout and overall wall-clock ceiling
        // directly and reaps the subprocess group on expiry.
        args.push("--print-timeout".to_string());
        args.push("0s".to_string());

        let model = req.model_override.as_ref().or(self.default_model.as_ref());
        if let Some(m) = model.filter(|s| !s.trim().is_empty()) {
            args.push("--model".to_string());
            args.push(m.clone());
        }
        let effort = req
            .effort_override
            .as_ref()
            .or(self.default_effort.as_ref());
        if let Some(e) = effort.filter(|s| !s.trim().is_empty()) {
            args.push("--effort".to_string());
            args.push(e.clone());
        }
        if let Some(conv) = req
            .external_conversation_id
            .as_ref()
            .filter(|s| !s.trim().is_empty())
        {
            args.push("--conversation".to_string());
            args.push(conv.clone());
        }

        for dir in unique_image_attachment_dirs(&req.attachments) {
            args.push("--add-dir".to_string());
            args.push(dir);
        }

        // Prompt is passed attached to --print (verified with agy 1.6.1: --print takes the prompt).
        // When resuming an existing conversation, send the delta-context resumed_prompt when
        // provided so newly selected/changed skills, new memories, and prompt updates are delivered.
        let base_prompt = if req.external_conversation_id.is_some() {
            req.resumed_prompt
                .as_deref()
                .unwrap_or(req.user_message.as_str())
        } else {
            req.compiled_prompt.as_str()
        };
        let prompt = append_agy_image_block(base_prompt, &req.attachments);
        args.push("--print".to_string());
        args.push(prompt);

        debug_assert!(
            !has_forbidden_cli_flag(&args),
            "SECURITY INVARIANT: --dangerously-skip-permissions is forbidden"
        );
        args
    }
}

/// Checks CLI flags/options for the forbidden `--dangerously-skip-permissions` flag,
/// skipping only the prompt payload argument immediately following `--print` / `-p`
/// so that memory claims, skills, or user messages mentioning the flag name as prose
/// are never falsely rejected.
pub fn has_forbidden_cli_flag(args: &[String]) -> bool {
    let mut skip_next = false;
    for arg in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--print" || arg == "-p" {
            skip_next = true;
            continue;
        }
        if arg.contains("dangerously-skip-permissions") {
            return true;
        }
    }
    false
}

#[async_trait]
impl AgentHarness for AgyStreamJsonHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::AgyStreamJson
    }

    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            supports_streaming: true,
            supports_conversation_resume: true,
            requires_api_key: false,
            read_only_enforced: self.policy.is_strict_read_only(),
        }
    }

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        let args = self.build_args(&req);
        if has_forbidden_cli_flag(&args) {
            return Err(HarnessError::Protocol(
                "forbidden flag --dangerously-skip-permissions blocked".to_string(),
            ));
        }

        let effective_cwd = self.policy.effective_cwd(&req.scratch_cwd).to_path_buf();
        let _ = std::fs::create_dir_all(&effective_cwd);
        let mut cmd = Command::new(&self.binary);
        apply_isolated_env_with_extra_and_url(
            &mut cmd,
            self.policy.extra_inherit_env(),
            self.policy.meridian_url(),
        );
        cmd.args(&args)
            .current_dir(&effective_cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|source| HarnessError::Spawn {
            binary: self.binary.clone(),
            source,
        })?;
        if let Some(pid) = child.id() {
            let _ = tx
                .send(HarnessEvent::ProcessSpawned {
                    pid,
                    pgid: pid as i64,
                })
                .await;
        }

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing stdout pipe".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing stderr pipe".into()))?;

        let stderr_task = tokio::spawn(async move {
            let mut buf = String::new();
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line).await {
                if n == 0 {
                    break;
                }
                if buf.len() < 8192 {
                    buf.push_str(&line);
                }
                line.clear();
            }
            buf
        });

        let mut reader = BufReader::new(stdout).lines();
        let mut accumulated = String::new();
        let mut diag = AgyStreamDiagnostics::default();
        let mut in_flight_tools = AgyInFlightTools::default();
        let mut usage = StepUsage {
            harness: HarnessKind::AgyStreamJson,
            model: req
                .model_override
                .clone()
                .or_else(|| self.default_model.clone())
                .unwrap_or_else(|| "agy-default".to_string()),
            ..Default::default()
        };

        let started = tokio::time::Instant::now();
        let overall_secs = req.timeout_secs.max(1);
        let idle_secs = req.idle_timeout_secs.unwrap_or(overall_secs).max(1);
        let overall_deadline = tokio::time::sleep(Duration::from_secs(overall_secs));
        let idle_deadline = tokio::time::sleep(Duration::from_secs(idle_secs));
        tokio::pin!(overall_deadline);
        tokio::pin!(idle_deadline);

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    kill_process_group_and_reap(&mut child).await;
                    let _ = stderr_task.await;
                    return Err(HarnessError::Cancelled);
                }
                _ = &mut overall_deadline => {
                    kill_process_group_and_reap(&mut child).await;
                    let _ = stderr_task.await;
                    return Err(HarnessError::TimedOut(overall_secs));
                }
                _ = &mut idle_deadline => {
                    if in_flight_tools.any() {
                        // A tool call is still running; silence here is expected work, not a stall.
                        idle_deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + Duration::from_secs(idle_secs));
                        continue;
                    }
                    kill_process_group_and_reap(&mut child).await;
                    let _ = stderr_task.await;
                    return Err(HarnessError::IdleTimedOut {
                        idle_secs,
                        elapsed_secs: started.elapsed().as_secs(),
                    });
                }
                line_res = reader.next_line() => {
                    match line_res? {
                        Some(line) => {
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            // Any stream output from agy resets the no-progress idle timer.
                            idle_deadline
                                .as_mut()
                                .reset(tokio::time::Instant::now() + Duration::from_secs(idle_secs));
                            if !trimmed.starts_with('{') {
                                continue;
                            }
                            if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                                in_flight_tools.observe(&val);
                                handle_agy_event(&val, &self.scrubber, &tx, &mut accumulated, &mut usage, &mut diag).await;
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        let status = child.wait().await?;
        let stderr_text = stderr_task.await.unwrap_or_default();

        if !status.success() && accumulated.is_empty() {
            return Err(HarnessError::ProcessFailed {
                code: status.code(),
                stderr: self.scrubber.scrub(stderr_text.trim()),
            });
        }

        usage.full_text = self.scrubber.scrub(&accumulated);
        if usage.full_text.trim().is_empty() {
            // agy can exit 0 with `result.status = "SUCCESS"` and an empty `response` when a
            // headless tool permission request is soft-denied and the cascade is cancelled.
            // Surface that as a failure instead of letting the turn save a blank reply.
            return Err(HarnessError::Protocol(
                self.scrubber
                    .scrub(&diag.describe(status.code(), &stderr_text)),
            ));
        }
        Ok(usage)
    }
}

/// Tracks agy stream-json tool steps that are currently executing, keyed by step_index.
///
/// agy 1.6.1 emits a tool step_update with state ACTIVE when a command starts and nothing
/// further until the command finishes (observed: 40s of silence during a 40s foreground
/// sleep). A long silent build would otherwise look like "no progress" and trip the idle
/// timeout, so an in-flight tool call counts as progress until the overall ceiling.
#[derive(Debug, Default)]
struct AgyInFlightTools {
    active: BTreeSet<u64>,
}

impl AgyInFlightTools {
    fn observe(&mut self, val: &Value) {
        if val.get("event").and_then(|v| v.as_str()) != Some("step_update") {
            return;
        }
        let Some(su) = val.get("step_update") else {
            return;
        };
        if su.get("step_type").and_then(|v| v.as_str()) != Some("tool") {
            return;
        }
        let idx = su.get("step_index").and_then(|v| v.as_u64()).unwrap_or(0);
        match su.get("state").and_then(|v| v.as_str()).unwrap_or("") {
            "ACTIVE" | "RUNNING" | "PENDING" | "IN_PROGRESS" => {
                self.active.insert(idx);
            }
            "DONE" | "ERROR" | "FAILED" | "CANCELED" | "CANCELLED" | "SUCCESS" => {
                self.active.remove(&idx);
            }
            _ => {}
        }
    }

    fn any(&self) -> bool {
        !self.active.is_empty()
    }
}

/// Tracks ACP tool calls that are currently executing, keyed by toolCallId.
#[derive(Debug, Default)]
struct AcpInFlightTools {
    active: BTreeSet<String>,
}

impl AcpInFlightTools {
    fn observe(&mut self, val: &Value) {
        if val.get("method").and_then(|m| m.as_str()) != Some("session/update") {
            return;
        }
        let Some(update) = val.pointer("/params/update") else {
            return;
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if kind != "tool_call" && kind != "tool_call_update" {
            return;
        }
        let id = update
            .get("toolCallId")
            .and_then(|v| v.as_str())
            .unwrap_or("tool")
            .to_string();
        match update.get("status").and_then(|v| v.as_str()).unwrap_or("") {
            "completed" | "failed" | "cancelled" | "canceled" => {
                self.active.remove(&id);
            }
            _ => {
                if kind == "tool_call" {
                    self.active.insert(id);
                }
            }
        }
    }

    fn any(&self) -> bool {
        !self.active.is_empty()
    }
}

/// Diagnostics collected from an `agy --output-format stream-json` run so that a step which
/// exits without any assistant text (for example a headless tool permission soft-denial that
/// cancels the cascade) can be reported instead of being saved as a blank reply.
#[derive(Debug, Default)]
struct AgyStreamDiagnostics {
    result_status: Option<String>,
    result_error: Option<String>,
    denied_actions: Vec<String>,
    tool_errors: Vec<String>,
}

impl AgyStreamDiagnostics {
    fn describe(&self, exit_code: Option<i32>, stderr: &str) -> String {
        let mut parts = vec![format!(
            "agy finished without producing any assistant response text (exit status {})",
            exit_code
                .map(|c| c.to_string())
                .unwrap_or_else(|| "signal".to_string())
        )];
        if let Some(status) = &self.result_status {
            parts.push(format!("result status: {status}"));
        }
        if let Some(err) = &self.result_error {
            parts.push(format!("result error: {err}"));
        }
        if !self.denied_actions.is_empty() {
            parts.push(format!(
                "agy auto-denied tool permission(s) in headless print mode: {}",
                self.denied_actions.join(", ")
            ));
        }
        if !self.tool_errors.is_empty() {
            parts.push(format!("tool errors: {}", self.tool_errors.join(" | ")));
        }
        let stderr = stderr.trim();
        if !stderr.is_empty() {
            let clipped: String = stderr.chars().take(1500).collect();
            parts.push(format!("stderr: {clipped}"));
        }
        parts.join("; ")
    }
}

fn agy_error_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Value::Object(o) => o
            .get("message")
            .and_then(|m| m.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_string()),
        _ => None,
    }
}

async fn handle_agy_event(
    val: &Value,
    scrubber: &SecretScrubber,
    tx: &mpsc::Sender<HarnessEvent>,
    accumulated: &mut String,
    usage: &mut StepUsage,
    diag: &mut AgyStreamDiagnostics,
) {
    let event_kind = val.get("event").and_then(|v| v.as_str()).unwrap_or("");
    match event_kind {
        "init" => {
            if let Some(cid) = val.get("conversation_id").and_then(|v| v.as_str()) {
                usage.external_conversation_id = Some(cid.to_string());
                let _ = tx
                    .send(HarnessEvent::ConversationLinked {
                        conversation_id: cid.to_string(),
                    })
                    .await;
            }
        }
        "step_update" => {
            if let Some(su) = val.get("step_update") {
                if usage.external_conversation_id.is_none() {
                    if let Some(cid) = su.get("conversation_id").and_then(|v| v.as_str()) {
                        usage.external_conversation_id = Some(cid.to_string());
                    }
                }
                let step_type = su.get("step_type").and_then(|v| v.as_str()).unwrap_or("");
                if step_type == "tool" {
                    let state = su.get("state").and_then(|v| v.as_str()).unwrap_or("");
                    let name = su
                        .get("tool_name")
                        .and_then(|v| v.as_str())
                        .unwrap_or("tool");
                    if state == "ACTIVE" || state == "RUNNING" {
                        let _ = tx
                            .send(HarnessEvent::Status {
                                message: format!("running {name}"),
                            })
                            .await;
                    }
                    if matches!(state, "ERROR" | "FAILED" | "CANCELED" | "CANCELLED") {
                        let detail = su
                            .get("tool_info")
                            .and_then(|t| t.get("error"))
                            .and_then(agy_error_text)
                            .or_else(|| su.get("error").and_then(agy_error_text));
                        let entry = match detail {
                            Some(d) => format!("{name} {state}: {d}"),
                            None => format!("{name} {state}"),
                        };
                        if !diag.tool_errors.contains(&entry) && diag.tool_errors.len() < 8 {
                            diag.tool_errors.push(entry);
                        }
                    }
                }
                if step_type == "agent_response" {
                    if let Some(delta) = su.get("text_delta").and_then(|v| v.as_str()) {
                        let clean = scrubber.scrub(delta);
                        accumulated.push_str(&clean);
                        let _ = tx.send(HarnessEvent::TextDelta { delta: clean }).await;
                    }
                }
                if let Some(u) = su.get("usage") {
                    extract_agy_usage(u, usage);
                }
            }
        }
        "result" => {
            if let Some(res) = val.get("result") {
                if let Some(status) = res.get("status").and_then(|v| v.as_str()) {
                    diag.result_status = Some(status.to_string());
                }
                if let Some(err) = res.get("error").and_then(agy_error_text) {
                    diag.result_error = Some(err);
                }
                if let Some(denied) = res.get("denied_actions").and_then(|v| v.as_array()) {
                    for d in denied {
                        let action = d.get("action").and_then(|v| v.as_str()).unwrap_or("");
                        let display = d.get("display_name").and_then(|v| v.as_str()).unwrap_or("");
                        let label = match (action.is_empty(), display.is_empty()) {
                            (false, false) => format!("{action} ({display})"),
                            (false, true) => action.to_string(),
                            (true, false) => display.to_string(),
                            (true, true) => continue,
                        };
                        if !diag.denied_actions.contains(&label) {
                            diag.denied_actions.push(label);
                        }
                    }
                }
                if let Some(cid) = res.get("conversation_id").and_then(|v| v.as_str()) {
                    usage.external_conversation_id = Some(cid.to_string());
                }
                if let Some(u) = res.get("usage") {
                    extract_agy_usage(u, usage);
                }
                if accumulated.is_empty() {
                    if let Some(resp) = res.get("response").and_then(|v| v.as_str()) {
                        let clean = scrubber.scrub(resp);
                        accumulated.push_str(&clean);
                        let _ = tx.send(HarnessEvent::TextDelta { delta: clean }).await;
                    }
                }
            }
        }
        _ => {}
    }
}

fn extract_agy_usage(u: &Value, usage: &mut StepUsage) {
    if let Some(v) = u.get("input_tokens").and_then(|v| v.as_u64()) {
        usage.input_tokens = v;
    }
    if let Some(v) = u.get("cache_read_tokens").and_then(|v| v.as_u64()) {
        usage.cached_input_tokens = v;
    }
    if let Some(v) = u.get("output_tokens").and_then(|v| v.as_u64()) {
        usage.output_tokens = v;
    }
}

/// ACP stdio adapter over `agy acp --stdio [--sandbox] --disable-telemetry`.
/// NEVER passes `--dangerously-skip-permissions`.
#[derive(Clone)]
pub struct AgyAcpHarness {
    binary: String,
    scrubber: Arc<SecretScrubber>,
    policy: HarnessPolicy,
}

impl AgyAcpHarness {
    pub fn new(binary: String, scrubber: Arc<SecretScrubber>) -> Self {
        Self::with_policy(binary, scrubber, HarnessPolicy::strict())
    }

    pub fn with_policy(
        binary: String,
        scrubber: Arc<SecretScrubber>,
        policy: HarnessPolicy,
    ) -> Self {
        Self {
            binary,
            scrubber,
            policy,
        }
    }

    pub fn policy(&self) -> &HarnessPolicy {
        &self.policy
    }

    pub fn build_args(&self) -> Vec<String> {
        let translated = self.policy.translate_agy_acp();
        let mut args = vec!["acp".to_string(), "--stdio".to_string()];
        if translated.sandbox {
            args.push("--sandbox".to_string());
        }
        args.push("--disable-telemetry".to_string());
        debug_assert!(
            !args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions")),
            "SECURITY INVARIANT: --dangerously-skip-permissions is forbidden"
        );
        args
    }

    pub fn build_args_for_request(&self, req: &StepRequest) -> Vec<String> {
        let mut args = self.build_args();
        for dir in unique_image_attachment_dirs(&req.attachments) {
            args.push("--add-dir".to_string());
            args.push(dir);
        }
        args
    }
}

fn unique_image_attachment_dirs(attachments: &[HarnessAttachment]) -> Vec<String> {
    let mut dirs = BTreeSet::new();
    for att in attachments {
        if !att.is_image() {
            continue;
        }
        if let Some(parent) = att.path.parent() {
            let resolved = std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
            let s = resolved.to_string_lossy().into_owned();
            if !s.is_empty() {
                dirs.insert(s);
            }
        }
    }
    dirs.into_iter().collect()
}

/// Formats verified on-disk image attachment paths into an explicit prompt block for `agy`
/// (which has no image CLI flag and reads workspace files via its file/image reading tool).
pub fn append_agy_image_block(base_prompt: &str, attachments: &[HarnessAttachment]) -> String {
    let images: Vec<&HarnessAttachment> = attachments.iter().filter(|a| a.is_image()).collect();
    if images.is_empty() {
        return base_prompt.to_string();
    }
    let mut block = format!(
        "[Attached Images]\nThe user attached {} image(s). Inspect each with your file/image reading tool before answering:",
        images.len()
    );
    for img in images {
        block.push_str(&format!("\n- {} ({})", img.path.display(), img.mime_type));
    }
    if base_prompt.trim().is_empty() {
        block
    } else {
        format!("{base_prompt}\n\n{block}")
    }
}

#[async_trait]
impl AgentHarness for AgyAcpHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::AgyAcp
    }

    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            supports_streaming: true,
            supports_conversation_resume: false,
            requires_api_key: false,
            read_only_enforced: self.policy.is_strict_read_only(),
        }
    }

    async fn execute_step(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        let args = self.build_args_for_request(&req);
        if args
            .iter()
            .any(|a| a.contains("dangerously-skip-permissions"))
        {
            return Err(HarnessError::Protocol(
                "forbidden flag --dangerously-skip-permissions blocked".to_string(),
            ));
        }

        let effective_cwd = self.policy.effective_cwd(&req.scratch_cwd).to_path_buf();
        let _ = std::fs::create_dir_all(&effective_cwd);

        let mut cmd = Command::new(&self.binary);
        apply_isolated_env_with_extra_and_url(
            &mut cmd,
            self.policy.extra_inherit_env(),
            self.policy.meridian_url(),
        );
        cmd.args(&args)
            .current_dir(&effective_cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|source| HarnessError::Spawn {
            binary: self.binary.clone(),
            source,
        })?;
        if let Some(pid) = child.id() {
            let _ = tx
                .send(HarnessEvent::ProcessSpawned {
                    pid,
                    pgid: pid as i64,
                })
                .await;
        }

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing acp stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing acp stdout".into()))?;
        let mut lines = BufReader::new(stdout).lines();

        // ACP JSON-RPC handshake: initialize -> session/new -> session/prompt
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "meridian", "version": env!("CARGO_PKG_VERSION") }
            }
        });
        stdin.write_all(format!("{init_msg}\n").as_bytes()).await?;
        stdin.flush().await?;

        let mut session_id: Option<String> = None;
        let mut prompt_sent = false;
        let mut accumulated = String::new();
        let mut in_flight_tools = AcpInFlightTools::default();
        let started = tokio::time::Instant::now();
        let overall_secs = req.timeout_secs.max(1);
        let idle_secs = req.idle_timeout_secs.unwrap_or(overall_secs).max(1);
        let overall_deadline = tokio::time::sleep(Duration::from_secs(overall_secs));
        let idle_deadline = tokio::time::sleep(Duration::from_secs(idle_secs));
        tokio::pin!(overall_deadline);
        tokio::pin!(idle_deadline);

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    kill_process_group_and_reap(&mut child).await;
                    return Err(HarnessError::Cancelled);
                }
                _ = &mut overall_deadline => {
                    kill_process_group_and_reap(&mut child).await;
                    return Err(HarnessError::TimedOut(overall_secs));
                }
                _ = &mut idle_deadline => {
                    if in_flight_tools.any() {
                        // A tool call is still running; silence here is expected work, not a stall.
                        idle_deadline
                            .as_mut()
                            .reset(tokio::time::Instant::now() + Duration::from_secs(idle_secs));
                        continue;
                    }
                    kill_process_group_and_reap(&mut child).await;
                    return Err(HarnessError::IdleTimedOut {
                        idle_secs,
                        elapsed_secs: started.elapsed().as_secs(),
                    });
                }
                line_res = lines.next_line() => {
                    let Some(line) = line_res? else { break; };
                    let trimmed = line.trim();
                    if trimmed.is_empty() { continue; }
                    idle_deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + Duration::from_secs(idle_secs));
                    if !trimmed.starts_with('{') { continue; }
                    let Ok(val) = serde_json::from_str::<Value>(trimmed) else { continue; };
                    in_flight_tools.observe(&val);

                    // Respond to initialize (id=1) by creating a session (always mcpServers: [])
                    if val.get("id").and_then(|v| v.as_i64()) == Some(1) {
                        let new_sess = json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "session/new",
                            "params": {
                                "cwd": effective_cwd.to_string_lossy(),
                                "mcpServers": []
                            }
                        });
                        stdin.write_all(format!("{new_sess}\n").as_bytes()).await?;
                        stdin.flush().await?;
                        continue;
                    }

                    // Respond to session/new (id=2) by sending session/prompt
                    if val.get("id").and_then(|v| v.as_i64()) == Some(2) && !prompt_sent {
                        if let Some(sid) = val
                            .get("result")
                            .and_then(|r| r.get("sessionId"))
                            .and_then(|s| s.as_str())
                        {
                            session_id = Some(sid.to_string());
                            let prompt_text =
                                append_agy_image_block(&req.compiled_prompt, &req.attachments);
                            let prompt_req = json!({
                                "jsonrpc": "2.0",
                                "id": 3,
                                "method": "session/prompt",
                                "params": {
                                    "sessionId": sid,
                                    "prompt": [{ "type": "text", "text": prompt_text }]
                                }
                            });
                            stdin.write_all(format!("{prompt_req}\n").as_bytes()).await?;
                            stdin.flush().await?;
                            prompt_sent = true;
                        }
                        continue;
                    }

                    // Answer ACP permission requests according to HarnessPolicy (always blocking
                    // admitter, harness-side MCP, secret paths, and configured denies).
                    if val.get("method").and_then(|m| m.as_str()) == Some("session/request_permission") {
                        if let Some(req_id) = val.get("id") {
                            let params = val.get("params").unwrap_or(&Value::Null);
                            let decision = self.policy.decide_acp_permission(params);
                            let resp = json!({
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "result": decision.to_result_json()
                            });
                            let _ = stdin.write_all(format!("{resp}\n").as_bytes()).await;
                            let _ = stdin.flush().await;
                        }
                        continue;
                    }

                    // Stream session/update notifications
                    if val.get("method").and_then(|m| m.as_str()) == Some("session/update") {
                        if let Some(delta) = val
                            .pointer("/params/update/content/text")
                            .and_then(|t| t.as_str())
                        {
                            let clean = self.scrubber.scrub(delta);
                            accumulated.push_str(&clean);
                            let _ = tx.send(HarnessEvent::TextDelta { delta: clean }).await;
                        }
                        continue;
                    }

                    // Prompt finished (id=3)
                    if val.get("id").and_then(|v| v.as_i64()) == Some(3) {
                        break;
                    }
                }
            }
        }

        drop(stdin);
        kill_process_group_and_reap(&mut child).await;

        Ok(StepUsage {
            harness: HarnessKind::AgyAcp,
            model: "agy-acp".to_string(),
            external_conversation_id: session_id,
            full_text: self.scrubber.scrub(&accumulated),
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::{ModelTier, ThreadId, TurnId};
    use std::path::PathBuf;

    #[test]
    fn agy_adapters_never_pass_dangerously_skip_permissions() {
        let scrubber = Arc::new(SecretScrubber::new());
        let h = AgyStreamJsonHarness::new("agy".into(), None, None, scrubber.clone());
        let req = StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "compiled".into(),
            resumed_prompt: None,
            user_message: "hello".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: PathBuf::from("/tmp"),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        };
        let args = h.build_args(&req);
        assert!(
            !args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );
        assert!(args.contains(&"--sandbox".to_string()));
        assert!(args.contains(&"--output-format".to_string()));
        assert!(args.contains(&"stream-json".to_string()));
        assert!(args.contains(&"--print".to_string()));
        assert!(args.contains(&AGY_READ_ONLY_SETTINGS_JSON.to_string()));

        let acp = AgyAcpHarness::new("agy".into(), scrubber);
        let acp_args = acp.build_args();
        assert!(
            !acp_args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );
        assert!(acp_args.contains(&"--sandbox".to_string()));
    }

    #[tokio::test]
    async fn parses_verified_agy_stream_json_events() {
        let scrubber = SecretScrubber::new();
        let (tx, mut rx) = mpsc::channel(16);
        let mut acc = String::new();
        let mut usage = StepUsage::default();
        let mut diag = AgyStreamDiagnostics::default();

        let lines = [
            r#"{"event":"init","conversation_id":"conv-123"}"#,
            r#"{"event":"step_update","step_update":{"conversation_id":"conv-123","step_index":2,"state":"ACTIVE","step_type":"agent_response","text_delta":"Hello "}}"#,
            r#"{"event":"step_update","step_update":{"conversation_id":"conv-123","step_index":2,"state":"DONE","step_type":"agent_response","text_delta":"Meridian!","usage":{"input_tokens":1200,"output_tokens":12,"cache_read_tokens":900}}}"#,
            r#"{"event":"result","result":{"conversation_id":"conv-123","status":"SUCCESS","response":"Hello Meridian!","usage":{"input_tokens":1200,"output_tokens":12,"cache_read_tokens":900}}}"#,
        ];

        for l in lines {
            let v: Value = serde_json::from_str(l).unwrap();
            handle_agy_event(&v, &scrubber, &tx, &mut acc, &mut usage, &mut diag).await;
        }
        drop(tx);

        assert_eq!(acc, "Hello Meridian!");
        assert_eq!(usage.external_conversation_id.as_deref(), Some("conv-123"));
        assert_eq!(usage.input_tokens, 1200);
        assert_eq!(usage.cached_input_tokens, 900);
        assert_eq!(usage.output_tokens, 12);

        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn agy_stream_json_and_acp_attach_add_dir_and_image_prompt_block() {
        let scrubber = Arc::new(SecretScrubber::new());
        let h = AgyStreamJsonHarness::new("agy".into(), None, None, scrubber.clone());
        let img_path = PathBuf::from("/var/lib/meridian/media/01TESTIMAGE000000000000001.png");
        let audio_path = PathBuf::from("/var/lib/meridian/media/01TESTAUDIO000000000000002.webm");
        let req = StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "Describe this screenshot".into(),
            resumed_prompt: None,
            user_message: "Describe this screenshot".into(),
            attachments: vec![
                HarnessAttachment {
                    media_id: "01TESTIMAGE000000000000001".into(),
                    mime_type: "image/png".into(),
                    path: img_path.clone(),
                },
                HarnessAttachment {
                    media_id: "01TESTAUDIO000000000000002".into(),
                    mime_type: "audio/webm".into(),
                    path: audio_path,
                },
            ],
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: PathBuf::from("/tmp"),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        };
        let args = h.build_args(&req);
        let add_dir_pos = args
            .iter()
            .position(|a| a == "--add-dir")
            .expect("--add-dir");
        assert_eq!(args[add_dir_pos + 1], "/var/lib/meridian/media");
        let print_pos = args.iter().position(|a| a == "--print").expect("--print");
        assert!(add_dir_pos < print_pos);
        let prompt = &args[print_pos + 1];
        assert!(prompt.contains("Describe this screenshot"));
        assert!(prompt.contains("[Attached Images]"));
        assert!(prompt.contains("The user attached 1 image(s)"));
        assert!(prompt.contains("/var/lib/meridian/media/01TESTIMAGE000000000000001.png"));
        assert!(!prompt.contains("01TESTAUDIO"));
        assert!(
            !args
                .iter()
                .any(|a| a.contains("dangerously-skip-permissions"))
        );

        let acp = AgyAcpHarness::new("agy".into(), scrubber);
        let acp_args = acp.build_args_for_request(&req);
        let acp_add_dir = acp_args
            .iter()
            .position(|a| a == "--add-dir")
            .expect("acp --add-dir");
        assert_eq!(acp_args[acp_add_dir + 1], "/var/lib/meridian/media");
    }

    #[test]
    fn has_forbidden_cli_flag_skips_only_print_prompt_payload() {
        assert!(!has_forbidden_cli_flag(&[
            "--output-format".into(),
            "stream-json".into(),
            "--print".into(),
            "Never use --dangerously-skip-permissions with agy.".into(),
        ]));
        assert!(has_forbidden_cli_flag(&[
            "--dangerously-skip-permissions".into(),
            "--print".into(),
            "hello".into(),
        ]));
        assert!(has_forbidden_cli_flag(&[
            "--print=--dangerously-skip-permissions".into(),
        ]));
        assert!(has_forbidden_cli_flag(&[
            "--settings".into(),
            r#"{"extra":"--dangerously-skip-permissions"}"#.into(),
            "--print".into(),
            "hello".into(),
        ]));
    }

    #[tokio::test]
    async fn agy_stream_json_allows_prompt_and_memory_mentioning_forbidden_flag() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fake_agy = dir.path().join("fake-agy.sh");
        std::fs::write(
            &fake_agy,
            r##"#!/bin/sh
printf '%s
' '{"event":"init","conversation_id":"conv-test"}'
printf '%s
' '{"event":"step_update","step_update":{"conversation_id":"conv-test","step_index":1,"state":"DONE","step_type":"agent_response","text_delta":"PONG","usage":{"input_tokens":10,"output_tokens":2}}}'
printf '%s
' '{"event":"result","result":{"conversation_id":"conv-test","status":"SUCCESS","response":"PONG","usage":{"input_tokens":10,"output_tokens":2}}}'
"##,
        )
        .expect("write fake agy");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_agy).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_agy, perms).unwrap();
        }

        let scrubber = Arc::new(SecretScrubber::new());
        let h =
            AgyStreamJsonHarness::new(fake_agy.to_string_lossy().to_string(), None, None, scrubber);
        let req = StepRequest {
            thread_id: ThreadId::from_parts(2, 1),
            turn_id: TurnId::from_parts(2, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "Memory: Never use --dangerously-skip-permissions with agy.
User: What is status?"
                .into(),
            resumed_prompt: None,
            user_message: "Explain why we never use --dangerously-skip-permissions".into(),
            attachments: vec![],
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: dir.path().to_path_buf(),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        };
        let args = h.build_args(&req);
        assert!(!has_forbidden_cli_flag(&args));

        let (tx, _rx) = mpsc::channel(16);
        let usage = h
            .execute_step(req, tx, CancellationToken::new())
            .await
            .expect("prompt mentioning forbidden flag must execute cleanly");
        assert_eq!(usage.full_text, "PONG");
    }

    fn write_fake_agy(dir: &std::path::Path, body: &str) -> String {
        let fake_agy = dir.join("fake-agy.sh");
        std::fs::write(&fake_agy, body).expect("write fake agy");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_agy).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_agy, perms).unwrap();
        }
        fake_agy.to_string_lossy().to_string()
    }

    fn blank_response_req(cwd: &std::path::Path) -> StepRequest {
        StepRequest {
            thread_id: ThreadId::from_parts(3, 1),
            turn_id: TurnId::from_parts(3, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "What's status with oscilar offboarding stuff on myself".into(),
            resumed_prompt: None,
            user_message: "What's status with oscilar offboarding stuff on myself".into(),
            attachments: vec![],
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: cwd.to_path_buf(),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        }
    }

    /// Exact stream-json shape observed live when `meridiand.service` blocked agy's sandbox
    /// namespaces: the tool step ends with no output, the cascade is cancelled, and agy exits 0
    /// with `result.status = "SUCCESS"`, an empty `response`, and `denied_actions`.
    #[tokio::test]
    async fn agy_stream_json_headless_permission_denial_is_an_error_not_blank_reply() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bin = write_fake_agy(
            dir.path(),
            r##"#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","init":{"model":"gemini-4-neon-xhigh","permission_mode":"proceed-in-sandbox"}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","step_index":0,"state":"DONE","step_type":"user_input"}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","step_index":2,"state":"DONE","step_type":"agent_response","usage":{"input_tokens":27736,"output_tokens":221,"thinking_tokens":158}}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"date -Iseconds"}}}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","step_index":3,"state":"DONE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"date -Iseconds"}}}}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"fdd512db-9f9a-4a41-a74a-841167ec6c41","status":"SUCCESS","response":"","duration_seconds":5.47,"num_turns":1,"usage":{"input_tokens":27736,"output_tokens":221,"thinking_tokens":158},"denied_actions":[{"action":"command","display_name":"Bash"}]}}'
echo 'jetski: no output produced — a tool required the "command" permission that headless mode cannot prompt for, so it was auto-denied.' >&2
exit 0
"##,
        );
        let h = AgyStreamJsonHarness::new(bin, None, None, Arc::new(SecretScrubber::new()));
        let (tx, _rx) = mpsc::channel(16);
        let err = h
            .execute_step(blank_response_req(dir.path()), tx, CancellationToken::new())
            .await
            .expect_err("empty agy response must fail the step");
        let msg = err.to_string();
        assert!(
            msg.contains("without producing any assistant response text"),
            "{msg}"
        );
        assert!(msg.contains("exit status 0"), "{msg}");
        assert!(msg.contains("result status: SUCCESS"), "{msg}");
        assert!(msg.contains("command (Bash)"), "{msg}");
        assert!(msg.contains("headless mode cannot prompt"), "{msg}");
    }

    #[tokio::test]
    async fn agy_stream_json_tool_use_then_final_text_is_returned() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bin = write_fake_agy(
            dir.path(),
            r##"#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf"}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf","step_index":2,"state":"DONE","step_type":"agent_response","usage":{"input_tokens":26340,"output_tokens":125}}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf","step_index":3,"state":"DONE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"date -Iseconds"},"output":"2026-12-27T01:01:12-05:00"}}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf","step_index":4,"state":"ACTIVE","step_type":"agent_response","text_delta":"2026-12-27T01:0"}}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf","step_index":4,"state":"DONE","step_type":"agent_response","text_delta":"1:12-05:00\n"}}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"72f39512-3e1b-4bb5-b40a-f4e4ec3e41bf","status":"SUCCESS","response":"2026-12-27T01:01:12-05:00\n","usage":{"input_tokens":28572,"output_tokens":188}}}'
"##,
        );
        let h = AgyStreamJsonHarness::new(bin, None, None, Arc::new(SecretScrubber::new()));
        let (tx, _rx) = mpsc::channel(16);
        let usage = h
            .execute_step(blank_response_req(dir.path()), tx, CancellationToken::new())
            .await
            .expect("tool-using step with final text succeeds");
        assert_eq!(usage.full_text, "2026-12-27T01:01:12-05:00\n");
        assert_eq!(usage.output_tokens, 188);
    }

    #[tokio::test]
    async fn agy_stream_json_result_response_used_when_no_text_deltas() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bin = write_fake_agy(
            dir.path(),
            r##"#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"c1"}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"c1","step_index":3,"state":"ERROR","step_type":"tool","tool_name":"run_command"}}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"c1","status":"SUCCESS","response":"Recovered answer.","usage":{"input_tokens":10,"output_tokens":4}}}'
"##,
        );
        let h = AgyStreamJsonHarness::new(bin, None, None, Arc::new(SecretScrubber::new()));
        let (tx, _rx) = mpsc::channel(16);
        let usage = h
            .execute_step(blank_response_req(dir.path()), tx, CancellationToken::new())
            .await
            .expect("result.response fallback");
        assert_eq!(usage.full_text, "Recovered answer.");
    }

    #[tokio::test]
    async fn agy_stream_json_denied_actions_are_parsed_into_diagnostics() {
        let scrubber = SecretScrubber::new();
        let (tx, _rx) = mpsc::channel(16);
        let mut acc = String::new();
        let mut usage = StepUsage::default();
        let mut diag = AgyStreamDiagnostics::default();
        for l in [
            r#"{"event":"step_update","step_update":{"step_index":3,"state":"ERROR","step_type":"tool","tool_name":"run_command","tool_info":{"error":"permission check failed for unsandboxed command"}}}"#,
            r#"{"event":"result","result":{"status":"ERROR","response":"","error":{"message":"cascade cancelled"},"denied_actions":[{"action":"command","display_name":"Bash"}]}}"#,
        ] {
            let v: Value = serde_json::from_str(l).unwrap();
            handle_agy_event(&v, &scrubber, &tx, &mut acc, &mut usage, &mut diag).await;
        }
        assert!(acc.is_empty());
        let d = diag.describe(Some(0), "");
        assert!(d.contains("result status: ERROR"), "{d}");
        assert!(d.contains("result error: cascade cancelled"), "{d}");
        assert!(d.contains("command (Bash)"), "{d}");
        assert!(
            d.contains("run_command ERROR: permission check failed for unsandboxed command"),
            "{d}"
        );
    }

    fn idle_test_request(dir: &std::path::Path, idle: u64, overall: u64) -> StepRequest {
        StepRequest {
            thread_id: ThreadId::from_parts(3, 1),
            turn_id: TurnId::from_parts(3, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "run a long build".into(),
            resumed_prompt: None,
            user_message: "run a long build".into(),
            attachments: vec![],
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: overall,
            idle_timeout_secs: Some(idle),
            scratch_cwd: dir.to_path_buf(),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        }
    }

    #[test]
    fn agy_in_flight_tool_tracking_follows_tool_step_states() {
        let mut t = AgyInFlightTools::default();
        t.observe(&serde_json::json!({"event":"step_update","step_update":{"step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}));
        assert!(t.any());
        t.observe(&serde_json::json!({"event":"step_update","step_update":{"step_index":4,"state":"DONE","step_type":"agent_response"}}));
        assert!(t.any(), "non-tool steps must not clear an in-flight tool");
        t.observe(&serde_json::json!({"event":"step_update","step_update":{"step_index":3,"state":"DONE","step_type":"tool","tool_name":"run_command"}}));
        assert!(!t.any());
    }

    #[tokio::test]
    async fn agy_stream_json_long_silent_tool_call_does_not_trip_idle_timeout() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Tool starts, then agy is silent for ~3s (longer than the 1s idle timeout) while the
        // command runs, then the tool finishes and the answer arrives.
        let fake_agy = write_fake_agy(
            dir.path(),
            r##"#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"conv-tool"}'
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"conv-tool","step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}'
sleep 3
printf '%s\n' '{"event":"step_update","step_update":{"conversation_id":"conv-tool","step_index":3,"state":"DONE","step_type":"tool","tool_name":"run_command","duration_seconds":3.0}}'
printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-tool","status":"SUCCESS","response":"BUILD_OK","usage":{"input_tokens":10,"output_tokens":2}}}'
"##,
        );
        let h = AgyStreamJsonHarness::new(
            fake_agy.clone(),
            None,
            None,
            Arc::new(SecretScrubber::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let usage = h
            .execute_step(
                idle_test_request(dir.path(), 1, 20),
                tx,
                CancellationToken::new(),
            )
            .await
            .expect("silent in-flight tool call must not be treated as idle");
        assert_eq!(usage.full_text, "BUILD_OK");
    }

    #[tokio::test]
    async fn agy_stream_json_silence_without_tool_call_still_trips_idle_timeout() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fake_agy = write_fake_agy(
            dir.path(),
            r##"#!/bin/sh
printf '%s\n' '{"event":"init","conversation_id":"conv-stall"}'
sleep 5
printf '%s\n' '{"event":"result","result":{"conversation_id":"conv-stall","status":"SUCCESS","response":"LATE"}}'
"##,
        );
        let h = AgyStreamJsonHarness::new(
            fake_agy.clone(),
            None,
            None,
            Arc::new(SecretScrubber::new()),
        );
        let (tx, _rx) = mpsc::channel(16);
        let err = h
            .execute_step(
                idle_test_request(dir.path(), 1, 20),
                tx,
                CancellationToken::new(),
            )
            .await
            .expect_err("silence with no tool in flight must still idle-timeout");
        assert!(
            matches!(err, HarnessError::IdleTimedOut { idle_secs: 1, .. }),
            "{err:?}"
        );
    }
}
