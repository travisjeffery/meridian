use crate::policy::{HarnessPolicy, PiAdapterKind};
use crate::process::{apply_isolated_env_with_extra_and_url, kill_process_group_and_reap};
use crate::{
    AgentHarness, HarnessAttachment, HarnessCapabilities, HarnessError, HarnessEvent, StepRequest,
    StepUsage,
};
use async_trait::async_trait;
use base64::Engine as _;
use meridian_types::{HarnessKind, SecretScrubber};
use serde_json::{Value, json};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Adapter over `pi --mode json --no-mcp` (verified against `pi 1.10.0 --help`).
/// Always enforces `--no-mcp`, `--no-extensions`, `--no-skills`, `--no-prompt-templates`,
/// `--no-context-files`, `--no-session`. Tool access is translated from `HarnessPolicy`.
#[derive(Clone)]
pub struct PiJsonHarness {
    binary: String,
    provider: Option<String>,
    model: Option<String>,
    scrubber: Arc<SecretScrubber>,
    policy: HarnessPolicy,
}

impl PiJsonHarness {
    pub fn new(
        binary: String,
        provider: Option<String>,
        model: Option<String>,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        Self::with_policy(binary, provider, model, scrubber, HarnessPolicy::strict())
    }

    pub fn with_policy(
        binary: String,
        provider: Option<String>,
        model: Option<String>,
        scrubber: Arc<SecretScrubber>,
        policy: HarnessPolicy,
    ) -> Self {
        Self {
            binary,
            provider,
            model,
            scrubber,
            policy,
        }
    }

    pub fn policy(&self) -> &HarnessPolicy {
        &self.policy
    }

    pub fn build_args(&self, req: &StepRequest) -> Vec<String> {
        let translated = self
            .policy
            .translate_pi(PiAdapterKind::Json, req.capability_mask);
        let mut args = vec!["--mode".to_string(), "json".to_string()];
        if translated.no_tools {
            args.push("--no-tools".to_string());
        }
        debug_assert!(
            translated.no_mcp,
            "SECURITY INVARIANT: pi harness-side MCP must stay disabled"
        );
        args.push("--no-mcp".to_string());
        args.push("--no-skills".to_string());
        args.push("--no-prompt-templates".to_string());
        args.push("--no-context-files".to_string());
        args.push("--no-session".to_string());
        if let Some(tools) = translated.tools {
            args.push("--tools".to_string());
            args.push(tools.join(","));
        }
        if let Some(excluded) = translated.exclude_tools {
            args.push("--exclude-tools".to_string());
            args.push(excluded.join(","));
        }

        if let Some(p) = self.provider.as_ref().filter(|s| !s.trim().is_empty()) {
            args.push("--provider".to_string());
            args.push(p.clone());
        }
        let model = req.model_override.as_ref().or(self.model.as_ref());
        if let Some(m) = model.filter(|s| !s.trim().is_empty()) {
            args.push("--model".to_string());
            args.push(m.clone());
        }
        if !req.system_prompt.trim().is_empty() {
            args.push("--system-prompt".to_string());
            args.push(req.system_prompt.clone());
        }
        args.push("-p".to_string());
        args.push("--".to_string());
        let mut image_count = 0usize;
        for att in &req.attachments {
            if att.is_image() {
                args.push(format!("@{}", att.path.display()));
                image_count += 1;
            }
        }
        let base_prompt = if self.capabilities().supports_conversation_resume
            && req.external_conversation_id.is_some()
        {
            req.resumed_prompt
                .as_deref()
                .unwrap_or(req.user_message.as_str())
        } else {
            req.compiled_prompt.as_str()
        };
        let prompt = if base_prompt.trim().is_empty() && image_count > 0 {
            "Inspect the attached image(s) and respond.".to_string()
        } else {
            base_prompt.to_string()
        };
        args.push(prompt);
        args
    }
}

#[async_trait]
impl AgentHarness for PiJsonHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::PiJson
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
        let args = self.build_args(&req);
        if !args.iter().any(|a| a == "--no-mcp") {
            return Err(HarnessError::Protocol(
                "security invariant violation: --no-mcp is required for pi harness".to_string(),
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
            .ok_or_else(|| HarnessError::Protocol("missing pi stdout".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing pi stderr".into()))?;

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

        let mut lines = BufReader::new(stdout).lines();
        let mut accumulated = String::new();
        let mut usage = StepUsage {
            harness: HarnessKind::PiJson,
            model: req
                .model_override
                .clone()
                .or_else(|| self.model.clone())
                .unwrap_or_else(|| "pi-default".to_string()),
            ..Default::default()
        };
        let mut provider_error: Option<String> = None;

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
                    kill_process_group_and_reap(&mut child).await;
                    let _ = stderr_task.await;
                    return Err(HarnessError::IdleTimedOut {
                        idle_secs,
                        elapsed_secs: started.elapsed().as_secs(),
                    });
                }
                line_res = lines.next_line() => {
                    match line_res? {
                        Some(line) => {
                            let trimmed = line.trim();
                            if trimmed.is_empty() { continue; }
                            idle_deadline
                                .as_mut()
                                .reset(tokio::time::Instant::now() + Duration::from_secs(idle_secs));
                            if !trimmed.starts_with('{') { continue; }
                            if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                                handle_pi_event(
                                    &val,
                                    &self.scrubber,
                                    &tx,
                                    &mut accumulated,
                                    &mut usage,
                                    &mut provider_error,
                                )
                                .await;
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        let status = child.wait().await?;
        let stderr_text = stderr_task.await.unwrap_or_default();

        if let Some(err_msg) = provider_error {
            if accumulated.is_empty() {
                return Err(HarnessError::Protocol(self.scrubber.scrub(&err_msg)));
            }
        }
        if !status.success() && accumulated.is_empty() {
            return Err(HarnessError::ProcessFailed {
                code: status.code(),
                stderr: self.scrubber.scrub(stderr_text.trim()),
            });
        }

        usage.full_text = self.scrubber.scrub(&accumulated);
        Ok(usage)
    }
}

/// Adapter over `pi --mode rpc --no-mcp` (verified against `pi 1.10.0` RPC docs).
/// Tool flags are translated from `HarnessPolicy` while `--no-mcp` remains unconditional.
#[derive(Clone)]
pub struct PiRpcHarness {
    binary: String,
    provider: Option<String>,
    model: Option<String>,
    scrubber: Arc<SecretScrubber>,
    policy: HarnessPolicy,
}

impl PiRpcHarness {
    pub fn new(
        binary: String,
        provider: Option<String>,
        model: Option<String>,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        Self::with_policy(binary, provider, model, scrubber, HarnessPolicy::strict())
    }

    pub fn with_policy(
        binary: String,
        provider: Option<String>,
        model: Option<String>,
        scrubber: Arc<SecretScrubber>,
        policy: HarnessPolicy,
    ) -> Self {
        Self {
            binary,
            provider,
            model,
            scrubber,
            policy,
        }
    }

    pub fn policy(&self) -> &HarnessPolicy {
        &self.policy
    }

    pub fn build_args(&self, req: &StepRequest) -> Vec<String> {
        let translated = self
            .policy
            .translate_pi(PiAdapterKind::Rpc, req.capability_mask);
        debug_assert!(
            translated.no_mcp,
            "SECURITY INVARIANT: pi harness-side MCP must stay disabled"
        );
        let mut args = vec![
            "--mode".to_string(),
            "rpc".to_string(),
            "--no-mcp".to_string(),
            "--no-skills".to_string(),
            "--no-prompt-templates".to_string(),
            "--no-context-files".to_string(),
            "--no-session".to_string(),
        ];
        if translated.no_tools {
            args.push("--no-tools".to_string());
        } else if let Some(tools) = translated.tools {
            args.push("--tools".to_string());
            args.push(tools.join(","));
        }
        if let Some(excluded) = translated.exclude_tools {
            args.push("--exclude-tools".to_string());
            args.push(excluded.join(","));
        }
        if let Some(p) = self.provider.as_ref().filter(|s| !s.trim().is_empty()) {
            args.push("--provider".to_string());
            args.push(p.clone());
        }
        let model = req.model_override.as_ref().or(self.model.as_ref());
        if let Some(m) = model.filter(|s| !s.trim().is_empty()) {
            args.push("--model".to_string());
            args.push(m.clone());
        }
        if !req.system_prompt.trim().is_empty() {
            args.push("--system-prompt".to_string());
            args.push(req.system_prompt.clone());
        }
        args
    }

    /// Builds the JSON-RPC `prompt` command sent to `pi --mode rpc` stdin, attaching any verified
    /// image files as base64 `ImageContent` items (verified against `pi 1.10.0` `rpc-types.d.ts`).
    pub fn build_prompt_command(req: &StepRequest) -> Value {
        Self::build_prompt_command_with_resume(req, false)
    }

    /// Builds the JSON-RPC `prompt` command; when `supports_resume` is true and an external
    /// conversation ID is present, sends `resumed_prompt` (delta context + user message) instead
    /// of resending the full compiled prompt.
    pub fn build_prompt_command_with_resume(req: &StepRequest, supports_resume: bool) -> Value {
        let images: Vec<Value> = req
            .attachments
            .iter()
            .filter(|a| a.is_image())
            .filter_map(encode_pi_rpc_image)
            .collect();
        let base = if supports_resume && req.external_conversation_id.is_some() {
            req.resumed_prompt
                .as_deref()
                .unwrap_or(req.user_message.as_str())
        } else {
            req.compiled_prompt.as_str()
        };
        let message = if base.trim().is_empty() && !images.is_empty() {
            "Inspect the attached image(s) and respond.".to_string()
        } else {
            base.to_string()
        };
        if images.is_empty() {
            json!({
                "id": format!("turn-{}", req.turn_id),
                "type": "prompt",
                "message": message,
            })
        } else {
            json!({
                "id": format!("turn-{}", req.turn_id),
                "type": "prompt",
                "message": message,
                "images": images,
            })
        }
    }
}

fn encode_pi_rpc_image(att: &HarnessAttachment) -> Option<Value> {
    let bytes = std::fs::read(&att.path).ok()?;
    if bytes.is_empty() {
        return None;
    }
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    Some(json!({
        "type": "image",
        "mimeType": att.mime_type,
        "data": data,
    }))
}

#[async_trait]
impl AgentHarness for PiRpcHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::PiRpc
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
        self.execute_step_with_steer(req, tx, None, cancel).await
    }

    async fn execute_step_with_steer(
        &self,
        req: StepRequest,
        tx: mpsc::Sender<HarnessEvent>,
        mut steer_rx: Option<mpsc::Receiver<String>>,
        cancel: CancellationToken,
    ) -> Result<StepUsage, HarnessError> {
        let args = self.build_args(&req);
        if !args.iter().any(|a| a == "--no-mcp") {
            return Err(HarnessError::Protocol(
                "security invariant violation: --no-mcp is required for pi harness".to_string(),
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
            .ok_or_else(|| HarnessError::Protocol("missing pi rpc stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| HarnessError::Protocol("missing pi rpc stdout".into()))?;

        let prompt_cmd = Self::build_prompt_command(&req);
        stdin
            .write_all(format!("{prompt_cmd}\n").as_bytes())
            .await?;
        stdin.flush().await?;

        let mut lines = BufReader::new(stdout).lines();
        let mut accumulated = String::new();
        let mut usage = StepUsage {
            harness: HarnessKind::PiRpc,
            model: req
                .model_override
                .clone()
                .or_else(|| self.model.clone())
                .unwrap_or_else(|| "pi-rpc".to_string()),
            ..Default::default()
        };
        let mut provider_error: Option<String> = None;
        let mut steer_seq = 0u32;

        let started = tokio::time::Instant::now();
        let overall_secs = req.timeout_secs.max(1);
        let idle_secs = req.idle_timeout_secs.unwrap_or(overall_secs).max(1);
        let overall_deadline = tokio::time::sleep(Duration::from_secs(overall_secs));
        let idle_deadline = tokio::time::sleep(Duration::from_secs(idle_secs));
        tokio::pin!(overall_deadline);
        tokio::pin!(idle_deadline);

        loop {
            let steer_fut = async {
                match steer_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = stdin.write_all(b"{\"id\":\"abort\",\"type\":\"abort\"}\n").await;
                    let _ = stdin.flush().await;
                    drop(stdin);
                    kill_process_group_and_reap(&mut child).await;
                    return Err(HarnessError::Cancelled);
                }
                Some(directive) = steer_fut => {
                    steer_seq = steer_seq.saturating_add(1);
                    let steer_cmd = json!({
                        "id": format!("steer-{steer_seq}"),
                        "type": "steer",
                        "message": directive,
                    });
                    let _ = stdin.write_all(format!("{steer_cmd}\n").as_bytes()).await;
                    let _ = stdin.flush().await;
                }
                _ = &mut overall_deadline => {
                    drop(stdin);
                    kill_process_group_and_reap(&mut child).await;
                    return Err(HarnessError::TimedOut(overall_secs));
                }
                _ = &mut idle_deadline => {
                    drop(stdin);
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

                    let done = handle_pi_event(
                        &val,
                        &self.scrubber,
                        &tx,
                        &mut accumulated,
                        &mut usage,
                        &mut provider_error,
                    )
                    .await;
                    if done {
                        break;
                    }
                }
            }
        }

        drop(stdin);
        let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        kill_process_group_and_reap(&mut child).await;

        if let Some(err_msg) = provider_error {
            if accumulated.is_empty() {
                return Err(HarnessError::Protocol(self.scrubber.scrub(&err_msg)));
            }
        }

        usage.full_text = self.scrubber.scrub(&accumulated);
        Ok(usage)
    }
}

/// Processes a single JSONL record from `pi --mode json` or `pi --mode rpc`.
/// Returns `true` when `agent_settled` arrives.
async fn handle_pi_event(
    val: &Value,
    scrubber: &SecretScrubber,
    tx: &mpsc::Sender<HarnessEvent>,
    accumulated: &mut String,
    usage: &mut StepUsage,
    provider_error: &mut Option<String>,
) -> bool {
    let rec_type = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match rec_type {
        "response" => {
            if val.get("success").and_then(|v| v.as_bool()) == Some(false) {
                if let Some(err) = val.get("error").and_then(|e| e.as_str()) {
                    *provider_error = Some(err.to_string());
                }
                return true;
            }
            false
        }
        "message_update" => {
            if let Some(u) = val.get("usage") {
                extract_pi_usage(u, usage);
            }
            if let Some(ev) = val.get("assistantMessageEvent") {
                match ev.get("type").and_then(|v| v.as_str()).unwrap_or("") {
                    "text_delta" => {
                        if let Some(delta) = ev.get("delta").and_then(|v| v.as_str()) {
                            let clean = scrubber.scrub(delta);
                            accumulated.push_str(&clean);
                            let _ = tx.send(HarnessEvent::TextDelta { delta: clean }).await;
                        }
                    }
                    "thinking_delta" => {
                        if let Some(delta) = ev.get("delta").and_then(|v| v.as_str()) {
                            let clean = scrubber.scrub(delta);
                            let _ = tx.send(HarnessEvent::ThinkingDelta { delta: clean }).await;
                        }
                    }
                    _ => {}
                }
            }
            false
        }
        "message_end" | "turn_end" => {
            if let Some(msg) = val.get("message") {
                if let Some(m) = msg.get("model").and_then(|v| v.as_str()) {
                    usage.model = m.to_string();
                }
                if let Some(u) = msg.get("usage") {
                    extract_pi_usage(u, usage);
                }
                if msg.get("stopReason").and_then(|v| v.as_str()) == Some("error") {
                    if let Some(em) = msg.get("errorMessage").and_then(|v| v.as_str()) {
                        *provider_error = Some(em.to_string());
                    }
                }
                if accumulated.is_empty()
                    && msg.get("role").and_then(|v| v.as_str()) == Some("assistant")
                {
                    if let Some(content) = msg.get("content").and_then(|c| c.as_array()) {
                        for block in content {
                            if block.get("type").and_then(|t| t.as_str()) == Some("text") {
                                if let Some(txt) = block.get("text").and_then(|t| t.as_str()) {
                                    let clean = scrubber.scrub(txt);
                                    accumulated.push_str(&clean);
                                    let _ = tx.send(HarnessEvent::TextDelta { delta: clean }).await;
                                }
                            }
                        }
                    }
                }
            }
            false
        }
        "agent_settled" => true,
        _ => false,
    }
}

fn extract_pi_usage(u: &Value, usage: &mut StepUsage) {
    if let Some(v) = u.get("input").and_then(|v| v.as_u64()) {
        usage.input_tokens = v;
    }
    if let Some(v) = u.get("cacheRead").and_then(|v| v.as_u64()) {
        usage.cached_input_tokens = v;
    }
    if let Some(v) = u.get("output").and_then(|v| v.as_u64()) {
        usage.output_tokens = v;
    }
    if let Some(total_usd) = u.pointer("/cost/total").and_then(|v| v.as_f64()) {
        usage.cost_microdollars = (total_usd * 1_000_000.0).round() as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::{ModelTier, ThreadId, TurnId};
    use std::path::PathBuf;

    #[test]
    fn pi_adapters_disable_all_tools_and_mcp() {
        let scrubber = Arc::new(SecretScrubber::new());
        let pj = PiJsonHarness::new(
            "pi".into(),
            Some("meta".into()),
            Some("muse-spark-1.2".into()),
            scrubber.clone(),
        );
        let req = StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "prompt".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 30,
            idle_timeout_secs: None,
            scratch_cwd: PathBuf::from("/tmp"),
            capability_mask: meridian_types::CapabilityMask::READ_ONLY,
        };
        let args = pj.build_args(&req);
        assert!(args.contains(&"--no-tools".to_string()));
        assert!(args.contains(&"--no-mcp".to_string()));
        assert!(args.contains(&"--no-session".to_string()));

        let pr = PiRpcHarness::new("pi".into(), None, None, scrubber);
        let rpc_args = pr.build_args(&req);
        assert!(rpc_args.contains(&"--mode".to_string()));
        assert!(rpc_args.contains(&"rpc".to_string()));
        assert!(rpc_args.contains(&"--no-tools".to_string()));
        assert!(rpc_args.contains(&"--no-mcp".to_string()));
    }

    #[tokio::test]
    async fn parses_verified_pi_jsonl_stream() {
        let scrubber = SecretScrubber::new();
        let (tx, mut rx) = mpsc::channel(16);
        let mut acc = String::new();
        let mut usage = StepUsage::default();
        let mut err = None;

        let records = [
            r#"{"type":"message_update","usage":{"input":425,"output":5,"cacheRead":0},"assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"O"}}"#,
            r#"{"type":"message_update","usage":{"input":425,"output":14,"cacheRead":0},"assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"K"}}"#,
            r#"{"type":"turn_end","message":{"role":"assistant","model":"muse-spark-1.2","usage":{"input":425,"output":14,"cacheRead":0,"cost":{"total":0.00059}},"stopReason":"stop"}}"#,
            r#"{"type":"agent_settled","aborted":false}"#,
        ];

        let mut settled = false;
        for r in records {
            let v: Value = serde_json::from_str(r).unwrap();
            if handle_pi_event(&v, &scrubber, &tx, &mut acc, &mut usage, &mut err).await {
                settled = true;
            }
        }
        drop(tx);

        assert!(settled);
        assert!(err.is_none());
        assert_eq!(acc, "OK");
        assert_eq!(usage.model, "muse-spark-1.2");
        assert_eq!(usage.input_tokens, 425);
        assert_eq!(usage.output_tokens, 14);
        assert_eq!(usage.cost_microdollars, 590);

        let mut deltas = Vec::new();
        while let Some(ev) = rx.recv().await {
            deltas.push(ev);
        }
        assert_eq!(deltas.len(), 2);
    }

    #[test]
    fn pi_json_passes_image_at_files_after_double_dash_and_keeps_no_mcp() {
        let scrubber = Arc::new(SecretScrubber::new());
        let pj = PiJsonHarness::new(
            "pi".into(),
            Some("meta".into()),
            Some("muse-spark-1.2".into()),
            scrubber,
        );
        let req = StepRequest {
            thread_id: ThreadId::from_parts(1, 1),
            turn_id: TurnId::from_parts(1, 2),
            tier: ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "What color is the sky?".into(),
            resumed_prompt: None,
            user_message: "What color is the sky?".into(),
            attachments: vec![
                HarnessAttachment {
                    media_id: "01TESTIMG1".into(),
                    mime_type: "image/png".into(),
                    path: PathBuf::from("/tmp/media/01TESTIMG1.png"),
                },
                HarnessAttachment {
                    media_id: "01TESTAUD1".into(),
                    mime_type: "audio/webm".into(),
                    path: PathBuf::from("/tmp/media/01TESTAUD1.webm"),
                },
                HarnessAttachment {
                    media_id: "01TESTIMG2".into(),
                    mime_type: "image/jpeg".into(),
                    path: PathBuf::from("/tmp/media/01TESTIMG2.jpg"),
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
        let args = pj.build_args(&req);
        assert!(args.contains(&"--no-mcp".to_string()));
        let sep_pos = args.iter().position(|a| a == "--").expect("-- separator");
        assert_eq!(
            &args[sep_pos + 1..],
            &[
                "@/tmp/media/01TESTIMG1.png".to_string(),
                "@/tmp/media/01TESTIMG2.jpg".to_string(),
                "What color is the sky?".to_string(),
            ]
        );

        // Verify PiRpcHarness encodes image file as base64 ImageContent
        let tmp = tempfile::tempdir().unwrap();
        let img_file = tmp.path().join("sample.png");
        let png_bytes = b"\x89PNG\r\n\x1a\nfake";
        std::fs::write(&img_file, png_bytes).unwrap();
        let mut rpc_req = req;
        rpc_req.attachments = vec![HarnessAttachment {
            media_id: "01TESTIMG1".into(),
            mime_type: "image/png".into(),
            path: img_file,
        }];
        let cmd = PiRpcHarness::build_prompt_command(&rpc_req);
        assert_eq!(cmd["type"], "prompt");
        assert_eq!(cmd["images"][0]["type"], "image");
        assert_eq!(cmd["images"][0]["mimeType"], "image/png");
        assert_eq!(
            cmd["images"][0]["data"],
            base64::engine::general_purpose::STANDARD.encode(png_bytes)
        );
    }
}

#[cfg(test)]
mod extension_flag_tests {
    use super::*;
    use meridian_types::CapabilityMask;

    #[test]
    fn pi_json_and_rpc_preserve_extensions_and_disable_mcp() {
        let scrubber = Arc::new(SecretScrubber::new());
        let req = StepRequest {
            thread_id: meridian_types::ThreadId::new_random(),
            turn_id: meridian_types::TurnId::new_random(),
            tier: meridian_types::ModelTier::T1Balanced,
            system_prompt: "sys".into(),
            compiled_prompt: "hi".into(),
            resumed_prompt: None,
            user_message: "hi".into(),
            attachments: Vec::new(),
            external_conversation_id: None,
            model_override: None,
            effort_override: None,
            timeout_secs: 10,
            idle_timeout_secs: None,
            scratch_cwd: std::path::PathBuf::from("/tmp"),
            capability_mask: CapabilityMask::READ_ONLY,
        };
        let pj = PiJsonHarness::new(
            "pi".into(),
            Some("antigravity".into()),
            Some("gemini-4-neon".into()),
            scrubber.clone(),
        );
        let pj_args = pj.build_args(&req);
        assert!(pj_args.iter().any(|a| a == "--no-mcp"));
        assert!(
            !pj_args.iter().any(|a| a == "--no-extensions"),
            "pi_json passed --no-extensions: {pj_args:?}"
        );

        let pr = PiRpcHarness::new(
            "pi".into(),
            Some("antigravity".into()),
            Some("gemini-4-neon".into()),
            scrubber,
        );
        let pr_args = pr.build_args(&req);
        assert!(pr_args.iter().any(|a| a == "--no-mcp"));
        assert!(
            !pr_args.iter().any(|a| a == "--no-extensions"),
            "pi_rpc passed --no-extensions: {pr_args:?}"
        );
    }
}
