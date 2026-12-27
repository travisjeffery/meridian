use crate::{AppState, RuntimeHandle, api_error, runtime};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use meridian_harness::process::kill_process_group_and_reap;
use meridian_kernel::{
    DirectiveError, QuartermasterAction, QuartermasterDispatchRequest, QuartermasterTaskRequest,
    QuartermasterTaskStatus, QuartermasterTasksRequest, StagedQuartermasterDispatch,
};
use meridian_types::{
    CapabilityClass, CasHash, QuartermasterConfig, SecretScrubber, ThreadId, canonicalize_json_str,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::process::Stdio;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;

/// Hard cap on captured stdout bytes from `quartermaster-rs` (256 KiB).
pub const MAX_QM_STDOUT_BYTES: usize = 256 * 1024;
/// Hard cap on captured stderr bytes from `quartermaster-rs` (32 KiB).
pub const MAX_QM_STDERR_BYTES: usize = 32 * 1024;

/// Explicit non-secret environment variable allowlist forwarded to `quartermaster-rs`.
/// Strips `MCP_MUX_TOKEN`, `MERIDIAN_MCP_TOKEN`, `AWS_*`, LLM API keys, `VAPID_*`,
/// and `QUARTERMASTER_TASK` via `env_clear()`.
pub const ALLOWED_QM_ENV_VARS: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TERM",
    "LANG",
    "LC_ALL",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
];

#[derive(Debug, Error)]
pub enum QuartermasterError {
    #[error("quartermaster bridge disabled")]
    Disabled,
    #[error("invalid quartermaster request: {0}")]
    Validation(#[from] DirectiveError),
    #[error("staged payload BLAKE3 hash mismatch: expected {expected}, computed {actual}")]
    PayloadHashMismatch { expected: CasHash, actual: CasHash },
    #[error("quartermaster command timed out after {0}s")]
    TimedOut(u64),
    #[error("failed to spawn '{bin}': {source}")]
    Spawn {
        bin: String,
        #[source]
        source: std::io::Error,
    },
    #[error("quartermaster exited with status {code:?}: {stderr}")]
    ProcessFailed { code: Option<i32>, stderr: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuartermasterExecResult {
    pub action: String,
    pub argv: Vec<String>,
    pub data: Option<Value>,
    pub raw_output: String,
    pub summary: String,
    pub truncated: bool,
}

/// Controlled Quartermaster CLI bridge.
///
/// Security invariants:
/// - Executes ONLY the configured binary via `tokio::process::Command::new(bin).args(argv)`
///   (never `sh -c`, `bash -c`, or shell string interpolation).
/// - Narrow typed allowlist: `catchup`, `tasks`, `task`, `dispatch`, `decision list`,
///   and human-initiated Inbox decision answers (`note`, `decision answer`).
/// - Enforces wall-clock timeout (reaping the child process group on timeout), output size cap,
///   secret scrubbing, `kill_on_drop(true)`, and allowlisted child environment.
/// - `dispatch` executes only from validated, BLAKE3-hash-bound staged payloads when
///   `require_approval_for_dispatch = true`.
#[derive(Clone)]
pub struct QuartermasterBridge {
    config: QuartermasterConfig,
    scrubber: Arc<SecretScrubber>,
}

impl QuartermasterBridge {
    pub fn new(config: QuartermasterConfig, scrubber: Arc<SecretScrubber>) -> Self {
        Self { config, scrubber }
    }

    pub fn config(&self) -> &QuartermasterConfig {
        &self.config
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    pub fn require_approval_for_dispatch(&self) -> bool {
        self.config.require_approval_for_dispatch
    }

    /// Executes an allowlisted Quartermaster action directly (validates all args first).
    /// Callers MUST check `require_approval_for_dispatch()` for `QuartermasterAction::Dispatch`
    /// and stage an Inbox approval draft instead of calling this directly when approval is required.
    pub async fn execute_action(
        &self,
        action: &QuartermasterAction,
    ) -> Result<QuartermasterExecResult, QuartermasterError> {
        if !self.config.enabled {
            return Err(QuartermasterError::Disabled);
        }
        let argv = action.to_argv()?;
        self.spawn_and_capture(action.action_name(), &argv).await
    }

    /// Executes an approved `quartermaster.dispatch` outbox intent after verifying:
    /// 1. Bridge is enabled
    /// 2. Canonical JSON BLAKE3 digest matches `expected_blake3`
    /// 3. Structured fields and `argv` pass the strict allowlist validator and match exactly
    pub async fn execute_approved_dispatch(
        &self,
        payload_json: &str,
        expected_blake3: CasHash,
    ) -> Result<QuartermasterExecResult, QuartermasterError> {
        if !self.config.enabled {
            return Err(QuartermasterError::Disabled);
        }
        let (canon_json, actual_hash) = canonicalize_json_str(payload_json).map_err(|e| {
            QuartermasterError::Validation(DirectiveError::InvalidJson(e.to_string()))
        })?;
        if actual_hash != expected_blake3 {
            return Err(QuartermasterError::PayloadHashMismatch {
                expected: expected_blake3,
                actual: actual_hash,
            });
        }
        let staged = StagedQuartermasterDispatch::parse_and_verify(&canon_json)?;
        self.spawn_and_capture("dispatch", &staged.argv).await
    }

    async fn spawn_and_capture(
        &self,
        action_name: &str,
        argv: &[String],
    ) -> Result<QuartermasterExecResult, QuartermasterError> {
        let mut cmd = Command::new(&self.config.bin);
        apply_restricted_qm_env(&mut cmd);
        cmd.args(argv)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|source| QuartermasterError::Spawn {
            bin: self.config.bin.clone(),
            source,
        })?;

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let stdout_task = tokio::spawn(async move {
            match stdout {
                Some(pipe) => read_capped(pipe, MAX_QM_STDOUT_BYTES).await,
                None => Ok((Vec::new(), false)),
            }
        });
        let stderr_task = tokio::spawn(async move {
            match stderr {
                Some(pipe) => read_capped(pipe, MAX_QM_STDERR_BYTES).await,
                None => Ok((Vec::new(), false)),
            }
        });

        let timeout_secs = self.config.timeout_secs.max(1);
        let status =
            match tokio::time::timeout(Duration::from_secs(timeout_secs), child.wait()).await {
                Ok(Ok(st)) => st,
                Ok(Err(source)) => {
                    kill_process_group_and_reap(&mut child).await;
                    stdout_task.abort();
                    stderr_task.abort();
                    return Err(QuartermasterError::Spawn {
                        bin: self.config.bin.clone(),
                        source,
                    });
                }
                Err(_) => {
                    kill_process_group_and_reap(&mut child).await;
                    stdout_task.abort();
                    stderr_task.abort();
                    return Err(QuartermasterError::TimedOut(timeout_secs));
                }
            };

        let (stdout_bytes, stdout_truncated) = stdout_task
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_else(|| (Vec::new(), false));
        let (stderr_bytes, _) = stderr_task
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_else(|| (Vec::new(), false));

        let raw_stdout = String::from_utf8_lossy(&stdout_bytes).trim().to_string();
        let raw_stderr = String::from_utf8_lossy(&stderr_bytes).trim().to_string();
        let scrubbed_stdout = self.scrubber.scrub(&raw_stdout);
        let scrubbed_stderr = self.scrubber.scrub(&raw_stderr);

        if !status.success() {
            let err_detail = if !scrubbed_stderr.is_empty() {
                scrubbed_stderr
            } else if !scrubbed_stdout.is_empty() {
                scrubbed_stdout
            } else {
                "non-zero exit status".to_string()
            };
            return Err(QuartermasterError::ProcessFailed {
                code: status.code(),
                stderr: err_detail,
            });
        }

        let parsed_data = if !stdout_truncated {
            serde_json::from_str::<Value>(&scrubbed_stdout).ok()
        } else {
            None
        };
        let summary = render_readable_summary(
            action_name,
            parsed_data.as_ref(),
            &scrubbed_stdout,
            stdout_truncated,
        );

        Ok(QuartermasterExecResult {
            action: action_name.to_string(),
            argv: argv.to_vec(),
            data: parsed_data,
            raw_output: scrubbed_stdout,
            summary,
            truncated: stdout_truncated,
        })
    }
}

pub fn apply_restricted_qm_env(cmd: &mut Command) {
    cmd.env_clear();
    for key in ALLOWED_QM_ENV_VARS {
        if let Ok(val) = std::env::var(key) {
            if !val.is_empty() {
                cmd.env(key, val);
            }
        }
    }
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    let mut truncated = false;
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if out.len() < max_bytes {
            let remaining = max_bytes - out.len();
            let take = n.min(remaining);
            out.extend_from_slice(&buf[..take]);
            if take < n {
                truncated = true;
            }
        } else {
            truncated = true;
        }
    }
    Ok((out, truncated))
}

/// Formats Quartermaster JSON output into concise, readable Markdown for chat responses.
pub fn render_readable_summary(
    action: &str,
    data: Option<&Value>,
    raw_output: &str,
    truncated: bool,
) -> String {
    let mut md = match (action, data) {
        ("catchup", Some(Value::Object(obj))) => render_catchup_markdown(obj),
        ("tasks", Some(val)) => render_tasks_markdown(val),
        ("task", Some(Value::Object(obj))) => render_task_markdown(obj),
        ("dispatch", Some(Value::Object(obj))) => render_dispatch_markdown(obj),
        ("note", _) => {
            "### Quartermaster Note Recorded\n\nAnswer note appended to task.".to_string()
        }
        ("decision_answer", Some(Value::Object(obj))) => {
            let id = obj.get("id").and_then(Value::as_str).unwrap_or("decision");
            format!("### Quartermaster Decision Answered\n\nRecorded answer on `{id}`.")
        }
        _ => {
            let preview: String = raw_output.chars().take(3500).collect();
            format!("### Quartermaster `{action}`\n\n```json\n{preview}\n```")
        }
    };
    if truncated {
        md.push_str("\n\n*(Output truncated to bridge capture limit.)*");
    }
    md
}

fn render_catchup_markdown(obj: &serde_json::Map<String, Value>) -> String {
    let mut out = String::from("### Quartermaster Catchup\n\n");
    if let Some(counts) = obj.get("status_counts").and_then(Value::as_object) {
        let mut parts: Vec<String> = counts
            .iter()
            .map(|(k, v)| format!("**{k}**: {}", v.as_u64().unwrap_or(0)))
            .collect();
        parts.sort();
        if !parts.is_empty() {
            out.push_str(&format!("- Status counts: {}\n", parts.join(" · ")));
        }
    }
    if let Some(total) = obj.get("total_non_closed").and_then(Value::as_u64) {
        let held = obj.get("held_count").and_then(Value::as_u64).unwrap_or(0);
        out.push_str(&format!(
            "- Active non-closed: **{total}** (held: {held})\n"
        ));
    }
    if let Some(needs) = obj.get("needs_you").and_then(Value::as_array) {
        out.push_str(&format!("\n**Needs You ({}):**\n", needs.len()));
        if needs.is_empty() {
            out.push_str("- (none)\n");
        } else {
            for item in needs.iter().take(15) {
                let id = item.get("id").and_then(Value::as_str).unwrap_or("?");
                let title = item.get("title").and_then(Value::as_str).unwrap_or("");
                let prio = item
                    .get("priority")
                    .and_then(Value::as_u64)
                    .map(|p| format!("P{p}"))
                    .unwrap_or_default();
                out.push_str(&format!("- `{id}` ({prio}) {title}\n"));
            }
        }
    }
    if let Some(dec_count) = obj
        .get("other_open_decisions_count")
        .and_then(Value::as_u64)
    {
        out.push_str(&format!("\n- Open decisions: **{dec_count}**\n"));
    }
    if out.trim() == "### Quartermaster Catchup" {
        let pretty = serde_json::to_string_pretty(obj).unwrap_or_default();
        let preview: String = pretty.chars().take(3500).collect();
        out.push_str(&format!("```json\n{preview}\n```"));
    }
    out.trim().to_string()
}

fn render_tasks_markdown(val: &Value) -> String {
    let items = val
        .as_array()
        .or_else(|| val.get("tasks").and_then(Value::as_array));
    let Some(list) = items else {
        let pretty = serde_json::to_string_pretty(val).unwrap_or_default();
        let preview: String = pretty.chars().take(3500).collect();
        return format!("### Quartermaster Tasks\n\n```json\n{preview}\n```");
    };

    let mut out = format!("### Quartermaster Tasks ({})\n\n", list.len());
    if list.is_empty() {
        out.push_str("No matching tasks found.");
        return out;
    }
    for item in list.iter().take(50) {
        let id = item.get("id").and_then(Value::as_str).unwrap_or("?");
        let status = item.get("status").and_then(Value::as_str).unwrap_or("?");
        let title = item.get("title").and_then(Value::as_str).unwrap_or("");
        let repo = item
            .get("repo")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|r| format!(" · `{r}`"))
            .unwrap_or_default();
        let claimed = item
            .get("claimed_by")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(|c| format!(" · claimed by `{c}`"))
            .unwrap_or_default();
        out.push_str(&format!("- `{id}` [{status}]{repo}{claimed} — {title}\n"));
    }
    if list.len() > 50 {
        out.push_str(&format!("\n*(Showing 50 of {} tasks.)*", list.len()));
    }
    out.trim().to_string()
}

fn render_task_markdown(obj: &serde_json::Map<String, Value>) -> String {
    let id = obj.get("id").and_then(Value::as_str).unwrap_or("unknown");
    let title = obj.get("title").and_then(Value::as_str).unwrap_or("");
    let status = obj.get("status").and_then(Value::as_str).unwrap_or("?");
    let mut out = format!("### Quartermaster Task `{id}`\n\n");
    if !title.is_empty() {
        out.push_str(&format!("**{title}**\n\n"));
    }
    out.push_str(&format!("- Status: `{status}`\n"));
    if let Some(repo) = obj
        .get("repo")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        out.push_str(&format!("- Repo: `{repo}`\n"));
    }
    if let Some(prio) = obj.get("priority").and_then(Value::as_u64) {
        out.push_str(&format!("- Priority: `P{prio}`\n"));
    }
    if let Some(claimed_by) = obj
        .get("claim")
        .and_then(|c| c.get("claimed_by"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        out.push_str(&format!("- Claimed by: `{claimed_by}`\n"));
    }
    if let Some(desc) = obj
        .get("description")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        let preview: String = desc.trim().chars().take(1200).collect();
        out.push_str(&format!("\n**Description:**\n{preview}\n"));
    }
    if let Some(notes) = obj.get("notes").and_then(Value::as_array) {
        if !notes.is_empty() {
            out.push_str(&format!("\n**Recent Notes ({}):**\n", notes.len()));
            for n in notes.iter().take(10) {
                let text = n
                    .get("body")
                    .or_else(|| n.get("content"))
                    .or_else(|| n.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let snippet: String = text.trim().chars().take(240).collect();
                if !snippet.is_empty() {
                    out.push_str(&format!("- {snippet}\n"));
                }
            }
        }
    }
    out.trim().to_string()
}

fn render_dispatch_markdown(obj: &serde_json::Map<String, Value>) -> String {
    let pretty = serde_json::to_string_pretty(obj).unwrap_or_default();
    let preview: String = pretty.chars().take(2000).collect();
    format!("### Quartermaster Dispatch Executed\n\n```json\n{preview}\n```")
}

// =============================================================================
// HTTP API Routes (/api/v1/quartermaster/*)
// =============================================================================

pub fn attach_quartermaster_routes(api: Router<AppState>) -> Router<AppState> {
    api.route("/quartermaster/catchup", get(get_qm_catchup))
        .route("/quartermaster/tasks", get(get_qm_tasks))
        .route("/quartermaster/tasks/{id}", get(get_qm_task))
        .route("/quartermaster/dispatch", post(post_qm_dispatch))
}

fn qm_error_response(err: QuartermasterError) -> Response {
    match err {
        QuartermasterError::Disabled => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "quartermaster bridge disabled",
        ),
        QuartermasterError::Validation(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
        QuartermasterError::PayloadHashMismatch { .. } => {
            api_error(StatusCode::CONFLICT, err.to_string())
        }
        QuartermasterError::TimedOut(_) => api_error(StatusCode::GATEWAY_TIMEOUT, err.to_string()),
        QuartermasterError::Spawn { .. } | QuartermasterError::ProcessFailed { .. } => {
            api_error(StatusCode::BAD_GATEWAY, err.to_string())
        }
    }
}

async fn get_qm_catchup(State(state): State<AppState>) -> Response {
    match state
        .runtime
        .quartermaster()
        .execute_action(&QuartermasterAction::Catchup)
        .await
    {
        Ok(res) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "action": res.action,
                "data": res.data,
                "raw_output": res.raw_output,
                "summary": res.summary,
                "truncated": res.truncated,
            })),
        )
            .into_response(),
        Err(e) => qm_error_response(e),
    }
}

async fn get_qm_tasks(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let mut req = QuartermasterTasksRequest::default();
    for (key, val) in params {
        match key.as_str() {
            "status" => {
                if !val.is_empty() {
                    match QuartermasterTaskStatus::parse_strict(&val) {
                        Ok(st) => req.status = Some(st),
                        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.to_string()),
                    }
                }
            }
            "repo" => {
                if !val.is_empty() {
                    req.repo = Some(val);
                }
            }
            "limit" => {
                if !val.is_empty() {
                    match val.parse::<u16>() {
                        Ok(n) => req.limit = Some(n),
                        Err(_) => {
                            return api_error(
                                StatusCode::BAD_REQUEST,
                                "limit must be an integer between 1 and 500",
                            );
                        }
                    }
                }
            }
            other => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("unknown query parameter '{other}'"),
                );
            }
        }
    }

    let action = QuartermasterAction::Tasks(req);
    if let Err(e) = action.validate() {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    match state.runtime.quartermaster().execute_action(&action).await {
        Ok(res) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "action": res.action,
                "data": res.data,
                "raw_output": res.raw_output,
                "summary": res.summary,
                "truncated": res.truncated,
            })),
        )
            .into_response(),
        Err(e) => qm_error_response(e),
    }
}

async fn get_qm_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let mut notes_limit: Option<u16> = None;
    for (key, val) in params {
        match key.as_str() {
            "notes_limit" => {
                if !val.is_empty() {
                    match val.parse::<u16>() {
                        Ok(n) => notes_limit = Some(n),
                        Err(_) => {
                            return api_error(
                                StatusCode::BAD_REQUEST,
                                "notes_limit must be an integer between 1 and 500",
                            );
                        }
                    }
                }
            }
            other => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("unknown query parameter '{other}'"),
                );
            }
        }
    }

    let action = QuartermasterAction::Task(QuartermasterTaskRequest { id, notes_limit });
    if let Err(e) = action.validate() {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    match state.runtime.quartermaster().execute_action(&action).await {
        Ok(res) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "action": res.action,
                "data": res.data,
                "raw_output": res.raw_output,
                "summary": res.summary,
                "truncated": res.truncated,
            })),
        )
            .into_response(),
        Err(e) => qm_error_response(e),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchHttpReq {
    id: String,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    actor: Option<String>,
    #[serde(default)]
    ttl: Option<String>,
    #[serde(default)]
    verify: bool,
    #[serde(default)]
    candidates: Option<u8>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    source_command: Option<String>,
}

async fn post_qm_dispatch(State(state): State<AppState>, Json(raw_body): Json<Value>) -> Response {
    if !state.runtime.quartermaster().is_enabled() {
        return qm_error_response(QuartermasterError::Disabled);
    }
    let req: DispatchHttpReq = match serde_json::from_value(raw_body) {
        Ok(r) => r,
        Err(e) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("invalid dispatch body: {e}"),
            );
        }
    };
    let thread_id = match req.thread_id {
        Some(ref s) if !s.trim().is_empty() => match ThreadId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid thread_id"),
        },
        _ => None,
    };

    let dispatch_req = QuartermasterDispatchRequest {
        id: req.id,
        agent: req.agent,
        model: req.model,
        actor: req.actor,
        ttl: req.ttl,
        verify: req.verify,
        candidates: req.candidates,
    };
    let staged = match StagedQuartermasterDispatch::from_request(&dispatch_req) {
        Ok(s) => s,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.to_string()),
    };

    if state
        .runtime
        .quartermaster()
        .require_approval_for_dispatch()
    {
        let payload_json = match serde_json::to_string(&staged) {
            Ok(s) => s,
            Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };

        let intent = match state
            .runtime
            .stage_detached_outbox_intent(
                thread_id,
                "quartermaster".to_string(),
                "dispatch".to_string(),
                payload_json,
                None,
            )
            .await
        {
            Ok(i) => i,
            Err(e) => return api_error(StatusCode::BAD_REQUEST, e.to_string()),
        };

        let summary = format!(
            "Draft staged for approval (`quartermaster.dispatch` for `{}` — intent `{}`, rev {}, `b3:{}…`). Review and approve in Inbox before execution.",
            staged.id,
            intent.intent_id,
            intent.revision,
            &intent.payload_blake3.to_hex()[..12]
        );

        // When invoked from a chat thread (e.g. web composer `/qm dispatch`), record the exchange in the thread.
        if let Some(tid) = thread_id {
            let user_text = req
                .source_command
                .unwrap_or_else(|| format!("/qm dispatch {}", staged.id));
            let _ = record_direct_qm_thread_exchange(
                &state.runtime,
                tid,
                user_text,
                "dispatch",
                CapabilityClass::W2WriteExternal,
                serde_json::to_string(&dispatch_req).unwrap_or_else(|_| "{}".into()),
                true,
                summary.clone(),
                None,
            )
            .await;
        }

        return (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "staged_for_approval": true,
                "intent_id": intent.intent_id,
                "payload_blake3": intent.payload_blake3.to_hex(),
                "revision": intent.revision,
                "approval": intent,
                "summary": summary,
            })),
        )
            .into_response();
    }

    // Approval not required -> execute validated dispatch directly
    let action = QuartermasterAction::Dispatch(dispatch_req.clone());
    match state.runtime.quartermaster().execute_action(&action).await {
        Ok(res) => {
            state
                .runtime
                .watches()
                .register_auto_quartermaster_dispatch(
                    &state.runtime,
                    &staged.id,
                    thread_id,
                    res.data.as_ref(),
                    runtime::now_ms(),
                );
            if let Some(tid) = thread_id {
                let user_text = req
                    .source_command
                    .unwrap_or_else(|| format!("/qm dispatch {}", staged.id));
                let cas = state
                    .runtime
                    .storage()
                    .put_cas_blob(
                        "application/json",
                        res.raw_output.as_bytes(),
                        runtime::now_ms(),
                    )
                    .ok()
                    .map(|m| m.hash);
                let _ = record_direct_qm_thread_exchange(
                    &state.runtime,
                    tid,
                    user_text,
                    "dispatch",
                    CapabilityClass::W2WriteExternal,
                    serde_json::to_string(&dispatch_req).unwrap_or_else(|_| "{}".into()),
                    true,
                    res.summary.clone(),
                    cas,
                )
                .await;
            }
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "staged_for_approval": false,
                    "action": res.action,
                    "data": res.data,
                    "raw_output": res.raw_output,
                    "summary": res.summary,
                    "truncated": res.truncated,
                })),
            )
                .into_response()
        }
        Err(e) => qm_error_response(e),
    }
}

/// Records a synchronous `/qm` command exchange as a completed direct turn with tool-call provenance.
#[allow(clippy::too_many_arguments)]
pub async fn record_direct_qm_thread_exchange(
    runtime: &RuntimeHandle,
    thread_id: ThreadId,
    user_text: String,
    action_name: &str,
    cap: CapabilityClass,
    args_json: String,
    succeeded: bool,
    assistant_markdown: String,
    output_cas_hash: Option<CasHash>,
) -> Result<(), crate::RuntimeError> {
    let turn_id = runtime
        .start_direct_turn(thread_id, user_text, "web-qm".to_string())
        .await?;
    let preview: String = assistant_markdown.chars().take(1000).collect();
    let _ = runtime
        .record_bridge_tool_call(
            thread_id,
            turn_id,
            "quartermaster".to_string(),
            action_name.to_string(),
            cap,
            args_json,
            succeeded,
            Some(preview),
            output_cas_hash,
            if succeeded {
                None
            } else {
                Some(assistant_markdown.clone())
            },
        )
        .await;
    runtime
        .finish_direct_turn(
            thread_id,
            turn_id,
            format!("quartermaster:{action_name}"),
            assistant_markdown,
        )
        .await
}
