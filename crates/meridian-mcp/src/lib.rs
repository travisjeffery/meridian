pub mod classify;
pub mod outbox;

pub use classify::classify_tool_capability;
pub use outbox::{ApprovedOutboxDispatch, ReconcileProbeRequest, run_read_after_write_probe};

use meridian_types::{
    CapabilityClass, CasHash, ConfigError, McpConfig, ReconcileOutcome, SecretScrubber,
    SecurityLayer, TimestampMs, canonicalize_json_str, is_forbidden_server, normalize_server_name,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::Semaphore;
use url::Url;

/// Maximum concurrent in-flight MCP requests per upstream server (docs/DESIGN.md §4.5).
pub const PER_MCP_SERVER_SLOTS: usize = 4;

#[derive(Debug, Error)]
pub enum McpPolicyError {
    #[error("security policy violation at {layer:?} layer: forbidden server '{server}' ({rule})")]
    SecurityPolicyViolation {
        server: String,
        tool: String,
        rule: String,
        layer: SecurityLayer,
    },
    #[error("external write requires approved Outbox dispatch: {server}.{tool} ({cap:?})")]
    WriteBlockedDirect {
        server: String,
        tool: String,
        cap: CapabilityClass,
    },
    #[error("payload BLAKE3 digest mismatch: expected {expected}, computed {actual}")]
    PayloadHashMismatch { expected: CasHash, actual: CasHash },
    #[error("config error: {0}")]
    Config(#[from] ConfigError),
    #[error("token file error: {0}")]
    Token(String),
    #[error("invalid mcp-mux url: {0}")]
    Url(#[from] url::ParseError),
    #[error("http transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("protocol error: {0}")]
    Protocol(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpToolInfo {
    pub server: String,
    pub name: String,
    pub description: String,
    pub capability: CapabilityClass,
    pub input_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpToolResult {
    pub server: String,
    pub tool: String,
    pub capability: CapabilityClass,
    pub content_text: String,
    pub raw_json: Value,
    pub is_error: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerStatus {
    pub name: String,
    pub allowed: bool,
    pub read_only_enforced: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpTokenHealth {
    pub token_path: String,
    pub file_exists: bool,
    pub token_loaded: bool,
    pub permissions_ok_0600: bool,
    pub mode_octal: Option<String>,
    pub modified_at_ms: Option<TimestampMs>,
    pub age_hours: Option<u64>,
    pub expiry_status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerHealthRow {
    pub name: String,
    pub allowed: bool,
    pub reachable: bool,
    pub available_permits: usize,
    pub max_permits: usize,
    pub cached_tool_count: usize,
    pub error: Option<String>,
}

/// Streamable HTTP `mcp-mux` client enforcing:
/// - 3-layer `admitter` exclusion (Layer 1: Config/Boot, Layer 2: Transport URL, Layer 3: Tool-Call)
/// - Per-MCP-server concurrency cap (`PER_MCP_SERVER_SLOTS = 4`)
/// - Direct `call_tool` strictly read-only; external `W2` mutations MUST pass through
///   `call_approved_w2_tool` with a verified BLAKE3 payload hash & idempotency key!
#[derive(Clone)]
pub struct McpMuxClient {
    base_url: Url,
    token_path: PathBuf,
    enforce_token_permissions: bool,
    allowed_servers: BTreeSet<String>,
    read_only_mode: bool,
    token: Option<Arc<SecretString>>,
    http: reqwest::Client,
    sessions: Arc<RwLock<HashMap<String, String>>>,
    server_semaphores: Arc<RwLock<HashMap<String, Arc<Semaphore>>>>,
    scrubber: Arc<SecretScrubber>,
}

impl std::fmt::Debug for McpMuxClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpMuxClient")
            .field("base_url", &self.base_url.as_str())
            .field("allowed_servers", &self.allowed_servers)
            .field("read_only_mode", &self.read_only_mode)
            .field("token_loaded", &self.token.is_some())
            .finish()
    }
}

impl McpMuxClient {
    pub fn from_config(cfg: &McpConfig) -> Result<Self, McpPolicyError> {
        // Layer 1: Config / Boot validation (rejects admitter hard!)
        if let Err(e) = cfg.validate() {
            return match e {
                ConfigError::SecurityPolicyViolation { server, rule } => {
                    Err(McpPolicyError::SecurityPolicyViolation {
                        server,
                        tool: "*".to_string(),
                        rule,
                        layer: SecurityLayer::ConfigBoot,
                    })
                }
                other => Err(McpPolicyError::Config(other)),
            };
        }

        let mut base = cfg.base_url.trim().to_string();
        if !base.ends_with('/') {
            base.push('/');
        }
        let base_url = Url::parse(&base)?;

        let mut scrubber = SecretScrubber::new();
        let token = load_token_optional(&cfg.token_path, cfg.enforce_token_permissions)?;
        if let Some(ref sec) = token {
            scrubber.register_secret(sec.expose_secret().to_string());
        }

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(5))
            .build()?;

        let mut sems = HashMap::new();
        for srv in &cfg.allowed_servers {
            sems.insert(srv.clone(), Arc::new(Semaphore::new(PER_MCP_SERVER_SLOTS)));
        }

        Ok(Self {
            base_url,
            token_path: cfg.token_path.clone(),
            enforce_token_permissions: cfg.enforce_token_permissions,
            allowed_servers: cfg.allowed_servers.clone(),
            read_only_mode: cfg.read_only_mode,
            token: token.map(Arc::new),
            http,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            server_semaphores: Arc::new(RwLock::new(sems)),
            scrubber: Arc::new(scrubber),
        })
    }

    pub fn base_url_str(&self) -> &str {
        self.base_url.as_str()
    }

    /// Inspects bearer token file hygiene and rotation age without ever reading or exposing secrets.
    pub fn token_health(&self, now_ms: TimestampMs) -> McpTokenHealth {
        let path_str = self.token_path.display().to_string();
        let exists = self.token_path.exists();
        if !exists {
            return McpTokenHealth {
                token_path: path_str,
                file_exists: false,
                token_loaded: self.token.is_some(),
                permissions_ok_0600: false,
                mode_octal: None,
                modified_at_ms: None,
                age_hours: None,
                expiry_status: "missing".to_string(),
            };
        }

        let meta = std::fs::metadata(&self.token_path).ok();
        let (permissions_ok_0600, mode_octal) = {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Some(ref m) = meta {
                    let mode = m.permissions().mode() & 0o777;
                    ((mode & 0o077) == 0, Some(format!("{mode:04o}")))
                } else {
                    (false, None)
                }
            }
            #[cfg(not(unix))]
            {
                (true, None)
            }
        };

        let modified_at_ms = meta
            .as_ref()
            .and_then(|m| m.modified().ok())
            .and_then(|st| st.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as TimestampMs);
        let age_hours =
            modified_at_ms.map(|mt| (now_ms.saturating_sub(mt).max(0) as u64) / 3_600_000);

        let expiry_status = if !permissions_ok_0600 && self.enforce_token_permissions {
            "insecure_permissions".to_string()
        } else if !self.has_token() {
            "empty".to_string()
        } else if let Some(hrs) = age_hours {
            if hrs >= 24 * 30 {
                "rotation_recommended".to_string()
            } else if hrs >= 24 * 21 {
                "aging".to_string()
            } else {
                "healthy".to_string()
            }
        } else {
            "healthy".to_string()
        };

        McpTokenHealth {
            token_path: path_str,
            file_exists: true,
            token_loaded: self.has_token(),
            permissions_ok_0600,
            mode_octal,
            modified_at_ms,
            age_hours,
            expiry_status,
        }
    }

    pub fn has_token(&self) -> bool {
        self.token.is_some()
    }

    pub fn per_server_limit(&self) -> usize {
        PER_MCP_SERVER_SLOTS
    }

    pub fn available_permits_for(&self, server: &str) -> usize {
        let norm = normalize_server_name(server);
        self.semaphore_for(&norm).available_permits()
    }

    fn semaphore_for(&self, norm_server: &str) -> Arc<Semaphore> {
        {
            let guard = self.server_semaphores.read().expect("sem lock poisoned");
            if let Some(s) = guard.get(norm_server) {
                return s.clone();
            }
        }
        let mut guard = self.server_semaphores.write().expect("sem lock poisoned");
        guard
            .entry(norm_server.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(PER_MCP_SERVER_SLOTS)))
            .clone()
    }

    pub fn allowed_servers(&self) -> Vec<McpServerStatus> {
        self.allowed_servers
            .iter()
            .map(|name| McpServerStatus {
                name: name.clone(),
                allowed: true,
                read_only_enforced: self.read_only_mode,
            })
            .collect()
    }

    /// Layer 2: Transport URL Guard.
    /// Single chokepoint building `http://127.0.0.1:9444/<server>/mcp`.
    /// Hard-rejects `admitter` in any casing, percent-encoding, or path-traversal form.
    pub fn resolve_upstream_url(&self, server: &str) -> Result<Url, McpPolicyError> {
        if is_forbidden_server(server) {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: "*".to_string(),
                rule: "admitter_hard_excluded_layer2_transport".to_string(),
                layer: SecurityLayer::Transport,
            });
        }

        let norm = normalize_server_name(server);
        if norm.is_empty()
            || norm.contains('/')
            || norm.contains('\\')
            || norm.contains("..")
            || !self.allowed_servers.contains(&norm)
        {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: "*".to_string(),
                rule: format!("server_not_allowed_layer2_transport:{norm}"),
                layer: SecurityLayer::Transport,
            });
        }

        let url = self.base_url.join(&format!("{norm}/mcp"))?;
        if is_forbidden_server(url.path()) {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: "*".to_string(),
                rule: "admitter_detected_in_resolved_url_layer2".to_string(),
                layer: SecurityLayer::Transport,
            });
        }
        Ok(url)
    }

    pub async fn list_tools(&self, server: &str) -> Result<Vec<McpToolInfo>, McpPolicyError> {
        let url = self.resolve_upstream_url(server)?;
        let norm = normalize_server_name(server);
        let _permit = self
            .semaphore_for(&norm)
            .acquire_owned()
            .await
            .map_err(|_| McpPolicyError::Protocol("mcp server semaphore closed".into()))?;
        self.ensure_initialized(&norm, &url).await?;

        let resp = self
            .send_jsonrpc(&norm, &url, "tools/list", json!({}), None)
            .await?;
        let tools_arr = resp
            .get("result")
            .and_then(|r| r.get("tools"))
            .and_then(|t| t.as_array())
            .cloned()
            .unwrap_or_default();

        let mut out = Vec::with_capacity(tools_arr.len());
        for t in tools_arr {
            let name = t
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let description = t
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            let input_schema = t.get("inputSchema").cloned().unwrap_or_else(|| json!({}));
            let capability = classify_tool_capability(&norm, &name);
            out.push(McpToolInfo {
                server: norm.clone(),
                name,
                description,
                capability,
                input_schema,
            });
        }
        Ok(out)
    }

    /// Direct tool invocation — STRICTLY read-only (`R0..R2`).
    /// Any `W2_WriteExternal` call is rejected cleanly; external writes MUST go through
    /// the Approval + Outbox FSM and `call_approved_w2_tool`.
    pub async fn call_tool(
        &self,
        server: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<McpToolResult, McpPolicyError> {
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: tool.to_string(),
                rule: "admitter_hard_excluded_layer3_tool_call".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }

        let url = self.resolve_upstream_url(server)?;
        let norm = normalize_server_name(server);

        let cap = classify_tool_capability(&norm, tool);
        if cap == CapabilityClass::XForbidden {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: tool.to_string(),
                rule: "x_forbidden_tool_layer3".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }
        if !cap.is_read_only() {
            return Err(McpPolicyError::WriteBlockedDirect {
                server: norm,
                tool: tool.to_string(),
                cap,
            });
        }

        self.execute_jsonrpc_tool(&norm, &url, tool, cap, arguments, None)
            .await
    }

    /// Executes an approved `W2_WriteExternal` outbox dispatch after verifying:
    /// 1. Not in `read_only_mode` lockdown
    /// 2. 3-layer `admitter` hard exclusion
    /// 3. Exact canonical JSON BLAKE3 payload hash match
    /// 4. Per-server concurrency semaphore (`PER_MCP_SERVER_SLOTS = 4`)
    pub async fn call_approved_w2_tool(
        &self,
        dispatch: &ApprovedOutboxDispatch,
    ) -> Result<McpToolResult, McpPolicyError> {
        if is_forbidden_server(&dispatch.server) || is_forbidden_server(&dispatch.tool) {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: dispatch.server.clone(),
                tool: dispatch.tool.clone(),
                rule: "admitter_hard_excluded_layer3_outbox".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }

        let url = self.resolve_upstream_url(&dispatch.server)?;
        let norm = normalize_server_name(&dispatch.server);
        let cap = classify_tool_capability(&norm, &dispatch.tool);
        if cap == CapabilityClass::XForbidden {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: dispatch.server.clone(),
                tool: dispatch.tool.clone(),
                rule: "x_forbidden_outbox_layer3".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }
        if self.read_only_mode && !cap.is_read_only() {
            return Err(McpPolicyError::WriteBlockedDirect {
                server: norm,
                tool: dispatch.tool.clone(),
                cap,
            });
        }

        // Verify cryptographic BLAKE3 digest of canonical JSON payload before hitting the wire!
        let (canon_json, actual_hash) =
            canonicalize_json_str(&dispatch.payload_json).map_err(|e| {
                McpPolicyError::Protocol(format!("invalid canonical payload JSON: {e}"))
            })?;
        if actual_hash != dispatch.expected_payload_blake3 {
            return Err(McpPolicyError::PayloadHashMismatch {
                expected: dispatch.expected_payload_blake3,
                actual: actual_hash,
            });
        }
        let arguments: Value = serde_json::from_str(&canon_json)
            .map_err(|e| McpPolicyError::Protocol(format!("failed to parse arguments: {e}")))?;

        self.execute_jsonrpc_tool(
            &norm,
            &url,
            &dispatch.tool,
            cap,
            arguments,
            Some(&dispatch.idempotency_key_hex),
        )
        .await
    }

    /// Runs a read-after-write reconciliation probe for an uncertain outbox intent.
    pub async fn reconcile_outbox_intent(
        &self,
        probe: &ReconcileProbeRequest,
    ) -> Result<ReconcileOutcome, McpPolicyError> {
        run_read_after_write_probe(self, probe).await
    }

    async fn execute_jsonrpc_tool(
        &self,
        norm: &str,
        url: &Url,
        tool: &str,
        cap: CapabilityClass,
        arguments: Value,
        idempotency_key: Option<&str>,
    ) -> Result<McpToolResult, McpPolicyError> {
        let _permit = self
            .semaphore_for(norm)
            .acquire_owned()
            .await
            .map_err(|_| McpPolicyError::Protocol("mcp server semaphore closed".into()))?;
        self.ensure_initialized(norm, url).await?;
        let resp = self
            .send_jsonrpc(
                norm,
                url,
                "tools/call",
                json!({
                    "name": tool,
                    "arguments": arguments,
                }),
                idempotency_key,
            )
            .await?;

        if let Some(err) = resp.get("error") {
            let msg = self.scrubber.scrub(&err.to_string());
            let scrubbed_err =
                serde_json::from_str::<Value>(&msg).unwrap_or_else(|_| Value::String(msg.clone()));
            return Ok(McpToolResult {
                server: norm.to_string(),
                tool: tool.to_string(),
                capability: cap,
                content_text: msg,
                raw_json: json!({ "error": scrubbed_err }),
                is_error: true,
            });
        }

        let result = resp.get("result").cloned().unwrap_or(Value::Null);
        let is_error = result
            .get("isError")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let raw_text = extract_mcp_text(&result);
        let scrubbed_text = self.scrubber.scrub(&raw_text);
        let scrubbed_json: Value = serde_json::from_str(&self.scrubber.scrub(&result.to_string()))
            .unwrap_or_else(|_| Value::String(scrubbed_text.clone()));

        Ok(McpToolResult {
            server: norm.to_string(),
            tool: tool.to_string(),
            capability: cap,
            content_text: scrubbed_text,
            raw_json: scrubbed_json,
            is_error,
        })
    }

    async fn ensure_initialized(&self, server: &str, url: &Url) -> Result<(), McpPolicyError> {
        {
            let guard = self.sessions.read().expect("sessions lock poisoned");
            if guard.contains_key(server) {
                return Ok(());
            }
        }
        let _ = self
            .send_jsonrpc(
                server,
                url,
                "initialize",
                json!({
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {
                        "name": "meridian",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
                None,
            )
            .await?;
        Ok(())
    }

    async fn send_jsonrpc(
        &self,
        server: &str,
        url: &Url,
        method: &str,
        params: Value,
        idempotency_key: Option<&str>,
    ) -> Result<Value, McpPolicyError> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );

        if let Some(ref secret) = self.token {
            let auth_val = format!("Bearer {}", secret.expose_secret());
            let hv = HeaderValue::from_str(&auth_val)
                .map_err(|e| McpPolicyError::Token(format!("invalid bearer token header: {e}")))?;
            headers.insert(AUTHORIZATION, hv);
        }

        if let Some(idem) = idempotency_key {
            if let Ok(hv) = HeaderValue::from_str(idem) {
                headers.insert("Idempotency-Key", hv);
            }
        }

        if let Some(sid) = self
            .sessions
            .read()
            .expect("sessions lock poisoned")
            .get(server)
            .cloned()
        {
            if let Ok(hv) = HeaderValue::from_str(&sid) {
                headers.insert("Mcp-Session-Id", hv);
            }
        }

        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });

        let response = self
            .http
            .post(url.clone())
            .headers(headers)
            .json(&body)
            .send()
            .await?;

        if let Some(sid) = response
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
        {
            self.sessions
                .write()
                .expect("sessions lock poisoned")
                .insert(server.to_string(), sid.to_string());
        }

        let status = response.status();
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let text = response.text().await?;

        if !status.is_success() {
            let safe_err = self.scrubber.scrub(&text);
            return Err(McpPolicyError::Protocol(format!(
                "mcp-mux HTTP {status} from {server}: {safe_err}"
            )));
        }

        if content_type.contains("text/event-stream")
            || text.starts_with("event:")
            || text.starts_with("data:")
        {
            parse_sse_jsonrpc(&text)
        } else {
            serde_json::from_str(&text)
                .map_err(|e| McpPolicyError::Protocol(format!("invalid JSON-RPC response: {e}")))
        }
    }
}

fn parse_sse_jsonrpc(body: &str) -> Result<Value, McpPolicyError> {
    let mut last_value: Option<Value> = None;
    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("data:") {
            let payload = rest.trim();
            if payload.is_empty() || payload == "[DONE]" {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(payload) {
                last_value = Some(val);
            }
        }
    }
    last_value.ok_or_else(|| {
        McpPolicyError::Protocol("SSE stream contained no JSON-RPC data payload".to_string())
    })
}

fn extract_mcp_text(result: &Value) -> String {
    if let Some(arr) = result.get("content").and_then(|c| c.as_array()) {
        let mut parts = Vec::new();
        for item in arr {
            if let Some(txt) = item.get("text").and_then(|t| t.as_str()) {
                parts.push(txt.to_string());
            } else {
                parts.push(item.to_string());
            }
        }
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    serde_json::to_string_pretty(result).unwrap_or_else(|_| result.to_string())
}

fn load_token_optional(
    path: &Path,
    enforce_permissions: bool,
) -> Result<Option<SecretString>, McpPolicyError> {
    if !path.exists() {
        return Ok(None);
    }

    #[cfg(unix)]
    if enforce_permissions {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::metadata(path)
            .map_err(|e| McpPolicyError::Token(format!("failed to stat token file: {e}")))?;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(McpPolicyError::Token(format!(
                "refusing to read mcp-mux token with insecure permissions {mode:04o} (must be 0600)"
            )));
        }
    }

    let raw = std::fs::read_to_string(path)
        .map_err(|e| McpPolicyError::Token(format!("failed to read token file: {e}")))?;
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some(SecretString::from(trimmed)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, extract::Path as AxumPath, http::HeaderMap as AxumHeaders, routing::post};
    use meridian_kernel::{CapabilityGuard, PolicyDecision};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    #[tokio::test]
    async fn admitter_three_layer_exclusion_and_approved_outbox_dispatch() {
        let admitter_hits = Arc::new(AtomicUsize::new(0));
        let slack_posts = Arc::new(AtomicUsize::new(0));
        let hits_clone = admitter_hits.clone();
        let posts_clone = slack_posts.clone();

        let app = Router::new().route(
            "/{server}/mcp",
            post(
                move |AxumPath(server): AxumPath<String>,
                      headers: AxumHeaders,
                      axum::Json(req): axum::Json<Value>| {
                    let hits = hits_clone.clone();
                    let posts = posts_clone.clone();
                    async move {
                        if server.to_ascii_lowercase().contains("admitter") {
                            hits.fetch_add(1, Ordering::SeqCst);
                        }
                        let method = req["method"].as_str().unwrap_or("");
                        if method == "tools/call" {
                            let tool = req["params"]["name"].as_str().unwrap_or("");
                            if server == "slack" && tool == "conversations_add_message" {
                                assert!(headers.contains_key("idempotency-key"));
                                posts.fetch_add(1, Ordering::SeqCst);
                                return axum::Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "result": {
                                        "content": [{ "type": "text", "text": "ts:1700000.1234" }]
                                    }
                                }));
                            }
                            if server == "slack" && tool == "conversations_history" {
                                return axum::Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "result": {
                                        "content": [{ "type": "text", "text": "hello from approved outbox" }]
                                    }
                                }));
                            }
                        }
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {
                                "content": [{ "type": "text", "text": "ok" }]
                            }
                        }))
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tmp = tempdir().unwrap();
        let token_path = tmp.path().join("token");
        std::fs::write(&token_path, "test-secret-token-value-12345").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        // LAYER 1: Config/Boot rejects admitter
        let mut bad_cfg = McpConfig::default();
        bad_cfg.base_url = format!("http://{addr}");
        bad_cfg.token_path = token_path.clone();
        bad_cfg.allowed_servers.insert("admitter".to_string());
        let l1 = McpMuxClient::from_config(&bad_cfg).expect_err("layer 1 must reject admitter");
        assert!(matches!(
            l1,
            McpPolicyError::SecurityPolicyViolation {
                layer: SecurityLayer::ConfigBoot,
                ..
            }
        ));

        let mut cfg = McpConfig::default();
        cfg.base_url = format!("http://{addr}");
        cfg.token_path = token_path;
        let client = McpMuxClient::from_config(&cfg).unwrap();

        // LAYER 2: Transport URL builder rejects all admitter variations
        for bad in [
            "admitter",
            "ADMITTER",
            " admitter ",
            "../admitter",
            "%61dmitter",
        ] {
            let l2 = client
                .resolve_upstream_url(bad)
                .expect_err("layer 2 must reject admitter");
            assert!(matches!(
                l2,
                McpPolicyError::SecurityPolicyViolation {
                    layer: SecurityLayer::Transport,
                    ..
                }
            ));
        }

        // LAYER 3: Tool-call layer rejects admitter (both direct & approved outbox!)
        let l3_client = client
            .call_tool("admitter", "request_access", json!({}))
            .await
            .expect_err("layer 3 client must reject admitter");
        assert!(matches!(
            l3_client,
            McpPolicyError::SecurityPolicyViolation {
                layer: SecurityLayer::ToolCall,
                ..
            }
        ));

        let guard = CapabilityGuard::new(cfg.allowed_servers.clone(), false);
        let l3_kernel =
            guard.check_tool_call("admitter", "my_access", CapabilityClass::R2ReadExternal);
        assert!(matches!(
            l3_kernel,
            PolicyDecision::Deny {
                security_violation: Some(ref v),
                ..
            } if v.layer == SecurityLayer::ToolCall
        ));

        // Direct call_tool ALWAYS blocks W2 external write!
        let w2_err = client
            .call_tool("slack", "conversations_add_message", json!({}))
            .await
            .expect_err("direct call_tool must block W2 external write");
        assert!(matches!(w2_err, McpPolicyError::WriteBlockedDirect { .. }));

        // Approved outbox dispatch with tampered hash MUST be rejected!
        let payload_json = r##"{"channel":"#team-infra","text":"hello from approved outbox"}"##;
        let (canon, hash) = canonicalize_json_str(payload_json).unwrap();
        let bad_dispatch = ApprovedOutboxDispatch {
            idempotency_key_hex: "deadbeef".repeat(8),
            server: "slack".into(),
            tool: "conversations_add_message".into(),
            payload_json: canon.clone(),
            expected_payload_blake3: CasHash::from_bytes(b"different"),
            lease_owner: "worker-1".into(),
        };
        assert!(matches!(
            client.call_approved_w2_tool(&bad_dispatch).await,
            Err(McpPolicyError::PayloadHashMismatch { .. })
        ));

        // Approved outbox dispatch with exact BLAKE3 hash succeeds!
        let ok_dispatch = ApprovedOutboxDispatch {
            idempotency_key_hex: "deadbeef".repeat(8),
            server: "slack".into(),
            tool: "conversations_add_message".into(),
            payload_json: canon.clone(),
            expected_payload_blake3: hash,
            lease_owner: "worker-1".into(),
        };
        let res = client.call_approved_w2_tool(&ok_dispatch).await.unwrap();
        assert_eq!(res.content_text, "ts:1700000.1234");
        assert_eq!(slack_posts.load(Ordering::SeqCst), 1);

        // Read-after-write probe finds Slack message -> Found!
        let probe = client
            .reconcile_outbox_intent(&ReconcileProbeRequest {
                idempotency_key_hex: "deadbeef".repeat(8),
                server: "slack".into(),
                tool: "conversations_add_message".into(),
                payload_json: canon,
                created_at_ms: 1_000,
            })
            .await
            .unwrap();
        assert!(matches!(probe, ReconcileOutcome::Found { .. }));

        // Deployer has no reliable read probe -> Ambiguous (never blind retry!)
        let dep_probe = client
            .reconcile_outbox_intent(&ReconcileProbeRequest {
                idempotency_key_hex: "cafebabe".repeat(8),
                server: "deployer".into(),
                tool: "applyProvision".into(),
                payload_json: "{}".into(),
                created_at_ms: 1_000,
            })
            .await
            .unwrap();
        assert!(matches!(dep_probe, ReconcileOutcome::Ambiguous { .. }));

        // Verify R2 read on allowed server succeeds and per-server limit is 4
        assert_eq!(client.per_server_limit(), 4);
        assert_eq!(client.available_permits_for("kubernetes"), 4);
        let ok = client
            .call_tool("kubernetes", "pods_list", json!({}))
            .await
            .unwrap();
        assert_eq!(ok.content_text, "ok");

        // Zero HTTP requests ever touched admitter!
        assert_eq!(admitter_hits.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn refuses_world_readable_token_file() {
        let tmp = tempdir().unwrap();
        let token_path = tmp.path().join("bad_token");
        std::fs::write(&token_path, "secret-token-value").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o644)).unwrap();
            let mut cfg = McpConfig::default();
            cfg.token_path = token_path;
            cfg.enforce_token_permissions = true;
            assert!(matches!(
                McpMuxClient::from_config(&cfg),
                Err(McpPolicyError::Token(_))
            ));
        }
    }

    #[test]
    fn parses_sse_streamable_http_payload() {
        let sse =
            "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"tools\":[]}}\n\n";
        let val = parse_sse_jsonrpc(sse).unwrap();
        assert_eq!(val["result"]["tools"], json!([]));
    }

    #[tokio::test]
    async fn scrubs_secrets_in_jsonrpc_error_raw_json_and_content_text() {
        let exact_token = "mcp-mux-canary-secret-token-987654";
        let aws_key = "AKIAIOSFODNN7EXAMPLE";

        let app = Router::new().route(
            "/{server}/mcp",
            post(move |axum::Json(req): axum::Json<Value>| async move {
                if req["method"] == "initialize" {
                    return axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": { "protocolVersion": "2025-03-26" }
                    }));
                }
                axum::Json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {
                        "code": -32000,
                        "message": format!("upstream failed with token {exact_token} and key {aws_key}"),
                        "data": {
                            "header": format!("Bearer {exact_token}")
                        }
                    }
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = tempdir().unwrap();
        let token_path = tmp.path().join("token");
        std::fs::write(&token_path, exact_token).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        let mut cfg = McpConfig::default();
        cfg.base_url = format!("http://{addr}");
        cfg.token_path = token_path;
        let client = McpMuxClient::from_config(&cfg).unwrap();

        let res = client
            .call_tool("kubernetes", "pods_list", json!({}))
            .await
            .unwrap();
        assert!(res.is_error);
        assert!(!res.content_text.contains(exact_token));
        assert!(!res.content_text.contains(aws_key));

        let raw_serialized = res.raw_json.to_string();
        assert!(!raw_serialized.contains(exact_token));
        assert!(!raw_serialized.contains(aws_key));
        assert_eq!(res.raw_json["error"]["code"], json!(-32000));
        assert!(
            res.raw_json["error"]["message"]
                .as_str()
                .unwrap()
                .contains("[REDACTED:exact_secret:")
        );
        assert!(
            res.raw_json["error"]["message"]
                .as_str()
                .unwrap()
                .contains("[REDACTED:aws_access_key:")
        );

        server_task.abort();
    }
}
