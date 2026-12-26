pub mod classify;

pub use classify::classify_tool_capability;

use meridian_types::{
    CapabilityClass, ConfigError, McpConfig, SecretScrubber, SecurityLayer, is_forbidden_server,
    normalize_server_name,
};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum McpPolicyError {
    #[error("security policy violation at {layer:?} layer: forbidden server '{server}' ({rule})")]
    SecurityPolicyViolation {
        server: String,
        tool: String,
        rule: String,
        layer: SecurityLayer,
    },
    #[error("external write blocked in Sprint 1 read-only mode: {server}.{tool} ({cap:?})")]
    WriteBlockedSprint1 {
        server: String,
        tool: String,
        cap: CapabilityClass,
    },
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

/// Read-only `mcp-mux` Streamable HTTP client enforcing 3-layer `admitter` exclusion
/// (Layer 1: Config/Boot, Layer 2: Transport URL Guard, Layer 3: Tool-Call Policy Guard).
#[derive(Clone)]
pub struct McpMuxClient {
    base_url: Url,
    allowed_servers: BTreeSet<String>,
    read_only_mode: bool,
    token: Option<Arc<SecretString>>,
    http: reqwest::Client,
    sessions: Arc<RwLock<HashMap<String, String>>>,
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
    /// Constructs an `McpMuxClient` after validating Layer-1 config security invariants
    /// and loading the `0600` bearer token into `SecretString` (never logged).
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

        Ok(Self {
            base_url,
            allowed_servers: cfg.allowed_servers.clone(),
            read_only_mode: cfg.read_only_mode,
            token: token.map(Arc::new),
            http,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            scrubber: Arc::new(scrubber),
        })
    }

    pub fn has_token(&self) -> bool {
        self.token.is_some()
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
    /// Single chokepoint that builds `http://127.0.0.1:9444/<server>/mcp`.
    /// Hard-rejects `admitter` in any casing, percent-encoding, or path-traversal form,
    /// as well as any server not in the explicit allowlist.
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
        // Final belt-and-suspenders check on serialized URL path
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

    /// Lists tools exposed by an allowed server and annotates each with its deterministic `CapabilityClass`.
    pub async fn list_tools(&self, server: &str) -> Result<Vec<McpToolInfo>, McpPolicyError> {
        let url = self.resolve_upstream_url(server)?;
        let norm = normalize_server_name(server);
        self.ensure_initialized(&norm, &url).await?;

        let resp = self
            .send_jsonrpc(&norm, &url, "tools/list", json!({}))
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

    /// Layer 3 + Layer 2 guarded tool execution.
    /// Rejects `admitter` at both tool-call and transport layers, and blocks all non-read-only (`W2`)
    /// tools cleanly in Sprint 1 read-only mode.
    pub async fn call_tool(
        &self,
        server: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<McpToolResult, McpPolicyError> {
        // Layer 3: Tool-call layer admitter check
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: tool.to_string(),
                rule: "admitter_hard_excluded_layer3_tool_call".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }

        // Layer 2: Transport URL guard
        let url = self.resolve_upstream_url(server)?;
        let norm = normalize_server_name(server);

        // Fail-closed capability check
        let cap = classify_tool_capability(&norm, tool);
        if cap == CapabilityClass::XForbidden {
            return Err(McpPolicyError::SecurityPolicyViolation {
                server: server.to_string(),
                tool: tool.to_string(),
                rule: "x_forbidden_tool_layer3".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }
        if self.read_only_mode && !cap.is_read_only() {
            return Err(McpPolicyError::WriteBlockedSprint1 {
                server: norm,
                tool: tool.to_string(),
                cap,
            });
        }

        self.ensure_initialized(&norm, &url).await?;
        let resp = self
            .send_jsonrpc(
                &norm,
                &url,
                "tools/call",
                json!({
                    "name": tool,
                    "arguments": arguments,
                }),
            )
            .await?;

        if let Some(err) = resp.get("error") {
            let msg = self.scrubber.scrub(&err.to_string());
            let scrubbed_err = serde_json::from_str::<Value>(&msg)
                .unwrap_or_else(|_| Value::String(msg.clone()));
            return Ok(McpToolResult {
                server: norm,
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
            server: norm,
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

        if content_type.contains("text/event-stream") || text.starts_with("event:") || text.starts_with("data:") {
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
    use axum::{Router, extract::Path as AxumPath, routing::post};
    use meridian_kernel::{CapabilityGuard, PolicyDecision};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    #[tokio::test]
    async fn admitter_three_layer_exclusion() {
        let admitter_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = admitter_hits.clone();

        let app = Router::new().route(
            "/{server}/mcp",
            post(move |AxumPath(server): AxumPath<String>| {
                let hits = hits_clone.clone();
                async move {
                    if server.to_ascii_lowercase().contains("admitter") {
                        hits.fetch_add(1, Ordering::SeqCst);
                    }
                    axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "content": [{ "type": "text", "text": "ok" }]
                        }
                    }))
                }
            }),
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

        // Build valid client
        let mut cfg = McpConfig::default();
        cfg.base_url = format!("http://{addr}");
        cfg.token_path = token_path;
        let client = McpMuxClient::from_config(&cfg).unwrap();

        // LAYER 2: Transport URL builder rejects all admitter variations
        for bad in ["admitter", "ADMITTER", " admitter ", "../admitter", "%61dmitter"] {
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

        // LAYER 3: Tool-call layer (both McpMuxClient::call_tool and Kernel CapabilityGuard)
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

        let guard = CapabilityGuard::new(cfg.allowed_servers.clone(), true);
        let l3_kernel =
            guard.check_tool_call("admitter", "my_access", CapabilityClass::R2ReadExternal);
        assert!(matches!(
            l3_kernel,
            PolicyDecision::Deny {
                security_violation: Some(ref v),
                ..
            } if v.layer == SecurityLayer::ToolCall
        ));

        // Verify W2 write on an allowed server is blocked cleanly in Sprint 1
        let w2_err = client
            .call_tool("slack", "conversations_add_message", json!({}))
            .await
            .expect_err("Sprint 1 must block W2 external write");
        assert!(matches!(w2_err, McpPolicyError::WriteBlockedSprint1 { .. }));

        // Verify R2 read on allowed server succeeds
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
        let sse = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"tools\":[]}}\n\n";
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
