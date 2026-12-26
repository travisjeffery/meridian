use crate::{McpMuxClient, McpPolicyError};
use meridian_types::{CasHash, ReconcileOutcome, TimestampMs, normalize_server_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Verified approved outbox dispatch payload passed to `McpMuxClient::call_approved_w2_tool`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovedOutboxDispatch {
    pub idempotency_key_hex: String,
    pub server: String,
    pub tool: String,
    pub payload_json: String,
    pub expected_payload_blake3: CasHash,
    pub lease_owner: String,
}

/// Read-after-write reconciliation probe request issued when an outbox dispatch becomes `Uncertain`
/// (network timeout or daemon crash mid-flight, docs/DESIGN.md §6.5).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileProbeRequest {
    pub idempotency_key_hex: String,
    pub server: String,
    pub tool: String,
    pub payload_json: String,
    pub created_at_ms: TimestampMs,
}

/// Executes a server-specific Read-After-Write probe using ONLY read-only MCP calls
/// to determine whether an uncertain external write actually landed before crash/timeout.
///
/// For servers/tools without a reliable read-after-write probe (e.g. `deployer`), returns
/// `ReconcileOutcome::Ambiguous` so the Outbox FSM transitions to `DeadLettered` and NEVER
/// blind-retries non-idempotent side effects.
pub async fn run_read_after_write_probe(
    mcp: &McpMuxClient,
    req: &ReconcileProbeRequest,
) -> Result<ReconcileOutcome, McpPolicyError> {
    let server = normalize_server_name(&req.server);
    let tool = req.tool.trim().to_ascii_lowercase();
    let payload: Value = serde_json::from_str(&req.payload_json).unwrap_or(Value::Null);

    match server.as_str() {
        "slack" if tool == "conversations_add_message" => {
            let channel = payload
                .get("channel")
                .or_else(|| payload.get("channel_id"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let text = payload
                .get("text")
                .or_else(|| payload.get("payload"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if channel.is_empty() || text.is_empty() {
                return Ok(ReconcileOutcome::Ambiguous {
                    reason: "slack_probe_missing_channel_or_text".to_string(),
                });
            }
            match mcp
                .call_tool(
                    "slack",
                    "conversations_history",
                    json!({ "channel_id": channel, "limit": 15 }),
                )
                .await
            {
                Ok(res) if !res.is_error => {
                    if res.content_text.contains(text) {
                        Ok(ReconcileOutcome::Found {
                            remote_ref: format!("slack:{channel}:verified"),
                        })
                    } else {
                        Ok(ReconcileOutcome::NotFound { safe_retry: true })
                    }
                }
                _ => Ok(ReconcileOutcome::Ambiguous {
                    reason: "slack_history_probe_unavailable".to_string(),
                }),
            }
        }

        "linear" if tool.contains("issue") => {
            let title = payload.get("title").and_then(|v| v.as_str()).unwrap_or("");
            if title.is_empty() {
                return Ok(ReconcileOutcome::Ambiguous {
                    reason: "linear_probe_missing_title".to_string(),
                });
            }
            match mcp
                .call_tool(
                    "linear",
                    "ListIssues",
                    json!({ "query": title, "limit": 10 }),
                )
                .await
            {
                Ok(res) if !res.is_error => {
                    if res.content_text.contains(title) {
                        Ok(ReconcileOutcome::Found {
                            remote_ref: format!("linear:title:{title}"),
                        })
                    } else {
                        Ok(ReconcileOutcome::NotFound { safe_retry: true })
                    }
                }
                _ => Ok(ReconcileOutcome::Ambiguous {
                    reason: "linear_probe_unavailable".to_string(),
                }),
            }
        }

        "notion" if tool.contains("page") => {
            let title = payload.get("title").and_then(|v| v.as_str()).unwrap_or("");
            if title.is_empty() {
                return Ok(ReconcileOutcome::Ambiguous {
                    reason: "notion_probe_missing_title".to_string(),
                });
            }
            match mcp
                .call_tool("notion", "notion-search", json!({ "query": title }))
                .await
            {
                Ok(res) if !res.is_error => {
                    if res.content_text.contains(title) {
                        Ok(ReconcileOutcome::Found {
                            remote_ref: format!("notion:title:{title}"),
                        })
                    } else {
                        Ok(ReconcileOutcome::NotFound { safe_retry: true })
                    }
                }
                _ => Ok(ReconcileOutcome::Ambiguous {
                    reason: "notion_probe_unavailable".to_string(),
                }),
            }
        }

        _ => Ok(ReconcileOutcome::Ambiguous {
            reason: format!("no_reliable_read_after_write_probe_for:{server}.{tool}"),
        }),
    }
}
