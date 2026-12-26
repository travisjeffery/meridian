use crate::graph::{MemoryError, MemoryGraph, RecordClaimInput};
use crate::proposals::SubmitProposalInput;
use async_trait::async_trait;
use meridian_mcp::McpMuxClient;
use meridian_types::{EntityKind, EventId, MemorySourceKind, TimestampMs};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Strictly read-only allowlist of tools permitted on the `mcp-mux` `memory` server during import.
/// Meridian NEVER calls `memory_store`, `memory_update`, `memory_delete`, or any write tool!
pub const ALLOWED_READONLY_MEMORY_IMPORT_TOOLS: &[&str] = &[
    "memory_list",
    "memory_search",
    "memory_graph",
    "memory_detail",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportedMemoryItem {
    pub external_id: Option<String>,
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub predicate: String,
    pub content_text: String,
    pub confidence_bps: u16,
    pub valid_from_ms: Option<TimestampMs>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpImportReport {
    pub source_server: String,
    pub fetched_count: usize,
    pub imported_count: usize,
    pub skipped_duplicates: usize,
    pub gated_as_proposals: bool,
    pub read_only_verified: bool,
}

#[async_trait]
pub trait ReadOnlyMcpMemorySource: Send + Sync {
    async fn fetch_readonly_memories(
        &self,
        limit: usize,
    ) -> Result<Vec<ImportedMemoryItem>, MemoryError>;
}

/// Strictly read-only adapter over `McpMuxClient` reading from the `memory` MCP server.
/// Never writes back to `mcp-mux` `memory`.
pub struct McpMuxMemoryReadOnlySource {
    client: McpMuxClient,
}

impl McpMuxMemoryReadOnlySource {
    pub fn new(client: McpMuxClient) -> Self {
        Self { client }
    }

    pub fn assert_tool_is_readonly(tool: &str) -> Result<(), MemoryError> {
        if ALLOWED_READONLY_MEMORY_IMPORT_TOOLS.contains(&tool) {
            Ok(())
        } else {
            Err(MemoryError::ImporterPolicy(format!(
                "refusing non-read-only tool '{tool}' on mcp-mux memory server (read-only importer invariant)"
            )))
        }
    }
}

#[async_trait]
impl ReadOnlyMcpMemorySource for McpMuxMemoryReadOnlySource {
    async fn fetch_readonly_memories(
        &self,
        limit: usize,
    ) -> Result<Vec<ImportedMemoryItem>, MemoryError> {
        let tool = "memory_list";
        Self::assert_tool_is_readonly(tool)?;

        let res = self
            .client
            .call_tool("memory", tool, json!({ "limit": limit }))
            .await
            .map_err(|e| {
                MemoryError::ImporterPolicy(format!("mcp-mux read-only fetch failed: {e}"))
            })?;

        if res.is_error {
            return Err(MemoryError::ImporterPolicy(format!(
                "mcp-mux memory_list returned error: {}",
                res.content_text
            )));
        }

        Ok(parse_mcp_memory_payload(&res.raw_json, &res.content_text))
    }
}

/// Parses heterogeneous JSON or text responses returned by `mcp-mux`'s `memory` server.
pub fn parse_mcp_memory_payload(raw_json: &Value, content_text: &str) -> Vec<ImportedMemoryItem> {
    // 1. Try direct JSON array or `{ memories | items | results: [...] }`
    let parsed_text = serde_json::from_str::<Value>(content_text).ok();
    let root = parsed_text.as_ref().unwrap_or(raw_json);

    let list_opt = root
        .as_array()
        .or_else(|| root.get("memories").and_then(|v| v.as_array()))
        .or_else(|| root.get("items").and_then(|v| v.as_array()))
        .or_else(|| root.get("results").and_then(|v| v.as_array()));

    if let Some(arr) = list_opt {
        let mut out = Vec::new();
        for item in arr {
            let content = item
                .get("content")
                .or_else(|| item.get("text"))
                .or_else(|| item.get("summary"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            if content.is_empty() {
                continue;
            }
            let entity_name = item
                .get("entity")
                .or_else(|| item.get("subject"))
                .or_else(|| item.get("topic"))
                .and_then(|v| v.as_str())
                .unwrap_or("Imported Memory")
                .trim()
                .to_string();
            let entity_kind = item
                .get("kind")
                .or_else(|| item.get("category"))
                .and_then(|v| v.as_str())
                .map(EntityKind::from_str_lossy)
                .unwrap_or(EntityKind::Concept);
            let predicate = item
                .get("predicate")
                .or_else(|| item.get("tag"))
                .and_then(|v| v.as_str())
                .unwrap_or("remembered_fact")
                .trim()
                .to_string();
            let external_id = item.get("id").and_then(|v| {
                v.as_str()
                    .map(|s| s.to_string())
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            });
            let valid_from_ms = item.get("created_at_ms").and_then(|v| v.as_i64());

            out.push(ImportedMemoryItem {
                external_id,
                entity_name,
                entity_kind,
                predicate,
                content_text: content,
                confidence_bps: 7_500,
                valid_from_ms,
            });
        }
        if !out.is_empty() {
            return out;
        }
    }

    // 2. Fallback: line-delimited plain text memories
    content_text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('{') && !l.starts_with('['))
        .map(|line| ImportedMemoryItem {
            external_id: None,
            entity_name: "Imported Memory".to_string(),
            entity_kind: EntityKind::Concept,
            predicate: "imported_note".to_string(),
            content_text: line.to_string(),
            confidence_bps: 7_000,
            valid_from_ms: None,
        })
        .collect()
}

impl MemoryGraph {
    /// One-time idempotent read-only import from the `mcp-mux` `memory` server.
    /// - Strictly read-only: NEVER writes back to `mcp-mux`.
    /// - Deduplicates via BLAKE3 fingerprint in `mem_imports` so re-running skips already-imported items.
    /// - When `stage_as_proposals = true` (default safe mode), imported entries stay pending until user approval.
    pub async fn import_readonly_from_mcp<S: ReadOnlyMcpMemorySource>(
        &self,
        source: &S,
        source_event_id: EventId,
        limit: usize,
        stage_as_proposals: bool,
        now_ms: TimestampMs,
    ) -> Result<McpImportReport, MemoryError> {
        let items = source.fetch_readonly_memories(limit).await?;
        let fetched_count = items.len();
        let mut imported_count = 0usize;
        let mut skipped_duplicates = 0usize;

        for item in items {
            let fp = compute_import_fingerprint(&item);
            let already: bool = {
                let conn = self.conn.lock().expect("conn lock");
                conn.query_row(
                    "SELECT 1 FROM mem_imports WHERE import_fingerprint = ?1",
                    params![fp],
                    |_| Ok(true),
                )
                .optional()?
                .unwrap_or(false)
            };
            if already {
                skipped_duplicates += 1;
                continue;
            }

            let (target_kind, target_id) = if stage_as_proposals {
                let prop = self.submit_proposal(SubmitProposalInput {
                    proposal_id: None,
                    thread_id: None,
                    turn_id: None,
                    source_event_id: Some(source_event_id),
                    source_kind: MemorySourceKind::McpImport,
                    entity_name: item.entity_name.clone(),
                    entity_kind: item.entity_kind,
                    predicate: item.predicate.clone(),
                    content_text: item.content_text.clone(),
                    confidence_bps: item.confidence_bps,
                    valid_from_ms: item.valid_from_ms.unwrap_or(now_ms),
                    valid_to_ms: None,
                    supersedes_claim_id: None,
                    created_at_ms: now_ms,
                })?;
                ("proposal", prop.proposal_id.to_string())
            } else {
                let claim = self.record_claim(RecordClaimInput {
                    claim_id: None,
                    entity_name: item.entity_name.clone(),
                    entity_kind: item.entity_kind,
                    aliases: Vec::new(),
                    predicate: item.predicate.clone(),
                    content_text: item.content_text.clone(),
                    source_kind: MemorySourceKind::McpImport,
                    source_event_id,
                    supersedes_claim_id: None,
                    confidence_bps: item.confidence_bps,
                    salience: Some(0.9),
                    decay_lambda: Some(0.008),
                    pinned: false,
                    valid_from_ms: item.valid_from_ms.unwrap_or(now_ms),
                    valid_to_ms: None,
                    tx_from_ms: now_ms,
                })?;
                ("claim", claim.claim_id.to_string())
            };

            let conn = self.conn.lock().expect("conn lock");
            conn.execute(
                "INSERT INTO mem_imports
                 (import_fingerprint, source_server, external_id, target_kind, target_id, imported_at_ms)
                 VALUES (?1, 'memory', ?2, ?3, ?4, ?5)",
                params![fp, item.external_id, target_kind, target_id, now_ms],
            )?;
            imported_count += 1;
        }

        Ok(McpImportReport {
            source_server: "memory".to_string(),
            fetched_count,
            imported_count,
            skipped_duplicates,
            gated_as_proposals: stage_as_proposals,
            read_only_verified: true,
        })
    }
}

fn compute_import_fingerprint(item: &ImportedMemoryItem) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"meridian.mcp_memory_import.v1\0");
    if let Some(ref ext) = item.external_id {
        h.update(ext.as_bytes());
    }
    h.update(b"\0");
    h.update(item.entity_name.trim().to_ascii_lowercase().as_bytes());
    h.update(b"\0");
    h.update(item.predicate.trim().to_ascii_lowercase().as_bytes());
    h.update(b"\0");
    h.update(item.content_text.trim().as_bytes());
    hex::encode(h.finalize().as_bytes())
}
