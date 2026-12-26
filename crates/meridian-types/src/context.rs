use crate::CapabilityClass;
use crate::ids::{CasHash, CompactionId, ThreadId, TimestampMs};
use serde::{Deserialize, Serialize};

/// Verbatim CAS recall pointer embedded inside a lossless CompactionNode (docs/DESIGN.md §8.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CasPointerStub {
    pub cas_hash: CasHash,
    pub turn_seq: u64,
    pub source_label: String,
    pub bytes: u64,
    pub summary: String,
}

impl CasPointerStub {
    /// Renders the canonical compact stub format inserted into the Tier-2 compaction narrative.
    pub fn render_stub_line(&self) -> String {
        let hex = self.cas_hash.to_hex();
        let short = &hex[..12];
        format!(
            "[cas:b3_{short} | turn={} | tool={} | bytes={} | summary=\"{}\"]",
            self.turn_seq,
            self.source_label,
            self.bytes,
            self.summary.replace('"', "'")
        )
    }
}

/// Lossless compaction node folding an old contiguous turn span while preserving verbatim CAS pointers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionNode {
    pub compaction_id: CompactionId,
    pub thread_id: ThreadId,
    pub parent_compaction_id: Option<CompactionId>,
    pub span_start_seq: u64,
    pub span_end_seq: u64,
    pub summary_cas_hash: CasHash,
    pub summary_text: String,
    pub pointer_stubs: Vec<CasPointerStub>,
    pub tokens_before: u64,
    pub tokens_after: u64,
    pub created_at_ms: TimestampMs,
}

/// Per-turn Merkle KV-cache telemetry surfaced in API and Chat UI (docs/DESIGN.md §7.5 & §8.1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvCacheTelemetry {
    pub prefix_hash_t0: Option<CasHash>,
    pub prefix_hash_t1: Option<CasHash>,
    pub prefix_hash_t2: Option<CasHash>,
    pub tier0_tokens: u64,
    pub tier1_tokens: u64,
    pub tier2_tokens: u64,
    pub tier3_tokens: u64,
    pub total_input_tokens: u64,
    pub cached_input_tokens: u64,
    /// Basis points 0..=10000 (8500 = 85.00%).
    pub cache_hit_ratio_bps: u16,
    pub t0_cache_hit: bool,
    pub t1_cache_hit: bool,
    pub t2_cache_hit: bool,
}

impl KvCacheTelemetry {
    pub fn hit_ratio_percent(&self) -> f64 {
        (self.cache_hit_ratio_bps as f64) / 100.0
    }
}

/// Progressive Stage-1 tool summary returned by `meridian.search_tools`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSummary {
    pub tool_id: String,
    pub server: String,
    pub name: String,
    pub description: String,
    pub capability: CapabilityClass,
    pub estimated_tokens: u32,
    pub mounted: bool,
}

/// Progressive Stage-2 skill metadata surfaced by Atlas & `meridian.load_skill`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillSummary {
    pub skill_id: String,
    pub title: String,
    pub description: String,
    pub tags: Vec<String>,
    pub estimated_tokens: u32,
    pub loaded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillDocument {
    pub skill_id: String,
    pub title: String,
    pub description: String,
    pub tags: Vec<String>,
    pub body_markdown: String,
    pub source_path: Option<String>,
}

/// Query mode for the built-in `R0_Pure` `meridian.recall_cas` tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallCasMode {
    Head,
    Range,
    Grep,
    Jq,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallCasRequest {
    /// Full 64-char BLAKE3 hex digest or `b3_<prefix>` / `<prefix>` (>= 8 hex chars).
    pub hash: String,
    #[serde(default = "default_recall_mode")]
    pub mode: RecallCasMode,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub offset: usize,
    #[serde(default = "default_recall_max_bytes")]
    pub max_bytes: usize,
}

fn default_recall_mode() -> RecallCasMode {
    RecallCasMode::Head
}

fn default_recall_max_bytes() -> usize {
    4096
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallCasResponse {
    pub resolved_hash: CasHash,
    pub media_type: Option<String>,
    pub mode: RecallCasMode,
    pub total_bytes: usize,
    pub truncated: bool,
    pub content: String,
}
