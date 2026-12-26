use crate::ids::{
    ArtifactId, CallId, CasHash, ClaimId, CompactionId, EventId, FeedbackId, OutboxIntentId,
    ReflectorProposalId, ThreadId, TimestampMs, TraceId, TurnId,
};
use crate::{ApprovalState, CapabilityClass, OutboxState};
use serde::{Deserialize, Serialize};

pub const MERIDIAN_CARD_MEDIA_TYPE: &str = "application/vnd.meridian.card+json";

/// Native declarative structured cards rendered directly by Svelte 5 (docs/DESIGN.md §10.4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "card_type", rename_all = "snake_case")]
pub enum MeridianCard {
    IncidentCard(IncidentCardData),
    DiffCard(DiffCardData),
    TableCard(TableCardData),
    DecisionCard(DecisionCardData),
}

impl MeridianCard {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::IncidentCard(_) => "incident_card",
            Self::DiffCard(_) => "diff_card",
            Self::TableCard(_) => "table_card",
            Self::DecisionCard(_) => "decision_card",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IncidentCardData {
    pub severity: String, // "p0" | "p1" | "p2" | "p3"
    pub title: String,
    pub summary: String,
    #[serde(default)]
    pub affected_services: Vec<String>,
    #[serde(default)]
    pub sparkline_label: Option<String>,
    #[serde(default)]
    pub sparkline_points: Vec<f64>,
    #[serde(default)]
    pub log_excerpts: Vec<IncidentLogExcerpt>,
    #[serde(default)]
    pub actions: Vec<CardAction>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentLogExcerpt {
    pub timestamp: String,
    pub level: String,
    pub source: String,
    pub message: String,
    #[serde(default)]
    pub cas_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CardAction {
    pub id: String,
    pub label: String,
    pub kind: String, // "investigate" | "provenance" | "reply" | "route"
    #[serde(default)]
    pub payload: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffCardData {
    pub title: String,
    pub file_path: String,
    #[serde(default)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub head_ref: Option<String>,
    pub additions: u32,
    pub deletions: u32,
    #[serde(default)]
    pub hunks: Vec<DiffHunk>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffHunk {
    pub header: String,
    pub lines: Vec<DiffLine>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffLine {
    pub kind: String, // "context" | "add" | "del"
    #[serde(default)]
    pub old_line: Option<u32>,
    #[serde(default)]
    pub new_line: Option<u32>,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableCardData {
    pub title: String,
    #[serde(default)]
    pub subtitle: Option<String>,
    pub columns: Vec<TableColumn>,
    pub rows: Vec<Vec<String>>,
    #[serde(default = "default_true")]
    pub sortable: bool,
    #[serde(default = "default_true")]
    pub filterable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableColumn {
    pub key: String,
    pub label: String,
    #[serde(default)]
    pub numeric: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionCardData {
    pub title: String,
    pub prompt: String,
    #[serde(default = "default_open_status")]
    pub status: String, // "open" | "decided"
    #[serde(default)]
    pub selected_option_id: Option<String>,
    pub options: Vec<DecisionOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOption {
    pub id: String,
    pub label: String,
    pub summary: String,
    #[serde(default)]
    pub pros: Vec<String>,
    #[serde(default)]
    pub cons: Vec<String>,
    #[serde(default)]
    pub recommended: bool,
}

fn default_true() -> bool {
    true
}

fn default_open_status() -> String {
    "open".to_string()
}

/// Persisted artifact projection row backed by BLAKE3 CAS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub artifact_id: ArtifactId,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub origin_event_id: Option<EventId>,
    pub title: String,
    pub media_type: String,
    pub card_kind: Option<String>,
    pub cas_hash: CasHash,
    pub raw_bytes: u64,
    pub metadata_json: String,
    pub created_at_ms: TimestampMs,
}

/// User feedback signal attached to an answer, artifact, turn, or approval event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedbackSignalKind {
    ThumbsUp,
    ThumbsDown,
    Edit,
    Reject,
    Correction,
}

impl FeedbackSignalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ThumbsUp => "thumbs_up",
            Self::ThumbsDown => "thumbs_down",
            Self::Edit => "edit",
            Self::Reject => "reject",
            Self::Correction => "correction",
        }
    }

    pub fn is_negative(self) -> bool {
        !matches!(self, Self::ThumbsUp)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedbackRecord {
    pub feedback_id: FeedbackId,
    pub event_id: EventId,
    pub target_event_id: Option<EventId>,
    pub target_id: String,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub signal: FeedbackSignalKind,
    pub tag: Option<String>,
    pub note: Option<String>,
    pub created_at_ms: TimestampMs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReflectorProposalKind {
    SkillPackDiff,
    EvalRegressionCase,
    Combined,
}

impl ReflectorProposalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SkillPackDiff => "skill_pack_diff",
            Self::EvalRegressionCase => "eval_regression_case",
            Self::Combined => "combined",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReflectorProposalStatus {
    Pending,
    Promoted,
    Dismissed,
}

impl ReflectorProposalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Promoted => "promoted",
            Self::Dismissed => "dismissed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReflectorProposalRecord {
    pub proposal_id: ReflectorProposalId,
    pub origin_event_id: EventId,
    pub kind: ReflectorProposalKind,
    pub title: String,
    pub summary: String,
    pub target_skill_id: Option<String>,
    pub skill_diff_text: Option<String>,
    pub diff_cas_hash: Option<CasHash>,
    pub eval_case_json: Option<String>,
    pub eval_case_cas_hash: Option<CasHash>,
    pub source_feedback_ids: Vec<String>,
    pub baseline_pass_bps: u16,
    pub candidate_pass_bps: u16,
    pub sandbox_verified: bool,
    pub status: ReflectorProposalStatus,
    pub review_note: Option<String>,
    pub created_at_ms: TimestampMs,
    pub reviewed_at_ms: Option<TimestampMs>,
}

// =============================================================================
// Causal Provenance Backward-Slice Types (docs/DESIGN.md §5.1)
// =============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceEdge {
    pub parent_event_id: EventId,
    pub child_event_id: EventId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceEventNode {
    pub event_id: EventId,
    pub global_seq: u64,
    pub stream_seq: Option<u64>,
    pub trace_id: TraceId,
    pub thread_id: Option<ThreadId>,
    pub occurred_at_ms: TimestampMs,
    pub actor_label: String,
    pub kind: String,
    pub category: String, // "root_trigger" | "mcp_evidence" | "memory" | "compaction" | "outbox" | "artifact" | "steering" | "critic" | "llm" | "feedback" | "event"
    pub summary: String,
    pub causal_parents: Vec<EventId>,
    pub cas_hashes: Vec<String>,
    pub hop_distance: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceMcpEvidence {
    pub event_id: EventId,
    pub call_id: CallId,
    pub server: String,
    pub tool: String,
    pub capability_class: CapabilityClass,
    pub output_cas_hash: Option<CasHash>,
    pub output_preview: Option<String>,
    pub occurred_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceMemoryClaim {
    pub event_id: EventId,
    pub claim_id: ClaimId,
    pub entity_name: String,
    pub predicate: String,
    pub content_text: String,
    pub source_kind: String,
    pub occurred_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceCompactionRef {
    pub event_id: EventId,
    pub compaction_id: CompactionId,
    pub span_start_seq: u64,
    pub span_end_seq: u64,
    pub summary_cas_hash: CasHash,
    pub tokens_before: u64,
    pub tokens_after: u64,
    pub pointer_count: usize,
    pub occurred_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceOutboxRecord {
    pub event_id: EventId,
    pub intent_id: OutboxIntentId,
    pub server: String,
    pub tool_name: String,
    pub approval_state: ApprovalState,
    pub outbox_state: OutboxState,
    pub payload_blake3: CasHash,
    pub revision: u32,
    pub remote_ref: Option<String>,
    pub occurred_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceArtifactRef {
    pub event_id: EventId,
    pub artifact_id: ArtifactId,
    pub title: String,
    pub media_type: String,
    pub card_kind: Option<String>,
    pub cas_hash: CasHash,
    pub occurred_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceSlice {
    pub target_id: String,
    pub target_kind: String,
    pub origin_event_id: EventId,
    pub trace_id: TraceId,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub root_triggers: Vec<ProvenanceEventNode>,
    pub timeline: Vec<ProvenanceEventNode>,
    pub edges: Vec<ProvenanceEdge>,
    pub mcp_evidence: Vec<ProvenanceMcpEvidence>,
    pub memory_claims: Vec<ProvenanceMemoryClaim>,
    pub compaction_pointers: Vec<ProvenanceCompactionRef>,
    pub outbox_records: Vec<ProvenanceOutboxRecord>,
    pub artifacts: Vec<ProvenanceArtifactRef>,
    pub max_hops: u32,
    pub truncated: bool,
}

// =============================================================================
// Atomic Backup Manifest & Restore Verification Types (docs/DESIGN.md §14 S4)
// =============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCasEntry {
    pub rel_path: String,
    pub blake3_hex: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: u32,
    pub created_at_ms: TimestampMs,
    pub db_filename: String,
    pub db_blake3_hex: String,
    pub db_bytes: u64,
    pub event_count: usize,
    pub projection_hash_hex: String,
    pub cas_blob_count: usize,
    pub cas_entries: Vec<BackupCasEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreVerificationReport {
    pub backup_dir: String,
    pub restored_dir: String,
    pub manifest_verified: bool,
    pub db_blake3_verified: bool,
    pub cas_blobs_verified: usize,
    pub sqlite_integrity: String,
    pub events_replayed: usize,
    pub projection_hash_hex: String,
    pub projection_match: bool,
    pub kernel_hydrated: bool,
    pub elapsed_ms: u64,
}
