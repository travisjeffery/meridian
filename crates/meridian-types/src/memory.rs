use crate::ids::{
    CasHash, ClaimId, EdgeId, EntityId, EpisodeId, EventId, ProposalId, ThreadId, TimestampMs,
    TurnId,
};
use serde::{Deserialize, Serialize};

/// Canonical entity types in the bi-temporal memory graph (docs/DESIGN.md §5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Person,
    Project,
    Service,
    Repository,
    Preference,
    Commitment,
    System,
    Concept,
}

impl EntityKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::Project => "project",
            Self::Service => "service",
            Self::Repository => "repository",
            Self::Preference => "preference",
            Self::Commitment => "commitment",
            Self::System => "system",
            Self::Concept => "concept",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "person" => Self::Person,
            "project" => Self::Project,
            "service" => Self::Service,
            "repository" | "repo" => Self::Repository,
            "preference" => Self::Preference,
            "commitment" => Self::Commitment,
            "system" => Self::System,
            _ => Self::Concept,
        }
    }
}

/// Provenance source classification for memory claims & proposals.
/// `UserAsserted` always outranks `Inferred` during conflict resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySourceKind {
    UserAsserted,
    ToolObserved,
    Inferred,
    UntrustedTurn,
    McpImport,
}

impl MemorySourceKind {
    /// SQLite `mem_claims.source_kind` CHECK allows ('user_asserted', 'tool_observed', 'inferred').
    pub fn as_claim_db_str(self) -> &'static str {
        match self {
            Self::UserAsserted => "user_asserted",
            Self::ToolObserved | Self::McpImport => "tool_observed",
            Self::Inferred | Self::UntrustedTurn => "inferred",
        }
    }

    pub fn as_proposal_db_str(self) -> &'static str {
        match self {
            Self::UserAsserted => "user_asserted",
            Self::ToolObserved => "tool_observed",
            Self::Inferred => "inferred",
            Self::UntrustedTurn => "untrusted_turn",
            Self::McpImport => "mcp_import",
        }
    }

    pub fn from_db_str(s: &str) -> Self {
        match s {
            "user_asserted" => Self::UserAsserted,
            "tool_observed" => Self::ToolObserved,
            "untrusted_turn" => Self::UntrustedTurn,
            "mcp_import" => Self::McpImport,
            _ => Self::Inferred,
        }
    }

    pub fn precedence_rank(self) -> u8 {
        match self {
            Self::UserAsserted => 4,
            Self::ToolObserved => 3,
            Self::McpImport => 2,
            Self::Inferred => 1,
            Self::UntrustedTurn => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryProposalStatus {
    Pending,
    Approved,
    Rejected,
}

impl MemoryProposalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryEntity {
    pub entity_id: EntityId,
    pub kind: EntityKind,
    pub canonical_name: String,
    pub aliases: Vec<String>,
    pub merged_into_id: Option<EntityId>,
    pub created_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryClaim {
    pub claim_id: ClaimId,
    pub entity_id: EntityId,
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub predicate: String,
    pub content_text: String,
    pub source_kind: MemorySourceKind,
    pub source_event_id: EventId,
    pub supersedes_claim_id: Option<ClaimId>,
    pub confidence_bps: u16,
    pub salience: f32,
    pub decay_lambda: f32,
    pub pinned: bool,
    pub access_count: u64,
    pub last_accessed_ms: TimestampMs,
    /// Event time: when the fact became true in the real world.
    pub valid_from_ms: TimestampMs,
    /// Event time: when the fact stopped being true (None = still valid).
    pub valid_to_ms: Option<TimestampMs>,
    /// Belief / transaction time: when Meridian recorded/asserted this belief.
    pub tx_from_ms: TimestampMs,
    /// Belief / transaction time: when Meridian superseded/retracted this belief (None = current).
    pub tx_to_ms: Option<TimestampMs>,
}

impl MemoryClaim {
    /// Deterministic bi-temporal point-in-time predicate:
    /// `valid_from <= valid_t < valid_to` AND `tx_from <= tx_t < tx_to`.
    pub fn is_active_at(&self, valid_t: TimestampMs, tx_t: TimestampMs) -> bool {
        let valid_ok =
            self.valid_from_ms <= valid_t && self.valid_to_ms.map(|v| valid_t < v).unwrap_or(true);
        let tx_ok = self.tx_from_ms <= tx_t && self.tx_to_ms.map(|t| tx_t < t).unwrap_or(true);
        valid_ok && tx_ok
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryEdge {
    pub edge_id: EdgeId,
    pub from_entity_id: EntityId,
    pub relation: String,
    pub to_entity_id: EntityId,
    pub weight: f32,
    pub source_event_id: EventId,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub tx_from_ms: TimestampMs,
    pub tx_to_ms: Option<TimestampMs>,
}

impl MemoryEdge {
    pub fn is_active_at(&self, valid_t: TimestampMs, tx_t: TimestampMs) -> bool {
        let valid_ok =
            self.valid_from_ms <= valid_t && self.valid_to_ms.map(|v| valid_t < v).unwrap_or(true);
        let tx_ok = self.tx_from_ms <= tx_t && self.tx_to_ms.map(|t| tx_t < t).unwrap_or(true);
        valid_ok && tx_ok
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryEpisode {
    pub episode_id: EpisodeId,
    pub thread_id: Option<ThreadId>,
    pub summary_text: String,
    pub cas_hash: CasHash,
    pub started_at_ms: TimestampMs,
    pub ended_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryProposal {
    pub proposal_id: ProposalId,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub source_event_id: Option<EventId>,
    pub source_kind: MemorySourceKind,
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub predicate: String,
    pub content_text: String,
    pub confidence_bps: u16,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub supersedes_claim_id: Option<ClaimId>,
    pub status: MemoryProposalStatus,
    pub review_note: Option<String>,
    pub approved_claim_id: Option<ClaimId>,
    pub created_at_ms: TimestampMs,
    pub reviewed_at_ms: Option<TimestampMs>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemorySearchHit {
    pub claim: MemoryClaim,
    pub rrf_score: f32,
    pub vec_score: f32,
    pub bm25_score: f32,
    pub graph_score: f32,
    pub salience_score: f32,
    pub final_score: f32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsolidationReport {
    pub duplicates_reinforced: usize,
    pub claims_superseded: usize,
    pub conflicts_staged_for_review: usize,
    pub claims_decayed: usize,
    pub ran_at_ms: TimestampMs,
}
