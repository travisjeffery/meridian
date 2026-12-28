use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Supported delivery mechanisms for answering an Inbox decision card.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionDeliveryMode {
    QmTaskNote,
    QmDecision,
    ChatFallback,
}

impl DecisionDeliveryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::QmTaskNote => "qm_task_note",
            Self::QmDecision => "qm_decision",
            Self::ChatFallback => "chat_fallback",
        }
    }
}

impl fmt::Display for DecisionDeliveryMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DecisionDeliveryMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "qm_task_note" => Ok(Self::QmTaskNote),
            "qm_decision" => Ok(Self::QmDecision),
            "chat_fallback" => Ok(Self::ChatFallback),
            other => Err(format!("unknown decision delivery_mode '{other}'")),
        }
    }
}

/// Provenance of the options rendered on a Decision Inbox card.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionOptionSource {
    Parsed,
    HeliumDerived,
}

impl DecisionOptionSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parsed => "parsed",
            Self::HeliumDerived => "helium_derived",
        }
    }
}

/// How the single primary recommended option was selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecommendationSource {
    SourceExplicit,
    ConservativeDefault,
    HeliumSuggested,
}

/// Delivery lifecycle state recorded for a decision answer attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionDeliveryStatus {
    Pending,
    Delivered,
    Failed,
    Fallback,
}

impl DecisionDeliveryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Fallback => "fallback",
        }
    }
}

impl fmt::Display for DecisionDeliveryStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DecisionDeliveryStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "pending" => Ok(Self::Pending),
            "delivered" => Ok(Self::Delivered),
            "failed" => Ok(Self::Failed),
            "fallback" => Ok(Self::Fallback),
            other => Err(format!("unknown decision delivery_status '{other}'")),
        }
    }
}

/// Inline context reference (such as a GitHub PR with exact head SHA and short reason).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionReference {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_reason: Option<String>,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// A single concrete choice on an Inbox decision card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionChoice {
    pub id: String,
    pub number: u8,
    pub label: String,
    pub full_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default)]
    pub recommended: bool,
    #[serde(default)]
    pub implies_external_write: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
}

/// Audited delivery outcome for an Inbox decision answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionDeliveryRecord {
    pub status: DecisionDeliveryStatus,
    pub mode: DecisionDeliveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_option_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempted_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<String>,
}

/// Structured decision card metadata attached to notifications on `GET /api/v1/notifications`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionCardPayload {
    pub question: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub references: Vec<DecisionReference>,
    #[serde(default)]
    pub options: Vec<DecisionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub option_source: Option<DecisionOptionSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommendation_source: Option<RecommendationSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommendation_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<String>,
    pub delivery_mode: DecisionDeliveryMode,
    pub delivery_effect: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_target: Option<String>,
    pub content_hash: String,
    #[serde(default)]
    pub deriving_options: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub already_answered_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_delivery: Option<DecisionDeliveryRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub followup: Option<DecisionFollowupView>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionFollowupView {
    pub status: String,
    pub task_id: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_blake3: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub pending: bool,
}

/// Cached Helium-derived option suggestions keyed by `content_hash`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedDecisionOptions {
    pub options: Vec<DecisionChoice>,
    pub recommendation_source: RecommendationSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommendation_reason: Option<String>,
}
