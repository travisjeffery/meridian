use crate::config::is_forbidden_server;
use crate::ids::TimestampMs;
use crate::notify::{format_rfc3339_utc_ms, parse_rfc3339_to_ms};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Maximum number of explicit validity conditions permitted on a single Inbox item.
pub const MAX_VALIDITY_CONDITIONS_PER_ITEM: usize = 16;

/// Provenance of a validity condition attached to an Inbox item.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionOrigin {
    Explicit,
    #[default]
    Inferred,
}

impl ConditionOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Inferred => "inferred",
        }
    }
}

/// Combination semantics role for a validity condition on an Inbox item.
///
/// - `ItemOwner`: if ANY `ItemOwner` condition resolves or expires (for example, the item's own
///   Quartermaster task closed / left `needs_me`, or a deadline elapsed), the entire Inbox item
///   resolves/expires immediately.
/// - `Reference`: peer source references (for example, one or more GitHub PRs or Linear issues).
///   If ALL `Reference` conditions resolve, the entire item auto-clears. If only SOME resolve,
///   the item is partially resolved (finished references are dropped and the card stays active for
///   the remaining ones).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionRole {
    ItemOwner,
    #[default]
    Reference,
}

/// One generic validity condition attached to a Decision Inbox item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ValidityConditionKind {
    /// Zero-token read-only lookup via a `SourceStateAdapter`.
    SourceState {
        /// Adapter identifier (e.g. `"github_pr"`, `"linear_issue"`, `"quartermaster_task"`,
        /// or future adapters such as `"grafana_alert"` or `"deploy"`).
        source: String,
        /// Source-specific identifier (e.g. `"owner/repo#25"`, `"ENG-123"`, `"t-abc123"`).
        target: String,
        /// Normalized states that resolve this condition (e.g. `["merged", "closed", "approved"]`,
        /// `["done", "canceled"]`, `["closed", "not_needs_me"]`).
        #[serde(default)]
        resolved_when: Vec<String>,
        /// Optional head SHA / version recorded when the card was written. If the live source
        /// reports a different head while still unresolved, the condition evaluates as `Changed`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_head_sha: Option<String>,
        /// Optional human-readable label (defaults to `target`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    /// Zero-token clock deadline check.
    Deadline {
        /// RFC3339 timestamp after which the item expires.
        expires_at: String,
        /// Optional human-readable explanation shown when expired.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// Fallback Helium relevance check (only eligible when an item has NO `SourceState` and NO
    /// `Deadline` conditions; strictly throttled per item, on changed context only, under a global
    /// hourly cap).
    ModelCheck {
        /// Optional concise focus hint for the read-only relevance evaluation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt_hint: Option<String>,
    },
}

/// Persisted validity condition record for an Inbox item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidityCondition {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub role: Option<ConditionRole>,
    #[serde(default)]
    pub origin: ConditionOrigin,
    #[serde(flatten)]
    pub kind: ValidityConditionKind,
}

impl ValidityCondition {
    pub fn effective_role(&self) -> ConditionRole {
        if let Some(r) = self.role {
            return r;
        }
        match &self.kind {
            ValidityConditionKind::Deadline { .. } | ValidityConditionKind::ModelCheck { .. } => {
                ConditionRole::ItemOwner
            }
            ValidityConditionKind::SourceState { .. } => ConditionRole::Reference,
        }
    }

    pub fn is_source_or_deadline(&self) -> bool {
        matches!(
            self.kind,
            ValidityConditionKind::SourceState { .. } | ValidityConditionKind::Deadline { .. }
        )
    }

    pub fn normalized_id(&self, fallback_idx: usize) -> String {
        let trimmed = self.id.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
        match &self.kind {
            ValidityConditionKind::SourceState { source, target, .. } => {
                format!(
                    "{}:{}:{}",
                    self.origin.as_str(),
                    source.trim(),
                    target.trim()
                )
            }
            ValidityConditionKind::Deadline { expires_at, .. } => {
                format!("{}:deadline:{}", self.origin.as_str(), expires_at.trim())
            }
            ValidityConditionKind::ModelCheck { .. } => {
                format!("{}:model_check:{fallback_idx}", self.origin.as_str())
            }
        }
    }

    /// Validates condition structure and security boundaries (forbids `admitter`, control chars,
    /// shell metacharacters, malformed RFC3339 timestamps, and empty identifiers).
    pub fn validate(&self) -> Result<(), String> {
        if self.id.len() > 200 || self.id.chars().any(|c| c.is_control()) {
            return Err("condition id must be <= 200 chars without control characters".into());
        }
        match &self.kind {
            ValidityConditionKind::SourceState {
                source,
                target,
                resolved_when,
                expected_head_sha,
                label,
            } => {
                let src = source.trim().to_ascii_lowercase();
                if src.is_empty()
                    || src.len() > 64
                    || !src.chars().all(|c| {
                        c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-'
                    })
                {
                    return Err(format!("invalid source_state.source '{source}'"));
                }
                if is_forbidden_server(&src) || is_forbidden_server(target) {
                    return Err("forbidden source identifier".into());
                }
                let tgt = target.trim();
                if tgt.is_empty()
                    || tgt.len() > 200
                    || tgt.starts_with('-')
                    || tgt.chars().any(|c| c.is_control() || c.is_whitespace())
                {
                    return Err(format!("invalid source_state.target '{target}'"));
                }
                for st in resolved_when {
                    let s = st.trim();
                    if s.is_empty()
                        || s.len() > 64
                        || !s
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
                    {
                        return Err(format!("invalid resolved_when state '{st}'"));
                    }
                }
                if let Some(sha) = expected_head_sha {
                    let s = sha.trim();
                    if s.is_empty() || s.len() > 64 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
                        return Err(format!("invalid expected_head_sha '{sha}'"));
                    }
                }
                if let Some(lbl) = label
                    && (lbl.len() > 200 || lbl.chars().any(|c| c.is_control()))
                {
                    return Err(
                        "source_state.label must be <= 200 chars without control characters".into(),
                    );
                }
                Ok(())
            }
            ValidityConditionKind::Deadline { expires_at, reason } => {
                parse_rfc3339_to_ms(expires_at)?;
                if let Some(r) = reason
                    && (r.len() > 300 || r.chars().any(|c| c.is_control()))
                {
                    return Err(
                        "deadline.reason must be <= 300 chars without control characters".into(),
                    );
                }
                Ok(())
            }
            ValidityConditionKind::ModelCheck { prompt_hint } => {
                if let Some(h) = prompt_hint
                    && (h.len() > 400
                        || h.chars()
                            .any(|c| c.is_control() && !matches!(c, '\n' | '\t')))
                {
                    return Err("model_check.prompt_hint must be <= 400 chars".into());
                }
                Ok(())
            }
        }
    }
}

/// Validates and normalizes a creator-supplied slice of `ValidityCondition`s.
pub fn validate_and_normalize_conditions(
    conditions: Vec<ValidityCondition>,
    origin: ConditionOrigin,
) -> Result<Vec<ValidityCondition>, String> {
    if conditions.len() > MAX_VALIDITY_CONDITIONS_PER_ITEM {
        return Err(format!(
            "at most {MAX_VALIDITY_CONDITIONS_PER_ITEM} validity conditions are allowed per item"
        ));
    }
    let mut out = Vec::with_capacity(conditions.len());
    for (idx, mut cond) in conditions.into_iter().enumerate() {
        cond.origin = origin;
        cond.validate()?;
        cond.id = cond.normalized_id(idx);
        if let ValidityConditionKind::SourceState {
            ref mut source,
            ref mut target,
            ref mut resolved_when,
            ..
        } = cond.kind
        {
            *source = source.trim().to_ascii_lowercase();
            *target = target.trim().to_string();
            if resolved_when.is_empty() {
                *resolved_when = default_resolved_states_for_source(source);
            } else {
                for st in resolved_when.iter_mut() {
                    *st = st.trim().to_ascii_lowercase();
                }
            }
        }
        out.push(cond);
    }
    Ok(out)
}

/// Default resolution predicates when a creator omits `resolved_when` on a `SourceState` condition.
pub fn default_resolved_states_for_source(source: &str) -> Vec<String> {
    match source.trim().to_ascii_lowercase().as_str() {
        "github_pr" => vec!["merged".into(), "closed".into()],
        "linear_issue" => vec!["done".into(), "canceled".into()],
        "quartermaster_task" => vec!["closed".into(), "not_needs_me".into()],
        "grafana_alert" => vec!["recovered".into(), "resolved".into(), "ok".into()],
        "deploy" => vec!["succeeded".into(), "completed".into(), "rolled_back".into()],
        _ => vec!["closed".into(), "done".into(), "resolved".into()],
    }
}

/// Normalized result returned by a `SourceStateAdapter` read-only lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceStateObservation {
    pub normalized_state: String,
    #[serde(default)]
    pub satisfied_states: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_decision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub fetched_at_ms: TimestampMs,
}

impl SourceStateObservation {
    pub fn matches_resolved_when(&self, resolved_when: &[String]) -> Option<String> {
        let norm = self.normalized_state.trim().to_ascii_lowercase();
        for want in resolved_when {
            let w = want.trim().to_ascii_lowercase();
            if w == norm
                || self
                    .satisfied_states
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(&w))
            {
                return Some(w);
            }
        }
        None
    }
}

/// Per-condition evaluation verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionEvalStatus {
    Active,
    Resolved,
    Expired,
    Changed,
    Unknown,
}

/// Recorded evaluation outcome for a single `ValidityCondition`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionEvaluationResult {
    pub condition_id: String,
    pub status: ConditionEvalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub evaluated_at_ms: TimestampMs,
}

/// Overall expiry outcome persisted for an Inbox item.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxExpiryOutcome {
    #[default]
    Active,
    PartiallyResolved,
    Changed,
    AutoCleared,
}

impl InboxExpiryOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::PartiallyResolved => "partially_resolved",
            Self::Changed => "changed",
            Self::AutoCleared => "auto_cleared",
        }
    }
}

impl fmt::Display for InboxExpiryOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for InboxExpiryOutcome {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "partially_resolved" => Ok(Self::PartiallyResolved),
            "changed" => Ok(Self::Changed),
            "auto_cleared" => Ok(Self::AutoCleared),
            other => Err(format!("unknown inbox expiry outcome '{other}'")),
        }
    }
}

/// Reference that was resolved and dropped while keeping an Inbox card open for remaining items.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DroppedReferenceRecord {
    pub condition_id: String,
    pub source: String,
    pub target: String,
    pub label: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_state: Option<String>,
    pub dropped_at_ms: TimestampMs,
}

/// Active source whose state changed meaningfully since the card was written (e.g. new PR head).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedSourceRecord {
    pub condition_id: String,
    pub source: String,
    pub target: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_head_sha: Option<String>,
    pub reason: String,
    pub detected_at_ms: TimestampMs,
}

/// Complete persisted operational expiry state for a single Inbox notification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxExpiryRecord {
    pub notification_id: String,
    pub conditions: Vec<ValidityCondition>,
    pub conditions_source: ConditionOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inferred_from_hash: Option<String>,
    pub outcome: InboxExpiryOutcome,
    pub evaluations: Vec<ConditionEvaluationResult>,
    pub auto_cleared: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clear_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleared_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undone_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_state_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_suppressed_until_ms: Option<TimestampMs>,
    #[serde(default)]
    pub dropped_references: Vec<DroppedReferenceRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_resolution_note: Option<String>,
    #[serde(default)]
    pub changed_sources: Vec<ChangedSourceRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refreshed_for_change_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_on_answer_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_on_answer_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model_check_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model_check_context_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model_check_verdict: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_model_check_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_evaluated_at_ms: Option<TimestampMs>,
    pub updated_at_ms: TimestampMs,
}

impl InboxExpiryRecord {
    pub fn to_view(&self, options_refreshed: bool) -> InboxExpiryView {
        InboxExpiryView {
            outcome: self.outcome,
            auto_cleared: self.auto_cleared,
            clear_reason: self.clear_reason.clone(),
            cleared_at: self.cleared_at_ms.map(format_rfc3339_utc_ms),
            cleared_at_ms: self.cleared_at_ms,
            undone_at: self.undone_at_ms.map(format_rfc3339_utc_ms),
            conditions: self.conditions.clone(),
            conditions_source: self.conditions_source,
            dropped_references: self.dropped_references.clone(),
            partial_resolution_note: self.partial_resolution_note.clone(),
            changed_sources: self.changed_sources.clone(),
            options_refreshed,
            stale_on_answer_reason: self.stale_on_answer_reason.clone(),
            last_evaluated_at: self.last_evaluated_at_ms.map(format_rfc3339_utc_ms),
        }
    }
}

/// API/UI view of an Inbox item's validity and auto-expiry state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxExpiryView {
    pub outcome: InboxExpiryOutcome,
    pub auto_cleared: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clear_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleared_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleared_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undone_at: Option<String>,
    #[serde(default)]
    pub conditions: Vec<ValidityCondition>,
    pub conditions_source: ConditionOrigin,
    #[serde(default)]
    pub dropped_references: Vec<DroppedReferenceRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_resolution_note: Option<String>,
    #[serde(default)]
    pub changed_sources: Vec<ChangedSourceRecord>,
    #[serde(default)]
    pub options_refreshed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_on_answer_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_evaluated_at: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_normalizes_conditions_and_rejects_admitter() {
        let valid = vec![
            ValidityCondition {
                id: String::new(),
                role: None,
                origin: ConditionOrigin::Explicit,
                kind: ValidityConditionKind::SourceState {
                    source: "GitHub_PR".into(),
                    target: "travisjeffery/meridian#25".into(),
                    resolved_when: vec![],
                    expected_head_sha: Some("abcdef1234567".into()),
                    label: None,
                },
            },
            ValidityCondition {
                id: String::new(),
                role: None,
                origin: ConditionOrigin::Explicit,
                kind: ValidityConditionKind::Deadline {
                    expires_at: "2026-12-28T15:00:00Z".into(),
                    reason: Some("Meeting started".into()),
                },
            },
        ];
        let normalized =
            validate_and_normalize_conditions(valid, ConditionOrigin::Explicit).unwrap();
        assert_eq!(normalized.len(), 2);
        assert_eq!(normalized[0].effective_role(), ConditionRole::Reference);
        assert_eq!(normalized[1].effective_role(), ConditionRole::ItemOwner);
        match &normalized[0].kind {
            ValidityConditionKind::SourceState {
                source,
                resolved_when,
                ..
            } => {
                assert_eq!(source, "github_pr");
                assert_eq!(
                    resolved_when,
                    &vec!["merged".to_string(), "closed".to_string()]
                );
            }
            _ => panic!("expected SourceState"),
        }

        let bad = vec![ValidityCondition {
            id: String::new(),
            role: None,
            origin: ConditionOrigin::Explicit,
            kind: ValidityConditionKind::SourceState {
                source: "admitter".into(),
                target: "req-1".into(),
                resolved_when: vec!["approved".into()],
                expected_head_sha: None,
                label: None,
            },
        }];
        assert!(validate_and_normalize_conditions(bad, ConditionOrigin::Explicit).is_err());
    }
}
