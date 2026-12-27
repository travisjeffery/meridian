use crate::ids::{ThreadId, TimestampMs, WatchId};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Pluggable watch provider kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchKind {
    Quartermaster,
    SystemdUnit,
    MeridianRun,
    GithubPr,
}

impl WatchKind {
    pub const ALL: [Self; 4] = [
        Self::Quartermaster,
        Self::SystemdUnit,
        Self::MeridianRun,
        Self::GithubPr,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quartermaster => "quartermaster",
            Self::SystemdUnit => "systemd_unit",
            Self::MeridianRun => "meridian_run",
            Self::GithubPr => "github_pr",
        }
    }
}

impl fmt::Display for WatchKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WatchKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "quartermaster" | "qm" => Ok(Self::Quartermaster),
            "systemd_unit" | "systemd" => Ok(Self::SystemdUnit),
            "meridian_run" | "meridian" | "dag" => Ok(Self::MeridianRun),
            "github_pr" | "gh_pr" | "pr" => Ok(Self::GithubPr),
            other => Err(format!(
                "unknown watch kind '{other}' (expected: quartermaster, systemd_unit, meridian_run, github_pr)"
            )),
        }
    }
}

/// Normalized cross-provider watch observation state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchState {
    Running,
    NeedsAttention,
    Succeeded,
    Failed,
    Canceled,
    Unknown,
}

impl WatchState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::NeedsAttention => "needs_attention",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
            Self::Unknown => "unknown",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Canceled)
    }

    pub fn is_notifiable(self) -> bool {
        matches!(
            self,
            Self::NeedsAttention | Self::Succeeded | Self::Failed | Self::Canceled
        )
    }
}

impl fmt::Display for WatchState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Origin of a registered watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchSource {
    AutoDispatch,
    AutoRun,
    Manual,
    Catchup,
}

impl WatchSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AutoDispatch => "auto_dispatch",
            Self::AutoRun => "auto_run",
            Self::Manual => "manual",
            Self::Catchup => "catchup",
        }
    }
}

impl FromStr for WatchSource {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "auto_dispatch" => Ok(Self::AutoDispatch),
            "auto_run" => Ok(Self::AutoRun),
            "manual" => Ok(Self::Manual),
            "catchup" => Ok(Self::Catchup),
            other => Err(format!("unknown watch source '{other}'")),
        }
    }
}

/// Lifecycle status of a watch record in SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchStatus {
    Active,
    Completed,
    Expired,
    Canceled,
}

impl WatchStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Completed => "completed",
            Self::Expired => "expired",
            Self::Canceled => "canceled",
        }
    }
}

impl FromStr for WatchStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "completed" => Ok(Self::Completed),
            "expired" => Ok(Self::Expired),
            "canceled" | "cancelled" => Ok(Self::Canceled),
            other => Err(format!(
                "unknown watch status '{other}' (expected: active, completed, expired, canceled)"
            )),
        }
    }
}

/// Normalized poll output produced by any `WatchProvider`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchObservation {
    pub state: WatchState,
    /// Optional granular state key used for notification deduplication (e.g. `ci_passed`,
    /// `ci_failed`, `merged`, `closed`). Falls back to `state.as_str()` when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify_key: Option<String>,
    /// True when the watched target reached a terminal state and the watch should auto-complete.
    pub is_terminal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl WatchObservation {
    pub fn effective_state_key(&self) -> &str {
        self.notify_key.as_deref().unwrap_or(self.state.as_str())
    }

    pub fn should_notify(&self) -> bool {
        self.state.is_notifiable() || self.notify_key.is_some()
    }
}

/// Maximum allowed byte length for a watch `follow_up_prompt` (8 KiB).
pub const WATCH_FOLLOW_UP_MAX_PROMPT_BYTES: usize = 8 * 1024;
/// Default maximum number of automated follow-up runs per watch.
pub const WATCH_FOLLOW_UP_DEFAULT_MAX_RUNS: u32 = 1;
/// Hard cap on automated follow-up runs per watch to prevent unbounded loops.
pub const WATCH_FOLLOW_UP_HARD_MAX_RUNS: u32 = 3;
/// Default trigger states when `follow_up_prompt` is configured and `follow_up_on` is empty.
pub const WATCH_FOLLOW_UP_DEFAULT_TRIGGERS: &[&str] = &["done", "failed", "needs_you"];
/// All accepted canonical trigger tokens in `follow_up_on`.
pub const WATCH_FOLLOW_UP_ALLOWED_TRIGGERS: &[&str] = &[
    "done",
    "succeeded",
    "failed",
    "needs_you",
    "needs_attention",
    "canceled",
    "merged",
    "closed",
    "ci_passed",
    "ci_failed",
];

fn default_follow_up_max_runs() -> u32 {
    WATCH_FOLLOW_UP_DEFAULT_MAX_RUNS
}

/// Validates and normalizes a single `follow_up_on` trigger token.
///
/// Mapping:
/// - `done` / `succeeded` -> matches `WatchState::Succeeded` (including `merged`)
/// - `failed` -> matches `WatchState::Failed`
/// - `needs_you` / `needs_attention` -> matches `WatchState::NeedsAttention` (including `ci_failed`)
/// - `canceled` (alias `cancelled`) -> matches `WatchState::Canceled` (including `closed`)
/// - `merged` -> matches granular `notify_key == "merged"` (`github_pr`)
/// - `closed` -> matches granular `notify_key == "closed"` (`github_pr`)
/// - `ci_passed` -> matches granular `notify_key == "ci_passed"` (`github_pr`)
/// - `ci_failed` -> matches granular `notify_key == "ci_failed"` (`github_pr`)
pub fn normalize_watch_follow_up_trigger(raw: &str) -> Result<&'static str, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "done" => Ok("done"),
        "succeeded" => Ok("succeeded"),
        "failed" => Ok("failed"),
        "needs_you" | "needs-you" => Ok("needs_you"),
        "needs_attention" | "needs-attention" => Ok("needs_attention"),
        "canceled" | "cancelled" => Ok("canceled"),
        "merged" => Ok("merged"),
        "closed" => Ok("closed"),
        "ci_passed" | "ci-passed" => Ok("ci_passed"),
        "ci_failed" | "ci-failed" => Ok("ci_failed"),
        other => Err(format!(
            "unknown follow_up_on trigger '{other}' (expected: {})",
            WATCH_FOLLOW_UP_ALLOWED_TRIGGERS.join(", ")
        )),
    }
}

/// Validates and normalizes follow-up configuration fields for watch registration.
/// Returns `(normalized_prompt, normalized_triggers, validated_max_runs)`.
pub fn validate_watch_follow_up_config(
    raw_prompt: Option<&str>,
    raw_triggers: &[String],
    raw_max_runs: Option<u32>,
) -> Result<(Option<String>, Vec<String>, u32), String> {
    let prompt = match raw_prompt {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("follow_up_prompt cannot be empty or whitespace".to_string());
            }
            if trimmed.len() > WATCH_FOLLOW_UP_MAX_PROMPT_BYTES {
                return Err(format!(
                    "follow_up_prompt exceeds maximum length of {WATCH_FOLLOW_UP_MAX_PROMPT_BYTES} bytes"
                ));
            }
            Some(trimmed.to_string())
        }
        None => None,
    };

    if let Some(max) = raw_max_runs
        && (max == 0 || max > WATCH_FOLLOW_UP_HARD_MAX_RUNS)
    {
        return Err(format!(
            "follow_up_max_runs must be between 1 and {WATCH_FOLLOW_UP_HARD_MAX_RUNS} (got {max})"
        ));
    }
    let max_runs = raw_max_runs.unwrap_or(WATCH_FOLLOW_UP_DEFAULT_MAX_RUNS);

    if prompt.is_none() {
        if !raw_triggers.is_empty() {
            return Err("follow_up_on requires follow_up_prompt to be set".to_string());
        }
        return Ok((None, Vec::new(), max_runs));
    }

    let mut triggers = Vec::new();
    if raw_triggers.is_empty() {
        triggers.extend(
            WATCH_FOLLOW_UP_DEFAULT_TRIGGERS
                .iter()
                .map(|s| (*s).to_string()),
        );
    } else {
        for raw in raw_triggers {
            let norm = normalize_watch_follow_up_trigger(raw)?;
            if !triggers.iter().any(|existing| existing == norm) {
                triggers.push(norm.to_string());
            }
        }
    }

    Ok((prompt, triggers, max_runs))
}

/// Returns true if a `WatchObservation` matches any configured trigger in `follow_up_on`.
pub fn watch_observation_matches_triggers(obs: &WatchObservation, triggers: &[String]) -> bool {
    let notify_key = obs.notify_key.as_deref();
    triggers.iter().any(|t| match t.as_str() {
        "done" | "succeeded" => obs.state == WatchState::Succeeded,
        "failed" => obs.state == WatchState::Failed,
        "needs_you" | "needs_attention" => obs.state == WatchState::NeedsAttention,
        "canceled" => obs.state == WatchState::Canceled,
        "merged" => notify_key == Some("merged"),
        "closed" => notify_key == Some("closed"),
        "ci_passed" => notify_key == Some("ci_passed"),
        "ci_failed" => notify_key == Some("ci_failed"),
        _ => false,
    })
}

/// Persisted row in the unified `watches` SQLite table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchRecord {
    pub watch_id: WatchId,
    pub kind: WatchKind,
    pub target: String,
    pub thread_id: Option<ThreadId>,
    pub source: WatchSource,
    pub label: Option<String>,
    pub title: Option<String>,
    pub created_at_ms: TimestampMs,
    pub expires_at_ms: TimestampMs,
    pub poll_interval_secs: u64,
    pub last_polled_at_ms: Option<TimestampMs>,
    pub last_state: String,
    pub last_notified_state: Option<String>,
    pub status: WatchStatus,
    pub options_json: String,
    pub last_summary: Option<String>,
    pub last_error: Option<String>,
    pub consecutive_errors: u32,
    pub error_notified: bool,
    pub updated_at_ms: TimestampMs,
    #[serde(default)]
    pub follow_up_prompt: Option<String>,
    #[serde(default)]
    pub follow_up_on: Vec<String>,
    #[serde(default)]
    pub follow_up_thread_id: Option<ThreadId>,
    #[serde(default = "default_follow_up_max_runs")]
    pub follow_up_max_runs: u32,
    #[serde(default)]
    pub follow_up_runs_count: u32,
    #[serde(default)]
    pub follow_up_last_triggered_at_ms: Option<TimestampMs>,
    #[serde(default)]
    pub follow_up_last_run_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follow_up_validation_defaults_and_rejects_invalid_inputs() {
        let (prompt, triggers, max) =
            validate_watch_follow_up_config(Some("  Review PR #9  "), &[], None).unwrap();
        assert_eq!(prompt.as_deref(), Some("Review PR #9"));
        assert_eq!(triggers, vec!["done", "failed", "needs_you"]);
        assert_eq!(max, 1);

        let (_, dedup, max3) = validate_watch_follow_up_config(
            Some("Check CI"),
            &[
                "ci_failed".into(),
                "CI-FAILED".into(),
                "needs-you".into(),
                "cancelled".into(),
                "merged".into(),
            ],
            Some(3),
        )
        .unwrap();
        assert_eq!(dedup, vec!["ci_failed", "needs_you", "canceled", "merged"]);
        assert_eq!(max3, 3);

        // Empty / whitespace prompt rejected
        assert!(validate_watch_follow_up_config(Some("   "), &[], None).is_err());
        // Oversized prompt rejected
        let huge = "a".repeat(WATCH_FOLLOW_UP_MAX_PROMPT_BYTES + 1);
        assert!(validate_watch_follow_up_config(Some(&huge), &[], None).is_err());
        // 0 and > 3 max_runs rejected
        assert!(validate_watch_follow_up_config(Some("ok"), &[], Some(0)).is_err());
        assert!(validate_watch_follow_up_config(Some("ok"), &[], Some(4)).is_err());
        // Unknown trigger rejected
        assert!(validate_watch_follow_up_config(Some("ok"), &["running".into()], Some(1)).is_err());
        // Triggers without prompt rejected
        assert!(validate_watch_follow_up_config(None, &["done".into()], None).is_err());
    }

    #[test]
    fn observation_trigger_matching_covers_states_aliases_and_granular_keys() {
        let merged = WatchObservation {
            state: WatchState::Succeeded,
            notify_key: Some("merged".into()),
            is_terminal: true,
            title: None,
            summary: "merged".into(),
            detail: None,
        };
        assert!(watch_observation_matches_triggers(
            &merged,
            &["done".into()]
        ));
        assert!(watch_observation_matches_triggers(
            &merged,
            &["succeeded".into()]
        ));
        assert!(watch_observation_matches_triggers(
            &merged,
            &["merged".into()]
        ));
        assert!(!watch_observation_matches_triggers(
            &merged,
            &["failed".into(), "ci_failed".into()]
        ));

        let ci_failed = WatchObservation {
            state: WatchState::NeedsAttention,
            notify_key: Some("ci_failed".into()),
            is_terminal: false,
            title: None,
            summary: "ci failed".into(),
            detail: None,
        };
        assert!(watch_observation_matches_triggers(
            &ci_failed,
            &["needs_you".into()]
        ));
        assert!(watch_observation_matches_triggers(
            &ci_failed,
            &["needs_attention".into()]
        ));
        assert!(watch_observation_matches_triggers(
            &ci_failed,
            &["ci_failed".into()]
        ));
        assert!(!watch_observation_matches_triggers(
            &ci_failed,
            &["done".into(), "ci_passed".into()]
        ));

        let ci_passed = WatchObservation {
            state: WatchState::Running,
            notify_key: Some("ci_passed".into()),
            is_terminal: false,
            title: None,
            summary: "ci green".into(),
            detail: None,
        };
        assert!(watch_observation_matches_triggers(
            &ci_passed,
            &["ci_passed".into()]
        ));
        assert!(!watch_observation_matches_triggers(
            &ci_passed,
            &["done".into(), "failed".into(), "needs_you".into()]
        ));
    }
}
