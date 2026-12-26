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
}
