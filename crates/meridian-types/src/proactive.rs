use crate::ModelTier;
use crate::budget::BudgetEnvelope;
use crate::dag::CapabilityMask;
use crate::ids::{CadenceId, ProactiveRunId, SentinelId, TimestampMs};
use crate::notify::NotificationUrgency;
use serde::{Deserialize, Serialize};

/// Declarative schedule expression for proactive Cadences (docs/DESIGN.md §11.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduleExpr {
    /// Standard 5-field cron: `minute hour day_of_month month day_of_week` (e.g. `0 8 * * MON-FRI`).
    Cron { expr: String },
    /// Fixed interval in seconds (minimum 10s).
    IntervalSecs { secs: u64 },
    /// Single scheduled wall-clock fire timestamp (UTC ms).
    OneShot { at_ms: TimestampMs },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
pub enum MisfirePolicy {
    /// Drop missed windows and schedule next future fire strictly > now.
    Skip,
    /// Collapse any number of missed windows into at most one catch-up fire.
    CoalesceLatest,
    /// Fire once if lateness is within `max_late_secs`, otherwise skip.
    FireIfWithinSecs { max_late_secs: u64 },
}

impl Default for MisfirePolicy {
    fn default() -> Self {
        Self::CoalesceLatest
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuietHoursPolicy {
    Defer,
    RunSilent,
    Bypass,
}

impl Default for QuietHoursPolicy {
    fn default() -> Self {
        Self::Defer
    }
}

/// Timezone-aware scheduled proactive Cadence specification (docs/DESIGN.md §11.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CadenceSpec {
    pub id: CadenceId,
    pub name: String,
    pub schedule: ScheduleExpr,
    /// IANA timezone name resolved via `jiff` (e.g. `"America/Toronto"`).
    pub timezone: String,
    pub jitter_max_secs: u32,
    pub misfire_policy: MisfirePolicy,
    pub quiet_hours_policy: QuietHoursPolicy,
    pub objective_template: String,
    pub default_tier: ModelTier,
    pub budget: BudgetEnvelope,
    pub allowed_caps: CapabilityMask,
    pub urgency: NotificationUrgency,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CadenceRecord {
    pub spec: CadenceSpec,
    pub next_fire_at_ms: Option<TimestampMs>,
    pub last_run_at_ms: Option<TimestampMs>,
    pub last_status: Option<String>,
}

/// Cheap model-free Stage-1 Sentinel probe specification (docs/DESIGN.md §11.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SentinelProbeKind {
    /// Read-only MCP tool invocation (never executes W2 or admitter!).
    McpReadQuery {
        server: String,
        tool: String,
        args_json: String,
    },
    /// Synthetic/local health probe (e.g. token age, local metric fixture for tests/simulations).
    LocalMetric { metric_name: String },
}

/// Deterministic zero-token Stage-1 predicate evaluated before any LLM call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SentinelPredicate {
    /// Numeric value at JSON dot-path exceeds threshold.
    JsonPathGt { path: String, threshold: f64 },
    /// Numeric value at JSON dot-path falls below threshold.
    JsonPathLt { path: String, threshold: f64 },
    /// String/value at JSON dot-path equals expected.
    JsonPathEquals { path: String, expected: String },
    /// Serialized probe output contains needle substring (case-insensitive).
    ContainsText { needle: String },
    /// Triggers whenever payload BLAKE3 watermark changes from previous poll.
    ChangedHash,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SentinelSpec {
    pub id: SentinelId,
    pub name: String,
    pub poll_interval_secs: u64,
    pub probe: SentinelProbeKind,
    pub predicate: SentinelPredicate,
    /// Optional JSON path extracting a stable per-entity dedup key (e.g. `pod_name`).
    pub dedup_key_path: Option<String>,
    /// Edge-triggered hysteresis: require N consecutive matches before invoking Stage-2.
    pub min_consecutive_matches: u32,
    /// Per-dedup-key cooldown seconds after a Stage-2 trigger.
    pub cooldown_secs: u64,
    pub triage_tier: ModelTier,
    pub triage_budget: BudgetEnvelope,
    pub urgency: NotificationUrgency,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SentinelRecord {
    pub spec: SentinelSpec,
    pub watermark_json: String,
    pub consecutive_hits: u32,
    pub cooldown_until_ms: TimestampMs,
    pub next_poll_at_ms: Option<TimestampMs>,
    pub stage1_polls: u64,
    pub stage2_triggers: u64,
    pub last_poll_at_ms: Option<TimestampMs>,
    pub last_summary: Option<String>,
    pub snoozed_until_ms: Option<TimestampMs>,
}

/// Wake-storm and proactive LLM spend protection limits (docs/DESIGN.md §11.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeBudgetConfig {
    #[serde(default = "default_max_wakes_per_hour")]
    pub max_wakes_per_hour: u32,
    #[serde(default = "default_max_stage2_per_hour")]
    pub max_stage2_per_hour: u32,
    #[serde(default = "default_max_daily_cost")]
    pub max_daily_cost_microdollars: u64,
}

impl Default for WakeBudgetConfig {
    fn default() -> Self {
        Self {
            max_wakes_per_hour: default_max_wakes_per_hour(),
            max_stage2_per_hour: default_max_stage2_per_hour(),
            max_daily_cost_microdollars: default_max_daily_cost(),
        }
    }
}

fn default_max_wakes_per_hour() -> u32 {
    30
}

fn default_max_stage2_per_hour() -> u32 {
    12
}

fn default_max_daily_cost() -> u64 {
    2_000_000 // $2.00/day proactive ceiling
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProactiveRunRecord {
    pub run_id: ProactiveRunId,
    pub source_kind: String,
    pub source_id: String,
    pub source_name: String,
    pub dry_run: bool,
    pub triggered_stage2: bool,
    pub status: String,
    pub summary: String,
    pub cost_microdollars: u64,
    pub started_at_ms: TimestampMs,
    pub finished_at_ms: TimestampMs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentinelSnooze {
    pub snooze_key: String,
    pub sentinel_id: SentinelId,
    pub dedup_key: Option<String>,
    pub snoozed_until_ms: TimestampMs,
    pub created_at_ms: TimestampMs,
}
