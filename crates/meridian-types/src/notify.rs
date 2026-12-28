use crate::ids::TimestampMs;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Notification urgency tiers (docs/DESIGN.md §11.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationUrgency {
    P0Critical,
    P1Action,
    P2Digest,
    P3Silent,
}

impl NotificationUrgency {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::P0Critical => "p0_critical",
            Self::P1Action => "p1_action",
            Self::P2Digest => "p2_digest",
            Self::P3Silent => "p3_silent",
        }
    }
}

/// Stateful human-in-the-loop triage lifecycle for Inbox notifications & watch alerts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationTriageState {
    #[default]
    Open,
    Snoozed,
    Acknowledged,
    Resolved,
    Dismissed,
}

impl NotificationTriageState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Snoozed => "snoozed",
            Self::Acknowledged => "acknowledged",
            Self::Resolved => "resolved",
            Self::Dismissed => "dismissed",
        }
    }

    /// True if a new alert for the same `target_key` should collapse into this card in place.
    pub fn is_collapsible(self) -> bool {
        matches!(self, Self::Open | Self::Snoozed | Self::Acknowledged)
    }

    /// True if auto-reconciliation should resolve this card when its target recovers/finishes.
    pub fn is_reconcilable(self) -> bool {
        matches!(self, Self::Open | Self::Snoozed | Self::Acknowledged)
    }
}

impl fmt::Display for NotificationTriageState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NotificationTriageState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "open" => Ok(Self::Open),
            "snoozed" => Ok(Self::Snoozed),
            "acknowledged" => Ok(Self::Acknowledged),
            "resolved" => Ok(Self::Resolved),
            "dismissed" => Ok(Self::Dismissed),
            other => Err(format!(
                "unknown triage_state '{other}' (expected: open, snoozed, acknowledged, resolved, dismissed)"
            )),
        }
    }
}

/// Valid triage actions accepted by `POST /api/v1/notifications/{id}/triage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationTriageAction {
    Acknowledge,
    Dismiss,
    Reopen,
    Snooze,
    Resolve,
}

impl NotificationTriageAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acknowledge => "acknowledge",
            Self::Dismiss => "dismiss",
            Self::Reopen => "reopen",
            Self::Snooze => "snooze",
            Self::Resolve => "resolve",
        }
    }
}

impl FromStr for NotificationTriageAction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "acknowledge" | "ack" => Ok(Self::Acknowledge),
            "dismiss" => Ok(Self::Dismiss),
            "reopen" => Ok(Self::Reopen),
            "snooze" => Ok(Self::Snooze),
            "resolve" => Ok(Self::Resolve),
            other => Err(format!(
                "invalid triage action '{other}' (expected: acknowledge, dismiss, reopen, snooze, resolve)"
            )),
        }
    }
}

/// Query filter for `GET /api/v1/notifications?state=...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationFilterState {
    #[default]
    Active,
    Snoozed,
    Resolved,
    Dismissed,
    AutoCleared,
    All,
}

impl NotificationFilterState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Snoozed => "snoozed",
            Self::Resolved => "resolved",
            Self::Dismissed => "dismissed",
            Self::AutoCleared => "auto_cleared",
            Self::All => "all",
        }
    }
}

impl FromStr for NotificationFilterState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "snoozed" => Ok(Self::Snoozed),
            "resolved" => Ok(Self::Resolved),
            "dismissed" => Ok(Self::Dismissed),
            "auto_cleared" => Ok(Self::AutoCleared),
            "all" => Ok(Self::All),
            other => Err(format!(
                "invalid notifications state filter '{other}' (expected: active, snoozed, resolved, auto_cleared, all)"
            )),
        }
    }
}

/// Summary counts returned alongside `GET /api/v1/notifications`.
/// Note: `resolved` counts all resolved + dismissed items shown under the `resolved` filter tab,
/// `dismissed` provides the subset count of explicitly dismissed items, and `auto_cleared` counts
/// items automatically cleared by validity conditions into the collapsed auto-cleared section.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationCounts {
    pub active: usize,
    pub snoozed: usize,
    pub resolved: usize,
    pub dismissed: usize,
    #[serde(default)]
    pub auto_cleared: usize,
}

/// Canonical parsed target for an actionable notification card.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NotificationTarget {
    pub kind: String,
    pub id: String,
    pub key: String,
}

impl NotificationTarget {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Self {
        let kind = kind.into();
        let id = id.into();
        let key = format!("{kind}:{id}");
        Self { kind, id, key }
    }
}

/// Formats epoch milliseconds as fixed-width canonical RFC3339 UTC (`YYYY-MM-DDTHH:MM:SS.sssZ`),
/// ensuring exact millisecond fidelity and lexicographical sortability in SQLite.
pub fn format_rfc3339_utc_ms(ms: TimestampMs) -> String {
    let ts = jiff::Timestamp::from_millisecond(ms).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    let secs = ts.as_second();
    let sub_ms = ts.subsec_millisecond();
    let (adj_secs, adj_ms) = if sub_ms < 0 {
        (secs - 1, sub_ms + 1_000)
    } else {
        (secs, sub_ms)
    };
    let whole = jiff::Timestamp::from_second(adj_secs).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    format!("{}.{:03}Z", whole.strftime("%Y-%m-%dT%H:%M:%S"), adj_ms)
}

/// Parses an RFC3339 timestamp string (UTC or explicit offset) into epoch milliseconds.
pub fn parse_rfc3339_to_ms(raw: &str) -> Result<TimestampMs, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("timestamp cannot be empty".to_string());
    }
    let ts = jiff::Timestamp::from_str(trimmed)
        .map_err(|e| format!("invalid RFC3339 timestamp '{trimmed}': {e}"))?;
    Ok(ts.as_millisecond())
}

/// Returns true if a snoozed notification's `snoozed_until` timestamp is at or before `now_ms`
/// (or missing/unparseable, failing open so snoozed alerts never disappear permanently).
pub fn is_snooze_expired(snoozed_until: Option<&str>, now_ms: TimestampMs) -> bool {
    match snoozed_until {
        None => true,
        Some(raw) => match parse_rfc3339_to_ms(raw) {
            Ok(until_ms) => until_ms <= now_ms,
            Err(_) => true,
        },
    }
}

/// Returns true if a notification is effectively active at `now_ms`
/// (`open`, `acknowledged`, or `snoozed` with `snoozed_until <= now_ms`).
pub fn is_notification_effectively_active(
    triage_state: NotificationTriageState,
    snoozed_until: Option<&str>,
    now_ms: TimestampMs,
) -> bool {
    match triage_state {
        NotificationTriageState::Open | NotificationTriageState::Acknowledged => true,
        NotificationTriageState::Snoozed => is_snooze_expired(snoozed_until, now_ms),
        NotificationTriageState::Resolved | NotificationTriageState::Dismissed => false,
    }
}

/// Computes next day 09:00 in the configured or server-local timezone (e.g. `America/Toronto`)
/// converted to UTC epoch milliseconds.
pub fn compute_tomorrow_9am_utc_ms(now_ms: TimestampMs, tz_override: Option<&str>) -> TimestampMs {
    let tz = tz_override
        .and_then(|name| {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                None
            } else {
                jiff::tz::TimeZone::get(trimmed).ok()
            }
        })
        .unwrap_or_else(jiff::tz::TimeZone::system);
    let now_ts = jiff::Timestamp::from_millisecond(now_ms).unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    let local_now = now_ts.to_zoned_datetime(tz.clone());
    let tomorrow_date = local_now.date().tomorrow().unwrap_or(local_now.date());
    let target_dt = tomorrow_date.at(9, 0, 0, 0);
    let target_zoned = tz
        .to_ambiguous_zoned_datetime(target_dt)
        .compatible()
        .unwrap_or_else(|_| local_now.clone());
    target_zoned.timestamp().as_millisecond()
}

/// Validates a target identifier before passing it as a subprocess argument (e.g. `quartermaster-rs task <id>`).
/// Strictly allows `^[A-Za-z0-9._-]+$`, length 1..=128, and forbids leading `-`.
pub fn is_valid_safe_target_id(id: &str) -> bool {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.starts_with('-') {
        return false;
    }
    trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Parses a canonical `target_key` (`{kind}:{id}`) into a `NotificationTarget`.
pub fn parse_target_key(target_key: &str) -> Option<NotificationTarget> {
    let trimmed = target_key.trim();
    let (kind, id) = trimmed.split_once(':')?;
    let kind = kind.trim();
    let id = id.trim();
    if kind.is_empty() || id.is_empty() {
        return None;
    }
    Some(NotificationTarget::new(kind, id))
}

/// Deterministically derives `(target_kind, target_id, target_key)` from a notification's
/// `dedup_key` and/or `title` (used for migration 0008 backfill and legacy event replay).
pub fn derive_notification_target(title: &str, dedup_key: &str) -> Option<NotificationTarget> {
    let dedup = dedup_key.trim();
    if let Some(rest) = dedup.strip_prefix("watch:")
        && let Some((kind, after_kind)) = rest.split_once(':')
        && matches!(
            kind,
            "quartermaster" | "systemd_unit" | "meridian_run" | "github_pr"
        )
        && let Some((target, state_key)) = after_kind.rsplit_once(':')
    {
        let target = target.trim();
        let state_key = state_key.trim();
        if !target.is_empty() && !state_key.is_empty() {
            return Some(NotificationTarget::new(kind, target));
        }
    }

    let trimmed_title = title.trim();
    if trimmed_title.is_empty() {
        return None;
    }

    // Explicit Quartermaster / Watch title patterns such as:
    // - "Needs Attention: t-946b2d"
    // - "Watch [Needs Attention]: t-946b2d"
    // - "Watch [CI Failed]: owner/repo#123"
    // - "Watch [Failed]: foo.service"
    let lower = trimmed_title.to_ascii_lowercase();
    let is_alert_title = lower.starts_with("needs attention:")
        || lower.starts_with("watch [")
        || lower.starts_with("watch error:")
        || lower.starts_with("watch expired:")
        || lower.starts_with("quartermaster");

    if is_alert_title && let Some((_, tail)) = trimmed_title.rsplit_once(':') {
        let candidate = tail
            .split_whitespace()
            .next()
            .unwrap_or("")
            .trim_matches(|c: char| matches!(c, '`' | '(' | ')' | '[' | ']' | ',' | ';'));
        if !candidate.is_empty() {
            if is_quartermaster_task_token(candidate) {
                return Some(NotificationTarget::new("quartermaster", candidate));
            }
            if is_github_pr_token(candidate) {
                return Some(NotificationTarget::new("github_pr", candidate));
            }
            if is_systemd_unit_token(candidate) {
                return Some(NotificationTarget::new("systemd_unit", candidate));
            }
            if candidate.starts_with("node:") || candidate.starts_with("turn:") {
                return Some(NotificationTarget::new("meridian_run", candidate));
            }
        }
    }

    None
}

fn is_quartermaster_task_token(tok: &str) -> bool {
    let Some(rest) = tok.strip_prefix("t-") else {
        return false;
    };
    if rest.len() < 4 || rest.len() > 64 {
        return false;
    }
    rest.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && rest.bytes().any(|b| b.is_ascii_digit())
}

fn is_github_pr_token(tok: &str) -> bool {
    let Some((repo_part, num_part)) = tok.split_once('#') else {
        return false;
    };
    let Some((owner, repo)) = repo_part.split_once('/') else {
        return false;
    };
    !owner.is_empty()
        && !repo.is_empty()
        && !repo.contains('/')
        && !num_part.is_empty()
        && num_part.bytes().all(|b| b.is_ascii_digit())
}

fn is_systemd_unit_token(tok: &str) -> bool {
    const SUFFIXES: &[&str] = &[
        ".service", ".scope", ".timer", ".target", ".socket", ".mount", ".slice",
    ];
    SUFFIXES
        .iter()
        .any(|sfx| tok.len() > sfx.len() && tok.ends_with(sfx))
        && is_valid_safe_target_id(tok)
}

/// Quiet-hours and anti-fatigue notification policy configuration (docs/DESIGN.md §11.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationPolicyConfig {
    #[serde(default = "default_true")]
    pub quiet_hours_enabled: bool,
    /// Local hour (0..=23) when quiet hours begin (default 22:30).
    #[serde(default = "default_quiet_start_hour")]
    pub quiet_start_hour: u8,
    #[serde(default = "default_quiet_start_minute")]
    pub quiet_start_minute: u8,
    /// Local hour (0..=23) when quiet hours end (default 07:30).
    #[serde(default = "default_quiet_end_hour")]
    pub quiet_end_hour: u8,
    #[serde(default = "default_quiet_end_minute")]
    pub quiet_end_minute: u8,
    /// UTC offset in minutes for local quiet-hours evaluation (e.g. -300 = America/Toronto EST).
    /// Used when `timezone` is None.
    #[serde(default = "default_tz_offset_minutes")]
    pub timezone_offset_minutes: i32,
    /// Optional IANA timezone (e.g. `"America/Toronto"`) resolved via `jiff` for DST-accurate quiet hours.
    #[serde(default)]
    pub timezone: Option<String>,
    /// Seconds without desktop heartbeat/input before desktop is considered idle.
    #[serde(default = "default_idle_secs")]
    pub desktop_idle_threshold_secs: u64,
    /// Delay before escalating an unacknowledged P1 notification from active desktop to iPhone Web Push.
    #[serde(default = "default_escalation_secs")]
    pub escalation_delay_secs: u64,
    /// Per-source hourly push cap before collapsing into a summary.
    #[serde(default = "default_max_pushes_per_hour")]
    pub max_pushes_per_source_per_hour: u32,
    /// Optional VAPID subject (`mailto:...` or `https://...`).
    #[serde(default = "default_vapid_subject")]
    pub vapid_subject: String,
    /// Enable desktop D-Bus notifications when running on a Linux desktop session.
    #[serde(default = "default_true")]
    pub enable_dbus: bool,
}

impl Default for NotificationPolicyConfig {
    fn default() -> Self {
        Self {
            quiet_hours_enabled: true,
            quiet_start_hour: 22,
            quiet_start_minute: 30,
            quiet_end_hour: 7,
            quiet_end_minute: 30,
            timezone_offset_minutes: -300,
            timezone: None,
            desktop_idle_threshold_secs: 60,
            escalation_delay_secs: 90,
            max_pushes_per_source_per_hour: 3,
            vapid_subject: default_vapid_subject(),
            enable_dbus: true,
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_quiet_start_hour() -> u8 {
    22
}
fn default_quiet_start_minute() -> u8 {
    30
}
fn default_quiet_end_hour() -> u8 {
    7
}
fn default_quiet_end_minute() -> u8 {
    30
}
fn default_tz_offset_minutes() -> i32 {
    -300
}
fn default_idle_secs() -> u64 {
    60
}
fn default_escalation_secs() -> u64 {
    90
}
fn default_max_pushes_per_hour() -> u32 {
    3
}
fn default_vapid_subject() -> String {
    "mailto:meridian@localhost".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_utc_ms_round_trips_and_sorts_lexicographically() {
        let a = format_rfc3339_utc_ms(1_700_000_000_000);
        let b = format_rfc3339_utc_ms(1_700_000_000_500);
        assert_eq!(a, "2023-11-14T22:13:20.000Z");
        assert_eq!(b, "2023-11-14T22:13:20.500Z");
        assert!(a < b);
        assert_eq!(parse_rfc3339_to_ms(&a).unwrap(), 1_700_000_000_000);
        assert_eq!(parse_rfc3339_to_ms(&b).unwrap(), 1_700_000_000_500);
        // Offset RFC3339 input parses accurately too
        assert_eq!(
            parse_rfc3339_to_ms("2026-12-27T09:00:00-05:00").unwrap(),
            parse_rfc3339_to_ms("2026-12-27T14:00:00Z").unwrap()
        );
    }

    #[test]
    fn tomorrow_9am_toronto_respects_est_and_edt() {
        // Winter EST (-05:00): 2026-12-26T22:56:59-05:00 -> 2026-12-27T09:00:00-05:00 = 2026-12-27T14:00:00.000Z
        let winter_now = parse_rfc3339_to_ms("2026-12-26T22:56:59-05:00").unwrap();
        let winter_tomorrow = compute_tomorrow_9am_utc_ms(winter_now, Some("America/Toronto"));
        assert_eq!(
            format_rfc3339_utc_ms(winter_tomorrow),
            "2026-12-27T14:00:00.000Z"
        );

        // Summer EDT (-04:00): 2026-07-10T15:00:00-04:00 -> 2026-07-11T09:00:00-04:00 = 2026-07-11T13:00:00.000Z
        let summer_now = parse_rfc3339_to_ms("2026-07-10T15:00:00-04:00").unwrap();
        let summer_tomorrow = compute_tomorrow_9am_utc_ms(summer_now, Some("America/Toronto"));
        assert_eq!(
            format_rfc3339_utc_ms(summer_tomorrow),
            "2026-07-11T13:00:00.000Z"
        );
    }

    #[test]
    fn derive_notification_target_handles_watch_dedup_keys_and_legacy_titles() {
        assert_eq!(
            derive_notification_target(
                "Needs Attention: t-946b2d",
                "watch:quartermaster:t-946b2d:needs_attention"
            ),
            Some(NotificationTarget::new("quartermaster", "t-946b2d"))
        );
        assert_eq!(
            derive_notification_target(
                "Watch [CI Failed]: PR #12",
                "watch:github_pr:travisjeffery/meridian#12:ci_failed"
            ),
            Some(NotificationTarget::new(
                "github_pr",
                "travisjeffery/meridian#12"
            ))
        );
        assert_eq!(
            derive_notification_target(
                "Watch [Needs Attention]: Run",
                "watch:meridian_run:node:01JH0000000000000000000001:needs_attention"
            ),
            Some(NotificationTarget::new(
                "meridian_run",
                "node:01JH0000000000000000000001"
            ))
        );
        assert_eq!(
            derive_notification_target("Needs Attention: t-946b2d", "legacy-dedup"),
            Some(NotificationTarget::new("quartermaster", "t-946b2d"))
        );
        assert_eq!(
            derive_notification_target("Watch [Failed]: nightly.service", "legacy-dedup"),
            Some(NotificationTarget::new("systemd_unit", "nightly.service"))
        );
        assert_eq!(
            derive_notification_target("Daily system summary", "digest:daily"),
            None
        );
    }

    #[test]
    fn safe_target_id_rejects_flags_and_shell_metachars() {
        assert!(is_valid_safe_target_id("t-946b2d"));
        assert!(is_valid_safe_target_id("task_12.3"));
        assert!(!is_valid_safe_target_id(""));
        assert!(!is_valid_safe_target_id("-rf"));
        assert!(!is_valid_safe_target_id("t-1; rm -rf /"));
        assert!(!is_valid_safe_target_id("t-1$(whoami)"));
    }
}
