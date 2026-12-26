use serde::{Deserialize, Serialize};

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
