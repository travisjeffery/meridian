use meridian_types::{NotificationPolicyConfig, NotificationUrgency, TimestampMs};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceState {
    pub last_desktop_heartbeat_ms: Option<TimestampMs>,
    pub last_input_ms: Option<TimestampMs>,
    pub visible: bool,
}

impl PresenceState {
    pub fn record_heartbeat(&mut self, now_ms: TimestampMs, visible: bool, recent_input: bool) {
        self.last_desktop_heartbeat_ms = Some(now_ms);
        self.visible = visible;
        if recent_input {
            self.last_input_ms = Some(now_ms);
        }
    }

    pub fn is_desktop_active(&self, now_ms: TimestampMs, idle_threshold_secs: u64) -> bool {
        if !self.visible {
            return false;
        }
        let threshold_ms = (idle_threshold_secs as i64).saturating_mul(1_000);
        let hb_fresh = self
            .last_desktop_heartbeat_ms
            .map(|t| now_ms.saturating_sub(t) <= threshold_ms)
            .unwrap_or(false);
        let input_fresh = self
            .last_input_ms
            .map(|t| now_ms.saturating_sub(t) <= threshold_ms)
            .unwrap_or(false);
        hb_fresh && input_fresh
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotificationRequest {
    pub urgency: NotificationUrgency,
    pub source_id: String,
    pub title: String,
    pub body: String,
    pub route: Option<String>,
    pub dedup_key: String,
    /// When true, allows a P1 notification to bypass quiet hours (docs/DESIGN.md §11.3).
    pub urgent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryPlan {
    pub send_inline: bool,
    pub send_dbus: bool,
    /// Freedesktop urgency level: 0 = Low, 1 = Normal, 2 = Critical.
    pub dbus_urgency: u8,
    pub send_web_push_now: bool,
    pub schedule_web_push_escalation_secs: Option<u64>,
    pub deferred_quiet_hours: bool,
    pub rate_limited_collapsed: bool,
}

/// Evaluates whether `now_ms` falls within configured local quiet hours (default 22:30–07:30).
pub fn is_in_quiet_hours(cfg: &NotificationPolicyConfig, now_ms: TimestampMs) -> bool {
    if !cfg.quiet_hours_enabled {
        return false;
    }
    let utc_mins = now_ms.div_euclid(60_000);
    let local_min_of_day = (utc_mins + cfg.timezone_offset_minutes as i64).rem_euclid(1_440) as u16;
    let start = (cfg.quiet_start_hour as u16) * 60 + (cfg.quiet_start_minute as u16);
    let end = (cfg.quiet_end_hour as u16) * 60 + (cfg.quiet_end_minute as u16);

    if start == end {
        return false;
    }
    if start > end {
        // Overnight window (e.g. 22:30 -> 07:30)
        local_min_of_day >= start || local_min_of_day < end
    } else {
        local_min_of_day >= start && local_min_of_day < end
    }
}

/// Pure deterministic notification policy engine implementing P0-P3 priority,
/// quiet hours, desktop presence awareness, and per-source anti-fatigue rate limits.
#[derive(Debug, Clone)]
pub struct NotificationPolicyEngine {
    config: NotificationPolicyConfig,
    source_push_timestamps: HashMap<String, VecDeque<TimestampMs>>,
}

impl NotificationPolicyEngine {
    pub fn new(config: NotificationPolicyConfig) -> Self {
        Self {
            config,
            source_push_timestamps: HashMap::new(),
        }
    }

    pub fn config(&self) -> &NotificationPolicyConfig {
        &self.config
    }

    pub fn update_config(&mut self, config: NotificationPolicyConfig) {
        self.config = config;
    }

    pub fn evaluate(
        &mut self,
        req: &NotificationRequest,
        presence: &PresenceState,
        now_ms: TimestampMs,
    ) -> DeliveryPlan {
        let in_quiet = is_in_quiet_hours(&self.config, now_ms);
        let desktop_active =
            presence.is_desktop_active(now_ms, self.config.desktop_idle_threshold_secs);

        match req.urgency {
            NotificationUrgency::P0Critical => DeliveryPlan {
                send_inline: true,
                send_dbus: self.config.enable_dbus,
                dbus_urgency: 2,
                send_web_push_now: true,
                schedule_web_push_escalation_secs: None,
                deferred_quiet_hours: false,
                rate_limited_collapsed: false,
            },

            NotificationUrgency::P1Action => {
                if in_quiet && !req.urgent {
                    return DeliveryPlan {
                        send_inline: true,
                        send_dbus: false,
                        dbus_urgency: 1,
                        send_web_push_now: false,
                        schedule_web_push_escalation_secs: None,
                        deferred_quiet_hours: true,
                        rate_limited_collapsed: false,
                    };
                }

                let mut want_push = !desktop_active;
                let mut escalation = if desktop_active {
                    Some(self.config.escalation_delay_secs)
                } else {
                    None
                };
                let mut rate_limited = false;

                if want_push && !self.consume_rate_bucket(&req.source_id, now_ms) {
                    want_push = false;
                    escalation = None;
                    rate_limited = true;
                }

                DeliveryPlan {
                    send_inline: true,
                    send_dbus: self.config.enable_dbus,
                    dbus_urgency: 1,
                    send_web_push_now: want_push,
                    schedule_web_push_escalation_secs: escalation,
                    deferred_quiet_hours: false,
                    rate_limited_collapsed: rate_limited,
                }
            }

            NotificationUrgency::P2Digest => DeliveryPlan {
                send_inline: true,
                send_dbus: false,
                dbus_urgency: 0,
                send_web_push_now: false,
                schedule_web_push_escalation_secs: None,
                deferred_quiet_hours: in_quiet,
                rate_limited_collapsed: false,
            },

            NotificationUrgency::P3Silent => DeliveryPlan {
                send_inline: false,
                send_dbus: false,
                dbus_urgency: 0,
                send_web_push_now: false,
                schedule_web_push_escalation_secs: None,
                deferred_quiet_hours: false,
                rate_limited_collapsed: false,
            },
        }
    }

    fn consume_rate_bucket(&mut self, source_id: &str, now_ms: TimestampMs) -> bool {
        let cap = self.config.max_pushes_per_source_per_hour as usize;
        if cap == 0 {
            return false;
        }
        let window_start = now_ms.saturating_sub(3_600_000);
        let q = self
            .source_push_timestamps
            .entry(source_id.to_string())
            .or_default();
        while let Some(&front) = q.front() {
            if front < window_start {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.len() >= cap {
            return false;
        }
        q.push_back(now_ms);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms_for_utc_hm(hour: i64, minute: i64) -> TimestampMs {
        // 2026-12-26 00:00:00 UTC + hour:minute
        1_798_243_200_000 + (hour * 60 + minute) * 60_000
    }

    #[test]
    fn quiet_hours_p0_bypass_and_p1_hold_and_presence_routing() {
        let mut cfg = NotificationPolicyConfig::default();
        cfg.timezone_offset_minutes = 0; // UTC for clean test arithmetic
        cfg.quiet_start_hour = 22;
        cfg.quiet_start_minute = 30;
        cfg.quiet_end_hour = 7;
        cfg.quiet_end_minute = 30;

        let mut engine = NotificationPolicyEngine::new(cfg.clone());
        let idle = PresenceState::default();

        // 23:00 -> inside quiet hours!
        let night_ms = ms_for_utc_hm(23, 0);
        assert!(is_in_quiet_hours(&cfg, night_ms));

        // P0 Critical MUST bypass quiet hours and push immediately!
        let p0 = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P0Critical,
                source_id: "outbox".into(),
                title: "Ambiguous crash".into(),
                body: "verify".into(),
                route: Some("/inbox".into()),
                dedup_key: "p0-1".into(),
                urgent: true,
            },
            &idle,
            night_ms,
        );
        assert!(p0.send_web_push_now);
        assert!(p0.send_dbus);
        assert_eq!(p0.dbus_urgency, 2);
        assert!(!p0.deferred_quiet_hours);

        // Non-urgent P1 MUST be held during quiet hours
        let p1_night = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P1Action,
                source_id: "approval".into(),
                title: "Slack draft".into(),
                body: "review".into(),
                route: Some("/inbox".into()),
                dedup_key: "p1-1".into(),
                urgent: false,
            },
            &idle,
            night_ms,
        );
        assert!(!p1_night.send_web_push_now);
        assert!(!p1_night.send_dbus);
        assert!(p1_night.deferred_quiet_hours);

        // 14:00 -> daytime!
        let day_ms = ms_for_utc_hm(14, 0);
        assert!(!is_in_quiet_hours(&cfg, day_ms));

        // Desktop active -> P1 sends D-Bus + 90s escalation, does NOT immediately vibrate phone
        let mut active = PresenceState::default();
        active.record_heartbeat(day_ms - 5_000, true, true);
        let p1_active = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P1Action,
                source_id: "approval".into(),
                title: "Slack draft".into(),
                body: "review".into(),
                route: Some("/inbox".into()),
                dedup_key: "p1-2".into(),
                urgent: false,
            },
            &active,
            day_ms,
        );
        assert!(p1_active.send_dbus);
        assert!(!p1_active.send_web_push_now);
        assert_eq!(p1_active.schedule_web_push_escalation_secs, Some(90));

        // Desktop idle -> P1 sends Web Push immediately, up to 3/hour per source
        for i in 0..3 {
            let plan = engine.evaluate(
                &NotificationRequest {
                    urgency: NotificationUrgency::P1Action,
                    source_id: "sentinel-k8s".into(),
                    title: format!("Alert {i}"),
                    body: "pod".into(),
                    route: None,
                    dedup_key: format!("k8s-{i}"),
                    urgent: false,
                },
                &idle,
                day_ms + i * 1_000,
            );
            assert!(plan.send_web_push_now);
            assert!(!plan.rate_limited_collapsed);
        }
        // 4th push in same hour -> rate limited!
        let limited = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P1Action,
                source_id: "sentinel-k8s".into(),
                title: "Alert 4".into(),
                body: "pod".into(),
                route: None,
                dedup_key: "k8s-4".into(),
                urgent: false,
            },
            &idle,
            day_ms + 5_000,
        );
        assert!(!limited.send_web_push_now);
        assert!(limited.rate_limited_collapsed);

        // P2 Digest & P3 Silent never fire D-Bus or Web Push immediately
        let p2 = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P2Digest,
                source_id: "brief".into(),
                title: "Morning brief".into(),
                body: "summary".into(),
                route: None,
                dedup_key: "brief-1".into(),
                urgent: false,
            },
            &idle,
            day_ms,
        );
        assert!(p2.send_inline);
        assert!(!p2.send_dbus);
        assert!(!p2.send_web_push_now);

        let p3 = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P3Silent,
                source_id: "gc".into(),
                title: "GC".into(),
                body: "done".into(),
                route: None,
                dedup_key: "gc-1".into(),
                urgent: false,
            },
            &idle,
            day_ms,
        );
        assert!(!p3.send_inline && !p3.send_dbus && !p3.send_web_push_now);
    }
}
