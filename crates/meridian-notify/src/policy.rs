use jiff::Timestamp;
use jiff::tz::TimeZone;
use meridian_types::{NotificationPolicyConfig, NotificationUrgency, TimestampMs};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};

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
    #[serde(default)]
    pub suppressed_snoozed: bool,
    #[serde(default)]
    pub collapsed_overflow_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingEscalation {
    pub dedup_key: String,
    pub request: NotificationRequest,
    pub escalate_at_ms: TimestampMs,
}

/// Evaluates whether `now_ms` falls within configured local quiet hours (default 22:30–07:30).
/// Uses `jiff` IANA timezone when `cfg.timezone` is configured (full DST accuracy!),
/// otherwise uses `cfg.timezone_offset_minutes` for backwards compatibility.
pub fn is_in_quiet_hours(cfg: &NotificationPolicyConfig, now_ms: TimestampMs) -> bool {
    if !cfg.quiet_hours_enabled {
        return false;
    }

    let local_min_of_day: u16 = if let Some(ref tz_name) = cfg.timezone {
        if let (Ok(tz), Ok(ts)) = (TimeZone::get(tz_name), Timestamp::from_millisecond(now_ms)) {
            let z = ts.to_zoned_datetime(tz);
            (z.hour() as u16) * 60 + (z.minute() as u16)
        } else {
            let utc_mins = now_ms.div_euclid(60_000);
            (utc_mins + cfg.timezone_offset_minutes as i64).rem_euclid(1_440) as u16
        }
    } else {
        let utc_mins = now_ms.div_euclid(60_000);
        (utc_mins + cfg.timezone_offset_minutes as i64).rem_euclid(1_440) as u16
    };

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
/// DST-aware quiet hours, desktop presence awareness, 90s escalation queue,
/// 1-tap snooze/mute, and per-source anti-fatigue token buckets.
#[derive(Debug, Clone)]
pub struct NotificationPolicyEngine {
    config: NotificationPolicyConfig,
    source_push_timestamps: HashMap<String, VecDeque<TimestampMs>>,
    collapsed_counts: HashMap<String, u32>,
    snoozes_by_source: HashMap<String, TimestampMs>,
    mutes_by_dedup_key: HashMap<String, TimestampMs>,
    pending_escalations: BTreeMap<String, PendingEscalation>,
}

impl NotificationPolicyEngine {
    pub fn new(config: NotificationPolicyConfig) -> Self {
        Self {
            config,
            source_push_timestamps: HashMap::new(),
            collapsed_counts: HashMap::new(),
            snoozes_by_source: HashMap::new(),
            mutes_by_dedup_key: HashMap::new(),
            pending_escalations: BTreeMap::new(),
        }
    }

    pub fn config(&self) -> &NotificationPolicyConfig {
        &self.config
    }

    pub fn update_config(&mut self, config: NotificationPolicyConfig) {
        self.config = config;
    }

    /// Snoozes a Sentinel/source until `until_ms` (e.g. 1h or 24h from Atlas/Inbox).
    pub fn snooze_source(&mut self, source_id: impl Into<String>, until_ms: TimestampMs) {
        self.snoozes_by_source.insert(source_id.into(), until_ms);
    }

    /// Mutes a specific `dedup_key` until `until_ms`.
    pub fn mute_dedup_key(&mut self, dedup_key: impl Into<String>, until_ms: TimestampMs) {
        self.mutes_by_dedup_key.insert(dedup_key.into(), until_ms);
    }

    pub fn is_snoozed(&self, source_id: &str, dedup_key: &str, now_ms: TimestampMs) -> bool {
        if let Some(&until) = self.snoozes_by_source.get(source_id) {
            if now_ms < until {
                return true;
            }
        }
        if let Some(&until) = self.mutes_by_dedup_key.get(dedup_key) {
            if now_ms < until {
                return true;
            }
        }
        false
    }

    /// Cancels a pending desktop->iPhone P1 escalation when user views/acknowledges on desktop.
    pub fn acknowledge_escalation(&mut self, dedup_key: &str) -> bool {
        self.pending_escalations.remove(dedup_key).is_some()
    }

    pub fn pending_escalation_count(&self) -> usize {
        self.pending_escalations.len()
    }

    /// Extracts all pending P1 escalations whose 90s timer has elapsed without acknowledgement,
    /// enforcing per-source hourly push token bucket + quiet-hours rules before returning!
    pub fn take_due_escalations(&mut self, now_ms: TimestampMs) -> Vec<NotificationRequest> {
        let due_keys: Vec<String> = self
            .pending_escalations
            .iter()
            .filter(|(_, esc)| now_ms >= esc.escalate_at_ms)
            .map(|(k, _)| k.clone())
            .collect();

        let mut ready = Vec::new();
        let in_quiet = is_in_quiet_hours(&self.config, now_ms);

        for k in due_keys {
            if let Some(esc) = self.pending_escalations.remove(&k) {
                if self.is_snoozed(&esc.request.source_id, &esc.request.dedup_key, now_ms) {
                    continue;
                }
                if in_quiet && !esc.request.urgent {
                    continue;
                }
                if self.consume_rate_bucket(&esc.request.source_id, now_ms) {
                    ready.push(esc.request);
                } else {
                    *self
                        .collapsed_counts
                        .entry(esc.request.source_id.clone())
                        .or_insert(0) += 1;
                }
            }
        }
        ready
    }

    pub fn evaluate(
        &mut self,
        req: &NotificationRequest,
        presence: &PresenceState,
        now_ms: TimestampMs,
    ) -> DeliveryPlan {
        // Check snooze/mute (P0Critical still bypasses snooze for outage/dead-letter safety!)
        if req.urgency != NotificationUrgency::P0Critical
            && self.is_snoozed(&req.source_id, &req.dedup_key, now_ms)
        {
            return DeliveryPlan {
                send_inline: true,
                send_dbus: false,
                dbus_urgency: 0,
                send_web_push_now: false,
                schedule_web_push_escalation_secs: None,
                deferred_quiet_hours: false,
                rate_limited_collapsed: false,
                suppressed_snoozed: true,
                collapsed_overflow_count: 0,
            };
        }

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
                suppressed_snoozed: false,
                collapsed_overflow_count: 0,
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
                        suppressed_snoozed: false,
                        collapsed_overflow_count: 0,
                    };
                }

                let mut want_push = !desktop_active;
                let mut escalation = if desktop_active {
                    Some(self.config.escalation_delay_secs)
                } else {
                    None
                };
                let mut rate_limited = false;
                let mut collapsed_overflow_count = 0u32;

                if want_push && !self.consume_rate_bucket(&req.source_id, now_ms) {
                    want_push = false;
                    escalation = None;
                    rate_limited = true;
                    let cnt = self
                        .collapsed_counts
                        .entry(req.source_id.clone())
                        .or_insert(0);
                    *cnt += 1;
                    collapsed_overflow_count = *cnt;
                } else if want_push {
                    self.collapsed_counts.remove(&req.source_id);
                }

                if let Some(delay_secs) = escalation {
                    self.pending_escalations.insert(
                        req.dedup_key.clone(),
                        PendingEscalation {
                            dedup_key: req.dedup_key.clone(),
                            request: req.clone(),
                            escalate_at_ms: now_ms
                                .saturating_add((delay_secs as i64).saturating_mul(1_000)),
                        },
                    );
                }

                DeliveryPlan {
                    send_inline: true,
                    send_dbus: self.config.enable_dbus,
                    dbus_urgency: 1,
                    send_web_push_now: want_push,
                    schedule_web_push_escalation_secs: escalation,
                    deferred_quiet_hours: false,
                    rate_limited_collapsed: rate_limited,
                    suppressed_snoozed: false,
                    collapsed_overflow_count,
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
                suppressed_snoozed: false,
                collapsed_overflow_count: 0,
            },

            NotificationUrgency::P3Silent => DeliveryPlan {
                send_inline: false,
                send_dbus: false,
                dbus_urgency: 0,
                send_web_push_now: false,
                schedule_web_push_escalation_secs: None,
                deferred_quiet_hours: false,
                rate_limited_collapsed: false,
                suppressed_snoozed: false,
                collapsed_overflow_count: 0,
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

    #[test]
    fn iana_dst_quiet_hours_snooze_and_escalation_queue() {
        let mut cfg = NotificationPolicyConfig::default();
        cfg.timezone = Some("America/Toronto".to_string());
        cfg.quiet_start_hour = 22;
        cfg.quiet_start_minute = 30;
        cfg.quiet_end_hour = 7;
        cfg.quiet_end_minute = 30;
        cfg.escalation_delay_secs = 90;

        // Summer EDT (UTC-4): 2026-07-15 03:00 UTC = 23:00 EDT (in quiet hours!)
        let summer_night_ms = 1_784_084_400_000i64;
        assert!(is_in_quiet_hours(&cfg, summer_night_ms));
        // Summer EDT (UTC-4): 2026-07-15 12:00 UTC = 08:00 EDT (daytime!)
        let summer_day_ms = summer_night_ms + 9 * 3_600_000;
        assert!(!is_in_quiet_hours(&cfg, summer_day_ms));

        let mut engine = NotificationPolicyEngine::new(cfg);
        let mut active = PresenceState::default();
        active.record_heartbeat(summer_day_ms - 5_000, true, true);

        // P1 on active desktop schedules 90s escalation
        let p1 = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P1Action,
                source_id: "sentinel-k8s".into(),
                title: "CrashLoop".into(),
                body: "pod restarted".into(),
                route: Some("/inbox".into()),
                dedup_key: "k8s-pod-1".into(),
                urgent: false,
            },
            &active,
            summer_day_ms,
        );
        assert_eq!(p1.schedule_web_push_escalation_secs, Some(90));
        assert_eq!(engine.pending_escalation_count(), 1);
        assert!(
            engine
                .take_due_escalations(summer_day_ms + 89_000)
                .is_empty()
        );
        let due = engine.take_due_escalations(summer_day_ms + 90_000);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].dedup_key, "k8s-pod-1");

        // Snooze suppresses P1 until expiry, but P0Critical bypasses snooze
        engine.snooze_source("sentinel-k8s", summer_day_ms + 3_600_000);
        let snoozed_p1 = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P1Action,
                source_id: "sentinel-k8s".into(),
                title: "Noise".into(),
                body: "suppressed".into(),
                route: None,
                dedup_key: "k8s-pod-2".into(),
                urgent: false,
            },
            &PresenceState::default(),
            summer_day_ms + 120_000,
        );
        assert!(snoozed_p1.suppressed_snoozed);
        assert!(!snoozed_p1.send_web_push_now);

        let p0_bypass = engine.evaluate(
            &NotificationRequest {
                urgency: NotificationUrgency::P0Critical,
                source_id: "sentinel-k8s".into(),
                title: "Outage".into(),
                body: "critical".into(),
                route: None,
                dedup_key: "k8s-outage".into(),
                urgent: true,
            },
            &PresenceState::default(),
            summer_day_ms + 120_000,
        );
        assert!(p0_bypass.send_web_push_now);
        assert!(!p0_bypass.suppressed_snoozed);
    }
}
