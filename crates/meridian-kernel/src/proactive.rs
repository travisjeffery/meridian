use jiff::civil::{Date, DateTime, Time};
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use meridian_types::{
    BudgetEnvelope, CadenceId, CadenceSpec, CapabilityMask, MisfirePolicy, ModelTier,
    NotificationUrgency, QuietHoursPolicy, ScheduleExpr, SentinelId, SentinelPredicate,
    SentinelProbeKind, SentinelSpec, TimestampMs, WakeBudgetConfig,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProactiveError {
    #[error("invalid cron expression '{expr}': {reason}")]
    InvalidCron { expr: String, reason: String },
    #[error("invalid IANA timezone '{0}'")]
    InvalidTimezone(String),
    #[error("invalid interval: {0}")]
    InvalidInterval(String),
}

/// Parsed 5-field cron schedule (`minute hour day_of_month month day_of_week`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    minutes: [bool; 60],
    hours: [bool; 24],
    dom: [bool; 32],    // 1..=31
    months: [bool; 13], // 1..=12
    dow: [bool; 7],     // 0=Sun..6=Sat
    dom_wildcard: bool,
    dow_wildcard: bool,
}

impl CronSchedule {
    pub fn parse(expr: &str) -> Result<Self, ProactiveError> {
        let parts: Vec<&str> = expr.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(ProactiveError::InvalidCron {
                expr: expr.to_string(),
                reason: format!(
                    "expected 5 whitespace-separated fields, got {}",
                    parts.len()
                ),
            });
        }

        let mut minutes = [false; 60];
        let mut hours = [false; 24];
        let mut dom = [false; 32];
        let mut months = [false; 13];
        let mut dow = [false; 7];

        parse_field(parts[0], 0, 59, &mut minutes, None, expr)?;
        parse_field(parts[1], 0, 23, &mut hours, None, expr)?;
        parse_field(parts[2], 1, 31, &mut dom, None, expr)?;
        parse_field(parts[3], 1, 12, &mut months, Some(parse_month_alias), expr)?;
        parse_dow_field(parts[4], &mut dow, expr)?;

        Ok(Self {
            minutes,
            hours,
            dom,
            months,
            dow,
            dom_wildcard: parts[2].trim() == "*",
            dow_wildcard: parts[4].trim() == "*",
        })
    }

    fn matches_date(&self, date: Date) -> bool {
        let month = date.month() as usize;
        if !self.months[month] {
            return false;
        }
        let day = date.day() as usize;
        let dow_sun0 = (date.weekday().to_sunday_zero_offset()) as usize;
        let dom_ok = self.dom[day];
        let dow_ok = self.dow[dow_sun0];
        if self.dom_wildcard && self.dow_wildcard {
            true
        } else if self.dom_wildcard {
            dow_ok
        } else if self.dow_wildcard {
            dom_ok
        } else {
            dom_ok || dow_ok
        }
    }

    /// Computes the next UTC epoch millisecond strictly `> after_ms` in IANA timezone `tz`.
    ///
    /// Correctly handles DST transitions:
    /// - **Spring-forward gap** (non-existent wall time, e.g. 02:30 on Mar 8 in America/Toronto):
    ///   uses `compatible()` disambiguation so the scheduled job fires once cleanly after the gap
    ///   instead of being lost!
    /// - **Fall-back fold** (ambiguous wall time, e.g. 01:30 on Nov 1 in America/Toronto):
    ///   uses `earlier()` disambiguation AND advances civil search past `(date, hour, minute)` so
    ///   the job NEVER double-fires when clocks repeat 01:00–01:59!
    pub fn next_fire_after_ms(
        &self,
        after_ms: TimestampMs,
        tz: &TimeZone,
    ) -> Result<TimestampMs, ProactiveError> {
        let ts =
            Timestamp::from_millisecond(after_ms).map_err(|e| ProactiveError::InvalidCron {
                expr: "timestamp".into(),
                reason: e.to_string(),
            })?;
        let zoned = ts.to_zoned_datetime(tz.clone());
        let after_civil = zoned.datetime();

        // Start searching at the next civil minute strictly after `after_civil`
        let base_minute = DateTime::new(
            after_civil.year(),
            after_civil.month(),
            after_civil.day(),
            after_civil.hour(),
            after_civil.minute(),
            0,
            0,
        )
        .map_err(|e| ProactiveError::InvalidCron {
            expr: "civil".into(),
            reason: e.to_string(),
        })?;

        let mut search_date = base_minute.date();
        let mut start_hour = base_minute.hour() as usize;
        let mut start_min = (base_minute.minute() as usize) + 1;
        if start_min >= 60 {
            start_min = 0;
            start_hour += 1;
            if start_hour >= 24 {
                start_hour = 0;
                search_date = search_date
                    .tomorrow()
                    .map_err(|e| ProactiveError::InvalidCron {
                        expr: "date".into(),
                        reason: e.to_string(),
                    })?;
            }
        }

        // Scan up to 4 years + 2 days (covers leap years cleanly)
        for _ in 0..1465 {
            if !self.matches_date(search_date) {
                search_date = search_date
                    .tomorrow()
                    .map_err(|e| ProactiveError::InvalidCron {
                        expr: "date".into(),
                        reason: e.to_string(),
                    })?;
                start_hour = 0;
                start_min = 0;
                continue;
            }

            for h in start_hour..24 {
                if !self.hours[h] {
                    start_min = 0;
                    continue;
                }
                for m in start_min..60 {
                    if !self.minutes[m] {
                        continue;
                    }
                    let cand_dt = DateTime::from_parts(
                        search_date,
                        Time::new(h as i8, m as i8, 0, 0).expect("valid time"),
                    );
                    let amb = tz.to_ambiguous_zoned_datetime(cand_dt);
                    let resolved = match amb.clone().unambiguous() {
                        Ok(z) => z,
                        Err(_) => {
                            let early = amb.clone().earlier();
                            let compat = amb.compatible();
                            match (early, compat) {
                                (Ok(e), _) if e.datetime() == cand_dt => e,
                                (_, Ok(c)) => c,
                                (Ok(e), _) => e,
                                (Err(err), _) => {
                                    return Err(ProactiveError::InvalidCron {
                                        expr: "disambiguate".into(),
                                        reason: err.to_string(),
                                    });
                                }
                            }
                        }
                    };
                    let fire_ms = resolved.timestamp().as_millisecond();
                    if fire_ms > after_ms {
                        return Ok(fire_ms);
                    }
                }
                start_min = 0;
            }

            search_date = search_date
                .tomorrow()
                .map_err(|e| ProactiveError::InvalidCron {
                    expr: "date".into(),
                    reason: e.to_string(),
                })?;
            start_hour = 0;
            start_min = 0;
        }

        Err(ProactiveError::InvalidCron {
            expr: "unreachable".into(),
            reason: "no matching fire time within 4 years".into(),
        })
    }
}

/// Validates a `CadenceSpec`'s timezone and schedule expression.
pub fn validate_cadence_spec(spec: &CadenceSpec) -> Result<(), ProactiveError> {
    let _ = TimeZone::get(&spec.timezone)
        .map_err(|_| ProactiveError::InvalidTimezone(spec.timezone.clone()))?;
    match &spec.schedule {
        ScheduleExpr::Cron { expr } => {
            let _ = CronSchedule::parse(expr)?;
        }
        ScheduleExpr::IntervalSecs { secs } => {
            if *secs < 10 {
                return Err(ProactiveError::InvalidInterval(
                    "interval must be >= 10 seconds".into(),
                ));
            }
        }
        ScheduleExpr::OneShot { .. } => {}
    }
    Ok(())
}

/// Computes the next scheduled fire time strictly `> after_ms` (including deterministic jitter).
pub fn compute_next_cadence_fire_ms(
    spec: &CadenceSpec,
    after_ms: TimestampMs,
) -> Result<Option<TimestampMs>, ProactiveError> {
    if !spec.enabled {
        return Ok(None);
    }
    let tz = TimeZone::get(&spec.timezone)
        .map_err(|_| ProactiveError::InvalidTimezone(spec.timezone.clone()))?;

    let nominal_opt = match &spec.schedule {
        ScheduleExpr::Cron { expr } => {
            let cron = CronSchedule::parse(expr)?;
            Some(cron.next_fire_after_ms(after_ms, &tz)?)
        }
        ScheduleExpr::IntervalSecs { secs } => {
            let step_ms = (*secs).max(10).saturating_mul(1_000) as i64;
            Some(after_ms.saturating_add(step_ms))
        }
        ScheduleExpr::OneShot { at_ms } => {
            if *at_ms > after_ms {
                Some(*at_ms)
            } else {
                None
            }
        }
    };

    Ok(nominal_opt.map(|nominal| {
        let jitter = deterministic_jitter_ms(spec.id, nominal, spec.jitter_max_secs);
        nominal.saturating_add(jitter)
    }))
}

/// Reconciles a persisted `scheduled_for_ms <= now_ms` after daemon restart or downtime
/// according to `MisfirePolicy`, preventing wake storms and duplicate/lost fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MisfireDecision {
    pub fire_now: bool,
    pub next_fire_at_ms: Option<TimestampMs>,
}

pub fn reconcile_cadence_misfire(
    spec: &CadenceSpec,
    scheduled_for_ms: TimestampMs,
    now_ms: TimestampMs,
) -> Result<MisfireDecision, ProactiveError> {
    if !spec.enabled {
        return Ok(MisfireDecision {
            fire_now: false,
            next_fire_at_ms: None,
        });
    }

    if scheduled_for_ms > now_ms {
        return Ok(MisfireDecision {
            fire_now: false,
            next_fire_at_ms: Some(scheduled_for_ms),
        });
    }

    let late_ms = now_ms.saturating_sub(scheduled_for_ms);
    let fire_now = match spec.misfire_policy {
        MisfirePolicy::Skip => false,
        MisfirePolicy::CoalesceLatest => true,
        MisfirePolicy::FireIfWithinSecs { max_late_secs } => {
            late_ms <= (max_late_secs as i64).saturating_mul(1_000)
        }
    };

    let next_fire_at_ms = compute_next_cadence_fire_ms(spec, now_ms)?;
    Ok(MisfireDecision {
        fire_now,
        next_fire_at_ms,
    })
}

/// Deterministic jitter in `[0, jitter_max_secs * 1000)` stable across restarts and DST seeds.
pub fn deterministic_jitter_ms(
    cadence_id: CadenceId,
    nominal_fire_ms: TimestampMs,
    jitter_max_secs: u32,
) -> i64 {
    if jitter_max_secs == 0 {
        return 0;
    }
    let mut h = blake3::Hasher::new();
    h.update(b"meridian.cadence.jitter.v1\0");
    h.update(&cadence_id.as_bytes());
    h.update(&nominal_fire_ms.to_le_bytes());
    let digest = h.finalize();
    let b = digest.as_bytes();
    let r = u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
    (r % ((jitter_max_secs as u64) * 1_000)) as i64
}

/// Computes the next end-of-quiet-hours timestamp (UTC ms) in `tz_name` when deferring a Cadence.
pub fn next_quiet_hours_end_ms(
    now_ms: TimestampMs,
    tz_name: &str,
    quiet_end_hour: u8,
    quiet_end_minute: u8,
) -> TimestampMs {
    let Ok(tz) = TimeZone::get(tz_name) else {
        return now_ms.saturating_add(3_600_000);
    };
    let Ok(ts) = Timestamp::from_millisecond(now_ms) else {
        return now_ms.saturating_add(3_600_000);
    };
    let z = ts.to_zoned_datetime(tz.clone());
    let mut date = z.date();
    let end_time = Time::new(quiet_end_hour as i8, quiet_end_minute as i8, 0, 0)
        .unwrap_or_else(|_| Time::new(7, 30, 0, 0).unwrap());
    let Ok(cand) = tz
        .to_ambiguous_zoned_datetime(DateTime::from_parts(date, end_time))
        .compatible()
    else {
        return now_ms.saturating_add(3_600_000);
    };
    let cand_ms = cand.timestamp().as_millisecond();
    if cand_ms > now_ms {
        cand_ms
    } else {
        date = date.checked_add(1.day()).unwrap_or(date);
        tz.to_ambiguous_zoned_datetime(DateTime::from_parts(date, end_time))
            .compatible()
            .map(|z| z.timestamp().as_millisecond())
            .unwrap_or_else(|_| now_ms.saturating_add(3_600_000))
    }
}

// =============================================================================
// Two-Stage Sentinel Evaluator & Wake-Storm / Budget Guard (docs/DESIGN.md §11.2)
// =============================================================================

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentinelWatermark {
    pub last_payload_hash: Option<String>,
    /// Per-dedup-key cooldown expiry timestamps (UTC ms).
    #[serde(default)]
    pub cooldowns_by_key: BTreeMap<String, TimestampMs>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum SentinelStage1Decision {
    /// No state change; $0.00 LLM spend.
    SleepNoChange {
        dedup_key: String,
        payload_hash: String,
    },
    /// Predicate matched, accumulating hysteresis ticks before edge trigger; $0.00 LLM spend.
    HysteresisAccumulating {
        dedup_key: String,
        hits: u32,
        needed: u32,
    },
    /// Suppressed by per-dedup-key cooldown or user snooze; $0.00 LLM spend.
    SuppressedCooldownOrSnooze {
        dedup_key: String,
        until_ms: TimestampMs,
    },
    /// Suppressed by global wake-storm / proactive budget guard; $0.00 LLM spend.
    SuppressedWakeBudget { dedup_key: String, reason: String },
    /// Confirmed edge transition -> invoke bounded Stage-2 LLM triage!
    InvokeStage2Triage {
        dedup_key: String,
        matched_summary: String,
    },
}

/// Global wake-storm & proactive LLM spend guard (docs/DESIGN.md §11.2).
#[derive(Debug, Clone)]
pub struct WakeBudgetGuard {
    config: WakeBudgetConfig,
    wake_timestamps_ms: VecDeque<TimestampMs>,
    stage2_timestamps_ms: VecDeque<TimestampMs>,
    daily_cost_entries: VecDeque<(TimestampMs, u64)>,
}

impl WakeBudgetGuard {
    pub fn new(config: WakeBudgetConfig) -> Self {
        Self {
            config,
            wake_timestamps_ms: VecDeque::new(),
            stage2_timestamps_ms: VecDeque::new(),
            daily_cost_entries: VecDeque::new(),
        }
    }

    pub fn config(&self) -> WakeBudgetConfig {
        self.config
    }

    fn prune(&mut self, now_ms: TimestampMs) {
        let hour_ago = now_ms.saturating_sub(3_600_000);
        while self
            .wake_timestamps_ms
            .front()
            .map(|&t| t < hour_ago)
            .unwrap_or(false)
        {
            self.wake_timestamps_ms.pop_front();
        }
        while self
            .stage2_timestamps_ms
            .front()
            .map(|&t| t < hour_ago)
            .unwrap_or(false)
        {
            self.stage2_timestamps_ms.pop_front();
        }
        let day_ago = now_ms.saturating_sub(86_400_000);
        while self
            .daily_cost_entries
            .front()
            .map(|&(t, _)| t < day_ago)
            .unwrap_or(false)
        {
            self.daily_cost_entries.pop_front();
        }
    }

    pub fn wakes_last_hour(&mut self, now_ms: TimestampMs) -> u32 {
        self.prune(now_ms);
        self.wake_timestamps_ms.len() as u32
    }

    pub fn stage2_last_hour(&mut self, now_ms: TimestampMs) -> u32 {
        self.prune(now_ms);
        self.stage2_timestamps_ms.len() as u32
    }

    pub fn daily_cost_microdollars(&mut self, now_ms: TimestampMs) -> u64 {
        self.prune(now_ms);
        self.daily_cost_entries.iter().map(|&(_, c)| c).sum()
    }

    /// Checks and reserves a cadence wake slot.
    pub fn try_consume_cadence_wake(
        &mut self,
        est_cost_microdollars: u64,
        now_ms: TimestampMs,
    ) -> Result<(), String> {
        self.prune(now_ms);
        if (self.wake_timestamps_ms.len() as u32) >= self.config.max_wakes_per_hour {
            return Err(format!(
                "wake_storm_guard: {} wakes in last hour (cap {})",
                self.wake_timestamps_ms.len(),
                self.config.max_wakes_per_hour
            ));
        }
        let daily = self.daily_cost_microdollars(now_ms);
        if daily.saturating_add(est_cost_microdollars) > self.config.max_daily_cost_microdollars {
            return Err(format!(
                "proactive_daily_budget_exceeded: {daily} + {est_cost_microdollars} > {}",
                self.config.max_daily_cost_microdollars
            ));
        }
        self.wake_timestamps_ms.push_back(now_ms);
        if est_cost_microdollars > 0 {
            self.daily_cost_entries
                .push_back((now_ms, est_cost_microdollars));
        }
        Ok(())
    }

    /// Checks and reserves a Sentinel Stage-2 LLM triage slot.
    pub fn try_consume_stage2(
        &mut self,
        est_cost_microdollars: u64,
        now_ms: TimestampMs,
    ) -> Result<(), String> {
        self.prune(now_ms);
        if (self.wake_timestamps_ms.len() as u32) >= self.config.max_wakes_per_hour {
            return Err(format!(
                "wake_storm_guard: {} wakes in last hour (cap {})",
                self.wake_timestamps_ms.len(),
                self.config.max_wakes_per_hour
            ));
        }
        if (self.stage2_timestamps_ms.len() as u32) >= self.config.max_stage2_per_hour {
            return Err(format!(
                "stage2_rate_guard: {} stage2 triages in last hour (cap {})",
                self.stage2_timestamps_ms.len(),
                self.config.max_stage2_per_hour
            ));
        }
        let daily = self.daily_cost_microdollars(now_ms);
        if daily.saturating_add(est_cost_microdollars) > self.config.max_daily_cost_microdollars {
            return Err(format!(
                "proactive_daily_budget_exceeded: {daily} + {est_cost_microdollars} > {}",
                self.config.max_daily_cost_microdollars
            ));
        }
        self.wake_timestamps_ms.push_back(now_ms);
        self.stage2_timestamps_ms.push_back(now_ms);
        if est_cost_microdollars > 0 {
            self.daily_cost_entries
                .push_back((now_ms, est_cost_microdollars));
        }
        Ok(())
    }
}

/// Evaluates Stage-1 deterministic zero-token Sentinel probe (docs/DESIGN.md §11.2).
/// Updates `watermark` and `consecutive_hits` in place (unless `dry_run == true`).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_sentinel_stage1(
    spec: &SentinelSpec,
    probe_payload: &Value,
    watermark: &mut SentinelWatermark,
    consecutive_hits: &mut u32,
    snoozed_until_ms: Option<TimestampMs>,
    wake_guard: &mut WakeBudgetGuard,
    dry_run: bool,
    now_ms: TimestampMs,
) -> SentinelStage1Decision {
    let payload_str = serde_json::to_string(probe_payload).unwrap_or_default();
    let payload_hash = hex::encode(blake3::hash(payload_str.as_bytes()).as_bytes());

    let dedup_key = spec
        .dedup_key_path
        .as_deref()
        .and_then(|p| extract_json_path(probe_payload, p))
        .and_then(value_as_string)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| spec.name.clone());

    let matched = match &spec.predicate {
        SentinelPredicate::JsonPathGt { path, threshold } => extract_json_path(probe_payload, path)
            .and_then(|v| v.as_f64())
            .map(|n| n > *threshold)
            .unwrap_or(false),
        SentinelPredicate::JsonPathLt { path, threshold } => extract_json_path(probe_payload, path)
            .and_then(|v| v.as_f64())
            .map(|n| n < *threshold)
            .unwrap_or(false),
        SentinelPredicate::JsonPathEquals { path, expected } => {
            extract_json_path(probe_payload, path)
                .and_then(value_as_string)
                .map(|s| s.eq_ignore_ascii_case(expected))
                .unwrap_or(false)
        }
        SentinelPredicate::ContainsText { needle } => payload_str
            .to_ascii_lowercase()
            .contains(&needle.to_ascii_lowercase()),
        SentinelPredicate::ChangedHash => match watermark.last_payload_hash.as_deref() {
            Some(prev) => prev != payload_hash,
            None => false, // first poll establishes baseline watermark without false alert
        },
    };

    let mut next_hits = if matched {
        consecutive_hits.saturating_add(1)
    } else {
        0
    };

    if !dry_run {
        watermark.last_payload_hash = Some(payload_hash.clone());
        *consecutive_hits = next_hits;
    }

    if !matched {
        return SentinelStage1Decision::SleepNoChange {
            dedup_key,
            payload_hash,
        };
    }

    let needed = spec.min_consecutive_matches.max(1);
    if next_hits < needed {
        return SentinelStage1Decision::HysteresisAccumulating {
            dedup_key,
            hits: next_hits,
            needed,
        };
    }

    // Check snooze or per-dedup-key cooldown
    if let Some(until) = snoozed_until_ms {
        if now_ms < until {
            return SentinelStage1Decision::SuppressedCooldownOrSnooze {
                dedup_key,
                until_ms: until,
            };
        }
    }
    if let Some(&cool_until) = watermark.cooldowns_by_key.get(&dedup_key) {
        if now_ms < cool_until {
            return SentinelStage1Decision::SuppressedCooldownOrSnooze {
                dedup_key,
                until_ms: cool_until,
            };
        }
    }

    // Check global wake-storm & proactive budget guard
    if !dry_run {
        let est_cost = spec.triage_budget.max_cost_microdollars.min(100_000);
        if let Err(reason) = wake_guard.try_consume_stage2(est_cost, now_ms) {
            return SentinelStage1Decision::SuppressedWakeBudget { dedup_key, reason };
        }
        let cool_until = now_ms.saturating_add((spec.cooldown_secs as i64).saturating_mul(1_000));
        watermark
            .cooldowns_by_key
            .insert(dedup_key.clone(), cool_until);
        // Reset hits after edge trigger so next alert requires a fresh streak after cooldown
        next_hits = 0;
        *consecutive_hits = next_hits;
    }

    let matched_summary = format!(
        "Sentinel '{}' triggered on key '{}' (predicate {:?}, payload_hash b3:{})",
        spec.name,
        dedup_key,
        spec.predicate,
        &payload_hash[..12]
    );
    SentinelStage1Decision::InvokeStage2Triage {
        dedup_key,
        matched_summary,
    }
}

/// Built-in seed Cadences from `docs/DESIGN.md §11.1` (shipped disabled for review/toggle).
pub fn default_seed_cadences(timezone: &str) -> Vec<CadenceSpec> {
    let tz = if TimeZone::get(timezone).is_ok() {
        timezone.to_string()
    } else {
        "America/Toronto".to_string()
    };
    vec![
        CadenceSpec {
            id: CadenceId::from_parts(1_766_700_000_000, 0xCA01),
            name: "Morning Briefing".to_string(),
            schedule: ScheduleExpr::Cron {
                expr: "0 8 * * MON-FRI".to_string(),
            },
            timezone: tz.clone(),
            jitter_max_secs: 60,
            misfire_policy: MisfirePolicy::FireIfWithinSecs {
                max_late_secs: 3_600,
            },
            quiet_hours_policy: QuietHoursPolicy::Defer,
            objective_template: "Gather Linear assigned issues, Slack unreads/mentions, overnight VictoriaMetrics alerts, and active bi-temporal commitments into a structured morning briefing.".to_string(),
            default_tier: ModelTier::T1Balanced,
            budget: BudgetEnvelope {
                max_input_tokens: 80_000,
                max_output_tokens: 4_096,
                max_cost_microdollars: 150_000, // $0.15
                max_wall_clock_ms: 90_000,
                max_tool_calls: 12,
                max_recursion_depth: 2,
                max_concurrent_workers: 3,
            },
            allowed_caps: CapabilityMask::READ_ONLY,
            urgency: NotificationUrgency::P2Digest,
            enabled: false,
        },
        CadenceSpec {
            id: CadenceId::from_parts(1_766_700_000_000, 0xCA02),
            name: "Nightly Memory Consolidation".to_string(),
            schedule: ScheduleExpr::Cron {
                expr: "15 3 * * *".to_string(),
            },
            timezone: tz.clone(),
            jitter_max_secs: 120,
            misfire_policy: MisfirePolicy::CoalesceLatest,
            quiet_hours_policy: QuietHoursPolicy::RunSilent,
            objective_template: "Run bi-temporal memory consolidation: reinforce duplicates, supersede refined facts, stage pinned-fact conflicts as proposals, and apply salience decay.".to_string(),
            default_tier: ModelTier::T0Fast,
            budget: BudgetEnvelope {
                max_input_tokens: 40_000,
                max_output_tokens: 2_048,
                max_cost_microdollars: 25_000,
                max_wall_clock_ms: 60_000,
                max_tool_calls: 4,
                max_recursion_depth: 1,
                max_concurrent_workers: 1,
            },
            allowed_caps: CapabilityMask::READ_ONLY,
            urgency: NotificationUrgency::P3Silent,
            enabled: false,
        },
        CadenceSpec {
            id: CadenceId::from_parts(1_766_700_000_000, 0xCA03),
            name: "Weekly Self-Improvement Reflection".to_string(),
            schedule: ScheduleExpr::Cron {
                expr: "0 18 * * SUN".to_string(),
            },
            timezone: tz,
            jitter_max_secs: 180,
            misfire_policy: MisfirePolicy::CoalesceLatest,
            quiet_hours_policy: QuietHoursPolicy::RunSilent,
            objective_template: "Review weekly approval edits, rejections, and corrections to propose candidate skill updates and regression checks.".to_string(),
            default_tier: ModelTier::T1Balanced,
            budget: BudgetEnvelope {
                max_input_tokens: 100_000,
                max_output_tokens: 4_096,
                max_cost_microdollars: 150_000,
                max_wall_clock_ms: 120_000,
                max_tool_calls: 8,
                max_recursion_depth: 1,
                max_concurrent_workers: 2,
            },
            allowed_caps: CapabilityMask::READ_ONLY,
            urgency: NotificationUrgency::P2Digest,
            enabled: false,
        },
    ]
}

/// Built-in seed Two-Stage Sentinels from `docs/DESIGN.md §11.2` (shipped disabled for review/toggle).
pub fn default_seed_sentinels() -> Vec<SentinelSpec> {
    let triage_budget = BudgetEnvelope {
        max_input_tokens: 40_000,
        max_output_tokens: 2_048,
        max_cost_microdollars: 100_000, // $0.10
        max_wall_clock_ms: 45_000,
        max_tool_calls: 8,
        max_recursion_depth: 1,
        max_concurrent_workers: 2,
    };
    vec![
        SentinelSpec {
            id: SentinelId::from_parts(1_766_700_000_000, 0x5E01),
            name: "HTTP 5xx Spike".to_string(),
            poll_interval_secs: 60,
            probe: SentinelProbeKind::McpReadQuery {
                server: "victoriametrics".to_string(),
                tool: "query".to_string(),
                args_json: r#"{"query":"sum(rate(http_5xx[5m]))"}"#.to_string(),
            },
            predicate: SentinelPredicate::JsonPathGt {
                path: "value".to_string(),
                threshold: 0.05,
            },
            dedup_key_path: Some("service".to_string()),
            min_consecutive_matches: 2,
            cooldown_secs: 1_800,
            triage_tier: ModelTier::T0Fast,
            triage_budget,
            urgency: NotificationUrgency::P0Critical,
            enabled: false,
        },
        SentinelSpec {
            id: SentinelId::from_parts(1_766_700_000_000, 0x5E02),
            name: "Kubernetes CrashLoop Monitor".to_string(),
            poll_interval_secs: 120,
            probe: SentinelProbeKind::McpReadQuery {
                server: "kubernetes".to_string(),
                tool: "pods_list".to_string(),
                args_json: r#"{}"#.to_string(),
            },
            predicate: SentinelPredicate::JsonPathGt {
                path: "max_restarts".to_string(),
                threshold: 5.0,
            },
            dedup_key_path: Some("pod_name".to_string()),
            min_consecutive_matches: 2,
            cooldown_secs: 1_800,
            triage_tier: ModelTier::T0Fast,
            triage_budget,
            urgency: NotificationUrgency::P1Action,
            enabled: false,
        },
        SentinelSpec {
            id: SentinelId::from_parts(1_766_700_000_000, 0x5E03),
            name: "Urgent Slack Mentions".to_string(),
            poll_interval_secs: 180,
            probe: SentinelProbeKind::McpReadQuery {
                server: "slack".to_string(),
                tool: "conversations_unreads".to_string(),
                args_json: r#"{}"#.to_string(),
            },
            predicate: SentinelPredicate::ContainsText {
                needle: "urgent".to_string(),
            },
            dedup_key_path: Some("thread_ts".to_string()),
            min_consecutive_matches: 1,
            cooldown_secs: 900,
            triage_tier: ModelTier::T0Fast,
            triage_budget,
            urgency: NotificationUrgency::P1Action,
            enabled: false,
        },
        SentinelSpec {
            id: SentinelId::from_parts(1_766_700_000_000, 0x5E04),
            name: "Watch Poller".to_string(),
            poll_interval_secs: 60,
            probe: SentinelProbeKind::LocalMetric {
                metric_name: "watch_poller".to_string(),
            },
            predicate: SentinelPredicate::JsonPathGt {
                path: "notified_count".to_string(),
                threshold: 0.0,
            },
            dedup_key_path: Some("dedup_key".to_string()),
            min_consecutive_matches: 1,
            cooldown_secs: 60,
            triage_tier: ModelTier::T0Fast,
            triage_budget,
            urgency: NotificationUrgency::P1Action,
            enabled: false,
        },
    ]
}

fn extract_json_path<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let trimmed = path.trim().trim_start_matches('.');
    if trimmed.is_empty() {
        return Some(root);
    }
    let mut cur = root;
    for seg in trimmed.split('.') {
        if let Some((field, br)) = seg.split_once('[') {
            if !field.is_empty() {
                cur = cur.get(field)?;
            }
            let idx_str = br.trim_end_matches(']');
            let idx: usize = idx_str.parse().ok()?;
            cur = cur.as_array()?.get(idx)?;
        } else {
            cur = cur.get(seg)?;
        }
    }
    Some(cur)
}

fn value_as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn parse_month_alias(tok: &str) -> Option<usize> {
    match tok.to_ascii_uppercase().as_str() {
        "JAN" => Some(1),
        "FEB" => Some(2),
        "MAR" => Some(3),
        "APR" => Some(4),
        "MAY" => Some(5),
        "JUN" => Some(6),
        "JUL" => Some(7),
        "AUG" => Some(8),
        "SEP" => Some(9),
        "OCT" => Some(10),
        "NOV" => Some(11),
        "DEC" => Some(12),
        _ => None,
    }
}

fn parse_dow_alias(tok: &str) -> Option<usize> {
    match tok.to_ascii_uppercase().as_str() {
        "SUN" | "7" => Some(0),
        "MON" => Some(1),
        "TUE" => Some(2),
        "WED" => Some(3),
        "THU" => Some(4),
        "FRI" => Some(5),
        "SAT" => Some(6),
        _ => None,
    }
}

fn parse_field(
    field: &str,
    min: usize,
    max: usize,
    out: &mut [bool],
    alias: Option<fn(&str) -> Option<usize>>,
    full_expr: &str,
) -> Result<(), ProactiveError> {
    for part in field.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let st: usize = s.parse().map_err(|_| ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("invalid step '{s}'"),
                })?;
                if st == 0 {
                    return Err(ProactiveError::InvalidCron {
                        expr: full_expr.to_string(),
                        reason: "step cannot be 0".into(),
                    });
                }
                (r, st)
            }
            None => (part, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let sa = parse_num_or_alias(a, alias, full_expr)?;
            let sb = parse_num_or_alias(b, alias, full_expr)?;
            if sa < min || sb > max || sa > sb {
                return Err(ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("range {sa}-{sb} out of bounds [{min}..={max}]"),
                });
            }
            (sa, sb)
        } else {
            let v = parse_num_or_alias(range_part, alias, full_expr)?;
            if v < min || v > max {
                return Err(ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("value {v} out of bounds [{min}..={max}]"),
                });
            }
            if part.contains('/') { (v, max) } else { (v, v) }
        };

        let mut cur = start;
        while cur <= end {
            out[cur] = true;
            cur += step;
        }
    }
    Ok(())
}

fn parse_dow_field(
    field: &str,
    out: &mut [bool; 7],
    full_expr: &str,
) -> Result<(), ProactiveError> {
    for part in field.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let st: usize = s.parse().map_err(|_| ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("invalid dow step '{s}'"),
                })?;
                if st == 0 {
                    return Err(ProactiveError::InvalidCron {
                        expr: full_expr.to_string(),
                        reason: "step cannot be 0".into(),
                    });
                }
                (r, st)
            }
            None => (part, 1),
        };

        if range_part == "*" {
            for i in (0..7).step_by(step) {
                out[i] = true;
            }
        } else if let Some((a, b)) = range_part.split_once('-') {
            let sa = parse_num_or_alias(a, Some(parse_dow_alias), full_expr)?;
            let sb = parse_num_or_alias(b, Some(parse_dow_alias), full_expr)?;
            if sa > 6 || sb > 6 || sa > sb {
                return Err(ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("dow range {sa}-{sb} invalid"),
                });
            }
            let mut cur = sa;
            while cur <= sb {
                out[cur] = true;
                cur += step;
            }
        } else {
            let v = parse_num_or_alias(range_part, Some(parse_dow_alias), full_expr)?;
            if v > 6 {
                return Err(ProactiveError::InvalidCron {
                    expr: full_expr.to_string(),
                    reason: format!("dow value {v} out of bounds 0..=7"),
                });
            }
            out[v] = true;
        }
    }
    Ok(())
}

fn parse_num_or_alias(
    tok: &str,
    alias: Option<fn(&str) -> Option<usize>>,
    full_expr: &str,
) -> Result<usize, ProactiveError> {
    if let Some(f) = alias {
        if let Some(v) = f(tok.trim()) {
            return Ok(v);
        }
    }
    tok.trim()
        .parse::<usize>()
        .map_err(|_| ProactiveError::InvalidCron {
            expr: full_expr.to_string(),
            reason: format!("invalid cron token '{tok}'"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn timing_wheel_dst_and_misfire_invariants() {
        let tz = TimeZone::get("America/Toronto").unwrap();

        // 1. DST Spring-Forward in America/Toronto: 2026-03-08 02:00 -> 03:00 EDT
        // Cron at 02:30 daily MUST NOT be lost on 2026-03-08!
        let cron_spring = CronSchedule::parse("30 2 * * *").unwrap();
        let before_spring = tz
            .to_ambiguous_zoned_datetime(DateTime::new(2026, 3, 8, 1, 0, 0, 0).unwrap())
            .compatible()
            .unwrap()
            .timestamp()
            .as_millisecond();
        let fire_spring = cron_spring.next_fire_after_ms(before_spring, &tz).unwrap();
        let z_spring = Timestamp::from_millisecond(fire_spring)
            .unwrap()
            .to_zoned_datetime(tz.clone());
        assert_eq!(z_spring.date(), Date::new(2026, 3, 8).unwrap());
        assert_eq!(z_spring.hour(), 3);
        assert_eq!(z_spring.minute(), 30);

        // Next day (2026-03-09) returns to 02:30 EDT cleanly
        let fire_next = cron_spring.next_fire_after_ms(fire_spring, &tz).unwrap();
        let z_next = Timestamp::from_millisecond(fire_next)
            .unwrap()
            .to_zoned_datetime(tz.clone());
        assert_eq!(z_next.date(), Date::new(2026, 3, 9).unwrap());
        assert_eq!(z_next.hour(), 2);
        assert_eq!(z_next.minute(), 30);

        // 2. DST Fall-Back in America/Toronto: 2026-11-01 01:00..01:59 repeats twice (EDT -> EST)
        // Cron at 01:30 daily MUST fire ONCE on 2026-11-01 (no duplicate fire!)
        let cron_fall = CronSchedule::parse("30 1 * * *").unwrap();
        let before_fall = tz
            .to_ambiguous_zoned_datetime(DateTime::new(2026, 11, 1, 0, 30, 0, 0).unwrap())
            .compatible()
            .unwrap()
            .timestamp()
            .as_millisecond();
        let fire_fall_1 = cron_fall.next_fire_after_ms(before_fall, &tz).unwrap();
        let z_fall_1 = Timestamp::from_millisecond(fire_fall_1)
            .unwrap()
            .to_zoned_datetime(tz.clone());
        assert_eq!(z_fall_1.date(), Date::new(2026, 11, 1).unwrap());
        assert_eq!(z_fall_1.hour(), 1);
        assert_eq!(z_fall_1.minute(), 30);

        // Next fire after fire_fall_1 MUST be 2026-11-02 01:30 (NEVER 2026-11-01 01:30 EST!)
        let fire_fall_2 = cron_fall.next_fire_after_ms(fire_fall_1, &tz).unwrap();
        let z_fall_2 = Timestamp::from_millisecond(fire_fall_2)
            .unwrap()
            .to_zoned_datetime(tz.clone());
        assert_eq!(
            z_fall_2.date(),
            Date::new(2026, 11, 2).unwrap(),
            "DST fall-back must NEVER double-fire on 2026-11-01!"
        );

        // 3. Misfire policies after 3-hour outage
        let mut spec = default_seed_cadences("America/Toronto")[0].clone();
        spec.enabled = true;
        spec.jitter_max_secs = 0;
        let sched_ms = before_spring;
        let restart_3h_later = sched_ms + 3 * 3_600_000;

        spec.misfire_policy = MisfirePolicy::Skip;
        let dec_skip = reconcile_cadence_misfire(&spec, sched_ms, restart_3h_later).unwrap();
        assert!(!dec_skip.fire_now);
        assert!(dec_skip.next_fire_at_ms.unwrap() > restart_3h_later);

        spec.misfire_policy = MisfirePolicy::CoalesceLatest;
        let dec_coal = reconcile_cadence_misfire(&spec, sched_ms, restart_3h_later).unwrap();
        assert!(dec_coal.fire_now);
        assert!(dec_coal.next_fire_at_ms.unwrap() > restart_3h_later);

        spec.misfire_policy = MisfirePolicy::FireIfWithinSecs {
            max_late_secs: 3600,
        };
        let dec_late = reconcile_cadence_misfire(&spec, sched_ms, restart_3h_later).unwrap();
        assert!(!dec_late.fire_now);
        let dec_within = reconcile_cadence_misfire(&spec, sched_ms, sched_ms + 1800_000).unwrap();
        assert!(dec_within.fire_now);
    }

    #[test]
    fn sentinel_two_stage_zero_token_polls_and_wake_guard() {
        let mut spec = default_seed_sentinels()[0].clone();
        spec.enabled = true;
        spec.min_consecutive_matches = 2;
        spec.cooldown_secs = 1_800;

        let mut wm = SentinelWatermark::default();
        let mut hits = 0u32;
        let mut guard = WakeBudgetGuard::new(WakeBudgetConfig {
            max_wakes_per_hour: 5,
            max_stage2_per_hour: 2,
            max_daily_cost_microdollars: 500_000,
        });

        let t0 = 1_766_700_000_000i64;
        // 1,000 unchanged healthy polls -> 0 Stage-2 invocations, $0.00 LLM cost!
        for i in 0..1_000i64 {
            let dec = evaluate_sentinel_stage1(
                &spec,
                &json!({ "service": "auth-proxy", "value": 0.01 }),
                &mut wm,
                &mut hits,
                None,
                &mut guard,
                false,
                t0 + i * 60_000,
            );
            assert!(matches!(dec, SentinelStage1Decision::SleepNoChange { .. }));
        }
        assert_eq!(guard.stage2_last_hour(t0 + 999 * 60_000), 0);
        assert_eq!(guard.daily_cost_microdollars(t0 + 999 * 60_000), 0);

        // Tick 1 of spike -> hysteresis accumulating (still $0.00)
        let t_spike = t0 + 1_000 * 60_000;
        let d1 = evaluate_sentinel_stage1(
            &spec,
            &json!({ "service": "auth-proxy", "value": 0.12 }),
            &mut wm,
            &mut hits,
            None,
            &mut guard,
            false,
            t_spike,
        );
        assert!(matches!(
            d1,
            SentinelStage1Decision::HysteresisAccumulating {
                hits: 1,
                needed: 2,
                ..
            }
        ));

        // Tick 2 of spike -> edge transition fires Stage-2 triage ONCE!
        let d2 = evaluate_sentinel_stage1(
            &spec,
            &json!({ "service": "auth-proxy", "value": 0.14 }),
            &mut wm,
            &mut hits,
            None,
            &mut guard,
            false,
            t_spike + 60_000,
        );
        assert!(matches!(
            d2,
            SentinelStage1Decision::InvokeStage2Triage { .. }
        ));
        assert_eq!(guard.stage2_last_hour(t_spike + 60_000), 1);

        // Immediate repeat spikes within 1800s cooldown are suppressed!
        let _ = evaluate_sentinel_stage1(
            &spec,
            &json!({ "service": "auth-proxy", "value": 0.18 }),
            &mut wm,
            &mut hits,
            None,
            &mut guard,
            false,
            t_spike + 120_000,
        );
        let d_cool = evaluate_sentinel_stage1(
            &spec,
            &json!({ "service": "auth-proxy", "value": 0.19 }),
            &mut wm,
            &mut hits,
            None,
            &mut guard,
            false,
            t_spike + 180_000,
        );
        assert!(matches!(
            d_cool,
            SentinelStage1Decision::SuppressedCooldownOrSnooze { .. }
        ));
    }
}
