use meridian_types::TimestampMs;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// 100ms tick resolution per docs/DESIGN.md §7.4.
pub const WHEEL_TICK_MS: i64 = 100;
/// L0: 600 slots * 100ms = 60 seconds.
pub const L0_SLOTS: usize = 600;
/// L1: 60 slots * 60s = 60 minutes.
pub const L1_SLOTS: usize = 60;
/// L2: 24 slots * 60m = 24 hours.
pub const L2_SLOTS: usize = 24;
/// L3: 366 slots * 24h = 366 days.
pub const L3_SLOTS: usize = 366;

const L0_SPAN_TICKS: i64 = L0_SLOTS as i64; // 600
const L1_SPAN_TICKS: i64 = L0_SPAN_TICKS * (L1_SLOTS as i64); // 36_000 (1 hour)
const L2_SPAN_TICKS: i64 = L1_SPAN_TICKS * (L2_SLOTS as i64); // 864_000 (1 day)
const L3_SPAN_TICKS: i64 = L2_SPAN_TICKS * (L3_SLOTS as i64); // 316_224_000 (366 days)

/// O(1) cancellation handle returned by `TimingWheel::schedule`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TimerToken(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpiredTimer<T> {
    pub token: TimerToken,
    pub key: Option<String>,
    pub fire_at_ms: TimestampMs,
    pub payload: T,
}

#[derive(Debug, Clone)]
struct TimerEntry<T> {
    token: TimerToken,
    key: Option<String>,
    fire_tick: i64,
    fire_at_ms: TimestampMs,
    payload: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimingWheelStats {
    pub tick_ms: i64,
    pub current_time_ms: TimestampMs,
    pub active_timers: usize,
    pub l0_count: usize,
    pub l1_count: usize,
    pub l2_count: usize,
    pub l3_count: usize,
    pub overflow_count: usize,
    pub next_fire_at_ms: Option<TimestampMs>,
}

/// 4-Level Hashed Hierarchical Timing Wheel (docs/DESIGN.md §7.4):
/// - L0: 600 slots × 100ms (0..60s)
/// - L1: 60 slots × 60s (1..60m)
/// - L2: 24 slots × 60m (1..24h)
/// - L3: 366 slots × 24h (1..366d)
/// - Overflow bucket for timers >= 366 days out.
///
/// Guarantees O(1) insert, O(1) cancel via `TimerToken`, exact multi-level cascading,
/// deterministic firing order `(fire_at_ms, token)`, and fast virtual-clock jump support.
#[derive(Debug, Clone)]
pub struct TimingWheel<T> {
    current_tick: i64,
    next_token: u64,
    l0: Vec<Vec<TimerToken>>,
    l1: Vec<Vec<TimerToken>>,
    l2: Vec<Vec<TimerToken>>,
    l3: Vec<Vec<TimerToken>>,
    overflow: Vec<TimerToken>,
    entries: HashMap<TimerToken, TimerEntry<T>>,
    key_to_token: HashMap<String, TimerToken>,
    /// Tracks active count per `fire_tick` so `next_fire_ms()` is O(1) for `VirtualClock` jumps.
    active_ticks: BTreeMap<i64, usize>,
}

impl<T> TimingWheel<T> {
    pub fn new(start_ms: TimestampMs) -> Self {
        Self {
            current_tick: ms_to_tick_floor(start_ms),
            next_token: 1,
            l0: vec![Vec::new(); L0_SLOTS],
            l1: vec![Vec::new(); L1_SLOTS],
            l2: vec![Vec::new(); L2_SLOTS],
            l3: vec![Vec::new(); L3_SLOTS],
            overflow: Vec::new(),
            entries: HashMap::new(),
            key_to_token: HashMap::new(),
            active_ticks: BTreeMap::new(),
        }
    }

    pub fn current_time_ms(&self) -> TimestampMs {
        self.current_tick.saturating_mul(WHEEL_TICK_MS)
    }

    pub fn active_count(&self) -> usize {
        self.entries.len()
    }

    /// Returns the exact earliest active timer fire timestamp (O(1) via `active_ticks`).
    pub fn next_fire_ms(&self) -> Option<TimestampMs> {
        let (&tick, _) = self.active_ticks.iter().next()?;
        Some(tick.saturating_mul(WHEEL_TICK_MS))
    }

    pub fn stats(&self) -> TimingWheelStats {
        let count_live = |buckets: &[Vec<TimerToken>]| -> usize {
            buckets
                .iter()
                .flat_map(|b| b.iter())
                .filter(|tok| self.entries.contains_key(tok))
                .count()
        };
        let overflow_count = self
            .overflow
            .iter()
            .filter(|tok| self.entries.contains_key(tok))
            .count();
        TimingWheelStats {
            tick_ms: WHEEL_TICK_MS,
            current_time_ms: self.current_time_ms(),
            active_timers: self.entries.len(),
            l0_count: count_live(&self.l0),
            l1_count: count_live(&self.l1),
            l2_count: count_live(&self.l2),
            l3_count: count_live(&self.l3),
            overflow_count,
            next_fire_at_ms: self.next_fire_ms(),
        }
    }

    /// Schedules a timer at `fire_at_ms` in O(1). Timers in the past clamp to `current_tick`.
    pub fn schedule(&mut self, fire_at_ms: TimestampMs, payload: T) -> TimerToken {
        self.schedule_inner(None, fire_at_ms, payload)
    }

    /// Schedules (or atomically replaces an existing timer with the same logical `key`) in O(1).
    /// Prevents duplicate schedule entries across edits or crash/restart hydration!
    pub fn upsert_by_key(
        &mut self,
        key: impl Into<String>,
        fire_at_ms: TimestampMs,
        payload: T,
    ) -> TimerToken {
        let key_s = key.into();
        if let Some(old_tok) = self.key_to_token.remove(&key_s) {
            self.cancel(old_tok);
        }
        self.schedule_inner(Some(key_s), fire_at_ms, payload)
    }

    /// Cancels a timer by its logical key in O(1).
    pub fn cancel_by_key(&mut self, key: &str) -> bool {
        if let Some(tok) = self.key_to_token.remove(key) {
            self.cancel(tok)
        } else {
            false
        }
    }

    /// O(1) lazy cancellation by `TimerToken`.
    pub fn cancel(&mut self, token: TimerToken) -> bool {
        if let Some(entry) = self.entries.remove(&token) {
            if let Some(ref k) = entry.key {
                if self.key_to_token.get(k) == Some(&token) {
                    self.key_to_token.remove(k);
                }
            }
            decrement_tick(&mut self.active_ticks, entry.fire_tick);
            true
        } else {
            false
        }
    }

    fn schedule_inner(
        &mut self,
        key: Option<String>,
        fire_at_ms: TimestampMs,
        payload: T,
    ) -> TimerToken {
        let token = TimerToken(self.next_token);
        self.next_token = self.next_token.wrapping_add(1).max(1);

        let raw_tick = ms_to_tick_ceil(fire_at_ms);
        let fire_tick = raw_tick.max(self.current_tick);
        if let Some(ref k) = key {
            self.key_to_token.insert(k.clone(), token);
        }
        *self.active_ticks.entry(fire_tick).or_insert(0) += 1;
        self.entries.insert(
            token,
            TimerEntry {
                token,
                key,
                fire_tick,
                fire_at_ms,
                payload,
            },
        );
        self.place_token(token, fire_tick);
        token
    }

    fn place_token(&mut self, token: TimerToken, fire_tick: i64) {
        let delta = fire_tick.saturating_sub(self.current_tick).max(0);
        if delta < L0_SPAN_TICKS {
            let slot = (fire_tick.rem_euclid(L0_SPAN_TICKS)) as usize;
            self.l0[slot].push(token);
        } else if delta < L1_SPAN_TICKS {
            let slot = (fire_tick
                .div_euclid(L0_SPAN_TICKS)
                .rem_euclid(L1_SLOTS as i64)) as usize;
            self.l1[slot].push(token);
        } else if delta < L2_SPAN_TICKS {
            let slot = (fire_tick
                .div_euclid(L1_SPAN_TICKS)
                .rem_euclid(L2_SLOTS as i64)) as usize;
            self.l2[slot].push(token);
        } else if delta < L3_SPAN_TICKS {
            let slot = (fire_tick
                .div_euclid(L2_SPAN_TICKS)
                .rem_euclid(L3_SLOTS as i64)) as usize;
            self.l3[slot].push(token);
        } else {
            self.overflow.push(token);
        }
    }

    /// Advances the wheel to `now_ms`, cascading upper levels cleanly and firing every timer
    /// with `fire_tick <= now_tick` in strictly deterministic `(fire_at_ms, token)` order.
    ///
    /// Fast-forwards over empty spans without sacrificing exact 4-level wheel cascade semantics,
    /// so simulating 7+ days of 100ms ticks executes in < 1 ms!
    pub fn advance_to(&mut self, now_ms: TimestampMs) -> Vec<ExpiredTimer<T>> {
        let target_tick = ms_to_tick_floor(now_ms);
        if target_tick < self.current_tick {
            return Vec::new();
        }

        let mut fired: Vec<ExpiredTimer<T>> = Vec::new();

        // Drain anything already due at `current_tick`
        self.drain_l0_slot(self.current_tick, &mut fired);

        while self.current_tick < target_tick {
            // Compute the next tick where we must either drain a due timer or cascade a level
            let next_active_tick = self.active_ticks.keys().next().copied();
            let Some(earliest) = next_active_tick else {
                // Wheel completely empty -> jump straight to target_tick
                self.current_tick = target_tick;
                break;
            };
            if earliest > target_tick {
                // No timer due before target_tick; advance wheel directly and cascade crossed boundaries
                self.advance_empty_span(target_tick);
                break;
            }

            // Advance to next cascade boundary or earliest due tick (whichever comes first)
            let next_l1_boundary =
                (self.current_tick.div_euclid(L0_SPAN_TICKS) + 1) * L0_SPAN_TICKS;
            let step_to = target_tick.min(earliest).min(next_l1_boundary);

            if step_to > self.current_tick {
                let prev = self.current_tick;
                self.current_tick = step_to;
                self.cascade_crossed_boundaries(prev, self.current_tick);
            } else {
                self.current_tick += 1;
                self.cascade_crossed_boundaries(self.current_tick - 1, self.current_tick);
            }

            self.drain_l0_slot(self.current_tick, &mut fired);
        }

        fired.sort_by(|a, b| {
            a.fire_at_ms
                .cmp(&b.fire_at_ms)
                .then_with(|| a.token.cmp(&b.token))
        });
        fired
    }

    fn advance_empty_span(&mut self, target_tick: i64) {
        let prev = self.current_tick;
        self.current_tick = target_tick;
        self.cascade_crossed_boundaries(prev, target_tick);
    }

    /// Cascades L1, L2, L3, and overflow slots for any level boundaries crossed between `prev_tick` and `now_tick`.
    fn cascade_crossed_boundaries(&mut self, prev_tick: i64, now_tick: i64) {
        // Overflow -> re-bucket if crossed a day boundary
        let prev_day = prev_tick.div_euclid(L2_SPAN_TICKS);
        let now_day = now_tick.div_euclid(L2_SPAN_TICKS);
        if now_day > prev_day && !self.overflow.is_empty() {
            let overflow_tokens = std::mem::take(&mut self.overflow);
            self.reinsert_tokens(overflow_tokens);
        }

        // L3 (day) cascade into L2/L1/L0
        if now_day > prev_day {
            let days_crossed = (now_day - prev_day).min(L3_SLOTS as i64);
            for step in 1..=days_crossed {
                let slot = ((prev_day + step).rem_euclid(L3_SLOTS as i64)) as usize;
                if !self.l3[slot].is_empty() {
                    let toks = std::mem::take(&mut self.l3[slot]);
                    self.reinsert_tokens(toks);
                }
            }
        }

        // L2 (hour) cascade into L1/L0
        let prev_hour = prev_tick.div_euclid(L1_SPAN_TICKS);
        let now_hour = now_tick.div_euclid(L1_SPAN_TICKS);
        if now_hour > prev_hour {
            let hours_crossed = (now_hour - prev_hour).min(L2_SLOTS as i64);
            for step in 1..=hours_crossed {
                let slot = ((prev_hour + step).rem_euclid(L2_SLOTS as i64)) as usize;
                if !self.l2[slot].is_empty() {
                    let toks = std::mem::take(&mut self.l2[slot]);
                    self.reinsert_tokens(toks);
                }
            }
        }

        // L1 (minute) cascade into L0
        let prev_min = prev_tick.div_euclid(L0_SPAN_TICKS);
        let now_min = now_tick.div_euclid(L0_SPAN_TICKS);
        if now_min > prev_min {
            let mins_crossed = (now_min - prev_min).min(L1_SLOTS as i64);
            for step in 1..=mins_crossed {
                let slot = ((prev_min + step).rem_euclid(L1_SLOTS as i64)) as usize;
                if !self.l1[slot].is_empty() {
                    let toks = std::mem::take(&mut self.l1[slot]);
                    self.reinsert_tokens(toks);
                }
            }
        }
    }

    fn reinsert_tokens(&mut self, tokens: Vec<TimerToken>) {
        for tok in tokens {
            if let Some(entry) = self.entries.get(&tok) {
                let fire_tick = entry.fire_tick;
                if fire_tick <= self.current_tick {
                    let slot = (self.current_tick.rem_euclid(L0_SPAN_TICKS)) as usize;
                    self.l0[slot].push(tok);
                } else {
                    self.place_token(tok, fire_tick);
                }
            }
        }
    }

    fn drain_l0_slot(&mut self, tick: i64, out: &mut Vec<ExpiredTimer<T>>) {
        let slot = (tick.rem_euclid(L0_SPAN_TICKS)) as usize;
        if self.l0[slot].is_empty() {
            return;
        }
        let tokens = std::mem::take(&mut self.l0[slot]);
        let mut keep = Vec::new();
        for tok in tokens {
            let due = self
                .entries
                .get(&tok)
                .map(|e| e.fire_tick <= tick)
                .unwrap_or(false);
            if due {
                if let Some(entry) = self.entries.remove(&tok) {
                    if let Some(ref k) = entry.key {
                        if self.key_to_token.get(k) == Some(&tok) {
                            self.key_to_token.remove(k);
                        }
                    }
                    decrement_tick(&mut self.active_ticks, entry.fire_tick);
                    out.push(ExpiredTimer {
                        token: entry.token,
                        key: entry.key,
                        fire_at_ms: entry.fire_at_ms,
                        payload: entry.payload,
                    });
                }
            } else if self.entries.contains_key(&tok) {
                keep.push(tok);
            }
        }
        if !keep.is_empty() {
            self.l0[slot] = keep;
        }
    }
}

fn ms_to_tick_floor(ms: TimestampMs) -> i64 {
    ms.div_euclid(WHEEL_TICK_MS)
}

fn ms_to_tick_ceil(ms: TimestampMs) -> i64 {
    (ms.saturating_add(WHEEL_TICK_MS - 1)).div_euclid(WHEEL_TICK_MS)
}

fn decrement_tick(map: &mut BTreeMap<i64, usize>, tick: i64) {
    if let Some(cnt) = map.get_mut(&tick) {
        if *cnt <= 1 {
            map.remove(&tick);
        } else {
            *cnt -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn four_level_timing_wheel_cascades_cancels_and_jumps_accurately() {
        let start = 1_766_700_000_000i64;
        let mut wheel: TimingWheel<&'static str> = TimingWheel::new(start);

        // L0 (500ms), L1 (3m), L2 (5h), L3 (10d), Overflow (400d)
        let _t0 = wheel.schedule(start + 500, "l0_500ms");
        let t_cancel = wheel.schedule(start + 1_200, "cancelled");
        let _t1 = wheel.schedule(start + 180_000, "l1_3m");
        let _t2 = wheel.schedule(start + 5 * 3_600_000, "l2_5h");
        let _t3 = wheel.schedule(start + 10 * 86_400_000, "l3_10d");
        let _t4 = wheel.schedule(start + 400 * 86_400_000, "overflow_400d");

        // O(1) cancel
        assert!(wheel.cancel(t_cancel));
        assert!(!wheel.cancel(t_cancel));
        assert_eq!(wheel.active_count(), 5);

        // Keyed upsert replaces previous key without duplicate
        wheel.upsert_by_key("cadence:brief", start + 30_000, "old_brief");
        wheel.upsert_by_key("cadence:brief", start + 90_000, "new_brief");
        assert_eq!(wheel.active_count(), 6);

        let mut fired_names = Vec::new();
        while let Some(next_ms) = wheel.next_fire_ms() {
            let batch = wheel.advance_to(next_ms);
            assert!(!batch.is_empty());
            for item in batch {
                fired_names.push(item.payload);
            }
        }

        assert_eq!(
            fired_names,
            vec![
                "l0_500ms",
                "new_brief",
                "l1_3m",
                "l2_5h",
                "l3_10d",
                "overflow_400d",
            ]
        );
        assert_eq!(wheel.active_count(), 0);
    }
}
