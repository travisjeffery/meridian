use meridian_types::{
    CasHash, CasPointerStub, CompactionId, CompactionNode, RecallCasMode, RecallCasRequest,
    RecallCasResponse, ThreadId, TimestampMs, TurnId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

pub const DEFAULT_PROTECT_RECENT_TURNS: usize = 6;
pub const DEFAULT_PROTECT_RECENT_TOKENS: u64 = 15_000;

/// Input unit representing a single historical turn/message or tool payload eligible for lossless compaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactableTurnItem {
    pub turn_id: TurnId,
    pub stream_seq: u64,
    pub role: String,
    pub source_label: String,
    pub content: String,
    pub cas_hash: CasHash,
}

impl CompactableTurnItem {
    pub fn estimated_tokens(&self) -> u64 {
        estimate_tokens_str(&self.content) + 12
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionPolicy {
    pub tier2_budget_tokens: u64,
    pub trigger_ratio_bps: u16,
    pub target_ratio_bps: u16,
    pub protect_recent_turns: usize,
    pub protect_recent_tokens: u64,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        // Default 60% of 200k effective window = 120k Tier-2 budget;
        // trigger at 75% (90k) -> compact down toward 35% (42k).
        Self {
            tier2_budget_tokens: 120_000,
            trigger_ratio_bps: 7_500,
            target_ratio_bps: 3_500,
            protect_recent_turns: DEFAULT_PROTECT_RECENT_TURNS,
            protect_recent_tokens: DEFAULT_PROTECT_RECENT_TOKENS,
        }
    }
}

impl CompactionPolicy {
    pub fn trigger_threshold_tokens(&self) -> u64 {
        self.tier2_budget_tokens
            .saturating_mul(self.trigger_ratio_bps as u64)
            / 10_000
    }

    pub fn target_low_water_tokens(&self) -> u64 {
        self.tier2_budget_tokens
            .saturating_mul(self.target_ratio_bps as u64)
            / 10_000
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedCompaction {
    pub node: CompactionNode,
    pub cas_blob_bytes: Vec<u8>,
    pub compacted_turn_count: usize,
    pub kept_items_start_index: usize,
}

/// Conservative deterministic token estimator (~4 chars per token).
pub fn estimate_tokens_str(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    ((text.len() as u64) + 3) / 4
}

/// Plans lossless context compaction (docs/DESIGN.md §8.2):
/// - Triggers when `total_tier2_tokens >= 0.75 * tier2_budget` (or `force == true`).
/// - Protects the most recent `K = 6` turns (or `15,000` tokens) plus any turn referenced
///   by an active `PendingReview` Outbox Intent (`protected_turn_ids`).
/// - Folds the oldest contiguous eligible span into a `CompactionNode` with exact verbatim
///   `CasPointerStub`s so the model can recall any detail via `meridian.recall_cas`.
#[allow(clippy::too_many_arguments)]
pub fn plan_compaction(
    thread_id: ThreadId,
    compaction_id: CompactionId,
    parent_compaction: Option<&CompactionNode>,
    items: &[CompactableTurnItem],
    protected_turn_ids: &HashSet<TurnId>,
    policy: &CompactionPolicy,
    force: bool,
    now_ms: TimestampMs,
) -> Option<PlannedCompaction> {
    if items.is_empty() {
        return None;
    }

    let parent_tokens = parent_compaction
        .map(|p| estimate_tokens_str(&p.summary_text))
        .unwrap_or(0);
    let items_tokens: u64 = items.iter().map(|i| i.estimated_tokens()).sum();
    let total_tokens = parent_tokens.saturating_add(items_tokens);

    if !force && total_tokens < policy.trigger_threshold_tokens() {
        return None;
    }

    // Determine the tail boundary protected from compaction:
    // Keep at least `protect_recent_turns` distinct turns OR `protect_recent_tokens`.
    let mut protected_tail_start = items.len();
    let mut tail_turns: HashSet<TurnId> = HashSet::new();
    let mut tail_tokens = 0u64;
    for (idx, item) in items.iter().enumerate().rev() {
        let need_more_turns = tail_turns.len() < policy.protect_recent_turns;
        let need_more_tokens = !force && tail_tokens < policy.protect_recent_tokens;
        if need_more_turns || need_more_tokens {
            tail_turns.insert(item.turn_id);
            tail_tokens = tail_tokens.saturating_add(item.estimated_tokens());
            protected_tail_start = idx;
        } else {
            break;
        }
    }

    if protected_tail_start == 0 {
        // When explicitly forced on a short thread with >= 2 items, compact the oldest half
        if force && items.len() >= 2 {
            protected_tail_start = items.len() / 2;
        } else {
            return None;
        }
    }

    // Stop before any item belonging to a turn referenced by a pending approval!
    let mut eligible_end = 0usize;
    for (idx, item) in items.iter().enumerate().take(protected_tail_start) {
        if protected_turn_ids.contains(&item.turn_id) {
            break;
        }
        eligible_end = idx + 1;
    }
    if eligible_end == 0 {
        return None;
    }

    // Target shrinking Tier-2 toward low-water mark (~40%+ reduction) so compaction fires infrequently
    let target_reclaim = total_tokens
        .saturating_sub(policy.target_low_water_tokens())
        .max(items_tokens * 40 / 100);
    let mut span_end_idx = 0usize;
    let mut reclaimed = 0u64;
    for (idx, item) in items.iter().enumerate().take(eligible_end) {
        reclaimed = reclaimed.saturating_add(item.estimated_tokens());
        span_end_idx = idx + 1;
        if !force && reclaimed >= target_reclaim && span_end_idx >= 2 {
            break;
        }
    }
    if force {
        span_end_idx = eligible_end;
    }
    if span_end_idx == 0 {
        return None;
    }

    let span = &items[..span_end_idx];
    let span_start_seq = parent_compaction
        .map(|p| p.span_start_seq.min(span[0].stream_seq))
        .unwrap_or(span[0].stream_seq);
    let span_end_seq = span.last().unwrap().stream_seq;

    let mut pointer_stubs = Vec::new();
    let mut seen_stub_keys: HashSet<(CasHash, u64)> = HashSet::new();
    // Carry forward prior compaction pointers so compaction chains remain 100% lossless!
    if let Some(prev) = parent_compaction {
        for stub in &prev.pointer_stubs {
            if seen_stub_keys.insert((stub.cas_hash, stub.turn_seq)) {
                pointer_stubs.push(stub.clone());
            }
        }
    }

    let mut distinct_turns = HashSet::new();
    for item in span {
        distinct_turns.insert(item.turn_id);
        let short_summary = compact_snippet(&item.content, 110);
        let stub = CasPointerStub {
            cas_hash: item.cas_hash,
            turn_seq: item.stream_seq,
            source_label: item.source_label.clone(),
            bytes: item.content.len() as u64,
            summary: short_summary,
        };
        if seen_stub_keys.insert((stub.cas_hash, stub.turn_seq)) {
            pointer_stubs.push(stub);
        }
    }

    let mut narrative = String::new();
    narrative.push_str(&format!(
        "Lossless Compaction Summary (seq {span_start_seq}..={span_end_seq}):\n"
    ));
    if let Some(prev) = parent_compaction {
        let prev_head = prev
            .summary_text
            .lines()
            .filter(|l| {
                !l.starts_with("[cas:b3_")
                    && !l.starts_with("Key points & verbatim recall pointers")
                    && !l.starts_with("Prior context:")
            })
            .take(6)
            .collect::<Vec<_>>()
            .join("\n");
        if !prev_head.is_empty() {
            narrative.push_str("Prior context:\n");
            narrative.push_str(&prev_head);
            narrative.push('\n');
        }
    }

    narrative.push_str(
        "Key points & verbatim recall pointers (use meridian.recall_cas for full text):\n",
    );
    for stub in &pointer_stubs {
        narrative.push_str(&stub.render_stub_line());
        narrative.push('\n');
    }

    let tokens_before =
        parent_tokens.saturating_add(span.iter().map(|i| i.estimated_tokens()).sum::<u64>());
    let tokens_after = estimate_tokens_str(&narrative);

    #[derive(Serialize)]
    struct CompactionCasPayload<'a> {
        compaction_id: CompactionId,
        thread_id: ThreadId,
        parent_compaction_id: Option<CompactionId>,
        span_start_seq: u64,
        span_end_seq: u64,
        summary_text: &'a str,
        pointer_stubs: &'a [CasPointerStub],
        tokens_before: u64,
        tokens_after: u64,
        created_at_ms: TimestampMs,
    }

    let cas_blob_bytes = serde_json::to_vec(&CompactionCasPayload {
        compaction_id,
        thread_id,
        parent_compaction_id: parent_compaction.map(|p| p.compaction_id),
        span_start_seq,
        span_end_seq,
        summary_text: &narrative,
        pointer_stubs: &pointer_stubs,
        tokens_before,
        tokens_after,
        created_at_ms: now_ms,
    })
    .expect("compaction payload serialization cannot fail");

    let summary_cas_hash = CasHash::from_bytes(&cas_blob_bytes);

    let node = CompactionNode {
        compaction_id,
        thread_id,
        parent_compaction_id: parent_compaction.map(|p| p.compaction_id),
        span_start_seq,
        span_end_seq,
        summary_cas_hash,
        summary_text: narrative,
        pointer_stubs,
        tokens_before,
        tokens_after,
        created_at_ms: now_ms,
    };

    Some(PlannedCompaction {
        node,
        cas_blob_bytes,
        compacted_turn_count: distinct_turns.len(),
        kept_items_start_index: span_end_idx,
    })
}

fn compact_snippet(raw: &str, max_chars: usize) -> String {
    let collapsed: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let chars: Vec<char> = collapsed.chars().collect();
    if chars.len() <= max_chars {
        collapsed
    } else {
        let mut out: String = chars[..max_chars.saturating_sub(1)].iter().collect();
        out.push('…');
        out
    }
}

/// Normalizes a CAS hash input (`b3_<prefix>`, `cas:b3_<prefix>`, or raw hex) into a lowercase hex prefix.
pub fn normalize_cas_hash_query(raw: &str) -> Result<String, String> {
    let mut s = raw.trim().to_ascii_lowercase();
    if let Some(rest) = s.strip_prefix("cas:") {
        s = rest.to_string();
    }
    if let Some(rest) = s.strip_prefix("b3_") {
        s = rest.to_string();
    }
    if let Some(rest) = s.strip_prefix("b3:") {
        s = rest.to_string();
    }
    if s.len() < 8 || s.len() > 64 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!(
            "invalid CAS hash '{raw}': expected 8..=64 hex characters (optionally prefixed with b3_)"
        ));
    }
    Ok(s)
}

/// Pure `R0_Pure` implementation of `meridian.recall_cas(hash, mode, query, offset, max_bytes)` (docs/DESIGN.md §8.2).
pub fn execute_recall_cas(
    cas_bytes: &[u8],
    resolved_hash: CasHash,
    media_type: Option<String>,
    req: &RecallCasRequest,
) -> Result<RecallCasResponse, String> {
    let total_bytes = cas_bytes.len();
    let max_bytes = req.max_bytes.clamp(64, 65_536);
    let text = String::from_utf8_lossy(cas_bytes);

    match req.mode {
        RecallCasMode::Head => {
            let (slice, truncated) = utf8_truncate(&text, max_bytes);
            Ok(RecallCasResponse {
                resolved_hash,
                media_type,
                mode: RecallCasMode::Head,
                total_bytes,
                truncated,
                content: slice.to_string(),
            })
        }

        RecallCasMode::Range => {
            let start = floor_char_boundary(&text, req.offset.min(text.len()));
            let rest = &text[start..];
            let (slice, mut truncated) = utf8_truncate(rest, max_bytes);
            if start + slice.len() < text.len() {
                truncated = true;
            }
            Ok(RecallCasResponse {
                resolved_hash,
                media_type,
                mode: RecallCasMode::Range,
                total_bytes,
                truncated,
                content: slice.to_string(),
            })
        }

        RecallCasMode::Grep => {
            let needle = req
                .query
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "grep mode requires a non-empty 'query' parameter".to_string())?;
            let needle_lower = needle.to_ascii_lowercase();
            let mut matched = String::new();
            let mut truncated = false;

            for (idx, line) in text.lines().enumerate() {
                if line.to_ascii_lowercase().contains(&needle_lower) {
                    let formatted = format!("L{}: {}\n", idx + 1, line);
                    if matched.len() + formatted.len() > max_bytes {
                        truncated = true;
                        break;
                    }
                    matched.push_str(&formatted);
                }
            }
            Ok(RecallCasResponse {
                resolved_hash,
                media_type,
                mode: RecallCasMode::Grep,
                total_bytes,
                truncated,
                content: matched,
            })
        }

        RecallCasMode::Jq => {
            let expr = req
                .query
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(".");
            let root: Value = serde_json::from_slice(cas_bytes)
                .map_err(|e| format!("jq mode requires valid JSON CAS blob: {e}"))?;
            let results = eval_jq_path(&root, expr)?;
            let rendered = if results.len() == 1 {
                serde_json::to_string_pretty(&results[0]).unwrap_or_default()
            } else {
                serde_json::to_string_pretty(&Value::Array(results)).unwrap_or_default()
            };
            let (slice, truncated) = utf8_truncate(&rendered, max_bytes);
            Ok(RecallCasResponse {
                resolved_hash,
                media_type,
                mode: RecallCasMode::Jq,
                total_bytes,
                truncated,
                content: slice.to_string(),
            })
        }
    }
}

fn eval_jq_path(root: &Value, expr: &str) -> Result<Vec<Value>, String> {
    let trimmed = expr.trim();
    if trimmed == "." {
        return Ok(vec![root.clone()]);
    }
    let path = trimmed.strip_prefix('.').unwrap_or(trimmed);
    let mut current = vec![root.clone()];

    for raw_seg in path.split('.') {
        if raw_seg.is_empty() {
            continue;
        }
        let mut next = Vec::new();
        // Handle `field[0]`, `field[]`, `field[*]`, or bare `[0]`
        let (field_name, bracket_part) = match raw_seg.find('[') {
            Some(pos) => (&raw_seg[..pos], Some(&raw_seg[pos..])),
            None => (raw_seg, None),
        };

        for val in &current {
            let base = if !field_name.is_empty() {
                match val.get(field_name) {
                    Some(v) => v,
                    None => continue,
                }
            } else {
                val
            };

            if let Some(br) = bracket_part {
                let inner = br.trim_start_matches('[').trim_end_matches(']').trim();
                if inner.is_empty() || inner == "*" {
                    if let Some(arr) = base.as_array() {
                        next.extend(arr.iter().cloned());
                    }
                } else if let Ok(idx) = inner.parse::<usize>() {
                    if let Some(arr) = base.as_array() {
                        if let Some(elem) = arr.get(idx) {
                            next.push(elem.clone());
                        }
                    }
                } else {
                    return Err(format!("unsupported jq index expression: '{br}'"));
                }
            } else {
                next.push(base.clone());
            }
        }
        current = next;
    }

    Ok(current)
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn utf8_truncate(s: &str, max_bytes: usize) -> (&str, bool) {
    if s.len() <= max_bytes {
        (s, false)
    } else {
        let cut = floor_char_boundary(s, max_bytes);
        (&s[..cut], true)
    }
}
