use meridian_kernel::{Kernel, KernelState};
use meridian_storage::Storage;
use meridian_types::{
    CasHash, EventEnvelope, EventPayload, ThreadId, TimestampMs, TurnId, TurnState,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::str::FromStr;
use thiserror::Error;

pub const REPLAY_TAPE_FORMAT_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("storage error: {0}")]
    Storage(#[from] meridian_storage::StorageError),
    #[error("kernel error: {0}")]
    Kernel(#[from] meridian_kernel::KernelError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("replay target not found: {0}")]
    NotFound(String),
    #[error("replay mismatch: {0}")]
    Mismatch(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedCasBlob {
    pub blake3_hex: String,
    pub media_type: String,
    pub content_utf8: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedToolTapeEntry {
    pub call_id: String,
    pub server: String,
    pub tool: String,
    pub args_json: String,
    pub output_preview: Option<String>,
    pub output_cas_hash: Option<String>,
    pub state: String,
}

/// Self-contained deterministic offline replay tape exported from SQLite + CAS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayTape {
    pub format_version: u32,
    pub exported_at_ms: TimestampMs,
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub recorded_final_state: TurnState,
    pub recorded_prefix_hash_t0: Option<String>,
    pub recorded_prefix_hash_t1: Option<String>,
    pub recorded_prefix_hash_t2: Option<String>,
    pub recorded_canonical_hash: String,
    pub events: Vec<EventEnvelope>,
    pub recorded_tools: Vec<RecordedToolTapeEntry>,
    pub cas_blobs: Vec<RecordedCasBlob>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayRerunReport {
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub events_replayed: usize,
    pub live_mcp_calls: usize,
    pub recorded_tool_calls: usize,
    pub cas_blobs_verified: usize,
    pub final_turn_state: TurnState,
    pub prefix_hashes_match: bool,
    pub canonical_hash_match: bool,
    pub projection_hash_match: bool,
    pub replayed_canonical_hash: String,
    pub replayed_projection_hash: String,
    pub reproducible: bool,
}

/// Extracts a self-contained deterministic `ReplayTape` for a given `turn_id` (or `"latest"`
/// or `thread_id`) from local SQLite + CAS storage.
pub fn export_turn_tape(
    storage: &Storage,
    selector: &str,
    now_ms: TimestampMs,
) -> Result<ReplayTape, ReplayError> {
    let all_events = storage.load_all_events()?;
    let mut state = KernelState::with_defaults(0);
    for ev in &all_events {
        Kernel::apply_event(&mut state, ev)?;
    }

    let target_turn_id = resolve_turn_selector(&state, selector)?;
    let turn = state
        .turns
        .get(&target_turn_id)
        .ok_or_else(|| ReplayError::NotFound(selector.to_string()))?;
    let thread_id = turn.thread_id;

    // Include all thread events up to the last event belonging to `target_turn_id`
    // (or all events for the thread if none tagged specifically).
    let mut last_seq_for_turn = 0u64;
    for ev in &all_events {
        if ev.thread_id == Some(thread_id) {
            let matches_turn = match &ev.payload {
                EventPayload::UserMessageReceived { turn_id, .. }
                | EventPayload::TurnStateChanged { turn_id, .. }
                | EventPayload::TurnBackgrounded { turn_id, .. }
                | EventPayload::TurnProcessLinked { turn_id, .. }
                | EventPayload::SystemNoticeRecorded { turn_id, .. }
                | EventPayload::SteeringInjected { turn_id, .. }
                | EventPayload::ContextCompiled { turn_id, .. }
                | EventPayload::AssistantMessageCompleted { turn_id, .. }
                | EventPayload::LlmStepCompleted { turn_id, .. }
                | EventPayload::ToolCallRequested { turn_id, .. }
                | EventPayload::ToolCallTransition { turn_id, .. } => *turn_id == target_turn_id,
                EventPayload::ArtifactPublished { turn_id, .. }
                | EventPayload::OutboxIntentStaged { turn_id, .. } => {
                    *turn_id == Some(target_turn_id)
                }
                _ => false,
            };
            if matches_turn {
                last_seq_for_turn = last_seq_for_turn.max(ev.global_seq);
            }
        }
    }

    let tape_events: Vec<EventEnvelope> = all_events
        .into_iter()
        .filter(|e| {
            e.thread_id == Some(thread_id)
                && (last_seq_for_turn == 0 || e.global_seq <= last_seq_for_turn)
        })
        .collect();
    if tape_events.is_empty() {
        return Err(ReplayError::NotFound(format!(
            "no events found for turn {target_turn_id}"
        )));
    }

    // Recompute exact canonical hash for the exported event subset
    let mut sub_state = KernelState::with_defaults(0);
    for ev in &tape_events {
        Kernel::apply_event(&mut sub_state, ev)?;
    }
    let sub_turn = sub_state
        .turns
        .get(&target_turn_id)
        .ok_or_else(|| ReplayError::NotFound(target_turn_id.to_string()))?;

    // Gather all recorded tool calls on this turn and every referenced CAS blob
    let mut cas_hashes: BTreeMap<String, CasHash> = BTreeMap::new();
    for ev in &tape_events {
        collect_event_cas_hashes(&ev.payload, &mut cas_hashes);
    }

    let mut cas_blobs = Vec::new();
    for (hex, hash) in cas_hashes {
        if let Ok((bytes, mt)) = storage.get_cas_blob(&hash) {
            cas_blobs.push(RecordedCasBlob {
                blake3_hex: hex,
                media_type: mt.unwrap_or_else(|| "application/octet-stream".to_string()),
                content_utf8: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
    }

    let recorded_tools: Vec<RecordedToolTapeEntry> = sub_state
        .tool_calls
        .values()
        .filter(|tc| tc.turn_id == target_turn_id)
        .map(|tc| RecordedToolTapeEntry {
            call_id: tc.call_id.to_string(),
            server: tc.server.clone(),
            tool: tc.tool_name.clone(),
            args_json: tc.args_json.clone(),
            output_preview: tc.output_preview.clone(),
            output_cas_hash: tc.output_cas_hash.map(|h| h.to_hex()),
            state: tc.state.as_str().to_string(),
        })
        .collect();

    Ok(ReplayTape {
        format_version: REPLAY_TAPE_FORMAT_VERSION,
        exported_at_ms: now_ms,
        thread_id,
        turn_id: target_turn_id,
        recorded_final_state: sub_turn.state,
        recorded_prefix_hash_t0: sub_turn.prefix_hash_t0.map(|h| h.to_hex()),
        recorded_prefix_hash_t1: sub_turn.prefix_hash_t1.map(|h| h.to_hex()),
        recorded_prefix_hash_t2: sub_turn.prefix_hash_t2.map(|h| h.to_hex()),
        recorded_canonical_hash: sub_state.canonical_hash().to_hex(),
        events: tape_events,
        recorded_tools,
        cas_blobs,
    })
}

/// Replays a `ReplayTape` 100% offline with ZERO live MCP or LLM calls:
/// 1. Hydrates an isolated in-memory `Storage` + `CasStore` with the tape's recorded CAS blobs
///    (verifying BLAKE3 digest of every single recorded blob!).
/// 2. Replays every event deterministically into a fresh `KernelState`.
/// 3. Commits events to the isolated SQLite DB, runs `rebuild_projections()`, and verifies
///    projection hash bit-equivalence (`INV-6`).
/// 4. Asserts exact match on Merkle prefix hashes (`t0/t1/t2`), `TurnState`, and `canonical_hash`.
pub fn rerun_tape_offline(tape: &ReplayTape) -> Result<ReplayRerunReport, ReplayError> {
    if tape.format_version != REPLAY_TAPE_FORMAT_VERSION {
        return Err(ReplayError::Mismatch(format!(
            "unsupported tape format version {}",
            tape.format_version
        )));
    }

    let tmp = tempfile::tempdir()?;
    let storage = Storage::open_in_memory(tmp.path().join("cas"))?;

    // Verify and hydrate recorded CAS blobs offline
    let mut cas_blobs_verified = 0usize;
    for blob in &tape.cas_blobs {
        let computed = CasHash::from_bytes(blob.content_utf8.as_bytes());
        if computed.to_hex() != blob.blake3_hex {
            return Err(ReplayError::Mismatch(format!(
                "tape CAS blob hash mismatch: expected {}, computed {}",
                blob.blake3_hex,
                computed.to_hex()
            )));
        }
        storage.put_cas_blob(
            &blob.media_type,
            blob.content_utf8.as_bytes(),
            tape.exported_at_ms,
        )?;
        cas_blobs_verified += 1;
    }

    // Replay into fresh pure deterministic KernelState (zero live MCP calls!)
    let mut replayed = KernelState::with_defaults(0);
    for ev in &tape.events {
        Kernel::apply_event(&mut replayed, ev)?;
    }

    // Commit and verify SQLite sync projection rebuild equivalence
    storage.commit_events(&tape.events)?;
    let proj_before = storage.compute_projection_hash()?;
    storage.rebuild_projections()?;
    let proj_after = storage.compute_projection_hash()?;
    let projection_hash_match = proj_before == proj_after;

    let turn = replayed
        .turns
        .get(&tape.turn_id)
        .ok_or_else(|| ReplayError::NotFound(tape.turn_id.to_string()))?;

    let prefix_hashes_match = turn.prefix_hash_t0.map(|h| h.to_hex())
        == tape.recorded_prefix_hash_t0
        && turn.prefix_hash_t1.map(|h| h.to_hex()) == tape.recorded_prefix_hash_t1
        && turn.prefix_hash_t2.map(|h| h.to_hex()) == tape.recorded_prefix_hash_t2;

    let replayed_canonical_hash = replayed.canonical_hash().to_hex();
    let canonical_hash_match = replayed_canonical_hash == tape.recorded_canonical_hash;
    let state_match = turn.state == tape.recorded_final_state;

    let reproducible =
        prefix_hashes_match && canonical_hash_match && projection_hash_match && state_match;

    Ok(ReplayRerunReport {
        thread_id: tape.thread_id,
        turn_id: tape.turn_id,
        events_replayed: tape.events.len(),
        live_mcp_calls: 0,
        recorded_tool_calls: tape.recorded_tools.len(),
        cas_blobs_verified,
        final_turn_state: turn.state,
        prefix_hashes_match,
        canonical_hash_match,
        projection_hash_match,
        replayed_canonical_hash,
        replayed_projection_hash: proj_after.to_hex(),
        reproducible,
    })
}

fn resolve_turn_selector(state: &KernelState, selector: &str) -> Result<TurnId, ReplayError> {
    let trimmed = selector.trim();
    if trimmed.eq_ignore_ascii_case("latest") || trimmed.is_empty() {
        return state
            .turns
            .values()
            .max_by_key(|t| t.started_at_ms)
            .map(|t| t.turn_id)
            .ok_or_else(|| ReplayError::NotFound("no turns in database".into()));
    }
    if let Ok(tid) = TurnId::from_str(trimmed) {
        if state.turns.contains_key(&tid) {
            return Ok(tid);
        }
    }
    if let Ok(th_id) = ThreadId::from_str(trimmed) {
        if let Some(turn) = state
            .turns
            .values()
            .filter(|t| t.thread_id == th_id)
            .max_by_key(|t| t.started_at_ms)
        {
            return Ok(turn.turn_id);
        }
    }
    Err(ReplayError::NotFound(trimmed.to_string()))
}

fn collect_event_cas_hashes(payload: &EventPayload, out: &mut BTreeMap<String, CasHash>) {
    let mut add = |h: CasHash| {
        out.insert(h.to_hex(), h);
    };
    match payload {
        EventPayload::ContextCompiled {
            prompt_cas_hash, ..
        } => add(*prompt_cas_hash),
        EventPayload::LlmStepCompleted {
            response_cas_hash, ..
        } => add(*response_cas_hash),
        EventPayload::AssistantMessageCompleted {
            content_cas_hash: Some(h),
            ..
        } => add(*h),
        EventPayload::ToolCallTransition {
            output_cas_hash: Some(h),
            ..
        } => add(*h),
        EventPayload::ContextCompacted {
            compaction_cas_hash,
            ..
        } => add(*compaction_cas_hash),
        EventPayload::ArtifactPublished { cas_hash, .. } => add(*cas_hash),
        EventPayload::OutboxIntentStaged {
            payload_cas_hash,
            preview_card_cas_hash,
            ..
        } => {
            add(*payload_cas_hash);
            add(*preview_card_cas_hash);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_kernel::{KernelInput, TurnContextBundle};
    use meridian_types::{BudgetEnvelope, CapabilityClass, HarnessKind, ModelTier};

    #[test]
    fn offline_replay_tape_export_and_rerun_reproduces_turn_with_zero_live_mcp() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = Storage::open(tmp.path()).unwrap();
        let mut state = KernelState::with_defaults(42);

        let o1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Replay Test".into(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        storage.commit_events(&o1.events).unwrap();
        let thread_id = o1.events[0].thread_id.unwrap();

        let o2 = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Check pods".into(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "cli".into(),
                harness_override: None,
                context: TurnContextBundle::default(),
            },
            2_000,
        )
        .unwrap();
        for eff in &o2.effects {
            if let meridian_kernel::Effect::PersistCasBlob {
                media_type, bytes, ..
            } = eff
            {
                storage.put_cas_blob(media_type, bytes, 2_000).unwrap();
            }
        }
        storage.commit_events(&o2.events).unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();

        let o3 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "kubernetes".into(),
                tool: "pods_list".into(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: "{}".into(),
            },
            2_200,
        )
        .unwrap();
        storage.commit_events(&o3.events).unwrap();
        let call_id = state.tool_calls.keys().next().copied().unwrap();

        let tool_meta = storage
            .put_cas_blob("text/plain", b"auth-proxy-7f9b8c Running", 2_500)
            .unwrap();
        let o4 = Kernel::step(
            &mut state,
            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview: "auth-proxy-7f9b8c Running".into(),
                output_cas_hash: Some(tool_meta.hash),
                continue_turn: false,
            },
            2_500,
        )
        .unwrap();
        storage.commit_events(&o4.events).unwrap();

        let resp_meta = storage
            .put_cas_blob("text/markdown", b"All pods healthy.", 2_800)
            .unwrap();
        let o5 = Kernel::step(
            &mut state,
            KernelInput::LlmStepFinished {
                thread_id,
                turn_id,
                harness: HarnessKind::Mock,
                model: "mock-v1".into(),
                response_text: "All pods healthy.".into(),
                response_cas_hash: resp_meta.hash,
                input_tokens: 400,
                cached_input_tokens: 300,
                output_tokens: 20,
                cost_microdollars: 1_000,
                needs_continuation: false,
            },
            2_800,
        )
        .unwrap();
        storage.commit_events(&o5.events).unwrap();

        let tape = export_turn_tape(&storage, &turn_id.to_string(), 3_000).unwrap();
        let report = rerun_tape_offline(&tape).unwrap();
        assert!(report.reproducible);
        assert_eq!(report.live_mcp_calls, 0);
        assert_eq!(report.recorded_tool_calls, 1);
        assert!(report.prefix_hashes_match);
        assert!(report.canonical_hash_match);
        assert!(report.projection_hash_match);
        assert_eq!(report.final_turn_state, TurnState::Completed);
    }
}
