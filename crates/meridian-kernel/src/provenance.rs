use meridian_types::{
    ApprovalState, CasPointerStub, EventActor, EventEnvelope, EventId, EventPayload, OutboxState,
    ProvenanceArtifactRef, ProvenanceCompactionRef, ProvenanceEdge, ProvenanceEventNode,
    ProvenanceMcpEvidence, ProvenanceMemoryClaim, ProvenanceOutboxRecord, ProvenanceSlice,
    ToolState, TurnId,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

pub const DEFAULT_PROVENANCE_MAX_HOPS: u32 = 64;

/// Pure Sans-IO causal backward-slice algorithm (docs/DESIGN.md §5.1).
///
/// Starting from `origin_event_id`, performs reverse BFS over `causal_parents`
/// up to `max_hops` (default 64), stopping ancestor expansion once a `RootTrigger`
/// event (`UserMessageReceived`, `CadenceFired`, or `SentinelEvaluated`) is reached.
/// Also enriches the slice with trace-scoped evidence (compactions, memory claims,
/// MCP tool outputs, approvals/outbox records, and artifacts) strictly preceding or
/// equal to the origin event in causal order.
pub fn compute_provenance_slice(
    target_id: impl Into<String>,
    target_kind: impl Into<String>,
    origin_event_id: EventId,
    events: &[EventEnvelope],
    max_hops: u32,
) -> Option<ProvenanceSlice> {
    let by_id: HashMap<EventId, &EventEnvelope> = events.iter().map(|e| (e.event_id, e)).collect();
    let origin = *by_id.get(&origin_event_id)?;

    let mut visited_hops: HashMap<EventId, u32> = HashMap::new();
    let mut queue: VecDeque<(EventId, u32)> = VecDeque::new();
    let mut edges: Vec<ProvenanceEdge> = Vec::new();
    let mut edge_seen: HashSet<(EventId, EventId)> = HashSet::new();
    let mut truncated = false;

    visited_hops.insert(origin.event_id, 0);
    queue.push_back((origin.event_id, 0));

    while let Some((cur_id, hops)) = queue.pop_front() {
        let Some(ev) = by_id.get(&cur_id) else {
            continue;
        };

        // Stop expanding past root triggers (except if the origin itself is a root trigger,
        // we still include it without traversing past it).
        if hops > 0 && is_root_trigger(&ev.payload) {
            continue;
        }

        if hops >= max_hops {
            if !ev.causal_parents.is_empty() {
                truncated = true;
            }
            continue;
        }

        for parent_id in &ev.causal_parents {
            if let Some(parent_ev) = by_id.get(parent_id) {
                // Enforce strict causal direction invariant (parent.global_seq < child.global_seq)
                if parent_ev.global_seq >= ev.global_seq {
                    continue;
                }
                if edge_seen.insert((*parent_id, cur_id)) {
                    edges.push(ProvenanceEdge {
                        parent_event_id: *parent_id,
                        child_event_id: cur_id,
                    });
                }
                if !visited_hops.contains_key(parent_id) {
                    visited_hops.insert(*parent_id, hops + 1);
                    queue.push_back((*parent_id, hops + 1));
                }
            }
        }
    }

    // Also include same-trace evidence events at or before `origin.global_seq` (e.g. parallel
    // worker tool calls, memory lookups, compactions, or approval transitions on the same turn)
    // when they belong to the exact same `trace_id` and weren't linearly chained as parents.
    for ev in events {
        if ev.trace_id == origin.trace_id
            && ev.global_seq <= origin.global_seq
            && !visited_hops.contains_key(&ev.event_id)
        {
            visited_hops.insert(ev.event_id, 1);
            for parent_id in &ev.causal_parents {
                if visited_hops.contains_key(parent_id)
                    && edge_seen.insert((*parent_id, ev.event_id))
                {
                    edges.push(ProvenanceEdge {
                        parent_event_id: *parent_id,
                        child_event_id: ev.event_id,
                    });
                }
            }
        }
    }

    // Sort visited events chronologically by `global_seq`
    let mut ordered: Vec<(&EventEnvelope, u32)> = visited_hops
        .iter()
        .filter_map(|(id, hops)| by_id.get(id).map(|ev| (*ev, *hops)))
        .collect();
    ordered.sort_by_key(|(ev, _)| ev.global_seq);

    let mut timeline = Vec::with_capacity(ordered.len());
    let mut root_triggers = Vec::new();
    let mut mcp_evidence = Vec::new();
    let mut memory_claims = Vec::new();
    let mut compaction_pointers = Vec::new();
    let mut outbox_map: BTreeMap<String, ProvenanceOutboxRecord> = BTreeMap::new();
    let mut artifacts = Vec::new();
    let mut resolved_turn_id: Option<TurnId> = extract_turn_id(&origin.payload);

    for (ev, hops) in ordered {
        if resolved_turn_id.is_none() {
            resolved_turn_id = extract_turn_id(&ev.payload);
        }
        let node = build_provenance_node(ev, hops);
        if is_root_trigger(&ev.payload) {
            root_triggers.push(node.clone());
        }

        match &ev.payload {
            EventPayload::ToolCallTransition {
                call_id,
                server,
                tool,
                cap,
                to,
                output_preview,
                output_cas_hash,
                ..
            } if *to == ToolState::Succeeded || output_cas_hash.is_some() => {
                mcp_evidence.push(ProvenanceMcpEvidence {
                    event_id: ev.event_id,
                    call_id: *call_id,
                    server: server.clone(),
                    tool: tool.clone(),
                    capability_class: *cap,
                    output_cas_hash: *output_cas_hash,
                    output_preview: output_preview.clone(),
                    occurred_at_ms: ev.occurred_at_ms,
                });
            }
            EventPayload::MemoryClaimRecorded {
                claim_id,
                entity_name,
                predicate,
                content_text,
                source_kind,
                ..
            } => {
                memory_claims.push(ProvenanceMemoryClaim {
                    event_id: ev.event_id,
                    claim_id: *claim_id,
                    entity_name: entity_name.clone(),
                    predicate: predicate.clone(),
                    content_text: content_text.clone(),
                    source_kind: source_kind.as_proposal_db_str().to_string(),
                    occurred_at_ms: ev.occurred_at_ms,
                });
            }
            EventPayload::ContextCompacted {
                compaction_id,
                span_start_seq,
                span_end_seq,
                compaction_cas_hash,
                pointer_stubs_json,
                tokens_before,
                tokens_after,
                ..
            } => {
                let stubs: Vec<CasPointerStub> =
                    serde_json::from_str(pointer_stubs_json).unwrap_or_default();
                compaction_pointers.push(ProvenanceCompactionRef {
                    event_id: ev.event_id,
                    compaction_id: *compaction_id,
                    span_start_seq: *span_start_seq,
                    span_end_seq: *span_end_seq,
                    summary_cas_hash: *compaction_cas_hash,
                    tokens_before: *tokens_before,
                    tokens_after: *tokens_after,
                    pointer_count: stubs.len(),
                    occurred_at_ms: ev.occurred_at_ms,
                });
            }
            EventPayload::OutboxIntentStaged {
                intent_id,
                server,
                tool,
                payload_cas_hash,
                ..
            } => {
                outbox_map.insert(
                    intent_id.to_string(),
                    ProvenanceOutboxRecord {
                        event_id: ev.event_id,
                        intent_id: *intent_id,
                        server: server.clone(),
                        tool_name: tool.clone(),
                        approval_state: ApprovalState::PendingReview,
                        outbox_state: OutboxState::Staged,
                        payload_blake3: *payload_cas_hash,
                        revision: 1,
                        remote_ref: None,
                        occurred_at_ms: ev.occurred_at_ms,
                    },
                );
            }
            EventPayload::ApprovalTransition {
                intent_id,
                revision,
                payload_blake3,
                to,
                ..
            } => {
                if let Some(rec) = outbox_map.get_mut(&intent_id.to_string()) {
                    rec.approval_state = *to;
                    rec.revision = *revision;
                    rec.payload_blake3 = *payload_blake3;
                }
            }
            EventPayload::OutboxTransition {
                intent_id,
                to,
                remote_ref,
                ..
            } => {
                if let Some(rec) = outbox_map.get_mut(&intent_id.to_string()) {
                    rec.outbox_state = *to;
                    if remote_ref.is_some() {
                        rec.remote_ref = remote_ref.clone();
                    }
                }
            }
            EventPayload::ArtifactPublished {
                artifact_id,
                title,
                media_type,
                card_kind,
                cas_hash,
                ..
            } => {
                artifacts.push(ProvenanceArtifactRef {
                    event_id: ev.event_id,
                    artifact_id: *artifact_id,
                    title: title.clone(),
                    media_type: media_type.clone(),
                    card_kind: card_kind.clone(),
                    cas_hash: *cas_hash,
                    occurred_at_ms: ev.occurred_at_ms,
                });
            }
            _ => {}
        }

        timeline.push(node);
    }

    // If no explicit RootTrigger event was tagged in the causal ancestry (e.g. standalone event),
    // treat the earliest node in the timeline as the effective root trigger.
    if root_triggers.is_empty() {
        if let Some(first) = timeline.first() {
            root_triggers.push(first.clone());
        }
    }

    edges.sort_by(|a, b| {
        a.parent_event_id
            .cmp(&b.parent_event_id)
            .then_with(|| a.child_event_id.cmp(&b.child_event_id))
    });

    Some(ProvenanceSlice {
        target_id: target_id.into(),
        target_kind: target_kind.into(),
        origin_event_id,
        trace_id: origin.trace_id,
        thread_id: origin.thread_id,
        turn_id: resolved_turn_id,
        root_triggers,
        timeline,
        edges,
        mcp_evidence,
        memory_claims,
        compaction_pointers,
        outbox_records: outbox_map.into_values().collect(),
        artifacts,
        max_hops,
        truncated,
    })
}

pub fn is_root_trigger(payload: &EventPayload) -> bool {
    matches!(
        payload,
        EventPayload::UserMessageReceived { .. }
            | EventPayload::CadenceFired { .. }
            | EventPayload::SentinelEvaluated { .. }
            | EventPayload::ThreadCreated { .. }
    )
}

fn extract_turn_id(payload: &EventPayload) -> Option<TurnId> {
    match payload {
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
        | EventPayload::ToolCallTransition { turn_id, .. }
        | EventPayload::WorkGraphNodeAdded { turn_id, .. }
        | EventPayload::WorkGraphEdgeAdded { turn_id, .. }
        | EventPayload::WorkGraphEdgeSatisfied { turn_id, .. }
        | EventPayload::WorkGraphNodeTransition { turn_id, .. }
        | EventPayload::WorkGraphNodePromoted { turn_id, .. }
        | EventPayload::WorkGraphNodeSteered { turn_id, .. }
        | EventPayload::CriticVerdictRecorded { turn_id, .. } => Some(*turn_id),
        EventPayload::OutboxIntentStaged { turn_id, .. }
        | EventPayload::ToolsMounted { turn_id, .. }
        | EventPayload::SkillLoaded { turn_id, .. }
        | EventPayload::MemoryProposalSubmitted { turn_id, .. }
        | EventPayload::ArtifactPublished { turn_id, .. }
        | EventPayload::FeedbackRecorded { turn_id, .. } => *turn_id,
        _ => None,
    }
}

fn actor_label(actor: &EventActor) -> String {
    match actor {
        EventActor::User { device_id } => format!("user:{device_id}"),
        EventActor::Orchestrator { .. } => "orchestrator".to_string(),
        EventActor::Worker { harness, .. } => format!("worker:{}", harness.as_str()),
        EventActor::Verifier { .. } => "verifier".to_string(),
        EventActor::Proactive { source_id } => format!("proactive:{source_id}"),
        EventActor::System => "system".to_string(),
    }
}

fn build_provenance_node(ev: &EventEnvelope, hop_distance: u32) -> ProvenanceEventNode {
    let mut cas_hashes: Vec<String> = Vec::new();
    let (category, summary) = match &ev.payload {
        EventPayload::ThreadCreated { title, .. } => {
            ("root_trigger", format!("Thread created: {title}"))
        }
        EventPayload::ThreadTitleUpdated { title, source } => (
            "event",
            format!("Thread title updated ({}): {title}", source.as_str()),
        ),
        EventPayload::UserMessageReceived {
            text,
            attachment_hashes,
            ..
        } => {
            for h in attachment_hashes {
                cas_hashes.push(h.to_hex());
            }
            (
                "root_trigger",
                format!("User prompt: {}", truncate(text, 120)),
            )
        }
        EventPayload::CadenceFired { name, summary, .. } => (
            "root_trigger",
            format!("Cadence '{name}': {}", truncate(summary, 110)),
        ),
        EventPayload::SentinelEvaluated {
            name,
            stage2_invoked,
            summary,
            ..
        } => (
            "root_trigger",
            format!(
                "Sentinel '{name}' (stage2={stage2_invoked}): {}",
                truncate(summary, 100)
            ),
        ),
        EventPayload::ContextCompiled {
            prefix_hash_t2,
            prompt_cas_hash,
            mounted_tools,
            ..
        } => {
            cas_hashes.push(prompt_cas_hash.to_hex());
            cas_hashes.push(prefix_hash_t2.to_hex());
            (
                "llm",
                format!(
                    "Merkle context compiled ({} mounted tools, prompt b3:{})",
                    mounted_tools.len(),
                    &prompt_cas_hash.to_hex()[..12]
                ),
            )
        }
        EventPayload::LlmStepCompleted {
            model,
            input_tokens,
            cached_input_tokens,
            output_tokens,
            response_cas_hash,
            ..
        } => {
            cas_hashes.push(response_cas_hash.to_hex());
            (
                "llm",
                format!(
                    "LLM step ({model}): {input_tokens} in ({cached_input_tokens} cached) / {output_tokens} out"
                ),
            )
        }
        EventPayload::AssistantMessageCompleted {
            text,
            content_cas_hash,
            model,
            ..
        } => {
            if let Some(h) = content_cas_hash {
                cas_hashes.push(h.to_hex());
            }
            (
                "llm",
                format!("Assistant response ({model}): {}", truncate(text, 110)),
            )
        }
        EventPayload::ToolCallRequested {
            server, tool, cap, ..
        } => (
            "mcp_evidence",
            format!("Tool requested: {server}.{tool} ({})", cap.as_str()),
        ),
        EventPayload::ToolCallTransition {
            server,
            tool,
            to,
            output_cas_hash,
            output_preview,
            ..
        } => {
            if let Some(h) = output_cas_hash {
                cas_hashes.push(h.to_hex());
            }
            let preview = output_preview
                .as_deref()
                .map(|p| format!(" — {}", truncate(p, 80)))
                .unwrap_or_default();
            (
                "mcp_evidence",
                format!("Tool {server}.{tool} -> {}{preview}", to.as_str()),
            )
        }
        EventPayload::MemoryClaimRecorded {
            entity_name,
            predicate,
            content_text,
            ..
        } => (
            "memory",
            format!(
                "Memory claim [{entity_name}.{predicate}]: {}",
                truncate(content_text, 90)
            ),
        ),
        EventPayload::ContextCompacted {
            span_start_seq,
            span_end_seq,
            compaction_cas_hash,
            tokens_before,
            tokens_after,
            ..
        } => {
            cas_hashes.push(compaction_cas_hash.to_hex());
            (
                "compaction",
                format!(
                    "Compacted seq {span_start_seq}..={span_end_seq} ({tokens_before} -> {tokens_after} tok)"
                ),
            )
        }
        EventPayload::OutboxIntentStaged {
            server,
            tool,
            payload_cas_hash,
            high_risk,
            ..
        } => {
            cas_hashes.push(payload_cas_hash.to_hex());
            (
                "outbox",
                format!(
                    "Staged {} draft: {server}.{tool}",
                    if *high_risk { "high-risk" } else { "W2" }
                ),
            )
        }
        EventPayload::ApprovalTransition {
            revision,
            payload_blake3,
            to,
            stepup_verified,
            ..
        } => {
            cas_hashes.push(payload_blake3.to_hex());
            (
                "outbox",
                format!(
                    "Approval -> {} (rev {revision}, stepup={stepup_verified})",
                    to.as_str()
                ),
            )
        }
        EventPayload::OutboxTransition {
            to,
            remote_ref,
            error,
            ..
        } => {
            let detail = remote_ref
                .as_deref()
                .or(error.as_deref())
                .map(|d| format!(" ({})", truncate(d, 70)))
                .unwrap_or_default();
            ("outbox", format!("Outbox -> {}{detail}", to.as_str()))
        }
        EventPayload::ArtifactPublished {
            title,
            media_type,
            cas_hash,
            ..
        } => {
            cas_hashes.push(cas_hash.to_hex());
            (
                "artifact",
                format!("Artifact published: {title} ({media_type})"),
            )
        }
        EventPayload::SteeringInjected {
            directive,
            preemptive,
            ..
        } => (
            "steering",
            format!(
                "{} steer: {}",
                if *preemptive { "Preemptive" } else { "Soft" },
                truncate(directive, 100)
            ),
        ),
        EventPayload::CriticVerdictRecorded {
            generator_family,
            critic_family,
            revision_round,
            ..
        } => (
            "critic",
            format!(
                "Critic verdict (round {revision_round}, {generator_family:?} -> {critic_family:?})"
            ),
        ),
        EventPayload::FeedbackRecorded {
            signal, tag, note, ..
        } => {
            let t = tag
                .as_deref()
                .map(|v| format!(" [{v}]"))
                .unwrap_or_default();
            let n = note
                .as_deref()
                .map(|v| format!(": {}", truncate(v, 80)))
                .unwrap_or_default();
            ("feedback", format!("Feedback {}{t}{n}", signal.as_str()))
        }
        EventPayload::ReflectorProposalStaged {
            title,
            sandbox_verified,
            ..
        } => (
            "feedback",
            format!("Reflector staged proposal: {title} (verified={sandbox_verified})"),
        ),
        EventPayload::ReflectorProposalDecided { approved, note, .. } => (
            "feedback",
            format!(
                "Reflector proposal {}{}",
                if *approved { "promoted" } else { "dismissed" },
                note.as_deref()
                    .map(|n| format!(": {}", truncate(n, 70)))
                    .unwrap_or_default()
            ),
        ),
        EventPayload::TurnStateChanged { from, to, .. } => (
            "event",
            format!("Turn state {} -> {}", from.as_str(), to.as_str()),
        ),
        EventPayload::TurnBackgrounded { reason, .. } => {
            ("event", format!("Turn moved to background ({reason})"))
        }
        EventPayload::TurnProcessLinked { pgid, .. } => (
            "event",
            format!("Turn harness process group linked (pgid={pgid})"),
        ),
        EventPayload::SystemNoticeRecorded {
            notice_kind, text, ..
        } => (
            "event",
            format!("System notice ({notice_kind}): {}", truncate(text, 80)),
        ),
        EventPayload::SkillLoaded {
            skill_id, reason, ..
        } => {
            let src = reason.as_deref().unwrap_or("manual");
            ("skill", format!("Skill loaded ({src}): {skill_id}"))
        }
        EventPayload::WorkGraphNodeTransition {
            to,
            output_cas_hash,
            ..
        } => {
            if let Some(h) = output_cas_hash {
                cas_hashes.push(h.to_hex());
            }
            ("event", format!("Worker node -> {}", to.as_str()))
        }
        EventPayload::NotificationTriaged {
            notification_id,
            triage_state,
            ..
        } => (
            "event",
            format!(
                "Notification {notification_id} triaged -> {}",
                triage_state.as_str()
            ),
        ),
        EventPayload::NotificationThreadLinked {
            notification_id,
            thread_id,
        } => (
            "event",
            format!("Notification {notification_id} linked to thread {thread_id}"),
        ),
        EventPayload::NotificationsReconciled {
            target_key,
            watch_id,
            ..
        } => (
            "event",
            format!(
                "Notifications auto-reconciled ({})",
                target_key
                    .as_deref()
                    .or(watch_id.as_deref())
                    .unwrap_or("target")
            ),
        ),
        EventPayload::NotificationAnswered {
            notification_id,
            delivery_mode,
            delivery_status,
            target_ref,
            ..
        } => (
            "event",
            format!(
                "Notification {notification_id} answer {} via {} ({})",
                delivery_status.as_str(),
                delivery_mode.as_str(),
                target_ref.as_deref().unwrap_or("inbox")
            ),
        ),
        _ => ("event", format!("Event {}", ev.payload.kind_name())),
    };

    ProvenanceEventNode {
        event_id: ev.event_id,
        global_seq: ev.global_seq,
        stream_seq: ev.stream_seq,
        trace_id: ev.trace_id,
        thread_id: ev.thread_id,
        occurred_at_ms: ev.occurred_at_ms,
        actor_label: actor_label(&ev.actor),
        kind: ev.payload.kind_name().to_string(),
        category: category.to_string(),
        summary,
        causal_parents: ev.causal_parents.iter().copied().collect(),
        cas_hashes,
        hop_distance,
    }
}

fn truncate(s: &str, max_chars: usize) -> String {
    let mut out: String = s.chars().take(max_chars).collect();
    if s.chars().count() > max_chars {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Kernel, KernelInput, KernelState, TurnContextBundle};
    use meridian_types::{
        BudgetEnvelope, CapabilityClass, CasHash, HarnessKind, MERIDIAN_CARD_MEDIA_TYPE, ModelTier,
    };

    #[test]
    fn provenance_backward_slice_captures_root_mcp_outbox_and_artifact() {
        let mut state = KernelState::with_defaults(42);
        let mut all_events = Vec::new();

        let step1 = Kernel::step(
            &mut state,
            KernelInput::CreateThread {
                title: "Incident RCA".to_string(),
                default_tier: ModelTier::T1Balanced,
                harness_kind: HarnessKind::Mock,
            },
            1_000,
        )
        .unwrap();
        let thread_id = step1.events[0].thread_id.unwrap();
        all_events.extend(step1.events);

        let step2 = Kernel::step(
            &mut state,
            KernelInput::SubmitUserMessage {
                thread_id,
                text: "Investigate auth-proxy 5xx errors and draft a Slack update".to_string(),
                attachment_hashes: vec![],
                budget: BudgetEnvelope::default(),
                device_id: "desktop".to_string(),
                harness_override: None,
                context: TurnContextBundle::default(),
            },
            2_000,
        )
        .unwrap();
        let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
        all_events.extend(step2.events);

        let step3 = Kernel::step(
            &mut state,
            KernelInput::RequestToolCall {
                thread_id,
                turn_id,
                server: "victorialogs".to_string(),
                tool: "query".to_string(),
                cap: CapabilityClass::R2ReadExternal,
                args_json: r#"{"query":"service:auth-proxy level:error"}"#.to_string(),
            },
            2_500,
        )
        .unwrap();
        let call_id = state.tool_calls.keys().next().copied().unwrap();
        all_events.extend(step3.events);

        let cas_evidence = CasHash::from_bytes(b"142 TLS handshake errors in auth-proxy");
        let step4 = Kernel::step(
            &mut state,
            KernelInput::ToolCallCompleted {
                thread_id,
                turn_id,
                call_id,
                output_preview: "142 TLS handshake errors in auth-proxy".to_string(),
                output_cas_hash: Some(cas_evidence),
                continue_turn: false,
            },
            2_900,
        )
        .unwrap();
        all_events.extend(step4.events);

        let card_bytes = br#"{"card_type":"incident_card","severity":"p1","title":"auth-proxy TLS spike","summary":"142 errors"}"#;
        let card_hash = CasHash::from_bytes(card_bytes);
        let step5 = Kernel::step(
            &mut state,
            KernelInput::PublishArtifact {
                thread_id: Some(thread_id),
                turn_id: Some(turn_id),
                title: "auth-proxy TLS spike".to_string(),
                media_type: MERIDIAN_CARD_MEDIA_TYPE.to_string(),
                card_kind: Some("incident_card".to_string()),
                cas_hash: card_hash,
                raw_bytes: card_bytes.len() as u64,
                metadata_json: "{}".to_string(),
                content_bytes: Some(card_bytes.to_vec()),
            },
            3_100,
        )
        .unwrap();
        let origin_event_id = step5.events[0].event_id;
        let artifact_id = state.artifacts.keys().next().copied().unwrap();
        all_events.extend(step5.events);

        let slice = compute_provenance_slice(
            artifact_id.to_string(),
            "artifact",
            origin_event_id,
            &all_events,
            DEFAULT_PROVENANCE_MAX_HOPS,
        )
        .expect("slice must resolve");

        assert_eq!(slice.origin_event_id, origin_event_id);
        assert_eq!(slice.thread_id, Some(thread_id));
        assert_eq!(slice.turn_id, Some(turn_id));
        assert!(!slice.root_triggers.is_empty());
        assert!(
            slice
                .root_triggers
                .iter()
                .any(|r| r.kind == "user_message_received")
        );
        assert_eq!(slice.mcp_evidence.len(), 1);
        assert_eq!(slice.mcp_evidence[0].server, "victorialogs");
        assert_eq!(slice.mcp_evidence[0].output_cas_hash, Some(cas_evidence));
        assert_eq!(slice.artifacts.len(), 1);
        assert_eq!(slice.artifacts[0].artifact_id, artifact_id);
        // Every edge must be strictly acyclic in global_seq
        let seq_by_id: HashMap<EventId, u64> = all_events
            .iter()
            .map(|e| (e.event_id, e.global_seq))
            .collect();
        for edge in &slice.edges {
            assert!(seq_by_id[&edge.parent_event_id] < seq_by_id[&edge.child_event_id]);
        }
    }
}
