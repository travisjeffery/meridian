use crate::graph::{MemoryError, MemoryGraph, RecordClaimInput};
use crate::proposals::SubmitProposalInput;
use crate::simd::dot_f32;
use meridian_types::{ConsolidationReport, EntityKind, EventId, MemorySourceKind, TimestampMs};

/// Cosine threshold above which two active claims on the same entity & predicate are considered
/// semantic duplicates (reinforced rather than duplicated; docs/DESIGN.md §5.3).
pub const DUPLICATE_COSINE_THRESHOLD: f32 = 0.92;

#[derive(Debug, Clone)]
pub struct ConsolidationCandidate {
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub predicate: String,
    pub content_text: String,
    pub source_kind: MemorySourceKind,
    pub source_event_id: EventId,
    pub confidence_bps: u16,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
}

impl MemoryGraph {
    /// Nightly consolidation & supersession pipeline (docs/DESIGN.md §5.3):
    /// 1. For each candidate claim:
    ///    - Checks existing active claims for the same entity (top-5 nearest by cosine similarity).
    ///    - Duplicate (`cosine > 0.92` or exact case-insensitive match on same predicate) -> reinforce confidence & salience.
    ///    - Contradiction / refinement on same predicate:
    ///      - If existing claim is `UserAsserted` AND `pinned`, NEVER silently overwrite!
    ///        Instead stage an approval-gated `MemoryProposal` referencing `supersedes_claim_id`.
    ///      - If existing claim has higher source precedence (`UserAsserted` vs `Inferred`), also stage a proposal.
    ///      - Otherwise cleanly supersede the old claim (`tx_to_ms = now_ms`) and insert the new claim!
    ///    - Novel claim from trusted source (`UserAsserted`/`ToolObserved`) -> record directly;
    ///      from untrusted source (`UntrustedTurn`) -> stage as pending proposal.
    /// 2. Applies salience decay pass to all non-pinned active claims.
    pub fn run_consolidation(
        &self,
        candidates: &[ConsolidationCandidate],
        now_ms: TimestampMs,
    ) -> Result<ConsolidationReport, MemoryError> {
        let mut duplicates_reinforced = 0usize;
        let mut claims_superseded = 0usize;
        let mut conflicts_staged_for_review = 0usize;

        for cand in candidates {
            let embed_text = format!(
                "{} {} {}",
                cand.entity_name.trim(),
                cand.predicate.trim(),
                cand.content_text.trim()
            );
            let cand_vec = self.embedder.embed_document(&embed_text)?;
            let existing = self.list_active_claims_for_entity(&cand.entity_name, now_ms)?;

            // Rank top-5 nearest active claims on this entity
            let mut nearest: Vec<(f32, meridian_types::MemoryClaim)> = existing
                .into_iter()
                .map(|(claim, vec_opt)| {
                    let sim = vec_opt
                        .as_deref()
                        .map(|v| dot_f32(&cand_vec, v))
                        .unwrap_or(0.0);
                    (sim, claim)
                })
                .collect();
            nearest.sort_by(|a, b| b.0.total_cmp(&a.0));
            nearest.truncate(5);

            // Check duplicate first
            let exact_or_dup = nearest.iter().find(|(sim, c)| {
                c.predicate.eq_ignore_ascii_case(cand.predicate.trim())
                    && (c
                        .content_text
                        .trim()
                        .eq_ignore_ascii_case(cand.content_text.trim())
                        || *sim >= DUPLICATE_COSINE_THRESHOLD)
            });
            if let Some((_, dup_claim)) = exact_or_dup {
                self.reinforce_claim(dup_claim.claim_id, now_ms)?;
                duplicates_reinforced += 1;
                continue;
            }

            // Check contradiction/refinement on same predicate
            let same_pred = nearest
                .iter()
                .find(|(_, c)| c.predicate.eq_ignore_ascii_case(cand.predicate.trim()));

            if let Some((_, prior)) = same_pred {
                let protected = (prior.pinned
                    && prior.source_kind == MemorySourceKind::UserAsserted)
                    || (prior.source_kind.precedence_rank() > cand.source_kind.precedence_rank())
                    || cand.source_kind == MemorySourceKind::UntrustedTurn;

                if protected {
                    // Never silently overwrite a pinned/higher-precedence user fact; stage proposal!
                    self.submit_proposal(SubmitProposalInput {
                        proposal_id: None,
                        thread_id: None,
                        turn_id: None,
                        source_event_id: Some(cand.source_event_id),
                        source_kind: cand.source_kind,
                        entity_name: cand.entity_name.clone(),
                        entity_kind: cand.entity_kind,
                        predicate: cand.predicate.clone(),
                        content_text: cand.content_text.clone(),
                        confidence_bps: cand.confidence_bps,
                        valid_from_ms: cand.valid_from_ms,
                        valid_to_ms: cand.valid_to_ms,
                        supersedes_claim_id: Some(prior.claim_id),
                        created_at_ms: now_ms,
                    })?;
                    conflicts_staged_for_review += 1;
                } else {
                    // Clean supersession preserving exact historical `as_of`
                    self.record_claim(RecordClaimInput {
                        claim_id: None,
                        entity_name: cand.entity_name.clone(),
                        entity_kind: cand.entity_kind,
                        aliases: Vec::new(),
                        predicate: cand.predicate.clone(),
                        content_text: cand.content_text.clone(),
                        source_kind: cand.source_kind,
                        source_event_id: cand.source_event_id,
                        supersedes_claim_id: Some(prior.claim_id),
                        confidence_bps: cand.confidence_bps,
                        salience: Some(prior.salience),
                        decay_lambda: Some(prior.decay_lambda),
                        pinned: prior.pinned,
                        valid_from_ms: cand.valid_from_ms,
                        valid_to_ms: cand.valid_to_ms,
                        tx_from_ms: now_ms,
                    })?;
                    claims_superseded += 1;
                }
                continue;
            }

            // Novel fact
            if cand.source_kind == MemorySourceKind::UntrustedTurn {
                self.submit_proposal(SubmitProposalInput {
                    proposal_id: None,
                    thread_id: None,
                    turn_id: None,
                    source_event_id: Some(cand.source_event_id),
                    source_kind: cand.source_kind,
                    entity_name: cand.entity_name.clone(),
                    entity_kind: cand.entity_kind,
                    predicate: cand.predicate.clone(),
                    content_text: cand.content_text.clone(),
                    confidence_bps: cand.confidence_bps,
                    valid_from_ms: cand.valid_from_ms,
                    valid_to_ms: cand.valid_to_ms,
                    supersedes_claim_id: None,
                    created_at_ms: now_ms,
                })?;
                conflicts_staged_for_review += 1;
            } else {
                self.record_claim(RecordClaimInput {
                    claim_id: None,
                    entity_name: cand.entity_name.clone(),
                    entity_kind: cand.entity_kind,
                    aliases: Vec::new(),
                    predicate: cand.predicate.clone(),
                    content_text: cand.content_text.clone(),
                    source_kind: cand.source_kind,
                    source_event_id: cand.source_event_id,
                    supersedes_claim_id: None,
                    confidence_bps: cand.confidence_bps,
                    salience: Some(1.0),
                    decay_lambda: None,
                    pinned: false,
                    valid_from_ms: cand.valid_from_ms,
                    valid_to_ms: cand.valid_to_ms,
                    tx_from_ms: now_ms,
                })?;
            }
        }

        let claims_decayed = self.apply_salience_decay_pass(now_ms)?;

        Ok(ConsolidationReport {
            duplicates_reinforced,
            claims_superseded,
            conflicts_staged_for_review,
            claims_decayed,
            ran_at_ms: now_ms,
        })
    }
}
