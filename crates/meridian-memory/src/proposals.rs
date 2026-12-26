use crate::graph::{MemoryError, MemoryGraph, RecordClaimInput, ensure_source_event_tx};
use meridian_types::{
    ClaimId, EntityKind, EventId, MemoryClaim, MemoryProposal, MemoryProposalStatus,
    MemorySourceKind, ProposalId, ThreadId, TimestampMs, TurnId,
};
use rusqlite::{OptionalExtension, params};
use std::str::FromStr;

#[derive(Debug, Clone)]
pub struct SubmitProposalInput {
    pub proposal_id: Option<ProposalId>,
    pub thread_id: Option<ThreadId>,
    pub turn_id: Option<TurnId>,
    pub source_event_id: Option<EventId>,
    pub source_kind: MemorySourceKind,
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub predicate: String,
    pub content_text: String,
    pub confidence_bps: u16,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub supersedes_claim_id: Option<ClaimId>,
    pub created_at_ms: TimestampMs,
}

impl MemoryGraph {
    /// Stages an approval-gated memory proposal from an untrusted or automated turn.
    /// Invariant: pending proposals NEVER enter `mem_claims`, `mem_claims_fts`, or `VectorSlab`
    /// until explicitly approved via `approve_proposal`.
    pub fn submit_proposal(
        &self,
        input: SubmitProposalInput,
    ) -> Result<MemoryProposal, MemoryError> {
        let entity_name = input.entity_name.trim();
        let predicate = input.predicate.trim();
        let content_text = input.content_text.trim();
        if entity_name.is_empty() || predicate.is_empty() || content_text.is_empty() {
            return Err(MemoryError::InvalidInput(
                "proposal entity_name, predicate, and content_text must be non-empty".into(),
            ));
        }

        let proposal_id = input.proposal_id.unwrap_or_else(ProposalId::new_random);
        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if let Some(ev_id) = input.source_event_id {
            ensure_source_event_tx(&tx, ev_id, input.created_at_ms)?;
        }

        tx.execute(
            "INSERT INTO mem_proposals
             (proposal_id, thread_id, turn_id, source_event_id, source_kind, entity_name, entity_kind,
              predicate, content_text, confidence_bps, valid_from_ms, valid_to_ms, supersedes_claim_id,
              status, review_note, approved_claim_id, created_at_ms, reviewed_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, 'pending', NULL, NULL, ?14, NULL)",
            params![
                proposal_id.to_string(),
                input.thread_id.map(|t| t.to_string()),
                input.turn_id.map(|t| t.to_string()),
                input.source_event_id.map(|e| e.to_string()),
                input.source_kind.as_proposal_db_str(),
                entity_name,
                input.entity_kind.as_str(),
                predicate,
                content_text,
                input.confidence_bps.min(10_000) as i64,
                input.valid_from_ms,
                input.valid_to_ms,
                input.supersedes_claim_id.map(|c| c.to_string()),
                input.created_at_ms,
            ],
        )?;
        tx.commit()?;

        Ok(MemoryProposal {
            proposal_id,
            thread_id: input.thread_id,
            turn_id: input.turn_id,
            source_event_id: input.source_event_id,
            source_kind: input.source_kind,
            entity_name: entity_name.to_string(),
            entity_kind: input.entity_kind,
            predicate: predicate.to_string(),
            content_text: content_text.to_string(),
            confidence_bps: input.confidence_bps.min(10_000),
            valid_from_ms: input.valid_from_ms,
            valid_to_ms: input.valid_to_ms,
            supersedes_claim_id: input.supersedes_claim_id,
            status: MemoryProposalStatus::Pending,
            review_note: None,
            approved_claim_id: None,
            created_at_ms: input.created_at_ms,
            reviewed_at_ms: None,
        })
    }

    pub fn get_proposal(
        &self,
        proposal_id: ProposalId,
    ) -> Result<Option<MemoryProposal>, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let row = conn
            .query_row(
                "SELECT proposal_id, thread_id, turn_id, source_event_id, source_kind, entity_name,
                        entity_kind, predicate, content_text, confidence_bps, valid_from_ms, valid_to_ms,
                        supersedes_claim_id, status, review_note, approved_claim_id, created_at_ms, reviewed_at_ms
                 FROM mem_proposals WHERE proposal_id = ?1",
                params![proposal_id.to_string()],
                map_proposal_row,
            )
            .optional()?;
        match row {
            Some(r) => Ok(Some(decode_proposal_row(r)?)),
            None => Ok(None),
        }
    }

    pub fn list_proposals(
        &self,
        status_filter: Option<MemoryProposalStatus>,
    ) -> Result<Vec<MemoryProposal>, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let sql = if status_filter.is_some() {
            "SELECT proposal_id, thread_id, turn_id, source_event_id, source_kind, entity_name,
                    entity_kind, predicate, content_text, confidence_bps, valid_from_ms, valid_to_ms,
                    supersedes_claim_id, status, review_note, approved_claim_id, created_at_ms, reviewed_at_ms
             FROM mem_proposals WHERE status = ?1 ORDER BY created_at_ms DESC"
        } else {
            "SELECT proposal_id, thread_id, turn_id, source_event_id, source_kind, entity_name,
                    entity_kind, predicate, content_text, confidence_bps, valid_from_ms, valid_to_ms,
                    supersedes_claim_id, status, review_note, approved_claim_id, created_at_ms, reviewed_at_ms
             FROM mem_proposals ORDER BY created_at_ms DESC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = if let Some(st) = status_filter {
            stmt.query_map(params![st.as_str()], map_proposal_row)?
                .collect::<Result<Vec<_>, _>>()?
        } else {
            stmt.query_map([], map_proposal_row)?
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(decode_proposal_row(r)?);
        }
        Ok(out)
    }

    /// Approves a pending proposal, promoting it into the bi-temporal graph (`mem_claims` + FTS5 + `VectorSlab`).
    pub fn approve_proposal(
        &self,
        proposal_id: ProposalId,
        approval_event_id: EventId,
        note: Option<String>,
        now_ms: TimestampMs,
    ) -> Result<(MemoryProposal, MemoryClaim), MemoryError> {
        let prop = self
            .get_proposal(proposal_id)?
            .ok_or(MemoryError::ProposalNotFound(proposal_id))?;
        if prop.status != MemoryProposalStatus::Pending {
            return Err(MemoryError::ProposalAlreadyDecided(
                proposal_id,
                prop.status,
            ));
        }

        let claim = self.record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: prop.entity_name.clone(),
            entity_kind: prop.entity_kind,
            aliases: Vec::new(),
            predicate: prop.predicate.clone(),
            content_text: prop.content_text.clone(),
            source_kind: prop.source_kind,
            source_event_id: approval_event_id,
            supersedes_claim_id: prop.supersedes_claim_id,
            confidence_bps: prop.confidence_bps,
            salience: Some(1.0),
            decay_lambda: None,
            pinned: false,
            valid_from_ms: prop.valid_from_ms,
            valid_to_ms: prop.valid_to_ms,
            tx_from_ms: now_ms,
        })?;

        let conn = self.conn.lock().expect("conn lock");
        conn.execute(
            "UPDATE mem_proposals
             SET status = 'approved', review_note = ?1, approved_claim_id = ?2, reviewed_at_ms = ?3
             WHERE proposal_id = ?4",
            params![
                note,
                claim.claim_id.to_string(),
                now_ms,
                proposal_id.to_string()
            ],
        )?;
        drop(conn);

        let updated = self
            .get_proposal(proposal_id)?
            .ok_or(MemoryError::ProposalNotFound(proposal_id))?;
        Ok((updated, claim))
    }

    /// Rejects a pending proposal. Rejected proposals NEVER enter `mem_claims`, FTS5, or `VectorSlab`.
    pub fn reject_proposal(
        &self,
        proposal_id: ProposalId,
        note: Option<String>,
        now_ms: TimestampMs,
    ) -> Result<MemoryProposal, MemoryError> {
        let prop = self
            .get_proposal(proposal_id)?
            .ok_or(MemoryError::ProposalNotFound(proposal_id))?;
        if prop.status != MemoryProposalStatus::Pending {
            return Err(MemoryError::ProposalAlreadyDecided(
                proposal_id,
                prop.status,
            ));
        }
        let conn = self.conn.lock().expect("conn lock");
        conn.execute(
            "UPDATE mem_proposals
             SET status = 'rejected', review_note = ?1, reviewed_at_ms = ?2
             WHERE proposal_id = ?3",
            params![note, now_ms, proposal_id.to_string()],
        )?;
        drop(conn);
        self.get_proposal(proposal_id)?
            .ok_or(MemoryError::ProposalNotFound(proposal_id))
    }
}

type ProposalRawRow = (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
    String,
    String,
    String,
    i64,
    i64,
    Option<i64>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    i64,
    Option<i64>,
);

fn map_proposal_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ProposalRawRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
        r.get(8)?,
        r.get(9)?,
        r.get(10)?,
        r.get(11)?,
        r.get(12)?,
        r.get(13)?,
        r.get(14)?,
        r.get(15)?,
        r.get(16)?,
        r.get(17)?,
    ))
}

fn decode_proposal_row(r: ProposalRawRow) -> Result<MemoryProposal, MemoryError> {
    let (
        pid_s,
        tid_s,
        turn_s,
        ev_s,
        source_kind_s,
        entity_name,
        entity_kind_s,
        predicate,
        content_text,
        confidence_bps,
        valid_from_ms,
        valid_to_ms,
        supersedes_s,
        status_s,
        review_note,
        approved_claim_s,
        created_at_ms,
        reviewed_at_ms,
    ) = r;
    let status = match status_s.as_str() {
        "approved" => MemoryProposalStatus::Approved,
        "rejected" => MemoryProposalStatus::Rejected,
        _ => MemoryProposalStatus::Pending,
    };
    Ok(MemoryProposal {
        proposal_id: ProposalId::from_str(&pid_s)
            .map_err(|e| MemoryError::CorruptRow(format!("proposal_id: {e}")))?,
        thread_id: match tid_s {
            Some(s) => Some(
                ThreadId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("thread_id: {e}")))?,
            ),
            None => None,
        },
        turn_id: match turn_s {
            Some(s) => Some(
                TurnId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("turn_id: {e}")))?,
            ),
            None => None,
        },
        source_event_id: match ev_s {
            Some(s) => Some(
                EventId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("source_event_id: {e}")))?,
            ),
            None => None,
        },
        source_kind: MemorySourceKind::from_db_str(&source_kind_s),
        entity_name,
        entity_kind: EntityKind::from_str_lossy(&entity_kind_s),
        predicate,
        content_text,
        confidence_bps: confidence_bps.clamp(0, 10_000) as u16,
        valid_from_ms,
        valid_to_ms,
        supersedes_claim_id: match supersedes_s {
            Some(s) => Some(
                ClaimId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("supersedes_claim_id: {e}")))?,
            ),
            None => None,
        },
        status,
        review_note,
        approved_claim_id: match approved_claim_s {
            Some(s) => Some(
                ClaimId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("approved_claim_id: {e}")))?,
            ),
            None => None,
        },
        created_at_ms,
        reviewed_at_ms,
    })
}
