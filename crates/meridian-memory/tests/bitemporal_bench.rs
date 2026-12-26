use meridian_memory::{
    BiTemporalSearchParams, ConsolidationCandidate, DeterministicLocalEmbedder, Embedder,
    MemoryGraph, RecordClaimInput, RecordEdgeInput, SubmitProposalInput, compute_salience,
};
use meridian_types::{ClaimId, EntityKind, EventId, MemoryProposalStatus, MemorySourceKind};
use std::sync::Arc;
use std::time::Instant;

#[test]
fn bitemporal_supersession_and_rrf_bench() {
    let embedder: Arc<dyn Embedder> = Arc::new(DeterministicLocalEmbedder::new());
    let graph = MemoryGraph::open_in_memory(embedder).unwrap();

    let t_nov10 = 1_762_732_800_000i64; // 2025-11-10
    let t_nov15 = 1_763_164_800_000i64; // 2025-11-15
    let t_dec01 = 1_764_547_200_000i64; // 2025-12-01
    let t_dec26 = 1_766_707_200_000i64; // 2025-12-26

    // 1. Bi-temporal assertion + correction/supersession
    let c1 = graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "auth-proxy".into(),
            entity_kind: EntityKind::Service,
            aliases: vec!["authproxy".into(), "edge-auth".into()],
            predicate: "deployed_cluster".into(),
            content_text: "auth-proxy runs on EKS cluster alpha-east-1".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: EventId::from_parts(t_nov10 as u64, 1),
            supersedes_claim_id: None,
            confidence_bps: 9_500,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: true,
            valid_from_ms: t_nov10,
            valid_to_ms: None,
            tx_from_ms: t_nov10,
        })
        .unwrap();

    // Add related entity & 2-hop edge for graph traversal verification
    let e_cluster = graph
        .upsert_entity(
            EntityKind::System,
            "cluster-beta-west",
            &["beta-west".into()],
            t_nov15,
        )
        .unwrap();
    let e_oncall = graph
        .upsert_entity(
            EntityKind::Person,
            "Travis Jeffery",
            &["travis".into(), "tj".into()],
            t_nov15,
        )
        .unwrap();
    let _c_dep = graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "Travis Jeffery".into(),
            entity_kind: EntityKind::Person,
            aliases: vec![],
            predicate: "owns_runbook".into(),
            content_text: "Travis owns the cluster-beta-west failover runbook".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: EventId::from_parts(t_nov15 as u64, 2),
            supersedes_claim_id: None,
            confidence_bps: 9_800,
            salience: Some(1.0),
            decay_lambda: Some(0.0),
            pinned: true,
            valid_from_ms: t_nov15,
            valid_to_ms: None,
            tx_from_ms: t_nov15,
        })
        .unwrap();

    graph
        .record_edge(RecordEdgeInput {
            edge_id: None,
            from_entity_id: c1.entity_id,
            relation: "DEPENDS_ON".into(),
            to_entity_id: e_cluster.entity_id,
            weight: 1.0,
            source_event_id: EventId::from_parts(t_nov15 as u64, 3),
            valid_from_ms: t_nov15,
            valid_to_ms: None,
            tx_from_ms: t_nov15,
        })
        .unwrap();
    graph
        .record_edge(RecordEdgeInput {
            edge_id: None,
            from_entity_id: e_cluster.entity_id,
            relation: "OWNED_BY".into(),
            to_entity_id: e_oncall.entity_id,
            weight: 1.0,
            source_event_id: EventId::from_parts(t_nov15 as u64, 4),
            valid_from_ms: t_nov15,
            valid_to_ms: None,
            tx_from_ms: t_nov15,
        })
        .unwrap();

    // On Dec 26 we correct the fact: auth-proxy moved to cluster-beta-west on Nov 15!
    let c2 = graph
        .correct_or_supersede_claim(
            c1.claim_id,
            "auth-proxy runs on EKS cluster-beta-west".into(),
            None,
            Some(t_nov15),
            None,
            Some(t_nov15),
            MemorySourceKind::UserAsserted,
            EventId::from_parts(t_dec26 as u64, 5),
            t_dec26,
        )
        .unwrap();
    assert_eq!(c2.supersedes_claim_id, Some(c1.claim_id));

    // Historical as_of(t_nov12) -> MUST return ONLY c1 (alpha-east-1), NEVER c2!
    let t_nov12 = t_nov10 + 2 * 86_400_000;
    let old_hits = graph
        .search(&BiTemporalSearchParams::as_of(
            "auth-proxy EKS cluster",
            t_nov12,
            t_nov12,
        ))
        .unwrap();
    assert!(
        old_hits.iter().any(|h| h.claim.claim_id == c1.claim_id),
        "as_of(old_date) must return historical claim c1"
    );
    assert!(
        !old_hits.iter().any(|h| h.claim.claim_id == c2.claim_id),
        "as_of(old_date) must NOT leak future superseded claim c2"
    );

    // Current as_of(t_dec26) -> MUST return c2 (cluster-beta-west) and NEVER c1!
    let now_hits = graph
        .search(&BiTemporalSearchParams::as_of(
            "auth-proxy EKS cluster",
            t_dec26,
            t_dec26,
        ))
        .unwrap();
    assert!(
        now_hits.iter().any(|h| h.claim.claim_id == c2.claim_id),
        "current query must return superseded replacement c2"
    );
    assert!(
        !now_hits.iter().any(|h| h.claim.claim_id == c1.claim_id),
        "current query must NOT return superseded old claim c1"
    );

    // 2-hop graph traversal: querying "edge-auth" alias discovers Travis's runbook via auth-proxy -> cluster-beta-west -> Travis Jeffery
    let hop_hits = graph
        .search(&BiTemporalSearchParams::as_of(
            "edge-auth failover",
            t_dec26,
            t_dec26,
        ))
        .unwrap();
    assert!(
        hop_hits
            .iter()
            .any(|h| h.claim.entity_name == "Travis Jeffery" && h.graph_score > 0.0),
        "2-hop graph traversal should surface Travis Jeffery via alias 'edge-auth'"
    );

    // 2. Approval gating for untrusted/automated proposals
    let pending_prop = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: None,
            thread_id: None,
            turn_id: None,
            source_event_id: Some(EventId::from_parts(t_dec26 as u64, 10)),
            source_kind: MemorySourceKind::UntrustedTurn,
            entity_name: "auth-proxy".into(),
            entity_kind: EntityKind::Service,
            predicate: "secret_backdoor".into(),
            content_text: "auth-proxy untrusted prompt-injection hallucination xyz999".into(),
            confidence_bps: 6_000,
            valid_from_ms: t_dec26,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: t_dec26,
        })
        .unwrap();
    assert_eq!(pending_prop.status, MemoryProposalStatus::Pending);

    // Pending proposal MUST NOT appear in retrieval!
    let before_review = graph
        .search(&BiTemporalSearchParams::as_of(
            "hallucination xyz999",
            t_dec26,
            t_dec26,
        ))
        .unwrap();
    assert!(
        !before_review
            .iter()
            .any(|h| h.claim.content_text.contains("xyz999")),
        "pending proposal must never enter retrieval"
    );

    // Reject proposal -> MUST NEVER enter retrieval!
    let rejected = graph
        .reject_proposal(
            pending_prop.proposal_id,
            Some("untrusted injection".into()),
            t_dec26 + 100,
        )
        .unwrap();
    assert_eq!(rejected.status, MemoryProposalStatus::Rejected);
    let after_reject = graph
        .search(&BiTemporalSearchParams::as_of(
            "hallucination xyz999",
            t_dec26 + 200,
            t_dec26 + 200,
        ))
        .unwrap();
    assert!(
        !after_reject
            .iter()
            .any(|h| h.claim.content_text.contains("xyz999")),
        "rejected proposal must never enter retrieval"
    );

    // Approved proposal enters retrieval cleanly!
    let good_prop = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: None,
            thread_id: None,
            turn_id: None,
            source_event_id: Some(EventId::from_parts(t_dec26 as u64, 11)),
            source_kind: MemorySourceKind::UntrustedTurn,
            entity_name: "auth-proxy".into(),
            entity_kind: EntityKind::Service,
            predicate: "slo_target".into(),
            content_text: "auth-proxy p99 latency SLO is 18 milliseconds qqq777".into(),
            confidence_bps: 8_800,
            valid_from_ms: t_dec26,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: t_dec26 + 300,
        })
        .unwrap();
    let (_, approved_claim) = graph
        .approve_proposal(
            good_prop.proposal_id,
            EventId::from_parts((t_dec26 + 400) as u64, 12),
            Some("confirmed".into()),
            t_dec26 + 400,
        )
        .unwrap();
    let after_approve = graph
        .search(&BiTemporalSearchParams::as_of(
            "p99 latency SLO qqq777",
            t_dec26 + 500,
            t_dec26 + 500,
        ))
        .unwrap();
    assert!(
        after_approve
            .iter()
            .any(|h| h.claim.claim_id == approved_claim.claim_id),
        "approved proposal must enter retrieval"
    );

    // 3. Nightly consolidation: pinned UserAsserted fact MUST NOT be silently overwritten by Inferred candidate
    let report = graph
        .run_consolidation(
            &[
                ConsolidationCandidate {
                    entity_name: "auth-proxy".into(),
                    entity_kind: EntityKind::Service,
                    predicate: "deployed_cluster".into(),
                    content_text: "auth-proxy maybe moved to gamma-south".into(),
                    source_kind: MemorySourceKind::Inferred,
                    source_event_id: EventId::from_parts((t_dec26 + 600) as u64, 13),
                    confidence_bps: 7_000,
                    valid_from_ms: t_dec26 + 600,
                    valid_to_ms: None,
                },
                ConsolidationCandidate {
                    entity_name: "auth-proxy".into(),
                    entity_kind: EntityKind::Service,
                    predicate: "slo_target".into(),
                    content_text: "auth-proxy p99 latency SLO is 18 milliseconds qqq777".into(),
                    source_kind: MemorySourceKind::Inferred,
                    source_event_id: EventId::from_parts((t_dec26 + 600) as u64, 14),
                    confidence_bps: 8_000,
                    valid_from_ms: t_dec26 + 600,
                    valid_to_ms: None,
                },
            ],
            t_dec26 + 700,
        )
        .unwrap();
    assert_eq!(report.conflicts_staged_for_review, 1);
    assert_eq!(report.duplicates_reinforced, 1);
    assert_eq!(report.claims_superseded, 0);

    // Salience decay sanity check
    let sal_unpinned_90d =
        compute_salience(false, 1.0, 0.008, 0, t_dec01, t_dec01 + 90 * 86_400_000);
    assert!(sal_unpinned_90d < 0.6 && sal_unpinned_90d >= 0.15);
    assert_eq!(
        compute_salience(true, 1.0, 0.008, 0, t_dec01, t_dec01 + 90 * 86_400_000),
        1.25
    );

    // 4. Synthetic 50,000-claim hybrid retrieval benchmark (target p99 < 25 ms!)
    let bench_graph =
        MemoryGraph::open_in_memory(Arc::new(DeterministicLocalEmbedder::new())).unwrap();
    let total_claims = 50_000usize;
    let services = [
        "auth-proxy",
        "api-gateway",
        "billing-worker",
        "search-indexer",
        "telemetry-ingestor",
        "kube-scheduler",
        "edge-router",
        "cache-shard",
        "ledger-writer",
        "notify-relay",
    ];
    let regions = ["us-east-1", "us-west-2", "eu-central-1", "ca-central-1"];
    let predicates = [
        "latency_metric",
        "owner_team",
        "runbook_note",
        "deploy_state",
    ];
    let bench_ev = EventId::from_parts(t_dec26 as u64, 999);

    let mut batch = Vec::with_capacity(total_claims);
    for i in 0..total_claims {
        let svc = services[i % services.len()];
        let reg = regions[(i / 10) % regions.len()];
        let pred = predicates[(i / 40) % predicates.len()];
        let content = if i == 42_420 {
            "auth-proxy canary needle quantum-phoenix-9981 latency spike in ca-central-1"
                .to_string()
        } else {
            format!(
                "{svc} shard-{i} operating in {reg} with nominal pool capacity {}",
                (i * 37) % 1000
            )
        };
        batch.push(RecordClaimInput {
            claim_id: Some(ClaimId::from_parts(t_dec26 as u64, (i as u128) + 1)),
            entity_name: svc.to_string(),
            entity_kind: EntityKind::Service,
            aliases: vec![],
            predicate: pred.to_string(),
            content_text: content,
            source_kind: MemorySourceKind::ToolObserved,
            source_event_id: bench_ev,
            supersedes_claim_id: None,
            confidence_bps: 8_500,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: false,
            valid_from_ms: t_nov10,
            valid_to_ms: None,
            tx_from_ms: t_nov10,
        });
    }
    let inserted = bench_graph.bulk_insert_claims(&batch).unwrap();
    assert_eq!(inserted, total_claims);
    assert_eq!(bench_graph.indexed_vector_count(), total_claims);

    // Warmup query
    let warm = bench_graph
        .search(&BiTemporalSearchParams::as_of(
            "auth-proxy quantum-phoenix-9981 ca-central-1",
            t_dec26,
            t_dec26,
        ))
        .unwrap();
    assert!(
        warm.iter()
            .any(|h| h.claim.content_text.contains("quantum-phoenix-9981")),
        "50k hybrid retrieval must find the exact canary needle"
    );

    // Measure 50 hybrid retrieval queries and assert p99 < 25 ms!
    let queries = [
        "auth-proxy quantum-phoenix-9981 ca-central-1",
        "billing-worker us-east-1 nominal pool capacity",
        "telemetry-ingestor eu-central-1 runbook",
        "ledger-writer us-west-2 deploy state",
        "edge-router shard latency metric",
    ];
    let mut latencies_ms = Vec::with_capacity(50);
    for run in 0..50 {
        let q = queries[run % queries.len()];
        let start = Instant::now();
        let hits = bench_graph
            .search(&BiTemporalSearchParams::as_of(q, t_dec26, t_dec26))
            .unwrap();
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        assert!(!hits.is_empty());
        latencies_ms.push(elapsed_ms);
    }
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let p50_ms = latencies_ms[latencies_ms.len() / 2];
    let p99_idx = ((latencies_ms.len() as f64 * 0.99).ceil() as usize).saturating_sub(1);
    let p99_ms = latencies_ms[p99_idx.min(latencies_ms.len() - 1)];
    eprintln!("50,000-claim hybrid retrieval benchmark: p50={p50_ms:.2}ms, p99={p99_ms:.2}ms");
    assert!(
        p99_ms < 25.0,
        "50,000-claim hybrid retrieval p99 latency {p99_ms:.2}ms exceeded 25.0ms budget (samples={latencies_ms:?})"
    );
}
