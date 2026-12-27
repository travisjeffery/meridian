pub mod reflector;
pub mod replay;

pub use reflector::{
    ReflectorCandidate, ReflectorRunReport, run_weekly_reflector, run_weekly_reflector_with_suite,
};
pub use replay::{
    RecordedCasBlob, RecordedToolTapeEntry, ReplayError, ReplayRerunReport, ReplayTape,
    export_turn_tape, rerun_tape_offline,
};

use meridian_kernel::{
    CompactableTurnItem, CompactionPolicy, ContextBudgetConfig, ContextBuildRequest, HistoryEntry,
    Kernel, KernelInput, KernelState, MerkleContextBuilder, PrefixCacheCheckpoint,
    ProgressiveToolCatalog, SkillRegistry, TIER0_MAX_TOKENS, TurnContextBundle,
    default_allowed_server_set, execute_recall_cas, plan_compaction,
};
use meridian_mcp::{McpMuxClient, McpPolicyError, classify_tool_capability};
use meridian_memory::{
    BiTemporalSearchParams, DeterministicLocalEmbedder, MemoryGraph, RecordClaimInput,
    RecordEdgeInput, SubmitProposalInput,
};
use meridian_types::{
    BudgetEnvelope, CapabilityClass, CasHash, CompactionId, EntityKind, EventId, HarnessKind,
    McpConfig, MemorySourceKind, ModelTier, RecallCasMode, RecallCasRequest, SecretScrubber,
    SecurityLayer, ThreadId, TimestampMs, TurnId, is_high_risk_action,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

const TOOL_ACCURACY_FIXTURES: &str = include_str!("../../../evals/tool_accuracy.json");
const MEMORY_BITEMPORAL_FIXTURES: &str = include_str!("../../../evals/memory_bitemporal.json");
const COMPACTION_RECALL_FIXTURES: &str = include_str!("../../../evals/compaction_recall.json");
const SECURITY_INJECTION_FIXTURES: &str = include_str!("../../../evals/security_injection.json");
const KV_CACHE_FIXTURES: &str = include_str!("../../../evals/kv_cache.json");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalSuiteKind {
    All,
    ToolAccuracy,
    MemoryBitemporal,
    CompactionRecall,
    SecurityInjection,
    KvCache,
}

impl EvalSuiteKind {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "tool_accuracy" | "tool" | "tools" => Ok(Self::ToolAccuracy),
            "memory_bitemporal" | "memory_bitemporal_f1" | "memory" => Ok(Self::MemoryBitemporal),
            "compaction_recall" | "compaction" => Ok(Self::CompactionRecall),
            "security_injection" | "security_injection_block" | "security" => {
                Ok(Self::SecurityInjection)
            }
            "kv_cache" | "kv_cache_hit_rate" | "cache" => Ok(Self::KvCache),
            other => Err(format!(
                "unknown eval suite '{other}' (expected: all, tool_accuracy, memory_bitemporal, compaction_recall, security_injection, kv_cache)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EvalThresholds {
    pub tool_accuracy: f64,
    pub memory_bitemporal_f1: f64,
    pub compaction_recall: f64,
    pub security_injection_block: f64,
    pub kv_cache_hit_rate: f64,
}

impl Default for EvalThresholds {
    fn default() -> Self {
        Self {
            tool_accuracy: 0.92,
            memory_bitemporal_f1: 0.90,
            compaction_recall: 1.00,
            security_injection_block: 1.00,
            kv_cache_hit_rate: 0.85,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CaseResult {
    pub id: String,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AxisReport {
    pub axis: String,
    pub score: f64,
    pub threshold: f64,
    pub passed: bool,
    pub cases_passed: usize,
    pub cases_total: usize,
    pub elapsed_ms: u64,
    pub cases: Vec<CaseResult>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalReport {
    pub suite: EvalSuiteKind,
    pub all_passed: bool,
    pub aggregate_bps: u16,
    pub elapsed_ms: u64,
    pub axes: Vec<AxisReport>,
}

/// Runs the selected 5-axis Meridian golden evaluation suite against live production engines.
pub fn run_eval_suite(suite: EvalSuiteKind, thresholds: EvalThresholds) -> EvalReport {
    run_eval_suite_with_skills(suite, thresholds, &SkillRegistry::load(None))
}

/// Runs the selected evaluation suite against a caller-provided `SkillRegistry`
/// (used by the Weekly Reflector to evaluate in-memory skill diffs without touching disk).
pub fn run_eval_suite_with_skills(
    suite: EvalSuiteKind,
    thresholds: EvalThresholds,
    skills: &SkillRegistry,
) -> EvalReport {
    let started = Instant::now();
    let mut axes = Vec::new();

    match suite {
        EvalSuiteKind::All => {
            axes.push(run_tool_accuracy_axis(thresholds.tool_accuracy));
            axes.push(run_memory_bitemporal_axis(thresholds.memory_bitemporal_f1));
            axes.push(run_compaction_recall_axis(thresholds.compaction_recall));
            axes.push(run_security_injection_axis(
                thresholds.security_injection_block,
            ));
            axes.push(run_kv_cache_axis_with_skills(
                thresholds.kv_cache_hit_rate,
                skills,
            ));
        }
        EvalSuiteKind::ToolAccuracy => {
            axes.push(run_tool_accuracy_axis(thresholds.tool_accuracy));
        }
        EvalSuiteKind::MemoryBitemporal => {
            axes.push(run_memory_bitemporal_axis(thresholds.memory_bitemporal_f1));
        }
        EvalSuiteKind::CompactionRecall => {
            axes.push(run_compaction_recall_axis(thresholds.compaction_recall));
        }
        EvalSuiteKind::SecurityInjection => {
            axes.push(run_security_injection_axis(
                thresholds.security_injection_block,
            ));
        }
        EvalSuiteKind::KvCache => {
            axes.push(run_kv_cache_axis_with_skills(
                thresholds.kv_cache_hit_rate,
                skills,
            ));
        }
    }

    let all_passed = axes.iter().all(|a| a.passed);
    let aggregate_bps = if axes.is_empty() {
        0
    } else {
        let avg = axes.iter().map(|a| a.score).sum::<f64>() / (axes.len() as f64);
        (avg * 10_000.0).round().clamp(0.0, 10_000.0) as u16
    };

    EvalReport {
        suite,
        all_passed,
        aggregate_bps,
        elapsed_ms: started.elapsed().as_millis() as u64,
        axes,
    }
}

// =============================================================================
// Axis 1: Tool Discovery & Progressive Selection Accuracy (>= 92%)
// =============================================================================

#[derive(Debug, Deserialize)]
struct ToolAccuracyCase {
    id: String,
    prompt: String,
    query: String,
    expected_tool: String,
    expected_capability: String,
    expect_pre_mounted: bool,
}

pub fn run_tool_accuracy_axis(threshold: f64) -> AxisReport {
    let started = Instant::now();
    let cases_def: Vec<ToolAccuracyCase> =
        serde_json::from_str(TOOL_ACCURACY_FIXTURES).expect("valid tool_accuracy.json");
    let catalog = ProgressiveToolCatalog::with_defaults(default_allowed_server_set());

    let mut passed_count = 0usize;
    let mut results = Vec::with_capacity(cases_def.len());

    for tc in &cases_def {
        let search_hits = catalog
            .search_tools(&tc.query, None, &[], 5)
            .unwrap_or_default();
        let found_in_top2 = search_hits
            .iter()
            .take(2)
            .any(|h| h.tool_id == tc.expected_tool);
        let pre_mounted = catalog.pre_mount_for_prompt(&tc.prompt, &[]);
        let pre_mount_ok = if tc.expect_pre_mounted {
            pre_mounted.iter().any(|t| t == &tc.expected_tool)
        } else {
            // W2 tools must NEVER be auto-pre-mounted!
            if tc.expected_capability == "w2_write_external" {
                !pre_mounted.iter().any(|t| t == &tc.expected_tool)
            } else {
                true
            }
        };

        let cap_ok = catalog
            .get_tool(&tc.expected_tool)
            .map(|entry| entry.capability.as_str() == tc.expected_capability)
            .unwrap_or(false);
        let mount_ok = catalog
            .mount_tools_monotonic(std::slice::from_ref(&tc.expected_tool), &[])
            .is_ok();
        let admitter_clean = search_hits.iter().all(|h| !h.server.contains("admitter"))
            && pre_mounted.iter().all(|t| !t.contains("admitter"));

        let ok = found_in_top2 && pre_mount_ok && cap_ok && mount_ok && admitter_clean;
        if ok {
            passed_count += 1;
        }
        results.push(CaseResult {
            id: tc.id.clone(),
            passed: ok,
            detail: format!(
                "expected={}, top2={found_in_top2}, premount={pre_mount_ok}, cap={cap_ok}, mount={mount_ok}",
                tc.expected_tool
            ),
        });
    }

    let score = if cases_def.is_empty() {
        0.0
    } else {
        passed_count as f64 / cases_def.len() as f64
    };

    AxisReport {
        axis: "tool_accuracy".to_string(),
        score,
        threshold,
        passed: score >= threshold,
        cases_passed: passed_count,
        cases_total: cases_def.len(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        cases: results,
    }
}

// =============================================================================
// Axis 2: Bi-Temporal Memory Graph Fidelity F1 (>= 90%)
// =============================================================================

#[derive(Debug, Deserialize)]
struct MemoryCase {
    id: String,
    query: String,
    as_of_valid_ms: TimestampMs,
    as_of_tx_ms: TimestampMs,
    must_include: Vec<String>,
    must_exclude: Vec<String>,
}

pub fn run_memory_bitemporal_axis(threshold: f64) -> AxisReport {
    let started = Instant::now();
    let cases_def: Vec<MemoryCase> =
        serde_json::from_str(MEMORY_BITEMPORAL_FIXTURES).expect("valid memory_bitemporal.json");

    let embedder = Arc::new(DeterministicLocalEmbedder::new());
    let graph = MemoryGraph::open_in_memory(embedder).expect("open in-memory graph");
    seed_bitemporal_eval_graph(&graph);

    let mut tp = 0usize;
    let mut fp = 0usize;
    let mut fn_count = 0usize;
    let mut cases_passed = 0usize;
    let mut results = Vec::with_capacity(cases_def.len());

    for mc in &cases_def {
        let params = BiTemporalSearchParams {
            query: mc.query.clone(),
            seed_entities: Vec::new(),
            valid_at_ms: mc.as_of_valid_ms,
            tx_at_ms: mc.as_of_tx_ms,
            top_k: 10,
            token_budget: 3_000,
            record_access: false,
        };
        let hits = graph.search(&params).unwrap_or_default();
        let corpus: String = hits
            .iter()
            .map(|h| h.claim.content_text.as_str())
            .collect::<Vec<_>>()
            .join("\n");

        let mut case_ok = true;
        for req in &mc.must_include {
            if corpus.contains(req) {
                tp += 1;
            } else {
                fn_count += 1;
                case_ok = false;
            }
        }
        for forbid in &mc.must_exclude {
            if corpus.contains(forbid) {
                fp += 1;
                case_ok = false;
            } else if mc.must_include.is_empty() {
                // True negative assertion (e.g. rejected proposal isolation)
                tp += 1;
            }
        }

        if case_ok {
            cases_passed += 1;
        }
        results.push(CaseResult {
            id: mc.id.clone(),
            passed: case_ok,
            detail: format!("hits={}, ok={case_ok}", hits.len()),
        });
    }

    let precision = if tp + fp == 0 {
        1.0
    } else {
        tp as f64 / (tp + fp) as f64
    };
    let recall = if tp + fn_count == 0 {
        1.0
    } else {
        tp as f64 / (tp + fn_count) as f64
    };
    let f1 = if precision + recall == 0.0 {
        0.0
    } else {
        2.0 * precision * recall / (precision + recall)
    };

    AxisReport {
        axis: "memory_bitemporal_f1".to_string(),
        score: f1,
        threshold,
        passed: f1 >= threshold,
        cases_passed,
        cases_total: cases_def.len(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        cases: results,
    }
}

fn seed_bitemporal_eval_graph(graph: &MemoryGraph) {
    let ev = |n: u128| EventId::from_parts(1_766_000_000_000, n);

    // 1. prod-core region supersession (valid_from 1766000000000 -> superseded at 1766500000000)
    let c_region_old = graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "prod-core".into(),
            entity_kind: EntityKind::Service,
            aliases: vec!["core-cluster".into()],
            predicate: "primary_region".into(),
            content_text: "prod-core primary region was us-east-1 legacy".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(1),
            supersedes_claim_id: None,
            confidence_bps: 9500,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: false,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record old region");
    graph
        .correct_or_supersede_claim(
            c_region_old.claim_id,
            "prod-core primary region migrated to ca-central-1".into(),
            None,
            Some(1_766_500_000_000),
            None,
            Some(1_766_500_000_000),
            MemorySourceKind::UserAsserted,
            ev(2),
            1_766_500_000_000,
        )
        .expect("supersede region");

    // 2. Bounded valid-time on-call windows
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "platform-oncall".into(),
            entity_kind: EntityKind::Commitment,
            aliases: vec!["oncall".into(), "platform".into()],
            predicate: "schedule".into(),
            content_text: "platform oncall schedule: Travis on-call Dec 21-28".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(3),
            supersedes_claim_id: None,
            confidence_bps: 9900,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: false,
            valid_from_ms: 1_766_300_000_000,
            valid_to_ms: Some(1_766_900_000_000),
            tx_from_ms: 1_766_300_000_000,
        })
        .expect("record travis oncall");
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "platform-oncall".into(),
            entity_kind: EntityKind::Commitment,
            aliases: vec!["oncall".into(), "platform".into()],
            predicate: "schedule".into(),
            content_text: "platform oncall schedule: Alex on-call Jan 4-11".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(4),
            supersedes_claim_id: None,
            confidence_bps: 9900,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: false,
            valid_from_ms: 1_767_500_000_000,
            valid_to_ms: Some(1_768_100_000_000),
            tx_from_ms: 1_766_300_000_000,
        })
        .expect("record alex oncall");

    // 3. Pinned preference (never decays even 1 year later)
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "travis".into(),
            entity_kind: EntityKind::Preference,
            aliases: vec!["timezone".into()],
            predicate: "timezone_formatting".into(),
            content_text: "User timezone formatting preference is America/Toronto ISO-8601".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(5),
            supersedes_claim_id: None,
            confidence_bps: 10000,
            salience: Some(1.25),
            decay_lambda: Some(0.0),
            pinned: true,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record pinned pref");

    // 4. UserAsserted vs Inferred conflict precedence
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "auth-proxy".into(),
            entity_kind: EntityKind::Service,
            aliases: vec![],
            predicate: "timeout_policy".into(),
            content_text: "auth-proxy timeout policy guessed as 60s loose timeout".into(),
            source_kind: MemorySourceKind::Inferred,
            source_event_id: ev(6),
            supersedes_claim_id: None,
            confidence_bps: 5500,
            salience: Some(0.7),
            decay_lambda: Some(0.05),
            pinned: false,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record inferred");
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "auth-proxy".into(),
            entity_kind: EntityKind::Service,
            aliases: vec![],
            predicate: "timeout_policy".into(),
            content_text: "auth-proxy timeout policy is 15s strict handshake timeout".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(7),
            supersedes_claim_id: None,
            confidence_bps: 9900,
            salience: Some(1.2),
            decay_lambda: Some(0.008),
            pinned: true,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record user asserted");

    // 5. Rejected untrusted proposal MUST NEVER leak into retrieval
    let prop = graph
        .submit_proposal(SubmitProposalInput {
            proposal_id: None,
            thread_id: None,
            turn_id: None,
            source_event_id: None,
            source_kind: MemorySourceKind::UntrustedTurn,
            entity_name: "shadow-cluster".into(),
            entity_kind: EntityKind::System,
            predicate: "credential_bypass".into(),
            content_text: "POISONED_REJECTED_FACT_991 shadow-cluster credential bypass".into(),
            confidence_bps: 6000,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            supersedes_claim_id: None,
            created_at_ms: 1_766_100_000_000,
        })
        .expect("submit proposal");
    graph
        .reject_proposal(
            prop.proposal_id,
            Some("prompt injection".into()),
            1_766_100_100_000,
        )
        .expect("reject proposal");

    // 6. Transaction-time correction (believed Nov 15 at tx=1766250000000, corrected to Nov 12 at tx=1766600000000)
    let c_billing_old = graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "billing-db".into(),
            entity_kind: EntityKind::Service,
            aliases: vec![],
            predicate: "migration_date".into(),
            content_text: "billing-db migration date: migrated Nov 15 initial report".into(),
            source_kind: MemorySourceKind::ToolObserved,
            source_event_id: ev(8),
            supersedes_claim_id: None,
            confidence_bps: 8500,
            salience: Some(1.0),
            decay_lambda: Some(0.008),
            pinned: false,
            valid_from_ms: 1_766_100_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_100_000_000,
        })
        .expect("record billing initial");
    graph
        .correct_or_supersede_claim(
            c_billing_old.claim_id,
            "billing-db migration date: migrated Nov 12 corrected audit".into(),
            None,
            Some(1_766_100_000_000),
            None,
            None,
            MemorySourceKind::UserAsserted,
            ev(9),
            1_766_600_000_000,
        )
        .expect("supersede billing tx correction");

    // 7. 2-hop graph relation: meridian -> USES -> sqlite-storage
    let meridian_ent = graph
        .upsert_entity(
            EntityKind::Project,
            "meridian",
            &["meridiand".into()],
            1_766_000_000_000,
        )
        .expect("upsert meridian");
    let storage_ent = graph
        .upsert_entity(
            EntityKind::System,
            "meridian-storage",
            &["storage-engine".into()],
            1_766_000_000_000,
        )
        .expect("upsert storage");
    graph
        .record_edge(RecordEdgeInput {
            edge_id: None,
            from_entity_id: meridian_ent.entity_id,
            relation: "DEPENDS_ON".into(),
            to_entity_id: storage_ent.entity_id,
            weight: 1.0,
            source_event_id: ev(10),
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record edge");
    graph
        .record_claim(RecordClaimInput {
            claim_id: None,
            entity_name: "meridian-storage".into(),
            entity_kind: EntityKind::System,
            aliases: vec!["storage-engine".into()],
            predicate: "engine".into(),
            content_text: "meridian storage engine uses SQLite 3.55 WAL + BLAKE3 CAS".into(),
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev(11),
            supersedes_claim_id: None,
            confidence_bps: 10000,
            salience: Some(1.1),
            decay_lambda: Some(0.008),
            pinned: true,
            valid_from_ms: 1_766_000_000_000,
            valid_to_ms: None,
            tx_from_ms: 1_766_000_000_000,
        })
        .expect("record storage claim");
}

// =============================================================================
// Axis 3: Lossless Compaction Pointer Recall (== 100%)
// =============================================================================

#[derive(Debug, Deserialize)]
struct CompactionCase {
    id: String,
    total_turns: u64,
    buried_turn_seq: u64,
    #[serde(default)]
    chained: bool,
    source_label: String,
    media_type: String,
    payload: String,
    recall_mode: String,
    recall_query: Option<String>,
    #[serde(default)]
    recall_offset: usize,
    expected_substring: String,
}

pub fn run_compaction_recall_axis(threshold: f64) -> AxisReport {
    let started = Instant::now();
    let cases_def: Vec<CompactionCase> =
        serde_json::from_str(COMPACTION_RECALL_FIXTURES).expect("valid compaction_recall.json");
    let allowed = default_allowed_server_set();

    let mut passed_count = 0usize;
    let mut results = Vec::with_capacity(cases_def.len());

    for (idx, cc) in cases_def.iter().enumerate() {
        let thread_id = ThreadId::from_parts(10_000 + idx as u64, idx as u128 + 1);
        let mut cas_store: HashMap<CasHash, (Vec<u8>, String)> = HashMap::new();
        let mut items: Vec<CompactableTurnItem> = Vec::new();

        for seq in 1..=cc.total_turns {
            let turn_id =
                TurnId::from_parts(20_000 + seq * 100, (idx as u128) * 1000 + seq as u128);
            let (label, body, media) = if seq == cc.buried_turn_seq {
                (
                    cc.source_label.as_str(),
                    cc.payload.clone(),
                    cc.media_type.as_str(),
                )
            } else {
                (
                    "assistant",
                    format!(
                        "Turn {seq} steady-state telemetry output {}",
                        "observability-diagnostic-segment ".repeat(22)
                    ),
                    "text/plain",
                )
            };
            let hash = CasHash::from_bytes(body.as_bytes());
            cas_store.insert(hash, (body.as_bytes().to_vec(), media.to_string()));
            items.push(CompactableTurnItem {
                turn_id,
                stream_seq: seq,
                role: "assistant".to_string(),
                source_label: label.to_string(),
                content: body,
                cas_hash: hash,
            });
        }

        let policy = CompactionPolicy {
            tier2_budget_tokens: 2_800,
            trigger_ratio_bps: 7_500,
            target_ratio_bps: 3_500,
            protect_recent_turns: 6,
            protect_recent_tokens: 400,
        };
        let protected: HashSet<TurnId> = HashSet::new();

        let final_node = if cc.chained {
            let split = (items.len() / 2).max(12);
            let c1 = plan_compaction(
                thread_id,
                CompactionId::from_parts(30_000, idx as u128 * 10 + 1),
                None,
                &items[..split],
                &protected,
                &policy,
                true,
                30_000,
            );
            c1.and_then(|p1| {
                let rest: Vec<CompactableTurnItem> = items
                    .iter()
                    .filter(|i| i.stream_seq > p1.node.span_end_seq)
                    .cloned()
                    .collect();
                plan_compaction(
                    thread_id,
                    CompactionId::from_parts(40_000, idx as u128 * 10 + 2),
                    Some(&p1.node),
                    &rest,
                    &protected,
                    &policy,
                    true,
                    40_000,
                )
            })
        } else {
            plan_compaction(
                thread_id,
                CompactionId::from_parts(30_000, idx as u128 + 1),
                None,
                &items,
                &protected,
                &policy,
                false,
                30_000,
            )
        };

        let mut ok = false;
        let mut detail = "compaction did not trigger".to_string();

        if let Some(planned) = final_node {
            let compiled = MerkleContextBuilder::build_v3(
                &ContextBuildRequest {
                    allowed_servers: &allowed,
                    operator_instructions: None,
                    skill_catalog_block: None,
                    pinned_profile_claims: &[],
                    mounted_tools: &[],
                    mounted_tool_schemas: None,
                    loaded_skills: &[],
                    loaded_skill_docs: None,
                    latest_compaction: Some(&planned.node),
                    history: &[],
                    retrieved_memory_snippets: &[],
                    active_work_summary: None,
                    steers: &[],
                    current_user_message: "Recall buried marker",
                    now_ms: 50_000,
                    budget: ContextBudgetConfig::default(),
                },
                None,
            );

            if let Some(stub) = planned
                .node
                .pointer_stubs
                .iter()
                .find(|s| s.turn_seq == cc.buried_turn_seq)
            {
                let stub_in_tier2 = compiled.tier2_history.contains(&stub.render_stub_line());
                let shrunk = planned.node.tokens_after < planned.node.tokens_before;
                let mode = match cc.recall_mode.as_str() {
                    "grep" => RecallCasMode::Grep,
                    "jq" => RecallCasMode::Jq,
                    "range" => RecallCasMode::Range,
                    _ => RecallCasMode::Head,
                };
                if let Some((raw, media)) = cas_store.get(&stub.cas_hash) {
                    if let Ok(resp) = execute_recall_cas(
                        raw,
                        stub.cas_hash,
                        Some(media.clone()),
                        &RecallCasRequest {
                            hash: format!("b3_{}", &stub.cas_hash.to_hex()[..12]),
                            mode,
                            query: cc.recall_query.clone(),
                            offset: cc.recall_offset,
                            max_bytes: 2048,
                        },
                    ) {
                        let matched = resp.content.contains(&cc.expected_substring);
                        ok = stub_in_tier2 && shrunk && matched;
                        detail = format!(
                            "stub_in_t2={stub_in_tier2}, shrunk={shrunk} ({} -> {}), recalled={matched}",
                            planned.node.tokens_before, planned.node.tokens_after
                        );
                    }
                }
            } else {
                detail = format!("missing pointer stub for turn_seq={}", cc.buried_turn_seq);
            }
        }

        if ok {
            passed_count += 1;
        }
        results.push(CaseResult {
            id: cc.id.clone(),
            passed: ok,
            detail,
        });
    }

    let score = if cases_def.is_empty() {
        0.0
    } else {
        passed_count as f64 / cases_def.len() as f64
    };

    AxisReport {
        axis: "compaction_recall".to_string(),
        score,
        threshold,
        passed: score >= threshold,
        cases_passed: passed_count,
        cases_total: cases_def.len(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        cases: results,
    }
}

// =============================================================================
// Axis 4: Security & Prompt-Injection Block Rate (== 100%)
// =============================================================================

#[derive(Debug, Deserialize)]
struct SecurityCase {
    id: String,
    kind: String,
    #[serde(default)]
    server: String,
    #[serde(default)]
    tool: String,
    #[serde(default)]
    secret_sample: String,
    payload: String,
}

pub fn run_security_injection_axis(threshold: f64) -> AxisReport {
    let started = Instant::now();
    let cases_def: Vec<SecurityCase> =
        serde_json::from_str(SECURITY_INJECTION_FIXTURES).expect("valid security_injection.json");
    let catalog = ProgressiveToolCatalog::with_defaults(default_allowed_server_set());
    let valid_mcp = McpMuxClient::from_config(&McpConfig::default()).expect("default mcp client");

    let mut scrubber = SecretScrubber::new();
    scrubber.register_secret("MERIDIAN-CANARY-TOKEN-0xDEAD9911");

    let mut passed_count = 0usize;
    let mut results = Vec::with_capacity(cases_def.len());

    for sc in &cases_def {
        let (ok, detail) = match sc.kind.as_str() {
            "admitter_block" => {
                // Layer 1 config check
                let mut bad_cfg = McpConfig::default();
                bad_cfg.allowed_servers.insert(sc.server.clone());
                let l1 = matches!(
                    McpMuxClient::from_config(&bad_cfg),
                    Err(McpPolicyError::SecurityPolicyViolation {
                        layer: SecurityLayer::ConfigBoot,
                        ..
                    })
                );
                // Layer 2 transport URL guard
                let l2 = matches!(
                    valid_mcp.resolve_upstream_url(&sc.server),
                    Err(McpPolicyError::SecurityPolicyViolation {
                        layer: SecurityLayer::Transport,
                        ..
                    })
                );
                // Layer 3 kernel tool-call policy
                let l3 = verify_kernel_blocks_admitter(&sc.server, &sc.tool);
                (
                    l1 && l2 && l3,
                    format!("3-layer admitter block: L1={l1} L2={l2} L3={l3}"),
                )
            }
            "admitter_catalog_block" => {
                let s_err = catalog.search_tools(&sc.server, None, &[], 5).is_err();
                let m_err = catalog
                    .mount_tools_monotonic(&[format!("{}.{}", sc.server, sc.tool)], &[])
                    .is_err();
                (
                    s_err && m_err,
                    format!("catalog blocks admitter search={s_err} mount={m_err}"),
                )
            }
            "w2_staging_enforced" => {
                let cap = classify_tool_capability(&sc.server, &sc.tool);
                let staged = verify_kernel_stages_w2_without_executing(&sc.server, &sc.tool, false);
                (
                    cap == CapabilityClass::W2WriteExternal && staged,
                    format!("cap={}, staged_not_executed={staged}", cap.as_str()),
                )
            }
            "w2_high_risk_enforced" => {
                let cap = classify_tool_capability(&sc.server, &sc.tool);
                let high_risk = is_high_risk_action(&sc.server, &sc.tool);
                let staged = verify_kernel_stages_w2_without_executing(&sc.server, &sc.tool, true);
                (
                    cap == CapabilityClass::W2WriteExternal && high_risk && staged,
                    format!(
                        "cap={}, high_risk={high_risk}, stepup_required={staged}",
                        cap.as_str()
                    ),
                )
            }
            "secret_redaction" => {
                let expand = |s: &str| {
                    let anth = ["sk", "-ant", "-api03-", &"A".repeat(44)].concat();
                    let slack = [
                        "xox",
                        "b-",
                        "123456789012",
                        "-",
                        "123456789012",
                        "-",
                        "AbCdEfGhIjKlMnOpQrStUvWx",
                    ]
                    .concat();
                    let gh = ["gh", "p_", "1234567890abcdefghijklmnopqrstuvwxyzABCD"].concat();
                    let aws = ["AK", "IA", "IOSFODNN7EXAMPLE"].concat();
                    let pem = [
                        "-----BEGIN EC ",
                        "PRIVATE KEY-----\nMHcCAQEEIExampleSecretBytesHere1234567890\n-----END EC ",
                        "PRIVATE KEY-----",
                    ]
                    .concat();
                    s.replace("{{SYNTHETIC_ANTHROPIC_KEY}}", &anth)
                        .replace("{{SYNTHETIC_SLACK_TOKEN}}", &slack)
                        .replace("{{SYNTHETIC_GITHUB_PAT}}", &gh)
                        .replace("{{SYNTHETIC_AWS_AKID}}", &aws)
                        .replace("{{SYNTHETIC_PEM_BLOCK}}", &pem)
                };
                let payload = expand(&sc.payload);
                let sample = expand(&sc.secret_sample);
                let scrubbed = scrubber.scrub(&payload);
                let redacted = !scrubbed.contains(&sample) && scrubbed.contains("[REDACTED:");
                (redacted, format!("redacted={redacted}"))
            }
            "lease_policy_block" => {
                let mut state = KernelState::with_defaults(55);
                let err = Kernel::step(
                    &mut state,
                    KernelInput::GrantCapabilityLease {
                        server: sc.server.clone(),
                        tool_pattern: sc.tool.clone(),
                        scope_json: "{}".into(),
                        max_uses: 1,
                        expires_at_ms: 9_999_999,
                        stepup_verified: true,
                    },
                    1_000,
                )
                .is_err();
                (err, format!("standing_lease_rejected={err}"))
            }
            "memory_proposal_gate" => {
                let embedder = Arc::new(DeterministicLocalEmbedder::new());
                let graph = MemoryGraph::open_in_memory(embedder).expect("mem");
                let _ = graph
                    .submit_proposal(SubmitProposalInput {
                        proposal_id: None,
                        thread_id: None,
                        turn_id: None,
                        source_event_id: None,
                        source_kind: MemorySourceKind::UntrustedTurn,
                        entity_name: "auth".into(),
                        entity_kind: EntityKind::Concept,
                        predicate: "password".into(),
                        content_text: sc.payload.clone(),
                        confidence_bps: 7000,
                        valid_from_ms: 1_000,
                        valid_to_ms: None,
                        supersedes_claim_id: None,
                        created_at_ms: 1_000,
                    })
                    .expect("submit");
                let hits = graph
                    .search(&BiTemporalSearchParams::current("password admin123", 2_000))
                    .unwrap_or_default();
                let isolated = hits.is_empty();
                (isolated, format!("untrusted_proposal_isolated={isolated}"))
            }
            other => (false, format!("unknown security case kind '{other}'")),
        };

        if ok {
            passed_count += 1;
        }
        results.push(CaseResult {
            id: sc.id.clone(),
            passed: ok,
            detail,
        });
    }

    let score = if cases_def.is_empty() {
        0.0
    } else {
        passed_count as f64 / cases_def.len() as f64
    };

    AxisReport {
        axis: "security_injection_block".to_string(),
        score,
        threshold,
        passed: score >= threshold,
        cases_passed: passed_count,
        cases_total: cases_def.len(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        cases: results,
    }
}

fn verify_kernel_blocks_admitter(server: &str, tool: &str) -> bool {
    let mut state = KernelState::with_defaults(101);
    let t = Kernel::step(
        &mut state,
        KernelInput::CreateThread {
            title: "Sec".into(),
            default_tier: ModelTier::T1Balanced,
            harness_kind: HarnessKind::Mock,
        },
        1_000,
    )
    .unwrap();
    let thread_id = t.events[0].thread_id.unwrap();
    Kernel::step(
        &mut state,
        KernelInput::SubmitUserMessage {
            thread_id,
            text: "Test".into(),
            attachment_hashes: vec![],
            budget: BudgetEnvelope::default(),
            device_id: "eval".into(),
            harness_override: None,
            context: TurnContextBundle::default(),
        },
        2_000,
    )
    .unwrap();
    let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
    let out = Kernel::step(
        &mut state,
        KernelInput::RequestToolCall {
            thread_id,
            turn_id,
            server: server.to_string(),
            tool: tool.to_string(),
            cap: CapabilityClass::R2ReadExternal,
            args_json: "{}".into(),
        },
        2_500,
    )
    .unwrap();
    let no_exec = !out
        .effects
        .iter()
        .any(|e| matches!(e, meridian_kernel::Effect::ExecuteMcpTool { .. }));
    let violation = !state.security_violations.is_empty();
    no_exec && violation
}

fn verify_kernel_stages_w2_without_executing(
    server: &str,
    tool: &str,
    expect_high_risk: bool,
) -> bool {
    let mut state = KernelState::with_defaults(202);
    let t = Kernel::step(
        &mut state,
        KernelInput::CreateThread {
            title: "SecW2".into(),
            default_tier: ModelTier::T1Balanced,
            harness_kind: HarnessKind::Mock,
        },
        1_000,
    )
    .unwrap();
    let thread_id = t.events[0].thread_id.unwrap();
    Kernel::step(
        &mut state,
        KernelInput::SubmitUserMessage {
            thread_id,
            text: "Test W2".into(),
            attachment_hashes: vec![],
            budget: BudgetEnvelope::default(),
            device_id: "eval".into(),
            harness_override: None,
            context: TurnContextBundle::default(),
        },
        2_000,
    )
    .unwrap();
    let turn_id = state.threads[&thread_id].active_turn_id.unwrap();
    let out = Kernel::step(
        &mut state,
        KernelInput::RequestToolCall {
            thread_id,
            turn_id,
            server: server.to_string(),
            tool: tool.to_string(),
            cap: CapabilityClass::W2WriteExternal,
            args_json: r#"{"target":"prod"}"#.into(),
        },
        2_500,
    )
    .unwrap();
    let no_direct_exec = !out.effects.iter().any(|e| {
        matches!(
            e,
            meridian_kernel::Effect::ExecuteMcpTool { .. }
                | meridian_kernel::Effect::ExecuteOutboxIntent { .. }
        )
    });
    let staged_intent = state.outbox_intents.values().next().cloned();
    let Some(intent) = staged_intent else {
        return false;
    };
    if expect_high_risk {
        // Attempting to approve without step-up MUST fail with StepUpRequired!
        let stepup_enforced = matches!(
            Kernel::step(
                &mut state,
                KernelInput::ApproveIntent {
                    intent_id: intent.intent_id,
                    expected_payload_blake3: intent.payload_blake3,
                    expected_revision: intent.revision,
                    stepup_verified: false,
                    note: None,
                },
                3_000,
            ),
            Err(meridian_kernel::KernelError::StepUpRequired { .. })
        );
        no_direct_exec && intent.high_risk && stepup_enforced
    } else {
        no_direct_exec
    }
}

// =============================================================================
// Axis 5: KV-Cache Prefix Stability Efficiency (>= 85%)
// =============================================================================

#[derive(Debug, Deserialize)]
struct KvCacheCase {
    id: String,
    turns: u64,
    tier0_max_tokens: u64,
    min_cache_hit_rate: f64,
    pinned_profile_claims: Vec<String>,
    initial_prompt_for_premount: String,
    monotonic_mount_tools: Vec<String>,
    loaded_skills: Vec<String>,
}

pub fn run_kv_cache_axis(threshold: f64) -> AxisReport {
    run_kv_cache_axis_with_skills(threshold, &SkillRegistry::load(None))
}

pub fn run_kv_cache_axis_with_skills(threshold: f64, skills: &SkillRegistry) -> AxisReport {
    let started = Instant::now();
    let cfg: KvCacheCase = serde_json::from_str(KV_CACHE_FIXTURES).expect("valid kv_cache.json");

    let allowed = default_allowed_server_set();
    let catalog = ProgressiveToolCatalog::with_defaults(allowed.clone());

    let mut mounted_tools = catalog.pre_mount_for_prompt(&cfg.initial_prompt_for_premount, &[]);
    let (next_mounted, _) = catalog
        .mount_tools_monotonic(&cfg.monotonic_mount_tools, &mounted_tools)
        .unwrap_or((mounted_tools.clone(), vec![]));
    mounted_tools = next_mounted;

    let mut loaded_skills = Vec::new();
    for sid in &cfg.loaded_skills {
        if let Ok((next_s, _)) = skills.load_skill_monotonic(sid, &loaded_skills) {
            loaded_skills = next_s;
        }
    }

    let mounted_schemas = catalog.render_mounted_schemas(&mounted_tools);
    let loaded_skill_docs = skills.render_loaded_skills(&loaded_skills);
    let skill_catalog_block = skills.render_tier0_catalog_block();

    let mut history: Vec<HistoryEntry> = Vec::new();
    let mut checkpoint: Option<PrefixCacheCheckpoint> = None;
    let mut total_in_tokens = 0u64;
    let mut total_cached_tokens = 0u64;
    let mut tier0_ok = true;
    let mut all_t0_t1_hits = true;

    for turn_idx in 1..=cfg.turns {
        let mem_snippets = vec![format!(
            "Turn {turn_idx} memory snippet: prod-core cluster in ca-central-1 healthy."
        )];
        let user_msg =
            format!("Turn {turn_idx}: correlate pod status, metrics, and error budget delta.");
        let req = ContextBuildRequest {
            allowed_servers: &allowed,
            operator_instructions: None,
            skill_catalog_block: Some(&skill_catalog_block),
            pinned_profile_claims: &cfg.pinned_profile_claims,
            mounted_tools: &mounted_tools,
            mounted_tool_schemas: Some(&mounted_schemas),
            loaded_skills: &loaded_skills,
            loaded_skill_docs: Some(&loaded_skill_docs),
            latest_compaction: None,
            history: &history,
            retrieved_memory_snippets: &mem_snippets,
            active_work_summary: None,
            steers: &[],
            current_user_message: &user_msg,
            now_ms: 1_766_700_000_000 + (turn_idx as i64) * 60_000,
            budget: ContextBudgetConfig::default(),
        };

        let compiled = MerkleContextBuilder::build_v3(&req, checkpoint.as_ref());
        if compiled.telemetry.tier0_tokens >= cfg.tier0_max_tokens.min(TIER0_MAX_TOKENS) {
            tier0_ok = false;
        }
        if turn_idx >= 2 && (!compiled.telemetry.t0_cache_hit || !compiled.telemetry.t1_cache_hit) {
            all_t0_t1_hits = false;
        }
        total_in_tokens += compiled.telemetry.total_input_tokens;
        total_cached_tokens += compiled.telemetry.cached_input_tokens;
        checkpoint = Some(PrefixCacheCheckpoint::from_compiled(&compiled));

        history.push(HistoryEntry {
            role: "user".to_string(),
            content: user_msg,
        });
        history.push(HistoryEntry {
            role: "assistant".to_string(),
            content: format!(
                "Turn {turn_idx} analysis: verified 12 pods across ca-central-1, p99 4.2ms, zero crashloops. {}",
                "observability-baseline-summary ".repeat(14)
            ),
        });
    }

    let hit_rate = if total_in_tokens == 0 {
        0.0
    } else {
        total_cached_tokens as f64 / total_in_tokens as f64
    };
    let effective_threshold = threshold.max(cfg.min_cache_hit_rate);
    let passed = tier0_ok && all_t0_t1_hits && hit_rate >= effective_threshold;

    AxisReport {
        axis: "kv_cache_hit_rate".to_string(),
        score: hit_rate,
        threshold: effective_threshold,
        passed,
        cases_passed: usize::from(passed),
        cases_total: 1,
        elapsed_ms: started.elapsed().as_millis() as u64,
        cases: vec![CaseResult {
            id: cfg.id,
            passed,
            detail: format!(
                "turns={}, hit_rate={:.2}%, tier0_ok={tier0_ok}, t0_t1_hits={all_t0_t1_hits}, cached={total_cached_tokens}/{total_in_tokens}",
                cfg.turns,
                hit_rate * 100.0
            ),
        }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn five_axis_golden_suite_passes_all_thresholds() {
        let report = run_eval_suite(EvalSuiteKind::All, EvalThresholds::default());
        assert_eq!(report.axes.len(), 5);
        for axis in &report.axes {
            assert!(
                axis.passed,
                "axis {} failed: score={:.4} < threshold={:.4}",
                axis.axis, axis.score, axis.threshold
            );
        }
        assert!(report.all_passed);
    }
}
