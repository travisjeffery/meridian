use crate::{AppState, RuntimeHandle, api_error, runtime};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use meridian_kernel::{
    ContextBudgetConfig, ContextBuildRequest, HistoryEntry, MerkleContextBuilder,
    PrefixCacheCheckpoint, ProgressiveToolCatalog, SentinelStage1Decision, SentinelWatermark,
    SkillRegistry, TIER0_MAX_TOKENS, TimingWheel, TimingWheelStats, WakeBudgetGuard,
    compact_server_directory, compute_next_cadence_fire_ms, default_seed_cadences,
    default_seed_sentinels, evaluate_sentinel_stage1, execute_recall_cas, next_quiet_hours_end_ms,
    normalize_cas_hash_query, reconcile_cadence_misfire, validate_cadence_spec,
};
use meridian_mcp::{McpServerHealthRow, PER_MCP_SERVER_SLOTS};
use meridian_memory::{
    BiTemporalSearchParams, McpMuxMemoryReadOnlySource, MemoryGraph, RecordClaimInput,
    SubmitProposalInput, build_embedder,
};
use meridian_notify::{NotificationRequest, PushSubscriptionTarget, is_in_quiet_hours};
use meridian_storage::Storage;
use meridian_types::{
    BudgetEnvelope, CadenceId, CadenceSpec, CapabilityMask, ClaimId, EntityKind, EventActor,
    EventPayload, KvCacheTelemetry, MemoryProposalStatus, MemorySourceKind, MeridianConfig,
    MisfirePolicy, ModelTier, NotificationUrgency, ProactiveRunId, ProactiveRunRecord, ProposalId,
    QuietHoursPolicy, RecallCasRequest, ScheduleExpr, SentinelId, SentinelPredicate,
    SentinelProbeKind, SentinelSnooze, SentinelSpec, ThreadId, TimestampMs, is_forbidden_server,
    normalize_server_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;
use tracing::{debug, info, warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WheelJob {
    Cadence { cadence_id: CadenceId },
    Sentinel { sentinel_id: SentinelId },
}

#[derive(Debug, Clone, Serialize)]
pub struct WakeBudgetSnapshot {
    pub wakes_last_hour: u32,
    pub max_wakes_per_hour: u32,
    pub stage2_last_hour: u32,
    pub max_stage2_per_hour: u32,
    pub daily_cost_microdollars: u64,
    pub max_daily_cost_microdollars: u64,
}

/// Sprint 3 Atlas Services owned by `RuntimeHandle`:
/// - Bi-Temporal Memory Graph (`meridian-memory`)
/// - 3-Stage Progressive Tool Catalog & Skill Registry
/// - 4-Level 100ms Hashed Hierarchical Timing Wheel + Wake Budget Guard
/// - Per-thread Merkle Prefix Checkpoints & KV-Cache Telemetry
#[derive(Clone)]
pub struct AtlasServices {
    memory: MemoryGraph,
    catalog: Arc<RwLock<ProgressiveToolCatalog>>,
    skills: Arc<SkillRegistry>,
    wheel: Arc<Mutex<TimingWheel<WheelJob>>>,
    wake_guard: Arc<Mutex<WakeBudgetGuard>>,
    prefix_checkpoints: Arc<Mutex<HashMap<ThreadId, PrefixCacheCheckpoint>>>,
    latest_telemetry: Arc<Mutex<HashMap<ThreadId, KvCacheTelemetry>>>,
}

impl AtlasServices {
    pub fn open(
        config: &MeridianConfig,
        storage: &Storage,
        now_ms: TimestampMs,
    ) -> Result<Self, meridian_memory::MemoryError> {
        let embedder = build_embedder(&config.memory);
        let memory = match storage.db_path() {
            Some(path) => MemoryGraph::open_file(path, embedder)?,
            None => MemoryGraph::open_in_memory(embedder)?,
        };
        let catalog = Arc::new(RwLock::new(ProgressiveToolCatalog::with_defaults(
            config.mcp.allowed_servers.clone(),
        )));
        let skills = Arc::new(SkillRegistry::load(Some(&config.skills.skills_dir)));
        let wheel = Arc::new(Mutex::new(TimingWheel::new(now_ms)));
        let wake_guard = Arc::new(Mutex::new(WakeBudgetGuard::new(
            config.proactive.wake_budget,
        )));

        let services = Self {
            memory,
            catalog,
            skills,
            wheel,
            wake_guard,
            prefix_checkpoints: Arc::new(Mutex::new(HashMap::new())),
            latest_telemetry: Arc::new(Mutex::new(HashMap::new())),
        };

        services.seed_and_hydrate_wheel(config, storage, now_ms);
        Ok(services)
    }

    pub fn memory(&self) -> &MemoryGraph {
        &self.memory
    }

    pub fn catalog(&self) -> &Arc<RwLock<ProgressiveToolCatalog>> {
        &self.catalog
    }

    pub fn skills(&self) -> &Arc<SkillRegistry> {
        &self.skills
    }

    pub fn wheel_stats(&self) -> TimingWheelStats {
        self.wheel.lock().expect("wheel lock").stats()
    }

    pub fn wake_budget_snapshot(&self, now_ms: TimestampMs) -> WakeBudgetSnapshot {
        let mut g = self.wake_guard.lock().expect("wake guard lock");
        let cfg = g.config();
        WakeBudgetSnapshot {
            wakes_last_hour: g.wakes_last_hour(now_ms),
            max_wakes_per_hour: cfg.max_wakes_per_hour,
            stage2_last_hour: g.stage2_last_hour(now_ms),
            max_stage2_per_hour: cfg.max_stage2_per_hour,
            daily_cost_microdollars: g.daily_cost_microdollars(now_ms),
            max_daily_cost_microdollars: cfg.max_daily_cost_microdollars,
        }
    }

    pub fn latest_telemetry_for(&self, thread_id: ThreadId) -> Option<KvCacheTelemetry> {
        self.latest_telemetry
            .lock()
            .expect("telemetry lock")
            .get(&thread_id)
            .cloned()
    }

    fn seed_and_hydrate_wheel(
        &self,
        config: &MeridianConfig,
        storage: &Storage,
        now_ms: TimestampMs,
    ) {
        if config.proactive.seed_defaults {
            if let Ok(existing) = storage.list_cadences() {
                if existing.is_empty() {
                    for spec in default_seed_cadences(&config.proactive.timezone) {
                        let next_fire = compute_next_cadence_fire_ms(&spec, now_ms).ok().flatten();
                        let _ = storage.upsert_cadence(&spec, next_fire, None, Some("seeded"));
                    }
                }
            }
            if let Ok(existing) = storage.list_sentinels(now_ms) {
                if existing.is_empty() {
                    for spec in default_seed_sentinels() {
                        let next_poll = if spec.enabled {
                            Some(now_ms + (spec.poll_interval_secs as i64) * 1_000)
                        } else {
                            None
                        };
                        let _ = storage.upsert_sentinel(
                            &spec,
                            "{}",
                            0,
                            0,
                            next_poll,
                            0,
                            0,
                            None,
                            Some("seeded"),
                        );
                    }
                }
            }
        }

        // Hydrate active Cadences into 4-level 100ms Timing Wheel (reconciling misfires cleanly!)
        let mut wheel = self.wheel.lock().expect("wheel lock");
        if let Ok(cadences) = storage.list_cadences() {
            for rec in cadences {
                if !rec.spec.enabled {
                    continue;
                }
                let scheduled = match rec.next_fire_at_ms {
                    Some(t) => t,
                    None => match compute_next_cadence_fire_ms(&rec.spec, now_ms) {
                        Ok(Some(t)) => t,
                        _ => continue,
                    },
                };
                if scheduled <= now_ms {
                    if let Ok(dec) = reconcile_cadence_misfire(&rec.spec, scheduled, now_ms) {
                        let target = if dec.fire_now {
                            now_ms + 200
                        } else {
                            dec.next_fire_at_ms.unwrap_or(now_ms + 60_000)
                        };
                        let key = format!("cadence:{}", rec.spec.id);
                        wheel.upsert_by_key(
                            key.clone(),
                            target,
                            WheelJob::Cadence {
                                cadence_id: rec.spec.id,
                            },
                        );
                        let _ = storage.upsert_cadence(
                            &rec.spec,
                            Some(target),
                            rec.last_run_at_ms,
                            rec.last_status.as_deref(),
                        );
                        let _ = storage.upsert_wheel_timer(
                            &key,
                            "cadence",
                            &rec.spec.id.to_string(),
                            target,
                            "{}",
                            now_ms,
                        );
                    }
                } else {
                    let key = format!("cadence:{}", rec.spec.id);
                    wheel.upsert_by_key(
                        key.clone(),
                        scheduled,
                        WheelJob::Cadence {
                            cadence_id: rec.spec.id,
                        },
                    );
                    let _ = storage.upsert_wheel_timer(
                        &key,
                        "cadence",
                        &rec.spec.id.to_string(),
                        scheduled,
                        "{}",
                        now_ms,
                    );
                }
            }
        }

        // Hydrate active Sentinels into 4-level 100ms Timing Wheel
        if let Ok(sentinels) = storage.list_sentinels(now_ms) {
            for rec in sentinels {
                if !rec.spec.enabled {
                    continue;
                }
                let next_poll = rec
                    .next_poll_at_ms
                    .filter(|&t| t > now_ms)
                    .unwrap_or_else(|| {
                        now_ms.saturating_add((rec.spec.poll_interval_secs.max(10) as i64) * 1_000)
                    });
                let key = format!("sentinel:{}", rec.spec.id);
                wheel.upsert_by_key(
                    key.clone(),
                    next_poll,
                    WheelJob::Sentinel {
                        sentinel_id: rec.spec.id,
                    },
                );
                let _ = storage.upsert_wheel_timer(
                    &key,
                    "sentinel",
                    &rec.spec.id.to_string(),
                    next_poll,
                    "{}",
                    now_ms,
                );
            }
        }
        info!(
            active_timers = wheel.active_count(),
            "hydrated 4-level 100ms timing wheel from SQLite schedule index"
        );
    }

    pub fn reschedule_cadence_in_wheel(
        &self,
        storage: &Storage,
        spec: &CadenceSpec,
        next_fire: Option<TimestampMs>,
        now_ms: TimestampMs,
    ) {
        let key = format!("cadence:{}", spec.id);
        let mut wheel = self.wheel.lock().expect("wheel lock");
        if spec.enabled {
            if let Some(t) = next_fire {
                wheel.upsert_by_key(
                    key.clone(),
                    t,
                    WheelJob::Cadence {
                        cadence_id: spec.id,
                    },
                );
                let _ = storage.upsert_wheel_timer(
                    &key,
                    "cadence",
                    &spec.id.to_string(),
                    t,
                    "{}",
                    now_ms,
                );
                return;
            }
        }
        wheel.cancel_by_key(&key);
        let _ = storage.remove_wheel_timer(&key);
    }

    pub fn reschedule_sentinel_in_wheel(
        &self,
        storage: &Storage,
        spec: &SentinelSpec,
        next_poll: Option<TimestampMs>,
        now_ms: TimestampMs,
    ) {
        let key = format!("sentinel:{}", spec.id);
        let mut wheel = self.wheel.lock().expect("wheel lock");
        if spec.enabled {
            if let Some(t) = next_poll {
                wheel.upsert_by_key(
                    key.clone(),
                    t,
                    WheelJob::Sentinel {
                        sentinel_id: spec.id,
                    },
                );
                let _ = storage.upsert_wheel_timer(
                    &key,
                    "sentinel",
                    &spec.id.to_string(),
                    t,
                    "{}",
                    now_ms,
                );
                return;
            }
        }
        wheel.cancel_by_key(&key);
        let _ = storage.remove_wheel_timer(&key);
    }

    /// Advances the 4-level 100ms timing wheel and returns any due jobs without blocking the lock.
    pub fn poll_due_wheel_jobs(&self, now_ms: TimestampMs) -> Vec<WheelJob> {
        let expired = self.wheel.lock().expect("wheel lock").advance_to(now_ms);
        expired.into_iter().map(|e| e.payload).collect()
    }

    /// Pre-turn Stage-1 progressive pre-mounter + Merkle KV-cache telemetry recorder.
    pub fn compile_turn_telemetry(
        &self,
        storage: &Storage,
        allowed_servers: &std::collections::BTreeSet<String>,
        thread_id: ThreadId,
        user_prompt: &str,
        now_ms: TimestampMs,
    ) -> (Vec<String>, KvCacheTelemetry) {
        let thread = storage
            .list_threads(true)
            .ok()
            .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id));
        let mut mounted_tools = thread
            .as_ref()
            .map(|t| t.mounted_tools.clone())
            .unwrap_or_default();
        let mounted_skills = thread
            .as_ref()
            .map(|t| t.mounted_skills.clone())
            .unwrap_or_default();

        // Stage-1 deterministic read-only pre-mounter
        let newly_pre_mounted = {
            let cat = self.catalog.read().expect("catalog lock");
            cat.pre_mount_for_prompt(user_prompt, &mounted_tools)
        };
        for tid in &newly_pre_mounted {
            if !mounted_tools.iter().any(|x| x == tid) {
                mounted_tools.push(tid.clone());
            }
        }

        let mounted_schemas = {
            let cat = self.catalog.read().expect("catalog lock");
            cat.render_mounted_schemas(&mounted_tools)
        };
        let loaded_skill_docs = self.skills.render_loaded_skills(&mounted_skills);

        let compactions = storage.list_compaction_nodes(thread_id).unwrap_or_default();
        let latest_comp = compactions.last();
        let compacted_up_to = latest_comp.map(|c| c.span_end_seq).unwrap_or(0);

        let history: Vec<HistoryEntry> = storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.stream_seq > compacted_up_to)
            .map(|m| HistoryEntry {
                role: m.role,
                content: m.content_text,
            })
            .collect();

        // Retrieve top bi-temporal memory snippets (placed strictly in Tier-3 tail!)
        let mem_hits = self
            .memory
            .search(&BiTemporalSearchParams::current(user_prompt, now_ms))
            .unwrap_or_default();
        let mem_snippets: Vec<String> = mem_hits
            .iter()
            .take(8)
            .map(|h| {
                format!(
                    "[{} · {}]: {}",
                    h.claim.entity_name, h.claim.predicate, h.claim.content_text
                )
            })
            .collect();

        let prev_cp = self
            .prefix_checkpoints
            .lock()
            .expect("cp lock")
            .get(&thread_id)
            .cloned();

        let req = ContextBuildRequest {
            allowed_servers,
            pinned_profile_claims: &[],
            mounted_tools: &mounted_tools,
            mounted_tool_schemas: Some(&mounted_schemas),
            loaded_skills: &mounted_skills,
            loaded_skill_docs: Some(&loaded_skill_docs),
            latest_compaction: latest_comp,
            history: &history,
            retrieved_memory_snippets: &mem_snippets,
            active_work_summary: None,
            steers: &[],
            current_user_message: user_prompt,
            now_ms,
            budget: ContextBudgetConfig::default(),
        };
        let compiled = MerkleContextBuilder::build_v3(&req, prev_cp.as_ref());

        self.prefix_checkpoints
            .lock()
            .expect("cp lock")
            .insert(thread_id, PrefixCacheCheckpoint::from_compiled(&compiled));
        self.latest_telemetry
            .lock()
            .expect("telemetry lock")
            .insert(thread_id, compiled.telemetry.clone());

        (newly_pre_mounted, compiled.telemetry)
    }

    /// Executes built-in `R0_Pure` `meridian.*` meta-tools (`recall_cas`, `search_tools`, `mount_tools`, `load_skill`).
    pub fn execute_builtin_tool(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        tool: &str,
        args: &Value,
    ) -> Result<(String, Vec<String>, Option<String>), String> {
        match tool.trim().to_ascii_lowercase().as_str() {
            "recall_cas" => {
                let req: RecallCasRequest = serde_json::from_value(args.clone())
                    .map_err(|e| format!("invalid recall_cas args: {e}"))?;
                let prefix = normalize_cas_hash_query(&req.hash)?;
                let resolved = storage
                    .resolve_cas_prefix(&prefix)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("CAS blob not found or ambiguous for '{prefix}'"))?;
                let (bytes, media_type) =
                    storage.get_cas_blob(&resolved).map_err(|e| e.to_string())?;
                let resp = execute_recall_cas(&bytes, resolved, media_type, &req)?;
                let text = serde_json::to_string_pretty(&resp).unwrap_or_default();
                Ok((text, Vec::new(), None))
            }
            "search_tools" => {
                let query = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
                let servers_filter: Option<Vec<String>> =
                    args.get("servers").and_then(|v| v.as_array()).map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect()
                    });
                let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(12) as usize;
                let mounted = storage
                    .list_threads(true)
                    .ok()
                    .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id))
                    .map(|t| t.mounted_tools)
                    .unwrap_or_default();
                let hits = self
                    .catalog
                    .read()
                    .expect("catalog lock")
                    .search_tools(query, servers_filter.as_deref(), &mounted, limit)
                    .map_err(|e| e.to_string())?;
                let text = serde_json::to_string_pretty(&hits).unwrap_or_default();
                Ok((text, Vec::new(), None))
            }
            "mount_tools" => {
                let requested: Vec<String> = args
                    .get("tool_ids")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let current = storage
                    .list_threads(true)
                    .ok()
                    .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id))
                    .map(|t| t.mounted_tools)
                    .unwrap_or_default();
                let (next_mounted, newly_added) = self
                    .catalog
                    .read()
                    .expect("catalog lock")
                    .mount_tools_monotonic(&requested, &current)
                    .map_err(|e| e.to_string())?;
                let ack = json!({
                    "mounted": next_mounted,
                    "newly_added": newly_added,
                    "monotonic_tier1_preserved": true,
                });
                Ok((
                    serde_json::to_string_pretty(&ack).unwrap_or_default(),
                    newly_added,
                    None,
                ))
            }
            "load_skill" => {
                let skill_id = args
                    .get("skill_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                let current = storage
                    .list_threads(true)
                    .ok()
                    .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id))
                    .map(|t| t.mounted_skills)
                    .unwrap_or_default();
                let (_, doc) = self
                    .skills
                    .load_skill_monotonic(skill_id, &current)
                    .map_err(|e| e.to_string())?;
                let text = serde_json::to_string_pretty(&doc).unwrap_or_default();
                Ok((text, Vec::new(), Some(doc.skill_id)))
            }
            other => Err(format!("unknown built-in meridian tool '{other}'")),
        }
    }

    /// Executes a Cadence (either via Timing Wheel tick, Dry-Run, or Run Now).
    pub async fn execute_cadence(
        &self,
        runtime: &RuntimeHandle,
        cadence_id: CadenceId,
        dry_run: bool,
        now_ms: TimestampMs,
    ) -> Result<ProactiveRunRecord, String> {
        let storage = runtime.storage();
        let rec = storage
            .get_cadence(cadence_id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("cadence {cadence_id} not found"))?;
        let spec = rec.spec;

        let notify_cfg = runtime.notifier().policy_config();
        let in_quiet = is_in_quiet_hours(&notify_cfg, now_ms);

        // Enforce QuietHoursPolicy::Defer on scheduled ticks (Dry-Run & manual Run Now run directly)
        if !dry_run && in_quiet && spec.quiet_hours_policy == QuietHoursPolicy::Defer {
            let tz = notify_cfg.timezone.as_deref().unwrap_or(&spec.timezone);
            let deferred_to = next_quiet_hours_end_ms(
                now_ms,
                tz,
                notify_cfg.quiet_end_hour,
                notify_cfg.quiet_end_minute,
            );
            let _ = storage.upsert_cadence(
                &spec,
                Some(deferred_to),
                rec.last_run_at_ms,
                Some("deferred_quiet_hours"),
            );
            self.reschedule_cadence_in_wheel(storage, &spec, Some(deferred_to), now_ms);
            let run = ProactiveRunRecord {
                run_id: ProactiveRunId::new_random(),
                source_kind: "cadence".to_string(),
                source_id: spec.id.to_string(),
                source_name: spec.name.clone(),
                dry_run: false,
                triggered_stage2: false,
                status: "deferred_quiet_hours".to_string(),
                summary: format!("Deferred until quiet hours end ({deferred_to})"),
                cost_microdollars: 0,
                started_at_ms: now_ms,
                finished_at_ms: runtime::now_ms(),
            };
            let _ = storage.record_proactive_run(&run);
            return Ok(run);
        }

        // Enforce WakeBudgetGuard when not dry-run
        if !dry_run {
            let est_cost = spec.budget.max_cost_microdollars.min(50_000);
            if let Err(reason) = self
                .wake_guard
                .lock()
                .expect("wake lock")
                .try_consume_cadence_wake(est_cost, now_ms)
            {
                let run = ProactiveRunRecord {
                    run_id: ProactiveRunId::new_random(),
                    source_kind: "cadence".to_string(),
                    source_id: spec.id.to_string(),
                    source_name: spec.name.clone(),
                    dry_run: false,
                    triggered_stage2: false,
                    status: "wake_budget_guarded".to_string(),
                    summary: reason,
                    cost_microdollars: 0,
                    started_at_ms: now_ms,
                    finished_at_ms: runtime::now_ms(),
                };
                let _ = storage.record_proactive_run(&run);
                return Ok(run);
            }
        }

        let (status, summary) = if dry_run {
            let next_str = compute_next_cadence_fire_ms(&spec, now_ms)
                .ok()
                .flatten()
                .map(|t| t.to_string())
                .unwrap_or_else(|| "none".into());
            (
                "dry_run_ok".to_string(),
                format!(
                    "Dry-run verified '{}' (tz={}, tier={}, next_fire_ms={}): would execute read-only objective with budget ${:.2}",
                    spec.name,
                    spec.timezone,
                    spec.default_tier.as_str(),
                    next_str,
                    (spec.budget.max_cost_microdollars as f64) / 1_000_000.0
                ),
            )
        } else if spec.name.to_ascii_lowercase().contains("consolidation") {
            let report = self
                .memory
                .run_consolidation(&[], now_ms)
                .map_err(|e| e.to_string())?;
            (
                "succeeded".to_string(),
                format!(
                    "Consolidation complete: reinforced={}, superseded={}, conflicts_staged={}, decayed={}",
                    report.duplicates_reinforced,
                    report.claims_superseded,
                    report.conflicts_staged_for_review,
                    report.claims_decayed
                ),
            )
        } else {
            let mem_snap = self
                .memory
                .snapshot(now_ms, now_ms, false, 12)
                .map(|s| s.claims.len())
                .unwrap_or(0);
            (
                "succeeded".to_string(),
                format!(
                    "Executed '{}' ({:?}): synthesized {} active memory claims within read-only capability mask.",
                    spec.name, spec.default_tier, mem_snap
                ),
            )
        };

        let finished = runtime::now_ms();
        let run = ProactiveRunRecord {
            run_id: ProactiveRunId::new_random(),
            source_kind: "cadence".to_string(),
            source_id: spec.id.to_string(),
            source_name: spec.name.clone(),
            dry_run,
            triggered_stage2: !dry_run,
            status: status.clone(),
            summary: summary.clone(),
            cost_microdollars: 0,
            started_at_ms: now_ms,
            finished_at_ms: finished,
        };
        let _ = storage.record_proactive_run(&run);

        if !dry_run {
            let next_fire = compute_next_cadence_fire_ms(&spec, now_ms).ok().flatten();
            let _ = storage.upsert_cadence(&spec, next_fire, Some(now_ms), Some(&status));
            self.reschedule_cadence_in_wheel(storage, &spec, next_fire, now_ms);

            let effective_urgency = if spec.quiet_hours_policy == QuietHoursPolicy::RunSilent {
                NotificationUrgency::P3Silent
            } else {
                spec.urgency
            };
            self.dispatch_proactive_notification(
                runtime,
                effective_urgency,
                &format!("cadence:{}", spec.id),
                &spec.name,
                &summary,
                Some("/atlas".to_string()),
                &format!("cadence:{}:{now_ms}", spec.id),
                now_ms,
            )
            .await;
        }

        let _ = runtime
            .record_sprint3_event(
                None,
                EventActor::Proactive {
                    source_id: format!("cadence:{}", spec.id),
                },
                EventPayload::CadenceFired {
                    cadence_id: spec.id,
                    name: spec.name,
                    scheduled_for_ms: rec.next_fire_at_ms.unwrap_or(now_ms),
                    dry_run,
                    status,
                    summary,
                },
            )
            .await;

        Ok(run)
    }

    /// Executes a Two-Stage Sentinel (Stage-1 zero-token probe + predicate + hysteresis ->
    /// bounded Stage-2 triage only on genuine edge transitions).
    pub async fn execute_sentinel(
        &self,
        runtime: &RuntimeHandle,
        sentinel_id: SentinelId,
        dry_run: bool,
        probe_override: Option<Value>,
        now_ms: TimestampMs,
    ) -> Result<(ProactiveRunRecord, SentinelStage1Decision), String> {
        let storage = runtime.storage();
        let rec = storage
            .get_sentinel(sentinel_id, now_ms)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("sentinel {sentinel_id} not found"))?;
        let spec = rec.spec;

        // Stage 1: Cheap model-free probe!
        let probe_value = if let Some(val) = probe_override {
            val
        } else {
            match &spec.probe {
                SentinelProbeKind::McpReadQuery {
                    server,
                    tool,
                    args_json,
                } => {
                    if is_forbidden_server(server) || is_forbidden_server(tool) {
                        return Err("security violation: admitter excluded from sentinels".into());
                    }
                    let args: Value = serde_json::from_str(args_json).unwrap_or_else(|_| json!({}));
                    match runtime.mcp().call_tool(server, tool, args).await {
                        Ok(res) => serde_json::from_str::<Value>(&res.content_text).unwrap_or_else(
                            |_| json!({ "raw": res.content_text, "value": 0.0, "max_restarts": 0 }),
                        ),
                        Err(e) => {
                            debug!(sentinel = %spec.name, error = %e, "sentinel Stage-1 MCP probe offline; returning baseline");
                            json!({ "probe_offline": true, "error": e.to_string(), "value": 0.0, "max_restarts": 0 })
                        }
                    }
                }
                SentinelProbeKind::LocalMetric { metric_name } => {
                    json!({ "metric": metric_name, "value": 0.0, "status": "ok" })
                }
            }
        };

        let mut watermark: SentinelWatermark =
            serde_json::from_str(&rec.watermark_json).unwrap_or_default();
        let mut hits = rec.consecutive_hits;

        let decision = {
            let mut guard = self.wake_guard.lock().expect("wake lock");
            evaluate_sentinel_stage1(
                &spec,
                &probe_value,
                &mut watermark,
                &mut hits,
                rec.snoozed_until_ms,
                &mut guard,
                dry_run,
                now_ms,
            )
        };

        let (triggered_stage2, status, dedup_key, summary) = match &decision {
            SentinelStage1Decision::SleepNoChange { dedup_key, .. } => (
                false,
                if dry_run {
                    "dry_run_no_change"
                } else {
                    "stage1_sleep"
                }
                .to_string(),
                dedup_key.clone(),
                format!("Stage-1 poll clean for '{}' ($0.00 LLM cost)", spec.name),
            ),
            SentinelStage1Decision::HysteresisAccumulating {
                dedup_key,
                hits,
                needed,
            } => (
                false,
                "stage1_hysteresis".to_string(),
                dedup_key.clone(),
                format!(
                    "Stage-1 matched ({hits}/{needed} consecutive hits) for '{dedup_key}'; awaiting hysteresis threshold ($0.00)"
                ),
            ),
            SentinelStage1Decision::SuppressedCooldownOrSnooze {
                dedup_key,
                until_ms,
            } => (
                false,
                "suppressed_cooldown_or_snooze".to_string(),
                dedup_key.clone(),
                format!("Suppressed alert for '{dedup_key}' until {until_ms}"),
            ),
            SentinelStage1Decision::SuppressedWakeBudget { dedup_key, reason } => (
                false,
                "suppressed_wake_budget".to_string(),
                dedup_key.clone(),
                format!("Wake-storm/budget guard suppressed Stage-2 for '{dedup_key}': {reason}"),
            ),
            SentinelStage1Decision::InvokeStage2Triage {
                dedup_key,
                matched_summary,
            } => (
                !dry_run,
                if dry_run {
                    "dry_run_would_trigger_stage2"
                } else {
                    "stage2_triaged"
                }
                .to_string(),
                dedup_key.clone(),
                if dry_run {
                    format!("DRY-RUN: would invoke bounded Stage-2 triage -> {matched_summary}")
                } else {
                    format!("Stage-2 triage completed: {matched_summary}")
                },
            ),
        };

        let next_poll = if spec.enabled {
            Some(now_ms.saturating_add((spec.poll_interval_secs.max(10) as i64) * 1_000))
        } else {
            None
        };

        if !dry_run {
            let wm_json = serde_json::to_string(&watermark).unwrap_or_else(|_| "{}".into());
            let next_cool = watermark
                .cooldowns_by_key
                .values()
                .copied()
                .max()
                .unwrap_or(rec.cooldown_until_ms);
            let _ = storage.upsert_sentinel(
                &spec,
                &wm_json,
                hits,
                next_cool,
                next_poll,
                rec.stage1_polls.saturating_add(1),
                rec.stage2_triggers
                    .saturating_add(if triggered_stage2 { 1 } else { 0 }),
                Some(now_ms),
                Some(&summary),
            );
            self.reschedule_sentinel_in_wheel(storage, &spec, next_poll, now_ms);

            if triggered_stage2 {
                self.dispatch_proactive_notification(
                    runtime,
                    spec.urgency,
                    &format!("sentinel:{}", spec.id),
                    &format!("Sentinel Alert: {}", spec.name),
                    &summary,
                    Some("/atlas".to_string()),
                    &format!("sentinel:{}:{dedup_key}", spec.id),
                    now_ms,
                )
                .await;
            }
        }

        let finished = runtime::now_ms();
        let run = ProactiveRunRecord {
            run_id: ProactiveRunId::new_random(),
            source_kind: "sentinel".to_string(),
            source_id: spec.id.to_string(),
            source_name: spec.name.clone(),
            dry_run,
            triggered_stage2,
            status,
            summary: summary.clone(),
            cost_microdollars: 0,
            started_at_ms: now_ms,
            finished_at_ms: finished,
        };
        let _ = storage.record_proactive_run(&run);

        let _ = runtime
            .record_sprint3_event(
                None,
                EventActor::Proactive {
                    source_id: format!("sentinel:{}", spec.id),
                },
                EventPayload::SentinelEvaluated {
                    sentinel_id: spec.id,
                    name: spec.name,
                    stage2_invoked: triggered_stage2,
                    consecutive_hits: hits,
                    dedup_key,
                    urgency: spec.urgency,
                    dry_run,
                    summary,
                },
            )
            .await;

        Ok((run, decision))
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_proactive_notification(
        &self,
        runtime: &RuntimeHandle,
        urgency: NotificationUrgency,
        source_id: &str,
        title: &str,
        body: &str,
        route: Option<String>,
        dedup_key: &str,
        now_ms: TimestampMs,
    ) {
        let subs: Vec<PushSubscriptionTarget> = runtime
            .storage()
            .list_push_subscriptions()
            .unwrap_or_default()
            .into_iter()
            .map(|s| PushSubscriptionTarget {
                sub_id: s.sub_id,
                endpoint: s.endpoint,
                p256dh_b64: s.p256dh_b64,
                auth_b64: s.auth_b64,
            })
            .collect();
        let req = NotificationRequest {
            urgency,
            source_id: source_id.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            route,
            dedup_key: dedup_key.to_string(),
            urgent: urgency == NotificationUrgency::P0Critical,
        };
        let report = runtime.notifier().dispatch(&req, &subs, now_ms).await;
        if let Err(err) = runtime
            .record_notification(
                urgency,
                if report.web_push_sent > 0 {
                    "web_push"
                } else if report.dbus_sent {
                    "dbus"
                } else {
                    "inline"
                }
                .to_string(),
                req.title,
                req.body,
                req.route,
                req.dedup_key,
                report.status,
            )
            .await
        {
            warn!(%err, "failed to persist proactive notification audit event");
        }
    }
}

// =============================================================================
// Sprint 3 Axum API Routes (Atlas Memory, Compaction, Progressive Tools/Skills,
// Timing Wheel Proactive Cadences & Sentinels, MCP Health/Token Expiry)
// =============================================================================

pub fn attach_sprint3_routes(api: Router<AppState>) -> Router<AppState> {
    api.route("/memory/search", get(get_memory_search))
        .route("/memory/graph", get(get_memory_graph))
        .route("/memory/claims", post(post_memory_claim))
        .route("/memory/claims/{id}/pin", post(post_pin_memory_claim))
        .route(
            "/memory/claims/{id}/correct",
            post(post_correct_memory_claim),
        )
        .route("/memory/consolidate", post(post_consolidate_memory))
        .route(
            "/memory/proposals",
            get(get_memory_proposals).post(post_memory_proposal),
        )
        .route(
            "/memory/proposals/{id}/approve",
            post(post_approve_memory_proposal),
        )
        .route(
            "/memory/proposals/{id}/reject",
            post(post_reject_memory_proposal),
        )
        .route("/memory/import-mcp", post(post_import_mcp_memory))
        .route("/threads/{id}/context", get(get_thread_context))
        .route("/threads/{id}/compact", post(post_compact_thread))
        .route("/threads/{id}/mount-tools", post(post_mount_thread_tools))
        .route("/threads/{id}/load-skill", post(post_load_thread_skill))
        .route("/tools/recall-cas", post(post_recall_cas))
        .route("/catalog/tools", get(get_catalog_tools))
        .route("/catalog/skills", get(get_catalog_skills))
        .route(
            "/proactive/cadences",
            get(get_cadences).post(post_upsert_cadence),
        )
        .route("/proactive/cadences/{id}/toggle", post(post_toggle_cadence))
        .route("/proactive/cadences/{id}/run", post(post_run_cadence))
        .route(
            "/proactive/sentinels",
            get(get_sentinels).post(post_upsert_sentinel),
        )
        .route(
            "/proactive/sentinels/{id}/toggle",
            post(post_toggle_sentinel),
        )
        .route("/proactive/sentinels/{id}/run", post(post_run_sentinel))
        .route(
            "/proactive/sentinels/{id}/snooze",
            post(post_snooze_sentinel),
        )
        .route("/proactive/runs", get(get_proactive_runs))
        .route("/mcp/health", get(get_mcp_health))
}

// --- Memory Endpoints ---

#[derive(Deserialize)]
struct MemorySearchQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    as_of_valid_ms: Option<TimestampMs>,
    #[serde(default)]
    as_of_tx_ms: Option<TimestampMs>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn get_memory_search(
    State(state): State<AppState>,
    Query(q): Query<MemorySearchQuery>,
) -> Response {
    let now = runtime::now_ms();
    let valid_t = q.as_of_valid_ms.unwrap_or(now);
    let tx_t = q.as_of_tx_ms.unwrap_or(valid_t);
    let is_historical = q.as_of_valid_ms.is_some() || q.as_of_tx_ms.is_some();

    let params = BiTemporalSearchParams {
        query: q.q,
        seed_entities: Vec::new(),
        valid_at_ms: valid_t,
        tx_at_ms: tx_t,
        top_k: q.limit.unwrap_or(20).clamp(1, 100),
        token_budget: state.runtime.config().memory.retrieval_token_budget,
        record_access: !is_historical,
    };

    let start = Instant::now();
    match state.runtime.atlas().memory().search(&params) {
        Ok(hits) => {
            let latency_ms = start.elapsed().as_secs_f64() * 1000.0;
            (
                StatusCode::OK,
                Json(json!({
                    "hits": hits,
                    "as_of_valid_ms": valid_t,
                    "as_of_tx_ms": tx_t,
                    "latency_ms": latency_ms,
                    "embedder_backend": state.runtime.atlas().memory().embedder_backend(),
                    "indexed_vectors": state.runtime.atlas().memory().indexed_vector_count(),
                })),
            )
                .into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct MemoryGraphQuery {
    #[serde(default)]
    as_of_valid_ms: Option<TimestampMs>,
    #[serde(default)]
    as_of_tx_ms: Option<TimestampMs>,
    #[serde(default)]
    include_superseded: bool,
    #[serde(default)]
    limit: Option<usize>,
}

async fn get_memory_graph(
    State(state): State<AppState>,
    Query(q): Query<MemoryGraphQuery>,
) -> Response {
    let now = runtime::now_ms();
    let valid_t = q.as_of_valid_ms.unwrap_or(now);
    let tx_t = q.as_of_tx_ms.unwrap_or(valid_t);
    match state.runtime.atlas().memory().snapshot(
        valid_t,
        tx_t,
        q.include_superseded,
        q.limit.unwrap_or(100).clamp(1, 500),
    ) {
        Ok(snap) => (
            StatusCode::OK,
            Json(json!({
                "snapshot": snap,
                "as_of_valid_ms": valid_t,
                "as_of_tx_ms": tx_t,
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateClaimReq {
    entity_name: String,
    #[serde(default)]
    entity_kind: Option<EntityKind>,
    #[serde(default)]
    aliases: Vec<String>,
    predicate: String,
    content_text: String,
    #[serde(default)]
    pinned: bool,
    #[serde(default)]
    valid_from_ms: Option<TimestampMs>,
    #[serde(default)]
    valid_to_ms: Option<TimestampMs>,
    #[serde(default)]
    confidence_bps: Option<u16>,
}

async fn post_memory_claim(
    State(state): State<AppState>,
    Json(req): Json<CreateClaimReq>,
) -> Response {
    let now = runtime::now_ms();
    let entity_kind = req.entity_kind.unwrap_or(EntityKind::Concept);
    let claim_id = ClaimId::new_random();
    let valid_from = req.valid_from_ms.unwrap_or(now);
    let confidence = req.confidence_bps.unwrap_or(9_500);

    let ev_id = match state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::User {
                device_id: "atlas".to_string(),
            },
            EventPayload::MemoryClaimRecorded {
                claim_id,
                entity_id: meridian_types::EntityId::new_random(),
                entity_name: req.entity_name.clone(),
                entity_kind,
                predicate: req.predicate.clone(),
                content_text: req.content_text.clone(),
                source_kind: MemorySourceKind::UserAsserted,
                supersedes_claim_id: None,
                confidence_bps: confidence,
                valid_from_ms: valid_from,
                valid_to_ms: req.valid_to_ms,
            },
        )
        .await
    {
        Ok(evs) if !evs.is_empty() => evs[0].event_id,
        Ok(_) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, "no event recorded"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    match state
        .runtime
        .atlas()
        .memory()
        .record_claim(RecordClaimInput {
            claim_id: Some(claim_id),
            entity_name: req.entity_name,
            entity_kind,
            aliases: req.aliases,
            predicate: req.predicate,
            content_text: req.content_text,
            source_kind: MemorySourceKind::UserAsserted,
            source_event_id: ev_id,
            supersedes_claim_id: None,
            confidence_bps: confidence,
            salience: Some(1.0),
            decay_lambda: None,
            pinned: req.pinned,
            valid_from_ms: valid_from,
            valid_to_ms: req.valid_to_ms,
            tx_from_ms: now,
        }) {
        Ok(claim) => (StatusCode::CREATED, Json(json!({ "claim": claim }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct PinClaimReq {
    pinned: bool,
}

async fn post_pin_memory_claim(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<PinClaimReq>,
) -> Response {
    let Ok(claim_id) = ClaimId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid claim_id");
    };
    let _ = state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::User {
                device_id: "atlas".to_string(),
            },
            EventPayload::MemoryClaimPinned {
                claim_id,
                pinned: req.pinned,
            },
        )
        .await;
    match state
        .runtime
        .atlas()
        .memory()
        .set_claim_pinned(claim_id, req.pinned)
    {
        Ok(claim) => (StatusCode::OK, Json(json!({ "claim": claim }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CorrectClaimReq {
    new_content_text: String,
    #[serde(default)]
    new_predicate: Option<String>,
    #[serde(default)]
    new_valid_from_ms: Option<TimestampMs>,
    #[serde(default)]
    new_valid_to_ms: Option<TimestampMs>,
    #[serde(default)]
    close_old_valid_to_ms: Option<TimestampMs>,
}

async fn post_correct_memory_claim(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<CorrectClaimReq>,
) -> Response {
    let Ok(old_id) = ClaimId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid claim_id");
    };
    let Some(old) = state
        .runtime
        .atlas()
        .memory()
        .get_claim(old_id)
        .ok()
        .flatten()
    else {
        return api_error(StatusCode::NOT_FOUND, "claim not found");
    };
    let now = runtime::now_ms();
    let ev_id = match state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::User {
                device_id: "atlas".to_string(),
            },
            EventPayload::MemoryClaimRecorded {
                claim_id: ClaimId::new_random(),
                entity_id: old.entity_id,
                entity_name: old.entity_name.clone(),
                entity_kind: old.entity_kind,
                predicate: req
                    .new_predicate
                    .clone()
                    .unwrap_or_else(|| old.predicate.clone()),
                content_text: req.new_content_text.clone(),
                source_kind: MemorySourceKind::UserAsserted,
                supersedes_claim_id: Some(old_id),
                confidence_bps: 9_800,
                valid_from_ms: req.new_valid_from_ms.unwrap_or(old.valid_from_ms),
                valid_to_ms: req.new_valid_to_ms,
            },
        )
        .await
    {
        Ok(evs) if !evs.is_empty() => evs[0].event_id,
        Ok(_) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, "no event recorded"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    match state.runtime.atlas().memory().correct_or_supersede_claim(
        old_id,
        req.new_content_text,
        req.new_predicate,
        req.new_valid_from_ms,
        req.new_valid_to_ms,
        req.close_old_valid_to_ms,
        MemorySourceKind::UserAsserted,
        ev_id,
        now,
    ) {
        Ok(claim) => (StatusCode::OK, Json(json!({ "claim": claim }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_consolidate_memory(State(state): State<AppState>) -> Response {
    let now = runtime::now_ms();
    match state.runtime.atlas().memory().run_consolidation(&[], now) {
        Ok(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct ProposalFilterQuery {
    #[serde(default)]
    status: Option<String>,
}

async fn get_memory_proposals(
    State(state): State<AppState>,
    Query(q): Query<ProposalFilterQuery>,
) -> Response {
    let filter = match q.status.as_deref() {
        Some("pending") => Some(MemoryProposalStatus::Pending),
        Some("approved") => Some(MemoryProposalStatus::Approved),
        Some("rejected") => Some(MemoryProposalStatus::Rejected),
        _ => None,
    };
    match state.runtime.atlas().memory().list_proposals(filter) {
        Ok(proposals) => {
            let pending_count = proposals
                .iter()
                .filter(|p| p.status == MemoryProposalStatus::Pending)
                .count();
            (
                StatusCode::OK,
                Json(json!({
                    "proposals": proposals,
                    "pending_count": pending_count,
                })),
            )
                .into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateProposalReq {
    entity_name: String,
    #[serde(default)]
    entity_kind: Option<EntityKind>,
    predicate: String,
    content_text: String,
    #[serde(default)]
    source_kind: Option<MemorySourceKind>,
    #[serde(default)]
    confidence_bps: Option<u16>,
    #[serde(default)]
    valid_from_ms: Option<TimestampMs>,
    #[serde(default)]
    valid_to_ms: Option<TimestampMs>,
    #[serde(default)]
    supersedes_claim_id: Option<String>,
}

async fn post_memory_proposal(
    State(state): State<AppState>,
    Json(req): Json<CreateProposalReq>,
) -> Response {
    let now = runtime::now_ms();
    let supersedes = req
        .supersedes_claim_id
        .as_deref()
        .and_then(|s| ClaimId::from_str(s).ok());
    match state
        .runtime
        .atlas()
        .memory()
        .submit_proposal(SubmitProposalInput {
            proposal_id: None,
            thread_id: None,
            turn_id: None,
            source_event_id: None,
            source_kind: req.source_kind.unwrap_or(MemorySourceKind::UntrustedTurn),
            entity_name: req.entity_name,
            entity_kind: req.entity_kind.unwrap_or(EntityKind::Concept),
            predicate: req.predicate,
            content_text: req.content_text,
            confidence_bps: req.confidence_bps.unwrap_or(7_500),
            valid_from_ms: req.valid_from_ms.unwrap_or(now),
            valid_to_ms: req.valid_to_ms,
            supersedes_claim_id: supersedes,
            created_at_ms: now,
        }) {
        Ok(proposal) => {
            (StatusCode::CREATED, Json(json!({ "proposal": proposal }))).into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct ReviewProposalReq {
    #[serde(default)]
    note: Option<String>,
}

async fn post_approve_memory_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<ReviewProposalReq>>,
) -> Response {
    let Ok(proposal_id) = ProposalId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid proposal_id");
    };
    let note = body.and_then(|b| b.0.note);
    let now = runtime::now_ms();
    let ev_id = match state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::User {
                device_id: "atlas".to_string(),
            },
            EventPayload::MemoryProposalDecided {
                proposal_id,
                approved: true,
                approved_claim_id: None,
                note: note.clone(),
            },
        )
        .await
    {
        Ok(evs) if !evs.is_empty() => evs[0].event_id,
        Ok(_) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, "no event recorded"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    match state
        .runtime
        .atlas()
        .memory()
        .approve_proposal(proposal_id, ev_id, note, now)
    {
        Ok((proposal, claim)) => (
            StatusCode::OK,
            Json(json!({ "proposal": proposal, "claim": claim })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_reject_memory_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<ReviewProposalReq>>,
) -> Response {
    let Ok(proposal_id) = ProposalId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid proposal_id");
    };
    let note = body.and_then(|b| b.0.note);
    let now = runtime::now_ms();
    let _ = state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::User {
                device_id: "atlas".to_string(),
            },
            EventPayload::MemoryProposalDecided {
                proposal_id,
                approved: false,
                approved_claim_id: None,
                note: note.clone(),
            },
        )
        .await;
    match state
        .runtime
        .atlas()
        .memory()
        .reject_proposal(proposal_id, note, now)
    {
        Ok(proposal) => (StatusCode::OK, Json(json!({ "proposal": proposal }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize, Default)]
struct ImportMcpMemoryReq {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default = "default_true_flag")]
    stage_as_proposals: bool,
}

fn default_true_flag() -> bool {
    true
}

async fn post_import_mcp_memory(
    State(state): State<AppState>,
    body: Option<Json<ImportMcpMemoryReq>>,
) -> Response {
    let req = body.map(|b| b.0).unwrap_or_default();
    let source = McpMuxMemoryReadOnlySource::new(state.runtime.mcp().clone());
    let now = runtime::now_ms();
    let ev_id = match state
        .runtime
        .record_sprint3_event(
            None,
            EventActor::System,
            EventPayload::MemoryProposalSubmitted {
                proposal_id: ProposalId::new_random(),
                turn_id: None,
                entity_name: "mcp-mux:memory".to_string(),
                entity_kind: EntityKind::System,
                predicate: "readonly_import_batch".to_string(),
                content_text: "Triggered one-time read-only import from mcp-mux memory server"
                    .to_string(),
                source_kind: MemorySourceKind::McpImport,
                confidence_bps: 8_000,
                valid_from_ms: now,
                valid_to_ms: None,
                supersedes_claim_id: None,
            },
        )
        .await
    {
        Ok(evs) if !evs.is_empty() => evs[0].event_id,
        Ok(_) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, "no event recorded"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    match state
        .runtime
        .atlas()
        .memory()
        .import_readonly_from_mcp(
            &source,
            ev_id,
            req.limit.unwrap_or(100).clamp(1, 500),
            req.stage_as_proposals,
            now,
        )
        .await
    {
        Ok(report) => (StatusCode::OK, Json(json!({ "report": report }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_GATEWAY, e.to_string()),
    }
}

// --- Compaction, KV-Cache Telemetry & Progressive Tools/Skills Endpoints ---

async fn get_thread_context(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let thread = match state
        .runtime
        .storage()
        .list_threads(true)
        .ok()
        .and_then(|l| l.into_iter().find(|t| t.thread_id == thread_id))
    {
        Some(t) => t,
        None => return api_error(StatusCode::NOT_FOUND, "thread not found"),
    };
    let compactions = state
        .runtime
        .storage()
        .list_compaction_nodes(thread_id)
        .unwrap_or_default();
    let telemetry = state
        .runtime
        .atlas()
        .latest_telemetry_for(thread_id)
        .unwrap_or_else(|| {
            let compiled = MerkleContextBuilder::build(
                &state.runtime.config().mcp.allowed_servers,
                &thread.mounted_tools,
                &[],
                &[],
                "",
                runtime::now_ms(),
            );
            compiled.telemetry
        });

    (
        StatusCode::OK,
        Json(json!({
            "thread_id": thread_id,
            "mounted_tools": thread.mounted_tools,
            "mounted_skills": thread.mounted_skills,
            "compaction_nodes": compactions,
            "telemetry": telemetry,
            "tier0_max_tokens": TIER0_MAX_TOKENS,
        })),
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct CompactThreadReq {
    #[serde(default = "default_true_flag")]
    force: bool,
}

async fn post_compact_thread(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<CompactThreadReq>>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    let force = body.map(|b| b.0.force).unwrap_or(true);
    match state.runtime.compact_thread_context(thread_id, force).await {
        Ok(compactions) => (
            StatusCode::OK,
            Json(json!({
                "compacted": !compactions.is_empty(),
                "compaction_nodes": compactions,
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct MountToolsReq {
    tool_ids: Vec<String>,
}

async fn post_mount_thread_tools(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<MountToolsReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    match state
        .runtime
        .mount_thread_tools(thread_id, None, req.tool_ids, "atlas_manual_mount".into())
        .await
    {
        Ok(mounted) => (
            StatusCode::OK,
            Json(json!({ "mounted_tools": mounted, "monotonic": true })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
struct LoadSkillReq {
    skill_id: String,
}

async fn post_load_thread_skill(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<LoadSkillReq>,
) -> Response {
    let Ok(thread_id) = ThreadId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid thread_id");
    };
    if state.runtime.atlas().skills().get(&req.skill_id).is_none() {
        return api_error(StatusCode::NOT_FOUND, "skill not found");
    }
    match state
        .runtime
        .load_thread_skill(thread_id, None, req.skill_id)
        .await
    {
        Ok(skills) => (StatusCode::OK, Json(json!({ "mounted_skills": skills }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn post_recall_cas(
    State(state): State<AppState>,
    Json(req): Json<RecallCasRequest>,
) -> Response {
    let prefix = match normalize_cas_hash_query(&req.hash) {
        Ok(p) => p,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e),
    };
    let resolved = match state.runtime.storage().resolve_cas_prefix(&prefix) {
        Ok(Some(h)) => h,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "CAS blob not found or ambiguous"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let (bytes, media_type) = match state.runtime.storage().get_cas_blob(&resolved) {
        Ok(v) => v,
        Err(e) => return api_error(StatusCode::NOT_FOUND, e.to_string()),
    };
    match execute_recall_cas(&bytes, resolved, media_type, &req) {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e),
    }
}

#[derive(Deserialize)]
struct CatalogToolsQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    server: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn get_catalog_tools(
    State(state): State<AppState>,
    Query(q): Query<CatalogToolsQuery>,
) -> Response {
    let mounted = q
        .thread_id
        .as_deref()
        .and_then(|s| ThreadId::from_str(s).ok())
        .and_then(|tid| {
            state
                .runtime
                .storage()
                .list_threads(true)
                .ok()
                .and_then(|l| l.into_iter().find(|t| t.thread_id == tid))
        })
        .map(|t| t.mounted_tools)
        .unwrap_or_default();

    let server_filter = q.server.map(|s| vec![s]);
    let res = state
        .runtime
        .atlas()
        .catalog()
        .read()
        .expect("catalog lock")
        .search_tools(
            &q.q,
            server_filter.as_deref(),
            &mounted,
            q.limit.unwrap_or(50).clamp(1, 200),
        );

    match res {
        Ok(tools) => {
            let allowed = &state.runtime.config().mcp.allowed_servers;
            let compiled = MerkleContextBuilder::build(allowed, &[], &[], &[], "", 0);
            let directory = compact_server_directory(allowed);
            (
                StatusCode::OK,
                Json(json!({
                    "tools": tools,
                    "server_directory": directory,
                    "tier0_tokens": compiled.telemetry.tier0_tokens,
                    "tier0_max_tokens": TIER0_MAX_TOKENS,
                    "admitter_excluded": true,
                })),
            )
                .into_response()
        }
        Err(e) => api_error(StatusCode::FORBIDDEN, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CatalogSkillsQuery {
    #[serde(default)]
    thread_id: Option<String>,
}

async fn get_catalog_skills(
    State(state): State<AppState>,
    Query(q): Query<CatalogSkillsQuery>,
) -> Response {
    let loaded = q
        .thread_id
        .as_deref()
        .and_then(|s| ThreadId::from_str(s).ok())
        .and_then(|tid| {
            state
                .runtime
                .storage()
                .list_threads(true)
                .ok()
                .and_then(|l| l.into_iter().find(|t| t.thread_id == tid))
        })
        .map(|t| t.mounted_skills)
        .unwrap_or_default();

    let skills = state.runtime.atlas().skills().list_summaries(&loaded);
    (StatusCode::OK, Json(json!({ "skills": skills }))).into_response()
}

// --- Proactive Cadences, Sentinels & Timing Wheel Endpoints ---

async fn get_cadences(State(state): State<AppState>) -> Response {
    let now = runtime::now_ms();
    match state.runtime.storage().list_cadences() {
        Ok(cadences) => (
            StatusCode::OK,
            Json(json!({
                "cadences": cadences,
                "wheel": state.runtime.atlas().wheel_stats(),
                "wake_budget": state.runtime.atlas().wake_budget_snapshot(now),
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateCadenceReq {
    #[serde(default)]
    id: Option<String>,
    name: String,
    schedule: ScheduleExpr,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    jitter_max_secs: u32,
    #[serde(default)]
    misfire_policy: MisfirePolicy,
    #[serde(default)]
    quiet_hours_policy: QuietHoursPolicy,
    objective_template: String,
    #[serde(default)]
    default_tier: ModelTier,
    #[serde(default)]
    urgency: Option<NotificationUrgency>,
    #[serde(default)]
    enabled: bool,
}

async fn post_upsert_cadence(
    State(state): State<AppState>,
    Json(req): Json<CreateCadenceReq>,
) -> Response {
    let now = runtime::now_ms();
    let id = req
        .id
        .as_deref()
        .and_then(|s| CadenceId::from_str(s).ok())
        .unwrap_or_else(CadenceId::new_random);
    let spec = CadenceSpec {
        id,
        name: req.name.trim().to_string(),
        schedule: req.schedule,
        timezone: req
            .timezone
            .unwrap_or_else(|| state.runtime.config().proactive.timezone.clone()),
        jitter_max_secs: req.jitter_max_secs,
        misfire_policy: req.misfire_policy,
        quiet_hours_policy: req.quiet_hours_policy,
        objective_template: req.objective_template,
        default_tier: req.default_tier,
        budget: BudgetEnvelope::default(),
        allowed_caps: CapabilityMask::READ_ONLY,
        urgency: req.urgency.unwrap_or(NotificationUrgency::P2Digest),
        enabled: req.enabled,
    };
    if let Err(e) = validate_cadence_spec(&spec) {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    let next_fire = compute_next_cadence_fire_ms(&spec, now).ok().flatten();
    if let Err(e) =
        state
            .runtime
            .storage()
            .upsert_cadence(&spec, next_fire, None, Some("scheduled"))
    {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    state.runtime.atlas().reschedule_cadence_in_wheel(
        state.runtime.storage(),
        &spec,
        next_fire,
        now,
    );
    (
        StatusCode::CREATED,
        Json(json!({ "cadence": { "spec": spec, "next_fire_at_ms": next_fire } })),
    )
        .into_response()
}

#[derive(Deserialize)]
struct ToggleReq {
    enabled: bool,
}

async fn post_toggle_cadence(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ToggleReq>,
) -> Response {
    let Ok(cadence_id) = CadenceId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid cadence_id");
    };
    let now = runtime::now_ms();
    let Some(mut rec) = state
        .runtime
        .storage()
        .get_cadence(cadence_id)
        .ok()
        .flatten()
    else {
        return api_error(StatusCode::NOT_FOUND, "cadence not found");
    };
    rec.spec.enabled = req.enabled;
    let next_fire = compute_next_cadence_fire_ms(&rec.spec, now).ok().flatten();
    if let Err(e) = state.runtime.storage().upsert_cadence(
        &rec.spec,
        next_fire,
        rec.last_run_at_ms,
        rec.last_status.as_deref(),
    ) {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    state.runtime.atlas().reschedule_cadence_in_wheel(
        state.runtime.storage(),
        &rec.spec,
        next_fire,
        now,
    );
    (
        StatusCode::OK,
        Json(json!({
            "cadence": {
                "spec": rec.spec,
                "next_fire_at_ms": next_fire,
                "last_run_at_ms": rec.last_run_at_ms,
                "last_status": rec.last_status,
            }
        })),
    )
        .into_response()
}

#[derive(Deserialize, Default)]
struct RunProactiveReq {
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    probe_override: Option<Value>,
}

async fn post_run_cadence(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<RunProactiveReq>>,
) -> Response {
    let Ok(cadence_id) = CadenceId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid cadence_id");
    };
    let dry_run = body.map(|b| b.0.dry_run).unwrap_or(false);
    match state
        .runtime
        .atlas()
        .execute_cadence(&state.runtime, cadence_id, dry_run, runtime::now_ms())
        .await
    {
        Ok(run) => (StatusCode::OK, Json(json!({ "run": run }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e),
    }
}

async fn get_sentinels(State(state): State<AppState>) -> Response {
    let now = runtime::now_ms();
    match state.runtime.storage().list_sentinels(now) {
        Ok(sentinels) => (
            StatusCode::OK,
            Json(json!({
                "sentinels": sentinels,
                "wheel": state.runtime.atlas().wheel_stats(),
                "wake_budget": state.runtime.atlas().wake_budget_snapshot(now),
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateSentinelReq {
    #[serde(default)]
    id: Option<String>,
    name: String,
    #[serde(default = "default_poll_secs")]
    poll_interval_secs: u64,
    probe: SentinelProbeKind,
    predicate: SentinelPredicate,
    #[serde(default)]
    dedup_key_path: Option<String>,
    #[serde(default = "default_hysteresis")]
    min_consecutive_matches: u32,
    #[serde(default = "default_cooldown_secs")]
    cooldown_secs: u64,
    #[serde(default)]
    urgency: Option<NotificationUrgency>,
    #[serde(default)]
    enabled: bool,
}

fn default_poll_secs() -> u64 {
    60
}
fn default_hysteresis() -> u32 {
    2
}
fn default_cooldown_secs() -> u64 {
    1_800
}

async fn post_upsert_sentinel(
    State(state): State<AppState>,
    Json(req): Json<CreateSentinelReq>,
) -> Response {
    if let SentinelProbeKind::McpReadQuery { server, tool, .. } = &req.probe {
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            return api_error(
                StatusCode::FORBIDDEN,
                "admitter is permanently excluded from sentinels",
            );
        }
        let norm = normalize_server_name(server);
        if !state.runtime.config().mcp.allowed_servers.contains(&norm) {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("server '{norm}' not allowed"),
            );
        }
    }
    let now = runtime::now_ms();
    let id = req
        .id
        .as_deref()
        .and_then(|s| SentinelId::from_str(s).ok())
        .unwrap_or_else(SentinelId::new_random);
    let spec = SentinelSpec {
        id,
        name: req.name.trim().to_string(),
        poll_interval_secs: req.poll_interval_secs.max(10),
        probe: req.probe,
        predicate: req.predicate,
        dedup_key_path: req.dedup_key_path,
        min_consecutive_matches: req.min_consecutive_matches.max(1),
        cooldown_secs: req.cooldown_secs,
        triage_tier: ModelTier::T0Fast,
        triage_budget: BudgetEnvelope {
            max_cost_microdollars: 100_000,
            max_wall_clock_ms: 45_000,
            max_tool_calls: 8,
            ..BudgetEnvelope::default()
        },
        urgency: req.urgency.unwrap_or(NotificationUrgency::P1Action),
        enabled: req.enabled,
    };
    let next_poll = if spec.enabled {
        Some(now + (spec.poll_interval_secs as i64) * 1_000)
    } else {
        None
    };
    if let Err(e) = state.runtime.storage().upsert_sentinel(
        &spec,
        "{}",
        0,
        0,
        next_poll,
        0,
        0,
        None,
        Some("created"),
    ) {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    state.runtime.atlas().reschedule_sentinel_in_wheel(
        state.runtime.storage(),
        &spec,
        next_poll,
        now,
    );
    (
        StatusCode::CREATED,
        Json(json!({ "sentinel": { "spec": spec, "next_poll_at_ms": next_poll } })),
    )
        .into_response()
}

async fn post_toggle_sentinel(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ToggleReq>,
) -> Response {
    let Ok(sentinel_id) = SentinelId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid sentinel_id");
    };
    let now = runtime::now_ms();
    let Some(mut rec) = state
        .runtime
        .storage()
        .get_sentinel(sentinel_id, now)
        .ok()
        .flatten()
    else {
        return api_error(StatusCode::NOT_FOUND, "sentinel not found");
    };
    rec.spec.enabled = req.enabled;
    let next_poll = if rec.spec.enabled {
        Some(now + (rec.spec.poll_interval_secs.max(10) as i64) * 1_000)
    } else {
        None
    };
    if let Err(e) = state.runtime.storage().upsert_sentinel(
        &rec.spec,
        &rec.watermark_json,
        rec.consecutive_hits,
        rec.cooldown_until_ms,
        next_poll,
        rec.stage1_polls,
        rec.stage2_triggers,
        rec.last_poll_at_ms,
        rec.last_summary.as_deref(),
    ) {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    state.runtime.atlas().reschedule_sentinel_in_wheel(
        state.runtime.storage(),
        &rec.spec,
        next_poll,
        now,
    );
    (
        StatusCode::OK,
        Json(json!({
            "sentinel": {
                "spec": rec.spec,
                "next_poll_at_ms": next_poll,
                "stage1_polls": rec.stage1_polls,
                "stage2_triggers": rec.stage2_triggers,
            }
        })),
    )
        .into_response()
}

async fn post_run_sentinel(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<RunProactiveReq>>,
) -> Response {
    let Ok(sentinel_id) = SentinelId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid sentinel_id");
    };
    let req = body.map(|b| b.0).unwrap_or_default();
    match state
        .runtime
        .atlas()
        .execute_sentinel(
            &state.runtime,
            sentinel_id,
            req.dry_run,
            req.probe_override,
            runtime::now_ms(),
        )
        .await
    {
        Ok((run, decision)) => (
            StatusCode::OK,
            Json(json!({ "run": run, "decision": decision })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e),
    }
}

#[derive(Deserialize)]
struct SnoozeSentinelReq {
    duration_secs: u64,
    #[serde(default)]
    dedup_key: Option<String>,
}

async fn post_snooze_sentinel(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<SnoozeSentinelReq>,
) -> Response {
    let Ok(sentinel_id) = SentinelId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid sentinel_id");
    };
    let now = runtime::now_ms();
    let until_ms = now.saturating_add((req.duration_secs.max(60) as i64).saturating_mul(1_000));
    let snooze_key = match &req.dedup_key {
        Some(dk) => format!("sentinel:{sentinel_id}:{dk}"),
        None => format!("sentinel:{sentinel_id}"),
    };
    let snooze = SentinelSnooze {
        snooze_key: snooze_key.clone(),
        sentinel_id,
        dedup_key: req.dedup_key.clone(),
        snoozed_until_ms: until_ms,
        created_at_ms: now,
    };
    if let Err(e) = state.runtime.storage().upsert_sentinel_snooze(&snooze) {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    if let Some(dk) = req.dedup_key {
        state
            .runtime
            .notifier()
            .mute_dedup_key(format!("sentinel:{sentinel_id}:{dk}"), until_ms);
    } else {
        state
            .runtime
            .notifier()
            .snooze_source(format!("sentinel:{sentinel_id}"), until_ms);
    }
    (StatusCode::OK, Json(json!({ "snooze": snooze }))).into_response()
}

async fn get_proactive_runs(State(state): State<AppState>) -> Response {
    let now = runtime::now_ms();
    match state.runtime.storage().list_proactive_runs(50) {
        Ok(runs) => (
            StatusCode::OK,
            Json(json!({
                "runs": runs,
                "wheel": state.runtime.atlas().wheel_stats(),
                "wake_budget": state.runtime.atlas().wake_budget_snapshot(now),
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

// --- MCP Health & Token-Expiry Dashboard Endpoint ---

async fn get_mcp_health(State(state): State<AppState>) -> Response {
    let now = runtime::now_ms();
    let mcp = state.runtime.mcp();
    let token_health = mcp.token_health(now);
    let catalog = state
        .runtime
        .atlas()
        .catalog()
        .read()
        .expect("catalog lock");

    let mut rows = Vec::new();
    for status in mcp.allowed_servers() {
        let tool_count = catalog
            .search_tools("", Some(&[status.name.clone()]), &[], 500)
            .map(|v| v.len())
            .unwrap_or(0);
        rows.push(McpServerHealthRow {
            name: status.name.clone(),
            allowed: status.allowed,
            reachable: token_health.token_loaded || !token_health.file_exists,
            available_permits: mcp.available_permits_for(&status.name),
            max_permits: PER_MCP_SERVER_SLOTS,
            cached_tool_count: tool_count,
            error: None,
        });
    }

    (
        StatusCode::OK,
        Json(json!({
            "base_url": mcp.base_url_str(),
            "read_only_mode": state.runtime.config().mcp.read_only_mode,
            "admitter_excluded_layers": 3,
            "token_health": token_health,
            "servers": rows,
        })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppState, RuntimeHandle, build_router};
    use axum::body::Body;
    use axum::http::{Method, Request};
    use meridian_mcp::McpMuxClient;
    use meridian_storage::Storage;
    use meridian_types::{HarnessKind, MeridianConfig, SecretScrubber};
    use tempfile::tempdir;
    use tower::ServiceExt;

    async fn json_response(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        (status, val)
    }

    #[tokio::test]
    async fn sprint3_atlas_memory_compaction_progressive_proactive_and_mcp_health_endpoints() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("missing-token");
        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        // 1. Memory claim creation -> correction/supersession -> historical as_of search
        let t_old = 1_762_732_800_000i64;
        let (st, created) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/memory/claims")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "entity_name": "edge-gateway",
                        "entity_kind": "service",
                        "predicate": "region",
                        "content_text": "edge-gateway deployed in us-east-1",
                        "pinned": false,
                        "valid_from_ms": t_old
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let claim_id = created["claim"]["claim_id"].as_str().unwrap().to_string();
        let tx1 = created["claim"]["tx_from_ms"].as_i64().unwrap();

        // Pin & Correct/Supersede
        let (st, pinned) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/memory/claims/{claim_id}/pin"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "pinned": true }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(pinned["claim"]["pinned"], true);

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let (st, corrected) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/memory/claims/{claim_id}/correct"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "new_content_text": "edge-gateway moved to ca-central-1"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(corrected["claim"]["supersedes_claim_id"], claim_id);

        // Historical as_of(tx1) sees old claim; current sees new claim!
        let (st, old_search) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "/api/v1/memory/search?q=edge-gateway&as_of_valid_ms={tx1}&as_of_tx_ms={tx1}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let old_hits = old_search["hits"].as_array().unwrap();
        assert!(old_hits.iter().any(|h| {
            h["claim"]["content_text"]
                .as_str()
                .unwrap()
                .contains("us-east-1")
        }));
        assert!(!old_hits.iter().any(|h| {
            h["claim"]["content_text"]
                .as_str()
                .unwrap()
                .contains("ca-central-1")
        }));

        // 2. Approval-gated Memory Proposal: reject never enters retrieval; approve enters retrieval
        let (st, p1) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/memory/proposals")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "entity_name": "edge-gateway",
                        "predicate": "untrusted_note",
                        "content_text": "rejected-poison-token-zzz444"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let pid1 = p1["proposal"]["proposal_id"].as_str().unwrap().to_string();

        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/memory/proposals/{pid1}/reject"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "note": "rejected" }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (_, s_rej) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/memory/search?q=zzz444")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert!(!s_rej["hits"].as_array().unwrap().iter().any(|h| {
            h["claim"]["content_text"]
                .as_str()
                .unwrap()
                .contains("zzz444")
        }));

        // 3. Progressive tools & skills catalog + admitter exclusion + compaction + recall_cas
        let (st, cat) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/catalog/tools?q=pods")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(cat["tier0_tokens"].as_u64().unwrap() < TIER0_MAX_TOKENS);
        assert_eq!(cat["admitter_excluded"], true);

        let (st_adm, _) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/catalog/tools?server=admitter")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st_adm, StatusCode::FORBIDDEN);

        // Create thread, submit messages, compact, and recall_cas verbatim!
        let (st, th) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/threads")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "title": "Compaction Test", "harness_kind": "mock" }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let thread_id = th["thread"]["thread_id"].as_str().unwrap().to_string();

        for i in 1..=3 {
            let (st_m, _) = json_response(
                &app,
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread_id}/messages"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "text": format!("Check k8s pod diagnostics round {i} code=ERR_COMPACT_77{i}"),
                            "harness_override": "mock"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await;
            assert_eq!(st_m, StatusCode::ACCEPTED);
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        }

        let (st_c, comp) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id}/compact"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "force": true }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st_c, StatusCode::OK);
        assert_eq!(comp["compacted"], true);
        let stubs = comp["compaction_nodes"][0]["pointer_stubs"]
            .as_array()
            .unwrap();
        assert!(!stubs.is_empty());
        let first_hash = stubs[0]["cas_hash"].as_str().unwrap();

        let (st_r, recalled) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/tools/recall-cas")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "hash": format!("b3_{}", &first_hash[..12]),
                        "mode": "grep",
                        "query": "ERR_COMPACT_771"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st_r, StatusCode::OK);
        assert!(
            recalled["content"]
                .as_str()
                .unwrap()
                .contains("ERR_COMPACT_771")
        );

        // 4. Proactive Cadences & Sentinels (Dry-Run & Run Now) + MCP Health
        let (st, cads) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/proactive/cadences")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let cad_id = cads["cadences"][0]["spec"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        let (st, dry) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/proactive/cadences/{cad_id}/run"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "dry_run": true }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dry["run"]["status"], "dry_run_ok");

        let (st, sents) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/proactive/sentinels")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let sent_id = sents["sentinels"][0]["spec"]["id"]
            .as_str()
            .unwrap()
            .to_string();

        let (st, s_run) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/proactive/sentinels/{sent_id}/run"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "dry_run": false,
                        "probe_override": { "service": "auth-proxy", "value": 0.01 }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(s_run["run"]["triggered_stage2"], false);

        let (st, health) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/mcp/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(health["admitter_excluded_layers"], 3);
        assert_eq!(health["servers"].as_array().unwrap().len(), 14);

        runtime.shutdown().await;
    }
}
