use crate::{AppState, RuntimeHandle, api_error, runtime};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use meridian_kernel::{
    AUTO_LOAD_MAX_SKILLS, CompactionPolicy, ContextBudgetConfig, ContextBuildRequest,
    LoadedSystemPrompt, MerkleContextBuilder, PrefixCacheCheckpoint, ProgressiveToolCatalog,
    SentinelStage1Decision, SentinelWatermark, SkillRegistry, SystemPromptLoadState,
    SystemPromptMetadata, TIER0_MAX_TOKENS, TimingWheel, TimingWheelStats, TurnContextBundle,
    WakeBudgetGuard, compact_server_directory, compute_next_cadence_fire_ms, default_seed_cadences,
    default_seed_sentinels, estimate_tokens_str, evaluate_sentinel_stage1, execute_recall_cas,
    load_system_prompt, next_quiet_hours_end_ms, normalize_cas_hash_query,
    reconcile_cadence_misfire, validate_cadence_spec,
};
use meridian_mcp::{
    McpPolicyError, McpServerHealthRow, PER_MCP_SERVER_SLOTS, classify_tool_capability,
};
use meridian_memory::{
    BiTemporalSearchParams, McpMuxMemoryReadOnlySource, MemoryGraph, RecordClaimInput,
    SubmitProposalInput, build_embedder,
};
use meridian_notify::is_in_quiet_hours;
use meridian_storage::{ConversationContextDelivery, Storage};
use meridian_types::{
    BudgetEnvelope, CadenceId, CadenceSpec, CapabilityClass, CapabilityMask, CasHash, ClaimId,
    EntityKind, EventActor, EventPayload, HarnessKind, KvCacheTelemetry, MemoryProposalStatus,
    MemorySourceKind, MeridianConfig, MisfirePolicy, ModelTier, NotificationUrgency,
    ProactiveRunId, ProactiveRunRecord, ProposalId, QuietHoursPolicy, RecallCasRequest,
    ResolvedAgyModelConfig, ScheduleExpr, SentinelId, SentinelPredicate, SentinelProbeKind,
    SentinelSnooze, SentinelSpec, ThreadId, TimestampMs, WatchId, WatchStatus, is_forbidden_server,
    normalize_server_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;
use tracing::{debug, info, warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WheelJob {
    Cadence { cadence_id: CadenceId },
    Sentinel { sentinel_id: SentinelId },
    Watch { watch_id: WatchId },
    WatchCatchup,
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

fn log_system_prompt_load(phase: &str, loaded: &LoadedSystemPrompt) {
    match loaded.state {
        SystemPromptLoadState::Default => {}
        SystemPromptLoadState::Loaded => {
            info!(
                phase,
                system_prompt_file = loaded
                    .configured_path
                    .as_ref()
                    .map(|p| p.display().to_string()),
                bytes = loaded.bytes,
                estimated_tokens = loaded.estimated_tokens,
                tier0_tokens = loaded.tier0_tokens,
                tier0_max_tokens = loaded.tier0_max_tokens,
                blake3 = loaded.content_blake3.as_deref(),
                "loaded custom Tier-0 operator system prompt"
            );
        }
        other => {
            warn!(
                phase,
                state = other.as_str(),
                system_prompt_file = loaded
                    .configured_path
                    .as_ref()
                    .map(|p| p.display().to_string()),
                reason = loaded
                    .warning
                    .as_deref()
                    .unwrap_or("fallback to built-in default"),
                "custom system_prompt_file not active; using built-in Tier-0 default"
            );
        }
    }
}

/// Computed prompt delta and delivery ledger update for a single harness step.
#[derive(Debug, Clone)]
pub struct ConversationContextDeltaPlan {
    /// When `Some`, the prompt payload to send on a resumed conversation (`--conversation <id>`):
    /// contains ONLY new/changed context blocks plus `user_message` (or plain `user_message` if
    /// nothing changed). When `None`, the adapter sends the full `compiled_prompt`.
    pub resumed_prompt: Option<String>,
    /// Skills whose actual Markdown docs were included in the payload dispatched to the harness:
    /// `(skill_id, reason)` where `reason` is `"auto"` or `"updated"`.
    pub delivered_skills: Vec<(String, String)>,
    /// Full delivery snapshot to persist to SQLite once the harness step completes successfully.
    pub next_delivery: ConversationContextDelivery,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SkillDirEntryFingerprint {
    name: String,
    len: u64,
    mtime_nanos: i128,
}

fn snapshot_skills_dir_fingerprint(dir: &std::path::Path) -> Vec<SkillDirEntryFingerprint> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let is_md = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("md"));
        if !is_md {
            continue;
        }
        if let Ok(meta) = std::fs::metadata(&path) {
            let mtime_nanos = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_nanos() as i128)
                .unwrap_or(0);
            out.push(SkillDirEntryFingerprint {
                name: entry.file_name().to_string_lossy().into_owned(),
                len: meta.len(),
                mtime_nanos,
            });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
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
    skills: Arc<RwLock<SkillRegistry>>,
    skills_dir: PathBuf,
    skills_dir_fingerprint: Arc<Mutex<Vec<SkillDirEntryFingerprint>>>,
    system_prompt: Arc<RwLock<LoadedSystemPrompt>>,
    system_prompt_file: Option<PathBuf>,
    system_prompt_max_bytes: usize,
    allowed_servers: BTreeSet<String>,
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
        let skills_dir = config.skills.skills_dir.clone();
        let initial_skills_fp = snapshot_skills_dir_fingerprint(&skills_dir);
        let skills_reg = SkillRegistry::load(Some(&skills_dir));
        let skill_catalog_block = skills_reg.render_tier0_catalog_block();
        let initial_prompt = load_system_prompt(
            config.system_prompt_file.as_deref(),
            config.system_prompt_max_bytes,
            &config.mcp.allowed_servers,
            Some(&skill_catalog_block),
            TIER0_MAX_TOKENS,
        );
        log_system_prompt_load("startup", &initial_prompt);

        let skills = Arc::new(RwLock::new(skills_reg));
        let system_prompt = Arc::new(RwLock::new(initial_prompt));
        let wheel = Arc::new(Mutex::new(TimingWheel::new(now_ms)));
        let wake_guard = Arc::new(Mutex::new(WakeBudgetGuard::new(
            config.proactive.wake_budget,
        )));

        let services = Self {
            memory,
            catalog,
            skills,
            skills_dir,
            skills_dir_fingerprint: Arc::new(Mutex::new(initial_skills_fp)),
            system_prompt,
            system_prompt_file: config.system_prompt_file.clone(),
            system_prompt_max_bytes: config.system_prompt_max_bytes,
            allowed_servers: config.mcp.allowed_servers.clone(),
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

    pub fn skills(&self) -> std::sync::RwLockReadGuard<'_, SkillRegistry> {
        self.skills.read().expect("skills lock")
    }

    pub fn skills_snapshot(&self) -> SkillRegistry {
        self.skills.read().expect("skills lock").clone()
    }

    pub fn system_prompt_snapshot(&self) -> LoadedSystemPrompt {
        self.system_prompt
            .read()
            .expect("system_prompt lock")
            .clone()
    }

    pub fn system_prompt_metadata(&self) -> SystemPromptMetadata {
        self.system_prompt
            .read()
            .expect("system_prompt lock")
            .metadata()
    }

    pub fn system_prompt_content(&self) -> Option<String> {
        self.system_prompt
            .read()
            .expect("system_prompt lock")
            .content_str()
            .map(ToString::to_string)
    }

    /// Checks whether the configured `system_prompt_file` changed on disk (inode/mtime/len)
    /// and atomically reloads it between turns when changed. Zero file reads when unchanged.
    pub fn refresh_system_prompt_if_changed(&self) -> bool {
        if self.system_prompt_file.is_none() {
            return false;
        }
        let changed = {
            let guard = self.system_prompt.read().expect("system_prompt lock");
            guard.file_changed_on_disk()
        };
        if !changed {
            return false;
        }
        let _ = self.reload_system_prompt();
        true
    }

    /// Unconditionally reloads `system_prompt_file` and swaps the cached Tier-0 operator
    /// instructions atomically (used on SIGHUP, skill reloads, or detected file edits).
    pub fn reload_system_prompt(&self) -> LoadedSystemPrompt {
        let skill_catalog_block = self
            .skills
            .read()
            .expect("skills lock")
            .render_tier0_catalog_block();
        let fresh = load_system_prompt(
            self.system_prompt_file.as_deref(),
            self.system_prompt_max_bytes,
            &self.allowed_servers,
            Some(&skill_catalog_block),
            TIER0_MAX_TOKENS,
        );
        log_system_prompt_load("reload", &fresh);
        *self.system_prompt.write().expect("system_prompt lock") = fresh.clone();
        fresh
    }

    pub fn reload_skills(&self, skills_dir: &std::path::Path) {
        let fp = snapshot_skills_dir_fingerprint(skills_dir);
        let fresh = SkillRegistry::load(Some(skills_dir));
        *self.skills.write().expect("skills lock") = fresh;
        *self.skills_dir_fingerprint.lock().expect("skills fp lock") = fp;
        if self.system_prompt_file.is_some() {
            let _ = self.reload_system_prompt();
        }
    }

    /// Checks whether any Markdown skill file in `skills_dir` was added, removed, or modified
    /// on disk and reloads `SkillRegistry` atomically between turns when changed.
    pub fn refresh_skills_if_changed(&self) -> bool {
        let current = snapshot_skills_dir_fingerprint(&self.skills_dir);
        let changed = {
            let guard = self.skills_dir_fingerprint.lock().expect("skills fp lock");
            *guard != current
        };
        if !changed {
            return false;
        }
        let fresh = SkillRegistry::load(Some(&self.skills_dir));
        *self.skills.write().expect("skills lock") = fresh;
        *self.skills_dir_fingerprint.lock().expect("skills fp lock") = current;
        if self.system_prompt_file.is_some() {
            let _ = self.reload_system_prompt();
        }
        true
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

        // Hydrate active persisted Watches into the Timing Wheel so watches survive restarts
        let watch_cfg = config.effective_watches_config();
        if watch_cfg.enabled {
            if let Ok(active_watches) = storage.list_watches(None, Some(WatchStatus::Active)) {
                for w in active_watches {
                    let interval_ms = (w.poll_interval_secs.max(1) as i64) * 1_000;
                    let next_poll = match w.last_polled_at_ms {
                        Some(last) => last.saturating_add(interval_ms).max(now_ms + 1_000),
                        None => now_ms.saturating_add(interval_ms.min(5_000)),
                    }
                    .min(w.expires_at_ms.max(now_ms + 200));
                    let key = format!("watch:{}", w.watch_id);
                    wheel.upsert_by_key(
                        key.clone(),
                        next_poll,
                        WheelJob::Watch {
                            watch_id: w.watch_id,
                        },
                    );
                    let _ = storage.upsert_wheel_timer(
                        &key,
                        "watch",
                        &w.watch_id.to_string(),
                        next_poll,
                        "{}",
                        now_ms,
                    );
                }
            }
            if watch_cfg.quartermaster && watch_cfg.include_catchup && config.quartermaster.enabled
            {
                let next_catchup =
                    now_ms.saturating_add((watch_cfg.poll_interval_secs.max(10) as i64) * 1_000);
                let key = "watch:catchup".to_string();
                wheel.upsert_by_key(key.clone(), next_catchup, WheelJob::WatchCatchup);
                let _ = storage.upsert_wheel_timer(
                    &key,
                    "watch_catchup",
                    "quartermaster",
                    next_catchup,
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

    pub fn reschedule_watch_in_wheel(
        &self,
        storage: &Storage,
        watch_id: WatchId,
        next_poll: Option<TimestampMs>,
        now_ms: TimestampMs,
    ) {
        let key = format!("watch:{watch_id}");
        let mut wheel = self.wheel.lock().expect("wheel lock");
        if let Some(t) = next_poll {
            wheel.upsert_by_key(key.clone(), t, WheelJob::Watch { watch_id });
            let _ =
                storage.upsert_wheel_timer(&key, "watch", &watch_id.to_string(), t, "{}", now_ms);
        } else {
            wheel.cancel_by_key(&key);
            let _ = storage.remove_wheel_timer(&key);
        }
    }

    pub fn reschedule_watch_catchup_in_wheel(
        &self,
        storage: &Storage,
        next_poll: Option<TimestampMs>,
        now_ms: TimestampMs,
    ) {
        let key = "watch:catchup".to_string();
        let mut wheel = self.wheel.lock().expect("wheel lock");
        if let Some(t) = next_poll {
            wheel.upsert_by_key(key.clone(), t, WheelJob::WatchCatchup);
            let _ =
                storage.upsert_wheel_timer(&key, "watch_catchup", "quartermaster", t, "{}", now_ms);
        } else {
            wheel.cancel_by_key(&key);
            let _ = storage.remove_wheel_timer(&key);
        }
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

    /// Stage-1 deterministic read-only entity pre-mounter candidates for a user prompt.
    pub fn pre_mount_candidates(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        user_prompt: &str,
    ) -> Vec<String> {
        let mounted_tools = storage
            .list_threads(true)
            .ok()
            .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id))
            .map(|t| t.mounted_tools)
            .unwrap_or_default();
        let cat = self.catalog.read().expect("catalog lock");
        cat.pre_mount_for_prompt(user_prompt, &mounted_tools)
    }

    /// Deterministically matches skills relevant to `user_prompt`, skipping skills already loaded
    /// in `thread_id`, capped at `AUTO_LOAD_MAX_SKILLS`.
    pub fn auto_match_skills(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        user_prompt: &str,
    ) -> Vec<String> {
        let loaded_skills = storage
            .list_threads(true)
            .ok()
            .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id))
            .map(|t| t.mounted_skills)
            .unwrap_or_default();
        self.skills
            .read()
            .expect("skills lock")
            .match_skills_for_prompt(user_prompt, &loaded_skills, AUTO_LOAD_MAX_SKILLS)
    }

    /// Returns true when the thread's uncompacted Tier-2 history plus latest compaction summary
    /// has crossed the 75% high-water compaction trigger (`policy.trigger_threshold_tokens()`).
    pub fn should_auto_compact(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        policy: CompactionPolicy,
    ) -> bool {
        let compactions = storage.list_compaction_nodes(thread_id).unwrap_or_default();
        let latest_comp = compactions.last();
        let compacted_up_to = latest_comp.map(|c| c.span_end_seq).unwrap_or(0);
        let parent_tokens = latest_comp
            .map(|c| estimate_tokens_str(&c.summary_text))
            .unwrap_or(0);
        let items_tokens: u64 = storage
            .list_messages(thread_id)
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.stream_seq > compacted_up_to)
            .map(|m| estimate_tokens_str(&m.content_text) + 12)
            .sum();
        parent_tokens.saturating_add(items_tokens) >= policy.trigger_threshold_tokens()
    }

    /// Gathers the deterministic `TurnContextBundle` (Tier-0 skill catalog, auto-matched skills,
    /// pinned profile claims, bi-temporal memory snippets, mounted tool JSON schemas, loaded skill
    /// docs, and previous prefix checkpoint) to pass into `KernelInput::SubmitUserMessage` so
    /// `Kernel::step` compiles the single authoritative prompt used for CAS, telemetry, and harness execution.
    pub fn prepare_turn_context(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        user_prompt: &str,
        auto_load_skills: &[String],
        now_ms: TimestampMs,
    ) -> TurnContextBundle {
        let thread = storage
            .list_threads(true)
            .ok()
            .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id));
        let mounted_tools = thread
            .as_ref()
            .map(|t| t.mounted_tools.clone())
            .unwrap_or_default();
        let mut effective_skills = thread
            .as_ref()
            .map(|t| t.mounted_skills.clone())
            .unwrap_or_default();
        for sid in auto_load_skills {
            if !effective_skills.iter().any(|existing| existing == sid) {
                effective_skills.push(sid.clone());
            }
        }

        let mounted_schemas = {
            let cat = self.catalog.read().expect("catalog lock");
            cat.render_mounted_schemas(&mounted_tools)
        };
        let (skill_catalog_block, loaded_skill_docs) = {
            let skills_guard = self.skills.read().expect("skills lock");
            (
                skills_guard.render_tier0_catalog_block(),
                skills_guard.render_loaded_skills(&effective_skills),
            )
        };

        // Fetch active pinned profile claims in deterministic monotonic order for Tier-1 stability.
        let pinned_claims = self
            .memory
            .list_pinned_claims(now_ms, now_ms, 64)
            .unwrap_or_default();
        let pinned_ids: HashSet<ClaimId> = pinned_claims.iter().map(|c| c.claim_id).collect();
        let pinned_profile_claims: Vec<String> = pinned_claims
            .iter()
            .map(|c| format!("[{} · {}]: {}", c.entity_name, c.predicate, c.content_text))
            .collect();

        // Retrieve top bi-temporal memory snippets (placed strictly in Tier-3 ephemeral tail!).
        // Exclude claims already rendered in Tier-1 Pinned Profile so Tier-3 budget isn't duplicated.
        let mem_hits = self
            .memory
            .search(&BiTemporalSearchParams::current(user_prompt, now_ms))
            .unwrap_or_default();
        let retrieved_memory_snippets: Vec<String> = mem_hits
            .iter()
            .filter(|h| !pinned_ids.contains(&h.claim.claim_id))
            .take(8)
            .map(|h| {
                format!(
                    "[{} · {}]: {}",
                    h.claim.entity_name, h.claim.predicate, h.claim.content_text
                )
            })
            .collect();

        let prev_prefix_checkpoint = self
            .prefix_checkpoints
            .lock()
            .expect("cp lock")
            .get(&thread_id)
            .cloned();

        let operator_instructions = self.system_prompt_content();

        TurnContextBundle {
            operator_instructions,
            skill_catalog_block: Some(skill_catalog_block),
            auto_load_skills: auto_load_skills.to_vec(),
            pinned_profile_claims,
            mounted_tool_schemas: Some(mounted_schemas),
            loaded_skill_docs: if loaded_skill_docs.trim().is_empty() {
                None
            } else {
                Some(loaded_skill_docs)
            },
            retrieved_memory_snippets,
            active_work_summary: None,
            context_budget: None,
            prev_prefix_checkpoint,
        }
    }

    /// Computes what context is new or changed for a harness step against the persisted
    /// per-conversation delivery ledger so resumed conversations receive newly selected or edited
    /// skills, new memories, new mounted tools, and system/role prompt changes without resending
    /// unchanged context every turn.
    #[allow(clippy::too_many_arguments)]
    pub fn compute_conversation_context_delta(
        &self,
        storage: &Storage,
        thread_id: ThreadId,
        external_conversation_id: Option<&str>,
        harness_kind: HarnessKind,
        supports_resume: bool,
        tier0_system: &str,
        role_prompt: &str,
        planned_auto_skills: &[String],
        carried_ctx: &TurnContextBundle,
        user_message: &str,
        now_ms: TimestampMs,
    ) -> ConversationContextDeltaPlan {
        let thread = storage
            .list_threads(true)
            .ok()
            .and_then(|list| list.into_iter().find(|t| t.thread_id == thread_id));
        let mounted_tools = thread
            .as_ref()
            .map(|t| t.mounted_tools.clone())
            .unwrap_or_default();
        let mut effective_skills = thread
            .as_ref()
            .map(|t| t.mounted_skills.clone())
            .unwrap_or_default();
        for sid in planned_auto_skills {
            let clean = sid.trim();
            if !clean.is_empty() && !effective_skills.iter().any(|s| s == clean) {
                effective_skills.push(clean.to_string());
            }
        }

        let sys_hash = CasHash::from_bytes(tier0_system.as_bytes()).to_hex();
        let role_hash = CasHash::from_bytes(role_prompt.as_bytes()).to_hex();

        let mut skill_entries: Vec<(String, String, String)> = Vec::new();
        {
            let skills_guard = self.skills.read().expect("skills lock");
            for sid in &effective_skills {
                if let Some(doc) = skills_guard.get(sid) {
                    let rendered = format!(
                        "SKILL {} ({}):\n{}",
                        doc.skill_id, doc.title, doc.body_markdown
                    );
                    let hash = CasHash::from_bytes(rendered.as_bytes()).to_hex();
                    skill_entries.push((doc.skill_id.clone(), rendered, hash));
                }
            }
        }

        let mut tool_entries: Vec<(String, String, String)> = Vec::new();
        {
            let cat = self.catalog.read().expect("catalog lock");
            for tid in &mounted_tools {
                let rendered = match cat.get_tool(tid) {
                    Some(entry) => entry.render_tier1_schema(),
                    None => format!("TOOL {tid} (schema pending discovery)"),
                };
                let hash = CasHash::from_bytes(rendered.as_bytes()).to_hex();
                tool_entries.push((tid.clone(), rendered, hash));
            }
        }

        let pinned_entries: Vec<(String, String)> = carried_ctx
            .pinned_profile_claims
            .iter()
            .map(|c| (c.clone(), CasHash::from_bytes(c.as_bytes()).to_hex()))
            .collect();
        let memory_entries: Vec<(String, String)> = carried_ctx
            .retrieved_memory_snippets
            .iter()
            .map(|m| (m.clone(), CasHash::from_bytes(m.as_bytes()).to_hex()))
            .collect();

        let prev = if supports_resume {
            external_conversation_id.and_then(|cid| {
                storage
                    .get_conversation_context_delivery(thread_id, cid)
                    .ok()
                    .flatten()
            })
        } else {
            None
        };

        // Accumulate delivery ledger monotonically across turns for this conversation.
        let mut next_skill_hashes: BTreeMap<String, String> = prev
            .as_ref()
            .map(|p| p.skill_hashes.clone())
            .unwrap_or_default();
        for (sid, _, hash) in &skill_entries {
            next_skill_hashes.insert(sid.clone(), hash.clone());
        }
        let mut next_pinned_hashes: BTreeSet<String> = prev
            .as_ref()
            .map(|p| p.pinned_claim_hashes.clone())
            .unwrap_or_default();
        for (_, hash) in &pinned_entries {
            next_pinned_hashes.insert(hash.clone());
        }
        let mut next_memory_hashes: BTreeSet<String> = prev
            .as_ref()
            .map(|p| p.memory_hashes.clone())
            .unwrap_or_default();
        for (_, hash) in &memory_entries {
            next_memory_hashes.insert(hash.clone());
        }
        let mut next_tool_hashes: BTreeMap<String, String> = prev
            .as_ref()
            .map(|p| p.mounted_tool_hashes.clone())
            .unwrap_or_default();
        for (tid, _, hash) in &tool_entries {
            next_tool_hashes.insert(tid.clone(), hash.clone());
        }

        let next_delivery = ConversationContextDelivery {
            thread_id: thread_id.to_string(),
            external_conv_id: external_conversation_id.unwrap_or_default().to_string(),
            harness_kind: harness_kind.as_str().to_string(),
            system_prompt_hash: Some(sys_hash.clone()),
            role_prompt_hash: Some(role_hash.clone()),
            skill_hashes: next_skill_hashes,
            pinned_claim_hashes: next_pinned_hashes,
            memory_hashes: next_memory_hashes,
            mounted_tool_hashes: next_tool_hashes,
            updated_at_ms: now_ms,
        };

        if !(supports_resume && external_conversation_id.is_some()) {
            // Fresh conversation or non-resuming adapter (e.g. pi_json / pi_rpc):
            // full `compiled_prompt` is sent; report every planned auto-skill that actually exists
            // and was rendered into the prompt.
            let mut delivered_skills = Vec::new();
            let existing_skill_ids: HashSet<&str> =
                skill_entries.iter().map(|(id, _, _)| id.as_str()).collect();
            for sid in planned_auto_skills {
                let clean = sid.trim();
                if existing_skill_ids.contains(clean)
                    && !delivered_skills.iter().any(|(id, _)| id == clean)
                {
                    delivered_skills.push((clean.to_string(), "auto".to_string()));
                }
            }
            return ConversationContextDeltaPlan {
                resumed_prompt: None,
                delivered_skills,
                next_delivery,
            };
        }

        // Resumed conversation: send ONLY what is new or changed since the previous turn!
        let mut sections: Vec<String> = Vec::new();
        let mut delivered_skills: Vec<(String, String)> = Vec::new();

        let sys_changed =
            prev.as_ref().and_then(|p| p.system_prompt_hash.as_deref()) != Some(sys_hash.as_str());
        if sys_changed && !tier0_system.trim().is_empty() {
            sections.push(format!("[Updated System Instructions]\n{tier0_system}"));
        }

        let role_changed =
            prev.as_ref().and_then(|p| p.role_prompt_hash.as_deref()) != Some(role_hash.as_str());
        if role_changed && !role_prompt.trim().is_empty() {
            sections.push(format!("[Updated Role Instructions]\n{role_prompt}"));
        }

        let mut new_skill_docs = Vec::new();
        for (sid, rendered, hash) in &skill_entries {
            let prev_hash = prev.as_ref().and_then(|p| p.skill_hashes.get(sid));
            if prev_hash.map(String::as_str) != Some(hash.as_str()) {
                let reason = if prev_hash.is_some() {
                    "updated"
                } else {
                    "auto"
                };
                new_skill_docs.push(rendered.clone());
                delivered_skills.push((sid.clone(), reason.to_string()));
            }
        }
        if !new_skill_docs.is_empty() {
            sections.push(format!(
                "[New or Updated Skills]\n{}",
                new_skill_docs.join("\n\n")
            ));
        }

        let new_tools: Vec<String> = tool_entries
            .iter()
            .filter(|(tid, _, hash)| {
                prev.as_ref()
                    .and_then(|p| p.mounted_tool_hashes.get(tid))
                    .map(String::as_str)
                    != Some(hash.as_str())
            })
            .map(|(_, rendered, _)| rendered.clone())
            .collect();
        if !new_tools.is_empty() {
            sections.push(format!("[Newly Mounted Tools]\n{}", new_tools.join("\n")));
        }

        let new_pinned: Vec<String> = pinned_entries
            .iter()
            .filter(|(_, hash)| {
                !prev
                    .as_ref()
                    .is_some_and(|p| p.pinned_claim_hashes.contains(hash))
            })
            .map(|(text, _)| format!("- {text}"))
            .collect();
        if !new_pinned.is_empty() {
            sections.push(format!(
                "[New Pinned Profile Claims]\n{}",
                new_pinned.join("\n")
            ));
        }

        let new_memories: Vec<String> = memory_entries
            .iter()
            .filter(|(_, hash)| {
                !prev
                    .as_ref()
                    .is_some_and(|p| p.memory_hashes.contains(hash))
            })
            .map(|(text, _)| format!("- {text}"))
            .collect();
        if !new_memories.is_empty() {
            sections.push(format!(
                "[New Retrieved Bi-Temporal Memories]\n{}",
                new_memories.join("\n")
            ));
        }

        let resumed_prompt = if sections.is_empty() {
            user_message.to_string()
        } else {
            format!(
                "[New Context For This Turn]\n{}\n\nUser:\n{}",
                sections.join("\n\n"),
                user_message
            )
        };

        ConversationContextDeltaPlan {
            resumed_prompt: Some(resumed_prompt),
            delivered_skills,
            next_delivery,
        }
    }

    /// Records the exact Merkle KV-cache telemetry and prefix checkpoint computed by `Kernel::step`
    /// for a dispatched turn.
    pub fn record_turn_telemetry(
        &self,
        thread_id: ThreadId,
        telemetry: KvCacheTelemetry,
        checkpoint: PrefixCacheCheckpoint,
    ) {
        self.prefix_checkpoints
            .lock()
            .expect("cp lock")
            .insert(thread_id, checkpoint);
        self.latest_telemetry
            .lock()
            .expect("telemetry lock")
            .insert(thread_id, telemetry);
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
                    .read()
                    .expect("skills lock")
                    .load_skill_monotonic(skill_id, &current)
                    .map_err(|e| e.to_string())?;
                let text = serde_json::to_string_pretty(&doc).unwrap_or_default();
                Ok((text, Vec::new(), Some(doc.skill_id)))
            }
            other => Err(format!("unknown built-in meridian tool '{other}'")),
        }
    }

    /// Resolves the effective `agy` model/effort for scheduled proactive runs (Atlas cadences and
    /// sentinel Stage-2 triage), applying `[proactive]` overrides independently of interactive chat.
    pub fn resolve_proactive_model(&self, runtime: &RuntimeHandle) -> ResolvedAgyModelConfig {
        runtime.resolve_proactive_agy_model()
    }

    /// Resolves the proactive harness backend (with `[proactive]` `agy_model`/`agy_effort` baked
    /// in) alongside the resolved model metadata for any proactive path that invokes an LLM step.
    pub fn resolve_proactive_harness(
        &self,
        runtime: &RuntimeHandle,
        requested: Option<HarnessKind>,
    ) -> Result<
        (
            Arc<dyn meridian_harness::AgentHarness>,
            ResolvedAgyModelConfig,
        ),
        meridian_harness::HarnessError,
    > {
        let backend = runtime.harness_router().resolve_proactive(requested)?;
        let resolved = runtime.resolve_proactive_agy_model();
        Ok((backend, resolved))
    }

    /// Executes a Cadence (either via Timing Wheel tick, Dry-Run, or Run Now).
    /// Note: built-in cadences currently execute deterministic local routines (memory
    /// consolidation, weekly reflector, or memory snapshot synthesis) without calling `agy`.
    /// Both scheduled ticks and manual Run Now / Dry-Run resolve `[proactive]` model/effort
    /// overrides via `resolve_proactive_model` and expose them in diagnostics/dry-run output
    /// so any LLM-backed cadence step automatically inherits them without affecting chat.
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
        let proactive_model = self.resolve_proactive_model(runtime);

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
                    "Dry-run verified '{}' (tz={}, tier={}, {}, next_fire_ms={}): would execute read-only objective with budget ${:.2}",
                    spec.name,
                    spec.timezone,
                    spec.default_tier.as_str(),
                    proactive_model.format_diagnostic(),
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
        } else if spec.name.to_ascii_lowercase().contains("reflection")
            || spec.name.to_ascii_lowercase().contains("reflector")
        {
            let (report, staged) =
                crate::sprint4::run_reflector_and_stage_proposals(runtime).await?;
            (
                "succeeded".to_string(),
                format!(
                    "Weekly Reflector analyzed {} feedback signals ({} clustered), baseline eval pass={} ({:.1}%), staged {} sandbox-verified proposal(s) to Inbox (rejected {} unsafe).",
                    report.feedback_analyzed,
                    report.negative_signals_clustered,
                    report.baseline_eval_passed,
                    (report.baseline_pass_bps as f64) / 100.0,
                    staged.len(),
                    report.rejected_unsafe_candidates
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
        let proactive_model = self.resolve_proactive_model(runtime);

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
                    let norm = normalize_server_name(server);
                    let cap = classify_tool_capability(&norm, tool);
                    if cap == CapabilityClass::XForbidden {
                        return Err(format!(
                            "policy violation: sentinel probe '{norm}.{tool}' is forbidden"
                        ));
                    }
                    if !cap.is_read_only() {
                        return Err(format!(
                            "policy violation: sentinel Stage-1 probe '{norm}.{tool}' must be read-only ({cap:?})"
                        ));
                    }
                    let args: Value = serde_json::from_str(args_json).unwrap_or_else(|_| json!({}));
                    match runtime.mcp().call_tool(&norm, tool, args).await {
                        Ok(res) => serde_json::from_str::<Value>(&res.content_text).unwrap_or_else(
                            |_| json!({ "raw": res.content_text, "value": 0.0, "max_restarts": 0 }),
                        ),
                        Err(McpPolicyError::SecurityPolicyViolation {
                            server,
                            tool,
                            rule,
                            layer,
                        }) => {
                            warn!(
                                sentinel = %spec.name,
                                %server,
                                %tool,
                                %rule,
                                ?layer,
                                "sentinel Stage-1 MCP probe rejected by security policy"
                            );
                            return Err(format!(
                                "policy violation ({layer:?}): {server}.{tool} rejected ({rule})"
                            ));
                        }
                        Err(McpPolicyError::WriteBlockedDirect { server, tool, cap }) => {
                            warn!(
                                sentinel = %spec.name,
                                %server,
                                %tool,
                                ?cap,
                                "sentinel Stage-1 MCP probe rejected: non-read-only tool"
                            );
                            return Err(format!(
                                "policy violation: sentinel Stage-1 probe '{server}.{tool}' blocked ({cap:?} is not read-only)"
                            ));
                        }
                        Err(e) => {
                            debug!(sentinel = %spec.name, error = %e, "sentinel Stage-1 MCP probe offline; returning baseline");
                            json!({ "probe_offline": true, "error": e.to_string(), "value": 0.0, "max_restarts": 0 })
                        }
                    }
                }
                SentinelProbeKind::LocalMetric { metric_name } if metric_name == "watch_poller" => {
                    if dry_run {
                        let active_count = storage
                            .list_watches(None, Some(WatchStatus::Active))
                            .map(|v| v.len())
                            .unwrap_or(0);
                        json!({
                            "metric": metric_name,
                            "active_watches": active_count,
                            "polled_count": 0,
                            "notified_count": 0,
                            "dedup_key": "watch_poller_dry_run",
                            "status": "dry_run"
                        })
                    } else {
                        let (polled, notified) = runtime
                            .watches()
                            .poll_all_active_once(runtime, now_ms)
                            .await;
                        // Individual watches already emit deduplicated alerts via WatchService;
                        // keep notified_count = 0 for Stage-1 predicate so sentinel never double-notifies.
                        json!({
                            "metric": metric_name,
                            "polled_count": polled,
                            "watch_transitions_notified": notified,
                            "notified_count": 0,
                            "dedup_key": "watch_poller",
                            "status": "ok"
                        })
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
                    format!(
                        "DRY-RUN: would invoke bounded Stage-2 triage ({}) -> {matched_summary}",
                        proactive_model.format_diagnostic()
                    )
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
        runtime
            .emit_notification(
                urgency,
                source_id,
                title,
                body,
                route,
                dedup_key,
                urgency == NotificationUrgency::P0Critical,
                now_ms,
            )
            .await;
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
    if req.new_content_text.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "new_content_text cannot be empty");
    }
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
            let skill_catalog = state.runtime.atlas().skills().render_tier0_catalog_block();
            let operator_instructions = state.runtime.atlas().system_prompt_content();
            let compiled = MerkleContextBuilder::build_v3(
                &ContextBuildRequest {
                    allowed_servers: &state.runtime.config().mcp.allowed_servers,
                    operator_instructions: operator_instructions.as_deref(),
                    skill_catalog_block: Some(&skill_catalog),
                    pinned_profile_claims: &[],
                    mounted_tools: &thread.mounted_tools,
                    mounted_tool_schemas: None,
                    loaded_skills: &thread.mounted_skills,
                    loaded_skill_docs: None,
                    latest_compaction: compactions.last(),
                    history: &[],
                    retrieved_memory_snippets: &[],
                    active_work_summary: None,
                    steers: &[],
                    current_user_message: "",
                    now_ms: runtime::now_ms(),
                    budget: ContextBudgetConfig::default(),
                },
                None,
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
        .load_thread_skill(thread_id, None, req.skill_id, Some("manual".to_string()))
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
            let skill_catalog = state.runtime.atlas().skills().render_tier0_catalog_block();
            let operator_instructions = state.runtime.atlas().system_prompt_content();
            let compiled = MerkleContextBuilder::build_v3(
                &ContextBuildRequest {
                    allowed_servers: allowed,
                    operator_instructions: operator_instructions.as_deref(),
                    skill_catalog_block: Some(&skill_catalog),
                    pinned_profile_claims: &[],
                    mounted_tools: &[],
                    mounted_tool_schemas: None,
                    loaded_skills: &[],
                    loaded_skill_docs: None,
                    latest_compaction: None,
                    history: &[],
                    retrieved_memory_snippets: &[],
                    active_work_summary: None,
                    steers: &[],
                    current_user_message: "",
                    now_ms: 0,
                    budget: ContextBudgetConfig::default(),
                },
                None,
            );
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
                "proactive_model": state.runtime.resolve_proactive_agy_model(),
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
        Ok(run) => (
            StatusCode::OK,
            Json(json!({
                "run": run,
                "proactive_model": state.runtime.resolve_proactive_agy_model(),
            })),
        )
            .into_response(),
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
                "proactive_model": state.runtime.resolve_proactive_agy_model(),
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
        let cap = classify_tool_capability(&norm, tool);
        if cap == CapabilityClass::XForbidden {
            return api_error(
                StatusCode::FORBIDDEN,
                format!("sentinel probe tool '{norm}.{tool}' is forbidden by policy"),
            );
        }
        if !cap.is_read_only() {
            return api_error(
                StatusCode::FORBIDDEN,
                format!(
                    "sentinel Stage-1 probe '{norm}.{tool}' must be strictly read-only (classified as {cap:?})"
                ),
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
        Err(e) => {
            let status = if e.contains("policy violation") || e.contains("security violation") {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            api_error(status, e)
        }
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
                "proactive_model": state.runtime.resolve_proactive_agy_model(),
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

    async fn wait_for_idle_thread(runtime: &RuntimeHandle, thread_id: ThreadId) {
        for _ in 0..100 {
            let active = runtime
                .storage()
                .list_threads(true)
                .unwrap()
                .into_iter()
                .find(|t| t.thread_id == thread_id)
                .and_then(|t| t.active_turn_id);
            if active.is_none() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("thread {thread_id} did not become idle in time");
    }

    #[tokio::test]
    async fn live_chat_turn_wires_pinned_profile_memory_tool_schemas_skill_docs_and_consistent_telemetry()
     {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("missing-token");
        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());

        let captured = Arc::new(Mutex::new(Vec::<meridian_harness::StepRequest>::new()));
        let mut router =
            meridian_harness::HarnessRouter::from_config(&cfg.harness, scrubber.clone());
        router.register_backend(
            HarnessKind::Mock,
            Arc::new(meridian_harness::MockHarness::recording(captured.clone())),
        );

        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        // 1. Seed a pinned profile claim (Tier-1) and a non-pinned bi-temporal memory claim (Tier-3)
        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/memory/claims")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "entity_name": "Travis",
                        "entity_kind": "preference",
                        "predicate": "timezone_pref",
                        "content_text": "PINNED_PROFILE_CANARY_TORONTO_TZ",
                        "pinned": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/memory/claims")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "entity_name": "nebula-service",
                        "entity_kind": "service",
                        "predicate": "runbook_fact",
                        "content_text": "RETRIEVED_MEMORY_CANARY_NEBULA_PORT_9443",
                        "pinned": false
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        // 2. Create thread, mount a tool, and load a skill
        let (st, th) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/threads")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "title": "Live Context Wiring", "harness_kind": "mock" }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let thread_id_str = th["thread"]["thread_id"].as_str().unwrap().to_string();
        let thread_id = ThreadId::from_str(&thread_id_str).unwrap();

        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id_str}/mount-tools"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "tool_ids": ["grafana.query_prometheus"] }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, skills_res) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/catalog/skills")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let first_skill_id = skills_res["skills"][0]["skill_id"]
            .as_str()
            .unwrap()
            .to_string();
        let expected_skill_doc = runtime
            .atlas()
            .skills()
            .render_loaded_skills(&[first_skill_id.clone()]);
        assert!(!expected_skill_doc.trim().is_empty());

        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id_str}/load-skill"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "skill_id": first_skill_id }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // 3. Submit live chat message mentioning k8s pods (Stage-1 pre-mount!) and nebula-service (memory!)
        let mut rx = runtime.subscribe_stream();
        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id_str}/messages"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "text": "Inspect k8s pod status for nebula-service",
                        "harness_override": "mock"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        wait_for_idle_thread(&runtime, thread_id).await;

        let prompts: Vec<String> = captured
            .lock()
            .expect("captured lock")
            .iter()
            .map(|r| r.compiled_prompt.clone())
            .collect();
        assert_eq!(prompts.len(), 1);
        let prompt = &prompts[0];

        // Assert ALL 4 live context components reached the actual harness prompt!
        assert!(
            prompt.contains("Pinned Profile:")
                && prompt.contains("PINNED_PROFILE_CANARY_TORONTO_TZ"),
            "live harness prompt missing pinned profile claim:\n{prompt}"
        );
        assert!(
            prompt.contains("Retrieved Bi-Temporal Memory:")
                && prompt.contains("RETRIEVED_MEMORY_CANARY_NEBULA_PORT_9443"),
            "live harness prompt missing retrieved bi-temporal memory snippet:\n{prompt}"
        );
        assert!(
            prompt.contains("TOOL grafana.query_prometheus")
                && prompt.contains("datasourceUid")
                && prompt.contains("TOOL kubernetes.pods_list"),
            "live harness prompt missing rendered mounted tool JSON schemas (manual + pre-mounted):\n{prompt}"
        );
        assert!(
            prompt.contains("Loaded Skills:") && prompt.contains(&expected_skill_doc),
            "live harness prompt missing rendered loaded skill docs:\n{prompt}"
        );

        // Verify 100% consistency between dispatched prompt, CAS blob, SSE kv_telemetry, and /context API!
        let prompt_hash = meridian_types::CasHash::from_bytes(prompt.as_bytes());
        let (cas_bytes, _) = runtime.storage().get_cas_blob(&prompt_hash).unwrap();
        assert_eq!(
            cas_bytes,
            prompt.as_bytes(),
            "persisted CAS prompt blob must match exact dispatched harness prompt"
        );

        let (st, ctx_json) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/threads/{thread_id_str}/context"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let api_t0 = ctx_json["telemetry"]["prefix_hash_t0"].as_str().unwrap();
        let api_t1 = ctx_json["telemetry"]["prefix_hash_t1"].as_str().unwrap();
        let api_t2 = ctx_json["telemetry"]["prefix_hash_t2"].as_str().unwrap();

        let mut saw_kv_frame = false;
        while let Ok(frame) = rx.try_recv() {
            if frame.kind == "kv_telemetry" && frame.thread_id == Some(thread_id) {
                let msg = frame.message.unwrap();
                assert_eq!(msg["prefix_hash_t0"].as_str().unwrap(), api_t0);
                assert_eq!(msg["prefix_hash_t1"].as_str().unwrap(), api_t1);
                assert_eq!(msg["prefix_hash_t2"].as_str().unwrap(), api_t2);
                saw_kv_frame = true;
            }
        }
        assert!(
            saw_kv_frame,
            "SSE stream must emit matching kv_telemetry frame"
        );

        // Turn 2 (no new Stage-1 tool keywords) should hit T0, T1, and T2 KV-cache prefixes!
        let (st, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/threads/{thread_id_str}/messages"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "text": "Follow up on nebula-service status",
                        "harness_override": "mock"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        wait_for_idle_thread(&runtime, thread_id).await;

        let (st, ctx2) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri(format!("/api/v1/threads/{thread_id_str}/context"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ctx2["telemetry"]["t0_cache_hit"], true);
        assert_eq!(ctx2["telemetry"]["t1_cache_hit"], true);
        assert_eq!(ctx2["telemetry"]["t2_cache_hit"], true);

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn live_chat_turns_auto_trigger_lossless_compaction_when_tier2_exceeds_75_percent() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.mcp.token_path = dir.path().join("missing-token");
        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());

        let captured = Arc::new(Mutex::new(Vec::<meridian_harness::StepRequest>::new()));
        let mut router =
            meridian_harness::HarnessRouter::from_config(&cfg.harness, scrubber.clone());
        router.register_backend(
            HarnessKind::Mock,
            Arc::new(meridian_harness::MockHarness::recording(captured.clone())),
        );

        let runtime =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        let (st, th) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/threads")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "title": "Auto Compaction Live Test", "harness_kind": "mock" })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let thread_id_str = th["thread"]["thread_id"].as_str().unwrap().to_string();
        let thread_id = ThreadId::from_str(&thread_id_str).unwrap();

        // Default Tier-2 budget = 120,000 tokens; 75% auto-compaction trigger = 90,000 tokens (~360 KB).
        // Send 9 turns of ~48 KB (~12,000 tokens) each -> after Turn 8, Tier-2 crosses 96,000 tokens (>75%)
        // with >6 turns so Turn 9 MUST auto-trigger lossless compaction without calling /compact!
        let filler = "telemetry-diagnostic-payload-block-0123456789\n".repeat(1_050);
        for round in 1..=9usize {
            let text = format!("ROUND_{round}_MARKER_AUTO_COMPACT_CANARY\n{filler}");
            let (st, _) = json_response(
                &app,
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread_id_str}/messages"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "text": text,
                            "harness_override": "mock"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await;
            assert_eq!(st, StatusCode::ACCEPTED);
            wait_for_idle_thread(&runtime, thread_id).await;
        }

        // Verify lossless compaction auto-triggered WITHOUT any manual /compact call!
        let compactions = runtime.storage().list_compaction_nodes(thread_id).unwrap();
        assert!(
            !compactions.is_empty(),
            "Tier-2 exceeding 75% of budget must auto-trigger lossless compaction during live turns"
        );
        let latest_comp = compactions.last().unwrap();
        assert!(
            !latest_comp.pointer_stubs.is_empty(),
            "auto-triggered compaction node must contain CAS pointer stubs"
        );

        // Latest live prompt sent to harness must render the lossless compaction summary + CAS stubs
        let last_prompt = captured
            .lock()
            .expect("captured lock")
            .last()
            .unwrap()
            .compiled_prompt
            .clone();
        assert!(
            last_prompt.contains("Lossless Compaction Summary"),
            "live turn prompt after auto-compaction must include compaction summary"
        );
        let first_stub = &latest_comp.pointer_stubs[0];
        assert!(
            last_prompt.contains(&first_stub.render_stub_line()),
            "live turn prompt after auto-compaction must include CAS recall pointer stub"
        );

        // And the compacted earliest turn must still be verbatim-recallable via meridian.recall_cas!
        let (st_r, recalled) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/tools/recall-cas")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "hash": format!("b3_{}", &first_stub.cas_hash.to_hex()[..12]),
                        "mode": "grep",
                        "query": "ROUND_1_MARKER_AUTO_COMPACT_CANARY"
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
                .contains("ROUND_1_MARKER_AUTO_COMPACT_CANARY")
        );

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn sentinel_rejects_mutating_w2_probe_at_creation_and_execution_not_treated_as_offline() {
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

        // 1. Creation time MUST reject mutating W2 tools with 403 Forbidden
        let (st, body) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/proactive/sentinels")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "Mutating Slack Probe",
                        "poll_interval_secs": 60,
                        "probe": {
                            "kind": "mcp_read_query",
                            "server": "slack",
                            "tool": "conversations_add_message",
                            "args_json": "{}"
                        },
                        "predicate": {
                            "op": "json_path_gt",
                            "path": "value",
                            "threshold": 1.0
                        },
                        "enabled": false
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        assert!(
            body["error"].as_str().unwrap_or("").contains("read-only"),
            "expected read-only policy rejection, got: {body}"
        );

        // 2. Read-only probe tool MUST succeed at creation time
        let (st_ok, _) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/proactive/sentinels")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "Read-Only K8s Probe",
                        "poll_interval_secs": 60,
                        "probe": {
                            "kind": "mcp_read_query",
                            "server": "kubernetes",
                            "tool": "pods_list",
                            "args_json": "{}"
                        },
                        "predicate": {
                            "op": "json_path_gt",
                            "path": "value",
                            "threshold": 1.0
                        },
                        "enabled": false
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st_ok, StatusCode::CREATED);

        // 3. Even if a legacy/tampered W2 sentinel spec exists in storage, execute_sentinel MUST
        //    return an explicit policy violation error (403) instead of treating it as probe_offline!
        let legacy_id = SentinelId::new_random();
        let legacy_spec = SentinelSpec {
            id: legacy_id,
            name: "Legacy Mutating Sentinel".to_string(),
            poll_interval_secs: 60,
            probe: SentinelProbeKind::McpReadQuery {
                server: "deployer".to_string(),
                tool: "provision".to_string(),
                args_json: "{}".to_string(),
            },
            predicate: SentinelPredicate::JsonPathGt {
                path: "value".to_string(),
                threshold: 0.5,
            },
            dedup_key_path: None,
            min_consecutive_matches: 1,
            cooldown_secs: 60,
            triage_tier: ModelTier::T0Fast,
            triage_budget: BudgetEnvelope::default(),
            urgency: NotificationUrgency::P1Action,
            enabled: false,
        };
        runtime
            .storage()
            .upsert_sentinel(&legacy_spec, "{}", 0, 0, None, 0, 0, None, None)
            .unwrap();

        let exec_res = runtime
            .atlas()
            .execute_sentinel(&runtime, legacy_id, false, None, runtime::now_ms())
            .await;
        let err_msg = exec_res.expect_err("mutating sentinel must fail with policy violation");
        assert!(
            err_msg.contains("policy violation"),
            "expected explicit policy violation, got: {err_msg}"
        );

        let (st_run, run_body) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/proactive/sentinels/{legacy_id}/run"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "dry_run": false }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st_run, StatusCode::FORBIDDEN);
        assert!(
            run_body["error"]
                .as_str()
                .unwrap_or("")
                .contains("policy violation")
        );

        runtime.shutdown().await;
    }

    #[tokio::test]
    async fn cadence_dispatch_resolves_proactive_model_override_while_chat_keeps_harness_config() {
        let dir = tempdir().unwrap();
        let mut cfg = MeridianConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        cfg.harness.primary = HarnessKind::AgyStreamJson;
        cfg.harness.fallback = HarnessKind::Mock;
        cfg.harness.agy_model = Some("gemini-4-neon-xhigh".into());
        cfg.harness.agy_effort = Some("xhigh".into());
        cfg.proactive.agy_model = Some("gemini-helium-medium".into());
        cfg.proactive.agy_effort = Some("medium".into());
        cfg.proactive.seed_defaults = true;
        cfg.mcp.token_path = dir.path().join("no-token");
        cfg.auth.require_csrf = false;
        cfg.auth.require_session_cookie = false;
        cfg.notifications.enable_dbus = false;
        cfg.notifications.quiet_hours_enabled = false;
        cfg.watches.include_catchup = false;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let runtime =
            RuntimeHandle::spawn(cfg, storage, mcp, Arc::new(SecretScrubber::new())).unwrap();
        let app = build_router(AppState::new(runtime.clone()));

        // Chat resolution stays on [harness] Neon xhigh; proactive resolution uses Helium medium.
        let chat_model = runtime.resolve_chat_agy_model();
        assert_eq!(chat_model.agy_model.as_deref(), Some("gemini-4-neon-xhigh"));
        assert_eq!(chat_model.agy_effort.as_deref(), Some("xhigh"));
        assert!(!chat_model.override_active);

        let pro_model = runtime.atlas().resolve_proactive_model(&runtime);
        assert_eq!(pro_model.agy_model.as_deref(), Some("gemini-helium-medium"));
        assert_eq!(pro_model.agy_effort.as_deref(), Some("medium"));
        assert!(pro_model.override_active);

        let (pro_backend, resolved) = runtime
            .atlas()
            .resolve_proactive_harness(&runtime, Some(HarnessKind::AgyStreamJson))
            .unwrap();
        assert_eq!(pro_backend.kind(), HarnessKind::AgyStreamJson);
        assert_eq!(resolved, pro_model);
        assert_eq!(
            runtime
                .harness_router()
                .chat_agy_model()
                .agy_model
                .as_deref(),
            Some("gemini-4-neon-xhigh")
        );
        assert_eq!(
            runtime
                .harness_router()
                .proactive_agy_model()
                .agy_model
                .as_deref(),
            Some("gemini-helium-medium")
        );

        // GET /api/v1/proactive/cadences exposes proactive_model diagnostics.
        let (st_list, list_body) = json_response(
            &app,
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/proactive/cadences")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st_list, StatusCode::OK);
        assert_eq!(
            list_body["proactive_model"]["agy_model"].as_str(),
            Some("gemini-helium-medium")
        );
        assert_eq!(
            list_body["proactive_model"]["agy_effort"].as_str(),
            Some("medium")
        );
        assert_eq!(
            list_body["proactive_model"]["override_active"].as_bool(),
            Some(true)
        );

        // Dry-run cadence surfaces resolved proactive model/effort in summary and response JSON.
        let cadence_id = list_body["cadences"][0]["spec"]["id"]
            .as_str()
            .expect("seeded cadence id");
        let (st_dry, dry_body) = json_response(
            &app,
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/proactive/cadences/{cadence_id}/run"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "dry_run": true }).to_string()))
                .unwrap(),
        )
        .await;
        assert_eq!(st_dry, StatusCode::OK);
        let summary = dry_body["run"]["summary"].as_str().unwrap_or("");
        assert!(
            summary.contains("agy_model=gemini-helium-medium, agy_effort=medium"),
            "dry-run summary should expose resolved proactive model/effort: {summary}"
        );
        assert_eq!(
            dry_body["proactive_model"]["agy_model"].as_str(),
            Some("gemini-helium-medium")
        );

        runtime.shutdown().await;
    }
}
