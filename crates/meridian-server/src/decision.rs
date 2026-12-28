use crate::inbox_expiry::{AnswerRecheckOutcome, lookup_refreshed_options};
use crate::quartermaster::QuartermasterError;
use crate::{AppState, RuntimeHandle, api_error, runtime};
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use meridian_kernel::{
    DECISION_OPTIONS_SYSTEM_PROMPT, MAX_QM_ANSWER_TEXT_CHARS, NotificationRecord,
    QuartermasterAction, QuartermasterDecisionAnswerRequest, QuartermasterDecisionListRequest,
    QuartermasterNoteRequest, QuartermasterTaskRequest, apply_derived_options,
    apply_expiry_to_decision_card, build_decision_options_prompt, build_fallback_decision_payload,
    compute_changed_state_hash, dropped_references_still_visible, format_needs_me_answer_note,
    format_qm_decision_answer, parse_helium_derived_options, parse_quartermaster_decision_row,
    parse_quartermaster_task_decision, validate_decision_id, validate_task_id,
};
use meridian_storage::{
    BeginNotificationDeliveryInput, DeliveryClaimResult, FinishNotificationDeliveryInput,
};
use meridian_types::{
    DecisionCardPayload, DecisionChoice, DecisionDeliveryMode, DecisionDeliveryRecord,
    DecisionDeliveryStatus, HarnessKind, InboxExpiryView, NotificationId, NotificationTriageState,
    SecretScrubber, ThreadId, TimestampMs, TurnId, WatchId, WatchKind, derive_notification_target,
    is_notification_effectively_active, is_snooze_expired,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::debug;

/// Cache TTL for active Quartermaster decision cards (60 seconds).
const ACTIVE_DECISION_CACHE_TTL_MS: i64 = 60_000;
/// Bounded wall-clock timeout for read-time Quartermaster task enrichment on Inbox load.
const LIVE_TASK_ENRICH_TIMEOUT: Duration = Duration::from_secs(4);
/// Bounded wall-clock timeout for read-time Quartermaster decision list lookup.
const LIVE_DECISION_LIST_TIMEOUT: Duration = Duration::from_secs(3);
/// Maximum concurrent read-time Quartermaster lookups during a single Inbox load.
const MAX_CONCURRENT_LIVE_ENRICHMENTS: usize = 4;
/// Maximum number of active/snoozed items eligible for live read-time QM fetch per Inbox request.
const MAX_LIVE_FETCHES_PER_LIST: usize = 12;
/// Cooldown after a failed/timed-out Helium option derivation before retrying the same hash.
const DERIVATION_FAILURE_COOLDOWN: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
enum DerivationState {
    InFlight,
    FailedAt(Instant),
    Done,
}

/// Process-local deduplication tracker for non-blocking background Helium option derivations.
#[derive(Clone, Default)]
pub struct DecisionDerivationTracker {
    states: Arc<Mutex<HashMap<String, DerivationState>>>,
}

impl DecisionDerivationTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if a derivation for `content_hash` is currently running.
    pub fn is_in_flight(&self, content_hash: &str) -> bool {
        let guard = self.states.lock().expect("derivation tracker lock");
        matches!(guard.get(content_hash), Some(DerivationState::InFlight))
    }

    /// Attempts to claim derivation ownership for `content_hash`.
    /// Returns `true` if the caller should spawn the background Helium task.
    pub fn try_claim(&self, content_hash: &str) -> bool {
        let mut guard = self.states.lock().expect("derivation tracker lock");
        match guard.get(content_hash) {
            Some(DerivationState::InFlight) | Some(DerivationState::Done) => false,
            Some(DerivationState::FailedAt(at)) if at.elapsed() < DERIVATION_FAILURE_COOLDOWN => {
                false
            }
            _ => {
                guard.insert(content_hash.to_string(), DerivationState::InFlight);
                true
            }
        }
    }

    pub fn mark_done(&self, content_hash: &str) {
        let mut guard = self.states.lock().expect("derivation tracker lock");
        guard.insert(content_hash.to_string(), DerivationState::Done);
    }

    pub fn mark_failed(&self, content_hash: &str) {
        let mut guard = self.states.lock().expect("derivation tracker lock");
        guard.insert(
            content_hash.to_string(),
            DerivationState::FailedAt(Instant::now()),
        );
    }
}

/// Returns true when read-time live Quartermaster enrichment should invoke the configured binary.
/// Guards Mock-harness unit tests from accidentally spawning the host's live `quartermaster-rs`.
pub fn should_live_enrich_qm(runtime: &RuntimeHandle) -> bool {
    let qm = runtime.quartermaster();
    if !qm.is_enabled() {
        return false;
    }
    if runtime.config().harness.primary == HarnessKind::Mock
        && qm.config().bin.trim() == "quartermaster-rs"
    {
        return false;
    }
    true
}

/// Returns true when background Helium option derivation is permitted by config and safety guards.
/// Never invokes Neon or `xhigh`/`max` effort on live binaries, and never invokes the live host
/// `agy` binary inside Mock-harness tests.
pub fn should_spawn_helium_derivation(runtime: &RuntimeHandle) -> bool {
    if !runtime.config().proactive.decision_options_enabled {
        return false;
    }
    let uses_live_bin = runtime.harness_router().helium_uses_default_live_binary();
    if runtime.config().harness.primary == HarnessKind::Mock && uses_live_bin {
        return false;
    }
    let proactive = runtime.resolve_proactive_agy_model();
    if uses_live_bin {
        if let Some(ref model) = proactive.agy_model
            && model.to_ascii_lowercase().contains("neon")
        {
            debug!(
                model = %model,
                "skipping background decision option derivation: proactive model resolves to Neon"
            );
            return false;
        }
        if let Some(ref effort) = proactive.agy_effort
            && matches!(effort.to_ascii_lowercase().as_str(), "xhigh" | "max")
        {
            debug!(
                effort = %effort,
                "skipping background decision option derivation: proactive effort is xhigh/max"
            );
            return false;
        }
    }
    true
}

/// Resolves effective `(kind, id, key)` for a notification, falling back to deterministic
/// target derivation for legacy rows whose columns were never populated.
pub fn resolve_notification_target(
    rec: &NotificationRecord,
) -> (Option<String>, Option<String>, Option<String>) {
    if let (Some(kind), Some(id)) = (rec.target_kind.clone(), rec.target_id.clone()) {
        let key = rec
            .target_key
            .clone()
            .unwrap_or_else(|| format!("{kind}:{id}"));
        return (Some(kind), Some(id), Some(key));
    }
    if let Some(derived) = derive_notification_target(&rec.title, &rec.dedup_key) {
        return (Some(derived.kind), Some(derived.id), Some(derived.key));
    }
    (
        rec.target_kind.clone(),
        rec.target_id.clone(),
        rec.target_key.clone(),
    )
}

/// Enriches a list of notifications with structured `decision` payloads (performing bounded,
/// parallel, read-only Quartermaster lookups for uncached/stale active items so legacy rows with
/// `metadata_json = "{}"` are lazily backfilled on Inbox load).
pub async fn enrich_notifications_list(
    runtime: &RuntimeHandle,
    items: &[NotificationRecord],
    active_watch_ids: &HashSet<String>,
    active_watch_targets: &HashSet<(String, String)>,
    now_ms: TimestampMs,
) -> Vec<Value> {
    let ids: Vec<NotificationId> = items.iter().map(|r| r.notification_id).collect();
    let deliveries = runtime
        .storage()
        .list_notification_deliveries(&ids)
        .unwrap_or_default();

    let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_LIVE_ENRICHMENTS));
    let mut join_set = JoinSet::new();
    let mut live_budget = MAX_LIVE_FETCHES_PER_LIST;

    for (idx, rec) in items.iter().enumerate() {
        let eff_active_or_snoozed = !matches!(
            rec.triage_state,
            NotificationTriageState::Resolved | NotificationTriageState::Dismissed
        );
        let allow_live = if eff_active_or_snoozed && live_budget > 0 {
            let (kind, _, _) = resolve_notification_target(rec);
            if matches!(
                kind.as_deref(),
                Some("quartermaster") | Some("quartermaster_decision")
            ) {
                live_budget -= 1;
                true
            } else {
                false
            }
        } else {
            false
        };

        let rt = runtime.clone();
        let rec_clone = rec.clone();
        let delivery = deliveries
            .get(&rec.notification_id)
            .cloned()
            .or_else(|| extract_delivery_from_metadata(&rec.metadata_json));
        let sem_clone = sem.clone();

        join_set.spawn(async move {
            let _permit = sem_clone.acquire_owned().await.ok();
            let (payload, expiry) = build_decision_and_expiry_for_notification(
                &rt, &rec_clone, delivery, now_ms, allow_live,
            )
            .await;
            (idx, payload, expiry)
        });
    }

    let mut payloads: Vec<Option<(DecisionCardPayload, InboxExpiryView)>> = vec![None; items.len()];
    while let Some(Ok((idx, payload, expiry))) = join_set.join_next().await {
        if idx < payloads.len() {
            payloads[idx] = Some((payload, expiry));
        }
    }

    items
        .iter()
        .enumerate()
        .map(|(idx, rec)| {
            let pair = payloads[idx].as_ref();
            serialize_enriched_notification(
                rec,
                active_watch_ids,
                active_watch_targets,
                now_ms,
                pair.map(|(d, _)| d),
                pair.map(|(_, e)| e),
            )
        })
        .collect()
}

/// Non-blocking cache-only enrichment for a list of notifications (used for auto-cleared items
/// so rendering the collapsed auto-cleared section never triggers live external lookups).
pub async fn enrich_notifications_list_cached(
    runtime: &RuntimeHandle,
    items: &[NotificationRecord],
    active_watch_ids: &HashSet<String>,
    active_watch_targets: &HashSet<(String, String)>,
    now_ms: TimestampMs,
) -> Vec<Value> {
    let ids: Vec<NotificationId> = items.iter().map(|r| r.notification_id).collect();
    let deliveries = runtime
        .storage()
        .list_notification_deliveries(&ids)
        .unwrap_or_default();

    let mut out = Vec::with_capacity(items.len());
    for rec in items {
        let delivery = deliveries
            .get(&rec.notification_id)
            .cloned()
            .or_else(|| extract_delivery_from_metadata(&rec.metadata_json));
        let (payload, expiry) =
            build_decision_and_expiry_for_notification(runtime, rec, delivery, now_ms, false).await;
        out.push(serialize_enriched_notification(
            rec,
            active_watch_ids,
            active_watch_targets,
            now_ms,
            Some(&payload),
            Some(&expiry),
        ));
    }
    out
}

/// Fast, non-blocking enrichment for single-notification API responses (`/triage`, `/unwatch`,
/// `/open-in-chat`, `/answer`) using cache + fallback without spawning read-time subprocesses.
pub async fn enrich_single_notification_cached(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    active_watch_ids: &HashSet<String>,
    active_watch_targets: &HashSet<(String, String)>,
    now_ms: TimestampMs,
) -> Value {
    let delivery = runtime
        .storage()
        .get_notification_delivery(rec.notification_id)
        .ok()
        .flatten()
        .or_else(|| extract_delivery_from_metadata(&rec.metadata_json));
    let (payload, expiry) =
        build_decision_and_expiry_for_notification(runtime, rec, delivery, now_ms, false).await;
    serialize_enriched_notification(
        rec,
        active_watch_ids,
        active_watch_targets,
        now_ms,
        Some(&payload),
        Some(&expiry),
    )
}

pub fn serialize_enriched_notification(
    rec: &NotificationRecord,
    active_watch_ids: &HashSet<String>,
    active_watch_targets: &HashSet<(String, String)>,
    now_ms: TimestampMs,
    decision: Option<&DecisionCardPayload>,
    expiry: Option<&InboxExpiryView>,
) -> Value {
    let watch_active = rec
        .watch_id
        .as_ref()
        .is_some_and(|wid| active_watch_ids.contains(wid))
        || rec
            .target_kind
            .as_ref()
            .zip(rec.target_id.as_ref())
            .is_some_and(|(k, id)| active_watch_targets.contains(&(k.clone(), id.clone())));
    let snooze_expired = rec.triage_state == NotificationTriageState::Snoozed
        && is_snooze_expired(rec.snoozed_until.as_deref(), now_ms);
    let effective_triage_state = if snooze_expired {
        NotificationTriageState::Open
    } else {
        rec.triage_state
    };
    let mut val = serde_json::to_value(rec).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.insert("watch_active".into(), json!(watch_active));
        obj.insert("snooze_expired".into(), json!(snooze_expired));
        obj.insert(
            "effective_triage_state".into(),
            json!(effective_triage_state.as_str()),
        );
        if let Some(dec) = decision
            && let Ok(dec_val) = serde_json::to_value(dec)
        {
            obj.insert("decision".into(), dec_val);
        }
        if let Some(exp) = expiry
            && let Ok(exp_val) = serde_json::to_value(exp)
        {
            obj.insert("expiry".into(), exp_val);
        }
    }
    val
}

async fn build_decision_and_expiry_for_notification(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    delivery: Option<DecisionDeliveryRecord>,
    now_ms: TimestampMs,
    allow_live_fetch: bool,
) -> (DecisionCardPayload, InboxExpiryView) {
    let mut payload =
        build_decision_payload_for_notification(runtime, rec, delivery, now_ms, allow_live_fetch)
            .await;
    let expiry_rec = runtime.inbox_expiry().ensure_conditions_for_notification(
        runtime,
        rec,
        Some(&payload),
        None,
        now_ms,
    );
    let refreshed = lookup_refreshed_options(runtime, &payload, &expiry_rec);
    let options_refreshed =
        apply_expiry_to_decision_card(&mut payload, &expiry_rec, refreshed.as_ref());
    if !expiry_rec.changed_sources.is_empty() && !options_refreshed {
        let refreshed_hash =
            compute_changed_state_hash(&payload.content_hash, &expiry_rec.changed_sources);
        if runtime.decision_derivations().is_in_flight(&refreshed_hash) {
            payload.deriving_options = true;
        }
    }
    let mut view = expiry_rec.to_view(options_refreshed);
    // Partial resolution only drops finished references when at least one visible reference
    // remains. If the dropped references are still shown, do not claim they were dropped.
    if !view.auto_cleared && dropped_references_still_visible(&payload, &view.dropped_references) {
        view.dropped_references.clear();
        view.partial_resolution_note = None;
    }
    (payload, view)
}

async fn build_decision_payload_for_notification(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    delivery: Option<DecisionDeliveryRecord>,
    now_ms: TimestampMs,
    allow_live_fetch: bool,
) -> DecisionCardPayload {
    let (target_kind, target_id, target_key) = resolve_notification_target(rec);
    let is_active =
        is_notification_effectively_active(rec.triage_state, rec.snoozed_until.as_deref(), now_ms);

    let mut payload = match (target_kind.as_deref(), target_id.as_deref()) {
        (Some("quartermaster"), Some(task_id)) if validate_task_id(task_id).is_ok() => {
            let cache_key = format!("quartermaster:{task_id}");
            resolve_quartermaster_task_payload(
                runtime,
                rec,
                task_id,
                &cache_key,
                now_ms,
                allow_live_fetch,
                is_active,
            )
            .await
        }
        (Some("quartermaster_decision"), Some(dec_id)) if validate_decision_id(dec_id).is_ok() => {
            let cache_key = format!("quartermaster_decision:{dec_id}");
            resolve_quartermaster_decision_payload(
                runtime,
                rec,
                dec_id,
                &cache_key,
                now_ms,
                allow_live_fetch,
                is_active,
            )
            .await
        }
        (Some("quartermaster"), Some(dec_id)) if validate_decision_id(dec_id).is_ok() => {
            let cache_key = format!("quartermaster_decision:{dec_id}");
            resolve_quartermaster_decision_payload(
                runtime,
                rec,
                dec_id,
                &cache_key,
                now_ms,
                allow_live_fetch,
                is_active,
            )
            .await
        }
        _ => build_non_qm_fallback_payload(
            runtime,
            rec,
            target_kind.as_deref(),
            target_id.as_deref(),
        ),
    };

    // Merge cached Helium-derived options if the source was prose-only (no structured options).
    if payload.options.is_empty() {
        if let Ok(Some(derived)) = runtime
            .storage()
            .get_derived_decision_options(&payload.content_hash)
        {
            apply_derived_options(&mut payload, &derived);
        } else if is_active
            && should_spawn_helium_derivation(runtime)
            && is_worthy_of_helium_option_derivation(&payload)
        {
            let spawned_or_running = maybe_spawn_decision_options_derivation(
                runtime,
                rec.notification_id,
                target_key,
                payload.clone(),
            );
            payload.deriving_options = spawned_or_running;
        }
    }

    payload.last_delivery = delivery;
    let followup_pending = crate::decision_followup::followup_view(
        runtime,
        &rec.notification_id.to_string(),
        allow_live_fetch,
    )
    .await;
    if let Some((view, _)) = followup_pending {
        payload.followup = Some(view);
    }
    let github_live = allow_live_fetch || payload.followup.is_some();
    crate::decision_followup::annotate_github_references(runtime, &mut payload, github_live).await;
    payload
}

async fn resolve_quartermaster_task_payload(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    task_id: &str,
    cache_key: &str,
    now_ms: TimestampMs,
    allow_live_fetch: bool,
    is_active: bool,
) -> DecisionCardPayload {
    let cached = runtime
        .storage()
        .get_decision_context_cache(cache_key)
        .ok()
        .flatten();

    let cache_is_fresh = cached.as_ref().is_some_and(|c| {
        if !is_active {
            true
        } else {
            now_ms.saturating_sub(c.fetched_at_ms) < ACTIVE_DECISION_CACHE_TTL_MS
        }
    });

    if cache_is_fresh && let Some(c) = cached {
        return c.payload;
    }

    if allow_live_fetch
        && should_live_enrich_qm(runtime)
        && let Some(live_payload) =
            fetch_and_cache_qm_task_decision(runtime, task_id, cache_key, now_ms).await
    {
        return live_payload;
    }

    if let Some(stale) = cached {
        return stale.payload;
    }

    build_non_qm_fallback_payload(runtime, rec, Some("quartermaster"), Some(task_id))
}

async fn resolve_quartermaster_decision_payload(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    dec_id: &str,
    cache_key: &str,
    now_ms: TimestampMs,
    allow_live_fetch: bool,
    is_active: bool,
) -> DecisionCardPayload {
    let cached = runtime
        .storage()
        .get_decision_context_cache(cache_key)
        .ok()
        .flatten();
    let cache_is_fresh = cached.as_ref().is_some_and(|c| {
        !is_active || now_ms.saturating_sub(c.fetched_at_ms) < ACTIVE_DECISION_CACHE_TTL_MS
    });
    if cache_is_fresh && let Some(c) = cached {
        return c.payload;
    }

    if allow_live_fetch && should_live_enrich_qm(runtime) {
        let action = QuartermasterAction::DecisionList(QuartermasterDecisionListRequest {
            task: None,
            all: true,
            limit: Some(50),
        });
        if let Ok(Ok(res)) = tokio::time::timeout(
            LIVE_DECISION_LIST_TIMEOUT,
            runtime.quartermaster().execute_action(&action),
        )
        .await
            && let Some(arr) = res.data.as_ref().and_then(Value::as_array)
            && let Some(row) = arr
                .iter()
                .find(|v| v.get("id").and_then(Value::as_str) == Some(dec_id))
            && let Some(parsed) = parse_quartermaster_decision_row(row)
        {
            let _ = runtime.storage().upsert_decision_context_cache(
                cache_key,
                "quartermaster_decision",
                &parsed,
                now_ms,
                now_ms,
            );
            return parsed;
        }
    }

    if let Some(stale) = cached {
        return stale.payload;
    }
    build_non_qm_fallback_payload(runtime, rec, Some("quartermaster_decision"), Some(dec_id))
}

async fn fetch_and_cache_qm_task_decision(
    runtime: &RuntimeHandle,
    task_id: &str,
    cache_key: &str,
    now_ms: TimestampMs,
) -> Option<DecisionCardPayload> {
    let task_action = QuartermasterAction::Task(QuartermasterTaskRequest {
        id: task_id.to_string(),
        notes_limit: Some(10),
    });
    let task_res = tokio::time::timeout(
        LIVE_TASK_ENRICH_TIMEOUT,
        runtime.quartermaster().execute_action(&task_action),
    )
    .await
    .ok()?
    .ok()?;
    let task_data = task_res.data?;

    // Best-effort lookup of open `qm.decisions` rows for this task.
    // Fails open to empty slice if unsupported by binary or timed out.
    let dec_action = QuartermasterAction::DecisionList(QuartermasterDecisionListRequest {
        task: Some(task_id.to_string()),
        all: false,
        limit: Some(10),
    });
    let open_decisions: Vec<Value> = match tokio::time::timeout(
        LIVE_DECISION_LIST_TIMEOUT,
        runtime.quartermaster().execute_action(&dec_action),
    )
    .await
    {
        Ok(Ok(res)) => res
            .data
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default(),
        _ => Vec::new(),
    };

    let parsed = parse_quartermaster_task_decision(&task_data, &open_decisions)?;
    let _ = runtime.storage().upsert_decision_context_cache(
        cache_key,
        "quartermaster",
        &parsed,
        now_ms,
        now_ms,
    );
    Some(parsed)
}

fn build_non_qm_fallback_payload(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
    target_kind: Option<&str>,
    target_id: Option<&str>,
) -> DecisionCardPayload {
    let linked_watch = rec
        .watch_id
        .as_deref()
        .and_then(|s| WatchId::from_str(s).ok())
        .and_then(|wid| runtime.storage().get_watch(wid).ok().flatten())
        .or_else(|| {
            let kind = target_kind.and_then(|k| WatchKind::from_str(k).ok())?;
            let tid = target_id?;
            runtime
                .storage()
                .get_active_watch_by_target(kind, tid)
                .ok()
                .flatten()
        });
    let watch_summary = linked_watch
        .as_ref()
        .and_then(|w| w.last_summary.as_deref());
    let watch_error = linked_watch.as_ref().and_then(|w| w.last_error.as_deref());

    build_fallback_decision_payload(
        &rec.title,
        &rec.body,
        target_kind,
        target_id,
        &rec.metadata_json,
        watch_summary,
        watch_error,
    )
}

fn is_worthy_of_helium_option_derivation(card: &DecisionCardPayload) -> bool {
    card.question.trim().chars().count() >= 12
        || card.details.as_deref().is_some_and(|d| d.len() >= 20)
}

/// Spawns a non-blocking background Helium step to derive 1–2 decision options for a prose-only
/// card, cached by `card.content_hash`. Never blocks Inbox load.
fn maybe_spawn_decision_options_derivation(
    runtime: &RuntimeHandle,
    notification_id: NotificationId,
    target_key: Option<String>,
    card: DecisionCardPayload,
) -> bool {
    let tracker = runtime.decision_derivations();
    let content_hash = card.content_hash.clone();
    if !tracker.try_claim(&content_hash) {
        return tracker.is_in_flight(&content_hash);
    }

    let rt = runtime.clone();
    let timeout = Duration::from_secs(
        runtime
            .config()
            .proactive
            .decision_options_timeout_secs
            .max(1),
    );
    let model_name = runtime.resolve_proactive_agy_model().agy_model;
    let cancel = runtime.shutdown_token().child_token();

    tokio::spawn(async move {
        let now = runtime::now_ms();
        let synthetic_thread = ThreadId::from_parts(now.max(0) as u64, 0xD3C1);
        let synthetic_turn = TurnId::from_parts(now.max(0) as u64, 0xD3C2);
        let prompt = build_decision_options_prompt(&card);
        let has_warning = card.warning.is_some();

        let res = rt
            .invoke_helium_prompt(
                synthetic_thread,
                synthetic_turn,
                DECISION_OPTIONS_SYSTEM_PROMPT,
                prompt,
                card.question.clone(),
                timeout,
                cancel,
            )
            .await;

        match res {
            Ok(raw_text) => {
                if let Some(derived) = parse_helium_derived_options(&raw_text, has_warning) {
                    let finish_ms = runtime::now_ms();
                    let _ = rt.storage().upsert_derived_decision_options(
                        &content_hash,
                        &derived,
                        model_name.as_deref(),
                        finish_ms,
                    );
                    if let Some(ref tk) = target_key
                        && let Ok(Some(mut cached)) = rt.storage().get_decision_context_cache(tk)
                        && cached.content_hash == content_hash
                    {
                        apply_derived_options(&mut cached.payload, &derived);
                        let _ = rt.storage().upsert_decision_context_cache(
                            tk,
                            &cached.source_kind,
                            &cached.payload,
                            cached.fetched_at_ms,
                            finish_ms,
                        );
                    }
                    rt.decision_derivations().mark_done(&content_hash);
                    rt.broadcast_notification_updated(Some(notification_id));
                } else {
                    debug!(
                        content_hash = %content_hash,
                        "helium decision option derivation returned unparseable output; keeping free-text reply"
                    );
                    rt.decision_derivations().mark_failed(&content_hash);
                    rt.broadcast_notification_updated(Some(notification_id));
                }
            }
            Err(err) => {
                debug!(
                    content_hash = %content_hash,
                    error = %err,
                    "helium decision option derivation failed or timed out; keeping free-text reply"
                );
                rt.decision_derivations().mark_failed(&content_hash);
                rt.broadcast_notification_updated(Some(notification_id));
            }
        }
    });

    true
}

fn extract_delivery_from_metadata(metadata_json: &str) -> Option<DecisionDeliveryRecord> {
    let val = serde_json::from_str::<Value>(metadata_json).ok()?;
    let ld = val.get("last_delivery")?;
    serde_json::from_value(ld.clone()).ok()
}

// =============================================================================
// HTTP Handler: POST /api/v1/notifications/{id}/answer
// =============================================================================

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnswerNotificationReq {
    #[serde(default)]
    pub option_id: Option<String>,
    #[serde(default)]
    pub free_text: Option<String>,
    #[serde(default)]
    pub expected_content_hash: Option<String>,
    /// Save the answer without starting a worker.
    #[serde(default)]
    pub skip_dispatch: bool,
}

pub async fn post_answer_notification(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<AnswerNotificationReq>,
) -> Response {
    let Ok(notification_id) = NotificationId::from_str(id.trim()) else {
        return api_error(StatusCode::NOT_FOUND, "notification not found");
    };

    let option_id = req
        .option_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let free_text = req
        .free_text
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if option_id.is_none() && free_text.is_none() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "either option_id or free_text is required",
        );
    }
    if let Some(ref text) = free_text {
        if text.contains('\0') {
            return api_error(
                StatusCode::BAD_REQUEST,
                "free_text must not contain NUL bytes",
            );
        }
        if text.chars().count() > MAX_QM_ANSWER_TEXT_CHARS {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!(
                    "free_text exceeds maximum length of {MAX_QM_ANSWER_TEXT_CHARS} characters"
                ),
            );
        }
    }

    let storage = state.runtime.storage();
    let Some(notif) = (match storage.get_notification(notification_id) {
        Ok(n) => n,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }) else {
        return api_error(StatusCode::NOT_FOUND, "notification not found");
    };

    let now_ms = runtime::now_ms();
    let existing_delivery = storage
        .get_notification_delivery(notification_id)
        .ok()
        .flatten()
        .or_else(|| extract_delivery_from_metadata(&notif.metadata_json));

    let already_delivered_previously = existing_delivery
        .as_ref()
        .is_some_and(|d| d.status == DecisionDeliveryStatus::Delivered);

    // Resolve the current decision card (live read-only lookup if QM cache is missing/stale).
    let mut card = build_decision_payload_for_notification(
        &state.runtime,
        &notif,
        existing_delivery,
        now_ms,
        true,
    )
    .await;

    // Recheck validity conditions (fresh or cached within short bound) BEFORE recording or
    // dispatching any new answer. Already-delivered replays stay idempotent without re-checking.
    if !already_delivered_previously {
        match state
            .runtime
            .inbox_expiry()
            .recheck_for_answer(
                &state.runtime,
                &notif,
                &card,
                option_id.as_deref(),
                req.expected_content_hash.as_deref(),
                now_ms,
            )
            .await
        {
            AnswerRecheckOutcome::Stale {
                stale_outcome,
                reason,
                ..
            } => {
                let counts = storage
                    .get_notification_counts(runtime::now_ms())
                    .unwrap_or_default();
                let (active_ids, active_targets) =
                    storage.active_watch_lookup().unwrap_or_default();
                let enriched = enrich_single_notification_cached(
                    &state.runtime,
                    &notif,
                    &active_ids,
                    &active_targets,
                    runtime::now_ms(),
                )
                .await;
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "ok": false,
                        "stale": true,
                        "stale_outcome": stale_outcome,
                        "stale_reason": reason,
                        "error": format!("Answer not delivered: {reason}"),
                        "notification": enriched,
                        "counts": counts,
                    })),
                )
                    .into_response();
            }
            AnswerRecheckOutcome::Valid { record } => {
                let refreshed = lookup_refreshed_options(&state.runtime, &card, &record);
                let _ = apply_expiry_to_decision_card(&mut card, &record, refreshed.as_ref());
            }
        }
    }

    if let Some(ref expected) = req.expected_content_hash
        && !expected.trim().is_empty()
        && expected.trim() != card.content_hash
    {
        return api_error(
            StatusCode::CONFLICT,
            "decision context changed since loaded; please refresh and review before answering",
        );
    }

    let chosen_option: Option<DecisionChoice> = if let Some(ref oid) = option_id {
        match card.options.iter().find(|o| o.id == *oid) {
            Some(opt) if opt.disabled => {
                let reason = opt
                    .disabled_reason
                    .clone()
                    .unwrap_or_else(|| "selected option is stale and disabled".into());
                let counts = storage
                    .get_notification_counts(runtime::now_ms())
                    .unwrap_or_default();
                let (active_ids, active_targets) =
                    storage.active_watch_lookup().unwrap_or_default();
                let enriched = enrich_single_notification_cached(
                    &state.runtime,
                    &notif,
                    &active_ids,
                    &active_targets,
                    runtime::now_ms(),
                )
                .await;
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "ok": false,
                        "stale": true,
                        "stale_outcome": "changed",
                        "stale_reason": reason,
                        "error": format!("Answer not delivered: {reason}"),
                        "notification": enriched,
                        "counts": counts,
                    })),
                )
                    .into_response();
            }
            Some(opt) => Some(opt.clone()),
            None => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("unknown option_id '{oid}' for this notification"),
                );
            }
        }
    } else {
        None
    };

    let chosen_label = chosen_option.as_ref().map(|o| o.label.clone());
    let answer_summary_text = build_answer_summary(chosen_option.as_ref(), free_text.as_deref());

    // Branch 1: Source cannot accept a direct answer -> labeled Chat handoff fallback.
    if card.delivery_mode == DecisionDeliveryMode::ChatFallback {
        let prefill = build_chat_fallback_prefill(
            &notif,
            &card,
            chosen_option.as_ref(),
            free_text.as_deref(),
        );
        let (thread_id, reused, updated_notif) =
            match crate::open_or_reuse_notification_chat_thread(&state.runtime, &notif).await {
                Ok(res) => res,
                Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
            };

        let delivery =
            match storage.finish_notification_delivery(&FinishNotificationDeliveryInput {
                notification_id,
                status: DecisionDeliveryStatus::Fallback,
                delivery_mode: DecisionDeliveryMode::ChatFallback,
                target_ref: card.delivery_target.clone(),
                selected_option_id: option_id.clone(),
                selected_option_label: chosen_label.clone(),
                answer_text: Some(answer_summary_text.clone()),
                formatted_payload: Some(prefill.clone()),
                content_hash: card.content_hash.clone(),
                error_text: None,
                now_ms,
            }) {
                Ok(d) => d,
                Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            };

        let updated = state
            .runtime
            .record_notification_answer(
                notification_id,
                DecisionDeliveryMode::ChatFallback,
                DecisionDeliveryStatus::Fallback,
                card.delivery_target.clone(),
                option_id,
                chosen_label,
                Some(answer_summary_text),
                None,
            )
            .await
            .unwrap_or(updated_notif);

        let counts = storage
            .get_notification_counts(runtime::now_ms())
            .unwrap_or_default();
        let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
        let enriched = enrich_single_notification_cached(
            &state.runtime,
            &updated,
            &active_ids,
            &active_targets,
            runtime::now_ms(),
        )
        .await;

        return (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "delivery_status": "fallback",
                "already_delivered": false,
                "delivery": delivery,
                "notification": enriched,
                "counts": counts,
                "chat_handoff": {
                    "thread_id": thread_id,
                    "initial_message": prefill,
                    "reused": reused,
                },
            })),
        )
            .into_response();
    }

    // Branch 2: Direct Quartermaster delivery (`qm_task_note` or `qm_decision`).
    let (action, target_ref, formatted_payload) = match card.delivery_mode {
        DecisionDeliveryMode::QmTaskNote => {
            let Some(task_id) = card.delivery_target.clone() else {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    "missing Quartermaster task target for note delivery",
                );
            };
            let note_body = match format_needs_me_answer_note(
                &card.question,
                &card.content_hash,
                chosen_option.as_ref(),
                free_text.as_deref(),
            ) {
                Ok(n) => n,
                Err(e) => return api_error(StatusCode::BAD_REQUEST, e),
            };
            let act = QuartermasterAction::Note(QuartermasterNoteRequest {
                id: task_id.clone(),
                text: note_body.clone(),
                actor: Some("TJ".to_string()),
            });
            if let Err(e) = act.validate() {
                return api_error(StatusCode::BAD_REQUEST, e.to_string());
            }
            (act, task_id, note_body)
        }
        DecisionDeliveryMode::QmDecision => {
            let Some(dec_id) = card.delivery_target.clone() else {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    "missing Quartermaster decision target for answer delivery",
                );
            };
            let answer_body =
                match format_qm_decision_answer(chosen_option.as_ref(), free_text.as_deref()) {
                    Ok(a) => a,
                    Err(e) => return api_error(StatusCode::BAD_REQUEST, e),
                };
            let act = QuartermasterAction::DecisionAnswer(QuartermasterDecisionAnswerRequest {
                id: dec_id.clone(),
                answer: answer_body.clone(),
                actor: Some("TJ".to_string()),
                via: "meridian-inbox".to_string(),
            });
            if let Err(e) = act.validate() {
                return api_error(StatusCode::BAD_REQUEST, e.to_string());
            }
            (act, dec_id, answer_body)
        }
        DecisionDeliveryMode::ChatFallback => unreachable!(),
    };

    // Atomic SQLite idempotency claim prevents duplicate writes on double-submit or race.
    let claim = match storage.begin_notification_delivery(&BeginNotificationDeliveryInput {
        notification_id,
        delivery_mode: card.delivery_mode,
        target_ref: Some(target_ref.clone()),
        selected_option_id: option_id.clone(),
        selected_option_label: chosen_label.clone(),
        answer_text: Some(answer_summary_text.clone()),
        formatted_payload: Some(formatted_payload.clone()),
        content_hash: card.content_hash.clone(),
        notification_is_resolved: notif.triage_state == NotificationTriageState::Resolved,
        now_ms,
    }) {
        Ok(c) => c,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    match claim {
        DeliveryClaimResult::AlreadyDelivered(prev) => {
            let counts = storage
                .get_notification_counts(runtime::now_ms())
                .unwrap_or_default();
            let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
            let enriched = enrich_single_notification_cached(
                &state.runtime,
                &notif,
                &active_ids,
                &active_targets,
                runtime::now_ms(),
            )
            .await;
            return (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "delivery_status": "delivered",
                    "already_delivered": true,
                    "delivery": prev,
                    "notification": enriched,
                    "counts": counts,
                })),
            )
                .into_response();
        }
        DeliveryClaimResult::InProgress => {
            return api_error(
                StatusCode::CONFLICT,
                "answer delivery is already in progress for this notification",
            );
        }
        DeliveryClaimResult::Claimed => {}
    }

    // Execute the narrow, validated, argv-only Quartermaster bridge call.
    match state.runtime.quartermaster().execute_action(&action).await {
        Ok(exec_res) => {
            let done_ms = runtime::now_ms();
            let delivery =
                match storage.finish_notification_delivery(&FinishNotificationDeliveryInput {
                    notification_id,
                    status: DecisionDeliveryStatus::Delivered,
                    delivery_mode: card.delivery_mode,
                    target_ref: Some(target_ref.clone()),
                    selected_option_id: option_id.clone(),
                    selected_option_label: chosen_label.clone(),
                    answer_text: Some(answer_summary_text.clone()),
                    formatted_payload: Some(formatted_payload.clone()),
                    content_hash: card.content_hash.clone(),
                    error_text: None,
                    now_ms: done_ms,
                }) {
                    Ok(d) => d,
                    Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                };

            let updated = match state
                .runtime
                .record_notification_answer(
                    notification_id,
                    card.delivery_mode,
                    DecisionDeliveryStatus::Delivered,
                    Some(target_ref),
                    option_id,
                    chosen_label,
                    Some(answer_summary_text.clone()),
                    None,
                )
                .await
            {
                Ok(n) => n,
                Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            };

            // Only a newly delivered answer arranges follow-up. Replays of earlier answers
            // (AlreadyDelivered) never reach here, so old answered items are not dispatched.
            crate::decision_followup::arrange_followup_after_answer(
                &state.runtime,
                &updated,
                &card,
                &answer_summary_text,
                req.skip_dispatch,
            )
            .await;

            let counts = storage.get_notification_counts(done_ms).unwrap_or_default();
            let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
            let enriched = enrich_single_notification_cached(
                &state.runtime,
                &updated,
                &active_ids,
                &active_targets,
                done_ms,
            )
            .await;

            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "delivery_status": "delivered",
                    "already_delivered": false,
                    "delivery": delivery,
                    "bridge_action": exec_res.action,
                    "notification": enriched,
                    "counts": counts,
                })),
            )
                .into_response()
        }
        Err(qm_err) => {
            let fail_ms = runtime::now_ms();
            let scrubber = SecretScrubber::new();
            let scrubbed_err = scrubber.scrub(&qm_err.to_string());
            let status_code = match qm_err {
                QuartermasterError::Disabled => StatusCode::SERVICE_UNAVAILABLE,
                QuartermasterError::Validation(_) => StatusCode::BAD_REQUEST,
                QuartermasterError::PayloadHashMismatch { .. } => StatusCode::CONFLICT,
                QuartermasterError::TimedOut(_) => StatusCode::GATEWAY_TIMEOUT,
                QuartermasterError::Spawn { .. } | QuartermasterError::ProcessFailed { .. } => {
                    StatusCode::BAD_GATEWAY
                }
            };

            let delivery = storage
                .finish_notification_delivery(&FinishNotificationDeliveryInput {
                    notification_id,
                    status: DecisionDeliveryStatus::Failed,
                    delivery_mode: card.delivery_mode,
                    target_ref: Some(target_ref.clone()),
                    selected_option_id: option_id.clone(),
                    selected_option_label: chosen_label.clone(),
                    answer_text: Some(answer_summary_text.clone()),
                    formatted_payload: Some(formatted_payload),
                    content_hash: card.content_hash.clone(),
                    error_text: Some(scrubbed_err.clone()),
                    now_ms: fail_ms,
                })
                .ok();

            let updated = state
                .runtime
                .record_notification_answer(
                    notification_id,
                    card.delivery_mode,
                    DecisionDeliveryStatus::Failed,
                    Some(target_ref),
                    option_id,
                    chosen_label,
                    Some(answer_summary_text.clone()),
                    Some(scrubbed_err.clone()),
                )
                .await
                .unwrap_or(notif);

            let counts = storage.get_notification_counts(fail_ms).unwrap_or_default();
            let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
            let enriched = enrich_single_notification_cached(
                &state.runtime,
                &updated,
                &active_ids,
                &active_targets,
                fail_ms,
            )
            .await;

            (
                status_code,
                Json(json!({
                    "ok": false,
                    "error": scrubbed_err,
                    "delivery_status": "failed",
                    "delivery": delivery,
                    "notification": enriched,
                    "counts": counts,
                })),
            )
                .into_response()
        }
    }
}

fn build_answer_summary(chosen: Option<&DecisionChoice>, free_text: Option<&str>) -> String {
    match (chosen, free_text) {
        (Some(opt), Some(text)) => format!("{}. {} — {}", opt.number, opt.label, text),
        (Some(opt), None) => format!("{}. {}", opt.number, opt.label),
        (None, Some(text)) => text.to_string(),
        (None, None) => String::new(),
    }
}

fn build_chat_fallback_prefill(
    notif: &NotificationRecord,
    card: &DecisionCardPayload,
    chosen: Option<&DecisionChoice>,
    free_text: Option<&str>,
) -> String {
    let target = notif
        .target_id
        .as_deref()
        .or(card.delivery_target.as_deref())
        .unwrap_or(&notif.title);
    match (chosen, free_text) {
        (Some(opt), Some(text)) => {
            format!("For {target}: {}. {} — {}", opt.number, opt.label, text)
        }
        (Some(opt), None) => format!("For {target}: {}. {}", opt.number, opt.label),
        (None, Some(text)) => format!("For {target}: {text}"),
        (None, None) => format!("Regarding {target}: {}", card.question),
    }
}

/// Retries a failed follow-up dispatch for an Inbox answer.
pub async fn post_retry_followup(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let Ok(notification_id) = NotificationId::from_str(id.trim()) else {
        return api_error(StatusCode::NOT_FOUND, "notification not found");
    };
    // Hold the card against auto-clear for the whole retry, including the validity recheck.
    let _retry_guard =
        crate::decision_followup::RetryInflightGuard::acquire(&notification_id.to_string());
    let storage = state.runtime.storage();
    let Some(notif) = storage.get_notification(notification_id).ok().flatten() else {
        return api_error(StatusCode::NOT_FOUND, "notification not found");
    };
    // Recheck validity BEFORE dispatching. If the item is stale, do not dispatch and say why.
    match state
        .runtime
        .inbox_expiry()
        .recheck_for_retry(&state.runtime, &notif, runtime::now_ms())
        .await
    {
        AnswerRecheckOutcome::Stale {
            stale_outcome,
            reason,
            ..
        } => {
            let counts = storage
                .get_notification_counts(runtime::now_ms())
                .unwrap_or_default();
            let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
            let enriched = enrich_single_notification_cached(
                &state.runtime,
                &notif,
                &active_ids,
                &active_targets,
                runtime::now_ms(),
            )
            .await;
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "ok": false,
                    "stale": true,
                    "stale_outcome": stale_outcome,
                    "stale_reason": reason,
                    "error": format!("Retry not dispatched: {reason}"),
                    "notification": enriched,
                    "counts": counts,
                })),
            )
                .into_response();
        }
        AnswerRecheckOutcome::Valid { .. } => {}
    }
    match crate::decision_followup::retry_failed_followup(
        &state.runtime,
        &notification_id.to_string(),
    )
    .await
    {
        Ok(status) => {
            let storage = state.runtime.storage();
            let Some(updated) = storage.get_notification(notification_id).ok().flatten() else {
                return api_error(StatusCode::NOT_FOUND, "notification not found");
            };
            let (active_ids, active_targets) = storage.active_watch_lookup().unwrap_or_default();
            let enriched = enrich_single_notification_cached(
                &state.runtime,
                &updated,
                &active_ids,
                &active_targets,
                runtime::now_ms(),
            )
            .await;
            (
                StatusCode::OK,
                Json(json!({ "ok": true, "status": status, "notification": enriched })),
            )
                .into_response()
        }
        Err(e) => api_error(StatusCode::CONFLICT, e),
    }
}
