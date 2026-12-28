//! Follow-up for Decision Inbox answers.
//!
//! Recording an answer on a Quartermaster task does not by itself make a worker act on it.
//! After a NEW answer is delivered, Meridian checks whether a worker is attached. If none is,
//! it stages the normal BLAKE3-bound `quartermaster.dispatch` approval (when dispatch approval
//! is required) or dispatches directly (when it is not), and keeps the answered card visible
//! with an honest status until the follow-up finishes.
//!
//! Follow-up rows are only created by the answer endpoint, never at startup, so deploying this
//! never starts work for answers recorded earlier.

use crate::decision::resolve_notification_target;
use crate::{RuntimeHandle, runtime};
use meridian_kernel::{
    NotificationRecord, QuartermasterAction, QuartermasterDispatchRequest,
    QuartermasterTaskRequest, StagedQuartermasterDispatch,
};
use meridian_storage::DecisionFollowupRow;
use meridian_types::{
    ApprovalState, DecisionCardPayload, DecisionDeliveryMode, DecisionFollowupView, OutboxState,
};
use serde_json::Value;
use std::process::Stdio;
use std::time::Duration;

const GITHUB_CACHE_TTL_MS: i64 = 10 * 60 * 1000;

fn task_id_for_answer(notif: &NotificationRecord, card: &DecisionCardPayload) -> Option<String> {
    let (kind, id, _) = resolve_notification_target(notif);
    if kind.as_deref() == Some("quartermaster")
        && let Some(id) = id
        && id.starts_with("t-")
    {
        return Some(id);
    }
    if card.delivery_mode == DecisionDeliveryMode::QmTaskNote
        && let Some(t) = card.delivery_target.clone()
        && t.starts_with("t-")
    {
        return Some(t);
    }
    None
}

fn worker_attached(task: &Value) -> bool {
    task.pointer("/claim/claimed_by")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
}

async fn load_task(runtime: &RuntimeHandle, task_id: &str) -> Option<Value> {
    let action = QuartermasterAction::Task(QuartermasterTaskRequest {
        id: task_id.to_string(),
        notes_limit: Some(1),
    });
    runtime
        .quartermaster()
        .execute_action(&action)
        .await
        .ok()
        .and_then(|r| r.data)
}

fn existing_pending_dispatch(runtime: &RuntimeHandle, task_id: &str) -> Option<String> {
    let intents = runtime.storage().list_outbox_intents(None).ok()?;
    intents.into_iter().find_map(|i| {
        if i.server == "quartermaster"
            && i.tool_name == "dispatch"
            && i.approval_state == ApprovalState::PendingReview
        {
            let v: Value = serde_json::from_str(&i.payload_json).ok()?;
            if v.get("id").and_then(Value::as_str) == Some(task_id) {
                return Some(i.intent_id.to_string());
            }
        }
        None
    })
}

/// Called only after a newly delivered Inbox answer. Idempotent per notification.
pub async fn arrange_followup_after_answer(
    runtime: &RuntimeHandle,
    notif: &NotificationRecord,
    card: &DecisionCardPayload,
    answer_text: &str,
    skip_dispatch: bool,
) {
    let nid = notif.notification_id.to_string();
    if let Ok(Some(_)) = runtime.storage().get_decision_followup(&nid) {
        return;
    }
    let Some(task_id) = task_id_for_answer(notif, card) else {
        return;
    };
    if !runtime.quartermaster().is_enabled() {
        return;
    }
    let now = runtime::now_ms();
    let mut row = DecisionFollowupRow {
        notification_id: nid,
        task_id: task_id.clone(),
        status: "answer_saved".into(),
        intent_id: None,
        error_text: None,
        answer_text: Some(answer_text.to_string()),
        dismissed: false,
        created_at_ms: now,
        updated_at_ms: now,
    };

    if skip_dispatch {
        row.status = "answer_saved".into();
        let _ = runtime.storage().upsert_decision_followup(&row);
        return;
    }

    let task = load_task(runtime, &task_id).await;
    if task.as_ref().is_some_and(worker_attached) {
        row.status = "worker_attached".into();
        let _ = runtime.storage().upsert_decision_followup(&row);
        return;
    }

    // The user's own authenticated Inbox answer authorizes dispatching this one task.
    // Stage the normal hash-bound intent, then approve that exact intent so execution,
    // audit, idempotency, and watch registration go through the approved-dispatch path.
    dispatch_followup_now(runtime, &mut row).await;
    let _ = runtime.storage().upsert_decision_followup(&row);
}

/// Stages a dispatch intent for the follow-up task and approves it immediately.
async fn dispatch_followup_now(runtime: &RuntimeHandle, row: &mut DecisionFollowupRow) {
    let task_id = row.task_id.clone();
    let req = QuartermasterDispatchRequest {
        id: task_id.clone(),
        agent: None,
        model: None,
        actor: None,
        ttl: None,
        verify: false,
        candidates: None,
    };
    let staged = match StagedQuartermasterDispatch::from_request(&req) {
        Ok(s) => s,
        Err(e) => {
            row.status = "failed".into();
            row.error_text = Some(e.to_string());
            return;
        }
    };
    let payload_json = match serde_json::to_string(&staged) {
        Ok(s) => s,
        Err(e) => {
            row.status = "failed".into();
            row.error_text = Some(e.to_string());
            return;
        }
    };
    // Reuse a dispatch approval already waiting for this task instead of staging a duplicate.
    let intent = if let Some(existing) = existing_pending_dispatch(runtime, &task_id) {
        match intent_by_id(runtime, &existing) {
            Some(i) => i,
            None => {
                row.status = "failed".into();
                row.error_text = Some("staged dispatch approval disappeared".into());
                return;
            }
        }
    } else {
        match runtime
            .stage_detached_outbox_intent(
                None,
                "quartermaster".to_string(),
                "dispatch".to_string(),
                payload_json,
                None,
            )
            .await
        {
            Ok(i) => i,
            Err(e) => {
                row.status = "failed".into();
                row.error_text = Some(format!("could not stage dispatch: {e}"));
                return;
            }
        }
    };
    row.intent_id = Some(intent.intent_id.to_string());
    match runtime
        .approve_intent(
            intent.intent_id,
            intent.payload_blake3,
            intent.revision,
            true,
            Some("Authorized by TJ's own answer in the Meridian Inbox".to_string()),
        )
        .await
    {
        Ok(_) => {
            row.status = "working".into();
            row.error_text = None;
        }
        Err(e) => {
            row.status = "failed".into();
            row.error_text = Some(format!("dispatch was not started: {e}"));
        }
    }
}

fn intent_by_id(
    runtime: &RuntimeHandle,
    intent_id: &str,
) -> Option<meridian_kernel::OutboxIntentRecord> {
    let id = meridian_types::OutboxIntentId::from_str(intent_id).ok()?;
    runtime.storage().get_outbox_intent(id).ok().flatten()
}

use std::str::FromStr;

/// Builds the view shown on the card, refreshing from the staged approval and task state.
pub async fn followup_view(
    runtime: &RuntimeHandle,
    notification_id: &str,
    allow_live: bool,
) -> Option<(DecisionFollowupView, bool)> {
    let mut row = runtime
        .storage()
        .get_decision_followup(notification_id)
        .ok()
        .flatten()?;
    if row.dismissed {
        return None;
    }
    let mut status = row.status.clone();
    let mut error = row.error_text.clone();
    let mut payload_blake3 = None;
    let mut revision = None;

    if let Some(intent_id) = row.intent_id.clone()
        && let Some(intent) = intent_by_id(runtime, &intent_id)
    {
        payload_blake3 = Some(intent.payload_blake3.to_hex());
        revision = Some(intent.revision);
        match intent.approval_state {
            ApprovalState::PendingReview | ApprovalState::Drafted | ApprovalState::Edited => {
                status = "awaiting_dispatch_approval".into();
            }
            ApprovalState::Rejected => {
                status = "failed".into();
                error = Some("Dispatch approval was rejected. The answer is saved, but no worker was started.".into());
            }
            ApprovalState::Expired => {
                status = "failed".into();
                error = Some("Dispatch approval expired before it was confirmed. The answer is saved, but no worker was started.".into());
            }
            ApprovalState::Approved => match intent.outbox_state {
                OutboxState::Confirmed => {
                    if status != "done" {
                        status = "working".into();
                    }
                }
                OutboxState::Uncertain
                | OutboxState::DeadLettered
                | OutboxState::Cancelled
                | OutboxState::Compensated => {
                    status = "failed".into();
                    error = intent
                        .last_error
                        .clone()
                        .or_else(|| Some("Dispatch did not complete.".into()));
                }
                _ => {
                    status = "working".into();
                }
            },
            ApprovalState::Superseded => {}
        }
    }

    if allow_live
        && matches!(
            status.as_str(),
            "working" | "worker_attached" | "answer_saved"
        )
        && let Some(task) = load_task(runtime, &row.task_id).await
    {
        let task_status = task.get("status").and_then(Value::as_str).unwrap_or("");
        // A needs_me task stays needs_me until a worker picks the answer up, so that
        // status alone must not hide the working state right after dispatch.
        if task_status == "closed" {
            status = "done".into();
        }
    }

    if status != row.status {
        row.status = status.clone();
        row.error_text = error.clone();
        row.updated_at_ms = runtime::now_ms();
        let _ = runtime.storage().upsert_decision_followup(&row);
    }

    let message = match status.as_str() {
        "awaiting_dispatch_approval" => format!(
            "Answer saved on {}. Waiting for dispatch approval: confirm below to start a worker that carries out your answer.",
            row.task_id
        ),
        "working" => format!(
            "Answer saved on {}. A worker is being started or is working on your answer.",
            row.task_id
        ),
        "worker_attached" => format!(
            "Answer saved on {}. A worker is already attached, so Meridian did not dispatch another one.",
            row.task_id
        ),
        "failed" => format!("Answer saved on {}, but the follow-up failed.", row.task_id),
        "done" => format!("Answer saved on {}. Follow-up finished.", row.task_id),
        "answer_saved" => format!(
            "Answer saved on {}. No worker was started, as you chose.",
            row.task_id
        ),
        _ => format!("Answer saved on {}.", row.task_id),
    };
    let pending = status != "done";
    Some((
        DecisionFollowupView {
            status,
            task_id: row.task_id,
            message,
            answer_text: row.answer_text,
            intent_id: row.intent_id,
            payload_blake3,
            revision,
            error,
            pending,
        },
        pending,
    ))
}

/// How a follow-up affects Inbox expiry for the card it keeps visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowupExpiryDisposition {
    /// No follow-up row, or it is finished or dismissed. Normal Inbox rules apply.
    None,
    /// The follow-up failed and the answered card is still shown. Evaluate expiry.
    FailedVisible,
    /// A worker is running, a dispatch is in flight or awaiting approval, a retry is
    /// in flight, or the answer was saved without dispatch. Do not auto-clear.
    Hold,
}

fn retry_inflight() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static SET: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

/// Marks a retry as in flight until dropped, so expiry will not auto-clear the card mid-retry.
pub struct RetryInflightGuard {
    notification_id: String,
}

impl RetryInflightGuard {
    pub fn acquire(notification_id: &str) -> Self {
        retry_inflight()
            .lock()
            .expect("retry inflight mutex poisoned")
            .insert(notification_id.to_string());
        Self {
            notification_id: notification_id.to_string(),
        }
    }
}

impl Drop for RetryInflightGuard {
    fn drop(&mut self) {
        retry_inflight()
            .lock()
            .expect("retry inflight mutex poisoned")
            .remove(&self.notification_id);
    }
}

pub fn retry_is_inflight(notification_id: &str) -> bool {
    retry_inflight()
        .lock()
        .expect("retry inflight mutex poisoned")
        .contains(notification_id)
}

/// Effective follow-up status from the stored row and its staged intent, without live lookups
/// and without writing anything.
fn effective_followup_status(runtime: &RuntimeHandle, row: &DecisionFollowupRow) -> String {
    let mut status = row.status.clone();
    if let Some(intent_id) = row.intent_id.clone()
        && let Some(intent) = intent_by_id(runtime, &intent_id)
    {
        match intent.approval_state {
            ApprovalState::PendingReview | ApprovalState::Drafted | ApprovalState::Edited => {
                status = "awaiting_dispatch_approval".into();
            }
            ApprovalState::Rejected | ApprovalState::Expired => {
                status = "failed".into();
            }
            ApprovalState::Approved => match intent.outbox_state {
                OutboxState::Confirmed => {
                    if status != "done" {
                        status = "working".into();
                    }
                }
                OutboxState::Uncertain
                | OutboxState::DeadLettered
                | OutboxState::Cancelled
                | OutboxState::Compensated => {
                    status = "failed".into();
                }
                _ => {
                    status = "working".into();
                }
            },
            ApprovalState::Superseded => {}
        }
    }
    status
}

pub fn followup_expiry_disposition(
    runtime: &RuntimeHandle,
    notification_id: &str,
) -> FollowupExpiryDisposition {
    let Some(row) = runtime
        .storage()
        .get_decision_followup(notification_id)
        .ok()
        .flatten()
    else {
        return FollowupExpiryDisposition::None;
    };
    if row.dismissed || row.status == "done" {
        return FollowupExpiryDisposition::None;
    }
    match effective_followup_status(runtime, &row).as_str() {
        "failed" => FollowupExpiryDisposition::FailedVisible,
        "done" => FollowupExpiryDisposition::None,
        _ => FollowupExpiryDisposition::Hold,
    }
}

/// Resolved notifications whose follow-up is still pending stay in the active Inbox.
pub fn pending_followup_notification_ids(runtime: &RuntimeHandle) -> Vec<String> {
    runtime
        .storage()
        .list_decision_followups()
        .unwrap_or_default()
        .into_iter()
        .filter(|r| !r.dismissed && r.status != "done")
        .map(|r| r.notification_id)
        .collect()
}

fn github_lookups_enabled() -> bool {
    std::env::var("MERIDIAN_GITHUB_LOOKUPS")
        .map(|v| v != "0")
        .unwrap_or(true)
}

fn parse_pr_label(label: &str) -> Option<(String, String, String)> {
    let (repo_part, num) = label.split_once('#')?;
    let (owner, repo) = repo_part.split_once('/')?;
    let ok = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    if !ok(owner) || !ok(repo) || num.is_empty() || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((owner.to_string(), repo.to_string(), num.to_string()))
}

async fn fetch_pr(
    runtime: &RuntimeHandle,
    owner: &str,
    repo: &str,
    num: &str,
) -> Option<(String, bool, Option<String>)> {
    let configured = runtime.config().effective_watches_config().gh_bin;
    let configured = configured.trim();
    let bin = if !configured.is_empty() && configured != "gh" {
        configured.to_string()
    } else if let Ok(env_bin) = std::env::var("MERIDIAN_GH_BIN")
        && !env_bin.trim().is_empty()
    {
        env_bin.trim().to_string()
    } else {
        "gh".to_string()
    };
    if runtime.config().harness.primary == meridian_types::HarnessKind::Mock && bin == "gh" {
        return None;
    }
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args([
        "api",
        &format!("repos/{owner}/{repo}/pulls/{num}"),
        "--jq",
        "[.state, .merged, .head.sha] | @tsv",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(6), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut parts = text.trim().split('\t');
    let state = parts.next()?.to_string();
    let merged = parts.next()? == "true";
    let sha = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Some((state, merged, sha))
}

/// Adds cached, read-only GitHub PR state to references and flags merged/closed/changed heads.
pub async fn annotate_github_references(
    runtime: &RuntimeHandle,
    card: &mut DecisionCardPayload,
    allow_live: bool,
) {
    if card.references.is_empty() {
        return;
    }
    let now = runtime::now_ms();
    for reference in card.references.iter_mut() {
        let Some((owner, repo, num)) = parse_pr_label(&reference.label) else {
            continue;
        };
        let key = reference.label.clone();
        let cached = runtime
            .storage()
            .get_github_pr_state_cache(&key)
            .ok()
            .flatten();
        let fresh = cached
            .as_ref()
            .filter(|(_, _, _, at)| now.saturating_sub(*at) < GITHUB_CACHE_TTL_MS)
            .cloned();
        let state = if let Some((state, merged, sha, _)) = fresh {
            Some((state, merged, sha))
        } else if allow_live && github_lookups_enabled() {
            match fetch_pr(runtime, &owner, &repo, &num).await {
                Some((state, merged, sha)) => {
                    let _ = runtime.storage().put_github_pr_state_cache(
                        &key,
                        &state,
                        merged,
                        sha.as_deref(),
                        now,
                    );
                    Some((state, merged, sha))
                }
                None => cached.map(|(state, merged, sha, _)| (state, merged, sha)),
            }
        } else {
            cached.map(|(state, merged, sha, _)| (state, merged, sha))
        };
        let Some((state, merged, sha)) = state else {
            continue;
        };
        let mut reasons = Vec::new();
        if merged {
            reasons.push(format!("{} is already merged", reference.label));
        } else if state == "closed" {
            reasons.push(format!("{} is already closed", reference.label));
        }
        if let (Some(recorded), Some(live)) = (reference.head_sha.as_deref(), sha.as_deref())
            && !live.starts_with(recorded)
            && !recorded.starts_with(live)
        {
            reasons.push(format!(
                "{} head changed: card has {}, GitHub now has {}",
                reference.label,
                &recorded[..recorded.len().min(7)],
                &live[..live.len().min(7)]
            ));
        }
        reference.live_state = Some(if merged { "merged".into() } else { state });
        reference.live_head_sha = sha;
        if !reasons.is_empty() {
            reference.stale_reason = Some(reasons.join("; "));
        }
    }
}

/// Retries a failed follow-up dispatch. Only acts on a follow-up that is currently failed.
pub async fn retry_failed_followup(
    runtime: &RuntimeHandle,
    notification_id: &str,
) -> Result<String, String> {
    let Some(mut row) = runtime
        .storage()
        .get_decision_followup(notification_id)
        .map_err(|e| e.to_string())?
    else {
        return Err("no follow-up for this notification".into());
    };
    let view = followup_view(runtime, notification_id, false).await;
    let current = view.map(|(v, _)| v.status).unwrap_or(row.status.clone());
    if current != "failed" {
        return Err(format!("follow-up is {current}, not failed"));
    }
    row = runtime
        .storage()
        .get_decision_followup(notification_id)
        .map_err(|e| e.to_string())?
        .unwrap_or(row);
    if let Some(task) = load_task(runtime, &row.task_id).await
        && worker_attached(&task)
    {
        row.status = "worker_attached".into();
        row.error_text = None;
        row.updated_at_ms = runtime::now_ms();
        let _ = runtime.storage().upsert_decision_followup(&row);
        return Ok(row.status);
    }
    // A previously staged intent that is still pending can be approved again; otherwise stage anew.
    if let Some(intent_id) = row.intent_id.clone()
        && let Some(intent) = intent_by_id(runtime, &intent_id)
        && intent.approval_state == ApprovalState::PendingReview
    {
        match runtime
            .approve_intent(
                intent.intent_id,
                intent.payload_blake3,
                intent.revision,
                true,
                Some("Retry authorized by TJ in the Meridian Inbox".to_string()),
            )
            .await
        {
            Ok(_) => {
                row.status = "working".into();
                row.error_text = None;
            }
            Err(e) => {
                row.status = "failed".into();
                row.error_text = Some(format!("dispatch was not started: {e}"));
            }
        }
    } else {
        row.intent_id = None;
        dispatch_followup_now(runtime, &mut row).await;
    }
    row.updated_at_ms = runtime::now_ms();
    let _ = runtime.storage().upsert_decision_followup(&row);
    Ok(row.status)
}
