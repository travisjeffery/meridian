//! Generic Decision Inbox auto-expiry engine and read-only source-state adapters.
//!
//! Architecture & safety boundaries:
//! - Validity conditions (`SourceState`, `Deadline`, and fallback `ModelCheck`) are persisted
//!   in SQLite operational tables (`inbox_expiry_state`, `inbox_source_state_cache`,
//!   `inbox_model_check_log`) so WAL event-log replay (`mrd replay-verify`) stays deterministic.
//! - Zero-token checks (`SourceState` + `Deadline`) never call an LLM.
//! - Fallback `ModelCheck` runs ONLY for items with ZERO `SourceState` and ZERO `Deadline`
//!   conditions, using the read-only Helium backend, strictly throttled per item, only when
//!   related context changed, and bounded by a global hourly cap.
//! - Auto-clearing changes ONLY Meridian's own Inbox state (`inbox_expiry_state.auto_cleared`).
//!   It NEVER modifies Quartermaster tasks, Linear issues, or GitHub PRs, so Undo always works.
//! - All MCP lookups go through `McpMuxClient::call_tool` (which enforces 3-layer `admitter`
//!   exclusion and read-only `R2ReadExternal` classification).
//!
//! Extension points:
//! - To add a new source adapter (for example `grafana_alert` via `mcp-mux` or `deploy` via
//!   `deployer`), implement [`SourceStateAdapter`] and register it on [`SourceStateRegistry`]
//!   with [`SourceStateRegistry::register`].

use crate::decision::{resolve_notification_target, should_spawn_helium_derivation};
use crate::quartermaster::QuartermasterBridge;
use crate::{RuntimeHandle, runtime};
use async_trait::async_trait;
use meridian_kernel::{
    DECISION_OPTIONS_SYSTEM_PROMPT, ExpiryModelVerdict, INBOX_EXPIRY_MODEL_CHECK_SYSTEM_PROMPT,
    INFERENCE_RULE_VERSION, NotificationRecord, QuartermasterAction,
    QuartermasterDecisionListRequest, QuartermasterTaskRequest, aggregate_condition_evaluations,
    apply_expiry_to_decision_card, build_changed_head_refresh_prompt,
    build_expiry_model_check_prompt, build_fallback_decision_payload, canonical_github_pr_slug,
    compute_changed_state_hash, compute_eval_fingerprint, evaluate_condition_against_observation,
    evaluate_deadline_condition, extract_explicit_conditions_from_metadata,
    infer_validity_conditions, normalize_linear_issue_key, parse_expiry_model_check_response,
    parse_helium_derived_options, parse_quartermaster_task_decision, should_suppress_auto_clear,
    validate_decision_id, validate_task_id,
};
use meridian_mcp::{McpMuxClient, classify_tool_capability};
use meridian_types::{
    CasHash, ConditionEvalStatus, ConditionEvaluationResult, ConditionOrigin, DecisionCardPayload,
    HarnessKind, InboxExpiryOutcome, InboxExpiryRecord, NotificationId, NotificationTriageAction,
    NotificationTriageState, SourceStateObservation, ThreadId, TimestampMs, TurnId,
    ValidityCondition, ValidityConditionKind, WatchId, WatchKind, is_forbidden_server,
    validate_and_normalize_conditions,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, warn};

/// Maximum concurrent notification evaluations during a background expiry sweep.
const MAX_CONCURRENT_EXPIRY_EVALS: usize = 4;
/// Cache TTL for in-memory Linear MCP `tools/list` discovery.
const LINEAR_TOOL_DISCOVERY_TTL: Duration = Duration::from_secs(600);
/// Maximum stdout bytes read from `gh api` lookups.
const MAX_GH_STDOUT_BYTES: usize = 256 * 1024;

#[derive(Debug, Error)]
pub enum SourceLookupError {
    #[error("adapter disabled or guarded for target '{0}'")]
    Disabled(String),
    #[error("invalid target '{0}'")]
    InvalidTarget(String),
    #[error("policy blocked read-only lookup: {0}")]
    PolicyBlocked(String),
    #[error("lookup timed out after {0}ms")]
    TimedOut(u64),
    #[error("lookup failed: {0}")]
    Failed(String),
}

/// Pluggable read-only adapter interface returning normalized state for a referenced external source.
///
/// Built-in adapters:
/// - `"github_pr"` (`GithubPrSourceAdapter`): read-only `gh api` (merged, closed, approved, head SHA)
/// - `"linear_issue"` (`LinearIssueSourceAdapter`): read-only `mcp-mux` `"linear"` server (done, canceled)
/// - `"quartermaster_task"` (`QuartermasterTaskSourceAdapter`): read-only `QuartermasterBridge` (closed, not_needs_me)
///
/// Future adapters (e.g., `"grafana_alert"` via read-only `mcp-mux` alert/PromQL queries, or
/// `"deploy"` via read-only `deployer.getServiceDeployments`) only need to implement this trait
/// and register on [`SourceStateRegistry`].
#[async_trait]
pub trait SourceStateAdapter: Send + Sync {
    /// Canonical lowercase adapter identifier (e.g. `"github_pr"`, `"linear_issue"`, `"quartermaster_task"`).
    fn source_kind(&self) -> &'static str;

    /// Strictly read-only state lookup bounded by `timeout`. Must never mutate external state.
    async fn fetch_state(
        &self,
        target: &str,
        timeout: Duration,
    ) -> Result<SourceStateObservation, SourceLookupError>;
}

/// Extensible thread-safe registry of read-only [`SourceStateAdapter`] implementations.
#[derive(Clone, Default)]
pub struct SourceStateRegistry {
    adapters: Arc<RwLock<HashMap<String, Arc<dyn SourceStateAdapter>>>>,
}

impl SourceStateRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers (or replaces) a read-only source-state adapter.
    /// Rejects any forbidden server identifier (`admitter`).
    pub fn register(&self, adapter: Arc<dyn SourceStateAdapter>) {
        let kind = adapter.source_kind().trim().to_ascii_lowercase();
        if kind.is_empty() || is_forbidden_server(&kind) {
            warn!(source_kind = %kind, "refusing to register forbidden or empty source adapter");
            return;
        }
        self.adapters
            .write()
            .expect("source adapter registry lock")
            .insert(kind, adapter);
    }

    pub fn get(&self, source_kind: &str) -> Option<Arc<dyn SourceStateAdapter>> {
        let norm = source_kind.trim().to_ascii_lowercase();
        if is_forbidden_server(&norm) {
            return None;
        }
        self.adapters
            .read()
            .expect("source adapter registry lock")
            .get(&norm)
            .cloned()
    }
}

// =============================================================================
// Adapter 1: GitHub Pull Request (`github_pr`)
// =============================================================================

pub struct GithubPrSourceAdapter {
    configured_gh_bin: String,
    harness_primary: HarnessKind,
    storage: meridian_storage::Storage,
}

impl GithubPrSourceAdapter {
    pub fn new(
        configured_gh_bin: String,
        harness_primary: HarnessKind,
        storage: meridian_storage::Storage,
    ) -> Self {
        Self {
            configured_gh_bin,
            harness_primary,
            storage,
        }
    }

    fn resolve_gh_bin(&self) -> Result<String, SourceLookupError> {
        if std::env::var("MERIDIAN_GITHUB_LOOKUPS").is_ok_and(|v| v == "0") {
            return Err(SourceLookupError::Disabled(
                "MERIDIAN_GITHUB_LOOKUPS=0".into(),
            ));
        }
        let configured = self.configured_gh_bin.trim();
        let bin = if !configured.is_empty() && configured != "gh" {
            configured.to_string()
        } else if let Ok(env_bin) = std::env::var("MERIDIAN_GH_BIN")
            && !env_bin.trim().is_empty()
        {
            env_bin.trim().to_string()
        } else {
            "gh".to_string()
        };

        // Guard Mock-harness tests from invoking the host's live `gh` binary against GitHub.com.
        if self.harness_primary == HarnessKind::Mock && bin == "gh" {
            return Err(SourceLookupError::Disabled(
                "default live gh binary disabled under mock harness".into(),
            ));
        }
        Ok(bin)
    }
}

#[async_trait]
impl SourceStateAdapter for GithubPrSourceAdapter {
    fn source_kind(&self) -> &'static str {
        "github_pr"
    }

    async fn fetch_state(
        &self,
        target: &str,
        timeout: Duration,
    ) -> Result<SourceStateObservation, SourceLookupError> {
        let slug = canonical_github_pr_slug(target)
            .ok_or_else(|| SourceLookupError::InvalidTarget(target.to_string()))?;
        let (repo_part, num) = slug
            .split_once('#')
            .ok_or_else(|| SourceLookupError::InvalidTarget(target.to_string()))?;
        let (owner, repo) = repo_part
            .split_once('/')
            .ok_or_else(|| SourceLookupError::InvalidTarget(target.to_string()))?;

        let bin = self.resolve_gh_bin()?;
        let started = Instant::now();

        let pr_out = run_gh_readonly(
            &bin,
            &[
                "api",
                &format!("repos/{owner}/{repo}/pulls/{num}"),
                "--jq",
                "[.state, .merged, .head.sha] | @tsv",
            ],
            timeout,
        )
        .await?;

        let (raw_state, merged, head_sha, inline_review) = parse_github_pr_output(&pr_out)
            .ok_or_else(|| {
                SourceLookupError::Failed(format!("unparseable GitHub PR response for {slug}"))
            })?;

        // Fetch read-only reviews only when the PR is still open & unmerged and no inline review
        // decision was provided by the PR lookup. A reviews lookup failure degrades gracefully.
        let mut review_decision = inline_review;
        if !merged && raw_state.eq_ignore_ascii_case("open") && review_decision.is_none() {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining >= Duration::from_millis(250) {
                let reviews_res = run_gh_readonly(
                    &bin,
                    &["api", &format!("repos/{owner}/{repo}/pulls/{num}/reviews")],
                    remaining,
                )
                .await;
                if let Ok(reviews_out) = reviews_res {
                    review_decision = parse_github_reviews_decision(&reviews_out);
                }
            }
        }

        let now_ms = runtime::now_ms();
        // Keep legacy `github_pr_state_cache` updated as well for backwards compatibility.
        let _ = self.storage.put_github_pr_state_cache(
            &slug,
            &raw_state,
            merged,
            head_sha.as_deref(),
            now_ms,
        );

        let mut satisfied_states = Vec::new();
        let normalized_state = if merged {
            satisfied_states.push("merged".into());
            satisfied_states.push("closed".into());
            "merged".to_string()
        } else if raw_state.eq_ignore_ascii_case("closed") {
            satisfied_states.push("closed".into());
            "closed".to_string()
        } else if review_decision
            .as_deref()
            .is_some_and(|r| r.eq_ignore_ascii_case("APPROVED"))
        {
            satisfied_states.push("approved".into());
            "approved".to_string()
        } else {
            "open".to_string()
        };

        Ok(SourceStateObservation {
            normalized_state,
            satisfied_states,
            raw_state: Some(raw_state),
            head_sha,
            review_decision,
            detail: None,
            fetched_at_ms: now_ms,
        })
    }
}

async fn run_gh_readonly(
    bin: &str,
    args: &[&str],
    timeout: Duration,
) -> Result<String, SourceLookupError> {
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| SourceLookupError::TimedOut(timeout.as_millis() as u64))?
        .map_err(|e| SourceLookupError::Failed(format!("failed to spawn {bin}: {e}")))?;
    if !out.status.success() {
        return Err(SourceLookupError::Failed(format!(
            "{bin} exited with {:?}",
            out.status.code()
        )));
    }
    let slice = if out.stdout.len() > MAX_GH_STDOUT_BYTES {
        &out.stdout[..MAX_GH_STDOUT_BYTES]
    } else {
        &out.stdout
    };
    Ok(String::from_utf8_lossy(slice).trim().to_string())
}

fn parse_github_pr_output(text: &str) -> Option<(String, bool, Option<String>, Option<String>)> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Support JSON responses (in case a stub or caller omits jq) as well as standard 3-4 col TSV.
    if trimmed.starts_with('{')
        && let Ok(v) = serde_json::from_str::<Value>(trimmed)
    {
        let state = v.get("state").and_then(Value::as_str)?.trim().to_string();
        let merged = v.get("merged").and_then(Value::as_bool).unwrap_or(false)
            || state.eq_ignore_ascii_case("merged");
        let sha = v
            .pointer("/head/sha")
            .or_else(|| v.get("head_sha"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let review = v
            .get("reviewDecision")
            .or_else(|| v.get("review_decision"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| !s.is_empty());
        return Some((state, merged, sha, review));
    }

    let mut parts = trimmed.split('\t');
    let state = parts.next()?.trim().to_string();
    if state.is_empty() {
        return None;
    }
    let merged = parts.next()?.trim().eq_ignore_ascii_case("true");
    let sha = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "null")
        .map(String::from);
    let review = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "null")
        .map(|s| s.to_ascii_uppercase());
    Some((state, merged, sha, review))
}

fn parse_github_reviews_decision(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if matches!(
        trimmed.to_ascii_uppercase().as_str(),
        "APPROVED" | "CHANGES_REQUESTED" | "REVIEW_REQUIRED"
    ) {
        return Some(trimmed.to_ascii_uppercase());
    }
    let val: Value = serde_json::from_str(trimmed).ok()?;
    if let Some(obj) = val.as_object() {
        if let Some(dec) = obj
            .get("reviewDecision")
            .or_else(|| obj.get("review_decision"))
            .and_then(Value::as_str)
        {
            let up = dec.trim().to_ascii_uppercase();
            if !up.is_empty() {
                return Some(up);
            }
        }
        return None;
    }
    let arr = val.as_array()?;
    let mut latest_by_reviewer: HashMap<String, String> = HashMap::new();
    for (idx, item) in arr.iter().enumerate() {
        let Some(state) = item.get("state").and_then(Value::as_str) else {
            continue;
        };
        let state_up = state.trim().to_ascii_uppercase();
        if matches!(state_up.as_str(), "COMMENTED" | "PENDING" | "") {
            continue;
        }
        let reviewer = item
            .pointer("/user/login")
            .or_else(|| item.pointer("/author/login"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .unwrap_or_else(|| format!("reviewer-{idx}"));
        latest_by_reviewer.insert(reviewer, state_up);
    }
    if latest_by_reviewer
        .values()
        .any(|s| s == "CHANGES_REQUESTED")
    {
        return Some("CHANGES_REQUESTED".into());
    }
    if latest_by_reviewer.values().any(|s| s == "APPROVED") {
        return Some("APPROVED".into());
    }
    Some("REVIEW_REQUIRED".into())
}

// =============================================================================
// Adapter 2: Linear Issue via read-only `mcp-mux` `"linear"` (`linear_issue`)
// =============================================================================

/// Explicit allowlist of strictly read-only Linear MCP tools used by the expiry adapter.
/// `RetrieveEntities` comes first because the live mcp-mux Linear server exposes it (and
/// `ListIssues`) but not `get_issue`, and `ListIssues` has no identifier lookup argument.
const LINEAR_READONLY_ISSUE_TOOLS: &[&str] = &[
    "RetrieveEntities",
    "get_issue",
    "GetIssue",
    "list_issues",
    "ListIssues",
];

/// Read-only arguments for looking up one Linear issue with `tool`.
fn linear_lookup_args(tool: &str, canonical: &str) -> Value {
    match tool {
        "RetrieveEntities" => {
            json!({ "entities": [{ "type": "Issue", "id": canonical }] })
        }
        "list_issues" | "ListIssues" => json!({ "query": canonical }),
        _ => json!({ "id": canonical }),
    }
}

pub struct LinearIssueSourceAdapter {
    mcp: McpMuxClient,
    discovered_tool: Arc<RwLock<Option<(String, Instant)>>>,
}

impl LinearIssueSourceAdapter {
    pub fn new(mcp: McpMuxClient) -> Self {
        Self {
            mcp,
            discovered_tool: Arc::new(RwLock::new(None)),
        }
    }

    async fn resolve_readonly_tool(&self, timeout: Duration) -> Option<String> {
        {
            let guard = self.discovered_tool.read().expect("linear tool cache lock");
            if let Some((ref name, at)) = *guard
                && at.elapsed() < LINEAR_TOOL_DISCOVERY_TTL
            {
                return Some(name.clone());
            }
        }
        let listed = tokio::time::timeout(timeout, self.mcp.list_tools("linear"))
            .await
            .ok()?
            .ok()?;
        let names: HashSet<String> = listed
            .into_iter()
            .filter(|t| t.capability.is_read_only())
            .map(|t| t.name)
            .collect();
        for preferred in LINEAR_READONLY_ISSUE_TOOLS {
            if names.contains(*preferred) {
                let chosen = (*preferred).to_string();
                *self
                    .discovered_tool
                    .write()
                    .expect("linear tool cache lock") = Some((chosen.clone(), Instant::now()));
                return Some(chosen);
            }
        }
        None
    }

    async fn call_linear_readonly(
        &self,
        tool: &str,
        args: Value,
        timeout: Duration,
    ) -> Result<meridian_mcp::McpToolResult, SourceLookupError> {
        // Defense in depth: verify read-only classification before hitting McpMuxClient.
        if !classify_tool_capability("linear", tool).is_read_only() {
            return Err(SourceLookupError::PolicyBlocked(format!(
                "linear.{tool} is not read-only"
            )));
        }
        tokio::time::timeout(timeout, self.mcp.call_tool("linear", tool, args))
            .await
            .map_err(|_| SourceLookupError::TimedOut(timeout.as_millis() as u64))?
            .map_err(|e| SourceLookupError::Failed(e.to_string()))
    }
}

#[async_trait]
impl SourceStateAdapter for LinearIssueSourceAdapter {
    fn source_kind(&self) -> &'static str {
        "linear_issue"
    }

    async fn fetch_state(
        &self,
        target: &str,
        timeout: Duration,
    ) -> Result<SourceStateObservation, SourceLookupError> {
        let trimmed = target.trim();
        let canonical = normalize_linear_issue_key(trimmed)
            .or_else(|| is_uuid_like(trimmed).then(|| trimmed.to_string()))
            .ok_or_else(|| SourceLookupError::InvalidTarget(target.to_string()))?;

        let started = Instant::now();
        let discover_budget = timeout.min(Duration::from_secs(2));
        let discovered = self.resolve_readonly_tool(discover_budget).await;
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(SourceLookupError::TimedOut(timeout.as_millis() as u64));
        }

        let candidates: Vec<(&str, Value)> = match discovered.as_deref() {
            Some(tool) if LINEAR_READONLY_ISSUE_TOOLS.contains(&tool) => {
                vec![(tool, linear_lookup_args(tool, &canonical))]
            }
            _ => vec![
                (
                    "RetrieveEntities",
                    linear_lookup_args("RetrieveEntities", &canonical),
                ),
                ("get_issue", linear_lookup_args("get_issue", &canonical)),
            ],
        };

        let mut last_err = None;
        for (tool, args) in candidates {
            let rem = timeout.saturating_sub(started.elapsed());
            if rem.is_zero() {
                return Err(SourceLookupError::TimedOut(timeout.as_millis() as u64));
            }
            match self.call_linear_readonly(tool, args, rem).await {
                Ok(res) if !res.is_error => {
                    if let Some(obs) =
                        parse_linear_mcp_result(&canonical, &res.raw_json, &res.content_text)
                    {
                        return Ok(obs);
                    }
                    last_err = Some(SourceLookupError::Failed(format!(
                        "could not parse Linear issue state for {canonical} from {tool}"
                    )));
                }
                Ok(res) => {
                    last_err = Some(SourceLookupError::Failed(format!(
                        "linear.{tool} returned error: {}",
                        res.content_text
                    )));
                }
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            SourceLookupError::Failed(format!("linear lookup failed for {canonical}"))
        }))
    }
}

fn is_uuid_like(s: &str) -> bool {
    s.len() == 36 && s.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
}

fn parse_linear_mcp_result(
    target_key: &str,
    raw_json: &Value,
    content_text: &str,
) -> Option<SourceStateObservation> {
    let parsed_text = serde_json::from_str::<Value>(content_text.trim()).ok();
    let issue_obj = parsed_text
        .as_ref()
        .and_then(|v| find_linear_issue_object(v, target_key))
        .or_else(|| find_linear_issue_object(raw_json, target_key))?;

    let state_type = issue_obj
        .pointer("/state/type")
        .or_else(|| issue_obj.get("stateType"))
        .or_else(|| issue_obj.get("state_type"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase());
    let state_name = issue_obj
        .pointer("/state/name")
        .or_else(|| issue_obj.get("state").filter(|v| v.is_string()))
        .or_else(|| issue_obj.get("status").filter(|v| v.is_string()))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if state_type.is_none() && state_name.is_none() {
        return None;
    }

    let name_lower = state_name.as_deref().unwrap_or("").to_ascii_lowercase();
    let type_lower = state_type.as_deref().unwrap_or("");

    let (normalized_state, satisfied_states) = if type_lower == "completed"
        || matches!(
            name_lower.as_str(),
            "done" | "completed" | "closed" | "resolved" | "shipped"
        ) {
        ("done".to_string(), vec!["done".to_string()])
    } else if matches!(type_lower, "canceled" | "cancelled")
        || matches!(
            name_lower.as_str(),
            "canceled" | "cancelled" | "duplicate" | "wontfix" | "won't do" | "won't fix"
        )
    {
        ("canceled".to_string(), vec!["canceled".to_string()])
    } else {
        let norm = if !name_lower.is_empty() {
            name_lower.replace(' ', "_")
        } else {
            "open".to_string()
        };
        (norm, Vec::new())
    };

    Some(SourceStateObservation {
        normalized_state,
        satisfied_states,
        raw_state: state_name.or(state_type),
        head_sha: None,
        review_decision: None,
        detail: issue_obj
            .get("title")
            .and_then(Value::as_str)
            .map(String::from),
        fetched_at_ms: runtime::now_ms(),
    })
}

fn find_linear_issue_object<'a>(val: &'a Value, target_key: &str) -> Option<&'a Value> {
    if let Some(arr) = val.as_array() {
        // Prefer exact identifier/id match; fall back to sole element.
        if let Some(found) = arr
            .iter()
            .find(|item| issue_matches_target(item, target_key))
        {
            return Some(found);
        }
        if arr.len() == 1 && looks_like_linear_issue(&arr[0]) {
            return Some(&arr[0]);
        }
        return None;
    }
    let obj = val.as_object()?;
    if looks_like_linear_issue(val) {
        return Some(val);
    }
    for key in ["issue", "data", "entity", "result", "structuredContent"] {
        if let Some(sub) = obj.get(key)
            && let Some(found) = find_linear_issue_object(sub, target_key)
        {
            return Some(found);
        }
    }
    for arr_key in ["issues", "nodes", "entities", "items", "results"] {
        if let Some(sub) = obj.get(arr_key)
            && let Some(found) = find_linear_issue_object(sub, target_key)
        {
            return Some(found);
        }
    }
    None
}

fn looks_like_linear_issue(val: &Value) -> bool {
    let Some(obj) = val.as_object() else {
        return false;
    };
    obj.contains_key("state") || obj.contains_key("status") || obj.contains_key("stateType")
}

fn issue_matches_target(val: &Value, target_key: &str) -> bool {
    let Some(obj) = val.as_object() else {
        return false;
    };
    for field in ["identifier", "key", "id"] {
        if obj
            .get(field)
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case(target_key))
        {
            return true;
        }
    }
    false
}

// =============================================================================
// Adapter 3: Quartermaster Task / Decision (`quartermaster_task`)
// =============================================================================

pub struct QuartermasterTaskSourceAdapter {
    bridge: QuartermasterBridge,
    harness_primary: HarnessKind,
    storage: meridian_storage::Storage,
}

impl QuartermasterTaskSourceAdapter {
    pub fn new(
        bridge: QuartermasterBridge,
        harness_primary: HarnessKind,
        storage: meridian_storage::Storage,
    ) -> Self {
        Self {
            bridge,
            harness_primary,
            storage,
        }
    }

    fn is_live_allowed(&self) -> bool {
        if !self.bridge.is_enabled() {
            return false;
        }
        if self.harness_primary == HarnessKind::Mock
            && self.bridge.config().bin.trim() == "quartermaster-rs"
        {
            return false;
        }
        true
    }
}

#[async_trait]
impl SourceStateAdapter for QuartermasterTaskSourceAdapter {
    fn source_kind(&self) -> &'static str {
        "quartermaster_task"
    }

    async fn fetch_state(
        &self,
        target: &str,
        timeout: Duration,
    ) -> Result<SourceStateObservation, SourceLookupError> {
        if !self.is_live_allowed() {
            return Err(SourceLookupError::Disabled(
                "quartermaster bridge disabled or mock-guarded".into(),
            ));
        }
        let trimmed = target.trim();

        // Quartermaster decision (`dec-...`)
        if validate_decision_id(trimmed).is_ok() {
            let action = QuartermasterAction::DecisionList(QuartermasterDecisionListRequest {
                task: None,
                all: true,
                limit: Some(50),
            });
            let res = tokio::time::timeout(timeout, self.bridge.execute_action(&action))
                .await
                .map_err(|_| SourceLookupError::TimedOut(timeout.as_millis() as u64))?
                .map_err(|e| SourceLookupError::Failed(e.to_string()))?;
            let row = res
                .data
                .as_ref()
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter()
                        .find(|v| v.get("id").and_then(Value::as_str) == Some(trimmed))
                })
                .ok_or_else(|| {
                    SourceLookupError::Failed(format!("decision {trimmed} not found"))
                })?;
            let state = row
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("open")
                .trim()
                .to_ascii_lowercase();
            let satisfied_states = if state != "open" {
                vec!["closed".into(), "answered".into(), "not_needs_me".into()]
            } else {
                Vec::new()
            };
            return Ok(SourceStateObservation {
                normalized_state: state.clone(),
                satisfied_states,
                raw_state: Some(state),
                head_sha: None,
                review_decision: None,
                detail: None,
                fetched_at_ms: runtime::now_ms(),
            });
        }

        // Quartermaster task (`t-...`)
        validate_task_id(trimmed)
            .map_err(|_| SourceLookupError::InvalidTarget(trimmed.to_string()))?;
        let action = QuartermasterAction::Task(QuartermasterTaskRequest {
            id: trimmed.to_string(),
            notes_limit: Some(10),
        });
        let res = tokio::time::timeout(timeout, self.bridge.execute_action(&action))
            .await
            .map_err(|_| SourceLookupError::TimedOut(timeout.as_millis() as u64))?
            .map_err(|e| SourceLookupError::Failed(e.to_string()))?;
        let task_data = res
            .data
            .ok_or_else(|| SourceLookupError::Failed(format!("empty response for {trimmed}")))?;

        let now_ms = runtime::now_ms();
        // Warm decision_context_cache if not yet present so inferred conditions discover PR/Linear refs in notes.
        let cache_key = format!("quartermaster:{trimmed}");
        if self
            .storage
            .get_decision_context_cache(&cache_key)
            .ok()
            .flatten()
            .is_none()
            && let Some(parsed) = parse_quartermaster_task_decision(&task_data, &[])
        {
            let _ = self.storage.upsert_decision_context_cache(
                &cache_key,
                "quartermaster",
                &parsed,
                now_ms,
                now_ms,
            );
        }

        let raw_status = task_data
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .trim()
            .to_string();
        let lower = raw_status.to_ascii_lowercase();

        let (normalized_state, satisfied_states) = match lower.as_str() {
            "closed" | "done" | "completed" | "resolved" => (
                "closed".to_string(),
                vec!["closed".to_string(), "not_needs_me".to_string()],
            ),
            "canceled" | "cancelled" | "abandoned" => (
                "canceled".to_string(),
                vec![
                    "closed".to_string(),
                    "canceled".to_string(),
                    "not_needs_me".to_string(),
                ],
            ),
            "needs_me" | "needs-me" | "needs_you" | "needs-you" | "waiting" | "blocked"
            | "awaiting_review" | "pending_review" => ("needs_me".to_string(), Vec::new()),
            "unknown" | "" => ("unknown".to_string(), Vec::new()),
            other => (other.to_string(), vec!["not_needs_me".to_string()]),
        };

        Ok(SourceStateObservation {
            normalized_state,
            satisfied_states,
            raw_state: Some(raw_status),
            head_sha: None,
            review_decision: None,
            detail: task_data
                .get("title")
                .and_then(Value::as_str)
                .map(String::from),
            fetched_at_ms: now_ms,
        })
    }
}

// =============================================================================
// InboxExpiryService: Inference, Evaluation, Recheck on Answer & Undo
// =============================================================================

#[derive(Debug, Clone, Copy)]
pub struct EvaluateOptions {
    /// Override cache freshness bound (e.g. `answer_recheck_max_age_secs` on answer).
    pub max_cache_age_ms_override: Option<i64>,
    /// Allow fallback Helium model checks (true in background loop, false on answer recheck).
    pub allow_model_check: bool,
    /// Allow live external adapter lookups when cache is stale/missing.
    pub allow_live_lookups: bool,
    /// Set by the retry recheck itself, which holds the retry-in-flight guard while evaluating.
    pub allow_during_retry: bool,
}

impl Default for EvaluateOptions {
    fn default() -> Self {
        Self {
            max_cache_age_ms_override: None,
            allow_model_check: true,
            allow_live_lookups: true,
            allow_during_retry: false,
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BatchExpiryEvalReport {
    pub evaluated: usize,
    pub auto_cleared: usize,
    pub partially_resolved: usize,
    pub changed: usize,
    pub model_checks_run: usize,
}

#[derive(Debug, Clone)]
pub enum AnswerRecheckOutcome {
    Valid {
        record: InboxExpiryRecord,
    },
    Stale {
        stale_outcome: &'static str,
        reason: String,
        record: InboxExpiryRecord,
    },
}

#[derive(Clone)]
pub struct InboxExpiryService {
    registry: SourceStateRegistry,
}

impl InboxExpiryService {
    pub fn with_defaults(
        config: &meridian_types::MeridianConfig,
        storage: meridian_storage::Storage,
        mcp: McpMuxClient,
        quartermaster: QuartermasterBridge,
    ) -> Self {
        let registry = SourceStateRegistry::new();
        registry.register(Arc::new(GithubPrSourceAdapter::new(
            config.effective_watches_config().gh_bin,
            config.harness.primary,
            storage.clone(),
        )));
        registry.register(Arc::new(LinearIssueSourceAdapter::new(mcp)));
        registry.register(Arc::new(QuartermasterTaskSourceAdapter::new(
            quartermaster,
            config.harness.primary,
            storage,
        )));
        Self { registry }
    }

    pub fn registry(&self) -> &SourceStateRegistry {
        &self.registry
    }

    /// Ensures an `inbox_expiry_state` row exists for `notif`, persisting explicit creator
    /// conditions when provided or lazily inferring/updating default conditions without mutating
    /// unrelated notification data.
    pub fn ensure_conditions_for_notification(
        &self,
        runtime: &RuntimeHandle,
        notif: &NotificationRecord,
        card: Option<&DecisionCardPayload>,
        explicit_conditions: Option<Vec<ValidityCondition>>,
        now_ms: TimestampMs,
    ) -> InboxExpiryRecord {
        let nid = notif.notification_id.to_string();
        let existing = runtime
            .storage()
            .get_inbox_expiry_state(&nid)
            .ok()
            .flatten();

        // Explicit creator-supplied conditions always take precedence.
        let explicit = explicit_conditions
            .and_then(|c| {
                if c.is_empty() {
                    None
                } else {
                    validate_and_normalize_conditions(c, ConditionOrigin::Explicit).ok()
                }
            })
            .or_else(|| extract_explicit_conditions_from_metadata(&notif.metadata_json));

        if let Some(conds) = explicit {
            let baseline_hash = compute_notification_baseline_context_hash(notif, card);
            let mut row = existing.unwrap_or_else(|| blank_expiry_record(&nid, now_ms));
            row.conditions = conds;
            row.conditions_source = ConditionOrigin::Explicit;
            if row.last_model_check_context_hash.is_none() {
                row.last_model_check_context_hash = Some(baseline_hash);
            }
            row.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&row);
            return row;
        }

        let card_hash = card.map(|c| c.content_hash.as_str()).unwrap_or("");
        let notif_hash = compute_inference_source_hash(notif, card_hash);

        if let Some(mut row) = existing {
            if row.conditions_source == ConditionOrigin::Explicit {
                return row;
            }
            if row.inferred_from_hash.as_deref() == Some(notif_hash.as_str()) {
                return row;
            }
            let inferred = infer_validity_conditions(notif, card);
            // If the operator undid an auto-clear and nothing about the sources changed since,
            // recomputing inferred conditions must not lift that suppression by itself.
            if row.undone_at_ms.is_some() {
                let old_fp = compute_eval_fingerprint(&row.conditions, &row.evaluations);
                if row.undo_state_fingerprint.as_deref() == Some(old_fp.as_str()) {
                    let kept: HashSet<String> = inferred.iter().map(|c| c.id.clone()).collect();
                    let projected_evals: Vec<ConditionEvaluationResult> = row
                        .evaluations
                        .iter()
                        .filter(|e| kept.contains(&e.condition_id))
                        .cloned()
                        .collect();
                    row.undo_state_fingerprint =
                        Some(compute_eval_fingerprint(&inferred, &projected_evals));
                }
            }
            row.conditions = inferred;
            row.conditions_source = ConditionOrigin::Inferred;
            row.inferred_from_hash = Some(notif_hash);
            if row.last_model_check_context_hash.is_none() {
                row.last_model_check_context_hash =
                    Some(compute_notification_baseline_context_hash(notif, card));
            }
            row.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&row);
            return row;
        }

        let inferred = infer_validity_conditions(notif, card);
        let mut row = blank_expiry_record(&nid, now_ms);
        row.conditions = inferred;
        row.conditions_source = ConditionOrigin::Inferred;
        row.inferred_from_hash = Some(notif_hash);
        row.last_model_check_context_hash =
            Some(compute_notification_baseline_context_hash(notif, card));
        let _ = runtime.storage().upsert_inbox_expiry_state(&row);
        row
    }

    /// Evaluates all open/acknowledged/snoozed non-auto-cleared Inbox items off the request path.
    pub async fn evaluate_all_active(
        &self,
        runtime: &RuntimeHandle,
        now_ms: TimestampMs,
    ) -> BatchExpiryEvalReport {
        if !runtime.config().inbox_expiry.enabled {
            return BatchExpiryEvalReport::default();
        }
        let Ok((all, _)) = runtime.storage().list_notifications_filtered(
            meridian_types::NotificationFilterState::All,
            500,
            now_ms,
        ) else {
            return BatchExpiryEvalReport::default();
        };

        let existing_states = runtime
            .storage()
            .list_inbox_expiry_states(
                &all.iter()
                    .map(|n| n.notification_id)
                    .collect::<Vec<NotificationId>>(),
            )
            .unwrap_or_default();
        let candidates: Vec<NotificationRecord> = all
            .into_iter()
            .filter(|rec| {
                let nid = rec.notification_id.to_string();
                if existing_states.get(&nid).is_some_and(|s| s.auto_cleared) {
                    return false;
                }
                if rec.triage_state == meridian_types::NotificationTriageState::Dismissed {
                    return false;
                }
                if crate::decision_followup::retry_is_inflight(&nid) {
                    return false;
                }
                match crate::decision_followup::followup_expiry_disposition(runtime, &nid) {
                    // Failed follow-ups stay visible after the answer resolved the notification,
                    // so they go through the same expiry evaluation, including recomputing
                    // stale inferred conditions.
                    crate::decision_followup::FollowupExpiryDisposition::FailedVisible => true,
                    // Worker running, dispatch in flight or awaiting approval, retry in flight,
                    // or answer saved without dispatch: leave the card alone.
                    crate::decision_followup::FollowupExpiryDisposition::Hold => false,
                    crate::decision_followup::FollowupExpiryDisposition::None => {
                        rec.triage_state.is_reconcilable()
                    }
                }
            })
            .collect();

        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_EXPIRY_EVALS));
        let mut join_set = JoinSet::new();
        for rec in candidates {
            let svc = self.clone();
            let rt = runtime.clone();
            let sem_clone = sem.clone();
            join_set.spawn(async move {
                let _permit = sem_clone.acquire_owned().await.ok();
                svc.evaluate_notification(&rt, &rec, now_ms, EvaluateOptions::default())
                    .await
            });
        }

        let mut report = BatchExpiryEvalReport::default();
        while let Some(Ok(step)) = join_set.join_next().await {
            report.evaluated += 1;
            if step.model_check_ran {
                report.model_checks_run += 1;
            }
            match step.record.outcome {
                InboxExpiryOutcome::AutoCleared if step.record.auto_cleared => {
                    report.auto_cleared += 1;
                }
                InboxExpiryOutcome::PartiallyResolved => {
                    report.partially_resolved += 1;
                }
                InboxExpiryOutcome::Changed => {
                    report.changed += 1;
                }
                _ => {}
            }
        }
        report
    }

    /// Evaluates one notification's validity conditions, persists the outcome, triggers changed-head
    /// option refresh when needed, and broadcasts SSE updates on state changes.
    pub async fn evaluate_notification(
        &self,
        runtime: &RuntimeHandle,
        notif: &NotificationRecord,
        now_ms: TimestampMs,
        options: EvaluateOptions,
    ) -> SingleEvalOutcome {
        let cfg = &runtime.config().inbox_expiry;
        let cached_card = load_cached_card_for_notification(runtime, notif);
        let mut row = self.ensure_conditions_for_notification(
            runtime,
            notif,
            cached_card.as_ref(),
            None,
            now_ms,
        );

        let nid_for_followup = notif.notification_id.to_string();
        let followup_disposition =
            crate::decision_followup::followup_expiry_disposition(runtime, &nid_for_followup);
        let failed_followup_visible = followup_disposition
            == crate::decision_followup::FollowupExpiryDisposition::FailedVisible;
        let followup_holds =
            followup_disposition == crate::decision_followup::FollowupExpiryDisposition::Hold;
        let dismissed = notif.triage_state == meridian_types::NotificationTriageState::Dismissed;
        if !cfg.enabled
            || dismissed
            || followup_holds
            || (crate::decision_followup::retry_is_inflight(&nid_for_followup)
                && !options.allow_during_retry)
            || (!notif.triage_state.is_reconcilable() && !failed_followup_visible)
        {
            return SingleEvalOutcome {
                record: row,
                model_check_ran: false,
            };
        }

        let prev_auto_cleared = row.auto_cleared;
        let prev_outcome = row.outcome;
        let prev_dropped_len = row.dropped_references.len();
        let prev_changed_len = row.changed_sources.len();

        // First pass: if there is a quartermaster_task condition and no cached decision card yet,
        // evaluating QM first warms `decision_context_cache` so any referenced PRs/Linear issues
        // in the task notes are inferred immediately on this same sweep!
        let mut evals: Vec<ConditionEvaluationResult> = Vec::new();
        let mut fetched_qm_first = false;
        if cached_card.is_none()
            && row.conditions_source == ConditionOrigin::Inferred
            && row.conditions.iter().any(|c| {
                matches!(
                    &c.kind,
                    ValidityConditionKind::SourceState { source, .. } if source == "quartermaster_task"
                )
            })
        {
            for cond in &row.conditions {
                if let ValidityConditionKind::SourceState { source, target, .. } = &cond.kind
                    && source == "quartermaster_task"
                {
                    let res = self
                        .eval_source_condition(runtime, cond, source, target, now_ms, options)
                        .await;
                    evals.push(res);
                    fetched_qm_first = true;
                }
            }
            // Re-check cached card after QM lookup warmed the cache, and re-infer PR/Linear conditions.
            if fetched_qm_first
                && let Some(fresh_card) = load_cached_card_for_notification(runtime, notif)
            {
                row = self.ensure_conditions_for_notification(
                    runtime,
                    notif,
                    Some(&fresh_card),
                    None,
                    now_ms,
                );
            }
        }

        let current_card = load_cached_card_for_notification(runtime, notif);
        let has_source_or_deadline = row.conditions.iter().any(|c| c.is_source_or_deadline());

        if has_source_or_deadline {
            // Evaluate every SourceState and Deadline condition (ZERO model calls!).
            let already_evaled: HashSet<String> =
                evals.iter().map(|e| e.condition_id.clone()).collect();
            for cond in &row.conditions {
                if already_evaled.contains(&cond.id) {
                    continue;
                }
                match &cond.kind {
                    ValidityConditionKind::Deadline { .. } => {
                        evals.push(evaluate_deadline_condition(cond, now_ms));
                    }
                    ValidityConditionKind::SourceState { source, target, .. } => {
                        let res = self
                            .eval_source_condition(runtime, cond, source, target, now_ms, options)
                            .await;
                        evals.push(res);
                    }
                    ValidityConditionKind::ModelCheck { .. } => {
                        // Never run model check when any source-state or deadline condition exists.
                    }
                }
            }

            let agg = aggregate_condition_evaluations(&row.conditions, &evals, now_ms);
            row.evaluations = evals;
            row.last_evaluated_at_ms = Some(now_ms);
            row.updated_at_ms = now_ms;

            if agg.should_auto_clear {
                let suppressed = should_suppress_auto_clear(
                    &row,
                    &agg.eval_fingerprint,
                    cfg.undo_suppression_mode,
                    cfg.undo_cooldown_secs,
                    now_ms,
                );
                if suppressed {
                    row.auto_cleared = false;
                    row.clear_reason = None;
                    row.cleared_at_ms = None;
                    row.outcome = InboxExpiryOutcome::Active;
                } else {
                    row.auto_cleared = true;
                    row.clear_reason = agg.clear_reason;
                    row.cleared_at_ms = Some(now_ms);
                    row.outcome = InboxExpiryOutcome::AutoCleared;
                    row.dropped_references.clear();
                    row.partial_resolution_note = None;
                    row.changed_sources = agg.changed_sources;
                    runtime.notifier().acknowledge_escalation(&notif.dedup_key);
                }
            } else {
                row.auto_cleared = false;
                row.clear_reason = None;
                row.cleared_at_ms = None;
                row.outcome = agg.outcome;
                row.dropped_references = agg.dropped_references;
                row.partial_resolution_note = agg.partial_resolution_note;
                row.changed_sources = agg.changed_sources;

                // Trigger non-blocking async Helium refresh when a source head/state changed.
                if !row.changed_sources.is_empty()
                    && let Some(ref card) = current_card
                {
                    maybe_spawn_changed_head_refresh(runtime, notif, card, &row.changed_sources);
                }
            }

            let _ = runtime.storage().upsert_inbox_expiry_state(&row);
            if row.auto_cleared != prev_auto_cleared
                || row.outcome != prev_outcome
                || row.dropped_references.len() != prev_dropped_len
                || row.changed_sources.len() != prev_changed_len
            {
                runtime.broadcast_notification_updated(Some(notif.notification_id));
            }
            return SingleEvalOutcome {
                record: row,
                model_check_ran: false,
            };
        }

        // Fallback ModelCheck path: ONLY for items with ZERO source-state and ZERO deadline conditions.
        let mut model_check_ran = false;
        if options.allow_model_check
            && cfg.model_check_enabled
            && should_run_expiry_model_check(runtime)
        {
            let (live_ctx_text, live_ctx_hash) =
                build_related_context_and_hash(runtime, notif, current_card.as_ref());
            let context_changed =
                row.last_model_check_context_hash.as_deref() != Some(live_ctx_hash.as_str());
            let min_interval_ms = (cfg.model_check_min_interval_secs as i64).saturating_mul(1_000);
            let interval_ok = row
                .last_model_check_at_ms
                .is_none_or(|t| now_ms.saturating_sub(t) >= min_interval_ms);
            let recent_global = runtime
                .storage()
                .count_recent_inbox_model_checks(now_ms.saturating_sub(3_600_000))
                .unwrap_or(u32::MAX);
            let cap_ok = recent_global < cfg.model_checks_per_hour;

            if context_changed && interval_ok && cap_ok {
                model_check_ran = true;
                let prompt_hint = row.conditions.iter().find_map(|c| match &c.kind {
                    ValidityConditionKind::ModelCheck { prompt_hint } => prompt_hint.as_deref(),
                    _ => None,
                });
                let prompt = build_expiry_model_check_prompt(
                    notif,
                    current_card.as_ref(),
                    &live_ctx_text,
                    prompt_hint,
                );
                let resolved_model = runtime.config().resolve_inbox_expiry_agy_model();
                let timeout = Duration::from_secs(cfg.model_check_timeout_secs.max(1));
                let synthetic_thread = ThreadId::from_parts(now_ms.max(0) as u64, 0xE191);
                let synthetic_turn = TurnId::from_parts(now_ms.max(0) as u64, 0xE192);
                let cancel = runtime.shutdown_token().child_token();

                let raw_res = runtime
                    .invoke_expiry_helium_prompt(
                        synthetic_thread,
                        synthetic_turn,
                        INBOX_EXPIRY_MODEL_CHECK_SYSTEM_PROMPT,
                        prompt,
                        notif.title.clone(),
                        timeout,
                        cancel,
                    )
                    .await;

                let (verdict_tag, verdict_reason, resolved_reason) = match raw_res {
                    Ok(raw) => match parse_expiry_model_check_response(&raw) {
                        ExpiryModelVerdict::Resolved { reason } => {
                            ("resolved".to_string(), Some(reason.clone()), Some(reason))
                        }
                        ExpiryModelVerdict::StillRelevant { reason } => {
                            ("still_relevant".to_string(), reason, None)
                        }
                        ExpiryModelVerdict::Uncertain { reason } => {
                            ("uncertain".to_string(), reason, None)
                        }
                    },
                    Err(err) => {
                        debug!(
                            notification_id = %notif.notification_id,
                            error = %err,
                            "fallback inbox expiry model check failed/timed out; leaving item unchanged"
                        );
                        ("error".to_string(), Some(err), None)
                    }
                };

                let _ = runtime.storage().record_inbox_model_check(
                    &row.notification_id,
                    &live_ctx_hash,
                    &verdict_tag,
                    verdict_reason.as_deref(),
                    resolved_model.agy_model.as_deref(),
                    now_ms,
                );
                row.last_model_check_at_ms = Some(now_ms);
                // Record context hash on definitive or uncertain parse so unchanged context isn't rechecked;
                // on transient transport error, still throttle via last_model_check_at_ms.
                if verdict_tag != "error" {
                    row.last_model_check_context_hash = Some(live_ctx_hash.clone());
                }
                row.last_model_check_verdict = Some(verdict_tag.clone());
                row.last_model_check_reason = verdict_reason.clone();
                row.last_evaluated_at_ms = Some(now_ms);
                row.updated_at_ms = now_ms;

                if let Some(reason) = resolved_reason {
                    let fp = CasHash::from_bytes(
                        format!("model_check:{live_ctx_hash}:resolved").as_bytes(),
                    )
                    .to_hex()[..16]
                        .to_string();
                    let cond_id = row
                        .conditions
                        .first()
                        .map(|c| c.id.clone())
                        .unwrap_or_else(|| "fallback:model_check".to_string());
                    row.evaluations = vec![ConditionEvaluationResult {
                        condition_id: cond_id,
                        status: ConditionEvalStatus::Resolved,
                        source: Some("model_check".into()),
                        target: None,
                        live_state: Some("resolved".into()),
                        live_head_sha: None,
                        reason: Some(reason.clone()),
                        evaluated_at_ms: now_ms,
                    }];
                    if !should_suppress_auto_clear(
                        &row,
                        &fp,
                        cfg.undo_suppression_mode,
                        cfg.undo_cooldown_secs,
                        now_ms,
                    ) {
                        row.auto_cleared = true;
                        row.clear_reason = Some(reason);
                        row.cleared_at_ms = Some(now_ms);
                        row.outcome = InboxExpiryOutcome::AutoCleared;
                        runtime.notifier().acknowledge_escalation(&notif.dedup_key);
                    }
                }

                let _ = runtime.storage().upsert_inbox_expiry_state(&row);
                if row.auto_cleared != prev_auto_cleared || row.outcome != prev_outcome {
                    runtime.broadcast_notification_updated(Some(notif.notification_id));
                }
            }
        }

        SingleEvalOutcome {
            record: row,
            model_check_ran,
        }
    }

    async fn eval_source_condition(
        &self,
        runtime: &RuntimeHandle,
        cond: &ValidityCondition,
        source: &str,
        target: &str,
        now_ms: TimestampMs,
        options: EvaluateOptions,
    ) -> ConditionEvaluationResult {
        let cfg = &runtime.config().inbox_expiry;
        let cache_key = format!("{source}:{target}");
        let ttl_ms = options
            .max_cache_age_ms_override
            .unwrap_or_else(|| cfg.ttl_for_source_ms(source));
        let cached = runtime
            .storage()
            .get_source_state_cache(&cache_key)
            .ok()
            .flatten();
        let fresh = cached
            .as_ref()
            .filter(|obs| {
                ttl_ms > 0
                    && now_ms >= obs.fetched_at_ms
                    && now_ms.saturating_sub(obs.fetched_at_ms) < ttl_ms
            })
            .cloned();

        let observation = if let Some(obs) = fresh {
            Some(obs)
        } else if options.allow_live_lookups {
            if let Some(adapter) = self.registry.get(source) {
                let timeout = Duration::from_secs(cfg.lookup_timeout_secs.max(1));
                match adapter.fetch_state(target, timeout).await {
                    Ok(obs) => {
                        let _ = runtime
                            .storage()
                            .put_source_state_cache(&cache_key, source, target, &obs);
                        Some(obs)
                    }
                    Err(err) => {
                        debug!(
                            source,
                            target,
                            error = %err,
                            "read-only expiry source lookup failed/timed out; leaving item unchanged"
                        );
                        // On failed/timed-out lookup, do NOT auto-clear; return Unknown (leaves item in place).
                        None
                    }
                }
            } else {
                None
            }
        } else {
            cached
        };

        match observation {
            Some(obs) => evaluate_condition_against_observation(cond, &obs, now_ms),
            None => ConditionEvaluationResult {
                condition_id: cond.id.clone(),
                status: ConditionEvalStatus::Unknown,
                source: Some(source.to_string()),
                target: Some(target.to_string()),
                live_state: None,
                live_head_sha: None,
                reason: None,
                evaluated_at_ms: now_ms,
            },
        }
    }

    /// Freshness-bounded recheck performed synchronously on `POST /api/v1/notifications/{id}/answer`
    /// BEFORE recording any answer or dispatching any worker. Zero model calls.
    pub async fn recheck_for_answer(
        &self,
        runtime: &RuntimeHandle,
        notif: &NotificationRecord,
        card: &DecisionCardPayload,
        chosen_option_id: Option<&str>,
        expected_content_hash: Option<&str>,
        now_ms: TimestampMs,
    ) -> AnswerRecheckOutcome {
        let cfg = &runtime.config().inbox_expiry;
        let existing_record =
            self.ensure_conditions_for_notification(runtime, notif, Some(card), None, now_ms);
        if !cfg.enabled {
            return AnswerRecheckOutcome::Valid {
                record: existing_record,
            };
        }

        // If already auto-cleared (and not undone), block immediately.
        if existing_record.auto_cleared {
            let reason = existing_record
                .clear_reason
                .clone()
                .unwrap_or_else(|| "Item was already cleared automatically".into());
            let mut rec = existing_record;
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "resolved",
                reason,
                record: rec,
            };
        }

        // Run zero-token freshness-bounded recheck (max age = answer_recheck_max_age_secs).
        let max_age_ms = (cfg.answer_recheck_max_age_secs as i64).saturating_mul(1_000);
        let step = self
            .evaluate_notification(
                runtime,
                notif,
                now_ms,
                EvaluateOptions {
                    max_cache_age_ms_override: Some(max_age_ms),
                    allow_model_check: false,
                    allow_live_lookups: true,
                    allow_during_retry: false,
                },
            )
            .await;
        let mut rec = step.record;

        // 1. Item became fully resolved or expired on recheck.
        if rec.auto_cleared {
            let reason = rec
                .clear_reason
                .clone()
                .unwrap_or_else(|| "Item is no longer valid".into());
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "resolved",
                reason,
                record: rec,
            };
        }

        // 2. Source changed (e.g. PR head moved) -> block stale approval / write options or stale card hash.
        if !rec.changed_sources.is_empty() {
            let mut preview_card = card.clone();
            let refreshed = lookup_refreshed_options(runtime, &preview_card, &rec);
            apply_expiry_to_decision_card(&mut preview_card, &rec, refreshed.as_ref());

            let selected_is_disabled = chosen_option_id.is_some_and(|oid| {
                preview_card
                    .options
                    .iter()
                    .find(|o| o.id == oid)
                    .is_some_and(|o| o.disabled)
            });
            let hash_stale = expected_content_hash
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_some_and(|exp| exp != preview_card.content_hash);

            if selected_is_disabled || hash_stale {
                let reason = rec
                    .changed_sources
                    .iter()
                    .map(|c| c.reason.as_str())
                    .collect::<Vec<_>>()
                    .join("; ");
                rec.stale_on_answer_reason = Some(reason.clone());
                rec.stale_on_answer_at_ms = Some(now_ms);
                rec.updated_at_ms = now_ms;
                let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
                return AnswerRecheckOutcome::Stale {
                    stale_outcome: "changed",
                    reason,
                    record: rec,
                };
            }
        }

        // Clear any old stale_on_answer_reason on a valid answer.
        if rec.stale_on_answer_reason.is_some() {
            rec.stale_on_answer_reason = None;
            rec.stale_on_answer_at_ms = None;
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
        }

        AnswerRecheckOutcome::Valid { record: rec }
    }

    /// Freshness-bounded recheck performed before retrying a failed follow-up dispatch.
    /// Zero model calls. Unlike an answer, a retry carries no chosen option, so any recorded
    /// source change (for example a moved PR head) is treated as stale.
    pub async fn recheck_for_retry(
        &self,
        runtime: &RuntimeHandle,
        notif: &NotificationRecord,
        now_ms: TimestampMs,
    ) -> AnswerRecheckOutcome {
        let cfg = &runtime.config().inbox_expiry;
        let cached_card = load_cached_card_for_notification(runtime, notif);
        let existing_record = self.ensure_conditions_for_notification(
            runtime,
            notif,
            cached_card.as_ref(),
            None,
            now_ms,
        );
        if !cfg.enabled {
            return AnswerRecheckOutcome::Valid {
                record: existing_record,
            };
        }

        if existing_record.auto_cleared {
            let reason = existing_record
                .clear_reason
                .clone()
                .unwrap_or_else(|| "Item was already cleared automatically".into());
            let mut rec = existing_record;
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "resolved",
                reason,
                record: rec,
            };
        }

        let max_age_ms = (cfg.answer_recheck_max_age_secs as i64).saturating_mul(1_000);
        let step = self
            .evaluate_notification(
                runtime,
                notif,
                now_ms,
                EvaluateOptions {
                    max_cache_age_ms_override: Some(max_age_ms),
                    allow_model_check: false,
                    allow_live_lookups: true,
                    allow_during_retry: true,
                },
            )
            .await;
        let mut rec = step.record;

        if rec.auto_cleared {
            let reason = rec
                .clear_reason
                .clone()
                .unwrap_or_else(|| "Item is no longer valid".into());
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "resolved",
                reason,
                record: rec,
            };
        }

        // Model-check fallback items that were cleared by a resolved verdict and then undone.
        if rec.evaluations.is_empty()
            && rec.undone_at_ms.is_some()
            && rec.last_model_check_verdict.as_deref() == Some("resolved")
        {
            let reason = rec
                .last_model_check_reason
                .clone()
                .unwrap_or_else(|| "Item is no longer valid".into());
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "resolved",
                reason,
                record: rec,
            };
        }

        // Undo keeps the card visible, but the underlying item can still be resolved.
        // A retry must not dispatch in that case, so re-aggregate the stored evaluations.
        if !rec.evaluations.is_empty() {
            let agg = aggregate_condition_evaluations(&rec.conditions, &rec.evaluations, now_ms);
            if agg.should_auto_clear {
                let reason = agg
                    .clear_reason
                    .clone()
                    .unwrap_or_else(|| "Item is no longer valid".into());
                rec.stale_on_answer_reason = Some(reason.clone());
                rec.stale_on_answer_at_ms = Some(now_ms);
                rec.updated_at_ms = now_ms;
                let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
                return AnswerRecheckOutcome::Stale {
                    stale_outcome: "resolved",
                    reason,
                    record: rec,
                };
            }
        }

        if !rec.changed_sources.is_empty() {
            let reason = rec
                .changed_sources
                .iter()
                .map(|c| c.reason.as_str())
                .collect::<Vec<_>>()
                .join("; ");
            rec.stale_on_answer_reason = Some(reason.clone());
            rec.stale_on_answer_at_ms = Some(now_ms);
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
            return AnswerRecheckOutcome::Stale {
                stale_outcome: "changed",
                reason,
                record: rec,
            };
        }

        if rec.stale_on_answer_reason.is_some() {
            rec.stale_on_answer_reason = None;
            rec.stale_on_answer_at_ms = None;
            rec.updated_at_ms = now_ms;
            let _ = runtime.storage().upsert_inbox_expiry_state(&rec);
        }

        AnswerRecheckOutcome::Valid { record: rec }
    }

    /// Restores an auto-cleared item back to the active Inbox and records undo suppression so it
    /// is not immediately re-cleared by the next evaluation pass.
    pub async fn undo_auto_clear(
        &self,
        runtime: &RuntimeHandle,
        notification_id: NotificationId,
        now_ms: TimestampMs,
    ) -> Result<InboxExpiryRecord, String> {
        let Some(notif) = runtime
            .storage()
            .get_notification(notification_id)
            .map_err(|e| e.to_string())?
        else {
            return Err("notification not found".into());
        };
        let nid = notification_id.to_string();
        let Some(mut row) = runtime
            .storage()
            .get_inbox_expiry_state(&nid)
            .map_err(|e| e.to_string())?
        else {
            return Err("notification has no auto-clear state to undo".into());
        };
        if !row.auto_cleared {
            return Err("notification is not currently auto-cleared".into());
        }

        // Fingerprint the exact condition/evaluation state being undone so `UntilConditionChange`
        // suppresses re-clearing until something changes meaningfully.
        let fp = if row.conditions.iter().any(|c| c.is_source_or_deadline()) {
            compute_eval_fingerprint(&row.conditions, &row.evaluations)
        } else {
            let ctx_hash = row.last_model_check_context_hash.as_deref().unwrap_or("");
            CasHash::from_bytes(format!("model_check:{ctx_hash}:resolved").as_bytes()).to_hex()
                [..16]
                .to_string()
        };

        let cooldown_ms =
            (runtime.config().inbox_expiry.undo_cooldown_secs as i64).saturating_mul(1_000);
        row.auto_cleared = false;
        row.clear_reason = None;
        row.cleared_at_ms = None;
        row.undone_at_ms = Some(now_ms);
        row.undo_state_fingerprint = Some(fp);
        row.undo_suppressed_until_ms = Some(now_ms.saturating_add(cooldown_ms));
        row.stale_on_answer_reason = None;
        row.stale_on_answer_at_ms = None;
        row.outcome = if !row.changed_sources.is_empty() {
            InboxExpiryOutcome::Changed
        } else if !row.dropped_references.is_empty() {
            InboxExpiryOutcome::PartiallyResolved
        } else {
            InboxExpiryOutcome::Active
        };
        row.updated_at_ms = now_ms;

        runtime
            .storage()
            .upsert_inbox_expiry_state(&row)
            .map_err(|e| e.to_string())?;

        // If the notification was snoozed when auto-cleared, reopen so Undo returns it to Active.
        if notif.triage_state == NotificationTriageState::Snoozed {
            let _ = runtime
                .triage_notification(notification_id, NotificationTriageAction::Reopen, None)
                .await;
        }

        runtime.broadcast_notification_updated(Some(notification_id));
        Ok(row)
    }
}

#[derive(Debug, Clone)]
pub struct SingleEvalOutcome {
    pub record: InboxExpiryRecord,
    pub model_check_ran: bool,
}

/// Looks up cached Helium-refreshed options for a changed-state card, if ready.
pub fn lookup_refreshed_options(
    runtime: &RuntimeHandle,
    card: &DecisionCardPayload,
    record: &InboxExpiryRecord,
) -> Option<meridian_types::DerivedDecisionOptions> {
    if record.changed_sources.is_empty() {
        return None;
    }
    let refreshed_hash = compute_changed_state_hash(&card.content_hash, &record.changed_sources);
    runtime
        .storage()
        .get_derived_decision_options(&refreshed_hash)
        .ok()
        .flatten()
}

/// Spawns non-blocking async Helium option refresh when a card's referenced source changed
/// (e.g. new PR head). Never blocks Inbox load; caches result under `refreshed_hash`.
pub fn maybe_spawn_changed_head_refresh(
    runtime: &RuntimeHandle,
    notif: &NotificationRecord,
    card: &DecisionCardPayload,
    changed: &[meridian_types::ChangedSourceRecord],
) -> bool {
    if changed.is_empty() || !should_spawn_helium_derivation(runtime) {
        return false;
    }
    let refreshed_hash = compute_changed_state_hash(&card.content_hash, changed);
    if runtime
        .storage()
        .get_derived_decision_options(&refreshed_hash)
        .ok()
        .flatten()
        .is_some()
    {
        return false;
    }
    let tracker = runtime.decision_derivations();
    if !tracker.try_claim(&refreshed_hash) {
        return tracker.is_in_flight(&refreshed_hash);
    }

    let rt = runtime.clone();
    let notification_id = notif.notification_id;
    let card_clone = card.clone();
    let changed_vec = changed.to_vec();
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
        let synthetic_thread = ThreadId::from_parts(now.max(0) as u64, 0xC8A1);
        let synthetic_turn = TurnId::from_parts(now.max(0) as u64, 0xC8A2);
        let prompt = build_changed_head_refresh_prompt(&card_clone, &changed_vec);

        let res = rt
            .invoke_helium_prompt(
                synthetic_thread,
                synthetic_turn,
                DECISION_OPTIONS_SYSTEM_PROMPT,
                prompt,
                card_clone.question.clone(),
                timeout,
                cancel,
            )
            .await;

        match res {
            Ok(raw_text) => {
                // Always enforce STOP-warning conservatism on refreshed options after head change.
                if let Some(derived) = parse_helium_derived_options(&raw_text, true) {
                    let finish_ms = runtime::now_ms();
                    let _ = rt.storage().upsert_derived_decision_options(
                        &refreshed_hash,
                        &derived,
                        model_name.as_deref(),
                        finish_ms,
                    );
                    if let Ok(Some(mut rec)) = rt
                        .storage()
                        .get_inbox_expiry_state(&notification_id.to_string())
                    {
                        rec.refreshed_for_change_hash = Some(refreshed_hash.clone());
                        rec.updated_at_ms = finish_ms;
                        let _ = rt.storage().upsert_inbox_expiry_state(&rec);
                    }
                    rt.decision_derivations().mark_done(&refreshed_hash);
                    rt.broadcast_notification_updated(Some(notification_id));
                } else {
                    rt.decision_derivations().mark_failed(&refreshed_hash);
                    rt.broadcast_notification_updated(Some(notification_id));
                }
            }
            Err(err) => {
                debug!(
                    notification_id = %notification_id,
                    error = %err,
                    "changed-head Helium option refresh failed/timed out"
                );
                rt.decision_derivations().mark_failed(&refreshed_hash);
                rt.broadcast_notification_updated(Some(notification_id));
            }
        }
    });

    true
}

/// Returns `true` if fallback Inbox expiry model checks are permitted by config & safety guards.
pub fn should_run_expiry_model_check(runtime: &RuntimeHandle) -> bool {
    let cfg = &runtime.config().inbox_expiry;
    if !cfg.enabled || !cfg.model_check_enabled || cfg.model_checks_per_hour == 0 {
        return false;
    }
    let uses_live_bin = runtime.harness_router().helium_uses_default_live_binary();
    if runtime.config().harness.primary == HarnessKind::Mock && uses_live_bin {
        return false;
    }
    let resolved = runtime.config().resolve_inbox_expiry_agy_model();
    if uses_live_bin {
        if let Some(ref model) = resolved.agy_model
            && model.to_ascii_lowercase().contains("neon")
        {
            debug!(model = %model, "skipping expiry model check: resolves to Neon");
            return false;
        }
        if let Some(ref effort) = resolved.agy_effort
            && matches!(effort.to_ascii_lowercase().as_str(), "xhigh" | "max")
        {
            debug!(effort = %effort, "skipping expiry model check: effort is xhigh/max");
            return false;
        }
    }
    true
}

fn blank_expiry_record(notification_id: &str, now_ms: TimestampMs) -> InboxExpiryRecord {
    InboxExpiryRecord {
        notification_id: notification_id.to_string(),
        conditions: Vec::new(),
        conditions_source: ConditionOrigin::Inferred,
        inferred_from_hash: None,
        outcome: InboxExpiryOutcome::Active,
        evaluations: Vec::new(),
        auto_cleared: false,
        clear_reason: None,
        cleared_at_ms: None,
        undone_at_ms: None,
        undo_state_fingerprint: None,
        undo_suppressed_until_ms: None,
        dropped_references: Vec::new(),
        partial_resolution_note: None,
        changed_sources: Vec::new(),
        refreshed_for_change_hash: None,
        stale_on_answer_reason: None,
        stale_on_answer_at_ms: None,
        last_model_check_at_ms: None,
        last_model_check_context_hash: None,
        last_model_check_verdict: None,
        last_model_check_reason: None,
        last_evaluated_at_ms: None,
        updated_at_ms: now_ms,
    }
}

fn load_cached_card_for_notification(
    runtime: &RuntimeHandle,
    rec: &NotificationRecord,
) -> Option<DecisionCardPayload> {
    let (target_kind, target_id, _) = resolve_notification_target(rec);
    match (target_kind.as_deref(), target_id.as_deref()) {
        (Some("quartermaster"), Some(tid)) if validate_task_id(tid).is_ok() => {
            let key = format!("quartermaster:{tid}");
            runtime
                .storage()
                .get_decision_context_cache(&key)
                .ok()
                .flatten()
                .map(|c| c.payload)
        }
        (Some("quartermaster_decision"), Some(did)) | (Some("quartermaster"), Some(did))
            if validate_decision_id(did).is_ok() =>
        {
            let key = format!("quartermaster_decision:{did}");
            runtime
                .storage()
                .get_decision_context_cache(&key)
                .ok()
                .flatten()
                .map(|c| c.payload)
        }
        _ => Some(build_fallback_decision_payload(
            &rec.title,
            &rec.body,
            target_kind.as_deref(),
            target_id.as_deref(),
            &rec.metadata_json,
            None,
            None,
        )),
    }
}

fn compute_inference_source_hash(notif: &NotificationRecord, card_hash: &str) -> String {
    let raw = format!(
        "{}\x1f{}\x1f{}\x1f{}\x1f{}\x1f{}\x1f{}",
        INFERENCE_RULE_VERSION,
        notif.title,
        notif.body,
        notif.target_kind.as_deref().unwrap_or(""),
        notif.target_id.as_deref().unwrap_or(""),
        notif.metadata_json,
        card_hash
    );
    CasHash::from_bytes(raw.as_bytes()).to_hex()[..16].to_string()
}

fn compute_notification_baseline_context_hash(
    notif: &NotificationRecord,
    _card: Option<&DecisionCardPayload>,
) -> String {
    let raw = format!(
        "title:{}\x1fbody:{}\x1fmeta:{}\x1focc:{}",
        notif.title.trim(),
        notif.body.trim(),
        notif.metadata_json.trim(),
        notif.occurrence_count,
    );
    CasHash::from_bytes(raw.as_bytes()).to_hex()[..16].to_string()
}

/// Computes both the bounded human-readable related context snippet AND a deterministic BLAKE3
/// hash over it. When no new messages/notes/updates have occurred since creation, the hash matches
/// `compute_notification_baseline_context_hash` so unchanged items do not burn tokens.
fn build_related_context_and_hash(
    runtime: &RuntimeHandle,
    notif: &NotificationRecord,
    card: Option<&DecisionCardPayload>,
) -> (String, String) {
    let baseline_hash = compute_notification_baseline_context_hash(notif, card);
    let mut extras: Vec<String> = Vec::new();

    if let Some(tid) = notif.thread_id
        && let Ok(msgs) = runtime.storage().list_messages(tid)
    {
        let newer: Vec<_> = msgs
            .into_iter()
            .filter(|m| m.created_at_ms >= notif.created_at_ms)
            .collect();
        for m in newer.iter().rev().take(6).rev() {
            let preview: String = m.content_text.trim().chars().take(400).collect();
            extras.push(format!(
                "thread_msg[{}|{}]: {}",
                m.message_id, m.role, preview
            ));
        }
    }

    // Linked watch summary updates after notification creation
    let linked_watch = notif
        .watch_id
        .as_deref()
        .and_then(|s| WatchId::from_str(s).ok())
        .and_then(|wid| runtime.storage().get_watch(wid).ok().flatten())
        .or_else(|| {
            let kind = notif
                .target_kind
                .as_deref()
                .and_then(|k| WatchKind::from_str(k).ok())?;
            let tid = notif.target_id.as_deref()?;
            runtime
                .storage()
                .get_active_watch_by_target(kind, tid)
                .ok()
                .flatten()
        });
    if let Some(w) = linked_watch
        && w.updated_at_ms > notif.created_at_ms
    {
        extras.push(format!(
            "watch[{}|{}]: {}",
            w.status.as_str(),
            w.last_state,
            w.last_summary.as_deref().unwrap_or("")
        ));
    }

    if extras.is_empty() {
        return (String::new(), baseline_hash);
    }

    let text = extras.join("\n");
    let combined = format!("{baseline_hash}\x1f{text}");
    let hash = CasHash::from_bytes(combined.as_bytes()).to_hex()[..16].to_string();
    (text, hash)
}
