use crate::{AppState, RuntimeHandle, api_error, runtime};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use meridian_eval::run_weekly_reflector;
use meridian_kernel::{DEFAULT_PROVENANCE_MAX_HOPS, KernelInput, compute_provenance_slice};
use meridian_types::{
    ArtifactId, ArtifactRecord, CasHash, EventId, FeedbackSignalKind, MERIDIAN_CARD_MEDIA_TYPE,
    MeridianCard, ReflectorProposalId, ReflectorProposalRecord, ReflectorProposalStatus,
    SecretScrubber, ThreadId, TurnId, is_forbidden_server,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::str::FromStr;

const ARTIFACT_SANDBOX_CSP: &str = "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; connect-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'";

pub fn attach_sprint4_routes(api: Router<AppState>) -> Router<AppState> {
    api.route("/artifacts", get(list_artifacts).post(post_create_artifact))
        .route("/artifacts/{id}", get(get_artifact))
        .route("/artifacts/{id}/content", get(get_artifact_content))
        .route("/provenance/{target_id}", get(get_provenance))
        .route("/feedback", get(list_feedback).post(post_feedback))
        .route("/reflector/proposals", get(list_reflector_proposals))
        .route("/reflector/run", post(post_run_reflector))
        .route(
            "/reflector/proposals/{id}/promote",
            post(post_promote_reflector_proposal),
        )
        .route(
            "/reflector/proposals/{id}/dismiss",
            post(post_dismiss_reflector_proposal),
        )
}

#[derive(Debug, Serialize)]
struct ArtifactResponseItem {
    #[serde(flatten)]
    record: ArtifactRecord,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    card: Option<Value>,
}

fn hydrate_artifact_item(runtime: &RuntimeHandle, record: ArtifactRecord) -> ArtifactResponseItem {
    let raw = runtime
        .storage()
        .get_cas_blob(&record.cas_hash)
        .ok()
        .and_then(|(bytes, _)| {
            if bytes.len() <= 512 * 1024 {
                Some(String::from_utf8_lossy(&bytes).into_owned())
            } else {
                None
            }
        });
    let card = if record.media_type == MERIDIAN_CARD_MEDIA_TYPE {
        raw.as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
    } else {
        None
    };
    ArtifactResponseItem {
        record,
        content: raw,
        card,
    }
}

#[derive(Deserialize, Default)]
struct ListArtifactsQuery {
    #[serde(default)]
    thread_id: Option<String>,
}

async fn list_artifacts(
    State(state): State<AppState>,
    Query(q): Query<ListArtifactsQuery>,
) -> Response {
    let thread_id = match q.thread_id {
        Some(ref s) if !s.trim().is_empty() => match ThreadId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid thread_id"),
        },
        _ => None,
    };
    match state.runtime.storage().list_artifacts(thread_id) {
        Ok(list) => {
            let items: Vec<ArtifactResponseItem> = list
                .into_iter()
                .map(|rec| hydrate_artifact_item(&state.runtime, rec))
                .collect();
            (StatusCode::OK, Json(json!({ "artifacts": items }))).into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct CreateArtifactReq {
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    turn_id: Option<String>,
    title: String,
    #[serde(default)]
    media_type: Option<String>,
    #[serde(default)]
    card: Option<MeridianCard>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    metadata: Option<Value>,
}

async fn post_create_artifact(
    State(state): State<AppState>,
    Json(req): Json<CreateArtifactReq>,
) -> Response {
    let title = req.title.trim().to_string();
    if title.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "artifact title cannot be empty");
    }
    let thread_id = match req.thread_id {
        Some(ref s) if !s.trim().is_empty() => match ThreadId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid thread_id"),
        },
        _ => None,
    };
    let turn_id = match req.turn_id {
        Some(ref s) if !s.trim().is_empty() => match TurnId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid turn_id"),
        },
        _ => None,
    };

    let scrubber = SecretScrubber::new();
    let (media_type, card_kind, scrubbed_bytes) = if let Some(card) = req.card {
        let kind_str = card.kind_str().to_string();
        let raw_json = match serde_json::to_string(&card) {
            Ok(j) => j,
            Err(e) => return api_error(StatusCode::BAD_REQUEST, format!("invalid card JSON: {e}")),
        };
        let clean = scrubber.scrub(&raw_json);
        (
            MERIDIAN_CARD_MEDIA_TYPE.to_string(),
            Some(kind_str),
            clean.into_bytes(),
        )
    } else {
        let mt = req
            .media_type
            .unwrap_or_else(|| "text/html".to_string())
            .trim()
            .to_string();
        let Some(raw_content) = req.content else {
            return api_error(
                StatusCode::BAD_REQUEST,
                "either 'card' or 'content' must be provided",
            );
        };
        let clean = scrubber.scrub(&raw_content);
        let card_kind = if mt == MERIDIAN_CARD_MEDIA_TYPE {
            match serde_json::from_str::<MeridianCard>(&clean) {
                Ok(parsed) => Some(parsed.kind_str().to_string()),
                Err(e) => {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid Meridian card schema: {e}"),
                    );
                }
            }
        } else {
            None
        };
        (mt, card_kind, clean.into_bytes())
    };

    let cas_hash = CasHash::from_bytes(&scrubbed_bytes);
    let raw_bytes = scrubbed_bytes.len() as u64;
    let metadata_json = req
        .metadata
        .map(|v| serde_json::to_string(&v).unwrap_or_else(|_| "{}".into()))
        .unwrap_or_else(|| "{}".to_string());

    if let Err(e) =
        state
            .runtime
            .storage()
            .put_cas_blob(&media_type, &scrubbed_bytes, runtime::now_ms())
    {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    match state
        .runtime
        .publish_artifact(
            thread_id,
            turn_id,
            title,
            media_type,
            card_kind,
            cas_hash,
            raw_bytes,
            metadata_json,
        )
        .await
    {
        Ok(record) => {
            let item = hydrate_artifact_item(&state.runtime, record);
            (StatusCode::CREATED, Json(json!({ "artifact": item }))).into_response()
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn get_artifact(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let record = if let Ok(aid) = ArtifactId::from_str(&id) {
        state.runtime.storage().get_artifact(aid)
    } else if let Ok(hash) = CasHash::from_hex(id.strip_prefix("b3_").unwrap_or(&id)) {
        state.runtime.storage().get_artifact_by_cas_hash(&hash)
    } else {
        return api_error(StatusCode::BAD_REQUEST, "invalid artifact_id or cas_hash");
    };

    match record {
        Ok(Some(rec)) => {
            let item = hydrate_artifact_item(&state.runtime, rec);
            (StatusCode::OK, Json(json!({ "artifact": item }))).into_response()
        }
        Ok(None) => api_error(StatusCode::NOT_FOUND, "artifact not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn get_artifact_content(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(aid) = ArtifactId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid artifact_id");
    };
    let rec = match state.runtime.storage().get_artifact(aid) {
        Ok(Some(r)) => r,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "artifact not found"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    match state.runtime.storage().get_cas_blob(&rec.cas_hash) {
        Ok((bytes, _)) => {
            let mut headers = HeaderMap::new();
            let lower_mt = rec.media_type.to_ascii_lowercase();
            let (out_bytes, content_type) = if lower_mt.contains("html") || lower_mt.contains("svg")
            {
                let wrapped = wrap_sandboxed_html(&String::from_utf8_lossy(&bytes));
                (wrapped.into_bytes(), "text/html; charset=utf-8")
            } else {
                (bytes, rec.media_type.as_str())
            };
            if let Ok(ct) = HeaderValue::from_str(content_type) {
                headers.insert(header::CONTENT_TYPE, ct);
            }
            headers.insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(ARTIFACT_SANDBOX_CSP),
            );
            headers.insert(
                header::X_FRAME_OPTIONS,
                HeaderValue::from_static("SAMEORIGIN"),
            );
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            headers.insert(
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            );
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("private, max-age=31536000, immutable"),
            );
            (StatusCode::OK, headers, out_bytes).into_response()
        }
        Err(e) => api_error(StatusCode::NOT_FOUND, e.to_string()),
    }
}

fn wrap_sandboxed_html(raw: &str) -> String {
    let base_head = "<meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><style>html,body{margin:0;padding:12px;max-width:100%;overflow-x:hidden;background:#080b10;color:#eef2f7;font-family:-apple-system,BlinkMacSystemFont,Inter,system-ui,sans-serif;box-sizing:border-box;}*,*::before,*::after{box-sizing:border-box;}svg{max-width:100%;height:auto;}</style>";
    let trimmed = raw.trim();
    if trimmed.to_ascii_lowercase().contains("<html") {
        if let Some(pos) = trimmed.to_ascii_lowercase().find("<head>") {
            let mut s = String::with_capacity(trimmed.len() + base_head.len());
            s.push_str(&trimmed[..pos + 6]);
            s.push_str(base_head);
            s.push_str(&trimmed[pos + 6..]);
            return s;
        }
    }
    format!("<!doctype html><html><head>{base_head}</head><body>{trimmed}</body></html>")
}

// =============================================================================
// Causal Provenance Backward-Slice Endpoint (GET /api/v1/provenance/:target_id)
// =============================================================================

#[derive(Deserialize, Default)]
struct ProvenanceQuery {
    #[serde(default)]
    max_hops: Option<u32>,
}

async fn get_provenance(
    State(state): State<AppState>,
    Path(target_id): Path<String>,
    Query(q): Query<ProvenanceQuery>,
) -> Response {
    let storage = state.runtime.storage();
    let origin = match storage.resolve_provenance_origin(&target_id) {
        Ok(Some(found)) => found,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "provenance target not found"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let (target_kind, origin_event_id) = origin;

    let events = match storage.load_all_events() {
        Ok(e) => e,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    let max_hops = q
        .max_hops
        .unwrap_or(DEFAULT_PROVENANCE_MAX_HOPS)
        .clamp(1, 256);
    let Some(slice) =
        compute_provenance_slice(&target_id, &target_kind, origin_event_id, &events, max_hops)
    else {
        return api_error(StatusCode::NOT_FOUND, "origin event not found in ledger");
    };

    (StatusCode::OK, Json(json!({ "provenance": slice }))).into_response()
}

// =============================================================================
// FeedbackSignal Endpoints (POST/GET /api/v1/feedback)
// =============================================================================

#[derive(Deserialize, Default)]
struct ListFeedbackQuery {
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn list_feedback(
    State(state): State<AppState>,
    Query(q): Query<ListFeedbackQuery>,
) -> Response {
    let thread_id = match q.thread_id {
        Some(ref s) if !s.trim().is_empty() => match ThreadId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid thread_id"),
        },
        _ => None,
    };
    let limit = q.limit.unwrap_or(200).clamp(1, 1000);
    match state
        .runtime
        .storage()
        .list_feedback_signals(thread_id, limit)
    {
        Ok(feedback) => (StatusCode::OK, Json(json!({ "feedback": feedback }))).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[derive(Deserialize)]
struct RecordFeedbackReq {
    target_id: String,
    #[serde(default)]
    target_event_id: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    turn_id: Option<String>,
    signal: FeedbackSignalKind,
    #[serde(default)]
    tag: Option<String>,
    #[serde(default)]
    note: Option<String>,
}

async fn post_feedback(
    State(state): State<AppState>,
    Json(req): Json<RecordFeedbackReq>,
) -> Response {
    let target_id = req.target_id.trim().to_string();
    if target_id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "target_id cannot be empty");
    }
    let thread_id = match req.thread_id {
        Some(ref s) if !s.trim().is_empty() => match ThreadId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid thread_id"),
        },
        _ => None,
    };
    let turn_id = match req.turn_id {
        Some(ref s) if !s.trim().is_empty() => match TurnId::from_str(s.trim()) {
            Ok(tid) => Some(tid),
            Err(_) => return api_error(StatusCode::BAD_REQUEST, "invalid turn_id"),
        },
        _ => None,
    };
    let target_event_id = match req.target_event_id {
        Some(ref s) if !s.trim().is_empty() => EventId::from_str(s.trim()).ok(),
        _ => state
            .runtime
            .storage()
            .resolve_provenance_origin(&target_id)
            .ok()
            .flatten()
            .map(|(_, eid)| eid),
    };

    let scrubber = SecretScrubber::new();
    let clean_note = req
        .note
        .map(|n| scrubber.scrub(n.trim()))
        .filter(|n| !n.is_empty());
    let clean_tag = req
        .tag
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty());

    match state
        .runtime
        .record_feedback(
            thread_id,
            turn_id,
            target_event_id,
            target_id,
            req.signal,
            clean_tag,
            clean_note,
        )
        .await
    {
        Ok(rec) => (StatusCode::CREATED, Json(json!({ "feedback": rec }))).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

// =============================================================================
// Weekly Reflector Proposals (Inbox-Gated Self-Improvement, docs/DESIGN.md §12.3)
// =============================================================================

#[derive(Deserialize, Default)]
struct ReflectorProposalsQuery {
    #[serde(default)]
    status: Option<String>,
}

async fn list_reflector_proposals(
    State(state): State<AppState>,
    Query(q): Query<ReflectorProposalsQuery>,
) -> Response {
    let filter = q
        .status
        .as_deref()
        .and_then(|s| serde_json::from_str::<ReflectorProposalStatus>(&format!("\"{s}\"")).ok());
    let storage = state.runtime.storage();
    match storage.list_reflector_proposals(filter) {
        Ok(proposals) => {
            let pending_count = storage
                .list_reflector_proposals(Some(ReflectorProposalStatus::Pending))
                .map(|v| v.len())
                .unwrap_or(0);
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

/// Executes the Weekly Reflector job on demand or from the scheduled Weekly Self-Improvement
/// Cadence, staging sandbox-verified Skill Pack & Eval proposals to Inbox (never auto-applying!).
pub async fn run_reflector_and_stage_proposals(
    runtime: &RuntimeHandle,
) -> Result<
    (
        meridian_eval::ReflectorRunReport,
        Vec<ReflectorProposalRecord>,
    ),
    String,
> {
    let feedback = runtime
        .storage()
        .list_feedback_signals(None, 500)
        .map_err(|e| e.to_string())?;
    let skills_snapshot = runtime.atlas().skills_snapshot();
    let report = run_weekly_reflector(&feedback, &skills_snapshot);

    let existing_pending_hashes: HashSet<String> = runtime
        .storage()
        .list_reflector_proposals(Some(ReflectorProposalStatus::Pending))
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| p.diff_cas_hash.map(|h| h.to_hex()))
        .collect();

    let mut staged = Vec::new();
    for cand in &report.candidates_staged {
        if !cand.sandbox_verified {
            continue;
        }
        if let Some(ref dh) = cand.diff_cas_hash {
            if existing_pending_hashes.contains(&dh.to_hex()) {
                continue;
            }
        }
        if let Some(ref diff) = cand.skill_diff_text {
            let _ = runtime.storage().put_cas_blob(
                "text/x-diff; charset=utf-8",
                diff.as_bytes(),
                runtime::now_ms(),
            );
        }
        if let Some(ref eval_json) = cand.eval_case_json {
            let _ = runtime.storage().put_cas_blob(
                "application/json",
                eval_json.as_bytes(),
                runtime::now_ms(),
            );
        }

        let events = runtime
            .step_data(KernelInput::StageReflectorProposal {
                kind: cand.kind,
                title: cand.title.clone(),
                summary: cand.summary.clone(),
                target_skill_id: cand.target_skill_id.clone(),
                skill_diff_text: cand.skill_diff_text.clone(),
                diff_cas_hash: cand.diff_cas_hash,
                eval_case_json: cand.eval_case_json.clone(),
                eval_case_cas_hash: cand.eval_case_cas_hash,
                source_feedback_ids: cand.source_feedback_ids.clone(),
                baseline_pass_bps: cand.baseline_pass_bps,
                candidate_pass_bps: cand.candidate_pass_bps,
                sandbox_verified: cand.sandbox_verified,
            })
            .await
            .map_err(|e| e.to_string())?;

        for ev in events {
            if let meridian_types::EventPayload::ReflectorProposalStaged { proposal_id, .. } =
                ev.payload
            {
                if let Ok(Some(rec)) = runtime.storage().get_reflector_proposal(proposal_id) {
                    staged.push(rec);
                }
            }
        }
    }

    Ok((report, staged))
}

async fn post_run_reflector(State(state): State<AppState>) -> Response {
    match run_reflector_and_stage_proposals(&state.runtime).await {
        Ok((report, staged)) => (
            StatusCode::OK,
            Json(json!({
                "report": report,
                "staged_proposals": staged,
            })),
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    }
}

#[derive(Deserialize, Default)]
struct DecideProposalReq {
    #[serde(default)]
    note: Option<String>,
}

async fn post_promote_reflector_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<DecideProposalReq>>,
) -> Response {
    let Ok(proposal_id) = ReflectorProposalId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid proposal_id");
    };
    let existing = match state.runtime.storage().get_reflector_proposal(proposal_id) {
        Ok(Some(p)) => p,
        Ok(None) => return api_error(StatusCode::NOT_FOUND, "reflector proposal not found"),
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if !existing.sandbox_verified {
        return api_error(
            StatusCode::CONFLICT,
            "cannot promote proposal that has not passed sandbox verification",
        );
    }

    let note = body.and_then(|b| b.0.note);
    if let Err(e) = state
        .runtime
        .step_data(KernelInput::DecideReflectorProposal {
            proposal_id,
            approved: true,
            note,
        })
        .await
    {
        return api_error(StatusCode::CONFLICT, e.to_string());
    }

    // Apply approved skill refinement into configured skills_dir and reload SkillRegistry live
    let mut written_skill_path: Option<String> = None;
    if let (Some(skill_id), Some(diff_text)) =
        (&existing.target_skill_id, &existing.skill_diff_text)
    {
        let clean_id: String = skill_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        if !clean_id.is_empty()
            && !is_forbidden_server(&clean_id)
            && !is_forbidden_server(diff_text)
        {
            let skills_dir = &state.runtime.config().skills.skills_dir;
            if std::fs::create_dir_all(skills_dir).is_ok() {
                let target_path = skills_dir.join(format!("{clean_id}.md"));
                let added_lines: Vec<&str> = diff_text
                    .lines()
                    .filter(|l| l.starts_with('+') && !l.starts_with("+++"))
                    .map(|l| l.trim_start_matches('+'))
                    .collect();
                let body_to_append = if added_lines.is_empty() {
                    format!("\n## Reflected Guidance\n- {}\n", existing.summary)
                } else {
                    format!("\n{}\n", added_lines.join("\n"))
                };
                let mut current = std::fs::read_to_string(&target_path).unwrap_or_else(|_| {
                    format!(
                        "---\ntitle: {}\ndescription: Promoted skill refined via Meridian Reflector\ntags: [reflected, {}]\n---\n",
                        clean_id, clean_id
                    )
                });
                current.push_str(&body_to_append);
                if std::fs::write(&target_path, current).is_ok() {
                    written_skill_path = Some(target_path.display().to_string());
                    state.runtime.atlas().reload_skills(skills_dir);
                }
            }
        }
    }

    match state.runtime.storage().get_reflector_proposal(proposal_id) {
        Ok(Some(updated)) => (
            StatusCode::OK,
            Json(json!({
                "proposal": updated,
                "written_skill_path": written_skill_path,
            })),
        )
            .into_response(),
        Ok(None) => api_error(StatusCode::NOT_FOUND, "reflector proposal not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn post_dismiss_reflector_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<DecideProposalReq>>,
) -> Response {
    let Ok(proposal_id) = ReflectorProposalId::from_str(&id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid proposal_id");
    };
    let note = body.and_then(|b| b.0.note);
    if let Err(e) = state
        .runtime
        .step_data(KernelInput::DecideReflectorProposal {
            proposal_id,
            approved: false,
            note,
        })
        .await
    {
        return api_error(StatusCode::CONFLICT, e.to_string());
    }
    match state.runtime.storage().get_reflector_proposal(proposal_id) {
        Ok(Some(updated)) => (StatusCode::OK, Json(json!({ "proposal": updated }))).into_response(),
        Ok(None) => api_error(StatusCode::NOT_FOUND, "reflector proposal not found"),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppState, build_router};
    use axum::body::Body;
    use axum::http::Request;
    use meridian_mcp::McpMuxClient;
    use meridian_storage::Storage;
    use meridian_types::{HarnessKind, MeridianConfig};
    use std::sync::Arc;
    use tempfile::tempdir;
    use tower::ServiceExt;

    async fn json_resp(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        let st = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (st, v)
    }

    #[tokio::test]
    async fn sprint4_artifacts_provenance_feedback_and_reflector_end_to_end() {
        let dir = tempdir().unwrap();
        let skills_dir = dir.path().join("skills");
        let mut cfg = MeridianConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.skills.skills_dir = skills_dir.clone();
        cfg.harness.primary = HarnessKind::Mock;
        cfg.harness.fallback = HarnessKind::Mock;
        cfg.auth.require_csrf = false;
        cfg.proactive.seed_defaults = true;

        let storage = Storage::open(dir.path()).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let rt = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
        let app = build_router(AppState::new(rt.clone()));

        // 1. Create thread & run mock user turn so we have real causal history
        let (st, created) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/threads")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "title": "Sprint 4 Test", "harness_kind": "mock" }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let thread_id = created["thread"]["thread_id"].as_str().unwrap().to_string();

        let (st, msg_res) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/threads/{thread_id}/messages"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "text": "Summarize prod-core health and publish an incident card." })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        let turn_id = msg_res["turn_id"].as_str().unwrap().to_string();

        // Wait briefly for mock turn to finish
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;

        // 2. Publish a native IncidentCard artifact
        let (st, art_res) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/artifacts")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "thread_id": thread_id,
                        "turn_id": turn_id,
                        "title": "auth-proxy TLS Latency Spike",
                        "card": {
                            "card_type": "incident_card",
                            "severity": "p1",
                            "title": "auth-proxy TLS Latency Spike",
                            "summary": "142 TLS handshake resets in ca-central-1",
                            "affected_services": ["auth-proxy", "api-gateway"],
                            "sparkline_label": "5xx / min",
                            "sparkline_points": [0.1, 0.2, 1.4, 3.8, 2.1, 0.3],
                            "log_excerpts": [
                                {
                                    "timestamp": "2026-12-26T12:10:01Z",
                                    "level": "ERROR",
                                    "source": "victorialogs",
                                    "message": "TLS handshake reset upstream=idp-east-2"
                                }
                            ]
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let artifact_id = art_res["artifact"]["artifact_id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            art_res["artifact"]["card_kind"].as_str(),
            Some("incident_card")
        );

        // 3. Publish a sandboxed HTML artifact & verify hardened sandbox CSP on /content
        let (st, html_art) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/artifacts")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "thread_id": thread_id,
                        "turn_id": turn_id,
                        "title": "Live Error Rate Dashboard",
                        "media_type": "text/html",
                        "content": "<h1>Interactive SVG</h1><svg width='120' height='40'></svg>"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let html_id = html_art["artifact"]["artifact_id"].as_str().unwrap();

        let content_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/artifacts/{html_id}/content"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(content_resp.status(), StatusCode::OK);
        let csp = content_resp
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(csp.contains("sandbox allow-scripts"));
        assert!(!csp.contains("allow-same-origin"));
        let cache_control = content_resp
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(cache_control, "private, max-age=31536000, immutable");

        // 4. Causal provenance backward-slice for the published artifact
        let (st, prov_res) = json_resp(
            &app,
            Request::builder()
                .method("GET")
                .uri(format!("/api/v1/provenance/{artifact_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let prov = &prov_res["provenance"];
        assert_eq!(prov["target_kind"].as_str(), Some("artifact"));
        assert!(
            prov["root_triggers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|n| n["kind"] == "user_message_received")
        );
        assert!(prov["timeline"].as_array().unwrap().len() >= 3);

        // 5. Record thumbs-down FeedbackSignal & run Weekly Reflector
        let (st, fb_res) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/feedback")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "target_id": artifact_id,
                        "thread_id": thread_id,
                        "turn_id": turn_id,
                        "signal": "thumbs_down",
                        "tag": "victorialogs",
                        "note": "Always filter VictoriaLogs by namespace=prod first"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        assert_eq!(fb_res["feedback"]["signal"].as_str(), Some("thumbs_down"));

        let (st, refl_res) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/reflector/run")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let staged = refl_res["staged_proposals"].as_array().unwrap();
        assert_eq!(staged.len(), 1);
        let prop_id = staged[0]["proposal_id"].as_str().unwrap().to_string();
        assert_eq!(staged[0]["sandbox_verified"].as_bool(), Some(true));
        // Before explicit promotion, reflector NEVER silently wrote to skills_dir!
        assert!(!skills_dir.exists());

        // 6. Explicitly promote proposal in Inbox -> writes skill file & reloads SkillRegistry
        let (st, promo_res) = json_resp(
            &app,
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/reflector/proposals/{prop_id}/promote"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "note": "Approved in Inbox" }).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(promo_res["proposal"]["status"].as_str(), Some("promoted"));
        let written = promo_res["written_skill_path"].as_str().unwrap();
        let disk_skill = std::fs::read_to_string(written).unwrap();
        assert!(disk_skill.contains("Always filter VictoriaLogs by namespace=prod first"));

        rt.shutdown().await;
    }
}
